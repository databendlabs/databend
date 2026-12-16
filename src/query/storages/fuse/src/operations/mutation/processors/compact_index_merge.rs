// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Inverted indexes of compaction output merged from those of the sources, instead of
//! tokenizing the rows again. A task's merge starts once the assembly knows where the
//! rows of each output come from, runs beside the serialization of the outputs, and
//! [`TransformCompactIndexJoin`] attaches the merged indexes before the mutation logs.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_storages_common_index::INVERTED_INDEX_MERGE_SCHEMA_MISMATCH;
use databend_storages_common_index::SourceRows;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::FuseTable;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::ReclusterIndexLineage;
use crate::operations::ReclusterIndexMergeInputs;
use crate::operations::ReclusterIndexMergeState;
use crate::operations::ReclusterIndexOutput;
use crate::operations::SerializeBlock;
use crate::operations::index_merge_writer_budget;

/// Sources whose inverted indexes average fewer bytes are indexed again: opening a small
/// source costs about as much as tokenizing its rows. On S3, merging sources of 18 KiB
/// was 28% slower than indexing again, of 40 KiB 5% faster with 27% more CPU, and of
/// 74 KiB and more 16% to 21% faster.
const MIN_SOURCE_INDEX_BYTES: u64 = 64 << 10;

/// Starts the inverted index merges of compaction tasks.
pub struct CompactIndexMerger {
    table: FuseTable,
    ctx: Arc<dyn TableContext>,
    vector_build_threshold: usize,
    table_meta_timestamps: TableMetaTimestamps,
    max_running: usize,
    budget: usize,
    running: Arc<AtomicUsize>,
}

impl CompactIndexMerger {
    /// `None` when the setting is off or the table has no inverted index built on write.
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        table_meta_timestamps: TableMetaTimestamps,
        max_threads: usize,
    ) -> Result<Option<Arc<Self>>> {
        let settings = ctx.get_settings();
        if !settings.get_enable_recluster_inverted_index_merge()? {
            return Ok(None);
        }
        // Only the inverted indexes that writes build can be merged.
        if !table.table_info.meta.indexes.values().any(|index| {
            matches!(index.index_type, TableIndexType::Inverted) && index.sync_creation
        }) {
            return Ok(None);
        }
        // As recluster splits the threads and the writer memory among the merges that run
        // at once: one merge for each lane at most, of one thread each.
        let max_running = max_threads.max(1);
        let budget =
            index_merge_writer_budget(settings.get_max_memory_usage()? as usize, max_running);
        Ok(Some(Arc::new(CompactIndexMerger {
            vector_build_threshold: settings.get_vector_index_build_threshold()? as usize,
            table: table.clone(),
            ctx,
            table_meta_timestamps,
            max_running,
            budget,
            running: Arc::new(AtomicUsize::new(0)),
        })))
    }

    /// Starts merging the inverted indexes of `sources` into outputs whose rows come from
    /// `lineage`; `None` when the task indexes its outputs again.
    pub fn try_start(
        &self,
        sources: &[Arc<BlockMeta>],
        lineage: Vec<Arc<Vec<SourceRows>>>,
    ) -> Result<Option<Arc<CompactIndexMerge>>> {
        if lineage.is_empty() || sources.is_empty() {
            return Ok(None);
        }
        let metas: Vec<Vec<BlockIndexMeta>> = sources
            .iter()
            .map(|block| block.inverted_index_metas.clone().unwrap_or_default())
            .collect();
        let index_bytes: u64 = metas.iter().flatten().map(|meta| meta.size).sum();
        if index_bytes / (sources.len() as u64) < MIN_SOURCE_INDEX_BYTES {
            return Ok(None);
        }
        let mut source_rows = Vec::with_capacity(sources.len());
        for block in sources {
            let Ok(rows) = u32::try_from(block.row_count) else {
                return Ok(None);
            };
            source_rows.push(rows);
        }
        if self.running.fetch_add(1, Ordering::AcqRel) >= self.max_running {
            self.running.fetch_sub(1, Ordering::AcqRel);
            return Ok(None);
        }
        let slot = RunningSlot(self.running.clone());
        let Some(inputs) = ReclusterIndexMergeInputs::try_create_from_sources(
            &self.table,
            source_rows,
            &metas,
            self.vector_build_threshold,
        )?
        else {
            return Ok(None);
        };
        let merged_names = inputs.merged_names();
        let state = ReclusterIndexMergeState::create(
            self.ctx.clone(),
            &self.table,
            inputs,
            1,
            self.budget,
            self.table_meta_timestamps,
        );
        // A source indexed under another schema, as before a column rename, is indexed
        // again with the rows instead.
        if let Err(err) = state.prepare_sources() {
            if err.message().contains(INVERTED_INDEX_MERGE_SCHEMA_MISMATCH) {
                log::info!("compact builds inverted indexes again: {}", err.message());
                return Ok(None);
            }
            return Err(err);
        }
        let lineage: ReclusterIndexLineage = Arc::new(lineage);
        state.set_lineage(lineage.clone());
        Ok(Some(Arc::new(CompactIndexMerge {
            state,
            lineage,
            merged_names,
            finished: AtomicBool::new(false),
            _slot: slot,
        })))
    }
}

struct RunningSlot(Arc<AtomicUsize>);

impl Drop for RunningSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The inverted index merge of one compaction task.
pub struct CompactIndexMerge {
    state: Arc<ReclusterIndexMergeState>,
    /// Where the rows of each output come from, as the merge was started with.
    lineage: ReclusterIndexLineage,
    merged_names: Vec<String>,
    finished: AtomicBool,
    _slot: RunningSlot,
}

impl std::fmt::Debug for CompactIndexMerge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactIndexMerge")
            .field("outputs", &self.lineage.len())
            .field("merged_names", &self.merged_names)
            .finish()
    }
}

impl CompactIndexMerge {
    /// Indexes the serializers leave to the merge.
    pub fn merged_names(&self) -> &[String] {
        &self.merged_names
    }

    /// Where the rows of output `piece` come from.
    pub fn output_rows(&self, piece: usize) -> Arc<Vec<SourceRows>> {
        self.lineage[piece].clone()
    }

    fn finish(&self, outputs: &mut [ReclusterIndexOutput]) -> Result<()> {
        let res = self.state.finish_outputs(outputs);
        self.finished.store(true, Ordering::Release);
        res
    }
}

impl Drop for CompactIndexMerge {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::Acquire) {
            self.state.abort();
        }
    }
}

/// Where a compaction output whose inverted indexes are merged is written, and the merge
/// of its task, carried on `ReclusterIndexInput` and `ReclusterIndexOutput`.
#[derive(Clone, Debug)]
pub struct CompactIndexTarget {
    pub merge: Arc<CompactIndexMerge>,
    pub serialize: SerializeBlock,
}

/// Collects the outputs of each task whose inverted indexes are merged, checks them and
/// attaches the merged indexes once all are written, and logs them. Other blocks pass.
#[derive(Default)]
pub struct TransformCompactIndexJoin {
    pending: HashMap<usize, (Arc<CompactIndexMerge>, Vec<ReclusterIndexOutput>)>,
}

impl AccumulatingTransform for TransformCompactIndexJoin {
    const NAME: &'static str = "TransformCompactIndexJoin";

    fn transform(&mut self, mut data: DataBlock) -> Result<Vec<DataBlock>> {
        let Some(merge) = data
            .get_meta()
            .and_then(ReclusterIndexOutput::downcast_ref_from)
            .and_then(|output| output.compact.as_ref())
            .map(|target| target.merge.clone())
        else {
            return Ok(vec![data]);
        };
        let output = ReclusterIndexOutput::downcast_from(data.take_meta().unwrap())
            .ok_or_else(|| ErrorCode::Internal("invalid compact index output"))?;
        merge.state.check_output(&output)?;
        let key = Arc::as_ptr(&merge) as usize;
        let (_, outputs) = self
            .pending
            .entry(key)
            .or_insert_with(|| (merge.clone(), Vec::new()));
        outputs.push(output);
        if outputs.len() < merge.lineage.len() {
            return Ok(Vec::new());
        }
        let (merge, mut outputs) = self.pending.remove(&key).unwrap();
        merge.finish(&mut outputs)?;
        outputs
            .into_iter()
            .map(|output| {
                let index = output
                    .compact
                    .map(|target| target.serialize.index)
                    .ok_or_else(|| ErrorCode::Internal("compact index output without target"))?;
                Ok(DataBlock::empty_with_meta(Box::new(MutationLogs {
                    entries: vec![MutationLogEntry::ReplacedBlock {
                        index,
                        block_meta: Arc::new(output.meta),
                    }],
                    ..Default::default()
                })))
            })
            .collect()
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if output && !self.pending.is_empty() {
            return Err(ErrorCode::Internal("compact index merge lost outputs"));
        }
        self.pending.clear();
        Ok(Vec::new())
    }
}
