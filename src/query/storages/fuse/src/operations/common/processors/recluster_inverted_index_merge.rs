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

//! Overlapped inverted-index merge for recluster pipelines.
//!
//! [`ReclusterIndexMergeState`] owns one background worker that (1) concurrently opens source
//! index bundles and prefetches sibling stream heads as soon as `start()` is called, and (2)
//! runs parallel index merge as soon as `set_lineage()` publishes output row lineage.
//! [`TransformReclusterIndexMerge`] collects serialized `ReclusterIndexOutput` blocks, awaits the
//! merged outputs, attaches `BlockIndexMeta`s, and emits `MutationLogs`. It passes on the logs
//! in which the serializers report the rows a TTL deleted; the merge leaves those rows out.

use std::io;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use databend_common_base::runtime::Thread;
use databend_common_base::runtime::ThreadJoinHandle;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Operator;

use crate::FuseBlockPartInfo;
use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;
use crate::io::block_index::BlockIndexMerge;
use crate::io::block_index::BlockIndexMergeCheck;
use crate::io::block_index::BlockIndexMergeContext;
use crate::io::block_index::BlockIndexMergeSource;
pub use crate::io::block_index::BlockIndexSourceRows as ReclusterIndexRowRange;
use crate::io::block_index::WrittenBlockIndexOutput;
use crate::io::block_index::create_block_index_specs;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;

/// Shared wave-level lineage across `LineageSource`, `ReclusterIndexMergeState`, and `RowMapping`
/// so early lineage publication retains one copy per output instead of cloning full vectors.
pub type ReclusterIndexLineage = Arc<Vec<Arc<Vec<ReclusterIndexRowRange>>>>;

/// Final block lineage, attached after compact and removed before serialization.
#[derive(Debug)]
pub struct ReclusterIndexInput {
    pub rows: Arc<Vec<ReclusterIndexRowRange>>,
    pub output_row: u64,
    pub merged_names: Vec<String>,
}

local_block_meta_serde!(ReclusterIndexInput);
#[typetag::serde(name = "recluster_index_input")]
impl BlockMetaInfo for ReclusterIndexInput {}

/// Block metadata of one written output plus where its rows came from.
#[derive(Debug)]
pub struct ReclusterIndexOutput {
    pub meta: ExtendedBlockMeta,
    pub output_row: u64,
    pub rows: Arc<Vec<ReclusterIndexRowRange>>,
}

local_block_meta_serde!(ReclusterIndexOutput);
#[typetag::serde(name = "recluster_index_output")]
impl BlockMetaInfo for ReclusterIndexOutput {}

#[derive(Clone)]
pub struct ReclusterIndexMergeInputs {
    indexes: Vec<Arc<dyn BlockIndexMerge>>,
    source_rows: Vec<u32>,
}

impl ReclusterIndexMergeInputs {
    /// `vector_build_threshold` is the `vector_index_build_threshold` setting.
    pub fn try_create(
        table: &FuseTable,
        task: &ReclusterTask,
        vector_build_threshold: usize,
    ) -> Result<Option<Self>> {
        Self::try_create_from_parts(
            table,
            &task.parts,
            &task.inverted_index_sources,
            Some(task.total_rows as u64),
            vector_build_threshold,
        )
    }

    pub fn try_create_from_parts(
        table: &FuseTable,
        parts: &Partitions,
        inverted_index_sources: &[Vec<BlockIndexMeta>],
        expected_total_rows: Option<u64>,
        vector_build_threshold: usize,
    ) -> Result<Option<Self>> {
        if parts.is_empty() || inverted_index_sources.len() != parts.len() {
            return Ok(None);
        }
        let mut source_rows = Vec::with_capacity(parts.len());
        for part in &parts.partitions {
            let Ok(rows) = u32::try_from(FuseBlockPartInfo::from_part(part)?.nums_rows) else {
                return Ok(None);
            };
            source_rows.push(rows);
        }
        let total_rows: u64 = source_rows.iter().map(|&r| u64::from(r)).sum();
        if expected_total_rows.is_some_and(|e| e != total_rows) {
            return Err(ErrorCode::Internal(
                "recluster source index row count differs from task",
            ));
        }
        if total_rows == 0 {
            return Ok(None);
        }
        let sources: Vec<_> = source_rows
            .iter()
            .zip(inverted_index_sources)
            .map(|(&num_rows, indexes)| BlockIndexMergeSource { num_rows, indexes })
            .collect();
        let mut indexes = Vec::new();
        let schema = table.schema_with_stream();
        for spec in create_block_index_specs(table, schema, vector_build_threshold)? {
            if let Some(index) = spec.prepare_merge(&sources)? {
                indexes.push(index);
            }
        }
        Ok((!indexes.is_empty()).then_some(Self {
            indexes,
            source_rows,
        }))
    }

    pub fn merged_names(&self) -> Vec<String> {
        self.indexes
            .iter()
            .map(|i| i.index_name().to_owned())
            .collect()
    }
}

struct LineageWait {
    outputs: Option<ReclusterIndexLineage>,
    /// Source rows the published lineage leaves out.
    removed_rows: u64,
    aborted: bool,
}

type MergedIndexOutputs = Vec<Vec<WrittenBlockIndexOutput>>;

/// Shared coordinator between the data branch and background index-merge worker.
pub struct ReclusterIndexMergeState {
    pub inputs: ReclusterIndexMergeInputs,
    operator: Operator,
    locations: TableMetaLocationGenerator,
    table_meta_timestamps: TableMetaTimestamps,
    abort_checker: AbortChecker,
    threads: usize,
    max_live_writer_bytes: usize,
    started: AtomicBool,
    cancelled: Arc<AtomicBool>,
    lineage: Mutex<LineageWait>,
    lineage_cv: Condvar,
    worker: Mutex<Option<ThreadJoinHandle<Result<MergedIndexOutputs>>>>,
}

impl ReclusterIndexMergeState {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        inputs: ReclusterIndexMergeInputs,
        threads: usize,
        max_live_writer_bytes: usize,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Arc<Self> {
        Arc::new(Self {
            inputs,
            operator: table.get_operator(),
            locations: table.meta_location_generator().clone(),
            table_meta_timestamps,
            abort_checker: ctx.get_abort_checker(),
            threads: threads.max(1),
            max_live_writer_bytes: max_live_writer_bytes.max(1),
            started: AtomicBool::new(false),
            cancelled: Arc::new(AtomicBool::new(false)),
            lineage: Mutex::new(LineageWait {
                outputs: None,
                removed_rows: 0,
                aborted: false,
            }),
            lineage_cv: Condvar::new(),
            worker: Mutex::new(None),
        })
    }

    pub fn start(self: &Arc<Self>) {
        if !self.started.swap(true, Ordering::AcqRel) {
            let state = self.clone();
            let name = std::thread::current()
                .name()
                .map(str::to_owned)
                .or_else(|| Some("recluster-idx-merge".to_owned()));
            *self.worker.lock().unwrap() =
                Some(Thread::named_spawn(name, move || state.run_worker()));
        }
    }

    /// Publishes the lineage of every output. `removed_rows` source rows, the ones a TTL
    /// deleted, belong to no output.
    pub fn set_lineage(self: &Arc<Self>, outputs: ReclusterIndexLineage, removed_rows: u64) {
        self.start();
        let mut slot = self.lineage.lock().unwrap();
        if slot.outputs.is_none() {
            slot.outputs = Some(outputs);
            slot.removed_rows = removed_rows;
            self.lineage_cv.notify_all();
        }
    }

    pub fn abort(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.lineage.lock().unwrap().aborted = true;
        self.lineage_cv.notify_all();
    }

    fn run_worker(&self) -> Result<MergedIndexOutputs> {
        let (abort_checker, cancelled) = (self.abort_checker.clone(), self.cancelled.clone());
        let check: BlockIndexMergeCheck = Arc::new(move || {
            if cancelled.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "recluster index merge cancelled",
                ));
            }
            abort_checker
                .try_check_aborting()
                .map_err(|e| io::Error::new(io::ErrorKind::Interrupted, e.to_string()))
        });
        // Pre-open only the first index while Parquet columns stream so multi-index tables never
        // retain source readers and stream heads for all indexes simultaneously.
        if let Some(first) = self.inputs.indexes.first() {
            check().map_err(|e| ErrorCode::AbortedQuery(e.to_string()))?;
            first.prepare(&self.operator, self.threads, &check)?;
        }
        let (outputs, removed_rows) = {
            let mut slot = self.lineage.lock().unwrap();
            loop {
                if slot.aborted || self.cancelled.load(Ordering::Acquire) {
                    return Err(ErrorCode::AbortedQuery("recluster index merge aborted"));
                }
                self.abort_checker.try_check_aborting()?;
                if let Some(outputs) = slot.outputs.clone() {
                    break (outputs, slot.removed_rows);
                }
                slot = self
                    .lineage_cv
                    .wait_timeout(slot, Duration::from_millis(200))
                    .unwrap()
                    .0;
            }
        };
        let mut all_written = Vec::with_capacity(self.inputs.indexes.len());
        for index in &self.inputs.indexes {
            check().map_err(|e| ErrorCode::AbortedQuery(e.to_string()))?;
            let written = index.merge(BlockIndexMergeContext {
                operator: self.operator.clone(),
                locations: self.locations.clone(),
                table_meta_timestamps: self.table_meta_timestamps,
                outputs: outputs.clone(),
                removed_rows,
                threads: self.threads,
                max_live_writer_bytes: self.max_live_writer_bytes,
                check_interrupt: check.clone(),
            })?;
            if written.len() != outputs.len() {
                return Err(ErrorCode::Internal("index merger output count mismatch"));
            }
            log::info!(
                "recluster merged inverted index: name={}, sources={}, outputs={}",
                index.index_name(),
                self.inputs.source_rows.len(),
                outputs.len()
            );
            all_written.push(written);
        }
        Ok(all_written)
    }

    fn wait_results(&self) -> Result<MergedIndexOutputs> {
        let handle =
            self.worker.lock().unwrap().take().ok_or_else(|| {
                ErrorCode::Internal("recluster index merge worker was not started")
            })?;
        handle
            .join()
            .map_err(|_| ErrorCode::Internal("recluster index merge worker panicked"))?
    }
}

pub struct TransformReclusterIndexMerge {
    state: Arc<ReclusterIndexMergeState>,
    outputs: Vec<ReclusterIndexOutput>,
    /// Rows a TTL deleted, reported by the serializers once their inputs finish.
    removed_rows: u64,
    finished: bool,
}

impl TransformReclusterIndexMerge {
    pub fn new(state: Arc<ReclusterIndexMergeState>) -> Self {
        Self {
            state,
            outputs: Vec::new(),
            removed_rows: 0,
            finished: false,
        }
    }
}

impl Drop for TransformReclusterIndexMerge {
    fn drop(&mut self) {
        if !self.finished {
            self.state.abort();
        }
    }
}

impl AccumulatingTransform for TransformReclusterIndexMerge {
    const NAME: &'static str = "TransformReclusterIndexMerge";

    fn transform(&mut self, mut block: DataBlock) -> Result<Vec<DataBlock>> {
        self.state.start();
        // A serializer reports the rows a TTL deleted with a log of its own: pass it on.
        if let Some(logs) = block.get_meta().and_then(MutationLogs::downcast_ref_from) {
            let deleted_only = logs.logical_updated_rows == 0
                && logs
                    .entries
                    .iter()
                    .all(|entry| matches!(entry, MutationLogEntry::DoNothing));
            if !deleted_only {
                return Err(ErrorCode::Internal(
                    "recluster index merge received a mutation log other than deleted rows",
                ));
            }
            self.removed_rows += logs.logical_deleted_rows;
            return Ok(vec![block]);
        }
        let output = block
            .take_meta()
            .and_then(ReclusterIndexOutput::downcast_from)
            .ok_or_else(|| {
                ErrorCode::Internal("recluster index merge requires ReclusterIndexOutput")
            })?;
        let mut rows = 0u64;
        for origin in output.rows.iter() {
            let source_rows = self
                .state
                .inputs
                .source_rows
                .get(origin.source as usize)
                .copied()
                .ok_or_else(|| {
                    ErrorCode::Internal("recluster index lineage source out of range")
                })?;
            if origin.rows.start >= origin.rows.end || origin.rows.end > source_rows {
                return Err(ErrorCode::Internal(
                    "recluster index lineage row range out of bounds",
                ));
            }
            rows += u64::from(origin.rows.end - origin.rows.start);
        }
        if output.meta.block_meta.row_count > u64::from(u32::MAX) {
            return Err(ErrorCode::MemoryExceedsLimit(
                "recluster index output exceeds UInt32 doc count",
            ));
        }
        if rows != output.meta.block_meta.row_count {
            return Err(ErrorCode::Internal(
                "recluster index lineage row count mismatch",
            ));
        }
        self.state.abort_checker.try_check_aborting()?;
        self.outputs.push(output);
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        self.finished = true;
        if !output {
            self.state.abort();
            self.outputs.clear();
            return Ok(vec![]);
        }
        self.state.abort_checker.try_check_aborting()?;
        let expected: u64 = self
            .state
            .inputs
            .source_rows
            .iter()
            .map(|&r| u64::from(r))
            .sum();
        let actual_rows: u64 = self
            .outputs
            .iter()
            .map(|o| o.meta.block_meta.row_count)
            .sum();
        if actual_rows + self.removed_rows != expected {
            self.state.abort();
            return Err(ErrorCode::Internal("recluster index merge lost input rows"));
        }
        // Every row expired: no output needs an index.
        if self.outputs.is_empty() {
            self.state.abort();
            return Ok(vec![]);
        }
        self.outputs.sort_unstable_by_key(|o| o.output_row);
        let mut next_row = 0u64;
        for out in &self.outputs {
            if out.output_row != next_row {
                self.state.abort();
                return Err(ErrorCode::Internal(
                    "recluster index output order has gaps or overlaps",
                ));
            }
            next_row = next_row
                .checked_add(out.meta.block_meta.row_count)
                .ok_or_else(|| ErrorCode::Internal("recluster index output rows overflow"))?;
        }
        let mismatch = {
            let slot = self.state.lineage.lock().unwrap();
            slot.outputs.as_ref().map(|expected| {
                slot.removed_rows != self.removed_rows
                    || expected.len() != self.outputs.len()
                    || expected
                        .iter()
                        .zip(&self.outputs)
                        .any(|(e, o)| !Arc::ptr_eq(e, &o.rows) && **e != *o.rows)
            })
        };
        match mismatch {
            Some(true) => {
                self.state.abort();
                return Err(ErrorCode::Internal(
                    "early recluster index lineage differs from written outputs",
                ));
            }
            Some(false) => {}
            None => {
                let actual_lineage =
                    Arc::new(self.outputs.iter().map(|o| o.rows.clone()).collect());
                self.state.set_lineage(actual_lineage, self.removed_rows);
            }
        }

        let all_written = self.state.wait_results()?;
        for (index, written_list) in self.state.inputs.indexes.iter().zip(all_written) {
            if written_list.len() != self.outputs.len() {
                return Err(ErrorCode::Internal("index merger output count mismatch"));
            }
            for (out, written) in self.outputs.iter_mut().zip(written_list) {
                index.apply_output(&mut out.meta.block_meta, written)?;
            }
        }
        self.state.abort_checker.try_check_aborting()?;
        Ok(self
            .outputs
            .drain(..)
            .map(|out| {
                DataBlock::empty_with_meta(Box::new(MutationLogs {
                    entries: vec![MutationLogEntry::AppendBlock {
                        block_meta: Arc::new(out.meta),
                        merge_hll: false,
                    }],
                    ..Default::default()
                }))
            })
            .collect())
    }
}
