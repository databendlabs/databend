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

//! Merging the block indexes of a recluster task's source blocks into its output blocks.
//!
//! Index kinds take part through [`BlockIndexSpec`]; the stages here only schedule. The merge
//! is a branch of its own next to the branch that writes the blocks, in one pipeline:
//!
//! ```text
//! data:  ... → SerializeBlock(N) ───────────────────────────────────────────────────┐
//!                  └─ lineage, as soon as it is known ─┐                             ├→ Join
//! index: SourceOpen(W) → Partitioner ─┬→ Slice(W) ───┬→ SliceScatter(→W) → Writer(W) ─────┘
//!                                     └→ Prepare(W) ─┘
//! ```
//!
//! The openers open the sources of every index side by side from the start of the task. The
//! partitioner collects them, creates the mergers, which cut the partitions, then waits for
//! the lineage: where the rows of every output come from. A data branch that knows it before
//! it writes publishes it through [`ReclusterIndexMergeState::set_lineage`], and the merge
//! then runs while the blocks are written; otherwise the join publishes it when the data
//! branch ends. Partitioner, slice readers and scatter follow the k-way merge sort:
//! partitions go to whichever reader is free, each reader sees increasing ids, and the scatter
//! holds one block per reader and replays them in id order, so the partitions in flight stay
//! bounded by the ports. The end of the partitions travels as port finish, stage by stage.
//! What an index can do for an output from the sources and the lineage alone, it prepares
//! next to the partition readers, ahead of the output's writer.
//! The join records the merged indexes of every output in its block metadata.
//!
//! The branches share only the [`ReclusterIndexMergeState`]: what is merged, and the lineage.
//!
//! [`BlockIndexSpec`]: crate::io::block_index::BlockIndexSpec

mod join;
mod open;
mod partition;
mod scatter;
mod slice;
mod state;
mod writer;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::local_block_meta_serde;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::Transformer;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

pub use self::state::ReclusterIndexMergeState;
pub use self::state::ReclusterIndexMergeStats;
use crate::FuseBlockPartInfo;
use crate::FuseTable;
use crate::io::block_index::BLOCK_INDEX_MERGE_PARTITION_BYTES;
use crate::io::block_index::BlockIndexMergeContext;
use crate::io::block_index::BlockIndexMergeSource;
pub use crate::io::block_index::BlockIndexSourceRows as ReclusterIndexRowRange;
use crate::io::block_index::BlockIndexSpec;
use crate::io::block_index::create_block_index_specs;

/// Final block lineage, attached after compact and removed before serialization.
#[derive(Debug)]
pub struct ReclusterIndexInput {
    pub rows: Vec<ReclusterIndexRowRange>,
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
    pub rows: Vec<ReclusterIndexRowRange>,
}

local_block_meta_serde!(ReclusterIndexOutput);
#[typetag::serde(name = "recluster_index_output")]
impl BlockMetaInfo for ReclusterIndexOutput {}

/// The indexes a task merges, with the row counts and index metadata of its sources.
#[derive(Clone)]
pub struct ReclusterIndexMergeInputs {
    specs: Vec<Arc<dyn BlockIndexSpec>>,
    source_rows: Vec<u32>,
    source_indexes: Vec<Vec<BlockIndexMeta>>,
}

impl ReclusterIndexMergeInputs {
    /// None when the task's indexes are rebuilt instead. Metadata only.
    pub fn try_create(table: &FuseTable, task: &ReclusterTask) -> Result<Option<Self>> {
        Self::try_create_from_parts(
            table,
            &task.parts,
            &task.inverted_index_sources,
            Some(task.total_rows),
        )
    }

    /// None when the parts' indexes are rebuilt instead. Metadata only.
    pub fn try_create_from_parts(
        table: &FuseTable,
        parts: &Partitions,
        inverted_index_sources: &[Vec<BlockIndexMeta>],
        expected_rows: Option<usize>,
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
        let mut total_rows = 0u64;
        for &rows in &source_rows {
            total_rows += u64::from(rows);
        }
        if let Some(expected) = expected_rows
            && total_rows != expected as u64
        {
            return Err(ErrorCode::Internal(
                "recluster source index row count differs from task",
            ));
        }
        if total_rows == 0 {
            return Ok(None);
        }
        let inputs = Self {
            specs: Vec::new(),
            source_rows,
            source_indexes: inverted_index_sources.to_vec(),
        };
        let sources = inputs.merge_sources();
        let mut specs = Vec::new();
        for spec in create_block_index_specs(table, table.schema_with_stream())? {
            if spec.can_merge(&sources)? {
                specs.push(spec);
            }
        }
        if specs.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self { specs, ..inputs }))
    }

    /// The indexes being merged, in index order.
    pub fn specs(&self) -> &[Arc<dyn BlockIndexSpec>] {
        &self.specs
    }

    pub fn source_rows(&self) -> &[u32] {
        &self.source_rows
    }

    /// Source `source` as the index kinds see it.
    pub fn merge_source(&self, source: usize) -> BlockIndexMergeSource<'_> {
        BlockIndexMergeSource {
            num_rows: self.source_rows[source],
            indexes: &self.source_indexes[source],
        }
    }

    /// The sources as the index kinds see them.
    pub fn merge_sources(&self) -> Vec<BlockIndexMergeSource<'_>> {
        let mut sources = Vec::with_capacity(self.source_rows.len());
        for (&num_rows, indexes) in self.source_rows.iter().zip(&self.source_indexes) {
            sources.push(BlockIndexMergeSource { num_rows, indexes });
        }
        sources
    }

    /// Names of the merged indexes, which the block writers must not rebuild.
    pub fn merged_names(&self) -> Vec<String> {
        let mut names = Vec::with_capacity(self.specs.len());
        for spec in &self.specs {
            if let Some(name) = spec.index_name() {
                names.push(name.to_owned());
            }
        }
        names
    }
}

impl ReclusterIndexMergeState {
    /// The state of the merge of `inputs` on `threads` threads, which names the merged
    /// indexes from `table_meta_timestamps` as the output blocks are named.
    pub fn create(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        inputs: ReclusterIndexMergeInputs,
        threads: usize,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Arc<Self> {
        let context = BlockIndexMergeContext {
            operator: table.get_operator(),
            locations: table.meta_location_generator().clone(),
            table_meta_timestamps,
            abort_checker: ctx.get_abort_checker(),
            partition_bytes: BLOCK_INDEX_MERGE_PARTITION_BYTES,
        };
        Arc::new(Self::new(inputs, context, threads))
    }
}

/// Adds the index merge of a task to `pipeline`, which ends in the data branch: its blocks
/// carry the [`ReclusterIndexOutput`] of every written block. The pipeline then ends in one
/// output that emits a `MutationLogs` block per output block of the task.
pub fn build_recluster_index_merge_pipeline(
    pipeline: &mut Pipeline,
    state: Arc<ReclusterIndexMergeState>,
) -> Result<()> {
    let threads = state.threads;
    // The index branch starts from its own sources; set the data branch aside meanwhile.
    let data_sinks = pipeline.take_sinks();
    if data_sinks.is_empty() {
        return Err(ErrorCode::Internal(
            "recluster index merge needs the pipeline that writes the blocks",
        ));
    }

    let total_sources = state.inputs.source_rows().len() * state.inputs.specs().len();
    // Source openers spend most of their time awaiting async object-storage GETs without holding
    // executor threads, so allow higher async I/O concurrency than CPU `threads` (up to 128).
    let openers = opener_concurrency(threads, total_sources);
    let mut items = Vec::with_capacity(openers);
    for _ in 0..openers {
        let output = OutputPort::create();
        items.push(PipeItem::create(
            open::ReclusterIndexSourceOpen::create(output.clone(), state.clone()),
            vec![],
            vec![output],
        ));
    }
    pipeline.add_pipe(Pipe::create(0, openers, items));

    // The partitioner feeds `threads` partition readers, then `threads` output preparers.
    let inputs: Vec<_> = (0..openers).map(|_| InputPort::create()).collect();
    let outputs: Vec<_> = (0..threads).map(|_| OutputPort::create()).collect();
    let prepare_outputs: Vec<_> = (0..threads).map(|_| OutputPort::create()).collect();
    let partitioner = partition::ReclusterIndexPartitioner::create(
        inputs.clone(),
        outputs.clone(),
        prepare_outputs.clone(),
        state.clone(),
    );
    let mut partitioner_outputs = outputs;
    partitioner_outputs.extend(prepare_outputs);
    pipeline.add_pipe(Pipe::create(openers, 2 * threads, vec![PipeItem::create(
        partitioner,
        inputs,
        partitioner_outputs,
    )]));

    let mut items = Vec::with_capacity(2 * threads);
    for _ in 0..threads {
        let input = InputPort::create();
        let output = OutputPort::create();
        items.push(PipeItem::create(
            ProcessorPtr::create(Transformer::create(
                input.clone(),
                output.clone(),
                slice::TransformReclusterIndexSlice::new(state.clone()),
            )),
            vec![input],
            vec![output],
        ));
    }
    for _ in 0..threads {
        let input = InputPort::create();
        let output = OutputPort::create();
        items.push(PipeItem::create(
            ProcessorPtr::create(Transformer::create(
                input.clone(),
                output.clone(),
                slice::TransformReclusterIndexPrepare::new(state.clone()),
            )),
            vec![input],
            vec![output],
        ));
    }
    pipeline.add_pipe(Pipe::create(2 * threads, 2 * threads, items));

    let inputs: Vec<_> = (0..threads).map(|_| InputPort::create()).collect();
    let drains: Vec<_> = (0..threads).map(|_| InputPort::create()).collect();
    let outputs: Vec<_> = (0..threads).map(|_| OutputPort::create()).collect();
    let scatter = scatter::ReclusterIndexSliceScatter::create(
        inputs.clone(),
        drains.clone(),
        outputs.clone(),
    );
    let mut scatter_inputs = inputs;
    scatter_inputs.extend(drains);
    pipeline.add_pipe(Pipe::create(2 * threads, threads, vec![PipeItem::create(
        scatter,
        scatter_inputs,
        outputs,
    )]));

    let writer = AtomicUsize::new(0);
    let writer_state = state.clone();
    pipeline.add_accumulating_transformer(move || {
        let index = writer.fetch_add(1, Ordering::Relaxed);
        writer::TransformReclusterIndexWriter::new(writer_state.clone(), index, threads)
    });

    let index_sinks = pipeline.take_sinks();
    let data_inputs: Vec<_> = (0..data_sinks.len()).map(|_| InputPort::create()).collect();
    let index_inputs: Vec<_> = (0..index_sinks.len())
        .map(|_| InputPort::create())
        .collect();
    let output = OutputPort::create();
    let join = join::ReclusterIndexJoin::create(
        data_inputs.clone(),
        index_inputs.clone(),
        output.clone(),
        state,
    );
    let mut inputs = data_inputs;
    inputs.extend(index_inputs);
    pipeline.extend_sinks(data_sinks);
    pipeline.extend_sinks(index_sinks);
    pipeline.add_pipe(Pipe::create(inputs.len(), 1, vec![PipeItem::create(
        join,
        inputs,
        vec![output],
    )]));
    Ok(())
}

/// Async source-opener concurrency for index merge: scales above CPU `threads` for object-storage
/// GET latency while staying bounded to `<= 128` and never panicking when `threads > 128`.
fn opener_concurrency(threads: usize, total_sources: usize) -> usize {
    threads
        .max(1)
        .saturating_mul(4)
        .min(128)
        .min(total_sources.max(1))
}

#[cfg(test)]
mod tests {
    use super::opener_concurrency;

    #[test]
    fn test_opener_concurrency_bounds() {
        assert_eq!(opener_concurrency(16, 80), 64);
        assert_eq!(opener_concurrency(16, 10), 10);
        assert_eq!(opener_concurrency(256, 2), 2);
        assert_eq!(opener_concurrency(256, 500), 128);
        assert_eq!(opener_concurrency(1024, 500), 128);
        assert_eq!(opener_concurrency(0, 0), 1);
    }
}
