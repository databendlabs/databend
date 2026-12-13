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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::Thread;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_pipeline_transforms::AccumulatingTransform;

use super::partition::IndexMerger;
use super::slice::IndexPartitionSlices;
use super::state::ReclusterIndexMergeState;
use super::state::ReclusterIndexMergeStats;
use crate::io::block_index::BlockIndexMergeWriter;
use crate::io::block_index::BlockIndexMerged;
use crate::io::block_index::BlockIndexSlice;

/// The merged indexes of one output, written, in index order.
#[derive(Debug)]
pub struct ReclusterIndexMerged {
    pub output: usize,
    pub indexes: Vec<Box<dyn BlockIndexMerged>>,
}

local_block_meta_serde!(ReclusterIndexMerged);
#[typetag::serde(name = "recluster_index_merged")]
impl BlockMetaInfo for ReclusterIndexMerged {}

/// One output while its slices arrive: the open writer of every index, and the indexes
/// already written.
struct OutputWriters {
    writers: BTreeMap<u16, Box<dyn BlockIndexMergeWriter>>,
    merged: Vec<Box<dyn BlockIndexMerged>>,
}

/// Replays the partitions, which arrive in order, into the writers of the outputs this
/// processor owns (`output % writers == writer`). When the input ends, finishes them and emits
/// the [`ReclusterIndexMerged`] of every output. The outputs' blocks may still be written
/// then; the join at the end of the task brings the two together.
pub struct TransformReclusterIndexWriter {
    state: Arc<ReclusterIndexMergeState>,
    writer: usize,
    writers: usize,
    outputs: BTreeMap<usize, OutputWriters>,
    next_partition: u32,
    /// Partitions over every index, as the partitions report it.
    total: Option<u32>,
}

impl TransformReclusterIndexWriter {
    pub fn new(state: Arc<ReclusterIndexMergeState>, writer: usize, writers: usize) -> Self {
        Self {
            state,
            writer,
            writers: writers.max(1),
            outputs: BTreeMap::new(),
            next_partition: 0,
            total: None,
        }
    }

    fn append(&mut self, index: u16, merger: &IndexMerger, slice: BlockIndexSlice) -> Result<()> {
        let output = slice.output as usize;
        if output % self.writers != self.writer {
            return Err(ErrorCode::Internal(
                "recluster index slice routed to the wrong writer",
            ));
        }
        let state = self.state.clone();
        let writers = self.outputs.entry(output).or_insert_with(|| OutputWriters {
            writers: BTreeMap::new(),
            merged: Vec::new(),
        });
        // Indexes arrive one after another: a partition of a later index means the earlier
        // index received all of its partitions.
        while let Some((&open, _)) = writers.writers.first_key_value() {
            if open >= index {
                break;
            }
            Self::finish_index(&state, writers, open)?;
        }
        if !writers.writers.contains_key(&index) {
            let writer = merger.0.merge_writer(state.expect_mapping()?, output)?;
            writers.writers.insert(index, writer);
        }
        let writer = writers.writers.get_mut(&index).expect("inserted above");
        let bytes = slice.bytes as u64;
        let start = Instant::now();
        let result = writer.append(slice);
        ReclusterIndexMergeStats::add_elapsed(&state.stats.write_nanos, start);
        state.stats.slice_written(bytes);
        result
    }

    /// Finishes the writer of `index` for an output.
    fn finish_index(
        state: &ReclusterIndexMergeState,
        writers: &mut OutputWriters,
        index: u16,
    ) -> Result<()> {
        let Some(writer) = writers.writers.remove(&index) else {
            return Ok(());
        };
        let start = Instant::now();
        let merged = writer.finish()?;
        ReclusterIndexMergeStats::add_elapsed(&state.stats.finish_nanos, start);
        writers.merged.push(merged);
        Ok(())
    }

    /// Every partition arrived: finish the remaining writers and emit one block per output.
    fn finish(&mut self) -> Result<Vec<DataBlock>> {
        let state = self.state.clone();
        if self.next_partition != self.total.unwrap_or(0) {
            return Err(ErrorCode::Internal(format!(
                "recluster index writer saw {} of {:?} partitions",
                self.next_partition, self.total
            )));
        }
        let indexes = state.inputs.specs().len();
        let mut owned = 0usize;
        for output in 0..state.expect_mapping()?.num_outputs() {
            if output % self.writers == self.writer {
                owned += 1;
            }
        }
        if owned != self.outputs.len() {
            return Err(ErrorCode::Internal(format!(
                "recluster index writer owns {owned} outputs but saw slices for {}",
                self.outputs.len()
            )));
        }
        let mut pending: Vec<(usize, OutputWriters)> =
            std::mem::take(&mut self.outputs).into_iter().collect();
        fn finish_one(
            state: Arc<ReclusterIndexMergeState>,
            indexes: usize,
            output: usize,
            mut writers: OutputWriters,
        ) -> Result<DataBlock> {
            while let Some((&open, _)) = writers.writers.first_key_value() {
                TransformReclusterIndexWriter::finish_index(&state, &mut writers, open)?;
            }
            if writers.merged.len() != indexes {
                return Err(ErrorCode::Internal(format!(
                    "recluster index output {output} merged {} of {indexes} indexes",
                    writers.merged.len()
                )));
            }
            Ok(DataBlock::empty_with_meta(Box::new(ReclusterIndexMerged {
                output,
                indexes: writers.merged,
            })))
        }

        if pending.len() <= 1 {
            let mut blocks = Vec::with_capacity(pending.len());
            if let Some((output, writers)) = pending.pop() {
                blocks.push(finish_one(state, indexes, output, writers)?);
            }
            return Ok(blocks);
        }

        // Overlap blocking S3 bundle uploads across all outputs owned by this writer (typically
        // 2-3 outputs when `outputs > threads`) instead of paying serial upload latency waves.
        let mut iter = pending.into_iter();
        let (first_output, first_writers) = iter.next().expect("len > 1");
        let handles: Vec<_> = iter
            .map(|(output, writers)| {
                let st = state.clone();
                Thread::spawn(move || finish_one(st, indexes, output, writers))
            })
            .collect();

        let mut blocks = Vec::with_capacity(handles.len() + 1);
        let mut first_err = None;
        match finish_one(state, indexes, first_output, first_writers) {
            Ok(block) => blocks.push(block),
            Err(err) => first_err = Some(err),
        }
        for handle in handles {
            match handle.join() {
                Ok(Ok(block)) => blocks.push(block),
                Ok(Err(err)) if first_err.is_none() => first_err = Some(err),
                Ok(Err(_)) => {}
                Err(_) if first_err.is_none() => {
                    first_err = Some(ErrorCode::Internal(
                        "recluster index finish thread panicked",
                    ));
                }
                Err(_) => {}
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(blocks)
    }
}

impl AccumulatingTransform for TransformReclusterIndexWriter {
    const NAME: &'static str = "ReclusterIndexWriter";

    fn transform(&mut self, mut block: DataBlock) -> Result<Vec<DataBlock>> {
        let Some(meta) = block.take_meta() else {
            return Err(ErrorCode::Internal(
                "missing recluster index partition slices",
            ));
        };
        let Some(slices) = IndexPartitionSlices::downcast_from(meta) else {
            return Err(ErrorCode::Internal(
                "unexpected recluster index partition slices",
            ));
        };
        if slices.id != self.next_partition {
            return Err(ErrorCode::Internal(format!(
                "recluster index partition {} arrived, expected {}",
                slices.id, self.next_partition
            )));
        }
        self.next_partition += 1;
        self.total = Some(slices.total);
        for slice in slices.slices {
            self.append(slices.index, &slices.merger, slice)?;
        }
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        self.finish()
    }
}
