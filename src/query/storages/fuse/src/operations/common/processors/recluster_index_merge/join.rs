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

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_base::runtime::MemorySnapshot;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_metrics::storage::metrics_inc_recluster_write_block_nums;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;

use super::ReclusterIndexOutput;
use super::state::ReclusterIndexMergeState;
use super::state::ReclusterIndexMergeStats;
use super::writer::ReclusterIndexMerged;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;

/// End of a task: brings the written blocks of the data branch together with the merged
/// indexes of the index branch, by output, and emits the final block metadata as
/// `MutationLogs`, one block per output.
///
/// The two branches finish in either order. When the data branch ends, its outputs are checked
/// to cover every source row exactly once; if nobody published the lineage before, it is
/// published here, which is what the index branch then starts reading partitions with.
pub struct ReclusterIndexJoin {
    data_inputs: Vec<Arc<InputPort>>,
    index_inputs: Vec<Arc<InputPort>>,
    output: Arc<OutputPort>,
    state: Arc<ReclusterIndexMergeState>,
    written: Vec<ReclusterIndexOutput>,
    merged: Vec<ReclusterIndexMerged>,
    phase: Phase,
    ready: VecDeque<DataBlock>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Blocks still arrive from the data branch.
    Data,
    /// The data branch ended; its outputs are not yet checked.
    CheckData,
    /// Waiting for the merged indexes.
    Index,
    /// Both branches ended; the outputs are not yet joined.
    Join,
    Emit,
}

impl ReclusterIndexJoin {
    pub fn create(
        data_inputs: Vec<Arc<InputPort>>,
        index_inputs: Vec<Arc<InputPort>>,
        output: Arc<OutputPort>,
        state: Arc<ReclusterIndexMergeState>,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(Self {
            data_inputs,
            index_inputs,
            output,
            state,
            written: Vec::new(),
            merged: Vec::new(),
            phase: Phase::Data,
            ready: VecDeque::new(),
        }))
    }

    /// Takes what the branches pushed; returns whether each of them finished.
    fn pull(&mut self) -> Result<(bool, bool)> {
        let mut data_finished = true;
        for input in &self.data_inputs {
            if input.has_data() {
                let mut block = input.pull_data().unwrap()?;
                let output = block
                    .take_meta()
                    .and_then(ReclusterIndexOutput::downcast_from)
                    .ok_or_else(|| ErrorCode::Internal("unexpected recluster index output"))?;
                self.written.push(output);
            }
            if !input.is_finished() {
                input.set_need_data();
                data_finished = false;
            }
        }
        let mut index_finished = true;
        for input in &self.index_inputs {
            if input.has_data() {
                let mut block = input.pull_data().unwrap()?;
                let merged = block
                    .take_meta()
                    .and_then(ReclusterIndexMerged::downcast_from)
                    .ok_or_else(|| ErrorCode::Internal("unexpected recluster merged index"))?;
                self.merged.push(merged);
            }
            if !input.is_finished() {
                input.set_need_data();
                index_finished = false;
            }
        }
        Ok((data_finished, index_finished))
    }

    /// Orders the written outputs and checks that they cover every source row exactly once,
    /// in source order. Publishes the lineage unless the data branch did so before writing,
    /// in which case the blocks must be the outputs it announced.
    fn check_data(&mut self) -> Result<()> {
        let state = self.state.clone();
        state.context.abort_checker.try_check_aborting()?;
        let source_rows = state.inputs.source_rows();
        for output in &self.written {
            let mut rows = 0u64;
            for origin in &output.rows {
                let num_rows = source_rows
                    .get(origin.source as usize)
                    .ok_or_else(|| ErrorCode::Internal("unknown recluster index row source"))?;
                if origin.rows.start >= origin.rows.end || origin.rows.end > *num_rows {
                    return Err(ErrorCode::Internal("invalid recluster index row range"));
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
        }
        let expected: u64 = source_rows.iter().map(|&rows| u64::from(rows)).sum();
        let rows = self
            .written
            .iter()
            .map(|output| output.meta.block_meta.row_count)
            .sum::<u64>();
        if rows != expected {
            return Err(ErrorCode::Internal("recluster index merge lost input rows"));
        }
        self.written
            .sort_unstable_by_key(|output| output.output_row);
        let mut next_row = 0u64;
        for output in &self.written {
            if output.output_row != next_row {
                return Err(ErrorCode::Internal(
                    "recluster index output order has gaps or overlaps",
                ));
            }
            next_row = next_row
                .checked_add(output.meta.block_meta.row_count)
                .ok_or_else(|| ErrorCode::Internal("recluster index output rows overflow"))?;
        }
        let mut source_positions = vec![0u32; source_rows.len()];
        for output in &self.written {
            for origin in &output.rows {
                let position = &mut source_positions[origin.source as usize];
                if origin.rows.start != *position {
                    return Err(ErrorCode::Internal(
                        "recluster index lineage has reordered or missing source rows",
                    ));
                }
                *position = origin.rows.end;
            }
        }
        if source_positions != source_rows {
            return Err(ErrorCode::Internal(
                "recluster index lineage does not cover all source rows",
            ));
        }

        match state.mapping() {
            Some(mapping) => {
                if mapping.num_outputs() != self.written.len() {
                    return Err(ErrorCode::Internal(format!(
                        "recluster wrote {} blocks, its lineage has {}",
                        self.written.len(),
                        mapping.num_outputs()
                    )));
                }
                for (output, written) in self.written.iter_mut().enumerate() {
                    if mapping.output_lineage(output) != written.rows.as_slice() {
                        return Err(ErrorCode::Internal(format!(
                            "recluster output {output} differs from its lineage"
                        )));
                    }
                    written.rows = Vec::new();
                }
            }
            None => {
                let mut lineage = Vec::with_capacity(self.written.len());
                for written in &mut self.written {
                    lineage.push(std::mem::take(&mut written.rows));
                }
                state.set_lineage(lineage)?;
            }
        }
        Ok(())
    }

    /// Records the merged indexes of every output in its block metadata.
    fn join(&mut self) -> Result<()> {
        let state = self.state.clone();
        state.context.abort_checker.try_check_aborting()?;
        let outputs = self.written.len();
        let mut merged = Vec::with_capacity(outputs);
        merged.resize_with(outputs, || None);
        for output in std::mem::take(&mut self.merged) {
            let slot = merged
                .get_mut(output.output)
                .ok_or_else(|| ErrorCode::Internal("unknown recluster merged index output"))?;
            if slot.replace(output.indexes).is_some() {
                return Err(ErrorCode::Internal(format!(
                    "recluster index output {} merged twice",
                    output.output
                )));
            }
        }
        for (output, (written, merged)) in std::mem::take(&mut self.written)
            .into_iter()
            .zip(merged)
            .enumerate()
        {
            let Some(indexes) = merged else {
                return Err(ErrorCode::Internal(format!(
                    "recluster index output {output} was not merged"
                )));
            };
            let mut meta = written.meta;
            for index in indexes {
                index.apply(&mut meta.block_meta)?;
            }
            metrics_inc_recluster_write_block_nums();
            self.ready
                .push_back(DataBlock::empty_with_meta(Box::new(MutationLogs {
                    entries: vec![MutationLogEntry::AppendBlock {
                        block_meta: Arc::new(meta),
                        merge_hll: false,
                    }],
                    ..Default::default()
                })));
        }
        let stats = &state.stats;
        log::info!(
            event = "recluster.index_merge_finished",
            sources = state.inputs.source_rows().len(),
            indexes = state.inputs.specs().len(),
            outputs,
            threads = state.threads,
            elapsed :? = stats.started.elapsed(),
            sources_opened_at :? = ReclusterIndexMergeStats::duration(&stats.planned_nanos),
            lineage_at :? = ReclusterIndexMergeStats::duration(&stats.mapping_nanos),
            prefetches = ReclusterIndexMergeStats::get(&stats.prefetches),
            prefetch :? = ReclusterIndexMergeStats::duration(&stats.prefetch_nanos),
            prefetched_bytes = ReclusterIndexMergeStats::get(&stats.prefetched_bytes),
            open :? = ReclusterIndexMergeStats::duration(&stats.open_nanos),
            partitions = ReclusterIndexMergeStats::get(&stats.partitions_read),
            partition_read :? = ReclusterIndexMergeStats::duration(&stats.partition_nanos),
            partition_read_max :? = ReclusterIndexMergeStats::duration(&stats.partition_max_nanos),
            slice_bytes = ReclusterIndexMergeStats::get(&stats.slice_bytes),
            slice_bytes_peak = ReclusterIndexMergeStats::get(&stats.slice_bytes_peak),
            slice_write :? = ReclusterIndexMergeStats::duration(&stats.write_nanos),
            output_finish :? = ReclusterIndexMergeStats::duration(&stats.finish_nanos),
            output_prepare :? = ReclusterIndexMergeStats::duration(&stats.prepare_nanos),
            memory_mib = MemorySnapshot::current().to_string();
            "Recluster index merge finished"
        );
        Ok(())
    }
}

impl Processor for ReclusterIndexJoin {
    fn name(&self) -> String {
        "ReclusterIndexJoin".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            for input in self.data_inputs.iter().chain(&self.index_inputs) {
                input.finish();
            }
            return Ok(Event::Finished);
        }
        match self.phase {
            Phase::CheckData | Phase::Join => return Ok(Event::Sync),
            Phase::Emit => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                return match self.ready.pop_front() {
                    Some(block) => {
                        self.output.push_data(Ok(block));
                        Ok(Event::NeedConsume)
                    }
                    None => {
                        self.output.finish();
                        Ok(Event::Finished)
                    }
                };
            }
            Phase::Data | Phase::Index => {}
        }
        let (data_finished, index_finished) = self.pull()?;
        if self.phase == Phase::Data && data_finished {
            self.phase = Phase::CheckData;
            return Ok(Event::Sync);
        }
        if self.phase == Phase::Index && index_finished {
            self.phase = Phase::Join;
            return Ok(Event::Sync);
        }
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        match self.phase {
            Phase::CheckData => {
                self.check_data()?;
                self.phase = Phase::Index;
            }
            Phase::Join => {
                self.join()?;
                self.phase = Phase::Emit;
            }
            _ => {}
        }
        Ok(())
    }
}
