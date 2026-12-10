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

use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_base::hints::assume;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::pipelines::processors::transforms::Join;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::new_hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::SelectedProbeEmitter;
use crate::pipelines::processors::transforms::new_hash_join::performance::BatchRowLimit;

pub struct SemiLeftHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
}

impl SemiLeftHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(SemiLeftHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
        })
    }
}

impl Join for SemiLeftHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<false>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        if data.is_empty() || *self.basic_hash_join.state.build_rows == 0 {
            return Ok(Box::new(EmptyJoinStream));
        }

        let prepared = self.basic_hash_join.prepare_probe::<true, false>(data)?;
        match prepared.filter_executor {
            None => Ok(LeftSemiHashJoinStream::create(
                prepared.probe_block,
                prepared.probe_stream,
                prepared.probed_rows,
                prepared.probe_batch_limit,
            )),
            Some(filter_executor) => Ok(LeftSemiAntiFilterStream::<true>::create(
                prepared.probe_block,
                prepared.probe_row_bytes,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                filter_executor,
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            )),
        }
    }
}

struct LeftSemiHashJoinStream<'a> {
    probe_data_block: DataBlock,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    batch_limit: BatchRowLimit,
}

unsafe impl<'a> Send for LeftSemiHashJoinStream<'a> {}
unsafe impl<'a> Sync for LeftSemiHashJoinStream<'a> {}

impl<'a> LeftSemiHashJoinStream<'a> {
    pub fn create(
        probe_data_block: DataBlock,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        probed_rows: &'a mut ProbedRows,
        batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(LeftSemiHashJoinStream {
            probed_rows,
            probe_data_block,
            probe_keys_stream,
            batch_limit,
        })
    }
}

impl<'a> JoinStream for LeftSemiHashJoinStream<'a> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_keys_stream
                .advance(self.probed_rows, self.batch_limit.max_rows())?;

            if self.probed_rows.is_empty() {
                return Ok(None);
            }

            if self.probed_rows.is_all_unmatched() {
                continue;
            }

            let block = DataBlock::take(
                &self.probe_data_block,
                self.probed_rows.matched_probe.as_slice(),
            )?;
            self.batch_limit.observe(&block);
            return Ok(Some(block));
        }
    }
}

pub(super) struct LeftSemiAntiFilterStream<'a, const IS_SEMI: bool> {
    desc: Arc<HashJoinDesc>,
    probe_data_block: Option<DataBlock>,
    probe_row_bytes: usize,
    join_state: Arc<BasicHashJoinState>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    filter_executor: &'a mut FilterExecutor,
    eval_batch_limit: BatchRowLimit,
    emitter: SelectedProbeEmitter,
}

unsafe impl<'a, const IS_SEMI: bool> Send for LeftSemiAntiFilterStream<'a, IS_SEMI> {}
unsafe impl<'a, const IS_SEMI: bool> Sync for LeftSemiAntiFilterStream<'a, IS_SEMI> {}

impl<'a, const IS_SEMI: bool> LeftSemiAntiFilterStream<'a, IS_SEMI> {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        probe_data_block: DataBlock,
        probe_row_bytes: usize,
        join_state: Arc<BasicHashJoinState>,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        desc: Arc<HashJoinDesc>,
        probed_rows: &'a mut ProbedRows,
        filter_executor: &'a mut FilterExecutor,
        eval_batch_limit: BatchRowLimit,
        output_batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(Self {
            desc,
            join_state,
            probed_rows,
            filter_executor,
            probe_keys_stream,
            probe_data_block: Some(probe_data_block),
            probe_row_bytes,
            eval_batch_limit,
            emitter: SelectedProbeEmitter::new(output_batch_limit),
        })
    }
}

impl<'a, const IS_SEMI: bool> JoinStream for LeftSemiAntiFilterStream<'a, IS_SEMI> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        if let Some(probe_data_block) = self.probe_data_block.take() {
            let num_rows = probe_data_block.num_rows();
            let mut selected = vec![!IS_SEMI; num_rows];

            loop {
                check_interrupt()?;

                self.probed_rows.clear();
                self.probe_keys_stream
                    .advance(self.probed_rows, self.eval_batch_limit.max_rows())?;

                if self.probed_rows.is_empty() {
                    break;
                }

                if self.probed_rows.is_all_unmatched() {
                    continue;
                }

                let probe_block = match probe_data_block.num_columns() {
                    0 => None,
                    _ => Some(DataBlock::take(
                        &probe_data_block,
                        self.probed_rows.matched_probe.as_slice(),
                    )?),
                };

                let build_block = self
                    .join_state
                    .take_build_block(self.probed_rows.matched_build.as_slice());

                let result_block = final_result_block(
                    &self.desc,
                    probe_block,
                    build_block,
                    self.probed_rows.matched_build.len(),
                );
                let obs = self.eval_batch_limit.observe(&result_block);
                self.join_state
                    .record_observed_build_row_bytes(obs.saturating_sub(self.probe_row_bytes));

                let selected_rows = self.filter_executor.select(&result_block)?;

                if selected_rows == result_block.num_rows() {
                    for probe_idx in &self.probed_rows.matched_probe {
                        assume((*probe_idx as usize) < selected.len());
                        selected[*probe_idx as usize] = IS_SEMI;
                    }
                } else if selected_rows != 0 {
                    let selection = self.filter_executor.true_selection();
                    for idx in &selection[..selected_rows] {
                        assume((*idx as usize) < self.probed_rows.matched_probe.len());
                        let idx = self.probed_rows.matched_probe[*idx as usize];
                        assume((idx as usize) < selected.len());
                        selected[idx as usize] = IS_SEMI;
                    }
                }
            }

            self.emitter.init(probe_data_block, selected);
        }

        self.emitter.next_batch()
    }
}
