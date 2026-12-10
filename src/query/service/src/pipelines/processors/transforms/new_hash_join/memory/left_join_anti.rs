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
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::left_join_semi::LeftSemiAntiFilterStream;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::pipelines::processors::transforms::Join;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::new_hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::SelectedProbeEmitter;
use crate::pipelines::processors::transforms::new_hash_join::join::SlicedBlockJoinStream;
use crate::pipelines::processors::transforms::new_hash_join::performance::BatchRowLimit;

pub struct AntiLeftHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
}

impl AntiLeftHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(AntiLeftHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
        })
    }
}

impl Join for AntiLeftHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<false>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        if data.is_empty() {
            return Ok(Box::new(EmptyJoinStream));
        }

        if *self.basic_hash_join.state.build_rows == 0 {
            let result_block = data.project(&self.basic_hash_join.desc.probe_projection);
            let batch_limit = self.basic_hash_join.probe_batch_limit(&result_block);
            return Ok(SlicedBlockJoinStream::create(result_block, batch_limit));
        }

        if self.basic_hash_join.desc.other_predicate.is_some() {
            let prepared = self.basic_hash_join.prepare_probe::<true, false>(data)?;
            let filter_executor = prepared
                .filter_executor
                .expect("filter_executor exists when other_predicate is set");
            Ok(LeftSemiAntiFilterStream::<false>::create(
                prepared.probe_block,
                prepared.probe_row_bytes,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                filter_executor,
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            ))
        } else {
            let prepared = self.basic_hash_join.prepare_probe::<false, false>(data)?;
            Ok(LeftAntiHashJoinStream::create(
                prepared.probe_block,
                prepared.probe_stream,
                prepared.probed_rows,
                prepared.full_batch_limit,
                prepared.probe_batch_limit,
            ))
        }
    }
}

struct LeftAntiHashJoinStream<'a> {
    probe_data_block: Option<DataBlock>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    probe_batch_limit: BatchRowLimit,
    emitter: SelectedProbeEmitter,
}

unsafe impl<'a> Send for LeftAntiHashJoinStream<'a> {}
unsafe impl<'a> Sync for LeftAntiHashJoinStream<'a> {}

impl<'a> LeftAntiHashJoinStream<'a> {
    pub fn create(
        probe_data_block: DataBlock,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        probed_rows: &'a mut ProbedRows,
        probe_batch_limit: BatchRowLimit,
        output_batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(LeftAntiHashJoinStream {
            probed_rows,
            probe_data_block: Some(probe_data_block),
            probe_keys_stream,
            probe_batch_limit,
            emitter: SelectedProbeEmitter::new(output_batch_limit),
        })
    }
}

impl<'a> JoinStream for LeftAntiHashJoinStream<'a> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        if let Some(probe_data_block) = self.probe_data_block.take() {
            let num_rows = probe_data_block.num_rows();
            let mut selected = vec![false; num_rows];

            loop {
                check_interrupt()?;

                self.probed_rows.clear();
                self.probe_keys_stream
                    .advance(self.probed_rows, self.probe_batch_limit.max_rows())?;

                if self.probed_rows.is_empty() {
                    break;
                }

                for idx in &self.probed_rows.unmatched {
                    let idx = *idx as usize;
                    assume(idx < selected.len());
                    selected[idx] = true;
                }
            }

            self.emitter.init(probe_data_block, selected);
        }

        self.emitter.next_batch()
    }
}
