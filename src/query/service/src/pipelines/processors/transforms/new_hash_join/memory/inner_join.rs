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
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::basic_state::BasicHashJoinState;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::new_hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::Join;
use crate::pipelines::processors::transforms::new_hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::new_hash_join::performance::BatchRowLimit;

pub struct InnerHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
}

impl InnerHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(InnerHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
        })
    }
}

impl Join for InnerHashJoin {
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
        let joined_stream = InnerHashJoinStream::create(
            prepared.probe_block,
            prepared.probe_row_bytes,
            prepared.state,
            prepared.probe_stream,
            prepared.desc,
            prepared.probed_rows,
            prepared.both_batch_limit,
        );

        match prepared.filter_executor {
            None => Ok(joined_stream),
            Some(filter_executor) => Ok(InnerHashJoinFilterStream::create(
                joined_stream,
                filter_executor,
            )),
        }
    }
}

struct InnerHashJoinStream<'a> {
    desc: Arc<HashJoinDesc>,
    probe_data_block: DataBlock,
    probe_row_bytes: usize,
    join_state: Arc<BasicHashJoinState>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    batch_limit: BatchRowLimit,
}

unsafe impl<'a> Send for InnerHashJoinStream<'a> {}
unsafe impl<'a> Sync for InnerHashJoinStream<'a> {}

impl<'a> InnerHashJoinStream<'a> {
    pub fn create(
        probe_data_block: DataBlock,
        probe_row_bytes: usize,
        join_state: Arc<BasicHashJoinState>,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        desc: Arc<HashJoinDesc>,
        probed_rows: &'a mut ProbedRows,
        batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(InnerHashJoinStream {
            desc,
            join_state,
            probed_rows,
            probe_data_block,
            probe_row_bytes,
            probe_keys_stream,
            batch_limit,
        })
    }
}

impl<'a> JoinStream for InnerHashJoinStream<'a> {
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

            let probe_block = match self.probe_data_block.num_columns() {
                0 => None,
                _ => Some(DataBlock::take(
                    &self.probe_data_block,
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
            let obs = self.batch_limit.observe(&result_block);
            self.join_state
                .record_observed_build_row_bytes(obs.saturating_sub(self.probe_row_bytes));

            return Ok(Some(result_block));
        }
    }
}

struct InnerHashJoinFilterStream<'a> {
    inner: Box<dyn JoinStream + 'a>,
    filter_executor: &'a mut FilterExecutor,
}

impl<'a> InnerHashJoinFilterStream<'a> {
    pub fn create(
        inner: Box<dyn JoinStream + 'a>,
        filter_executor: &'a mut FilterExecutor,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(InnerHashJoinFilterStream {
            inner,
            filter_executor,
        })
    }
}

impl<'a> JoinStream for InnerHashJoinFilterStream<'a> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;

            let Some(data_block) = self.inner.next()? else {
                return Ok(None);
            };

            if data_block.is_empty() {
                continue;
            }

            let data_block = self.filter_executor.filter(data_block)?;

            if data_block.is_empty() {
                continue;
            }

            return Ok(Some(data_block));
        }
    }
}
