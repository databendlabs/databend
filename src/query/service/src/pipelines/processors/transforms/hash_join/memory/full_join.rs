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
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::basic::null_block;
use super::left_join::OuterLeftHashJoinStream;
use super::right_join::OuterRightHashJoinFinalStream;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::common::wrap_nullable_block;
use crate::pipelines::processors::transforms::hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::join::SlicedBlockJoinStream;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;

pub struct OuterFullHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
    pub(crate) finished: bool,
}

impl OuterFullHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(OuterFullHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
            finished: false,
        })
    }
}

impl Join for OuterFullHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<true>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        if data.is_empty() {
            return Ok(Box::new(EmptyJoinStream));
        }

        if *self.basic_hash_join.state.build_rows == 0 {
            let desc = &self.basic_hash_join.desc;
            let num_rows = data.num_rows();
            let types = desc
                .build_schema
                .fields
                .iter()
                .map(|x| x.data_type().clone())
                .collect::<Vec<_>>();

            let build_block =
                null_block(&types, num_rows).map(|b| b.project(&desc.build_projection));
            let probe_block = wrap_nullable_block(&data.project(&desc.probe_projection));
            let batch_limit = self.basic_hash_join.probe_batch_limit(&probe_block);
            let result_block = final_result_block(desc, Some(probe_block), build_block, num_rows);
            return Ok(SlicedBlockJoinStream::create(result_block, batch_limit));
        }

        let prepared = self.basic_hash_join.prepare_probe::<false>(data)?;
        match prepared.filter_executor {
            None => Ok(OuterLeftHashJoinStream::<false, true>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                None,
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            )),
            Some(filter_executor) => Ok(OuterLeftHashJoinStream::<true, true>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                Some(filter_executor),
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            )),
        }
    }

    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        self.basic_hash_join.finalize_chunks();

        if self.finished {
            return Ok(None);
        }

        self.finished = true;
        let batch_limit = self.basic_hash_join.build_batch_limit();

        Ok(Some(OuterRightHashJoinFinalStream::<true>::create(
            batch_limit,
            self.basic_hash_join.desc.clone(),
            self.basic_hash_join.state.clone(),
        )))
    }
}
