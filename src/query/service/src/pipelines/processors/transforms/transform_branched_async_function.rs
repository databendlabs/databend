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

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::SourceSchemaIndex;
use databend_common_pipeline_transforms::processors::AsyncTransform;
use databend_common_sql::binder::AsyncFunctionDesc;

use crate::pipelines::processors::transforms::AsyncFunctionStates;
use crate::pipelines::processors::transforms::StageFileAsyncContext;
use crate::pipelines::processors::transforms::TransformAsyncFunction;
use crate::sessions::QueryContext;

/// The key of branches is `SourceSchemaIndex`, see `TransformResortAddOnWithoutSourceSchema`.
pub struct TransformBranchedAsyncFunction {
    pub ctx: Arc<QueryContext>,
    pub branches: Arc<HashMap<SourceSchemaIndex, AsyncFunctionBranch>>,
    pub stage_file_ctx: StageFileAsyncContext,
}

pub struct AsyncFunctionBranch {
    pub async_func_descs: Vec<AsyncFunctionDesc>,
    pub async_func_states: AsyncFunctionStates,
}

#[async_trait::async_trait]
impl AsyncTransform for TransformBranchedAsyncFunction {
    const NAME: &'static str = "BranchedAsyncFunction";

    #[async_backtrace::framed]
    async fn transform(&mut self, mut block: DataBlock) -> Result<DataBlock> {
        // see the comment details of `TransformResortAddOnWithoutSourceSchema`.
        if block.get_meta().is_none() {
            return Ok(block);
        }
        let input_schema_idx =
            SourceSchemaIndex::downcast_from(block.clone().get_owned_meta().unwrap()).unwrap();
        let Some(branch) = self.branches.get(&input_schema_idx) else {
            // no async function to execute in this branch, just return the original block
            return Ok(block);
        };

        TransformAsyncFunction::eval_async_functions(
            &self.ctx,
            &mut block,
            &branch.async_func_descs,
            &branch.async_func_states,
            Some(&mut self.stage_file_ctx),
        )
        .await?;
        Ok(block)
    }
}
