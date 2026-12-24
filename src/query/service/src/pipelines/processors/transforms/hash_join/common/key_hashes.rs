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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::hash_util::hash_by_method;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::plans::JoinType;

use super::wrap_nullable_block;

pub fn get_hashes(
    func_ctx: &FunctionContext,
    block: &DataBlock,
    keys: &[Expr],
    method: &HashMethodKind,
    join_type: JoinType,
    from_build: bool,
    is_null_equal: &[bool],
    hashes: &mut Vec<u64>,
) -> Result<()> {
    let mut block = block.clone();
    if from_build
        && matches!(
            join_type,
            JoinType::Left | JoinType::LeftAny | JoinType::LeftSingle | JoinType::Full
        )
    {
        block = wrap_nullable_block(&block);
    }
    if !from_build
        && matches!(
            join_type,
            JoinType::Right | JoinType::RightAny | JoinType::RightSingle | JoinType::Full
        )
    {
        block = wrap_nullable_block(&block);
    }

    let evaluator = Evaluator::new(&block, func_ctx, &BUILTIN_FUNCTIONS);
    // When chose hash method, the keys are removed nullable, so we need to remove nullable here.
    let entries = keys
        .iter()
        .zip(is_null_equal)
        .map(|(expr, is_null_equal)| {
            let column = evaluator
                .run(expr)?
                .convert_to_full_column(expr.data_type(), block.num_rows());
            if !is_null_equal && expr.data_type().is_nullable() {
                Ok(column.remove_nullable().into())
            } else {
                Ok(column.into())
            }
        })
        .collect::<Result<Vec<_>>>()?;
    hash_by_method(method, (&entries).into(), block.num_rows(), hashes)?;
    Ok(())
}
