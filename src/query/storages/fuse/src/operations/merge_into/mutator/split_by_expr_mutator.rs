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
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;

use super::clause_claim::eval_predicate_bitmap;
use super::clause_claim::prepare_filter_expr;

pub struct SplitByExprMutator {
    expr: Option<Expr>,
    func_ctx: FunctionContext,
}

impl SplitByExprMutator {
    pub fn create(expr: Option<Expr>, func_ctx: FunctionContext) -> Result<Self> {
        let expr = expr.map(prepare_filter_expr).transpose()?;
        Ok(Self { expr, func_ctx })
    }

    /// Splits `data_block` into `(matching_rows, non_matching_rows)`.
    pub fn split_by_expr(&self, data_block: DataBlock) -> Result<(DataBlock, DataBlock)> {
        let Some(filter) = &self.expr else {
            return Ok((data_block, DataBlock::empty()));
        };
        if data_block.is_empty() {
            return Ok((DataBlock::empty(), DataBlock::empty()));
        }
        let mask = eval_predicate_bitmap(&data_block, filter, &self.func_ctx)?;
        if mask.null_count() == 0 {
            return Ok((data_block, DataBlock::empty()));
        }
        if mask.null_count() == data_block.num_rows() {
            return Ok((DataBlock::empty(), data_block));
        }
        let matched = data_block.clone().filter_with_bitmap(&mask)?;
        let rest = data_block.filter_with_bitmap(&(!&mask))?;
        Ok((matched, rest))
    }
}
