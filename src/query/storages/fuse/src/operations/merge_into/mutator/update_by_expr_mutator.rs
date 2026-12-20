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

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Value;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;

use super::utils::eval_predicate;
use super::utils::get_and;
use super::utils::get_not;
use super::utils::get_or;

#[derive(Clone)]
pub struct UpdateByExprMutator {
    expr: Option<Expr>,
    func_ctx: FunctionContext,
    origin_input_columns: usize,
    eval_op: BlockOperator,
    /// For each `0..origin_input_columns`, `Some(mapped_offset)` if updated by `update_lists`.
    replacement_offsets: Vec<Option<usize>>,
}

impl UpdateByExprMutator {
    #[allow(dead_code)]
    pub fn create(
        expr: Option<Expr>,
        func_ctx: FunctionContext,
        field_index_of_input_schema: HashMap<FieldIndex, usize>,
        update_lists: Vec<(FieldIndex, RemoteExpr)>,
        origin_input_columns: usize,
    ) -> Self {
        let mut exprs = Vec::with_capacity(update_lists.len());
        let mut replacement_offsets = vec![None; origin_input_columns];
        for (idx, (field_index, remote_expr)) in update_lists.into_iter().enumerate() {
            let input_pos = *field_index_of_input_schema.get(&field_index).unwrap();
            replacement_offsets[input_pos] = Some(idx + 1);
            exprs.push(remote_expr.as_expr(&BUILTIN_FUNCTIONS));
        }
        let eval_op = BlockOperator::Map {
            projections: Some(
                (origin_input_columns..origin_input_columns + 1 + exprs.len()).collect(),
            ),
            exprs,
        };
        Self {
            expr,
            func_ctx,
            origin_input_columns,
            eval_op,
            replacement_offsets,
        }
    }

    pub fn update_by_expr(&self, data_block: DataBlock) -> Result<DataBlock> {
        let const_expr = Expr::Constant(Constant {
            span: None,
            scalar: databend_common_expression::Scalar::Boolean(true),
            data_type: DataType::Boolean,
        });
        let mut expr = if self.expr.is_none() {
            const_expr
        } else {
            self.expr.clone().unwrap()
        };
        expr = cast_expr_to_non_null_boolean(expr)?;

        // it's the first update, after update, we need to add a filter column
        if data_block.num_columns() == self.origin_input_columns {
            assert_eq!(expr.data_type(), &DataType::Boolean);
            self.update_block(data_block, expr, false)
        } else {
            self.update_block(data_block, expr, true)
        }
    }

    /// Fast path when this `UPDATE` is the sole matched clause: filter `data_block` to matching
    /// rows BEFORE evaluating `update_lists`, avoiding `if(predicate, value, target_col)` wrappers
    /// and avoiding evaluating RHS expressions on non-matching rows.
    pub fn update_single_clause(&self, mut data_block: DataBlock) -> Result<DataBlock> {
        if data_block.is_empty() {
            return Ok(data_block);
        }
        if let Some(expr) = &self.expr {
            let expr = cast_expr_to_non_null_boolean(expr.clone())?;
            let predicates = eval_predicate(&data_block, &expr, &self.func_ctx)?;
            data_block = data_block.filter_boolean_value(&predicates)?;
            if data_block.is_empty() {
                return Ok(data_block);
            }
        }
        let origin_block = data_block.clone();
        data_block.add_value(
            Value::Scalar(databend_common_expression::Scalar::Boolean(true)),
            DataType::Boolean,
        );
        self.apply_update_map(&origin_block, data_block, None)
    }

    fn apply_update_map(
        &self,
        origin_block: &DataBlock,
        data_block_with_filter: DataBlock,
        trailing_filter: Option<Value<AnyType>>,
    ) -> Result<DataBlock> {
        let mapped = self
            .eval_op
            .execute(&self.func_ctx, data_block_with_filter)?;
        let extra = usize::from(trailing_filter.is_some());
        let mut block_entries = Vec::with_capacity(self.origin_input_columns + extra);
        for (block_entry, mapped_pos) in
            origin_block.columns().iter().zip(&self.replacement_offsets)
        {
            match mapped_pos {
                Some(pos) => block_entries.push(mapped.get_by_offset(*pos).clone()),
                None => block_entries.push(block_entry.clone()),
            }
        }
        if let Some(last_filter) = trailing_filter {
            block_entries.push(BlockEntry::new(last_filter, || {
                (DataType::Boolean, mapped.num_rows())
            }));
        }
        Ok(DataBlock::new(block_entries, mapped.num_rows()))
    }

    fn update_block(
        &self,
        mut data_block: DataBlock,
        expr: Expr,
        has_filter: bool,
    ) -> Result<DataBlock> {
        let mut predicates = eval_predicate(&data_block, &expr, &self.func_ctx)?;

        let (last_filter, origin_block) = if has_filter {
            let filter_entry = data_block.get_by_offset(data_block.num_columns() - 1);
            let old_filter = filter_entry.value().try_downcast().unwrap();
            // pop filter
            data_block.pop_columns(1);
            // has pop old filter
            let origin_block = data_block.clone();
            // add filter
            let (old_filter_not, _) =
                get_not(old_filter.clone(), &self.func_ctx, data_block.num_rows())?;

            let old_filter_not: Value<BooleanType> = old_filter_not.try_downcast().unwrap();

            let (res, _) = get_and(
                old_filter_not,
                predicates,
                &self.func_ctx,
                data_block.num_rows(),
            )?;

            data_block.add_value(res.clone(), DataType::Boolean);

            predicates = res.try_downcast().unwrap();
            let (last_filter, _) = get_or(
                old_filter,
                predicates,
                &self.func_ctx,
                data_block.num_rows(),
            )?;

            (last_filter, origin_block)
        } else {
            let origin_block = data_block.clone();
            let predicates = predicates.upcast();
            data_block.add_value(predicates.clone(), DataType::Boolean);
            (predicates, origin_block)
        };

        self.apply_update_map(&origin_block, data_block, Some(last_filter))
    }
}
