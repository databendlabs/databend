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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Value;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::executor::physical_plans::MatchExpr;

use super::DeleteByExprMutator;
use super::UpdateByExprMutator;
use super::utils::eval_predicate;

enum MatchedOp {
    Update(UpdateByExprMutator),
    Delete(DeleteByExprMutator),
}

/// The matched clauses of a mutation, applied in clause order to blocks of matched rows. Each
/// row takes the first clause whose condition it satisfies.
pub struct MatchedOps {
    ops: Vec<MatchedOp>,
    /// Set when a single unconditional UPDATE assigns plain columns: maps each assigned field to
    /// the input position of its new value. No clause is evaluated then.
    column_only: Option<HashMap<FieldIndex, usize>>,
    /// Field of `schema_with_stream()` -> input position of its current value.
    field_index_of_input_schema: HashMap<FieldIndex, usize>,
}

pub struct MatchedOpsResult {
    /// The `_row_id` blocks of the rows each DELETE clause deleted, if any.
    pub delete_row_ids: Vec<DataBlock>,
    /// The updated rows, in the input layout. The new value of a field is at
    /// [`MatchedOps::value_position`].
    pub updated: DataBlock,
}

impl MatchedOps {
    pub fn try_create(
        func_ctx: &FunctionContext,
        row_id_idx: usize,
        matched: &MatchExpr,
        field_index_of_input_schema: HashMap<FieldIndex, usize>,
        input_num_fields: usize,
        target_build_optimization: bool,
        can_try_update_column_only: bool,
    ) -> Result<Self> {
        let column_only = if can_try_update_column_only {
            Self::try_update_column_only(matched)
        } else {
            None
        };

        let mut ops = Vec::new();
        if column_only.is_none() {
            for (condition, update_list) in matched {
                let filter = condition
                    .as_ref()
                    .map(|expr| expr.as_expr(&BUILTIN_FUNCTIONS));
                match update_list {
                    None => ops.push(MatchedOp::Delete(DeleteByExprMutator::create(
                        filter,
                        func_ctx.clone(),
                        row_id_idx,
                        input_num_fields,
                        target_build_optimization,
                    ))),
                    Some(update_list) => ops.push(MatchedOp::Update(UpdateByExprMutator::create(
                        filter,
                        func_ctx.clone(),
                        field_index_of_input_schema.clone(),
                        update_list.clone(),
                        input_num_fields,
                    ))),
                }
            }
        }

        Ok(Self {
            ops,
            column_only,
            field_index_of_input_schema,
        })
    }

    /// Maps each assigned field to the input column it is set to, if the only clause is an
    /// unconditional UPDATE whose values are plain columns.
    fn try_update_column_only(matched: &MatchExpr) -> Option<HashMap<FieldIndex, usize>> {
        assert_eq!(matched.len(), 1);
        let (condition, update_list) = &matched[0];
        // there is no condition
        assert!(condition.is_none());
        // it's update not delete.
        let update_list = update_list.as_ref().unwrap();
        let mut update_field_indexes = HashMap::with_capacity(update_list.len());
        for (field_index, expr) in update_list {
            let mut update_set_expr = if let RemoteExpr::FunctionCall { id, args, .. } = expr {
                assert_eq!(id.name(), "if");
                // the predicate is always true.
                &args[1]
            } else {
                unreachable!()
            };
            // in `generate_update_list` we will do `wrap_cast_expr` to cast `left` into dest_type,
            // but after that, we will do a `type_check` in `scalar.as_expr`, if the cast's dest_type
            // is the same, we will deref the `cast`.
            if let RemoteExpr::Cast { expr, .. } = update_set_expr {
                update_set_expr = expr.as_ref();
            }
            let RemoteExpr::ColumnRef { id, .. } = update_set_expr else {
                return None;
            };
            update_field_indexes.insert(*field_index, *id);
        }
        Some(update_field_indexes)
    }

    /// Whether no clause applies to matched rows (an insert-only MERGE).
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty() && self.column_only.is_none()
    }

    /// The input position of the new value of `field_index` in [`MatchedOpsResult::updated`].
    pub fn value_position(&self, field_index: FieldIndex) -> usize {
        self.column_only
            .as_ref()
            .and_then(|columns| columns.get(&field_index))
            .copied()
            .unwrap_or_else(|| self.field_index_of_input_schema[&field_index])
    }

    pub fn apply(&self, block: DataBlock) -> Result<MatchedOpsResult> {
        let mut delete_row_ids = Vec::new();
        if self.column_only.is_some() {
            return Ok(MatchedOpsResult {
                delete_row_ids,
                updated: block,
            });
        }

        let mut current_block = block;
        for op in &self.ops {
            match op {
                MatchedOp::Update(update_mutator) => {
                    current_block = update_mutator.update_by_expr(current_block)?;
                }
                MatchedOp::Delete(delete_mutator) => {
                    let (stage_block, row_ids) = delete_mutator.delete_by_expr(current_block)?;
                    if !row_ids.is_empty() {
                        delete_row_ids.push(row_ids);
                    }
                    if stage_block.is_empty() {
                        return Ok(MatchedOpsResult {
                            delete_row_ids,
                            updated: stage_block,
                        });
                    }
                    current_block = stage_block;
                }
            }
        }

        // The last column marks the rows some UPDATE clause took.
        let filter: Value<BooleanType> = current_block
            .get_by_offset(current_block.num_columns() - 1)
            .value()
            .try_downcast()
            .unwrap();
        let updated = current_block.filter_boolean_value(&filter)?;
        Ok(MatchedOpsResult {
            delete_row_ids,
            updated,
        })
    }
}

/// The matched clauses when the last one is the only UPDATE and its values are the assigned
/// expressions, not `if(condition, value, current value)`. The DELETE clauses take their rows
/// in order, then the UPDATE takes the rows its condition selects, and its values are
/// evaluated on those rows only: the rows an `if` evaluates its value branch on.
pub struct LastUpdateOps {
    deletes: Vec<Option<Expr>>,
    condition: Option<Expr>,
    /// The values that are not plain columns, appended to the input in this order.
    exprs: Vec<Expr>,
    /// Field of `schema_with_stream()` -> input position of its new value.
    positions: HashMap<FieldIndex, usize>,
    func_ctx: FunctionContext,
}

impl LastUpdateOps {
    pub fn try_create(
        func_ctx: &FunctionContext,
        matched: &MatchExpr,
        input_num_fields: usize,
    ) -> Result<Self> {
        let predicate = |condition: &Option<RemoteExpr>| {
            condition
                .as_ref()
                .map(|expr| cast_expr_to_non_null_boolean(expr.as_expr(&BUILTIN_FUNCTIONS)))
                .transpose()
        };
        let Some(((condition, Some(update_list)), deletes)) = matched.split_last() else {
            return Err(ErrorCode::Internal(
                "in-place update: the last matched clause is not an UPDATE",
            ));
        };
        let deletes = deletes
            .iter()
            .map(|(condition, update_list)| match update_list {
                None => predicate(condition),
                Some(_) => Err(ErrorCode::Internal(
                    "in-place update: an UPDATE clause before the last one",
                )),
            })
            .collect::<Result<_>>()?;
        let mut exprs = Vec::new();
        let mut positions = HashMap::with_capacity(update_list.len());
        for (field, expr) in update_list {
            // As in the column-only mode of `MatchedOps`: the patch casts the value to the
            // stored type. A TRY_CAST is evaluated.
            let column = match expr {
                RemoteExpr::Cast {
                    is_try: false,
                    expr,
                    ..
                } => expr.as_ref(),
                expr => expr,
            };
            let position = match column {
                RemoteExpr::ColumnRef { id, .. } => *id,
                _ => {
                    exprs.push(expr.as_expr(&BUILTIN_FUNCTIONS));
                    input_num_fields + exprs.len() - 1
                }
            };
            positions.insert(*field, position);
        }
        Ok(Self {
            deletes,
            condition: predicate(condition)?,
            exprs,
            positions,
            func_ctx: func_ctx.clone(),
        })
    }

    /// The input position of the new value of `field_index` in [`MatchedOpsResult::updated`].
    pub fn value_position(&self, field_index: FieldIndex) -> usize {
        self.positions[&field_index]
    }

    pub fn apply(&self, mut block: DataBlock) -> Result<MatchedOpsResult> {
        let mut delete_row_ids = Vec::new();
        let row_ids = |block: &DataBlock| {
            DataBlock::new(vec![block.get_by_offset(0).clone()], block.num_rows())
        };
        for condition in &self.deletes {
            let Some(condition) = condition else {
                delete_row_ids.push(row_ids(&block));
                return Ok(MatchedOpsResult {
                    delete_row_ids,
                    updated: DataBlock::empty(),
                });
            };
            let selected = self.select(&block, condition)?;
            let deleted = block.clone().filter_with_bitmap(&selected)?;
            if !deleted.is_empty() {
                delete_row_ids.push(row_ids(&deleted));
            }
            block = block.filter_with_bitmap(&!&selected)?;
        }
        if let Some(condition) = &self.condition {
            let selected = self.select(&block, condition)?;
            block = block.filter_with_bitmap(&selected)?;
        }
        if !block.is_empty() && !self.exprs.is_empty() {
            let evaluator = Evaluator::new(&block, &self.func_ctx, &BUILTIN_FUNCTIONS);
            let values = self
                .exprs
                .iter()
                .map(|expr| {
                    let value = evaluator.run(expr)?;
                    Ok(BlockEntry::new(value, || {
                        (expr.data_type().clone(), block.num_rows())
                    }))
                })
                .collect::<Result<Vec<_>>>()?;
            for value in values {
                block.add_entry(value);
            }
        }
        Ok(MatchedOpsResult {
            delete_row_ids,
            updated: block,
        })
    }

    fn select(&self, block: &DataBlock, condition: &Expr) -> Result<Bitmap> {
        let Value::Column(selected) = eval_predicate(block, condition, &self.func_ctx)? else {
            unreachable!("eval_predicate returns a column")
        };
        Ok(selected)
    }
}
