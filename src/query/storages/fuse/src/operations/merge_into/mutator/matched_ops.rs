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
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Value;
use databend_common_expression::types::BooleanType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::physical_plans::MatchExpr;

use super::DeleteByExprMutator;
use super::UpdateByExprMutator;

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
