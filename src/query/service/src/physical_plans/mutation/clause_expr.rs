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

//! Compilation of `WHEN MATCHED` / `WHEN NOT MATCHED` / scalar clause expressions into typed
//! `RemoteExpr` descriptors shared by `MutationInPlace`, copy-on-write `Mutation`, and
//! `ColumnMutation`.

use std::borrow::Cow;
use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::ScalarExpr;
use databend_common_sql::executor::physical_plans::MatchExpr;
use databend_common_sql::plans::MatchedEvaluator;
use databend_common_sql::plans::UnmatchedEvaluator;
use databend_common_storages_fuse::operations::UnMatchedExprs;

use crate::physical_plans::PhysicalPlanBuilder;

impl PhysicalPlanBuilder {
    /// Compiles `WHEN MATCHED` clauses directly against `eval_schema` without any synthetic
    /// `_predicate` column or `if(_predicate, rhs, target_col)` wrapper.
    ///
    /// When `direct_unconditional` is true (single unconditional/pre-filtered update), each RHS
    /// casts directly to the target field's table-schema type; otherwise it casts to the target
    /// slot's type in `eval_schema` so multi-clause partial updates merge homogeneously before
    /// final stored-type casting.
    pub(super) fn compile_matched_exprs(
        &self,
        schema_with_stream: &TableSchema,
        matched_evaluators: &[MatchedEvaluator],
        field_index_of_eval_schema: &HashMap<FieldIndex, usize>,
        eval_schema: &DataSchemaRef,
        single_matched_pre_filtered: bool,
        direct_unconditional: bool,
    ) -> Result<MatchExpr> {
        let func_ctx = self.ctx.get_function_context()?;
        let mut matched = Vec::with_capacity(matched_evaluators.len());
        for evaluator in matched_evaluators {
            let condition = if single_matched_pre_filtered {
                None
            } else {
                evaluator
                    .condition
                    .as_ref()
                    .map(|cond| self.scalar_expr_to_remote_expr(cond, eval_schema.clone()))
                    .transpose()?
            };
            let Some(update_list) = &evaluator.update else {
                matched.push((condition, None));
                continue;
            };
            let mut compiled_updates = Vec::with_capacity(update_list.len());
            for (&field_index, scalar) in update_list {
                let dest_type = if direct_unconditional {
                    DataType::from(schema_with_stream.field(field_index).data_type())
                } else {
                    let &slot_offset =
                        field_index_of_eval_schema
                            .get(&field_index)
                            .ok_or_else(|| {
                                ErrorCode::Internal(format!(
                                    "missing target field {field_index} in matched eval schema"
                                ))
                            })?;
                    eval_schema.field(slot_offset).data_type().clone()
                };
                let mut expr = scalar.type_check_in(eval_schema.as_ref())?;
                if expr.data_type() != &dest_type {
                    expr = check_cast(None, false, expr, &dest_type, &BUILTIN_FUNCTIONS)?;
                }
                let (expr, _) =
                    ConstantFolder::fold(Cow::Owned(expr), &func_ctx, &BUILTIN_FUNCTIONS);
                compiled_updates.push((field_index, expr.as_remote_expr()));
            }
            matched.push((condition, Some(compiled_updates)));
        }
        Ok(matched)
    }

    /// Compiles `WHEN NOT MATCHED` insert clauses against `unmatched_schema`.
    pub(super) fn compile_unmatched_exprs(
        &self,
        unmatched_evaluators: &[UnmatchedEvaluator],
        unmatched_schema: &DataSchemaRef,
    ) -> Result<UnMatchedExprs> {
        let to_remote =
            |expr: &ScalarExpr| self.scalar_expr_to_remote_expr(expr, unmatched_schema.clone());
        unmatched_evaluators
            .iter()
            .map(|evaluator| {
                let condition = evaluator.condition.as_ref().map(to_remote).transpose()?;
                let values = evaluator
                    .values
                    .iter()
                    .map(to_remote)
                    .collect::<Result<Vec<_>>>()?;
                Ok((evaluator.source_schema.clone(), condition, values))
            })
            .collect()
    }

    pub(crate) fn scalar_expr_to_remote_expr(
        &self,
        scalar_expr: &ScalarExpr,
        schema: DataSchemaRef,
    ) -> Result<RemoteExpr> {
        let scalar_expr = scalar_expr.type_check_in(schema.as_ref())?;
        let (folded, _) = ConstantFolder::fold(
            Cow::Owned(scalar_expr),
            &self.ctx.get_function_context()?,
            &BUILTIN_FUNCTIONS,
        );
        Ok(folded.as_remote_expr())
    }
}
