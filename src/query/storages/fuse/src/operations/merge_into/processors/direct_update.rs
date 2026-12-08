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
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RawExpr;
use databend_common_expression::RemoteExpr;
use databend_common_expression::type_check::check;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::physical_plans::MatchExpr;

pub(super) enum DirectColumnSource {
    Input(usize),
    Evaluated(usize),
}

pub(super) struct DirectUpdatePlan {
    update_exprs: Vec<Expr>,
    output_sources: Vec<DirectColumnSource>,
}

impl DirectUpdatePlan {
    pub(super) fn build(
        matched: &MatchExpr,
        field_index_of_input_schema: &HashMap<FieldIndex, usize>,
        output_field_indices: &[FieldIndex],
    ) -> Result<Self> {
        if matched.len() != 1 || matched[0].0.is_some() || matched[0].1.is_none() {
            return Err(ErrorCode::Internal(
                "direct_update_without_predicate requires a single unconditional update clause",
            ));
        }
        let update_lists = matched[0].1.as_ref().unwrap();
        let mut updated_map: HashMap<FieldIndex, DirectColumnSource> =
            HashMap::with_capacity(update_lists.len());
        let mut update_exprs = Vec::new();
        for (field_index, remote_expr) in update_lists {
            if let RemoteExpr::ColumnRef { id, .. } = remote_expr {
                updated_map.insert(*field_index, DirectColumnSource::Input(*id));
            } else {
                let eval_pos = update_exprs.len();
                update_exprs.push(remote_expr.as_expr(&BUILTIN_FUNCTIONS));
                updated_map.insert(*field_index, DirectColumnSource::Evaluated(eval_pos));
            }
        }
        let mut output_sources = Vec::with_capacity(output_field_indices.len());
        for &field_index in output_field_indices {
            if let Some(src) = updated_map.remove(&field_index) {
                output_sources.push(src);
            } else {
                let input_pos = *field_index_of_input_schema.get(&field_index).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "missing preserved target field index {field_index} in direct update input schema"
                    ))
                })?;
                output_sources.push(DirectColumnSource::Input(input_pos));
            }
        }
        Ok(Self {
            update_exprs,
            output_sources,
        })
    }

    pub(super) fn try_into_input_projections(&self) -> Option<Vec<usize>> {
        if !self.update_exprs.is_empty() {
            return None;
        }
        let mut projections = Vec::with_capacity(self.output_sources.len());
        for src in &self.output_sources {
            match src {
                DirectColumnSource::Input(pos) => projections.push(*pos),
                DirectColumnSource::Evaluated(_) => unreachable!(),
            }
        }
        Some(projections)
    }

    pub(super) fn execute(
        &self,
        func_ctx: &FunctionContext,
        current_block: &DataBlock,
    ) -> Result<DataBlock> {
        let orig_cols = current_block.num_columns();
        let eval_op = BlockOperator::Map {
            exprs: self.update_exprs.clone(),
            projections: Some((orig_cols..orig_cols + self.update_exprs.len()).collect()),
        };
        let eval_block = eval_op.execute(func_ctx, current_block.clone())?;
        let mut entries = Vec::with_capacity(self.output_sources.len());
        for src in &self.output_sources {
            match src {
                DirectColumnSource::Input(pos) => {
                    entries.push(current_block.get_by_offset(*pos).clone());
                }
                DirectColumnSource::Evaluated(pos) => {
                    entries.push(eval_block.get_by_offset(*pos).clone());
                }
            }
        }
        Ok(DataBlock::new(entries, current_block.num_rows()))
    }
}

/// Aligns `current_block` column types to `target_table_schema`.
///
/// For `MERGE INTO` updates, the outer-join hash table may wrap preserved non-null target
/// columns as `Nullable(T)`. Skips `Map` completely when every column already matches the
/// target schema, and casts only mismatched columns otherwise.
pub(super) fn cast_block_to_target_schema(
    func_ctx: &FunctionContext,
    target_table_schema: &DataSchemaRef,
    current_block: DataBlock,
) -> Result<DataBlock> {
    let current_columns = current_block.columns();
    assert_eq!(
        target_table_schema.fields.len(),
        current_columns.len(),
        "target table columns and current columns length mismatch"
    );
    let mut cast_indices = Vec::new();
    let mut cast_exprs = Vec::new();
    for (idx, col) in current_columns.iter().enumerate() {
        let dest_type = target_table_schema.fields[idx].data_type();
        if col.data_type() != *dest_type {
            cast_indices.push(idx);
            cast_exprs.push(check(
                RawExpr::Cast {
                    span: None,
                    is_try: false,
                    expr: Box::new(RawExpr::ColumnRef {
                        span: None,
                        id: idx,
                        data_type: col.data_type(),
                        display_name: String::new(),
                    }),
                    dest_type: dest_type.clone(),
                },
                &BUILTIN_FUNCTIONS,
            )?);
        }
    }
    if cast_exprs.is_empty() {
        return Ok(current_block);
    }
    let orig_len = current_columns.len();
    let cast_operator = BlockOperator::Map {
        exprs: cast_exprs,
        projections: Some((orig_len..orig_len + cast_indices.len()).collect()),
    };
    let casted = cast_operator.execute(func_ctx, current_block.clone())?;
    let mut entries = current_block.columns().to_vec();
    for (pos, &col_idx) in cast_indices.iter().enumerate() {
        entries[col_idx] = casted.get_by_offset(pos).clone();
    }
    Ok(DataBlock::new(entries, current_block.num_rows()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;

    use super::*;

    fn col(id: usize, data_type: DataType) -> RemoteExpr<usize> {
        RemoteExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: format!("c{id}"),
        }
    }

    #[test]
    fn test_direct_update_plan_and_execute() -> Result<()> {
        let i64_ty = DataType::Number(NumberDataType::Int64);
        // All overwritten with ColumnRef -> pure input projections (no expression evaluation).
        let matched: MatchExpr = vec![(
            None,
            Some(vec![
                (0, col(2, i64_ty.clone())),
                (1, col(3, DataType::String)),
            ]),
        )];
        let plan = DirectUpdatePlan::build(&matched, &HashMap::new(), &[0, 1])?;
        assert_eq!(plan.try_into_input_projections(), Some(vec![2, 3]));

        // Partial update with cast expr + preserved col 0 at input 0.
        let cast_expr = RemoteExpr::Cast {
            span: None,
            is_try: false,
            expr: Box::new(col(2, DataType::Number(NumberDataType::Int32))),
            dest_type: i64_ty.clone(),
        };
        let matched: MatchExpr = vec![(
            None,
            Some(vec![(1, col(1, DataType::String)), (2, cast_expr)]),
        )];
        let plan = DirectUpdatePlan::build(&matched, &HashMap::from([(0, 0)]), &[0, 1, 2])?;
        assert!(plan.try_into_input_projections().is_none());
        assert_eq!(plan.update_exprs.len(), 1);
        assert!(matches!(
            plan.output_sources[0],
            DirectColumnSource::Input(0)
        ));
        assert!(matches!(
            plan.output_sources[1],
            DirectColumnSource::Input(1)
        ));
        assert!(matches!(
            plan.output_sources[2],
            DirectColumnSource::Evaluated(0)
        ));

        // Execute plan on a real block.
        let ctx = FunctionContext::default();
        let input_block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![100i64, 200]),
            StringType::from_data(vec!["a", "b"]),
            Int32Type::from_data(vec![7i32, 8]),
        ]);
        let out = plan.execute(&ctx, &input_block)?;
        assert_eq!(out.num_rows(), 2);
        assert_eq!(
            out.get_by_offset(0).as_column().unwrap(),
            &Int64Type::from_data(vec![100i64, 200])
        );
        assert_eq!(
            out.get_by_offset(1).as_column().unwrap(),
            &StringType::from_data(vec!["a", "b"])
        );
        assert_eq!(
            out.get_by_offset(2).as_column().unwrap(),
            &Int64Type::from_data(vec![7i64, 8])
        );

        // Reject invalid clause shapes & missing preserved column.
        let delete_only: MatchExpr = vec![(None, None)];
        assert!(DirectUpdatePlan::build(&delete_only, &HashMap::new(), &[0]).is_err());

        let guarded: MatchExpr = vec![(
            Some(col(0, DataType::Boolean)),
            Some(vec![(0, col(1, i64_ty.clone()))]),
        )];
        assert!(DirectUpdatePlan::build(&guarded, &HashMap::new(), &[0]).is_err());

        let missing_preserved: MatchExpr = vec![(None, Some(vec![(1, col(1, i64_ty))]))];
        assert!(DirectUpdatePlan::build(&missing_preserved, &HashMap::new(), &[0, 1]).is_err());

        // Skipping computed field index 1 (absent from field_index_of_input_schema) succeeds
        // and emits only non-computed fields [0, 2] in order.
        let with_computed: MatchExpr = vec![(None, Some(vec![(2, col(1, DataType::String))]))];
        let plan = DirectUpdatePlan::build(&with_computed, &HashMap::from([(0, 0)]), &[0, 2])?;
        assert_eq!(plan.try_into_input_projections(), Some(vec![0, 1]));
        Ok(())
    }

    #[test]
    fn test_cast_block_to_target_schema() -> Result<()> {
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let schema = Arc::new(DataSchema::new(vec![
            DataField::new("id", i64_ty.clone()),
            DataField::new("name", DataType::String),
            DataField::new("cnt", i64_ty.clone()),
        ]));
        let ctx = FunctionContext::default();

        // Exact schema match: zero-copy fast path.
        let exact = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1i64, 2]),
            StringType::from_data(vec!["a", "b"]),
            Int64Type::from_data(vec![10i64, 20]),
        ]);
        let r1 = cast_block_to_target_schema(&ctx, &schema, exact)?;
        assert_eq!(r1.num_rows(), 2);
        assert_eq!(r1.get_by_offset(0).data_type(), i64_ty);
        assert_eq!(r1.get_by_offset(1).data_type(), DataType::String);

        // Partial mismatch: casts only columns 1 (Nullable(String)->String) and 2 (Int32->Int64).
        let mixed = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1i64, 2]),
            StringType::from_data_with_validity(vec!["x", "y"], vec![true, true]),
            Int32Type::from_data(vec![7i32, 8]),
        ]);
        let r2 = cast_block_to_target_schema(&ctx, &schema, mixed)?;
        assert_eq!(r2.get_by_offset(0).data_type(), i64_ty);
        assert_eq!(r2.get_by_offset(1).data_type(), DataType::String);
        assert_eq!(r2.get_by_offset(2).data_type(), i64_ty);
        Ok(())
    }
}
