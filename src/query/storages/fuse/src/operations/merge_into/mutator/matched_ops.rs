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
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::select_if_then_else;
use databend_common_expression::types::Bitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::physical_plans::MatchExpr;

use super::clause_claim::ClauseClaim;
use super::clause_claim::claim_clause_rows;
use super::clause_claim::prepare_filter_expr;

fn expr_depends_on_other_rows(expr: &Expr) -> bool {
    match expr {
        Expr::Constant(_) | Expr::ColumnRef(_) => false,
        Expr::Cast(c) => expr_depends_on_other_rows(&c.expr),
        Expr::FunctionCall(c) => {
            BUILTIN_FUNCTIONS
                .get_property(&c.function.signature.name)
                .is_some_and(|p| p.depends_on_other_rows)
                || c.args.iter().any(expr_depends_on_other_rows)
        }
        Expr::LambdaFunctionCall(c) => {
            c.args.iter().any(expr_depends_on_other_rows)
                || expr_depends_on_other_rows(&c.lambda_expr)
        }
    }
}

enum ClauseAction {
    /// `WHEN MATCHED [AND cond] THEN DELETE`
    Delete,
    /// `WHEN MATCHED [AND cond] THEN UPDATE SET ...` as `(input_col_offset, rhs_expr)`.
    Update {
        assignments: Vec<(usize, Expr)>,
        row_independent: bool,
    },
}

struct CompiledClause {
    condition: Option<Expr>,
    action: ClauseAction,
}

enum UpdatedMask {
    None,
    Partial(Bitmap),
    All,
}

/// The matched clauses of a mutation, applied in clause order to blocks of matched rows.
///
/// Each row takes at most the first clause whose condition it satisfies. All conditions and
/// `UPDATE` RHS expressions evaluate strictly over the immutable before-image [`DataBlock`] with
/// [`Evaluator::partial_run`] masked to unclaimed / claimed rows, guaranteeing:
/// - True multi-clause short-circuiting without appending synthetic `_predicate` columns;
/// - Simultaneous assignment semantics (`SET a = b, b = a`);
/// - Intact predecessor rows for row-order-dependent functions such as `running_difference`.
pub struct MatchedOps {
    clauses: Vec<CompiledClause>,
    func_ctx: FunctionContext,
    row_id_idx: usize,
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
    pub fn create(
        func_ctx: &FunctionContext,
        row_id_idx: usize,
        matched: &MatchExpr,
        field_index_of_input_schema: HashMap<FieldIndex, usize>,
    ) -> Result<Self> {
        let mut clauses = Vec::with_capacity(matched.len());
        for (condition, update_list) in matched {
            let condition = condition
                .as_ref()
                .map(|expr| prepare_filter_expr(expr.as_expr(&BUILTIN_FUNCTIONS)))
                .transpose()?;
            let action = match update_list {
                None => ClauseAction::Delete,
                Some(updates) => {
                    let assignments = updates
                        .iter()
                        .map(|(field_idx, remote_expr)| {
                            let col_offset =
                                *field_index_of_input_schema.get(field_idx).ok_or_else(|| {
                                    ErrorCode::Internal(format!(
                                        "MatchedOps missing input slot for target field {field_idx}"
                                    ))
                                })?;
                            Ok((col_offset, remote_expr.as_expr(&BUILTIN_FUNCTIONS)))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let row_independent = !assignments
                        .iter()
                        .any(|(_, expr)| expr_depends_on_other_rows(expr));
                    ClauseAction::Update {
                        assignments,
                        row_independent,
                    }
                }
            };
            clauses.push(CompiledClause { condition, action });
        }
        Ok(Self {
            clauses,
            func_ctx: func_ctx.clone(),
            row_id_idx,
            field_index_of_input_schema,
        })
    }

    /// Whether no clause applies to matched rows (an insert-only MERGE).
    pub fn is_empty(&self) -> bool {
        self.clauses.is_empty()
    }

    /// The input position of the new value of `field_index` in [`MatchedOpsResult::updated`].
    pub fn value_position(&self, field_index: FieldIndex) -> usize {
        self.field_index_of_input_schema[&field_index]
    }

    pub fn apply(&self, block: DataBlock) -> Result<MatchedOpsResult> {
        let num_rows = block.num_rows();
        if num_rows == 0 || self.clauses.is_empty() {
            return Ok(MatchedOpsResult {
                delete_row_ids: Vec::new(),
                updated: DataBlock::empty(),
            });
        }

        let evaluator = Evaluator::new(&block, &self.func_ctx, &BUILTIN_FUNCTIONS);
        let mut options = EvaluateOptions::default();
        let mut unclaimed: Option<Bitmap> = None;
        let mut delete_row_ids = Vec::new();
        let mut patched_entries: Option<Vec<BlockEntry>> = None;
        let mut updated_mask = UpdatedMask::None;

        for (clause_idx, clause) in self.clauses.iter().enumerate() {
            let (claim, exhausted) = claim_clause_rows(
                &evaluator,
                clause.condition.as_ref(),
                &mut unclaimed,
                &mut options,
                num_rows,
            )?;

            match (&clause.action, claim) {
                (_, ClauseClaim::None) => {}
                (ClauseAction::Delete, ClauseClaim::All) => {
                    delete_row_ids.push(DataBlock::new(
                        vec![block.get_by_offset(self.row_id_idx).clone()],
                        num_rows,
                    ));
                }
                (ClauseAction::Delete, ClauseClaim::Partial(mask)) => {
                    let row_ids = DataBlock::new(
                        vec![block.get_by_offset(self.row_id_idx).clone()],
                        num_rows,
                    )
                    .filter_with_bitmap(&mask)?;
                    delete_row_ids.push(row_ids);
                }
                (ClauseAction::Update { assignments, .. }, ClauseClaim::All) => {
                    let entries = patched_entries.get_or_insert_with(|| block.columns().to_vec());
                    for (col_offset, expr) in assignments {
                        let val = evaluator.run(expr)?;
                        entries[*col_offset] =
                            BlockEntry::new(val, || (expr.data_type().clone(), num_rows));
                    }
                    updated_mask = UpdatedMask::All;
                }
                (
                    ClauseAction::Update {
                        assignments,
                        row_independent: true,
                    },
                    ClauseClaim::Partial(mask),
                ) if matches!(updated_mask, UpdatedMask::None)
                    && (exhausted || clause_idx + 1 == self.clauses.len()) =>
                {
                    let filtered = block.filter_with_bitmap(&mask)?;
                    let filtered_rows = filtered.num_rows();
                    let filtered_eval =
                        Evaluator::new(&filtered, &self.func_ctx, &BUILTIN_FUNCTIONS);
                    let mut entries = filtered.columns().to_vec();
                    for (col_offset, expr) in assignments {
                        let val = filtered_eval.run(expr)?;
                        entries[*col_offset] =
                            BlockEntry::new(val, || (expr.data_type().clone(), filtered_rows));
                    }
                    return Ok(MatchedOpsResult {
                        delete_row_ids,
                        updated: DataBlock::new(entries, filtered_rows),
                    });
                }
                (ClauseAction::Update { assignments, .. }, ClauseClaim::Partial(mask)) => {
                    let entries = patched_entries.get_or_insert_with(|| block.columns().to_vec());
                    for (col_offset, expr) in assignments {
                        let then_val =
                            evaluator.partial_run(expr, Some(mask.clone()), &mut options, false)?;
                        let target_type = expr.data_type();
                        let entry_type = entries[*col_offset].data_type();
                        let else_val = if &entry_type == target_type {
                            entries[*col_offset].value()
                        } else if entry_type.is_null() {
                            Value::Scalar(Scalar::default_value(target_type))
                        } else {
                            return Err(ErrorCode::Internal(format!(
                                "MatchedOps slot {col_offset} type {entry_type} does not match RHS type {target_type}"
                            )));
                        };
                        let merged = select_if_then_else(&mask, &then_val, &else_val, target_type);
                        entries[*col_offset] = BlockEntry::Column(merged);
                    }
                    updated_mask = match updated_mask {
                        UpdatedMask::None => UpdatedMask::Partial(mask),
                        UpdatedMask::Partial(prev) => {
                            let union = &prev | &mask;
                            if union.null_count() == 0 {
                                UpdatedMask::All
                            } else {
                                UpdatedMask::Partial(union)
                            }
                        }
                        UpdatedMask::All => UpdatedMask::All,
                    };
                }
            }

            if exhausted {
                break;
            }
        }

        let updated = match (updated_mask, patched_entries) {
            (UpdatedMask::None, _) | (_, None) => DataBlock::empty(),
            (UpdatedMask::All, Some(entries)) => DataBlock::new(entries, num_rows),
            (UpdatedMask::Partial(mask), Some(entries)) => {
                DataBlock::new(entries, num_rows).filter_with_bitmap(&mask)?
            }
        };

        Ok(MatchedOpsResult {
            delete_row_ids,
            updated,
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::RawExpr;
    use databend_common_expression::RemoteExpr;
    use databend_common_expression::type_check::check;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::UInt64Type;

    use super::*;

    fn int32_dt() -> DataType {
        DataType::Number(NumberDataType::Int32)
    }

    fn col_ref(id: usize, name: &str, data_type: DataType) -> RawExpr {
        RawExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: name.to_string(),
        }
    }

    fn int32_lit(v: i32) -> RawExpr {
        RawExpr::Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(v)),
            data_type: None,
        }
    }

    fn fn_call(name: &str, args: Vec<RawExpr>) -> RawExpr {
        RawExpr::FunctionCall {
            span: None,
            name: name.to_string(),
            params: vec![],
            args,
        }
    }

    fn cast_to(expr: RawExpr, dest_type: DataType) -> RawExpr {
        RawExpr::Cast {
            span: None,
            is_try: false,
            expr: Box::new(expr),
            dest_type,
        }
    }

    fn compile_remote(raw: RawExpr) -> RemoteExpr {
        check(raw, &BUILTIN_FUNCTIONS).unwrap().as_remote_expr()
    }

    fn u64_col(block: &DataBlock, idx: usize) -> Vec<u64> {
        let col = block.get_by_offset(idx).to_column();
        UInt64Type::try_downcast_column(&col).unwrap().to_vec()
    }

    fn i32_col(block: &DataBlock, idx: usize) -> Vec<i32> {
        let col = block.get_by_offset(idx).to_column();
        Int32Type::try_downcast_column(&col).unwrap().to_vec()
    }

    fn i64_col(block: &DataBlock, idx: usize) -> Vec<i64> {
        let col = block.get_by_offset(idx).to_column();
        Int64Type::try_downcast_column(&col).unwrap().to_vec()
    }

    #[test]
    fn test_matched_ops_short_circuits_across_clauses_and_conjunctions() -> Result<()> {
        // Layout: col 0 = _row_id (UInt64), col 1 = flag (Int32), col 2 = denom (Int32), col 3 = target v (Int32).
        // Row 0: flag = 0, denom = 0 -> claimed by Clause 1 (DELETE), must NOT evaluate Clause 2/3 `100 DIV denom`.
        // Row 1: flag = 1, denom = 0 -> claimed by Clause 2 (UPDATE v = -1), must NOT evaluate Clause 3 `100 DIV denom`.
        // Row 2: flag = 2, denom = 0 -> reaches Clause 3 (`denom != 0 AND 100 DIV denom > 5`), short-circuits `AND` -> untouched!
        // Row 3: flag = 2, denom = 10 -> reaches Clause 3 (`10 != 0 AND 10 > 5`), updates `v = CAST(100 DIV denom AS Int32)` = 10.
        let dt = int32_dt();
        let div_expr = cast_to(
            fn_call("div", vec![int32_lit(100), col_ref(2, "denom", dt.clone())]),
            dt.clone(),
        );

        let clause1_cond = compile_remote(fn_call("eq", vec![
            col_ref(1, "flag", dt.clone()),
            int32_lit(0),
        ]));
        let clause2_cond = compile_remote(fn_call("eq", vec![
            col_ref(1, "flag", dt.clone()),
            int32_lit(1),
        ]));
        let clause3_cond = compile_remote(fn_call("and", vec![
            fn_call("noteq", vec![col_ref(2, "denom", dt.clone()), int32_lit(0)]),
            fn_call("gt", vec![div_expr.clone(), int32_lit(5)]),
        ]));

        let matched: MatchExpr = vec![
            (Some(clause1_cond), None),
            (
                Some(clause2_cond),
                Some(vec![(0, compile_remote(int32_lit(-1)))]),
            ),
            (
                Some(clause3_cond),
                Some(vec![(0, compile_remote(div_expr))]),
            ),
        ];
        let ops = MatchedOps::create(
            &FunctionContext::default(),
            0,
            &matched,
            HashMap::from([(0, 3)]),
        )?;

        let block = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![100, 101, 102, 103]).into(),
                Int32Type::from_data(vec![0, 1, 2, 2]).into(),
                Int32Type::from_data(vec![0, 0, 0, 10]).into(),
                Int32Type::from_data(vec![50, 60, 70, 80]).into(),
            ],
            4,
        );

        let res = ops.apply(block)?;
        assert_eq!(res.delete_row_ids.len(), 1);
        assert_eq!(u64_col(&res.delete_row_ids[0], 0), vec![100]);
        assert_eq!(u64_col(&res.updated, 0), vec![101, 103]);
        assert_eq!(i32_col(&res.updated, ops.value_position(0)), vec![-1, 10]);
        Ok(())
    }

    #[test]
    fn test_matched_ops_simultaneous_swap_and_immutable_before_image() -> Result<()> {
        // Layout: col 0 = _row_id, col 1 = target a (Int32), col 2 = target b (Int32).
        // Clause 1 (`a < b`): `SET a = b, b = a` (must swap using before-image, not set both to `b`).
        // Clause 2 (`a > 10`): `DELETE` (must test before-image `a`, and never touch rows claimed by Clause 1).
        let dt = int32_dt();
        let c1 = compile_remote(fn_call("lt", vec![
            col_ref(1, "a", dt.clone()),
            col_ref(2, "b", dt.clone()),
        ]));
        let c2 = compile_remote(fn_call("gt", vec![
            col_ref(1, "a", dt.clone()),
            int32_lit(10),
        ]));
        let matched: MatchExpr = vec![
            (
                Some(c1),
                Some(vec![
                    (0, compile_remote(col_ref(2, "b", dt.clone()))),
                    (1, compile_remote(col_ref(1, "a", dt.clone()))),
                ]),
            ),
            (Some(c2), None),
        ];
        let ops = MatchedOps::create(
            &FunctionContext::default(),
            0,
            &matched,
            HashMap::from([(0, 1), (1, 2)]),
        )?;

        // Row 0: (5, 20) -> Clause 1 swaps to (20, 5); even though after-image a=20 > 10, Clause 2 skips it!
        // Row 1: (30, 10) -> Clause 1 false, Clause 2 (`30 > 10`) deletes it!
        // Row 2: (8, 8) -> neither clause matches -> untouched!
        // Row 3: (12, 99) -> Clause 1 (`12 < 99`) swaps to (99, 12).
        let block = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![10, 11, 12, 13]).into(),
                Int32Type::from_data(vec![5, 30, 8, 12]).into(),
                Int32Type::from_data(vec![20, 10, 8, 99]).into(),
            ],
            4,
        );
        let res = ops.apply(block)?;
        assert_eq!(res.delete_row_ids.len(), 1);
        assert_eq!(u64_col(&res.delete_row_ids[0], 0), vec![11]);
        assert_eq!(u64_col(&res.updated, 0), vec![10, 13]);
        assert_eq!(i32_col(&res.updated, ops.value_position(0)), vec![20, 99]);
        assert_eq!(i32_col(&res.updated, ops.value_position(1)), vec![5, 12]);
        Ok(())
    }

    #[test]
    fn test_matched_ops_partial_column_updates_and_delete_preserve_row_order() -> Result<()> {
        // Layout: col 0 = _row_id, col 1 = op, col 2 = target a, col 3 = target b.
        // Clause 1 (`op = 1`): updates ONLY `a = a + 100` (`b` keeps stored value).
        // Clause 2 (`op = 2`): DELETE.
        // Clause 3 (`op = 3`): updates ONLY `b = b + 200` (`a` keeps stored value).
        let dt = int32_dt();
        let matched: MatchExpr = vec![
            (
                Some(compile_remote(fn_call("eq", vec![
                    col_ref(1, "op", dt.clone()),
                    int32_lit(1),
                ]))),
                Some(vec![(
                    0,
                    compile_remote(cast_to(
                        fn_call("plus", vec![col_ref(2, "a", dt.clone()), int32_lit(100)]),
                        dt.clone(),
                    )),
                )]),
            ),
            (
                Some(compile_remote(fn_call("eq", vec![
                    col_ref(1, "op", dt.clone()),
                    int32_lit(2),
                ]))),
                None,
            ),
            (
                Some(compile_remote(fn_call("eq", vec![
                    col_ref(1, "op", dt.clone()),
                    int32_lit(3),
                ]))),
                Some(vec![(
                    1,
                    compile_remote(cast_to(
                        fn_call("plus", vec![col_ref(3, "b", dt.clone()), int32_lit(200)]),
                        dt.clone(),
                    )),
                )]),
            ),
        ];
        let ops = MatchedOps::create(
            &FunctionContext::default(),
            0,
            &matched,
            HashMap::from([(0, 2), (1, 3)]),
        )?;

        // Interleaved ops across 5 rows: [op=3, op=0 (untouched), op=1, op=2 (deleted), op=3].
        let block = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![1, 2, 3, 4, 5]).into(),
                Int32Type::from_data(vec![3, 0, 1, 2, 3]).into(),
                Int32Type::from_data(vec![10, 20, 30, 40, 50]).into(),
                Int32Type::from_data(vec![1, 2, 3, 4, 5]).into(),
            ],
            5,
        );
        let res = ops.apply(block)?;
        assert_eq!(res.delete_row_ids.len(), 1);
        assert_eq!(u64_col(&res.delete_row_ids[0], 0), vec![4]);
        // Updated rows preserve original input order [row 0, row 2, row 4] = _row_id [1, 3, 5].
        assert_eq!(u64_col(&res.updated, 0), vec![1, 3, 5]);
        assert_eq!(i32_col(&res.updated, ops.value_position(0)), vec![
            10, 130, 50
        ]);
        assert_eq!(i32_col(&res.updated, ops.value_position(1)), vec![
            201, 3, 205
        ]);
        Ok(())
    }

    #[test]
    fn test_matched_ops_running_difference_preserves_predecessors() -> Result<()> {
        // Layout: col 0 = _row_id, col 1 = pick (Int32), col 2 = val (Int32), col 3 = diff (Int64).
        // `running_difference(val)` depends on predecessor rows in the input block:
        // for val = [10, 25, 60, 65], full-block running_difference is [0, 15, 35, 5].
        // Selecting rows 1 and 3 (`pick = 1`) must yield [15, 5], NOT [0, 40] (which slicing
        // rows [25, 65] before evaluation would wrongly produce).
        let int32 = int32_dt();
        let int64 = DataType::Number(NumberDataType::Int64);
        let cond = compile_remote(fn_call("eq", vec![
            col_ref(1, "pick", int32.clone()),
            int32_lit(1),
        ]));
        let rhs = compile_remote(cast_to(
            fn_call("running_difference", vec![col_ref(2, "val", int32)]),
            int64,
        ));
        let matched: MatchExpr = vec![(Some(cond), Some(vec![(0, rhs)]))];
        let ops = MatchedOps::create(
            &FunctionContext::default(),
            0,
            &matched,
            HashMap::from([(0, 3)]),
        )?;

        let block = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![1, 2, 3, 4]).into(),
                Int32Type::from_data(vec![0, 1, 0, 1]).into(),
                Int32Type::from_data(vec![10, 25, 60, 65]).into(),
                Int64Type::from_data(vec![-1, -1, -1, -1]).into(),
            ],
            4,
        );
        let res = ops.apply(block)?;
        assert_eq!(u64_col(&res.updated, 0), vec![2, 4]);
        assert_eq!(i64_col(&res.updated, ops.value_position(0)), vec![15, 5]);
        Ok(())
    }

    #[test]
    fn test_matched_ops_null_placeholder_for_unread_overwritten_slot() -> Result<()> {
        // When an assigned target column is never read by any condition or RHS and is overwritten
        // by every UPDATE clause, `EvaluatedPatchDelta` can supply a zero-IO `DataType::Null`
        // constant placeholder at its slot. Verify multi-clause partial updates merge cleanly.
        let dt = int32_dt();
        let matched: MatchExpr = vec![
            (
                Some(compile_remote(fn_call("eq", vec![
                    col_ref(1, "op", dt.clone()),
                    int32_lit(1),
                ]))),
                Some(vec![(0, compile_remote(int32_lit(100)))]),
            ),
            (
                Some(compile_remote(fn_call("eq", vec![
                    col_ref(1, "op", dt.clone()),
                    int32_lit(2),
                ]))),
                Some(vec![(0, compile_remote(int32_lit(200)))]),
            ),
        ];
        let ops = MatchedOps::create(
            &FunctionContext::default(),
            0,
            &matched,
            HashMap::from([(0, 2)]),
        )?;

        let block = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![10, 11, 12, 13]).into(),
                Int32Type::from_data(vec![2, 0, 1, 2]).into(),
                BlockEntry::new_const_column(DataType::Null, Scalar::Null, 4),
            ],
            4,
        );
        let res = ops.apply(block)?;
        assert_eq!(u64_col(&res.updated, 0), vec![10, 12, 13]);
        assert_eq!(i32_col(&res.updated, ops.value_position(0)), vec![
            200, 100, 200
        ]);
        Ok(())
    }

    #[test]
    fn test_matched_ops_negated_or_short_circuits_div_by_zero_and_nulls() -> Result<()> {
        // Multi-clause MERGE with negated disjunction followed by unconditional DELETE:
        //   Clause 0: WHEN MATCHED AND NOT (denom = 0 OR 100 DIV denom > 5) THEN UPDATE SET v = 100 DIV denom
        //   Clause 1: WHEN MATCHED THEN DELETE
        // For denom = [Some(0), Some(5), Some(50), None]:
        //   - row 0 (denom = 0): `denom = 0` is TRUE -> NOT (...) short-circuits `100 DIV 0`, falls through to DELETE;
        //   - row 1 (denom = 5): `100 DIV 5 = 20 > 5` is TRUE -> NOT (...) is FALSE, falls through to DELETE;
        //   - row 2 (denom = 50): `100 DIV 50 = 2 > 5` is FALSE -> NOT (...) is TRUE, UPDATE sets v = 2;
        //   - row 3 (denom = NULL): `NOT (NULL OR NULL) = NULL` -> treated as FALSE, falls through to DELETE.
        let null_i32 = DataType::Nullable(Box::new(int32_dt()));
        let cond0 = compile_remote(fn_call("not", vec![fn_call("or", vec![
            fn_call("eq", vec![
                col_ref(1, "denom", null_i32.clone()),
                int32_lit(0),
            ]),
            fn_call("gt", vec![
                fn_call("div", vec![
                    int32_lit(100),
                    col_ref(1, "denom", null_i32.clone()),
                ]),
                int32_lit(5),
            ]),
        ])]));
        let rhs0 = compile_remote(cast_to(
            fn_call("div", vec![int32_lit(100), col_ref(1, "denom", null_i32)]),
            DataType::Nullable(Box::new(int32_dt())),
        ));
        let matched: MatchExpr = vec![(Some(cond0), Some(vec![(0, rhs0)])), (None, None)];
        let ops = MatchedOps::create(
            &FunctionContext::default(),
            0,
            &matched,
            HashMap::from([(0, 2)]),
        )?;

        let block = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![101, 102, 103, 104]).into(),
                Int32Type::from_opt_data(vec![Some(0), Some(5), Some(50), None]).into(),
                Int32Type::from_opt_data(vec![Some(9), Some(9), Some(9), Some(9)]).into(),
            ],
            4,
        );
        let res = ops.apply(block)?;
        assert_eq!(res.delete_row_ids.len(), 1);
        assert_eq!(u64_col(&res.delete_row_ids[0], 0), vec![101, 102, 104]);
        assert_eq!(u64_col(&res.updated, 0), vec![103]);
        let v_col = res
            .updated
            .get_by_offset(ops.value_position(0))
            .to_column()
            .remove_nullable();
        let vals: Vec<i32> = Int32Type::try_downcast_column(&v_col)
            .unwrap()
            .iter()
            .copied()
            .collect();
        assert_eq!(vals, vec![2]);
        Ok(())
    }
}
