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

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashMap;

use databend_common_exception::Result;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataSchema;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::MetadataRef;
use databend_common_sql::Symbol;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::plans::MatchedEvaluator;

const MAX_EAGER_GUARD_TARGET_COLS: usize = 8;

pub(super) fn all_matched_clauses_guarded(
    strategy: &MutationStrategy,
    matched_evaluators: &[MatchedEvaluator],
) -> bool {
    matches!(
        strategy,
        MutationStrategy::MatchedOnly | MutationStrategy::MixedMatched
    ) && !matched_evaluators.is_empty()
        && matched_evaluators.iter().all(|e| e.condition.is_some())
}

/// Guard-Before-RowFetch: when every `WHEN MATCHED` clause has a guard condition referencing
/// only a small number of compact target columns (e.g. `S.tx_id >= P.tx_id`), scan those narrow
/// target guard columns eagerly so stale matched rows can be dropped before `RowFetch` fetches
/// wide target blocks.
pub(super) fn extend_required_eager_guard_columns(
    metadata: &MetadataRef,
    target_table_index: usize,
    matched_evaluators: &[MatchedEvaluator],
    required: &mut ColumnSet,
) {
    let mut guard_cols = BTreeSet::new();
    for evaluator in matched_evaluators {
        if let Some(cond) = &evaluator.condition {
            cond.collect_used_columns(&mut guard_cols);
        }
    }
    let (extra_target_cols, all_compact) = {
        let meta_guard = metadata.read();
        let mut count = 0usize;
        let mut compact = true;
        for col in &guard_cols {
            if !required.contains(col)
                && let ColumnEntry::BaseTableColumn(c) = meta_guard.column(*col)
                && c.table_index == target_table_index
            {
                count += 1;
                if !is_compact_guard_type(&DataType::from(&c.data_type)) {
                    compact = false;
                }
            }
        }
        (count, compact)
    };
    if all_compact && extra_target_cols <= MAX_EAGER_GUARD_TARGET_COLS {
        required.extend(guard_cols);
    }
}

pub(super) fn is_compact_guard_type(data_type: &DataType) -> bool {
    matches!(
        data_type.remove_nullable(),
        DataType::Boolean
            | DataType::Number(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::Decimal(_)
    )
}

pub(super) fn build_matched_pre_filter(
    func_ctx: &FunctionContext,
    matched_evaluators: &[MatchedEvaluator],
    input_schema: &DataSchema,
) -> Result<Option<RemoteExpr>> {
    if matched_evaluators.is_empty() || matched_evaluators.iter().any(|e| e.condition.is_none()) {
        return Ok(None);
    }
    // When multiple WHEN MATCHED clauses exist, the pre-filter evaluates their disjunction
    // before RowFetch and MatchedSplitProcessor evaluates each clause condition again after
    // RowFetch. Require deterministic conditions so repeated evaluation is semantically exact,
    // and combine guards with short-circuiting `or_filters` so later guards never evaluate rows
    // already handled by an earlier WHEN MATCHED clause.
    let multi_clause = matched_evaluators.len() > 1;
    let mut cond_exprs = Vec::with_capacity(matched_evaluators.len());
    for evaluator in matched_evaluators {
        let cond = evaluator.condition.as_ref().unwrap();
        if multi_clause && !cond.is_deterministic() {
            return Ok(None);
        }
        let mut used = BTreeSet::new();
        cond.collect_used_columns(&mut used);
        if used
            .iter()
            .any(|col| !input_schema.has_field(&col.to_string()))
        {
            return Ok(None);
        }
        let expr = cond.type_check_in(input_schema)?;
        cond_exprs.push(cast_expr_to_non_null_boolean(expr)?);
    }
    let combined = match cond_exprs.len() {
        0 => return Ok(None),
        1 => cond_exprs.into_iter().next().unwrap(),
        _ => check_function(None, "or_filters", &[], cond_exprs, &BUILTIN_FUNCTIONS)?,
    };
    let (folded, _) = ConstantFolder::fold(Cow::Owned(combined), func_ctx, &BUILTIN_FUNCTIONS);
    Ok(Some(folded.as_remote_expr()))
}

/// Returns target field indices for all computed columns (`STORED` and `VIRTUAL`).
///
/// In `MERGE INTO`, `MatchedSplitProcessor` emits only non-computed target columns and
/// `TransformAddComputedColumns` unconditionally recomputes every `STORED` generated column
/// from the updated non-computed row. Therefore computed columns do not need to be fetched
/// by `RowFetch` unless explicitly referenced by a `WHEN MATCHED` condition or `UPDATE` RHS.
pub(super) fn computed_field_indices(table_schema: &TableSchema) -> BTreeSet<FieldIndex> {
    table_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.computed_expr().is_some())
        .map(|(idx, _)| idx)
        .collect()
}

pub(super) fn collect_needed_lazy_columns(
    matched_evaluators: &[MatchedEvaluator],
    field_index_map: &HashMap<FieldIndex, String>,
    computed_fields: &BTreeSet<FieldIndex>,
    has_pre_row_fetch_guard: bool,
    direct_update_without_predicate: bool,
) -> ColumnSet {
    let mut needed = BTreeSet::new();
    for evaluator in matched_evaluators {
        if !has_pre_row_fetch_guard && let Some(cond) = &evaluator.condition {
            cond.collect_used_columns(&mut needed);
        }
        if let Some(update_list) = &evaluator.update {
            for rhs in update_list.values() {
                rhs.collect_used_columns(&mut needed);
            }
        }
    }
    if matched_evaluators.iter().any(|e| e.update.is_some()) {
        let direct_overwritten = if direct_update_without_predicate {
            matched_evaluators[0].update.as_ref()
        } else {
            None
        };
        for (field_idx, col_name) in field_index_map {
            // STORED/VIRTUAL generated columns are recomputed downstream by
            // `TransformAddComputedColumns`, so skip them unless explicitly referenced above.
            if computed_fields.contains(field_idx) {
                continue;
            }
            if direct_overwritten.is_some_and(|updates| updates.contains_key(field_idx)) {
                continue;
            }
            if let Ok(sym_id) = col_name.parse::<usize>() {
                needed.insert(Symbol::new(sym_id));
            }
        }
    }
    needed
}

/// Prunes lazy target columns to ONLY those actually needed after pre-filtering:
/// - columns in matched conditions (only if not already pre-filtered before RowFetch)
/// - columns referenced by matched UPDATE RHS expressions
/// - preserved non-computed target columns in `field_index_map` that are NOT unconditionally
///   overwritten (computed `STORED`/`VIRTUAL` columns are recomputed downstream)
///
/// For full-overwrite MERGE UPDATE (e.g. all non-computed columns assigned from source) or
/// DELETE-only MERGE, the returned set shrinks to `None` and `RowFetch` is eliminated completely.
pub(super) fn prune_lazy_columns(
    raw_lazy_columns: Option<ColumnSet>,
    matched_evaluators: &[MatchedEvaluator],
    field_index_map: &HashMap<FieldIndex, String>,
    computed_fields: &BTreeSet<FieldIndex>,
    mutation_input_schema: &DataSchema,
    has_pre_row_fetch_guard: bool,
    direct_update_without_predicate: bool,
) -> Option<ColumnSet> {
    raw_lazy_columns.and_then(|cols| {
        let needed = collect_needed_lazy_columns(
            matched_evaluators,
            field_index_map,
            computed_fields,
            has_pre_row_fetch_guard,
            direct_update_without_predicate,
        );
        let filtered: ColumnSet = cols
            .into_iter()
            .filter(|idx| {
                needed.contains(idx) && !mutation_input_schema.has_field(&idx.to_string())
            })
            .collect();
        (!filtered.is_empty()).then_some(filtered)
    })
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataField;
    use databend_common_expression::Evaluator;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::Value;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_sql::ColumnBindingBuilder;
    use databend_common_sql::ScalarExpr;
    use databend_common_sql::Visibility;
    use databend_common_sql::plans::BoundColumnRef;
    use databend_common_sql::plans::ConstantExpr;
    use databend_common_sql::plans::FunctionCall;

    use super::*;

    fn col_ref(sym: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{sym}"),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    #[test]
    fn test_all_matched_clauses_guarded() {
        let guarded = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: None,
        }];
        let mixed_unguarded = vec![
            MatchedEvaluator {
                condition: Some(col_ref(10, DataType::Boolean)),
                update: None,
            },
            MatchedEvaluator {
                condition: None,
                update: None,
            },
        ];

        assert!(all_matched_clauses_guarded(
            &MutationStrategy::MatchedOnly,
            &guarded
        ));
        assert!(all_matched_clauses_guarded(
            &MutationStrategy::MixedMatched,
            &guarded
        ));
        assert!(!all_matched_clauses_guarded(
            &MutationStrategy::NotMatchedOnly,
            &guarded
        ));
        assert!(!all_matched_clauses_guarded(
            &MutationStrategy::MatchedOnly,
            &[]
        ));
        assert!(!all_matched_clauses_guarded(
            &MutationStrategy::MatchedOnly,
            &mixed_unguarded
        ));
    }

    #[test]
    fn test_collect_needed_lazy_columns_cases() {
        let field_index_map = HashMap::from([
            (0, "10".to_string()),
            (1, "11".to_string()),
            (2, "12".to_string()),
        ]);

        // All target fields unconditionally overwritten -> none needed lazily.
        let full_overwrite = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: Some(HashMap::from([
                (0, col_ref(1, DataType::Number(NumberDataType::Int64))),
                (1, col_ref(2, DataType::String)),
                (2, col_ref(3, DataType::Variant)),
            ])),
        }];
        let needed = collect_needed_lazy_columns(
            &full_overwrite,
            &field_index_map,
            &BTreeSet::new(),
            true,
            true,
        );
        assert!(
            [10, 11, 12]
                .iter()
                .all(|&id| !needed.contains(&Symbol::new(id)))
        );

        // Overwrite 0 from source, self-reference 1, preserve 2 -> keep 11 and 12 only.
        let partial = vec![MatchedEvaluator {
            condition: None,
            update: Some(HashMap::from([
                (0, col_ref(1, DataType::String)),
                (1, col_ref(11, DataType::Number(NumberDataType::Int64))),
            ])),
        }];
        let needed =
            collect_needed_lazy_columns(&partial, &field_index_map, &BTreeSet::new(), false, true);
        assert!(!needed.contains(&Symbol::new(10)));
        assert!(needed.contains(&Symbol::new(11)));
        assert!(needed.contains(&Symbol::new(12)));

        // Delete-only prunes everything.
        let delete_only = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: None,
        }];
        assert!(
            collect_needed_lazy_columns(
                &delete_only,
                &field_index_map,
                &BTreeSet::new(),
                true,
                false
            )
            .is_empty()
        );

        // Multi-clause cannot use direct_update_without_predicate -> keep all target fields.
        let multi = vec![
            MatchedEvaluator {
                condition: Some(col_ref(10, DataType::Boolean)),
                update: None,
            },
            MatchedEvaluator {
                condition: Some(col_ref(10, DataType::Boolean)),
                update: Some(HashMap::from([
                    (0, col_ref(1, DataType::Number(NumberDataType::Int64))),
                    (1, col_ref(2, DataType::String)),
                ])),
            },
        ];
        let needed =
            collect_needed_lazy_columns(&multi, &field_index_map, &BTreeSet::new(), true, false);
        assert!(needed.contains(&Symbol::new(10)) && needed.contains(&Symbol::new(11)));
    }

    #[test]
    fn test_prune_lazy_columns_drops_already_scanned_and_overwritten() {
        let field_index_map = HashMap::from([
            (0, "10".to_string()),
            (1, "11".to_string()),
            (2, "12".to_string()),
        ]);
        let input_schema = DataSchema::new(vec![DataField::new("11", DataType::String)]);
        let raw_lazy = Some(BTreeSet::from([
            Symbol::new(10),
            Symbol::new(11),
            Symbol::new(12),
        ]));

        // Overwrite 0 -> only 11 and 12 are needed; 11 is already in input_schema -> only 12 left.
        let partial = vec![MatchedEvaluator {
            condition: None,
            update: Some(HashMap::from([(0, col_ref(1, DataType::String))])),
        }];
        let pruned = prune_lazy_columns(
            raw_lazy.clone(),
            &partial,
            &field_index_map,
            &BTreeSet::new(),
            &input_schema,
            false,
            true,
        );
        assert_eq!(pruned, Some(BTreeSet::from([Symbol::new(12)])));

        // Delete-only with pre-row-fetch guard -> None (RowFetch eliminated completely).
        let delete_only = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: None,
        }];
        let pruned = prune_lazy_columns(
            raw_lazy,
            &delete_only,
            &field_index_map,
            &BTreeSet::new(),
            &input_schema,
            true,
            false,
        );
        assert!(pruned.is_none());
    }

    #[test]
    fn test_build_matched_pre_filter_non_zero_symbol_ids_and_fallbacks() {
        // Regression test: type_check_in already resolves Symbol names to positional offsets.
        let input_schema = DataSchema::new(vec![
            DataField::new("10", DataType::Boolean),
            DataField::new("20", DataType::Number(NumberDataType::Int64)),
        ]);
        let evaluators = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: None,
        }];
        let fctx = FunctionContext::default();
        let pre = build_matched_pre_filter(&fctx, &evaluators, &input_schema).unwrap();
        assert!(pre.is_some());

        // Missing column in input_schema -> returns Ok(None).
        let missing = vec![MatchedEvaluator {
            condition: Some(col_ref(99, DataType::Boolean)),
            update: None,
        }];
        assert!(
            build_matched_pre_filter(&fctx, &missing, &input_schema)
                .unwrap()
                .is_none()
        );

        // Any unguarded clause -> returns Ok(None).
        let unguarded = vec![MatchedEvaluator {
            condition: None,
            update: None,
        }];
        assert!(
            build_matched_pre_filter(&fctx, &unguarded, &input_schema)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_is_compact_guard_type_accepts_scalars_rejects_wide_types() {
        assert!(is_compact_guard_type(&DataType::Boolean));
        assert!(is_compact_guard_type(&DataType::Number(
            NumberDataType::Int64
        )));
        assert!(is_compact_guard_type(&DataType::Nullable(Box::new(
            DataType::Timestamp
        ))));
        assert!(is_compact_guard_type(&DataType::Date));
        assert!(!is_compact_guard_type(&DataType::Variant));
        assert!(!is_compact_guard_type(&DataType::String));
        assert!(!is_compact_guard_type(&DataType::Nullable(Box::new(
            DataType::Variant
        ))));
    }

    #[test]
    fn test_build_matched_pre_filter_short_circuits_throwing_later_guard() {
        let i64_t = DataType::Number(NumberDataType::Int64);
        let input_schema = DataSchema::new(vec![DataField::new("10", i64_t.clone())]);

        let lit_i64 = |v: i64| {
            ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::Int64(v)),
            })
        };
        let fn_call = |name: &str, args: Vec<ScalarExpr>, ret: DataType| {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: name.to_string(),
                params: vec![],
                arguments: args,
                return_type: Box::new(ret),
            })
        };

        // Clause 1: s.x = 0; Clause 2: 10 DIV s.x > 1 (throws division by zero if evaluated on s.x = 0).
        let cond1 = fn_call(
            "eq",
            vec![col_ref(10, i64_t.clone()), lit_i64(0)],
            DataType::Boolean,
        );
        let div_expr = fn_call(
            "div",
            vec![lit_i64(10), col_ref(10, i64_t.clone())],
            i64_t.clone(),
        );
        let cond2 = fn_call("gt", vec![div_expr, lit_i64(1)], DataType::Boolean);

        let evaluators = vec![
            MatchedEvaluator {
                condition: Some(cond1),
                update: None,
            },
            MatchedEvaluator {
                condition: Some(cond2),
                update: None,
            },
        ];

        let fctx = FunctionContext::default();
        let pre = build_matched_pre_filter(&fctx, &evaluators, &input_schema)
            .unwrap()
            .expect("expected combined pre-filter");
        let expr = pre.as_expr(&BUILTIN_FUNCTIONS);

        // Rows: x = 0 (clause 1 matches -> must short-circuit clause 2),
        //       x = 2 (10 DIV 2 = 5 > 1 -> true),
        //       x = 10 (10 DIV 10 = 1 > 1 -> false).
        let block = DataBlock::new(
            vec![BlockEntry::Column(Int64Type::from_data(vec![0, 2, 10]))],
            3,
        );
        let evaluator = Evaluator::new(&block, &fctx, &BUILTIN_FUNCTIONS);
        let val = evaluator.run(&expr).unwrap();
        let Value::Column(Column::Boolean(bm)) = val else {
            panic!("expected Boolean column, got {val:?}");
        };
        assert_eq!(bm, Bitmap::from([true, true, false]));
    }

    #[test]
    fn test_prune_lazy_columns_excludes_unreferenced_stored_generated_columns() {
        use databend_common_expression::ComputedExpr;
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;

        let table_schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("payload", TableDataType::String),
            TableField::new("preserved", TableDataType::String),
            TableField::new("gen_upper", TableDataType::String)
                .with_computed_expr(Some(ComputedExpr::Stored("upper(payload)".to_string()))),
            TableField::new("gen_len", TableDataType::Number(NumberDataType::Int64))
                .with_computed_expr(Some(ComputedExpr::Stored("length(payload)".to_string()))),
        ]);
        let computed = computed_field_indices(&table_schema);
        assert_eq!(computed, BTreeSet::from([3, 4]));

        let field_index_map = HashMap::from([
            (0, "10".to_string()),
            (1, "11".to_string()),
            (2, "12".to_string()),
            (3, "13".to_string()),
            (4, "14".to_string()),
        ]);
        let input_schema = DataSchema::new(vec![DataField::new(
            "10",
            DataType::Number(NumberDataType::Int64),
        )]);
        let raw_lazy = Some(BTreeSet::from([
            Symbol::new(11),
            Symbol::new(12),
            Symbol::new(13),
            Symbol::new(14),
        ]));

        // Case 1: Overwrite field 1 from source, preserve field 2; STORED fields 3 and 4 are
        // recomputed downstream -> RowFetch only needs preserved field 2 (Symbol 12).
        let partial_update = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: Some(HashMap::from([(1, col_ref(1, DataType::String))])),
        }];
        let pruned = prune_lazy_columns(
            raw_lazy.clone(),
            &partial_update,
            &field_index_map,
            &computed,
            &input_schema,
            true,
            true,
        );
        assert_eq!(pruned, Some(BTreeSet::from([Symbol::new(12)])));

        // Case 2: Overwrite all non-computed fields (0, 1, 2) -> RowFetch eliminated completely.
        let full_non_computed = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: Some(HashMap::from([
                (0, col_ref(1, DataType::Number(NumberDataType::Int64))),
                (1, col_ref(2, DataType::String)),
                (2, col_ref(3, DataType::String)),
            ])),
        }];
        let pruned_none = prune_lazy_columns(
            raw_lazy.clone(),
            &full_non_computed,
            &field_index_map,
            &computed,
            &input_schema,
            true,
            true,
        );
        assert!(pruned_none.is_none());

        // Case 3: UPDATE RHS explicitly references STORED column 3 (Symbol 13) -> must still fetch 13.
        let rhs_refs_stored = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: Some(HashMap::from([
                (1, col_ref(2, DataType::String)),
                (2, col_ref(13, DataType::String)),
            ])),
        }];
        let pruned_with_ref = prune_lazy_columns(
            raw_lazy,
            &rhs_refs_stored,
            &field_index_map,
            &computed,
            &input_schema,
            true,
            true,
        );
        assert_eq!(pruned_with_ref, Some(BTreeSet::from([Symbol::new(13)])));
    }
}
