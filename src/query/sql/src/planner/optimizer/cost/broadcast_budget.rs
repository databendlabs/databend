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

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;

use super::row_width::SubtreeSummary;
use super::row_width::estimate_broadcast_row_width;
use super::row_width::summarize_memo_group;
use super::row_width::summarize_p_expr;
use super::row_width::summarize_s_expr;
use crate::optimizer::ir::*;
use crate::plans::*;
use crate::*;

const GIB: u64 = 1 << 30;

fn eval_budget(
    jt: JoinType,
    cs: &ColumnSet,
    st: &StatInfo,
    sum: &SubtreeSummary,
    mem: u64,
) -> (bool, f64) {
    use JoinType::*;
    let width = estimate_broadcast_row_width(cs, Some(st), sum);
    let row_bytes = width.row_bytes;
    let wide = width.is_wide;
    let is_right = matches!(jt, Right | RightAnti | RightSemi);
    let est = st.cardinality.max(0.0);
    if is_right
        && est == 0.0
        && st.statistics.precise_cardinality.is_none()
        && sum.base_rows.is_none()
    {
        return (false, 0.0);
    }
    let base_rows = sum
        .base_rows
        .filter(|&v| v > 0.0 && st.statistics.precise_cardinality.is_none());
    let eff = match base_rows {
        Some(b) if est == 0.0 => (b * if is_right { 0.05 } else { 0.01 }).max(1.0),
        Some(b) if is_right && (sum.has_filter || sum.has_join) => est.max(b * 0.05),
        Some(b) if wide && sum.has_filter => est.max(b * 0.01),
        _ => est,
    };
    let (div, lo, hi, default_cap) = match (is_right, wide) {
        (true, _) => (16, 64 << 20, 2 * GIB, GIB),
        (false, true) => (4, 8 * GIB, 16 * GIB, 8 * GIB),
        (false, false) => (2, 8 * GIB, 16 * GIB, 8 * GIB),
    };
    let cap = if mem > 0 {
        (mem / div).min(hi)
    } else {
        default_cap.clamp(lo, hi)
    };
    (eff * row_bytes <= cap as f64, eff)
}

pub(crate) fn eval_bcast(c: &dyn TableContext, r: &RelExpr, join: &Join) -> Result<(bool, f64)> {
    eval_bcast_with_required(c, r, join, None)
}

pub(crate) fn eval_bcast_with_required(
    c: &dyn TableContext,
    r: &RelExpr,
    join: &Join,
    explicit_required: Option<&ColumnSet>,
) -> Result<(bool, f64)> {
    let s = c.get_settings();
    let sc = StatContext::new(c.get_function_context()?, &s);
    let bstat = r.derive_cardinality_child(1, &sc)?;
    let bprop = r.derive_relational_prop_child(1)?;
    let parent_req = explicit_required.or_else(|| match r {
        RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => memo
            .group(expr.group_index)
            .ok()
            .and_then(|g| g.required_columns.as_subset()),
        RelExpr::PExpr { .. } | RelExpr::SExpr { .. } => None,
    });
    let required_build_cols = parent_req.map(|req| {
        let mut required = join.build_required_columns(req);
        required.retain(|col| bprop.output_columns.contains(col));
        required
    });
    let sum = match r {
        RelExpr::PExpr { expr } => {
            Cow::Owned(expr.child(1).ok().map(summarize_p_expr).unwrap_or_default())
        }
        RelExpr::SExpr { expr } => {
            Cow::Owned(expr.child(1).ok().map(summarize_s_expr).unwrap_or_default())
        }
        RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => {
            if let Some(&g) = expr.children.get(1) {
                let cached = summarize_memo_group(memo, g);
                let cs = required_build_cols
                    .as_ref()
                    .unwrap_or(&bprop.output_columns);
                let mem = s.get_max_memory_usage()?;
                return Ok(eval_budget(join.join_type, cs, &bstat, &cached, mem));
            }
            Cow::Owned(SubtreeSummary::default())
        }
    };
    let cs = required_build_cols
        .as_ref()
        .unwrap_or(&bprop.output_columns);
    let mem = s.get_max_memory_usage()?;
    Ok(eval_budget(join.join_type, cs, &bstat, &sum, mem))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::types::*;

    use super::super::row_width::estimate_row_width;
    use super::super::row_width::row_width_factor;
    use super::super::row_width::ty_width;
    use super::*;

    #[test]
    fn test_broadcast_build_width_and_budget_guards() {
        use DataType::*;
        use JoinType::*;
        let i64t = Number(NumberDataType::Int64);
        assert!(ty_width(&Variant) == (4096.0, 2) && ty_width(&i64t) == (8.0, 0));
        let chk = |s: &SubtreeSummary, cs: &ColumnSet, jt, cardinality, precise_cardinality| {
            let statistics = crate::optimizer::ir::Statistics {
                precise_cardinality,
                ..Default::default()
            };
            let st = StatInfo {
                cardinality,
                statistics,
            };
            eval_budget(jt, cs, &st, s, 32 * GIB).0
        };
        let (s1, s2) = (Symbol::new(1), Symbol::new(2));
        let (c12, c30) = (
            ColumnSet::from([s1, s2]),
            (50..80).map(Symbol::new).collect(),
        );
        let mut s = SubtreeSummary {
            has_filter: true,
            base_rows: Some(508e6),
            ..Default::default()
        };
        s.column_types.extend([(s1, i64t.clone()), (s2, Variant)]);
        s.column_widths.insert(s2, (32_768.0, 16_384.0));
        assert!(!chk(&s, &c12, Inner, 0.0, None) && !chk(&s, &c12, Right, 17.12e6, None));
        assert!(!chk(&s, &c12, Right, 0.0, None));
        s.has_filter = false;
        s.base_rows = Some(100e3);
        s.column_types.insert(s2, String);
        s.column_widths.insert(s2, (48.0, 24.0));
        assert!(chk(&s, &c12, Right, 100e3, Some(100_000)));
        s = SubtreeSummary {
            has_join: true,
            base_rows: Some(164e3),
            ..Default::default()
        };
        assert!(chk(&s, &c30, Right, 164e3, None));

        // Explicit low `max_memory_usage` (32 MiB -> 2 MiB RIGHT* cap) must NOT be raised to the
        // 64 MiB default floor, rejecting a 48 MiB estimated build (`1e6` rows * ~48 B).
        let mut s_low = SubtreeSummary {
            base_rows: Some(1e6),
            ..Default::default()
        };
        s_low.column_types.extend([(s1, i64t), (s2, String)]);
        s_low.column_widths.insert(s2, (24.0, 24.0));
        let st_1m = StatInfo {
            cardinality: 1e6,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        assert!(eval_budget(Right, &c12, &st_1m, &s_low, 32 * GIB).0);
        assert!(!eval_budget(Right, &c12, &st_1m, &s_low, 32 << 20).0);

        // Unknown build cardinality (`est = 0`, `precise_cardinality = None`, `base_rows = None`,
        // e.g. an unindexed stage source) must refuse non-spillable broadcast RIGHT*, while a
        // proven-empty build (`precise_cardinality = Some(0)`) remains eligible.
        let s_unknown = SubtreeSummary::default();
        let st_unknown = StatInfo {
            cardinality: 0.0,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        assert!(!eval_budget(Right, &c12, &st_unknown, &s_unknown, 32 * GIB).0);
        assert!(!eval_budget(RightAnti, &c12, &st_unknown, &s_unknown, 32 * GIB).0);
        assert!(!eval_budget(RightSemi, &c12, &st_unknown, &s_unknown, 32 * GIB).0);
        let st_empty = StatInfo {
            cardinality: 0.0,
            statistics: crate::optimizer::ir::Statistics {
                precise_cardinality: Some(0),
                ..Default::default()
            },
        };
        assert!(eval_budget(Right, &c12, &st_empty, &s_unknown, 32 * GIB).0);

        // Deeply nested alternating `Nullable(Array(Nullable(...)))` must evaluate linearly.
        let mut deep = Number(NumberDataType::Int64);
        for _ in 0..40 {
            deep = Nullable(Box::new(Array(Box::new(Nullable(Box::new(deep))))));
        }
        let (deep_w, deep_kind) = ty_width(&deep);
        assert!(deep_w > 0.0 && deep_kind == 2);

        // Spillable narrow builds use the `mem / 2` cap (up to 16 GiB), while wide spillable
        // builds keep the stricter `mem / 4` cap.
        let mut s_narrow = SubtreeSummary {
            has_filter: true,
            base_rows: Some(6e9),
            ..Default::default()
        };
        s_narrow
            .column_types
            .extend([(s1, Number(NumberDataType::Int64)), (s2, String)]);
        s_narrow.column_widths.insert(s2, (200.0, 12.5));
        let st_227m = StatInfo {
            cardinality: 227e6,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        // 227M * (16 + 8 + 12.5) B ≈ 7.73 GiB: fits in 25 GiB / 2 (12.5 GiB), rejected at 10 GiB / 2 (5 GiB).
        assert!(eval_budget(Inner, &c12, &st_227m, &s_narrow, 25 * GIB).0);
        assert!(!eval_budget(Inner, &c12, &st_227m, &s_narrow, 10 * GIB).0);

        // Narrow projected rows get factor 1.0; measured per-column wide VARIANT scales linearly.
        assert_eq!(row_width_factor(36.5), 1.0);
        assert_eq!(row_width_factor(512.0), 1.0);
        assert_eq!(row_width_factor(4096.0), 8.0);
        let mut s_measured = SubtreeSummary::default();
        s_measured
            .column_types
            .extend([(s1, Number(NumberDataType::Int64)), (s2, Variant)]);
        s_measured.exact_col_bytes.insert(s2, 16_384.0);
        let est_measured = estimate_row_width(&c12, None, &s_measured);
        assert!((est_measured.row_bytes - (16.0 + 8.0 + 16_384.0)).abs() < 1e-6);
        assert!(est_measured.is_wide);
        // Unprojected VARIANT column does not inflate row width.
        let est_key_only = estimate_row_width(&ColumnSet::from([s1]), None, &s_measured);
        assert_eq!(row_width_factor(est_key_only.row_bytes), 1.0);
        // Broadcast OOM budget keeps the conservative 4 KiB floor for projected VARIANT even on
        // small sample tables (matching `broadcast_join.test`), while CBO costing respects exact
        // measured sizes.
        let mut s_small_variant = SubtreeSummary::default();
        s_small_variant
            .column_types
            .extend([(s1, Number(NumberDataType::Int64)), (s2, Variant)]);
        s_small_variant.exact_col_bytes.insert(s2, 16.0);
        s_small_variant.column_widths.insert(s2, (100.0, 92.0));
        let est_small_var = estimate_row_width(&c12, None, &s_small_variant);
        assert_eq!(row_width_factor(est_small_var.row_bytes), 1.0);
        let st_200 = StatInfo {
            cardinality: 200.0,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        assert!(!eval_budget(Inner, &c12, &st_200, &s_small_variant, 1 << 20).0);
        let key_only = ColumnSet::from([s1]);
        assert!(eval_budget(Inner, &key_only, &st_200, &s_small_variant, 1 << 20).0);

        // JSON subfield extraction (`get_by_keypath` -> Nullable(Variant)) stays narrow instead of
        // inflating to a 4 KB root document.
        let src_var = ColumnBindingBuilder::new(
            "raw_data".to_string(),
            s2,
            Box::new(Variant),
            Visibility::Visible,
        )
        .build();
        let s3 = Symbol::new(3);
        let extract = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "get_by_keypath".to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: src_var,
                }),
                ScalarExpr::ConstantExpr(crate::plans::ConstantExpr {
                    span: None,
                    value: databend_common_expression::Scalar::String("id".to_string()),
                }),
            ],
            return_type: Box::new(Nullable(Box::new(Variant))),
            resolved: Default::default(),
        });
        let eval = SExpr::create_unary(
            EvalScalar {
                items: vec![ScalarItem {
                    scalar: extract,
                    index: s3,
                }],
            },
            Arc::new(SExpr::create_leaf(Scan {
                columns: ColumnSet::from([s2]),
                ..Default::default()
            })),
        );
        let eval_sum = summarize_s_expr(&eval);
        let est_sub = estimate_row_width(&ColumnSet::from([s3]), None, &eval_sum);
        assert_eq!(row_width_factor(est_sub.row_bytes), 1.0);

        // Memo per-group summary cache returns the exact same Arc across repeated queries.
        let mut memo = Memo::new(StatContext::without_settings(Default::default()));
        memo.init(eval).unwrap();
        let root_id = memo.root.unwrap();
        let first = summarize_memo_group(&memo, root_id);
        let second = summarize_memo_group(&memo, root_id);
        assert!(std::sync::Arc::ptr_eq(&first, &second));

        // Synthesized OBJECT_CONSTRUCT VARIANT columns use constructor-based estimates for CBO
        // instead of multiplying each output column by 4 KiB, while broadcast budget retains the
        // conservative 4 KiB floor.
        let obj_items: Vec<ScalarItem> = (0..16)
            .map(|i| {
                let sym = Symbol::new(100 + i);
                let obj = ScalarExpr::FunctionCall(FunctionCall {
                    span: None,
                    func_name: "object_construct".to_string(),
                    params: vec![],
                    arguments: vec![
                        ScalarExpr::ConstantExpr(crate::plans::ConstantExpr {
                            span: None,
                            value: databend_common_expression::Scalar::String("k".to_string()),
                        }),
                        ScalarExpr::ConstantExpr(crate::plans::ConstantExpr {
                            span: None,
                            value: databend_common_expression::Scalar::String("v".to_string()),
                        }),
                    ],
                    return_type: Box::new(Variant),
                    resolved: Default::default(),
                });
                let cast = ScalarExpr::CastExpr(CastExpr {
                    span: None,
                    is_try: true,
                    argument: Box::new(obj),
                    target_type: Box::new(Nullable(Box::new(Variant))),
                });
                ScalarItem {
                    scalar: cast,
                    index: sym,
                }
            })
            .collect();
        let obj_cols: ColumnSet = obj_items.iter().map(|i| i.index).collect();
        let obj_eval = SExpr::create_unary(
            EvalScalar { items: obj_items },
            Arc::new(SExpr::create_leaf(Scan {
                columns: ColumnSet::from([s1]),
                ..Default::default()
            })),
        );
        let obj_sum = summarize_s_expr(&obj_eval);
        let obj_cbo = estimate_row_width(&obj_cols, None, &obj_sum);
        // 16 B header + 16 * 48 B = 784 B (factor ~1.53x), NOT 16 * 4096 B = 65552 B (128x).
        assert!(obj_cbo.row_bytes < 2048.0, "got {}", obj_cbo.row_bytes);
        let obj_bcast = estimate_broadcast_row_width(&obj_cols, None, &obj_sum);
        assert!(
            obj_bcast.row_bytes >= 16.0 * 4096.0,
            "got {}",
            obj_bcast.row_bytes
        );

        // Deferred wide MERGE source projecting only (id, _row_id: UInt64) must NOT charge the
        // table's 64 KiB avg_row_bytes through the internal row ID.
        let rid_sym = Symbol::new(201);
        let id_sym = Symbol::new(200);
        let mut deferred_types = std::collections::HashMap::new();
        deferred_types.insert(id_sym, Number(NumberDataType::Int64));
        deferred_types.insert(rid_sym, Number(NumberDataType::UInt64));
        let deferred_scan = SExpr::create_leaf(Scan {
            columns: ColumnSet::from([id_sym, rid_sym]),
            statistics: Arc::new(crate::plans::Statistics {
                table_stats: Some(databend_common_catalog::table::TableStatistics {
                    num_rows: Some(1_000),
                    data_size: Some(1_000 * 65_536),
                    ..Default::default()
                }),
                column_data_types: deferred_types,
                total_table_columns: 2,
                ..Default::default()
            }),
            ..Default::default()
        });
        let deferred_sum = summarize_s_expr(&deferred_scan);
        let deferred_cols = ColumnSet::from([id_sym, rid_sym]);
        let deferred_w = estimate_row_width(&deferred_cols, None, &deferred_sum);
        assert!(
            deferred_w.row_bytes <= 64.0 && !deferred_w.is_wide,
            "deferred (id, _row_id) must stay narrow, got {:?}",
            deferred_w
        );
        assert_eq!(row_width_factor(deferred_w.row_bytes), 1.0);

        // OBJECT_CONSTRUCT('blob', wide_64k_string) must retain the wide argument's measured width
        // rather than shrinking to a 48 B pair-count estimate.
        let blob_src = Symbol::new(210);
        let blob_out = Symbol::new(211);
        let mut blob_types = std::collections::HashMap::new();
        blob_types.insert(blob_src, DataType::String);
        let blob_scan = Arc::new(SExpr::create_leaf(Scan {
            columns: ColumnSet::from([blob_src]),
            statistics: Arc::new(crate::plans::Statistics {
                table_stats: Some(databend_common_catalog::table::TableStatistics {
                    num_rows: Some(3_000),
                    data_size: Some(3_000 * 65_536),
                    ..Default::default()
                }),
                column_data_types: blob_types,
                total_table_columns: 1,
                ..Default::default()
            }),
            ..Default::default()
        }));
        let blob_eval = SExpr::create_unary(
            EvalScalar {
                items: vec![ScalarItem {
                    index: blob_out,
                    scalar: ScalarExpr::FunctionCall(FunctionCall {
                        span: None,
                        func_name: "object_construct".to_string(),
                        params: vec![],
                        arguments: vec![
                            ScalarExpr::ConstantExpr(crate::plans::ConstantExpr {
                                span: None,
                                value: databend_common_expression::Scalar::String(
                                    "blob".to_string(),
                                ),
                            }),
                            ScalarExpr::BoundColumnRef(BoundColumnRef {
                                span: None,
                                column: ColumnBindingBuilder::new(
                                    "payload".to_string(),
                                    blob_src,
                                    Box::new(DataType::String),
                                    Visibility::Visible,
                                )
                                .build(),
                            }),
                        ],
                        return_type: Box::new(Variant),
                        resolved: Default::default(),
                    }),
                }],
            },
            blob_scan,
        );
        let blob_sum = summarize_s_expr(&blob_eval);
        let blob_w = estimate_row_width(&ColumnSet::from([blob_out]), None, &blob_sum);
        assert!(
            blob_w.row_bytes >= 65_536.0 && blob_w.is_wide,
            "OBJECT_CONSTRUCT wrapping 64 KiB string must stay wide, got {:?}",
            blob_w
        );
    }
}
