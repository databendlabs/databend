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
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::stat_distribution::NdvEstimate;
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::types::DataType;

use crate::Symbol;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::DEFAULT_SELECTIVITY;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::Selectivity;
use crate::optimizer::ir::SelectivityVisitor;
use crate::optimizer::ir::Side;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::optimizer::ir::Statistics;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;

const DEFAULT_PASS_RATE: f64 = 0.5;
const DEFAULT_NON_EQUI_SELECTIVITY: f64 = 0.5;
const DEFAULT_NOT_EQUAL_SELECTIVITY: f64 = 0.9;

/// Reorder adjacent `LeftSemi` / `LeftAnti` / `RightSemi` / `RightAnti` joins that share the same
/// preserved input.
///
/// Existence joins only drop rows from their preserved side without changing its output schema or
/// row multiplicity. Ordering them by descending `(1 - pass_rate) / work` (Smith's rule) runs the
/// cheapest, most selective filter first, shrinking the preserved side before later existence
/// joins build hash tables or push runtime filters.
///
/// Ties preserve the original inner-to-outer order. Joins with non-deterministic, row-dependent,
/// or potentially fallible predicates act as barriers so reordering never introduces or suppresses
/// runtime errors.
pub struct ReorderSemiAntiJoinOptimizer {
    opt_ctx: Arc<OptimizerContext>,
}

impl ReorderSemiAntiJoinOptimizer {
    pub const NAME: &'static str = "ReorderSemiAntiJoinOptimizer";

    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self { opt_ctx }
    }

    pub fn optimize_sync(&self, s_expr: SExpr) -> Result<SExpr> {
        let stat_ctx = self.opt_ctx.get_stat_context();
        Ok(reorder_expr(&s_expr, stat_ctx)?.unwrap_or(s_expr))
    }
}

#[async_trait::async_trait]
impl Optimizer for ReorderSemiAntiJoinOptimizer {
    fn name(&self) -> String {
        Self::NAME.to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}

struct ChainLink {
    join: Join,
    preserved_side: Side,
    other: SExpr,
    original_pos: usize,
    gain: f64,
}

#[recursive::recursive]
fn reorder_expr(s_expr: &SExpr, stat_ctx: &StatContext) -> Result<Option<SExpr>> {
    if !is_eligible_semi_anti_join(s_expr)? {
        return s_expr.map_children(|child| reorder_expr(child, stat_ctx));
    }

    // Peel a maximal contiguous chain of eligible Semi/Anti joins along each join's preserved side.
    let mut top_down_links: Vec<(Join, Side, &SExpr)> = Vec::new();
    let mut cursor = s_expr;
    while is_eligible_semi_anti_join(cursor)? {
        let RelOperator::Join(join) = cursor.plan() else {
            unreachable!()
        };
        let preserved_side = preserved_side(join.join_type).unwrap();
        let (preserved_child, other_child) = match preserved_side {
            Side::Left => (cursor.left_child(), cursor.right_child()),
            Side::Right => (cursor.right_child(), cursor.left_child()),
        };
        top_down_links.push((join.clone(), preserved_side, other_child));
        cursor = preserved_child;
    }

    // Optimize the base relation and every non-preserved input independently.
    let optimized_base = reorder_expr(cursor, stat_ctx)?;
    let mut any_child_changed = optimized_base.is_some();
    let base = optimized_base.unwrap_or_else(|| cursor.clone());

    // Reverse into inner-to-outer execution order so ties keep the original order.
    top_down_links.reverse();
    let mut links = Vec::with_capacity(top_down_links.len());
    for (original_pos, (join, preserved_side, other_child)) in
        top_down_links.into_iter().enumerate()
    {
        let optimized_other = reorder_expr(other_child, stat_ctx)?;
        any_child_changed |= optimized_other.is_some();
        let other = optimized_other.unwrap_or_else(|| other_child.clone());
        links.push(ChainLink {
            join,
            preserved_side,
            other,
            original_pos,
            gain: 0.0,
        });
    }

    let mut reordered = false;
    if links.len() >= 2 {
        let base_stat = RelExpr::with_s_expr(&base).derive_cardinality(stat_ctx)?;
        let preserved_rows = base_stat.cardinality.max(0.0);
        for link in &mut links {
            let other_stat = RelExpr::with_s_expr(&link.other).derive_cardinality(stat_ctx)?;
            let pass_rate = estimate_pass_rate(
                &base,
                &base_stat,
                &link.other,
                &other_stat,
                &link.join,
                link.preserved_side,
                stat_ctx,
            )?;
            let work = if link.join.equi_conditions.is_empty() {
                (preserved_rows.max(1.0) * other_stat.cardinality.max(1.0)).max(1.0)
            } else {
                let other_scan_rows = leaf_rows(&link.other, stat_ctx)?;
                (preserved_rows + other_scan_rows).max(1.0)
            };
            let drop_share = (1.0 - pass_rate).clamp(0.0, 1.0);
            let gain = drop_share / work;
            link.gain = if gain.is_finite() { gain } else { 0.0 };
        }

        // Stable descending sort on `gain`; equal gains preserve `original_pos`.
        links.sort_by(|a, b| b.gain.total_cmp(&a.gain));
        reordered = links
            .iter()
            .enumerate()
            .any(|(idx, link)| link.original_pos != idx);
    }

    if !reordered && !any_child_changed {
        return Ok(None);
    }

    let mut rebuilt = base;
    for link in links {
        let (left, right) = match link.preserved_side {
            Side::Left => (Arc::new(rebuilt), Arc::new(link.other)),
            Side::Right => (Arc::new(link.other), Arc::new(rebuilt)),
        };
        rebuilt = SExpr::create_binary(Arc::new(RelOperator::Join(link.join)), left, right);
    }

    Ok(Some(rebuilt))
}

fn preserved_side(join_type: JoinType) -> Option<Side> {
    match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => Some(Side::Left),
        JoinType::RightSemi | JoinType::RightAnti => Some(Side::Right),
        _ => None,
    }
}

fn is_eligible_semi_anti_join(s_expr: &SExpr) -> Result<bool> {
    let RelOperator::Join(join) = s_expr.plan() else {
        return Ok(false);
    };
    let Some(preserved) = preserved_side(join.join_type) else {
        return Ok(false);
    };
    if join.marker_index.is_some()
        || join.mark_nulls_from_key
        || join.is_lateral
        || join.single_to_inner.is_some()
        || join.build_side_cache_info.is_some()
        || join.spatial_join.is_some()
        || !join.runtime_filters.is_empty()
    {
        return Ok(false);
    }

    let other_child = match preserved {
        Side::Left => s_expr.right_child(),
        Side::Right => s_expr.left_child(),
    };
    if !other_child
        .derive_relational_prop()?
        .outer_columns
        .is_empty()
    {
        return Ok(false);
    }

    for cond in &join.equi_conditions {
        if !is_safe_reorder_expr(&cond.left) || !is_safe_reorder_expr(&cond.right) {
            return Ok(false);
        }
    }
    for pred in &join.non_equi_conditions {
        if !is_safe_reorder_expr(pred) {
            return Ok(false);
        }
    }

    Ok(true)
}

/// Conservative safety check: returns `true` only when `expr` is deterministic, row-independent,
/// and proven not to throw runtime errors (e.g., no division, narrowing casts, or UDFs).
#[recursive::recursive]
fn is_safe_reorder_expr(expr: &ScalarExpr) -> bool {
    if !expr.is_deterministic() || expr.depends_on_other_rows() {
        return false;
    }
    match expr {
        ScalarExpr::BoundColumnRef(_)
        | ScalarExpr::ConstantExpr(_)
        | ScalarExpr::TypedConstantExpr(_, _) => true,
        ScalarExpr::CastExpr(cast) => {
            is_safe_reorder_expr(&cast.argument)
                && (cast.is_try
                    || classify_conversion(cast.argument.data_type().as_ref(), &cast.target_type)
                        .is_lossless_injective())
        }
        ScalarExpr::FunctionCall(func) => {
            if !func.arguments.iter().all(is_safe_reorder_expr) {
                return false;
            }
            match func.func_name.as_str() {
                "and" | "and_filters" | "or" | "or_filters" | "not" | "xor" | "is_true"
                | "is_not_true" | "is_false" | "is_not_false" | "is_null" | "is_not_null"
                | "coalesce" | "if" => true,
                "eq"
                | "noteq"
                | "lt"
                | "lte"
                | "gt"
                | "gte"
                | "is_distinct_from"
                | "is_not_distinct_from" => {
                    func.arguments.len() == 2
                        && safe_comparison_types(&func.arguments[0], &func.arguments[1])
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn safe_comparison_types(left: &ScalarExpr, right: &ScalarExpr) -> bool {
    let left_ty = left.data_type();
    let right_ty = right.data_type();
    let l = left_ty.remove_nullable();
    let r = right_ty.remove_nullable();
    if matches!(l, DataType::Null) || matches!(r, DataType::Null) {
        return true;
    }
    l == r
        && matches!(
            l,
            DataType::Boolean
                | DataType::Number(_)
                | DataType::Decimal(_)
                | DataType::String
                | DataType::Binary
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampTz
                | DataType::TimestampNtz
        )
}

fn input_column(expr: &ScalarExpr) -> Option<Symbol> {
    match expr {
        ScalarExpr::BoundColumnRef(col) => Some(col.column.index),
        ScalarExpr::CastExpr(cast)
            if !cast.is_try
                && classify_conversion(cast.argument.data_type().as_ref(), &cast.target_type)
                    .is_lossless_injective() =>
        {
            input_column(&cast.argument)
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct ScanColumnDomain {
    ndv: NdvEstimate,
}

#[recursive::recursive]
fn scan_column_domain(s_expr: &SExpr, col: Symbol) -> Result<Option<ScanColumnDomain>> {
    match s_expr.plan() {
        RelOperator::Scan(scan) if scan.columns.contains(&col) => {
            let Some(Some(scan_col_stat)) = scan.statistics.column_stats.get(&col) else {
                return Ok(None);
            };
            let non_null_rows = scan
                .statistics
                .table_stats
                .as_ref()
                .and_then(|s| s.num_rows)
                .map(|rows| rows.saturating_sub(scan_col_stat.basic.null_count()));
            let ndv = match non_null_rows {
                Some(rows) => scan_col_stat.basic.ndv().reduce(rows as f64),
                None => scan_col_stat.basic.ndv(),
            };
            Ok(Some(ScanColumnDomain { ndv }))
        }
        RelOperator::Filter(_)
        | RelOperator::Sort(_)
        | RelOperator::Limit(_)
        | RelOperator::TopN(_) => scan_column_domain(s_expr.unary_child(), col),
        RelOperator::EvalScalar(eval) => {
            if let Some(item) = eval.items.iter().find(|item| item.index == col) {
                let Some(inner_col) = input_column(&item.scalar) else {
                    return Ok(None);
                };
                scan_column_domain(s_expr.unary_child(), inner_col)
            } else {
                scan_column_domain(s_expr.unary_child(), col)
            }
        }
        RelOperator::Aggregate(agg) => {
            if let Some(item) = agg.group_items.iter().find(|item| item.index == col) {
                let Some(inner_col) = input_column(&item.scalar) else {
                    return Ok(None);
                };
                scan_column_domain(s_expr.unary_child(), inner_col)
            } else {
                Ok(None)
            }
        }
        RelOperator::Join(join)
            if matches!(
                join.join_type,
                JoinType::Inner
                    | JoinType::Cross
                    | JoinType::Left
                    | JoinType::Right
                    | JoinType::Full
                    | JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
            ) =>
        {
            let left = s_expr.left_child();
            if left.derive_relational_prop()?.output_columns.contains(&col) {
                return scan_column_domain(left, col);
            }
            let right = s_expr.right_child();
            if right
                .derive_relational_prop()?
                .output_columns
                .contains(&col)
            {
                return scan_column_domain(right, col);
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Total base scan rows read by `s_expr`.
#[recursive::recursive]
fn leaf_rows(s_expr: &SExpr, stat_ctx: &StatContext) -> Result<f64> {
    match s_expr.plan() {
        RelOperator::Scan(scan) => {
            if let Some(num_rows) = scan
                .statistics
                .table_stats
                .as_ref()
                .and_then(|s| s.num_rows)
            {
                Ok(num_rows as f64)
            } else {
                Ok(RelExpr::with_s_expr(s_expr)
                    .derive_cardinality(stat_ctx)?
                    .cardinality
                    .max(0.0))
            }
        }
        RelOperator::Join(_) | RelOperator::UnionAll(_) | RelOperator::Sequence(_) => {
            Ok(leaf_rows(s_expr.left_child(), stat_ctx)?
                + leaf_rows(s_expr.right_child(), stat_ctx)?)
        }
        RelOperator::Filter(_)
        | RelOperator::EvalScalar(_)
        | RelOperator::Aggregate(_)
        | RelOperator::Sort(_)
        | RelOperator::Limit(_)
        | RelOperator::TopN(_)
        | RelOperator::Window(_)
        | RelOperator::WindowGroup(_)
        | RelOperator::ProjectSet(_)
        | RelOperator::Udf(_)
        | RelOperator::MaterializedCTE(_) => leaf_rows(s_expr.unary_child(), stat_ctx),
        _ => Ok(RelExpr::with_s_expr(s_expr)
            .derive_cardinality(stat_ctx)?
            .cardinality
            .max(0.0)),
    }
}

/// Estimate the fraction of `base` rows that survive `join` with `other`.
fn estimate_pass_rate(
    base: &SExpr,
    base_stat: &Arc<StatInfo>,
    other: &SExpr,
    other_stat: &Arc<StatInfo>,
    join: &Join,
    preserved_side: Side,
    stat_ctx: &StatContext,
) -> Result<f64> {
    let is_semi = matches!(join.join_type, JoinType::LeftSemi | JoinType::RightSemi);

    if other_stat.statistics.precise_cardinality == Some(0) {
        return Ok(if is_semi { 0.0 } else { 1.0 });
    }

    let left_rows = base_stat.cardinality;
    let right_rows = other_stat.cardinality;
    if !left_rows.is_finite() || left_rows <= 0.0 || !right_rows.is_finite() || right_rows <= 0.0 {
        return Ok(DEFAULT_PASS_RATE);
    }

    // Single plain-column equality key: combine Databend's join coverage estimate with
    // unfiltered-domain thinning and Poisson hit probability for non-equi residual predicates.
    if let [cond] = join.equi_conditions.as_slice()
        && !cond.is_null_equal
    {
        let (p_expr, o_expr) = match preserved_side {
            Side::Left => (&cond.left, &cond.right),
            Side::Right => (&cond.right, &cond.left),
        };
        if let (Some(p_col), Some(o_col)) = (input_column(p_expr), input_column(o_expr)) {
            let equi_hit =
                estimate_equi_only_hit_rate(base_stat, other_stat, join, preserved_side, stat_ctx)?;
            if equi_hit <= 0.0 {
                return Ok(if is_semi { 0.0 } else { 1.0 });
            }

            let p_stat = base_stat.statistics.column_stats.get(&p_col);
            let o_stat = other_stat.statistics.column_stats.get(&o_col);
            let p_domain = scan_column_domain(base, p_col)?;
            let o_domain = scan_column_domain(other, o_col)?;

            let p_null = p_stat
                .map(|s| s.null_count().expected().min(left_rows))
                .unwrap_or(0.0);
            let p_valid = ((left_rows - p_null) / left_rows).clamp(0.0, 1.0);

            let o_null = o_stat
                .map(|s| s.null_count().expected().min(right_rows))
                .unwrap_or(0.0);
            let o_non_null = (right_rows - o_null).max(0.0);
            if o_non_null <= 0.0 {
                return Ok(if is_semi { 0.0 } else { 1.0 });
            }

            // Path A: ANALYZE (or exact single-block) point NDV is available on the other key.
            if let Some(o_ndv_exp) = o_stat.and_then(|s| s.ndv().expected)
                && o_ndv_exp > 0.0
            {
                let known_o = o_ndv_exp.min(o_non_null).max(1.0);
                let domain_o = o_domain
                    .and_then(|d| d.ndv.expected)
                    .unwrap_or(o_ndv_exp)
                    .max(o_ndv_exp);
                let domain_p = p_domain
                    .and_then(|d| d.ndv.expected)
                    .or_else(|| p_stat.and_then(|s| s.ndv().expected))
                    .unwrap_or(0.0);
                let domain_max = domain_p.max(domain_o).max(1.0);
                let covered = equi_hit.min(p_valid * (known_o / domain_max).clamp(0.0, 1.0));

                let matched = if join.non_equi_conditions.is_empty() {
                    covered
                } else {
                    let residual_sel = estimate_residual_selectivity(
                        base_stat,
                        other_stat,
                        &join.non_equi_conditions,
                        stat_ctx,
                    )?;
                    let avg_rows_per_key = o_non_null / known_o;
                    let mean = avg_rows_per_key * residual_sel;
                    let residual_hit = if mean <= 0.0 { 0.0 } else { -(-mean).exp_m1() };
                    (covered * residual_hit).clamp(0.0, 1.0)
                };
                return Ok(if is_semi {
                    matched
                } else {
                    (1.0 - matched).clamp(0.0, 1.0)
                });
            }

            // Path B: no point NDV (e.g., multi-block table without ANALYZE); fall back to finite
            // upper-bound domain ratios derived from min/max and row counts.
            if let (Some(p_col_stat), Some(o_col_stat)) = (p_stat, o_stat) {
                let o_upper = o_col_stat.ndv().upper.min(o_non_null);
                let domain_o_upper = o_domain
                    .map(|d| d.ndv.upper)
                    .unwrap_or(o_upper)
                    .max(o_upper);
                let domain_p_upper = p_domain
                    .map(|d| d.ndv.upper)
                    .unwrap_or(p_col_stat.ndv().upper)
                    .max(p_col_stat.ndv().upper);
                let domain_max = domain_p_upper.max(domain_o_upper);
                if o_upper.is_finite() && domain_max.is_finite() && domain_max > 0.0 {
                    let covered = equi_hit.min(p_valid * (o_upper / domain_max).clamp(0.0, 1.0));
                    let matched = if join.non_equi_conditions.is_empty() {
                        covered
                    } else {
                        let residual_sel = estimate_residual_selectivity(
                            base_stat,
                            other_stat,
                            &join.non_equi_conditions,
                            stat_ctx,
                        )?;
                        (covered * residual_sel).clamp(0.0, 1.0)
                    };
                    return Ok(if is_semi {
                        matched
                    } else {
                        (1.0 - matched).clamp(0.0, 1.0)
                    });
                }
            }

            return Ok(DEFAULT_PASS_RATE);
        }
    }

    // Composite, expression, null-equal, or non-equi-only joins: still detect proven-empty
    // matches (disjoint key bounds or unsatisfiable residuals), otherwise use neutral 0.5.
    if !join.equi_conditions.is_empty()
        && estimate_equi_only_hit_rate(base_stat, other_stat, join, preserved_side, stat_ctx)?
            <= 0.0
    {
        return Ok(if is_semi { 0.0 } else { 1.0 });
    }
    if !join.non_equi_conditions.is_empty()
        && estimate_residual_selectivity(
            base_stat,
            other_stat,
            &join.non_equi_conditions,
            stat_ctx,
        )? <= 0.0
    {
        return Ok(if is_semi { 0.0 } else { 1.0 });
    }

    Ok(DEFAULT_PASS_RATE)
}

fn estimate_equi_only_hit_rate(
    base_stat: &Arc<StatInfo>,
    other_stat: &Arc<StatInfo>,
    join: &Join,
    preserved_side: Side,
    stat_ctx: &StatContext,
) -> Result<f64> {
    let equi_semi = Join {
        equi_conditions: join.equi_conditions.clone(),
        non_equi_conditions: vec![],
        join_type: match preserved_side {
            Side::Left => JoinType::LeftSemi,
            Side::Right => JoinType::RightSemi,
        },
        ..Default::default()
    };
    let (left_stat, right_stat) = match preserved_side {
        Side::Left => (base_stat.clone(), other_stat.clone()),
        Side::Right => (other_stat.clone(), base_stat.clone()),
    };
    let stat = equi_semi.derive_join_stats(left_stat, right_stat, stat_ctx, None)?;
    Ok((stat.cardinality / base_stat.cardinality).clamp(0.0, 1.0))
}

fn estimate_residual_selectivity(
    base_stat: &StatInfo,
    other_stat: &StatInfo,
    non_equi_conditions: &[ScalarExpr],
    stat_ctx: &StatContext,
) -> Result<f64> {
    let base_card = base_stat
        .statistics
        .precise_cardinality
        .map(StatCardinality::exact)
        .unwrap_or_else(|| StatCardinality::estimate(base_stat.cardinality));
    let other_card = other_stat
        .statistics
        .precise_cardinality
        .map(StatCardinality::exact)
        .unwrap_or_else(|| StatCardinality::estimate(other_stat.cardinality));

    let mut column_row_scales = HashMap::new();
    for column in base_stat
        .statistics
        .column_stats
        .keys()
        .chain(base_stat.statistics.top_n.keys())
        .chain(base_stat.statistics.count_min_sketch.keys())
    {
        column_row_scales.insert(*column, other_card);
    }
    for column in other_stat
        .statistics
        .column_stats
        .keys()
        .chain(other_stat.statistics.top_n.keys())
        .chain(other_stat.statistics.count_min_sketch.keys())
    {
        column_row_scales.insert(*column, base_card);
    }

    let combined_stats = Statistics {
        precise_cardinality: base_stat.statistics.precise_cardinality.and_then(|l| {
            other_stat
                .statistics
                .precise_cardinality
                .and_then(|r| l.checked_mul(r))
        }),
        column_stats: base_stat
            .statistics
            .column_stats
            .iter()
            .chain(&other_stat.statistics.column_stats)
            .map(|(col, stat)| (*col, stat.clone()))
            .collect(),
        top_n: base_stat
            .statistics
            .top_n
            .iter()
            .chain(&other_stat.statistics.top_n)
            .map(|(col, top_n)| (*col, top_n.clone()))
            .collect(),
        count_min_sketch: base_stat
            .statistics
            .count_min_sketch
            .iter()
            .chain(&other_stat.statistics.count_min_sketch)
            .map(|(col, cms)| (*col, cms.clone()))
            .collect(),
    };
    let pair_card = combined_stats
        .precise_cardinality
        .map(StatCardinality::exact)
        .unwrap_or_else(|| {
            StatCardinality::estimate(base_stat.cardinality * other_stat.cardinality)
        });

    let mut combined_sel = 1.0_f64;
    for pred in non_equi_conditions {
        let sel = SelectivityVisitor::estimate(
            pred,
            pair_card,
            &combined_stats.column_stats,
            &combined_stats.top_n,
            &combined_stats.count_min_sketch,
            &column_row_scales,
            &stat_ctx.function_context,
            stat_ctx.filter_and_strategy,
        )?;
        let factor = match sel {
            Selectivity::Zero => return Ok(0.0),
            Selectivity::All => 1.0,
            Selectivity::N(v) => v.clamp(0.0, 1.0),
            Selectivity::Unknown | Selectivity::LowerBound => fallback_predicate_selectivity(pred),
        };
        combined_sel *= factor;
    }

    Ok(combined_sel.clamp(0.0, 1.0))
}

fn fallback_predicate_selectivity(pred: &ScalarExpr) -> f64 {
    let ScalarExpr::FunctionCall(func) = pred else {
        return DEFAULT_NON_EQUI_SELECTIVITY;
    };
    match func.func_name.as_str() {
        "noteq" | "is_distinct_from" => DEFAULT_NOT_EQUAL_SELECTIVITY,
        "eq" | "is_not_distinct_from" => DEFAULT_SELECTIVITY,
        _ => DEFAULT_NON_EQUI_SELECTIVITY,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::BasicColumnStatistics;
    use databend_common_catalog::TableStatistics;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_statistics::Datum;
    use databend_common_statistics::NdvEstimate;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::ColumnSet;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;
    use crate::plans::CastExpr;
    use crate::plans::ConstantExpr;
    use crate::plans::Filter;
    use crate::plans::FunctionCall;
    use crate::plans::JoinEquiCondition;
    use crate::plans::Scan;
    use crate::plans::ScanColumnStatistics;
    use crate::plans::Statistics as ScanStatistics;

    fn col(sym: usize, ty: DataType) -> ScalarExpr {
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

    fn int_col(sym: usize) -> ScalarExpr {
        col(sym, DataType::Number(NumberDataType::Int64))
    }

    fn int_const(v: i64) -> ScalarExpr {
        ConstantExpr {
            span: None,
            value: Scalar::Number(NumberScalar::Int64(v)),
        }
        .into()
    }

    fn scan_with_stats(
        table_index: usize,
        rows: u64,
        cols: &[(usize, i64, i64, NdvEstimate)],
    ) -> SExpr {
        let mut column_stats = HashMap::new();
        let mut column_data_types = HashMap::new();
        let mut col_set = ColumnSet::new();
        for &(sym, min, max, ndv) in cols {
            let symbol = Symbol::new(sym);
            col_set.insert(symbol);
            column_data_types.insert(symbol, DataType::Number(NumberDataType::Int64));
            let basic = BasicColumnStatistics::new(
                Some(Datum::Int(min)),
                Some(Datum::Int(max)),
                0,
                rows * 8,
                ndv,
                Some(rows),
            )
            .unwrap();
            column_stats.insert(
                symbol,
                Some(ScanColumnStatistics {
                    basic,
                    histogram_spacing_unit: 1.0,
                    sum: None,
                    null_count_lower_bound: false,
                }),
            );
        }
        SExpr::create_leaf(Scan {
            table_index,
            columns: col_set,
            statistics: Arc::new(ScanStatistics {
                table_stats: Some(TableStatistics {
                    num_rows: Some(rows),
                    data_size: Some(rows * 8),
                    data_size_compressed: None,
                    index_size: None,
                    bloom_index_size: None,
                    ngram_index_size: None,
                    inverted_index_size: None,
                    vector_index_size: None,
                    virtual_column_size: None,
                    number_of_blocks: Some(1),
                    number_of_segments: Some(1),
                }),
                column_stats,
                column_data_types,
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn eq_cond(left: ScalarExpr, right: ScalarExpr) -> JoinEquiCondition {
        JoinEquiCondition::new(left, right, false)
    }

    fn fn_call(name: &str, args: Vec<ScalarExpr>) -> ScalarExpr {
        FunctionCall::new(None, name, vec![], args).unwrap().into()
    }

    fn extract_join_types(expr: &SExpr) -> Vec<JoinType> {
        let mut out = Vec::new();
        let mut cur = expr;
        while let RelOperator::Join(j) = cur.plan() {
            out.push(j.join_type);
            cur = match preserved_side(j.join_type) {
                Some(Side::Left) => cur.left_child(),
                Some(Side::Right) => cur.right_child(),
                None => break,
            };
        }
        out
    }

    #[test]
    fn test_is_safe_reorder_expr_rejects_fallible_and_nondeterministic() {
        let a = int_col(0);
        let b = int_col(1);
        let s = col(2, DataType::String);

        assert!(is_safe_reorder_expr(&fn_call("noteq", vec![
            a.clone(),
            b.clone()
        ])));
        assert!(is_safe_reorder_expr(&fn_call("and_filters", vec![
            fn_call("gt", vec![a.clone(), b.clone()]),
            fn_call("is_not_null", vec![a.clone()]),
        ])));

        // Lossless widening cast and TRY_CAST are infallible.
        let i32_col = col(3, DataType::Number(NumberDataType::Int32));
        let widen: ScalarExpr = CastExpr {
            span: None,
            is_try: false,
            argument: Box::new(i32_col),
            target_type: Box::new(DataType::Number(NumberDataType::Int64)),
        }
        .into();
        assert!(is_safe_reorder_expr(&widen));

        let try_parse: ScalarExpr = CastExpr {
            span: None,
            is_try: true,
            argument: Box::new(s.clone()),
            target_type: Box::new(DataType::Number(NumberDataType::Int64).wrap_nullable()),
        }
        .into();
        assert!(is_safe_reorder_expr(&try_parse));

        // Fallible non-try string->int cast, division, and volatile rand() must be rejected.
        let unsafe_cast: ScalarExpr = CastExpr {
            span: None,
            is_try: false,
            argument: Box::new(s),
            target_type: Box::new(DataType::Number(NumberDataType::Int64)),
        }
        .into();
        assert!(!is_safe_reorder_expr(&unsafe_cast));

        let div_pred = fn_call("gt", vec![
            fn_call("divide", vec![int_const(1), a.clone()]),
            int_const(0),
        ]);
        assert!(!is_safe_reorder_expr(&div_pred));

        let rand_pred = fn_call("gt", vec![
            fn_call("rand", vec![]),
            ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::Float64(0.5.into())),
            }
            .into(),
        ]);
        assert!(!is_safe_reorder_expr(&rand_pred));
    }

    #[test]
    fn test_reorders_q21_pattern_with_and_without_analyze() -> Result<()> {
        let stat_ctx = StatContext::without_settings(Default::default());

        for with_analyze in [true, false] {
            let orderkey_ndv = |rows: f64, exact: f64| {
                if with_analyze {
                    NdvEstimate::new(exact, rows)
                } else {
                    NdvEstimate::upper_bound(rows)
                }
            };
            let suppkey_ndv = if with_analyze {
                NdvEstimate::new(10_000.0, 10_000.0)
            } else {
                NdvEstimate::upper_bound(10_000.0)
            };

            // Base l1 (already filtered to ~10k rows from 6M lineitem, domain 1.5M orderkeys)
            let base = scan_with_stats(0, 10_000, &[
                (0, 1, 6_000_000, orderkey_ndv(10_000.0, 9_000.0)),
                (1, 1, 10_000, suppkey_ndv),
            ]);
            // Unfiltered l2: 6M rows, 1.5M orderkeys (~4 rows/orderkey)
            let l2 = scan_with_stats(1, 6_000_000, &[
                (10, 1, 6_000_000, orderkey_ndv(6_000_000.0, 1_500_000.0)),
                (11, 1, 10_000, suppkey_ndv),
            ]);
            // Filtered l3: 6M scan filtered on l3.date_a > l3.date_b
            let l3_scan = scan_with_stats(2, 6_000_000, &[
                (20, 1, 6_000_000, orderkey_ndv(6_000_000.0, 1_500_000.0)),
                (21, 1, 10_000, suppkey_ndv),
                (22, 1, 2500, NdvEstimate::upper_bound(2500.0)),
                (23, 1, 2500, NdvEstimate::upper_bound(2500.0)),
            ]);
            let l3 = SExpr::create_unary(
                Arc::new(RelOperator::Filter(Filter {
                    predicates: vec![fn_call("gt", vec![int_col(22), int_col(23)])],
                })),
                Arc::new(l3_scan),
            );

            // Written order: inner LeftSemi(base, l2), outer LeftAnti(..., l3)
            let semi_l2 = SExpr::create_binary(
                Arc::new(RelOperator::Join(Join {
                    equi_conditions: vec![eq_cond(int_col(0), int_col(10))],
                    non_equi_conditions: vec![fn_call("noteq", vec![int_col(11), int_col(1)])],
                    join_type: JoinType::LeftSemi,
                    ..Default::default()
                })),
                Arc::new(base),
                Arc::new(l2),
            );
            let root = SExpr::create_binary(
                Arc::new(RelOperator::Join(Join {
                    equi_conditions: vec![eq_cond(int_col(0), int_col(20))],
                    non_equi_conditions: vec![fn_call("noteq", vec![int_col(21), int_col(1)])],
                    join_type: JoinType::LeftAnti,
                    ..Default::default()
                })),
                Arc::new(semi_l2),
                Arc::new(l3),
            );

            let rewritten = reorder_expr(&root, &stat_ctx)?
                .expect("Q21 pattern should reorder LeftAnti(l3) ahead of LeftSemi(l2)");
            // Outer-to-inner join types: LeftSemi(l2) now wraps LeftAnti(l3).
            assert_eq!(
                extract_join_types(&rewritten),
                vec![JoinType::LeftSemi, JoinType::LeftAnti],
                "with_analyze={with_analyze}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_mixed_left_and_right_semi_anti_and_tie_breaking() -> Result<()> {
        let stat_ctx = StatContext::without_settings(Default::default());
        let base = scan_with_stats(0, 100_000, &[(
            0,
            1,
            100_000,
            NdvEstimate::exact(100_000.0),
        )]);
        let wide = scan_with_stats(1, 100_000, &[(
            10,
            1,
            100_000,
            NdvEstimate::exact(100_000.0),
        )]);
        let narrow = scan_with_stats(2, 1_000, &[(20, 1, 1_000, NdvEstimate::exact(1_000.0))]);

        // Inner: RightSemi(other=wide, preserved=base), Outer: LeftSemi(preserved=inner, other=narrow)
        let inner = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(10), int_col(0))],
                join_type: JoinType::RightSemi,
                ..Default::default()
            })),
            Arc::new(wide.clone()),
            Arc::new(base.clone()),
        );
        let root = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(20))],
                join_type: JoinType::LeftSemi,
                ..Default::default()
            })),
            Arc::new(inner),
            Arc::new(narrow),
        );

        let rewritten = reorder_expr(&root, &stat_ctx)?
            .expect("selective narrow LeftSemi must move ahead of wide RightSemi");
        // Outer is now RightSemi(wide), inner is LeftSemi(narrow).
        assert_eq!(extract_join_types(&rewritten), vec![
            JoinType::RightSemi,
            JoinType::LeftSemi
        ]);

        // Identical ties preserve original order (returns None -> untouched).
        let other_b = scan_with_stats(3, 100_000, &[(
            30,
            1,
            100_000,
            NdvEstimate::exact(100_000.0),
        )]);
        let tie_inner = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(10))],
                join_type: JoinType::LeftSemi,
                ..Default::default()
            })),
            Arc::new(base),
            Arc::new(wide),
        );
        let tie_root = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(30))],
                join_type: JoinType::LeftSemi,
                ..Default::default()
            })),
            Arc::new(tie_inner),
            Arc::new(other_b),
        );
        assert!(reorder_expr(&tie_root, &stat_ctx)?.is_none());
        Ok(())
    }

    #[test]
    fn test_does_not_reorder_across_mark_outer_or_unsafe_predicates() -> Result<()> {
        let stat_ctx = StatContext::without_settings(Default::default());
        let base = scan_with_stats(0, 100_000, &[(
            0,
            1,
            100_000,
            NdvEstimate::exact(100_000.0),
        )]);
        let wide = scan_with_stats(1, 100_000, &[(
            10,
            1,
            100_000,
            NdvEstimate::exact(100_000.0),
        )]);
        let narrow = scan_with_stats(2, 100, &[(20, 1, 100, NdvEstimate::exact(100.0))]);

        // 1. Fallible residual predicate on outer join blocks reordering.
        let inner = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(10))],
                join_type: JoinType::LeftSemi,
                ..Default::default()
            })),
            Arc::new(base.clone()),
            Arc::new(wide.clone()),
        );
        let fallible_outer = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(20))],
                non_equi_conditions: vec![fn_call("gt", vec![
                    fn_call("divide", vec![int_const(1), int_col(0)]),
                    int_const(0),
                ])],
                join_type: JoinType::LeftSemi,
                ..Default::default()
            })),
            Arc::new(inner),
            Arc::new(narrow.clone()),
        );
        assert!(reorder_expr(&fallible_outer, &stat_ctx)?.is_none());

        // 2. Mark join in the middle blocks reordering across it.
        let mark_join = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(10))],
                join_type: JoinType::RightMark,
                marker_index: Some(Symbol::new(99)),
                ..Default::default()
            })),
            Arc::new(base),
            Arc::new(wide),
        );
        let above_mark = SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                equi_conditions: vec![eq_cond(int_col(0), int_col(20))],
                join_type: JoinType::LeftSemi,
                ..Default::default()
            })),
            Arc::new(mark_join),
            Arc::new(narrow),
        );
        assert!(reorder_expr(&above_mark, &stat_ctx)?.is_none());
        Ok(())
    }
}
