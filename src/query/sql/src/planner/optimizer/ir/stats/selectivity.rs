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
use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::StatEvaluator;
use databend_common_expression::stat_distribution::ArgStat;
use databend_common_expression::stat_distribution::NdvEstimate;
use databend_common_expression::stat_distribution::ReturnStat;
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::stat_distribution::StatCount;
use databend_common_expression::types::DataType;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_statistics::TypedHistogram;

use super::constraint::ConstraintContext;
use super::constraint::ValueConstraint;
use super::constraint::clear_for_empty_result;
use super::contains::ContainsPredicate;
use crate::ColumnBinding;
use crate::ColumnSet;
use crate::Symbol;
use crate::optimizer::ir::ColumnStat;
use crate::optimizer::ir::ColumnStatSet;
use crate::optimizer::ir::CountMinSketchSet;
use crate::optimizer::ir::TopNSet;
use crate::plans::ComparisonOp;
use crate::plans::FunctionCall;
use crate::plans::ScalarExpr;

/// A default selectivity factor for a predicate
/// that we cannot estimate the selectivity for it.
/// This factor comes from the paper
/// "Access Path Selection in a Relational Database Management System"
pub const DEFAULT_SELECTIVITY: f64 = 1f64 / 5f64;
pub const UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND: f64 = 0.5_f64;
pub const MAX_SELECTIVITY: f64 = 1f64;
pub(super) const BOOLEAN_VALUE_SELECTIVITY: f64 = 0.5;
const HISTOGRAM_ROW_COUNT_TOLERANCE: f64 = 1e-9;

/// How estimated selectivities of AND-ed predicates are combined.
///
/// Each child of `and_filters` is estimated against the same input rows. Combining
/// them needs an assumption about how the predicates relate:
/// - `Independent` (default): predicates on disjoint column sets are assumed
///   independent and their estimates multiplied; predicates connected by shared
///   columns are first reduced with `Min`, so a range split into `>=` and `<=` or a
///   pair like `x = 5 AND x != 3` is not double-counted.
/// - `Min`: keep the narrowest single estimate (predicates fully correlated).
///   This was the historical behaviour; it is retained as an escape hatch for
///   workloads whose filter columns are strongly correlated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterAndStrategy {
    Independent,
    Min,
}

impl FilterAndStrategy {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "independent" => Some(Self::Independent),
            "min" => Some(Self::Min),
            _ => None,
        }
    }

    /// Combine numeric child selectivities. `estimates` pairs each estimate with the
    /// columns its predicate references (empty when unknown).
    fn combine(self, estimates: &[(f64, ColumnSet)]) -> f64 {
        match self {
            Self::Min => estimates.iter().map(|(n, _)| *n).fold(1.0, f64::min),
            Self::Independent => {
                // Group predicates whose column sets overlap; take min inside a
                // group, then multiply across groups. Predicates without column
                // references (empty set) each form their own group.
                let mut groups: Vec<(f64, ColumnSet)> = Vec::new();
                for (n, columns) in estimates {
                    if columns.is_empty() {
                        groups.push((*n, ColumnSet::new()));
                        continue;
                    }
                    let mut group_n = *n;
                    let mut group = columns.clone();
                    // Existing groups are pairwise disjoint. A child can bridge
                    // several of them, so consume every intersecting group before
                    // inserting their union and multiplying independent groups.
                    groups.retain_mut(|(existing_n, existing_group)| {
                        if existing_group.is_disjoint(columns) {
                            return true;
                        }
                        group_n = group_n.min(*existing_n);
                        group.append(existing_group);
                        false
                    });
                    groups.push((group_n, group));
                }
                let mut sels: Vec<f64> = groups.iter().map(|(n, _)| *n).collect();
                let prod: f64 = sels.iter().copied().product();
                if sels.len() > 1 && prod > 0.0 && prod < 1e-4 {
                    sels.sort_by(f64::total_cmp);
                    let (mut b, mut e) = (sels[0], 0.5_f64);
                    for &s in &sels[1..] {
                        b *= s.powf(e);
                        e *= 0.5;
                    }
                    return b.min(1e-4).clamp(prod, sels[0]);
                }
                prod
            }
        }
    }
}

/// Discard histograms once fewer than this fraction of their distinct values
/// survive. Neither synthetic nor sampled bucket positions describe the survivors
/// of independent thinning. Keep the separate coarse column stats.
const MIN_DISTINCT_RETENTION: f64 = 0.5;

fn discard_sparse_histogram(column_stat: &mut ColumnStat) {
    if column_stat
        .histogram()
        .is_some_and(|histogram| histogram.is_range_sparse(MIN_DISTINCT_RETENTION))
    {
        column_stat.clear_histogram();
    }
}

/// Some constants for like predicate selectivity estimation.
const FIXED_CHAR_SEL: f64 = 0.5;
const ANY_CHAR_SEL: f64 = 0.9; // not 1, since it won't match end-of-string
const FULL_WILDCARD_SEL: f64 = 2.0;

pub struct SelectivityEstimator {
    cardinality: StatCardinality,
    column_stats: ColumnStatSet,
    top_n: TopNSet,
    count_min_sketch: CountMinSketchSet,
    overrides: ColumnStatSet,
    and_strategy: FilterAndStrategy,
    proven_empty: bool,
}

impl SelectivityEstimator {
    /// Estimate the non-null match fraction using PostgreSQL's LIKE heuristic.
    pub fn like_selectivity(patt: &str) -> f64 {
        let mut sel = 1.0_f64;

        // Skip any leading %; it's already factored into initial sel
        let mut chars = patt.chars().peekable();
        if matches!(chars.peek(), Some(&'%') | Some(&'_')) {
            chars.next(); // consume the leading %
        }

        while let Some(c) = chars.next() {
            match c {
                '%' => sel *= FULL_WILDCARD_SEL,
                '_' => sel *= ANY_CHAR_SEL,
                '\\' => {
                    if chars.peek().is_some() {
                        chars.next();
                    }
                    sel *= FIXED_CHAR_SEL;
                }
                _ => sel *= FIXED_CHAR_SEL,
            }
        }

        // Could get sel > 1 if multiple wildcards
        if sel > 1.0 {
            sel = 1.0;
        }
        sel
    }

    pub fn new(input_stat: ColumnStatSet, cardinality: StatCardinality) -> Self {
        Self {
            cardinality,
            column_stats: input_stat,
            top_n: TopNSet::new(),
            count_min_sketch: CountMinSketchSet::new(),
            overrides: ColumnStatSet::new(),
            and_strategy: FilterAndStrategy::Independent,
            proven_empty: false,
        }
    }

    pub fn with_and_strategy(mut self, and_strategy: FilterAndStrategy) -> Self {
        self.and_strategy = and_strategy;
        self
    }

    pub fn with_top_n(mut self, top_n: TopNSet) -> Self {
        self.top_n = top_n;
        self
    }

    pub fn with_count_min_sketch(mut self, count_min_sketch: CountMinSketchSet) -> Self {
        self.count_min_sketch = count_min_sketch;
        self
    }

    fn merged_column_stats(&self) -> ColumnStatSet {
        let mut merged = self.column_stats.clone();
        merged.extend(self.overrides.clone());
        merged
    }

    pub fn column_stats(&self) -> ColumnStatSet {
        self.merged_column_stats()
    }

    /// Returns true when the last `apply` proved that the predicates return no
    /// rows: the input is exactly empty, or the predicates are false for every
    /// value of their column types.
    ///
    /// This is stronger than an estimated cardinality of zero. Column
    /// statistics may be stale or approximate, so a contradiction found only
    /// through statistics-derived domains is not a proof.
    pub fn is_proven_empty(&self) -> bool {
        self.proven_empty
    }

    pub fn into_column_stats(self) -> ColumnStatSet {
        if self.overrides.is_empty() {
            return self.column_stats;
        }
        let mut merged = self.column_stats;
        merged.extend(self.overrides);
        merged
    }

    pub fn apply(&mut self, predicates: &[ScalarExpr], func_ctx: &FunctionContext) -> Result<f64> {
        let cardinality = self.apply_predicates(predicates, func_ctx)?;
        self.proven_empty = self.cardinality == StatCardinality::Exact(0)
            || (cardinality == 0.0 && predicates_are_unsatisfiable(predicates, func_ctx)?);
        // Keep the input histogram until range comparisons have selected their
        // sparse fallback, but never export its untrusted positional model. This
        // also covers constant predicates and columns thinned by this filter.
        for column_stat in self
            .column_stats
            .values_mut()
            .chain(self.overrides.values_mut())
        {
            discard_sparse_histogram(column_stat);
        }
        Ok(cardinality)
    }

    fn apply_predicates(
        &mut self,
        predicates: &[ScalarExpr],
        func_ctx: &FunctionContext,
    ) -> Result<f64> {
        if self.cardinality == StatCardinality::Exact(0) {
            self.clear_column_stats_for_empty_result();
            return Ok(0.0);
        }

        let expr = conjunction(predicates)?.as_expr()?;
        let input_domains = self.build_input_domains(&expr)?;
        let (expr, output_domain) = ConstantFolder::fold_with_domain(
            Cow::Owned(expr),
            &input_domains,
            func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // ConstantFolder owns expression/domain reasoning: boolean shortcuts and
        // contradictions visible from input column domains. It can still leave
        // SQL-truthy constants such as `WHERE 1`, so handle constant predicates
        // here before falling through to estimation rules.
        if let Expr::Constant(constant) = expr.as_ref() {
            return match constant_filter_truthiness(&constant.scalar) {
                Some(true) => Ok(self.cardinality.value()),
                Some(false) => {
                    self.clear_column_stats_for_empty_result();
                    Ok(0.0)
                }
                None => {
                    // Non-boolean constants can survive folding in legacy SQL
                    // truthiness paths. Leave the exact interpretation to
                    // execution and use the normal unknown-filter fallback.
                    Ok(self.apply_selectivity_to_column_stats(
                        Selectivity::Unknown,
                        &ColumnSet::new(),
                        &ColumnSet::new(),
                    ))
                }
            };
        }
        if output_domain.as_ref().is_some_and(|domain| match domain {
            Domain::Boolean(domain)
            | Domain::Nullable(NullableDomain {
                value: Some(deref!(Domain::Boolean(domain))),
                ..
            }) => !domain.has_true,
            _ => false,
        }) {
            self.clear_column_stats_for_empty_result();
            return Ok(0.0);
        }

        let mut visitor = SelectivityVisitor {
            cardinality: self.cardinality,
            selectivity: Selectivity::Unknown,
            constraint_context: ConstraintContext::And,
            column_stats: &self.column_stats,
            top_n: &self.top_n,
            count_min_sketch: &self.count_min_sketch,
            column_row_scales: None,
            func_ctx,
            constraints: ValueConstraintState::default(),
            and_strategy: self.and_strategy,
        };
        visitor.visit_expr(&expr)?;

        let SelectivityVisitor {
            selectivity,
            constraints,
            ..
        } = visitor;
        let not_null_columns = constraints.not_null_columns();
        let null_selected_columns = constraints.null_selected_columns();
        self.overrides = constraints.apply_to_column_stats(&self.column_stats)?;
        let output_cardinality = self.apply_selectivity_to_column_stats(
            selectivity,
            &not_null_columns,
            &null_selected_columns,
        );

        Ok(output_cardinality)
    }

    fn build_input_domains(
        &self,
        expr: &Expr<ColumnBinding>,
    ) -> Result<HashMap<ColumnBinding, Domain>> {
        build_input_domains(expr, &self.column_stats)
    }

    fn clear_column_stats_for_empty_result(&mut self) {
        for (index, column_stat) in &self.column_stats {
            let mut column_stat = column_stat.clone();
            clear_for_empty_result(&mut column_stat);
            self.overrides.insert(*index, column_stat);
        }
    }

    // Apply the predicate estimate to column stats and return output rows.
    fn apply_selectivity_to_column_stats(
        &mut self,
        selectivity: Selectivity,
        not_null_columns: &ColumnSet,
        null_selected_columns: &ColumnSet,
    ) -> f64 {
        let input_cardinality = self.cardinality.value();
        let selectivity = match selectivity {
            Selectivity::Unknown => DEFAULT_SELECTIVITY,
            Selectivity::LowerBound => UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND,
            Selectivity::Zero => {
                self.clear_column_stats_for_empty_result();
                return 0.0;
            }
            Selectivity::All => return input_cardinality,
            Selectivity::N(n) => n,
        };

        if selectivity == MAX_SELECTIVITY {
            return input_cardinality;
        }
        if selectivity == 0.0 {
            return 0.0;
        }

        let mut estimated_cardinality = input_cardinality * selectivity;
        let floor_to_one = input_cardinality >= 1.0
            && selectivity > 0.0
            && (selectivity < 1e-4 || estimated_cardinality < 0.005);
        if floor_to_one && estimated_cardinality < 1.0 {
            estimated_cardinality = 1.0;
        }
        let mut final_cardinality = estimated_cardinality;
        for (index, column_stat) in &self.column_stats {
            if let Some(override_stat) = self.overrides.get_mut(index) {
                if not_null_columns.contains(index) {
                    match override_stat {
                        ColumnStat::Boolean {
                            ndv, null_count, ..
                        }
                        | ColumnStat::Int {
                            ndv, null_count, ..
                        }
                        | ColumnStat::UInt {
                            ndv, null_count, ..
                        }
                        | ColumnStat::Float {
                            ndv, null_count, ..
                        }
                        | ColumnStat::Bytes {
                            ndv, null_count, ..
                        } => {
                            *null_count = StatCount::exact(0);
                            *ndv = ndv.reduce(estimated_cardinality);
                        }
                        ColumnStat::AllNull { null_count } => {
                            *null_count = StatCount::exact(0);
                        }
                    }
                    if let Some(aligned_cardinality) =
                        align_histogram_with_cardinality(override_stat, estimated_cardinality)
                    {
                        final_cardinality = final_cardinality.min(aligned_cardinality);
                    }
                    continue;
                }
                // Value constraints have already been materialized into
                // `override_stat`. If a constrained histogram is still
                // available, use it as the row-mass boundary for the output;
                // otherwise only apply the remaining global selectivity to the
                // coarse stats.
                let input_non_null = non_null_values(input_cardinality, column_stat.null_count());
                let reduced_input_ndv = column_stat
                    .ndv()
                    .reduce_by_selectivity(input_non_null, selectivity);
                let coarse_fields = match override_stat {
                    ColumnStat::Int {
                        histogram: Some(_), ..
                    }
                    | ColumnStat::UInt {
                        histogram: Some(_), ..
                    }
                    | ColumnStat::Float {
                        histogram: Some(_), ..
                    }
                    | ColumnStat::Bytes {
                        histogram: Some(_), ..
                    } => {
                        if let Some(aligned_cardinality) =
                            align_histogram_with_cardinality(override_stat, estimated_cardinality)
                        {
                            final_cardinality = final_cardinality.min(aligned_cardinality);
                        }
                        None
                    }
                    ColumnStat::Boolean {
                        min,
                        max,
                        ndv,
                        null_count,
                    } if min != max => Some((ndv, null_count)),
                    ColumnStat::Int {
                        min,
                        max,
                        ndv,
                        null_count,
                        histogram: None,
                    } if min != max => Some((ndv, null_count)),
                    ColumnStat::UInt {
                        min,
                        max,
                        ndv,
                        null_count,
                        histogram: None,
                    } if min != max => Some((ndv, null_count)),
                    ColumnStat::Float {
                        min,
                        max,
                        ndv,
                        null_count,
                        histogram: None,
                    } if min != max => Some((ndv, null_count)),
                    ColumnStat::Bytes {
                        min,
                        max,
                        ndv,
                        null_count,
                        histogram: None,
                    } if min != max => Some((ndv, null_count)),
                    ColumnStat::AllNull { null_count } => {
                        *null_count = if null_selected_columns.contains(index) {
                            null_count.reduce(estimated_cardinality)
                        } else {
                            null_count.reduce_by_selectivity(selectivity)
                        };
                        None
                    }
                    ColumnStat::Boolean { null_count, .. }
                    | ColumnStat::Int { null_count, .. }
                    | ColumnStat::UInt { null_count, .. }
                    | ColumnStat::Float { null_count, .. }
                    | ColumnStat::Bytes { null_count, .. } => {
                        if null_selected_columns.contains(index) {
                            *null_count = null_count.reduce(estimated_cardinality);
                        }
                        None
                    }
                };
                if let Some((ndv, null_count)) = coarse_fields {
                    *ndv = ndv.min(reduced_input_ndv);
                    *null_count = if null_selected_columns.contains(index) {
                        null_count.reduce(estimated_cardinality)
                    } else {
                        null_count.reduce_by_selectivity(selectivity)
                    };
                }
                continue;
            }
            let mut column_stat = column_stat.clone();
            let input_null_count = column_stat.null_count();
            column_stat.set_null_count(input_null_count.reduce_by_selectivity(selectivity));
            let input_non_null = non_null_values(input_cardinality, input_null_count);
            match &mut column_stat {
                ColumnStat::Int { ndv, histogram, .. } => {
                    scale_histogram_after_selectivity(ndv, histogram, input_non_null, selectivity)
                }
                ColumnStat::UInt { ndv, histogram, .. } => {
                    scale_histogram_after_selectivity(ndv, histogram, input_non_null, selectivity)
                }
                ColumnStat::Float { ndv, histogram, .. } => {
                    scale_histogram_after_selectivity(ndv, histogram, input_non_null, selectivity)
                }
                ColumnStat::Bytes { ndv, histogram, .. } => {
                    scale_histogram_after_selectivity(ndv, histogram, input_non_null, selectivity)
                }
                ColumnStat::Boolean { ndv, .. } => {
                    *ndv = ndv.reduce_by_selectivity(input_non_null, selectivity);
                }
                ColumnStat::AllNull { .. } => {}
            }

            self.overrides.insert(*index, column_stat);
        }

        if floor_to_one && final_cardinality > 0.0 && final_cardinality < 1.0 {
            final_cardinality = 1.0;
        }
        final_cardinality
    }
}

fn conjunction(predicates: &[ScalarExpr]) -> Result<ScalarExpr> {
    Ok(match predicates {
        [pred] => pred.clone(),
        predicates => ScalarExpr::FunctionCall(FunctionCall::new(
            None,
            "and_filters",
            vec![],
            predicates.to_vec(),
        )?),
    })
}

/// Returns true when the predicates are false for every input row.
///
/// Folds with the full domain of each column type instead of the
/// statistics-derived domains used for estimation, so the answer does not
/// depend on column statistics.
fn predicates_are_unsatisfiable(
    predicates: &[ScalarExpr],
    func_ctx: &FunctionContext,
) -> Result<bool> {
    if predicates.is_empty() {
        return Ok(false);
    }
    let expr = conjunction(predicates)?.as_expr()?;
    let input_domains = expr
        .column_refs()
        .into_iter()
        .map(|(binding, data_type)| (binding, Domain::full(&data_type)))
        .collect::<HashMap<_, _>>();
    let (expr, output_domain) = ConstantFolder::fold_with_domain(
        Cow::Owned(expr),
        &input_domains,
        func_ctx,
        &BUILTIN_FUNCTIONS,
    );
    Ok(matches!(
        deterministic_folded_selectivity(&expr, output_domain.as_ref()),
        Some(Selectivity::Zero)
    ))
}

fn build_input_domains(
    expr: &Expr<ColumnBinding>,
    column_stats: &ColumnStatSet,
) -> Result<HashMap<ColumnBinding, Domain>> {
    expr.column_refs()
        .into_iter()
        .map(|(binding, data_type)| {
            let Some(column_stat) = column_stats.get(&binding.index) else {
                return Ok((binding, Domain::full(&data_type)));
            };

            if !matches!(
                data_type.remove_nullable(),
                DataType::Boolean
                    | DataType::String
                    | DataType::Number(_)
                    | DataType::Decimal(_)
                    | DataType::Date
                    | DataType::Timestamp
            ) {
                return Ok((binding, Domain::full(&data_type)));
            }

            match ArgStat::from_column_stat(column_stat, &data_type) {
                Ok(arg_stat) => Ok((binding, arg_stat.domain)),
                Err(msg) => {
                    log::warn!(
                        data_type:?,
                        column_stat:?,
                        msg;
                        "Failed to build input domain"
                    );
                    Ok((binding, Domain::full(&data_type)))
                }
            }
        })
        .collect()
}

fn scaled_histogram_ndv(original_upper: f64, histogram_ndv: NdvEstimate) -> NdvEstimate {
    let upper = histogram_ndv.upper.min(original_upper);
    match histogram_ndv.expected {
        Some(expected) => NdvEstimate::new(expected.min(upper), upper),
        None => NdvEstimate::upper_bound(upper),
    }
}

fn scale_histogram_after_selectivity<T>(
    ndv: &mut NdvEstimate,
    histogram: &mut Option<TypedHistogram<T>>,
    input_non_null: f64,
    selectivity: f64,
) {
    if let Some(value_histogram) = histogram.as_mut() {
        let ndv_upper = ndv.upper;
        value_histogram.scale_counts(selectivity);
        *ndv = scaled_histogram_ndv(ndv_upper, value_histogram.ndv());
        if ndv.expected.is_some_and(|ndv| ndv <= 2.0) {
            *histogram = None;
        }
    } else {
        *ndv = ndv.reduce_by_selectivity(input_non_null, selectivity);
    }
}

pub(super) fn non_null_values(cardinality: f64, null_count: StatCount) -> f64 {
    (cardinality - null_count.expected())
        .max(0.0)
        .min(cardinality)
}

// Align a histogram before it is consumed as a row distribution.
//
// Callers pass total cardinality. Histograms only describe non-null values, so
// this function applies `null_count` internally instead of letting each caller
// decide how to derive the histogram row target.
//
// Only oversized histograms are scaled down. Scaling is an unknown-value filter:
// it aligns row mass but does not prove which values survived, so NDV is derived
// from histogram row scaling while preserving the previous upper cap.
pub(super) fn align_histogram_with_cardinality(
    column_stat: &mut ColumnStat,
    cardinality: f64,
) -> Option<f64> {
    // An untrusted positional model must not cap a fallback estimate by its
    // modeled row mass, even when it is already smaller than the target.
    discard_sparse_histogram(column_stat);
    if !cardinality.is_finite() || cardinality < 0.0 {
        return None;
    }
    let null_count = column_stat.null_count();
    let null_count = null_count.expected().min(cardinality).max(0.0);
    let target_num_values = cardinality - null_count;

    let aligned_cardinality = match column_stat {
        ColumnStat::Int { ndv, histogram, .. } => {
            align_typed_histogram(ndv, histogram, target_num_values, null_count, cardinality)
        }
        ColumnStat::UInt { ndv, histogram, .. } => {
            align_typed_histogram(ndv, histogram, target_num_values, null_count, cardinality)
        }
        ColumnStat::Float { ndv, histogram, .. } => {
            align_typed_histogram(ndv, histogram, target_num_values, null_count, cardinality)
        }
        ColumnStat::Bytes { ndv, histogram, .. } => {
            align_typed_histogram(ndv, histogram, target_num_values, null_count, cardinality)
        }
        ColumnStat::Boolean { .. } | ColumnStat::AllNull { .. } => None,
    };
    discard_sparse_histogram(column_stat);
    aligned_cardinality
}

fn align_typed_histogram<T>(
    ndv: &mut NdvEstimate,
    histogram: &mut Option<TypedHistogram<T>>,
    target_num_values: f64,
    null_count: f64,
    cardinality: f64,
) -> Option<f64> {
    let current_num_values = histogram.as_ref()?.num_values();
    if current_num_values <= 0.0 {
        return None;
    }
    if current_num_values <= target_num_values * (1.0 + HISTOGRAM_ROW_COUNT_TOLERANCE) {
        return Some((current_num_values + null_count).min(cardinality));
    }

    let factor = target_num_values / current_num_values;
    let ndv_upper = ndv.upper;
    let histogram = histogram.as_mut()?;
    histogram.scale_counts(factor);
    *ndv = scaled_histogram_ndv(ndv_upper, histogram.ndv());
    Some(cardinality)
}

fn constant_filter_truthiness(scalar: &Scalar) -> Option<bool> {
    match scalar {
        Scalar::Null => Some(false),
        Scalar::Boolean(value) => Some(*value),
        _ => scalar
            .clone()
            .to_datum()
            .and_then(|datum| datum.as_double().ok())
            .map(|value| value != 0.0),
    }
}

fn deterministic_folded_selectivity(
    expr: &Expr<ColumnBinding>,
    output_domain: Option<&Domain>,
) -> Option<Selectivity> {
    if let Expr::Constant(constant) = expr {
        return Some(
            constant_filter_truthiness(&constant.scalar)
                .map(|value| {
                    if value {
                        Selectivity::All
                    } else {
                        Selectivity::Zero
                    }
                })
                .unwrap_or(Selectivity::Unknown),
        );
    }

    match output_domain? {
        Domain::Boolean(domain) if !domain.has_true => Some(Selectivity::Zero),
        Domain::Boolean(domain) if !domain.has_false => Some(Selectivity::All),
        Domain::Nullable(NullableDomain { value: None, .. }) => Some(Selectivity::Zero),
        Domain::Nullable(NullableDomain {
            value: Some(deref!(Domain::Boolean(domain))),
            ..
        }) if !domain.has_true => Some(Selectivity::Zero),
        Domain::Nullable(NullableDomain {
            has_null: false,
            value: Some(deref!(Domain::Boolean(domain))),
        }) if !domain.has_false => Some(Selectivity::All),
        _ => None,
    }
}

// SelectivityVisitor consumes the expression after ConstantFolder has applied
// expression/domain reasoning. Deterministic predicate truth, boolean
// short-circuiting, and contradictions visible from input domains should already
// be represented as constants or expression domains here.
//
// The visitor estimates the remaining predicates and records ValueConstraints
// only as column-statistics propagation hints for AND-context predicates. Those
// constraints may refine bounds, null counts, NDV limits, and histograms, but
// they must not become a second deterministic solver for predicate truth or
// filter cardinality.
#[derive(Clone)]
pub(crate) struct SelectivityVisitor<'a> {
    pub(super) cardinality: StatCardinality,
    selectivity: Selectivity,
    pub(super) constraint_context: ConstraintContext,
    pub(super) column_stats: &'a ColumnStatSet,
    top_n: &'a TopNSet,
    count_min_sketch: &'a CountMinSketchSet,
    column_row_scales: Option<&'a HashMap<Symbol, StatCardinality>>,
    func_ctx: &'a FunctionContext,
    pub(super) constraints: ValueConstraintState,
    and_strategy: FilterAndStrategy,
}

#[derive(Clone, Default)]
pub(super) struct ValueConstraintState {
    pending: HashMap<Symbol, Vec<ValueConstraint>>,
}

struct MaterializedColumnStats {
    column_stats: ColumnStatSet,
    cardinality: f64,
    /// A referenced column carries a constraint whose share of rows is
    /// unknown; that column keeps its input statistics and `cardinality` does
    /// not account for it.
    unquantified: bool,
}

impl ValueConstraintState {
    fn not_null_columns(&self) -> ColumnSet {
        self.pending
            .iter()
            .filter_map(|(index, constraints)| {
                constraints
                    .iter()
                    .any(|constraint| matches!(constraint, ValueConstraint::NotNull))
                    .then_some(*index)
            })
            .collect()
    }

    fn null_selected_columns(&self) -> ColumnSet {
        self.pending
            .iter()
            .filter_map(|(index, constraints)| {
                let selects_null = constraints.iter().any(|c| {
                    matches!(c, ValueConstraint::In {
                        not_null: false,
                        ..
                    })
                });
                let rejects_null = constraints.iter().any(|c| {
                    matches!(
                        c,
                        ValueConstraint::NotNull
                            | ValueConstraint::Eq(_)
                            | ValueConstraint::Range { .. }
                            | ValueConstraint::In { not_null: true, .. }
                    )
                });
                (selects_null && !rejects_null).then_some(*index)
            })
            .collect()
    }

    pub(super) fn apply_to_column_stat(
        &self,
        index: Symbol,
        column_stat: &ColumnStat,
    ) -> Result<ColumnStat> {
        let mut column_stat = column_stat.clone();
        // Coarse bounds remain useful, but clipping sparse buckets would turn
        // the discarded positional assumption into NDV and cardinality caps.
        discard_sparse_histogram(&mut column_stat);
        let Some(constraints) = self.pending.get(&index) else {
            return Ok(column_stat);
        };
        ValueConstraint::apply_all(column_stat, constraints)
    }

    pub(super) fn add(
        &mut self,
        column_stats: &ColumnStatSet,
        index: Symbol,
        constraint: ValueConstraint,
    ) -> Result<()> {
        if !column_stats.contains_key(&index) {
            return Ok(());
        }
        let mut constraints = self.pending.get(&index).cloned().unwrap_or_default();
        constraints.push(constraint);
        self.pending.insert(index, constraints);
        Ok(())
    }

    fn apply_to_column_stats(&self, column_stats: &ColumnStatSet) -> Result<ColumnStatSet> {
        let mut constrained_stats = ColumnStatSet::new();
        for index in self.pending.keys() {
            let Some(column_stat) = column_stats.get(index) else {
                continue;
            };
            let column_stat = self.apply_to_column_stat(*index, column_stat)?;
            constrained_stats.insert(*index, column_stat);
        }
        Ok(constrained_stats)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub enum Selectivity {
    #[default]
    Unknown,
    LowerBound,
    // A deterministic false predicate produced by constants, boolean logic, or
    // exact local rules. This is stronger than an estimated `N(0.0)`.
    Zero,
    // A deterministic true predicate produced by constants, boolean logic, or
    // exact local rules. This is stronger than an estimated `N(1.0)`.
    All,
    N(f64),
}

pub(super) type ExprCall = databend_common_expression::FunctionCall<ColumnBinding>;

impl Selectivity {
    pub(super) fn checked_estimate(value: f64) -> Result<Self> {
        if value.is_finite() && (0.0..=1.0).contains(&value) {
            return Ok(Selectivity::N(value));
        }

        let msg = format!("invalid selectivity estimate: {value:?}");
        log::warn!(msg; "Invalid selectivity estimate");
        Ok(Selectivity::Unknown)
    }
}

pub(super) fn constrained_column_cardinality(
    input_stat: &ColumnStat,
    constrained_stat: &ColumnStat,
    input_cardinality: f64,
) -> Option<f64> {
    if input_cardinality <= 0.0 {
        return Some(0.0);
    }
    if constrained_stat.ndv().upper == 0.0 {
        return Some(
            constrained_stat
                .null_count()
                .expected()
                .min(input_cardinality),
        );
    }
    if let Some(histogram) = constrained_stat.histogram() {
        return Some(histogram.num_values() + constrained_stat.null_count().expected());
    }
    // An upper-only NDV says nothing about how many rows each value holds;
    // the constraint stays unquantified and the caller evaluates the predicate
    // against the unconstrained input instead.
    let input_ndv = input_stat.ndv().expected?;
    let constrained_ndv = constrained_stat.ndv().expected?;
    if input_ndv <= 0.0 {
        return None;
    }

    let input_non_null = non_null_values(input_cardinality, input_stat.null_count());
    Some(constrained_stat.null_count().expected() + input_non_null * (constrained_ndv / input_ndv))
}

impl SelectivityVisitor<'_> {
    pub(crate) fn estimate(
        predicate: &ScalarExpr,
        cardinality: StatCardinality,
        column_stats: &ColumnStatSet,
        top_n: &TopNSet,
        count_min_sketch: &CountMinSketchSet,
        column_row_scales: &HashMap<Symbol, StatCardinality>,
        func_ctx: &FunctionContext,
        and_strategy: FilterAndStrategy,
    ) -> Result<Selectivity> {
        if cardinality.is_zero() {
            return Ok(Selectivity::Zero);
        }
        let expr = predicate.as_expr()?;
        // This direct visitor entry is used for Join residuals, which do not pass through
        // SelectivityEstimator::apply. Fold here so domain contradictions and tautologies retain
        // their deterministic Zero/All semantics instead of becoming probability estimates.
        let input_domains = build_input_domains(&expr, column_stats)?;
        let (expr, output_domain) = ConstantFolder::fold_with_domain(
            Cow::Owned(expr),
            &input_domains,
            func_ctx,
            &BUILTIN_FUNCTIONS,
        );
        if let Some(selectivity) = deterministic_folded_selectivity(&expr, output_domain.as_ref()) {
            return Ok(selectivity);
        }
        let mut visitor = SelectivityVisitor {
            cardinality,
            selectivity: Selectivity::Unknown,
            constraint_context: ConstraintContext::And,
            column_stats,
            top_n,
            count_min_sketch,
            column_row_scales: Some(column_row_scales),
            func_ctx,
            constraints: ValueConstraintState::default(),
            and_strategy,
        };
        visitor.visit_expr(expr.as_ref())?;
        Ok(visitor.selectivity)
    }

    fn column_row_scale(&self, index: Symbol) -> StatCardinality {
        self.column_row_scales
            .and_then(|scales| scales.get(&index))
            .copied()
            .unwrap_or_else(|| StatCardinality::exact(1))
    }

    pub(super) fn column_stat_for_input(&self, index: Symbol, stat: &ColumnStat) -> ColumnStat {
        let mut stat = stat.clone();
        // Normalize a side-local distribution to the visitor's input population. For Join
        // residuals the scale is the peer cardinality; ordinary filters leave it at one.
        stat.scale_row_mass(self.column_row_scale(index));
        discard_sparse_histogram(&mut stat);
        stat
    }

    fn materialize_column_stats(
        &self,
        expr: &Expr<ColumnBinding>,
    ) -> Result<Option<MaterializedColumnStats>> {
        let column_refs = expr.column_refs();
        if column_refs.is_empty() {
            return Ok(None);
        }

        let mut column_stats = ColumnStatSet::new();
        let mut cardinality = self.cardinality.value();
        let mut unquantified = false;
        for (binding, _) in column_refs {
            if column_stats.contains_key(&binding.index) {
                continue;
            }
            let Some(column_stat) = self.column_stats.get(&binding.index) else {
                return Ok(None);
            };
            let mut input_stat = self.column_stat_for_input(binding.index, column_stat);
            align_histogram_with_cardinality(&mut input_stat, self.cardinality.value());
            let constrained_stat = self
                .constraints
                .apply_to_column_stat(binding.index, &input_stat)?;
            match constrained_column_cardinality(
                &input_stat,
                &constrained_stat,
                self.cardinality.value(),
            ) {
                Some(constrained_cardinality) => {
                    cardinality = cardinality.min(constrained_cardinality);
                    column_stats.insert(binding.index, constrained_stat);
                }
                // The constraint's share of rows is unknown. Keep the input
                // statistics so the predicate is evaluated against the real
                // bounds (a range still gets its uniform estimate; an equality
                // on an upper-only NDV stays unknown) rather than against
                // statistics that already satisfy it.
                None => {
                    unquantified = true;
                    column_stats.insert(binding.index, input_stat);
                }
            }
        }

        Ok(Some(MaterializedColumnStats {
            column_stats,
            cardinality,
            unquantified,
        }))
    }

    fn build_input_stats<'s>(
        &'s self,
        expr: &Expr<ColumnBinding>,
        column_stats: &'s ColumnStatSet,
    ) -> Result<Option<HashMap<ColumnBinding, ArgStat<'s>>>> {
        let column_refs = expr.column_refs();
        if column_refs.is_empty() {
            return Ok(None);
        }

        let mut input_stats = HashMap::with_capacity(column_refs.len());
        for (binding, data_type) in column_refs {
            let Some(column_stat) = column_stats.get(&binding.index) else {
                return Ok(None);
            };

            match data_type.remove_nullable() {
                DataType::Boolean
                | DataType::Binary
                | DataType::String
                | DataType::Number(_)
                | DataType::Decimal(_)
                | DataType::Date
                | DataType::Timestamp => (),
                _ => return Ok(None),
            }

            match ArgStat::from_column_stat(column_stat, &data_type) {
                Ok(arg_stat) => {
                    input_stats.insert(binding, arg_stat);
                }
                Err(msg) => {
                    return if cfg!(debug_assertions) {
                        Err(ErrorCode::Internal(format!(
                            "Failed to_arg_stat {msg} {:?} {:?}",
                            column_stat, data_type
                        )))
                    } else {
                        log::warn!(data_type:?, msg; "to_arg_stat failed");
                        Ok(None)
                    };
                }
            }
        }

        Ok(Some(input_stats))
    }

    fn derive_materialized_constraint_selectivity(
        &self,
        expr: &Expr<ColumnBinding>,
    ) -> Result<Selectivity> {
        let Some(materialized) = self.materialize_column_stats(expr)? else {
            return Ok(Selectivity::Unknown);
        };
        if materialized.unquantified {
            // The constraint narrowed the column but not by a known share of
            // rows; reporting the untouched cardinality would claim 1.0.
            return Ok(Selectivity::Unknown);
        }
        Selectivity::checked_estimate(materialized.cardinality / self.cardinality.value())
    }

    fn compute_comparison(&mut self, op: ComparisonOp, func: &ExprCall) -> Result<Selectivity> {
        let left = &func.args[0];
        let right = &func.args[1];
        match (left, right) {
            (Expr::ColumnRef(column_ref), Expr::Constant(constant))
            | (Expr::Constant(constant), Expr::ColumnRef(column_ref)) => {
                let column_index = column_ref.id.index;
                let op = if left.is_constant() { op.reverse() } else { op };
                if !self.column_stats.contains_key(&column_index) {
                    if matches!(column_ref.data_type.remove_nullable(), DataType::Boolean)
                        && let Scalar::Boolean(value) = constant.scalar
                    {
                        return if column_ref.data_type.is_nullable() {
                            Ok(Selectivity::Unknown)
                        } else {
                            Ok(boolean_comparison_selectivity(op, value))
                        };
                    }
                    // The column is derived column, give a small selectivity currently.
                    // Need to improve it later.
                    // Another case: column is from system table, such as numbers. We shouldn't use numbers() table to test cardinality estimation.
                    return Ok(Selectivity::LowerBound);
                }
                let column_stat = &self.column_stats[&column_index];

                let can_apply_constant_constraint =
                    is_compatible_constant_type(&column_ref.data_type, &constant.data_type);
                if !can_apply_constant_constraint {
                    return self.derive_function_selectivity(func);
                }
                let Some(const_datum) = constant.scalar.clone().to_datum() else {
                    return self.derive_function_selectivity(func);
                };

                let histogram_is_range_distorted = column_stat
                    .histogram()
                    .is_some_and(|histogram| histogram.is_range_sparse(MIN_DISTINCT_RETENTION));
                let distorted_range = matches!(
                    op,
                    ComparisonOp::GT | ComparisonOp::GTE | ComparisonOp::LT | ComparisonOp::LTE
                ) && histogram_is_range_distorted;
                if matches!(self.constraint_context, ConstraintContext::And) {
                    self.constraints.add(
                        self.column_stats,
                        column_index,
                        ValueConstraint::from_comparison(op, const_datum),
                    )?;
                    if let Some(selectivity) = self.derive_frequency_equality_selectivity(
                        column_index,
                        op,
                        &constant.scalar,
                    )? {
                        return Ok(selectivity);
                    }
                    if distorted_range {
                        return Ok(Selectivity::LowerBound);
                    }
                    return match self.derive_function_selectivity(func)? {
                        Selectivity::Unknown => self.derive_materialized_constraint_selectivity(
                            &Expr::FunctionCall(func.clone()),
                        ),
                        selectivity => Ok(selectivity),
                    };
                }
                return if distorted_range {
                    Ok(Selectivity::LowerBound)
                } else if let Some(selectivity) =
                    self.derive_frequency_equality_selectivity(column_index, op, &constant.scalar)?
                {
                    Ok(selectivity)
                } else {
                    self.derive_function_selectivity(func)
                };
            }
            _ => (),
        }

        self.derive_function_selectivity(func)
    }

    fn derive_frequency_equality_selectivity(
        &self,
        column_index: Symbol,
        op: ComparisonOp,
        scalar: &Scalar,
    ) -> Result<Option<Selectivity>> {
        if !matches!(op, ComparisonOp::Equal | ComparisonOp::NotEqual) {
            return Ok(None);
        }
        let cardinality = self.cardinality.value();
        if cardinality == 0.0 {
            let has_frequency_stats = self
                .top_n
                .get(&column_index)
                .and_then(|top_n| top_n.get_entry(scalar))
                .is_some()
                || self.count_min_sketch.contains_key(&column_index);
            return Ok(has_frequency_stats.then_some(Selectivity::N(0.0)));
        }
        let Some(column_stat) = self.column_stats.get(&column_index) else {
            return Ok(None);
        };
        let column_stat = self.column_stat_for_input(column_index, column_stat);
        let non_null_cardinality = non_null_values(cardinality, column_stat.null_count());
        let use_lower_bound = matches!(op, ComparisonOp::NotEqual);
        let Some(count) = self.derive_frequency_equality_count(
            column_index,
            &column_stat,
            non_null_cardinality,
            scalar,
            use_lower_bound,
        ) else {
            return Ok(None);
        };
        let matched = if use_lower_bound {
            non_null_cardinality - count
        } else {
            count
        };
        Selectivity::checked_estimate(matched / cardinality).map(Some)
    }

    pub(super) fn derive_frequency_equality_count(
        &self,
        column_index: Symbol,
        column_stat: &ColumnStat,
        non_null_cardinality: f64,
        scalar: &Scalar,
        use_lower_bound: bool,
    ) -> Option<f64> {
        let top_n_entry = self
            .top_n
            .get(&column_index)
            .and_then(|top_n| top_n.get_entry(scalar));
        if top_n_entry.is_some_and(|entry| entry.error == 0)
            && let Some(count) = self.derive_top_n_equality_count(
                column_index,
                column_stat,
                non_null_cardinality,
                top_n_entry.unwrap(),
                use_lower_bound,
            )
        {
            return Some(count);
        }

        if let Some(count) = self.derive_count_min_sketch_equality_count(
            column_index,
            column_stat,
            non_null_cardinality,
            scalar,
            use_lower_bound,
        ) {
            return Some(count);
        }

        top_n_entry.and_then(|entry| {
            self.derive_top_n_equality_count(
                column_index,
                column_stat,
                non_null_cardinality,
                entry,
                use_lower_bound,
            )
        })
    }

    fn derive_top_n_equality_count(
        &self,
        column_index: Symbol,
        column_stat: &ColumnStat,
        non_null_cardinality: f64,
        entry: &databend_storages_common_table_meta::meta::ColumnTopNEntry,
        use_lower_bound: bool,
    ) -> Option<f64> {
        let row_scale = self.column_row_scale(column_index).value();
        let upper_count = (entry.count as f64 * row_scale).min(non_null_cardinality);
        let lower_count =
            (entry.count.saturating_sub(entry.error) as f64 * row_scale).min(upper_count);
        if entry.error > 0
            && let Some(ndv) = column_stat.ndv().expected
            && ndv > 0.0
            && lower_count <= non_null_cardinality / ndv
        {
            return None;
        }
        Some(if use_lower_bound {
            lower_count
        } else {
            upper_count
        })
    }

    fn derive_count_min_sketch_equality_count(
        &self,
        column_index: Symbol,
        column_stat: &ColumnStat,
        non_null_cardinality: f64,
        scalar: &Scalar,
        use_lower_bound: bool,
    ) -> Option<f64> {
        let count_min_sketch = self.count_min_sketch.get(&column_index)?;
        if non_null_cardinality == 0.0 {
            return Some(0.0);
        }
        let ndv = column_stat.ndv().expected?;
        if ndv <= 0.0 {
            return None;
        }
        let estimated_count = count_min_sketch.estimate(scalar)?;

        let row_scale = self.column_row_scale(column_index).value();
        let upper_count = (estimated_count as f64 * row_scale).min(non_null_cardinality);
        let error_bound = count_min_sketch.error_bound(non_null_cardinality.ceil() as u64) as f64;
        let lower_count = (upper_count - error_bound).max(0.0);
        if lower_count <= non_null_cardinality / ndv {
            return None;
        }

        Some(if use_lower_bound {
            lower_count
        } else {
            upper_count
        })
    }

    pub(super) fn eval_expr_return_stat(
        &self,
        expr: &Expr<ColumnBinding>,
    ) -> Result<Option<(ReturnStat, StatCardinality)>> {
        let cardinality = self.cardinality.value();
        let Some(materialized) = self.materialize_column_stats(expr)? else {
            return Ok(None);
        };
        let MaterializedColumnStats {
            mut column_stats,
            cardinality: materialized_cardinality,
            ..
        } = materialized;
        let stat_cardinality_value = column_stats
            .values()
            .map(|stat| stat.null_count().expected())
            .fold(materialized_cardinality, f64::max);
        let stat_cardinality = if stat_cardinality_value == cardinality {
            self.cardinality
        } else {
            StatCardinality::estimate(stat_cardinality_value)
        };
        // Function statistics consume histograms as non-null distributions, so
        // normalize row mass at this boundary before exposing ArgStat.
        for stat in column_stats.values_mut() {
            align_histogram_with_cardinality(stat, stat_cardinality_value);
        }
        let Some(input_stats) = self.build_input_stats(expr, &column_stats)? else {
            return Ok(None);
        };
        Ok(StatEvaluator::run(
            expr,
            self.func_ctx,
            &BUILTIN_FUNCTIONS,
            stat_cardinality,
            &input_stats,
        )?
        .map(|stat| (stat.into_owned(), stat_cardinality)))
    }

    fn derive_function_selectivity(&self, func: &ExprCall) -> Result<Selectivity> {
        if matches!(self.cardinality, StatCardinality::Estimate(0.0)) {
            return Ok(Selectivity::N(0.0));
        }
        let expr = Expr::FunctionCall(func.clone());
        let Some((stat, _)) = self.eval_expr_return_stat(&expr)? else {
            return Ok(Selectivity::Unknown);
        };
        let Some(distr) = stat.boolean_distribution() else {
            return Ok(Selectivity::Unknown);
        };
        Selectivity::checked_estimate(distr.true_count.expected / self.cardinality.value())
    }

    fn compute_like(&mut self, func: &ExprCall) -> Result<Selectivity> {
        let Expr::Constant(Constant {
            scalar: Scalar::String(patt),
            ..
        }) = &func.args[1]
        else {
            return Ok(Selectivity::Unknown);
        };
        Ok(Selectivity::N(SelectivityEstimator::like_selectivity(patt)))
    }

    fn compute_is_not_null(&mut self, expr: &Expr<ColumnBinding>) -> Result<Selectivity> {
        let Expr::ColumnRef(column_ref) = expr else {
            return Ok(Selectivity::Unknown);
        };
        let Some(column_stat) = self.column_stats.get(&column_ref.id.index) else {
            return Ok(Selectivity::Unknown);
        };
        let column_stat = self.column_stat_for_input(column_ref.id.index, column_stat);
        let column_stat = self
            .constraints
            .apply_to_column_stat(column_ref.id.index, &column_stat)?;
        match self.cardinality {
            StatCardinality::Estimate(0.0) => Ok(Selectivity::N(0.0)),
            StatCardinality::Exact(cardinality) => {
                let cardinality = cardinality as f64;
                Selectivity::checked_estimate(
                    (cardinality - column_stat.null_count().expected()) / cardinality,
                )
            }
            StatCardinality::Estimate(cardinality) => Selectivity::checked_estimate(
                (cardinality - column_stat.null_count().expected()) / cardinality,
            ),
        }
    }

    fn spawn_child(&self, constraint_context: ConstraintContext) -> SelectivityVisitor<'_> {
        SelectivityVisitor {
            cardinality: self.cardinality,
            selectivity: Selectivity::Unknown,
            constraint_context,
            column_stats: self.column_stats,
            top_n: self.top_n,
            count_min_sketch: self.count_min_sketch,
            column_row_scales: self.column_row_scales,
            func_ctx: self.func_ctx,
            constraints: self.constraints.clone(),
            and_strategy: self.and_strategy,
        }
    }

    fn visit_expr(&mut self, expr: &Expr<ColumnBinding>) -> Result<()> {
        match expr {
            Expr::Constant(constant) => {
                // Top-level constants are consumed in SelectivityEstimator::apply.
                // Nested constants can still appear after domain folding, so keep
                // their boolean identity for logical composition.
                self.selectivity = constant_filter_truthiness(&constant.scalar)
                    .map(|value| {
                        if value {
                            Selectivity::All
                        } else {
                            Selectivity::Zero
                        }
                    })
                    .unwrap_or(Selectivity::Unknown);
                Ok(())
            }
            Expr::ColumnRef(column_ref) => {
                self.selectivity =
                    if matches!(column_ref.data_type.remove_nullable(), DataType::Boolean) {
                        Selectivity::N(BOOLEAN_VALUE_SELECTIVITY)
                    } else {
                        Selectivity::LowerBound
                    };
                Ok(())
            }
            Expr::Cast(cast) => self.visit_expr(&cast.expr),
            Expr::FunctionCall(func) => self.visit_function_call(func),
            Expr::LambdaFunctionCall(_) => {
                self.selectivity = Selectivity::Unknown;
                Ok(())
            }
        }
    }

    fn visit_function_call(&mut self, func: &ExprCall) -> Result<()> {
        if let Some(contains) = ContainsPredicate::try_match(func) {
            self.selectivity = self.compute_contains(&contains)?;
            return Ok(());
        }
        let func_name = func.function.signature.name.as_str();
        match func_name {
            "and_filters" => {
                // Logical composition here combines estimates for predicates that
                // survived constant folding. It should not duplicate expression-only
                // boolean simplification such as `false AND x`.
                let mut has_unknown = false;
                let mut has_lower_bound = false;
                let mut has_zero = false;
                let mut estimates: Vec<(f64, ColumnSet)> = Vec::new();
                for arg in &func.args {
                    let mut sub_visitor = self.spawn_child(ConstraintContext::And);
                    sub_visitor.visit_expr(arg)?;
                    let SelectivityVisitor {
                        selectivity,
                        constraints,
                        ..
                    } = sub_visitor;
                    match selectivity {
                        Selectivity::Unknown => has_unknown = true,
                        Selectivity::LowerBound => has_lower_bound = true,
                        Selectivity::Zero => has_zero = true,
                        Selectivity::All => {}
                        Selectivity::N(n) => {
                            // Constraints are accumulated across AND children,
                            // but each child estimate is still measured against
                            // the original input rows. How the per-child
                            // estimates combine depends on whether the predicates
                            // are assumed correlated (min) or independent
                            // (product); see `FilterAndStrategy`.
                            let columns = arg
                                .column_refs()
                                .into_keys()
                                .map(|binding| binding.index)
                                .collect();
                            estimates.push((n, columns));
                        }
                    }
                    self.constraints = constraints;
                }
                let has_n = !estimates.is_empty();
                let acc = if has_zero {
                    0.0
                } else {
                    self.and_strategy.combine(&estimates)
                };

                self.selectivity = if has_zero {
                    Selectivity::Zero
                } else if has_n && acc < UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND {
                    Selectivity::N(acc)
                } else if has_unknown {
                    Selectivity::Unknown
                } else if has_lower_bound {
                    Selectivity::LowerBound
                } else if has_n {
                    Selectivity::N(acc)
                } else {
                    Selectivity::All
                };
            }

            "or_filters" => {
                // Keep constant false as `Zero` for boolean composition, but keep
                // numeric `N(0.0)` as an estimate that does not prove emptiness.
                let mut has_unknown = false;
                let mut has_lower_bound = false;
                let mut has_zero = false;
                let mut has_all = false;
                let mut acc = 0.0_f64;
                let mut has_numeric_selectivity = false;
                for arg in &func.args {
                    let mut sub_visitor = self.spawn_child(ConstraintContext::Or);
                    sub_visitor.visit_expr(arg)?;
                    match sub_visitor.selectivity {
                        Selectivity::Unknown => has_unknown = true,
                        Selectivity::LowerBound => has_lower_bound = true,
                        Selectivity::Zero => has_zero = true,
                        Selectivity::All => has_all = true,
                        Selectivity::N(n) => {
                            has_numeric_selectivity = true;
                            acc += (1.0 - acc) * n;
                        }
                    }
                }
                self.selectivity = if has_all {
                    Selectivity::All
                } else if has_zero && !has_numeric_selectivity && !has_unknown && !has_lower_bound {
                    Selectivity::Zero
                } else if (!has_unknown || acc > DEFAULT_SELECTIVITY) && !has_lower_bound
                    || acc > UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND
                {
                    if has_numeric_selectivity {
                        Selectivity::N(acc)
                    } else {
                        Selectivity::Unknown
                    }
                } else if has_lower_bound {
                    Selectivity::LowerBound
                } else {
                    Selectivity::Unknown
                }
            }

            "not" => {
                let mut sub_visitor = self.spawn_child(ConstraintContext::Not);
                sub_visitor.visit_expr(&func.args[0])?;
                self.selectivity = match sub_visitor.selectivity {
                    Selectivity::Zero => Selectivity::All,
                    Selectivity::All => Selectivity::Zero,
                    Selectivity::N(n) => Selectivity::N(1.0 - n),
                    selectivity => selectivity,
                };
            }

            "like" => {
                self.selectivity = self.compute_like(func)?;
            }

            "is_not_null" => {
                self.selectivity = self.compute_is_not_null(&func.args[0])?;
                if matches!(self.constraint_context, ConstraintContext::And)
                    && let Expr::ColumnRef(column_ref) = &func.args[0]
                {
                    self.constraints.add(
                        self.column_stats,
                        column_ref.id.index,
                        ValueConstraint::NotNull,
                    )?;
                }
            }

            _ => {
                if let Some(op) = ComparisonOp::try_from_func_name(func_name) {
                    self.selectivity = self.compute_comparison(op, func)?;
                } else {
                    self.selectivity = Selectivity::Unknown;
                }
            }
        }

        Ok(())
    }
}

pub(super) fn is_compatible_constant_type(col_type: &DataType, const_type: &DataType) -> bool {
    use DataType::*;
    matches!(
        (
            col_type.remove_nullable_ref(),
            const_type.remove_nullable_ref(),
        ),
        (Number(_), Number(_))
            | (Boolean, Boolean)
            | (String, String)
            | (Binary, Binary)
            | (Date, Date)
            | (Timestamp, Timestamp)
            | (Decimal(_), Decimal(_))
    )
}

fn boolean_comparison_selectivity(op: ComparisonOp, constant: bool) -> Selectivity {
    let selectivity = match (op, constant) {
        (ComparisonOp::Equal | ComparisonOp::NotEqual, _) => BOOLEAN_VALUE_SELECTIVITY,
        (ComparisonOp::GT, false)
        | (ComparisonOp::LT, true)
        | (ComparisonOp::GTE, true)
        | (ComparisonOp::LTE, false) => BOOLEAN_VALUE_SELECTIVITY,
        (ComparisonOp::GT, true) | (ComparisonOp::LT, false) => 0.0,
        (ComparisonOp::GTE, false) | (ComparisonOp::LTE, true) => MAX_SELECTIVITY,
    };
    Selectivity::N(selectivity)
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Scalar;
    use databend_common_expression::types::*;

    use super::*;
    use crate::plans::*;
    use crate::*;
    #[test]
    fn test_multi_range_backoff_and_proven_empty() -> Result<()> {
        let s = |i| ColumnSet::from([Symbol::new(i)]);
        let bo = FilterAndStrategy::Independent.combine(&[(1e-3, s(0)), (1e-3, s(1))]);
        assert!(bo > 1e-6 && bo <= 1e-4);
        let above = FilterAndStrategy::Independent.combine(&[(0.01, s(0)), (0.01001, s(1))]);
        let below = FilterAndStrategy::Independent.combine(&[(0.00999, s(0)), (0.01, s(1))]);
        assert!(below <= above);
        let col = |s, ty| {
            let (sym, bt, v) = (Symbol::new(s), Box::new(ty), Visibility::Visible);
            let column = ColumnBindingBuilder::new("c".into(), sym, bt, v).build();
            ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column })
        };
        let fc = |op: &str, c, value| {
            let k = ScalarExpr::ConstantExpr(ConstantExpr { span: None, value });
            let f = FunctionCall::new(None, op, vec![], vec![c, k]).unwrap();
            ScalarExpr::FunctionCall(f)
        };
        let (fctx, win) = (FunctionContext::default(), 1_780_000_000_000_000_i64);
        let cs = ColumnStat::Int {
            min: 0,
            max: 1_815_360_000_000_000,
            ndv: NdvEstimate::exact(508e6),
            null_count: StatCount::exact(0),
            histogram: None,
        };
        let c = col(0, DataType::Timestamp);
        let (lo, hi) = (Scalar::Timestamp(win), Scalar::Timestamp(win + 1_000_000));
        let ps = [fc("gte", c.clone(), lo), fc("lt", c, hi)];
        let map = [(Symbol::new(0), cs)].into();
        let mut e1 = SelectivityEstimator::new(map, StatCardinality::exact(508_000_000));
        assert!(e1.apply(&ps, &fctx)? >= 1.0 && !e1.is_proven_empty());
        let ci = col(2, DataType::Number(NumberDataType::Int64));
        let v = Scalar::Number(NumberScalar::Int64(5));
        let mut e2 = SelectivityEstimator::new(Default::default(), StatCardinality::exact(100));
        let ps2 = [fc("eq", ci.clone(), v.clone()), fc("noteq", ci, v)];
        assert!(e2.apply(&ps2, &fctx)? == 0.0 && e2.is_proven_empty());
        Ok(())
    }
}
