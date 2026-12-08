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
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::stat_distribution::StatCount;
use databend_common_expression::types::DataType;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_statistics::TypedHistogram;

use super::constraint::ConstraintContext;
use super::constraint::ValueConstraint;
use super::constraint::clear_for_empty_result;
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
const BOOLEAN_VALUE_SELECTIVITY: f64 = 0.5;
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
                if groups.len() <= 1 {
                    return groups.iter().map(|(n, _)| *n).product();
                }
                let mut selectivities: Vec<f64> = groups.iter().map(|(n, _)| *n).collect();
                if selectivities.iter().any(|&s| s <= 0.0) {
                    return 0.0;
                }
                let product: f64 = selectivities.iter().copied().product();
                // Moderate independent products (e.g. 0.1 * 0.01 * 0.1 = 1e-4) keep the exact
                // independence assumption. When compounding very selective predicates across
                // distinct columns (such as correlated timestamp windows) drops below 1e-4, apply
                // textbook exponential backoff (s_0 * s_1^(1/2) * s_2^(1/4) * ...) so correlated
                // range filters do not collapse a non-empty table estimate to 0.00.
                const COMPOUND_BACKOFF_THRESHOLD: f64 = 1e-4;
                if product < COMPOUND_BACKOFF_THRESHOLD {
                    selectivities.sort_by(f64::total_cmp);
                    let mut backed_off = selectivities[0];
                    let mut exponent = 0.5_f64;
                    for &s in &selectivities[1..] {
                        backed_off *= s.powf(exponent);
                        exponent *= 0.5;
                    }
                    return backed_off.clamp(product, selectivities[0]);
                }
                product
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
                    Ok(self
                        .apply_selectivity_to_column_stats(Selectivity::Unknown, &ColumnSet::new()))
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
        self.overrides = constraints.apply_to_column_stats(&self.column_stats)?;
        let output_cardinality =
            self.apply_selectivity_to_column_stats(selectivity, &not_null_columns);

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
        // Prevent ultra-selective predicates or extreme underflow (< 0.005, which formats as 0.00)
        // on non-empty inputs from collapsing to 0 rows and misleading join ordering / broadcast
        // selection, while preserving exact fractional estimates on small-table single filters.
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
                        *null_count = null_count.reduce_by_selectivity(selectivity);
                        None
                    }
                    ColumnStat::Boolean { .. }
                    | ColumnStat::Int { .. }
                    | ColumnStat::UInt { .. }
                    | ColumnStat::Float { .. }
                    | ColumnStat::Bytes { .. } => None,
                };
                if let Some((ndv, null_count)) = coarse_fields {
                    *ndv = ndv.min(reduced_input_ndv);
                    *null_count = null_count.reduce_by_selectivity(selectivity);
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

fn non_null_values(cardinality: f64, null_count: StatCount) -> f64 {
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
fn align_histogram_with_cardinality(column_stat: &mut ColumnStat, cardinality: f64) -> Option<f64> {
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
    cardinality: StatCardinality,
    selectivity: Selectivity,
    constraint_context: ConstraintContext,
    column_stats: &'a ColumnStatSet,
    top_n: &'a TopNSet,
    count_min_sketch: &'a CountMinSketchSet,
    column_row_scales: Option<&'a HashMap<Symbol, StatCardinality>>,
    func_ctx: &'a FunctionContext,
    constraints: ValueConstraintState,
    and_strategy: FilterAndStrategy,
}

#[derive(Clone, Default)]
struct ValueConstraintState {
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

    fn apply_to_column_stat(&self, index: Symbol, column_stat: &ColumnStat) -> Result<ColumnStat> {
        let mut column_stat = column_stat.clone();
        // Coarse bounds remain useful, but clipping sparse buckets would turn
        // the discarded positional assumption into NDV and cardinality caps.
        discard_sparse_histogram(&mut column_stat);
        let Some(constraints) = self.pending.get(&index) else {
            return Ok(column_stat);
        };
        ValueConstraint::apply_all(column_stat, constraints)
    }

    fn add(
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

type ExprCall = databend_common_expression::FunctionCall<ColumnBinding>;

impl Selectivity {
    fn checked_estimate(value: f64) -> Result<Self> {
        if value.is_finite() && (0.0..=1.0).contains(&value) {
            return Ok(Selectivity::N(value));
        }

        let msg = format!("invalid selectivity estimate: {value:?}");
        log::warn!(msg; "Invalid selectivity estimate");
        Ok(Selectivity::Unknown)
    }
}

fn constrained_column_cardinality(
    input_stat: &ColumnStat,
    constrained_stat: &ColumnStat,
    input_cardinality: f64,
) -> Option<f64> {
    if constrained_stat.ndv().upper == 0.0 {
        return Some(0.0);
    }
    if input_cardinality <= 0.0 {
        return Some(0.0);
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

    fn column_stat_for_input(&self, index: Symbol, stat: &ColumnStat) -> ColumnStat {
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

                let can_apply_constant_constraint = {
                    use DataType::*;
                    matches!(
                        (
                            column_ref.data_type.remove_nullable(),
                            constant.data_type.remove_nullable(),
                        ),
                        (Number(_), Number(_))
                            | (Boolean, Boolean)
                            | (String, String)
                            | (Binary, Binary)
                            | (Date, Date)
                            | (Timestamp, Timestamp)
                            | (Decimal(_), Decimal(_))
                    )
                };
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
        let exact_top_n_hit = self
            .top_n
            .get(&column_index)
            .and_then(|top_n| top_n.get_entry(scalar))
            .is_some_and(|entry| entry.error == 0);
        if exact_top_n_hit
            && let Some(selectivity) =
                self.derive_top_n_equality_selectivity(column_index, op, scalar)?
        {
            return Ok(Some(selectivity));
        }

        if let Some(selectivity) =
            self.derive_count_min_sketch_equality_selectivity(column_index, op, scalar)?
        {
            return Ok(Some(selectivity));
        }

        self.derive_top_n_equality_selectivity(column_index, op, scalar)
    }

    fn derive_top_n_equality_selectivity(
        &self,
        column_index: Symbol,
        op: ComparisonOp,
        scalar: &Scalar,
    ) -> Result<Option<Selectivity>> {
        if !matches!(op, ComparisonOp::Equal | ComparisonOp::NotEqual) {
            return Ok(None);
        }
        let Some(top_n) = self.top_n.get(&column_index) else {
            return Ok(None);
        };
        let Some(entry) = top_n.get_entry(scalar) else {
            return Ok(None);
        };
        let cardinality = self.cardinality.value();
        if cardinality == 0.0 {
            return Ok(Some(Selectivity::N(0.0)));
        }
        let Some(column_stat) = self.column_stats.get(&column_index) else {
            return Ok(None);
        };
        let column_stat = self.column_stat_for_input(column_index, column_stat);
        let non_null_cardinality = non_null_values(cardinality, column_stat.null_count());
        let row_scale = self.column_row_scale(column_index).value();
        let upper_count = (entry.count as f64 * row_scale).min(non_null_cardinality);
        let lower_count =
            (entry.count.saturating_sub(entry.error) as f64 * row_scale).min(upper_count);
        if entry.error > 0
            && let Some(ndv) = column_stat.ndv().expected
            && ndv > 0.0
            && lower_count <= non_null_cardinality / ndv
        {
            return Ok(None);
        }
        let matched = if matches!(op, ComparisonOp::NotEqual) {
            non_null_cardinality - lower_count
        } else {
            upper_count
        };
        Selectivity::checked_estimate(matched / cardinality).map(Some)
    }

    fn derive_count_min_sketch_equality_selectivity(
        &self,
        column_index: Symbol,
        op: ComparisonOp,
        scalar: &Scalar,
    ) -> Result<Option<Selectivity>> {
        if !matches!(op, ComparisonOp::Equal | ComparisonOp::NotEqual) {
            return Ok(None);
        }
        let Some(count_min_sketch) = self.count_min_sketch.get(&column_index) else {
            return Ok(None);
        };
        let Some(column_stat) = self.column_stats.get(&column_index) else {
            return Ok(None);
        };
        let column_stat = self.column_stat_for_input(column_index, column_stat);
        let cardinality = self.cardinality.value();
        if cardinality == 0.0 {
            return Ok(Some(Selectivity::N(0.0)));
        }
        let non_null_cardinality = non_null_values(cardinality, column_stat.null_count());
        if non_null_cardinality == 0.0 {
            return Ok(Some(Selectivity::N(0.0)));
        }
        let Some(ndv) = column_stat.ndv().expected else {
            return Ok(None);
        };
        if ndv <= 0.0 {
            return Ok(None);
        }
        let Some(estimated_count) = count_min_sketch.estimate(scalar) else {
            return Ok(None);
        };

        let row_scale = self.column_row_scale(column_index).value();
        let upper_count = (estimated_count as f64 * row_scale).min(non_null_cardinality);
        let error_bound = count_min_sketch.error_bound(non_null_cardinality.ceil() as u64) as f64;
        let lower_count = (upper_count - error_bound).max(0.0);
        let average_count = non_null_cardinality / ndv;
        if lower_count <= average_count {
            return Ok(None);
        }

        let matched = if matches!(op, ComparisonOp::NotEqual) {
            non_null_cardinality - lower_count
        } else {
            upper_count
        };
        Selectivity::checked_estimate(matched / cardinality).map(Some)
    }

    fn derive_function_selectivity(&self, func: &ExprCall) -> Result<Selectivity> {
        let cardinality = match self.cardinality {
            StatCardinality::Estimate(0.0) => {
                return Ok(Selectivity::N(0.0));
            }
            cardinality => cardinality.value(),
        };
        let expr = Expr::FunctionCall(func.clone());
        let Some(materialized) = self.materialize_column_stats(&expr)? else {
            return Ok(Selectivity::Unknown);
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
        let stat_cardinality = if stat_cardinality_value > cardinality {
            StatCardinality::estimate(stat_cardinality_value)
        } else if stat_cardinality_value == cardinality {
            self.cardinality
        } else {
            StatCardinality::estimate(stat_cardinality_value)
        };
        // Function statistics consume histograms as non-null distributions, so
        // normalize row mass at this boundary before exposing ArgStat.
        for stat in column_stats.values_mut() {
            align_histogram_with_cardinality(stat, stat_cardinality_value);
        }
        let Some(input_stats) = self.build_input_stats(&expr, &column_stats)? else {
            return Ok(Selectivity::Unknown);
        };

        let Some(stat) = StatEvaluator::run(
            &expr,
            self.func_ctx,
            &BUILTIN_FUNCTIONS,
            stat_cardinality,
            &input_stats,
        )?
        else {
            return Ok(Selectivity::Unknown);
        };

        let stat = stat.as_ref();
        let Some(distr) = stat.boolean_distribution() else {
            return Ok(Selectivity::Unknown);
        };
        Selectivity::checked_estimate(distr.true_count.expected / cardinality)
    }

    // The method uses probability predication to compute like selectivity.
    // The core idea is from postgresql.
    fn compute_like(&mut self, func: &ExprCall) -> Result<Selectivity> {
        let Expr::Constant(Constant {
            scalar: Scalar::String(patt),
            ..
        }) = &func.args[1]
        else {
            return Ok(Selectivity::Unknown);
        };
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
        Ok(Selectivity::N(sel))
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
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;
    use crate::plans::ConstantExpr;

    fn col_expr(name: &str, sym: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name.to_string(),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn cmp_ts(col: ScalarExpr, op: &str, micros: i64) -> ScalarExpr {
        ScalarExpr::FunctionCall(
            FunctionCall::new(None, op.to_string(), vec![], vec![
                col,
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Timestamp(micros),
                }),
            ])
            .unwrap(),
        )
    }

    #[test]
    fn test_multi_range_predicates_do_not_underflow_to_zero() -> Result<()> {
        let mut stats = ColumnStatSet::new();
        // Two correlated timestamp columns spanning ~10 years on a 508M-row table.
        let min_ts: i64 = 1_500_000_000_000_000;
        let max_ts: i64 = 1_815_360_000_000_000;
        let window_start: i64 = 1_780_000_000_000_000;
        let window_end: i64 = window_start + 3_600_000_000; // 1 hour window

        for sym in [0usize, 1usize] {
            stats.insert(Symbol::new(sym), ColumnStat::Int {
                min: min_ts,
                max: max_ts,
                ndv: NdvEstimate::exact(508_000_000.0),
                null_count: StatCount::exact(0),
                histogram: None,
            });
        }

        let c0 = col_expr("ts_a", 0, DataType::Timestamp);
        let c1 = col_expr("ts_b", 1, DataType::Timestamp);
        let predicates = vec![
            cmp_ts(c0.clone(), "gte", window_start),
            cmp_ts(c0, "lt", window_end),
            cmp_ts(c1.clone(), "gte", window_start),
            cmp_ts(c1, "lt", window_end),
        ];

        let mut estimator = SelectivityEstimator::new(stats, StatCardinality::exact(508_000_000));
        let est = estimator.apply(&predicates, &FunctionContext::default())?;
        assert!(
            est >= 1.0,
            "multi-predicate range filter on non-empty table must not underflow to < 1 row, got {est}"
        );
        assert!(!estimator.is_proven_empty());

        // Even an ultra-narrow 1-second window across both columns must floor at >= 1.0.
        let mut tiny_stats = ColumnStatSet::new();
        for sym in [0usize, 1usize] {
            tiny_stats.insert(Symbol::new(sym), ColumnStat::Int {
                min: 0,
                max: max_ts,
                ndv: NdvEstimate::exact(508_000_000.0),
                null_count: StatCount::exact(0),
                histogram: None,
            });
        }
        let c0 = col_expr("ts_a", 0, DataType::Timestamp);
        let c1 = col_expr("ts_b", 1, DataType::Timestamp);
        let ultra_narrow = vec![
            cmp_ts(c0.clone(), "gte", window_start),
            cmp_ts(c0, "lt", window_start + 1_000_000),
            cmp_ts(c1.clone(), "gte", window_start),
            cmp_ts(c1, "lt", window_start + 1_000_000),
        ];
        let mut estimator =
            SelectivityEstimator::new(tiny_stats, StatCardinality::exact(508_000_000));
        let est = estimator.apply(&ultra_narrow, &FunctionContext::default())?;
        assert!(est >= 1.0, "expected >= 1.0 row floor, got {est}");
        assert!(!estimator.is_proven_empty());

        // Provably false predicates still yield 0.0 and proven_empty = true.
        let c_int = col_expr(
            "k",
            2,
            DataType::Number(databend_common_expression::types::NumberDataType::Int64),
        );
        let five = ScalarExpr::ConstantExpr(ConstantExpr {
            span: None,
            value: Scalar::Number(NumberScalar::Int64(5)),
        });
        let false_preds = vec![
            ScalarExpr::FunctionCall(FunctionCall::new(None, "eq".to_string(), vec![], vec![
                c_int.clone(),
                five.clone(),
            ])?),
            ScalarExpr::FunctionCall(FunctionCall::new(None, "noteq".to_string(), vec![], vec![
                c_int, five,
            ])?),
        ];
        let mut estimator =
            SelectivityEstimator::new(ColumnStatSet::new(), StatCardinality::exact(1_000_000));
        let est = estimator.apply(&false_preds, &FunctionContext::default())?;
        assert_eq!(est, 0.0);
        assert!(estimator.is_proven_empty());
        Ok(())
    }
}
