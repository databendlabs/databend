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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::ColumnRef as ExprColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::function_stat::DomainStatBounds;
use databend_common_expression::stat_distribution::NdvEstimate;
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::types::DataType;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::string::StringDomain;
use databend_common_statistics::StatBounds;

use super::constraint::ConstraintContext;
use super::constraint::ValueConstraint;
use super::selectivity::BOOLEAN_VALUE_SELECTIVITY;
use super::selectivity::ExprCall;
use super::selectivity::Selectivity;
use super::selectivity::SelectivityVisitor;
use super::selectivity::align_histogram_with_cardinality;
use super::selectivity::constrained_column_cardinality;
use super::selectivity::is_compatible_constant_type;
use super::selectivity::non_null_values;
use crate::ColumnBinding;

/// Normalized `[not] contains(const_array, needle)` predicate (including the
/// null-guarded decorrelation shape `if(is_not_null(x), contains(const_array, x), NULL)`).
pub(super) struct ContainsPredicate<'a> {
    haystack: &'a Constant,
    needle: &'a Expr<ColumnBinding>,
    negated: bool,
    null_rejecting: bool,
}

impl<'a> ContainsPredicate<'a> {
    pub(super) fn try_match(func: &'a ExprCall) -> Option<Self> {
        let (call, negated) = match func.function.signature.name.as_str() {
            "not" if func.args.len() == 1 => match unwrap_nullability_cast(&func.args[0]) {
                Expr::FunctionCall(inner) => (inner, true),
                _ => return None,
            },
            _ => (func, false),
        };
        match call.function.signature.name.as_str() {
            "contains" => Self::from_contains_call(call, negated, false),
            "if" => Self::from_null_guarded_if(call, negated),
            _ => None,
        }
    }

    fn from_contains_call(
        call: &'a ExprCall,
        negated: bool,
        force_null_rejecting: bool,
    ) -> Option<Self> {
        let [Expr::Constant(haystack), needle] = call.args.as_slice() else {
            return None;
        };
        Some(Self {
            haystack,
            needle,
            negated,
            null_rejecting: force_null_rejecting || call.return_type.is_nullable(),
        })
    }

    fn from_null_guarded_if(if_call: &'a ExprCall, negated: bool) -> Option<Self> {
        let [
            cond,
            then_expr,
            Expr::Constant(Constant {
                scalar: Scalar::Null,
                ..
            }),
        ] = if_call.args.as_slice()
        else {
            return None;
        };
        let Expr::FunctionCall(cond_call) = unwrap_nullability_cast(cond) else {
            return None;
        };
        let [cond_arg] = cond_call.args.as_slice() else {
            return None;
        };
        let Expr::FunctionCall(then_call) = unwrap_nullability_cast(then_expr) else {
            return None;
        };
        if cond_call.function.signature.name != "is_not_null"
            || then_call.function.signature.name != "contains"
            || then_call.args.len() != 2
            || unwrap_nullability_cast(cond_arg) != unwrap_nullability_cast(&then_call.args[1])
        {
            return None;
        }
        Self::from_contains_call(then_call, negated, true)
    }
}

enum ParsedHaystack {
    Constant(Selectivity),
    Values {
        unique_values: Vec<Scalar>,
        elem_type: DataType,
        null_matches: bool,
    },
}

fn parse_haystack(pred: &ContainsPredicate<'_>) -> Option<ParsedHaystack> {
    let (unique_values, elem_type, has_null_element) = match &pred.haystack.scalar {
        Scalar::Null => {
            let sel = if !pred.negated || pred.null_rejecting {
                Selectivity::Zero
            } else {
                Selectivity::All
            };
            return Some(ParsedHaystack::Constant(sel));
        }
        Scalar::EmptyArray => (Vec::new(), pred.needle.data_type().clone(), false),
        Scalar::Array(array_col) => {
            let elem_type = match pred.haystack.data_type.remove_nullable() {
                DataType::Array(inner) => *inner,
                _ => pred.needle.data_type().clone(),
            };
            let mut seen = HashSet::with_capacity(array_col.len());
            let mut unique = Vec::with_capacity(array_col.len());
            let mut has_null = false;
            for item in array_col.iter() {
                if matches!(item, ScalarRef::Null) {
                    has_null = true;
                } else {
                    let scalar = item.to_owned();
                    if seen.insert(scalar.clone()) {
                        unique.push(scalar);
                    }
                }
            }
            (unique, elem_type, has_null)
        }
        _ => return None,
    };

    let null_matches = if pred.null_rejecting {
        false
    } else if pred.negated {
        !has_null_element
    } else {
        has_null_element
    };

    if unique_values.is_empty() && !has_null_element {
        if !pred.negated {
            return Some(ParsedHaystack::Constant(Selectivity::Zero));
        }
        if !pred.needle.data_type().is_nullable_or_null() || null_matches {
            return Some(ParsedHaystack::Constant(Selectivity::All));
        }
    }

    Some(ParsedHaystack::Values {
        unique_values,
        elem_type,
        null_matches,
    })
}

/// Shared count-to-selectivity computation across column and expression needles.
struct DistributionMatch {
    in_range_count: usize,
    freq_count: usize,
    freq_matched: f64,
    fallback_count: usize,
    ndv: NdvEstimate,
    is_singleton: bool,
    effective_non_null: f64,
    effective_null: f64,
}

impl DistributionMatch {
    fn into_selectivity(
        self,
        negated: bool,
        effective_null_matches: bool,
        total_cardinality: f64,
    ) -> Result<Selectivity> {
        let matched_non_null = if self.in_range_count == 0
            || self.effective_non_null == 0.0
            || self.ndv.upper == 0.0
        {
            0.0
        } else if self.fallback_count == 0 {
            self.freq_matched.min(self.effective_non_null)
        } else if self.is_singleton {
            self.effective_non_null
        } else if let Some(expected_ndv) = self.ndv.expected {
            let fallback_matched = if expected_ndv == 0.0 {
                0.0
            } else {
                let residual_non_null = (self.effective_non_null - self.freq_matched).max(0.0);
                // Bounds are non-singleton (`!self.is_singleton`), so unmeasured
                // in-range constants match independently against at least two
                // possible values rather than exhausting the residual population.
                let residual_ndv = (expected_ndv - self.freq_count as f64).max(2.0);
                let miss_prob = (1.0 - 1.0 / residual_ndv).powf(self.fallback_count as f64);
                residual_non_null * (1.0 - miss_prob)
            };
            (self.freq_matched + fallback_matched).min(self.effective_non_null)
        } else {
            return Ok(Selectivity::Unknown);
        };

        let matched_rows = if negated {
            (self.effective_non_null - matched_non_null).max(0.0)
        } else {
            matched_non_null
        } + if effective_null_matches {
            self.effective_null
        } else {
            0.0
        };

        Selectivity::checked_estimate((matched_rows / total_cardinality).clamp(0.0, 1.0))
    }
}

impl SelectivityVisitor<'_> {
    pub(super) fn compute_contains(&mut self, pred: &ContainsPredicate<'_>) -> Result<Selectivity> {
        let Some(parsed) = parse_haystack(pred) else {
            return Ok(Selectivity::Unknown);
        };
        let (unique_values, elem_type, null_matches) = match parsed {
            ParsedHaystack::Constant(sel) => return Ok(sel),
            ParsedHaystack::Values {
                unique_values,
                elem_type,
                null_matches,
            } => (unique_values, elem_type, null_matches),
        };

        let cardinality = match self.cardinality {
            StatCardinality::Exact(0) => return Ok(Selectivity::Zero),
            StatCardinality::Estimate(0.0) => return Ok(Selectivity::N(0.0)),
            c => c.value(),
        };

        let unwrapped = unwrap_nullability_cast(pred.needle);
        if let Expr::ColumnRef(column_ref) = unwrapped {
            self.compute_contains_for_column(
                column_ref,
                &elem_type,
                &unique_values,
                cardinality,
                pred.negated,
                null_matches,
            )
        } else {
            self.compute_contains_for_expr(
                unwrapped,
                &unique_values,
                cardinality,
                pred.negated,
                null_matches,
            )
        }
    }

    fn compute_contains_for_column(
        &mut self,
        column_ref: &ExprColumnRef<ColumnBinding>,
        elem_type: &DataType,
        unique_values: &[Scalar],
        cardinality: f64,
        negated: bool,
        null_matches: bool,
    ) -> Result<Selectivity> {
        let column_index = column_ref.id.index;
        if !self.column_stats.contains_key(&column_index) {
            return Ok(estimate_untracked_column(
                &column_ref.data_type,
                unique_values,
                negated,
            ));
        }
        if !unique_values.is_empty()
            && !is_compatible_constant_type(&column_ref.data_type, elem_type)
        {
            return Ok(Selectivity::Unknown);
        }

        let effective_null_matches = null_matches && column_ref.data_type.is_nullable_or_null();
        let mut input_stat =
            self.column_stat_for_input(column_index, &self.column_stats[&column_index]);
        align_histogram_with_cardinality(&mut input_stat, cardinality);
        let constrained_stat = self
            .constraints
            .apply_to_column_stat(column_index, &input_stat)?;
        let constrained_bounds = constrained_stat.bounds();

        let mut datums = Vec::with_capacity(unique_values.len());
        let mut constrained_in_range = Vec::new();
        for scalar in unique_values {
            let Some(datum) = scalar.as_ref().to_datum() else {
                return Ok(Selectivity::Unknown);
            };
            if constrained_bounds
                .as_ref()
                .is_some_and(|b| b.contains_datum(&datum))
            {
                constrained_in_range.push(datum.clone());
            }
            datums.push(datum);
        }

        if !negated && matches!(self.constraint_context, ConstraintContext::And) {
            self.constraints
                .add(self.column_stats, column_index, ValueConstraint::In {
                    values: Arc::from(constrained_in_range.as_slice()),
                    not_null: !effective_null_matches,
                })?;
        }

        let (eval_stat, effective_cardinality, force_zero_non_null) =
            match constrained_column_cardinality(&input_stat, &constrained_stat, cardinality) {
                Some(c) => (&constrained_stat, c, false),
                // Unquantified prior constraint (e.g. `Eq` on upper-only NDV): empty
                // positive intersections still yield zero non-null rows; negated or
                // non-empty cases fall back to `input_stat`.
                None if !negated && constrained_in_range.is_empty() => {
                    (&constrained_stat, cardinality, true)
                }
                None => (&input_stat, cardinality, false),
            };

        let input_non_null = non_null_values(cardinality, input_stat.null_count());
        let effective_non_null = non_null_values(effective_cardinality, eval_stat.null_count());
        let effective_null = eval_stat.null_count().expected().min(effective_cardinality);
        let eval_bounds = eval_stat.bounds();
        let can_use_freq =
            column_ref.data_type.remove_nullable_ref() == elem_type.remove_nullable_ref();

        let mut in_range_count = 0usize;
        let mut freq_count = 0usize;
        let mut freq_matched = 0.0;
        let mut fallback_count = 0usize;
        if !force_zero_non_null && input_non_null > 0.0 && eval_stat.ndv().upper > 0.0 {
            for (scalar, datum) in unique_values.iter().zip(datums.iter()) {
                if !eval_bounds
                    .as_ref()
                    .is_some_and(|b| b.contains_datum(datum))
                {
                    continue;
                }
                in_range_count += 1;
                // TopN and Count-Min Sketch counts describe the unconstrained input
                // population, so query `&input_stat` / `input_non_null` rather than
                // capping heavy-hitter frequencies to a uniform constrained estimate.
                if can_use_freq
                    && let Some(count) = self.derive_frequency_equality_count(
                        column_index,
                        &input_stat,
                        input_non_null,
                        scalar,
                        negated,
                    )
                {
                    freq_matched += count;
                    freq_count += 1;
                } else {
                    fallback_count += 1;
                }
            }
        }
        freq_matched = freq_matched.min(input_non_null);
        let is_singleton = eval_bounds.as_ref().is_some_and(is_singleton_bounds);
        let population_non_null = if force_zero_non_null {
            0.0
        } else if freq_matched >= effective_non_null
            && freq_matched > 0.0
            && input_non_null > 0.0
            && !is_singleton
        {
            // When a uniform range estimate without a histogram is smaller than
            // the exact heavy-hitter frequency inside the range, retain the
            // scaled residual population so NOT IN does not collapse to zero.
            let residual_scale = (effective_non_null / input_non_null).clamp(0.0, 1.0);
            let constrained_residual = (input_non_null - freq_matched).max(0.0) * residual_scale;
            (freq_matched + constrained_residual).min(input_non_null)
        } else {
            effective_non_null.max(freq_matched).min(input_non_null)
        };

        DistributionMatch {
            in_range_count,
            freq_count,
            freq_matched,
            fallback_count,
            ndv: eval_stat.ndv(),
            is_singleton,
            effective_non_null: population_non_null,
            effective_null,
        }
        .into_selectivity(negated, effective_null_matches, cardinality)
    }

    fn compute_contains_for_expr(
        &self,
        needle: &Expr<ColumnBinding>,
        unique_values: &[Scalar],
        cardinality: f64,
        negated: bool,
        null_matches: bool,
    ) -> Result<Selectivity> {
        let Some((stat, stat_cardinality)) = self.eval_expr_return_stat(needle)? else {
            return Ok(Selectivity::Unknown);
        };
        let stat_cardinality_value = stat_cardinality.value();
        let effective_null = stat
            .effective_null_count(stat_cardinality)
            .expected()
            .min(stat_cardinality_value);
        let effective_non_null = (stat_cardinality_value - effective_null).max(0.0);
        let domain_bounds = stat.domain.stat_bounds();
        let Some(in_range_count) =
            count_values_in_domain(&stat.domain, &domain_bounds, unique_values)
        else {
            return Ok(Selectivity::Unknown);
        };
        let effective_null_matches = null_matches && needle.data_type().is_nullable_or_null();

        DistributionMatch {
            in_range_count,
            freq_count: 0,
            freq_matched: 0.0,
            fallback_count: in_range_count,
            ndv: stat.ndv,
            is_singleton: matches!(&domain_bounds, DomainStatBounds::Bounds(b) if is_singleton_bounds(b)),
            effective_non_null,
            effective_null,
        }
        .into_selectivity(negated, effective_null_matches, cardinality)
    }
}

fn estimate_untracked_column(
    col_type: &DataType,
    unique_values: &[Scalar],
    negated: bool,
) -> Selectivity {
    if !matches!(col_type.remove_nullable_ref(), DataType::Boolean) {
        return Selectivity::LowerBound;
    }
    if col_type.is_nullable() {
        return Selectivity::Unknown;
    }
    let distinct_bools = unique_values
        .iter()
        .filter(|s| matches!(s, Scalar::Boolean(_)))
        .count();
    match (distinct_bools, negated) {
        (0, false) | (2, true) => Selectivity::Zero,
        (0, true) | (2, false) => Selectivity::All,
        (1, _) => Selectivity::N(BOOLEAN_VALUE_SELECTIVITY),
        _ => Selectivity::Unknown,
    }
}

fn count_values_in_domain(
    domain: &Domain,
    domain_bounds: &DomainStatBounds,
    unique_values: &[Scalar],
) -> Option<usize> {
    match domain_bounds {
        DomainStatBounds::AllNull => Some(0),
        DomainStatBounds::Bounds(bounds) => unique_values.iter().try_fold(0usize, |acc, s| {
            Some(acc + usize::from(bounds.contains_datum(&s.as_ref().to_datum()?)))
        }),
        DomainStatBounds::Unsupported => {
            let inner = match domain {
                Domain::Nullable(NullableDomain {
                    value: Some(inner), ..
                }) => inner.as_ref(),
                other => other,
            };
            match inner {
                Domain::String(StringDomain { min, max: None }) => {
                    unique_values.iter().try_fold(0usize, |acc, s| match s {
                        Scalar::String(v) => Some(acc + usize::from(v.as_str() >= min.as_str())),
                        _ => None,
                    })
                }
                _ => Some(unique_values.len()),
            }
        }
    }
}

fn is_singleton_bounds(bounds: &StatBounds) -> bool {
    bounds.finite_ndv_upper() == Some(1.0)
}

fn unwrap_nullability_cast(mut expr: &Expr<ColumnBinding>) -> &Expr<ColumnBinding> {
    while let Expr::Cast(cast) = expr {
        if !cast.is_try
            && cast.expr.data_type().remove_nullable_ref() == cast.dest_type.remove_nullable_ref()
        {
            expr = &cast.expr;
        } else {
            break;
        }
    }
    expr
}
