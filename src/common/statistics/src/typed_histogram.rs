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

use std::cmp::Ordering;
use std::fmt;

use databend_common_base::base::OrderedFloat;

mod join;

pub use join::JoinEstimation;

use crate::Histogram;
use crate::NdvEstimate;
use crate::estimate_distinct_count_after_row_scale;

/// Reference spacing in normalized domain units for uniform synthesis. The
/// caller supplies the size of one unit in the histogram's value representation.
const SYNTHETIC_REFERENCE_SPACING: f64 = 64.0;

#[derive(Clone, PartialEq)]
pub struct TypedHistogram<T> {
    /// A pending histogram-level row multiplier that aligns row mass with the
    /// current cardinality. `scale_counts` only updates this multiplier and
    /// leaves bucket counts untouched; `restrict_*` and
    /// `collapse_counts_to_distinct` fold it into both `num_values` and
    /// `num_distinct` and reset it to 1.
    pub row_scale: f64,
    /// Dimensionless range-support retention. Uniform synthesis folds the
    /// initial spacing into this score once; sampled histograms start at 1.
    /// Pending `row_scale` contributes distinct-value survival through
    /// [`Self::distinct_retention`]. Restriction and aggregation carry the score
    /// when materializing counts. Planning-only metadata; it is not persisted.
    pub distinct_retention: f64,
    /// Buckets are ordered ranges. `num_values` is the row count in the bucket
    /// and `num_distinct` is the distinct-value count represented by it.
    pub buckets: Vec<TypedHistogramBucket<T>>,
}

impl<T: fmt::Debug> fmt::Debug for TypedHistogram<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("TypedHistogram");
        if self.row_scale != 1.0 {
            debug.field("row_scale", &self.row_scale);
        }
        if self.distinct_retention != 1.0 {
            debug.field("distinct_retention", &self.distinct_retention);
        }
        debug.field("buckets", &self.buckets).finish()
    }
}

impl<T> TypedHistogram<T> {
    /// Heap and inline bytes, with `bound_heap` giving the heap bytes owned by one bound.
    pub fn memory_size(&self, bound_heap: impl Fn(&T) -> usize) -> usize {
        std::mem::size_of::<Self>()
            + self.buckets.capacity() * std::mem::size_of::<TypedHistogramBucket<T>>()
            + self
                .buckets
                .iter()
                .map(|b| bound_heap(&b.lower_bound) + bound_heap(&b.upper_bound))
                .sum::<usize>()
    }

    pub fn new(buckets: Vec<TypedHistogramBucket<T>>) -> Self {
        Self {
            row_scale: 1.0,
            distinct_retention: 1.0,
            buckets,
        }
    }

    pub fn num_buckets(&self) -> usize {
        self.buckets.len()
    }

    pub fn num_values(&self) -> f64 {
        self.buckets
            .iter()
            .map(|bucket| bucket.num_values)
            .sum::<f64>()
            * self.row_scale
    }

    pub fn ndv(&self) -> NdvEstimate {
        let possible_distinct = self
            .buckets
            .iter()
            .map(|bucket| bucket.num_distinct)
            .sum::<f64>();
        let expected_distinct = self
            .buckets
            .iter()
            .map(|bucket| bucket.expected_distinct_after_row_scale(self.row_scale))
            .sum::<f64>();
        let num_values = self.num_values();
        NdvEstimate::new(
            expected_distinct.min(possible_distinct).min(num_values),
            possible_distinct.min(num_values),
        )
    }

    /// Initial range support multiplied by cumulative distinct-value survival.
    /// Restricting the column's own range is not independent thinning. Row
    /// retention alone is not enough: heavily duplicated values can survive
    /// even a large reduction in rows.
    pub fn distinct_retention(&self) -> f64 {
        if self.row_scale == 1.0 {
            return self.distinct_retention;
        }
        let (original, surviving) =
            self.buckets
                .iter()
                .fold((0.0, 0.0), |(original, surviving), bucket| {
                    (
                        original + bucket.num_distinct,
                        surviving + bucket.expected_distinct_after_row_scale(self.row_scale),
                    )
                });
        if original <= 0.0 {
            return self.distinct_retention;
        }
        self.distinct_retention * (surviving / original).min(1.0)
    }

    pub fn scale_counts(&mut self, selectivity: f64) {
        self.row_scale *= selectivity;
    }

    /// Turn every distinct value into a single row (the shape of a group-by
    /// output). The pending `row_scale` is folded into the distinct counts
    /// first, so `ndv()` is the same before and after the call.
    pub fn collapse_counts_to_distinct(&mut self) {
        self.distinct_retention = self.distinct_retention();
        for bucket in &mut self.buckets {
            let num_distinct = bucket.expected_distinct_after_row_scale(self.row_scale);
            bucket.num_distinct = num_distinct;
            bucket.num_values = num_distinct;
        }
        self.row_scale = 1.0;
    }
}

impl<T: Value> TypedHistogram<T> {
    /// Whether bucket positions have stopped carrying information, so callers
    /// should not use them for positional arithmetic (bucket overlap in joins,
    /// bounds in range predicates). Sampled bounds describe the original data,
    /// not necessarily the survivors of filters on other columns, so sampled
    /// histograms are subject to the same distinct-retention threshold.
    ///
    /// The threshold applies to the combined score, not just NDV survival:
    /// initially sparse uniform models can become unusable sooner after scaling.
    pub fn is_range_sparse(&self, min_retention: f64) -> bool {
        self.distinct_retention() < min_retention
    }
}

impl<T> TypedHistogram<T>
where T: Copy + Ord + Into<i128>
{
    /// Restrict to `[min, max]`, folding the pending `row_scale` into the
    /// buckets and resetting it to 1. Both `num_values` and `num_distinct`
    /// are folded: a bucket must not end up claiming more distinct values
    /// than rows, and `ndv()` on the result must equal `ndv()` on the input
    /// restricted to the same range. The same contract applies to
    /// `restrict_float_buckets` and `restrict_bytes_buckets`.
    pub fn restrict_discrete_buckets(&self, min: T, max: T) -> Option<Self> {
        let is_point = min == max;
        let mut buckets = Vec::new();
        for bucket in &self.buckets {
            let bucket_min = *bucket.lower_bound();
            let bucket_max = *bucket.upper_bound();
            if bucket_min > max || bucket_max < min {
                continue;
            }
            let new_min = bucket_min.max(min);
            let new_max = bucket_max.min(max);
            if new_min > new_max {
                continue;
            }
            let (num_values, num_distinct) = discrete_overlap_counts(
                bucket_min.into(),
                bucket_max.into(),
                new_min.into(),
                new_max.into(),
                bucket.num_values() * self.row_scale,
                bucket.expected_distinct_after_row_scale(self.row_scale),
                is_point,
            );
            buckets.push(TypedHistogramBucket::new(
                new_min,
                new_max,
                num_values,
                num_distinct,
            ));
        }
        (!buckets.is_empty()).then_some(Self {
            row_scale: 1.0,
            buckets,
            distinct_retention: self.distinct_retention(),
        })
    }
}

impl TypedHistogram<OrderedFloat<f64>> {
    pub fn restrict_float_buckets(
        &self,
        min: OrderedFloat<f64>,
        max: OrderedFloat<f64>,
    ) -> Option<Self> {
        let is_point = min == max;
        let mut buckets = Vec::new();
        for bucket in &self.buckets {
            let bucket_min = *bucket.lower_bound();
            let bucket_max = *bucket.upper_bound();
            if bucket_min > max || bucket_max < min {
                continue;
            }
            let new_min = bucket_min.max(min);
            let new_max = bucket_max.min(max);
            if new_min > new_max {
                continue;
            }
            let (num_values, num_distinct) = float_overlap_counts(
                bucket_min,
                bucket_max,
                new_min,
                new_max,
                bucket.num_values() * self.row_scale,
                bucket.expected_distinct_after_row_scale(self.row_scale),
                is_point,
            );
            buckets.push(TypedHistogramBucket::new(
                new_min,
                new_max,
                num_values,
                num_distinct,
            ));
        }
        (!buckets.is_empty()).then_some(Self {
            row_scale: 1.0,
            buckets,
            distinct_retention: self.distinct_retention(),
        })
    }
}

impl TypedHistogram<Vec<u8>> {
    pub fn restrict_bytes_buckets(&self, min: &[u8], max: &[u8]) -> Option<Self> {
        let mut buckets = Vec::new();
        for bucket in &self.buckets {
            let bucket_min = bucket.lower_bound();
            let bucket_max = bucket.upper_bound();
            if bucket_min.as_slice() > max || bucket_max.as_slice() < min {
                continue;
            }
            let new_min = if bucket_min.as_slice() > min {
                bucket_min.clone()
            } else {
                min.to_vec()
            };
            let new_max = if bucket_max.as_slice() < max {
                bucket_max.clone()
            } else {
                max.to_vec()
            };
            if new_min > new_max {
                continue;
            }
            buckets.push(TypedHistogramBucket::new(
                new_min,
                new_max,
                bucket.num_values() * self.row_scale,
                bucket.expected_distinct_after_row_scale(self.row_scale),
            ));
        }
        (!buckets.is_empty()).then_some(Self {
            row_scale: 1.0,
            buckets,
            distinct_retention: self.distinct_retention(),
        })
    }
}

impl<T: Clone> TypedHistogram<T> {
    pub fn bounds(&self) -> Option<TypedHistogramBounds<T>> {
        let first = self.buckets.first()?;
        let last = self.buckets.last()?;
        Some(TypedHistogramBounds::new(
            first.lower_bound.clone(),
            last.upper_bound.clone(),
        ))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypedHistogramBucket<T> {
    lower_bound: T,
    upper_bound: T,
    num_values: f64,
    num_distinct: f64,
}

impl<T> TypedHistogramBucket<T> {
    pub fn new(lower_bound: T, upper_bound: T, num_values: f64, num_distinct: f64) -> Self {
        Self {
            lower_bound,
            upper_bound,
            num_values,
            num_distinct,
        }
    }

    pub fn lower_bound(&self) -> &T {
        &self.lower_bound
    }

    pub fn upper_bound(&self) -> &T {
        &self.upper_bound
    }

    pub fn num_values(&self) -> f64 {
        self.num_values
    }

    pub fn num_distinct(&self) -> f64 {
        self.num_distinct
    }

    pub(crate) fn expected_distinct_after_row_scale(&self, row_scale: f64) -> f64 {
        estimate_distinct_count_after_row_scale(self.num_values, self.num_distinct, row_scale)
    }
}

impl<T: Clone> TypedHistogramBucket<T> {
    pub fn bounds(&self) -> TypedHistogramBounds<T> {
        TypedHistogramBounds::new(self.lower_bound.clone(), self.upper_bound.clone())
    }
}

impl<T: Value> TypedHistogramBucket<T> {
    fn intersection_kind(&self, other: &TypedHistogramBucket<T>) -> Intersection {
        let lower_bound = if matches!(
            T::compare(&self.lower_bound, &other.lower_bound),
            Ordering::Less
        ) {
            &other.lower_bound
        } else {
            &self.lower_bound
        };

        let upper_bound = if matches!(
            T::compare(&self.upper_bound, &other.upper_bound),
            Ordering::Greater
        ) {
            &other.upper_bound
        } else {
            &self.upper_bound
        };

        match T::compare(lower_bound, upper_bound) {
            Ordering::Greater => Intersection::None,
            Ordering::Equal => Intersection::Point,
            Ordering::Less => Intersection::Range,
        }
    }

    fn is_singleton_value(&self) -> bool {
        matches!(
            T::compare(&self.lower_bound, &self.upper_bound),
            Ordering::Equal
        )
    }
}

fn float_overlap_counts(
    bucket_min: OrderedFloat<f64>,
    bucket_max: OrderedFloat<f64>,
    new_min: OrderedFloat<f64>,
    new_max: OrderedFloat<f64>,
    num_values: f64,
    num_distinct: f64,
    is_point: bool,
) -> (f64, f64) {
    // Buckets touching NaN or infinity have no usable width; keep the whole
    // bucket rather than scaling by an undefined selectivity.
    let (Some(bucket_width), Some(overlap_width)) = (
        NumericValue::distance(&bucket_min, &bucket_max),
        NumericValue::distance(&new_min, &new_max),
    ) else {
        return (num_values, num_distinct);
    };
    if bucket_width <= 0.0 {
        return (num_values, num_distinct);
    }
    let mut selectivity = overlap_width / bucket_width;
    if is_point && num_distinct > 0.0 {
        // A point restriction (`x >= c AND x <= c`) within a bucket carries
        // one distinct value's equality mass rather than collapsing to 0.
        let min_selectivity = 1.0 / num_distinct.max(1.0);
        if selectivity < min_selectivity {
            selectivity = min_selectivity;
        }
    }
    debug_assert!(
        (0.0..=1.0).contains(&selectivity),
        "invalid float bucket overlap selectivity: {selectivity:?}"
    );
    (num_values * selectivity, num_distinct * selectivity)
}

fn discrete_overlap_counts(
    bucket_min: i128,
    bucket_max: i128,
    new_min: i128,
    new_max: i128,
    num_values: f64,
    num_distinct: f64,
    is_point: bool,
) -> (f64, f64) {
    let bucket_count = bucket_max - bucket_min + 1;
    if bucket_count <= 0 {
        return (num_values, num_distinct);
    }
    let overlap_count = new_max - new_min + 1;
    let bucket_count = bucket_count as f64;
    let overlap_count = overlap_count as f64;
    let selectivity = overlap_count / bucket_count;
    debug_assert!(
        (0.0..=1.0).contains(&selectivity),
        "invalid discrete bucket overlap selectivity: {selectivity:?}"
    );
    let very_sparse = bucket_count >= num_distinct.max(1.0) * 10_000.0;
    if num_distinct > 0.0 && num_distinct < bucket_count && (is_point || very_sparse) {
        // Sparse discrete buckets (e.g., microsecond timestamps with few distinct
        // values) must not collapse a point restriction `[c, c]` or narrow boundary
        // slice below one distinct value's equality share (`1 / max(num_distinct, 1)`).
        let min_selectivity = 1.0 / num_distinct.max(1.0);
        if selectivity < min_selectivity {
            return (num_values * min_selectivity, num_distinct * min_selectivity);
        }
    }
    let scale_count = |count| overlap_count * (count / bucket_count);
    (scale_count(num_values), scale_count(num_distinct))
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypedHistogramBounds<T> {
    lower_bound: T,
    upper_bound: T,
}

impl<T> TypedHistogramBounds<T> {
    pub fn new(lower_bound: T, upper_bound: T) -> Self {
        Self {
            lower_bound,
            upper_bound,
        }
    }

    pub fn lower_bound(&self) -> &T {
        &self.lower_bound
    }

    pub fn upper_bound(&self) -> &T {
        &self.upper_bound
    }
}

impl<T: Value> TypedHistogramBounds<T> {
    fn has_intersection(&self, other: &Self) -> bool {
        !matches!(
            (
                T::compare(&self.lower_bound, &other.upper_bound),
                T::compare(&self.upper_bound, &other.lower_bound),
            ),
            (Ordering::Greater, _) | (_, Ordering::Less)
        )
    }

    pub fn intersection(&self, other: &Self) -> Option<Self> {
        if !self.has_intersection(other) {
            return None;
        }

        Some(Self {
            lower_bound: if T::compare(&self.lower_bound, &other.lower_bound) == Ordering::Less {
                other.lower_bound.clone()
            } else {
                self.lower_bound.clone()
            },
            upper_bound: if T::compare(&self.upper_bound, &other.upper_bound) == Ordering::Greater {
                other.upper_bound.clone()
            } else {
                self.upper_bound.clone()
            },
        })
    }

    fn get_upper_bound(&self, num_buckets: usize, bucket_index: usize) -> Result<T, String> {
        T::bucket_upper_bound(
            &self.lower_bound,
            &self.upper_bound,
            num_buckets,
            bucket_index,
        )
    }
}

pub struct TypedHistogramBuilder;

impl TypedHistogramBuilder {
    pub fn from_ndv<T: Value>(
        ndv: u64,
        num_rows: u64,
        bounds: Option<(T, T)>,
        num_buckets: usize,
        spacing_unit: f64,
    ) -> Result<TypedHistogram<T>, String> {
        if !spacing_unit.is_finite() || spacing_unit <= 0.0 {
            return Err("Histogram spacing unit must be positive and finite".to_string());
        }
        if ndv == 0 {
            return if num_rows != 0 {
                Err(format!(
                    "NDV must be greater than 0 when the number of rows is greater than 0, got NDV: {ndv}, num_rows: {num_rows}"
                ))
            } else {
                Ok(TypedHistogram {
                    row_scale: 1.0,
                    distinct_retention: 1.0,
                    buckets: vec![],
                })
            };
        }

        if num_buckets < 2 {
            return Err(format!("Must have at least 2 buckets, got {num_buckets}"));
        }

        if ndv > num_rows {
            return Err(format!(
                "NDV must be less than or equal to the number of rows, got NDV: {ndv}, num_rows: {num_rows}"
            ));
        }

        let (min, max) = match bounds {
            Some(bounds) => bounds,
            None => {
                return Err(format!(
                    "Must have min and max value when NDV is greater than 0, got NDV: {ndv}"
                ));
            }
        };
        if T::compare(&min, &max) == Ordering::Greater {
            return Err("histogram min bound must not be greater than max bound".to_string());
        }

        // Consume spacing once, before any filtering or materialization. Using
        // a domain unit makes an equivalent change of value representation leave
        // the score unchanged. Very wide/outlier bounds naturally get low support
        // without a second, bucket-count-dependent distortion threshold.
        let distinct_retention = T::avg_spacing(&min, &max, ndv as usize)
            .map(|spacing| (SYNTHETIC_REFERENCE_SPACING / (spacing / spacing_unit)).min(1.0))
            .unwrap_or(1.0);
        let adjusted_num_buckets = T::synthetic_bucket_count_limit(&min, &max)
            .map(|bucket_count_limit| num_buckets.min(ndv as usize).min(bucket_count_limit))
            .unwrap_or_else(|| num_buckets.min(ndv as usize));
        let sample_set = TypedHistogramBounds::new(min, max);
        let bucket_bounds = (0..adjusted_num_buckets)
            .map(|idx| {
                let (lower_bound, upper_bound) =
                    T::synthetic_bucket_bounds(&sample_set, adjusted_num_buckets, idx)?;
                let weight = T::synthetic_bucket_weight(&lower_bound, &upper_bound);
                Ok((lower_bound, upper_bound, weight))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let total_weight = bucket_bounds
            .iter()
            .map(|(_, _, weight)| *weight)
            .sum::<f64>();
        let default_ratio = 1.0 / adjusted_num_buckets as f64;
        let buckets = bucket_bounds
            .into_iter()
            .map(|(lower_bound, upper_bound, weight)| {
                let count_ratio = if total_weight > 0.0 {
                    weight / total_weight
                } else {
                    default_ratio
                };
                TypedHistogramBucket::new(
                    lower_bound,
                    upper_bound,
                    num_rows as f64 * count_ratio,
                    ndv as f64 * count_ratio,
                )
            })
            .collect();

        Ok(TypedHistogram {
            row_scale: 1.0,
            distinct_retention,
            buckets,
        })
    }
}

pub trait Value: Clone + PartialEq {
    fn compare(left: &Self, right: &Self) -> Ordering;

    fn bucket_upper_bound(
        min: &Self,
        max: &Self,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<Self, String>;

    /// Average spacing when `n` slots are spread evenly over `[min, max]`,
    /// that is `(max - min) / n`. `None` when `max <= min`, `n == 0`, or the
    /// domain has no distance (bytes).
    fn avg_spacing(min: &Self, max: &Self, n: usize) -> Option<f64> {
        let _ = (min, max, n);
        None
    }

    fn synthetic_bucket_count_limit(min: &Self, max: &Self) -> Option<usize> {
        let _ = (min, max);
        None
    }

    fn synthetic_bucket_bounds(
        bounds: &TypedHistogramBounds<Self>,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<(Self, Self), String> {
        let lower_bound = if bucket_index == 0 {
            bounds.lower_bound().clone()
        } else {
            bounds.get_upper_bound(num_buckets, bucket_index)?
        };

        let upper_bound = if bucket_index + 1 == num_buckets {
            bounds.upper_bound().clone()
        } else {
            bounds.get_upper_bound(num_buckets, bucket_index + 1)?
        };

        Ok((lower_bound, upper_bound))
    }

    fn synthetic_bucket_weight(lower_bound: &Self, upper_bound: &Self) -> f64 {
        let _ = (lower_bound, upper_bound);
        1.0
    }

    fn estimate_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage>;

    fn into_histogram(histogram: TypedHistogram<Self>) -> Histogram
    where Self: Sized;
}

pub(crate) trait NumericValue: Value {
    fn distance(start: &Self, end: &Self) -> Option<f64>;

    fn as_wide_integer(&self) -> i128;

    fn as_f64(&self) -> f64;

    fn estimate_numeric_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage> {
        match left.intersection_kind(right) {
            Intersection::None => None,
            Intersection::Point => OverlapCoverage::point(left.num_distinct, right.num_distinct),
            Intersection::Range => {
                let left_bounds = left.bounds();
                let right_bounds = right.bounds();
                let bounds = left_bounds.intersection(&right_bounds)?;

                let overlap_width = Self::distance(bounds.lower_bound(), bounds.upper_bound())?;
                let left_width = Self::distance(&left.lower_bound, left.upper_bound())?;
                let right_width = Self::distance(&right.lower_bound, right.upper_bound())?;
                if overlap_width <= 0.0 || left_width <= 0.0 || right_width <= 0.0 {
                    return None;
                }

                let left = overlap_width / left_width;
                let right = overlap_width / right_width;
                debug_assert!(
                    (0.0..=1.0).contains(&left),
                    "invalid left overlap coverage: {left:?}"
                );
                debug_assert!(
                    (0.0..=1.0).contains(&right),
                    "invalid right overlap coverage: {right:?}"
                );
                Some(OverlapCoverage { left, right })
            }
        }
    }
}

fn synthetic_bucket_count_limit(value_count: u128) -> usize {
    value_count.min(usize::MAX as u128) as usize
}

fn discrete_synthetic_bucket_offsets(
    value_count: u128,
    num_buckets: usize,
    bucket_index: usize,
) -> Result<(u128, u128), String> {
    let lower_offset = (bucket_index as u128)
        .checked_mul(value_count)
        .ok_or("overflowed")?
        / num_buckets as u128;
    let upper_offset_exclusive = ((bucket_index + 1) as u128)
        .checked_mul(value_count)
        .ok_or("overflowed")?
        / num_buckets as u128;
    let upper_offset = upper_offset_exclusive
        .checked_sub(1)
        .ok_or("empty bucket")?;

    Ok((lower_offset, upper_offset))
}

impl Value for u64 {
    fn compare(left: &Self, right: &Self) -> Ordering {
        left.cmp(right)
    }

    fn bucket_upper_bound(
        min: &Self,
        max: &Self,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<Self, String> {
        let bucket_range = (max.saturating_add(1) - min) / num_buckets as u64;
        Ok(min + bucket_range * bucket_index as u64)
    }

    fn avg_spacing(min: &Self, max: &Self, num_buckets: usize) -> Option<f64> {
        (max > min && num_buckets > 0).then(|| (*max - *min) as f64 / num_buckets as f64)
    }

    fn synthetic_bucket_count_limit(min: &Self, max: &Self) -> Option<usize> {
        let value_count = (*max as u128).checked_sub(*min as u128)?.checked_add(1)?;
        Some(synthetic_bucket_count_limit(value_count))
    }

    fn synthetic_bucket_bounds(
        bounds: &TypedHistogramBounds<Self>,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<(Self, Self), String> {
        let min = *bounds.lower_bound() as u128;
        let max = *bounds.upper_bound() as u128;
        let value_count = max
            .checked_sub(min)
            .and_then(|range| range.checked_add(1))
            .ok_or("overflowed")?;
        let (lower_offset, upper_offset) =
            discrete_synthetic_bucket_offsets(value_count, num_buckets, bucket_index)?;

        let lower_bound = min.checked_add(lower_offset).ok_or("overflowed")?;
        let upper_bound = min.checked_add(upper_offset).ok_or("overflowed")?;

        Ok((lower_bound as u64, upper_bound as u64))
    }

    fn synthetic_bucket_weight(lower_bound: &Self, upper_bound: &Self) -> f64 {
        upper_bound
            .checked_sub(*lower_bound)
            .and_then(|range| range.checked_add(1))
            .map(|value_count| value_count as f64)
            .unwrap_or(1.0)
    }

    fn estimate_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage> {
        Self::estimate_numeric_overlap_coverages(left, right)
    }

    fn into_histogram(histogram: TypedHistogram<Self>) -> Histogram {
        Histogram::UInt(histogram)
    }
}

impl NumericValue for u64 {
    fn distance(start: &Self, end: &Self) -> Option<f64> {
        end.checked_sub(*start).map(|distance| distance as f64)
    }

    fn as_wide_integer(&self) -> i128 {
        *self as i128
    }

    fn as_f64(&self) -> f64 {
        *self as f64
    }
}

impl Value for i64 {
    fn compare(left: &Self, right: &Self) -> Ordering {
        left.cmp(right)
    }

    fn bucket_upper_bound(
        min: &Self,
        max: &Self,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<Self, String> {
        let bucket_range = max
            .saturating_add(1)
            .checked_sub(*min)
            .ok_or("overflowed")?
            / num_buckets as i64;
        Ok(min + bucket_range * bucket_index as i64)
    }

    fn avg_spacing(min: &Self, max: &Self, num_buckets: usize) -> Option<f64> {
        (max > min && num_buckets > 0)
            .then(|| (*max as i128 - *min as i128) as f64 / num_buckets as f64)
    }

    fn synthetic_bucket_count_limit(min: &Self, max: &Self) -> Option<usize> {
        let value_count = (*max as i128).checked_sub(*min as i128)?.checked_add(1)? as u128;
        Some(synthetic_bucket_count_limit(value_count))
    }

    fn synthetic_bucket_bounds(
        bounds: &TypedHistogramBounds<Self>,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<(Self, Self), String> {
        let min = *bounds.lower_bound() as i128;
        let max = *bounds.upper_bound() as i128;
        let value_count = max
            .checked_sub(min)
            .and_then(|range| range.checked_add(1))
            .ok_or("overflowed")? as u128;
        let (lower_offset, upper_offset) =
            discrete_synthetic_bucket_offsets(value_count, num_buckets, bucket_index)?;

        let lower_bound = min.checked_add(lower_offset as i128).ok_or("overflowed")?;
        let upper_bound = min.checked_add(upper_offset as i128).ok_or("overflowed")?;

        Ok((lower_bound as i64, upper_bound as i64))
    }

    fn synthetic_bucket_weight(lower_bound: &Self, upper_bound: &Self) -> f64 {
        upper_bound
            .checked_sub(*lower_bound)
            .and_then(|range| range.checked_add(1))
            .map(|value_count| value_count as f64)
            .unwrap_or(1.0)
    }

    fn estimate_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage> {
        Self::estimate_numeric_overlap_coverages(left, right)
    }

    fn into_histogram(histogram: TypedHistogram<Self>) -> Histogram {
        Histogram::Int(histogram)
    }
}

impl NumericValue for i64 {
    fn distance(start: &Self, end: &Self) -> Option<f64> {
        end.checked_sub(*start).map(|distance| distance as f64)
    }

    fn as_wide_integer(&self) -> i128 {
        *self as i128
    }

    fn as_f64(&self) -> f64 {
        *self as f64
    }
}

impl Value for OrderedFloat<f64> {
    fn compare(left: &Self, right: &Self) -> Ordering {
        left.cmp(right)
    }

    fn bucket_upper_bound(
        min: &Self,
        max: &Self,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<Self, String> {
        let min = min.into_inner();
        let max = max.into_inner() + 1.0;
        let bucket_range = (max - min) / num_buckets as f64;
        Ok(OrderedFloat(min + bucket_range * bucket_index as f64))
    }

    fn avg_spacing(min: &Self, max: &Self, num_buckets: usize) -> Option<f64> {
        (max > min && num_buckets > 0).then(|| {
            let width = max.into_inner() - min.into_inner();
            if width.is_finite() {
                width / num_buckets as f64
            } else {
                f64::INFINITY
            }
        })
    }

    fn estimate_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage> {
        Self::estimate_numeric_overlap_coverages(left, right)
    }

    fn into_histogram(histogram: TypedHistogram<Self>) -> Histogram {
        Histogram::Float(histogram)
    }
}

impl NumericValue for OrderedFloat<f64> {
    /// Ranges touching NaN or infinity have no usable width: NaN sorts above
    /// every finite value, so `[1.0, NaN]` is a valid bucket whose distance is
    /// undefined rather than infinite.
    fn distance(start: &Self, end: &Self) -> Option<f64> {
        let width = end.into_inner() - start.into_inner();
        width.is_finite().then_some(width)
    }

    fn as_wide_integer(&self) -> i128 {
        self.into_inner() as i128
    }

    fn as_f64(&self) -> f64 {
        self.into_inner()
    }
}

fn ordered_value_bucket_upper_bound<T: Clone + Ord>(
    min: &T,
    max: &T,
    num_buckets: usize,
    bucket_index: usize,
) -> Result<T, String> {
    if min == max || bucket_index == 0 {
        return Ok(min.clone());
    }
    if bucket_index >= num_buckets {
        return Ok(max.clone());
    }

    if bucket_index <= num_buckets / 2 {
        Ok(min.clone())
    } else {
        Ok(max.clone())
    }
}

fn estimate_ordered_value_overlap_coverages<T: Value>(
    left: &TypedHistogramBucket<T>,
    right: &TypedHistogramBucket<T>,
) -> Option<OverlapCoverage> {
    match left.intersection_kind(right) {
        Intersection::None => None,
        Intersection::Point => OverlapCoverage::point(left.num_distinct, right.num_distinct),
        Intersection::Range => Some(OverlapCoverage {
            left: 1.0,
            right: 1.0,
        }),
    }
}

impl Value for String {
    fn compare(left: &Self, right: &Self) -> Ordering {
        left.cmp(right)
    }

    fn bucket_upper_bound(
        min: &Self,
        max: &Self,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<Self, String> {
        ordered_value_bucket_upper_bound(min, max, num_buckets, bucket_index)
    }

    fn estimate_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage> {
        estimate_ordered_value_overlap_coverages(left, right)
    }

    fn into_histogram(histogram: TypedHistogram<Self>) -> Histogram {
        Histogram::Bytes(TypedHistogram {
            row_scale: histogram.row_scale,
            distinct_retention: histogram.distinct_retention,
            buckets: histogram
                .buckets
                .into_iter()
                .map(|bucket| {
                    TypedHistogramBucket::new(
                        bucket.lower_bound.into_bytes(),
                        bucket.upper_bound.into_bytes(),
                        bucket.num_values,
                        bucket.num_distinct,
                    )
                })
                .collect(),
        })
    }
}

impl Value for Vec<u8> {
    fn compare(left: &Self, right: &Self) -> Ordering {
        left.cmp(right)
    }

    fn bucket_upper_bound(
        min: &Self,
        max: &Self,
        num_buckets: usize,
        bucket_index: usize,
    ) -> Result<Self, String> {
        ordered_value_bucket_upper_bound(min, max, num_buckets, bucket_index)
    }

    fn estimate_overlap_coverages(
        left: &TypedHistogramBucket<Self>,
        right: &TypedHistogramBucket<Self>,
    ) -> Option<OverlapCoverage> {
        estimate_ordered_value_overlap_coverages(left, right)
    }

    fn into_histogram(histogram: TypedHistogram<Self>) -> Histogram {
        Histogram::Bytes(histogram)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Intersection {
    None,
    Point,
    Range,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OverlapCoverage {
    left: f64,
    right: f64,
}

impl OverlapCoverage {
    fn point(left_ndv: f64, right_ndv: f64) -> Option<Self> {
        if left_ndv <= 0.0 || right_ndv <= 0.0 {
            return None;
        }

        // Scaled histogram buckets may carry fractional NDV estimates, but a
        // non-empty point overlap has at least one distinct value.
        let left_ndv = if left_ndv < 1.0 { 1.0 } else { left_ndv };
        let right_ndv = if right_ndv < 1.0 { 1.0 } else { right_ndv };
        Some(Self {
            left: 1.0 / left_ndv,
            right: 1.0 / right_ndv,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StatEstimate;

    #[test]
    fn test_typed_histogram_bucket_bounds_keep_same_type() {
        let bucket = TypedHistogramBucket::new(1_u64, 10_u64, 8.0, 5.0);

        assert_eq!(bucket.bounds(), TypedHistogramBounds::new(1_u64, 10_u64));
    }

    #[test]
    fn test_typed_histogram_bounds_use_bucket_type() {
        let histogram = TypedHistogram::new(vec![
            TypedHistogramBucket::new("a".to_string(), "m".to_string(), 3.0, 2.0),
            TypedHistogramBucket::new("m".to_string(), "z".to_string(), 4.0, 3.0),
        ]);

        assert_eq!(
            histogram.bounds(),
            Some(TypedHistogramBounds::new("a".to_string(), "z".to_string()))
        );
    }

    #[test]
    fn test_typed_histogram_scaling_defers_to_row_scale() {
        let mut histogram =
            TypedHistogram::new(vec![TypedHistogramBucket::new(0_u64, 10_u64, 100.0, 10.0)]);

        histogram.scale_counts(0.25);

        assert_eq!(histogram.num_values(), 25.0);
        assert_eq!(histogram.buckets[0].num_distinct, 10.0);
        assert_eq!(histogram.ndv(), NdvEstimate::new(9.436864852905273, 10.0));
    }

    #[test]
    fn test_typed_histogram_scaling_keeps_original_bucket_basis() {
        let mut sequential =
            TypedHistogram::new(vec![TypedHistogramBucket::new(0_u64, 10_u64, 100.0, 10.0)]);
        sequential.scale_counts(0.5);
        sequential.scale_counts(0.5);

        let mut combined =
            TypedHistogram::new(vec![TypedHistogramBucket::new(0_u64, 10_u64, 100.0, 10.0)]);
        combined.scale_counts(0.25);

        assert_eq!(sequential.num_values(), combined.num_values());
        assert_eq!(sequential.ndv(), combined.ndv());
        assert_eq!(sequential.ndv(), NdvEstimate::new(9.436864852905273, 10.0));
    }

    #[test]
    fn test_typed_histogram_builder_and_intersection() {
        let histogram =
            TypedHistogramBuilder::from_ndv(8, 16, Some((0_u64, 80_u64)), 4, 1.0).unwrap();
        let left = TypedHistogramBounds::new(0_u64, 10_u64);
        let right = TypedHistogramBounds::new(5_u64, 15_u64);

        assert_eq!(histogram.num_buckets(), 4);
        assert_eq!(histogram.num_values(), 16.0);
        assert_eq!(histogram.ndv().expected, Some(8.0));
        // Spacing 10 is below the reference, so the initial support is full.
        assert_eq!(histogram.distinct_retention(), 1.0);
        assert!(left.has_intersection(&right));
        assert_eq!(
            left.intersection(&right),
            Some(TypedHistogramBounds::new(5_u64, 10_u64))
        );
    }

    #[test]
    fn test_typed_histogram_builder_preserves_max_bound_when_range_not_divisible() {
        let histogram =
            TypedHistogramBuilder::from_ndv(738, 738, Some((0_u64, 737_u64)), 100, 1.0).unwrap();
        let buckets = histogram.buckets.iter().collect::<Vec<_>>();

        assert_eq!(buckets.last().unwrap().upper_bound(), &737);
    }

    #[test]
    fn test_typed_histogram_builder_partitions_discrete_synthetic_bounds() {
        let histogram =
            TypedHistogramBuilder::from_ndv(10, 10, Some((0_u64, 9_u64)), 10, 1.0).unwrap();
        let bounds = histogram
            .buckets
            .iter()
            .map(|bucket| (bucket.lower_bound, bucket.upper_bound))
            .collect::<Vec<_>>();

        assert_eq!(bounds, vec![
            (0, 0),
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
            (5, 5),
            (6, 6),
            (7, 7),
            (8, 8),
            (9, 9),
        ]);
    }

    #[test]
    fn test_typed_histogram_builder_limits_discrete_synthetic_bucket_count() {
        let histogram = TypedHistogramBuilder::from_ndv(100, 100, Some((0_i64, 9_i64)), 100, 1.0)
            .expect("bucket count should be capped to the discrete value count");

        assert_eq!(histogram.num_buckets(), 10);
        assert_eq!(histogram.num_values(), 100.0);
        assert_eq!(histogram.ndv().expected, Some(100.0));
        assert_eq!(histogram.buckets.last().unwrap().upper_bound(), &9);
    }

    #[test]
    fn test_typed_histogram_synthetic_integer_self_join_does_not_overlap_bucket_edges() {
        let histogram =
            TypedHistogramBuilder::from_ndv(10, 10, Some((0_u64, 9_u64)), 10, 1.0).unwrap();

        let estimation = histogram.estimate_join(&histogram);
        assert_eq!(estimation.cardinality, StatEstimate::exact(10.0));
        assert_eq!(estimation.ndv, NdvEstimate::exact(10.0));
        let output = estimation
            .histogram
            .expect("self join should produce output histogram");
        assert_eq!(output.num_values(), 10.0);
        assert_eq!(output.ndv().expected, Some(10.0));
    }

    #[test]
    fn test_typed_histogram_bytes_bounds_use_closed_interval_semantics() {
        let left = TypedHistogramBounds::new(b"a".to_vec(), b"c".to_vec());
        let right = TypedHistogramBounds::new(b"x".to_vec(), b"z".to_vec());

        assert!(!left.has_intersection(&right));
        assert_eq!(left.intersection(&right), None);
    }

    #[test]
    fn test_sparse_discrete_and_float_point_restriction_preserves_equality_mass() {
        // 10 distinct timestamps across 10 days (~8.64e11 us), 4.28B rows total.
        let micros_per_day = 86_400_i64 * 1_000_000;
        let histogram = TypedHistogramBuilder::from_ndv::<i64>(
            10,
            4_280_000_000,
            Some((0, 10 * micros_per_day)),
            100,
            micros_per_day as f64,
        )
        .unwrap();
        let point = 5 * micros_per_day;
        let restricted = histogram.restrict_discrete_buckets(point, point).unwrap();
        assert!(
            (restricted.num_values() - 428_000_000.0).abs() < 1.0,
            "expected ~428M rows for point range on 10-NDV timestamp, got {}",
            restricted.num_values()
        );
        assert!(
            (restricted.ndv().expected.unwrap() - 1.0).abs() < 1e-6,
            "expected 1 distinct value, got {:?}",
            restricted.ndv()
        );

        let float_hist = TypedHistogram::new(vec![TypedHistogramBucket::new(
            OrderedFloat(0.0),
            OrderedFloat(100.0),
            1000.0,
            10.0,
        )]);
        let float_point = float_hist
            .restrict_float_buckets(OrderedFloat(50.0), OrderedFloat(50.0))
            .unwrap();
        assert!((float_point.num_values() - 100.0).abs() < 1e-9);
        assert!((float_point.ndv().expected.unwrap() - 1.0).abs() < 1e-9);
    }
}
