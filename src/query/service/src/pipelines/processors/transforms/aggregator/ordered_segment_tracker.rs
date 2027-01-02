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

//! Adaptive monotonic disjoint key-range tracker for `TransformPartialAggregate`.
//!
//! When a scan streams sorted or clustered single-key primitive blocks (such as FUSE tables
//! clustered on `(date/id)` or sorted Parquet/Iceberg data files like `lineitem` ordered by
//! `l_orderkey`), consecutive blocks occupy strictly non-overlapping `[min, max]` key intervals.
//! Once a disjoint block arrives and the partial hash table already holds `>= MIN_FLUSH_GROUPS`,
//! no key currently inside the partial hash table can match again in subsequent monotonic blocks.
//! Flushing at that boundary keeps the partial hash index L2-cache-resident (`INITIAL_CAPACITY`)
//! and releases historical arena pages immediately instead of retaining dead groups in a large
//! `Grown` hash table until `MemoryFull`.
//!
//! On unsorted/random inputs, overlapping blocks increment `non_monotonic_streaks` and disable
//! tracking after [`MAX_OVERLAP_STREAK`] blocks so unsorted workloads pay zero scan overhead.

use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;

/// Minimum accumulated partial groups before flushing on a disjoint monotonic segment boundary.
pub(crate) const MIN_SEGMENT_FLUSH_GROUPS: usize = 8_192;
/// Minimum confirmed monotonic non-overlapping transitions before triggering flushes.
const MIN_MONOTONIC_CONFIRMATIONS: u8 = 2;
/// Consecutive overlapping blocks after which tracking disables itself for the stream.
const MAX_OVERLAP_STREAK: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Unknown,
    Ascending,
    Descending,
}

#[derive(Debug)]
pub(crate) struct OrderedSegmentTracker {
    group_col_idx: usize,
    enabled: bool,
    direction: Direction,
    segment_bounds: Option<(i128, i128)>,
    monotonic_steps: u8,
    overlap_streak: u8,
}

impl OrderedSegmentTracker {
    pub(crate) fn try_new(group_columns: &[usize], group_data_types: &[DataType]) -> Option<Self> {
        if group_columns.len() != 1 || group_data_types.len() != 1 {
            return None;
        }
        if !supports_ordered_bounds(&group_data_types[0]) {
            return None;
        }
        Some(Self {
            group_col_idx: group_columns[0],
            enabled: true,
            direction: Direction::Unknown,
            segment_bounds: None,
            monotonic_steps: 0,
            overlap_streak: 0,
        })
    }

    /// Inspects `block`'s single grouping column and returns `true` when `block` starts a
    /// strictly disjoint monotonic key interval and the caller should flush its existing
    /// partial hash table (`>= MIN_SEGMENT_FLUSH_GROUPS`) before inserting `block`.
    pub(crate) fn observe_block_and_should_flush(
        &mut self,
        block: &DataBlock,
        current_table_groups: usize,
        sampler_ready: bool,
    ) -> bool {
        if !self.enabled || block.is_empty() {
            return false;
        }
        let Some(entry) = block.columns().get(self.group_col_idx) else {
            self.enabled = false;
            return false;
        };
        let Some(col) = entry.as_column() else {
            return false;
        };
        let Some((curr_min, curr_max)) = column_min_max_i128(col) else {
            // All-null block or unsupported physical encoding: keep current bounds.
            return false;
        };

        let Some((seg_min, seg_max)) = self.segment_bounds else {
            self.segment_bounds = Some((curr_min, curr_max));
            return false;
        };

        let disjoint_asc = curr_min > seg_max;
        let disjoint_desc = curr_max < seg_min;

        let is_monotonic_step = match self.direction {
            Direction::Unknown => {
                if disjoint_asc {
                    self.direction = Direction::Ascending;
                    true
                } else if disjoint_desc {
                    self.direction = Direction::Descending;
                    true
                } else {
                    false
                }
            }
            Direction::Ascending => disjoint_asc,
            Direction::Descending => disjoint_desc,
        };

        if is_monotonic_step {
            self.overlap_streak = 0;
            self.monotonic_steps = self.monotonic_steps.saturating_add(1);
            if sampler_ready
                && current_table_groups >= MIN_SEGMENT_FLUSH_GROUPS
                && self.monotonic_steps >= MIN_MONOTONIC_CONFIRMATIONS
            {
                self.segment_bounds = Some((curr_min, curr_max));
                return true;
            }
            self.segment_bounds = Some((seg_min.min(curr_min), seg_max.max(curr_max)));
            false
        } else {
            self.segment_bounds = Some((seg_min.min(curr_min), seg_max.max(curr_max)));
            self.overlap_streak = self.overlap_streak.saturating_add(1);
            if self.overlap_streak >= MAX_OVERLAP_STREAK {
                self.enabled = false;
            }
            false
        }
    }

    /// Resets the tracked key interval after an external table flush (`Grow`, `MemoryFull`,
    /// `PayloadFull`, or `Shrink`).
    pub(crate) fn on_table_flushed(&mut self) {
        self.segment_bounds = None;
    }

    #[cfg(test)]
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled
    }
}

fn supports_ordered_bounds(ty: &DataType) -> bool {
    match ty.remove_nullable() {
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz => true,
        DataType::Number(num) => matches!(
            num,
            NumberDataType::Int8
                | NumberDataType::Int16
                | NumberDataType::Int32
                | NumberDataType::Int64
                | NumberDataType::UInt8
                | NumberDataType::UInt16
                | NumberDataType::UInt32
                | NumberDataType::UInt64
        ),
        _ => false,
    }
}

fn slice_min_max_dense<T, F>(values: &[T], to_i128: F) -> Option<(i128, i128)>
where
    T: Copy + Ord,
    F: Fn(T) -> i128,
{
    let (&first, rest) = values.split_first()?;
    let mut min_v = first;
    let mut max_v = first;
    for &v in rest {
        if v < min_v {
            min_v = v;
        }
        if v > max_v {
            max_v = v;
        }
    }
    Some((to_i128(min_v), to_i128(max_v)))
}

fn slice_min_max_nullable<T, F>(values: &[T], col: &Column, to_i128: F) -> Option<(i128, i128)>
where
    T: Copy + Ord,
    F: Fn(T) -> i128,
{
    if values.is_empty() {
        return None;
    }
    match col {
        Column::Nullable(n) => {
            let nulls = n.validity().null_count();
            if nulls == 0 {
                slice_min_max_dense(values, to_i128)
            } else if nulls == values.len() {
                None
            } else {
                let mut bounds: Option<(T, T)> = None;
                for (&v, is_valid) in values.iter().zip(n.validity().iter()) {
                    if is_valid {
                        bounds = Some(match bounds {
                            None => (v, v),
                            Some((lo, hi)) => (lo.min(v), hi.max(v)),
                        });
                    }
                }
                bounds.map(|(lo, hi)| (to_i128(lo), to_i128(hi)))
            }
        }
        _ => slice_min_max_dense(values, to_i128),
    }
}

fn column_min_max_i128(col: &Column) -> Option<(i128, i128)> {
    let inner = match col {
        Column::Nullable(n) => n.column(),
        other => other,
    };
    match inner {
        Column::Date(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
        Column::Timestamp(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
        Column::Number(num) => match num {
            NumberColumn::Int8(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::Int16(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::Int32(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::Int64(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::UInt8(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::UInt16(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::UInt32(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            NumberColumn::UInt64(buf) => slice_min_max_nullable(buf.as_ref(), col, i128::from),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;

    use super::*;

    fn i64_block(vals: Vec<Option<i64>>) -> DataBlock {
        DataBlock::new_from_columns(vec![Int64Type::from_opt_data(vals)])
    }

    #[test]
    fn test_ordered_segment_tracker_flushes_monotonic_disjoint_and_disables_on_random() {
        let ty = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
        let mut tracker = OrderedSegmentTracker::try_new(&[0], &[ty.clone()]).unwrap();

        // Block 1: [1..100] -> seeds bounds, no flush.
        assert!(!tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(1), None, Some(100)]),
            10_000,
            true,
        ));
        // Block 2: [101..200] -> 1st ascending step, waits for confirmation (MIN_MONOTONIC_CONFIRMATIONS = 2).
        assert!(!tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(101), Some(200)]),
            10_000,
            true,
        ));
        // Block 3: [201..300] -> 2nd ascending disjoint step with >= 8192 groups -> FLUSH!
        assert!(tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(201), Some(300)]),
            10_000,
            true,
        ));

        // Overlapping random blocks disable tracking after MAX_OVERLAP_STREAK.
        let mut random_tracker = OrderedSegmentTracker::try_new(&[0], &[ty]).unwrap();
        assert!(!random_tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(10), Some(1000)]),
            10_000,
            true,
        ));
        for _ in 0..MAX_OVERLAP_STREAK {
            assert!(!random_tracker.observe_block_and_should_flush(
                &i64_block(vec![Some(50), Some(500)]),
                10_000,
                true,
            ));
        }
        assert!(!random_tracker.is_enabled());
    }

    #[test]
    fn test_ordered_segment_tracker_supports_descending_disjoint_segments() {
        let ty = DataType::Number(NumberDataType::Int64);
        let mut tracker = OrderedSegmentTracker::try_new(&[0], &[ty]).unwrap();
        assert!(!tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(900), Some(800)]),
            9_000,
            true,
        ));
        assert!(!tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(799), Some(700)]),
            9_000,
            true,
        ));
        assert!(tracker.observe_block_and_should_flush(
            &i64_block(vec![Some(699), Some(600)]),
            9_000,
            true,
        ));
    }
}
