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

use std::cmp::Reverse;
use std::collections::HashMap;
use std::ops::Range;

use databend_common_expression::ColumnId;

/// One coalesced physical byte range produced from one or more logical column ranges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlannedSegment {
    pub(crate) range: Range<u64>,
    /// True when this segment was formed by coalescing two or more non-contained logical
    /// ranges (small-column merge). Such ranges already respect `max_range_size` and
    /// should not be immediately re-split into smaller pieces.
    pub(crate) coalesced: bool,
}

impl PlannedSegment {
    #[inline]
    pub(crate) fn len(&self) -> u64 {
        self.range.end.saturating_sub(self.range.start)
    }
}

/// Coalesced physical range plan mapping each logical `(ColumnId, Range<u64>)`
/// into a planned segment index and relative byte slice.
#[derive(Debug, Clone)]
pub(crate) struct CoalescedRanges {
    pub(crate) segments: Vec<PlannedSegment>,
    pub(crate) column_offsets: Vec<(ColumnId, usize, Range<usize>)>,
}

/// Keep original segment boundaries for adaptive splitting. Only the returned
/// buffers and their logical column offsets use the shortened windows.
pub struct TrimmedRead {
    pub(crate) plan: CoalescedRanges,
    pub(crate) windows: Vec<Range<u64>>,
}

impl CoalescedRanges {
    /// Each trim is relative to its original column. Never re-coalesce the
    /// shortened columns: a new gap must not turn one GET into two.
    pub(crate) fn trim(mut self, trims: &HashMap<ColumnId, Range<u64>>) -> Option<TrimmedRead> {
        let mut windows: Vec<_> = self
            .segments
            .iter()
            .map(|s| s.range.end..s.range.start)
            .collect();
        for (id, idx, range) in &mut self.column_offsets {
            if range.start == range.end {
                continue;
            }
            if let Some(keep) = trims.get(id) {
                if keep.is_empty() || keep.end > range.len() as u64 {
                    return None;
                }
                *range = range.start + keep.start as usize..range.start + keep.end as usize;
            }
            let base = self.segments[*idx].range.start;
            let window = &mut windows[*idx];
            window.start = window.start.min(base + range.start as u64);
            window.end = window.end.max(base + range.end as u64);
        }
        if self
            .segments
            .iter()
            .zip(&windows)
            .all(|(s, w)| s.range == *w)
        {
            return None;
        }
        for (_, idx, range) in &mut self.column_offsets {
            if range.start != range.end {
                let skip = (windows[*idx].start - self.segments[*idx].range.start) as usize;
                *range = range.start - skip..range.end - skip;
            }
        }
        Some(TrimmedRead {
            plan: self,
            windows,
        })
    }
}

/// Coalesce small adjacent/nearby column ranges while strictly enforcing the
/// post-merge span limit `max_range_size`.
///
/// Checking the post-merge span (`range.end - cur.start <= max_range_size`) ensures
/// small leading columns are never glued onto an adjacent oversized column.
pub(crate) fn coalesce_ranges(
    raw_ranges: &[(ColumnId, Range<u64>)],
    max_gap_size: u64,
    max_range_size: u64,
) -> CoalescedRanges {
    if raw_ranges.is_empty() {
        return CoalescedRanges {
            segments: Vec::new(),
            column_offsets: Vec::new(),
        };
    }

    let mut non_empty: Vec<(ColumnId, Range<u64>)> = Vec::with_capacity(raw_ranges.len());
    let mut empty_cols: Vec<ColumnId> = Vec::new();
    for (col_id, range) in raw_ranges {
        if range.is_empty() {
            empty_cols.push(*col_id);
        } else {
            non_empty.push((*col_id, range.clone()));
        }
    }

    if non_empty.is_empty() {
        let column_offsets = empty_cols
            .into_iter()
            .map(|col_id| (col_id, 0, 0..0))
            .collect();
        return CoalescedRanges {
            segments: Vec::new(),
            column_offsets,
        };
    }

    // Sort by start ascending and end descending so a larger range absorbs any
    // smaller range sharing the same start offset at zero extra I/O cost.
    non_empty.sort_unstable_by_key(|(_, r)| (r.start, Reverse(r.end)));

    let mut segments: Vec<PlannedSegment> = Vec::with_capacity(non_empty.len());
    let mut column_offsets: Vec<(ColumnId, usize, Range<usize>)> =
        Vec::with_capacity(raw_ranges.len());

    for (col_id, range) in non_empty {
        let decision = segments.last().map(|cur| {
            // Strictly contained range: always absorb at zero extra I/O cost without
            // turning a single-column segment into a coalesced multi-range span.
            if range.end <= cur.range.end {
                return (true, false);
            }
            let gap = range.start.saturating_sub(cur.range.end);
            let merged_len = range.end.saturating_sub(cur.range.start);
            if gap <= max_gap_size && merged_len <= max_range_size {
                (true, true)
            } else {
                (false, false)
            }
        });

        match decision {
            Some((true, expanded)) => {
                let idx = segments.len() - 1;
                let cur = &mut segments[idx];
                if expanded {
                    cur.range.end = range.end;
                    cur.coalesced = true;
                }
                let rel_start = (range.start - cur.range.start) as usize;
                let rel_end = (range.end - cur.range.start) as usize;
                column_offsets.push((col_id, idx, rel_start..rel_end));
            }
            _ => {
                let idx = segments.len();
                let len = (range.end - range.start) as usize;
                segments.push(PlannedSegment {
                    range,
                    coalesced: false,
                });
                column_offsets.push((col_id, idx, 0..len));
            }
        }
    }

    for col_id in empty_cols {
        column_offsets.push((col_id, 0, 0..0));
    }

    CoalescedRanges {
        segments,
        column_offsets,
    }
}

/// Compute the balanced sub-request count for a single oversized remote range.
///
/// Only splits when `len >= split_size + split_size / 2` (1.5x `split_size`) so
/// slightly-over-target ranges avoid paying a second request's TTFB for a small tail.
/// Rounds to the nearest part count and clamps to `[2, max_splits]`.
pub(crate) fn desired_split_parts(len: u64, split_size: u64, max_splits: usize) -> usize {
    if split_size == 0 || max_splits <= 1 {
        return 1;
    }
    let min_split_bytes = split_size.saturating_add(split_size / 2);
    if len < min_split_bytes {
        return 1;
    }
    let parts = len.saturating_add(split_size / 2) / split_size;
    (parts.clamp(2, max_splits as u64)) as usize
}

/// Clip the original GETs, dropping empty intersections. A gap inside a GET
/// stays in the response, and no split boundary moves into a different GET.
pub(crate) fn trim_splits(mut splits: Vec<Range<u64>>, window: &Range<u64>) -> Vec<Range<u64>> {
    splits.retain_mut(|r| {
        r.start = r.start.max(window.start);
        r.end = r.end.min(window.end);
        !r.is_empty()
    });
    splits
}

/// Partition `range` into `parts` contiguous balanced sub-ranges differing by at most 1 byte.
pub(crate) fn split_range_balanced(range: Range<u64>, parts: usize) -> Vec<Range<u64>> {
    let len = range.end.saturating_sub(range.start);
    if parts <= 1 || len == 0 {
        return vec![range];
    }
    let parts = (parts as u64).min(len);
    let base = len / parts;
    let rem = len % parts;
    let mut out = Vec::with_capacity(parts as usize);
    let mut cur = range.start;
    for i in 0..parts {
        let step = base + u64::from(i < rem);
        out.push(cur..cur + step);
        cur += step;
    }
    debug_assert_eq!(cur, range.end);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_never_splits_a_merged_request() {
        let plan = coalesce_ranges(
            &[(1, 100..120), (2, 123..150), (3, 200..220), (4, 0..0)],
            4,
            64,
        );
        // New interior gaps alone don't justify changing the read path.
        assert!(
            plan.clone()
                .trim(&HashMap::from([(1, 0..5), (2, 20..27)]))
                .is_none()
        );
        assert!(plan.clone().trim(&HashMap::from([(1, 0..21)])).is_none());
        let trimmed = plan
            .trim(&HashMap::from([(1, 5..10), (2, 20..25)]))
            .unwrap();
        assert_eq!(trimmed.windows, [105..148, 200..220]);
        assert_eq!(trimmed.plan.column_offsets, [
            (1, 0, 0..5),
            (2, 0, 38..43),
            (3, 1, 0..20),
            (4, 0, 0..0)
        ]);
    }

    #[test]
    fn trim_preserves_original_split_boundaries() {
        for parts in 1..=16 {
            let full = split_range_balanced(100..133, parts);
            for start in 100..133 {
                for end in start + 1..=133 {
                    let clipped = trim_splits(full.clone(), &(start..end));
                    assert!(clipped.len() <= full.len());
                    assert!(
                        clipped
                            .iter()
                            .all(|r| full.iter().any(|s| s.start <= r.start && r.end <= s.end))
                    );
                    assert!(clipped.into_iter().flatten().eq(start..end));
                }
            }
        }
    }

    #[test]
    fn test_coalesce_small_columns_and_isolate_giant_column() {
        let mib = 1024 * 1024;
        // 3 small columns (512 KiB each) + 1 giant 32 MiB column + 2 trailing small columns.
        let raw = [
            (0, 0..512 * 1024),
            (1, 512 * 1024..mib),
            (2, mib..mib + 512 * 1024),
            (3, mib + 512 * 1024..33 * mib + 512 * 1024),
            (4, 33 * mib + 512 * 1024..34 * mib),
            (5, 34 * mib..34 * mib + 512 * 1024),
        ];

        let plan = coalesce_ranges(&raw, 256 * 1024, 8 * mib);

        assert_eq!(plan.segments.len(), 3);
        // Leading small columns merge together and are NOT glued onto the 32 MiB giant column.
        assert_eq!(plan.segments[0], PlannedSegment {
            range: 0..mib + 512 * 1024,
            coalesced: true,
        });
        // Giant column stays isolated and eligible for splitting.
        assert_eq!(plan.segments[1], PlannedSegment {
            range: mib + 512 * 1024..33 * mib + 512 * 1024,
            coalesced: false,
        });
        // Trailing small columns merge into their own segment.
        assert_eq!(plan.segments[2], PlannedSegment {
            range: 33 * mib + 512 * 1024..34 * mib + 512 * 1024,
            coalesced: true,
        });

        for (col_id, seg_idx, rel) in &plan.column_offsets {
            let seg = &plan.segments[*seg_idx];
            let expected = &raw[*col_id as usize].1;
            assert_eq!(
                seg.range.start + rel.start as u64..seg.range.start + rel.end as u64,
                *expected
            );
        }
    }

    #[test]
    fn test_coalesce_respects_gap_and_max_range_bounds() {
        let raw = [
            (0, 0..100),
            (1, 150..250), // gap 50 <= 100, merged_len 250 <= 300 -> merge
            (2, 300..400), // gap 50 <= 100, merged_len 400 > 300 -> new segment
            (3, 600..700), // gap 200 > 100 -> new segment
            (4, 620..650), // strictly contained inside 600..700 -> absorb without expanding
        ];
        let plan = coalesce_ranges(&raw, 100, 300);
        assert_eq!(plan.segments, vec![
            PlannedSegment {
                range: 0..250,
                coalesced: true,
            },
            PlannedSegment {
                range: 300..400,
                coalesced: false,
            },
            PlannedSegment {
                range: 600..700,
                coalesced: false,
            },
        ]);
        for (col_id, seg_idx, rel) in &plan.column_offsets {
            let seg = &plan.segments[*seg_idx];
            let expected = &raw[*col_id as usize].1;
            assert_eq!(
                seg.range.start + rel.start as u64..seg.range.start + rel.end as u64,
                *expected
            );
        }
    }

    #[test]
    fn test_coalesce_same_start_absorbs_smaller_into_larger() {
        let mib = 1024 * 1024;
        // Smaller range listed before larger range with the exact same start offset.
        let raw = [(0, 0..100), (1, 0..32 * mib)];
        let plan = coalesce_ranges(&raw, 256 * 1024, 8 * mib);
        assert_eq!(plan.segments, vec![PlannedSegment {
            range: 0..32 * mib,
            coalesced: false,
        }]);
        for (col_id, seg_idx, rel) in &plan.column_offsets {
            let seg = &plan.segments[*seg_idx];
            let expected = &raw[*col_id as usize].1;
            assert_eq!(
                seg.range.start + rel.start as u64..seg.range.start + rel.end as u64,
                *expected
            );
        }
    }

    #[test]
    fn test_coalesce_zero_max_range_disables_merging() {
        let raw = [(0, 0..100), (1, 100..200), (2, 100..200)];
        let plan = coalesce_ranges(&raw, 1024, 0);
        // Adjacent distinct ranges do not merge, while identical/contained ranges deduplicate.
        assert_eq!(plan.segments.len(), 2);
        assert_eq!(plan.segments[0].range, 0..100);
        assert_eq!(plan.segments[1].range, 100..200);
        assert!(!plan.segments[0].coalesced);
        assert!(!plan.segments[1].coalesced);
    }

    #[test]
    fn test_coalesce_empty_and_mixed_empty_ranges() {
        assert!(
            coalesce_ranges(&[], 256 * 1024, 8 * 1024 * 1024)
                .segments
                .is_empty()
        );

        let only_empty = coalesce_ranges(&[(1, 5..5), (2, 10..10)], 256, 1024);
        assert!(only_empty.segments.is_empty());
        assert_eq!(only_empty.column_offsets.len(), 2);

        let mixed = coalesce_ranges(&[(0, 10..20), (1, 15..15)], 256, 1024);
        assert_eq!(mixed.segments.len(), 1);
        assert_eq!(mixed.column_offsets.len(), 2);
    }

    #[test]
    fn test_desired_split_parts_and_balanced_partition() {
        let mib = 1024 * 1024;
        // Disabled or below 1.5x threshold -> 1 part.
        assert_eq!(desired_split_parts(32 * mib, 0, 16), 1);
        assert_eq!(desired_split_parts(32 * mib, 8 * mib, 1), 1);
        assert_eq!(desired_split_parts(8 * mib, 8 * mib, 16), 1);
        assert_eq!(desired_split_parts(12 * mib - 1, 8 * mib, 16), 1);

        // At and above 1.5x threshold -> balanced nearest rounding, clamped by max_splits.
        assert_eq!(desired_split_parts(12 * mib, 8 * mib, 16), 2);
        assert_eq!(desired_split_parts(17 * mib, 8 * mib, 16), 2);
        assert_eq!(desired_split_parts(20 * mib, 8 * mib, 16), 3);
        assert_eq!(desired_split_parts(32 * mib, 8 * mib, 16), 4);
        assert_eq!(desired_split_parts(88 * mib, 8 * mib, 16), 11);
        assert_eq!(desired_split_parts(256 * mib, 8 * mib, 16), 16);

        // Balanced partition covers exact range with <= 1 byte difference between parts.
        let parts = split_range_balanced(100..110, 3);
        assert_eq!(parts, vec![100..104, 104..107, 107..110]);
        assert_eq!(split_range_balanced(50..53, 8), vec![
            50..51,
            51..52,
            52..53
        ]);
        assert_eq!(split_range_balanced(50..50, 4), vec![50..50]);
    }
}
