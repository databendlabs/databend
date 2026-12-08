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

/// Merges sorted byte ranges into fewer, larger reads.
///
/// Two ranges merge when the gap between them is at most `max_gap_size` and the merged range
/// spans at most `max_range_size` bytes. A single range longer than `max_range_size` is kept
/// whole. Overlapping ranges always merge: that reads no byte twice and keeps the merged ranges
/// disjoint.
///
/// If we have 3 ranges: [1,3], [2,4], [6,8]
/// The final range stack will be: [1,4], [6,8]
/// If we set the max_merge_gap to 2:
/// The final range stack will be: [1,8]
use std::cmp;
use std::ops::Range;

/// How [`RangeMerger::from_iter_with_policy`] merges ranges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RangeMergePolicy {
    /// Ranges at most this far apart may merge.
    pub max_gap_size: u64,
    /// A merged range spans at most this many bytes.
    pub max_range_size: u64,
    /// The bytes between the merged ranges a merged range may read, in thousandths of the
    /// bytes of the ranges it serves. `None` puts no limit on them.
    pub max_hole_permille: Option<u64>,
    /// A merged range of at most this many bytes may read any amount of hole bytes: below it,
    /// a request costs its latency, not its bytes.
    pub max_unchecked_span: u64,
}

impl RangeMergePolicy {
    /// Merges ranges by gap and span only.
    pub fn bounded(max_gap_size: u64, max_range_size: u64) -> Self {
        Self {
            max_gap_size,
            max_range_size,
            max_hole_permille: None,
            max_unchecked_span: 0,
        }
    }
}

/// A merged range with the bytes of the ranges it serves.
#[derive(Debug, Clone)]
struct Merged {
    range: Range<u64>,
    useful: u64,
}

#[derive(Debug, Clone)]
pub struct RangeMerger {
    policy: RangeMergePolicy,
    ranges: Vec<Merged>,
}

impl RangeMerger {
    /// Merge ranges using only the bounded gap and range-size policy.
    pub fn from_iter<I>(iter: I, max_gap_size: u64, max_range_size: u64) -> Self
    where I: IntoIterator<Item = Range<u64>> {
        Self::from_iter_with_policy(
            iter,
            RangeMergePolicy::bounded(max_gap_size, max_range_size),
        )
    }

    /// Merge ranges with `policy`.
    pub fn from_iter_with_policy<I>(iter: I, policy: RangeMergePolicy) -> Self
    where I: IntoIterator<Item = Range<u64>> {
        Self::from_iter_inner(iter, policy, None)
    }

    /// Read the full span when it fits `whole_read_size`; otherwise use the bounded policy.
    pub fn from_iter_with_whole_read<I>(
        iter: I,
        max_gap_size: u64,
        max_range_size: u64,
        whole_read_size: u64,
    ) -> Self
    where
        I: IntoIterator<Item = Range<u64>>,
    {
        Self::from_iter_inner(
            iter,
            RangeMergePolicy::bounded(max_gap_size, max_range_size),
            Some(whole_read_size),
        )
    }

    fn from_iter_inner<I>(iter: I, policy: RangeMergePolicy, whole_read_size: Option<u64>) -> Self
    where I: IntoIterator<Item = Range<u64>> {
        let mut raw_ranges: Vec<_> = iter.into_iter().collect();
        raw_ranges.sort_by_key(|a| a.start);

        let mut rs = RangeMerger {
            policy,
            ranges: Vec::with_capacity(raw_ranges.len()),
        };

        if let Some(whole_read_size) = whole_read_size
            && !raw_ranges.is_empty()
        {
            let max_end = raw_ranges.iter().map(|r| r.end).max().unwrap_or(0);

            if max_end - raw_ranges[0].start <= whole_read_size {
                let range = raw_ranges.first().unwrap().start..max_end;
                rs.ranges = vec![Merged {
                    useful: range.end - range.start,
                    range,
                }];
                return rs;
            }
        }

        for range in &raw_ranges {
            rs.add(range);
        }

        rs
    }

    // Get the merged range with a range.
    // Merged range must larger than check range.
    pub fn get(&self, check: Range<u64>) -> Option<(usize, Range<u64>)> {
        for (i, r) in self.ranges.iter().enumerate() {
            if r.range.start <= check.start && r.range.end >= check.end {
                return Some((i, r.range.clone()));
            }
        }
        None
    }

    pub fn ranges(&self) -> Vec<Range<u64>> {
        self.ranges.iter().map(|r| r.range.clone()).collect()
    }

    /// The bytes the merged ranges read.
    pub fn merged_bytes(&self) -> u64 {
        self.ranges
            .iter()
            .map(|r| r.range.end - r.range.start)
            .sum()
    }

    /// The bytes the merged ranges read that no input range asked for.
    pub fn hole_bytes(&self) -> u64 {
        self.ranges
            .iter()
            .map(|r| r.range.end - r.range.start - r.useful)
            .sum()
    }

    fn add(&mut self, range: &Range<u64>) {
        let policy = self.policy;
        if let Some(last) = self.ranges.last_mut() {
            if range.start < last.range.end {
                last.useful += range.end.saturating_sub(last.range.end);
                last.range.end = cmp::max(last.range.end, range.end);
                return;
            }
            let span = range.end - last.range.start;
            let useful = last.useful + (range.end - range.start);
            let holes_allowed = match policy.max_hole_permille {
                Some(permille) if span > policy.max_unchecked_span => {
                    (span - useful).saturating_mul(1000) <= useful.saturating_mul(permille)
                }
                _ => true,
            };
            if range.start - last.range.end <= policy.max_gap_size
                && span <= policy.max_range_size
                && holes_allowed
            {
                last.range.end = range.end;
                last.useful = useful;
                return;
            }
        }

        self.ranges.push(Merged {
            range: range.clone(),
            useful: range.end - range.start,
        });
    }
}
