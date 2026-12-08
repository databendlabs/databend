// Copyright 2022 Datafuse Labs.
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

use std::fmt;
use std::fmt::Formatter;
use std::ops::Range;

use databend_common_base::rangemap::RangeMergePolicy;
use databend_common_base::rangemap::RangeMerger;

struct Array(Vec<std::ops::Range<u64>>);
impl fmt::Display for Array {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        for range in &self.0 {
            write!(f, "[{},{}] ", range.start, range.end)?;
        }
        Ok(())
    }
}

#[test]
fn test_range_merger() -> anyhow::Result<()> {
    let v = [3..6, 1..5, 7..11, 8..9, 9..12, 4..8, 13..15, 18..20];

    let mr = RangeMerger::from_iter(v, 0, 100);
    let actual = format!("{}", Array(mr.ranges()));
    let expect = "[1,12] [13,15] [18,20] ";
    assert_eq!(actual, expect);

    Ok(())
}

#[test]
fn test_range_merger_with_gap() -> anyhow::Result<()> {
    let v = [3..6, 1..5, 7..11, 8..9, 9..12, 4..8, 13..15, 18..20];
    let not_in = [6..21, 0..0];

    // max_gap_size = 1
    {
        let mr = RangeMerger::from_iter(v.clone(), 1, 100);
        let actual = format!("{}", Array(mr.ranges()));
        let expect = "[1,15] [18,20] ";
        assert_eq!(actual, expect);

        // Check.
        {
            for check in &v {
                assert!(mr.get(check.clone()).is_some());
            }
            for ni in &not_in {
                assert!(mr.get(ni.clone()).is_none());
            }
        }
    }

    // max_gap_size = 2
    {
        let mr = RangeMerger::from_iter(v.clone(), 2, 100);
        let actual = format!("{}", Array(mr.ranges()));
        let expect = "[1,15] [18,20] ";
        assert_eq!(actual, expect);

        // Check.
        {
            for check in &v {
                assert!(mr.get(check.clone()).is_some());
            }
            for ni in &not_in {
                assert!(mr.get(ni.clone()).is_none());
            }
        }
    }

    // max_gap_size = 3
    {
        let mr = RangeMerger::from_iter(v.clone(), 3, 100);
        let actual = format!("{}", Array(mr.ranges()));
        let expect = "[1,20] ";
        assert_eq!(actual, expect);

        // Check.
        {
            for check in &v {
                assert!(mr.get(check.clone()).is_some());
            }
            for ni in &not_in {
                assert!(mr.get(ni.clone()).is_none());
            }
        }
    }

    // max_gap_size = 3, max_range_size = 4: overlapping ranges merge past the cap, the others
    // do not merge into a range longer than 4.
    {
        let mr = RangeMerger::from_iter(v.clone(), 3, 4);
        let actual = format!("{}", Array(mr.ranges()));
        let expect = "[1,12] [13,15] [18,20] ";
        assert_eq!(actual, expect);

        // Check.
        {
            for check in v {
                assert!(mr.get(check.clone()).is_some());
            }
            for ni in &not_in {
                assert!(mr.get(ni.clone()).is_none());
            }
        }
    }

    Ok(())
}

#[test]
fn test_range_merger_with_whole_read() {
    let v = [0..10, 100..110];

    let regular = RangeMerger::from_iter(v.clone(), 0, 1000);
    assert_eq!(regular.ranges(), vec![0..10, 100..110]);

    let whole_read = RangeMerger::from_iter_with_whole_read(v, 0, 1000, 110);
    assert_eq!(whole_read.ranges(), vec![0..110]);
}

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

fn remote() -> RangeMergePolicy {
    RangeMergePolicy {
        max_gap_size: 512 * KIB,
        max_range_size: 8 * MIB,
        max_hole_permille: Some(250),
        max_unchecked_span: 128 * KIB,
    }
}

/// `n` ranges of `len` bytes, `gap` bytes apart, from 0.
fn chunks(n: u64, len: u64, gap: u64) -> Vec<Range<u64>> {
    (0..n)
        .map(|i| i * (len + gap)..i * (len + gap) + len)
        .collect()
}

#[test]
fn test_range_merger_caps_the_merged_span() {
    // Two 300 KiB ranges back to back span 600 KiB, more than the 512 KiB cap.
    let v = [0..300 * KIB, 300 * KIB..600 * KIB];
    let mr = RangeMerger::from_iter(v.clone(), 48, 512 * KIB);
    assert_eq!(mr.ranges(), v.to_vec());

    // 1 MiB of 64 KiB chunks: merged reads of at most 512 KiB.
    let mr = RangeMerger::from_iter(chunks(16, 64 * KIB, 0), 48, 512 * KIB);
    assert_eq!(mr.ranges(), vec![0..512 * KIB, 512 * KIB..MIB]);
}

#[test]
fn test_range_merger_keeps_a_range_over_the_cap_whole() {
    let v = [0..10, 10..10 + 2 * MIB, 10 + 2 * MIB..20 + 2 * MIB];
    let mr = RangeMerger::from_iter(v.clone(), 48, 512 * KIB);
    assert_eq!(mr.ranges(), v.to_vec());
    for range in v {
        assert!(mr.get(range).is_some());
    }
}

#[test]
fn test_range_merger_does_not_merge_far_ranges() {
    // A 16 MiB hole between two small ranges is never read (#20171).
    let v = [0..64, 16 * MIB..16 * MIB + 64];
    for policy in [RangeMergePolicy::bounded(48, 512 * KIB), remote()] {
        let mr = RangeMerger::from_iter_with_policy(v.clone(), policy);
        assert_eq!(mr.ranges(), v.to_vec());
        assert_eq!(mr.hole_bytes(), 0);
    }
}

#[test]
fn test_range_merger_merges_adjacent_chunks_up_to_the_remote_cap() {
    // 20 MiB of contiguous 1 MiB chunks, as the chunks of a column group file.
    let mr = RangeMerger::from_iter_with_policy(chunks(20, MIB, 0), remote());
    assert_eq!(mr.ranges(), vec![
        0..8 * MIB,
        8 * MIB..16 * MIB,
        16 * MIB..20 * MIB
    ]);
    assert_eq!(mr.merged_bytes(), 20 * MIB);
    assert_eq!(mr.hole_bytes(), 0);
}

#[test]
fn test_range_merger_refuses_merges_that_read_too_many_holes() {
    // Every second chunk of a wide block: each merge would read as many hole bytes as useful
    // ones, far over the 25% the remote policy allows.
    let v = chunks(50, 150 * KIB, 150 * KIB);
    let mr = RangeMerger::from_iter_with_policy(v.clone(), remote());
    assert_eq!(mr.ranges(), v);
    assert_eq!(mr.hole_bytes(), 0);

    // Without the guard the same chunks merge into 8 MiB reads, half of them holes.
    let unguarded = RangeMergePolicy {
        max_hole_permille: None,
        ..remote()
    };
    let mr = RangeMerger::from_iter_with_policy(v.clone(), unguarded);
    assert!(mr.ranges().len() < 10);
    assert!(mr.hole_bytes() * 2 >= mr.merged_bytes() - 300 * KIB);

    // Holes of a tenth of the chunks stay within the guard.
    let v = chunks(40, 200 * KIB, 20 * KIB);
    let mr = RangeMerger::from_iter_with_policy(v.clone(), remote());
    assert!(mr.ranges().len() <= 2, "{:?}", mr.ranges());
    assert!(mr.hole_bytes() * 1000 <= (mr.merged_bytes() - mr.hole_bytes()) * 250);
    assert!(mr.ranges().iter().all(|r| r.end - r.start <= 8 * MIB));
    for range in v {
        assert!(mr.get(range).is_some());
    }
}

#[test]
fn test_range_merger_merges_small_reads_whatever_their_holes() {
    // 1 KiB chunks 3 KiB apart: holes are 3x the useful bytes, but the merged read stays
    // within the 128 KiB a request costs in latency anyway.
    let v = chunks(32, KIB, 3 * KIB);
    let mr = RangeMerger::from_iter_with_policy(v.clone(), remote());
    assert_eq!(mr.ranges(), vec![0..128 * KIB - 3 * KIB]);
    assert_eq!(mr.hole_bytes(), 31 * 3 * KIB);
    // One more chunk would take it over 128 KiB, where the guard applies again.
    let v = chunks(33, KIB, 3 * KIB);
    let mr = RangeMerger::from_iter_with_policy(v, remote());
    assert_eq!(mr.ranges().len(), 2);
}
