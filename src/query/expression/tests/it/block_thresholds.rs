// Copyright 2023 Datafuse Labs.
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

use databend_common_expression::BlockThresholds;

fn default_thresholds() -> BlockThresholds {
    BlockThresholds::new(1000, 1_000_000, 100_000, 4)
}

#[test]
fn test_check_perfect_block() {
    let t = default_thresholds();

    // All below threshold
    assert!(!t.check_perfect_block(100, 1000, 1000));

    // Any one above threshold
    assert!(t.check_perfect_block(800, 1000, 1000));
    assert!(t.check_perfect_block(100, 800_000, 1000));
    assert!(t.check_perfect_block(100, 1000, 80_000));
}

#[test]
fn test_check_perfect_segment() {
    let t = default_thresholds();
    let total_blocks = 4;

    // Below threshold
    assert!(!t.check_perfect_segment(total_blocks, 100, 1000, 1000));

    // One condition meets threshold
    assert!(t.check_perfect_segment(total_blocks, 4000, 1000, 1000));
    assert!(t.check_perfect_segment(total_blocks, 100, 4_000_000, 1000));
    assert!(t.check_perfect_segment(total_blocks, 100, 1000, 320_000));
}

#[test]
fn test_check_large_enough() {
    let t = default_thresholds();

    assert!(!t.check_large_enough(100, 1000));
    assert!(t.check_large_enough(800, 1000));
    assert!(t.check_large_enough(100, 800_000));
}

#[test]
fn test_check_for_compact() {
    let t = default_thresholds();

    assert!(t.check_for_compact(1500, 1_500_000)); // just under 2x min
    assert!(!t.check_for_compact(3000, 3_000_000)); // too large
}

#[test]
fn test_check_too_small() {
    let t = default_thresholds();

    assert!(t.check_too_small(50, 10_000, 10_000)); // All very small
    assert!(!t.check_too_small(800, 10_000, 10_000)); // Row count not too small
    assert!(!t.check_too_small(50, 800_000, 10_000)); // Block size not too small
}

#[test]
fn test_calc_compact_block_num() {
    let t = default_thresholds();

    assert_eq!(t.calc_compact_block_num(1000, 500_000), 1);
    assert_eq!(t.calc_compact_block_num(1800, 500_000), 2);
    assert_eq!(t.calc_compact_block_num(10_000, 500_000), 10);
    assert_eq!(t.calc_compact_block_num(1000, 1_800_000), 2);
    assert_eq!(t.calc_compact_block_num(1000, 4_000_000), 4);
}

#[test]
fn test_threshold_arithmetic_at_usize_limit() {
    for value in [0, 1, 4, 5, 6, 1000, usize::MAX / 2, usize::MAX] {
        let expected = ((value as u128 * 4).div_ceil(5)) as usize;
        assert_eq!(BlockThresholds::min_block_threshold(value), expected);
    }

    let thresholds = BlockThresholds::new(usize::MAX, usize::MAX, usize::MAX, 4);
    assert_eq!(thresholds.max_bytes_per_block, usize::MAX);
    assert_eq!(
        default_thresholds()
            .set_bytes_per_block(usize::MAX)
            .max_bytes_per_block,
        usize::MAX
    );
    assert!(!thresholds.check_perfect_segment(4, usize::MAX - 1, 1, 1));
    assert!(!thresholds.check_perfect_segment(4, 1, usize::MAX - 1, 1));
    assert!(!thresholds.check_perfect_segment(4, 1, 1, usize::MAX - 1));
    assert!(thresholds.check_for_compact(usize::MAX - 1, usize::MAX - 1));
    assert!(!thresholds.check_too_large(usize::MAX - 1, usize::MAX - 1));
    assert_eq!(
        thresholds.calc_compact_block_num(usize::MAX - 1, usize::MAX - 1),
        1
    );
    assert_eq!(
        thresholds.calc_rows_for_recluster(usize::MAX - 1, usize::MAX - 1, usize::MAX - 1),
        (usize::MAX - 1, usize::MAX.div_ceil(2))
    );
}

#[test]
fn test_calc_rows_for_recluster() {
    let t = default_thresholds();

    // compact enough to skip further calculations
    assert_eq!(
        t.calc_rows_for_recluster(1000, 500_000, 100_000),
        (1000, 1_000_000)
    );

    // Row-based block count is the largest, so derive both targets from that block count.
    assert_eq!(
        t.calc_rows_for_recluster(10_000, 2_000_000, 100_000),
        (834, 166_667)
    );

    // The max-byte constraint requires more blocks than rows and compressed size.
    assert_eq!(
        t.calc_rows_for_recluster(10_000, 30_000_000, 1_000_000),
        (667, 2_000_000)
    );

    // The compressed-size target would create blocks below min_bytes_per_block.
    assert_eq!(
        t.calc_rows_for_recluster(1_000, 1_600_000, 600_000),
        (500, 800_000)
    );

    // The smallest valid byte size still keeps the selected block count nonzero.
    assert_eq!(t.calc_rows_for_recluster(2_000, 1, 300_000), (2_000, 1));

    // The compressed-size target is within the byte-size range.
    assert_eq!(
        t.calc_rows_for_recluster(4_000, 10_000_000, 600_000),
        (667, 1_666_667)
    );
}

#[test]
fn test_vector_min_rows() {
    // 4,000 bytes of 2-dim vectors are 500 rows; cut from 80%.
    assert_eq!(BlockThresholds::vector_min_rows(4_000, 2), 400);
    // 0 leaves the block thresholds; under one row is 1 row.
    assert_eq!(BlockThresholds::vector_min_rows(0, 768), 0);
    assert_eq!(BlockThresholds::vector_min_rows(100, 768), 1);
    // The rows are capped at `DEFAULT_BLOCK_ROW_COUNT`.
    assert_eq!(BlockThresholds::vector_min_rows(1 << 40, 2), 1_000_000);
}

#[test]
fn test_default_vector_min_rows() {
    // 900 MiB: 307,200 rows of 768 dimensions, cut from 80%.
    assert_eq!(BlockThresholds::default_vector_min_rows(768), 245_760);
    assert_eq!(BlockThresholds::default_vector_min_rows(1536), 122_880);
    assert_eq!(BlockThresholds::default_vector_min_rows(3072), 61_440);
    // Low dimensions are capped.
    assert_eq!(BlockThresholds::default_vector_min_rows(128), 400_000);
    assert_eq!(BlockThresholds::default_vector_min_rows(0), 400_000);
}

#[test]
fn test_raise_recluster_targets() {
    // Targets of 1250 rows or more cut blocks of at least 1000 rows.
    let raise =
        |targets| BlockThresholds::raise_recluster_targets(10_000, 2_000_000, targets, 1000);
    assert_eq!(raise((2000, 400_000)), (2000, 400_000));
    assert_eq!(raise((1250, 250_000)), (1250, 250_000));
    // 8 blocks of 1250 rows; the bytes in proportion.
    assert_eq!(raise((834, 166_667)), (1250, 250_000));
    // Fewer rows than the targets of one block: all in one.
    assert_eq!(
        BlockThresholds::raise_recluster_targets(1100, 220_000, (500, 100_000), 1000),
        (1100, 220_000)
    );
    // 0 leaves the targets.
    assert_eq!(
        BlockThresholds::raise_recluster_targets(10_000, 2_000_000, (834, 166_667), 0),
        (834, 166_667)
    );
    // The row cut line of the raised targets is the minimum.
    let (rows, bytes) = raise((834, 166_667));
    let out = default_thresholds().recluster_output_thresholds(rows, bytes);
    assert_eq!(out.min_rows_per_block, 1000);
}

#[test]
fn test_recluster_output_thresholds_never_below_table() {
    // Table: 1000 rows / 1_000_000 bytes per block, cut lines at 80%.
    let t = default_thresholds();

    // Task targets below the table targets are raised to them, so the cut lines
    // equal the table's own (800 rows, 800_000 bytes).
    let out = t.recluster_output_thresholds(834, 166_667);
    assert_eq!(out.max_rows_per_block, 1000);
    assert_eq!(out.min_rows_per_block, 800);
    assert_eq!(out.max_bytes_per_block, 2_000_000);
    assert_eq!(out.min_bytes_per_block, 800_000);
    assert!(out.check_large_enough(800, 1));
    assert!(!out.check_large_enough(799, 799_999));

    // Larger task targets are kept; recluster may grow blocks, never shrink them.
    let out = t.recluster_output_thresholds(2_000, 1_500_000);
    assert_eq!(out.max_rows_per_block, 2_000);
    assert_eq!(out.min_rows_per_block, 1_600);
    assert_eq!(out.max_bytes_per_block, 3_000_000);
    assert_eq!(out.min_bytes_per_block, 1_200_000);

    // Each dimension is floored independently.
    let out = t.recluster_output_thresholds(2_000, 1);
    assert_eq!(out.min_rows_per_block, 1_600);
    assert_eq!(out.min_bytes_per_block, 800_000);
}
