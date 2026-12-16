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

use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::even_pieces;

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
fn test_should_build_vector_index() {
    let t = default_thresholds();
    assert!(!t.should_build_vector_index(500, 499, 799_999, 79_999));
    assert!(t.should_build_vector_index(500, 500, 1000, 1000));
    assert!(t.should_build_vector_index(500, 100, 800_000, 1000));
    assert!(t.should_build_vector_index(500, 100, 1000, 80_000));
    assert!(t.should_build_vector_index(1000, 800, 1000, 1000));
    assert!(t.should_build_vector_index(0, 1, 1, 1));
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
fn test_vector_block_targets() {
    // Unset: 1 GiB, up to 500,000 rows. 0 leaves the block thresholds.
    assert_eq!(
        BlockThresholds::vector_block_targets(None),
        Some((1 << 30, 500_000))
    );
    assert_eq!(BlockThresholds::vector_block_targets(Some(0)), None);
    assert_eq!(
        BlockThresholds::vector_block_targets(Some(4000)),
        Some((4000, 1_000_000))
    );
}

#[test]
fn test_default_vector_min_rows() {
    // 1 GiB: 349,525 rows of 768 dimensions, cut from 80%.
    assert_eq!(BlockThresholds::default_vector_min_rows(768), 279_620);
    assert_eq!(BlockThresholds::default_vector_min_rows(1536), 139_810);
    assert_eq!(BlockThresholds::default_vector_min_rows(3072), 69_905);
    // Low dimensions are capped at 500,000 rows.
    assert_eq!(BlockThresholds::default_vector_min_rows(128), 400_000);
    assert_eq!(BlockThresholds::default_vector_min_rows(0), 400_000);
}

#[test]
fn test_raise_recluster_targets() {
    // 10,000 rows of 200 bytes.
    let raise = |targets, vector_targets| {
        BlockThresholds::raise_recluster_targets(10_000, 2_000_000, targets, vector_targets)
    };
    const ROWS: usize = usize::MAX;
    // 8 blocks of 250,000 bytes: 1250 rows each.
    assert_eq!(
        raise((834, 166_667), Some((250_000, ROWS))),
        (1250, 250_000)
    );
    // The nearest number of blocks: 2.5 blocks of 800,000 bytes are 3.
    assert_eq!(
        raise((834, 166_667), Some((800_000, ROWS))),
        (3334, 666_667)
    );
    // Never below the targets.
    assert_eq!(
        raise((2000, 400_000), Some((250_000, ROWS))),
        (2000, 400_000)
    );
    // At most 1000 rows a block: 10 blocks.
    assert_eq!(
        raise((834, 166_667), Some((250_000, 1000))),
        (1000, 200_000)
    );
    // Without vector targets, the targets are left.
    assert_eq!(raise((834, 166_667), None), (834, 166_667));
    // Less than one block: all in one.
    assert_eq!(
        BlockThresholds::raise_recluster_targets(
            1100,
            220_000,
            (500, 100_000),
            Some((250_000, ROWS))
        ),
        (1100, 220_000)
    );
    // Blocks are cut from 80% of the raised targets.
    let (rows, bytes) = raise((834, 166_667), Some((250_000, ROWS)));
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

#[test]
fn test_even_pieces() {
    // Blocks: target 100, at least 80 a piece.
    assert_eq!(even_pieces(0, 100, 80), 1);
    assert_eq!(even_pieces(79, 100, 80), 1);
    assert_eq!(even_pieces(130, 100, 80), 1);
    assert_eq!(even_pieces(159, 100, 80), 1);
    assert_eq!(even_pieces(160, 100, 80), 2);
    assert_eq!(even_pieces(239, 100, 80), 2);
    assert_eq!(even_pieces(250, 100, 80), 3);

    // Segments: target and least alike, so every piece is in [B, 2B).
    let b = 4;
    for (total, pieces) in [(1, 1), (3, 1), (4, 1), (7, 1), (8, 2), (11, 2), (12, 3)] {
        assert_eq!(even_pieces(total, b, b), pieces, "{total}");
    }
    for total in b..10 * b {
        let pieces = even_pieces(total, b, b);
        assert!(total.div_ceil(pieces) < 2 * b, "{total}");
        assert!(total / pieces >= b, "{total}");
    }
}

#[test]
fn test_compact_split() {
    let t = default_thresholds();
    // Rows decide: 1700 rows of little bytes, two blocks of 850.
    assert_eq!(t.compact_split(BlockSize::new(1700, 1000, 0)), (2, false));
    assert_eq!(t.compact_split(BlockSize::new(1500, 1000, 0)), (1, false));
    // Bytes decide when they are the larger share, whatever the rows.
    assert_eq!(
        t.compact_split(BlockSize::new(130, 1_700_000, 0)),
        (2, true)
    );
    assert_eq!(
        t.compact_split(BlockSize::new(130, 1_500_000, 0)),
        (1, true)
    );
    assert_eq!(
        t.compact_split(BlockSize::new(800, 2_500_000, 0)),
        (3, true)
    );
    // Never more blocks than rows.
    assert_eq!(t.compact_split(BlockSize::new(2, 9_000_000, 0)), (2, true));
}
