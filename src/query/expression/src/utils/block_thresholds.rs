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

use databend_common_io::constants::DEFAULT_BLOCK_BUFFER_SIZE;
use databend_common_io::constants::DEFAULT_BLOCK_COMPRESSED_SIZE;
use databend_common_io::constants::DEFAULT_BLOCK_PER_SEGMENT;
use databend_common_io::constants::DEFAULT_BLOCK_ROW_COUNT;

const MAX_BYTES_PER_BLOCK_FACTOR: usize = 2;
/// Bytes of a vector value: an `f32`, as the index and k-means hold it.
const VECTOR_VALUE_BYTES: usize = 4;
/// Default target for a vector block: 1 GiB uncompressed across all columns.
pub const DEFAULT_VECTOR_BLOCK_SIZE: usize = 1 << 30;
/// Most rows the default size targets, cut from 400,000: low-dimension blocks do
/// not grow beyond it.
const MAX_DEFAULT_VECTOR_BLOCK_ROWS: usize = 500_000;

/// Number of even pieces `total` is cut into for pieces of about `target`: rounded up
/// when each piece still reaches `min`, else down, and at least one. Each piece then
/// reaches `min` once `total` does; with `min == target` it is `total / target`, and
/// each piece is below twice `target`.
pub fn even_pieces(total: usize, target: usize, min: usize) -> usize {
    let up = total.div_ceil(target.max(1)).max(1);
    if total >= up.saturating_mul(min) {
        up
    } else {
        (up - 1).max(1)
    }
}

/// Size of a block, or of blocks taken together, in the three dimensions the
/// thresholds bound: rows, uncompressed bytes and compressed (file) bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockSize {
    pub rows: usize,
    pub bytes: usize,
    pub compressed: usize,
}

impl BlockSize {
    pub fn new(rows: usize, bytes: usize, compressed: usize) -> Self {
        BlockSize {
            rows,
            bytes,
            compressed,
        }
    }
}

impl std::ops::Add for BlockSize {
    type Output = BlockSize;

    fn add(self, other: BlockSize) -> BlockSize {
        BlockSize {
            rows: self.rows.saturating_add(other.rows),
            bytes: self.bytes.saturating_add(other.bytes),
            compressed: self.compressed.saturating_add(other.compressed),
        }
    }
}

impl std::ops::AddAssign for BlockSize {
    fn add_assign(&mut self, other: BlockSize) {
        *self = *self + other;
    }
}

impl std::iter::Sum for BlockSize {
    fn sum<I: Iterator<Item = BlockSize>>(iter: I) -> BlockSize {
        iter.fold(BlockSize::default(), |acc, size| acc + size)
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub struct BlockThresholds {
    pub max_rows_per_block: usize,
    pub min_rows_per_block: usize,

    pub max_bytes_per_block: usize,
    pub min_bytes_per_block: usize,

    pub max_compressed_per_block: usize,
    pub min_compressed_per_block: usize,

    pub block_per_segment: usize,
}

impl Default for BlockThresholds {
    fn default() -> BlockThresholds {
        BlockThresholds {
            max_rows_per_block: DEFAULT_BLOCK_ROW_COUNT,
            min_rows_per_block: Self::min_block_threshold(DEFAULT_BLOCK_ROW_COUNT),
            max_bytes_per_block: DEFAULT_BLOCK_BUFFER_SIZE * MAX_BYTES_PER_BLOCK_FACTOR,
            min_bytes_per_block: Self::min_block_threshold(DEFAULT_BLOCK_BUFFER_SIZE),
            max_compressed_per_block: DEFAULT_BLOCK_COMPRESSED_SIZE,
            min_compressed_per_block: Self::min_block_threshold(DEFAULT_BLOCK_COMPRESSED_SIZE),
            block_per_segment: DEFAULT_BLOCK_PER_SEGMENT,
        }
    }
}

impl BlockThresholds {
    pub fn new(
        max_rows_per_block: usize,
        bytes_per_block: usize,
        max_compressed_per_block: usize,
        block_per_segment: usize,
    ) -> Self {
        BlockThresholds {
            max_rows_per_block,
            min_rows_per_block: Self::min_block_threshold(max_rows_per_block),
            max_bytes_per_block: bytes_per_block.saturating_mul(MAX_BYTES_PER_BLOCK_FACTOR),
            min_bytes_per_block: Self::min_block_threshold(bytes_per_block),
            max_compressed_per_block,
            min_compressed_per_block: Self::min_block_threshold(max_compressed_per_block),
            block_per_segment,
        }
    }

    #[inline]
    pub fn set_rows_per_block(mut self, rows_per_block: usize) -> Self {
        self.max_rows_per_block = rows_per_block;
        self.min_rows_per_block = Self::min_block_threshold(rows_per_block);
        self
    }

    #[inline]
    pub fn set_bytes_per_block(mut self, bytes_per_block: usize) -> Self {
        self.max_bytes_per_block = bytes_per_block.saturating_mul(MAX_BYTES_PER_BLOCK_FACTOR);
        self.min_bytes_per_block = Self::min_block_threshold(bytes_per_block);
        self
    }

    #[inline]
    pub fn min_block_threshold(value: usize) -> usize {
        value - value / 5
    }

    #[inline]
    pub fn check_perfect_block(
        &self,
        row_count: usize,
        block_size: usize,
        file_size: usize,
    ) -> bool {
        row_count >= self.min_rows_per_block
            || block_size >= self.min_bytes_per_block
            || file_size >= self.min_compressed_per_block
    }

    /// Whether `size` is a full block: it reaches the lower threshold in any dimension.
    #[inline]
    pub fn is_full(&self, size: BlockSize) -> bool {
        self.check_perfect_block(size.rows, size.bytes, size.compressed)
    }

    /// Whether `size` fits one block: below twice the lower threshold in rows and in
    /// uncompressed bytes. The compressed size only tells whether a block is full: a
    /// writer cuts blocks by rows and bytes, and the file of a full block may compress
    /// past twice its lower threshold.
    #[inline]
    pub fn fits(&self, size: BlockSize) -> bool {
        self.check_for_compact(size.rows, size.bytes)
    }

    /// How a rewrite of `size` is cut: the number of blocks, and whether bytes decide it.
    ///
    /// The deciding dimension is rows or uncompressed bytes, whichever is the larger share
    /// of its target; the cut is even in it, so each block is full in the dimension that
    /// decided the count (see [`even_pieces`]). The compressed size is left out: a writer
    /// cuts blocks by rows and bytes.
    #[inline]
    pub fn compact_split(&self, size: BlockSize) -> (usize, bool) {
        let rows_target = self.max_rows_per_block.max(1);
        let bytes_target = (self.max_bytes_per_block / MAX_BYTES_PER_BLOCK_FACTOR).max(1);
        let by_bytes =
            size.bytes as u128 * rows_target as u128 > size.rows as u128 * bytes_target as u128;
        let pieces = if by_bytes {
            even_pieces(size.bytes, bytes_target, self.min_bytes_per_block)
        } else {
            even_pieces(size.rows, rows_target, self.min_rows_per_block)
        };
        (pieces.min(size.rows.max(1)), by_bytes)
    }

    /// Compaction may leave a full block untouched, even below the vector row threshold.
    #[inline]
    pub fn should_build_vector_index(
        &self,
        build_threshold: usize,
        row_count: usize,
        block_size: usize,
        file_size: usize,
    ) -> bool {
        row_count >= build_threshold || self.check_perfect_block(row_count, block_size, file_size)
    }

    #[inline]
    pub fn check_perfect_segment(
        &self,
        total_blocks: usize,
        total_rows: usize,
        total_bytes: usize,
        total_compressed: usize,
    ) -> bool {
        total_blocks >= self.block_per_segment
            && (total_rows
                >= self
                    .min_rows_per_block
                    .saturating_mul(self.block_per_segment)
                || total_bytes
                    >= self
                        .min_bytes_per_block
                        .saturating_mul(self.block_per_segment)
                || total_compressed
                    >= self
                        .min_compressed_per_block
                        .saturating_mul(self.block_per_segment))
    }

    #[inline]
    pub fn check_large_enough(&self, row_count: usize, block_size: usize) -> bool {
        row_count >= self.min_rows_per_block || block_size >= self.min_bytes_per_block
    }

    #[inline]
    pub fn check_for_compact(&self, row_count: usize, block_size: usize) -> bool {
        row_count < self.min_rows_per_block.saturating_mul(2)
            && block_size < self.min_bytes_per_block.saturating_mul(2)
    }

    #[inline]
    pub fn check_too_small(&self, row_count: usize, block_size: usize, file_size: usize) -> bool {
        row_count < self.min_rows_per_block / 2
            && block_size < self.min_bytes_per_block / 2
            && file_size < self.min_compressed_per_block / 2
    }

    #[inline]
    pub fn check_too_large(&self, row_count: usize, block_size: usize) -> bool {
        row_count > self.min_rows_per_block.saturating_mul(2)
            || block_size > self.max_bytes_per_block
    }

    #[inline]
    pub fn calc_compact_block_num(&self, total_rows: usize, total_bytes: usize) -> usize {
        let block_num_by_rows = if total_rows >= self.min_rows_per_block.saturating_mul(2) {
            (total_rows / self.max_rows_per_block).max(2)
        } else {
            1
        };

        let bytes_per_block = self.max_bytes_per_block / MAX_BYTES_PER_BLOCK_FACTOR;
        let block_num_by_bytes = if total_bytes >= self.min_bytes_per_block.saturating_mul(2) {
            (total_bytes / bytes_per_block).max(2)
        } else {
            1
        };

        block_num_by_rows.max(block_num_by_bytes).min(total_rows)
    }

    /// Thresholds the ordered compact builder cuts recluster output with.
    ///
    /// `rows_per_block` and `bytes_per_block` are the task-scaled targets from
    /// [`Self::calc_rows_for_recluster`]; the builder cuts a block once it reaches 80% of
    /// a target. The targets never go below the table's own, so whichever dimension
    /// triggers the cut also satisfies the table's [`Self::check_large_enough`]. A task may
    /// grow blocks past the table thresholds to approach the compressed-size target, but
    /// never shrink them: smaller output is "not full" everywhere else, and a constant-key
    /// block among it would never become terminal and be reclustered again and again.
    #[inline]
    pub fn recluster_output_thresholds(
        &self,
        rows_per_block: usize,
        bytes_per_block: usize,
    ) -> BlockThresholds {
        let table_bytes_per_block = self
            .max_bytes_per_block
            .div_ceil(MAX_BYTES_PER_BLOCK_FACTOR);
        self.set_rows_per_block(rows_per_block.max(self.max_rows_per_block))
            .set_bytes_per_block(bytes_per_block.max(table_bytes_per_block))
    }

    /// `(bytes, most rows)` that the blocks recluster writes for a vector cluster key
    /// target, for the `vector_block_size` table option (`None` when unset). `None`
    /// for 0: block thresholds apply.
    #[inline]
    pub fn vector_block_targets(block_size: Option<usize>) -> Option<(usize, usize)> {
        match block_size {
            Some(0) => None,
            Some(size) => Some((size, DEFAULT_BLOCK_ROW_COUNT)),
            None => Some((DEFAULT_VECTOR_BLOCK_SIZE, MAX_DEFAULT_VECTOR_BLOCK_ROWS)),
        }
    }

    /// Fewest rows of a default-size block of a table with only a `dimension`-dim
    /// `f32` vector: 80% of the targeted rows.
    #[inline]
    pub fn default_vector_min_rows(dimension: usize) -> usize {
        let rows = DEFAULT_VECTOR_BLOCK_SIZE / dimension.max(1).saturating_mul(VECTOR_VALUE_BYTES);
        Self::min_block_threshold(rows.clamp(1, MAX_DEFAULT_VECTOR_BLOCK_ROWS))
    }

    /// Raises the `(rows, bytes)` per block `targets` to blocks of about the bytes of
    /// `vector_targets` (see [`Self::vector_block_targets`]), with at most its rows:
    /// wide rows give fewer rows a block. Never below `targets`; bytes scale too.
    #[inline]
    pub fn raise_recluster_targets(
        total_rows: usize,
        total_bytes: usize,
        targets: (usize, usize),
        vector_targets: Option<(usize, usize)>,
    ) -> (usize, usize) {
        let Some((block_bytes, max_rows)) = vector_targets else {
            return targets;
        };
        let block_bytes = block_bytes.max(1);
        // The nearest number of blocks, so blocks average `block_bytes`.
        let block_nums = (total_bytes.saturating_add(block_bytes / 2) / block_bytes)
            .max(total_rows.div_ceil(max_rows.max(1)))
            .max(1);
        let rows = total_rows.div_ceil(block_nums);
        if rows <= targets.0 {
            return targets;
        }
        (rows, total_bytes.div_ceil(block_nums))
    }

    /// Calculates the optimal rows and bytes per block based on total data size and row count.
    ///
    /// # Parameters
    /// - `total_bytes`: The total size of the data in bytes.
    /// - `total_rows`: The total number of rows in the data.
    /// - `total_compressed`: The total compressed size of the data in bytes.
    ///
    /// # Returns
    /// - `(rows_per_block, bytes_per_block)`: rows are used as the sort block size,
    ///   and bytes are used by ordered compact to keep post-sort blocks near the
    ///   recluster target.
    #[inline]
    pub fn calc_rows_for_recluster(
        &self,
        total_rows: usize,
        total_bytes: usize,
        total_compressed: usize,
    ) -> (usize, usize) {
        debug_assert!(total_rows > 0 && total_bytes > 0 && total_compressed > 0);

        let default_bytes_per_block = self
            .max_bytes_per_block
            .div_ceil(MAX_BYTES_PER_BLOCK_FACTOR);
        // Check if the data is compact enough to skip further calculations.
        if self.check_for_compact(total_rows, total_bytes)
            && total_compressed < self.min_compressed_per_block.saturating_mul(2)
        {
            return (total_rows, default_bytes_per_block);
        }

        let block_num_by_rows = std::cmp::max(total_rows / self.min_rows_per_block, 1);
        let block_num_by_compressed = total_compressed.div_ceil(self.max_compressed_per_block);

        let max_bytes_per_block = default_bytes_per_block
            .saturating_add(default_bytes_per_block.min(DEFAULT_BLOCK_BUFFER_SIZE));
        let min_block_num_by_bytes = total_bytes.div_ceil(max_bytes_per_block);

        // When rows require the most blocks, preserve the row-based sizing decision.
        let block_nums = if block_num_by_rows >= block_num_by_compressed
            && block_num_by_rows >= min_block_num_by_bytes
        {
            block_num_by_rows
        } else {
            // Otherwise, choose the block count closest to the compressed-size target while
            // keeping the uncompressed block size within the configured range.
            let max_block_num_by_bytes =
                (total_bytes / self.min_bytes_per_block).max(min_block_num_by_bytes);
            block_num_by_compressed.clamp(min_block_num_by_bytes, max_block_num_by_bytes)
        };
        let block_nums = block_nums.max(1);

        (
            total_rows.div_ceil(block_nums),
            total_bytes.div_ceil(block_nums),
        )
    }
}
