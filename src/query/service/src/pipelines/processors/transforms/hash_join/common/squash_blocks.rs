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

use std::collections::VecDeque;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;

struct BlockWithInfo {
    avg_bytes: usize,
    block: DataBlock,
}

impl BlockWithInfo {
    pub fn new(block: DataBlock) -> BlockWithInfo {
        let avg_bytes = match block.num_rows() {
            0 => 0,
            _ => block.memory_size().div_ceil(block.num_rows()),
        };
        BlockWithInfo { avg_bytes, block }
    }
}

#[derive(Default)]
pub struct SquashBlocks {
    current_rows: usize,
    current_bytes: usize,
    squash_rows: usize,
    squash_bytes: usize,
    blocks: VecDeque<BlockWithInfo>,
}

impl SquashBlocks {
    pub fn new(squash_rows: usize, squash_bytes: usize) -> SquashBlocks {
        SquashBlocks {
            squash_rows,
            squash_bytes,
            current_rows: 0,
            current_bytes: 0,
            blocks: VecDeque::new(),
        }
    }

    pub fn add_block(&mut self, block: DataBlock) -> Result<Option<DataBlock>> {
        if block.is_empty() {
            return Ok(None);
        }

        let (up_rows_bound, up_bytes_bound) = self.upper_bounds();

        if block.num_rows() >= self.squash_rows && block.num_rows() < up_rows_bound {
            return Ok(Some(block));
        }

        if block.memory_size() >= self.squash_bytes && block.memory_size() < up_bytes_bound {
            return Ok(Some(block));
        }

        self.current_rows += block.num_rows();
        self.current_bytes += block.memory_size();
        self.blocks.push_back(BlockWithInfo::new(block));

        self.take_ready()
    }

    /// Takes the next full block. One large input can fill several.
    pub fn take_ready(&mut self) -> Result<Option<DataBlock>> {
        let (up_rows_bound, up_bytes_bound) = self.upper_bounds();
        if self.blocks.is_empty()
            || (self.current_rows < up_rows_bound && self.current_bytes < up_bytes_bound)
        {
            return Ok(None);
        }
        self.squash_blocks().map(Some)
    }

    fn upper_bounds(&self) -> (usize, usize) {
        (self.squash_rows * 2 / 3 * 2, self.squash_bytes * 2 / 3 * 2)
    }

    pub fn finalize(&mut self) -> Result<Option<DataBlock>> {
        self.current_rows = 0;
        self.current_bytes = 0;

        let mut blocks = Vec::with_capacity(self.blocks.len());
        for block in std::mem::take(&mut self.blocks) {
            blocks.push(block.block);
        }

        match blocks.is_empty() {
            true => Ok(None),
            false => Ok(Some(DataBlock::concat(&blocks)?)),
        }
    }

    fn squash_blocks(&mut self) -> Result<DataBlock> {
        let mut blocks = vec![];

        let mut current_rows = 0;
        let mut current_bytes = 0;

        while current_rows < self.squash_rows && current_bytes < self.squash_bytes {
            let Some(mut block) = self.blocks.pop_front() else {
                return DataBlock::concat(&blocks);
            };

            if block.block.is_empty() {
                continue;
            }

            self.current_rows -= block.block.num_rows();
            self.current_bytes -= block.block.memory_size();

            let mut slice_rows = block.block.num_rows();
            slice_rows = std::cmp::min(slice_rows, self.squash_rows - current_rows);

            let max_bytes_rows = match block.avg_bytes {
                0 => block.block.num_rows(),
                _ => self.squash_bytes.saturating_sub(current_bytes) / block.avg_bytes,
            };

            slice_rows = std::cmp::min(max_bytes_rows, slice_rows);
            if blocks.is_empty() {
                // A single row may exceed the limit.
                slice_rows = slice_rows.max(1);
            }

            if slice_rows != block.block.num_rows() {
                let compact_block = block.block.slice(0..slice_rows).maybe_gc();
                blocks.push(compact_block);

                let remain_block = block
                    .block
                    .slice(slice_rows..block.block.num_rows())
                    .maybe_gc();

                self.current_rows += remain_block.num_rows();
                self.current_bytes += remain_block.memory_size();

                if !remain_block.is_empty() {
                    block.block = remain_block;
                    self.blocks.push_front(block);
                }

                break;
            }

            current_rows += block.block.num_rows();
            current_bytes += block.block.memory_size();
            blocks.push(block.block);
        }

        DataBlock::concat(&blocks)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;

    use super::*;

    fn rows_of(rows: usize, bytes: usize) -> DataBlock {
        DataBlock::new_from_columns(vec![StringType::from_data(vec!["x".repeat(bytes); rows])])
    }

    #[test]
    fn large_blocks_leave_no_backlog() -> Result<()> {
        // Every input fills several output blocks by bytes, but none by rows.
        let mut squash = SquashBlocks::new(1000, 10_000);
        let mut rows = 0;
        for _ in 0..20 {
            let mut ready = squash.add_block(rows_of(900, 100))?;
            while let Some(block) = ready {
                assert!(!block.is_empty());
                rows += block.num_rows();
                ready = squash.take_ready()?;
            }
            assert!(squash.current_bytes < squash.upper_bounds().1);
        }
        rows += squash.finalize()?.map_or(0, |block| block.num_rows());
        assert_eq!(rows, 20 * 900);
        Ok(())
    }

    #[test]
    fn rows_above_the_limit_are_split() -> Result<()> {
        let mut squash = SquashBlocks::new(1000, 100);
        let mut ready = squash.add_block(rows_of(3, 5000))?;
        let mut blocks = vec![];
        while let Some(block) = ready {
            blocks.push(block.num_rows());
            ready = squash.take_ready()?;
        }
        assert_eq!(blocks, [1, 1, 1]);
        assert!(squash.finalize()?.is_none());
        Ok(())
    }

    #[test]
    fn finalize_forgets_the_taken_rows() -> Result<()> {
        let mut squash = SquashBlocks::new(1000, 1_000_000);
        assert!(squash.add_block(rows_of(900, 1))?.is_none());
        assert_eq!(squash.finalize()?.unwrap().num_rows(), 900);
        // Counting the first 900 rows again would emit this small block at once.
        assert!(squash.add_block(rows_of(900, 1))?.is_none());
        Ok(())
    }
}
