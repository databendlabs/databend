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

use bytesize::ByteSize;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;

use super::core::Rows;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SortSpillParams {
    /// The number of rows of each spilled block.
    pub batch_rows: usize,
    /// The number of spilled blocks in each merge of the spill processor.
    pub num_merge: usize,

    pub prefetch: bool,
    pub stream_regroup: bool,
}

impl SortSpillParams {
    pub fn max_rows(&self) -> usize {
        self.batch_rows * self.num_merge
    }

    pub fn determine(
        bytes: ByteSize,
        rows: usize,
        spill_unit_size: ByteSize,
        prefetch: bool,
        stream_regroup: bool,
    ) -> Self {
        // Size spill files by bytes, independently of pipeline blocks. A row cap
        // would turn narrow rows into many small files even with a large spill budget.
        let block = bytes.0.div_ceil(spill_unit_size.0).max(1) as usize;
        let batch_rows = (rows / block).max(1);

        /// The memory will be doubled during merging.
        const MERGE_RATIO: usize = 2;
        /// Floor the merge fan-in used for key-range bound sampling so a sibling
        /// thread that happens to hold a small buffer when the shared node limit
        /// fires does not partition its stream into tiny 2-way slices. Actual
        /// restore fan-in is still bounded by live memory in `prepare_merge`.
        const MIN_DETERMINED_NUM_MERGE: usize = 16;
        let num_merge = (rows / MERGE_RATIO / batch_rows).max(MIN_DETERMINED_NUM_MERGE);
        log::info!(buffer_bytes:? = bytes, buffer_rows = rows, spill_unit_size:?, batch_rows, batch_num_merge = num_merge; "determine sort spill params");
        SortSpillParams {
            batch_rows,
            num_merge,
            prefetch,
            stream_regroup,
        }
    }
}

pub trait MergeSort<R: Rows> {
    const NAME: &'static str;

    /// Add a block to the merge sort processor.
    /// `block` is the input data block.
    /// `init_rows` is the initial sorting rows of this `block`.
    fn add_block(&mut self, block: DataBlock, init_rows: R) -> Result<()>;

    /// Return buffered data size.
    fn num_bytes(&self) -> ByteSize;

    /// Return buffered rows.
    fn num_rows(&self) -> usize;

    /// Prepare the blocks to spill.
    fn prepare_spill(&mut self, spill_batch_rows: usize) -> Result<Vec<DataBlock>>;

    /// Finish the merge sorter and output the remain data.
    ///
    /// If `all_in_one_block`, the return value is a single block.
    fn on_finish(&mut self, all_in_one_block: bool) -> Result<Vec<DataBlock>>;
}
