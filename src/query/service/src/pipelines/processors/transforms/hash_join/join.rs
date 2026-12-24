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

use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::check_interrupt;

use super::performance::BatchRowLimit;

pub trait JoinStream: Send + Sync {
    /// Returns the next output block, or `None` at the end. An empty block carries no output, it
    /// only returns control to the processor.
    fn next(&mut self) -> Result<Option<DataBlock>>;
}

pub trait Join: Send + Sync + 'static {
    /// Push one block into the build side. `None` signals the end of input.
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()>;

    /// Finalize build phase in chunks; each call processes the next pending build batch and
    /// returns its progress. Once all batches are consumed it returns `None` to signal completion.
    fn final_build(&mut self) -> Result<Option<ProgressValues>>;

    /// Whether probing can be skipped when the entire distributed build side is empty.
    fn can_skip_probe(&self) -> bool {
        false
    }

    /// Probe with a single block and return a streaming iterator over results.
    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>>;

    /// Final steps after probing all blocks; used when more output is pending.
    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        Ok(None)
    }
}

pub struct EmptyJoinStream;

impl JoinStream for EmptyJoinStream {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        Ok(None)
    }
}

pub struct SlicedBlockJoinStream {
    block: Option<DataBlock>,
    offset: usize,
    batch_limit: BatchRowLimit,
}

impl SlicedBlockJoinStream {
    pub fn create(block: DataBlock, batch_limit: BatchRowLimit) -> Box<dyn JoinStream> {
        Box::new(Self {
            block: Some(block),
            offset: 0,
            batch_limit,
        })
    }
}

impl JoinStream for SlicedBlockJoinStream {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        let Some(block) = self.block.as_ref() else {
            return Ok(None);
        };
        check_interrupt()?;
        let step = self.batch_limit.max_rows();
        if self.offset == 0 && block.num_rows() <= step {
            let out = self.block.take().unwrap();
            return Ok((!out.is_empty()).then_some(out));
        }
        if self.offset >= block.num_rows() {
            self.block = None;
            return Ok(None);
        }
        let end = (self.offset + step).min(block.num_rows());
        let out = DataBlock::take_with_optimize_size(block, &(self.offset as u32..end as u32))?;
        self.offset = end;
        if self.offset >= block.num_rows() {
            self.block = None;
        }
        self.batch_limit.observe(&out);
        Ok(Some(out))
    }
}

pub struct SelectedProbeEmitter {
    block: Option<DataBlock>,
    selected: Vec<u32>,
    offset: usize,
    batch_limit: BatchRowLimit,
}

impl SelectedProbeEmitter {
    pub fn new(batch_limit: BatchRowLimit) -> Self {
        Self {
            block: None,
            selected: Vec::new(),
            offset: 0,
            batch_limit,
        }
    }

    pub fn init(&mut self, block: DataBlock, flags: Vec<bool>) {
        self.selected = flags
            .into_iter()
            .enumerate()
            .filter_map(|(i, keep)| keep.then_some(i as u32))
            .collect();
        self.offset = 0;
        self.block = (!self.selected.is_empty()).then_some(block);
    }

    pub fn next_batch(&mut self) -> Result<Option<DataBlock>> {
        let Some(block) = self.block.as_ref() else {
            return Ok(None);
        };
        check_interrupt()?;
        let step = self.batch_limit.max_rows();
        if self.offset == 0
            && self.selected.len() == block.num_rows()
            && self.selected.len() <= step
        {
            return Ok(self.block.take());
        }
        let end = (self.offset + step).min(self.selected.len());
        let out = DataBlock::take_with_optimize_size(block, &self.selected[self.offset..end])?;
        self.offset = end;
        if self.offset >= self.selected.len() {
            self.block = None;
        }
        self.batch_limit.observe(&out);
        Ok(Some(out))
    }
}

pub struct FinishedJoin;

impl FinishedJoin {
    pub fn create() -> Box<dyn Join> {
        Box::new(FinishedJoin)
    }
}

impl Join for FinishedJoin {
    fn add_block(&mut self, _: Option<DataBlock>) -> Result<()> {
        Err(ErrorCode::Internal("Join is finished"))
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        Err(ErrorCode::Internal("Join is finished"))
    }

    fn probe_block(&mut self, _: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        Err(ErrorCode::Internal("Join is finished"))
    }
}
