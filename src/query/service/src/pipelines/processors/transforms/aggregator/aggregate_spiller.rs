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

use std::mem;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockConcatStream;
use databend_common_expression::DataBlock;
use databend_common_spill::Spiller;
use log::info;

use crate::pipelines::processors::transforms::aggregator::SerializedPayload;
use crate::pipelines::processors::transforms::aggregator::SpilledPayload;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSpillProgress;

pub struct AggregateSpiller {
    spiller: Spiller,
    /// The states of each bucket that are not written yet.
    buffers: Vec<BlockConcatStream>,
    spilled: Vec<SpilledPayload>,
}

impl AggregateSpiller {
    /// A spiller writing blocks of up to `max_block_rows` rows (0: no limit) and
    /// `max_block_bytes` bytes, per bucket of `buckets`.
    pub fn create(
        ctx: Arc<QueryContext>,
        buckets: usize,
        max_block_rows: usize,
        max_block_bytes: usize,
    ) -> Self {
        let progress = ctx.get_aggregate_spill_progress();
        AggregateSpiller {
            spiller: Spiller::create(ctx).with_progress(progress),
            buffers: (0..buckets)
                .map(|_| BlockConcatStream::create(max_block_rows, max_block_bytes))
                .collect(),
            spilled: vec![],
        }
    }

    pub fn spill(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        match self.buffers[bucket].push(block) {
            Some(block) => self.write(bucket, block),
            None => Ok(()),
        }
    }

    fn write(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        let blocks = self.spiller.write([Ok(block)])?;
        self.spilled
            .extend(blocks.into_iter().map(|block| SpilledPayload {
                bucket: bucket as isize,
                block,
            }));
        Ok(())
    }

    /// Take buffered states only if this round has not written any blocks. Once
    /// a block is written, the tails must stay with the spilled states for merging.
    pub(super) fn take_pending_if_unspilled(&mut self) -> Option<Vec<(usize, DataBlock)>> {
        self.spilled.is_empty().then(|| self.take_pending())
    }

    /// The blocks still buffered, by bucket.
    fn take_pending(&mut self) -> Vec<(usize, DataBlock)> {
        self.buffers
            .iter_mut()
            .enumerate()
            .filter_map(|(bucket, buffer)| Some((bucket, buffer.finish()?)))
            .collect()
    }

    pub fn spill_finish(&mut self) -> Result<Vec<SpilledPayload>> {
        for (bucket, block) in self.take_pending() {
            self.write(bucket, block)?;
        }
        let spilled = mem::take(&mut self.spilled);
        info!(
            "Write aggregate spill finished: (bytes: {}, rows: {}, batch_count: {})",
            spilled.iter().map(|p| p.block.bytes()).sum::<usize>(),
            spilled.iter().map(|p| p.block.num_rows()).sum::<usize>(),
            spilled.len()
        );
        Ok(spilled)
    }

    /// Reads back one or more payloads.
    pub fn restore(
        &self,
        payloads: Vec<SpilledPayload>,
    ) -> Result<impl Iterator<Item = Result<SerializedPayload>> + use<>> {
        let (payloads, blocks): (Vec<_>, Vec<_>) = payloads
            .into_iter()
            .map(|SpilledPayload { bucket, block }| {
                ((bucket, block.bytes(), block.num_rows()), block)
            })
            .unzip();
        let mut reader = self.spiller.read(blocks)?;
        Ok(payloads.into_iter().map(move |(bucket, bytes, rows)| {
            let start = Instant::now();
            let data_block = reader
                .read()?
                .ok_or_else(|| ErrorCode::Internal("read empty block from final aggregate"))?;
            info!(
                "Read aggregate spill finished: (bucket: {}, bytes: {}, rows: {}, elapsed: {:?})",
                bucket,
                bytes,
                rows,
                start.elapsed()
            );
            Ok(SerializedPayload { bucket, data_block })
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use crate::pipelines::processors::transforms::aggregator::AggregateSpiller;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_spill_buckets() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;

        let partition_count = 4;
        let mut spiller = AggregateSpiller::create(ctx.clone(), partition_count, 1024, 1024 * 1024);

        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1i32, 2, 3])]);

        spiller.spill(0, block.clone())?;
        spiller.spill(2, block)?;

        let payloads = spiller.spill_finish()?;

        assert_eq!(payloads.len(), 2);

        let spilled_objects = ctx.get_spilled_objects();
        assert_eq!(spilled_objects.len(), 2);

        let buckets: HashSet<_> = payloads.iter().map(|p| p.bucket).collect();
        assert!(buckets.contains(&0));
        assert!(buckets.contains(&2));

        Ok(())
    }
}
