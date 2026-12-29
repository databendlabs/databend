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

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockPartitionStream;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use log::debug;
use log::info;

use crate::pipelines::processors::transforms::aggregator::SerializedPayload;
use crate::pipelines::processors::transforms::aggregator::SpilledPayload;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::SpillTarget;
use crate::spillers::SpillsBufferPool;

#[derive(Default)]
struct WriteStats {
    rows: usize,
    bytes: usize,
}

impl WriteStats {
    fn add_rows(&mut self, rows: usize) {
        self.rows += rows;
    }

    fn add_bytes(&mut self, bytes: usize) {
        self.bytes += bytes;
    }

    fn take(&mut self) -> Self {
        mem::take(self)
    }
}

/// Writes each block to a file of its own.
struct AggregatePayloadWriters {
    spill_prefix: String,
    spilled_payloads: Vec<SpilledPayload>,
    write_stats: WriteStats,
    ctx: Arc<QueryContext>,
}

impl AggregatePayloadWriters {
    pub fn create(prefix: &str, ctx: Arc<QueryContext>) -> Self {
        AggregatePayloadWriters {
            spill_prefix: prefix.to_string(),
            spilled_payloads: vec![],
            write_stats: WriteStats::default(),
            ctx,
        }
    }

    pub fn write_ready_blocks(&mut self, ready_blocks: Vec<(usize, DataBlock)>) -> Result<()> {
        for (bucket, block) in ready_blocks {
            if !block.is_empty() {
                self.write_block(bucket, block)?;
            }
        }
        Ok(())
    }

    fn write_block(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        let data_operator = DataOperator::instance();
        let path = format!("{}/{}", self.spill_prefix, GlobalUniq::unique());
        let mut writer = SpillsBufferPool::instance().writer(
            data_operator.spill_operator(),
            path,
            SpillTarget::from_storage_params(data_operator.spill_params()),
        );
        writer.write(block)?;
        let (written_size, row_groups) = writer.close()?;
        if let Some(row_group) = row_groups.first() {
            row_group.file.register(&self.ctx);
        }

        self.write_stats.add_bytes(written_size);
        for row_group in row_groups {
            self.write_stats.add_rows(row_group.num_rows());
            self.spilled_payloads.push(SpilledPayload {
                bucket: bucket as isize,
                row_group,
            });
        }
        Ok(())
    }

    pub fn finalize(&mut self) -> Vec<SpilledPayload> {
        let spilled_payloads = mem::take(&mut self.spilled_payloads);
        let stats = self.write_stats.take();
        if !spilled_payloads.is_empty() {
            info!(
                "Write aggregate spill finished: (bytes: {}, rows: {}, batch_count: {})",
                stats.bytes,
                stats.rows,
                spilled_payloads.len()
            );
        }
        flush_write_profile(&self.ctx, stats);
        spilled_payloads
    }
}

pub struct AggregateSpiller {
    read_setting: ReadSettings,
    /// Buffers the spilled blocks of each partition up to the size of the blocks written.
    partition_stream: BlockPartitionStream,
    data_schema: DataSchemaRef,
    payload_writers: AggregatePayloadWriters,
}

impl AggregateSpiller {
    /// Take buffered states only if this round has not written any blocks. Once
    /// a writer exists, the tails must stay with the spilled states for merging.
    pub(super) fn take_pending_if_unspilled(&mut self) -> Option<Vec<(usize, DataBlock)>> {
        if !self.payload_writers.spilled_payloads.is_empty() {
            return None;
        }
        Some(self.take_pending())
    }

    /// A spiller writing blocks of up to `max_block_rows` rows (0: no limit) and
    /// `max_block_bytes` bytes, per partition of `partition_count`.
    pub fn try_create(
        ctx: Arc<QueryContext>,
        partition_count: usize,
        data_schema: DataSchemaRef,
        max_block_rows: usize,
        max_block_bytes: usize,
    ) -> Result<Self> {
        let partition_stream =
            BlockPartitionStream::create(max_block_rows, max_block_bytes, partition_count);
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_setting = ReadSettings::from_settings(&table_ctx.get_settings())?;
        let spill_prefix = ctx.query_id_spill_prefix();
        let payload_writers = AggregatePayloadWriters::create(&spill_prefix, ctx);

        Ok(Self {
            read_setting,
            data_schema,
            partition_stream,
            payload_writers,
        })
    }

    pub fn spill(&mut self, partition_id: usize, block: DataBlock) -> Result<()> {
        let indices = vec![partition_id as u64; block.num_rows()];
        let ready_blocks = self.partition_stream.partition(indices, block, true)?;
        self.payload_writers.write_ready_blocks(ready_blocks)?;
        Ok(())
    }

    /// The blocks still buffered, by partition.
    fn take_pending(&mut self) -> Vec<(usize, DataBlock)> {
        let ids = self.partition_stream.partition_ids();
        let mut pending_blocks = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(block) = self.partition_stream.finalize_partition(id) {
                pending_blocks.push((id, block));
            }
        }
        pending_blocks
    }

    pub fn spill_finish(&mut self) -> Result<Vec<SpilledPayload>> {
        let pending_blocks = self.take_pending();
        self.payload_writers.write_ready_blocks(pending_blocks)?;

        let payloads = self.payload_writers.finalize();
        debug!(
            "[AggregateSpiller] spill finish with {} payloads",
            payloads.len()
        );
        Ok(payloads)
    }

    pub fn restore(&self, payload: SpilledPayload) -> Result<SerializedPayload> {
        restore_payload(self.read_setting, payload, &self.data_schema)
    }
}

fn restore_payload(
    read_setting: ReadSettings,
    payload: SpilledPayload,
    data_schema: &DataSchemaRef,
) -> Result<SerializedPayload> {
    let SpilledPayload { bucket, row_group } = payload;

    let data_operator = DataOperator::instance();
    let target = SpillTarget::from_storage_params(data_operator.spill_params());
    let operator = data_operator.spill_operator();
    let buffer_pool = SpillsBufferPool::instance();

    let mut reader = buffer_pool.reader(
        operator,
        data_schema.clone(),
        vec![row_group.clone()],
        target,
        read_setting,
    )?;

    let instant = Instant::now();
    let data_block = reader.read()?;
    let elapsed = instant.elapsed();

    let read_size = reader.read_bytes();

    info!(
        "Read aggregate spill finished: (bucket: {}, location: {}, bytes: {}, rows: {}, elapsed: {:?})",
        bucket,
        row_group.file.path(),
        read_size,
        row_group.num_rows(),
        elapsed
    );

    if let Some(block) = data_block {
        Ok(SerializedPayload {
            bucket,
            data_block: block,
        })
    } else {
        Err(ErrorCode::Internal("read empty block from final aggregate"))
    }
}

fn flush_write_profile(ctx: &Arc<QueryContext>, stats: WriteStats) {
    if stats.rows > 0 || stats.bytes > 0 {
        let progress_val = ProgressValues {
            rows: stats.rows,
            bytes: stats.bytes,
        };
        ctx.get_aggregate_spill_progress().incr(&progress_val);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use crate::pipelines::processors::transforms::aggregator::AggregateSpiller;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_aggregate_payload_writers_local_stream() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;

        let partition_count = 4;
        let mut spiller = AggregateSpiller::try_create(
            ctx.clone(),
            partition_count,
            Arc::new(DataSchema::empty()),
            1024,
            1024 * 1024,
        )?;

        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1i32, 2, 3])]);

        spiller.spill(0, block.clone())?;
        spiller.spill(2, block)?;

        let payloads = spiller.spill_finish()?;

        assert_eq!(payloads.len(), 2);

        let spilled_files = ctx.get_spilled_files();
        assert_eq!(spilled_files.len(), 2);

        let buckets: HashSet<_> = payloads.iter().map(|p| p.bucket).collect();
        assert!(buckets.contains(&0));
        assert!(buckets.contains(&2));

        Ok(())
    }
}
