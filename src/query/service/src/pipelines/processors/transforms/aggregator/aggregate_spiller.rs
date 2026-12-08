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

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline_transforms::traits::Location;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use log::debug;
use log::info;
use parquet::file::metadata::RowGroupMetaData;

use crate::pipelines::processors::transforms::aggregator::SpilledPayload;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::Layout;
use crate::spillers::SpillAdapter;
use crate::spillers::SpillTarget;
use crate::spillers::SpillsBufferPool;
use crate::spillers::SpillsDataReader;
use crate::spillers::SpillsDataWriter;

const BYTES_PER_MIB: usize = 1024 * 1024;
/// Maximum pending small blocks buffered per bucket before opening a file writer, bounding
/// per-DataBlock struct and column allocation overhead for tiny blocks.
const MAX_PENDING_BLOCKS_PER_BUCKET: usize = 512;
/// Rotate a bucket's Parquet file well before Parquet's `i16` row-group ordinal limit (32,768).
const MAX_ROW_GROUPS_PER_FILE: usize = 4096;

struct PayloadWriter {
    path: String,
    writer: SpillsDataWriter,
    buffered_bytes: usize,
    row_groups: usize,
    target_row_group_bytes: usize,
}

impl PayloadWriter {
    fn try_create(
        prefix: &str,
        writer_pool_bytes: usize,
        target_row_group_bytes: usize,
    ) -> Result<Self> {
        let data_operator = DataOperator::instance();
        let target = SpillTarget::from_storage_params(data_operator.spill_params());
        let operator = data_operator.spill_operator();
        let buffer_pool = SpillsBufferPool::instance();
        let file_path = format!("{}/{}", prefix, GlobalUniq::unique());
        let spills_data_writer =
            buffer_pool.writer(operator, file_path.clone(), writer_pool_bytes, target)?;

        Ok(PayloadWriter {
            path: file_path,
            writer: spills_data_writer,
            buffered_bytes: 0,
            row_groups: 0,
            target_row_group_bytes,
        })
    }

    fn write_batch(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        let bytes = block.memory_size();
        self.writer.write(block)?;
        self.buffered_bytes += bytes;
        if self.buffered_bytes >= self.target_row_group_bytes {
            self.flush_row_group()?;
        }
        Ok(())
    }

    fn flush_row_group(&mut self) -> Result<()> {
        if self.buffered_bytes == 0 {
            return Ok(());
        }
        self.row_groups = self.writer.flush_row_groups()?;
        self.buffered_bytes = 0;
        Ok(())
    }
}

#[derive(Default)]
struct SpillBucket {
    /// Small blocks buffered before a file writer is opened, avoiding the full-column scatter
    /// copy of `BlockPartitionStream` since callers already route by bucket.
    pending: Vec<DataBlock>,
    pending_bytes: usize,
    writer: Option<PayloadWriter>,
}

pub struct AggregateSpiller {
    ctx: Arc<QueryContext>,
    spill_prefix: String,
    writer_pool_bytes: usize,
    read_setting: ReadSettings,
    data_schema: DataSchemaRef,
    max_block_bytes: usize,
    buckets: Vec<SpillBucket>,
    /// Payloads from files closed during rotation or `spill_finish`.
    completed_payloads: Vec<SpilledPayload>,
    spilled_rows: usize,
    spilled_bytes: usize,
}

impl AggregateSpiller {
    /// A spiller writing blocks of up to `max_block_bytes` bytes per partition of `partition_count`.
    pub fn try_create(
        ctx: Arc<QueryContext>,
        partition_count: usize,
        data_schema: DataSchemaRef,
        max_block_bytes: usize,
    ) -> Result<Self> {
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_setting = ReadSettings::from_settings(&table_ctx.get_settings())?;
        let spill_prefix = ctx.query_id_spill_prefix();
        let writer_pool_bytes = ctx
            .get_settings()
            .get_spill_writer_memory_pool_size_mb()?
            .saturating_mul(BYTES_PER_MIB);

        Ok(Self {
            ctx,
            spill_prefix,
            writer_pool_bytes,
            read_setting,
            data_schema,
            max_block_bytes: max_block_bytes.max(1),
            buckets: std::iter::repeat_with(SpillBucket::default)
                .take(partition_count)
                .collect(),
            completed_payloads: Vec::new(),
            spilled_rows: 0,
            spilled_bytes: 0,
        })
    }

    /// Take buffered states only if this round has not opened or rotated any spill file. Once a
    /// file exists, the tails must stay with the spilled states for merging.
    pub(super) fn take_pending_if_unspilled(&mut self) -> Option<Vec<Vec<DataBlock>>> {
        if !self.completed_payloads.is_empty()
            || self.buckets.iter().any(|bucket| bucket.writer.is_some())
        {
            return None;
        }
        let mut pending = Vec::new();
        for bucket in &mut self.buckets {
            if !bucket.pending.is_empty() {
                bucket.pending_bytes = 0;
                pending.push(mem::take(&mut bucket.pending));
            }
        }
        Some(pending)
    }

    /// Spill one block already belonging to `bucket` without re-partitioning or copying it.
    pub fn spill(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        if self.buckets[bucket].writer.is_some() {
            return self.write_to_bucket(bucket, block);
        }

        let entry = &mut self.buckets[bucket];
        entry.pending_bytes += block.memory_size();
        entry.pending.push(block);
        if entry.pending_bytes >= self.max_block_bytes
            || entry.pending.len() >= MAX_PENDING_BLOCKS_PER_BUCKET
        {
            entry.pending_bytes = 0;
            let blocks = mem::take(&mut entry.pending);
            for block in blocks {
                self.write_to_bucket(bucket, block)?;
            }
        }
        Ok(())
    }

    /// Flush an open writer for `bucket` if it holds enough buffered bytes, releasing Parquet
    /// column buffers between spills.
    pub fn flush_bucket_writer(&mut self, bucket: usize) -> Result<()> {
        self.flush_bucket(bucket, (self.max_block_bytes / 2).max(1))
    }

    /// Flush open bucket writers holding non-trivial column buffers when memory pressure persists
    /// after emptying the hash table, while avoiding tiny fragmented row groups on S3.
    pub fn flush_all_writers(&mut self) -> Result<()> {
        let min_bytes = (self.max_block_bytes / 2).clamp(1, BYTES_PER_MIB);
        for bucket in 0..self.buckets.len() {
            self.flush_bucket(bucket, min_bytes)?;
        }
        Ok(())
    }

    pub fn spill_finish(&mut self) -> Result<Vec<SpilledPayload>> {
        for bucket in 0..self.buckets.len() {
            self.buckets[bucket].pending_bytes = 0;
            let blocks = mem::take(&mut self.buckets[bucket].pending);
            for block in blocks {
                self.write_to_bucket(bucket, block)?;
            }
            if let Some(writer) = self.buckets[bucket].writer.take() {
                self.close_writer(bucket, writer)?;
            }
        }

        if self.spilled_rows > 0 || self.spilled_bytes > 0 {
            let progress_val = ProgressValues {
                rows: mem::take(&mut self.spilled_rows),
                bytes: mem::take(&mut self.spilled_bytes),
            };
            self.ctx.get_aggregate_spill_progress().incr(&progress_val);
        }

        let payloads = mem::take(&mut self.completed_payloads);
        debug!(
            "[AggregateSpiller] spill finish with {} payloads",
            payloads.len()
        );
        Ok(payloads)
    }

    /// Create a streaming reader over all `row_groups` of one spilled file so background
    /// prefetching overlaps remote fetches with CPU decoding and hash-table merging.
    pub fn restore_reader(
        &self,
        location: String,
        row_groups: Vec<RowGroupMetaData>,
    ) -> Result<SpillsDataReader> {
        let data_operator = DataOperator::instance();
        let target = SpillTarget::from_storage_params(data_operator.spill_params());
        let operator = data_operator.spill_operator();
        let buffer_pool = SpillsBufferPool::instance();

        buffer_pool.reader(
            operator,
            location,
            self.data_schema.clone(),
            row_groups,
            target,
            self.read_setting,
        )
    }

    fn write_to_bucket(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let writer = match &mut self.buckets[bucket].writer {
            Some(writer) => writer,
            slot => slot.insert(PayloadWriter::try_create(
                &self.spill_prefix,
                self.writer_pool_bytes,
                self.max_block_bytes,
            )?),
        };
        writer.write_batch(block)?;
        if writer.row_groups >= MAX_ROW_GROUPS_PER_FILE
            && let Some(writer) = self.buckets[bucket].writer.take()
        {
            self.close_writer(bucket, writer)?;
        }
        Ok(())
    }

    fn flush_bucket(&mut self, bucket: usize, min_bytes: usize) -> Result<()> {
        if let Some(writer) = self.buckets[bucket].writer.as_mut()
            && writer.buffered_bytes >= min_bytes
        {
            writer.flush_row_group()?;
            if writer.row_groups >= MAX_ROW_GROUPS_PER_FILE
                && let Some(writer) = self.buckets[bucket].writer.take()
            {
                self.close_writer(bucket, writer)?;
            }
        }
        Ok(())
    }

    fn close_writer(&mut self, bucket: usize, writer: PayloadWriter) -> Result<()> {
        let path = writer.path;
        let (written_size, row_groups) = writer.writer.close()?;

        if written_size != 0 {
            info!(
                "Write aggregate spill finished: (bucket: {}, location: {}, bytes: {}, rows: {}, batch_count: {})",
                bucket,
                path,
                written_size,
                row_groups.iter().map(|rg| rg.num_rows()).sum::<i64>(),
                row_groups.len()
            );
        }

        self.ctx.add_spill_file(
            Location::Remote(path.clone()),
            Layout::Aggregate,
            written_size,
        );

        if row_groups.is_empty() {
            return Ok(());
        }

        self.spilled_bytes += written_size;
        for row_group in row_groups {
            self.spilled_rows += row_group.num_rows() as usize;
            self.completed_payloads.push(SpilledPayload {
                bucket: bucket as isize,
                location: path.clone(),
                row_group,
            });
        }
        Ok(())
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
