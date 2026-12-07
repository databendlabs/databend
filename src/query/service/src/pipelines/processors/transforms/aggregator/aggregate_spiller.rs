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
/// Upper bound on buffered bytes before flushing an open bucket writer after a spill call.
const MAX_FLUSH_WRITER_MIN_BYTES: usize = 32 * BYTES_PER_MIB;
/// Minimum buffered bytes for pressure-induced `flush_all_writers` when `flush_writer_min_bytes`
/// is larger, bounding retained writer memory while avoiding tiny S3 row groups.
const PRESSURE_FLUSH_MIN_BYTES: usize = BYTES_PER_MIB;
/// Upper bound on uncompressed bytes per Parquet row group when streaming batches into a spill file.
const MAX_ROW_GROUP_BYTES: usize = 64 * BYTES_PER_MIB;
/// Maximum pending small blocks buffered per bucket before opening a file writer, bounding
/// per-DataBlock struct and column allocation overhead for tiny blocks.
const MAX_PENDING_BLOCKS_PER_BUCKET: usize = 512;
/// Rotate a bucket's Parquet file well before Parquet's `i16` row-group ordinal limit (32,768).
const MAX_ROW_GROUPS_PER_FILE: usize = 4096;
/// Conservative lower bound on `ArrowWriter`'s internal auto-flush row count per row group.
const ARROW_WRITER_MIN_AUTO_FLUSH_ROWS: usize = 1024 * 1024;

struct PayloadWriter {
    path: String,
    writer: SpillsDataWriter,
    buffered_bytes: usize,
    buffered_rows: usize,
    row_groups_estimate: usize,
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
            buffered_rows: 0,
            row_groups_estimate: 0,
            target_row_group_bytes,
        })
    }

    fn write_batch(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        let bytes = block.memory_size();
        let rows = block.num_rows();
        self.writer.write(block)?;
        self.buffered_bytes += bytes;
        self.buffered_rows += rows;
        if self.buffered_rows >= ARROW_WRITER_MIN_AUTO_FLUSH_ROWS {
            self.row_groups_estimate += self.buffered_rows / ARROW_WRITER_MIN_AUTO_FLUSH_ROWS;
            self.buffered_rows %= ARROW_WRITER_MIN_AUTO_FLUSH_ROWS;
        }
        if self.buffered_bytes >= self.target_row_group_bytes {
            self.flush_row_group()?;
        }
        Ok(())
    }

    fn flush_row_group(&mut self) -> Result<()> {
        if self.buffered_bytes == 0 {
            return Ok(());
        }
        self.writer.flush()?;
        self.buffered_bytes = 0;
        self.buffered_rows = 0;
        self.row_groups_estimate += 1;
        Ok(())
    }

    fn close(self) -> Result<(String, usize, Vec<RowGroupMetaData>)> {
        let (bytes_written, row_groups) = self.writer.close()?;
        Ok((self.path, bytes_written, row_groups))
    }
}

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

struct AggregatePayloadWriters {
    spill_prefix: String,
    partition_count: usize,
    writer_pool_bytes: usize,
    target_row_group_bytes: usize,
    max_row_groups_per_file: usize,
    writers: Vec<Option<PayloadWriter>>,
    /// Payloads from files rotated out before `finalize` (e.g. when approaching Parquet's
    /// per-file row-group limit).
    completed_payloads: Vec<SpilledPayload>,
    write_stats: WriteStats,
    ctx: Arc<QueryContext>,
}

impl AggregatePayloadWriters {
    pub fn create(
        prefix: &str,
        partition_count: usize,
        writer_pool_bytes: usize,
        target_row_group_bytes: usize,
        ctx: Arc<QueryContext>,
    ) -> Self {
        AggregatePayloadWriters {
            spill_prefix: prefix.to_string(),
            partition_count,
            writer_pool_bytes,
            target_row_group_bytes,
            max_row_groups_per_file: MAX_ROW_GROUPS_PER_FILE,
            writers: Self::empty_writers(partition_count),
            completed_payloads: Vec::new(),
            write_stats: WriteStats::default(),
            ctx,
        }
    }

    fn empty_writers(partition_count: usize) -> Vec<Option<PayloadWriter>> {
        std::iter::repeat_with(|| None)
            .take(partition_count)
            .collect::<Vec<_>>()
    }

    fn has_writer(&self, bucket: usize) -> bool {
        self.writers[bucket].is_some()
    }

    fn has_spilled(&self) -> bool {
        self.writers.iter().any(Option::is_some) || !self.completed_payloads.is_empty()
    }

    fn ensure_writer(&mut self, bucket: usize) -> Result<&mut PayloadWriter> {
        if self.writers[bucket].is_none() {
            self.writers[bucket] = Some(PayloadWriter::try_create(
                &self.spill_prefix,
                self.writer_pool_bytes,
                self.target_row_group_bytes,
            )?);
        }

        Ok(self.writers[bucket].as_mut().unwrap())
    }

    fn close_writer(
        &mut self,
        partition_id: usize,
        writer: PayloadWriter,
        spilled_payloads: &mut Vec<SpilledPayload>,
    ) -> Result<()> {
        let (path, written_size, row_groups) = writer.close()?;

        if written_size != 0 {
            info!(
                "Write aggregate spill finished: (bucket: {}, location: {}, bytes: {}, rows: {}, batch_count: {})",
                partition_id,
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

        if written_size > 0 {
            self.write_stats.add_bytes(written_size);
        }

        for row_group in row_groups {
            self.write_stats.add_rows(row_group.num_rows() as usize);
            spilled_payloads.push(SpilledPayload {
                bucket: partition_id as isize,
                location: path.clone(),
                row_group,
            });
        }
        Ok(())
    }

    fn maybe_rotate_writer(&mut self, bucket: usize) -> Result<()> {
        if self.writers[bucket]
            .as_ref()
            .is_some_and(|w| w.row_groups_estimate >= self.max_row_groups_per_file)
            && let Some(writer) = self.writers[bucket].take()
        {
            let mut rotated = Vec::new();
            self.close_writer(bucket, writer, &mut rotated)?;
            self.completed_payloads.extend(rotated);
        }
        Ok(())
    }

    pub fn write_batch(&mut self, bucket: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        self.ensure_writer(bucket)?.write_batch(block)?;
        self.maybe_rotate_writer(bucket)
    }

    pub fn flush_if_ge(&mut self, bucket: usize, min_bytes: usize) -> Result<()> {
        if let Some(writer) = self.writers[bucket].as_mut()
            && writer.buffered_bytes >= min_bytes
        {
            writer.flush_row_group()?;
            self.maybe_rotate_writer(bucket)?;
        }
        Ok(())
    }

    pub fn finalize(&mut self) -> Result<Vec<SpilledPayload>> {
        let writers = mem::replace(&mut self.writers, Self::empty_writers(self.partition_count));
        let mut spilled_payloads = mem::take(&mut self.completed_payloads);

        if spilled_payloads.is_empty() && writers.iter().all(|writer| writer.is_none()) {
            return Ok(Vec::new());
        }

        for (partition_id, writer) in writers.into_iter().enumerate() {
            let Some(writer) = writer else {
                continue;
            };
            self.close_writer(partition_id, writer, &mut spilled_payloads)?;
        }

        let stats = self.write_stats.take();
        flush_write_profile(&self.ctx, stats);

        Ok(spilled_payloads)
    }
}

#[derive(Default)]
struct PendingBucket {
    blocks: Vec<DataBlock>,
    bytes: usize,
    rows: usize,
}

impl PendingBucket {
    fn push(&mut self, block: DataBlock) {
        self.rows += block.num_rows();
        self.bytes += block.memory_size();
        self.blocks.push(block);
    }

    fn take(&mut self) -> Vec<DataBlock> {
        self.bytes = 0;
        self.rows = 0;
        mem::take(&mut self.blocks)
    }

    fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }
}

pub struct AggregateSpiller {
    read_setting: ReadSettings,
    /// Pending small blocks per bucket before a file writer is opened, avoiding the full-column
    /// scatter copy of `BlockPartitionStream` since callers already route by bucket.
    pending: Vec<PendingBucket>,
    max_block_rows: usize,
    max_block_bytes: usize,
    flush_writer_min_bytes: usize,
    data_schema: DataSchemaRef,
    payload_writers: AggregatePayloadWriters,
}

impl AggregateSpiller {
    /// Take buffered states only if this round has not written any blocks. Once
    /// a writer exists, the tails must stay with the spilled states for merging.
    pub(super) fn take_pending_if_unspilled(&mut self) -> Option<Vec<(usize, Vec<DataBlock>)>> {
        if self.payload_writers.has_spilled() {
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
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_setting = ReadSettings::from_settings(&table_ctx.get_settings())?;
        let spill_prefix = ctx.query_id_spill_prefix();
        let writer_pool_bytes = ctx
            .get_settings()
            .get_spill_writer_memory_pool_size_mb()?
            .saturating_mul(BYTES_PER_MIB);

        let max_block_rows = if max_block_rows == 0 {
            usize::MAX
        } else {
            max_block_rows
        };
        let max_block_bytes = if max_block_bytes == 0 {
            usize::MAX
        } else {
            max_block_bytes
        };
        let target_row_group_bytes = max_block_bytes.clamp(1, MAX_ROW_GROUP_BYTES);
        let flush_writer_min_bytes =
            (target_row_group_bytes / 2).clamp(1, MAX_FLUSH_WRITER_MIN_BYTES);

        let payload_writers = AggregatePayloadWriters::create(
            &spill_prefix,
            partition_count,
            writer_pool_bytes,
            target_row_group_bytes,
            ctx,
        );

        let pending = std::iter::repeat_with(PendingBucket::default)
            .take(partition_count)
            .collect();

        Ok(Self {
            read_setting,
            data_schema,
            pending,
            max_block_rows,
            max_block_bytes,
            flush_writer_min_bytes,
            payload_writers,
        })
    }

    /// Spill one block already belonging to `partition_id` without re-partitioning or copying it.
    pub fn spill(&mut self, partition_id: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        if self.payload_writers.has_writer(partition_id) {
            return self.payload_writers.write_batch(partition_id, block);
        }

        let bucket = &mut self.pending[partition_id];
        bucket.push(block);
        if bucket.bytes >= self.max_block_bytes
            || bucket.rows >= self.max_block_rows
            || bucket.blocks.len() >= MAX_PENDING_BLOCKS_PER_BUCKET
        {
            let blocks = bucket.take();
            for b in blocks {
                self.payload_writers.write_batch(partition_id, b)?;
            }
        }
        Ok(())
    }

    /// Flush an open writer for `partition_id` if it holds enough buffered bytes, releasing
    /// Parquet column buffers between spills.
    pub fn flush_bucket_writer(&mut self, partition_id: usize) -> Result<()> {
        self.payload_writers
            .flush_if_ge(partition_id, self.flush_writer_min_bytes)
    }

    /// Flush open bucket writers holding non-trivial column buffers when memory pressure persists
    /// after emptying the hash table, while avoiding tiny fragmented row groups on S3.
    pub fn flush_all_writers(&mut self) -> Result<()> {
        let min_bytes = self.flush_writer_min_bytes.min(PRESSURE_FLUSH_MIN_BYTES);
        for bucket in 0..self.payload_writers.partition_count {
            self.payload_writers.flush_if_ge(bucket, min_bytes)?;
        }
        Ok(())
    }

    /// The blocks still buffered, grouped by partition.
    fn take_pending(&mut self) -> Vec<(usize, Vec<DataBlock>)> {
        let mut pending_blocks = Vec::new();
        for (id, bucket) in self.pending.iter_mut().enumerate() {
            if !bucket.is_empty() {
                pending_blocks.push((id, bucket.take()));
            }
        }
        pending_blocks
    }

    pub fn spill_finish(&mut self) -> Result<Vec<SpilledPayload>> {
        let pending_blocks = self.take_pending();
        for (bucket, blocks) in pending_blocks {
            for block in blocks {
                self.payload_writers.write_batch(bucket, block)?;
            }
        }

        let payloads = self.payload_writers.finalize()?;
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_pending_tiny_blocks_bounded_and_small_budget_rotates() -> Result<()> {
        use databend_common_expression::types::UInt8Type;

        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;

        // 1. Pending tiny-block cap opens a writer even when payload bytes stay far below max_block_bytes.
        let mut spiller = AggregateSpiller::try_create(
            ctx.clone(),
            4,
            Arc::new(DataSchema::empty()),
            0,
            25 * 1024 * 1024,
        )?;
        let tiny = DataBlock::new_from_columns(vec![UInt8Type::from_data(vec![1u8])]);
        for _ in 0..super::MAX_PENDING_BLOCKS_PER_BUCKET {
            spiller.spill(0, tiny.clone())?;
        }
        assert!(spiller.pending[0].is_empty());
        assert!(spiller.take_pending_if_unspilled().is_none());
        let payloads = spiller.spill_finish()?;
        let total_rows: i64 = payloads.iter().map(|p| p.row_group.num_rows()).sum();
        assert_eq!(total_rows as usize, super::MAX_PENDING_BLOCKS_PER_BUCKET);

        // 2. Small max_block_bytes clamps row-group / flush thresholds, and repeated flushes rotate
        //    files before reaching Parquet's per-file row-group ordinal limit.
        let mut small =
            AggregateSpiller::try_create(ctx, 4, Arc::new(DataSchema::empty()), 0, 1024)?;
        assert_eq!(small.payload_writers.target_row_group_bytes, 1024);
        assert_eq!(small.flush_writer_min_bytes, 512);
        small.payload_writers.max_row_groups_per_file = 3;

        let chunk = DataBlock::new_from_columns(vec![UInt8Type::from_data(vec![7u8; 600])]);
        for _ in 0..10 {
            small.spill(1, chunk.clone())?;
            small.flush_all_writers()?;
        }
        assert!(small.take_pending_if_unspilled().is_none());
        let payloads = small.spill_finish()?;
        let locations: HashSet<_> = payloads.iter().map(|p| p.location.as_str()).collect();
        assert!(
            locations.len() >= 2,
            "repeated flushes must rotate to a new spill file"
        );
        let total_rows: i64 = payloads.iter().map(|p| p.row_group.num_rows()).sum();
        assert_eq!(total_rows as usize, 10 * 600);
        Ok(())
    }
}
