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

use std::sync::Arc;

use databend_base::uniq_id::GlobalUniq;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;

use crate::pipelines::processors::transforms::DataProcessorStrategy;
use crate::sessions::QueryContext;
use crate::spillers::SpillTarget;
use crate::spillers::SpilledRowGroup;
use crate::spillers::SpillsBufferPool;

const MAX_CONCAT_BYTES: usize = 32 * 1024 * 1024;

fn concat_data_blocks(data_blocks: Vec<DataBlock>, target_size: usize) -> Result<Vec<DataBlock>> {
    let mut num_rows = 0;
    let mut num_bytes = 0;
    let mut result = Vec::new();
    let mut current_blocks = Vec::new();

    for data_block in data_blocks.into_iter() {
        num_rows += data_block.num_rows();
        num_bytes += data_block.memory_size();
        current_blocks.push(data_block);
        if num_rows >= target_size || num_bytes >= MAX_CONCAT_BYTES {
            result.push(DataBlock::concat(&current_blocks)?);
            num_rows = 0;
            num_bytes = 0;
            current_blocks.clear();
        }
    }

    if !current_blocks.is_empty() {
        result.push(DataBlock::concat(&current_blocks)?);
    }

    Ok(result)
}

/// Bytes the blocks take once written: constant columns are expanded to full
/// columns, though memory_size() counts them once.
fn written_size(blocks: &[DataBlock]) -> usize {
    blocks
        .iter()
        .map(|block| block.estimate_block_size(block.num_columns()))
        .sum()
}

/// One sorted run, stored in a file of its own with one row group per page.
struct SpilledRun {
    schema: DataSchemaRef,
    pages: Vec<SpilledRowGroup>,
}

impl SpilledRun {
    /// `None` if the run has no rows.
    fn write(
        ctx: &Arc<QueryContext>,
        prefix: &str,
        run: SortedBlockIterator,
    ) -> Result<Option<Self>> {
        let data_operator = DataOperator::instance();
        let path = format!("{}/{}", prefix, GlobalUniq::unique());
        let mut writer = SpillsBufferPool::instance().writer(
            data_operator.spill_operator(),
            path,
            SpillTarget::from_storage_params(data_operator.spill_params()),
        );
        let mut schema = None;
        for page in run {
            check_interrupt()?;
            let page = page?;
            if page.is_empty() {
                continue;
            }
            if schema.is_none() {
                schema = Some(Arc::new(page.infer_schema()));
            }
            writer.write(page)?;
            writer.flush_row_groups()?;
        }
        let (_, pages) = writer.close()?;
        let Some(schema) = schema else {
            return Ok(None);
        };
        if let Some(page) = pages.first() {
            page.file.register(ctx);
        }
        Ok(Some(SpilledRun { schema, pages }))
    }

    /// The reader fetches the pages in order and holds at most one ahead of the page being merged.
    fn open(self) -> Result<SortedBlockIterator> {
        let data_operator = DataOperator::instance();
        let mut reader = SpillsBufferPool::instance().reader(
            data_operator.spill_operator(),
            self.schema,
            self.pages,
            SpillTarget::from_storage_params(data_operator.spill_params()),
            ReadSettings::default(),
        )?;
        Ok(Box::new(std::iter::from_fn(move || {
            check_interrupt().and_then(|_| reader.read()).transpose()
        })))
    }
}

struct PartitionSlot {
    id: usize,
    spilled_runs: Vec<SpilledRun>,
    buffered_blocks: Vec<DataBlock>,
    buffered_size: usize,
    spilled_size: usize,
}

impl PartitionSlot {
    fn new(id: usize) -> Self {
        Self {
            id,
            spilled_runs: Default::default(),
            buffered_blocks: Default::default(),
            buffered_size: Default::default(),
            spilled_size: Default::default(),
        }
    }

    fn add_block(&mut self, block: DataBlock) {
        self.buffered_size += block.memory_size();
        self.buffered_blocks.push(block);
    }

    fn take_blocks(&mut self, threshold: Option<usize>) -> Option<Vec<DataBlock>> {
        if self.buffered_size >= threshold.unwrap_or_default() {
            self.buffered_size = 0;
            Some(std::mem::take(&mut self.buffered_blocks))
        } else {
            None
        }
    }

    #[fastrace::trace(name = "PartitionSlot::spill_blocks")]
    fn spill_blocks(
        &mut self,
        ctx: &Arc<QueryContext>,
        prefix: &str,
        run: SortedBlockIterator,
    ) -> Result<()> {
        log::debug!(id = self.id; "spill new run");

        self.spilled_runs
            .extend(SpilledRun::write(ctx, prefix, run)?);
        Ok(())
    }
}

pub(super) struct WindowPartitionBuffer {
    ctx: Arc<QueryContext>,
    prefix: String,
    partitions: Vec<PartitionSlot>,
    memory_settings: MemorySettings,
    min_row_group_size: usize,
    sort_block_size: usize,
    can_spill: bool,
    next_to_restore: usize,
}

impl WindowPartitionBuffer {
    pub fn new(
        ctx: Arc<QueryContext>,
        prefix: String,
        num_partitions: usize,
        sort_block_size: usize,
        memory_settings: MemorySettings,
    ) -> Result<Self> {
        let partitions = (0..num_partitions).map(PartitionSlot::new).collect();
        Ok(Self {
            ctx,
            prefix,
            partitions,
            memory_settings,
            min_row_group_size: 10 * 1024 * 1024,
            sort_block_size,
            can_spill: false,
            next_to_restore: 0,
        })
    }

    pub fn num_partitions(&self) -> usize {
        self.partitions.len()
    }

    pub fn check_spill(&mut self) -> bool {
        self.memory_settings.check_spill()
    }

    pub fn need_spill(&mut self) -> bool {
        self.can_spill && self.memory_settings.check_spill()
    }

    pub fn is_empty(&self) -> bool {
        self.next_to_restore >= self.partitions.len()
    }

    pub fn add_data_block(&mut self, index: usize, data_block: DataBlock) {
        if data_block.is_empty() {
            return;
        }
        let partition = &mut self.partitions[index];
        partition.add_block(data_block);
        if !self.can_spill && partition.buffered_size >= self.min_row_group_size {
            self.can_spill = true;
        }
    }

    #[fastrace::trace(name = "WindowPartitionBuffer::spill")]
    pub fn spill(&mut self, strategy: &impl DataProcessorStrategy) -> Result<()> {
        let spill_unit_size = self.memory_settings.spill_unit_size;

        let mut preferred_partition = None;
        for partition in self.partitions[self.next_to_restore..].iter_mut().rev() {
            if partition.buffered_blocks.is_empty() {
                continue;
            }
            let spilled_size = partition.spilled_size;
            if let Some(blocks) = partition.take_blocks(Some(spill_unit_size)) {
                partition.spilled_size += written_size(&blocks);
                let blocks = concat_data_blocks(blocks, self.sort_block_size)?;
                let run = strategy.sort_run(blocks, spilled_size)?;
                partition.spill_blocks(&self.ctx, &self.prefix, run)?;
                return Ok(());
            }

            let partition_size = partition.buffered_size;
            if preferred_partition
                .as_ref()
                .map(|(_, size)| partition_size > *size)
                .unwrap_or(true)
            {
                preferred_partition = Some((partition, partition_size));
            }
        }

        if let Some((partition, size)) = preferred_partition
            && size >= self.min_row_group_size
        {
            let spilled_size = partition.spilled_size;
            let blocks = partition.take_blocks(None).unwrap();
            partition.spilled_size += written_size(&blocks);
            let blocks = concat_data_blocks(blocks, self.sort_block_size)?;
            let run = strategy.sort_run(blocks, spilled_size)?;
            partition.spill_blocks(&self.ctx, &self.prefix, run)?;
        } else {
            self.can_spill = false;
        }
        Ok(())
    }

    pub fn spill_partition_blocks(
        &mut self,
        index: usize,
        blocks: Vec<DataBlock>,
        strategy: &impl DataProcessorStrategy,
    ) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        let p = &mut self.partitions[index];
        let spilled = p.spilled_size;
        p.spilled_size += written_size(&blocks);
        let run = strategy.sort_run(concat_data_blocks(blocks, self.sort_block_size)?, spilled)?;
        p.spill_blocks(&self.ctx, &self.prefix, run)
    }

    pub fn restore_partition(
        &mut self,
        index: usize,
        strategy: &impl DataProcessorStrategy,
    ) -> Result<Option<SortedBlockIterator>> {
        check_interrupt()?;
        self.next_to_restore = self.next_to_restore.max(index + 1);
        let p = &mut self.partitions[index];
        let mut runs = Vec::new();
        for run in std::mem::take(&mut p.spilled_runs) {
            runs.push(run.open()?);
        }
        if let Some(bs) = p.take_blocks(None)
            && !bs.is_empty()
        {
            runs.push(strategy.sort_run(
                concat_data_blocks(bs, self.sort_block_size)?,
                p.spilled_size,
            )?);
        }
        (!runs.is_empty())
            .then(|| strategy.merge_runs(runs))
            .transpose()
    }

    /// Merge the next non-empty partition: its spilled runs are read page by
    /// page, so the partition is never loaded into memory as a whole.
    #[fastrace::trace(name = "WindowPartitionBuffer::restore")]
    pub fn restore(
        &mut self,
        strategy: &impl DataProcessorStrategy,
    ) -> Result<Option<SortedBlockIterator>> {
        while self.next_to_restore < self.partitions.len() {
            let idx = self.next_to_restore;
            self.next_to_restore += 1;
            if let Some(merged) = self.restore_partition(idx, strategy)? {
                return Ok(Some(merged));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::utils::block_debug::pretty_format_blocks;

    use super::*;
    use crate::pipelines::processors::transforms::SortStrategy;
    use crate::sessions::TableContextSettings;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread")]
    async fn spilled_runs_merge_back_page_by_page() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();
        settings.set_setting("max_block_size".to_string(), "100".to_string())?;

        let rows = 20_000u64;
        let input = DataBlock::new_from_columns(vec![
            UInt64Type::from_data((0..rows).map(|i| i * 7919 % rows).collect::<Vec<_>>()),
            StringType::from_data(
                (0..rows)
                    .map(|i| format!("payload-{i}"))
                    .collect::<Vec<_>>(),
            ),
        ]);
        let sort_desc = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        let strategy =
            SortStrategy::try_create(&settings, sort_desc.clone(), Arc::new(input.infer_schema()))?;
        // Every check reports pressure; spill once 64 KiB is buffered.
        let memory = MemorySettings::builder()
            .with_workload_group(false)
            .with_max_memory_usage(0)
            .with_spill_unit_size(64 * 1024)
            .build();
        let mut buffer =
            WindowPartitionBuffer::new(ctx.clone(), ctx.query_id_spill_prefix(), 1, 1024, memory)?;
        buffer.min_row_group_size = 1;

        let blocks = (0..rows as usize)
            .step_by(500)
            .map(|start| input.slice(start..start + 500))
            .collect::<Vec<_>>();
        let (resident, spilled) = blocks.split_at(2);
        for block in spilled {
            buffer.add_data_block(0, block.clone());
            while buffer.need_spill() {
                buffer.spill(&strategy)?;
            }
        }
        // The tail stays in memory and is merged with the spilled runs.
        for block in resident {
            buffer.add_data_block(0, block.clone());
        }

        let runs = &buffer.partitions[0].spilled_runs;
        assert!(runs.len() >= 3, "{}", runs.len());
        assert!(runs.iter().any(|run| run.pages.len() > 1));

        let mut merged = buffer.restore(&strategy)?.unwrap();
        let mut output = Vec::new();
        while let Some(block) = merged.next().transpose()? {
            assert!(block.num_rows() <= 100);
            output.push(block);
        }
        assert!(buffer.restore(&strategy)?.is_none());
        assert_eq!(
            pretty_format_blocks(&[DataBlock::concat(&output)?])?,
            pretty_format_blocks(&[DataBlock::sort(&input, &sort_desc, None)?])?
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_are_split_once_partition_is_large() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();

        // About 200 bytes per row; every 4 MiB spill becomes one run. Blocks
        // are built separately, as slices would report the whole buffer.
        let rows = 40_000u64;
        let make_block = |range: std::ops::Range<u64>| {
            DataBlock::new_from_columns(vec![
                UInt64Type::from_data(range.clone().map(|i| i * 7919 % rows).collect::<Vec<_>>()),
                StringType::from_data(range.map(|i| format!("{i:0>200}")).collect::<Vec<_>>()),
            ])
        };
        let blocks = (0..rows)
            .step_by(500)
            .map(|start| make_block(start..start + 500))
            .collect::<Vec<_>>();
        let input = DataBlock::concat(&blocks)?;
        let sort_desc = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        let strategy =
            SortStrategy::try_create(&settings, sort_desc.clone(), Arc::new(input.infer_schema()))?;
        let spill_unit = 4 * 1024 * 1024;
        let memory = MemorySettings::builder()
            .with_workload_group(false)
            .with_max_memory_usage(0)
            .with_spill_unit_size(spill_unit)
            .build();
        let mut buffer =
            WindowPartitionBuffer::new(ctx.clone(), ctx.query_id_spill_prefix(), 1, 1024, memory)?;
        buffer.min_row_group_size = spill_unit;

        let mut added = 0;
        for block in blocks {
            added += written_size(std::slice::from_ref(&block));
            buffer.add_data_block(0, block);
            while buffer.need_spill() {
                buffer.spill(&strategy)?;
            }
        }
        let partition = &buffer.partitions[0];
        let buffered = written_size(&partition.buffered_blocks);
        assert_eq!(partition.spilled_size + buffered, added);

        // The partition is small: each 4 MiB run stays in one page.
        let runs = &partition.spilled_runs;
        assert!(runs.len() >= 2, "{}", runs.len());
        assert!(runs.iter().all(|run| run.pages.len() == 1));

        // Once the partition is large, the same run is split into pages of
        // the 1 MiB lower bound.
        let run = make_block(0..20_000);
        assert_eq!(strategy.sort_run(vec![run.clone()], 0)?.count(), 1);
        assert!(strategy.sort_run(vec![run], 64 * 1024 * 1024)?.count() >= 3);

        let mut merged = buffer.restore(&strategy)?.unwrap();
        let mut output = Vec::new();
        while let Some(block) = merged.next().transpose()? {
            output.push(block);
        }
        assert_eq!(
            pretty_format_blocks(&[DataBlock::concat(&output)?])?,
            pretty_format_blocks(&[DataBlock::sort(&input, &sort_desc, None)?])?
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pages_count_constant_columns_at_full_size() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();

        // A 200-byte constant is stored once in memory but written to every
        // row, so 60K rows make about 12 MiB of pages.
        let rows = 60_000u64;
        let block = DataBlock::new(
            vec![
                UInt64Type::from_data((0..rows).map(|i| i * 7919 % rows).collect::<Vec<_>>())
                    .into(),
                BlockEntry::new_const_column_arg::<StringType>("x".repeat(200), rows as usize),
            ],
            rows as usize,
        );
        let sort_desc = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        let strategy =
            SortStrategy::try_create(&settings, sort_desc, Arc::new(block.infer_schema()))?;

        // The partition counts what it writes, not the in-memory size.
        let memory = MemorySettings::builder()
            .with_workload_group(false)
            .with_max_memory_usage(0)
            .with_spill_unit_size(usize::MAX)
            .build();
        let mut buffer =
            WindowPartitionBuffer::new(ctx.clone(), ctx.query_id_spill_prefix(), 1, 1024, memory)?;
        buffer.min_row_group_size = 1;
        buffer.add_data_block(0, block.clone());
        buffer.spill(&strategy)?;
        assert!(buffer.partitions[0].spilled_size >= 200 * rows as usize);

        let pages = strategy
            .sort_run(vec![block], 0)?
            .collect::<Result<Vec<_>>>()?;
        assert!(pages.len() >= 2, "{}", pages.len());
        for page in &pages {
            let page_bytes = page.estimate_block_size(page.num_columns());
            assert!(page_bytes <= 8 * 1024 * 1024, "{page_bytes}");
        }
        assert_eq!(
            pages.iter().map(DataBlock::num_rows).sum::<usize>(),
            rows as usize
        );
        Ok(())
    }
}
