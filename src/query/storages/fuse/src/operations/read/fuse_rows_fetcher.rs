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

use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use futures::StreamExt;
use futures::TryStreamExt;
use tokio::sync::Semaphore;

use super::parquet_rows_fetcher::ParquetRowsFetcher;
use crate::FuseStorageFormat;
use crate::FuseTable;

type RowFetcher = Box<dyn Fn(Arc<InputPort>, Arc<OutputPort>) -> Result<ProcessorPtr>>;

pub fn row_fetch_processor(
    ctx: Arc<dyn TableContext>,
    row_id_col_offset: usize,
    source: &DataSourcePlan,
    projection: Projection,
    need_wrap_nullable: bool,
    cache_policy: CachePolicy,
    io_semaphore: Arc<Semaphore>,
) -> Result<RowFetcher> {
    let table = ctx.build_table_from_source_plan(source)?;
    let fuse_table = table
        .as_any()
        .downcast_ref::<FuseTable>()
        .ok_or_else(|| ErrorCode::Internal("Row fetcher is only supported by Fuse engine"))?
        .to_owned();
    let fuse_table = Arc::new(fuse_table);
    let table_schema = source.source_info.schema();
    let projected_schema = projection.project_schema(table_schema.as_ref());
    let fetched_data_types = projected_schema
        .fields()
        .iter()
        .map(|field| DataType::from(field.data_type()))
        .collect::<Vec<_>>();
    let block_reader =
        fuse_table.create_block_reader(ctx.clone(), projection.clone(), cache_policy)?;

    match &fuse_table.storage_format {
        FuseStorageFormat::Parquet => {
            let read_settings = ReadSettings::from_ctx(&ctx)?;
            let max_threads = ctx.get_settings().get_max_threads()? as usize;
            let max_io_requests = max_threads
                .max(ctx.get_settings().get_max_storage_io_requests()? as usize)
                .max(1);
            // Bound total in-flight raw + decoded blocks across all RowFetch lanes while keeping
            // S3 I/O concurrency overlapped with CPU Parquet decode.
            let decode_semaphore = Arc::new(Semaphore::new(max_threads.max(1)));
            let in_flight_semaphore =
                Arc::new(Semaphore::new((max_io_requests + max_threads).max(1)));
            let block_threshold = BlockThreshold {
                max_rows: ctx.get_settings().get_max_block_size()? as usize,
                max_bytes: ctx.get_settings().get_max_block_bytes()? as usize,
                cur_rows: 0,
                cur_bytes: 0,
            };

            Ok(Box::new(move |input, output| {
                Ok(TransformRowsFetcher::create(
                    input,
                    output,
                    row_id_col_offset,
                    ParquetRowsFetcher::create(
                        fuse_table.clone(),
                        projection.clone(),
                        block_reader.clone(),
                        read_settings,
                        max_io_requests,
                        in_flight_semaphore.clone(),
                        io_semaphore.clone(),
                        decode_semaphore.clone(),
                    ),
                    need_wrap_nullable,
                    fetched_data_types.clone(),
                    block_threshold,
                ))
            }))
        }
        FuseStorageFormat::Unsupported => Err(crate::unsupported_storage_format_error()),
    }
}

pub trait RowsFetchMetadata: Send + Sync + 'static {
    fn row_bytes(&self) -> usize;
}

impl<T: RowsFetchMetadata> RowsFetchMetadata for Arc<T> {
    fn row_bytes(&self) -> usize {
        self.as_ref().row_bytes()
    }
}

const DEFAULT_METADATA_CACHE_CAPACITY: usize = 8192;

#[async_trait::async_trait]
pub trait RowsFetcher: Send + Sync {
    type Metadata: RowsFetchMetadata;

    async fn initialize(&mut self) -> Result<()>;
    async fn fetch_metadata(&self, _block_id: u64) -> Result<Self::Metadata>;

    async fn fetch_metadata_batch(&self, block_ids: &[u64]) -> Result<Vec<(u64, Self::Metadata)>> {
        futures::stream::iter(block_ids.iter().copied())
            .map(|id| async move { Ok((id, self.fetch_metadata(id).await?)) })
            .buffer_unordered(16)
            .try_collect()
            .await
    }

    async fn fetch(
        &mut self,
        row_ids: &[u64],
        metadata: &HashMap<u64, Self::Metadata>,
    ) -> Result<DataBlock>;
}

#[derive(Clone, Copy)]
pub struct BlockThreshold {
    max_rows: usize,
    max_bytes: usize,

    cur_rows: usize,
    cur_bytes: usize,
}

impl BlockThreshold {
    pub fn acc(&mut self, rows: usize, bytes: usize) -> bool {
        self.cur_bytes += bytes;
        self.cur_rows += rows;
        self.check_threshold()
    }

    fn check_threshold(&self) -> bool {
        self.cur_rows >= self.max_rows || self.cur_bytes >= self.max_bytes
    }

    fn reset(&mut self) {
        self.cur_rows = 0;
        self.cur_bytes = 0;
    }
}

pub struct TransformRowsFetcher<F: RowsFetcher> {
    fetcher: F,

    initialize: bool,
    finished: bool,
    row_id_col_offset: usize,
    need_wrap_nullable: bool,
    fetched_data_types: Vec<DataType>,
    fetch_row_ids: Vec<u64>,
    blocks: Vec<DataBlock>,

    input_port: Arc<InputPort>,
    output_port: Arc<OutputPort>,

    input_data: Option<DataBlock>,
    output_data: Option<DataBlock>,

    block_threshold: BlockThreshold,
    metadata: HashMap<u64, F::Metadata>,
    metadata_order: VecDeque<u64>,
    max_metadata_cache_entries: usize,
}

#[async_trait::async_trait]
impl<F: RowsFetcher + Send + Sync + 'static> Processor for TransformRowsFetcher<F> {
    fn name(&self) -> String {
        String::from("TransformRowsFetcher")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output_port.is_finished() {
            self.input_port.finish();
            return Ok(Event::Finished);
        }

        if !self.output_port.can_push() {
            self.input_port.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(output_data) = self.output_data.take() {
            self.output_port.push_data(Ok(output_data));
            return Ok(Event::NeedConsume);
        }

        if self.input_data.is_some() {
            return Ok(Event::Async);
        }

        if self.input_port.has_data() {
            self.input_data = Some(self.input_port.pull_data().unwrap()?);
            return Ok(Event::Async);
        }

        if self.input_port.is_finished() {
            if !self.finished {
                self.finished = true;
                return Ok(Event::Async);
            }

            self.output_port.finish();
            return Ok(Event::Finished);
        }

        self.input_port.set_need_data();
        Ok(Event::NeedData)
    }

    async fn async_process(&mut self) -> Result<()> {
        if !self.initialize {
            self.initialize = true;
            self.fetcher.initialize().await?;
        }

        if let Some(data) = self.input_data.take().filter(|d| !d.is_empty()) {
            let num_rows = data.num_rows();
            let missing_block_ids = self.collect_missing_block_ids(&data);
            if !missing_block_ids.is_empty() {
                for (id, meta) in self
                    .fetcher
                    .fetch_metadata_batch(&missing_block_ids)
                    .await?
                {
                    if let Entry::Vacant(e) = self.metadata.entry(id) {
                        e.insert(meta);
                        self.metadata_order.push_back(id);
                    }
                }
            }

            let fetched_columns_bytes = data.memory_size() / num_rows;
            let entry = &data.columns()[self.row_id_col_offset];
            let mut consumed_len = num_rows;
            match entry.data_type() {
                DataType::Number(NumberDataType::UInt64) => {
                    let row_id_column = self.get_row_id_column(&data);
                    // Process the row id column in block batch
                    // Ensure that the same block would be processed in the same batch and threads
                    for (idx, row_id) in row_id_column.iter().enumerate() {
                        let (prefix, _) = split_row_id(*row_id);
                        let fetch_columns_bytes = self.metadata[&prefix].row_bytes();
                        let bytes = fetched_columns_bytes + fetch_columns_bytes;
                        let reach_threshold = self.block_threshold.acc(1, bytes);
                        self.fetch_row_ids.push(*row_id);
                        if reach_threshold {
                            consumed_len = idx + 1;
                            break;
                        }
                    }

                    self.blocks.push(data.slice(0..consumed_len));
                }
                DataType::Nullable(inner)
                    if matches!(inner.as_ref(), DataType::Number(NumberDataType::UInt64)) =>
                {
                    let column = entry.to_column();
                    let value = column.into_nullable().unwrap();
                    let (column, validity) = value.destructure();
                    let row_id_column = column.into_number().unwrap().into_u_int64().unwrap();

                    for (idx, (row_id, is_valid)) in
                        row_id_column.iter().zip(validity.iter()).enumerate()
                    {
                        if !is_valid {
                            if self.block_threshold.acc(1, fetched_columns_bytes) {
                                consumed_len = idx + 1;
                                break;
                            }
                            continue;
                        }

                        let (prefix, _) = split_row_id(*row_id);
                        let fetch_columns_bytes = self.metadata[&prefix].row_bytes();
                        let bytes = fetched_columns_bytes + fetch_columns_bytes;
                        let reach_threshold = self.block_threshold.acc(1, bytes);
                        self.fetch_row_ids.push(*row_id);
                        if reach_threshold {
                            consumed_len = idx + 1;
                            break;
                        }
                    }

                    self.blocks.push(data.slice(0..consumed_len));
                }
                _ => unreachable!("Row id column should be UInt64 or Nullable(UInt64)"),
            };

            let remain_rows = data.slice(consumed_len..num_rows);

            if !remain_rows.is_empty() {
                self.input_data = Some(remain_rows);
            }
        }

        if !self.finished && !self.block_threshold.check_threshold() {
            return Ok(());
        }

        self.block_threshold.reset();
        self.output_data = self.fetch_columns().await?;
        while self.metadata.len() > self.max_metadata_cache_entries {
            let Some(oldest) = self.metadata_order.pop_front() else {
                break;
            };
            self.metadata.remove(&oldest);
        }

        assert!(self.blocks.is_empty());

        Ok(())
    }
}

impl<F: RowsFetcher + Send + Sync + 'static> TransformRowsFetcher<F> {
    fn get_row_id_column(&self, data: &DataBlock) -> Buffer<u64> {
        let entry = &data.columns()[self.row_id_col_offset];
        let column = entry.to_column();
        if matches!(entry.data_type(), DataType::Number(NumberDataType::UInt64)) {
            column.into_number().unwrap().into_u_int64().unwrap()
        } else {
            // From merge into matched data, the row id column is nullable but has no null value.
            let value = *column.into_nullable().unwrap();
            debug_assert!(value.validity().null_count() == 0);
            value
                .destructure()
                .0
                .into_number()
                .unwrap()
                .into_u_int64()
                .unwrap()
        }
    }

    fn collect_missing_block_ids(&self, data: &DataBlock) -> Vec<u64> {
        let entry = &data.columns()[self.row_id_col_offset];
        let (mut seen, mut missing) = (HashSet::new(), Vec::new());
        let mut push = |row_id: u64| {
            let prefix = split_row_id(row_id).0;
            if !self.metadata.contains_key(&prefix) && seen.insert(prefix) {
                missing.push(prefix);
            }
        };
        match entry.data_type() {
            DataType::Number(NumberDataType::UInt64) => {
                self.get_row_id_column(data).iter().for_each(|id| push(*id));
            }
            DataType::Nullable(_) => {
                let (col, val) = entry.to_column().into_nullable().unwrap().destructure();
                let ids = col.into_number().unwrap().into_u_int64().unwrap();
                ids.iter()
                    .zip(val.iter())
                    .filter(|(_, v)| *v)
                    .for_each(|(id, _)| push(*id));
            }
            _ => unreachable!("Row id column should be UInt64 or Nullable(UInt64)"),
        }
        missing
    }

    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        row_id_col_offset: usize,
        fetcher: F,
        need_wrap_nullable: bool,
        fetched_data_types: Vec<DataType>,
        block_threshold: BlockThreshold,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(TransformRowsFetcher {
            fetcher,
            block_threshold,
            row_id_col_offset,
            need_wrap_nullable,
            fetched_data_types,

            input_port: input,
            output_port: output,
            blocks: vec![],
            input_data: None,
            output_data: None,
            fetch_row_ids: vec![],
            metadata: HashMap::new(),
            metadata_order: VecDeque::new(),
            max_metadata_cache_entries: DEFAULT_METADATA_CACHE_CAPACITY,
            finished: false,
            initialize: false,
        }))
    }
}

impl<F: RowsFetcher + Sync + Send + 'static> TransformRowsFetcher<F> {
    async fn fetch_columns(&mut self) -> Result<Option<DataBlock>> {
        let blocks = std::mem::take(&mut self.blocks);
        let row_ids = std::mem::take(&mut self.fetch_row_ids);

        if blocks.is_empty() {
            return Ok(None);
        }

        let start_time = std::time::Instant::now();
        let num_blocks = blocks.len();
        let mut data = DataBlock::concat(&blocks)?;
        let num_rows = data.num_rows();

        if num_rows == 0 {
            return Ok(None);
        }

        let entry = &data.columns()[self.row_id_col_offset];
        let row_id_validity = match entry.data_type() {
            DataType::Nullable(inner)
                if matches!(inner.as_ref(), DataType::Number(NumberDataType::UInt64)) =>
            {
                let column = entry.to_column();
                let value = column.into_nullable().unwrap();
                Some(value.destructure().1)
            }
            _ => None,
        };
        let non_null_count = row_ids.len();

        if non_null_count == num_rows {
            let fetched_block = self.fetcher.fetch(&row_ids, &self.metadata).await?;

            for mut entry in fetched_block.take_columns() {
                if self.need_wrap_nullable {
                    entry = wrap_true_validity(&entry, num_rows);
                }

                data.add_entry(entry);
            }
        } else {
            let validity =
                row_id_validity.expect("Row id validity should be available for null handling");

            if non_null_count == 0 {
                for data_type in &self.fetched_data_types {
                    let nullable_type = data_type.wrap_nullable();
                    let mut builder = ColumnBuilder::with_capacity(&nullable_type, num_rows);
                    for _ in 0..num_rows {
                        builder.push_default();
                    }
                    data.add_entry(builder.build().into());
                }
            } else {
                let fetched_block = self.fetcher.fetch(&row_ids, &self.metadata).await?;
                for entry in fetched_block.take_columns() {
                    let column = entry.to_column();
                    let mut fetched_iter = column.iter();
                    let nullable_type = entry.data_type().wrap_nullable();
                    let mut builder = ColumnBuilder::with_capacity(&nullable_type, num_rows);
                    for is_valid in validity.iter() {
                        if is_valid {
                            let scalar = fetched_iter.next().unwrap();
                            builder.push(scalar);
                        } else {
                            builder.push_default();
                        }
                    }
                    data.add_entry(builder.build().into());
                }
            }
        }

        log::info!(
            "TransformRowsFetcher flush: num_rows: {}, num_bytes: {}, input blocks: {} in {} milliseconds.",
            num_rows,
            data.memory_size(),
            num_blocks,
            start_time.elapsed().as_millis()
        );

        Ok(Some(data))
    }
}

fn wrap_true_validity(column: &BlockEntry, num_rows: usize) -> BlockEntry {
    let (value, data_type) = (&column.value(), &column.data_type());
    let col = value.convert_to_full_column(data_type, num_rows);
    if matches!(col, Column::Null { .. }) || col.as_nullable().is_some() {
        column.clone()
    } else {
        col.wrap_nullable(Some(Bitmap::new_trued(num_rows))).into()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline::core::port::connect;
    use tokio::sync::Barrier;

    use super::*;

    struct MockMeta;
    impl RowsFetchMetadata for MockMeta {
        fn row_bytes(&self) -> usize {
            8
        }
    }

    struct MockFetcher(Arc<AtomicUsize>, Option<Arc<Barrier>>);
    #[async_trait::async_trait]
    impl RowsFetcher for MockFetcher {
        type Metadata = MockMeta;
        async fn initialize(&mut self) -> Result<()> {
            Ok(())
        }
        async fn fetch_metadata(&self, _: u64) -> Result<MockMeta> {
            self.0.fetch_add(1, Ordering::SeqCst);
            if let Some(b) = &self.1 {
                tokio::time::timeout(Duration::from_secs(2), b.wait())
                    .await
                    .unwrap();
            }
            Ok(MockMeta)
        }
        async fn fetch(&mut self, ids: &[u64], meta: &HashMap<u64, MockMeta>) -> Result<DataBlock> {
            let p: Vec<u64> = ids.iter().map(|id| split_row_id(*id).0).collect();
            assert!(p.iter().all(|k| meta.contains_key(k)));
            Ok(DataBlock::new_from_columns(vec![UInt64Type::from_data(p)]))
        }
    }

    async fn run_case(
        max_rows: usize,
        cap: usize,
        bar: Option<Arc<Barrier>>,
        bs: &[&[u64]],
    ) -> Result<(usize, Vec<u64>)> {
        let (i, o) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&i, &up);
            connect(&down, &o);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let lim = BlockThreshold {
            max_rows,
            max_bytes: usize::MAX,
            cur_rows: 0,
            cur_bytes: 0,
        };
        let dt = vec![DataType::Number(NumberDataType::UInt64)];
        let mut ptr =
            TransformRowsFetcher::create(i, o, 0, MockFetcher(calls.clone(), bar), false, dt, lim);
        let p = unsafe { ptr.as_any() }
            .downcast_mut::<TransformRowsFetcher<MockFetcher>>()
            .unwrap();
        p.max_metadata_cache_entries = cap;
        for ps in bs {
            let ids: Vec<u64> = ps
                .iter()
                .enumerate()
                .map(|(k, pr)| compute_row_id(*pr, k as u64))
                .collect();
            down.set_need_data();
            up.push_data(Ok(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(ids),
            ])));
            assert!(matches!(p.event()?, Event::Async));
            p.async_process().await?;
            assert!(matches!(p.event()?, Event::NeedConsume));
            assert_eq!(down.pull_data().unwrap()?.num_rows(), ps.len());
        }
        let mut keys: Vec<u64> = p.metadata.keys().copied().collect();
        keys.sort_unstable();
        Ok((calls.load(Ordering::SeqCst), keys))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_metadata_cache_bounded_and_batched_concurrent() -> Result<()> {
        assert_eq!(
            run_case(2, 2, None, &[&[1, 2], &[1, 2], &[3, 4], &[3, 4]]).await?,
            (4, vec![3, 4])
        );
        assert_eq!(
            run_case(4, 16, Some(Arc::new(Barrier::new(4))), &[&[10, 20, 30, 40]])
                .await?
                .0,
            4
        );
        Ok(())
    }
}
