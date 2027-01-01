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
use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::InternalColumnMeta;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::plan::NUM_ROW_ID_PREFIX_BITS;
use databend_common_catalog::plan::ParquetReadOptions;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::TopK;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TopKSorter;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_storage::CopyStatus;
use databend_common_storage::FileStatus;
use databend_common_storage::OperatorRegistry;
use databend_storages_common_pruner::RuntimeStatsPruner;
use databend_storages_common_stage::add_internal_columns_with_meta;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescPtr;
use roaring::RoaringTreemap;

use crate::ParquetFileMeta;
use crate::ParquetFilePart;
use crate::ParquetPart;
use crate::ParquetReaderBuilder;
use crate::bloom_pruner::PlannedBloomFetch;
use crate::file_order::FileOrder;
use crate::meta::check_parquet_schema;
use crate::meta::read_metadata_and_inline_bytes_cached;
use crate::parquet_part::DeleteTask;
use crate::parquet_reader::DataBlockIterator;
use crate::parquet_reader::ParquetWholeFileReader;
use crate::parquet_reader::RowGroupReader;
use crate::parquet_reader::cached_range_full_read;
use crate::parquet_reader::reader::DeleteFilter;
use crate::parquet_reader::row_group::get_ranges;
use crate::partition::ParquetRowGroupPart;
use crate::read_schema::same_read_schema;
use crate::read_settings::ReadSettings;
use crate::row_group_pruner::RowGroupPruner;
use crate::row_group_pruner::row_group_sort_min_max;
use crate::row_group_queue::FetchedRowGroup;
use crate::row_group_queue::OpenGuard;
use crate::row_group_queue::RowGroupPrefetcher;
use crate::row_group_queue::RowGroupQueue;
use crate::row_group_queue::RowGroupTask;
use crate::row_lineage::FileRowLineageDescriptor;
use crate::row_lineage::LineageBatchValues;
use crate::row_lineage::RowGroupLineageCursor;
use crate::row_lineage::RowLineageRequest;
use crate::runtime_filter::ParquetRuntimeFilter;

enum State {
    Init,
    /// Evaluate file-level manifest bounds against range and join runtime filters on the query
    /// worker pool before fetching the file's Parquet footer from object storage.
    CheckFile {
        part: ParquetFilePart,
        deletes: Option<Vec<DeleteTask>>,
        runtime_pruner: Option<Arc<RuntimeStatsPruner>>,
        guard: OpenGuard,
    },
    /// Open a file that passed pre-open manifest pruning.
    OpenCheckedFile {
        part: ParquetFilePart,
        deletes: Option<Vec<DeleteTask>>,
        runtime_pruner: Option<Arc<RuntimeStatsPruner>>,
        guard: OpenGuard,
    },
    /// Prune the row groups of an opened file and either schedule async SBBF Bloom fetches or
    /// hand surviving tasks straight out to all sources.
    PruneFile {
        file: OpenedFile,
        guard: OpenGuard,
    },
    /// Fetch Parquet Split-Block Bloom Filter slices for surviving row groups on `Event::Async`.
    FetchBloom {
        file: OpenedFile,
        keeps: Vec<bool>,
        bloom_plan: PlannedBloomFetch,
        guard: OpenGuard,
    },
    /// Evaluate fetched SBBF slices on `QueryWorkerPool` (`Event::Sync`) and enqueue tasks.
    EvalBloom {
        file: OpenedFile,
        keeps: Vec<bool>,
        bloom_plan: PlannedBloomFetch,
        fetched_slices: Vec<Bytes>,
        guard: OpenGuard,
    },
    /// Filter the rows of a fetched row group, or start to output them.
    AdvanceRowGroup,
    ReadRowGroup(FetchedRowGroup),
    /// All rows of a file were added to `file_order`.
    FinishFile,
    ReadFiles {
        // Compressed files are fetched concurrently, then decoded one at a time.
        buffers: VecDeque<SmallFileBuffer>,
        reader: Option<SmallFileReader>,
    },
}

struct SmallFileBuffer {
    bytes: Bytes,
    path: String,
    meta: ParquetFileMeta,
    row_id_file_index: Option<u32>,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
}

struct OpenedFile {
    location: String,
    compressed_size: u64,
    file_meta: ParquetFileMeta,
    bucket_option: Option<(usize, usize)>,
    row_id_file_index: Option<u32>,
    row_lineage: Option<Arc<FileRowLineageDescriptor>>,
    parquet_meta: Arc<ParquetMetaData>,
    inline_bytes: Option<Bytes>,
    /// The schema of the file with the field IDs of the table.
    schema_desc: SchemaDescPtr,
    reader: Arc<RowGroupReader>,
    deletes: Option<DeleteFilter>,
    runtime_pruner: Option<Arc<RuntimeStatsPruner>>,
    runtime_filter: Option<Arc<ParquetRuntimeFilter>>,
}

struct SmallFileReader {
    blocks: DataBlockIterator,
    path: String,
    meta: ParquetFileMeta,
    row_id_file_index: Option<u32>,
    lineage_cursor: Option<RowGroupLineageCursor>,
    rows_start: u64,
    row_id_rows_start: u64,
    copy_status_registered: bool,
}

const MAX_ROW_ID_OFFSET: u64 = (1u64 << (64 - NUM_ROW_ID_PREFIX_BITS)) - 1;

fn attach_internal_column_meta(
    block: DataBlock,
    file_id: Option<u32>,
    offsets: RoaringTreemap,
    lineage: LineageBatchValues,
) -> Result<DataBlock> {
    let mut meta = InternalColumnMeta {
        iceberg_row_ids: lineage.0,
        last_updated_sequence_numbers: lineage.1,
        ..Default::default()
    };
    if let Some(file_id) = file_id {
        if let Some(max_pos) = offsets.max()
            && max_pos > MAX_ROW_ID_OFFSET
        {
            return Err(ErrorCode::Internal(format!(
                "Parquet file physical row position {max_pos} exceeds _row_id 31-bit offset limit ({MAX_ROW_ID_OFFSET})"
            )));
        }
        meta.segment_idx = (file_id as usize) >> NUM_BLOCK_ID_BITS;
        meta.block_id = (file_id as usize) & ((1 << NUM_BLOCK_ID_BITS) - 1);
        meta.offsets = Some(offsets);
    }
    block.add_meta(Some(Box::new(meta)))
}

#[cfg(test)]
fn attach_row_id_meta(
    block: DataBlock,
    file_id: u32,
    offsets: RoaringTreemap,
) -> Result<DataBlock> {
    attach_internal_column_meta(block, Some(file_id), offsets, (None, None))
}

impl SmallFileReader {
    fn next_block(
        &mut self,
        stage_internal_columns: &[InternalColumnType],
        is_copy: bool,
        copy_status: &CopyStatus,
    ) -> Result<Option<DataBlock>> {
        let Some(mut block) = self.blocks.next().transpose()? else {
            if is_copy && !self.copy_status_registered {
                copy_status.add_chunk(self.path.as_str(), FileStatus {
                    num_rows_loaded: 0,
                    error: None,
                });
                self.copy_status_registered = true;
            }
            return Ok(None);
        };

        add_internal_columns_with_meta(
            stage_internal_columns,
            self.path.clone(),
            &mut block,
            &mut self.rows_start,
            self.meta.content_key.as_deref(),
            self.meta.last_modified,
        );
        if self.row_id_file_index.is_some() || self.lineage_cursor.is_some() {
            let mut offsets = RoaringTreemap::new();
            let end = self.row_id_rows_start + block.num_rows() as u64;
            if block.num_rows() > 0 {
                offsets.insert_range(self.row_id_rows_start..end);
            }
            self.row_id_rows_start = end;
            let lineage = match self.lineage_cursor.as_mut() {
                Some(cursor) => cursor.next_batch(&offsets)?,
                None => (None, None),
            };
            block = attach_internal_column_meta(block, self.row_id_file_index, offsets, lineage)?;
        }

        if is_copy {
            copy_status.add_chunk(self.path.as_str(), FileStatus {
                num_rows_loaded: block.num_rows(),
                error: None,
            });
            self.copy_status_registered = true;
        }

        Ok(Some(block))
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ParquetSourceType {
    StageTable,
    ResultCache,
    Iceberg,
    Hive,
    StreamingLoad,
}

pub struct ParquetSource {
    source_type: ParquetSourceType,
    // Source processor related fields.
    output: Arc<OutputPort>,
    scan_progress: Arc<Progress>,

    // Used for event transforming.
    ctx: Arc<dyn TableContext>,
    generated_data: Option<DataBlock>,
    is_finished: bool,

    // Used to read parquet.
    row_group_reader: Arc<RowGroupReader>,
    // Bounded per-source cache: reuse policies for consecutive files with the
    // same resolved physical schema and per-file non-NULL-fill guard IDs.
    last_file_reader: Option<(Vec<i32>, Arc<RowGroupReader>)>,
    last_runtime_filter: Option<(SchemaDescPtr, Option<Arc<ParquetRuntimeFilter>>)>,
    whole_file_reader: Option<Arc<ParquetWholeFileReader>>,

    state: State,
    // If the source is used for a copy pipeline,
    // we should update copy status when reading small parquet files.
    // (Because we cannot collect copy status of small parquet files during `read_partition`).
    is_copy: bool,
    copy_status: Arc<CopyStatus>,

    row_group_queue: Arc<RowGroupQueue>,
    row_group_pruner: Option<Arc<RowGroupPruner>>,
    prefetcher: RowGroupPrefetcher,

    stage_internal_columns: Vec<InternalColumnType>,
    has_row_id: bool,
    lineage_request: RowLineageRequest,
    table_schema: TableSchemaRef,

    push_downs: Option<PushDownInfo>,
    topk: Arc<Option<TopK>>,
    op_registry: Arc<dyn OperatorRegistry>,
    /// COPY with `SORTED_BY_CLUSTER_KEY`: build blocks from consecutive rows of one file.
    file_order: Option<FileOrder>,
    /// Whether `file_order` holds a file that is not finished.
    file_order_reading: bool,
}

impl ParquetSource {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        ctx: Arc<dyn TableContext>,
        source_type: ParquetSourceType,
        output: Arc<OutputPort>,
        row_group_reader: Arc<RowGroupReader>,
        full_reader: Option<Arc<ParquetWholeFileReader>>,
        topk: Arc<Option<TopK>>,
        internal_columns: Vec<InternalColumnType>,
        push_downs: Option<PushDownInfo>,
        table_schema: TableSchemaRef,
        op_registry: Arc<dyn OperatorRegistry>,
        row_group_queue: Arc<RowGroupQueue>,
        row_group_pruner: Option<Arc<RowGroupPruner>>,
    ) -> Result<ProcessorPtr> {
        let scan_progress = ctx.get_scan_progress();
        let is_copy = matches!(ctx.get_query_kind(), QueryKind::CopyIntoTable);
        let copy_status = ctx.copy_state().copy_status();

        let topk_sorter = topk
            .as_ref()
            .as_ref()
            .map(|t| TopKSorter::new(t.limit, t.asc));

        let file_order = match ctx.copy_state().get_file_sort_keys() {
            Some(keys) if is_copy && source_type == ParquetSourceType::StageTable => {
                let output_schema =
                    PushDownInfo::projection_of_push_downs(&table_schema, push_downs.as_ref())
                        .project_schema(&table_schema);
                Some(FileOrder::try_create(
                    &keys,
                    &DataSchema::from(&output_schema),
                    ctx.get_function_context()?,
                    ctx.read_block_thresholds().get(),
                )?)
            }
            _ => None,
        };

        // A file read in order stays in one source.
        let row_group_queue = if file_order.is_some() {
            Arc::new(RowGroupQueue::default())
        } else {
            row_group_queue
        };

        let settings = ctx.get_settings();
        // From Copy Table from Stage, we don't enable cache
        let read_settings = ReadSettings::from_settings(&settings)?
            .with_enable_cache(source_type != ParquetSourceType::StageTable);
        let max_fetches = settings.get_max_storage_io_requests()? / settings.get_max_threads()?;
        let prefetcher = RowGroupPrefetcher::new(
            row_group_queue.clone(),
            read_settings,
            topk_sorter,
            max_fetches.max(1) as usize,
        );

        let has_row_id = internal_columns.contains(&InternalColumnType::RowId);
        let lineage_request = RowLineageRequest::from_internal_columns(&internal_columns);
        let stage_internal_columns = internal_columns
            .into_iter()
            .filter(|c| {
                !matches!(
                    c,
                    InternalColumnType::RowId
                        | InternalColumnType::IcebergRowId
                        | InternalColumnType::LastUpdatedSequenceNumber
                )
            })
            .collect();

        Ok(ProcessorPtr::create(Box::new(Self {
            source_type,
            output,
            scan_progress,
            ctx,
            row_group_reader,
            last_file_reader: None,
            last_runtime_filter: None,
            whole_file_reader: full_reader,
            generated_data: None,
            is_finished: false,
            state: State::Init,
            is_copy,
            copy_status,
            row_group_queue,
            row_group_pruner,
            prefetcher,
            stage_internal_columns,
            has_row_id,
            lineage_request,
            table_schema,
            push_downs,
            topk,
            op_registry,
            file_order,
            file_order_reading: false,
        })))
    }
}

#[async_trait::async_trait]
impl Processor for ParquetSource {
    fn name(&self) -> String {
        "ParquetSource".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.is_finished {
            self.output.finish();
            return Ok(Event::Finished);
        }

        if self.output.is_finished() {
            // Other sources wait for the tasks of a file this one opened, and nobody takes the
            // row groups it fetched.
            self.state = State::Init;
            self.prefetcher.clear();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        match self.generated_data.take() {
            None => match &self.state {
                State::Init | State::OpenCheckedFile { .. } | State::FetchBloom { .. } => {
                    Ok(Event::Async)
                }
                State::CheckFile { .. }
                | State::PruneFile { .. }
                | State::EvalBloom { .. }
                | State::AdvanceRowGroup
                | State::ReadRowGroup(_)
                | State::FinishFile
                | State::ReadFiles { .. } => Ok(Event::Sync),
            },
            Some(data_block) => {
                let progress_values = ProgressValues {
                    rows: data_block.num_rows(),
                    bytes: data_block.memory_size(),
                };
                self.scan_progress.incr(&progress_values);
                Profile::record_usize_profile(
                    ProfileStatisticsName::ScanBytes,
                    data_block.memory_size(),
                );
                self.output.push_data(Ok(data_block));
                Ok(Event::NeedConsume)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Init) {
            State::CheckFile {
                part,
                deletes,
                runtime_pruner,
                guard,
            } => {
                let keep = match (&self.row_group_pruner, &part.file_stats) {
                    (Some(pruner), Some(stats)) => {
                        pruner.should_keep_file(stats, runtime_pruner.as_deref())
                    }
                    _ => true,
                };
                if keep {
                    self.state = State::OpenCheckedFile {
                        part,
                        deletes,
                        runtime_pruner,
                        guard,
                    };
                }
            }
            State::PruneFile { file, guard } => {
                self.plan_or_finish_prune_file(file, guard);
            }
            State::EvalBloom {
                file,
                mut keeps,
                bloom_plan,
                fetched_slices,
                guard,
            } => {
                if let Some(pruner) = &self.row_group_pruner {
                    pruner.evaluate_bloom_fetched(
                        file.parquet_meta.row_groups(),
                        &bloom_plan,
                        &fetched_slices,
                        &mut keeps,
                    );
                }
                guard.push(self.build_surviving_row_group_tasks(file, &keeps));
            }
            State::AdvanceRowGroup => {
                if let Some(row_group) = self.prefetcher.advance()? {
                    self.state = State::ReadRowGroup(row_group);
                }
            }
            State::ReadRowGroup(mut row_group) => {
                if let Some(mut block) = row_group.policy.read_block()? {
                    let location = row_group.location.as_str();
                    add_internal_columns_with_meta(
                        &self.stage_internal_columns,
                        location.to_string(),
                        &mut block,
                        &mut row_group.start_row,
                        row_group.file_meta.content_key.as_deref(),
                        row_group.file_meta.last_modified,
                    );
                    if let Some(cursor) = row_group.row_pos_cursor.as_mut() {
                        let offsets = cursor.next_batch(block.num_rows());
                        let lineage = match row_group.lineage_cursor.as_mut() {
                            Some(lc) => lc.next_batch(&offsets)?,
                            None => (None, None),
                        };
                        block = attach_internal_column_meta(
                            block,
                            row_group.row_id_file_index,
                            offsets,
                            lineage,
                        )?;
                    }

                    if self.is_copy {
                        self.copy_status.add_chunk(location, FileStatus {
                            num_rows_loaded: block.num_rows(),
                            error: None,
                        });
                    }
                    self.generated_data = match &mut self.file_order {
                        Some(file_order) => file_order.add(location, block)?,
                        None => Some(block),
                    };
                    self.state = State::ReadRowGroup(row_group);
                }
                // Else: The row group is finished. We should read the next one.
            }
            State::FinishFile => {
                if let Some(file_order) = &mut self.file_order {
                    self.generated_data = file_order.finish_file()?;
                }
            }
            State::ReadFiles {
                mut buffers,
                mut reader,
            } => {
                loop {
                    if let Some(current) = reader.as_mut() {
                        if let Some(block) = current.next_block(
                            &self.stage_internal_columns,
                            self.is_copy,
                            &self.copy_status,
                        )? {
                            self.generated_data = Some(block);
                            break;
                        }
                        reader = None;
                    }

                    let Some(buf) = buffers.pop_front() else {
                        break;
                    };
                    let blocks = self
                        .whole_file_reader
                        .as_ref()
                        .unwrap()
                        .read_blocks_from_binary(buf.bytes, &buf.path)?;
                    let lineage_cursor = self.lineage_request.is_enabled().then(|| {
                        RowGroupLineageCursor::new_unindexed(
                            self.lineage_request,
                            buf.first_row_id,
                            buf.data_sequence_number,
                        )
                    });
                    reader = Some(SmallFileReader {
                        blocks,
                        path: buf.path,
                        meta: buf.meta,
                        row_id_file_index: buf.row_id_file_index,
                        lineage_cursor,
                        rows_start: 0,
                        row_id_rows_start: 0,
                        copy_status_registered: false,
                    });
                }

                if reader.is_some() || !buffers.is_empty() {
                    self.state = State::ReadFiles { buffers, reader };
                }
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Init) {
            State::OpenCheckedFile {
                part,
                deletes,
                runtime_pruner,
                guard,
            } => {
                let file = self
                    .open_file(&part, deletes.as_deref(), Some(runtime_pruner))
                    .await?;
                self.state = State::PruneFile { file, guard };
                return Ok(());
            }
            State::FetchBloom {
                file,
                keeps,
                bloom_plan,
                guard,
            } => {
                let (op, rel_path) = file.reader.operator(file.location.as_str())?;
                let read_settings = ReadSettings::from_settings(&self.ctx.get_settings())?
                    .with_enable_cache(self.source_type != ParquetSourceType::StageTable);
                let (fetched_slices, _) =
                    get_ranges(&bloom_plan.ranges, &read_settings, rel_path, &op).await?;
                self.state = State::EvalBloom {
                    file,
                    keeps,
                    bloom_plan,
                    fetched_slices,
                    guard,
                };
                return Ok(());
            }
            other => self.state = other,
        }

        while !self.output.is_finished() {
            if self.prefetcher.wait_fetched().await? {
                self.state = State::AdvanceRowGroup;
                return Ok(());
            }
            if std::mem::take(&mut self.file_order_reading) {
                self.state = State::FinishFile;
                return Ok(());
            }

            let guard = self.row_group_queue.start_open();
            let Some(part) = self.ctx.get_partition() else {
                drop(guard);
                if self.row_group_queue.wait_task().await {
                    continue;
                }
                self.is_finished = true;
                return Ok(());
            };
            match ParquetPart::from_part(&part)? {
                ParquetPart::RowGroup(part) => guard.push([RowGroupTask {
                    reader: self.row_group_reader.clone(),
                    part: part.clone(),
                    deletes: None,
                    runtime_filter: None,
                    file_meta: ParquetFileMeta::default(),
                    inline_bytes: None,
                    row_id_file_index: None,
                    row_lineage: None,
                }]),
                ParquetPart::SmallFiles(parts) => {
                    // read the small file on parallel
                    let has_row_id = self.has_row_id;
                    let mut handlers = Vec::with_capacity(parts.len());
                    for part in parts {
                        let (op, path) = self.row_group_reader.operator(part.file.as_str())?;
                        let meta = part.meta.clone();
                        let row_id_file_index =
                            has_row_id.then_some(part.row_id_file_index).flatten();
                        let first_row_id = part.first_row_id;
                        let data_sequence_number = part.data_sequence_number;

                        handlers.push(async move {
                            let bytes =
                                cached_range_full_read(&op, path, part.compressed_size as _, false)
                                    .await?;
                            Ok::<_, ErrorCode>(SmallFileBuffer {
                                bytes,
                                path: path.to_owned(),
                                meta,
                                row_id_file_index,
                                first_row_id,
                                data_sequence_number,
                            })
                        });
                    }
                    let results = futures::future::try_join_all(handlers).await?;
                    self.state = State::ReadFiles {
                        buffers: results.into(),
                        reader: None,
                    };
                    return Ok(());
                }
                ParquetPart::File(part) => {
                    if self.file_order.is_some() {
                        // The part holds the whole file: list it in the COPY result
                        // even if it has no rows, as small files are.
                        self.copy_status.add_chunk(part.file.as_str(), FileStatus {
                            num_rows_loaded: 0,
                            error: None,
                        });
                        self.file_order_reading = true;
                    }
                    if let Some(pruner) = &self.row_group_pruner
                        && (part.file_stats.is_some() || pruner.has_runtime_filters())
                    {
                        let runtime_pruner = pruner.runtime_stats_pruner().await?;
                        self.state = State::CheckFile {
                            part: part.clone(),
                            deletes: None,
                            runtime_pruner,
                            guard,
                        };
                        return Ok(());
                    }
                    let file = self.open_file(part, None, None).await?;
                    self.state = State::PruneFile { file, guard };
                    return Ok(());
                }
                ParquetPart::FileWithDeletes { inner, deletes } => {
                    if let Some(pruner) = &self.row_group_pruner
                        && (inner.file_stats.is_some() || pruner.has_runtime_filters())
                    {
                        let runtime_pruner = pruner.runtime_stats_pruner().await?;
                        self.state = State::CheckFile {
                            part: inner.clone(),
                            deletes: Some(deletes.clone()),
                            runtime_pruner,
                            guard,
                        };
                        return Ok(());
                    }
                    let file = self.open_file(inner, Some(deletes), None).await?;
                    self.state = State::PruneFile { file, guard };
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

impl ParquetSource {
    async fn open_file(
        &mut self,
        part: &ParquetFilePart,
        delete_files: Option<&[DeleteTask]>,
        resolved_runtime_pruner: Option<Option<Arc<RuntimeStatsPruner>>>,
    ) -> Result<OpenedFile> {
        let (op, path) = self.row_group_reader.operator(part.file.as_str())?;
        let inline_small_file = self.source_type != ParquetSourceType::StageTable;
        let (meta, inline_bytes) = read_metadata_and_inline_bytes_cached(
            path,
            &op,
            Some(part.compressed_size),
            &part.dedup_key,
            inline_small_file,
        )
        .await?;

        let from_stage_table = matches!(self.source_type, ParquetSourceType::StageTable);
        let expected_schema = self.row_group_reader.schema_desc();
        let file_schema = meta.file_metadata().schema_descr();
        if from_stage_table {
            let schema_from = self.row_group_reader.schema_desc_from().ok_or_else(|| {
                ErrorCode::Internal(
                    "Parquet StageTable reader is missing the source of its inferred schema",
                )
            })?;
            check_parquet_schema(
                expected_schema,
                file_schema,
                part.file.as_str(),
                schema_from,
                self.row_group_reader.schema_desc_from_arrow_fallback(),
            )?;
        }
        // Resolve identities before comparing schemas. Having a resolver is not
        // itself a reason to rebuild predicate, TopK and read policies.
        let resolver = self.row_group_reader.schema_resolver();
        let schema_desc = if let Some(resolver) = resolver {
            Arc::new(resolver.resolve(file_schema)?)
        } else {
            meta.file_metadata().schema_descr_ptr()
        };
        let reader = if from_stage_table || same_read_schema(expected_schema, &schema_desc) {
            self.row_group_reader.clone()
        } else if let Some((_, cached)) = self.last_file_reader.as_ref().filter(|(ids, reader)| {
            ids.as_slice() == part.non_null_fill_ids.as_slice()
                && same_read_schema(reader.schema_desc(), &schema_desc)
        }) {
            cached.clone()
        } else {
            let read_options = ParquetReadOptions::default()
                .with_prune_row_groups(true)
                .with_prune_pages(false);

            let arrow_schema = parquet_to_arrow_schema(&schema_desc, None)?;
            let need_row_number = self
                .stage_internal_columns
                .contains(&InternalColumnType::FileRowNumber);
            let disable_topk =
                need_row_number || self.has_row_id || self.lineage_request.is_enabled();
            // ArrowSchemaConverter chooses the writer's physical types (e.g. INT64 for
            // decimal(15,2)), which may differ from this file's physical types.
            // Keep the actual file descriptor when rebuilding the reader.
            let mut builder = ParquetReaderBuilder::create_with_parquet_schema(
                self.ctx.clone(),
                self.op_registry.clone(),
                self.table_schema.clone(),
                schema_desc.clone(),
                Some(arrow_schema),
                None,
                false,
            )
            .with_options(read_options)
            .with_push_downs(self.push_downs.as_ref())
            .with_delete_cache(self.row_group_reader.delete_cache().clone());

            if let Some(resolver) = resolver {
                builder = builder
                    .with_schema_resolver(resolver.clone())
                    .with_file_non_null_fill_ids(&part.non_null_fill_ids);
            }
            if !disable_topk {
                builder = builder.with_topk(self.topk.as_ref().as_ref());
            }

            let reader =
                Arc::new(builder.build_row_group_reader(self.source_type, need_row_number)?);
            self.last_file_reader = Some((part.non_null_fill_ids.clone(), reader.clone()));
            reader
        };

        let deletes = match delete_files {
            Some(delete_files) => Some(
                reader
                    .load_deletes(
                        &meta,
                        part.file.as_str(),
                        &part.non_null_fill_ids,
                        delete_files,
                    )
                    .await?,
            ),
            None => None,
        };
        let runtime_pruner = match resolved_runtime_pruner {
            Some(pruner) => pruner,
            None => match &self.row_group_pruner {
                Some(pruner) => pruner.runtime_stats_pruner().await?,
                None => None,
            },
        };
        let runtime_filter = match &self.row_group_pruner {
            Some(pruner) if pruner.has_runtime_filters() => {
                if let Some((_, cached)) = self
                    .last_runtime_filter
                    .as_ref()
                    .filter(|(desc, _)| same_read_schema(desc, &schema_desc))
                {
                    cached.clone()
                } else {
                    let read_schema = reader.schema_resolver().map(|r| r.read_schema());
                    let built = ParquetRuntimeFilter::try_build(
                        &self.ctx,
                        pruner.scan_id(),
                        &self.table_schema,
                        self.push_downs.as_ref(),
                        &schema_desc,
                        reader.arrow_schema(),
                        read_schema.as_deref(),
                    )?;
                    if pruner.all_runtime_filters_ready() {
                        self.last_runtime_filter = Some((schema_desc.clone(), built.clone()));
                    }
                    built
                }
            }
            _ => None,
        };

        let row_lineage = FileRowLineageDescriptor::try_create(
            self.lineage_request,
            file_schema,
            part.first_row_id,
            part.data_sequence_number,
        )?
        .map(Arc::new);

        Ok(OpenedFile {
            location: part.file.clone(),
            compressed_size: part.compressed_size,
            file_meta: part.meta.clone(),
            bucket_option: part.bucket_option,
            row_id_file_index: self.has_row_id.then_some(part.row_id_file_index).flatten(),
            row_lineage,
            parquet_meta: meta,
            inline_bytes,
            schema_desc,
            reader,
            deletes,
            runtime_pruner,
            runtime_filter,
        })
    }

    fn plan_or_finish_prune_file(&mut self, file: OpenedFile, guard: OpenGuard) {
        let row_groups = file.parquet_meta.row_groups();
        let mut keeps = match &self.row_group_pruner {
            Some(pruner) => pruner.prune(
                &file.schema_desc,
                row_groups,
                file.runtime_pruner.as_deref(),
            ),
            None => vec![true; row_groups.len()],
        };
        if let Some((bucket, bucket_num)) = file.bucket_option {
            for (idx, keep) in keeps.iter_mut().enumerate() {
                if idx % bucket_num != bucket {
                    *keep = false;
                }
            }
        }

        if keeps.iter().any(|&k| k)
            && let Some(pruner) = &self.row_group_pruner
            && let Some(bloom_plan) = pruner.plan_bloom_fetch(
                &file.schema_desc,
                row_groups,
                &keeps,
                (file.compressed_size > 0).then_some(file.compressed_size),
            )
        {
            if let Some(inline) = &file.inline_bytes
                && bloom_plan
                    .ranges
                    .iter()
                    .all(|r| r.end <= inline.len() as u64)
            {
                let slices: Vec<Bytes> = bloom_plan
                    .ranges
                    .iter()
                    .map(|r| inline.slice(r.start as usize..r.end as usize))
                    .collect();
                pruner.evaluate_bloom_fetched(row_groups, &bloom_plan, &slices, &mut keeps);
            } else {
                self.state = State::FetchBloom {
                    file,
                    keeps,
                    bloom_plan,
                    guard,
                };
                return;
            }
        }

        guard.push(self.build_surviving_row_group_tasks(file, &keeps));
    }

    fn build_surviving_row_group_tasks(
        &self,
        file: OpenedFile,
        keeps: &[bool],
    ) -> Vec<RowGroupTask> {
        let OpenedFile {
            location,
            compressed_size: _,
            file_meta,
            bucket_option: _,
            row_id_file_index,
            row_lineage,
            parquet_meta,
            inline_bytes,
            schema_desc,
            reader,
            mut deletes,
            runtime_pruner: _,
            runtime_filter,
        } = file;
        let row_groups = parquet_meta.row_groups();

        let mut start_row = 0;
        let mut tasks = Vec::with_capacity(row_groups.len());
        for (idx, rg) in row_groups.iter().enumerate() {
            let row_group_start = start_row;
            start_row += rg.num_rows() as u64;
            let deletes = deletes
                .as_mut()
                .map(|deletes| deletes.split_off(rg.num_rows() as usize));
            if !keeps.get(idx).copied().unwrap_or(false) {
                continue;
            }

            let sort_min_max = self.topk.as_ref().as_ref().and_then(|topk| {
                row_group_sort_min_max(&schema_desc, rg, topk, reader.schema_resolver())
            });
            let page_locations = parquet_meta
                .offset_index()
                .and_then(|oi| oi.get(idx))
                .filter(|cols| cols.len() == rg.num_columns())
                .map(|cols| {
                    cols.iter()
                        .map(|meta| meta.page_locations().iter().map(Into::into).collect())
                        .collect()
                });

            tasks.push(RowGroupTask {
                reader: reader.clone(),
                part: ParquetRowGroupPart {
                    location: location.clone(),
                    start_row: row_group_start,
                    meta: rg.clone(),
                    schema_index: 0,
                    uncompressed_size: rg.total_byte_size() as u64,
                    compressed_size: rg.compressed_size() as u64,
                    sort_min_max,
                    omit_filter: false,
                    page_locations,
                    selectors: None,
                },
                deletes,
                runtime_filter: runtime_filter.clone(),
                file_meta: file_meta.clone(),
                inline_bytes: inline_bytes.clone(),
                row_id_file_index,
                row_lineage: row_lineage.clone(),
            });
        }
        tasks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_attach_row_id_meta_enforces_31_bit_offset_bound() {
        let mut valid = RoaringTreemap::new();
        valid.insert(0);
        valid.insert(MAX_ROW_ID_OFFSET);
        assert!(attach_row_id_meta(DataBlock::new(vec![], 2), 7, valid).is_ok());

        let mut overflow = RoaringTreemap::new();
        overflow.insert(MAX_ROW_ID_OFFSET + 1);
        let err = attach_row_id_meta(DataBlock::new(vec![], 1), 7, overflow).unwrap_err();
        assert!(
            err.message().contains("31-bit offset limit"),
            "unexpected error: {err}"
        );
    }
}
