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
use databend_common_catalog::plan::InternalColumnType;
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
use databend_storages_common_stage::add_internal_columns_with_meta;
use parquet::arrow::parquet_to_arrow_schema;

use crate::ParquetFileMeta;
use crate::ParquetFilePart;
use crate::ParquetPart;
use crate::ParquetReaderBuilder;
use crate::file_order::FileOrder;
use crate::meta::check_parquet_schema;
use crate::meta::read_metadata_async_cached;
use crate::parquet_part::DeleteTask;
use crate::parquet_reader::DataBlockIterator;
use crate::parquet_reader::ParquetWholeFileReader;
use crate::parquet_reader::RowGroupReader;
use crate::parquet_reader::cached_range_full_read;
use crate::parquet_reader::policy::ReadPolicyImpl;
use crate::partition::ParquetRowGroupPart;
use crate::read_schema::same_read_schema;
use crate::read_settings::ReadSettings;

enum State {
    Init,
    // Reader, start row, location
    ReadRowGroup {
        readers: VecDeque<(ReadPolicyImpl, u64)>,
        location: String,
        meta: ParquetFileMeta,
    },
    ReadFiles {
        // Compressed files are fetched concurrently, then decoded one at a time.
        buffers: VecDeque<(Bytes, String, ParquetFileMeta)>,
        reader: Option<SmallFileReader>,
    },
}

struct SmallFileReader {
    blocks: DataBlockIterator,
    path: String,
    meta: ParquetFileMeta,
    rows_start: u64,
    copy_status_registered: bool,
}

impl SmallFileReader {
    fn next_block(
        &mut self,
        internal_columns: &[InternalColumnType],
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
            internal_columns,
            self.path.clone(),
            &mut block,
            &mut self.rows_start,
            self.meta.content_key.as_deref(),
            self.meta.last_modified,
        );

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
    // same resolved physical schema, even when it differs from the catalog.
    last_file_reader: Option<Arc<RowGroupReader>>,
    whole_file_reader: Option<Arc<ParquetWholeFileReader>>,

    state: State,
    // If the source is used for a copy pipeline,
    // we should update copy status when reading small parquet files.
    // (Because we cannot collect copy status of small parquet files during `read_partition`).
    is_copy: bool,
    copy_status: Arc<CopyStatus>,
    /// Pushed-down topk sorter.
    topk_sorter: Option<TopKSorter>,

    internal_columns: Vec<InternalColumnType>,
    table_schema: TableSchemaRef,

    push_downs: Option<PushDownInfo>,
    topk: Arc<Option<TopK>>,
    op_registry: Arc<dyn OperatorRegistry>,
    /// COPY with `SORTED_BY_CLUSTER_KEY`: build blocks from consecutive rows of one file.
    file_order: Option<FileOrder>,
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

        Ok(ProcessorPtr::create(Box::new(Self {
            source_type,
            output,
            scan_progress,
            ctx,
            row_group_reader,
            last_file_reader: None,
            whole_file_reader: full_reader,
            generated_data: None,
            is_finished: false,
            state: State::Init,
            is_copy,
            copy_status,
            topk_sorter,
            internal_columns,
            table_schema,
            push_downs,
            topk,
            op_registry,
            file_order,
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
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        match self.generated_data.take() {
            None => match &self.state {
                State::Init => Ok(Event::Async),
                State::ReadRowGroup { .. } => Ok(Event::Sync),
                State::ReadFiles { .. } => Ok(Event::Sync),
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
            State::ReadRowGroup {
                readers: mut vs,
                location,
                meta,
            } => {
                if let Some((reader, start_row)) = vs.front_mut() {
                    if let Some(mut block) = reader.as_mut().read_block()? {
                        add_internal_columns_with_meta(
                            &self.internal_columns,
                            location.clone(),
                            &mut block,
                            start_row,
                            meta.content_key.as_deref(),
                            meta.last_modified,
                        );

                        if self.is_copy {
                            self.copy_status.add_chunk(location.as_str(), FileStatus {
                                num_rows_loaded: block.num_rows(),
                                error: None,
                            });
                        }
                        self.generated_data = match &mut self.file_order {
                            Some(file_order) => file_order.add(&location, block)?,
                            None => Some(block),
                        };
                    } else {
                        vs.pop_front();
                        if vs.is_empty()
                            && let Some(file_order) = &mut self.file_order
                        {
                            // The part holds the whole file: its last rows end here.
                            self.generated_data = file_order.finish_file()?;
                        }
                    }
                    self.state = State::ReadRowGroup {
                        readers: vs,
                        location,
                        meta,
                    };
                }
                // Else: The reader is finished. We should try to build another reader.
            }
            State::ReadFiles {
                mut buffers,
                mut reader,
            } => {
                loop {
                    if let Some(current) = reader.as_mut() {
                        if let Some(block) = current.next_block(
                            &self.internal_columns,
                            self.is_copy,
                            &self.copy_status,
                        )? {
                            self.generated_data = Some(block);
                            break;
                        }
                        reader = None;
                    }

                    let Some((buffer, path, meta)) = buffers.pop_front() else {
                        break;
                    };
                    let blocks = self
                        .whole_file_reader
                        .as_ref()
                        .unwrap()
                        .read_blocks_from_binary(buffer, &path)?;
                    reader = Some(SmallFileReader {
                        blocks,
                        path,
                        meta,
                        rows_start: 0,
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
            State::Init => {
                if let Some(part) = self.ctx.get_partition() {
                    match ParquetPart::from_part(&part)? {
                        // From Copy Table from Stage, we don't enable cache
                        ParquetPart::RowGroup(part) => {
                            if let Some(reader) = self
                                .row_group_reader
                                .create_read_policy(
                                    &ReadSettings::from_settings(&self.ctx.get_settings())?
                                        .with_enable_cache(!matches!(
                                            self.source_type,
                                            ParquetSourceType::StageTable
                                        )),
                                    part,
                                    &mut self.topk_sorter,
                                    None,
                                    &mut None,
                                )
                                .await?
                            {
                                self.state = State::ReadRowGroup {
                                    readers: vec![(reader, part.start_row)].into(),
                                    location: part.location.clone(),
                                    meta: ParquetFileMeta::default(),
                                };
                            }
                            // Else: keep in init state.
                        }
                        ParquetPart::SmallFiles(parts) => {
                            // read the small file on parallel
                            let mut handlers = Vec::with_capacity(parts.len());
                            for part in parts {
                                let (op, path) =
                                    self.row_group_reader.operator(part.file.as_str())?;
                                let meta = part.meta.clone();

                                handlers.push(async move {
                                    let bs = cached_range_full_read(
                                        &op,
                                        path,
                                        part.compressed_size as _,
                                        false,
                                    )
                                    .await?;
                                    Ok::<_, ErrorCode>((bs, path.to_owned(), meta))
                                });
                            }
                            let results = futures::future::try_join_all(handlers).await?;
                            self.state = State::ReadFiles {
                                buffers: results.into(),
                                reader: None,
                            };
                        }
                        ParquetPart::File(part) => {
                            if self.is_copy && self.file_order.is_some() {
                                // The part holds the whole file: list it in the COPY result
                                // even if it has no rows, as small files are.
                                self.copy_status.add_chunk(part.file.as_str(), FileStatus {
                                    num_rows_loaded: 0,
                                    error: None,
                                });
                            }
                            let readers = self.get_rows_readers(part, None).await?;
                            if !readers.is_empty() {
                                self.state = State::ReadRowGroup {
                                    readers,
                                    location: part.file.clone(),
                                    meta: part.meta.clone(),
                                };
                            }
                        }
                        ParquetPart::FileWithDeletes { inner, deletes } => {
                            let readers = self.get_rows_readers(inner, Some(deletes)).await?;
                            if !readers.is_empty() {
                                self.state = State::ReadRowGroup {
                                    readers,
                                    location: inner.file.clone(),
                                    meta: inner.meta.clone(),
                                };
                            }
                        }
                    }
                } else {
                    self.is_finished = true;
                }
            }
            _ => unreachable!(),
        }

        Ok(())
    }
}

impl ParquetSource {
    async fn get_rows_readers(
        &mut self,
        part: &ParquetFilePart,
        delete_files: Option<&[DeleteTask]>,
    ) -> Result<VecDeque<(ReadPolicyImpl, u64)>> {
        // Let's read the small file directly
        let (op, path) = self.row_group_reader.operator(part.file.as_str())?;
        // We should read the file with row group reader.
        let meta =
            read_metadata_async_cached(path, &op, Some(part.compressed_size), &part.dedup_key)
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
        } else if let Some(cached) = self
            .last_file_reader
            .as_ref()
            .filter(|reader| same_read_schema(reader.schema_desc(), &schema_desc))
        {
            cached.clone()
        } else {
            let read_options = ParquetReadOptions::default()
                .with_prune_row_groups(true)
                .with_prune_pages(false);

            let arrow_schema =
                parquet_to_arrow_schema(&schema_desc, None).map_err(ErrorCode::from_std_error)?;
            let need_row_number = self
                .internal_columns
                .contains(&InternalColumnType::FileRowNumber);
            // ArrowSchemaConverter chooses the writer's physical types (e.g. INT64 for
            // decimal(15,2)), which may differ from this file's physical types.
            // Keep the actual file descriptor when rebuilding the reader.
            let mut builder = ParquetReaderBuilder::create_with_parquet_schema(
                self.ctx.clone(),
                self.op_registry.clone(),
                self.table_schema.clone(),
                schema_desc,
                Some(arrow_schema),
                None,
                false,
            )
            .with_options(read_options)
            .with_push_downs(self.push_downs.as_ref());

            if let Some(resolver) = resolver {
                builder = builder.with_schema_resolver(resolver.clone());
            }
            if !need_row_number {
                builder = builder.with_topk(self.topk.as_ref().as_ref());
            }

            let reader =
                Arc::new(builder.build_row_group_reader(self.source_type, need_row_number)?);
            self.last_file_reader = Some(reader.clone());
            reader
        };

        let should_read = |rowgroup_idx: usize, bucket_option: Option<(usize, usize)>| -> bool {
            if let Some((bucket, bucket_num)) = bucket_option {
                return rowgroup_idx % bucket_num == bucket;
            }
            true
        };

        let mut start_row = 0;
        let mut readers = VecDeque::with_capacity(meta.num_row_groups());
        // Deleted files only belong to the same Parquet, so they only need to be loaded once
        let mut buf_delete_selection = None;
        let delete_info = delete_files.as_ref().map(|tasks| (meta.as_ref(), *tasks));

        for (rowgroup_idx, rg) in meta.row_groups().iter().enumerate() {
            let row_group_start = start_row;
            // filter by bucket option
            if !should_read(rowgroup_idx, part.bucket_option) {
                start_row += rg.num_rows() as u64;
                continue;
            }

            let part = ParquetRowGroupPart {
                location: part.file.clone(),
                start_row: row_group_start,
                meta: rg.clone(),
                schema_index: 0,
                uncompressed_size: rg.total_byte_size() as u64,
                compressed_size: rg.compressed_size() as u64,
                sort_min_max: None,
                omit_filter: false,
                page_locations: None,
                selectors: None,
            };

            let reader = reader
                .create_read_policy(
                    &ReadSettings::from_settings(&self.ctx.get_settings())?
                        .with_enable_cache(!from_stage_table),
                    &part,
                    &mut self.topk_sorter,
                    delete_info,
                    &mut buf_delete_selection,
                )
                .await?;

            if let Some(reader) = reader {
                readers.push_back((reader, part.start_row));
            }
            start_row += rg.num_rows() as u64;
        }
        Ok(readers)
    }
}
