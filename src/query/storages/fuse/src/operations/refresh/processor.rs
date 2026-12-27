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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::StreamContext;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use log::info;
use parking_lot::Mutex;

use super::part::UnifiedRefreshPartInfo;
use super::part::VirtualRefreshMode;
use super::plan::RefreshPlanOptions;
use super::plan::plan_unified_refresh;
use crate::BlockReadResult;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReader;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnState;
use crate::operations::CommitSink;
use crate::operations::MutationGenerator;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::TableMutationAggregator;
use crate::operations::create_column_group_block_builder;
use crate::operations::ensure_legacy_block;
use crate::operations::rewritten_column_group;
use crate::operations::stored_column;
use crate::operations::table_index::IndexArtifact;
use crate::operations::table_index::IndexArtifactAssembler;
use crate::operations::table_index::IndexSpec;
use crate::operations::table_index::build_index_specs;
use crate::operations::virtual_column;
use crate::statistics::ClusterStatsState;

pub struct UnifiedRefreshPipelineParams {
    pub index_names: Vec<String>,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub total_blocks: usize,
    pub local_parts: Option<Arc<Mutex<VecDeque<PartInfoPtr>>>>,
}

struct RefreshSharedConfig {
    ctx: Arc<dyn TableContext>,
    table: FuseTable,
    base_reader: Arc<BlockReader>,
    stream_ctx: Option<StreamContext>,
    read_settings: ReadSettings,
    index_specs: Vec<Arc<IndexSpec>>,
    assembler: IndexArtifactAssembler,
    vc_fields: Vec<usize>,
    vc_template: Option<VirtualColumnBuilder>,
    params: UnifiedRefreshPipelineParams,
    processed: AtomicUsize,
}

struct BlockWork {
    part: UnifiedRefreshPartInfo,
    stored_indices: Vec<usize>,
    union_projection: Vec<usize>,
    read_projection: Vec<usize>,
    presampled_vc: Option<DataBlock>,
}

struct BuiltBlockArtifacts {
    part: UnifiedRefreshPartInfo,
    stored_block: Option<BlockSerialization>,
    index_artifacts: Vec<IndexArtifact>,
    virtual_state: Option<VirtualColumnState>,
}

#[allow(clippy::large_enum_variant)]
enum ProcessorState {
    Next,
    Read(BlockWork),
    Decode(BlockWork, Option<BlockReadResult>),
    Write(BuiltBlockArtifacts),
    Output(DataBlock),
}

struct UnifiedRefreshProcessor {
    output: Arc<OutputPort>,
    config: Arc<RefreshSharedConfig>,
    state: ProcessorState,
    readers: HashMap<Vec<usize>, Arc<BlockReader>>,
    builders: HashMap<Vec<usize>, BlockBuilder>,
}

pub(crate) fn project_columns(
    source: &DataBlock,
    source_projection: &[usize],
    target_columns: &[usize],
) -> Result<DataBlock> {
    let mut columns = Vec::with_capacity(target_columns.len());
    for field in target_columns {
        let offset = source_projection
            .binary_search(field)
            .map_err(|_| ErrorCode::Internal("Missing refresh projection"))?;
        columns.push(source.get_by_offset(offset).clone());
    }
    Ok(DataBlock::new(columns, source.num_rows()))
}

#[async_trait::async_trait]
impl Processor for UnifiedRefreshProcessor {
    fn name(&self) -> String {
        "UnifiedRefreshProcessor".into()
    }

    fn as_any(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        match std::mem::replace(&mut self.state, ProcessorState::Next) {
            ProcessorState::Output(block) => {
                self.output.push_data(Ok(block));
                Ok(Event::NeedConsume)
            }
            ProcessorState::Next => {
                let config = &self.config;
                let next_part = match &config.params.local_parts {
                    Some(queue) => queue.lock().pop_front(),
                    None => config.ctx.get_partition(),
                };
                let Some(part_ptr) = next_part else {
                    self.output.finish();
                    return Ok(Event::Finished);
                };
                let part = UnifiedRefreshPartInfo::from_part(&part_ptr)?.clone();
                if part.missing_indexes.iter().any(|&idx| {
                    config
                        .index_specs
                        .get(idx as usize)
                        .is_some_and(|spec| spec.index.index_type == TableIndexType::Ngram)
                }) {
                    ensure_legacy_block(&part.block_meta, "ngram index refresh")?;
                }

                let mut stored_indices = Vec::new();
                if part.has_stored() {
                    for (idx, field) in config
                        .base_reader
                        .original_schema
                        .fields()
                        .iter()
                        .enumerate()
                    {
                        let id = field.column_id();
                        if part.stored_target_column_ids.contains(&id)
                            || part.stored_coalesce_column_ids.contains(&id)
                            || (part.materialize_stream_origin
                                && stored_column::ORIGIN_IDS.contains(&id))
                        {
                            stored_indices.push(idx);
                        }
                    }
                }
                if !stored_indices.is_empty()
                    && let Entry::Vacant(entry) = self.builders.entry(stored_indices.clone())
                {
                    let builder = create_column_group_block_builder(
                        config.ctx.clone(),
                        &config.table,
                        &stored_indices,
                        config.params.table_meta_timestamps,
                        true,
                    )?;
                    entry.insert(builder);
                }

                let mut union_set: BTreeSet<usize> = stored_indices.iter().copied().collect();
                for &idx in &part.missing_indexes {
                    if let Some(spec) = config.index_specs.get(idx as usize) {
                        union_set.extend(spec.fields.iter().copied());
                    }
                }
                let build_vc = part.virtual_mode == VirtualRefreshMode::BuildSidecar;
                if build_vc {
                    union_set.extend(config.vc_fields.iter().copied());
                }
                let union_projection: Vec<usize> = union_set.into_iter().collect();

                let presampled = config
                    .params
                    .presampled_blocks
                    .lock()
                    .remove(&part.block_meta.location.0);
                let (read_projection, presampled_vc) = match presampled {
                    Some(vc_block) if union_projection == config.vc_fields => {
                        (Vec::new(), Some(vc_block))
                    }
                    Some(vc_block) if stored_indices.is_empty() && build_vc => {
                        let remaining = union_projection
                            .iter()
                            .copied()
                            .filter(|col| !config.vc_fields.contains(col))
                            .collect();
                        (remaining, Some(vc_block))
                    }
                    _ => (union_projection.clone(), None),
                };
                if !read_projection.is_empty()
                    && let Entry::Vacant(entry) = self.readers.entry(read_projection.clone())
                {
                    let projection = Projection::Columns(entry.key().clone());
                    entry.insert(config.base_reader.change_projection(projection)?);
                }

                let skip_io = read_projection.is_empty() && presampled_vc.is_some();
                let work = BlockWork {
                    part,
                    stored_indices,
                    union_projection,
                    read_projection,
                    presampled_vc,
                };
                if skip_io {
                    self.state = ProcessorState::Decode(work, None);
                    Ok(Event::Sync)
                } else {
                    self.state = ProcessorState::Read(work);
                    Ok(Event::Async)
                }
            }
            state @ (ProcessorState::Read(_) | ProcessorState::Write(_)) => {
                self.state = state;
                Ok(Event::Async)
            }
            state => {
                self.state = state;
                Ok(Event::Sync)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let ProcessorState::Decode(mut work, read_result) =
            std::mem::replace(&mut self.state, ProcessorState::Next)
        else {
            return Err(ErrorCode::Internal("Unexpected refresh sync state"));
        };
        let config = &self.config;
        let rows = work.part.block_meta.row_count as usize;
        let raw_block = match read_result {
            None => work
                .presampled_vc
                .take()
                .ok_or_else(|| ErrorCode::Internal("Missing presampled virtual-column block"))?,
            Some(result) => {
                let format = config.table.get_write_settings().storage_format;
                let files = work.part.block_meta.data_files();
                let chunks = result.columns_chunks()?;
                let decoded = self.readers[&work.read_projection]
                    .deserialize_files(rows, &files, chunks, &format)?;
                match work.presampled_vc.take() {
                    None => decoded,
                    Some(vc_block) => {
                        let mut columns = Vec::with_capacity(work.union_projection.len());
                        for field in &work.union_projection {
                            let column = match work.read_projection.binary_search(field) {
                                Ok(idx) => decoded.get_by_offset(idx).clone(),
                                Err(_) => {
                                    let idx =
                                        config.vc_fields.binary_search(field).map_err(|_| {
                                            ErrorCode::Internal("Missing virtual-column offset")
                                        })?;
                                    vc_block.get_by_offset(idx).clone()
                                }
                            };
                            columns.push(column);
                        }
                        DataBlock::new(columns, rows)
                    }
                }
            }
        };

        config
            .ctx
            .check_aborting()
            .map_err(|e| e.with_context("building unified refresh artifacts"))?;
        config.ctx.get_scan_progress().incr(&ProgressValues {
            rows: raw_block.num_rows(),
            bytes: raw_block.memory_size(),
        });

        let full_block = if work.part.materialize_stream_origin
            && !work.stored_indices.is_empty()
            && let Some(stream_ctx) = &config.stream_ctx
        {
            let num_cols = raw_block.num_columns();
            let meta = gen_mutation_stream_meta(None, &work.part.block_meta.location.0)?;
            let materialized = stream_ctx.apply(
                DataBlock::new(raw_block.columns()[num_cols - 3..].to_vec(), rows),
                &meta,
            )?;
            let mut columns = raw_block.columns().to_vec();
            columns.splice(num_cols - 3.., materialized.columns().iter().cloned());
            DataBlock::new(columns, rows)
        } else {
            raw_block
        };

        let stored_block = if work.stored_indices.is_empty() {
            None
        } else {
            let projected =
                project_columns(&full_block, &work.union_projection, &work.stored_indices)?;
            Some(
                self.builders[&work.stored_indices].build(projected, |data_block, _| {
                    Ok(ClusterStatsState {
                        data_block,
                        cluster_stats: None,
                        column_min_max: HashMap::new(),
                    })
                })?,
            )
        };
        let index_artifacts = if work.part.has_index() {
            config.assembler.build_for_block(
                &config.index_specs,
                &work.part.missing_indexes,
                &work.union_projection,
                &work.part.block_meta.location.0,
                &full_block,
            )?
        } else {
            Vec::new()
        };
        let vc_block = if work.part.virtual_mode == VirtualRefreshMode::BuildSidecar {
            Some(project_columns(
                &full_block,
                &work.union_projection,
                &config.vc_fields,
            )?)
        } else {
            None
        };
        drop(full_block);

        let virtual_state = match vc_block {
            Some(block) => {
                let template = config
                    .vc_template
                    .as_ref()
                    .ok_or_else(|| ErrorCode::Internal("Missing VirtualColumnBuilder"))?;
                Some(virtual_column::build_virtual_column_state(
                    template,
                    &config.params.segment_layouts,
                    work.part.index.segment_idx,
                    &config.table.get_write_settings(),
                    &work.part.block_meta.location,
                    config.table.meta_location_generator(),
                    Some(config.params.table_meta_timestamps),
                    block,
                )?)
            }
            None => None,
        };
        self.state = ProcessorState::Write(BuiltBlockArtifacts {
            part: work.part,
            stored_block,
            index_artifacts,
            virtual_state,
        });
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let config = &self.config;
        match std::mem::replace(&mut self.state, ProcessorState::Next) {
            ProcessorState::Read(work) => {
                let files = work.part.block_meta.data_files();
                let result = self.readers[&work.read_projection]
                    .read_files_by_merge_io(&config.read_settings, &files, &None)
                    .await?;
                self.state = ProcessorState::Decode(work, Some(result));
            }
            ProcessorState::Write(BuiltBlockArtifacts {
                part,
                stored_block,
                index_artifacts,
                virtual_state,
            }) => {
                let operator = config.table.get_operator();
                let had_stored = stored_block.is_some();
                let had_indexes = !index_artifacts.is_empty();
                let mut updated_meta = (*part.block_meta).clone();

                let write_stored = async {
                    let Some(serialized) = stored_block else {
                        return Ok::<_, ErrorCode>(None);
                    };
                    let written = BlockWriter::write_down(&operator, serialized).await?;
                    let bytes =
                        written.block_meta.file_size + written.block_meta.bloom_filter_index_size;
                    Ok(Some((rewritten_column_group(written), bytes)))
                };
                let write_indexes = async {
                    if index_artifacts.is_empty() {
                        Ok(0u64)
                    } else {
                        config
                            .assembler
                            .upload_and_apply_artifacts(&mut updated_meta, index_artifacts)
                            .await
                    }
                };
                let write_vc = async {
                    match (virtual_state, part.virtual_mode) {
                        (Some(state), _) => {
                            let size = state
                                .draft_virtual_block_meta
                                .virtual_columns
                                .as_ref()
                                .map_or(0, |vc| vc.virtual_column_size);
                            Ok::<_, ErrorCode>((
                                Some(
                                    virtual_column::write_virtual_column_sidecar(&operator, state)
                                        .await?,
                                ),
                                size,
                            ))
                        }
                        (None, VirtualRefreshMode::StampEmpty) => {
                            Ok((Some(DraftVirtualBlockMeta::empty_paths()), 0))
                        }
                        _ => Ok((None, 0)),
                    }
                };
                let (stored_res, index_bytes, (vc_draft, vc_bytes)) =
                    futures::try_join!(write_stored, write_indexes, write_vc)?;

                let written_bytes =
                    stored_res.as_ref().map_or(0, |(_, bytes)| *bytes) + index_bytes + vc_bytes;
                if written_bytes > 0 {
                    config.ctx.get_write_progress().incr(&ProgressValues {
                        rows: part.block_meta.row_count as usize,
                        bytes: written_bytes as usize,
                    });
                }

                let mut entries = Vec::with_capacity(2);
                let skip_empty =
                    !had_stored && part.block_meta.has_authoritative_empty_virtual_paths();
                let draft = vc_draft.filter(|d| !(d.is_authoritative_empty() && skip_empty));
                if had_indexes || draft.is_some() {
                    let extended = ExtendedBlockMeta {
                        block_meta: updated_meta,
                        draft_virtual_block_meta: draft,
                        column_hlls: None,
                        column_top_n: None,
                    };
                    entries.push(MutationLogEntry::ReplacedBlock {
                        index: part.index.clone(),
                        block_meta: Arc::new(extended),
                    });
                }
                if let Some((column_group, _)) = stored_res {
                    entries.push(MutationLogEntry::AppendColumnGroup {
                        index: part.index,
                        column_group: Box::new(column_group),
                    });
                }

                let done = config.processed.fetch_add(1, Ordering::Relaxed) + 1;
                let total = config.params.total_blocks;
                if done == 1 || done == total || done.is_multiple_of(10) {
                    info!("Unified refresh block progress: {done}/{total}");
                }
                let logs = MutationLogs {
                    entries,
                    ..Default::default()
                };
                self.state = ProcessorState::Output(logs.into());
            }
            _ => return Err(ErrorCode::Internal("Unexpected refresh async state")),
        }
        Ok(())
    }
}

impl FuseTable {
    pub fn build_unified_refresh_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        params: UnifiedRefreshPipelineParams,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        let schema_with_stream = self.schema_with_stream();
        let change_tracking = self.change_tracking_enabled();
        let needs_stored_fallback = change_tracking
            || schema_with_stream
                .fields()
                .iter()
                .any(|field| stored_column::stored_sql(field).is_some());
        let projection = Projection::Columns((0..schema_with_stream.num_fields()).collect());
        let base_reader = BlockReader::create_with_stored_fallback(
            ctx.clone(),
            self.file_owner(),
            self.get_operator(),
            schema_with_stream.clone(),
            projection,
            CachePolicy::READ_ONLY,
            needs_stored_fallback,
        )?;
        let stream_ctx = if change_tracking {
            let tail = TableSchema::new(
                schema_with_stream.fields()[schema_with_stream.num_fields() - 3..].to_vec(),
            );
            let func_ctx = ctx.get_function_context()?;
            Some(StreamContext::try_create_with_input_schema(
                func_ctx,
                &tail,
                self.get_table_info().ident.seq,
                false,
                false,
            )?)
        } else {
            None
        };
        let index_specs = if params.index_names.is_empty() {
            Vec::new()
        } else {
            build_index_specs(self, &params.index_names, true)?
        };
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let assembler = IndexArtifactAssembler::create(
            ctx.clone(),
            self,
            read_settings,
            params.table_meta_timestamps,
        );
        let (vc_source, vc_fields) = virtual_column::virtual_column_source_fields(&self.schema());
        let vc_template = if !vc_fields.is_empty() && self.enable_virtual_column() {
            Some(VirtualColumnBuilder::try_create(
                vc_source,
                self.virtual_column_layout_policy(),
            )?)
        } else {
            None
        };
        let threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(params.total_blocks)
            .max(1);
        let config = Arc::new(RefreshSharedConfig {
            read_settings,
            ctx,
            table: self.clone(),
            base_reader,
            stream_ctx,
            index_specs,
            assembler,
            vc_fields,
            vc_template,
            params,
            processed: AtomicUsize::new(0),
        });
        pipeline.add_source(
            |output| {
                Ok(ProcessorPtr::create(Box::new(UnifiedRefreshProcessor {
                    output,
                    config: config.clone(),
                    state: ProcessorState::Next,
                    readers: HashMap::new(),
                    builders: HashMap::new(),
                })))
            },
            threads,
        )
    }

    #[async_backtrace::framed]
    pub async fn do_refresh_indexes(
        &self,
        ctx: Arc<dyn TableContext>,
        index_names: &[String],
        segment_locs: Option<Vec<Location>>,
        pipeline: &mut Pipeline,
    ) -> Result<u64> {
        self.check_mutable_for_maintenance()?;
        if index_names.is_empty() || segment_locs.as_ref().is_some_and(Vec::is_empty) {
            return Ok(0);
        }
        let filter = RefreshComponentFilter::Indexes {
            names: index_names.to_vec(),
            expected_type: None,
        };
        let options = RefreshPlanOptions {
            segment_locs,
            ..Default::default()
        };
        let Some(planned) = plan_unified_refresh(ctx.clone(), self, &filter, options)
            .await?
            .plan
        else {
            return Ok(0);
        };

        let block_count = planned.parts.len();
        let timestamps = planned.table_meta_timestamps;
        let active_index_names = planned
            .active_indexes
            .iter()
            .map(|index| index.name.clone())
            .collect();
        let queue: VecDeque<_> = planned.parts.partitions.into_iter().collect();
        let params = UnifiedRefreshPipelineParams {
            index_names: active_index_names,
            segment_layouts: planned.segment_layouts,
            presampled_blocks: planned.presampled_blocks,
            table_meta_timestamps: timestamps,
            total_blocks: block_count,
            local_parts: Some(Arc::new(Mutex::new(queue))),
        };
        self.build_unified_refresh_pipeline(ctx.clone(), params, pipeline)?;
        pipeline.try_resize(1)?;
        let segments = planned.snapshot.segments.clone();
        pipeline.add_async_accumulating_transformer(|| {
            TableMutationAggregator::create(
                self,
                ctx.clone(),
                segments.clone(),
                Default::default(),
                vec![],
                Statistics::default(),
                MutationKind::Refresh,
                timestamps,
            )
        });
        let generator = MutationGenerator::new(Some(planned.snapshot), MutationKind::Refresh)
            .with_expected_indexes(planned.active_indexes);
        pipeline.add_sink(|input| {
            CommitSink::try_create(
                self,
                ctx.clone(),
                None,
                Default::default(),
                generator.clone(),
                input,
                None,
                None,
                timestamps,
                false,
                None,
            )
        })?;
        Ok(block_count as u64)
    }
}
