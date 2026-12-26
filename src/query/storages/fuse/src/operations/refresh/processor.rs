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
use databend_common_catalog::plan;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression as expr;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_metrics::storage::metrics_inc_refresh_blocks;
use databend_common_metrics::storage::metrics_inc_refresh_read_bytes;
use databend_common_metrics::storage::metrics_inc_refresh_write_bytes;
use databend_common_pipeline::core as pipe;
use databend_common_sql as sql;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use log::debug;
use log::info;
use opendal::Operator;
use parking_lot::Mutex;

use crate::BlockReadResult;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnState;
use crate::io::WriteSettings;
use crate::operations;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::ensure_legacy_block;
use crate::operations::refresh::part::UnifiedRefreshPartInfo;
use crate::operations::refresh::part::VirtualRefreshMode;
use crate::operations::stored_column::ORIGIN_IDS;
use crate::operations::stored_column::stored_sql;
use crate::operations::table_index::BuiltSpatialIndex;
use crate::operations::table_index::IndexArtifact;
use crate::operations::table_index::IndexArtifactAssembler;
use crate::operations::table_index::IndexSpec;
use crate::operations::table_index::LoadedRetainedBloom;
use crate::operations::table_index::LoadedRetainedSpatial;
use crate::operations::table_index::build_index_artifacts_for_block;
use crate::operations::table_index::build_index_specs;
use crate::operations::virtual_column::build_virtual_column_state;
use crate::operations::virtual_column::virtual_column_source_fields;
use crate::operations::virtual_column::write_virtual_column_sidecar;
use crate::statistics::ClusterStatsState;

const PROGRESS_LOG_STEP: usize = 10;

pub struct UnifiedRefreshPipelineParams {
    pub index_names: Vec<String>,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub total_blocks: usize,
    /// Optional isolated partition queue for local post-write hooks (`do_refresh_indexes`)
    /// so they never disturb `TableContext::get_partition()`.
    pub local_parts: Option<Arc<Mutex<VecDeque<plan::PartInfoPtr>>>>,
}

struct UnifiedRefreshCfg {
    ctx: Arc<dyn TableContext>,
    table: FuseTable,
    operator: Operator,
    locations: TableMetaLocationGenerator,
    base_reader: Arc<io::BlockReader>,
    stream_ctx: Option<sql::StreamContext>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    write_settings: WriteSettings,
    table_meta_timestamps: TableMetaTimestamps,
    index_specs: Arc<Vec<Arc<IndexSpec>>>,
    index_assembler: IndexArtifactAssembler,
    virtual_field_indices: Vec<usize>,
    vc_builder_template: Option<VirtualColumnBuilder>,
    segment_layouts: Arc<HashMap<usize, Arc<VirtualColumnLayout>>>,
    presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    local_parts: Option<Arc<Mutex<VecDeque<plan::PartInfoPtr>>>>,
    processed: AtomicUsize,
    total_blocks: usize,
}

struct PreparedWork {
    part: UnifiedRefreshPartInfo,
    stored_out_idx: Vec<usize>,
    union_proj: Vec<usize>,
    read_proj: Vec<usize>,
    presampled_vc: Option<DataBlock>,
}

struct BuiltPayload {
    part: UnifiedRefreshPartInfo,
    stored_ser: Option<io::BlockSerialization>,
    index_artifacts: Vec<IndexArtifact>,
    vc_state: Option<VirtualColumnState>,
}

#[allow(clippy::large_enum_variant)]
enum ProcessorState {
    Next,
    Read(PreparedWork),
    BuildRaw(PreparedWork, BlockReadResult),
    BuildPreDecoded(PreparedWork, DataBlock),
    LoadRetainedIndexes {
        payload: BuiltPayload,
        blooms: Vec<BloomIndex>,
        spatials: Vec<BuiltSpatialIndex>,
    },
    EncodeMergedIndexes {
        payload: BuiltPayload,
        loaded_bloom: Option<(LoadedRetainedBloom, Vec<BloomIndex>)>,
        loaded_spatial: Option<(LoadedRetainedSpatial, Vec<BuiltSpatialIndex>)>,
    },
    Write(BuiltPayload),
    Out(DataBlock),
}

struct UnifiedRefreshProcessor {
    output: Arc<pipe::OutputPort>,
    cfg: Arc<UnifiedRefreshCfg>,
    state: ProcessorState,
    reader_cache: HashMap<Vec<usize>, Arc<io::BlockReader>>,
    stored_builder_cache: HashMap<Vec<usize>, io::BlockBuilder>,
}

impl UnifiedRefreshProcessor {
    fn prepare_work(&mut self, p: &plan::PartInfoPtr) -> Result<PreparedWork> {
        let cfg = &self.cfg;
        let part = UnifiedRefreshPartInfo::from_part(p)?.clone();

        if part.missing_indexes.iter().any(|&i| {
            cfg.index_specs
                .get(i as usize)
                .is_some_and(|s| s.index.index_type == TableIndexType::Ngram)
        }) {
            ensure_legacy_block(&part.block_meta, "ngram index refresh")?;
        }

        let stored_out_idx: Vec<usize> = if part.stored_target_column_ids.is_empty() {
            Vec::new()
        } else {
            cfg.base_reader
                .original_schema
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(i, f)| {
                    let id = f.column_id();
                    (part.stored_target_column_ids.contains(&id)
                        || part.stored_coalesce_column_ids.contains(&id)
                        || (part.materialize_stream_origin && ORIGIN_IDS.contains(&id)))
                    .then_some(i)
                })
                .collect()
        };

        if !stored_out_idx.is_empty()
            && let Entry::Vacant(e) = self.stored_builder_cache.entry(stored_out_idx.clone())
        {
            let mut s = operations::TransformSerializeBlock::try_create_for_column_group(
                cfg.ctx.clone(),
                pipe::InputPort::create(),
                pipe::OutputPort::create(),
                &cfg.table,
                e.key(),
                cfg.table_meta_timestamps,
            )?;
            s.block_builder.serialize_hll = true;
            e.insert(s.block_builder);
        }

        let mut union_set: BTreeSet<usize> = stored_out_idx.iter().copied().collect();
        for &spec_idx in &part.missing_indexes {
            if let Some(spec) = cfg.index_specs.get(spec_idx as usize) {
                union_set.extend(spec.fields.iter().copied());
            }
        }
        if part.virtual_mode == VirtualRefreshMode::BuildSidecar {
            union_set.extend(cfg.virtual_field_indices.iter().copied());
        }
        let union_proj: Vec<usize> = union_set.into_iter().collect();

        // Reuse presampled Variant columns without re-reading them from S3:
        // - Exact match (`union_proj == virtual_field_indices`): 0 S3 reads (`BuildPreDecoded`).
        // - Partial match (`stored_out_idx.is_empty()` & VC active): read only non-Variant columns
        //   from S3 (`read_proj = union_proj \ virtual_field_indices`) and splice in `presampled_vc`.
        let mut presampled = cfg
            .presampled_blocks
            .lock()
            .remove(&part.block_meta.location.0);
        let (read_proj, presampled_vc) = match presampled.take() {
            Some(vc_block) if union_proj == cfg.virtual_field_indices => {
                (Vec::new(), Some(vc_block))
            }
            Some(vc_block)
                if stored_out_idx.is_empty()
                    && part.virtual_mode == VirtualRefreshMode::BuildSidecar =>
            {
                let rem: Vec<usize> = union_proj
                    .iter()
                    .copied()
                    .filter(|col| !cfg.virtual_field_indices.contains(col))
                    .collect();
                (rem, Some(vc_block))
            }
            _ => (union_proj.clone(), None),
        };

        if !read_proj.is_empty()
            && let Entry::Vacant(e) = self.reader_cache.entry(read_proj.clone())
        {
            let r = cfg
                .base_reader
                .change_projection(plan::Projection::Columns(e.key().clone()))?;
            e.insert(r);
        }

        Ok(PreparedWork {
            part,
            stored_out_idx,
            union_proj,
            read_proj,
            presampled_vc,
        })
    }

    fn build_from_decoded(&self, w: PreparedWork, raw_block: DataBlock) -> Result<BuiltPayload> {
        let cfg = &self.cfg;
        cfg.ctx
            .check_aborting()
            .map_err(|e| e.with_context("building unified refresh artifacts"))?;

        let rows = w.part.block_meta.row_count as usize;
        cfg.ctx.get_scan_progress().incr(&ProgressValues {
            rows: raw_block.num_rows(),
            bytes: raw_block.memory_size(),
        });

        // Materialize stream origin columns if change tracking requires them for `_cg/`.
        let full_block = if w.part.materialize_stream_origin
            && !w.stored_out_idx.is_empty()
            && let Some(sc) = &cfg.stream_ctx
        {
            let n = raw_block.num_columns();
            let meta = plan::gen_mutation_stream_meta(None, &w.part.block_meta.location.0)?;
            let tail = DataBlock::new(raw_block.columns()[n - 3..].to_vec(), rows);
            let mat = sc.apply(tail, &meta)?;
            let mut cols = raw_block.columns().to_vec();
            cols.splice(n - 3.., mat.columns().iter().cloned());
            DataBlock::new(cols, rows)
        } else {
            raw_block
        };

        // 1. Build Stored Column Group serialization (`_cg/`).
        let stored_ser = if !w.stored_out_idx.is_empty() {
            let cols =
                w.stored_out_idx
                    .iter()
                    .map(|field| {
                        let offset = w.union_proj.binary_search(field).map_err(|_| {
                            ErrorCode::Internal("Missing stored refresh projection")
                        })?;
                        Ok(full_block.get_by_offset(offset).clone())
                    })
                    .collect::<Result<Vec<_>>>()?;
            let stored_block = DataBlock::new(cols, full_block.num_rows());
            let builder = &self.stored_builder_cache[&w.stored_out_idx];
            Some(builder.build(stored_block, |data_block, _| {
                Ok(ClusterStatsState {
                    data_block,
                    cluster_stats: None,
                    column_min_max: HashMap::new(),
                })
            })?)
        } else {
            None
        };

        // 2. Build all missing Table Index artifacts (`Inverted`, `Vector`, `Ngram`, `Spatial`).
        let index_artifacts = if !w.part.missing_indexes.is_empty() {
            build_index_artifacts_for_block(
                &cfg.ctx,
                &cfg.index_specs,
                &w.part.missing_indexes,
                &w.union_proj,
                &w.part.block_meta.location.0,
                &full_block,
                &cfg.operator,
                &cfg.locations,
                cfg.table_meta_timestamps,
            )?
        } else {
            Vec::new()
        };

        // 3. Extract Variant slice, release `full_block`, and build Virtual Column `_vb_v2` sidecar.
        let vc_block = if w.part.virtual_mode == VirtualRefreshMode::BuildSidecar {
            let cols =
                cfg.virtual_field_indices
                    .iter()
                    .map(|field| {
                        let offset = w.union_proj.binary_search(field).map_err(|_| {
                            ErrorCode::Internal("Missing virtual refresh projection")
                        })?;
                        Ok(full_block.get_by_offset(offset).clone())
                    })
                    .collect::<Result<Vec<_>>>()?;
            Some(DataBlock::new(cols, full_block.num_rows()))
        } else {
            None
        };
        drop(full_block);

        let vc_state = if let Some(vc_block) = vc_block {
            let template = cfg
                .vc_builder_template
                .as_ref()
                .ok_or_else(|| ErrorCode::Internal("Missing VirtualColumnBuilder template"))?;
            Some(build_virtual_column_state(
                template,
                &cfg.segment_layouts,
                w.part.index.segment_idx,
                &cfg.write_settings,
                &w.part.block_meta.location,
                &cfg.locations,
                Some(cfg.table_meta_timestamps),
                vc_block,
            )?)
        } else {
            None
        };

        Ok(BuiltPayload {
            part: w.part,
            stored_ser,
            index_artifacts,
            vc_state,
        })
    }

    fn route_after_cpu_build(mut payload: BuiltPayload) -> ProcessorState {
        let mut blooms = Vec::new();
        let mut spatials = Vec::new();
        let mut others = Vec::with_capacity(payload.index_artifacts.len());
        for art in payload.index_artifacts {
            match art {
                IndexArtifact::Bloom(b) => blooms.push(b),
                IndexArtifact::Spatial(s) => spatials.push(s),
                other => others.push(other),
            }
        }
        payload.index_artifacts = others;
        if blooms.is_empty() && spatials.is_empty() {
            ProcessorState::Write(payload)
        } else {
            ProcessorState::LoadRetainedIndexes {
                payload,
                blooms,
                spatials,
            }
        }
    }
}

#[async_trait::async_trait]
impl pipe::Processor for UnifiedRefreshProcessor {
    fn name(&self) -> String {
        "UnifiedRefreshProcessor".to_string()
    }

    fn as_any(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn event(&mut self) -> Result<pipe::Event> {
        if self.output.is_finished() {
            return Ok(pipe::Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(pipe::Event::NeedConsume);
        }
        match std::mem::replace(&mut self.state, ProcessorState::Next) {
            ProcessorState::Out(b) => {
                self.output.push_data(Ok(b));
                Ok(pipe::Event::NeedConsume)
            }
            ProcessorState::Next => {
                let next_part = match &self.cfg.local_parts {
                    Some(q) => q.lock().pop_front(),
                    None => self.cfg.ctx.get_partition(),
                };
                match next_part {
                    Some(p) => {
                        let mut work = self.prepare_work(&p)?;
                        if work.read_proj.is_empty()
                            && let Some(block) = work.presampled_vc.take()
                        {
                            self.state = ProcessorState::BuildPreDecoded(work, block);
                            Ok(pipe::Event::Sync)
                        } else {
                            self.state = ProcessorState::Read(work);
                            Ok(pipe::Event::Async)
                        }
                    }
                    None => {
                        self.output.finish();
                        Ok(pipe::Event::Finished)
                    }
                }
            }
            s @ (ProcessorState::Read(_)
            | ProcessorState::LoadRetainedIndexes { .. }
            | ProcessorState::Write(_)) => {
                self.state = s;
                Ok(pipe::Event::Async)
            }
            s @ (ProcessorState::BuildRaw(..)
            | ProcessorState::BuildPreDecoded(..)
            | ProcessorState::EncodeMergedIndexes { .. }) => {
                self.state = s;
                Ok(pipe::Event::Sync)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, ProcessorState::Next) {
            ProcessorState::BuildRaw(mut w, res) => {
                let rows = w.part.block_meta.row_count as usize;
                let reader = &self.reader_cache[&w.read_proj];
                let decoded = reader.deserialize_files(
                    rows,
                    &w.part.block_meta.data_files(),
                    res.columns_chunks()?,
                    &self.cfg.storage_format,
                )?;
                let raw_block = if let Some(vc_block) = w.presampled_vc.take() {
                    let mut cols = Vec::with_capacity(w.union_proj.len());
                    for field in &w.union_proj {
                        if let Ok(pos) = w.read_proj.binary_search(field) {
                            cols.push(decoded.get_by_offset(pos).clone());
                        } else {
                            let vc_pos = self
                                .cfg
                                .virtual_field_indices
                                .binary_search(field)
                                .map_err(|_| {
                                    ErrorCode::Internal("Missing presampled virtual column offset")
                                })?;
                            cols.push(vc_block.get_by_offset(vc_pos).clone());
                        }
                    }
                    DataBlock::new(cols, rows)
                } else {
                    decoded
                };
                self.state = Self::route_after_cpu_build(self.build_from_decoded(w, raw_block)?);
            }
            ProcessorState::BuildPreDecoded(w, pre_block) => {
                self.state = Self::route_after_cpu_build(self.build_from_decoded(w, pre_block)?);
            }
            ProcessorState::EncodeMergedIndexes {
                mut payload,
                loaded_bloom,
                loaded_spatial,
            } => {
                if let Some((loaded, blooms)) = loaded_bloom {
                    let prepared = self
                        .cfg
                        .index_assembler
                        .encode_merged_bloom(loaded, blooms)?;
                    payload
                        .index_artifacts
                        .push(IndexArtifact::PreparedBloom(prepared));
                }
                if let Some((loaded, spatials)) = loaded_spatial {
                    let prepared = self.cfg.index_assembler.encode_merged_spatial(
                        &payload.part.block_meta,
                        loaded,
                        spatials,
                    )?;
                    payload
                        .index_artifacts
                        .push(IndexArtifact::PreparedSpatial(prepared));
                }
                self.state = ProcessorState::Write(payload);
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "Unexpected UnifiedRefreshProcessor sync state",
                ));
            }
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let cfg = &self.cfg;
        match std::mem::replace(&mut self.state, ProcessorState::Next) {
            ProcessorState::Read(w) => {
                let reader = self.reader_cache[&w.read_proj].clone();
                let res = reader
                    .read_files_by_merge_io(
                        &cfg.read_settings,
                        &w.part.block_meta.data_files(),
                        &None,
                    )
                    .await?;
                let compressed_bytes: u64 = res
                    .columns_chunks()?
                    .values()
                    .map(|item| match item {
                        io::read::DataItem::RawData(buf) => buf.len() as u64,
                        io::read::DataItem::ColumnArray(_) => 0,
                    })
                    .sum();
                metrics_inc_refresh_read_bytes(compressed_bytes);
                self.state = ProcessorState::BuildRaw(w, res);
            }
            ProcessorState::LoadRetainedIndexes {
                payload,
                blooms,
                spatials,
            } => {
                let assembler = &cfg.index_assembler;
                let bm = &payload.part.block_meta;
                let bloom_fut = async {
                    if blooms.is_empty() {
                        Ok::<_, ErrorCode>(None)
                    } else {
                        let loaded = assembler.load_retained_bloom(bm, &blooms).await?;
                        Ok(Some((loaded, blooms)))
                    }
                };
                let spatial_fut = async {
                    if spatials.is_empty() {
                        Ok::<_, ErrorCode>(None)
                    } else {
                        let loaded = assembler.load_retained_spatial(bm, &spatials).await?;
                        Ok(Some((loaded, spatials)))
                    }
                };
                let (loaded_bloom, loaded_spatial) = futures::try_join!(bloom_fut, spatial_fut)?;
                self.state = ProcessorState::EncodeMergedIndexes {
                    payload,
                    loaded_bloom,
                    loaded_spatial,
                };
            }
            ProcessorState::Write(payload) => {
                let BuiltPayload {
                    part,
                    stored_ser,
                    index_artifacts,
                    vc_state,
                } = payload;

                let had_stored = stored_ser.is_some();
                let had_indexes = !index_artifacts.is_empty();
                let had_vc =
                    vc_state.is_some() || part.virtual_mode == VirtualRefreshMode::StampEmpty;

                let mut updated_bm = (*part.block_meta).clone();
                let assembler = &cfg.index_assembler;
                let operator = &cfg.operator;

                let stored_fut = async {
                    match stored_ser {
                        Some(ser) => {
                            let written = io::BlockWriter::write_down(operator, ser).await?;
                            let bytes = written.block_meta.file_size
                                + written.block_meta.bloom_filter_index_size;
                            Ok::<_, ErrorCode>(Some((
                                operations::rewritten_column_group(written),
                                bytes,
                            )))
                        }
                        None => Ok(None),
                    }
                };
                let index_fut = async {
                    if index_artifacts.is_empty() {
                        Ok::<_, ErrorCode>(0u64)
                    } else {
                        assembler
                            .upload_and_apply_artifacts(&mut updated_bm, index_artifacts)
                            .await
                    }
                };
                let vc_fut = async {
                    match vc_state {
                        Some(state) => {
                            let size = state
                                .draft_virtual_block_meta
                                .virtual_columns
                                .as_ref()
                                .map_or(0, |vc| vc.virtual_column_size);
                            let draft = write_virtual_column_sidecar(operator, state).await?;
                            Ok::<_, ErrorCode>((Some(draft), size))
                        }
                        None if part.virtual_mode == VirtualRefreshMode::StampEmpty => {
                            Ok((Some(DraftVirtualBlockMeta::empty_paths()), 0u64))
                        }
                        None => Ok((None, 0u64)),
                    }
                };

                let (stored_res, idx_bytes, (vc_draft, vc_bytes)) =
                    futures::try_join!(stored_fut, index_fut, vc_fut)?;

                let stored_bytes = stored_res.as_ref().map_or(0, |(_, b)| *b);
                let total_written_bytes = stored_bytes + idx_bytes + vc_bytes;
                if total_written_bytes > 0 {
                    cfg.ctx.get_write_progress().incr(&ProgressValues {
                        rows: part.block_meta.row_count as usize,
                        bytes: total_written_bytes as usize,
                    });
                }

                if had_stored {
                    metrics_inc_refresh_blocks("stored_column", 1);
                    metrics_inc_refresh_write_bytes("stored_column", stored_bytes);
                }
                if had_indexes {
                    metrics_inc_refresh_blocks("table_index", 1);
                    metrics_inc_refresh_write_bytes("table_index", idx_bytes);
                }
                if had_vc {
                    metrics_inc_refresh_blocks("virtual_column", 1);
                    metrics_inc_refresh_write_bytes("virtual_column", vc_bytes);
                }
                if (u8::from(had_stored) + u8::from(had_indexes) + u8::from(had_vc)) > 1 {
                    metrics_inc_refresh_blocks("fused", 1);
                }

                let mut entries = Vec::with_capacity(2);
                let effective_vc_draft = vc_draft.filter(|draft| {
                    !(draft.is_authoritative_empty()
                        && !had_stored
                        && part.block_meta.has_authoritative_empty_virtual_paths())
                });
                if had_indexes || effective_vc_draft.is_some() {
                    entries.push(MutationLogEntry::ReplacedBlock {
                        index: part.index.clone(),
                        block_meta: Arc::new(ExtendedBlockMeta {
                            block_meta: updated_bm,
                            draft_virtual_block_meta: effective_vc_draft,
                            column_hlls: None,
                            column_top_n: None,
                        }),
                    });
                }
                if let Some((cg, _)) = stored_res {
                    entries.push(MutationLogEntry::AppendColumnGroup {
                        index: part.index,
                        column_group: Box::new(cg),
                    });
                }

                let done = cfg.processed.fetch_add(1, Ordering::Relaxed) + 1;
                if done == 1 || done == cfg.total_blocks || done.is_multiple_of(PROGRESS_LOG_STEP) {
                    info!(
                        "Unified refresh block progress: {done}/{}",
                        cfg.total_blocks
                    );
                } else {
                    debug!(
                        "Unified refresh block progress: {done}/{}",
                        cfg.total_blocks
                    );
                }

                self.state = ProcessorState::Out(
                    MutationLogs {
                        entries,
                        ..Default::default()
                    }
                    .into(),
                );
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "Unexpected UnifiedRefreshProcessor async state",
                ));
            }
        }
        Ok(())
    }
}

impl FuseTable {
    /// Builds the unified single-pass block refresh pipeline onto `pipeline`.
    pub fn build_unified_refresh_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        params: UnifiedRefreshPipelineParams,
        pipeline: &mut pipe::Pipeline,
    ) -> Result<()> {
        let schema_with_stream = self.schema_with_stream();
        let has_stored_cols = schema_with_stream
            .fields()
            .iter()
            .any(|f| stored_sql(f).is_some());
        let enable_stored_fallback = self.change_tracking_enabled() || has_stored_cols;
        let base_reader = io::BlockReader::create_with_stored_fallback(
            ctx.clone(),
            self.file_owner(),
            self.get_operator(),
            schema_with_stream.clone(),
            plan::Projection::Columns((0..schema_with_stream.num_fields()).collect()),
            CachePolicy::READ_ONLY,
            enable_stored_fallback,
        )?;

        let stream_ctx = self
            .change_tracking_enabled()
            .then(|| {
                let n = schema_with_stream.num_fields();
                let tail = expr::TableSchema::new(schema_with_stream.fields()[n - 3..].to_vec());
                let seq = self.get_table_info().ident.seq;
                sql::StreamContext::try_create_with_input_schema(
                    ctx.get_function_context()?,
                    &tail,
                    seq,
                    false,
                    false,
                )
            })
            .transpose()?;

        let index_specs = if params.index_names.is_empty() {
            Arc::new(Vec::new())
        } else {
            Arc::new(build_index_specs(self, &params.index_names, true)?)
        };

        let operator = self.get_operator();
        let locations = self.meta_location_generator().clone();
        let active_vector_versions = self
            .get_table_info()
            .meta
            .indexes
            .iter()
            .filter(|(_, index)| index.index_type == TableIndexType::Vector)
            .map(|(name, index)| (name.clone(), index.version.clone()))
            .collect();
        let index_assembler = IndexArtifactAssembler::create(
            ctx.clone(),
            operator.clone(),
            locations.clone(),
            params.table_meta_timestamps,
            active_vector_versions,
        );

        let (vc_source_schema, virtual_field_indices) =
            virtual_column_source_fields(&self.schema());
        let vc_builder_template = (!virtual_field_indices.is_empty()
            && self.enable_virtual_column())
        .then(|| {
            VirtualColumnBuilder::try_create(vc_source_schema, self.virtual_column_layout_policy())
        })
        .transpose()?;

        let write_settings = self.get_write_settings();
        let cfg = Arc::new(UnifiedRefreshCfg {
            read_settings: ReadSettings::from_ctx(&ctx)?,
            ctx: ctx.clone(),
            table: self.clone(),
            operator,
            locations,
            base_reader,
            stream_ctx,
            storage_format: write_settings.storage_format,
            write_settings,
            table_meta_timestamps: params.table_meta_timestamps,
            index_specs,
            index_assembler,
            virtual_field_indices,
            vc_builder_template,
            segment_layouts: Arc::new(params.segment_layouts),
            presampled_blocks: params.presampled_blocks,
            local_parts: params.local_parts,
            processed: AtomicUsize::new(0),
            total_blocks: params.total_blocks,
        });

        let threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(params.total_blocks)
            .max(1);
        pipeline.add_source(
            |output| {
                let processor = UnifiedRefreshProcessor {
                    output,
                    cfg: cfg.clone(),
                    state: ProcessorState::Next,
                    reader_cache: HashMap::new(),
                    stored_builder_cache: HashMap::new(),
                };
                Ok(pipe::ProcessorPtr::create(Box::new(processor)))
            },
            threads,
        )
    }
}
