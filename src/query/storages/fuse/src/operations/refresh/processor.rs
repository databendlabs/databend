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

use std::collections::hash_map::Entry;
use std::collections::*;
use std::sync::Arc;
use std::sync::atomic::*;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::*;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::*;
use databend_common_expression::*;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::core::*;
use databend_common_sql::StreamContext;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::*;
use log::info;
use parking_lot::Mutex;

use super::part::*;
use crate::BlockReadResult;
use crate::FuseTable;
use crate::io::*;
use crate::operations::stored_column;
use crate::operations::table_index::*;
use crate::operations::virtual_column as vc_ops;
use crate::operations::*;
use crate::statistics::ClusterStatsState;

pub struct UnifiedRefreshPipelineParams {
    pub index_names: Vec<String>,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub total_blocks: usize,
    pub local_parts: Option<Arc<Mutex<VecDeque<PartInfoPtr>>>>,
}

struct Cfg {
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

struct Work {
    part: UnifiedRefreshPartInfo,
    stored_idx: Vec<usize>,
    union_proj: Vec<usize>,
    read_proj: Vec<usize>,
    presampled_vc: Option<DataBlock>,
}

type Payload = (
    UnifiedRefreshPartInfo,
    Option<BlockSerialization>,
    Vec<IndexArtifact>,
    Option<VirtualColumnState>,
);

#[allow(clippy::large_enum_variant)]
enum State {
    Next,
    Read(Work),
    Decode(Work, Option<BlockReadResult>),
    Write(Payload),
    Out(DataBlock),
}

struct UnifiedRefreshProcessor {
    output: Arc<OutputPort>,
    cfg: Arc<Cfg>,
    state: State,
    readers: HashMap<Vec<usize>, Arc<BlockReader>>,
    builders: HashMap<Vec<usize>, BlockBuilder>,
}

fn project(src: &DataBlock, proj: &[usize], targets: &[usize]) -> Result<DataBlock> {
    let mut cols = Vec::with_capacity(targets.len());
    for f in targets {
        let i = proj
            .binary_search(f)
            .map_err(|_| ErrorCode::Internal("Missing projection"))?;
        cols.push(src.get_by_offset(i).clone());
    }
    Ok(DataBlock::new(cols, src.num_rows()))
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
        match std::mem::replace(&mut self.state, State::Next) {
            State::Out(b) => {
                self.output.push_data(Ok(b));
                Ok(Event::NeedConsume)
            }
            State::Next => {
                let cfg = &self.cfg;
                let next_part = match &cfg.params.local_parts {
                    Some(q) => q.lock().pop_front(),
                    None => cfg.ctx.get_partition(),
                };
                let Some(p) = next_part else {
                    self.output.finish();
                    return Ok(Event::Finished);
                };
                let part = UnifiedRefreshPartInfo::from_part(&p)?.clone();
                if part.missing_indexes.iter().any(|&i| {
                    cfg.index_specs
                        .get(i as usize)
                        .is_some_and(|s| s.index.index_type == TableIndexType::Ngram)
                }) {
                    ensure_legacy_block(&part.block_meta, "ngram index refresh")?;
                }
                let mut stored_idx = Vec::new();
                if part.has_stored() {
                    for (i, f) in cfg.base_reader.original_schema.fields().iter().enumerate() {
                        let id = f.column_id();
                        if part.stored_target_column_ids.contains(&id)
                            || part.stored_coalesce_column_ids.contains(&id)
                            || (part.materialize_stream_origin
                                && stored_column::ORIGIN_IDS.contains(&id))
                        {
                            stored_idx.push(i);
                        }
                    }
                }
                if !stored_idx.is_empty()
                    && let Entry::Vacant(e) = self.builders.entry(stored_idx.clone())
                {
                    let mut s = TransformSerializeBlock::try_create_for_column_group(
                        cfg.ctx.clone(),
                        InputPort::create(),
                        OutputPort::create(),
                        &cfg.table,
                        e.key(),
                        cfg.params.table_meta_timestamps,
                    )?;
                    s.block_builder.serialize_hll = true;
                    e.insert(s.block_builder);
                }

                let mut union_set: BTreeSet<usize> = stored_idx.iter().copied().collect();
                for &i in &part.missing_indexes {
                    if let Some(spec) = cfg.index_specs.get(i as usize) {
                        union_set.extend(spec.fields.iter().copied());
                    }
                }
                let build_vc = part.virtual_mode == VirtualRefreshMode::BuildSidecar;
                if build_vc {
                    union_set.extend(cfg.vc_fields.iter().copied());
                }
                let union_proj: Vec<usize> = union_set.into_iter().collect();

                let pre = cfg
                    .params
                    .presampled_blocks
                    .lock()
                    .remove(&part.block_meta.location.0);
                let (read_proj, presampled_vc) = match pre {
                    Some(vc) if union_proj == cfg.vc_fields => (Vec::new(), Some(vc)),
                    Some(vc) if stored_idx.is_empty() && build_vc => {
                        let rem = union_proj
                            .iter()
                            .copied()
                            .filter(|c| !cfg.vc_fields.contains(c))
                            .collect();
                        (rem, Some(vc))
                    }
                    _ => (union_proj.clone(), None),
                };
                if !read_proj.is_empty()
                    && let Entry::Vacant(e) = self.readers.entry(read_proj.clone())
                {
                    let proj = Projection::Columns(e.key().clone());
                    e.insert(cfg.base_reader.change_projection(proj)?);
                }
                let skip_io = read_proj.is_empty() && presampled_vc.is_some();
                let w = Work {
                    part,
                    stored_idx,
                    union_proj,
                    read_proj,
                    presampled_vc,
                };
                if skip_io {
                    self.state = State::Decode(w, None);
                    Ok(Event::Sync)
                } else {
                    self.state = State::Read(w);
                    Ok(Event::Async)
                }
            }
            s @ (State::Read(_) | State::Write(_)) => {
                self.state = s;
                Ok(Event::Async)
            }
            s => {
                self.state = s;
                Ok(Event::Sync)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let State::Decode(mut w, res_opt) = std::mem::replace(&mut self.state, State::Next) else {
            return Err(ErrorCode::Internal("Unexpected refresh sync state"));
        };
        let cfg = &self.cfg;
        let rows = w.part.block_meta.row_count as usize;
        let raw = match res_opt {
            None => w
                .presampled_vc
                .take()
                .ok_or_else(|| ErrorCode::Internal("Missing VC block"))?,
            Some(res) => {
                let fmt = cfg.table.get_write_settings().storage_format;
                let files = w.part.block_meta.data_files();
                let chunks = res.columns_chunks()?;
                let dec =
                    self.readers[&w.read_proj].deserialize_files(rows, &files, chunks, &fmt)?;
                match w.presampled_vc.take() {
                    None => dec,
                    Some(vc) => {
                        let mut cols = Vec::with_capacity(w.union_proj.len());
                        for f in &w.union_proj {
                            let c = match w.read_proj.binary_search(f) {
                                Ok(i) => dec.get_by_offset(i).clone(),
                                Err(_) => {
                                    let i = cfg
                                        .vc_fields
                                        .binary_search(f)
                                        .map_err(|_| ErrorCode::Internal("Missing VC offset"))?;
                                    vc.get_by_offset(i).clone()
                                }
                            };
                            cols.push(c);
                        }
                        DataBlock::new(cols, rows)
                    }
                }
            }
        };

        cfg.ctx
            .check_aborting()
            .map_err(|e| e.with_context("building unified refresh artifacts"))?;
        let pv = ProgressValues {
            rows: raw.num_rows(),
            bytes: raw.memory_size(),
        };
        cfg.ctx.get_scan_progress().incr(&pv);

        let full_block = if w.part.materialize_stream_origin
            && !w.stored_idx.is_empty()
            && let Some(sc) = &cfg.stream_ctx
        {
            let n = raw.num_columns();
            let meta = gen_mutation_stream_meta(None, &w.part.block_meta.location.0)?;
            let mat = sc.apply(DataBlock::new(raw.columns()[n - 3..].to_vec(), rows), &meta)?;
            let mut cols = raw.columns().to_vec();
            cols.splice(n - 3.., mat.columns().iter().cloned());
            DataBlock::new(cols, rows)
        } else {
            raw
        };

        let stored_ser = if w.stored_idx.is_empty() {
            None
        } else {
            let blk = project(&full_block, &w.union_proj, &w.stored_idx)?;
            Some(self.builders[&w.stored_idx].build(blk, |data_block, _| {
                Ok(ClusterStatsState {
                    data_block,
                    cluster_stats: None,
                    column_min_max: HashMap::new(),
                })
            })?)
        };
        let built = if w.part.has_index() {
            cfg.assembler.build_for_block(
                &cfg.index_specs,
                &w.part.missing_indexes,
                &w.union_proj,
                &w.part.block_meta.location.0,
                &full_block,
            )?
        } else {
            Vec::new()
        };
        let vc_blk = if w.part.virtual_mode == VirtualRefreshMode::BuildSidecar {
            Some(project(&full_block, &w.union_proj, &cfg.vc_fields)?)
        } else {
            None
        };
        drop(full_block);

        let vc_state = match vc_blk {
            Some(blk) => {
                let tpl = cfg
                    .vc_template
                    .as_ref()
                    .ok_or_else(|| ErrorCode::Internal("Missing VirtualColumnBuilder"))?;
                Some(vc_ops::build_virtual_column_state(
                    tpl,
                    &cfg.params.segment_layouts,
                    w.part.index.segment_idx,
                    &cfg.table.get_write_settings(),
                    &w.part.block_meta.location,
                    cfg.table.meta_location_generator(),
                    Some(cfg.params.table_meta_timestamps),
                    blk,
                )?)
            }
            None => None,
        };
        self.state = State::Write((w.part, stored_ser, built, vc_state));
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let cfg = &self.cfg;
        match std::mem::replace(&mut self.state, State::Next) {
            State::Read(w) => {
                let files = w.part.block_meta.data_files();
                let res = self.readers[&w.read_proj]
                    .read_files_by_merge_io(&cfg.read_settings, &files, &None)
                    .await?;
                self.state = State::Decode(w, Some(res));
            }
            State::Write((part, stored_ser, artifacts, vc_state)) => {
                let op = cfg.table.get_operator();
                let (had_stored, had_indexes) = (stored_ser.is_some(), !artifacts.is_empty());
                let mut updated_bm = (*part.block_meta).clone();
                let write_stored = async {
                    let Some(ser) = stored_ser else {
                        return Ok::<_, ErrorCode>(None);
                    };
                    let w = BlockWriter::write_down(&op, ser).await?;
                    let b = w.block_meta.file_size + w.block_meta.bloom_filter_index_size;
                    Ok(Some((rewritten_column_group(w), b)))
                };
                let write_idx = async {
                    if artifacts.is_empty() {
                        Ok(0u64)
                    } else {
                        cfg.assembler
                            .upload_and_apply_artifacts(&mut updated_bm, artifacts)
                            .await
                    }
                };
                let write_vc = async {
                    match (vc_state, part.virtual_mode) {
                        (Some(st), _) => {
                            let sz = st
                                .draft_virtual_block_meta
                                .virtual_columns
                                .as_ref()
                                .map_or(0, |v| v.virtual_column_size);
                            Ok::<_, ErrorCode>((
                                Some(vc_ops::write_virtual_column_sidecar(&op, st).await?),
                                sz,
                            ))
                        }
                        (None, VirtualRefreshMode::StampEmpty) => {
                            Ok((Some(DraftVirtualBlockMeta::empty_paths()), 0))
                        }
                        _ => Ok((None, 0)),
                    }
                };
                let (stored_res, idx_bytes, (vc_draft, vc_bytes)) =
                    futures::try_join!(write_stored, write_idx, write_vc)?;

                let written = stored_res.as_ref().map_or(0, |(_, b)| *b) + idx_bytes + vc_bytes;
                if written > 0 {
                    let rows = part.block_meta.row_count as usize;
                    cfg.ctx.get_write_progress().incr(&ProgressValues {
                        rows,
                        bytes: written as usize,
                    });
                }
                let mut entries = Vec::with_capacity(2);
                let skip_empty =
                    !had_stored && part.block_meta.has_authoritative_empty_virtual_paths();
                let draft = vc_draft.filter(|d| !(d.is_authoritative_empty() && skip_empty));
                if had_indexes || draft.is_some() {
                    let ext = ExtendedBlockMeta {
                        block_meta: updated_bm,
                        draft_virtual_block_meta: draft,
                        column_hlls: None,
                        column_top_n: None,
                    };
                    entries.push(MutationLogEntry::ReplacedBlock {
                        index: part.index.clone(),
                        block_meta: Arc::new(ext),
                    });
                }
                if let Some((cg, _)) = stored_res {
                    entries.push(MutationLogEntry::AppendColumnGroup {
                        index: part.index,
                        column_group: Box::new(cg),
                    });
                }
                let done = cfg.processed.fetch_add(1, Ordering::Relaxed) + 1;
                let total = cfg.params.total_blocks;
                if done == 1 || done == total || done.is_multiple_of(10) {
                    info!("Unified refresh block progress: {done}/{total}");
                }
                let logs = MutationLogs {
                    entries,
                    ..Default::default()
                };
                self.state = State::Out(logs.into());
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
        let (sws, ct) = (self.schema_with_stream(), self.change_tracking_enabled());
        let fallback = ct
            || sws
                .fields()
                .iter()
                .any(|f| stored_column::stored_sql(f).is_some());
        let proj = Projection::Columns((0..sws.num_fields()).collect());
        let base_reader = BlockReader::create_with_stored_fallback(
            ctx.clone(),
            self.file_owner(),
            self.get_operator(),
            sws.clone(),
            proj,
            CachePolicy::READ_ONLY,
            fallback,
        )?;
        let stream_ctx = if ct {
            let tail = TableSchema::new(sws.fields()[sws.num_fields() - 3..].to_vec());
            let fctx = ctx.get_function_context()?;
            Some(StreamContext::try_create_with_input_schema(
                fctx,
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
        let assembler =
            IndexArtifactAssembler::create(ctx.clone(), self, params.table_meta_timestamps);
        let (vc_src, vc_fields) = vc_ops::virtual_column_source_fields(&self.schema());
        let vc_template = if !vc_fields.is_empty() && self.enable_virtual_column() {
            Some(VirtualColumnBuilder::try_create(
                vc_src,
                self.virtual_column_layout_policy(),
            )?)
        } else {
            None
        };
        let threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(params.total_blocks)
            .max(1);
        let cfg = Arc::new(Cfg {
            read_settings: ReadSettings::from_ctx(&ctx)?,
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
                let p = UnifiedRefreshProcessor {
                    output,
                    cfg: cfg.clone(),
                    state: State::Next,
                    readers: HashMap::new(),
                    builders: HashMap::new(),
                };
                Ok(ProcessorPtr::create(Box::new(p)))
            },
            threads,
        )
    }
}
