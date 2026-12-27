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

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression as expr;
use databend_common_expression::ColumnId;
use databend_common_pipeline::core as pipe;
use databend_common_sql as sql;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta;

use crate::FuseTable;
use crate::io;
use crate::operations;
use crate::pruning::SegmentLocation;
use crate::statistics::ClusterStatsState;

const MAX_COLUMN_GROUPS_BEFORE_COALESCE: usize = 4;
const ORIGIN_IDS: [ColumnId; 3] = [
    expr::ORIGIN_VERSION_COLUMN_ID,
    expr::ORIGIN_BLOCK_ID_COLUMN_ID,
    expr::ORIGIN_BLOCK_ROW_NUM_COLUMN_ID,
];

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct StoredColumnRefreshPartInfo {
    pub index: operations::BlockMetaIndex,
    pub block_meta: Arc<meta::BlockMeta>,
    pub target_column_ids: Vec<ColumnId>,
    pub coalesce_column_ids: Vec<ColumnId>,
    #[serde(default)]
    pub materialize_stream_origin: bool,
}

#[typetag::serde(name = "stored_column_refresh_part")]
impl plan::PartInfo for StoredColumnRefreshPartInfo {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn equals(&self, info: &Box<dyn plan::PartInfo>) -> bool {
        info.as_any().downcast_ref() == Some(self)
    }
    fn hash(&self) -> u64 {
        use std::hash::Hash;
        use std::hash::Hasher;
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (self.index.segment_idx, self.index.block_idx).hash(&mut h);
        h.finish()
    }
    fn part_type(&self) -> plan::PartInfoType {
        plan::PartInfoType::BlockLevel
    }
}

impl StoredColumnRefreshPartInfo {
    pub fn from_part(info: &plan::PartInfoPtr) -> Result<&Self> {
        info.as_any()
            .downcast_ref()
            .ok_or_else(|| ErrorCode::Internal("Invalid StoredColumnRefreshPartInfo"))
    }
}

pub struct PlannedStoredColumnRefresh {
    pub snapshot: Arc<meta::TableSnapshot>,
    pub parts: plan::Partitions,
    pub expected_stored_columns: Vec<(ColumnId, String)>,
    pub table_meta_timestamps: meta::TableMetaTimestamps,
}

fn stored_sql(f: &expr::TableField) -> Option<&str> {
    match f.computed_expr() {
        Some(expr::ComputedExpr::Stored(sql)) => Some(sql),
        _ => None,
    }
}

pub fn stored_leaf_column_ids(schema: &expr::TableSchema) -> Vec<ColumnId> {
    let it = schema.fields().iter().filter(|f| stored_sql(f).is_some());
    it.flat_map(expr::TableField::leaf_column_ids).collect()
}

pub fn has_unmaterialized_stored_column_in_block(
    bm: &meta::BlockMeta,
    f: &expr::TableField,
) -> bool {
    stored_sql(f).is_some()
        && f.leaf_column_ids()
            .iter()
            .any(|id| bm.column_meta(id).is_none())
}

pub async fn count_unmaterialized_blocks(
    ctx: Arc<dyn TableContext>,
    table: &FuseTable,
    snap: &meta::TableSnapshot,
    f: &expr::TableField,
) -> Result<u64> {
    let leaves = f.leaf_column_ids();
    if snap.summary.block_count == 0
        || leaves
            .iter()
            .all(|id| snap.summary.col_stats.contains_key(id))
    {
        return Ok(0);
    }
    let chunk = (ctx.get_settings().get_max_threads()? as usize).max(1) * 4;
    let seg_io = io::SegmentsIO::create(ctx, table.get_operator(), table.schema());
    let mut missing = 0u64;
    for locs in snap.segments.chunks(chunk) {
        let segs = seg_io
            .read_segments::<Arc<meta::CompactSegmentInfo>>(locs, CachePolicy::READ_ONLY)
            .await?;
        for seg in segs {
            let bms = seg?.block_metas()?;
            let n = bms
                .iter()
                .filter(|b| leaves.iter().any(|id| b.column_meta(id).is_none()))
                .count();
            missing += n as u64;
        }
    }
    Ok(missing)
}

/// Two-phase (Async read / Sync decode) reconciler that restores complete snapshot `col_stats`
/// for materialized `STORED` columns and downgrades snapshot V5 -> V4 off `GlobalIORuntime`.
pub struct StoredSnapshotReconciler {
    missing: Vec<ColumnId>,
    stats_acc: HashMap<ColumnId, Vec<meta::ColumnStatistics>>,
    all_materialized: bool,
    next_seg: usize,
    chunk: usize,
    seg_io: io::SegmentsIO,
    batch: Vec<Arc<meta::CompactSegmentInfo>>,
}

impl StoredSnapshotReconciler {
    pub fn try_new(
        ctx: Arc<dyn TableContext>,
        dal: &opendal::Operator,
        snap: &meta::TableSnapshot,
    ) -> Result<Option<Self>> {
        if snap.format_version != meta::TableSnapshot::UNMATERIALIZED_STORED_VERSION {
            return Ok(None);
        }
        let missing: Vec<_> = stored_leaf_column_ids(&snap.schema)
            .into_iter()
            .filter(|id| !snap.summary.col_stats.contains_key(id))
            .collect();
        if snap.summary.block_count == 0 || missing.is_empty() {
            return Ok(None);
        }
        let chunk = (ctx.get_settings().get_max_threads()? as usize).max(1) * 4;
        let seg_io = io::SegmentsIO::create(ctx, dal.clone(), Arc::new(snap.schema.clone()));
        let stats_acc = missing.iter().map(|&id| (id, Vec::new())).collect();
        Ok(Some(Self {
            missing,
            stats_acc,
            all_materialized: true,
            next_seg: 0,
            chunk,
            seg_io,
            batch: Vec::new(),
        }))
    }

    #[async_backtrace::framed]
    pub async fn read_next_chunk(&mut self, snap: &meta::TableSnapshot) -> Result<()> {
        let end = (self.next_seg + self.chunk).min(snap.segments.len());
        let locs = &snap.segments[self.next_seg..end];
        self.next_seg = end;
        self.batch = self
            .seg_io
            .read_segments::<Arc<meta::CompactSegmentInfo>>(locs, CachePolicy::READ_ONLY)
            .await?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        Ok(())
    }

    /// Processes fetched segments on a Sync CPU thread; returns `true` once reconciliation finishes.
    pub fn process_chunk(&mut self, snap: &meta::TableSnapshot) -> Result<bool> {
        for seg in std::mem::take(&mut self.batch) {
            if seg.summary.row_count == 0 {
                continue;
            }
            self.stats_acc
                .retain(|id, acc| match seg.summary.col_stats.get(id) {
                    Some(s) => {
                        acc.push(s.clone());
                        true
                    }
                    None => false,
                });
            if self.all_materialized
                && self
                    .missing
                    .iter()
                    .any(|id| !seg.summary.col_stats.contains_key(id))
            {
                let bms = seg.block_metas()?;
                if self.missing.iter().any(|id| {
                    !seg.summary.col_stats.contains_key(id)
                        && bms.iter().any(|b| b.column_meta(id).is_none())
                }) {
                    self.all_materialized = false;
                }
            }
            if self.stats_acc.is_empty() && !self.all_materialized {
                return Ok(true);
            }
        }
        Ok(self.next_seg >= snap.segments.len())
    }

    pub fn into_reconciled(self, snap: meta::TableSnapshot) -> meta::TableSnapshot {
        let mut col_stats = snap.summary.col_stats.clone();
        for (id, acc) in self.stats_acc {
            if !acc.is_empty() {
                col_stats.insert(
                    id,
                    crate::statistics::reducers::reduce_column_statistics(&acc),
                );
            }
        }
        snap.with_reconciled_stored(col_stats, self.all_materialized)
    }
}

fn secondary_coalesce_ids(
    schema: &expr::TableSchema,
    bm: &meta::BlockMeta,
    target_ids: &[ColumnId],
) -> Vec<ColumnId> {
    if bm.column_groups.len() < MAX_COLUMN_GROUPS_BEFORE_COALESCE {
        return Vec::new();
    }
    let sec: HashSet<_> = bm.column_groups[1..]
        .iter()
        .flat_map(|g| g.leaf_column_metas.keys().copied())
        .collect();
    schema
        .fields()
        .iter()
        .filter(|f| {
            !matches!(f.computed_expr(), Some(expr::ComputedExpr::Virtual(_)))
                && !target_ids.contains(&f.column_id())
                && f.leaf_column_ids().iter().all(|l| sec.contains(l))
        })
        .map(expr::TableField::column_id)
        .collect()
}

pub async fn plan_refresh_stored_column(
    ctx: Arc<dyn TableContext>,
    table: &FuseTable,
    columns: &[String],
    push_down: Option<plan::PushDownInfo>,
    location_selection: Option<sql::plans::RefreshSelection>,
    limit: Option<u64>,
) -> Result<Option<PlannedStoredColumnRefresh>> {
    if !table.storage_format_as_parquet() || table.is_column_oriented() {
        return Err(ErrorCode::Unimplemented(
            "REFRESH STORED COLUMN is only supported on Parquet Fuse tables",
        ));
    }
    let schema = table.schema_with_stream();
    let targets = if columns.is_empty() {
        schema
            .fields()
            .iter()
            .filter(|f| stored_sql(f).is_some())
            .cloned()
            .collect()
    } else {
        let (mut seen, mut out) = (HashSet::new(), Vec::with_capacity(columns.len()));
        for name in columns {
            let f = schema
                .field_with_name(name)
                .map_err(|_| ErrorCode::UnknownColumn(format!("Column '{name}' does not exist")))?;
            if stored_sql(f).is_none() {
                let msg = format!("Column '{}' is not a stored computed column", f.name());
                return Err(ErrorCode::BadArguments(msg));
            }
            if seen.insert(f.column_id()) {
                out.push(f.clone());
            }
        }
        out
    };
    let user_limit = limit.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let Some(snapshot) = table.read_table_snapshot().await? else {
        return Ok(None);
    };
    if user_limit == 0 || targets.is_empty() || snapshot.segments.is_empty() {
        return Ok(None);
    }

    let ct = table.change_tracking_enabled();
    let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;

    let (seg_filter, blk_filter) = match &location_selection {
        Some(sql::plans::RefreshSelection::SegmentLocation(l)) => (Some(l.as_str()), None),
        Some(sql::plans::RefreshSelection::BlockLocation(l)) => (None, Some(l.as_str())),
        None => (None, None),
    };
    let snap_loc = table
        .meta_location_generator()
        .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)?;
    let seg_locs: Vec<_> = snapshot
        .segments
        .iter()
        .enumerate()
        .filter(|(_, l)| seg_filter.is_none_or(|f| l.0 == f))
        .map(|(segment_idx, l)| SegmentLocation {
            segment_idx,
            location: l.clone(),
            snapshot_loc: Some(snap_loc.clone()),
        })
        .collect();
    if let Some(loc) = seg_filter
        && seg_locs.is_empty()
    {
        return Err(ErrorCode::BadArguments(format!(
            "segment_location '{loc}' not found"
        )));
    }

    let op = table.get_operator();
    let mut pruner = table.build_fuse_pruner(ctx.clone(), push_down, schema.clone(), op)?;
    let threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let chunk_size = if user_limit < usize::MAX {
        user_limit.div_ceil(8).clamp(1, threads)
    } else {
        threads * 2
    };

    let (mut parts, mut matched_block, mut touched_ids): (Vec<plan::PartInfoPtr>, _, HashSet<_>) =
        (Vec::new(), false, HashSet::new());
    'outer: for seg_chunk in seg_locs.chunks(chunk_size) {
        ctx.check_aborting()
            .map_err(|e| e.with_context("planning REFRESH STORED COLUMN"))?;
        let mut cands = pruner.read_pruning(seg_chunk.to_vec()).await?;
        cands.sort_unstable_by_key(|(i, _)| (i.segment_idx, std::cmp::Reverse(i.block_idx)));

        for (idx, bm) in cands {
            if let Some(loc) = blk_filter {
                if bm.location.0 != loc && !bm.data_files().iter().any(|f| f.location == loc) {
                    continue;
                }
                matched_block = true;
            }
            let target_ids: Vec<_> = targets
                .iter()
                .filter(|f| has_unmaterialized_stored_column_in_block(&bm, f))
                .map(expr::TableField::column_id)
                .collect();
            if target_ids.is_empty() {
                continue;
            }
            let coalesce_column_ids = secondary_coalesce_ids(&schema, &bm, &target_ids);
            touched_ids.extend(target_ids.iter().copied());
            touched_ids.extend(coalesce_column_ids.iter().copied());
            let need_origin = ct
                && bm
                    .col_stats
                    .get(&expr::ORIGIN_VERSION_COLUMN_ID)
                    .is_none_or(|s| s.null_count > 0);
            let index = operations::BlockMetaIndex {
                segment_idx: idx.segment_idx,
                block_idx: idx.block_idx,
            };
            parts.push(Arc::new(Box::new(StoredColumnRefreshPartInfo {
                index,
                block_meta: bm,
                target_column_ids: target_ids,
                coalesce_column_ids,
                materialize_stream_origin: need_origin,
            })));
            if parts.len() >= user_limit {
                break 'outer;
            }
        }
    }

    if let Some(loc) = blk_filter
        && !matched_block
    {
        return Err(ErrorCode::BadArguments(format!(
            "block_location '{loc}' not found"
        )));
    }
    let expected_stored_columns = schema
        .fields()
        .iter()
        .filter(|f| touched_ids.contains(&f.column_id()))
        .filter_map(|f| stored_sql(f).map(|s| (f.column_id(), s.to_string())))
        .collect();
    Ok((!parts.is_empty()).then(|| PlannedStoredColumnRefresh {
        snapshot,
        parts: plan::Partitions::create(plan::PartitionsShuffleKind::Mod, parts),
        expected_stored_columns,
        table_meta_timestamps,
    }))
}

// Execution processor: Async Read -> Sync CPU Build -> Async Write.

struct RefreshCfg {
    ctx: Arc<dyn TableContext>,
    table: FuseTable,
    base_reader: Arc<io::BlockReader>,
    stream_ctx: Option<sql::StreamContext>,
    read_settings: ReadSettings,
    table_meta_timestamps: meta::TableMetaTimestamps,
    processed: AtomicUsize,
    total_blocks: usize,
}

struct Work {
    index: operations::BlockMetaIndex,
    bm: Arc<meta::BlockMeta>,
    out_idx: Vec<usize>,
    need_origin: bool,
}

enum RefreshState {
    Next,
    Read(Work),
    Build(Work, crate::BlockReadResult),
    Write(operations::BlockMetaIndex, io::BlockSerialization),
    Out(expr::DataBlock),
}

struct StoredColumnRefreshProcessor {
    output: Arc<pipe::OutputPort>,
    cfg: Arc<RefreshCfg>,
    state: RefreshState,
    cache: HashMap<Vec<usize>, (Arc<io::BlockReader>, io::BlockBuilder)>,
}

impl StoredColumnRefreshProcessor {
    fn prepare_work(&mut self, p: &plan::PartInfoPtr) -> Result<Work> {
        let cfg = &self.cfg;
        let part = StoredColumnRefreshPartInfo::from_part(p)?;
        let out_idx: Vec<_> = cfg
            .base_reader
            .original_schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, f)| {
                let id = f.column_id();
                (part.target_column_ids.contains(&id)
                    || part.coalesce_column_ids.contains(&id)
                    || (part.materialize_stream_origin && ORIGIN_IDS.contains(&id)))
                .then_some(i)
            })
            .collect();
        if let Entry::Vacant(e) = self.cache.entry(out_idx.clone()) {
            let r = cfg
                .base_reader
                .change_projection(plan::Projection::Columns(e.key().clone()))?;
            let mut s = operations::TransformSerializeBlock::try_create_for_column_group(
                cfg.ctx.clone(),
                pipe::InputPort::create(),
                pipe::OutputPort::create(),
                &cfg.table,
                e.key(),
                cfg.table_meta_timestamps,
            )?;
            s.block_builder.serialize_hll = true;
            e.insert((r, s.block_builder));
        }
        Ok(Work {
            index: part.index.clone(),
            bm: part.block_meta.clone(),
            out_idx,
            need_origin: part.materialize_stream_origin,
        })
    }
}

#[async_trait::async_trait]
impl pipe::Processor for StoredColumnRefreshProcessor {
    fn name(&self) -> String {
        "StoredColumnRefreshProcessor".to_string()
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
        match std::mem::replace(&mut self.state, RefreshState::Next) {
            RefreshState::Out(b) => {
                self.output.push_data(Ok(b));
                Ok(pipe::Event::NeedConsume)
            }
            RefreshState::Next => match self.cfg.ctx.get_partition() {
                Some(p) => {
                    self.state = RefreshState::Read(self.prepare_work(&p)?);
                    Ok(pipe::Event::Async)
                }
                None => {
                    self.output.finish();
                    Ok(pipe::Event::Finished)
                }
            },
            s @ (RefreshState::Read(_) | RefreshState::Write(..)) => {
                self.state = s;
                Ok(pipe::Event::Async)
            }
            s @ RefreshState::Build(..) => {
                self.state = s;
                Ok(pipe::Event::Sync)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let RefreshState::Build(w, res) = std::mem::replace(&mut self.state, RefreshState::Next)
        else {
            return Err(ErrorCode::Internal(
                "Unexpected StoredColumnRefreshProcessor sync state",
            ));
        };
        let cfg = &self.cfg;
        cfg.ctx
            .check_aborting()
            .map_err(|e| e.with_context("building stored column group"))?;
        let rows = w.bm.row_count as usize;
        let (reader, builder) = &self.cache[&w.out_idx];
        let raw_block = reader.deserialize_parquet_files(
            rows,
            &w.bm.data_files(),
            res.columns_chunks()?,
            None,
            None,
        )?;
        let pv = ProgressValues {
            rows: raw_block.num_rows(),
            bytes: raw_block.memory_size(),
        };
        cfg.ctx.get_scan_progress().incr(&pv);

        let block = if w.need_origin
            && let Some(sc) = &cfg.stream_ctx
        {
            let n = raw_block.num_columns();
            let meta = plan::gen_mutation_stream_meta(None, &w.bm.location.0, 0)?;
            let tail = expr::DataBlock::new(raw_block.columns()[n - 3..].to_vec(), rows);
            let mat = sc.apply(tail, &meta)?;
            let mut cols = raw_block.columns().to_vec();
            cols.splice(n - 3.., mat.columns().iter().cloned());
            expr::DataBlock::new(cols, rows)
        } else {
            raw_block
        };

        let ser = builder.build(block, |data_block, _| {
            Ok(ClusterStatsState {
                data_block,
                cluster_stats: None,
                column_min_max: HashMap::new(),
            })
        })?;
        self.state = RefreshState::Write(w.index, ser);
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let cfg = &self.cfg;
        match std::mem::replace(&mut self.state, RefreshState::Next) {
            RefreshState::Read(w) => {
                let reader = self.cache[&w.out_idx].0.clone();
                let res = reader
                    .read_files_by_merge_io(&cfg.read_settings, &w.bm.data_files(), &None)
                    .await?;
                self.state = RefreshState::Build(w, res);
            }
            RefreshState::Write(index, ser) => {
                let written = match ser {
                    io::BlockSerialization::Pending(pending) => {
                        io::BlockWriter::write_down(&cfg.table.get_operator(), pending).await?
                    }
                    io::BlockSerialization::Written(meta) => meta,
                };
                let cg = operations::rewritten_column_group(written);
                let done = cfg.processed.fetch_add(1, Ordering::Relaxed) + 1;
                if done == 1 || done == cfg.total_blocks || done.is_multiple_of(10) {
                    log::info!(
                        "Stored column refresh progress: {done}/{}",
                        cfg.total_blocks
                    );
                }
                let entry = operations::MutationLogEntry::AppendColumnGroup {
                    index,
                    column_group: Box::new(cg),
                };
                let logs = operations::MutationLogs {
                    entries: vec![entry],
                    ..Default::default()
                };
                self.state = RefreshState::Out(logs.into());
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "Unexpected StoredColumnRefreshProcessor async state",
                ));
            }
        }
        Ok(())
    }
}

impl FuseTable {
    pub fn build_stored_column_refresh_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        table_meta_timestamps: meta::TableMetaTimestamps,
        total_blocks: usize,
        pipeline: &mut pipe::Pipeline,
    ) -> Result<()> {
        let schema = self.schema_with_stream();
        let proj = plan::Projection::Columns((0..schema.num_fields()).collect());
        let base_reader = self.create_block_reader(ctx.clone(), proj, CachePolicy::READ_ONLY)?;
        let stream_ctx = self
            .change_tracking_enabled()
            .then(|| {
                let tail =
                    expr::TableSchema::new(schema.fields()[schema.num_fields() - 3..].to_vec());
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
        let cfg = Arc::new(RefreshCfg {
            read_settings: ReadSettings::from_ctx(&ctx)?,
            ctx: ctx.clone(),
            table: self.clone(),
            base_reader,
            stream_ctx,
            table_meta_timestamps,
            processed: AtomicUsize::new(0),
            total_blocks,
        });
        let threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(total_blocks)
            .max(1);
        pipeline.add_source(
            |output| {
                let p = StoredColumnRefreshProcessor {
                    output,
                    cfg: cfg.clone(),
                    state: RefreshState::Next,
                    cache: HashMap::new(),
                };
                Ok(pipe::ProcessorPtr::create(Box::new(p)))
            },
            threads,
        )
    }
}
