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

use std::collections::*;
use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan as cplan;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::*;
use databend_common_expression as expr;
use databend_common_meta_app::schema::*;
use databend_common_sql::plans::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_table_meta::meta::*;
use futures::future::try_join_all;
use futures::stream::iter;
use futures::*;
use parking_lot::Mutex;

use super::part::*;
use super::scan::*;
use crate::FuseTable;
use crate::io::*;
use crate::operations::virtual_column as vc_ops;
use crate::operations::*;
use crate::pruning::*;

pub struct PlannedUnifiedRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: cplan::Partitions,
    pub spec_index_names: Vec<String>,
    pub active_indexes: Vec<TableIndex>,
    pub expected_stored_columns: Vec<(expr::ColumnId, String)>,
    pub segment_layouts: HashMap<usize, Arc<cplan::VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, expr::DataBlock>>>,
    pub pre_resolved_mutations: Vec<MutationLogEntry>,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub seg_stats: HashMap<usize, (u64, ComponentBlockCounts)>,
    pub exhausted_snapshot: bool,
    pub deferred_vector_after_stored: bool,
}

impl PlannedUnifiedRefresh {
    /// The blocks to refresh and their size.
    pub fn workload(&self) -> Result<(usize, ProgressValues)> {
        let mut total = ProgressValues::default();
        for part in &self.parts.partitions {
            let block = &UnifiedRefreshPartInfo::from_part(part)?.block_meta;
            total.rows += block.row_count as usize;
            total.bytes += block.block_size as usize;
        }
        Ok((self.parts.len(), total))
    }

    pub fn components(&self) -> ComponentBlockCounts {
        let mut components = ComponentBlockCounts::default();
        for (_, counts) in self.seg_stats.values() {
            components.merge(*counts);
        }
        components
    }
}

/// Optional scoping, bounds, and concurrency filters for planning a unified refresh round.
#[derive(Default)]
pub struct RefreshPlanOptions<'a> {
    pub push_down: Option<cplan::PushDownInfo>,
    pub location_selection: Option<RefreshSelection>,
    pub block_limit: Option<u64>,
    pub max_segments: Option<usize>,
    pub claimed_segments: Option<&'a HashSet<String>>,
}

const VC_DISABLED_MSG: &str =
    "Virtual column write is disabled for table, set table option enable_virtual_column=true first";

#[async_backtrace::framed]
pub async fn plan_unified_refresh(
    ctx: Arc<dyn TableContext>,
    table: &FuseTable,
    component: &RefreshComponentFilter,
    options: RefreshPlanOptions<'_>,
) -> Result<PlanOutcome<PlannedUnifiedRefresh>> {
    let RefreshPlanOptions {
        push_down,
        location_selection,
        block_limit: user_block_limit,
        max_segments,
        claimed_segments,
    } = options;
    let empty_claims = HashSet::new();
    let claimed_segments = claimed_segments.unwrap_or(&empty_claims);

    if let RefreshComponentFilter::VirtualColumns { overwrite } = component
        && push_down.is_none()
    {
        if user_block_limit == Some(0) {
            return table
                .enable_virtual_column()
                .then_some(PlanOutcome::empty(false))
                .ok_or_else(|| ErrorCode::VirtualColumnError(VC_DISABLED_MSG));
        }
        let outcome = vc_ops::plan_refresh_virtual_column(
            ctx.clone(),
            table,
            user_block_limit,
            *overwrite,
            location_selection,
            claimed_segments,
            max_segments,
        )
        .await?;
        let Some(vp) = outcome.plan else {
            return Ok(PlanOutcome::empty(outcome.skipped_claimed));
        };
        let ts = ctx.get_table_meta_timestamps(table, Some(vp.snapshot.clone()))?;
        let mut parts = Vec::with_capacity(vp.parts.len());
        let mut seg_stats = HashMap::<usize, (u64, ComponentBlockCounts)>::new();
        for p in &vp.parts.partitions {
            let vc = vc_ops::VirtualColumnRefreshPartInfo::from_part(p)?;
            let st = seg_stats.entry(vc.index.segment_idx).or_default();
            (st.0, st.1.virtual_blocks) = (st.0 + 1, st.1.virtual_blocks + 1);
            let part = UnifiedRefreshPartInfo::legacy_vc(vc.index.clone(), vc.block_meta.clone());
            parts.push(part.create());
        }
        for entry in &vp.empty_path_mutations {
            if let MutationLogEntry::ReplacedBlock { index, .. } = entry {
                let st = seg_stats.entry(index.segment_idx).or_default();
                st.1.virtual_blocks += 1;
            }
        }
        for (&seg_idx, &cnt) in &vp.bypassed_blocks_by_segment {
            if let Some(st) = seg_stats.get_mut(&seg_idx) {
                st.0 += cnt;
            }
        }
        return Ok(PlanOutcome::planned(
            PlannedUnifiedRefresh {
                snapshot: vp.snapshot,
                parts: cplan::Partitions::create(cplan::PartitionsShuffleKind::Mod, parts),
                spec_index_names: Vec::new(),
                active_indexes: Vec::new(),
                expected_stored_columns: Vec::new(),
                segment_layouts: vp.segment_layouts,
                presampled_blocks: vp.presampled_blocks,
                pre_resolved_mutations: vp.empty_path_mutations,
                table_meta_timestamps: ts,
                seg_stats,
                exhausted_snapshot: vp.exhausted_snapshot,
                deferred_vector_after_stored: false,
            },
            outcome.skipped_claimed,
        ));
    }

    let stored_targets = resolve_stored_targets(table, component)?;
    let index_specs = resolve_index_specs(table, component)?;
    if matches!(component, RefreshComponentFilter::Indexes { segment_locs: Some(l), .. } if l.is_empty())
    {
        return Ok(PlanOutcome::empty(false));
    }
    if matches!(component, RefreshComponentFilter::VirtualColumns { .. })
        && !table.enable_virtual_column()
    {
        return Err(ErrorCode::VirtualColumnError(VC_DISABLED_MSG));
    }
    if user_block_limit == Some(0) {
        return Ok(PlanOutcome::empty(false));
    }

    let ctx_policy = ctx.cache_policy();
    let policy = CachePolicy::READ_ONLY.at_most(ctx_policy);
    let Some(snapshot) = table.read_table_snapshot_with_policy(policy).await? else {
        if matches!(component, RefreshComponentFilter::VirtualColumns { .. })
            && let Some(sel) = &location_selection
        {
            return Err(sel_err(component, sel));
        }
        return Ok(PlanOutcome::empty(false));
    };

    let (table_schema, sws) = (table.schema(), table.schema_with_stream());
    let (vc_src_schema, vc_fields) = vc_ops::virtual_column_source_fields(&table_schema);
    let vc_policy = table.virtual_column_layout_policy();
    let vc_active = match component {
        RefreshComponentFilter::VirtualColumns { overwrite } => {
            if vc_fields.is_empty() {
                return Err(ErrorCode::VirtualColumnError(
                    "Virtual column only support variant type, but this table don't have variant type fields",
                ));
            }
            VirtualColumnBuilder::try_create(vc_src_schema.clone(), vc_policy)?;
            Some(*overwrite)
        }
        RefreshComponentFilter::All
            if table.enable_virtual_column()
                && table.storage_format_as_parquet()
                && !table.is_column_oriented()
                && !vc_fields.is_empty() =>
        {
            VirtualColumnBuilder::try_create(vc_src_schema.clone(), vc_policy)
                .ok()
                .map(|_| false)
        }
        _ => None,
    };

    if stored_targets.is_empty() && index_specs.is_empty() && vc_active.is_none() {
        return Ok(PlanOutcome::empty(false));
    }
    if snapshot.segments.is_empty() {
        return location_selection
            .as_ref()
            .map_or(Ok(PlanOutcome::empty(false)), |sel| {
                Err(sel_err(component, sel))
            });
    }

    let (seg_filter, blk_filter) = match &location_selection {
        Some(RefreshSelection::SegmentLocation(l)) => (Some(l.as_str()), None),
        Some(RefreshSelection::BlockLocation(l)) => (None, Some(l.as_str())),
        None => (None, None),
    };
    let seg_allow = match component {
        RefreshComponentFilter::Indexes { segment_locs, .. } => segment_locs.as_deref(),
        _ => None,
    };

    let (mut matched_seg, mut skipped_claimed, mut cand_segs) = (false, false, Vec::new());
    for (seg_idx, loc) in snapshot.segments.iter().enumerate() {
        if let Some(target) = seg_filter {
            if loc.0 != target {
                continue;
            }
            matched_seg = true;
        }
        if seg_allow.is_none_or(|s| s.contains(loc)) {
            if claimed_segments.contains(&loc.0) {
                skipped_claimed = true;
                continue;
            }
            cand_segs.push((seg_idx, loc.clone()));
        }
    }
    if let Some(target) = seg_filter
        && !matched_seg
    {
        return Err(loc_err(component, "segment_location", target));
    }
    if cand_segs.is_empty() {
        return Ok(PlanOutcome::empty(skipped_claimed));
    }

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let io_conc = (max_threads * 4).clamp(32, 128);
    let vec_thresh = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    let user_limit =
        user_block_limit.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let exp = user_limit.min(snapshot.summary.block_count as usize).max(1);
    let mut presence = table_index::IndexPresence::new(
        table.get_operator(),
        Some(ctx.clone()),
        exp.saturating_mul(8).clamp(4_096, 1_000_000),
    );
    let has_pruner = push_down.is_some();
    let mut pruner = push_down
        .map(|pd| table.build_fuse_pruner(ctx.clone(), Some(pd), sws.clone(), table.get_operator()))
        .transpose()?;
    let loc_gen = table.meta_location_generator();
    let snap_loc = has_pruner
        .then(|| loc_gen.gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version))
        .transpose()?;
    let has_stored_var = stored_targets
        .iter()
        .any(|f| f.data_type().remove_nullable() == expr::TableDataType::Variant);
    let vc_source_ids: HashSet<_> = vc_src_schema.fields().iter().map(|f| f.column_id).collect();
    let vc_planner = vc_active
        .map(|ov| {
            vc_ops::SegmentPlanner::try_create(
                ctx.clone(),
                table,
                policy,
                vc_src_schema,
                vc_fields,
                ov || has_stored_var,
            )
        })
        .transpose()?;

    let strict_idx = matches!(component, RefreshComponentFilter::Indexes { .. });
    let named_idx =
        matches!(component, RefreshComponentFilter::Indexes { names, .. } if !names.is_empty());
    let (thresholds, ct) = (
        table.get_block_thresholds(),
        table.change_tracking_enabled(),
    );
    let has_ng = index_specs
        .iter()
        .any(|s| s.index.index_type == TableIndexType::Ngram);
    let has_sp = index_specs
        .iter()
        .any(|s| s.index.index_type == TableIndexType::Spatial);
    let batch_sz = if user_limit < usize::MAX {
        user_limit.div_ceil(8).clamp(1, max_threads.clamp(1, 16))
    } else {
        (max_threads * 2).clamp(16, 64)
    };

    let (mut parts, mut pre_resolved_mutations) = (Vec::new(), Vec::new());
    let (mut segment_layouts, mut seg_stats) = (
        HashMap::new(),
        HashMap::<usize, (u64, ComponentBlockCounts)>::new(),
    );
    let (mut touched_stored, mut touched_idx) = (HashSet::new(), BTreeSet::new());
    let mut bypassed = ProgressValues::default();
    let (mut matched_blk_filter, mut exhausted_snapshot) = (false, true);
    let bound_pool = user_limit < usize::MAX || has_pruner || blk_filter.is_some();

    'seg_batches: for (b_idx, batch) in cand_segs.chunks(batch_sz).enumerate() {
        ctx.check_aborting()
            .map_err(|e| e.with_context("planning unified refresh"))?;
        if ctx.get_abort_notify().has_notified() {
            return Err(ErrorCode::aborting().with_context("planning unified refresh"));
        }
        ctx.set_status_info(&format!(
            "Looking for blocks to refresh: segments={}/{} blocks={}",
            b_idx * batch_sz,
            cand_segs.len(),
            parts.len(),
        ));
        let rem_limit = (user_limit < usize::MAX).then(|| user_limit.saturating_sub(parts.len()));
        if rem_limit == Some(0) {
            exhausted_snapshot = false;
            break;
        }

        let mut loaded_segs = if let Some(pruner) = pruner.as_mut() {
            let locs = batch
                .iter()
                .map(|(i, l)| SegmentLocation {
                    segment_idx: *i,
                    location: l.clone(),
                    snapshot_loc: snap_loc.clone(),
                })
                .collect();
            pruner.refresh_pruning(locs, policy).await?
        } else {
            let (owner, reader) = (
                table.file_owner(),
                SegmentInfoReader::new(table.get_operator(), table_schema.clone()),
            );
            let futs: Vec<_> = batch
                .iter()
                .map(|&(seg_idx, ref loc)| {
                    let (owner, reader, loc) = (owner.clone(), reader.clone(), loc.clone());
                    async move {
                        let seg_cache = FuseCaches::instance().segments.with_policy(policy);
                        let info = seg_cache.get_for_table(&owner, &reader, &loc).await?;
                        let all = seg_cache.block_metas(&loc.0, || info.block_metas())?;
                        let blks = all.iter().cloned().enumerate().collect();
                        Ok::<_, ErrorCode>((
                            seg_idx,
                            info.summary.virtual_segment_schema.clone(),
                            all,
                            blks,
                        ))
                    }
                })
                .collect();
            try_join_all(futs).await?
        };
        let (mut cands, mut file_checks) = (Vec::new(), Vec::new());
        let (mut guaranteed, mut stop_seg) = (0usize, None);

        'scan: for (seg_pos, (seg_idx, _, _, blocks)) in loaded_segs.iter().enumerate() {
            for (b_pos, (block_idx, bm)) in blocks.iter().enumerate() {
                if let Some(t) = blk_filter {
                    if bm.location.0 != t && !bm.data_files().iter().any(|f| f.location == t) {
                        continue;
                    }
                    matched_blk_filter = true;
                }
                let (mut stored_ids, mut rw_var) = (Vec::new(), false);
                for f in &stored_targets {
                    if stored_column::has_unmaterialized_stored_column_in_block(bm, f) {
                        stored_ids.push(f.column_id());
                        rw_var |= vc_source_ids.contains(&f.column_id());
                    }
                }
                let (coalesce_ids, need_origin) = if stored_ids.is_empty() {
                    (Vec::new(), false)
                } else {
                    let coal = stored_column::secondary_coalesce_ids(&sws, bm, &stored_ids);
                    rw_var |= coal.iter().any(|id| vc_source_ids.contains(id));
                    let orig = ct
                        && bm
                            .col_stats
                            .get(&expr::ORIGIN_VERSION_COLUMN_ID)
                            .is_none_or(|s| s.null_count > 0);
                    (coal, orig)
                };

                let (slot, mut missing_indexes) = (cands.len(), Vec::new());
                for (spec_idx, spec) in index_specs.iter().enumerate() {
                    let meta = match spec.index.index_type {
                        TableIndexType::Inverted => {
                            bm.inverted_index_meta(&spec.index.name).filter(|m| {
                                !m.location.0.is_empty()
                                    && m.index_version == spec.index.version
                                    && m.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
                            })
                        }
                        TableIndexType::Vector => {
                            let (rc, bs, fs) = (
                                bm.row_count as usize,
                                bm.block_size as usize,
                                bm.file_size as usize,
                            );
                            if !thresholds.should_build_vector_index(vec_thresh, rc, bs, fs) {
                                continue;
                            }
                            bm.vector_index_meta(&spec.index.name)
                                .filter(|m| m.index_version == spec.index.version)
                        }
                        _ => continue,
                    };
                    match meta {
                        Some(m) => {
                            file_checks.push((slot, spec_idx as u16, m.location.0.clone(), m.size))
                        }
                        None => missing_indexes.push(spec_idx as u16),
                    }
                }

                let needs_vc =
                    vc_active.is_some_and(|ov| vc_ops::needs_sidecar_refresh(bm, ov || rw_var));
                let is_guar = !stored_ids.is_empty()
                    || missing_indexes.iter().any(|&i| {
                        strict_idx
                            || unscheduled_stored(
                                &table_schema,
                                bm,
                                &index_specs[i as usize],
                                &stored_ids,
                            )
                            .1
                            .is_none()
                    });
                let part = UnifiedRefreshPartInfo {
                    index: BlockMetaIndex {
                        segment_idx: *seg_idx,
                        block_idx: *block_idx,
                    },
                    block_meta: bm.clone(),
                    stored_target_column_ids: stored_ids,
                    stored_coalesce_column_ids: coalesce_ids,
                    materialize_stream_origin: need_origin,
                    missing_indexes,
                    virtual_mode: VirtualRefreshMode::None,
                };
                cands.push((seg_pos, part, needs_vc, rw_var, None::<ErrorCode>));
                if is_guar {
                    guaranteed += 1;
                    if rem_limit.is_some_and(|rem| guaranteed >= rem) {
                        let more = b_pos + 1 < blocks.len()
                            || loaded_segs[seg_pos + 1..].iter().any(|s| !s.3.is_empty());
                        exhausted_snapshot &= !more;
                        stop_seg = Some(seg_pos);
                        break 'scan;
                    }
                }
            }
        }
        if let Some(last) = stop_seg {
            loaded_segs.truncate(last + 1);
        }
        if !file_checks.is_empty() {
            let eager = rem_limit.is_none_or(|rem| rem >= presence.threshold());
            for (slot, spec_idx) in presence.find_missing(&file_checks, io_conc, eager).await? {
                cands[slot].1.missing_indexes.push(spec_idx);
            }
        }
        if (has_ng || has_sp) && !cands.is_empty() {
            let (op, specs) = (table.get_operator(), Arc::new(index_specs.clone()));
            let jobs: Vec<_> = cands
                .iter()
                .enumerate()
                .map(|(slot, (_, p, ..))| (slot, p.block_meta.clone()))
                .collect();
            let tasks = iter(jobs).map(|(slot, meta)| {
                let (op, specs) = (op.clone(), specs.clone());
                async move {
                    let bloom = if has_ng {
                        table_index::load_existing_bloom_meta(&op, &meta, ctx_policy).await?
                    } else {
                        None
                    };
                    let spatial = if has_sp {
                        table_index::load_existing_spatial_meta(&op, &meta, ctx_policy).await?
                    } else {
                        None
                    };
                    let mut missing = Vec::new();
                    for (i, s) in specs.iter().enumerate() {
                        let dirty = match s.index.index_type {
                            TableIndexType::Ngram => table_index::needs_ngram_refresh(
                                &s.index,
                                &s.schema,
                                bloom.as_deref(),
                            )?,
                            TableIndexType::Spatial => table_index::needs_spatial_refresh(
                                &meta,
                                &s.index,
                                spatial.as_deref(),
                            ),
                            _ => false,
                        };
                        if dirty {
                            missing.push(i as u16);
                        }
                    }
                    Ok::<_, ErrorCode>((slot, missing))
                }
            });
            for (slot, missing) in tasks.buffered(io_conc).try_collect::<Vec<_>>().await? {
                cands[slot].1.missing_indexes.extend(missing);
            }
        }

        let tbl_name = table.name();
        let mut segs: Vec<_> = loaded_segs
            .into_iter()
            .map(|(i, vs, all, _)| (i, vs, all, Vec::new()))
            .collect();
        for (seg_pos, mut part, needs_vc, rw_var, mut strict_err) in cands {
            part.missing_indexes.sort_unstable();
            part.missing_indexes.dedup();
            part.missing_indexes.retain(|&i| {
                let spec = &index_specs[i as usize];
                let scheduled = &part.stored_target_column_ids;
                let (on_stored, unmat) =
                    unscheduled_stored(&table_schema, &part.block_meta, spec, scheduled);
                if let Some(col) = unmat {
                    if strict_idx && strict_err.is_none() {
                        let idx_name = &spec.index.name;
                        strict_err = Some(ErrorCode::BadArguments(format!(
                            "Cannot refresh index '{idx_name}' on unmaterialized STORED column '{col}'; run `OPTIMIZE TABLE {tbl_name} REFRESH STORED COLUMN ({col})` first"
                        )));
                    }
                    return false;
                }
                !(spec.index.index_type == TableIndexType::Ngram
                    && (part.block_meta.is_split() || on_stored))
                    || named_idx
            });
            if part.has_stored() || part.has_index() || needs_vc || strict_err.is_some() {
                segs[seg_pos].3.push((part, needs_vc, rw_var, strict_err));
            }
        }
        segs.retain(|s| !s.3.is_empty());

        let mut vc_layouts = if let Some(planner) = &vc_planner {
            let mut jobs = Vec::new();
            for (seg_idx, vschema, all_bms, cs) in &segs {
                if cs.iter().any(|c| c.1) {
                    let pool = bound_pool.then(|| {
                        cs.iter()
                            .filter(|c| c.1)
                            .map(|c| c.0.block_meta.clone())
                            .collect()
                    });
                    jobs.push((
                        *seg_idx,
                        vschema.clone(),
                        all_bms.clone(),
                        pool,
                        cs.iter().any(|c| c.2),
                    ));
                }
            }
            planner.plan_batch(jobs, max_threads).await?
        } else {
            HashMap::new()
        };

        let mut seg_iter = segs.into_iter();
        while let Some((seg_idx, _, _, cs)) = seg_iter.next() {
            if let Some(cap) = max_segments
                && !seg_stats.contains_key(&seg_idx)
                && seg_stats.len() >= cap
            {
                exhausted_snapshot = false;
                break 'seg_batches;
            }
            let (seg_layout, sampled_empty) = vc_layouts.remove(&seg_idx).unwrap_or_default();
            if let Some(layout) = &seg_layout {
                segment_layouts.insert(seg_idx, Arc::new(layout.clone()));
            }
            let mut cand_iter = cs.into_iter();
            while let Some((mut part, needs_vc, _, strict_err)) = cand_iter.next() {
                if let Some(err) = strict_err {
                    return Err(err);
                }
                let sampled_pv = sampled_empty.get(&part.block_meta.location.0);
                if let Some(pv) = sampled_pv {
                    bypassed.rows += pv.rows;
                    bypassed.bytes += pv.bytes;
                }
                part.virtual_mode = match (needs_vc, seg_layout.is_some(), sampled_pv.is_some()) {
                    (true, true, false) => VirtualRefreshMode::BuildSidecar,
                    (true, _, true) => VirtualRefreshMode::StampEmpty,
                    _ => VirtualRefreshMode::None,
                };
                let (has_stored, has_index) = (part.has_stored(), part.has_index());
                if !has_stored
                    && !has_index
                    && part.virtual_mode != VirtualRefreshMode::BuildSidecar
                {
                    if part.virtual_mode == VirtualRefreshMode::StampEmpty
                        && let Some(entry) =
                            vc_ops::empty_virtual_paths_mutation(part.index, part.block_meta)
                    {
                        seg_stats.entry(seg_idx).or_default().1.virtual_blocks += 1;
                        pre_resolved_mutations.push(entry);
                    }
                    continue;
                }

                touched_stored.extend(part.stored_target_column_ids.iter().copied());
                touched_stored.extend(part.stored_coalesce_column_ids.iter().copied());
                touched_idx.extend(part.missing_indexes.iter().copied());

                let st = seg_stats.entry(seg_idx).or_default();
                st.0 += 1;
                st.1.record(
                    has_stored,
                    has_index,
                    part.virtual_mode != VirtualRefreshMode::None,
                );
                parts.push(part.create());

                if parts.len() >= user_limit {
                    exhausted_snapshot &= !(cand_iter.next().is_some()
                        || seg_iter.next().is_some()
                        || (b_idx + 1) * batch_sz < cand_segs.len());
                    break 'seg_batches;
                }
            }
        }
    }

    if let Some(t) = blk_filter
        && !matched_blk_filter
    {
        if skipped_claimed {
            return Ok(PlanOutcome::empty(true));
        }
        return Err(loc_err(component, "block_location", t));
    }
    if bypassed.rows > 0 || bypassed.bytes > 0 {
        ctx.get_scan_progress().incr(&bypassed);
    }
    if parts.is_empty() && pre_resolved_mutations.is_empty() {
        return Ok(PlanOutcome::empty(skipped_claimed));
    }
    let has_vec_idx = table
        .get_table_info()
        .meta
        .indexes
        .values()
        .any(|i| i.index_type == TableIndexType::Vector);
    let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;
    let expected_stored_columns = sws
        .fields()
        .iter()
        .filter(|f| touched_stored.contains(&f.column_id()))
        .filter_map(|f| stored_column::stored_sql(f).map(|s| (f.column_id(), s.to_string())))
        .collect();
    let presampled = vc_planner.map(|p| p.take_presampled()).unwrap_or_default();
    Ok(PlanOutcome::planned(
        PlannedUnifiedRefresh {
            snapshot,
            parts: cplan::Partitions::create(cplan::PartitionsShuffleKind::Mod, parts),
            spec_index_names: index_specs.iter().map(|s| s.index.name.clone()).collect(),
            active_indexes: touched_idx
                .into_iter()
                .map(|s| index_specs[s as usize].index.clone())
                .collect(),
            expected_stored_columns,
            segment_layouts,
            presampled_blocks: Arc::new(Mutex::new(presampled)),
            pre_resolved_mutations,
            table_meta_timestamps,
            seg_stats,
            exhausted_snapshot,
            deferred_vector_after_stored: has_vec_idx && !touched_stored.is_empty(),
        },
        skipped_claimed,
    ))
}
