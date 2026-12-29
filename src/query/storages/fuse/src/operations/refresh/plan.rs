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
use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use futures::future::try_join_all;
use parking_lot::Mutex;

use super::ledger::compute_refresh_digest;
use super::part::ComponentBlockCounts;
use super::part::SegmentRefreshStats;
use super::part::UnifiedRefreshPartInfo;
use super::part::VirtualRefreshMode;
use super::scan::location_not_found_error;
use super::scan::resolve_index_specs;
use super::scan::resolve_stored_targets;
use super::scan::selection_not_found_error;
use super::scan::unscheduled_stored_dependency;
use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::VirtualColumnBuilder;
use crate::operations::BlockMetaIndex;
use crate::operations::MutationLogEntry;
use crate::operations::PlanOutcome;
use crate::operations::stored_column;
use crate::operations::table_index;
use crate::operations::virtual_column;
use crate::pruning::FusePruner;
use crate::pruning::PrunedRefreshSegment;
use crate::pruning::SegmentLocation;

pub struct PlannedUnifiedRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: Partitions,
    pub active_indexes: Vec<TableIndex>,
    pub expected_stored_columns: Vec<(ColumnId, String)>,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub pre_resolved_mutations: Vec<MutationLogEntry>,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub seg_stats: HashMap<usize, SegmentRefreshStats>,
    pub fully_planned_segments: HashSet<usize>,
    pub exhausted_snapshot: bool,
    pub deferred_size_dependent: bool,
    pub distributable: bool,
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
        for stats in self.seg_stats.values() {
            components.merge(stats.components);
        }
        components
    }
}

/// Carries location-keyed verified segment state and object-existence checks across bounded
/// rounds of a multi-round `REFRESH`, invalidating automatically when definitions or schema change.
#[derive(Default)]
pub struct RefreshPlanCarry {
    plan_digest: Option<u64>,
    verified_segments: HashSet<String>,
    presence: Option<table_index::IndexPresence>,
}

impl RefreshPlanCarry {
    pub fn mark_verified_segment(&mut self, location: String) {
        self.verified_segments.insert(location);
    }

    pub fn is_verified_segment(&self, location: &str) -> bool {
        self.verified_segments.contains(location)
    }

    pub fn verified_segment_count(&self) -> usize {
        self.verified_segments.len()
    }
}

fn compute_plan_carry_digest(
    table: &FuseTable,
    component: &RefreshComponentFilter,
    vector_threshold: usize,
) -> u64 {
    let mut hasher = DefaultHasher::new();
    compute_refresh_digest(table, vector_threshold).hash(&mut hasher);
    format!("{component:?}").hash(&mut hasher);
    (
        table.change_tracking_enabled(),
        table.storage_format_as_parquet(),
        table.is_column_oriented(),
    )
        .hash(&mut hasher);
    for field in table.schema().fields() {
        (
            field.column_id(),
            field.name(),
            field.data_type().to_string(),
        )
            .hash(&mut hasher);
    }
    hasher.finish()
}

/// Optional scoping, bounds, and concurrency filters for planning a unified refresh round.
#[derive(Default)]
pub struct RefreshPlanOptions<'a> {
    pub push_down: Option<PushDownInfo>,
    pub location_selection: Option<RefreshSelection>,
    pub segment_locs: Option<Vec<Location>>,
    pub block_limit: Option<u64>,
    pub max_segments: Option<usize>,
    pub claimed_segments: Option<&'a HashSet<String>>,
    pub carry: Option<&'a mut RefreshPlanCarry>,
}

const VC_DISABLED_MSG: &str =
    "Virtual column write is disabled for table, set table option enable_virtual_column=true first";

struct CandidateBlock {
    part: UnifiedRefreshPartInfo,
    needs_virtual_column: bool,
    rewrote_variant: bool,
    strict_error: Option<ErrorCode>,
}

struct SegmentCandidates {
    segment_idx: usize,
    virtual_segment_schema: Option<VirtualSegmentSchema>,
    all_blocks: Arc<Vec<Arc<BlockMeta>>>,
    blocks: Vec<CandidateBlock>,
    fully_inspected: bool,
}

struct RefreshPlanConfig<'a> {
    table: &'a FuseTable,
    table_schema: TableSchemaRef,
    schema_with_stream: TableSchemaRef,
    stored_targets: Vec<TableField>,
    index_specs: Vec<Arc<table_index::IndexSpec>>,
    virtual_column_overwrite: Option<bool>,
    virtual_source_column_ids: HashSet<ColumnId>,
    vc_segment_mode: bool,
    strict_index_errors: bool,
    named_indexes_requested: bool,
    inspect_ctx: table_index::InspectContext,
    change_tracking: bool,
    policy: CachePolicy,
    io_concurrency: usize,
}

#[async_backtrace::framed]
async fn load_segment_batch(
    table: &FuseTable,
    table_schema: &TableSchemaRef,
    pruner: &mut Option<FusePruner>,
    snapshot_loc: &Option<String>,
    batch: &[(usize, Location)],
    policy: CachePolicy,
) -> Result<Vec<PrunedRefreshSegment>> {
    if let Some(pruner) = pruner.as_mut() {
        let locations = batch
            .iter()
            .map(|(segment_idx, location)| SegmentLocation {
                segment_idx: *segment_idx,
                location: location.clone(),
                snapshot_loc: snapshot_loc.clone(),
            })
            .collect();
        return pruner.refresh_pruning(locations, policy).await;
    }
    let owner = table.file_owner();
    let reader = SegmentInfoReader::new(table.get_operator(), table_schema.clone());
    let futures: Vec<_> = batch
        .iter()
        .map(|&(segment_idx, ref loc)| {
            let (owner, reader, loc) = (owner.clone(), reader.clone(), loc.clone());
            async move {
                let seg_cache = FuseCaches::instance().segments.with_policy(policy);
                let info = seg_cache.get_for_table(&owner, &reader, &loc).await?;
                let all_blocks = seg_cache.block_metas(&loc.0, || info.block_metas())?;
                let surviving_blocks = all_blocks.iter().cloned().enumerate().collect();
                Ok::<_, ErrorCode>(PrunedRefreshSegment {
                    segment_idx,
                    virtual_segment_schema: info.summary.virtual_segment_schema.clone(),
                    all_blocks,
                    surviving_blocks,
                })
            }
        })
        .collect();
    try_join_all(futures).await
}

fn block_matches_location(block_meta: &BlockMeta, target: &str) -> bool {
    block_meta.location.0 == target
        || block_meta
            .data_files()
            .iter()
            .any(|file| file.location == target)
}

#[async_backtrace::framed]
async fn inspect_segment_batch(
    config: &RefreshPlanConfig<'_>,
    snapshot_segments: &[Location],
    mut loaded_segments: Vec<PrunedRefreshSegment>,
    block_filter: Option<&str>,
    remaining_limit: Option<usize>,
    presence: &mut table_index::IndexPresence,
    newly_verified_segments: &mut Vec<String>,
    matched_block_filter: &mut bool,
    exhausted_snapshot: &mut bool,
) -> Result<Vec<SegmentCandidates>> {
    let mut candidates = Vec::new();
    let mut file_checks = Vec::new();
    let mut probe_jobs = Vec::new();
    let mut guaranteed = 0usize;
    let mut stop_segment = None;
    let mut partial_stop_segment = None;

    'scan: for (seg_pos, seg) in loaded_segments.iter().enumerate() {
        // Pure `REFRESH VIRTUAL COLUMN WHERE block_location = ...` selects the entire
        // segment holding the matched block so its layout stays segment-consistent.
        if config.vc_segment_mode
            && let Some(target) = block_filter
        {
            if !seg
                .surviving_blocks
                .iter()
                .any(|(_, bm)| block_matches_location(bm, target))
            {
                continue;
            }
            *matched_block_filter = true;
        }

        for (block_pos, (block_idx, block_meta)) in seg.surviving_blocks.iter().enumerate() {
            if !config.vc_segment_mode
                && let Some(target) = block_filter
            {
                if !block_matches_location(block_meta, target) {
                    continue;
                }
                *matched_block_filter = true;
            }

            let mut stored_ids = Vec::new();
            let mut rewrote_variant = false;
            for field in &config.stored_targets {
                if stored_column::has_unmaterialized_stored_column_in_block(block_meta, field) {
                    stored_ids.push(field.column_id());
                    rewrote_variant |= config
                        .virtual_source_column_ids
                        .contains(&field.column_id());
                }
            }
            let (coalesce_ids, materialize_stream_origin) = if stored_ids.is_empty() {
                (Vec::new(), false)
            } else {
                let coalesce = stored_column::secondary_coalesce_ids(
                    &config.schema_with_stream,
                    block_meta,
                    &stored_ids,
                );
                rewrote_variant |= coalesce
                    .iter()
                    .any(|id| config.virtual_source_column_ids.contains(id));
                let need_origin = config.change_tracking
                    && block_meta
                        .col_stats
                        .get(&ORIGIN_VERSION_COLUMN_ID)
                        .is_none_or(|stats| stats.null_count > 0);
                (coalesce, need_origin)
            };

            let slot = candidates.len();
            let mut missing_indexes = Vec::new();
            let mut probe_indexes = Vec::new();
            for (spec_idx, spec) in config.index_specs.iter().enumerate() {
                match spec.handler.inspect(spec, block_meta, &config.inspect_ctx) {
                    table_index::BlockIndexState::Clean => {}
                    table_index::BlockIndexState::Dirty => missing_indexes.push(spec_idx as u16),
                    table_index::BlockIndexState::VerifyObject(check) => {
                        file_checks.push((slot, spec_idx as u16, check));
                    }
                    table_index::BlockIndexState::ProbeStorage => {
                        probe_indexes.push(spec_idx as u16);
                    }
                }
            }
            if !probe_indexes.is_empty() {
                probe_jobs.push((slot, block_meta.clone(), probe_indexes));
            }

            let needs_virtual_column = config.virtual_column_overwrite.is_some_and(|overwrite| {
                virtual_column::needs_sidecar_refresh(block_meta, overwrite || rewrote_variant)
            });
            let is_guaranteed = !stored_ids.is_empty()
                || missing_indexes.iter().any(|&spec_idx| {
                    config.strict_index_errors
                        || unscheduled_stored_dependency(
                            &config.table_schema,
                            block_meta,
                            &config.index_specs[spec_idx as usize],
                            &stored_ids,
                        )
                        .1
                        .is_none()
                });
            let part = UnifiedRefreshPartInfo {
                index: BlockMetaIndex {
                    segment_idx: seg.segment_idx,
                    block_idx: *block_idx,
                },
                block_meta: block_meta.clone(),
                stored_target_column_ids: stored_ids,
                stored_coalesce_column_ids: coalesce_ids,
                materialize_stream_origin,
                missing_indexes,
                virtual_mode: VirtualRefreshMode::None,
            };
            candidates.push((seg_pos, CandidateBlock {
                part,
                needs_virtual_column,
                rewrote_variant,
                strict_error: None,
            }));
            if !config.vc_segment_mode && is_guaranteed {
                guaranteed += 1;
                if remaining_limit.is_some_and(|rem| guaranteed >= rem) {
                    let more_in_seg = block_pos + 1 < seg.surviving_blocks.len();
                    if more_in_seg {
                        partial_stop_segment = Some(seg_pos);
                    }
                    let has_more = more_in_seg
                        || loaded_segments[seg_pos + 1..]
                            .iter()
                            .any(|s| !s.surviving_blocks.is_empty());
                    *exhausted_snapshot &= !has_more;
                    stop_segment = Some(seg_pos);
                    break 'scan;
                }
            }
        }
        if config.vc_segment_mode && block_filter.is_some() {
            stop_segment = Some(seg_pos);
            break 'scan;
        }
    }
    if let Some(last) = stop_segment {
        loaded_segments.truncate(last + 1);
    }

    if !file_checks.is_empty() {
        let eager = remaining_limit.is_none_or(|rem| rem >= presence.threshold());
        for (slot, spec_idx) in presence
            .find_missing(&file_checks, config.io_concurrency, eager)
            .await?
        {
            candidates[slot].1.part.missing_indexes.push(spec_idx);
        }
    }
    if !probe_jobs.is_empty() {
        for (slot, missing) in table_index::probe_storage_dirty_indexes(
            &config.inspect_ctx,
            &config.index_specs,
            probe_jobs,
            config.io_concurrency,
        )
        .await?
        {
            candidates[slot].1.part.missing_indexes.extend(missing);
        }
    }

    let table_name = config.table.name();
    let mut segments: Vec<_> = loaded_segments
        .into_iter()
        .enumerate()
        .map(|(seg_pos, seg)| SegmentCandidates {
            segment_idx: seg.segment_idx,
            virtual_segment_schema: seg.virtual_segment_schema,
            all_blocks: seg.all_blocks,
            blocks: Vec::new(),
            fully_inspected: partial_stop_segment != Some(seg_pos),
        })
        .collect();
    for (seg_pos, mut cand) in candidates {
        cand.part.missing_indexes.sort_unstable();
        cand.part.missing_indexes.dedup();
        cand.part.missing_indexes.retain(|&spec_idx| {
            let spec = &config.index_specs[spec_idx as usize];
            let scheduled = &cand.part.stored_target_column_ids;
            let (on_stored, unmaterialized) = unscheduled_stored_dependency(
                &config.table_schema,
                &cand.part.block_meta,
                spec,
                scheduled,
            );
            if let Some(col) = unmaterialized {
                if config.strict_index_errors && cand.strict_error.is_none() {
                    let index_name = &spec.index.name;
                    cand.strict_error = Some(ErrorCode::BadArguments(format!(
                        "Cannot refresh index '{index_name}' on unmaterialized STORED column '{col}'; run `OPTIMIZE TABLE {table_name} REFRESH STORED COLUMN ({col})` first"
                    )));
                }
                return false;
            }
            config.named_indexes_requested
                || spec.handler.auto_refresh(&cand.part.block_meta, on_stored)
        });
        if cand.part.has_stored()
            || cand.part.has_index()
            || cand.needs_virtual_column
            || cand.strict_error.is_some()
        {
            segments[seg_pos].blocks.push(cand);
        }
    }
    if block_filter.is_none() {
        for seg in &segments {
            if seg.fully_inspected
                && seg.blocks.is_empty()
                && let Some(loc) = snapshot_segments.get(seg.segment_idx)
            {
                newly_verified_segments.push(loc.0.clone());
            }
        }
    }
    segments.retain(|seg| !seg.blocks.is_empty());
    Ok(segments)
}

fn build_vc_layout_job(
    segment: &SegmentCandidates,
    bound_pool: bool,
) -> Option<virtual_column::VcLayoutJob> {
    let dirty_vc_count = segment
        .blocks
        .iter()
        .filter(|cand| cand.needs_virtual_column)
        .count();
    if dirty_vc_count == 0 {
        return None;
    }
    let sample_pool = (bound_pool || dirty_vc_count < segment.all_blocks.len()).then(|| {
        segment
            .blocks
            .iter()
            .filter(|cand| cand.needs_virtual_column)
            .map(|cand| cand.part.block_meta.clone())
            .collect()
    });
    Some((
        segment.segment_idx,
        segment.virtual_segment_schema.clone(),
        segment.all_blocks.clone(),
        sample_pool,
        segment.blocks.iter().any(|cand| cand.rewrote_variant),
    ))
}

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
        segment_locs,
        block_limit: user_block_limit,
        max_segments,
        claimed_segments,
        mut carry,
    } = options;
    let empty_claims = HashSet::new();
    let claimed_segments = claimed_segments.unwrap_or(&empty_claims);

    let stored_targets = resolve_stored_targets(table, component)?;
    let index_specs = resolve_index_specs(table, component)?;
    if segment_locs.as_ref().is_some_and(Vec::is_empty) {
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
            return Err(selection_not_found_error(component, sel));
        }
        return Ok(PlanOutcome::empty(false));
    };

    let table_schema = table.schema();
    let schema_with_stream = table.schema_with_stream();
    let (vc_source_schema, vc_fields) = virtual_column::virtual_column_source_fields(&table_schema);
    let vc_policy = table.virtual_column_layout_policy();
    let virtual_column_overwrite = match component {
        RefreshComponentFilter::VirtualColumns { overwrite } => {
            if vc_fields.is_empty() {
                return Err(ErrorCode::VirtualColumnError(
                    "Virtual column only support variant type, but this table don't have variant type fields",
                ));
            }
            VirtualColumnBuilder::try_create(vc_source_schema.clone(), vc_policy)?;
            Some(*overwrite)
        }
        RefreshComponentFilter::All
            if table.enable_virtual_column()
                && table.storage_format_as_parquet()
                && !table.is_column_oriented()
                && !vc_fields.is_empty() =>
        {
            VirtualColumnBuilder::try_create(vc_source_schema.clone(), vc_policy)
                .ok()
                .map(|_| false)
        }
        _ => None,
    };

    if stored_targets.is_empty() && index_specs.is_empty() && virtual_column_overwrite.is_none() {
        return Ok(PlanOutcome::empty(false));
    }
    if snapshot.segments.is_empty() {
        return location_selection
            .as_ref()
            .map_or(Ok(PlanOutcome::empty(false)), |sel| {
                Err(selection_not_found_error(component, sel))
            });
    }

    let vector_build_threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    if let Some(c) = carry.as_deref_mut() {
        let digest = compute_plan_carry_digest(table, component, vector_build_threshold);
        if c.plan_digest != Some(digest) {
            c.plan_digest = Some(digest);
            c.verified_segments.clear();
        } else {
            let live: HashSet<&str> = snapshot.segments.iter().map(|(p, _)| p.as_str()).collect();
            c.verified_segments.retain(|p| live.contains(p.as_str()));
        }
    }

    let (segment_filter, block_filter) = match &location_selection {
        Some(RefreshSelection::SegmentLocation(loc)) => (Some(loc.as_str()), None),
        Some(RefreshSelection::BlockLocation(loc)) => (None, Some(loc.as_str())),
        None => (None, None),
    };
    let segment_allow_list = segment_locs.as_deref();

    let mut matched_segment = false;
    let mut skipped_claimed = false;
    let mut candidate_segments = Vec::new();
    for (segment_idx, loc) in snapshot.segments.iter().enumerate() {
        if let Some(target) = segment_filter {
            if loc.0 != target {
                continue;
            }
            matched_segment = true;
        }
        if segment_allow_list.is_none_or(|allowed| allowed.contains(loc)) {
            if claimed_segments.contains(&loc.0) {
                skipped_claimed = true;
                continue;
            }
            if block_filter.is_none()
                && carry
                    .as_deref()
                    .is_some_and(|c| c.is_verified_segment(&loc.0))
            {
                continue;
            }
            candidate_segments.push((segment_idx, loc.clone()));
        }
    }
    if let Some(target) = segment_filter
        && !matched_segment
    {
        return Err(location_not_found_error(
            component,
            "segment_location",
            target,
        ));
    }
    if candidate_segments.is_empty() {
        return match (&location_selection, skipped_claimed) {
            (Some(sel @ RefreshSelection::BlockLocation(_)), false) => {
                Err(selection_not_found_error(component, sel))
            }
            _ => Ok(PlanOutcome::empty(skipped_claimed)),
        };
    }

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let user_limit =
        user_block_limit.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let expected_blocks = user_limit.min(snapshot.summary.block_count as usize).max(1);
    let list_cap = expected_blocks.saturating_mul(8).clamp(4_096, 1_000_000);
    let mut presence = match carry.as_deref_mut().and_then(|c| c.presence.take()) {
        Some(mut cached) => {
            cached.rebind(table.get_operator(), Some(ctx.clone()), list_cap);
            cached
        }
        None => table_index::IndexPresence::new(table.get_operator(), Some(ctx.clone()), list_cap),
    };
    let has_pruner = push_down.is_some();
    let vc_segment_mode =
        matches!(component, RefreshComponentFilter::VirtualColumns { .. }) && !has_pruner;
    let mut pruner = push_down
        .map(|pd| {
            table.build_fuse_pruner(
                ctx.clone(),
                Some(pd),
                schema_with_stream.clone(),
                table.get_operator(),
                &[],
            )
        })
        .transpose()?;
    let snapshot_loc = has_pruner
        .then(|| {
            table
                .meta_location_generator()
                .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)
        })
        .transpose()?;
    let virtual_source_column_ids: HashSet<_> = vc_source_schema
        .fields()
        .iter()
        .map(|f| f.column_id)
        .collect();
    let vc_planner = virtual_column_overwrite
        .map(|overwrite| {
            virtual_column::SegmentPlanner::try_create(
                ctx.clone(),
                table,
                vc_source_schema,
                vc_fields,
                overwrite,
            )
        })
        .transpose()?;

    let config = RefreshPlanConfig {
        table,
        table_schema,
        schema_with_stream: schema_with_stream.clone(),
        stored_targets,
        index_specs,
        virtual_column_overwrite,
        virtual_source_column_ids,
        vc_segment_mode,
        strict_index_errors: matches!(component, RefreshComponentFilter::Indexes { .. }),
        named_indexes_requested: matches!(
            component,
            RefreshComponentFilter::Indexes { names, .. } if !names.is_empty()
        ),
        inspect_ctx: table_index::InspectContext {
            operator: table.get_operator(),
            cache_policy: ctx_policy,
            thresholds: table.get_block_thresholds(),
            vector_build_threshold,
        },
        change_tracking: table.change_tracking_enabled(),
        policy,
        io_concurrency: (max_threads * 4).clamp(32, 128),
    };

    let batch_size = if user_limit < usize::MAX {
        user_limit.div_ceil(8).clamp(1, max_threads.clamp(1, 16))
    } else if block_filter.is_some() {
        max_threads.clamp(1, 4)
    } else {
        (max_threads * 2).clamp(16, 64)
    };
    let sample_sequentially =
        user_limit < usize::MAX || block_filter.is_some() || max_segments.is_some();
    let bound_pool = user_limit < usize::MAX || has_pruner || block_filter.is_some();

    let mut parts = Vec::new();
    let mut pre_resolved_mutations = Vec::new();
    let mut segment_layouts = HashMap::new();
    let mut seg_stats = HashMap::<usize, SegmentRefreshStats>::new();
    let mut fully_planned_segments = HashSet::new();
    let mut newly_verified_segments = Vec::new();
    let mut touched_stored = HashSet::new();
    let mut touched_indexes = BTreeSet::new();
    let mut bypassed_progress = ProgressValues::default();
    let mut vc_selected_blocks = 0usize;
    let mut matched_block_filter = false;
    let mut exhausted_snapshot = true;

    'segment_batches: for (batch_idx, batch) in candidate_segments.chunks(batch_size).enumerate() {
        ctx.check_aborting()
            .map_err(|e| e.with_context("planning unified refresh"))?;
        if ctx.get_abort_notify().has_notified() {
            return Err(ErrorCode::aborting().with_context("planning unified refresh"));
        }
        ctx.set_status_info(&format!(
            "Looking for blocks to refresh: segments={}/{} blocks={}",
            batch_idx * batch_size,
            candidate_segments.len(),
            parts.len(),
        ));
        let remaining_limit =
            (user_limit < usize::MAX).then(|| user_limit.saturating_sub(parts.len()));
        if !vc_segment_mode && remaining_limit == Some(0) {
            exhausted_snapshot = false;
            break;
        }

        let loaded_segments = load_segment_batch(
            table,
            &config.table_schema,
            &mut pruner,
            &snapshot_loc,
            batch,
            config.policy,
        )
        .await?;
        let segments = inspect_segment_batch(
            &config,
            &snapshot.segments,
            loaded_segments,
            block_filter,
            remaining_limit,
            &mut presence,
            &mut newly_verified_segments,
            &mut matched_block_filter,
            &mut exhausted_snapshot,
        )
        .await?;

        let mut vc_layouts = if let Some(planner) = &vc_planner
            && !sample_sequentially
        {
            let jobs: Vec<_> = segments
                .iter()
                .filter_map(|seg| build_vc_layout_job(seg, bound_pool))
                .collect();
            planner.plan_batch(jobs, max_threads).await?
        } else {
            HashMap::new()
        };

        let mut seg_iter = segments.into_iter();
        while let Some(seg) = seg_iter.next() {
            let segment_idx = seg.segment_idx;
            if let Some(cap) = max_segments
                && !seg_stats.contains_key(&segment_idx)
                && seg_stats.len() >= cap
            {
                exhausted_snapshot = false;
                break 'segment_batches;
            }
            if vc_segment_mode
                && virtual_column::exceeds_segment_limit(
                    user_limit,
                    vc_selected_blocks,
                    seg.blocks.len(),
                )
            {
                exhausted_snapshot = false;
                break 'segment_batches;
            }

            let (seg_layout, sampled_empty) = if let Some(planner) = &vc_planner
                && sample_sequentially
            {
                match build_vc_layout_job(&seg, bound_pool) {
                    Some(job) => planner.plan_one(job, max_threads).await?,
                    None => Default::default(),
                }
            } else {
                vc_layouts.remove(&segment_idx).unwrap_or_default()
            };

            let has_layout = seg_layout.is_some();
            if let Some(layout) = seg_layout {
                segment_layouts.insert(segment_idx, Arc::new(layout));
            }
            if vc_segment_mode && has_layout {
                vc_selected_blocks += seg.blocks.len();
            }

            let mut seg_complete = seg.fully_inspected;
            let mut stopped_on_block_limit = false;
            let mut cand_iter = seg.blocks.into_iter();
            while let Some(CandidateBlock {
                mut part,
                needs_virtual_column,
                strict_error,
                ..
            }) = cand_iter.next()
            {
                if let Some(err) = strict_error {
                    return Err(err);
                }
                let sampled_pv = sampled_empty.get(&part.block_meta.location.0);
                if let Some(pv) = sampled_pv {
                    bypassed_progress.rows += pv.rows;
                    bypassed_progress.bytes += pv.bytes;
                }
                part.virtual_mode = match (needs_virtual_column, has_layout, sampled_pv.is_some()) {
                    (true, true, false) => VirtualRefreshMode::BuildSidecar,
                    (true, _, true) => VirtualRefreshMode::StampEmpty,
                    _ => VirtualRefreshMode::None,
                };
                let (has_stored, has_index) = (part.has_stored(), part.has_index());
                if !has_stored
                    && !has_index
                    && part.virtual_mode != VirtualRefreshMode::BuildSidecar
                {
                    if part.virtual_mode == VirtualRefreshMode::StampEmpty {
                        if let Some(entry) = virtual_column::empty_virtual_paths_mutation(
                            part.index,
                            part.block_meta,
                        ) {
                            let stats = seg_stats.entry(segment_idx).or_default();
                            stats.components.virtual_blocks += 1;
                            if vc_segment_mode && has_layout {
                                stats.blocks += 1;
                            }
                            pre_resolved_mutations.push(entry);
                        } else if vc_segment_mode && has_layout {
                            seg_stats.entry(segment_idx).or_default().blocks += 1;
                        }
                    }
                    continue;
                }

                touched_stored.extend(part.stored_target_column_ids.iter().copied());
                touched_stored.extend(part.stored_coalesce_column_ids.iter().copied());
                touched_indexes.extend(part.missing_indexes.iter().copied());

                let stats = seg_stats.entry(segment_idx).or_default();
                stats.blocks += 1;
                stats.components.record(
                    has_stored,
                    has_index,
                    part.virtual_mode != VirtualRefreshMode::None,
                );
                parts.push(part);

                if !vc_segment_mode && parts.len() >= user_limit {
                    let more_in_seg = cand_iter.next().is_some();
                    if more_in_seg {
                        seg_complete = false;
                    }
                    exhausted_snapshot &= !(more_in_seg
                        || seg_iter.next().is_some()
                        || (batch_idx + 1) * batch_size < candidate_segments.len());
                    stopped_on_block_limit = true;
                    break;
                }
            }
            if seg_complete && seg_stats.contains_key(&segment_idx) {
                fully_planned_segments.insert(segment_idx);
            }
            if stopped_on_block_limit {
                break 'segment_batches;
            }

            if vc_segment_mode {
                if block_filter.is_some() {
                    break 'segment_batches;
                }
                if vc_selected_blocks >= user_limit
                    || max_segments.is_some_and(|cap| seg_stats.len() >= cap)
                {
                    let more_segments = seg_iter.next().is_some()
                        || (batch_idx + 1) * batch_size < candidate_segments.len();
                    exhausted_snapshot &= !more_segments;
                    break 'segment_batches;
                }
            }
        }
        if vc_segment_mode && matched_block_filter {
            break 'segment_batches;
        }
    }

    if let Some(c) = carry {
        c.presence = Some(presence);
        c.verified_segments.extend(newly_verified_segments);
    }

    if let Some(target) = block_filter
        && !matched_block_filter
    {
        if skipped_claimed {
            return Ok(PlanOutcome::empty(true));
        }
        return Err(location_not_found_error(
            component,
            "block_location",
            target,
        ));
    }
    if bypassed_progress.rows > 0 || bypassed_progress.bytes > 0 {
        ctx.get_scan_progress().incr(&bypassed_progress);
    }
    if parts.is_empty() && pre_resolved_mutations.is_empty() {
        return Ok(PlanOutcome::empty(skipped_claimed));
    }

    // Remap `part.missing_indexes` onto dense `0..active_indexes.len()` so workers only build
    // (and fetch user dictionaries for) indexes actually touched in this round.
    let active_spec_indices: Vec<u16> = touched_indexes.into_iter().collect();
    let index_remap: HashMap<u16, u16> = active_spec_indices
        .iter()
        .enumerate()
        .map(|(new_idx, &old_idx)| (old_idx, new_idx as u16))
        .collect();
    let distributable = active_spec_indices
        .iter()
        .all(|&old_idx| config.index_specs[old_idx as usize].handler.distributable());
    let active_indexes: Vec<TableIndex> = active_spec_indices
        .into_iter()
        .map(|old_idx| config.index_specs[old_idx as usize].index.clone())
        .collect();
    let part_ptrs: Vec<PartInfoPtr> = parts
        .into_iter()
        .map(|mut part| {
            for idx in &mut part.missing_indexes {
                *idx = index_remap[idx];
            }
            part.create()
        })
        .collect();

    let deferred_size_dependent =
        !touched_stored.is_empty() && table_index::has_size_dependent_index(table);
    let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;
    let expected_stored_columns = schema_with_stream
        .fields()
        .iter()
        .filter(|field| touched_stored.contains(&field.column_id()))
        .filter_map(|field| {
            stored_column::stored_sql(field).map(|sql| (field.column_id(), sql.to_string()))
        })
        .collect();
    let presampled = vc_planner.map(|p| p.take_presampled()).unwrap_or_default();
    Ok(PlanOutcome::planned(
        PlannedUnifiedRefresh {
            snapshot,
            parts: Partitions::create(PartitionsShuffleKind::Mod, part_ptrs),
            active_indexes,
            expected_stored_columns,
            segment_layouts,
            presampled_blocks: Arc::new(Mutex::new(presampled)),
            pre_resolved_mutations,
            table_meta_timestamps,
            seg_stats,
            fully_planned_segments,
            exhausted_snapshot: exhausted_snapshot && !skipped_claimed,
            deferred_size_dependent,
            distributable,
        },
        skipped_claimed,
    ))
}
