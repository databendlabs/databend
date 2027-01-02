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

// Logs from this module will show up as "[FUSE-PARTITIONS] ...".
databend_common_tracing::register_module_tag!("[FUSE-PARTITIONS]");

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use async_channel::Sender;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PruningStatistics;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReadPartitionsPruningMode;
use databend_common_catalog::plan::TopK;
use databend_common_catalog::plan::VirtualColumnInfo;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::table::ReusablePrunedMetas;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::ColumnId;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_io::prelude::bincode_serialize_into_buf;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::secondary_index::PinnedSecondaryIndex;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::Pipeline;
use databend_common_storage::ColumnNode;
use databend_common_storage::ColumnNodes;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::DEFAULT_NGRAM_FALSE_POSITIVE_RATE;
use databend_storages_common_index::NgramArgs;
use databend_storages_common_index::NgramHashAlgorithm;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::RuntimeFilterPruneContext;
use databend_storages_common_pruner::TopNPruner;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentZoneMapMeta;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::column_oriented_segment::BLOCK_SIZE;
use databend_storages_common_table_meta::meta::column_oriented_segment::BLOOM_FILTER_INDEX_LOCATION;
use databend_storages_common_table_meta::meta::column_oriented_segment::BLOOM_FILTER_INDEX_SIZE;
use databend_storages_common_table_meta::meta::column_oriented_segment::CLUSTER_STATS;
use databend_storages_common_table_meta::meta::column_oriented_segment::COMPRESSION;
use databend_storages_common_table_meta::meta::column_oriented_segment::CREATE_ON;
use databend_storages_common_table_meta::meta::column_oriented_segment::FILE_SIZE;
use databend_storages_common_table_meta::meta::column_oriented_segment::INVERTED_INDEX_METAS;
use databend_storages_common_table_meta::meta::column_oriented_segment::INVERTED_INDEX_SIZE;
use databend_storages_common_table_meta::meta::column_oriented_segment::LOCATION;
use databend_storages_common_table_meta::meta::column_oriented_segment::NGRAM_FILTER_INDEX_SIZE;
use databend_storages_common_table_meta::meta::column_oriented_segment::ROW_COUNT;
use databend_storages_common_table_meta::meta::column_oriented_segment::meta_name;
use databend_storages_common_table_meta::meta::column_oriented_segment::stat_name;
use databend_storages_common_table_meta::table::ChangeType;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_BLOOM_SIZE;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_FALSE_POSITIVE_RATE;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_GRAM_SIZE;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_HASH_ALGORITHM;
use itertools::Itertools;
use log::info;
use log::warn;
use opendal::Operator;
use sha2::Digest;
use sha2::Sha256;

use crate::FuseLazyPartInfo;
use crate::FuseSegmentFormat;
use crate::FuseTable;
use crate::fuse_part::FuseBlockPartInfo;
use crate::fuse_part::PartColumnGroup;
use crate::io::BloomIndexRebuilder;
use crate::io::FuseCaches;
use crate::operations::has_unmaterialized_stored_column_in_block;
use crate::pruning::BlockPruner;
use crate::pruning::FusePruner;
use crate::pruning::SegmentLocation;
use crate::pruning::SegmentPruner;
use crate::pruning::VectorIndexPruner;
use crate::pruning::table_sample;
use crate::pruning_pipeline::AsyncBlockPruneTransform;
use crate::pruning_pipeline::ColumnOrientedBlockPruneSink;
use crate::pruning_pipeline::ExtractSegmentTransform;
use crate::pruning_pipeline::LazySegmentQueue;
use crate::pruning_pipeline::LazySegmentReceiverSource;
use crate::pruning_pipeline::PrunedColumnOrientedSegmentMeta;
use crate::pruning_pipeline::PrunedCompactSegmentMeta;
use crate::pruning_pipeline::PrunedSegmentMeta;
use crate::pruning_pipeline::RuntimeTopNSegmentReorder;
use crate::pruning_pipeline::SampleBlockMetasTransform;
use crate::pruning_pipeline::SegmentPruneTransform;
use crate::pruning_pipeline::SendPartInfoSink;
use crate::pruning_pipeline::SendPartState;
use crate::pruning_pipeline::SyncBlockPruneTransform;
use crate::pruning_pipeline::TopNPruneTransform;
use crate::pruning_pipeline::VectorIndexPruneTransform;
use crate::secondary_index::SecondaryIndexPruner;
use crate::secondary_index::SegmentCoverage;
use crate::secondary_index::pin_secondary_indexes;
use crate::secondary_index::prune_cache_key as secondary_index_prune_cache_key;
use crate::segment_format_from_location;
use crate::segment_zone_map::SegmentZoneMapReader;
use crate::segment_zone_map::prune_segments_by_zone_map;

const DEFAULT_GRAM_SIZE: usize = 3;
const DEFAULT_BLOOM_SIZE: u64 = 1024 * 1024;

/// Result of one segment zone map pruning step, reported in the pruning stats.
#[derive(Clone, Copy)]
struct SegmentZoneMapPruning {
    before: usize,
    after: usize,
    cost: Duration,
}

impl SegmentZoneMapPruning {
    fn record(&self, stats: &mut PruningStatistics) {
        stats.segments_zone_map_pruning_before = self.before;
        stats.segments_zone_map_pruning_after = self.after;
        stats.segments_zone_map_pruning_cost = self.cost.as_micros().max(1) as u64;
    }
}

struct SnapshotReadInfo {
    snapshot: Arc<TableSnapshot>,
    snapshot_id: SnapshotId,
    snapshot_location: String,
    /// Segments to prune, each with its position in the snapshot.
    segment_locations: Vec<(usize, Location)>,
    segment_zone_map: Option<SegmentZoneMapMeta>,
    row_count: usize,
    compressed_byte_size: usize,
    block_count: usize,
}

type IndexedBlockMetas = Vec<(BlockMetaIndex, Arc<BlockMeta>)>;
type PrunedBlockMetas = Vec<(Option<BlockMetaIndex>, Arc<BlockMeta>)>;

#[derive(Clone)]
struct ReusableFusePrunedMetas {
    segment_locations: Vec<SegmentLocation>,
    block_metas: IndexedBlockMetas,
}

impl SnapshotReadInfo {
    fn segment_count(&self) -> usize {
        self.segment_locations.len()
    }

    fn pruning_segments(&self) -> Vec<SegmentLocation> {
        let snapshot_loc = Some(self.snapshot_location.clone());
        self.segment_locations
            .iter()
            .map(|(segment_idx, location)| SegmentLocation {
                segment_idx: *segment_idx,
                location: location.clone(),
                snapshot_loc: snapshot_loc.clone(),
            })
            .collect()
    }
}

fn read_partitions_pruning_mode(push_downs: &Option<PushDownInfo>) -> ReadPartitionsPruningMode {
    push_downs
        .as_ref()
        .map(|push_downs| push_downs.read_partitions_pruning_mode)
        .unwrap_or_default()
}

/// Both segment formats need statistics for the scan, not just its output.
/// `None` means read all statistics.
fn projected_stat_columns(
    schema: &TableSchema,
    push: Option<&PushDownInfo>,
    runtime: Option<&RuntimeFilterPruneContext>,
    internal_columns: Option<&HashSet<String>>,
) -> Option<HashSet<ColumnId>> {
    let push = push?;
    let mut ids = push
        .projection
        .as_ref()?
        .project_schema(schema)
        .to_leaf_column_id_set();
    // PushDownInfo can also be constructed directly with filter-only columns.
    let expressions = push
        .filters
        .iter()
        .chain(&push.secure_filters)
        .map(|f| &f.filter)
        .chain(push.prewhere.iter().map(|p| &p.filter))
        .chain(push.order_by.iter().map(|(expr, _, _)| expr));
    for name in expressions.flat_map(|expr| expr.column_refs().into_keys()) {
        if !internal_columns.is_some_and(|names| names.contains(&name)) {
            ids.extend(schema.inner_column(&name)?.leaf_column_ids());
        }
    }
    if let Some(virtual_columns) = &push.virtual_column {
        ids.extend(&virtual_columns.source_column_ids);
    }
    if let Some(index) = &push.vector_index {
        ids.insert(index.column_id);
    }
    if let Some(runtime) = runtime {
        ids.extend(runtime.statistics_column_ids());
    }
    let leaves = schema
        .fields()
        .iter()
        .map(|f| f.data_type().num_leaf_columns())
        .sum::<usize>();
    (ids.len() < leaves).then_some(ids)
}

fn enable_prune_cache_for_query(ctx: &Arc<dyn TableContext>) -> Result<bool> {
    Ok(ctx.get_settings().get_enable_prune_cache()?
        && !matches!(ctx.get_query_kind(), QueryKind::Explain))
}

fn same_segment_locations(left: &[SegmentLocation], right: &[SegmentLocation]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            left.segment_idx == right.segment_idx
                && left.location == right.location
                && left.snapshot_loc == right.snapshot_loc
        })
}

/// Settings that change vector index pruning results; part of the prune cache key
/// of vector index queries.
struct VectorPruneSettings {
    refine_factor: f64,
    search_ef: u64,
    enable_block_pruning: bool,
}

fn vector_prune_settings(
    ctx: &Arc<dyn TableContext>,
    push_downs: &PushDownInfo,
) -> Result<Option<VectorPruneSettings>> {
    if push_downs.vector_index.is_none() {
        return Ok(None);
    }
    let settings = ctx.get_settings();
    Ok(Some(VectorPruneSettings {
        refine_factor: settings.get_vector_refine_factor()?,
        search_ef: settings.get_vector_search_ef()?,
        enable_block_pruning: settings.get_enable_vector_block_pruning()?,
    }))
}

/// Builds the key of the global prune cache for a deterministic push-down.
///
/// The key must identify everything that decides which blocks survive pruning:
/// - the segments, by `Debug` (indexes and location strings only);
/// - the push-down, by bincode. `Debug` is not exact here: it prints float
///   constants rounded to 10 fractional digits, so `f >= 0` and `f >= 1e-11`
///   would share a key;
/// - the function context, because pruning evaluates the filter with it (for
///   example, `to_date(ts)` depends on the session time zone). `now` is left
///   out: it differs per query, and functions that read it are
///   non-deterministic, so their push-downs are not cached;
/// - the settings that change vector index pruning (`vector_prune_settings`);
/// - the snapshots of the SECONDARY indexes pruning with, which a refresh changes;
/// - whether the result is of a whole scan, pruned where it is planned, or of the lazy
///   segments of one node, whose statistics cover only them: both may prune the same
///   segments.
///
/// Returns `None` (do not cache) for a non-deterministic push-down, or if the
/// push-down cannot be serialized.
fn deterministic_prune_cache_key(
    func_ctx: &FunctionContext,
    segments_location: &[SegmentLocation],
    push_downs: &PushDownInfo,
    vector_settings: Option<VectorPruneSettings>,
    secondary_indexes: &[PinnedSecondaryIndex],
    whole_scan: bool,
) -> Option<String> {
    if !push_downs.is_deterministic || !push_downs.runtime_filter_probe_columns.is_empty() {
        return None;
    }

    let mut push_downs_bytes = Vec::new();
    if let Err(cause) = bincode_serialize_into_buf(&mut push_downs_bytes, push_downs) {
        log::warn!("Skip prune cache, cannot serialize push downs: {}", cause);
        return None;
    }

    let func_ctx = FunctionContext {
        now: Default::default(),
        ..func_ctx.clone()
    };
    let segments = format!("{:?}", segments_location);
    let func_ctx = format!("{:?}", func_ctx);
    let vector_settings = match vector_settings {
        Some(VectorPruneSettings {
            refine_factor,
            search_ef,
            enable_block_pruning,
        }) => format!("{refine_factor:?}:{search_ef}:{enable_block_pruning}"),
        None => String::new(),
    };

    let secondary_indexes = secondary_index_prune_cache_key(secondary_indexes);

    // Prefix each part with its length, so that parts cannot run into each other.
    let mut hasher = Sha256::new();
    for part in [
        segments.as_bytes(),
        &push_downs_bytes,
        func_ctx.as_bytes(),
        vector_settings.as_bytes(),
        secondary_indexes.as_bytes(),
        &[u8::from(whole_scan)],
    ] {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    Some(format!("{:x}", hasher.finalize()))
}

/// The most segments the SECONDARY indexes of a scan may leave for it to be pruned on the
/// node that plans it, instead of on every node. Of a segment an index hits, only the blocks
/// it names are kept, without reading their Bloom filters of the indexed column, so pruning
/// it costs about its segment file.
const MAX_LOCAL_SECONDARY_INDEX_SEGMENTS: usize = 256;
/// The most segments per node no index covers for a scan to be pruned on the node that plans
/// it: all their blocks go through the other pruners, as the blocks of a table without index.
const MAX_LOCAL_UNCOVERED_SEGMENTS_PER_NODE: usize = 4;

/// Drops from `segments` those the SECONDARY indexes of `pruner` drop, loading them. Returns
/// whether the scan is to be pruned on this node, by `pruner`, rather than on each of
/// `nodes_num` nodes.
async fn prune_segments_by_secondary_indexes(
    pruner: &FusePruner,
    segments: &mut Vec<(usize, Location)>,
    nodes_num: usize,
) -> Result<bool> {
    let pruning_ctx = &pruner.pruning_ctx;
    let Some(indexes) = &pruning_ctx.secondary_index_pruner else {
        return Ok(false);
    };
    let start = Instant::now();
    let before = segments.len();
    let mut uncovered = 0;
    let mut kept = Vec::with_capacity(before);
    for (segment_idx, location) in std::mem::take(segments) {
        pruning_ctx.check_aborting()?;
        match indexes.segment_coverage(pruning_ctx, &location.0).await? {
            SegmentCoverage::Missed => {}
            SegmentCoverage::Hit => kept.push((segment_idx, location)),
            SegmentCoverage::Uncovered => {
                uncovered += 1;
                kept.push((segment_idx, location));
            }
        }
    }
    let local = kept.len() <= MAX_LOCAL_SECONDARY_INDEX_SEGMENTS
        && uncovered <= nodes_num * MAX_LOCAL_UNCOVERED_SEGMENTS_PER_NODE;
    info!(
        "SECONDARY indexes keep {} of {before} segments, {uncovered} not covered, cost {:?}: pruned on {}",
        kept.len(),
        start.elapsed(),
        if local { "this node" } else { "every node" },
    );
    *segments = kept;
    Ok(local)
}

impl FuseTable {
    async fn read_snapshot_info(&self) -> Result<Option<SnapshotReadInfo>> {
        let snapshot = self.read_table_snapshot().await?;
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };

        let segment_locations = snapshot.segments.iter().cloned().enumerate().collect();
        let snapshot_location = self
            .meta_location_generator
            .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)?;

        Ok(Some(SnapshotReadInfo {
            snapshot_id: snapshot.snapshot_id,
            snapshot_location,
            segment_locations,
            segment_zone_map: snapshot.segment_zone_map.clone(),
            row_count: snapshot.summary.row_count as usize,
            compressed_byte_size: snapshot.summary.compressed_byte_size as usize,
            block_count: snapshot.summary.block_count as usize,
            snapshot,
        }))
    }

    /// Drop segments the snapshot's segment zone map proves irrelevant to the
    /// filter, returning the before/after counts. Failures only disable this step;
    /// regular segment pruning still runs.
    async fn apply_segment_zone_map(
        &self,
        ctx: &Arc<dyn TableContext>,
        push_downs: &Option<PushDownInfo>,
        read_info: &mut SnapshotReadInfo,
    ) -> Option<SegmentZoneMapPruning> {
        let meta = read_info.segment_zone_map.as_ref()?;
        let enabled = ctx
            .get_settings()
            .get_enable_segment_zone_map_pruning()
            .unwrap_or(false);
        if !enabled || self.is_column_oriented() {
            return None;
        }
        let filters = push_downs.as_ref()?.effective_filters(&BUILTIN_FUNCTIONS)?;
        let filter = filters.filter.as_expr(&BUILTIN_FUNCTIONS);
        let func_ctx = ctx.get_function_context().ok()?;
        let concurrency = ctx.get_settings().get_max_threads().ok()? as usize;
        let read_settings = ReadSettings::from_ctx(ctx).ok()?;
        let reader =
            SegmentZoneMapReader::new(self.operator.clone(), ctx.cache_policy(), read_settings);

        let start = Instant::now();
        let before = read_info.segment_locations.len();
        let schema = self.schema_with_stream();
        let segments = &read_info.segment_locations;
        let pruned = prune_segments_by_zone_map(
            &reader,
            meta,
            func_ctx,
            &schema,
            &filter,
            segments,
            concurrency,
        );
        match pruned.await {
            Ok(kept) => read_info.segment_locations = kept,
            Err(e) => {
                warn!(
                    "skip segment zone map {} of table {}: {}",
                    meta.location.0, self.table_info.desc, e
                );
                return None;
            }
        }
        let after = read_info.segment_locations.len();
        info!(
            "segment zone map of table {}: {before} to {after} segments",
            self.table_info.desc
        );
        Some(SegmentZoneMapPruning {
            before,
            after,
            cost: start.elapsed(),
        })
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn do_read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        let (statistics, partitions, _) = self
            .do_read_partitions_with_reusable_pruned_metas(ctx, push_downs, _dry_run, None)
            .await?;
        Ok((statistics, partitions))
    }

    pub async fn do_read_partitions_with_reusable_pruned_metas(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
        reusable_pruned_metas: Option<ReusablePrunedMetas>,
    ) -> Result<(PartStatistics, Partitions, Option<ReusablePrunedMetas>)> {
        let pruning_mode = read_partitions_pruning_mode(&push_downs);
        let distributed_pruning = ctx.get_settings().get_enable_distributed_pruning()?;
        if let Some(changes_desc) = &self.changes_desc {
            // For "ANALYZE TABLE" statement, we need set the default change type to "Insert".
            let change_type = push_downs.as_ref().map_or(ChangeType::Insert, |v| {
                v.change_type.clone().unwrap_or(ChangeType::Insert)
            });
            return self
                .do_read_changes_partitions(ctx, push_downs, change_type, &changes_desc.location)
                .await
                .map(|(statistics, partitions)| (statistics, partitions, None));
        }

        let read_info = self.read_snapshot_info().await?;

        info!(
            "Reading partitions for table {}, snapshot: {:?}",
            self.name(),
            read_info.as_ref().map(|read_info| read_info.snapshot_id)
        );
        match read_info {
            Some(mut read_info) => {
                let zone_map_pruning = self
                    .apply_segment_zone_map(&ctx, &push_downs, &mut read_info)
                    .await;
                let segment_len = read_info.segment_count();
                let secondary_indexes =
                    if segment_len > 0 && pruning_mode == ReadPartitionsPruningMode::Normal {
                        pin_secondary_indexes(&ctx, self, &push_downs, &read_info.snapshot).await?
                    } else {
                        vec![]
                    };

                let mut nodes_num = 1;
                let cluster = ctx.get_cluster();

                if !cluster.is_empty() {
                    nodes_num = cluster.nodes.len();
                }

                let runtime_index = push_downs.as_ref().is_some_and(|push| {
                    secondary_indexes
                        .iter()
                        .any(|pin| push.runtime_filter_probe_columns.contains(&pin.column_id))
                });
                let mut distribute = pruning_mode == ReadPartitionsPruningMode::Normal
                    && (self.is_column_oriented()
                        || (segment_len > nodes_num && distributed_pruning)
                        || runtime_index);
                // Every node that prunes lazy segments would load the SECONDARY indexes of the
                // scan again: they prune the segments here, once, and a scan they leave few
                // segments to is pruned here, its blocks shuffled to the nodes.
                let mut pruner = None;
                if distribute && !runtime_index && !secondary_indexes.is_empty() {
                    let cache_key = self.snapshot_prune_cache_key(
                        &ctx,
                        &push_downs,
                        pruning_mode,
                        &read_info.pruning_segments(),
                        &secondary_indexes,
                    )?;
                    if let Some((mut statistics, partitions)) = Self::check_prune_cache(&cache_key)
                    {
                        info!("Retrieved snapshot block pruning result from cache");
                        if let Some(pruning) = zone_map_pruning {
                            pruning.record(&mut statistics.pruning_stats);
                        }
                        return Ok((statistics, partitions, None));
                    }
                    let loaded = self.build_fuse_pruner(
                        ctx.clone(),
                        push_downs.clone(),
                        self.schema_with_stream(),
                        self.operator.clone(),
                        &secondary_indexes,
                    )?;
                    let mut kept = read_info.segment_locations.clone();
                    if prune_segments_by_secondary_indexes(&loaded, &mut kept, nodes_num).await? {
                        // Pruned with the segments it dropped, which cost nothing, so that
                        // the result is cached under the key checked above.
                        distribute = false;
                        pruner = Some(loaded);
                    } else {
                        read_info.segment_locations = kept;
                    }
                }

                if distribute {
                    let segment_len = read_info.segment_count();
                    let snapshot_location = read_info.snapshot_location;
                    let mut segments = Vec::with_capacity(read_info.segment_locations.len());
                    for (idx, segment_location) in read_info.segment_locations.into_iter() {
                        segments.push(FuseLazyPartInfo::create(idx, segment_location))
                    }

                    let mut statistics = PartStatistics::new_estimated(
                        Some(snapshot_location),
                        read_info.row_count,
                        read_info.compressed_byte_size,
                        segment_len,
                        segment_len,
                    );
                    // Carried to the prune pipeline through the plan, see
                    // `do_build_prune_pipeline`.
                    if let Some(pruning) = zone_map_pruning {
                        pruning.record(&mut statistics.pruning_stats);
                    }
                    statistics.secondary_indexes = secondary_indexes;
                    return Ok((
                        statistics,
                        Partitions::create(PartitionsShuffleKind::Mod, segments),
                        None,
                    ));
                }

                let table_schema = self.schema_with_stream();
                let summary = read_info.block_count;
                let segments_location = read_info.pruning_segments();

                let (mut statistics, partitions, reusable) = self
                    .prune_snapshot_blocks_with(
                        ctx.clone(),
                        push_downs.clone(),
                        table_schema,
                        segments_location,
                        summary,
                        pruning_mode,
                        reusable_pruned_metas,
                        secondary_indexes,
                        pruner,
                    )
                    .await?;
                if let Some(pruning) = zone_map_pruning {
                    pruning.record(&mut statistics.pruning_stats);
                }
                Ok((statistics, partitions, reusable))
            }
            None => Ok((PartStatistics::default(), Partitions::default(), None)),
        }
    }

    pub fn do_build_prune_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        source_pipeline: &mut Pipeline,
        plan_id: u32,
    ) -> Result<Option<Pipeline>> {
        let snapshot = plan.statistics.snapshot.clone();
        let table_schema = self.schema_with_stream();
        let internal_column_names = plan
            .internal_columns
            .as_ref()
            .map(|columns| {
                columns
                    .values()
                    .map(|column| column.column_name().clone())
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        let dal = self.operator.clone();
        let mut lazy_init_segments = Vec::with_capacity(plan.parts.len());
        let mut segment_format = FuseSegmentFormat::Row;

        for part in &plan.parts.partitions {
            if let Some(lazy_part_info) = part.as_any().downcast_ref::<FuseLazyPartInfo>() {
                lazy_init_segments.push(SegmentLocation {
                    segment_idx: lazy_part_info.segment_index,
                    location: lazy_part_info.segment_location.clone(),
                    snapshot_loc: snapshot.clone(),
                });
                segment_format = segment_format_from_location(&lazy_part_info.segment_location.0);
            }
        }
        // If there is no lazy part, we don't need to prune
        if lazy_init_segments.is_empty() {
            return Ok(None);
        }
        let push_downs = plan.push_downs.clone();
        let max_io_requests = self.adjust_io_request(&ctx)?;
        let (part_info_tx, part_info_rx) = async_channel::bounded(max_io_requests);
        self.pruned_result_receiver.lock().replace(part_info_rx);

        // If we can get the pruning result from cache, we don't need to prune again, but need sent
        // the parts to the next pipeline
        let enable_prune_cache = enable_prune_cache_for_query(&ctx)?;
        let derterministic_cache_key = match &push_downs {
            Some(push_downs) if enable_prune_cache => deterministic_prune_cache_key(
                &ctx.get_function_context()?,
                &lazy_init_segments,
                push_downs,
                vector_prune_settings(&ctx, push_downs)?,
                &plan.statistics.secondary_indexes,
                false,
            ),
            _ => None,
        };

        if enable_prune_cache {
            if let Some((stat, part)) = Self::check_prune_cache(&derterministic_cache_key) {
                ctx.set_pruned_partitions_stats(plan_id, stat);
                let sender = part_info_tx.clone();
                info!("Retrieved pruning result from cache");
                source_pipeline.set_on_init(move || {
                    // We cannot use the runtime associated with the query to avoid increasing its lifetime.
                    // Sending only awaits the bounded channel, it does not block the runtime.
                    GlobalIORuntime::instance().spawn(async move {
                        for part in part.partitions {
                            // the sql may be killed or early stop, ignore the error
                            if sender.send(Ok(part)).await.is_err() {
                                break;
                            }
                        }
                    });

                    Ok(())
                });
                return Ok(None);
            }
        }

        let mut prune_pipeline = Pipeline::create();
        let pruner = Arc::new(self.build_fuse_pruner(
            ctx.clone(),
            push_downs,
            table_schema.clone(),
            dal,
            &plan.statistics.secondary_indexes,
        )?);
        // Segment zone map pruning ran in `do_read_partitions`, before the lazy
        // parts were created; its numbers travel in the plan statistics. The
        // reported total stays the segment count before that step.
        let plan_stats = &plan.statistics.pruning_stats;
        let mut partitions_total = lazy_init_segments.len();
        if plan_stats.segments_zone_map_pruning_before > 0 {
            pruner
                .pruning_ctx
                .pruning_stats
                .set_segments_zone_map_pruning(
                    plan_stats.segments_zone_map_pruning_before as u64,
                    plan_stats.segments_zone_map_pruning_after as u64,
                    plan_stats.segments_zone_map_pruning_cost,
                );
            partitions_total = plan_stats.segments_zone_map_pruning_before;
        }

        match segment_format {
            FuseSegmentFormat::Row => {
                self.prune_segments_with_pipeline(
                    pruner,
                    &mut prune_pipeline,
                    ctx.clone(),
                    plan.scan_id,
                    lazy_init_segments,
                    part_info_tx,
                    derterministic_cache_key,
                    partitions_total,
                    plan_id,
                    if plan
                        .push_downs
                        .as_ref()
                        .is_some_and(|push| !push.runtime_filter_probe_columns.is_empty())
                    {
                        plan.statistics.secondary_indexes.clone()
                    } else {
                        vec![]
                    },
                )?;
            }
            FuseSegmentFormat::Column => {
                self.prune_column_oriented_segments_with_pipeline(
                    pruner,
                    &mut prune_pipeline,
                    ctx.clone(),
                    plan.scan_id,
                    lazy_init_segments,
                    part_info_tx,
                    derterministic_cache_key,
                    table_schema,
                    internal_column_names,
                )?;
            }
        }

        Ok(Some(prune_pipeline))
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn prune_snapshot_blocks(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        table_schema: TableSchemaRef,
        segments_location: Vec<SegmentLocation>,
        summary: usize,
        pruning_mode: ReadPartitionsPruningMode,
        reusable_pruned_metas: Option<ReusablePrunedMetas>,
        secondary_indexes: Vec<PinnedSecondaryIndex>,
    ) -> Result<(PartStatistics, Partitions, Option<ReusablePrunedMetas>)> {
        self.prune_snapshot_blocks_with(
            ctx,
            push_downs,
            table_schema,
            segments_location,
            summary,
            pruning_mode,
            reusable_pruned_metas,
            secondary_indexes,
            None,
        )
        .await
    }

    /// The key of the pruning result of `segments_location` in the prune cache, if it may
    /// be cached.
    fn snapshot_prune_cache_key(
        &self,
        ctx: &Arc<dyn TableContext>,
        push_downs: &Option<PushDownInfo>,
        pruning_mode: ReadPartitionsPruningMode,
        segments_location: &[SegmentLocation],
        secondary_indexes: &[PinnedSecondaryIndex],
    ) -> Result<Option<String>> {
        match push_downs {
            Some(push_downs) if enable_prune_cache_for_query(ctx)? => {
                let mut push_downs = push_downs.clone();
                push_downs.read_partitions_pruning_mode = pruning_mode;
                Ok(deterministic_prune_cache_key(
                    &ctx.get_function_context()?,
                    segments_location,
                    &push_downs,
                    vector_prune_settings(ctx, &push_downs)?,
                    secondary_indexes,
                    true,
                ))
            }
            _ => Ok(None),
        }
    }

    /// [`Self::prune_snapshot_blocks`] with `pruner`, of the same scan, if one is built.
    #[allow(clippy::too_many_arguments)]
    async fn prune_snapshot_blocks_with(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        table_schema: TableSchemaRef,
        segments_location: Vec<SegmentLocation>,
        summary: usize,
        pruning_mode: ReadPartitionsPruningMode,
        reusable_pruned_metas: Option<ReusablePrunedMetas>,
        secondary_indexes: Vec<PinnedSecondaryIndex>,
        pruner: Option<FusePruner>,
    ) -> Result<(PartStatistics, Partitions, Option<ReusablePrunedMetas>)> {
        let num_segments_to_prune = segments_location.len();
        let start = Instant::now();
        info!(
            "prune snapshot block start, {} segment to be processed, at node {}",
            num_segments_to_prune,
            ctx.get_cluster().local_id,
        );

        let dal = self.operator.clone();

        let enable_prune_cache = enable_prune_cache_for_query(&ctx)?;
        let derterministic_cache_key = self.snapshot_prune_cache_key(
            &ctx,
            &push_downs,
            pruning_mode,
            &segments_location,
            &secondary_indexes,
        )?;
        if enable_prune_cache
            && let Some(cached_result) = Self::check_prune_cache(&derterministic_cache_key)
        {
            info!("Retrieved snapshot block pruning result from cache");
            return Ok((cached_result.0, cached_result.1, None));
        }

        let mut pruner = match pruner {
            Some(pruner) => pruner,
            None => self.build_fuse_pruner(
                ctx.clone(),
                push_downs.clone(),
                table_schema.clone(),
                dal.clone(),
                &secondary_indexes,
            )?,
        };

        // Lightweight pruning returns blocks to a later scan with potentially different columns.
        if pruning_mode == ReadPartitionsPruningMode::Normal {
            pruner.stat_columns =
                projected_stat_columns(&table_schema, push_downs.as_ref(), None, None)
                    .map(Arc::new);
        }
        let current_segment_locations = segments_location.clone();
        let reusable_pruned_metas =
            reusable_pruned_metas.filter(|_| pruning_mode == ReadPartitionsPruningMode::Normal);
        let (block_metas, pruning_stats, pruning_log) = if let Some(reusable_pruned_metas) =
            reusable_pruned_metas
        {
            let reusable_fuse_pruned_metas = reusable_pruned_metas
                .as_ref()
                .downcast_ref::<ReusableFusePrunedMetas>()
                .ok_or_else(|| {
                    ErrorCode::Internal("Invalid reusable pruned metas payload for FUSE table")
                })?;
            if same_segment_locations(
                &reusable_fuse_pruned_metas.segment_locations,
                &current_segment_locations,
            ) {
                let block_metas = pruner
                    .refine_pruned_blocks(reusable_fuse_pruned_metas.block_metas.clone())
                    .await?;
                let pruning_stats = pruner.pruning_stats();
                (
                    block_metas,
                    pruning_stats,
                    "refine lightweight snapshot block pruning result",
                )
            } else {
                info!(
                    "ignore reusable lightweight snapshot block pruning result because snapshot segments changed"
                );
                let block_metas = pruner.read_pruning(segments_location).await?;
                let pruning_stats = pruner.pruning_stats();
                (block_metas, pruning_stats, "prune snapshot block end")
            }
        } else {
            let block_metas = pruner.read_pruning(segments_location).await?;
            let pruning_stats = pruner.pruning_stats();
            (block_metas, pruning_stats, "prune snapshot block end")
        };

        info!(
            "{}, final block numbers:{}, out of {} segments, cost:{:?}, at node {}",
            pruning_log,
            block_metas.len(),
            num_segments_to_prune,
            start.elapsed(),
            ctx.get_cluster().local_id,
        );

        let result = if pruning_mode == ReadPartitionsPruningMode::Lightweight {
            let pruned_block_metas = Self::clone_with_optional_block_meta_indexes(&block_metas);
            (
                self.read_statistics_with_metas(
                    table_schema.clone(),
                    push_downs,
                    &pruned_block_metas,
                    summary,
                    pruning_stats,
                )?,
                Partitions::default(),
                Some(Arc::new(ReusableFusePrunedMetas {
                    segment_locations: current_segment_locations,
                    block_metas,
                }) as ReusablePrunedMetas),
            )
        } else {
            let schema = self.schema_with_stream();
            let pruned_block_metas = Self::attach_optional_block_meta_indexes(block_metas);
            let (statistics, partitions) = self.read_partitions_with_metas(
                schema,
                push_downs,
                &pruned_block_metas,
                summary,
                pruning_stats,
            )?;
            (statistics, partitions, None)
        };

        if enable_prune_cache && let Some(cache_key) = derterministic_cache_key {
            let cache = &FuseCaches::instance().prune_results;
            if cache.is_enabled() {
                let mut cache_statistics = result.0.clone();
                cache_statistics.pruning_stats = PruningStatistics::default();
                cache.fill(&cache_key, (cache_statistics, result.1.clone()));
            }
        }
        Ok(result)
    }

    fn attach_optional_block_meta_indexes(block_metas: IndexedBlockMetas) -> PrunedBlockMetas {
        block_metas
            .into_iter()
            .map(|(block_meta_index, block_meta)| (Some(block_meta_index), block_meta))
            .collect()
    }

    fn clone_with_optional_block_meta_indexes(block_metas: &IndexedBlockMetas) -> PrunedBlockMetas {
        block_metas
            .iter()
            .map(|(block_meta_index, block_meta)| {
                (Some(block_meta_index.clone()), block_meta.clone())
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prune_segments_with_pipeline(
        &self,
        pruner: Arc<FusePruner>,
        prune_pipeline: &mut Pipeline,
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
        segments: Vec<SegmentLocation>,
        part_info_tx: Sender<Result<PartInfoPtr>>,
        derterministic_cache_key: Option<String>,
        partitions_total: usize,
        plan_id: u32,
        secondary_indexes: Vec<PinnedSecondaryIndex>,
    ) -> Result<()> {
        // Every stage of this pipeline works on whole segments, so there is no
        // point in having more processors than segments to prune on this node:
        // the surplus would only add processors to the executor graph.
        let (max_threads, max_io_requests) = self.prune_pipeline_widths(&ctx, segments.len())?;
        let segments = LazySegmentQueue::new(segments);
        prune_pipeline.add_source(
            |output| LazySegmentReceiverSource::create(ctx.clone(), segments.clone(), output),
            max_threads,
        )?;
        let runtime_indexes = crate::secondary_index::RuntimeSecondaryIndexes::new(
            self,
            secondary_indexes,
            ctx.clone(),
            scan_id,
        );
        let runtime_filter_prune_context = RuntimeFilterPruneContext::create(
            ctx.clone(),
            scan_id,
            pruner.table_schema.clone(),
            runtime_indexes.is_some(),
        )?;
        let segment_pruner = SegmentPruner::create(
            pruner.pruning_ctx.clone(),
            pruner.table_schema.clone(),
            Default::default(),
        )?;

        // Segment pruning is dominated by fetching segment files from storage, so
        // give it the same I/O concurrency as the non-pipeline pruner
        // (`max_storage_io_requests`) instead of `max_threads`. With a cold
        // cache and many segments this is otherwise several times slower.
        prune_pipeline.try_resize(max_io_requests)?;
        prune_pipeline.add_transform(|input, output| {
            SegmentPruneTransform::<PrunedCompactSegmentMeta>::create(
                input,
                output,
                segment_pruner.clone(),
                pruner.pruning_ctx.clone(),
                runtime_filter_prune_context.clone(),
                runtime_indexes.clone(),
            )
        })?;
        // Block-level pruning below is CPU bound; go back to `max_threads`.
        prune_pipeline.try_resize(max_threads)?;

        // Under runtime TopN (`enable_top_n`), schedule the most promising
        // segments first so the shared boundary converges early.
        let runtime_scan_filters = ctx.get_runtime_scan_filters(scan_id);
        Self::add_runtime_top_n_segment_reorder::<PrunedCompactSegmentMeta>(
            prune_pipeline,
            &runtime_scan_filters,
            max_threads,
        )?;

        let stat_columns = if runtime_scan_filters.is_empty() {
            projected_stat_columns(
                &pruner.table_schema,
                pruner.push_down.as_ref(),
                runtime_filter_prune_context.as_ref(),
                None,
            )
            .map(Arc::new)
        } else {
            // Runtime scan filters need not expose every column they inspect.
            None
        };
        let pruning_ctx = pruner.pruning_ctx.clone();
        prune_pipeline.add_transform(|input, output| {
            ExtractSegmentTransform::create(
                input,
                output,
                pruning_ctx.ctx.cache_policy(),
                pruning_ctx.clone(),
                stat_columns.clone(),
            )
        })?;
        let sample_probability = table_sample(&pruner.push_down)?;
        if let Some(probability) = sample_probability {
            prune_pipeline.add_transform(|input, output| {
                SampleBlockMetasTransform::create(input, output, probability)
            })?;
        }
        let block_pruner = Arc::new(BlockPruner::create(pruner.pruning_ctx.clone())?);
        let runtime_filter_prune_context_for_block = runtime_filter_prune_context.clone();
        if pruner.pruning_ctx.bloom_pruner.is_some()
            || pruner.pruning_ctx.inverted_index_pruner.is_some()
            || pruner.pruning_ctx.spatial_index_pruner.is_some()
            || pruner.pruning_ctx.virtual_column_pruner.is_some()
            || pruner.pruning_ctx.secondary_index_pruner.is_some()
            || runtime_filter_prune_context_for_block.is_some()
        {
            // async pruning with bloom index or inverted index.
            prune_pipeline.add_transform(|input, output| {
                AsyncBlockPruneTransform::create(
                    input,
                    output,
                    block_pruner.clone(),
                    runtime_filter_prune_context_for_block.clone(),
                    runtime_indexes.clone(),
                )
            })?;
        } else {
            // sync pruning without a bloom index and inverted index.
            prune_pipeline.add_transform(|input, output| {
                SyncBlockPruneTransform::create(input, output, block_pruner.clone())
            })?;
        }

        let push_down = pruner.push_down.clone();
        // Inverted-index based limit / TopN prune. It accumulates every
        // surviving block meta behind a single-stream barrier, but only runs
        // when the filter is fully answered by the inverted index, so the exact
        // matched row counts are known. Value-statistics TopN pruning is left
        // to the runtime TopN filter, which keeps the pipeline streaming.
        if push_down
            .as_ref()
            .filter(|p| {
                p.limit.is_some() && p.secure_filters.is_none() && p.filter_only_use_index()
            })
            .is_some()
        {
            let schema = pruner.table_schema.clone();
            let push_down = push_down.as_ref().unwrap();
            let limit = push_down.limit.unwrap();
            let sort = push_down.order_by.clone();
            let topn_pruner = TopNPruner::create(schema, sort, limit);
            let pruning_ctx = pruner.pruning_ctx.clone();
            prune_pipeline.resize(1, false)?;
            prune_pipeline.add_transform(move |input, output| {
                TopNPruneTransform::create(input, output, pruning_ctx.clone(), topn_pruner.clone())
            })?;
        }

        if push_down
            .as_ref()
            .filter(|p| p.vector_index.is_some())
            .is_some()
        {
            let pruning_ctx = pruner.pruning_ctx.clone();
            let schema = pruner.table_schema.clone();
            let push_down = push_down.as_ref().unwrap();
            let vector_index = push_down.vector_index.clone().unwrap();

            let vector_index_pruner = VectorIndexPruner::create(
                pruning_ctx,
                schema,
                vector_index,
                push_down,
                pruner.vector_cluster_column,
                pruner.block_thresholds,
            )?;
            prune_pipeline.resize(1, false)?;
            prune_pipeline.add_transform(move |input, output| {
                VectorIndexPruneTransform::create(input, output, vector_index_pruner.clone())
            })?;
        }

        // Storage-layer topk push down was only supported by the native format.
        let top_k: Option<(TopK, Scalar)> = None;

        let limit = push_down
            .as_ref()
            .filter(|p| p.order_by.is_empty() && p.filters.is_none() && p.secure_filters.is_none())
            .and_then(|p| p.limit);
        // A runtime `LIMIT` scan filter does not by itself make the pruning
        // result plan-dependent: a point lookup under `LIMIT n` prunes exactly
        // like the plain query as long as the limit is never reached. The sink
        // records whether the filter cut the result short and only then skips
        // the cache, so such queries keep replaying the cached result instead
        // of re-pruning every segment on every execution. A runtime TopN
        // boundary is different: `RuntimeTopNSegmentReorder` drops whole
        // segments before the sink sees them, so that result is never cached.
        // Without a deterministic key nothing can be cached, so the sink must
        // not retain the produced parts either.
        let enable_prune_cache = derterministic_cache_key.is_some()
            && enable_prune_cache_for_query(&ctx)?
            && runtime_filter_prune_context.is_none()
            && runtime_scan_filters.preferred_filter().is_none();
        let dry_run = matches!(ctx.get_query_kind(), QueryKind::Explain);
        let send_part_state = Arc::new(SendPartState::create(
            derterministic_cache_key,
            limit,
            pruner.clone(),
            self.data_metrics.clone(),
            partitions_total,
        ));
        prune_pipeline.add_sink(|input| {
            SendPartInfoSink::create(
                input,
                part_info_tx.clone(),
                push_down.clone(),
                top_k.clone(),
                pruner.table_schema.clone(),
                send_part_state.clone(),
                runtime_scan_filters.clone(),
                dry_run,
                enable_prune_cache,
            )
        })?;

        prune_pipeline.set_on_finished(move |info: &ExecutionInfo| {
            if let Ok(()) = info.res {
                // only populating cache when the pipeline is finished successfully
                let pruned_part_stats = send_part_state.get_pruned_stats();
                ctx.set_pruned_partitions_stats(plan_id, pruned_part_stats);
                if enable_prune_cache {
                    info!("Prune cache enabled");
                    send_part_state.populating_cache();
                }
            }
            Ok(())
        });

        Ok(())
    }

    /// Parallelism of the segment pruning pipeline: `(max_threads, max_io_requests)`,
    /// both capped by the number of segments this node has to prune.
    fn prune_pipeline_widths(
        &self,
        ctx: &Arc<dyn TableContext>,
        num_segments: usize,
    ) -> Result<(usize, usize)> {
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_io_requests = self.adjust_io_request(ctx)?;
        let num_segments = num_segments.max(1);
        Ok((
            max_threads.min(num_segments).max(1),
            max_io_requests.min(num_segments).max(1),
        ))
    }

    fn add_runtime_top_n_segment_reorder<M: PrunedSegmentMeta + BlockMetaInfo>(
        prune_pipeline: &mut Pipeline,
        runtime_scan_filters: &RuntimeScanFilters,
        max_threads: usize,
    ) -> Result<()> {
        let Some((filter, order)) = runtime_scan_filters.preferred_filter() else {
            return Ok(());
        };

        let window = (max_threads * 8).clamp(64, 1024);
        prune_pipeline.resize(1, false)?;
        prune_pipeline.add_transform(|input, output| {
            RuntimeTopNSegmentReorder::<M>::create(input, output, filter.clone(), order, window)
        })?;
        prune_pipeline.try_resize(max_threads)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prune_column_oriented_segments_with_pipeline(
        &self,
        pruner: Arc<FusePruner>,
        prune_pipeline: &mut Pipeline,
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
        segments: Vec<SegmentLocation>,
        part_info_tx: Sender<Result<PartInfoPtr>>,
        _derterministic_cache_key: Option<String>,
        table_schema: TableSchemaRef,
        internal_column_names: HashSet<String>,
    ) -> Result<()> {
        let (max_threads, _) = self.prune_pipeline_widths(&ctx, segments.len())?;
        let push_down = &pruner.push_down;
        let block_pruner = Arc::new(BlockPruner::create(pruner.pruning_ctx.clone())?);
        let runtime_filter_prune_context =
            RuntimeFilterPruneContext::try_create(ctx.clone(), scan_id, table_schema.clone())?;

        // Only column-oriented segments can project physical locations separately.
        let mut column_stats = projected_stat_columns(
            &table_schema,
            push_down.as_ref(),
            runtime_filter_prune_context.as_ref(),
            Some(&internal_column_names),
        )
        .unwrap_or_else(|| table_schema.to_leaf_column_id_set());
        let column_metas = push_down
            .as_ref()
            .and_then(|p| {
                p.projection
                    .as_ref()
                    .map(|projection| p.output_columns.as_ref().unwrap_or(projection))
            })
            .map_or_else(
                || table_schema.to_leaf_column_ids(),
                |p| p.project_schema(&table_schema).to_leaf_column_ids(),
            );
        let runtime_scan_filters = ctx.get_runtime_scan_filters(scan_id);
        if let Some((_, order)) = runtime_scan_filters.preferred_filter() {
            column_stats.insert(order.column_id);
        }
        let mut segment_column_projection = HashSet::new();
        for column_id in column_metas {
            if !databend_common_expression::is_internal_column_id(column_id) {
                column_stats.insert(column_id);
                segment_column_projection.insert(meta_name(column_id));
            }
        }
        let mut block_prune_column_ids: Vec<_> = column_stats
            .into_iter()
            .filter(|id| !databend_common_expression::is_internal_column_id(*id))
            .collect();
        block_prune_column_ids.sort_unstable();
        for column_id in &block_prune_column_ids {
            segment_column_projection.insert(stat_name(*column_id));
        }
        segment_column_projection.insert(ROW_COUNT.to_string());
        segment_column_projection.insert(BLOCK_SIZE.to_string());
        segment_column_projection.insert(FILE_SIZE.to_string());
        segment_column_projection.insert(CLUSTER_STATS.to_string());
        segment_column_projection.insert(LOCATION.to_string());
        segment_column_projection.insert(BLOOM_FILTER_INDEX_LOCATION.to_string());
        segment_column_projection.insert(BLOOM_FILTER_INDEX_SIZE.to_string());
        segment_column_projection.insert(NGRAM_FILTER_INDEX_SIZE.to_string());
        segment_column_projection.insert(INVERTED_INDEX_SIZE.to_string());
        segment_column_projection.insert(INVERTED_INDEX_METAS.to_string());
        segment_column_projection.insert(COMPRESSION.to_string());
        segment_column_projection.insert(CREATE_ON.to_string());
        let segment_pruner = SegmentPruner::create(
            pruner.pruning_ctx.clone(),
            pruner.table_schema.clone(),
            segment_column_projection.clone(),
        )?;

        let segments = LazySegmentQueue::new(segments);
        prune_pipeline.add_source(
            |output| LazySegmentReceiverSource::create(ctx.clone(), segments.clone(), output),
            max_threads,
        )?;
        prune_pipeline.add_transform(|input, output| {
            SegmentPruneTransform::<PrunedColumnOrientedSegmentMeta>::create(
                input,
                output,
                segment_pruner.clone(),
                pruner.pruning_ctx.clone(),
                runtime_filter_prune_context.clone(),
                None,
            )
        })?;
        // Same segment scheduling as the row-oriented path.
        Self::add_runtime_top_n_segment_reorder::<PrunedColumnOrientedSegmentMeta>(
            prune_pipeline,
            &runtime_scan_filters,
            max_threads,
        )?;
        // TODO(Sky): deal with sample
        let dry_run = matches!(ctx.get_query_kind(), QueryKind::Explain);
        prune_pipeline.add_sink(|input| {
            ColumnOrientedBlockPruneSink::create(
                input,
                block_pruner.clone(),
                part_info_tx.clone(),
                block_prune_column_ids.clone(),
                runtime_filter_prune_context.clone(),
                runtime_scan_filters.clone(),
                dry_run,
            )
        })?;
        // TODO(Sky): populate prune cache , deal with topn prune
        Ok(())
    }

    pub fn build_fuse_pruner(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        table_schema: TableSchemaRef,
        dal: Operator,
        secondary_indexes: &[PinnedSecondaryIndex],
    ) -> Result<FusePruner> {
        let file_owner = self.file_owner();
        let ngram_args =
            Self::create_ngram_index_args(&self.table_info.meta.indexes, &self.schema(), false)?;
        let bloom_index_builder = if ctx
            .get_settings()
            .get_enable_auto_fix_missing_bloom_index()?
        {
            let storage_format = self.storage_format;

            let bloom_columns_map = self
                .bloom_index_cols()
                .bloom_index_fields(table_schema.clone(), BloomIndex::supported_type)?;

            Some(BloomIndexRebuilder {
                table_ctx: ctx.clone(),
                file_owner: file_owner.clone(),
                table_schema: table_schema.clone(),
                table_dal: dal.clone(),
                storage_format,
                bloom_index_type: self.bloom_index_type(),
                bloom_columns_map,
                ngram_args: ngram_args.clone(),
            })
        } else {
            None
        };

        let spatial_index_columns =
            Self::create_spatial_index_columns(&self.table_info.meta.indexes);
        let secondary_index_pruner =
            SecondaryIndexPruner::try_create(self, &push_downs, secondary_indexes);

        let mut pruner = FusePruner::create_with_options(
            &ctx,
            file_owner,
            dal,
            table_schema,
            &push_downs,
            self.partition_pruning_info(ctx.clone()),
            self.bloom_index_cols(),
            ngram_args,
            spatial_index_columns,
            bloom_index_builder,
            secondary_index_pruner,
        )?;
        if push_downs
            .as_ref()
            .is_some_and(|push_downs| push_downs.vector_index.is_some())
        {
            pruner.vector_cluster_column = self.vector_cluster_column_id(ctx.clone());
            pruner.block_thresholds = self.get_block_thresholds();
        }
        Ok(pruner)
    }

    pub fn create_ngram_index_args(
        indexes: &BTreeMap<String, TableIndex>,
        table_schema: &TableSchema,
        is_sync_write: bool,
    ) -> Result<Vec<NgramArgs>> {
        let mut ngram_index_args = Vec::with_capacity(indexes.len());
        for index in indexes.values() {
            if !matches!(index.index_type, TableIndexType::Ngram) {
                continue;
            }
            if is_sync_write && !index.sync_creation {
                continue;
            }

            let gram_size = match index.options.get(NGRAM_INDEX_OPT_GRAM_SIZE) {
                None => DEFAULT_GRAM_SIZE,
                Some(s) => s.parse::<usize>()?,
            };
            let bloom_size = match index.options.get(NGRAM_INDEX_OPT_BLOOM_SIZE) {
                None => DEFAULT_BLOOM_SIZE,
                Some(s) => s.parse::<u64>()?,
            };
            let false_positive_rate = match index.options.get(NGRAM_INDEX_OPT_FALSE_POSITIVE_RATE) {
                None => DEFAULT_NGRAM_FALSE_POSITIVE_RATE,
                Some(s) => s.parse::<f64>()?,
            };
            let hash_algorithm = match index.options.get(NGRAM_INDEX_OPT_HASH_ALGORITHM) {
                None => NgramHashAlgorithm::City64V0,
                Some(s) => NgramHashAlgorithm::parse(s)?,
            };

            for column_id in &index.column_ids {
                let Some((pos, field)) = table_schema
                    .fields()
                    .iter()
                    .find_position(|field| field.column_id() == *column_id)
                else {
                    continue;
                };
                ngram_index_args.push(NgramArgs::new(
                    pos,
                    field.clone(),
                    gram_size,
                    bloom_size,
                    false_positive_rate,
                    hash_algorithm,
                ));
            }
        }
        Ok(ngram_index_args)
    }

    pub fn create_spatial_index_columns(
        indexes: &BTreeMap<String, TableIndex>,
    ) -> HashSet<ColumnId> {
        let mut column_ids = HashSet::new();
        for index in indexes.values() {
            if !matches!(index.index_type, TableIndexType::Spatial) {
                continue;
            }
            for column_id in &index.column_ids {
                column_ids.insert(*column_id);
            }
        }
        column_ids
    }

    pub fn check_prune_cache(
        derterministic_cache_key: &Option<String>,
    ) -> Option<(PartStatistics, Partitions)> {
        let cache_key = derterministic_cache_key.as_ref()?;
        let data = FuseCaches::instance().prune_results.lookup(cache_key)?;
        Some((data.0.clone(), data.1.clone()))
    }

    pub fn read_partitions_with_metas(
        &self,
        schema: TableSchemaRef,
        push_downs: Option<PushDownInfo>,
        block_metas: &[(Option<BlockMetaIndex>, Arc<BlockMeta>)],
        partitions_total: usize,
        pruning_stats: PruningStatistics,
    ) -> Result<(PartStatistics, Partitions)> {
        let arrow_schema = schema.as_ref().into();
        let column_nodes = ColumnNodes::new_from_schema(&arrow_schema, Some(&schema));
        let partitions_scanned = block_metas.len();

        // Storage-layer topk push down was only supported by the native format.
        let top_k: Option<(TopK, Scalar)> = None;

        let (mut statistics, parts) =
            Self::to_partitions(Some(&schema), block_metas, &column_nodes, top_k, push_downs);

        Self::fill_partition_statistics(
            &mut statistics,
            partitions_total,
            partitions_scanned,
            pruning_stats,
        );

        // Update context statistics.
        self.data_metrics
            .inc_partitions_total(partitions_total as u64);
        self.data_metrics
            .inc_partitions_scanned(partitions_scanned as u64);

        Ok((statistics, parts))
    }

    fn read_statistics_with_metas(
        &self,
        schema: TableSchemaRef,
        push_downs: Option<PushDownInfo>,
        block_metas: &[(Option<BlockMetaIndex>, Arc<BlockMeta>)],
        partitions_total: usize,
        pruning_stats: PruningStatistics,
    ) -> Result<PartStatistics> {
        let arrow_schema = schema.as_ref().into();
        let column_nodes = ColumnNodes::new_from_schema(&arrow_schema, Some(&schema));
        let partitions_scanned = block_metas.len();
        let mut statistics = Self::statistics_from_metas(block_metas, &column_nodes, &push_downs)?;

        Self::fill_partition_statistics(
            &mut statistics,
            partitions_total,
            partitions_scanned,
            pruning_stats,
        );

        Ok(statistics)
    }

    fn fill_partition_statistics(
        statistics: &mut PartStatistics,
        partitions_total: usize,
        partitions_scanned: usize,
        pruning_stats: PruningStatistics,
    ) {
        statistics.partitions_total = partitions_total;
        statistics.partitions_scanned = partitions_scanned;
        statistics.pruning_stats = pruning_stats;
    }

    fn limit_without_order_or_filters(push_downs: &Option<PushDownInfo>) -> usize {
        push_downs
            .as_ref()
            .filter(|p| p.order_by.is_empty() && p.filters.is_none() && p.secure_filters.is_none())
            .and_then(|p| p.limit)
            .unwrap_or(usize::MAX)
    }

    fn consume_limit(statistics: &mut PartStatistics, remaining: &mut usize, rows: usize) -> bool {
        if *remaining > rows {
            *remaining -= rows;
            true
        } else {
            if *remaining != rows {
                statistics.is_exact = false;
            }
            false
        }
    }

    fn add_projected_column_read_bytes(
        statistics: &mut PartStatistics,
        block_meta: &BlockMeta,
        columns: &[&ColumnNode],
    ) {
        for column in columns {
            for column_id in &column.leaf_column_ids {
                // ignore all deleted field
                if let Some(col_metas) = block_meta.column_meta(column_id) {
                    let (_, len) = col_metas.offset_length();
                    statistics.read_bytes += len as usize;
                }
            }
        }
    }

    fn add_virtual_column_read_bytes(
        statistics: &mut PartStatistics,
        block_meta_index: &Option<BlockMetaIndex>,
        block_meta: &BlockMeta,
        virtual_column: &Option<VirtualColumnInfo>,
    ) {
        let Some(virtual_column) = virtual_column else {
            return;
        };

        let virtual_block_meta = block_meta_index
            .as_ref()
            .and_then(|block_meta_index| block_meta_index.virtual_block_meta.as_ref());

        if let Some(virtual_block_meta) = virtual_block_meta {
            // Add bytes of virtual columns.
            for slot in &virtual_block_meta.read_slots {
                statistics.read_bytes += slot.len as usize;
            }

            // Check whether source columns can be ignored. If not, add bytes of source columns.
            for source_column_id in &virtual_column.source_column_ids {
                if virtual_block_meta
                    .ignored_source_column_ids
                    .contains(source_column_id)
                {
                    continue;
                }
                if let Some(col_metas) = block_meta.column_meta(source_column_id) {
                    let (_, len) = col_metas.offset_length();
                    statistics.read_bytes += len as usize;
                }
            }
        } else {
            // If virtual column meta not exist, all source columns are needed.
            for source_column_id in &virtual_column.source_column_ids {
                if let Some(col_metas) = block_meta.column_meta(source_column_id) {
                    let (_, len) = col_metas.offset_length();
                    statistics.read_bytes += len as usize;
                }
            }
        }
    }

    fn statistics_from_metas(
        block_metas: &[(Option<BlockMetaIndex>, Arc<BlockMeta>)],
        column_nodes: &ColumnNodes,
        push_downs: &Option<PushDownInfo>,
    ) -> Result<PartStatistics> {
        let limit = Self::limit_without_order_or_filters(push_downs);

        let mut statistics = PartStatistics::default_exact();
        if limit == 0 {
            return Ok(statistics);
        }

        let mut remaining = limit;
        match push_downs
            .as_ref()
            .and_then(|extras| extras.projection.as_ref())
        {
            None => {
                for (_, block_meta) in block_metas {
                    let rows = block_meta.row_count as usize;
                    statistics.read_rows += rows;
                    statistics.read_bytes += block_meta.block_size as usize;

                    if !Self::consume_limit(&mut statistics, &mut remaining, rows) {
                        break;
                    }
                }
            }
            Some(projection) => {
                let extras = push_downs.as_ref().expect("checked above");
                let columns = if let Some(output_columns) = &extras.output_columns {
                    output_columns.project_column_nodes(column_nodes).unwrap()
                } else {
                    projection.project_column_nodes(column_nodes).unwrap()
                };

                for (block_meta_index, block_meta) in block_metas {
                    let rows = block_meta.row_count as usize;
                    statistics.read_rows += rows;

                    Self::add_projected_column_read_bytes(&mut statistics, block_meta, &columns);
                    Self::add_virtual_column_read_bytes(
                        &mut statistics,
                        block_meta_index,
                        block_meta,
                        &extras.virtual_column,
                    );

                    if !Self::consume_limit(&mut statistics, &mut remaining, rows) {
                        break;
                    }
                }
            }
        }

        statistics.is_exact = statistics.is_exact && Self::is_exact(push_downs);
        Ok(statistics)
    }

    pub fn to_partitions(
        schema: Option<&TableSchemaRef>,
        block_metas: &[(Option<BlockMetaIndex>, Arc<BlockMeta>)],
        column_nodes: &ColumnNodes,
        top_k: Option<(TopK, Scalar)>,
        push_downs: Option<PushDownInfo>,
    ) -> (PartStatistics, Partitions) {
        let limit = Self::limit_without_order_or_filters(&push_downs);

        let mut block_metas = block_metas.to_vec();
        if let Some((top_k, default)) = &top_k {
            let default_stats = ColumnStatistics {
                min: default.clone(),
                max: default.clone(),
                // These fields will not be used in the following sorting.
                null_count: 0,
                in_memory_size: 0,
                distinct_of_values: None,
                sum: None,
            };
            if top_k.asc {
                block_metas.sort_by(|a, b| {
                    let a =
                        a.1.col_stats
                            .get(&top_k.field.column_id)
                            .unwrap_or(&default_stats);
                    let b =
                        b.1.col_stats
                            .get(&top_k.field.column_id)
                            .unwrap_or(&default_stats);
                    (a.min().as_ref(), a.max().as_ref()).cmp(&(b.min().as_ref(), b.max().as_ref()))
                });
            } else {
                block_metas.sort_by(|a, b| {
                    let a =
                        a.1.col_stats
                            .get(&top_k.field.column_id)
                            .unwrap_or(&default_stats);
                    let b =
                        b.1.col_stats
                            .get(&top_k.field.column_id)
                            .unwrap_or(&default_stats);
                    (b.max().as_ref(), b.min().as_ref()).cmp(&(a.max().as_ref(), a.min().as_ref()))
                });
            }
        }

        let (mut statistics, mut partitions) = match &push_downs {
            None => Self::all_columns_partitions(schema, &block_metas, top_k.clone(), limit),
            Some(extras) => match &extras.projection {
                None => Self::all_columns_partitions(schema, &block_metas, top_k.clone(), limit),
                Some(projection) => Self::projection_partitions(
                    schema,
                    &block_metas,
                    column_nodes,
                    projection,
                    &extras.output_columns,
                    &extras.virtual_column,
                    top_k.clone(),
                    limit,
                ),
            },
        };

        // Top-k parts keep their order (`Seq`) and carry their sort keys in `sort_min_max`.
        // With `enable_partition_cache_affinity`, `scan_cache_affinity` (plan_fragment.rs) places
        // `Seq` fuse blocks by home unless they carry sort keys: a new `Seq` producer of fuse
        // blocks that needs its order must set them too, or be excluded there.
        if top_k.is_some() {
            partitions.kind = PartitionsShuffleKind::Seq;
        }

        statistics.is_exact = statistics.is_exact && Self::is_exact(&push_downs);
        (statistics, partitions)
    }

    fn is_exact(push_downs: &Option<PushDownInfo>) -> bool {
        push_downs
            .as_ref()
            .is_none_or(|extra| extra.filters.is_none() && extra.secure_filters.is_none())
    }

    fn all_columns_partitions(
        schema: Option<&TableSchemaRef>,
        block_metas: &[(Option<BlockMetaIndex>, Arc<BlockMeta>)],
        top_k: Option<(TopK, Scalar)>,
        limit: usize,
    ) -> (PartStatistics, Partitions) {
        let mut statistics = PartStatistics::default_exact();
        let mut partitions = Partitions::create(PartitionsShuffleKind::Mod, vec![]);

        if limit == 0 {
            return (statistics, partitions);
        }

        let mut remaining = limit;
        for (block_meta_index, block_meta) in block_metas.iter() {
            let rows = block_meta.row_count as usize;
            partitions.partitions.push(Self::all_columns_part(
                schema,
                block_meta_index,
                &top_k,
                block_meta,
            ));
            statistics.read_rows += rows;
            statistics.read_bytes += block_meta.block_size as usize;

            if !Self::consume_limit(&mut statistics, &mut remaining, rows) {
                break;
            }
        }

        (statistics, partitions)
    }

    #[allow(clippy::too_many_arguments)]
    fn projection_partitions(
        schema: Option<&TableSchemaRef>,
        block_metas: &[(Option<BlockMetaIndex>, Arc<BlockMeta>)],
        column_nodes: &ColumnNodes,
        projection: &Projection,
        output_columns: &Option<Projection>,
        virtual_column: &Option<VirtualColumnInfo>,
        top_k: Option<(TopK, Scalar)>,
        limit: usize,
    ) -> (PartStatistics, Partitions) {
        let mut statistics = PartStatistics::default_exact();
        let mut partitions = Partitions::default();

        if limit == 0 {
            return (statistics, partitions);
        }

        // Output columns don't have source columns of virtual columns,
        // which can be ignored if all virtual columns are generated.
        let columns = if let Some(output_columns) = output_columns {
            output_columns.project_column_nodes(column_nodes).unwrap()
        } else {
            projection.project_column_nodes(column_nodes).unwrap()
        };
        let mut remaining = limit;

        for (block_meta_index, block_meta) in block_metas.iter() {
            partitions.partitions.push(Self::projection_part(
                schema,
                block_meta,
                block_meta_index,
                column_nodes,
                top_k.clone(),
                projection,
            ));

            let rows = block_meta.row_count as usize;

            statistics.read_rows += rows;
            Self::add_projected_column_read_bytes(&mut statistics, block_meta, &columns);
            Self::add_virtual_column_read_bytes(
                &mut statistics,
                block_meta_index,
                block_meta,
                virtual_column,
            );

            if !Self::consume_limit(&mut statistics, &mut remaining, rows) {
                break;
            }
        }
        (statistics, partitions)
    }

    pub fn all_columns_part(
        schema: Option<&TableSchemaRef>,
        block_meta_index: &Option<BlockMetaIndex>,
        top_k: &Option<(TopK, Scalar)>,
        meta: &BlockMeta,
    ) -> PartInfoPtr {
        let block_col_metas = meta.column_metas();
        let mut columns_meta = HashMap::with_capacity(block_col_metas.len());
        let mut columns_stats = HashMap::with_capacity(meta.col_stats.len());
        let mut spatial_stats = HashMap::new();
        let is_deleted = |column_id: &ColumnId| {
            schema.is_some_and(|schema| schema.is_column_deleted(*column_id))
        };

        for (column_id, column_meta) in block_col_metas.iter() {
            // ignore all deleted field
            if is_deleted(column_id) {
                continue;
            }

            columns_meta.insert(*column_id, column_meta.clone());

            if let Some(stat) = meta.col_stats.get(column_id) {
                columns_stats.insert(*column_id, stat.clone());
            }
            if let Some(stats) = meta
                .spatial_stats
                .as_ref()
                .and_then(|stats| stats.get(column_id))
            {
                spatial_stats.insert(*column_id, stats.clone());
            }
        }

        let rows_count = meta.row_count;
        let location = meta.location.0.clone();
        let create_on = meta.create_on;

        let sort_min_max = top_k.as_ref().map(|(top_k, default)| {
            meta.col_stats
                .get(&top_k.field.column_id)
                .map(|stat| (stat.min().clone(), stat.max().clone()))
                .unwrap_or((default.clone(), default.clone()))
        });

        FuseBlockPartInfo::create(
            location,
            meta.bloom_filter_index_location.clone(),
            meta.bloom_filter_index_size,
            rows_count,
            columns_meta,
            Some(columns_stats),
            meta.compression(),
            sort_min_max,
            block_meta_index.to_owned(),
            create_on,
            PartColumnGroup::from_block(meta, |id| !is_deleted(id)),
        )
    }

    pub fn projection_part(
        schema: Option<&TableSchemaRef>,
        meta: &BlockMeta,
        block_meta_index: &Option<BlockMetaIndex>,
        column_nodes: &ColumnNodes,
        top_k: Option<(TopK, Scalar)>,
        projection: &Projection,
    ) -> PartInfoPtr {
        let mut columns_meta = HashMap::with_capacity(projection.len());
        let mut columns_stat = HashMap::with_capacity(projection.len());
        let mut spatial_stats = HashMap::new();
        let mut missing_projected = false;

        let columns = projection.project_column_nodes(column_nodes).unwrap();
        for column in &columns {
            for column_id in &column.leaf_column_ids {
                // ignore column this block dose not exist
                if let Some(column_meta) = meta.column_meta(column_id) {
                    columns_meta.insert(*column_id, column_meta.clone());
                } else {
                    missing_projected = true;
                }
                if let Some(column_stat) = meta.col_stats.get(column_id) {
                    columns_stat.insert(*column_id, column_stat.clone());
                }
                if let Some(stats) = meta
                    .spatial_stats
                    .as_ref()
                    .and_then(|stats| stats.get(column_id))
                {
                    spatial_stats.insert(*column_id, stats.clone());
                }
            }
        }
        if missing_projected
            && let Some(schema) = schema
            && match projection {
                Projection::Columns(ids) => ids
                    .iter()
                    .any(|&i| has_unmaterialized_stored_column_in_block(meta, &schema.fields[i])),
                Projection::InnerColumns(paths) => paths.values().any(|p| {
                    p.first().is_some_and(|&i| {
                        has_unmaterialized_stored_column_in_block(meta, &schema.fields[i])
                    })
                }),
            }
        {
            for (id, cm) in meta.column_metas().iter() {
                if !schema.is_column_deleted(*id) {
                    columns_meta.entry(*id).or_insert_with(|| cm.clone());
                }
            }
        }

        let rows_count = meta.row_count;
        let location = meta.location.0.clone();
        let create_on = meta.create_on;

        let sort_min_max = top_k.map(|(top_k, default)| {
            let stat = meta.col_stats.get(&top_k.field.column_id);
            stat.map(|stat| (stat.min().clone(), stat.max().clone()))
                .unwrap_or((default.clone(), default))
        });

        // TODO
        // row_count should be a hint value of  LIMIT,
        // not the count the rows in this partition
        let column_groups = PartColumnGroup::from_block(meta, |id| columns_meta.contains_key(id));
        FuseBlockPartInfo::create(
            location,
            meta.bloom_filter_index_location.clone(),
            meta.bloom_filter_index_size,
            rows_count,
            columns_meta,
            Some(columns_stat),
            meta.compression(),
            sort_min_max,
            block_meta_index.to_owned(),
            create_on,
            column_groups,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment_location(segment_idx: usize, location: &str, snapshot_loc: &str) -> SegmentLocation {
        SegmentLocation {
            segment_idx,
            location: (location.to_string(), 1),
            snapshot_loc: Some(snapshot_loc.to_string()),
        }
    }

    #[test]
    fn test_same_segment_locations_checks_snapshot_identity() {
        let original = vec![
            segment_location(0, "segment-a", "snapshot-a"),
            segment_location(1, "segment-b", "snapshot-a"),
        ];

        assert!(same_segment_locations(&original, &original));

        let mut changed_snapshot = original.clone();
        changed_snapshot[0].snapshot_loc = Some("snapshot-b".to_string());
        assert!(!same_segment_locations(&original, &changed_snapshot));

        let mut changed_segment = original.clone();
        changed_segment[1].location = ("segment-c".to_string(), 1);
        assert!(!same_segment_locations(&original, &changed_segment));
    }

    /// Push-down with the filter `f >= value`.
    fn float_filter_push_downs(value: f64) -> PushDownInfo {
        use databend_common_catalog::plan::Filters;
        use databend_common_expression::FunctionID;
        use databend_common_expression::RemoteExpr;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::NumberScalar;

        let float_type = DataType::Number(NumberDataType::Float64);
        let filter = |func: &str| RemoteExpr::FunctionCall {
            span: None,
            id: Box::new(FunctionID::Builtin {
                name: func.to_string(),
                id: 0,
            }),
            generics: vec![],
            args: vec![
                RemoteExpr::ColumnRef {
                    span: None,
                    id: "f".to_string(),
                    data_type: float_type.clone(),
                    display_name: "f".to_string(),
                },
                RemoteExpr::Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Float64(value.into())),
                    data_type: float_type.clone(),
                },
            ],
            return_type: DataType::Boolean,
        };
        PushDownInfo {
            filters: Some(Filters {
                filter: filter("gte"),
                inverted_filter: filter("lt"),
            }),
            is_deterministic: true,
            ..Default::default()
        }
    }

    #[test]
    fn scan_stats_include_filter_only_columns() {
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;
        use databend_common_expression::types::NumberDataType;

        let schema = TableSchema::new(
            ["f", "source", "output", "unused"]
                .into_iter()
                .map(|name| TableField::new(name, TableDataType::Number(NumberDataType::Float64)))
                .collect(),
        );
        let mut push = PushDownInfo {
            projection: Some(Projection::Columns(vec![1, 2])),
            output_columns: Some(Projection::Columns(vec![2])),
            ..float_filter_push_downs(1.0)
        };
        let check = |push: &PushDownInfo| {
            assert_eq!(
                projected_stat_columns(&schema, Some(push), None, None),
                Some(HashSet::from([0, 1, 2]))
            );
        };
        check(&push);
        push.secure_filters = push.filters.take();
        check(&push);
    }

    fn cache_key(func_ctx: &FunctionContext, push_downs: &PushDownInfo) -> String {
        let segments = vec![segment_location(0, "segment-a", "snapshot-a")];
        deterministic_prune_cache_key(func_ctx, &segments, push_downs, None, &[], true).unwrap()
    }

    // A whole scan and the lazy segments of one node may prune the same segments, and
    // must not share a result: the statistics of a node cover only its segments.
    #[test]
    fn test_prune_cache_key_tells_whole_scans_from_lazy_segments() {
        let func_ctx = FunctionContext::default();
        let push_downs = float_filter_push_downs(0.0);
        let segments = vec![segment_location(0, "segment-a", "snapshot-a")];
        let key = |whole_scan| {
            deterministic_prune_cache_key(&func_ctx, &segments, &push_downs, None, &[], whole_scan)
        };
        assert_ne!(key(true), key(false));
    }

    // Regression test for https://github.com/databendlabs/databend/issues/20774:
    // `Debug` prints float constants with 10 fractional digits, so these
    // filters used to share one prune cache key.
    #[test]
    fn test_prune_cache_key_distinguishes_float_constants() {
        let func_ctx = FunctionContext::default();
        let values = [0.0, 1e-11, 1e-300, 10.12345678901, 10.123456789055];
        let keys = values
            .iter()
            .map(|value| cache_key(&func_ctx, &float_filter_push_downs(*value)))
            .collect::<HashSet<_>>();
        assert_eq!(values.len(), keys.len());

        assert_eq!(
            cache_key(&func_ctx, &float_filter_push_downs(1e-11)),
            cache_key(&func_ctx, &float_filter_push_downs(1e-11)),
        );
    }

    #[test]
    fn test_prune_cache_key_depends_on_function_context() {
        let push_downs = float_filter_push_downs(0.0);
        let utc = FunctionContext::default();
        let los_angeles = FunctionContext {
            tz: "America/Los_Angeles".parse().unwrap(),
            ..FunctionContext::default()
        };
        assert_ne!(
            cache_key(&utc, &push_downs),
            cache_key(&los_angeles, &push_downs)
        );

        // The query start time differs per query; it must not prevent cache hits.
        let later = FunctionContext {
            now: chrono::Utc::now(),
            ..FunctionContext::default()
        };
        assert_eq!(cache_key(&utc, &push_downs), cache_key(&later, &push_downs));
    }

    #[test]
    fn test_prune_cache_key_skips_non_deterministic_push_downs() {
        let push_downs = PushDownInfo {
            is_deterministic: false,
            ..float_filter_push_downs(0.0)
        };
        let segments = vec![segment_location(0, "segment-a", "snapshot-a")];
        assert!(
            deterministic_prune_cache_key(
                &FunctionContext::default(),
                &segments,
                &push_downs,
                None,
                &[],
                true
            )
            .is_none()
        );
    }
}
