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

//! Parallel table-index refresh planner with adaptive prefix LIST and LIMIT early-stop.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_index::SpatialIndexMeta;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::Either;
use futures::future::try_join_all;
use futures::stream::iter;
use log::info;
use opendal::ErrorKind;
use opendal::Operator;

use crate::FUSE_TBL_INVERTED_INDEX_PREFIX_V2;
use crate::FUSE_TBL_VECTOR_INDEX_PREFIX_V2;
use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::TableMetaLocationGenerator;
use crate::io::read::bloom::block_filter_reader::load_index_meta;
use crate::io::read::load_spatial_index_meta;
use crate::operations::BlockMetaIndex;
use crate::operations::table_index::get_refresh_index;
use crate::operations::table_index::inverted_index::RefreshInvertedIndex;
use crate::operations::table_index::meta::IndexRefreshPartInfo;
use crate::operations::table_index::meta::IndexSpec;
use crate::operations::table_index::meta::PlannedTableIndexRefresh;

/// Switch an index-v2 directory prefix from individual `HEAD` (`stat`) calls to a single
/// paginated `LIST` (1,000 objects per S3 request) once this many objects in that prefix
/// need verification.
const PREFIX_LIST_THRESHOLD: usize = 128;

/// Builds sorted, deduplicated [`IndexSpec`]s from `index_names`.
///
/// Both coordinator planning and distributed workers call this with the same sorted
/// `index_names`, keeping per-part `missing: Vec<u16>` indices aligned across nodes.
pub fn build_index_specs(
    table: &FuseTable,
    index_names: &[String],
    load_inverted_builders: bool,
) -> Result<Vec<Arc<IndexSpec>>> {
    let schema = table.schema();
    let operator = table.get_operator();
    let mut specs = Vec::with_capacity(index_names.len());
    for name in index_names.iter().collect::<BTreeSet<_>>() {
        let index = get_refresh_index(table, name)?;
        if index.index_type == TableIndexType::Bloom {
            return Err(ErrorCode::RefreshIndexError(format!(
                "BLOOM index {name} is not supported by this release and cannot be refreshed"
            )));
        }
        let fields = index
            .column_ids
            .iter()
            .map(|id| {
                schema
                    .fields()
                    .iter()
                    .position(|field| field.column_id() == *id)
                    .ok_or_else(|| {
                        ErrorCode::RefreshIndexError(format!(
                            "Index {name} references missing column {id}"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let inverted = if load_inverted_builders && index.index_type == TableIndexType::Inverted {
            Some(RefreshInvertedIndex::try_create_blocking(&operator, index)?)
        } else {
            None
        };
        specs.push(Arc::new(IndexSpec {
            index: index.clone(),
            schema: Arc::new(schema.project(&fields)),
            fields,
            inverted,
        }));
    }
    Ok(specs)
}

/// Plans table-index refresh work from one snapshot.
///
/// `segment_locs == Some([])` is deliberately a no-op (not a full-table refresh).
/// `limit == Some(0)` returns `Ok(None)` without reading any segment metadata.
pub async fn plan_refresh_table_index(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    index_names: &[String],
    segment_locs: Option<Vec<Location>>,
    limit: Option<u64>,
) -> Result<Option<PlannedTableIndexRefresh>> {
    if index_names.is_empty()
        || segment_locs.as_ref().is_some_and(Vec::is_empty)
        || limit == Some(0)
    {
        return Ok(None);
    }

    let start = Instant::now();
    let specs = build_index_specs(table, index_names, false)?;
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let Some(snapshot) = table.read_table_snapshot_with_policy(policy).await? else {
        return Ok(None);
    };

    let targets = segment_locs.map(|locations| locations.into_iter().collect::<HashSet<_>>());
    let candidate_segments: Vec<(usize, Location)> = snapshot
        .segments
        .iter()
        .enumerate()
        .filter(|(_, loc)| targets.as_ref().is_none_or(|set| set.contains(*loc)))
        .map(|(idx, loc)| (idx, loc.clone()))
        .collect();
    if candidate_segments.is_empty() {
        return Ok(None);
    }

    let check_bloom = specs
        .iter()
        .any(|spec| spec.index.index_type == TableIndexType::Ngram);
    let check_spatial = specs
        .iter()
        .any(|spec| spec.index.index_type == TableIndexType::Spatial);

    let operator = table.get_operator();
    let schema = table.schema();
    let segment_reader = SegmentInfoReader::new(operator.clone(), schema);
    let file_owner = table.file_owner();
    let cache = FuseCaches::instance().segments.with_policy(policy);
    let check_policy = ctx.cache_policy();
    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let io_concurrency = (max_threads * 4).clamp(32, 128);
    let user_limit = limit.map(|v| v as usize);

    let mut presence = IndexFilePresenceChecker::new(operator.clone(), Some(ctx.clone()));
    let mut raw_parts: Vec<(BlockMetaIndex, Arc<BlockMeta>, Vec<u16>)> = Vec::new();
    let mut offset = 0usize;

    while offset < candidate_segments.len() {
        check_aborted(&ctx)?;
        let remaining = user_limit.map(|lim| lim.saturating_sub(raw_parts.len()));
        if remaining == Some(0) {
            break;
        }
        let seg_window = match remaining {
            Some(rem) => rem.div_ceil(16).clamp(1, 16),
            None => (max_threads * 2).clamp(16, 64),
        };
        let end = (offset + seg_window).min(candidate_segments.len());
        let batch = &candidate_segments[offset..end];
        offset = end;

        // 1. Load the window of segments concurrently in snapshot order.
        let loaded_segments = race_abort(
            &ctx,
            try_join_all(batch.iter().map(|(segment_idx, location)| {
                let cache = cache.clone();
                let file_owner = file_owner.clone();
                let segment_reader = segment_reader.clone();
                let segment_idx = *segment_idx;
                let location = location.clone();
                async move {
                    let segment = cache
                        .get_for_table(&file_owner, &segment_reader, &location)
                        .await?;
                    let metas = segment.block_metas()?;
                    Ok::<_, ErrorCode>((segment_idx, metas))
                }
            })),
        )
        .await?;

        // Flatten blocks in deterministic `(segment_idx, block_idx)` order.
        let mut window_blocks: Vec<(BlockMetaIndex, Arc<BlockMeta>)> = Vec::new();
        for (segment_idx, metas) in loaded_segments {
            for (block_idx, meta) in metas.into_iter().enumerate() {
                window_blocks.push((
                    BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    meta,
                ));
            }
        }
        if window_blocks.is_empty() {
            continue;
        }

        // 2. Check Inverted / Vector metadata in memory first; only blocks with valid
        // metadata require file-presence verification (stat or adaptive prefix LIST).
        let mut per_block_missing: Vec<Vec<u16>> = vec![Vec::new(); window_blocks.len()];
        let mut file_checks: Vec<(usize, u16, String, u64)> = Vec::new();
        let mut guaranteed_selected = 0usize;
        let mut effective_blocks = window_blocks.len();
        for (slot, (_, meta)) in window_blocks.iter().enumerate() {
            for (spec_idx, spec) in specs.iter().enumerate() {
                match spec.index.index_type {
                    TableIndexType::Inverted => {
                        match inverted_index_file_to_verify(meta, &spec.index) {
                            Some(index_meta) => file_checks.push((
                                slot,
                                spec_idx as u16,
                                index_meta.location.0.clone(),
                                index_meta.size,
                            )),
                            None => per_block_missing[slot].push(spec_idx as u16),
                        }
                    }
                    TableIndexType::Vector => {
                        match vector_index_file_to_verify(meta, &spec.index) {
                            Some(index_meta) => file_checks.push((
                                slot,
                                spec_idx as u16,
                                index_meta.location.0.clone(),
                                index_meta.size,
                            )),
                            None => per_block_missing[slot].push(spec_idx as u16),
                        }
                    }
                    TableIndexType::Ngram | TableIndexType::Spatial | TableIndexType::Bloom => {}
                }
            }
            if !per_block_missing[slot].is_empty() {
                guaranteed_selected += 1;
                if remaining.is_some_and(|rem| guaranteed_selected >= rem) {
                    effective_blocks = slot + 1;
                    break;
                }
            }
        }
        window_blocks.truncate(effective_blocks);
        per_block_missing.truncate(effective_blocks);

        if !file_checks.is_empty() {
            let allow_eager_list = remaining.is_none_or(|rem| rem >= PREFIX_LIST_THRESHOLD);
            let check_inputs: Vec<(String, u64)> = file_checks
                .iter()
                .map(|(_, _, path, size)| (path.clone(), *size))
                .collect();
            let present = race_abort(
                &ctx,
                presence.check_batch(check_inputs, io_concurrency, allow_eager_list),
            )
            .await?;
            for ((slot, spec_idx, _, _), is_present) in file_checks.into_iter().zip(present) {
                if !is_present {
                    per_block_missing[slot].push(spec_idx);
                }
            }
        }

        // 3. Check Ngram / Spatial across the entire segment window concurrently.
        if check_bloom || check_spatial {
            let specs_owned = specs.clone();
            let extra_missing = race_abort(
                &ctx,
                iter(
                    window_blocks
                        .iter()
                        .enumerate()
                        .map(|(slot, (_, meta))| (slot, meta.clone()))
                        .collect::<Vec<_>>(),
                )
                .map(|(slot, meta)| {
                    let specs = specs_owned.clone();
                    let operator = operator.clone();
                    async move {
                        let bloom = if check_bloom {
                            load_existing_bloom_meta(&operator, &meta, check_policy).await?
                        } else {
                            None
                        };
                        let spatial = if check_spatial {
                            load_existing_spatial_meta(&operator, &meta, check_policy).await?
                        } else {
                            None
                        };
                        let mut missing = Vec::new();
                        for (spec_idx, spec) in specs.iter().enumerate() {
                            let needs = match spec.index.index_type {
                                TableIndexType::Ngram => needs_ngram_refresh(
                                    &spec.index,
                                    &spec.schema,
                                    bloom.as_deref(),
                                )?,
                                TableIndexType::Spatial => {
                                    needs_spatial_refresh(&meta, &spec.index, spatial.as_deref())
                                }
                                _ => false,
                            };
                            if needs {
                                missing.push(spec_idx as u16);
                            }
                        }
                        Ok::<_, ErrorCode>((slot, missing))
                    }
                })
                .buffered(io_concurrency)
                .try_collect::<Vec<_>>(),
            )
            .await?;
            for (slot, extra) in extra_missing {
                per_block_missing[slot].extend(extra);
            }
        }

        // 4. Collect blocks needing at least one index refresh, honoring `LIMIT`.
        for ((index, meta), mut missing) in window_blocks.into_iter().zip(per_block_missing) {
            if missing.is_empty() {
                continue;
            }
            missing.sort_unstable();
            missing.dedup();
            raw_parts.push((index, meta, missing));
            if user_limit.is_some_and(|lim| raw_parts.len() >= lim) {
                break;
            }
        }
    }

    if raw_parts.is_empty() {
        info!(
            "Planned 0 blocks across {} index(es) in {} ms (listed {} prefix(es))",
            specs.len(),
            start.elapsed().as_millis(),
            presence.listed_prefix_count(),
        );
        return Ok(None);
    }

    // Compact `specs` to only indexes actually referenced by selected blocks, and remap
    // per-block `missing` indices to match the compacted sorted list.
    let mut used = vec![false; specs.len()];
    for (_, _, missing) in &raw_parts {
        for &idx in missing {
            used[idx as usize] = true;
        }
    }
    let mut remap = vec![0u16; specs.len()];
    let mut active_indexes = Vec::new();
    for (old_idx, spec) in specs.iter().enumerate() {
        if used[old_idx] {
            remap[old_idx] = active_indexes.len() as u16;
            active_indexes.push(spec.index.clone());
        }
    }

    let part_infos = raw_parts
        .into_iter()
        .map(|(index, meta, missing)| {
            let remapped = missing.into_iter().map(|old| remap[old as usize]).collect();
            IndexRefreshPartInfo::create(index, meta, remapped)
        })
        .collect::<Vec<_>>();
    let planned_blocks = part_infos.len();
    let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;

    info!(
        "Planned {} blocks across {} active index(es) in {} ms (listed {} prefix(es))",
        planned_blocks,
        active_indexes.len(),
        start.elapsed().as_millis(),
        presence.listed_prefix_count(),
    );

    Ok(Some(PlannedTableIndexRefresh {
        snapshot,
        indexes: active_indexes,
        parts: Partitions::create(PartitionsShuffleKind::Mod, part_infos),
        table_meta_timestamps,
    }))
}

fn inverted_index_file_to_verify<'a>(
    block: &'a BlockMeta,
    index: &TableIndex,
) -> Option<&'a BlockIndexMeta> {
    block.inverted_index_meta(&index.name).filter(|meta| {
        !meta.location.0.is_empty()
            && meta.index_version == index.version
            && meta.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
    })
}

fn vector_index_file_to_verify<'a>(
    block: &'a BlockMeta,
    index: &TableIndex,
) -> Option<&'a BlockIndexMeta> {
    block
        .vector_index_meta(&index.name)
        .filter(|meta| meta.index_version == index.version)
}

fn needs_ngram_refresh(
    index: &TableIndex,
    schema: &TableSchemaRef,
    bloom: Option<&BloomIndexMeta>,
) -> Result<bool> {
    let Some(meta) = bloom else {
        return Ok(true);
    };
    let args = FuseTable::create_ngram_index_args(
        &BTreeMap::from([(index.name.clone(), index.clone())]),
        schema,
        false,
    )?;
    Ok(!args.iter().all(|arg| {
        let name = BloomIndex::build_filter_ngram_name(
            arg.column_id(),
            arg.gram_size(),
            arg.bloom_size(),
            arg.hash_algorithm(),
        );
        meta.columns.iter().any(|(column, _)| column == &name)
    }))
}

fn needs_spatial_refresh(
    block: &BlockMeta,
    index: &TableIndex,
    spatial: Option<&SpatialIndexMeta>,
) -> bool {
    let stats = block.spatial_stats.as_ref();
    // Match the existing refresh contract: require persisted statistics and a current file
    // containing every indexed column. A false validity flag does not prove completion.
    let Some(meta) = spatial else {
        return true;
    };
    meta.metadata.get(&index.name) != Some(&index.version)
        || !index.column_ids.iter().all(|id| {
            meta.columns.iter().any(|(name, _)| name == &id.to_string())
                && stats.is_some_and(|stats| stats.contains_key(id))
        })
}

pub(crate) async fn load_existing_bloom_meta(
    operator: &Operator,
    block: &BlockMeta,
    policy: CachePolicy,
) -> Result<Option<Arc<BloomIndexMeta>>> {
    let path =
        TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(&block.location.0);
    // Match the original Ngram check: stat failures are treated as absent.
    let Ok(stat) = operator.stat(&path).await else {
        return Ok(None);
    };
    let size = stat.content_length();
    let meta = load_index_meta(operator.clone(), &path, size, None, policy).await?;
    Ok(Some(meta))
}

pub(crate) async fn load_existing_spatial_meta(
    operator: &Operator,
    block: &BlockMeta,
    policy: CachePolicy,
) -> Result<Option<Arc<SpatialIndexMeta>>> {
    match &block.spatial_index_location {
        Some(location) if operator.stat(&location.0).await.is_ok() => Ok(Some(
            load_spatial_index_meta(operator.clone(), &location.0, policy).await?,
        )),
        _ => Ok(None),
    }
}

/// Checks whether inverted/vector index objects exist with their recorded sizes.
///
/// For small batches, issues concurrent `stat` calls. Once a v2 index directory prefix
/// exceeds [`PREFIX_LIST_THRESHOLD`] checks, switches that prefix to a single paginated
/// `LIST` with `Metakey::ContentLength` (1,000 objects per S3 request) and answers all
/// subsequent checks under that prefix from memory.
struct IndexFilePresenceChecker {
    operator: Operator,
    ctx: Option<Arc<dyn TableContext>>,
    prefix_stat_counts: HashMap<String, usize>,
    /// Maps directory prefix -> `{ object_path -> Some(content_length) }` when `list`
    /// populates sizes natively, or `None` when `list` returned `0` and requires `stat`.
    listed_prefixes: HashMap<String, HashMap<String, Option<u64>>>,
    list_threshold: usize,
}

impl IndexFilePresenceChecker {
    fn new(operator: Operator, ctx: Option<Arc<dyn TableContext>>) -> Self {
        Self::with_threshold(operator, ctx, PREFIX_LIST_THRESHOLD)
    }

    fn with_threshold(
        operator: Operator,
        ctx: Option<Arc<dyn TableContext>>,
        list_threshold: usize,
    ) -> Self {
        Self {
            operator,
            ctx,
            prefix_stat_counts: HashMap::new(),
            listed_prefixes: HashMap::new(),
            list_threshold,
        }
    }

    fn listed_prefix_count(&self) -> usize {
        self.listed_prefixes.len()
    }

    async fn check_batch(
        &mut self,
        checks: Vec<(String, u64)>,
        concurrency: usize,
        allow_eager_list: bool,
    ) -> Result<Vec<bool>> {
        // Local `fs` `readdir` leaves `content_length == 0` and serves `stat` locally in
        // microseconds; object stores (S3/GCS/OSS/Azblob) and Memory return sizes in `LIST`.
        let allow_prefix_list = self.operator.info().scheme() != "fs";
        if allow_prefix_list {
            // Count how many uncached checks fall into each v2 index directory prefix.
            let mut pending_by_prefix: HashMap<String, usize> = HashMap::new();
            for (path, _) in &checks {
                if let Some(prefix) = index_v2_prefix(path)
                    && !self.listed_prefixes.contains_key(prefix)
                {
                    *pending_by_prefix.entry(prefix.to_string()).or_insert(0) += 1;
                }
            }

            // Promote hot prefixes to a single LIST pass.
            let mut prefixes_to_list = Vec::new();
            for (prefix, pending) in pending_by_prefix {
                let prior = self.prefix_stat_counts.get(&prefix).copied().unwrap_or(0);
                let should_list = if allow_eager_list {
                    prior + pending >= self.list_threshold
                } else {
                    prior >= self.list_threshold
                };
                if should_list {
                    prefixes_to_list.push(prefix);
                }
            }
            prefixes_to_list.sort_unstable();
            for prefix in prefixes_to_list {
                let listed = list_prefix_sizes(&self.operator, &prefix, self.ctx.as_ref()).await?;
                self.listed_prefixes.insert(prefix, listed);
            }
        }

        // Resolve cached checks in memory and collect the remainder for concurrent `stat`.
        let mut results = vec![false; checks.len()];
        let mut stat_jobs: Vec<(usize, String, u64)> = Vec::new();
        for (idx, (path, expected_size)) in checks.into_iter().enumerate() {
            if let Some(prefix) = index_v2_prefix(&path)
                && let Some(entries) = self.listed_prefixes.get(prefix)
            {
                let key = path.trim_start_matches('/');
                match entries.get(key) {
                    None => {
                        results[idx] = false;
                        continue;
                    }
                    Some(Some(size)) => {
                        results[idx] = *size == expected_size;
                        continue;
                    }
                    // Backend `list` did not populate size (or file is empty): verify with `stat`.
                    Some(None) => {}
                }
            }
            if let Some(prefix) = index_v2_prefix(&path) {
                *self
                    .prefix_stat_counts
                    .entry(prefix.to_string())
                    .or_insert(0) += 1;
            }
            stat_jobs.push((idx, path, expected_size));
        }

        if !stat_jobs.is_empty() {
            let operator = self.operator.clone();
            let stat_results = iter(stat_jobs)
                .map(|(idx, path, expected_size)| {
                    let operator = operator.clone();
                    async move {
                        let present = index_file_present(&operator, &path, expected_size).await?;
                        Ok::<_, ErrorCode>((idx, present))
                    }
                })
                .buffered(concurrency)
                .try_collect::<Vec<_>>()
                .await?;
            for (idx, present) in stat_results {
                results[idx] = present;
            }
        }

        Ok(results)
    }
}

/// Extracts the v2 index version directory prefix (up to and including the trailing `/`)
/// for paths under `_i_i_v2/` or `_i_v_v2/`. Non-standard paths return `None` and stay on `stat`.
fn index_v2_prefix(path: &str) -> Option<&str> {
    let slash = path.rfind('/')?;
    let prefix = &path[..=slash];
    let has_marker = |marker: &str| prefix.split('/').any(|segment| segment == marker);
    let is_v2_index_dir = has_marker(FUSE_TBL_INVERTED_INDEX_PREFIX_V2)
        || has_marker(FUSE_TBL_VECTOR_INDEX_PREFIX_V2);
    is_v2_index_dir.then_some(prefix)
}

async fn list_prefix_sizes(
    operator: &Operator,
    prefix: &str,
    ctx: Option<&Arc<dyn TableContext>>,
) -> Result<HashMap<String, Option<u64>>> {
    let mut lister = match operator.lister_with(prefix).await {
        Ok(lister) => lister,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(error.into()),
    };

    let mut sizes = HashMap::new();
    let mut seen = 0usize;
    while let Some(entry) = lister.try_next().await? {
        seen += 1;
        if seen.is_multiple_of(1000)
            && let Some(ctx) = ctx
        {
            check_aborted(ctx)?;
        }
        if entry.metadata().is_dir() {
            continue;
        }
        let key = entry.path().trim_start_matches('/').to_string();
        let len = entry.metadata().content_length();
        sizes.insert(key, (len > 0).then_some(len));
    }
    Ok(sizes)
}

/// Whether an inverted or vector index object exists with the recorded byte length.
async fn index_file_present(operator: &Operator, path: &str, expected_size: u64) -> Result<bool> {
    match operator.stat(path).await {
        Ok(stat) => Ok(stat.content_length() == expected_size),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn check_aborted(ctx: &Arc<dyn TableContext>) -> Result<()> {
    ctx.check_aborting()
        .map_err(|error| error.with_context("planning table index refresh"))
}

async fn race_abort<T>(
    ctx: &Arc<dyn TableContext>,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let abort_notify = ctx.get_abort_notify();
    if ctx.check_aborting().is_err() || abort_notify.has_notified() {
        return Err(abort_error(ctx));
    }
    let notified = pin!(abort_notify.notified());
    let fut = pin!(fut);
    match futures::future::select(fut, notified).await {
        Either::Left((res, _)) => res,
        Either::Right((_, _)) => Err(abort_error(ctx)),
    }
}

fn abort_error(ctx: &Arc<dyn TableContext>) -> ErrorCode {
    match ctx.check_aborting() {
        Err(cause) => cause.with_context("planning table index refresh"),
        Ok(()) => ErrorCode::aborting(),
    }
}

#[cfg(test)]
mod tests {
    use chrono::Duration;
    use databend_common_exception::Result;
    use databend_storages_common_table_meta::meta::TableMetaTimestamps;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::IndexFilePresenceChecker;
    use super::index_file_present;
    use super::index_v2_prefix;
    use crate::io::TableMetaLocationGenerator;

    #[tokio::test]
    async fn test_index_file_present() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        assert!(!index_file_present(&operator, "bundle", 3).await?);
        operator.write("bundle", vec![1, 2, 3]).await?;
        assert!(index_file_present(&operator, "bundle", 3).await?);
        assert!(!index_file_present(&operator, "bundle", 4).await?);
        Ok(())
    }

    #[tokio::test]
    async fn test_presence_checker_switches_to_prefix_list_and_handles_clones() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let timestamps = TableMetaTimestamps::new(None, Duration::zero());
        let owner_gen = TableMetaLocationGenerator::new("1/42".to_string());
        let clone_src_gen = TableMetaLocationGenerator::new("1/7".to_string());

        // Table 42 inverted index prefix + cloned source table 7 prefix.
        let p1_a = owner_gen.gen_inverted_index_v2_location("v1", timestamps);
        let p1_b = owner_gen.gen_inverted_index_v2_location("v1", timestamps);
        let p1_c = owner_gen.gen_inverted_index_v2_location("v1", timestamps);
        let p1_missing = owner_gen.gen_inverted_index_v2_location("v1", timestamps);
        let p2_a = clone_src_gen.gen_inverted_index_v2_location("v1", timestamps);
        operator.write(&p1_a, vec![1, 2, 3]).await?;
        operator.write(&p1_b, vec![1, 2, 3, 4]).await?;
        operator.write(&p1_c, vec![9]).await?;
        operator.write(&p2_a, vec![7, 8]).await?;

        let mut checker = IndexFilePresenceChecker::with_threshold(operator.clone(), None, 3);
        // Small batch with allow_eager_list=false stays on `stat`.
        let r1 = checker
            .check_batch(vec![(p1_a.clone(), 3), (p1_b.clone(), 99)], 4, false)
            .await?;
        assert_eq!(r1, vec![true, false]);
        assert_eq!(checker.listed_prefix_count(), 0);

        // Next batch pushes prefix 1 past threshold (2 prior + 3 pending >= 3) with eager LIST.
        let r2 = checker
            .check_batch(
                vec![(p1_a, 3), (p1_b, 4), (p1_c, 1), (p1_missing, 1), (p2_a, 2)],
                4,
                true,
            )
            .await?;
        assert_eq!(r2, vec![true, true, true, false, true]);
        // Only table 42's prefix promoted to LIST; table 7 had only 1 object so stayed on stat.
        assert_eq!(checker.listed_prefix_count(), 1);
        Ok(())
    }

    #[test]
    fn test_index_v2_prefix_extracts_version_directories() {
        let timestamps = TableMetaTimestamps::new(None, Duration::zero());
        let loc_gen = TableMetaLocationGenerator::new("1/42".to_string());
        let inv_path = loc_gen.gen_inverted_index_v2_location("v1", timestamps);
        let (vec_path, _) = loc_gen.gen_vector_index_v2_location("v2", timestamps);
        let ((blk_path, _), _) = loc_gen.gen_block_location(timestamps);

        assert_eq!(index_v2_prefix(&inv_path), Some("1/42/_i_i_v2/v1/"));
        assert_eq!(index_v2_prefix(&vec_path), Some("1/42/_i_v_v2/v2/"));
        assert_eq!(index_v2_prefix("bundle"), None);
        assert_eq!(index_v2_prefix(&blk_path), None);
    }
}
