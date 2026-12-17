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
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_index::SpatialIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use futures::StreamExt;
use futures::TryStreamExt;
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

/// Switch an index-v2 directory prefix from individual `stat` calls to a paginated `LIST`
/// (1,000 objects per request) once this many objects in that prefix need verification.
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

    let targets = segment_locs.map(|locs| locs.into_iter().collect::<HashSet<_>>());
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
        .any(|s| s.index.index_type == TableIndexType::Ngram);
    let check_spatial = specs
        .iter()
        .any(|s| s.index.index_type == TableIndexType::Spatial);

    let operator = table.get_operator();
    let segment_reader = SegmentInfoReader::new(operator.clone(), table.schema());
    let file_owner = table.file_owner();
    let cache = FuseCaches::instance().segments.with_policy(policy);
    let check_policy = ctx.cache_policy();
    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let vector_build_threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    let thresholds = table.get_block_thresholds();
    let io_concurrency = (max_threads * 4).clamp(32, 128);
    let user_limit = limit.map(|v| v as usize);
    let expected_checks = user_limit
        .unwrap_or(snapshot.summary.block_count as usize)
        .max(1);
    let max_list_entries = expected_checks.saturating_mul(8).clamp(4_096, 1_000_000);

    let mut presence = IndexPresence::new(operator.clone(), Some(ctx.clone()), max_list_entries);
    let mut part_infos = Vec::new();
    let mut offset = 0usize;

    while offset < candidate_segments.len() {
        ctx.check_aborting()
            .map_err(|e| e.with_context("planning table index refresh"))?;
        let remaining = user_limit.map(|lim| lim.saturating_sub(part_infos.len()));
        if remaining == Some(0) {
            break;
        }
        let seg_window = remaining.map_or((max_threads * 2).clamp(16, 64), |rem| {
            rem.div_ceil(16).clamp(1, 16)
        });
        let end = (offset + seg_window).min(candidate_segments.len());
        let batch = &candidate_segments[offset..end];
        offset = end;

        // 1. Load a window of segments concurrently in snapshot order.
        let loaded = try_join_all(batch.iter().map(|(segment_idx, location)| {
            let (cache, file_owner, segment_reader) =
                (cache.clone(), file_owner.clone(), segment_reader.clone());
            async move {
                let seg = cache
                    .get_for_table(&file_owner, &segment_reader, location)
                    .await?;
                Ok::<_, ErrorCode>((*segment_idx, seg.block_metas()?))
            }
        }))
        .await?;

        let mut blocks: Vec<(BlockMetaIndex, Arc<BlockMeta>)> = loaded
            .into_iter()
            .flat_map(|(segment_idx, metas)| {
                metas.into_iter().enumerate().map(move |(block_idx, meta)| {
                    (
                        BlockMetaIndex {
                            segment_idx,
                            block_idx,
                        },
                        meta,
                    )
                })
            })
            .collect();
        if blocks.is_empty() {
            continue;
        }

        // 2. Check Inverted / Vector metadata in memory; defer valid entries to batch presence check.
        let mut per_block_missing = vec![Vec::new(); blocks.len()];
        let mut file_checks: Vec<(usize, u16, String, u64)> = Vec::new();
        let mut guaranteed = 0usize;
        for (slot, (_, meta)) in blocks.iter().enumerate() {
            for (spec_idx, spec) in specs.iter().enumerate() {
                let check = match spec.index.index_type {
                    TableIndexType::Inverted => {
                        meta.inverted_index_meta(&spec.index.name).filter(|m| {
                            !m.location.0.is_empty()
                                && m.index_version == spec.index.version
                                && m.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
                        })
                    }
                    TableIndexType::Vector => {
                        if !thresholds.should_build_vector_index(
                            vector_build_threshold,
                            meta.row_count as usize,
                            meta.block_size as usize,
                            meta.file_size as usize,
                        ) {
                            continue;
                        }
                        meta.vector_index_meta(&spec.index.name)
                            .filter(|m| m.index_version == spec.index.version)
                    }
                    _ => continue,
                };
                match check {
                    Some(m) => {
                        file_checks.push((slot, spec_idx as u16, m.location.0.clone(), m.size))
                    }
                    None => per_block_missing[slot].push(spec_idx as u16),
                }
            }
            if !per_block_missing[slot].is_empty() {
                guaranteed += 1;
                if remaining.is_some_and(|rem| guaranteed >= rem) {
                    blocks.truncate(slot + 1);
                    per_block_missing.truncate(slot + 1);
                    break;
                }
            }
        }

        if !file_checks.is_empty() {
            let eager = remaining.is_none_or(|rem| rem >= presence.threshold);
            for (slot, spec_idx) in presence
                .find_missing(&file_checks, io_concurrency, eager)
                .await?
            {
                per_block_missing[slot].push(spec_idx);
            }
        }

        // 3. Check Ngram / Spatial across the window concurrently.
        if check_bloom || check_spatial {
            let jobs: Vec<(usize, Arc<BlockMeta>)> = blocks
                .iter()
                .enumerate()
                .map(|(slot, (_, meta))| (slot, meta.clone()))
                .collect();
            let extra = iter(jobs)
                .map(|(slot, meta)| {
                    let (operator, specs) = (operator.clone(), specs.clone());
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
                .try_collect::<Vec<_>>()
                .await?;
            for (slot, missing) in extra {
                per_block_missing[slot].extend(missing);
            }
        }

        let table_schema = table.schema();
        // 4. Emit selected blocks in deterministic snapshot order, honoring `LIMIT`.
        for ((index, meta), mut missing) in blocks.into_iter().zip(per_block_missing) {
            if missing.is_empty() {
                continue;
            }
            missing.sort_unstable();
            missing.dedup();
            for &spec_idx in &missing {
                let spec = &specs[spec_idx as usize];
                for &col_id in &spec.index.column_ids {
                    if let Some(field) = table_schema
                        .fields()
                        .iter()
                        .find(|f| f.column_id() == col_id)
                        && matches!(field.computed_expr(), Some(ComputedExpr::Stored(_)))
                        && !field
                            .leaf_column_ids()
                            .iter()
                            .all(|leaf_id| meta.column_meta(leaf_id).is_some())
                    {
                        return Err(ErrorCode::BadArguments(format!(
                            "Cannot refresh index '{}' on unmaterialized STORED column '{}'; run `REFRESH STORED COLUMN {} ON {}` first",
                            spec.index.name,
                            field.name(),
                            field.name(),
                            table.name()
                        )));
                    }
                }
            }
            part_infos.push(IndexRefreshPartInfo::create(index, meta, missing));
            if user_limit.is_some_and(|lim| part_infos.len() >= lim) {
                break;
            }
        }
    }

    info!(
        "Planned {} blocks across {} index(es) in {} ms (listed {} prefix(es))",
        part_infos.len(),
        specs.len(),
        start.elapsed().as_millis(),
        presence.listed_count(),
    );
    if part_infos.is_empty() {
        return Ok(None);
    }

    let indexes = specs.iter().map(|s| s.index.clone()).collect();
    let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;
    Ok(Some(PlannedTableIndexRefresh {
        snapshot,
        indexes,
        parts: Partitions::create(PartitionsShuffleKind::Mod, part_infos),
        table_meta_timestamps,
    }))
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
    let Ok(stat) = operator.stat(&path).await else {
        return Ok(None);
    };
    let meta =
        load_index_meta(operator.clone(), &path, stat.content_length(), None, policy).await?;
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

/// Verifies inverted/vector index objects exist with expected sizes, promoting hot v2
/// directory prefixes from per-object `stat` to a bounded paginated `LIST`.
struct IndexPresence {
    operator: Operator,
    ctx: Option<Arc<dyn TableContext>>,
    /// Cached `prefix -> Some({ path -> size })` (`0` means LIST omitted size and falls back to
    /// `stat`), or `None` when the prefix exceeded `max_list_entries` and stays on targeted `stat`.
    listed: HashMap<String, Option<HashMap<String, u64>>>,
    seen: HashMap<String, usize>,
    threshold: usize,
    max_list_entries: usize,
}

impl IndexPresence {
    fn new(
        operator: Operator,
        ctx: Option<Arc<dyn TableContext>>,
        max_list_entries: usize,
    ) -> Self {
        Self {
            operator,
            ctx,
            listed: HashMap::new(),
            seen: HashMap::new(),
            threshold: PREFIX_LIST_THRESHOLD,
            max_list_entries,
        }
    }

    fn listed_count(&self) -> usize {
        self.listed.values().filter(|v| v.is_some()).count()
    }

    async fn find_missing(
        &mut self,
        checks: &[(usize, u16, String, u64)],
        concurrency: usize,
        eager: bool,
    ) -> Result<Vec<(usize, u16)>> {
        // Local `fs` `readdir` leaves `content_length == 0` and serves `stat` locally.
        if self.operator.info().scheme() != "fs" {
            let mut pending: HashMap<&str, usize> = HashMap::new();
            for (_, _, path, _) in checks {
                if let Some(prefix) = index_v2_prefix(path)
                    && !self.listed.contains_key(prefix)
                {
                    *pending.entry(prefix).or_insert(0) += 1;
                }
            }
            let mut to_list: Vec<String> = pending
                .into_iter()
                .filter(|(prefix, count)| {
                    let prior = self.seen.get(*prefix).copied().unwrap_or(0);
                    prior + usize::from(eager) * count >= self.threshold
                })
                .map(|(prefix, _)| prefix.to_string())
                .collect();
            to_list.sort_unstable();
            for prefix in to_list {
                let entries = list_prefix_sizes(
                    &self.operator,
                    &prefix,
                    self.ctx.as_ref(),
                    self.max_list_entries,
                )
                .await?;
                self.listed.insert(prefix, entries);
            }
        }

        let mut missing = Vec::new();
        let mut stat_jobs = Vec::new();
        for (slot, spec_idx, path, expected_size) in checks {
            if let Some(prefix) = index_v2_prefix(path) {
                match self.listed.get(prefix) {
                    Some(Some(entries)) => match entries.get(path.trim_start_matches('/')).copied()
                    {
                        None => {
                            missing.push((*slot, *spec_idx));
                            continue;
                        }
                        Some(size) if size > 0 => {
                            if size != *expected_size {
                                missing.push((*slot, *spec_idx));
                            }
                            continue;
                        }
                        Some(_) => {}
                    },
                    Some(None) => {}
                    None => {
                        *self.seen.entry(prefix.to_string()).or_insert(0) += 1;
                    }
                }
            }
            stat_jobs.push((*slot, *spec_idx, path.clone(), *expected_size));
        }

        if !stat_jobs.is_empty() {
            let operator = self.operator.clone();
            let results = iter(stat_jobs)
                .map(|(slot, spec_idx, path, expected_size)| {
                    let operator = operator.clone();
                    async move {
                        let present = index_file_present(&operator, &path, expected_size).await?;
                        Ok::<_, ErrorCode>((slot, spec_idx, present))
                    }
                })
                .buffered(concurrency)
                .try_collect::<Vec<_>>()
                .await?;
            for (slot, spec_idx, present) in results {
                if !present {
                    missing.push((slot, spec_idx));
                }
            }
        }
        Ok(missing)
    }
}

fn index_v2_prefix(path: &str) -> Option<&str> {
    let prefix = &path[..=path.rfind('/')?];
    prefix
        .split('/')
        .any(|s| s == FUSE_TBL_INVERTED_INDEX_PREFIX_V2 || s == FUSE_TBL_VECTOR_INDEX_PREFIX_V2)
        .then_some(prefix)
}

async fn list_prefix_sizes(
    operator: &Operator,
    prefix: &str,
    ctx: Option<&Arc<dyn TableContext>>,
    max_entries: usize,
) -> Result<Option<HashMap<String, u64>>> {
    let mut lister = match operator.lister_with(prefix).await {
        Ok(lister) => lister,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Some(HashMap::new())),
        Err(error) => return Err(error.into()),
    };
    let mut sizes = HashMap::new();
    let mut seen = 0usize;
    while let Some(entry) = lister.try_next().await? {
        seen += 1;
        if seen.is_multiple_of(1000)
            && let Some(ctx) = ctx
        {
            ctx.check_aborting()
                .map_err(|e| e.with_context("planning table index refresh"))?;
        }
        if !entry.metadata().is_dir() {
            if sizes.len() >= max_entries {
                return Ok(None);
            }
            sizes.insert(
                entry.path().trim_start_matches('/').to_string(),
                entry.metadata().content_length(),
            );
        }
    }
    Ok(Some(sizes))
}

async fn index_file_present(operator: &Operator, path: &str, expected_size: u64) -> Result<bool> {
    match operator.stat(path).await {
        Ok(stat) => Ok(stat.content_length() == expected_size),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use chrono::Duration;
    use databend_common_exception::Result;
    use databend_storages_common_table_meta::meta::TableMetaTimestamps;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;
    use crate::io::TableMetaLocationGenerator;

    #[tokio::test]
    async fn test_presence_checker_switches_to_prefix_list_and_handles_clones() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let owner = TableMetaLocationGenerator::new("1/42".to_string());
        let clone_src = TableMetaLocationGenerator::new("1/7".to_string());

        let (p1_a, p1_b, p1_c, p1_missing) = (
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
            owner.gen_inverted_index_v2_location("v1", ts),
        );
        let p2_a = clone_src.gen_inverted_index_v2_location("v1", ts);
        operator.write(&p1_a, vec![1, 2, 3]).await?;
        operator.write(&p1_b, vec![1, 2, 3, 4]).await?;
        operator.write(&p1_c, vec![9]).await?;
        operator.write(&p2_a, vec![7, 8]).await?;

        let mut presence = IndexPresence::new(operator.clone(), None, 100);
        presence.threshold = 3;
        // Small non-eager batch stays on `stat`; wrong expected size marks slot 1 missing.
        let m1 = presence
            .find_missing(
                &[(0, 0, p1_a.clone(), 3), (1, 0, p1_b.clone(), 99)],
                4,
                false,
            )
            .await?;
        assert_eq!(m1, vec![(1, 0)]);
        assert_eq!(presence.listed_count(), 0);

        // Next batch promotes table 42's prefix to LIST while leaving clone source (1 check) on stat.
        let m2 = presence
            .find_missing(
                &[
                    (0, 0, p1_a, 3),
                    (1, 0, p1_b, 4),
                    (2, 0, p1_c, 1),
                    (3, 0, p1_missing, 1),
                    (4, 0, p2_a, 2),
                ],
                4,
                true,
            )
            .await?;
        assert_eq!(m2, vec![(3, 0)]);
        assert_eq!(presence.listed_count(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_presence_checker_bounds_oversized_prefix_list_and_falls_back_to_stat()
    -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let src = TableMetaLocationGenerator::new("1/7".to_string());

        let mut paths = Vec::new();
        for _ in 0..6 {
            let p = src.gen_inverted_index_v2_location("v1", ts);
            operator.write(&p, vec![1, 2]).await?;
            paths.push(p);
        }
        let absent = src.gen_inverted_index_v2_location("v1", ts);

        let mut presence = IndexPresence::new(operator, None, 4);
        presence.threshold = 2;
        let missing = presence
            .find_missing(
                &[
                    (0, 0, paths[0].clone(), 2),
                    (1, 0, paths[1].clone(), 99),
                    (2, 0, absent, 2),
                ],
                4,
                true,
            )
            .await?;
        assert_eq!(missing, vec![(1, 0), (2, 0)]);
        // Oversized prefix (>4 entries) bailed out of LIST and cached `None` to avoid re-listing.
        assert_eq!(presence.listed_count(), 0);
        assert_eq!(presence.listed.get("1/7/_i_i_v2/v1/"), Some(&None));
        Ok(())
    }

    #[test]
    fn test_index_v2_prefix_extracts_version_directories() {
        let ts = TableMetaTimestamps::new(None, Duration::zero());
        let loc_gen = TableMetaLocationGenerator::new("1/42".to_string());
        let inv = loc_gen.gen_inverted_index_v2_location("v1", ts);
        let (vec, _) = loc_gen.gen_vector_index_v2_location("v2", ts);
        let ((blk, _), _) = loc_gen.gen_block_location(ts);

        assert_eq!(index_v2_prefix(&inv), Some("1/42/_i_i_v2/v1/"));
        assert_eq!(index_v2_prefix(&vec), Some("1/42/_i_v_v2/v2/"));
        assert_eq!(index_v2_prefix("bundle"), None);
        assert_eq!(index_v2_prefix(&blk), None);
    }
}
