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

//! Table-index spec builder, dirty-state predicates, and adaptive prefix-LIST presence checker.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::SpatialIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::iter;
use opendal::ErrorKind;
use opendal::Operator;

use crate::FUSE_TBL_INVERTED_INDEX_PREFIX_V2;
use crate::FUSE_TBL_VECTOR_INDEX_PREFIX_V2;
use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;
use crate::io::read::bloom::block_filter_reader::load_index_meta;
use crate::io::read::load_spatial_index_meta;
use crate::operations::table_index::inverted_index::RefreshInvertedIndex;
use crate::operations::table_index::meta::IndexSpec;

/// Switch an index-v2 directory prefix from individual `stat` calls to a paginated `LIST`
/// (1,000 objects per request) once this many objects in that prefix need verification.
const PREFIX_LIST_THRESHOLD: usize = 128;

/// Builds sorted, deduplicated [`IndexSpec`]s from `index_names`.
///
/// Both coordinator planning and distributed workers call this with the same sorted
/// `index_names`, keeping per-part `missing_indexes: Vec<u16>` indices aligned across nodes.
pub(crate) fn build_index_specs(
    table: &FuseTable,
    index_names: &[String],
    load_inverted_builders: bool,
) -> Result<Vec<Arc<IndexSpec>>> {
    let schema = table.schema();
    let operator = table.get_operator();
    let mut specs = Vec::with_capacity(index_names.len());
    for name in index_names.iter().collect::<BTreeSet<_>>() {
        let index = table
            .get_table_info()
            .meta
            .indexes
            .get(name)
            .ok_or_else(|| ErrorCode::RefreshIndexError(format!("Index: {name} not found")))?;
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

pub(crate) fn needs_ngram_refresh(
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

pub(crate) fn needs_spatial_refresh(
    block: &BlockMeta,
    index: &TableIndex,
    spatial: Option<&SpatialIndexMeta>,
) -> bool {
    let stats = block.spatial_stats.as_ref();
    let is_proven_unindexable = |id: &ColumnId| {
        block.row_count == 0
            || stats
                .and_then(|s| s.get(id))
                .is_some_and(SpatialStatistics::is_unindexable)
    };
    if !index.column_ids.is_empty() && index.column_ids.iter().all(is_proven_unindexable) {
        return false;
    }
    let Some(meta) = spatial else {
        return true;
    };
    meta.metadata.get(&index.name) != Some(&index.version)
        || !index.column_ids.iter().all(|id| {
            is_proven_unindexable(id)
                || (meta.columns.iter().any(|(name, _)| name == &id.to_string())
                    && stats.is_some_and(|stats| stats.contains_key(id)))
        })
}

/// The file with the bloom and ngram filters of `block`.
pub(crate) fn bloom_index_path(block: &BlockMeta) -> String {
    match &block.bloom_filter_index_location {
        Some((path, _)) => path.clone(),
        None => TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(
            &block.location.0,
        ),
    }
}

pub(crate) async fn load_existing_bloom_meta(
    operator: &Operator,
    block: &BlockMeta,
    policy: CachePolicy,
) -> Result<Option<Arc<BloomIndexMeta>>> {
    let path = bloom_index_path(block);
    let stat = match operator.stat(&path).await {
        Ok(stat) => stat,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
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
    let Some(location) = &block.spatial_index_location else {
        return Ok(None);
    };
    match operator.stat(&location.0).await {
        Ok(_) => Ok(Some(
            load_spatial_index_meta(operator.clone(), &location.0, policy).await?,
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Verifies inverted/vector index objects exist with expected sizes, promoting hot v2
/// directory prefixes from per-object `stat` to a bounded paginated `LIST`.
pub(crate) struct IndexPresence {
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
    pub(crate) fn new(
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

    pub(crate) fn threshold(&self) -> usize {
        self.threshold
    }

    #[cfg(test)]
    fn listed_count(&self) -> usize {
        self.listed.values().filter(|v| v.is_some()).count()
    }

    pub(crate) async fn find_missing(
        &mut self,
        checks: &[(usize, u16, String, u64)],
        concurrency: usize,
        eager: bool,
    ) -> Result<Vec<(usize, u16)>> {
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
