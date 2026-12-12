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

//! Select refresh work and a shared projection from one snapshot.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::try_join_all;
use futures::stream::iter;
use opendal::ErrorKind;
use opendal::Operator;

use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::TableMetaLocationGenerator;
use crate::io::read::bloom::block_filter_reader::load_index_meta;
use crate::io::read::load_spatial_index_meta;
use crate::io::read::read_segment_stats;
use crate::operations::BlockMetaIndex;
use crate::operations::table_index::RefreshScope;
use crate::operations::table_index::get_refresh_index;
use crate::operations::table_index::inverted_index::RefreshInvertedIndex;
use crate::operations::table_index::meta::ExistingIndexes;
use crate::operations::table_index::meta::IndexSpec;
use crate::operations::table_index::meta::RefreshBlock;
use crate::operations::table_index::meta::RefreshPlan;

const REFRESH_CHECK_CONCURRENCY: usize = 32;
/// How often a refresh reports its progress.
pub(super) const REFRESH_PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// What the check of the blocks of a refresh has done so far.
#[derive(Default)]
struct CheckProgress {
    segments: usize,
    /// Segments and blocks the selection excluded by their statistics.
    segments_excluded: usize,
    blocks_excluded: usize,
    blocks_checked: usize,
    blocks_to_refresh: usize,
    /// The scan stopped at the limit, before the segments left.
    limit_reached: bool,
}

impl CheckProgress {
    fn report(&self, ctx: &dyn TableContext, table: &FuseTable, total: usize, elapsed: Duration) {
        ctx.set_status_info(&format!(
            "refresh index of {}: checked segments {}/{total}, segments excluded by the \
             selection: {}, blocks excluded: {}, blocks checked: {}, blocks to refresh: {}{}, \
             elapsed: {elapsed:?}",
            table.get_table_info().desc,
            self.segments,
            self.segments_excluded,
            self.blocks_excluded,
            self.blocks_checked,
            self.blocks_to_refresh,
            match self.limit_reached {
                true => " (limit reached, scan stopped)",
                false => "",
            },
        ));
    }
}

pub async fn collect_refresh_plan(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    snapshot: &TableSnapshot,
    index_names: &[String],
    segment_locs: Option<Vec<Location>>,
    scope: &RefreshScope,
) -> Result<RefreshPlan> {
    let schema = table.schema();
    let operator = table.get_operator();
    // Statistics that exclude the selection skip a segment before its blocks are read, and a
    // block before its indexes are checked. Statistics that show nothing keep it.
    let limit = scope.limit;
    let selection = match &scope.selection {
        Some(selection) => {
            let filter = selection.filter.as_expr(&BUILTIN_FUNCTIONS);
            Some(RangePrunerCreator::try_create(
                ctx.get_function_context()?,
                &schema,
                Some(&filter),
            )?)
        }
        None => None,
    };
    let mut specs = Vec::with_capacity(index_names.len());
    for name in index_names.iter().collect::<BTreeSet<_>>() {
        let index = get_refresh_index(table, name)?;
        if index.index_type == TableIndexType::Bloom {
            // Built with every block, as a granule index; there is no file to rebuild.
            return Err(ErrorCode::RefreshIndexError(format!(
                "BLOOM index {name} is built with the blocks and cannot be refreshed"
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
        specs.push(IndexSpec {
            index: index.clone(),
            schema: Arc::new(schema.project(&fields)),
            fields,
            inverted: None,
        });
    }
    let check_bloom = specs
        .iter()
        .any(|spec| spec.index.index_type == TableIndexType::Ngram);
    let check_spatial = specs
        .iter()
        .any(|spec| spec.index.index_type == TableIndexType::Spatial);
    let targets = segment_locs.map(|locations| locations.into_iter().collect::<HashSet<_>>());
    let segment_reader = SegmentInfoReader::new(operator.clone(), schema.clone());
    let file_owner = table.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let cache = FuseCaches::instance().segments.with_policy(policy);
    let check_policy = ctx.cache_policy();
    let mut readers = BTreeMap::new();
    let mut blocks = VecDeque::new();
    let started = Instant::now();
    let mut reported = started;
    let mut progress = CheckProgress::default();
    let total_segments = match &targets {
        Some(targets) => targets.len(),
        None => snapshot.segments.len(),
    };
    ctx.set_status_info(&format!(
        "refresh index of {}: checking the blocks of {total_segments} segments for indexes \
         {:?}{}{}",
        table.get_table_info().desc,
        specs
            .iter()
            .map(|spec| spec.index.name.as_str())
            .collect::<Vec<_>>(),
        match selection {
            Some(_) => " under a selection",
            None => "",
        },
        match limit {
            Some(limit) => format!(", at most {limit} blocks"),
            None => String::new(),
        }
    ));
    // Locate targets only once. No other segment metadata or block data is read.
    for (segment_idx, location) in snapshot.segments.iter().enumerate() {
        if targets
            .as_ref()
            .is_some_and(|targets| !targets.contains(location))
        {
            continue;
        }
        if reported.elapsed() >= REFRESH_PROGRESS_INTERVAL {
            reported = Instant::now();
            progress.report(ctx.as_ref(), table, total_segments, started.elapsed());
        }
        progress.segments += 1;
        let segment = cache
            .get_for_table(&file_owner, &segment_reader, location)
            .await?;
        if selection.as_ref().is_some_and(|selection| {
            let input =
                RangeIndexInput::new(&segment.summary.col_stats, segment.summary.row_count, None);
            !selection.should_keep(&input, None)
        }) {
            progress.segments_excluded += 1;
            continue;
        }
        let metas = segment.block_metas()?;
        let stats = match segment.summary.additional_stats_loc() {
            Some(location) => {
                let mut stats = Arc::unwrap_or_clone(
                    read_segment_stats(operator.clone(), location, policy).await?,
                );
                stats.align_to_blocks(metas.len())?;
                Some(stats)
            }
            None => None,
        };
        // Block positions are those in the segment, whichever blocks the selection keeps.
        let segment_blocks = metas.len();
        let selected = metas
            .into_iter()
            .enumerate()
            .filter(|(_, meta)| {
                selection.as_ref().is_none_or(|selection| {
                    let input = RangeIndexInput::from_block_meta(meta, None, None);
                    selection.should_keep(&input, Some(&meta.col_metas))
                })
            })
            .collect::<Vec<_>>();
        progress.blocks_excluded += segment_blocks - selected.len();
        // The blocks are checked in order, some of them ahead; the checks stop with the
        // stream once the limit is met.
        let checks = iter(selected)
            .map(|(block_idx, meta)| {
                let specs = &specs;
                let operator = &operator;
                let stats = &stats;
                async move {
                    let existing = ExistingIndexes::read(
                        operator,
                        &meta,
                        check_bloom,
                        check_spatial,
                        check_policy,
                    )
                    .await?;
                    let missing = try_join_all(specs.iter().map(|spec| async {
                        Ok::<_, ErrorCode>(
                            needs_refresh(operator, &meta, &spec.index, &spec.schema, &existing)
                                .await?
                                .then(|| spec.index.name.clone()),
                        )
                    }))
                    .await?
                    .into_iter()
                    .flatten()
                    .collect::<HashSet<_>>();
                    Ok::<_, ErrorCode>((
                        block_idx,
                        meta,
                        missing,
                        existing,
                        stats
                            .as_ref()
                            .and_then(|stats| stats.block_hlls.get(block_idx))
                            .cloned(),
                        stats
                            .as_ref()
                            .and_then(|stats| stats.block_top_ns.get(block_idx))
                            .cloned(),
                    ))
                }
            })
            .buffered(REFRESH_CHECK_CONCURRENCY);
        let mut checks = pin!(checks);
        while let Some((block_idx, meta, missing, existing, hlls, top_n)) =
            checks.try_next().await?
        {
            progress.blocks_checked += 1;
            if missing.is_empty() {
                continue;
            }
            progress.blocks_to_refresh += 1;
            let projection = specs
                .iter()
                .filter(|spec| missing.contains(&spec.index.name))
                .flat_map(|spec| spec.fields.iter().copied())
                .collect::<BTreeSet<_>>();
            let projection = projection.into_iter().collect::<Vec<_>>();
            let reader = match readers.get(&projection) {
                Some(reader) => Arc::clone(reader),
                None => {
                    let reader = table.create_block_reader(
                        ctx.clone(),
                        Projection::Columns(projection.clone()),
                        CachePolicy::READ_ONLY,
                    )?;
                    readers.insert(projection.clone(), reader.clone());
                    reader
                }
            };
            blocks.push_back(Arc::new(RefreshBlock {
                index: BlockMetaIndex {
                    segment_idx,
                    block_idx,
                },
                meta,
                existing,
                hlls,
                top_n,
                missing,
                projection,
                reader,
            }));
            if limit.is_some_and(|limit| blocks.len() >= limit) {
                progress.limit_reached = true;
                break;
            }
        }
        if progress.limit_reached {
            break;
        }
    }
    progress.report(ctx.as_ref(), table, total_segments, started.elapsed());
    if blocks.is_empty() {
        return Ok(RefreshPlan {
            specs: Vec::new(),
            blocks,
        });
    }
    // Do not create branches for indexes which are already current on every target block.
    specs.retain(|spec| {
        blocks
            .iter()
            .any(|block| block.missing.contains(&spec.index.name))
    });
    for spec in &mut specs {
        if spec.index.index_type == TableIndexType::Inverted {
            spec.inverted = Some(RefreshInvertedIndex::try_create(&operator, &spec.index).await?);
        }
    }
    let specs = specs.into_iter().map(Arc::new).collect::<Vec<_>>();
    Ok(RefreshPlan { specs, blocks })
}

impl ExistingIndexes {
    async fn read(
        operator: &Operator,
        block: &BlockMeta,
        bloom: bool,
        spatial: bool,
        policy: CachePolicy,
    ) -> Result<Self> {
        let bloom = if bloom {
            bloom_meta(operator, block, policy).await?
        } else {
            None
        };
        let spatial = if spatial {
            match &block.spatial_index_location {
                Some(location) if operator.stat(&location.0).await.is_ok() => {
                    Some(load_spatial_index_meta(operator.clone(), &location.0, policy).await?)
                }
                _ => None,
            }
        } else {
            None
        };
        Ok(Self { bloom, spatial })
    }
}

/// Keep each index type's existing generated checks. Ngram refresh checks the
/// fixed block-derived file, independently of metadata publication.
async fn needs_refresh(
    operator: &Operator,
    block: &BlockMeta,
    index: &TableIndex,
    schema: &TableSchemaRef,
    existing: &ExistingIndexes,
) -> Result<bool> {
    match index.index_type {
        TableIndexType::Inverted => {
            let Some(meta) = block.inverted_index_meta(&index.name).filter(|meta| {
                !meta.location.0.is_empty()
                    && meta.index_version == index.version
                    && meta.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
            }) else {
                return Ok(true);
            };
            // The metadata does not prove the file: rebuild an index whose file is gone.
            Ok(!index_file_present(operator, meta).await?)
        }
        TableIndexType::Ngram => {
            let Some(meta) = &existing.bloom else {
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
        TableIndexType::Vector => {
            if let Some(meta) = block
                .vector_index_meta(&index.name)
                .filter(|meta| meta.index_version == index.version)
            {
                return Ok(!index_file_present(operator, meta).await?);
            }
            Ok(true)
        }
        TableIndexType::Spatial => {
            let stats = block.spatial_stats.as_ref();
            // Match the existing refresh contract: require persisted statistics
            // and a current file containing every indexed column. A false
            // validity flag (also the legacy default) does not prove completion.
            let Some(meta) = &existing.spatial else {
                return Ok(true);
            };
            Ok(meta.metadata.get(&index.name) != Some(&index.version)
                || !index.column_ids.iter().all(|id| {
                    meta.columns.iter().any(|(name, _)| name == &id.to_string())
                        && stats.is_some_and(|stats| stats.contains_key(id))
                }))
        }
        // Rejected by `collect_refresh_plan`.
        TableIndexType::Bloom => Ok(false),
    }
}

async fn bloom_meta(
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

/// Whether the file of an inverted or vector index exists with the recorded size.
async fn index_file_present(operator: &Operator, meta: &BlockIndexMeta) -> Result<bool> {
    match operator.stat(&meta.location.0).await {
        Ok(stat) => Ok(stat.content_length() == meta.size),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_exception::Result;
    use databend_storages_common_table_meta::meta::BlockIndexMeta;
    use opendal::Operator;
    use opendal::services::Memory;

    use crate::operations::table_index::plan::index_file_present;

    #[tokio::test]
    async fn test_index_file_present() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let mut meta = BlockIndexMeta {
            index_name: "vec".into(),
            index_version: "v1".into(),
            location: ("bundle".into(), 1),
            size: 3,
        };
        assert!(!index_file_present(&operator, &meta).await?);
        operator.write("bundle", vec![1, 2, 3]).await?;
        assert!(index_file_present(&operator, &meta).await?);
        meta.size = 4;
        assert!(!index_file_present(&operator, &meta).await?);
        Ok(())
    }
}
