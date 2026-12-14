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

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_pipeline::core::Pipeline;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures_util::TryStreamExt;
use log::info;
use opendal::ErrorKind;
use opendal::Operator;

use super::refresh::add_refresh_commit_pipeline;
use crate::FuseTable;
use crate::constants::FUSE_TBL_VIRTUAL_BLOCK_PREFIX;
use crate::constants::FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::TableFiles;
use crate::io::TableMetaLocationGenerator;
use crate::io::read::read_segment_stats;
use crate::operations::BlockMetaIndex;
use crate::operations::MutationLogEntry;

#[derive(Clone, Debug, Default)]
pub struct VirtualColumnVacuumResult {
    pub removed_files: u64,
    pub need_commit: bool,
    pub need_cleanup: bool,
}

#[async_backtrace::framed]
pub async fn do_vacuum_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    pipeline: &mut Pipeline,
) -> Result<VirtualColumnVacuumResult> {
    let start = Instant::now();
    let Some(latest_snapshot) = fuse_table
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        info!(
            "Vacuum virtual column finished in {} ms (no snapshot)",
            start.elapsed().as_millis()
        );
        return Ok(VirtualColumnVacuumResult::default());
    };

    let mutation_entries =
        prepare_vacuum_virtual_column_mutations(&ctx, fuse_table, latest_snapshot.clone()).await?;

    let removed_files = mutation_entries.len() as u64;
    let need_commit = !mutation_entries.is_empty();
    if need_commit {
        add_refresh_commit_pipeline(
            ctx,
            fuse_table,
            pipeline,
            latest_snapshot,
            mutation_entries,
            true,
        )?;
    }

    info!(
        "Prepared virtual column vacuum in {} ms, removed {} files, need_commit={}",
        start.elapsed().as_millis(),
        removed_files,
        need_commit
    );

    Ok(VirtualColumnVacuumResult {
        removed_files,
        need_commit,
        need_cleanup: true,
    })
}

#[async_backtrace::framed]
pub async fn cleanup_vacuum_virtual_column_files(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
) -> Result<u64> {
    let operator = fuse_table.get_operator();
    let table_data_prefix = fuse_table
        .meta_location_generator()
        .prefix()
        .trim_start_matches('/');

    let v1_prefix = format!(
        "{}/{}/",
        table_data_prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1
    );
    operator.remove_all(&v1_prefix).await?;

    // List candidate `_vb_v2` objects BEFORE reloading the latest table snapshot
    // graph (`T_list <= T_snapshot`) so any sidecar whose snapshot committed
    // concurrently during listing is guaranteed to appear in the referenced set.
    let mut all_virtual_locations = Vec::new();
    let v2_prefix = format!("{}/{}/", table_data_prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX);
    collect_virtual_locations(&operator, &v2_prefix, &mut all_virtual_locations).await?;
    if all_virtual_locations.is_empty() {
        return Ok(0);
    }

    let latest_table = if fuse_table.is_temp() {
        None
    } else {
        fuse_table.refresh(ctx.as_ref()).await.ok()
    };
    let active_fuse = latest_table
        .as_deref()
        .and_then(|t| FuseTable::try_from_table(t).ok())
        .unwrap_or(fuse_table);

    let Some(snapshot_referenced_segments) = active_fuse
        .get_snapshot_referenced_segments(ctx.clone(), |status| ctx.set_status_info(&status))
        .await?
    else {
        return Ok(0);
    };

    let table_schema = active_fuse.schema();
    let segment_reader = SegmentInfoReader::new(active_fuse.get_operator(), table_schema);
    let file_owner = active_fuse.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let mut referenced_virtual_locations = HashSet::new();
    for (location, ver) in &snapshot_referenced_segments {
        let segment = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;

        for block_meta in segment.block_metas()?.into_iter() {
            if let Some(virtual_block_meta) = &block_meta.virtual_block_meta {
                let virtual_location = virtual_block_meta.virtual_location.0.as_str();
                if !virtual_location.is_empty() {
                    referenced_virtual_locations.insert(virtual_location.to_string());
                }
            }
        }
    }

    let files_to_remove: Vec<_> = all_virtual_locations
        .into_iter()
        .filter(|location| !referenced_virtual_locations.contains(location))
        .collect();

    if files_to_remove.is_empty() {
        return Ok(0);
    }

    let op = TableFiles::create(ctx, fuse_table.get_operator());
    op.remove_file_in_batch(&files_to_remove).await?;

    Ok(files_to_remove.len() as u64)
}

#[async_backtrace::framed]
async fn prepare_vacuum_virtual_column_mutations(
    ctx: &Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    latest_snapshot: Arc<TableSnapshot>,
) -> Result<Vec<MutationLogEntry>> {
    let table_schema = fuse_table.schema();
    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema.clone());
    let file_owner = fuse_table.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let mut mutation_entries = Vec::new();

    for (segment_idx, (location, ver)) in latest_snapshot.segments.iter().enumerate() {
        let segment_info = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;

        let additional_stats_loc = segment_info.summary.additional_stats_loc();
        let mut segment_stats = None;
        let blocks = segment_info.block_metas()?;
        let block_count = blocks.len();

        for (block_idx, block_meta) in blocks.into_iter().enumerate() {
            let Some(virtual_block_meta) = &block_meta.virtual_block_meta else {
                continue;
            };

            let virtual_location = &virtual_block_meta.virtual_location.0;
            if virtual_location.is_empty() {
                continue;
            }

            if TableMetaLocationGenerator::is_legacy_virtual_block_location(virtual_location) {
                let mut new_block_meta = Arc::unwrap_or_clone(block_meta.clone());
                new_block_meta.virtual_block_meta = None;

                if segment_stats.is_none() {
                    segment_stats = match additional_stats_loc.clone() {
                        Some(loc) => {
                            let mut stats = Arc::unwrap_or_clone(
                                read_segment_stats(
                                    fuse_table.get_operator_ref().clone(),
                                    loc,
                                    policy,
                                )
                                .await?,
                            );
                            stats.align_to_blocks(block_count)?;
                            Some(stats)
                        }
                        None => None,
                    };
                }

                let column_hlls = segment_stats
                    .as_ref()
                    .and_then(|v| v.block_hlls.get(block_idx))
                    .cloned();

                mutation_entries.push(MutationLogEntry::ReplacedBlock {
                    ttl_filtered: false,
                    index: BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    block_meta: Arc::new(ExtendedBlockMeta {
                        block_meta: new_block_meta,
                        draft_virtual_block_meta: None,
                        column_hlls: column_hlls.map(BlockHLLState::Serialized),
                        column_top_n: None,
                    }),
                });

                continue;
            }
        }
    }

    Ok(mutation_entries)
}

#[async_backtrace::framed]
async fn collect_virtual_locations(
    operator: &Operator,
    prefix: &str,
    files: &mut Vec<String>,
) -> Result<()> {
    let mut lister = match operator.lister_with(prefix).recursive(true).await {
        Ok(lister) => lister,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };

    while let Some(entry) = lister.try_next().await? {
        if entry.metadata().is_dir() {
            continue;
        }
        files.push(entry.path().to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use databend_common_exception::Result;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::collect_virtual_locations;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_collect_virtual_locations_empty_prefix() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let mut files = Vec::new();
        collect_virtual_locations(&operator, "missing/_vb_v2/", &mut files).await?;
        assert!(files.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_collect_virtual_locations_filters_referenced_and_legacy_paths() -> Result<()> {
        use std::collections::HashSet;

        use crate::io::TableMetaLocationGenerator;

        let operator = Operator::new(Memory::default())?.finish();
        let live = "1/42/_vb_v2/live_a.parquet";
        let orphan1 = "1/42/_vb_v2/orphan_b.parquet";
        let orphan2 = "1/42/_vb_v2/sub/orphan_c.parquet";
        let other_prefix = "1/99/_vb_v2/unrelated.parquet";
        for path in [live, orphan1, orphan2, other_prefix] {
            operator.write(path, vec![1u8, 2, 3]).await?;
        }

        let mut discovered = Vec::new();
        collect_virtual_locations(&operator, "1/42/_vb_v2/", &mut discovered).await?;
        discovered.sort();
        assert_eq!(discovered, vec![
            live.to_string(),
            orphan1.to_string(),
            orphan2.to_string(),
        ]);

        let referenced = HashSet::from([live.to_string()]);
        let to_remove: Vec<_> = discovered
            .into_iter()
            .filter(|loc| !referenced.contains(loc))
            .collect();
        assert_eq!(to_remove, vec![orphan1.to_string(), orphan2.to_string()]);

        assert!(
            TableMetaLocationGenerator::is_legacy_virtual_block_location("1/42/_vb/legacy.parquet")
        );
        assert!(!TableMetaLocationGenerator::is_legacy_virtual_block_location(live));
        Ok(())
    }
}
