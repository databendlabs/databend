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

use std::cmp::min;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use chrono::DateTime;
use chrono::Utc;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::OneBlockSource;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VACUUM2_OBJECT_KEY_PREFIX;
use databend_storages_common_table_meta::meta::try_extract_uuid_v7_timestamp_from_path;
use futures_util::TryStreamExt;
use log::info;
use log::warn;
use opendal::ErrorKind;
use opendal::Operator;

use crate::FuseTable;
use crate::RetentionPolicy;
use crate::constants::FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1;
use crate::io::FuseCaches;
use crate::io::SegmentsIO;
use crate::io::TableFiles;
use crate::io::TableMetaLocationGenerator;
use crate::operations::ASSUMPTION_MAX_TXN_DURATION;
use crate::operations::BlockMetaIndex;
use crate::operations::CommitSink;
use crate::operations::MutationGenerator;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::TableMutationAggregator;

const VIRTUAL_COLUMN_SEGMENT_READ_CHUNK_SIZE: usize = 1000;
const VIRTUAL_COLUMN_DELETE_CHUNK_SIZE: usize = 1000;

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

    let (mutation_entries, legacy_removed_files) =
        prepare_vacuum_virtual_column_mutations(&ctx, fuse_table, latest_snapshot.clone()).await?;

    let detached_blocks = mutation_entries.len();
    let need_commit = !mutation_entries.is_empty();
    if need_commit {
        add_vacuum_commit_pipeline(ctx, fuse_table, pipeline, latest_snapshot, mutation_entries)?;
    }

    info!(
        "Prepared virtual column vacuum in {} ms, detached {} blocks (legacy={}), need_commit={}",
        start.elapsed().as_millis(),
        detached_blocks,
        legacy_removed_files,
        need_commit
    );

    Ok(VirtualColumnVacuumResult {
        removed_files: legacy_removed_files,
        need_commit,
        need_cleanup: true,
    })
}

#[async_backtrace::framed]
async fn cleanup_unreferenced_virtual_column_v2_files(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    listed_v2_files: Vec<String>,
) -> Result<u64> {
    if listed_v2_files.is_empty() || fuse_table.is_column_oriented() {
        return Ok(0);
    }

    // Refresh AFTER listing (`T_list <= T_snapshot`) so any sidecar whose snapshot
    // committed concurrently during listing is visible in the referenced set.
    // Never fall back to the pre-listing table handle on refresh failure.
    let latest_table;
    let active_fuse = if fuse_table.is_temp() {
        fuse_table
    } else {
        match fuse_table.refresh(ctx.as_ref()).await {
            Ok(table) => {
                latest_table = table;
                FuseTable::try_from_table(latest_table.as_ref())?
            }
            Err(err)
                if err.code() == ErrorCode::UNKNOWN_TABLE_ID
                    || err.code() == ErrorCode::UNKNOWN_TABLE =>
            {
                return Ok(0);
            }
            Err(err) => return Err(err),
        }
    };

    if active_fuse.is_column_oriented() || active_fuse.get_table_info().meta.drop_on.is_some() {
        return Ok(0);
    }

    let Some(latest_snapshot) = active_fuse
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        return Ok(0);
    };

    let policy = active_fuse.get_data_retention_policy(ctx.as_ref())?;
    let candidates = filter_expired_virtual_column_v2_candidates(
        listed_v2_files,
        policy,
        latest_snapshot.timestamp,
        Utc::now(),
    );
    if candidates.is_empty() {
        return Ok(0);
    }

    let snapshot_referenced_segments = match active_fuse
        .get_snapshot_referenced_segments(ctx.clone(), |status| ctx.set_status_info(&status))
        .await
    {
        Ok(Some(segments)) => segments,
        Ok(None) => return Ok(0),
        Err(err) if err.code() == ErrorCode::STORAGE_NOT_FOUND => {
            info!("defer virtual column v2 vacuum: incomplete history: {err}");
            return Ok(0);
        }
        Err(err) => return Err(err),
    };

    let referenced_virtual_locations =
        collect_referenced_virtual_locations(&ctx, active_fuse, &snapshot_referenced_segments)
            .await?;

    let files_to_remove: Vec<_> = candidates
        .into_iter()
        .filter(|location| !referenced_virtual_locations.contains(location))
        .collect();

    delete_virtual_column_files(ctx, active_fuse.get_operator(), &files_to_remove).await
}

fn filter_expired_virtual_column_v2_candidates(
    listed_v2_files: Vec<String>,
    policy: RetentionPolicy,
    latest_snapshot_timestamp: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Vec<String> {
    let Some(latest_ts) = latest_snapshot_timestamp else {
        return Vec::new();
    };
    let cutoff = match policy {
        RetentionPolicy::ByTimePeriod(d) if d.is_zero() => latest_ts,
        RetentionPolicy::ByTimePeriod(d) => min(now - d, latest_ts),
        RetentionPolicy::ByNumOfSnapshotsToKeep(_) => latest_ts,
    };
    let uuid_cutoff = DateTime::from_timestamp_millis(cutoff.timestamp_millis()).unwrap_or(cutoff);

    listed_v2_files
        .into_iter()
        .filter(|path| {
            let is_vacuum2 = path
                .rsplit('/')
                .next()
                .is_some_and(|name| name.starts_with(VACUUM2_OBJECT_KEY_PREFIX));
            match try_extract_uuid_v7_timestamp_from_path(path) {
                Ok(Some(ts)) if is_vacuum2 => {
                    // `h`-prefixed sidecars encode `segment_block_timestamp`. Any uncommitted
                    // writer with `segment_block_timestamp < latest_ts` is rejected on commit
                    // or rebase by `TableSnapshot::try_new` (`SnapshotTimestampConflict`),
                    // while any writer that can still commit has `ts >= latest_ts`.
                    ts < uuid_cutoff
                }
                Ok(Some(ts)) => {
                    // Legacy non-`h` sidecars were stamped with wall-clock `Uuid::now_v7()`
                    // without a future commit lease, so preserve them for
                    // `ASSUMPTION_MAX_TXN_DURATION` just like legacy blocks and indexes.
                    ts < uuid_cutoff && ts + ASSUMPTION_MAX_TXN_DURATION < now
                }
                Ok(None) => false,
                Err(error) => {
                    warn!(
                        "skip virtual column sidecar with unparsable UUID during vacuum: path={}, error={}",
                        path, error
                    );
                    false
                }
            }
        })
        .collect()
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
        .trim_matches('/');

    let v1_prefix = if table_data_prefix.is_empty() {
        format!("{}/", FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1)
    } else {
        format!(
            "{}/{}/",
            table_data_prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1
        )
    };
    operator.remove_all(&v1_prefix).await?;

    // List candidate `_vb_v2` objects BEFORE reloading the latest table snapshot
    // graph (`T_list <= T_snapshot`) and apply the same writer-lease filter used by
    // lock-free vacuum so concurrent uncommitted INSERT statements (`acquire_commit_lock = false`)
    // never lose their freshly uploaded sidecars.
    let mut all_virtual_locations = Vec::new();
    let v2_prefix = fuse_table
        .meta_location_generator()
        .virtual_block_location_prefix();
    collect_virtual_locations(&operator, v2_prefix, &mut all_virtual_locations).await?;
    cleanup_unreferenced_virtual_column_v2_files(ctx, fuse_table, all_virtual_locations).await
}

#[async_backtrace::framed]
async fn collect_referenced_virtual_locations(
    ctx: &Arc<dyn TableContext>,
    active_fuse: &FuseTable,
    snapshot_referenced_segments: &HashSet<Location>,
) -> Result<HashSet<String>> {
    let segments_io = SegmentsIO::create(
        ctx.clone(),
        active_fuse.get_operator(),
        active_fuse.schema(),
    );
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_locations: Vec<Location> = snapshot_referenced_segments.iter().cloned().collect();
    let mut referenced_virtual_locations = HashSet::new();

    for chunk in segment_locations.chunks(VIRTUAL_COLUMN_SEGMENT_READ_CHUNK_SIZE) {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context("virtual column vacuum aborted while reading segments"));
        }
        let segments = segments_io
            .read_segments::<Arc<CompactSegmentInfo>>(chunk, policy)
            .await?;
        for segment in segments {
            for block_meta in segment?.block_metas()?.into_iter() {
                if let Some(virtual_block_meta) = &block_meta.virtual_block_meta {
                    let virtual_location = virtual_block_meta
                        .virtual_location
                        .0
                        .trim_start_matches('/');
                    if !virtual_location.is_empty() {
                        referenced_virtual_locations.insert(virtual_location.to_string());
                    }
                }
            }
        }
    }

    Ok(referenced_virtual_locations)
}

#[async_backtrace::framed]
async fn delete_virtual_column_files(
    ctx: Arc<dyn TableContext>,
    operator: Operator,
    files_to_remove: &[String],
) -> Result<u64> {
    if files_to_remove.is_empty() {
        return Ok(0);
    }

    let op = TableFiles::create(ctx.clone(), operator);
    let virtual_meta_cache = &FuseCaches::instance().index_metas.virtual_column;
    for chunk in files_to_remove.chunks(VIRTUAL_COLUMN_DELETE_CHUNK_SIZE) {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context("virtual column vacuum aborted while deleting files"));
        }
        for path in chunk {
            virtual_meta_cache.evict(path);
        }
        op.remove_file_in_batch(chunk).await?;
    }

    Ok(files_to_remove.len() as u64)
}

#[async_backtrace::framed]
async fn prepare_vacuum_virtual_column_mutations(
    ctx: &Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    latest_snapshot: Arc<TableSnapshot>,
) -> Result<(Vec<MutationLogEntry>, u64)> {
    let detach_disabled_v2 = !fuse_table.enable_virtual_column();
    let segments_io =
        SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), fuse_table.schema());
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());

    let mut mutation_entries = Vec::new();
    let mut legacy_removed_files = 0u64;

    for (chunk_idx, chunk) in latest_snapshot
        .segments
        .chunks(VIRTUAL_COLUMN_SEGMENT_READ_CHUNK_SIZE)
        .enumerate()
    {
        if let Err(err) = ctx.check_aborting() {
            return Err(
                err.with_context("virtual column vacuum aborted while preparing segment mutations")
            );
        }
        let base_segment_idx = chunk_idx * VIRTUAL_COLUMN_SEGMENT_READ_CHUNK_SIZE;
        let segments = segments_io
            .read_segments::<Arc<CompactSegmentInfo>>(chunk, policy)
            .await?;

        for (offset, segment) in segments.into_iter().enumerate() {
            let segment_idx = base_segment_idx + offset;
            let blocks = segment?.block_metas()?;
            let has_detachable_sidecar = blocks.iter().any(|bm| {
                bm.virtual_block_meta.as_ref().is_some_and(|vbm| {
                    !vbm.virtual_location.0.is_empty()
                        && (detach_disabled_v2
                            || TableMetaLocationGenerator::is_legacy_virtual_block_location(
                                &vbm.virtual_location.0,
                            ))
                })
            });
            if !has_detachable_sidecar {
                continue;
            }

            for (block_idx, block_meta) in blocks.into_iter().enumerate() {
                let is_legacy = block_meta.virtual_block_meta.as_ref().is_some_and(|vbm| {
                    !vbm.virtual_location.0.is_empty()
                        && TableMetaLocationGenerator::is_legacy_virtual_block_location(
                            &vbm.virtual_location.0,
                        )
                });
                let clear_disabled = detach_disabled_v2
                    && (block_meta.virtual_block_meta.is_some()
                        || block_meta.virtual_path_statistics.is_some());
                if !is_legacy && !clear_disabled {
                    continue;
                }
                if is_legacy {
                    legacy_removed_files += 1;
                }

                let mut new_block_meta = Arc::unwrap_or_clone(block_meta);
                new_block_meta.virtual_block_meta = None;
                if detach_disabled_v2 {
                    new_block_meta.virtual_path_statistics = None;
                }

                // `TableMutationAggregator::inherit_existing_on_refresh` preserves existing
                // per-block HLL and top-N statistics automatically when `None` is passed here.
                mutation_entries.push(MutationLogEntry::ReplacedBlock {
                    index: BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    block_meta: Arc::new(ExtendedBlockMeta {
                        block_meta: new_block_meta,
                        draft_virtual_block_meta: None,
                        column_hlls: None,
                        column_top_n: None,
                    }),
                });
            }
        }
    }

    Ok((mutation_entries, legacy_removed_files))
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

fn add_vacuum_commit_pipeline(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    pipeline: &mut Pipeline,
    latest_snapshot: Arc<TableSnapshot>,
    mutation_entries: Vec<MutationLogEntry>,
) -> Result<()> {
    let block = DataBlock::from(MutationLogs {
        entries: mutation_entries,
        ..Default::default()
    });
    pipeline.add_source(move |out| OneBlockSource::create(out, block.clone()), 1)?;

    let table_meta_timestamps =
        ctx.get_table_meta_timestamps(fuse_table, Some(latest_snapshot.clone()))?;
    pipeline.add_async_accumulating_transformer(|| {
        TableMutationAggregator::create(
            fuse_table,
            ctx.clone(),
            latest_snapshot.segments.clone(),
            Default::default(),
            vec![],
            Statistics::default(),
            MutationKind::Refresh,
            table_meta_timestamps,
        )
    });

    let prev_snapshot_id = Some(latest_snapshot.snapshot_id);
    let snapshot_gen = MutationGenerator::new(Some(latest_snapshot), MutationKind::Refresh);
    pipeline.add_sink(|input| {
        CommitSink::try_create(
            fuse_table,
            ctx.clone(),
            None,
            Default::default(),
            snapshot_gen.clone(),
            input,
            None,
            prev_snapshot_id,
            table_meta_timestamps,
            false,
            None,
        )
    })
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

    #[test]
    fn test_filter_expired_virtual_column_v2_candidates_preserves_fresh_and_malformed() {
        use chrono::Duration;
        use chrono::TimeZone;
        use chrono::Utc;
        use databend_storages_common_table_meta::meta::VACUUM2_OBJECT_KEY_PREFIX;
        use databend_storages_common_table_meta::meta::uuid_from_date_time;

        use super::filter_expired_virtual_column_v2_candidates;
        use crate::RetentionPolicy;

        let now = Utc.with_ymd_and_hms(2025, 2, 10, 12, 0, 0).unwrap();
        let latest_snapshot_ts = now - Duration::seconds(10);
        let mk_h_path = |ts| {
            format!(
                "1/42/_vb_v2/{}{}.parquet",
                VACUUM2_OBJECT_KEY_PREFIX,
                uuid_from_date_time(ts).as_simple()
            )
        };
        let mk_legacy_path = |ts| {
            format!(
                "1/42/_vb_v2/{}.parquet",
                uuid_from_date_time(ts).as_simple()
            )
        };

        let very_old_h = mk_h_path(now - Duration::days(2));
        let before_snapshot_h = mk_h_path(latest_snapshot_ts - Duration::seconds(1));
        let at_snapshot_h = mk_h_path(latest_snapshot_ts);
        let inflight_leased_h = mk_h_path(latest_snapshot_ts + Duration::hours(1));
        let legacy_expired = mk_legacy_path(now - Duration::days(4));
        let legacy_recent = mk_legacy_path(latest_snapshot_ts - Duration::seconds(5));
        let non_v7_uuid = "1/42/_vb_v2/0123456789abcdef41238123456789ab.parquet".to_string();
        let malformed = "1/42/_vb_v2/not-a-uuid.parquet".to_string();
        let all = vec![
            very_old_h.clone(),
            before_snapshot_h.clone(),
            at_snapshot_h.clone(),
            inflight_leased_h.clone(),
            legacy_expired.clone(),
            legacy_recent.clone(),
            non_v7_uuid,
            malformed,
        ];

        // Zero retention: reclaims `h`-prefixed sidecars strictly before `latest_snapshot_ts`
        // (and legacy non-`h` sidecars older than `ASSUMPTION_MAX_TXN_DURATION`), while
        // preserving uncommitted writers carrying a future `segment_block_timestamp` lease,
        // recent legacy writers, non-v7 UUIDs, and malformed filenames.
        let zero_retention = filter_expired_virtual_column_v2_candidates(
            all.clone(),
            RetentionPolicy::ByTimePeriod(Duration::zero()),
            Some(latest_snapshot_ts),
            now,
        );
        assert_eq!(zero_retention, vec![
            very_old_h.clone(),
            before_snapshot_h.clone(),
            legacy_expired.clone(),
        ]);

        // Positive retention: only sidecars older than min(now - retention, latest_snapshot).
        let one_day_retention = filter_expired_virtual_column_v2_candidates(
            all.clone(),
            RetentionPolicy::ByTimePeriod(Duration::days(1)),
            Some(latest_snapshot_ts),
            now,
        );
        assert_eq!(one_day_retention, vec![
            very_old_h.clone(),
            legacy_expired.clone(),
        ]);

        // Snapshot-count retention: strictly before `latest_snapshot_ts` for `h`-prefixed
        // sidecars, preserving uncommitted writers with future leases and recent legacy writers.
        let snapshot_count_retention = filter_expired_virtual_column_v2_candidates(
            all.clone(),
            RetentionPolicy::ByNumOfSnapshotsToKeep(1),
            Some(latest_snapshot_ts),
            now,
        );
        assert_eq!(snapshot_count_retention, vec![
            very_old_h,
            before_snapshot_h,
            legacy_expired,
        ]);

        // Missing snapshot timestamp defers lock-free `_vb_v2` cleanup completely.
        let missing_ts = filter_expired_virtual_column_v2_candidates(
            all,
            RetentionPolicy::ByNumOfSnapshotsToKeep(1),
            None,
            now,
        );
        assert!(missing_ts.is_empty());
    }
}
