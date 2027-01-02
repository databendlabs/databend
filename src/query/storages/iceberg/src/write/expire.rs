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

//! Apache Iceberg snapshot expiration and unreferenced data/delete/manifest file cleanup
//! (`OPTIMIZE TABLE <ctl>.<db>.<tbl> PURGE` and `VACUUM TABLE <ctl>.<db>.<tbl>`).
//!
//! Respects standard Iceberg retention properties:
//! - `history.expire.max-snapshot-age-ms` (default `432_000_000` = 5 days; `0` allowed)
//! - `history.expire.min-snapshots-to-keep` (default `1`, minimum `1`)
//! - Named branch and tag references (`refs`), including per-reference `max-ref-age-ms`,
//!   `min-snapshots-to-keep`, and `max-snapshot-age-ms`.
//!
//! Atomically commits `TableUpdate::RemoveSnapshotRef` + `TableUpdate::RemoveSnapshots` guarded by
//! `UuidMatch` + `RefSnapshotIdMatch("main")` FIRST, and only deletes unreferenced files from
//! expired snapshots AFTER the catalog commit succeeds.

use std::collections::HashSet;
use std::sync::Arc;

use chrono::Utc;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::spec::MAIN_BRANCH;
use iceberg::spec::TableMetadata;
use serde_json::Value;

use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::catalog::commit_client::IcebergCommitBackend;
use crate::catalog::commit_client::is_retryable_commit_conflict;
use crate::io::IcebergFileIO;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::cache::invalidate_table_statistics;
use crate::meta::copy_history::COPY_HISTORY_LOCATION_SUMMARY_KEY;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;

pub(crate) const PROP_MAX_SNAPSHOT_AGE_MS: &str = "history.expire.max-snapshot-age-ms";
pub(crate) const PROP_MIN_SNAPSHOTS_TO_KEEP: &str = "history.expire.min-snapshots-to-keep";
const DEFAULT_MAX_SNAPSHOT_AGE_MS: i64 = 5 * 24 * 60 * 60 * 1000;
const DEFAULT_MIN_SNAPSHOTS_TO_KEEP: usize = 1;
const EXPIRE_IO_CONCURRENCY: usize = 32;
const MAX_EXPIRE_OCC_ATTEMPTS: usize = 4;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SnapshotExpirationPlan {
    pub retained_snapshot_ids: HashSet<i64>,
    pub expired_snapshot_ids: Vec<i64>,
    pub expired_ref_names: Vec<String>,
}

/// Computes which snapshots and non-`main` refs expire at `now_ms` according to table properties
/// and active branch/tag retention policies.
pub(crate) fn plan_snapshot_expiration(
    metadata: &TableMetadata,
    now_ms: i64,
) -> Result<SnapshotExpirationPlan> {
    let default_max_age_ms = match metadata.properties().get(PROP_MAX_SNAPSHOT_AGE_MS) {
        Some(raw) => {
            let parsed = raw.trim().parse::<i64>().map_err(|e| {
                ErrorCode::TableOptionInvalid(format!(
                    "Invalid Iceberg `{PROP_MAX_SNAPSHOT_AGE_MS}`='{raw}': {e}"
                ))
            })?;
            if parsed < 0 {
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "Iceberg `{PROP_MAX_SNAPSHOT_AGE_MS}` must be >= 0, got {parsed}"
                )));
            }
            parsed
        }
        None => DEFAULT_MAX_SNAPSHOT_AGE_MS,
    };

    let default_min_keep = match metadata.properties().get(PROP_MIN_SNAPSHOTS_TO_KEEP) {
        Some(raw) => {
            let parsed = raw.trim().parse::<usize>().map_err(|e| {
                ErrorCode::TableOptionInvalid(format!(
                    "Invalid Iceberg `{PROP_MIN_SNAPSHOTS_TO_KEEP}`='{raw}': {e}"
                ))
            })?;
            if parsed == 0 {
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "Iceberg `{PROP_MIN_SNAPSHOTS_TO_KEEP}` must be >= 1"
                )));
            }
            parsed
        }
        None => DEFAULT_MIN_SNAPSHOTS_TO_KEEP,
    };

    let mut retained = HashSet::new();
    let mut expired_ref_names = Vec::new();
    if let Some(cur_id) = metadata.current_snapshot_id() {
        retained.insert(cur_id);
    }

    let meta_json = serde_json::to_value(metadata)?;
    let mut saw_main_branch = false;
    if let Some(refs_obj) = meta_json.get("refs").and_then(Value::as_object) {
        for (ref_name, ref_val) in refs_obj {
            let Some(head_id) = ref_val.get("snapshot-id").and_then(Value::as_i64) else {
                continue;
            };
            if ref_name == MAIN_BRANCH {
                saw_main_branch = true;
            } else if let Some(max_ref_age_ms) =
                ref_val.get("max-ref-age-ms").and_then(Value::as_i64)
                && let Some(head_snap) = metadata.snapshot_by_id(head_id)
                && now_ms.saturating_sub(head_snap.timestamp_ms()) >= max_ref_age_ms.max(0)
            {
                expired_ref_names.push(ref_name.clone());
                continue;
            }

            retained.insert(head_id);
            let ref_type = ref_val
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("branch");
            if ref_type.eq_ignore_ascii_case("branch") {
                let branch_min_keep = ref_val
                    .get("min-snapshots-to-keep")
                    .and_then(Value::as_u64)
                    .map(|v| (v as usize).max(1))
                    .unwrap_or(default_min_keep);
                let branch_max_age_ms = ref_val
                    .get("max-snapshot-age-ms")
                    .and_then(Value::as_i64)
                    .map(|v| v.max(0))
                    .unwrap_or(default_max_age_ms);
                retain_branch_ancestors(
                    metadata,
                    head_id,
                    branch_min_keep,
                    branch_max_age_ms,
                    now_ms,
                    &mut retained,
                );
            }
        }
    }

    if !saw_main_branch && let Some(cur_id) = metadata.current_snapshot_id() {
        retain_branch_ancestors(
            metadata,
            cur_id,
            default_min_keep,
            default_max_age_ms,
            now_ms,
            &mut retained,
        );
    }

    // Any snapshot younger than `default_max_age_ms` is preserved even if detached from branch history.
    for snap in metadata.snapshots() {
        if now_ms.saturating_sub(snap.timestamp_ms()) < default_max_age_ms {
            retained.insert(snap.snapshot_id());
        }
    }

    let mut expired_snapshot_ids: Vec<i64> = metadata
        .snapshots()
        .filter_map(|s| {
            let id = s.snapshot_id();
            (!retained.contains(&id)).then_some(id)
        })
        .collect();
    expired_snapshot_ids.sort_unstable();
    expired_ref_names.sort_unstable();

    Ok(SnapshotExpirationPlan {
        retained_snapshot_ids: retained,
        expired_snapshot_ids,
        expired_ref_names,
    })
}

fn retain_branch_ancestors(
    metadata: &TableMetadata,
    head_id: i64,
    min_keep: usize,
    max_age_ms: i64,
    now_ms: i64,
    retained: &mut HashSet<i64>,
) {
    let mut visited = HashSet::new();
    let mut cur_opt = Some(head_id);
    let mut depth = 0usize;
    while let Some(snap_id) = cur_opt {
        if !visited.insert(snap_id) {
            break;
        }
        let Some(snap) = metadata.snapshot_by_id(snap_id) else {
            break;
        };
        let within_min_keep = depth < min_keep;
        let within_age = now_ms.saturating_sub(snap.timestamp_ms()) < max_age_ms;
        if within_min_keep || within_age {
            retained.insert(snap_id);
        }
        depth += 1;
        cur_opt = snap.parent_snapshot_id();
    }
}

async fn collect_referenced_files_for_snapshots(
    table: &iceberg::table::Table,
    snapshot_ids: &HashSet<i64>,
    live_only: bool,
    ignore_missing_manifests: bool,
) -> Result<HashSet<String>> {
    let metadata = table.metadata();
    let mut paths = HashSet::new();
    let mut manifest_files = Vec::new();
    let mut seen_manifest_paths = HashSet::new();

    let ice_file_io = Arc::new(IcebergFileIO::new(
        table.file_io().clone(),
        metadata.location(),
    ));

    for part_stat in metadata.partition_statistics_iter() {
        if snapshot_ids.contains(&part_stat.snapshot_id) {
            paths.insert(part_stat.statistics_path.clone());
        }
    }

    for &snap_id in snapshot_ids {
        let Some(snap) = metadata.snapshot_by_id(snap_id) else {
            continue;
        };
        paths.insert(snap.manifest_list().to_string());
        if let Some(copy_sidecar) = snap
            .summary()
            .additional_properties
            .get(COPY_HISTORY_LOCATION_SUMMARY_KEY)
            .filter(|s| !s.is_empty())
        {
            paths.insert(copy_sidecar.clone());
        }
        if let Some(stat_file) = metadata.statistics_for_snapshot(snap_id) {
            paths.insert(stat_file.statistics_path.clone());
        }

        match load_manifest_list_with_io(table, snap, ice_file_io.as_ref()).await {
            Ok(ml) => {
                for mf in ml.entries() {
                    paths.insert(mf.manifest_path.clone());
                    if seen_manifest_paths.insert(mf.manifest_path.clone()) {
                        manifest_files.push(mf.clone());
                    }
                }
            }
            Err(err) if ignore_missing_manifests => {
                log::warn!(
                    "Skipping unreadable expired Iceberg manifest list '{}': {}",
                    snap.manifest_list(),
                    err.message()
                );
            }
            Err(err) => return Err(err),
        }
    }

    if !manifest_files.is_empty() {
        let concurrency = EXPIRE_IO_CONCURRENCY.min(manifest_files.len()).max(1);
        let file_io = table.file_io().clone();
        let mut stream = stream::iter(manifest_files)
            .map(|mf| {
                let ice_file_io = ice_file_io.clone();
                let file_io = file_io.clone();
                async move {
                    match load_manifest_cached(ice_file_io.as_ref(), &file_io, &mf).await {
                        Ok(manifest) => {
                            let mut entry_paths = Vec::with_capacity(manifest.entries().len());
                            for entry in manifest.entries() {
                                if !live_only || entry.is_alive() {
                                    entry_paths.push(entry.file_path().to_string());
                                }
                            }
                            Ok::<_, ErrorCode>(entry_paths)
                        }
                        Err(err) if ignore_missing_manifests => {
                            log::warn!(
                                "Skipping unreadable expired Iceberg manifest '{}': {}",
                                mf.manifest_path,
                                err.message()
                            );
                            Ok(Vec::new())
                        }
                        Err(err) => Err(err),
                    }
                }
            })
            .buffer_unordered(concurrency);

        while let Some(entry_paths) = stream.try_next().await? {
            paths.extend(entry_paths);
        }
    }

    Ok(paths)
}

impl IcebergTable {
    /// Expires snapshots older than `history.expire.max-snapshot-age-ms` (keeping at least
    /// `history.expire.min-snapshots-to-keep` branch ancestors and all active branch/tag heads),
    /// atomically commits `RemoveSnapshots` to the catalog, and deletes unreferenced files from
    /// object storage.
    pub async fn expire_snapshots_and_purge(&self) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "OPTIMIZE TABLE PURGE / VACUUM TABLE is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }

        let catalog = self.catalog().clone();
        let catalog_info = self.get_table_info().catalog_info.clone();
        let bound_uuid = self.table.metadata().uuid();
        let db_name = self.table.identifier().namespace().to_url_string();
        let table_name = self.table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergTable::expire_snapshots_and_purge", async move {
            let committer = CatalogInfoCommitBackend(catalog_info.clone());

            for attempt in 0..MAX_EXPIRE_OCC_ATTEMPTS {
                let latest =
                    Self::load_iceberg_table(catalog.clone(), &db_name, &table_name).await?;
                let meta = latest.metadata();
                if meta.uuid() != bound_uuid {
                    return Err(ErrorCode::UnknownTable(format!(
                        "Iceberg table '{db_name}.{table_name}' was dropped and recreated concurrently"
                    )));
                }

                let now_ms = Utc::now().timestamp_millis();
                let plan = plan_snapshot_expiration(meta, now_ms)?;
                if plan.expired_snapshot_ids.is_empty() && plan.expired_ref_names.is_empty() {
                    return Ok(());
                }

                let live_paths = collect_referenced_files_for_snapshots(
                    &latest,
                    &plan.retained_snapshot_ids,
                    true,
                    false,
                )
                .await?;
                let expired_set: HashSet<i64> = plan.expired_snapshot_ids.iter().copied().collect();
                let expired_candidates = collect_referenced_files_for_snapshots(
                    &latest,
                    &expired_set,
                    false,
                    true,
                )
                .await?;

                let orphan_paths: Vec<String> = expired_candidates
                    .into_iter()
                    .filter(|p| !live_paths.contains(p))
                    .collect();

                let mut updates =
                    Vec::with_capacity(plan.expired_ref_names.len() + usize::from(!plan.expired_snapshot_ids.is_empty()));
                for ref_name in plan.expired_ref_names {
                    updates.push(TableUpdate::RemoveSnapshotRef { ref_name });
                }
                if !plan.expired_snapshot_ids.is_empty() {
                    updates.push(TableUpdate::RemoveSnapshots {
                        snapshot_ids: plan.expired_snapshot_ids,
                    });
                }

                let requirements = vec![
                    TableRequirement::UuidMatch { uuid: meta.uuid() },
                    TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.to_string(),
                        snapshot_id: meta.current_snapshot_id(),
                    },
                ];

                match committer
                    .commit_updates(&latest, requirements, updates)
                    .await
                {
                    Ok(committed) => {
                        if !orphan_paths.is_empty() {
                            let file_io = committed.file_io().clone();
                            let concurrency = EXPIRE_IO_CONCURRENCY.min(orphan_paths.len()).max(1);
                            stream::iter(orphan_paths)
                                .for_each_concurrent(concurrency, |path| {
                                    let file_io = file_io.clone();
                                    async move {
                                        if let Err(err) = file_io.delete(&path).await {
                                            let msg = err.to_string();
                                            if !msg.contains("NotFound")
                                                && !msg.contains("404")
                                                && !msg.contains("NoSuchKey")
                                            {
                                                log::warn!(
                                                    "Failed to delete expired Iceberg file '{path}': {err}"
                                                );
                                            }
                                        }
                                    }
                                })
                                .await;
                        }
                        invalidate_table_statistics(bound_uuid);
                        evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
                        return Ok(());
                    }
                    Err(err)
                        if attempt + 1 < MAX_EXPIRE_OCC_ATTEMPTS
                            && is_retryable_commit_conflict(&err) =>
                    {
                        continue;
                    }
                    Err(err) => return Err(err),
                }
            }

            Err(ErrorCode::Internal(format!(
                "Failed to expire Iceberg snapshots on '{db_name}.{table_name}' after {MAX_EXPIRE_OCC_ATTEMPTS} concurrent commit retries"
            )))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SnapshotReference;
    use iceberg::spec::SnapshotRetention;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    fn build_chain_metadata(props: HashMap<String, String>) -> TableMetadata {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();

        let mk_snap = |id: i64, parent: Option<i64>, ts_ms: i64| {
            Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(id)
                .with_timestamp_ms(ts_ms)
                .with_manifest_list(format!("memory:///wh/t/metadata/snap-{id}.avro"))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .with_schema_id(0)
                .build()
        };

        // Chain: 1 (t=1000) -> 2 (t=2000) -> 3 (t=3000) -> 4 (t=9000, current main)
        let mut builder = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/t".to_string(),
            FormatVersion::V2,
            props,
        )
        .unwrap();

        for (id, parent, ts) in [
            (1, None, 1_000),
            (2, Some(1), 2_000),
            (3, Some(2), 3_000),
            (4, Some(3), 9_000),
        ] {
            builder = builder
                .set_branch_snapshot(mk_snap(id, parent, ts), MAIN_BRANCH)
                .unwrap();
        }
        // Pin snapshot 2 with a tag `release_v1` (`max_ref_age_ms = 50_000`) and snapshot 1 with
        // an expired tag `stale_tag` (`max_ref_age_ms = 1_000`).
        builder = builder
            .set_ref(
                "release_v1",
                SnapshotReference::new(2, SnapshotRetention::Tag {
                    max_ref_age_ms: Some(50_000),
                }),
            )
            .unwrap()
            .set_ref(
                "stale_tag",
                SnapshotReference::new(1, SnapshotRetention::Tag {
                    max_ref_age_ms: Some(1_000),
                }),
            )
            .unwrap();

        builder.build().unwrap().metadata
    }

    #[test]
    fn test_plan_snapshot_expiration_respects_age_min_keep_and_tag_retention() {
        // At now=10_000 with max-age=0 and min-keep=2:
        // - main keeps top 2 ancestors: {4, 3}
        // - tag `release_v1` is still fresh (age 8_000 < 50_000) -> retains {2}
        // - tag `stale_tag` is expired (age 9_000 >= 1_000) -> `stale_tag` and snapshot {1} expire!
        let meta = build_chain_metadata(HashMap::from([
            (PROP_MAX_SNAPSHOT_AGE_MS.to_string(), "0".to_string()),
            (PROP_MIN_SNAPSHOTS_TO_KEEP.to_string(), "2".to_string()),
        ]));
        let plan = plan_snapshot_expiration(&meta, 10_000).unwrap();
        assert_eq!(plan.expired_ref_names, vec!["stale_tag".to_string()]);
        assert_eq!(plan.expired_snapshot_ids, vec![1]);
        assert!(plan.retained_snapshot_ids.contains(&2));
        assert!(plan.retained_snapshot_ids.contains(&3));
        assert!(plan.retained_snapshot_ids.contains(&4));

        // With default 5-day max-age at now=10_000, every snapshot is < 5 days old -> 0 snapshots expire,
        // though `stale_tag` itself still expires due to its explicit 1_000ms ref TTL.
        let default_meta = build_chain_metadata(HashMap::new());
        let default_plan = plan_snapshot_expiration(&default_meta, 10_000).unwrap();
        assert!(default_plan.expired_snapshot_ids.is_empty());
        assert_eq!(default_plan.expired_ref_names, vec![
            "stale_tag".to_string()
        ]);
    }
}
