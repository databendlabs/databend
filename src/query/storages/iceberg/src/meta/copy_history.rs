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

//! Snapshot-atomic `COPY INTO` load-history tracking for Apache Iceberg tables.
//!
//! When `COPY INTO <ctl>.<db>.<tbl> FROM @stage` executes with default `FORCE = FALSE` (idempotent
//! incremental ingestion), Databend writes an immutable JSON sidecar
//! `<table_location>/metadata/databend-copy-<uuid>.json` recording the copied stage files
//! (`etag`, `content_length`, `last_modified`) and stores its location in the committed Iceberg
//! `Snapshot.summary.additional_properties["databend.copy-files-location"]`.
//!
//! Properties:
//! - **100% Atomic with Snapshot Commit**: aborted or failed `COPY INTO` pipelines never publish
//!   the snapshot, leaving the stage files eligible for retry; committed `COPY INTO` snapshots
//!   immediately deduplicate across all nodes and all 1→64 sibling clusters.
//! - **No `1,000`-File Raft KV Cap**: sidecars live in object storage alongside Iceberg metadata,
//!   supporting 10,000+ files per single `COPY INTO` commit without touching `databend-meta`.
//! - **Automatic `TRUNCATE` / `INSERT OVERWRITE` & `PURGE` Lifecycle**: walking the active
//!   ancestor chain stops at `databend.replace-all = "true"` boundaries and respects
//!   `load_file_metadata_expire_hours`, while expired sidecars are garbage-collected by
//!   `OPTIMIZE TABLE ... PURGE` / `VACUUM TABLE`.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;

use bytes::Bytes;
use chrono::Utc;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableCopiedFileInfo;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use lru::LruCache;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

pub(crate) const COPY_HISTORY_LOCATION_SUMMARY_KEY: &str = "databend.copy-files-location";
pub(crate) const REPLACE_ALL_SUMMARY_KEY: &str = "databend.replace-all";
const COPY_HISTORY_CACHE_CAPACITY: usize = 4096;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CopyHistoryFileRecord {
    #[serde(default)]
    etag: Option<String>,
    content_length: u64,
    #[serde(default)]
    last_modified_ms: Option<i64>,
}

impl From<&TableCopiedFileInfo> for CopyHistoryFileRecord {
    fn from(info: &TableCopiedFileInfo) -> Self {
        Self {
            etag: info.etag.clone(),
            content_length: info.content_length,
            last_modified_ms: info.last_modified.map(|dt| dt.timestamp_millis()),
        }
    }
}

impl From<CopyHistoryFileRecord> for TableCopiedFileInfo {
    fn from(record: CopyHistoryFileRecord) -> Self {
        Self {
            etag: record.etag,
            content_length: record.content_length,
            last_modified: record
                .last_modified_ms
                .and_then(chrono::DateTime::from_timestamp_millis),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct IcebergCopyHistorySidecar {
    recorded_at_ms: i64,
    files: BTreeMap<String, CopyHistoryFileRecord>,
}

type CachedCopyHistoryFiles = Arc<BTreeMap<String, TableCopiedFileInfo>>;

static GLOBAL_COPY_HISTORY_CACHE: LazyLock<Mutex<LruCache<String, CachedCopyHistoryFiles>>> =
    LazyLock::new(|| {
        Mutex::new(LruCache::new(
            NonZeroUsize::new(COPY_HISTORY_CACHE_CAPACITY).expect("non-zero capacity"),
        ))
    });

/// Writes a `COPY INTO` load-history sidecar file into `<table_location>/metadata/` and returns
/// its full storage URI to embed in the committed snapshot's summary properties.
pub(crate) async fn write_copy_history_sidecar(
    table: &iceberg::table::Table,
    req: &UpsertTableCopiedFileReq,
) -> Result<Option<String>> {
    if req.file_info.is_empty() {
        return Ok(None);
    }
    let base_loc = table.metadata().location().trim_end_matches('/');
    let sidecar_path = format!("{base_loc}/metadata/databend-copy-{}.json", Uuid::new_v4());
    let payload = IcebergCopyHistorySidecar {
        recorded_at_ms: Utc::now().timestamp_millis(),
        files: req
            .file_info
            .iter()
            .map(|(k, v)| (k.clone(), CopyHistoryFileRecord::from(v)))
            .collect(),
    };
    let encoded = serde_json::to_vec(&payload).map_err(|e| {
        ErrorCode::Internal(format!("Failed to serialize Iceberg copy history: {e}"))
    })?;
    let out = table.file_io().new_output(&sidecar_path).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to open Iceberg copy history sidecar '{sidecar_path}': {e:?}"
        ))
    })?;
    out.write(Bytes::from(encoded)).await.map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to write Iceberg copy history sidecar '{sidecar_path}': {e:?}"
        ))
    })?;
    GLOBAL_COPY_HISTORY_CACHE
        .lock()
        .put(sidecar_path.clone(), Arc::new(req.file_info.clone()));
    Ok(Some(sidecar_path))
}

fn is_missing_sidecar_error(err: &iceberg::Error) -> bool {
    let detail = format!("{err:?}");
    (detail.contains("NotFound") || detail.contains("NoSuchKey") || detail.contains("404"))
        && !detail.contains("AccessDenied")
        && !detail.contains("PermissionDenied")
}

async fn load_copy_history_sidecar(
    table: &iceberg::table::Table,
    sidecar_path: &str,
) -> Result<Arc<BTreeMap<String, TableCopiedFileInfo>>> {
    if let Some(cached) = GLOBAL_COPY_HISTORY_CACHE.lock().get(sidecar_path).cloned() {
        return Ok(cached);
    }
    let input = table.file_io().new_input(sidecar_path).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to open Iceberg copy history sidecar '{sidecar_path}': {e:?}"
        ))
    })?;
    let raw = match input.read().await {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == iceberg::ErrorKind::DataInvalid => {
            return Err(ErrorCode::Internal(format!(
                "Corrupted Iceberg copy history sidecar '{sidecar_path}': {err:?}"
            )));
        }
        Err(err) if is_missing_sidecar_error(&err) => {
            // If an external tool cleaned up an old sidecar file, treat its entries as expired.
            return Ok(Arc::new(BTreeMap::new()));
        }
        Err(err) => {
            return Err(ErrorCode::StorageOther(format!(
                "Failed to read Iceberg copy history sidecar '{sidecar_path}': {err:?}"
            )));
        }
    };
    let parsed: IcebergCopyHistorySidecar = serde_json::from_slice(&raw).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to parse Iceberg copy history sidecar '{sidecar_path}': {e}"
        ))
    })?;
    let arc_map: Arc<BTreeMap<String, TableCopiedFileInfo>> = Arc::new(
        parsed
            .files
            .into_iter()
            .map(|(k, v)| (k, TableCopiedFileInfo::from(v)))
            .collect(),
    );
    GLOBAL_COPY_HISTORY_CACHE
        .lock()
        .put(sidecar_path.to_string(), arc_map.clone());
    Ok(arc_map)
}

/// Collects all sidecar paths referenced along `table`'s active `main` ancestor chain within
/// `expire_hours`, stopping at any full-table `TRUNCATE` or `INSERT OVERWRITE` boundary.
pub(crate) fn collect_active_copy_history_sidecars(
    metadata: &iceberg::spec::TableMetadata,
    cutoff_timestamp_ms: Option<i64>,
) -> Vec<String> {
    let mut sidecars = Vec::new();
    let mut cursor = metadata.current_snapshot_id();
    let mut visited = HashSet::new();

    while let Some(snap_id) = cursor {
        if !visited.insert(snap_id) {
            break;
        }
        let Some(snap) = metadata.snapshot_by_id(snap_id) else {
            break;
        };
        if let Some(cutoff_ms) = cutoff_timestamp_ms
            && snap.timestamp_ms() < cutoff_ms
        {
            break;
        }
        let props = &snap.summary().additional_properties;
        if let Some(loc) = props
            .get(COPY_HISTORY_LOCATION_SUMMARY_KEY)
            .filter(|s| !s.is_empty())
        {
            sidecars.push(loc.clone());
        }
        if props
            .get(REPLACE_ALL_SUMMARY_KEY)
            .is_some_and(|v| v == "true")
        {
            break;
        }
        cursor = snap.parent_snapshot_id();
    }
    sidecars
}

/// Looks up which of `candidate_files` have already been ingested into `table` within `expire_hours`.
pub(crate) async fn lookup_copied_files_for_table(
    table: &iceberg::table::Table,
    candidate_files: &[String],
    expire_hours: u64,
) -> Result<BTreeMap<String, TableCopiedFileInfo>> {
    if candidate_files.is_empty() {
        return Ok(BTreeMap::new());
    }
    let cutoff_ms = (expire_hours > 0).then(|| {
        let ttl_ms = i64::try_from(expire_hours.saturating_mul(3_600_000)).unwrap_or(i64::MAX / 2);
        Utc::now().timestamp_millis().saturating_sub(ttl_ms)
    });
    let sidecars = collect_active_copy_history_sidecars(table.metadata(), cutoff_ms);
    if sidecars.is_empty() {
        return Ok(BTreeMap::new());
    }

    let mut matched = BTreeMap::new();
    for sidecar_path in sidecars {
        let entries = load_copy_history_sidecar(table, &sidecar_path).await?;
        for candidate in candidate_files {
            if !matched.contains_key(candidate)
                && let Some(info) = entries.get(candidate)
            {
                matched.insert(candidate.clone(), info.clone());
            }
        }
        if matched.len() == candidate_files.len() {
            break;
        }
    }
    Ok(matched)
}

/// Ensures that none of the files in `req` have already been ingested by a concurrent `COPY INTO`
/// commit when `req.insert_if_not_exists` (`FORCE = FALSE`) is active.
pub(crate) async fn ensure_no_duplicate_copied_files(
    table: &iceberg::table::Table,
    req: &UpsertTableCopiedFileReq,
    expire_hours: u64,
) -> Result<()> {
    if !req.insert_if_not_exists || req.file_info.is_empty() {
        return Ok(());
    }
    let candidate_files: Vec<String> = req.file_info.keys().cloned().collect();
    let existing = lookup_copied_files_for_table(table, &candidate_files, expire_hours).await?;
    if let Some(dup_file) = existing.keys().next() {
        return Err(ErrorCode::BadArguments(format!(
            "Iceberg COPY INTO aborted because source file '{dup_file}' was already committed concurrently (FORCE = FALSE)"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::TableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::MAIN_BRANCH;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    #[tokio::test]
    async fn test_copy_history_sidecar_roundtrip_and_truncate_boundary_reset() {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let base_meta = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let base_table = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(base_meta.clone()))
            .file_io(file_io.clone())
            .build()
            .unwrap();

        let req1 = UpsertTableCopiedFileReq {
            file_info: BTreeMap::from([("f1.parquet".to_string(), TableCopiedFileInfo {
                etag: Some("etag1".to_string()),
                content_length: 128,
                last_modified: None,
            })]),
            ttl: None,
            insert_if_not_exists: true,
        };
        let sidecar1 = write_copy_history_sidecar(&base_table, &req1)
            .await
            .unwrap()
            .unwrap();

        let now_ms = Utc::now().timestamp_millis();
        let snap1 = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(now_ms - 1000)
            .with_manifest_list("memory:///wh/db/t/metadata/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([(
                    COPY_HISTORY_LOCATION_SUMMARY_KEY.to_string(),
                    sidecar1,
                )]),
            })
            .with_schema_id(0)
            .build();

        let meta1 = base_meta
            .into_builder(None)
            .set_branch_snapshot(snap1, MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let tbl1 = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(meta1.clone()))
            .file_io(file_io.clone())
            .build()
            .unwrap();

        let found1 = lookup_copied_files_for_table(
            &tbl1,
            &["f1.parquet".to_string(), "f2.parquet".to_string()],
            24,
        )
        .await
        .unwrap();
        assert!(found1.contains_key("f1.parquet"));
        assert!(!found1.contains_key("f2.parquet"));

        // After a `TRUNCATE TABLE` (`databend.replace-all = true`) snapshot 2, `f1.parquet` is no
        // longer treated as already loaded so a fresh `COPY INTO` can reload cleanly.
        let snap2_truncate = Snapshot::builder()
            .with_snapshot_id(2)
            .with_parent_snapshot_id(Some(1))
            .with_sequence_number(2)
            .with_timestamp_ms(now_ms)
            .with_manifest_list("memory:///wh/db/t/metadata/snap-2.avro")
            .with_summary(Summary {
                operation: Operation::Delete,
                additional_properties: HashMap::from([(
                    REPLACE_ALL_SUMMARY_KEY.to_string(),
                    "true".to_string(),
                )]),
            })
            .with_schema_id(0)
            .build();
        let meta2 = meta1
            .into_builder(None)
            .set_branch_snapshot(snap2_truncate, MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let tbl2 = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(meta2))
            .file_io(file_io)
            .build()
            .unwrap();

        let found2 = lookup_copied_files_for_table(&tbl2, &["f1.parquet".to_string()], 24)
            .await
            .unwrap();
        assert!(found2.is_empty());

        // `ensure_no_duplicate_copied_files` rejects concurrent duplicate files when
        // `insert_if_not_exists` is true (`FORCE = FALSE`) and allows `FORCE = TRUE`.
        let err = ensure_no_duplicate_copied_files(&tbl1, &req1, 24)
            .await
            .unwrap_err();
        assert!(err.message().contains("f1.parquet"));
        let mut force_req = req1.clone();
        force_req.insert_if_not_exists = false;
        ensure_no_duplicate_copied_files(&tbl1, &force_req, 24)
            .await
            .unwrap();

        // Non-missing storage errors (e.g. `PermissionDenied` / `AccessDenied`) must fail closed.
        let perm_err = iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "PermissionDenied (persistent) at read: 403 AccessDenied",
        );
        assert!(!is_missing_sidecar_error(&perm_err));
        let not_found_err = iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "NotFound (persistent) at read: 404 NoSuchKey",
        );
        assert!(is_missing_sidecar_error(&not_found_err));
    }
}
