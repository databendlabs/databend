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

//! Optimistic Concurrency Control (OCC) snapshot-chain rebase validator and retry loop for
//! Apache Iceberg `RowDelta` (`DELETE`, `UPDATE`, `MERGE INTO`) and `OPTIMIZE TABLE ... COMPACT`
//! (`Operation::Replace`) commits under concurrent streaming `COPY INTO` / `INSERT INTO` ingestion.
//!
//! When concurrent `FastAppend` commits (or file-disjoint mutations) advance `current_snapshot_id`
//! from `base_snapshot_id` (`S_0`) to `latest_snapshot_id` (`S_k`) while a mutation or compaction
//! is executing:
//! 1. Verifies `S_0` is on the active `main` ancestor chain of `S_k`.
//! 2. Fast-paths in `O(1)` (0 S3 manifest reads) when every intermediate snapshot in `(S_0 .. S_k]`
//!    is `Operation::Append`, because `Append` never removes existing data files or adds delete
//!    vectors.
//! 3. For non-`Append` intermediate snapshots, verifies every mutated/compacted target data file
//!    remains live in `S_k` and received zero newly added delete files (PositionDeletes, Puffin
//!    DVs, or EqualityDeletes) in `(S_0 .. S_k]`, failing closed immediately on any true row/file
//!    conflict.

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::spec::DataContentType;
use iceberg::spec::ManifestContentType;
use iceberg::spec::Operation;
use iceberg::spec::Snapshot;
use iceberg::spec::Struct;

use super::commit::verify_compatible_write_metadata;
use crate::catalog::commit_client::is_retryable_commit_conflict;
use crate::io::IcebergFileIO;
use crate::meta::lineage::resolve_manifest_entries_lineage;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;
use crate::read::delete_index::delete_entry_applies_to_data_file;
use crate::read::delete_index::is_unpartitioned_delete_spec;

pub(crate) const MAX_OCC_COMMIT_ATTEMPTS: usize = 8;
const INITIAL_OCC_BACKOFF_MS: u64 = 25;
const MAX_OCC_BACKOFF_MS: u64 = 500;
const MAX_REBASE_CHAIN_DEPTH: usize = 4096;
const MANIFEST_REBASE_CONCURRENCY: usize = 32;

/// Validates whether an in-flight `RowDelta` or `Compaction` planned against `base_snapshot_id`
/// and touching `target_data_paths` can be safely rebased onto `latest_table`'s current snapshot.
pub(crate) async fn validate_occ_snapshot_chain_rebase(
    latest_table: &iceberg::table::Table,
    base_snapshot_id: Option<i64>,
    target_data_paths: &HashSet<String>,
    is_compaction: bool,
) -> Result<()> {
    let metadata = latest_table.metadata();
    let latest_snap_id = metadata.current_snapshot_id();
    if latest_snap_id == base_snapshot_id {
        return Ok(());
    }

    let Some(mut cursor_id) = latest_snap_id else {
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' was truncated or reset concurrently (expected snapshot {base_snapshot_id:?}, found None)",
            latest_table.identifier()
        )));
    };

    let mut intermediate_snapshots: Vec<Arc<Snapshot>> = Vec::new();
    let mut intermediate_ids: HashSet<i64> = HashSet::new();

    loop {
        if intermediate_snapshots.len() >= MAX_REBASE_CHAIN_DEPTH {
            return Err(ErrorCode::Internal(format!(
                "Iceberg table '{}' advanced by more than {MAX_REBASE_CHAIN_DEPTH} concurrent snapshots during mutation",
                latest_table.identifier()
            )));
        }
        let Some(snap) = metadata.snapshot_by_id(cursor_id) else {
            return Err(ErrorCode::Internal(format!(
                "Iceberg table '{}' concurrent ancestor chain broken at snapshot {cursor_id} (base {base_snapshot_id:?} expired or branch reset)",
                latest_table.identifier()
            )));
        };
        if !intermediate_ids.insert(cursor_id) {
            return Err(ErrorCode::Internal(format!(
                "Cycle detected in Iceberg snapshot history on '{}'",
                latest_table.identifier()
            )));
        }
        let parent_id = snap.parent_snapshot_id();
        intermediate_snapshots.push(snap.clone());

        if parent_id == base_snapshot_id {
            break;
        }
        match parent_id {
            Some(pid) => cursor_id = pid,
            None => {
                return Err(ErrorCode::Internal(format!(
                    "Iceberg table '{}' branch diverged from base snapshot {base_snapshot_id:?} (current {latest_snap_id:?})",
                    latest_table.identifier()
                )));
            }
        }
    }

    // Check if any intermediate snapshot is a full-table replacement (`databend.replace-all` or
    // empty-parent overwrite), which invalidates prior row/table state.
    for snap in &intermediate_snapshots {
        if snap
            .summary()
            .additional_properties
            .get("databend.replace-all")
            .is_some_and(|v| v == "true")
        {
            return Err(ErrorCode::Internal(format!(
                "Iceberg table '{}' was overwritten or truncated concurrently at snapshot {}",
                latest_table.identifier(),
                snap.snapshot_id()
            )));
        }
    }

    // Fast O(1) zero-IO path: pure `Operation::Append` commits (`COPY INTO` / `INSERT INTO`) only
    // add brand-new data files and never delete existing data files or attach delete vectors.
    let all_appends = intermediate_snapshots
        .iter()
        .all(|s| s.summary().operation == Operation::Append);
    if all_appends {
        return Ok(());
    }

    if target_data_paths.is_empty() {
        // Pure-insert branch of `MERGE` (no target rows matched for delete/update): commutes with
        // concurrent `Append` and `Replace` (compaction does not change logical table contents).
        let all_append_or_replace = intermediate_snapshots.iter().all(|s| {
            matches!(
                s.summary().operation,
                Operation::Append | Operation::Replace
            )
        });
        if !is_compaction && all_append_or_replace {
            return Ok(());
        }
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' experienced concurrent non-append mutation between snapshots {base_snapshot_id:?} and {latest_snap_id:?}",
            latest_table.identifier()
        )));
    }

    // Non-Append intermediate snapshot(s) with non-empty `target_data_paths`:
    // 1. Verify every file in `target_data_paths` is still LIVE in `latest_snap`.
    // 2. Verify no delete entry added in `intermediate_ids` applies to any file in `target_data_paths`.
    let latest_snap = metadata
        .current_snapshot()
        .expect("latest_snap_id is Some above");
    let ice_file_io = Arc::new(IcebergFileIO::new(
        latest_table.file_io().clone(),
        metadata.location(),
    ));
    let manifest_list =
        load_manifest_list_with_io(latest_table, latest_snap, ice_file_io.as_ref()).await?;
    let manifest_entries = manifest_list.entries().to_vec();
    let concurrency = MANIFEST_REBASE_CONCURRENCY
        .min(manifest_entries.len())
        .max(1);
    let fallback_io = latest_table.file_io().clone();

    let mut stream = stream::iter(manifest_entries)
        .map(|mf| {
            let ice_file_io = ice_file_io.clone();
            let fallback_io = fallback_io.clone();
            async move {
                let decoded = load_manifest_cached(ice_file_io.as_ref(), &fallback_io, &mf).await?;
                Ok::<_, ErrorCode>((mf, decoded))
            }
        })
        .buffer_unordered(concurrency);

    let mut live_targets: HashMap<String, (i32, Struct, i64)> =
        HashMap::with_capacity(target_data_paths.len());
    struct AddedDeleteCheck {
        content: DataContentType,
        referenced_data_file: Option<String>,
        spec_id: i32,
        partition: Struct,
        is_unpartitioned_spec: bool,
        sequence_number: i64,
    }
    let mut newly_added_deletes: Vec<AddedDeleteCheck> = Vec::new();

    while let Some((mf, manifest)) = stream.try_next().await? {
        let lineage = resolve_manifest_entries_lineage(&mf, manifest.entries());
        for (entry, resolved) in manifest.entries().iter().zip(lineage) {
            let Some((_, data_seq)) = resolved else {
                continue;
            };
            let df = entry.data_file();
            if mf.content == ManifestContentType::Deletes
                || df.content_type() != DataContentType::Data
            {
                let added_snap = entry.snapshot_id().unwrap_or(mf.added_snapshot_id);
                if intermediate_ids.contains(&added_snap) {
                    let is_unpartitioned_spec = is_unpartitioned_delete_spec(
                        metadata,
                        mf.partition_spec_id,
                        df.partition(),
                    );
                    newly_added_deletes.push(AddedDeleteCheck {
                        content: df.content_type(),
                        referenced_data_file: df.referenced_data_file(),
                        spec_id: mf.partition_spec_id,
                        partition: df.partition().clone(),
                        is_unpartitioned_spec,
                        sequence_number: data_seq,
                    });
                }
            } else if target_data_paths.contains(df.file_path()) {
                live_targets.insert(
                    df.file_path().to_string(),
                    (mf.partition_spec_id, df.partition().clone(), data_seq),
                );
            }
        }
    }

    for target_path in target_data_paths {
        let Some((target_spec_id, target_part, target_seq)) = live_targets.get(target_path) else {
            return Err(ErrorCode::Internal(format!(
                "Iceberg concurrent write conflict on '{}': target data file '{target_path}' was concurrently compacted or removed",
                latest_table.identifier()
            )));
        };
        for del in &newly_added_deletes {
            if delete_entry_applies_to_data_file(
                del.content,
                del.referenced_data_file.as_deref(),
                del.spec_id,
                &del.partition,
                del.is_unpartitioned_spec,
                del.sequence_number,
                target_path,
                *target_spec_id,
                target_part,
                *target_seq,
            ) {
                return Err(ErrorCode::Internal(format!(
                    "Iceberg concurrent write conflict on '{}': target data file '{target_path}' received concurrent row deletes",
                    latest_table.identifier()
                )));
            }
        }
    }

    Ok(())
}

/// Executes an OCC-rebased commit loop (`RowDelta` or `Compaction`) with bounded exponential backoff.
pub(crate) async fn run_occ_rebased_commit<L, LFut, C, CFut>(
    bound_table: &iceberg::table::Table,
    base_snapshot_id: Option<i64>,
    target_data_paths: &HashSet<String>,
    is_compaction: bool,
    mut reload_latest: L,
    mut try_commit_on_latest: C,
) -> Result<iceberg::table::Table>
where
    L: FnMut() -> LFut,
    LFut: Future<Output = Result<iceberg::table::Table>>,
    C: FnMut(iceberg::table::Table) -> CFut,
    CFut: Future<Output = Result<iceberg::table::Table>>,
{
    let mut backoff_ms = INITIAL_OCC_BACKOFF_MS;
    for attempt in 0..MAX_OCC_COMMIT_ATTEMPTS {
        let latest_table = reload_latest().await?;
        verify_compatible_write_metadata(bound_table, &latest_table)?;
        validate_occ_snapshot_chain_rebase(
            &latest_table,
            base_snapshot_id,
            target_data_paths,
            is_compaction,
        )
        .await?;

        match try_commit_on_latest(latest_table).await {
            Ok(committed) => return Ok(committed),
            Err(err)
                if attempt + 1 < MAX_OCC_COMMIT_ATTEMPTS && is_retryable_commit_conflict(&err) =>
            {
                let jitter_ms = ((attempt as u64).wrapping_mul(13)) % 17;
                tokio::time::sleep(Duration::from_millis(backoff_ms + jitter_ms)).await;
                backoff_ms = (backoff_ms.saturating_mul(2)).min(MAX_OCC_BACKOFF_MS);
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("bounded OCC retry loop always returns on final attempt")
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use iceberg::TableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::MAIN_BRANCH;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    fn table_with_chain(snaps: &[(i64, Option<i64>, Operation, bool)]) -> iceberg::table::Table {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let mut builder = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .assign_uuid(uuid::Uuid::nil());
        for (idx, &(id, parent, ref op, replace_all)) in snaps.iter().enumerate() {
            let mut props = HashMap::new();
            if replace_all {
                props.insert("databend.replace-all".to_string(), "true".to_string());
            }
            let snap = Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(id)
                .with_timestamp_ms(1_700_000_000_000 + id)
                .with_manifest_list(format!("memory:///wh/db/t/metadata/snap-{id}.avro"))
                .with_summary(Summary {
                    operation: op.clone(),
                    additional_properties: props,
                })
                .with_schema_id(0)
                .with_row_range((idx as u64) * 10, 10)
                .build();
            builder = builder.set_branch_snapshot(snap, MAIN_BRANCH).unwrap();
        }
        let metadata = builder.build().unwrap().metadata;
        iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_occ_rebase_allows_concurrent_appends_and_rejects_truncate_or_diverged_branch() {
        let targets = HashSet::from(["memory:///wh/db/t/data/f0.parquet".to_string()]);

        // Base S0=100, followed by 3 concurrent `COPY INTO` / `INSERT` FastAppend commits (101, 102, 103).
        let appended = table_with_chain(&[
            (100, None, Operation::Append, false),
            (101, Some(100), Operation::Append, false),
            (102, Some(101), Operation::Append, false),
            (103, Some(102), Operation::Append, false),
        ]);
        validate_occ_snapshot_chain_rebase(&appended, Some(100), &targets, false)
            .await
            .expect("concurrent FastAppends must rebase in O(1)");
        validate_occ_snapshot_chain_rebase(&appended, Some(100), &targets, true)
            .await
            .expect("compaction must also rebase across concurrent FastAppends");

        // Concurrent `TRUNCATE` / `INSERT OVERWRITE` (`databend.replace-all = true`) must fail closed.
        let truncated = table_with_chain(&[
            (100, None, Operation::Append, false),
            (101, Some(100), Operation::Delete, true),
        ]);
        let err = validate_occ_snapshot_chain_rebase(&truncated, Some(100), &targets, false)
            .await
            .unwrap_err();
        assert!(
            err.message()
                .contains("overwritten or truncated concurrently")
        );

        // Diverged branch where base snapshot 999 is not an ancestor must fail closed.
        let err_div = validate_occ_snapshot_chain_rebase(&appended, Some(999), &targets, false)
            .await
            .unwrap_err();
        assert!(err_div.message().contains("diverged from base snapshot"));

        // Retry loop recovers cleanly after transient 409 conflicts across concurrent appends.
        let base_tbl = table_with_chain(&[(100, None, Operation::Append, false)]);
        let attempts = AtomicUsize::new(0);
        let committed = run_occ_rebased_commit(
            &base_tbl,
            Some(100),
            &targets,
            false,
            || {
                let t = appended.clone();
                async move { Ok(t) }
            },
            |latest| {
                let n = attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        Err(ErrorCode::Internal(
                            "Iceberg commit conflict on 'db.t': 409 Conflict".to_string(),
                        ))
                    } else {
                        Ok(latest)
                    }
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(committed.metadata().current_snapshot_id(), Some(103));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
}
