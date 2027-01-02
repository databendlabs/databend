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

//! Atomic Apache Iceberg snapshot commits for full-table replacement (`TRUNCATE TABLE`,
//! `INSERT OVERWRITE`), v2/v3 Merge-on-Read `RowDelta` (`DELETE`, `UPDATE`, `MERGE INTO`), and
//! `OPTIMIZE TABLE ... COMPACT` (`Operation::Replace`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use chrono::Utc;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::spec::DataFile;
use iceberg::spec::DataFileBuilder;
use iceberg::spec::DataFileFormat;
use iceberg::spec::FormatVersion;
use iceberg::spec::MAIN_BRANCH;
use iceberg::spec::ManifestContentType;
use iceberg::spec::ManifestEntryRef;
use iceberg::spec::ManifestFile;
use iceberg::spec::ManifestListWriter;
use iceberg::spec::Operation;
use iceberg::spec::PartitionSpec;
use iceberg::spec::SchemaRef;
use iceberg::spec::Snapshot;
use iceberg::spec::SnapshotReference;
use iceberg::spec::SnapshotRetention;
use iceberg::spec::SnapshotSummaryCollector;
use iceberg::spec::Summary;
use iceberg::spec::TableMetadata;
use iceberg::spec::UNASSIGNED_SEQUENCE_NUMBER;
use uuid::Uuid;

use super::deletion_vector_writer::SupersededDvKey;
use crate::catalog::commit_client::COMMIT_CONFLICT_MARKER;
use crate::catalog::commit_client::IcebergCommitBackend;
use crate::io::IcebergFileIO;
use crate::meta::cache::invalidate_table_statistics;
use crate::meta::copy_history::REPLACE_ALL_SUMMARY_KEY;
use crate::meta::lineage::resolve_manifest_entries_lineage;
use crate::meta::manifest_io::CompatManifestWriter;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;

const META_ROOT_PATH: &str = "metadata";

const SUMMARY_TOTAL_TRIPLES: [(&str, &str, &str); 6] = [
    ("total-data-files", "added-data-files", "deleted-data-files"),
    (
        "total-delete-files",
        "added-delete-files",
        "removed-delete-files",
    ),
    ("total-records", "added-records", "deleted-records"),
    ("total-files-size", "added-files-size", "removed-files-size"),
    (
        "total-position-deletes",
        "added-position-deletes",
        "removed-position-deletes",
    ),
    (
        "total-equality-deletes",
        "added-equality-deletes",
        "removed-equality-deletes",
    ),
];

pub(crate) fn schema_for_partition_spec(
    metadata: &TableMetadata,
    spec: &PartitionSpec,
) -> SchemaRef {
    let current = metadata.current_schema();
    if spec.partition_type(current).is_ok() {
        return current.clone();
    }
    let schemas: Vec<_> = metadata.schemas_iter().collect();
    schemas
        .into_iter()
        .rev()
        .find(|s| spec.partition_type(s).is_ok())
        .cloned()
        .unwrap_or_else(|| current.clone())
}

pub(crate) fn allocate_next_snapshot_id(metadata: &TableMetadata) -> i64 {
    loop {
        let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
        let candidate = ((lhs ^ rhs) & (i64::MAX as u64)) as i64;
        if candidate > 0 && !metadata.snapshots().any(|s| s.snapshot_id() == candidate) {
            return candidate;
        }
    }
}

fn build_manifest_writer(
    table: &iceberg::table::Table,
    snapshot_id: i64,
    commit_uuid: Uuid,
    manifest_idx: u64,
    format_version: FormatVersion,
    schema: SchemaRef,
    spec: PartitionSpec,
    content: ManifestContentType,
) -> Result<CompatManifestWriter> {
    let path = format!(
        "{}/{}/{}-m{}.{}",
        table.metadata().location(),
        META_ROOT_PATH,
        commit_uuid,
        manifest_idx,
        DataFileFormat::Avro
    );
    CompatManifestWriter::try_new(
        table.file_io(),
        path,
        snapshot_id,
        format_version,
        schema,
        spec,
        content,
    )
}

fn clone_data_file_with_first_row_id(df: &DataFile, first_row_id: i64) -> Result<DataFile> {
    let mut builder = DataFileBuilder::default();
    builder
        .content(df.content_type())
        .file_path(df.file_path().to_string())
        .file_format(df.file_format())
        .partition(df.partition().clone())
        .record_count(df.record_count())
        .file_size_in_bytes(df.file_size_in_bytes())
        .column_sizes(df.column_sizes().clone())
        .value_counts(df.value_counts().clone())
        .null_value_counts(df.null_value_counts().clone())
        .nan_value_counts(df.nan_value_counts().clone())
        .lower_bounds(df.lower_bounds().clone())
        .upper_bounds(df.upper_bounds().clone())
        .key_metadata(df.key_metadata().map(|b| b.to_vec()))
        .split_offsets(df.split_offsets().map(|s| s.to_vec()))
        .equality_ids(df.equality_ids())
        .first_row_id(Some(first_row_id))
        .referenced_data_file(df.referenced_data_file())
        .content_offset(df.content_offset())
        .content_size_in_bytes(df.content_size_in_bytes());
    if let Some(order_id) = df.sort_order_id() {
        builder.sort_order_id(order_id);
    }
    builder.build().map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to pin v3 first_row_id on surviving existing file: {e:?}"
        ))
    })
}

struct RewrittenManifestPlan {
    deleted: Vec<(DataFile, i64, i64)>,
    existing: Vec<(DataFile, i64, i64, i64)>,
    removed_unassigned_v3_lineage: bool,
    pinned_first_row_id: Option<u64>,
}

fn plan_manifest_rewrite(
    mf: &ManifestFile,
    entries: &[ManifestEntryRef],
    format_version: FormatVersion,
    pinned_manifest_first_row_id: Option<u64>,
    should_remove: impl Fn(&ManifestEntryRef) -> bool,
) -> Result<Option<RewrittenManifestPlan>> {
    let touches_any = entries
        .iter()
        .any(|entry| entry.is_alive() && should_remove(entry));
    if !touches_any {
        return Ok(None);
    }

    let is_v3_data = mf.content == ManifestContentType::Data && format_version >= FormatVersion::V3;
    let lineage = is_v3_data.then(|| resolve_manifest_entries_lineage(mf, entries));
    let mut removed_unassigned_v3_lineage = false;
    let mut has_surviving_unassigned_v3_lineage = false;
    let mut deleted = Vec::new();
    let mut existing = Vec::new();

    for (idx, entry) in entries.iter().enumerate() {
        if !entry.is_alive() {
            continue;
        }
        let entry_snap_id = entry.snapshot_id().unwrap_or(mf.added_snapshot_id);
        let seq = entry.sequence_number().unwrap_or(mf.sequence_number);
        let file_seq = entry.file_sequence_number.unwrap_or(mf.sequence_number);
        let resolved_fid = entry.data_file().first_row_id().or_else(|| {
            lineage
                .as_ref()
                .and_then(|l| l.get(idx))
                .and_then(|r| *r)
                .and_then(|(fid, _)| fid)
        });

        if should_remove(entry) {
            if is_v3_data && resolved_fid.is_none() {
                removed_unassigned_v3_lineage = true;
            }
            deleted.push((entry.data_file().clone(), seq, file_seq));
        } else {
            let mut existing_df = entry.data_file().clone();
            if existing_df.first_row_id().is_none() {
                if let Some(fid) = resolved_fid {
                    existing_df = clone_data_file_with_first_row_id(&existing_df, fid)?;
                } else if is_v3_data {
                    has_surviving_unassigned_v3_lineage = true;
                }
            }
            existing.push((existing_df, entry_snap_id, seq, file_seq));
        }
    }

    let pinned_first_row_id = if has_surviving_unassigned_v3_lineage {
        None
    } else {
        mf.first_row_id.or(pinned_manifest_first_row_id)
    };

    Ok(Some(RewrittenManifestPlan {
        deleted,
        existing,
        removed_unassigned_v3_lineage,
        pinned_first_row_id,
    }))
}

fn compaction_added_manifest_first_row_id(
    v3_manifest_row_id: Option<u64>,
    any_removed_unassigned_v3_lineage: bool,
) -> Option<u64> {
    if any_removed_unassigned_v3_lineage {
        None
    } else {
        v3_manifest_row_id
    }
}

fn replace_all_requirements(metadata: &TableMetadata) -> Vec<TableRequirement> {
    vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: metadata.current_snapshot_id(),
        },
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_partition_spec_id(),
        },
    ]
}

/// Rewrites `mf` if any live entry satisfies `should_remove`, marking removed entries as
/// `ManifestStatus::Deleted` while preserving live siblings (pinning inherited `first_row_id` on
/// surviving v3 data entries when already assigned) and returning `(manifest, removed_unassigned_v3_lineage)`.
///
/// When `mf` is a legacy pre-v3 data manifest (`mf.first_row_id == None`) with surviving entries
/// that still lack an assigned `first_row_id`, `rewritten.first_row_id` is left `None` so
/// `ManifestListWriter::v3` allocates a fresh row-ID range for those surviving entries.
#[allow(clippy::too_many_arguments)]
async fn rewrite_manifest_if_touched(
    table: &iceberg::table::Table,
    metadata: &TableMetadata,
    ice_file_io: &IcebergFileIO,
    mf: ManifestFile,
    snapshot_id: i64,
    commit_uuid: Uuid,
    manifest_idx: &mut u64,
    format_version: FormatVersion,
    pinned_manifest_first_row_id: Option<u64>,
    summary_collector: &mut SnapshotSummaryCollector,
    should_remove: impl Fn(&ManifestEntryRef) -> bool,
) -> Result<(ManifestFile, bool)> {
    let decoded = load_manifest_cached(ice_file_io, table.file_io(), &mf).await?;
    let Some(plan) = plan_manifest_rewrite(
        &mf,
        decoded.entries(),
        format_version,
        pinned_manifest_first_row_id,
        should_remove,
    )?
    else {
        return Ok((mf, false));
    };

    let spec = metadata
        .partition_spec_by_id(mf.partition_spec_id)
        .cloned()
        .unwrap_or_else(|| metadata.default_partition_spec().clone());
    let schema_for_spec = schema_for_partition_spec(metadata, &spec);
    let mut writer = build_manifest_writer(
        table,
        snapshot_id,
        commit_uuid,
        *manifest_idx,
        format_version,
        schema_for_spec.clone(),
        spec.as_ref().clone(),
        mf.content,
    )?;
    *manifest_idx += 1;

    for (df, seq, file_seq) in plan.deleted {
        summary_collector.remove_file(&df, schema_for_spec.clone(), spec.clone());
        writer.add_delete_file(df, seq, Some(file_seq))?;
    }
    for (existing_df, entry_snap_id, seq, file_seq) in plan.existing {
        writer.add_existing_file(existing_df, entry_snap_id, seq, Some(file_seq))?;
    }

    let mut rewritten = writer.write_manifest_file().await?;
    if let Some(fid) = plan.pinned_first_row_id {
        rewritten.first_row_id = Some(fid);
    }
    Ok((rewritten, plan.removed_unassigned_v3_lineage))
}

#[allow(clippy::too_many_arguments)]
async fn write_added_manifest(
    table: &iceberg::table::Table,
    snapshot_id: i64,
    commit_uuid: Uuid,
    manifest_idx: &mut u64,
    format_version: FormatVersion,
    schema: SchemaRef,
    spec: Arc<PartitionSpec>,
    content: ManifestContentType,
    files: Vec<DataFile>,
    pinned_manifest_first_row_id: Option<u64>,
    summary_collector: &mut SnapshotSummaryCollector,
) -> Result<ManifestFile> {
    let mut writer = build_manifest_writer(
        table,
        snapshot_id,
        commit_uuid,
        *manifest_idx,
        format_version,
        schema.clone(),
        spec.as_ref().clone(),
        content,
    )?;
    *manifest_idx += 1;
    for df in files {
        summary_collector.add_file(&df, schema.clone(), spec.clone());
        writer.add_file(df, UNASSIGNED_SEQUENCE_NUMBER)?;
    }
    let mut mf = writer.write_manifest_file().await?;
    if let Some(fid) = pinned_manifest_first_row_id {
        mf.first_row_id = Some(fid);
    }
    Ok(mf)
}

fn build_manifest_list_writer(
    table: &iceberg::table::Table,
    manifest_list_path: String,
    format_version: FormatVersion,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    next_seq_num: i64,
    first_row_id: u64,
) -> Result<ManifestListWriter> {
    let output = table
        .file_io()
        .new_output(manifest_list_path)
        .map_err(|e| ErrorCode::Internal(format!("Failed to open manifest list output: {e:?}")))?;
    Ok(match format_version {
        FormatVersion::V1 => ManifestListWriter::v1(output, snapshot_id, parent_snapshot_id),
        FormatVersion::V2 => {
            ManifestListWriter::v2(output, snapshot_id, parent_snapshot_id, next_seq_num)
        }
        FormatVersion::V3 => ManifestListWriter::v3(
            output,
            snapshot_id,
            parent_snapshot_id,
            next_seq_num,
            Some(first_row_id),
        ),
    })
}

fn finalize_snapshot_summary(
    operation: Operation,
    collector: &SnapshotSummaryCollector,
    previous_summary: Option<&Summary>,
) -> Summary {
    let mut props = collector.build();
    for (total_key, added_key, removed_key) in SUMMARY_TOTAL_TRIPLES {
        let prev = match previous_summary {
            None => Some(0i64),
            Some(s) => s
                .additional_properties
                .get(total_key)
                .and_then(|v| v.parse::<i64>().ok()),
        };
        let Some(prev) = prev else {
            continue;
        };
        let added = props
            .get(added_key)
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
        let removed = props
            .get(removed_key)
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
        let next = prev.saturating_add(added).saturating_sub(removed).max(0);
        props.insert(total_key.to_string(), next.to_string());
    }
    Summary {
        operation,
        additional_properties: props,
    }
}

#[allow(clippy::too_many_arguments)]
async fn write_manifest_list_and_commit(
    table: &iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    format_version: FormatVersion,
    upgrade_to_v2: bool,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    summary: Summary,
    manifests: Vec<ManifestFile>,
    requirements: Vec<TableRequirement>,
) -> Result<iceberg::table::Table> {
    let metadata = table.metadata();
    let commit_uuid = Uuid::new_v4();
    let manifest_list_path = format!(
        "{}/{}/snap-{}-0-{}.{}",
        metadata.location(),
        META_ROOT_PATH,
        snapshot_id,
        commit_uuid,
        DataFileFormat::Avro
    );
    let next_seq_num = if upgrade_to_v2 {
        metadata.next_sequence_number().max(1)
    } else {
        metadata.next_sequence_number()
    };
    let first_row_id = metadata.next_row_id();

    let mut list_writer = build_manifest_list_writer(
        table,
        manifest_list_path.clone(),
        format_version,
        snapshot_id,
        parent_snapshot_id,
        next_seq_num,
        first_row_id,
    )?;
    list_writer
        .add_manifests(manifests.into_iter())
        .map_err(|e| ErrorCode::Internal(format!("Failed to write manifest list: {e:?}")))?;
    let writer_next_row_id = list_writer.next_row_id();
    list_writer
        .close()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to close manifest list: {e:?}")))?;

    let snapshot_builder = Snapshot::builder()
        .with_manifest_list(manifest_list_path)
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent_snapshot_id)
        .with_sequence_number(next_seq_num)
        .with_summary(summary)
        .with_schema_id(metadata.current_schema_id())
        .with_timestamp_ms(Utc::now().timestamp_millis());
    let new_snapshot = if let Some(next_row_id) = writer_next_row_id {
        snapshot_builder
            .with_row_range(first_row_id, next_row_id.saturating_sub(first_row_id))
            .build()
    } else {
        snapshot_builder.build()
    };

    let mut updates = Vec::with_capacity(3);
    if upgrade_to_v2 {
        updates.push(TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V2,
        });
    }
    updates.push(TableUpdate::AddSnapshot {
        snapshot: new_snapshot,
    });
    updates.push(TableUpdate::SetSnapshotRef {
        ref_name: MAIN_BRANCH.to_string(),
        reference: SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None)),
    });

    let table_uuid = metadata.uuid();
    let committed = committer
        .commit_updates(table, requirements, updates)
        .await?;
    invalidate_table_statistics(table_uuid);
    Ok(committed)
}

/// Atomically replaces all live files of `table` with `added_data_files` (`TRUNCATE TABLE` when
/// `added_data_files` is empty, or `INSERT OVERWRITE` when replacing table contents).
pub(crate) async fn commit_replace_all(
    table: iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    added_data_files: Vec<DataFile>,
    operation: Operation,
    extra_summary_props: HashMap<String, String>,
) -> Result<(u64, iceberg::table::Table)> {
    let metadata = table.metadata().clone();
    let current_snapshot = metadata.current_snapshot().cloned();
    let insert_rows: u64 = added_data_files.iter().map(DataFile::record_count).sum();

    type DeletedManifestGroup = Vec<(DataFile, i64, Option<i64>)>;
    let mut deleted_groups: BTreeMap<(i32, bool), DeletedManifestGroup> = BTreeMap::new();
    if let Some(snap) = &current_snapshot {
        let ice_file_io = IcebergFileIO::new(table.file_io().clone(), metadata.location());
        let manifest_list = load_manifest_list_with_io(&table, snap, &ice_file_io).await?;
        for mf in manifest_list.entries() {
            let manifest = load_manifest_cached(&ice_file_io, table.file_io(), mf).await?;
            let is_deletes = mf.content == ManifestContentType::Deletes;
            for entry in manifest.entries() {
                if !entry.is_alive() {
                    continue;
                }
                let seq = entry.sequence_number().unwrap_or(mf.sequence_number);
                let file_seq = Some(entry.file_sequence_number.unwrap_or(mf.sequence_number));
                deleted_groups
                    .entry((mf.partition_spec_id, is_deletes))
                    .or_default()
                    .push((entry.data_file().clone(), seq, file_seq));
            }
        }
    }

    if deleted_groups.is_empty() && added_data_files.is_empty() {
        return Ok((0, table));
    }

    let snapshot_id = allocate_next_snapshot_id(&metadata);
    let commit_uuid = Uuid::new_v4();
    let format_version = metadata.format_version();
    let default_spec = metadata.default_partition_spec().clone();

    let mut summary_collector = SnapshotSummaryCollector::default();
    let mut manifests: Vec<ManifestFile> =
        Vec::with_capacity(deleted_groups.len() + usize::from(!added_data_files.is_empty()));
    let mut manifest_idx = 0u64;

    for ((spec_id, is_deletes), entries) in deleted_groups {
        let spec = metadata
            .partition_spec_by_id(spec_id)
            .cloned()
            .unwrap_or_else(|| default_spec.clone());
        let schema_for_spec = schema_for_partition_spec(&metadata, &spec);
        let content = if is_deletes {
            ManifestContentType::Deletes
        } else {
            ManifestContentType::Data
        };
        let mut writer = build_manifest_writer(
            &table,
            snapshot_id,
            commit_uuid,
            manifest_idx,
            format_version,
            schema_for_spec.clone(),
            spec.as_ref().clone(),
            content,
        )?;
        manifest_idx += 1;
        for (df, seq, file_seq) in entries {
            summary_collector.remove_file(&df, schema_for_spec.clone(), spec.clone());
            writer
                .add_delete_file(df, seq, file_seq)
                .map_err(|e| ErrorCode::Internal(format!("Failed to add delete entry: {e:?}")))?;
        }
        manifests.push(
            writer
                .write_manifest_file()
                .await
                .map_err(|e| ErrorCode::Internal(format!("Failed to write manifest: {e:?}")))?,
        );
    }

    if !added_data_files.is_empty() {
        manifests.push(
            write_added_manifest(
                &table,
                snapshot_id,
                commit_uuid,
                &mut manifest_idx,
                format_version,
                metadata.current_schema().clone(),
                default_spec,
                ManifestContentType::Data,
                added_data_files,
                None,
                &mut summary_collector,
            )
            .await?,
        );
    }

    let mut summary = finalize_snapshot_summary(
        operation,
        &summary_collector,
        current_snapshot.as_ref().map(|s| s.summary()),
    );
    summary
        .additional_properties
        .insert(REPLACE_ALL_SUMMARY_KEY.to_string(), "true".to_string());
    summary.additional_properties.extend(extra_summary_props);
    let requirements = replace_all_requirements(&metadata);
    let committed = write_manifest_list_and_commit(
        &table,
        committer,
        format_version,
        false,
        snapshot_id,
        metadata.current_snapshot_id(),
        summary,
        manifests,
        requirements,
    )
    .await?;

    Ok((insert_rows, committed))
}

/// Writes an initial or full-replacement Iceberg `Snapshot` (manifest + manifest list) against
/// `table`'s target schema, default partition spec, and format version without committing yet,
/// used by atomic staged `CREATE [OR REPLACE] TABLE ... AS SELECT` commits.
pub(crate) async fn stage_fresh_snapshot_for_ctas(
    table: &iceberg::table::Table,
    added_data_files: Vec<DataFile>,
    operation: Operation,
    allow_empty_snapshot: bool,
    extra_summary_props: HashMap<String, String>,
) -> Result<Option<Snapshot>> {
    if added_data_files.is_empty() && !allow_empty_snapshot {
        return Ok(None);
    }
    let metadata = table.metadata();
    let snapshot_id = allocate_next_snapshot_id(metadata);
    let commit_uuid = Uuid::new_v4();
    let format_version = metadata.format_version();
    let default_spec = metadata.default_partition_spec().clone();
    let mut summary_collector = SnapshotSummaryCollector::default();
    let mut manifest_idx = 0u64;
    let mut manifests = Vec::with_capacity(usize::from(!added_data_files.is_empty()));

    if !added_data_files.is_empty() {
        manifests.push(
            write_added_manifest(
                table,
                snapshot_id,
                commit_uuid,
                &mut manifest_idx,
                format_version,
                metadata.current_schema().clone(),
                default_spec,
                ManifestContentType::Data,
                added_data_files,
                None,
                &mut summary_collector,
            )
            .await?,
        );
    }

    let mut summary = finalize_snapshot_summary(operation, &summary_collector, None);
    summary.additional_properties.extend(extra_summary_props);

    let manifest_list_path = format!(
        "{}/{}/snap-{}-0-{}.{}",
        metadata.location(),
        META_ROOT_PATH,
        snapshot_id,
        commit_uuid,
        DataFileFormat::Avro
    );
    let next_seq_num = metadata.next_sequence_number().max(1);
    let first_row_id = metadata.next_row_id();
    let mut list_writer = build_manifest_list_writer(
        table,
        manifest_list_path.clone(),
        format_version,
        snapshot_id,
        None,
        next_seq_num,
        first_row_id,
    )?;
    list_writer
        .add_manifests(manifests.into_iter())
        .map_err(|e| ErrorCode::Internal(format!("Failed to write CTAS manifest list: {e:?}")))?;
    let writer_next_row_id = list_writer.next_row_id();
    list_writer
        .close()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to close CTAS manifest list: {e:?}")))?;

    let snapshot_builder = Snapshot::builder()
        .with_manifest_list(manifest_list_path)
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(None)
        .with_sequence_number(next_seq_num)
        .with_summary(summary)
        .with_schema_id(metadata.current_schema_id())
        .with_timestamp_ms(Utc::now().timestamp_millis());
    let snapshot = if let Some(next_row_id) = writer_next_row_id {
        snapshot_builder
            .with_row_range(first_row_id, next_row_id.saturating_sub(first_row_id))
            .build()
    } else {
        snapshot_builder.build()
    };
    Ok(Some(snapshot))
}

/// Atomically commits an Iceberg v2/v3 Merge-on-Read `RowDelta` snapshot carrying forward existing
/// manifests, rewriting any delete manifests containing superseded v3 Puffin Deletion Vectors so
/// at most 1 active DV exists per data file, and appending new `Data` and `PositionDeletes` files.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_row_delta(
    table: iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    expected_snapshot_id: Option<i64>,
    preallocated_snapshot_id: Option<i64>,
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<(i32, DataFile)>,
    superseded_dvs: HashSet<SupersededDvKey>,
    extra_summary_props: HashMap<String, String>,
) -> Result<iceberg::table::Table> {
    if added_data_files.is_empty()
        && added_delete_files.is_empty()
        && extra_summary_props.is_empty()
    {
        return Ok(table);
    }

    let metadata = table.metadata().clone();
    if metadata.current_snapshot_id() != expected_snapshot_id {
        return Err(ErrorCode::Internal(format!(
            "{COMMIT_CONFLICT_MARKER}: Iceberg table '{}' was modified concurrently during mutation (expected snapshot {:?}, found {:?})",
            table.identifier(),
            expected_snapshot_id,
            metadata.current_snapshot_id()
        )));
    }

    let upgrade_to_v2 =
        metadata.format_version() == FormatVersion::V1 && !added_delete_files.is_empty();
    let effective_format = if upgrade_to_v2 {
        FormatVersion::V2
    } else {
        metadata.format_version()
    };

    let current_snapshot = metadata.current_snapshot().cloned();
    let ice_file_io = IcebergFileIO::new(table.file_io().clone(), metadata.location());
    let existing_manifests: Vec<ManifestFile> = if let Some(snap) = &current_snapshot {
        load_manifest_list_with_io(&table, snap, &ice_file_io)
            .await?
            .consume_entries()
            .into_iter()
            .collect()
    } else {
        Vec::new()
    };

    let snapshot_id =
        preallocated_snapshot_id.unwrap_or_else(|| allocate_next_snapshot_id(&metadata));
    let commit_uuid = Uuid::new_v4();
    let mut summary_collector = SnapshotSummaryCollector::default();
    let mut manifest_idx = 0u64;
    let mut manifests: Vec<ManifestFile> = Vec::with_capacity(existing_manifests.len() + 2);

    if superseded_dvs.is_empty() {
        manifests.extend(existing_manifests);
    } else {
        for mf in existing_manifests {
            if mf.content != ManifestContentType::Deletes {
                manifests.push(mf);
                continue;
            }
            let (rewritten, _) = rewrite_manifest_if_touched(
                &table,
                &metadata,
                &ice_file_io,
                mf,
                snapshot_id,
                commit_uuid,
                &mut manifest_idx,
                effective_format,
                None,
                &mut summary_collector,
                |entry| {
                    superseded_dvs.contains(&(
                        entry.file_path().to_string(),
                        entry.data_file().content_offset(),
                    ))
                },
            )
            .await?;
            manifests.push(rewritten);
        }
    }

    let operation = match (added_data_files.is_empty(), added_delete_files.is_empty()) {
        (false, true) | (true, true) => Operation::Append,
        (true, false) => Operation::Delete,
        (false, false) => Operation::Overwrite,
    };

    if !added_data_files.is_empty() {
        manifests.push(
            write_added_manifest(
                &table,
                snapshot_id,
                commit_uuid,
                &mut manifest_idx,
                effective_format,
                metadata.current_schema().clone(),
                metadata.default_partition_spec().clone(),
                ManifestContentType::Data,
                added_data_files,
                None,
                &mut summary_collector,
            )
            .await?,
        );
    }

    if !added_delete_files.is_empty() {
        let mut by_spec: HashMap<i32, Vec<DataFile>> = HashMap::new();
        for (spec_id, df) in added_delete_files {
            by_spec.entry(spec_id).or_default().push(df);
        }
        let mut spec_order: Vec<i32> = by_spec.keys().copied().collect();
        spec_order.sort_unstable();

        for spec_id in spec_order {
            let files = by_spec.remove(&spec_id).unwrap_or_default();
            let spec = metadata
                .partition_spec_by_id(spec_id)
                .cloned()
                .ok_or_else(|| {
                    ErrorCode::Internal(format!("Unknown Iceberg partition spec id {spec_id}"))
                })?;
            let schema_for_spec = schema_for_partition_spec(&metadata, &spec);
            manifests.push(
                write_added_manifest(
                    &table,
                    snapshot_id,
                    commit_uuid,
                    &mut manifest_idx,
                    effective_format,
                    schema_for_spec,
                    spec,
                    ManifestContentType::Deletes,
                    files,
                    None,
                    &mut summary_collector,
                )
                .await?,
            );
        }
    }

    let mut summary = finalize_snapshot_summary(
        operation,
        &summary_collector,
        current_snapshot.as_ref().map(|s| s.summary()),
    );
    summary.additional_properties.extend(extra_summary_props);
    let requirements = vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: expected_snapshot_id,
        },
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_partition_spec_id(),
        },
    ];
    write_manifest_list_and_commit(
        &table,
        committer,
        effective_format,
        upgrade_to_v2,
        snapshot_id,
        expected_snapshot_id,
        summary,
        manifests,
        requirements,
    )
    .await
}

/// Atomically commits an Iceberg `Operation::Replace` compaction snapshot, marking compacted data
/// files and retired delete files as `Deleted`, preserving sibling v3 `first_row_id`s, and pinning
/// `first_row_id = Some(metadata.next_row_id())` so `added-rows == 0`.
pub(crate) async fn commit_compaction_replace(
    table: iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    expected_snapshot_id: i64,
    replaced_data_files: &HashSet<String>,
    retired_delete_files: &HashSet<SupersededDvKey>,
    added_data_files: Vec<DataFile>,
) -> Result<iceberg::table::Table> {
    if replaced_data_files.is_empty()
        && retired_delete_files.is_empty()
        && added_data_files.is_empty()
    {
        return Ok(table);
    }

    let metadata = table.metadata().clone();
    if metadata.current_snapshot_id() != Some(expected_snapshot_id) {
        return Err(ErrorCode::Internal(format!(
            "{COMMIT_CONFLICT_MARKER}: Iceberg table '{}' changed concurrently during compaction (expected snapshot {}, found {:?})",
            table.identifier(),
            expected_snapshot_id,
            metadata.current_snapshot_id()
        )));
    }
    let Some(current_snapshot) = metadata.snapshot_by_id(expected_snapshot_id).cloned() else {
        return Err(ErrorCode::Internal(format!(
            "Iceberg compaction base snapshot {expected_snapshot_id} missing on '{}'",
            table.identifier()
        )));
    };

    let format_version = metadata.format_version();
    let v3_manifest_row_id = (format_version >= FormatVersion::V3).then(|| metadata.next_row_id());
    let ice_file_io = IcebergFileIO::new(table.file_io().clone(), metadata.location());
    let existing_manifests: Vec<ManifestFile> =
        load_manifest_list_with_io(&table, &current_snapshot, &ice_file_io)
            .await?
            .consume_entries()
            .into_iter()
            .collect();

    let snapshot_id = allocate_next_snapshot_id(&metadata);
    let commit_uuid = Uuid::new_v4();
    let mut summary_collector = SnapshotSummaryCollector::default();
    let mut manifest_idx = 0u64;
    let mut manifests: Vec<ManifestFile> = Vec::with_capacity(existing_manifests.len() + 1);
    let mut any_removed_unassigned_v3_lineage = false;

    for mf in existing_manifests {
        match mf.content {
            ManifestContentType::Data => {
                let (rewritten, removed_unassigned) = rewrite_manifest_if_touched(
                    &table,
                    &metadata,
                    &ice_file_io,
                    mf,
                    snapshot_id,
                    commit_uuid,
                    &mut manifest_idx,
                    format_version,
                    v3_manifest_row_id,
                    &mut summary_collector,
                    |entry| replaced_data_files.contains(entry.file_path()),
                )
                .await?;
                any_removed_unassigned_v3_lineage |= removed_unassigned;
                manifests.push(rewritten);
            }
            ManifestContentType::Deletes => {
                if retired_delete_files.is_empty() {
                    manifests.push(mf);
                    continue;
                }
                let (rewritten, _) = rewrite_manifest_if_touched(
                    &table,
                    &metadata,
                    &ice_file_io,
                    mf,
                    snapshot_id,
                    commit_uuid,
                    &mut manifest_idx,
                    format_version,
                    None,
                    &mut summary_collector,
                    |entry| {
                        let path = entry.file_path().to_string();
                        retired_delete_files
                            .contains(&(path.clone(), entry.data_file().content_offset()))
                            || retired_delete_files.contains(&(path, None))
                    },
                )
                .await?;
                manifests.push(rewritten);
            }
        }
    }

    if !added_data_files.is_empty() {
        let added_pinned_first_row_id = compaction_added_manifest_first_row_id(
            v3_manifest_row_id,
            any_removed_unassigned_v3_lineage,
        );
        manifests.push(
            write_added_manifest(
                &table,
                snapshot_id,
                commit_uuid,
                &mut manifest_idx,
                format_version,
                metadata.current_schema().clone(),
                metadata.default_partition_spec().clone(),
                ManifestContentType::Data,
                added_data_files,
                added_pinned_first_row_id,
                &mut summary_collector,
            )
            .await?,
        );
    }

    let summary = finalize_snapshot_summary(
        Operation::Replace,
        &summary_collector,
        Some(current_snapshot.summary()),
    );
    let requirements = vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(expected_snapshot_id),
        },
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_partition_spec_id(),
        },
    ];
    write_manifest_list_and_commit(
        &table,
        committer,
        format_version,
        false,
        snapshot_id,
        Some(expected_snapshot_id),
        summary,
        manifests,
        requirements,
    )
    .await
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use iceberg::TableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::DataContentType;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::NestedField;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Struct;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Transform;
    use iceberg::spec::Type;

    use super::*;

    struct FailIfCalledBackend;

    #[async_trait]
    impl IcebergCommitBackend for FailIfCalledBackend {
        async fn commit_updates(
            &self,
            _table: &iceberg::table::Table,
            _requirements: Vec<TableRequirement>,
            _updates: Vec<TableUpdate>,
        ) -> Result<iceberg::table::Table> {
            panic!("commit_updates must never be called in isolated unit tests");
        }
    }

    fn make_table() -> iceberg::table::Table {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "legacy_part", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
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
        iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap()
    }

    fn dummy_file(path: &str, content: DataContentType, rows: u64) -> DataFile {
        DataFileBuilder::default()
            .content(content)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(rows * 16)
            .record_count(rows)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap()
    }

    #[test]
    fn test_finalize_snapshot_summary_and_historical_partition_spec_schema() {
        let mut collector = SnapshotSummaryCollector::default();
        let schema = Arc::new(Schema::builder().build().unwrap());
        let spec = Arc::new(PartitionSpec::unpartition_spec());
        collector.add_file(
            &dummy_file(
                "memory:///wh/db/t/data/f1.parquet",
                DataContentType::Data,
                40,
            ),
            schema.clone(),
            spec.clone(),
        );
        collector.add_file(
            &dummy_file(
                "memory:///wh/db/t/data/del1.parquet",
                DataContentType::PositionDeletes,
                15,
            ),
            schema.clone(),
            spec.clone(),
        );
        let initial_summary = finalize_snapshot_summary(Operation::Append, &collector, None);
        assert_eq!(
            initial_summary
                .additional_properties
                .get("total-records")
                .map(String::as_str),
            Some("40")
        );
        assert_eq!(
            initial_summary
                .additional_properties
                .get("total-equality-deletes")
                .map(String::as_str),
            Some("0")
        );

        let corrupted_prev = Summary {
            operation: Operation::Append,
            additional_properties: HashMap::from([
                ("total-data-files".to_string(), "-99".to_string()),
                ("total-records".to_string(), "100".to_string()),
            ]),
        };
        let summary =
            finalize_snapshot_summary(Operation::Overwrite, &collector, Some(&corrupted_prev));
        assert_eq!(
            summary
                .additional_properties
                .get("total-data-files")
                .map(String::as_str),
            Some("0")
        );
        assert_eq!(
            summary
                .additional_properties
                .get("total-records")
                .map(String::as_str),
            Some("140")
        );
        // Unknown totals omitted by a previous snapshot writer must remain omitted rather than
        // defaulting `prev` to 0 and publishing a false cumulative baseline.
        assert!(
            !summary
                .additional_properties
                .contains_key("total-files-size")
        );

        let table = make_table();
        let schema_v0 = table.metadata().current_schema().clone();
        let legacy_spec = PartitionSpec::builder(schema_v0)
            .with_spec_id(1)
            .add_partition_field("legacy_part", "legacy_part", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let schema_v1 = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let evolved_meta = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_schema(schema_v1)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(
            schema_for_partition_spec(&evolved_meta, &legacy_spec).schema_id(),
            0
        );
    }

    #[tokio::test]
    async fn test_commit_row_delta_rejects_stale_base_snapshot_without_committing() {
        let err = commit_row_delta(
            make_table(),
            &FailIfCalledBackend,
            Some(42),
            None,
            vec![dummy_file(
                "memory:///wh/db/t/data/f1.parquet",
                DataContentType::Data,
                10,
            )],
            vec![],
            HashSet::new(),
            HashMap::new(),
        )
        .await
        .unwrap_err();
        assert!(err.message().contains("modified concurrently"));
    }

    #[test]
    fn test_replace_all_requirements_include_uuid_snapshot_schema_and_spec() {
        let table = make_table();
        let meta = table.metadata();
        let reqs = replace_all_requirements(meta);
        assert_eq!(reqs, vec![
            TableRequirement::UuidMatch { uuid: meta.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: meta.current_snapshot_id(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: meta.current_schema_id(),
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: meta.default_partition_spec_id(),
            },
        ]);
    }

    #[test]
    fn test_plan_manifest_rewrite_leaves_legacy_unassigned_v3_lineage_unpinned_and_pins_assigned() {
        use iceberg::spec::ManifestEntry;
        use iceberg::spec::ManifestStatus;

        let make_mf = |first_row_id: Option<u64>| ManifestFile {
            manifest_path: "memory:///wh/db/t/metadata/m0.avro".to_string(),
            manifest_length: 512,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 10,
            added_files_count: Some(2),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(35),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            key_metadata: None,
            first_row_id,
        };
        let entries: Vec<ManifestEntryRef> = vec![
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .snapshot_id(10)
                    .sequence_number(1)
                    .file_sequence_number(1)
                    .data_file(dummy_file(
                        "memory:///wh/db/t/data/f1.parquet",
                        DataContentType::Data,
                        10,
                    ))
                    .build(),
            ),
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .snapshot_id(10)
                    .sequence_number(1)
                    .file_sequence_number(1)
                    .data_file(dummy_file(
                        "memory:///wh/db/t/data/f2.parquet",
                        DataContentType::Data,
                        25,
                    ))
                    .build(),
            ),
        ];

        // 1. Legacy pre-v3 manifest (`mf.first_row_id == None`) partially compacted right after
        //    upgrading to FormatVersion::V3: both surviving `f2` and compacted output manifest
        //    remain unpinned (`None`) so `ManifestListWriter::v3` allocates disjoint row-ID ranges.
        let legacy_plan =
            plan_manifest_rewrite(&make_mf(None), &entries, FormatVersion::V3, Some(0), |e| {
                e.file_path().ends_with("f1.parquet")
            })
            .unwrap()
            .unwrap();
        assert!(legacy_plan.removed_unassigned_v3_lineage);
        assert_eq!(legacy_plan.pinned_first_row_id, None);
        assert_eq!(legacy_plan.existing.len(), 1);
        assert_eq!(legacy_plan.existing[0].0.first_row_id(), None);
        assert_eq!(
            compaction_added_manifest_first_row_id(
                Some(0),
                legacy_plan.removed_unassigned_v3_lineage
            ),
            None
        );

        // 2. Assigned v3 manifest (`mf.first_row_id == Some(100)`): surviving `f2` inherits and
        //    pins `first_row_id = Some(110)`, rewritten manifest stays pinned, and compacted
        //    output manifest pins `Some(200)` (`added-rows == 0`).
        let assigned_plan = plan_manifest_rewrite(
            &make_mf(Some(100)),
            &entries,
            FormatVersion::V3,
            Some(200),
            |e| e.file_path().ends_with("f1.parquet"),
        )
        .unwrap()
        .unwrap();
        assert!(!assigned_plan.removed_unassigned_v3_lineage);
        assert_eq!(assigned_plan.pinned_first_row_id, Some(100));
        assert_eq!(assigned_plan.existing[0].0.first_row_id(), Some(110));
        assert_eq!(
            compaction_added_manifest_first_row_id(
                Some(200),
                assigned_plan.removed_unassigned_v3_lineage,
            ),
            Some(200)
        );
    }
}
