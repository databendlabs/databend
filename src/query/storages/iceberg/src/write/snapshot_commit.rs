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
//! `INSERT OVERWRITE`) and v2 Merge-on-Read `RowDelta` (`DELETE`, `UPDATE`, `MERGE INTO`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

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
use iceberg::spec::ManifestFile;
use iceberg::spec::ManifestListWriter;
use iceberg::spec::ManifestWriter;
use iceberg::spec::ManifestWriterBuilder;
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
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;
use crate::meta::v3::resolve_manifest_entries_lineage;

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
) -> Result<ManifestWriter> {
    let path = format!(
        "{}/{}/{}-m{}.{}",
        table.metadata().location(),
        META_ROOT_PATH,
        commit_uuid,
        manifest_idx,
        DataFileFormat::Avro
    );
    let output = table
        .file_io()
        .new_output(path)
        .map_err(|e| ErrorCode::Internal(format!("Failed to open manifest output: {e:?}")))?;
    let builder = ManifestWriterBuilder::new(output, Some(snapshot_id), None, schema, spec);
    match (format_version, content) {
        (FormatVersion::V1, ManifestContentType::Data) => Ok(builder.build_v1()),
        (FormatVersion::V1, ManifestContentType::Deletes) => Err(ErrorCode::Internal(
            "Iceberg format v1 does not support delete manifests".to_string(),
        )),
        (FormatVersion::V2, ManifestContentType::Data) => Ok(builder.build_v2_data()),
        (FormatVersion::V2, ManifestContentType::Deletes) => Ok(builder.build_v2_deletes()),
        (FormatVersion::V3, ManifestContentType::Data) => Ok(builder.build_v3_data()),
        (FormatVersion::V3, ManifestContentType::Deletes) => Ok(builder.build_v3_deletes()),
    }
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
        let prev = previous_summary
            .and_then(|s| s.additional_properties.get(total_key))
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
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
    let current_schema = metadata.current_schema().clone();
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
        let mf = writer
            .write_manifest_file()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Failed to write delete manifest: {e:?}")))?;
        manifests.push(mf);
    }

    if !added_data_files.is_empty() {
        let mut writer = build_manifest_writer(
            &table,
            snapshot_id,
            commit_uuid,
            manifest_idx,
            format_version,
            current_schema.clone(),
            default_spec.as_ref().clone(),
            ManifestContentType::Data,
        )?;
        for df in added_data_files {
            summary_collector.add_file(&df, current_schema.clone(), default_spec.clone());
            writer
                .add_file(df, UNASSIGNED_SEQUENCE_NUMBER)
                .map_err(|e| ErrorCode::Internal(format!("Failed to add data entry: {e:?}")))?;
        }
        let mf = writer
            .write_manifest_file()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Failed to write data manifest: {e:?}")))?;
        manifests.push(mf);
    }

    let summary = finalize_snapshot_summary(
        operation,
        &summary_collector,
        current_snapshot.as_ref().map(|s| s.summary()),
    );
    let requirements = vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: metadata.current_snapshot_id(),
        },
    ];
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

/// Atomically commits an Iceberg v2/v3 Merge-on-Read `RowDelta` snapshot carrying forward existing
/// manifests, rewriting any delete manifests containing superseded v3 Puffin Deletion Vectors so
/// at most 1 active DV exists per data file, and appending new `Data` and `PositionDeletes` files.
pub(crate) async fn commit_row_delta(
    table: iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    expected_snapshot_id: Option<i64>,
    preallocated_snapshot_id: Option<i64>,
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<(i32, DataFile)>,
    superseded_dvs: HashSet<SupersededDvKey>,
) -> Result<iceberg::table::Table> {
    if added_data_files.is_empty() && added_delete_files.is_empty() {
        return Ok(table);
    }

    let metadata = table.metadata().clone();
    if metadata.current_snapshot_id() != expected_snapshot_id {
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' was modified concurrently during mutation (expected snapshot {:?}, found {:?})",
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
    let current_schema = metadata.current_schema().clone();
    let default_spec = metadata.default_partition_spec().clone();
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
            let decoded = load_manifest_cached(&ice_file_io, table.file_io(), &mf).await?;
            let touches_superseded = decoded.entries().iter().any(|entry| {
                entry.is_alive()
                    && superseded_dvs.contains(&(
                        entry.file_path().to_string(),
                        entry.data_file().content_offset(),
                    ))
            });
            if !touches_superseded {
                manifests.push(mf);
                continue;
            }

            let spec = metadata
                .partition_spec_by_id(mf.partition_spec_id)
                .cloned()
                .unwrap_or_else(|| default_spec.clone());
            let schema_for_spec = schema_for_partition_spec(&metadata, &spec);
            let mut writer = build_manifest_writer(
                &table,
                snapshot_id,
                commit_uuid,
                manifest_idx,
                effective_format,
                schema_for_spec.clone(),
                spec.as_ref().clone(),
                ManifestContentType::Deletes,
            )?;
            manifest_idx += 1;

            for entry in decoded.entries() {
                if !entry.is_alive() {
                    continue;
                }
                let entry_snap_id = entry.snapshot_id().unwrap_or(mf.added_snapshot_id);
                let seq = entry.sequence_number().unwrap_or(mf.sequence_number);
                let file_seq = entry.file_sequence_number.unwrap_or(mf.sequence_number);
                let key = (
                    entry.file_path().to_string(),
                    entry.data_file().content_offset(),
                );
                if superseded_dvs.contains(&key) {
                    summary_collector.remove_file(
                        entry.data_file(),
                        schema_for_spec.clone(),
                        spec.clone(),
                    );
                    writer
                        .add_delete_file(entry.data_file().clone(), seq, Some(file_seq))
                        .map_err(|e| {
                            ErrorCode::Internal(format!(
                                "Failed to mark superseded Puffin DV as deleted: {e:?}"
                            ))
                        })?;
                } else {
                    writer
                        .add_existing_file(
                            entry.data_file().clone(),
                            entry_snap_id,
                            seq,
                            Some(file_seq),
                        )
                        .map_err(|e| {
                            ErrorCode::Internal(format!(
                                "Failed to preserve live sibling delete entry: {e:?}"
                            ))
                        })?;
                }
            }
            let rewritten_mf = writer.write_manifest_file().await.map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to write replacement delete manifest: {e:?}"
                ))
            })?;
            manifests.push(rewritten_mf);
        }
    }

    let operation = match (added_data_files.is_empty(), added_delete_files.is_empty()) {
        (false, true) => Operation::Append,
        (true, false) => Operation::Delete,
        (false, false) => Operation::Overwrite,
        (true, true) => unreachable!("checked non-empty above"),
    };

    if !added_data_files.is_empty() {
        let mut writer = build_manifest_writer(
            &table,
            snapshot_id,
            commit_uuid,
            manifest_idx,
            effective_format,
            current_schema.clone(),
            default_spec.as_ref().clone(),
            ManifestContentType::Data,
        )?;
        manifest_idx += 1;
        for df in added_data_files {
            summary_collector.add_file(&df, current_schema.clone(), default_spec.clone());
            writer
                .add_file(df, UNASSIGNED_SEQUENCE_NUMBER)
                .map_err(|e| ErrorCode::Internal(format!("Failed to add data entry: {e:?}")))?;
        }
        let mf = writer
            .write_manifest_file()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Failed to write data manifest: {e:?}")))?;
        manifests.push(mf);
    }

    if !added_delete_files.is_empty() {
        let mut by_spec: HashMap<i32, Vec<DataFile>> = HashMap::new();
        let mut spec_order: Vec<i32> = Vec::new();
        for (spec_id, df) in added_delete_files {
            let entry = by_spec.entry(spec_id);
            if matches!(entry, std::collections::hash_map::Entry::Vacant(_)) {
                spec_order.push(spec_id);
            }
            entry.or_default().push(df);
        }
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
            let mut writer = build_manifest_writer(
                &table,
                snapshot_id,
                commit_uuid,
                manifest_idx,
                effective_format,
                schema_for_spec.clone(),
                spec.as_ref().clone(),
                ManifestContentType::Deletes,
            )?;
            manifest_idx += 1;
            for df in files {
                summary_collector.add_file(&df, schema_for_spec.clone(), spec.clone());
                writer
                    .add_file(df, UNASSIGNED_SEQUENCE_NUMBER)
                    .map_err(|e| {
                        ErrorCode::Internal(format!("Failed to add position-delete entry: {e:?}"))
                    })?;
            }
            let mf = writer.write_manifest_file().await.map_err(|e| {
                ErrorCode::Internal(format!("Failed to write delete manifest: {e:?}"))
            })?;
            manifests.push(mf);
        }
    }

    let summary = finalize_snapshot_summary(
        operation,
        &summary_collector,
        current_snapshot.as_ref().map(|s| s.summary()),
    );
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

/// Atomically commits an Iceberg `Operation::Replace` compaction snapshot:
/// - Marks `replaced_data_files` and `retired_delete_files` as `ManifestStatus::Deleted` in
///   rewritten manifests while leaving untouched manifests intact;
/// - Preserves exact resolved `first_row_id` on surviving sibling `Existing` data files inside
///   partially-rewritten v3 data manifests;
/// - Pins `first_row_id = Some(metadata.next_row_id())` on v3 replacement/added data manifests
///   (whose compacted Parquet files store physical `_row_id` `2147483540` and
///   `_last_updated_sequence_number` `2147483539`), ensuring `Operation::Replace` commits record
///   `added-rows = 0` and never advance `TableMetadata.next_row_id`.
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
    let current_schema = metadata.current_schema().clone();
    let default_spec = metadata.default_partition_spec().clone();
    let mut summary_collector = SnapshotSummaryCollector::default();
    let mut manifest_idx = 0u64;
    let mut manifests: Vec<ManifestFile> = Vec::with_capacity(existing_manifests.len() + 1);

    for mf in existing_manifests {
        match mf.content {
            ManifestContentType::Data => {
                let decoded = load_manifest_cached(&ice_file_io, table.file_io(), &mf).await?;
                let touches_replaced = decoded.entries().iter().any(|entry| {
                    entry.is_alive() && replaced_data_files.contains(entry.file_path())
                });
                if !touches_replaced {
                    manifests.push(mf);
                    continue;
                }

                let spec = metadata
                    .partition_spec_by_id(mf.partition_spec_id)
                    .cloned()
                    .unwrap_or_else(|| default_spec.clone());
                let schema_for_spec = schema_for_partition_spec(&metadata, &spec);
                let mut writer = build_manifest_writer(
                    &table,
                    snapshot_id,
                    commit_uuid,
                    manifest_idx,
                    format_version,
                    schema_for_spec.clone(),
                    spec.as_ref().clone(),
                    ManifestContentType::Data,
                )?;
                manifest_idx += 1;

                let lineage = resolve_manifest_entries_lineage(&mf, decoded.entries());
                for (entry, resolved) in decoded.entries().iter().zip(lineage) {
                    let Some((resolved_first_row_id, _)) = resolved else {
                        continue;
                    };
                    let entry_snap_id = entry.snapshot_id().unwrap_or(mf.added_snapshot_id);
                    let seq = entry.sequence_number().unwrap_or(mf.sequence_number);
                    let file_seq = entry.file_sequence_number.unwrap_or(mf.sequence_number);
                    if replaced_data_files.contains(entry.file_path()) {
                        summary_collector.remove_file(
                            entry.data_file(),
                            schema_for_spec.clone(),
                            spec.clone(),
                        );
                        writer
                            .add_delete_file(entry.data_file().clone(), seq, Some(file_seq))
                            .map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "Failed to mark compacted data file as deleted: {e:?}"
                                ))
                            })?;
                    } else {
                        let mut existing_df = entry.data_file().clone();
                        if format_version >= FormatVersion::V3
                            && existing_df.first_row_id().is_none()
                            && let Some(fid) = resolved_first_row_id
                        {
                            existing_df = clone_data_file_with_first_row_id(&existing_df, fid)?;
                        }
                        writer
                            .add_existing_file(existing_df, entry_snap_id, seq, Some(file_seq))
                            .map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "Failed to preserve untouched data file in rewritten manifest: {e:?}"
                                ))
                            })?;
                    }
                }
                let mut rewritten_mf = writer.write_manifest_file().await.map_err(|e| {
                    ErrorCode::Internal(format!(
                        "Failed to write rewritten compaction data manifest: {e:?}"
                    ))
                })?;
                if let Some(fid) = v3_manifest_row_id {
                    rewritten_mf.first_row_id = Some(fid);
                }
                manifests.push(rewritten_mf);
            }
            ManifestContentType::Deletes => {
                if retired_delete_files.is_empty() {
                    manifests.push(mf);
                    continue;
                }
                let decoded = load_manifest_cached(&ice_file_io, table.file_io(), &mf).await?;
                let is_retired = |entry: &iceberg::spec::ManifestEntryRef| -> bool {
                    let path = entry.file_path().to_string();
                    retired_delete_files
                        .contains(&(path.clone(), entry.data_file().content_offset()))
                        || retired_delete_files.contains(&(path, None))
                };
                let touches_retired = decoded
                    .entries()
                    .iter()
                    .any(|entry| entry.is_alive() && is_retired(entry));
                if !touches_retired {
                    manifests.push(mf);
                    continue;
                }

                let spec = metadata
                    .partition_spec_by_id(mf.partition_spec_id)
                    .cloned()
                    .unwrap_or_else(|| default_spec.clone());
                let schema_for_spec = schema_for_spec_or_current(&metadata, &spec);
                let mut writer = build_manifest_writer(
                    &table,
                    snapshot_id,
                    commit_uuid,
                    manifest_idx,
                    format_version,
                    schema_for_spec.clone(),
                    spec.as_ref().clone(),
                    ManifestContentType::Deletes,
                )?;
                manifest_idx += 1;

                for entry in decoded.entries() {
                    if !entry.is_alive() {
                        continue;
                    }
                    let entry_snap_id = entry.snapshot_id().unwrap_or(mf.added_snapshot_id);
                    let seq = entry.sequence_number().unwrap_or(mf.sequence_number);
                    let file_seq = entry.file_sequence_number.unwrap_or(mf.sequence_number);
                    if is_retired(entry) {
                        summary_collector.remove_file(
                            entry.data_file(),
                            schema_for_spec.clone(),
                            spec.clone(),
                        );
                        writer
                            .add_delete_file(entry.data_file().clone(), seq, Some(file_seq))
                            .map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "Failed to mark retired delete entry as deleted: {e:?}"
                                ))
                            })?;
                    } else {
                        writer
                            .add_existing_file(
                                entry.data_file().clone(),
                                entry_snap_id,
                                seq,
                                Some(file_seq),
                            )
                            .map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "Failed to preserve live delete entry during compaction: {e:?}"
                                ))
                            })?;
                    }
                }
                let rewritten_mf = writer.write_manifest_file().await.map_err(|e| {
                    ErrorCode::Internal(format!(
                        "Failed to write rewritten compaction delete manifest: {e:?}"
                    ))
                })?;
                manifests.push(rewritten_mf);
            }
        }
    }

    if !added_data_files.is_empty() {
        let mut writer = build_manifest_writer(
            &table,
            snapshot_id,
            commit_uuid,
            manifest_idx,
            format_version,
            current_schema.clone(),
            default_spec.as_ref().clone(),
            ManifestContentType::Data,
        )?;
        for df in added_data_files {
            summary_collector.add_file(&df, current_schema.clone(), default_spec.clone());
            writer
                .add_file(df, UNASSIGNED_SEQUENCE_NUMBER)
                .map_err(|e| {
                    ErrorCode::Internal(format!("Failed to add compacted data entry: {e:?}"))
                })?;
        }
        let mut mf = writer.write_manifest_file().await.map_err(|e| {
            ErrorCode::Internal(format!("Failed to write compacted manifest: {e:?}"))
        })?;
        if let Some(fid) = v3_manifest_row_id {
            mf.first_row_id = Some(fid);
        }
        manifests.push(mf);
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

fn schema_for_spec_or_current(metadata: &TableMetadata, spec: &PartitionSpec) -> SchemaRef {
    schema_for_partition_spec(metadata, spec)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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
    fn test_finalize_snapshot_summary_accumulates_and_clamps_corrupted_totals() {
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
            schema,
            spec,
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
        assert_eq!(summary.operation, Operation::Overwrite);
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
        assert_eq!(
            summary
                .additional_properties
                .get("total-delete-files")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            summary
                .additional_properties
                .get("total-position-deletes")
                .map(String::as_str),
            Some("15")
        );
    }

    #[test]
    fn test_schema_for_partition_spec_resolves_historical_schema_after_drop() {
        let table = make_table();
        let schema_v0 = table.metadata().current_schema().clone();
        let legacy_spec = PartitionSpec::builder(schema_v0.clone())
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

        let resolved = schema_for_partition_spec(&evolved_meta, &legacy_spec);
        assert_eq!(resolved.schema_id(), 0);
    }

    #[tokio::test]
    async fn test_commit_row_delta_rejects_stale_base_snapshot_without_committing() {
        let table = make_table();
        let backend = FailIfCalledBackend;
        let err = commit_row_delta(
            table,
            &backend,
            Some(42),
            None,
            vec![dummy_file(
                "memory:///wh/db/t/data/f1.parquet",
                DataContentType::Data,
                10,
            )],
            vec![],
            HashSet::new(),
        )
        .await
        .unwrap_err();
        assert!(
            err.message().contains("modified concurrently"),
            "unexpected error: {err}"
        );
    }
}
