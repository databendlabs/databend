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

//! Direct manifest delete-file and Iceberg v3 Deletion Vector (`deletion-vector-v1`) indexer.
//!
//! `iceberg-rust`'s built-in `DeleteFileIndex` does not carry Iceberg v3 Puffin Deletion Vector
//! fields (`referenced_data_file`, `content_offset`, `content_size_in_bytes`, `DataFileFormat::Puffin`).
//! [`SnapshotDeleteIndex`] indexes all live `DataContentType::PositionDeletes` (both v3 Puffin DVs
//! and v2 Parquet position-delete files) and `DataContentType::EqualityDeletes` directly from
//! decoded manifests during the single-flight 32-way concurrent manifest load, matching each data
//! file in `O(1)` hash lookup while enforcing Iceberg v2/v3 sequence-number visibility rules:
//! - Position Deletes & Puffin Deletion Vectors apply when `delete_seq >= data_seq`.
//! - Equality Deletes apply strictly when `delete_seq > data_seq`.

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storages_parquet::DeleteTask;
use databend_common_storages_parquet::DeleteType;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFile;
use iceberg::spec::DataFileFormat;
use iceberg::spec::PartitionSpec;
use iceberg::spec::Struct;
use iceberg::spec::TableMetadata;
use iceberg::spec::Transform;

#[derive(Clone, Debug)]
struct IndexedDeleteEntry {
    sequence_number: i64,
    record_count: u64,
    task: DeleteTask,
}

/// Active Puffin Deletion Vector summary for `iceberg_row_lineage` system table inspection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ActiveDeletionVectorInfo {
    pub puffin_path: String,
    pub content_offset: u64,
    pub content_size_in_bytes: u64,
    pub deleted_rows: u64,
}

/// Per-snapshot index of all live v2/v3 delete entries (`PositionDeletes` Parquet, v3 Puffin
/// `deletion-vector-v1` blobs, and `EqualityDeletes` Parquet).
#[derive(Clone, Debug, Default)]
pub(crate) struct SnapshotDeleteIndex {
    /// File-scoped deletes (all v3 Puffin Deletion Vectors and v2 position deletes with
    /// `referenced_data_file` set), keyed by exact `referenced_data_file` URI.
    by_referenced_file: HashMap<String, Vec<IndexedDeleteEntry>>,
    /// Partition-scoped v2 position deletes (without `referenced_data_file`) and partitioned
    /// equality deletes, keyed by `(partition_spec_id, partition_struct)`.
    by_partition: HashMap<(i32, Struct), Vec<IndexedDeleteEntry>>,
    /// Unpartitioned (`unpartitioned_spec` or all-`Void` spec) equality deletes applying globally
    /// to all older data files (`delete_seq > data_seq`).
    global_equality: Vec<IndexedDeleteEntry>,
}

impl SnapshotDeleteIndex {
    pub fn is_empty(&self) -> bool {
        self.by_referenced_file.is_empty()
            && self.by_partition.is_empty()
            && self.global_equality.is_empty()
    }

    /// Inserts one live (`Added` or `Existing`) delete manifest entry into the index.
    pub fn insert_delete_file(
        &mut self,
        metadata: &TableMetadata,
        partition_spec_id: i32,
        sequence_number: i64,
        delete_file: &DataFile,
    ) -> Result<()> {
        match delete_file.content_type() {
            DataContentType::Data => Ok(()),
            DataContentType::PositionDeletes => {
                let ty = match delete_file.file_format() {
                    DataFileFormat::Puffin => {
                        if delete_file.referenced_data_file().is_none() {
                            return Err(ErrorCode::ParquetFileInvalid(format!(
                                "Iceberg v3 Puffin deletion vector {} is missing required referenced_data_file",
                                delete_file.file_path()
                            )));
                        }
                        let offset = delete_file
                            .content_offset()
                            .and_then(|v| u64::try_from(v).ok())
                            .ok_or_else(|| {
                                ErrorCode::ParquetFileInvalid(format!(
                                    "Iceberg v3 Puffin deletion vector {} is missing valid content_offset",
                                    delete_file.file_path()
                                ))
                            })?;
                        let size = delete_file
                            .content_size_in_bytes()
                            .and_then(|v| u64::try_from(v).ok())
                            .filter(|&v| v > 0)
                            .ok_or_else(|| {
                                ErrorCode::ParquetFileInvalid(format!(
                                    "Iceberg v3 Puffin deletion vector {} is missing valid content_size_in_bytes",
                                    delete_file.file_path()
                                ))
                            })?;
                        DeleteType::DeletionVector {
                            content_offset: offset,
                            content_size_in_bytes: size,
                        }
                    }
                    DataFileFormat::Parquet => DeleteType::Position,
                    other => {
                        return Err(ErrorCode::TableEngineNotSupported(format!(
                            "Unsupported Iceberg position delete file format {other:?} for {}",
                            delete_file.file_path()
                        )));
                    }
                };
                let entry = IndexedDeleteEntry {
                    sequence_number,
                    record_count: delete_file.record_count(),
                    task: DeleteTask {
                        path: delete_file.file_path().to_string(),
                        ty,
                        equality_ids: Vec::new(),
                    },
                };
                if let Some(referenced) = delete_file.referenced_data_file() {
                    self.by_referenced_file
                        .entry(referenced)
                        .or_default()
                        .push(entry);
                } else {
                    self.by_partition
                        .entry((partition_spec_id, delete_file.partition().clone()))
                        .or_default()
                        .push(entry);
                }
                Ok(())
            }
            DataContentType::EqualityDeletes => {
                if delete_file.file_format() != DataFileFormat::Parquet {
                    return Err(ErrorCode::TableEngineNotSupported(format!(
                        "Unsupported Iceberg equality delete file format {:?} for {}",
                        delete_file.file_format(),
                        delete_file.file_path()
                    )));
                }
                let equality_ids = delete_file.equality_ids().unwrap_or_default();
                if equality_ids.is_empty() {
                    return Err(ErrorCode::ParquetFileInvalid(format!(
                        "Iceberg equality delete file {} has empty equality_ids",
                        delete_file.file_path()
                    )));
                }
                let entry = IndexedDeleteEntry {
                    sequence_number,
                    record_count: delete_file.record_count(),
                    task: DeleteTask {
                        path: delete_file.file_path().to_string(),
                        ty: DeleteType::Equality,
                        equality_ids,
                    },
                };
                let is_unpartitioned = is_unpartitioned_delete_spec(
                    metadata,
                    partition_spec_id,
                    delete_file.partition(),
                );
                if is_unpartitioned {
                    self.global_equality.push(entry);
                } else {
                    self.by_partition
                        .entry((partition_spec_id, delete_file.partition().clone()))
                        .or_default()
                        .push(entry);
                }
                Ok(())
            }
        }
    }

    /// Resolves all delete tasks applicable to a data file at `(file_path, partition_spec_id,
    /// partition, data_sequence_number)`.
    pub fn resolve_for_data_file(
        &self,
        file_path: &str,
        partition_spec_id: i32,
        partition: &Struct,
        data_sequence_number: i64,
    ) -> Vec<DeleteTask> {
        if self.is_empty() {
            return Vec::new();
        }
        let mut out: Vec<DeleteTask> = Vec::new();
        let mut push_if_applicable = |entry: &IndexedDeleteEntry| {
            let applies = match entry.task.ty {
                DeleteType::Position | DeleteType::DeletionVector { .. } => {
                    entry.sequence_number >= data_sequence_number
                }
                DeleteType::Equality => entry.sequence_number > data_sequence_number,
            };
            if applies && !out.contains(&entry.task) {
                out.push(entry.task.clone());
            }
        };

        if let Some(file_entries) = self.by_referenced_file.get(file_path) {
            for entry in file_entries {
                push_if_applicable(entry);
            }
        }
        if let Some(part_entries) = self
            .by_partition
            .get(&(partition_spec_id, partition.clone()))
        {
            for entry in part_entries {
                push_if_applicable(entry);
            }
        }
        for entry in &self.global_equality {
            push_if_applicable(entry);
        }

        // Deterministic order for partition hashing and query result cache keys.
        out.sort_by(|a, b| {
            a.path
                .cmp(&b.path)
                .then_with(|| format!("{:?}", a.ty).cmp(&format!("{:?}", b.ty)))
        });
        out
    }

    /// Returns active Puffin Deletion Vector metadata referencing `file_path` at `data_seq`, if any.
    pub fn active_deletion_vector_for_file(
        &self,
        file_path: &str,
        data_sequence_number: i64,
    ) -> Option<ActiveDeletionVectorInfo> {
        let entries = self.by_referenced_file.get(file_path)?;
        entries.iter().find_map(|entry| match entry.task.ty {
            DeleteType::DeletionVector {
                content_offset,
                content_size_in_bytes,
            } if entry.sequence_number >= data_sequence_number => Some(ActiveDeletionVectorInfo {
                puffin_path: entry.task.path.clone(),
                content_offset,
                content_size_in_bytes,
                deleted_rows: entry.record_count,
            }),
            _ => None,
        })
    }
}

fn spec_has_active_fields(spec: &PartitionSpec) -> bool {
    spec.fields()
        .iter()
        .any(|f| !matches!(f.transform, Transform::Void))
}

/// Returns `true` when `partition_spec_id` has no active (non-`Void`) partition fields, making
/// equality deletes written under that spec global across all partition specs.
pub(crate) fn is_unpartitioned_delete_spec(
    metadata: &TableMetadata,
    partition_spec_id: i32,
    partition: &Struct,
) -> bool {
    match metadata.partition_spec_by_id(partition_spec_id) {
        Some(spec) => !spec_has_active_fields(spec),
        None => partition.fields().is_empty(),
    }
}

/// Returns `true` when a delete entry at `(delete_content, delete_referenced_file, delete_spec_id,
/// delete_partition, delete_unpartitioned_spec, delete_seq)` applies to the live data file at
/// `(data_path, data_spec_id, data_partition, data_seq)` under Iceberg v2/v3 visibility rules.
#[allow(clippy::too_many_arguments)]
pub(crate) fn delete_entry_applies_to_data_file(
    delete_content: DataContentType,
    delete_referenced_file: Option<&str>,
    delete_spec_id: i32,
    delete_partition: &Struct,
    delete_unpartitioned_spec: bool,
    delete_seq: i64,
    data_path: &str,
    data_spec_id: i32,
    data_partition: &Struct,
    data_seq: i64,
) -> bool {
    match delete_content {
        DataContentType::Data => false,
        DataContentType::PositionDeletes => {
            if delete_seq < data_seq {
                return false;
            }
            match delete_referenced_file {
                Some(ref_path) => ref_path == data_path,
                None => data_spec_id == delete_spec_id && data_partition == delete_partition,
            }
        }
        DataContentType::EqualityDeletes => {
            if delete_seq <= data_seq {
                return false;
            }
            delete_unpartitioned_spec
                || (data_spec_id == delete_spec_id && data_partition == delete_partition)
        }
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::Literal;
    use iceberg::spec::NestedField;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    fn test_metadata(partitioned: bool) -> TableMetadata {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let spec = if partitioned {
            PartitionSpec::builder(schema.clone())
                .with_spec_id(1)
                .add_partition_field("region", "region", Transform::Identity)
                .unwrap()
                .build()
                .unwrap()
        } else {
            PartitionSpec::unpartition_spec()
        };
        TableMetadataBuilder::new(
            schema,
            spec,
            SortOrder::unsorted_order(),
            "s3://b/wh/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn test_snapshot_delete_index_matches_v3_dvs_v2_pos_and_eq_deletes_by_sequence() {
        let meta = test_metadata(true);
        let spec_id = meta.default_partition_spec_id();
        let mut idx = SnapshotDeleteIndex::default();
        let p_us = Struct::from_iter([Some(Literal::string("US"))]);
        let p_eu = Struct::from_iter([Some(Literal::string("EU"))]);

        // 1. v3 Puffin DV targeting data-us-1.parquet at seq=3, offset=4, size=48, cardinality=5.
        let dv = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("s3://b/wh/t/data/dv-1.puffin".to_string())
            .file_format(DataFileFormat::Puffin)
            .partition_spec_id(spec_id)
            .partition(p_us.clone())
            .record_count(5)
            .file_size_in_bytes(128)
            .referenced_data_file(Some("s3://b/wh/t/data/data-us-1.parquet".to_string()))
            .content_offset(Some(4))
            .content_size_in_bytes(Some(48))
            .build()
            .unwrap();
        idx.insert_delete_file(&meta, spec_id, 3, &dv).unwrap();

        // 2. Partition-scoped v2 Equality Delete on `US` at seq=4 (`delete_seq > data_seq` only!).
        let eq = DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path("s3://b/wh/t/data/eq-us.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition_spec_id(spec_id)
            .partition(p_us.clone())
            .record_count(2)
            .file_size_in_bytes(256)
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap();
        idx.insert_delete_file(&meta, spec_id, 4, &eq).unwrap();

        // `data-us-1.parquet` written at seq=3 gets DV (3 >= 3) AND eq delete (4 > 3).
        let tasks_us_1 =
            idx.resolve_for_data_file("s3://b/wh/t/data/data-us-1.parquet", spec_id, &p_us, 3);
        assert_eq!(tasks_us_1, vec![
            DeleteTask {
                path: "s3://b/wh/t/data/dv-1.puffin".to_string(),
                ty: DeleteType::DeletionVector {
                    content_offset: 4,
                    content_size_in_bytes: 48,
                },
                equality_ids: vec![],
            },
            DeleteTask {
                path: "s3://b/wh/t/data/eq-us.parquet".to_string(),
                ty: DeleteType::Equality,
                equality_ids: vec![1],
            },
        ]);
        assert_eq!(
            idx.active_deletion_vector_for_file("s3://b/wh/t/data/data-us-1.parquet", 3),
            Some(ActiveDeletionVectorInfo {
                puffin_path: "s3://b/wh/t/data/dv-1.puffin".to_string(),
                content_offset: 4,
                content_size_in_bytes: 48,
                deleted_rows: 5,
            })
        );

        // `data-us-2.parquet` written at seq=4 does NOT get dv-1 (diff file) and does NOT get eq-us (4 > 4 is false!).
        assert!(
            idx.resolve_for_data_file("s3://b/wh/t/data/data-us-2.parquet", spec_id, &p_us, 4)
                .is_empty()
        );
        // `EU` partition file at seq=1 gets neither.
        assert!(
            idx.resolve_for_data_file("s3://b/wh/t/data/data-eu-1.parquet", spec_id, &p_eu, 1)
                .is_empty()
        );
    }

    #[test]
    fn test_snapshot_delete_index_rejects_malformed_puffin_dv() {
        let meta = test_metadata(false);
        let mut idx = SnapshotDeleteIndex::default();
        let bad_dv = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("s3://b/wh/t/data/bad.puffin".to_string())
            .file_format(DataFileFormat::Puffin)
            .partition_spec_id(0)
            .partition(Struct::empty())
            .record_count(1)
            .file_size_in_bytes(64)
            .build()
            .unwrap();
        assert!(idx.insert_delete_file(&meta, 0, 1, &bad_dv).is_err());
    }
}
