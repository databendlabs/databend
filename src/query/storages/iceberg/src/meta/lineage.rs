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

//! Apache Iceberg `format-version` resolution and Format Version 3 row-lineage write modes and
//! manifest entry inheritance (`first_row_id` & `data_sequence_number`).

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ICEBERG_ROW_ID_COL_NAME;
use databend_common_expression::LAST_UPDATED_SEQ_NUM_COL_NAME;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use iceberg::spec::FormatVersion;
use iceberg::spec::ManifestEntryRef;
use iceberg::spec::ManifestFile;
use iceberg::spec::ManifestStatus;
use iceberg::spec::NestedField;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::Type as IcebergType;

pub const FORMAT_VERSION_PROP: &str = "format-version";

/// Parses an Iceberg `format-version` string (`"1"`, `"2"`, or `"3"`).
pub fn parse_format_version(raw: &str) -> Result<FormatVersion> {
    match raw.trim() {
        "1" => Ok(FormatVersion::V1),
        "2" => Ok(FormatVersion::V2),
        "3" => Ok(FormatVersion::V3),
        other => Err(ErrorCode::TableOptionInvalid(format!(
            "Invalid Iceberg `{FORMAT_VERSION_PROP}` value '{other}': expected '1', '2', or '3'"
        ))),
    }
}

/// Formats an Iceberg `FormatVersion` as its integer number (`1`, `2`, or `3`).
pub const fn format_version_number(ver: FormatVersion) -> i32 {
    match ver {
        FormatVersion::V1 => 1,
        FormatVersion::V2 => 2,
        FormatVersion::V3 => 3,
    }
}

/// Returns true if `schema` contains any Iceberg Format Version 3 features (`variant`,
/// `timestamp_ns`, `timestamptz_ns`, `initial-default`, or `write-default`).
pub fn schema_requires_v3(schema: &IcebergSchema) -> bool {
    fn field_requires_v3(field: &NestedField) -> bool {
        if field.initial_default.is_some() || field.write_default.is_some() {
            return true;
        }
        type_requires_v3(field.field_type.as_ref())
    }

    fn type_requires_v3(ty: &IcebergType) -> bool {
        match ty {
            IcebergType::Primitive(
                PrimitiveType::Variant | PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs,
            ) => true,
            IcebergType::Primitive(_) => false,
            IcebergType::Struct(st) => st.fields().iter().any(|f| field_requires_v3(f)),
            IcebergType::List(list) => field_requires_v3(&list.element_field),
            IcebergType::Map(map) => {
                field_requires_v3(&map.key_field) || field_requires_v3(&map.value_field)
            }
        }
    }

    schema
        .as_struct()
        .fields()
        .iter()
        .any(|f| field_requires_v3(f))
}

/// Resolves the target Iceberg `FormatVersion` for `CREATE TABLE`:
/// - Removes `"format-version"` from `properties` (re-inserting it only for REST `CreateTableRequest`).
/// - Defaults to `FormatVersion::V2` when no v3 features are present, and auto-promotes to
///   `FormatVersion::V3` when the schema uses `VARIANT` or column defaults.
/// - Rejects explicit `format-version < 3` when v3 schema features are present.
pub fn resolve_create_format_version(
    properties: &mut HashMap<String, String>,
    schema: &IcebergSchema,
    keep_format_prop_for_rest: bool,
) -> Result<FormatVersion> {
    let explicit_key = properties
        .keys()
        .find(|k| {
            k.eq_ignore_ascii_case(FORMAT_VERSION_PROP) || k.eq_ignore_ascii_case("format_version")
        })
        .cloned();
    let explicit = match explicit_key {
        Some(k) => {
            let raw = properties.remove(&k).unwrap_or_default();
            Some(parse_format_version(&raw)?)
        }
        None => None,
    };

    let needs_v3 = schema_requires_v3(schema);
    let version = match explicit {
        Some(ver) if ver < FormatVersion::V3 && needs_v3 => {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Iceberg format-version {} does not support VARIANT, nanosecond timestamps, or column DEFAULT values; set '{FORMAT_VERSION_PROP}' = '3'",
                format_version_number(ver)
            )));
        }
        Some(ver) => ver,
        None if needs_v3 => FormatVersion::V3,
        None => FormatVersion::V2,
    };

    if keep_format_prop_for_rest && version != FormatVersion::V2 {
        properties.insert(
            FORMAT_VERSION_PROP.to_string(),
            format_version_number(version).to_string(),
        );
    }
    Ok(version)
}

/// Controls which physical Iceberg v3 row-lineage override columns are written into Parquet files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergLineageWriteMode {
    /// Standard `INSERT` / `CTAS` (no physical override columns; inherits `first_row_id` &
    /// `data_sequence_number` from manifest metadata).
    None,
    /// `UPDATE` / `MERGE` delta writes: preserves `_row_id` (`2147483540`), while updated rows get
    /// the new commit's `data_sequence_number` as `_last_updated_sequence_number`.
    RowIdOnly,
    /// `OPTIMIZE TABLE ... COMPACT` (`Operation::Replace`): preserves BOTH `_row_id` (`2147483540`)
    /// AND `_last_updated_sequence_number` (`2147483539`) of every surviving row.
    FullLineage,
}

/// Appends a trailing nullable `Int64` `_iceberg_row_id` slot to `schema` for Iceberg v3
/// `UPDATE` / `MERGE` writes so updated rows carry their existing row IDs into physical Parquet
/// field `2147483540` while newly inserted (`WHEN NOT MATCHED`) rows default to `NULL`.
pub fn append_iceberg_row_id_write_field(schema: &TableSchema) -> TableSchema {
    let mut fields = schema.fields().clone();
    fields.push(TableField::new_from_column_id(
        ICEBERG_ROW_ID_COL_NAME,
        TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
        schema.next_column_id,
    ));
    TableSchema {
        fields,
        metadata: schema.metadata.clone(),
        next_column_id: schema.next_column_id.saturating_add(1),
    }
}

/// Appends trailing nullable `Int64` `_iceberg_row_id` and `_last_updated_sequence_number` slots
/// to `schema` for Iceberg v3 compaction writes.
pub fn append_iceberg_full_lineage_write_fields(schema: &TableSchema) -> TableSchema {
    let with_row_id = append_iceberg_row_id_write_field(schema);
    let mut fields = with_row_id.fields;
    fields.push(TableField::new_from_column_id(
        LAST_UPDATED_SEQ_NUM_COL_NAME,
        TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
        with_row_id.next_column_id,
    ));
    TableSchema {
        fields,
        metadata: with_row_id.metadata,
        next_column_id: with_row_id.next_column_id.saturating_add(1),
    }
}

/// Resolves per-entry `(first_row_id, data_sequence_number)` across all entries of a `ManifestFile`
/// following the Apache Iceberg Format Version 3 manifest inheritance specification:
/// - `data_sequence_number`: `entry.sequence_number().unwrap_or(manifest_file.sequence_number)`.
/// - `first_row_id`:
///   - Any non-deleted entry (`ManifestStatus::Added` or `ManifestStatus::Existing`) with
///     `data_file.first_row_id() == None` inherits the running `manifest_file.first_row_id` and
///     advances it by `data_file.record_count()` (including pre-v3 `Existing` entries in manifests
///     assigned a `first_row_id` upon upgrading to v3).
///   - Any non-deleted entry with explicit `data_file.first_row_id()` uses that explicit value
///     without consuming from the running counter.
///   - `ManifestStatus::Deleted` entries return `None`.
pub fn resolve_manifest_entries_lineage(
    manifest_file: &ManifestFile,
    entries: &[ManifestEntryRef],
) -> Vec<Option<(Option<i64>, i64)>> {
    let mut running_first_row_id = manifest_file
        .first_row_id
        .and_then(|v| i64::try_from(v).ok());
    let mut out = Vec::with_capacity(entries.len());

    for entry in entries {
        if entry.status() == ManifestStatus::Deleted {
            out.push(None);
            continue;
        }
        let data_seq = entry
            .sequence_number()
            .unwrap_or(manifest_file.sequence_number);
        let first_row_id = match entry.data_file().first_row_id() {
            Some(explicit) => Some(explicit),
            None => {
                if let Some(cur) = running_first_row_id {
                    let count = i64::try_from(entry.data_file().record_count()).unwrap_or(0);
                    running_first_row_id = cur.checked_add(count);
                    Some(cur)
                } else {
                    None
                }
            }
        };
        out.push(Some((first_row_id, data_seq)));
    }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::DataContentType;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::DataFileFormat;
    use iceberg::spec::ManifestContentType;
    use iceberg::spec::ManifestEntry;
    use iceberg::spec::Struct;

    use super::*;
    use crate::meta::schema::databend_schema_to_iceberg_schema;

    #[test]
    fn test_resolve_create_format_version_auto_promotes_and_guards_v2() {
        let plain_schema =
            databend_schema_to_iceberg_schema(&TableSchema::new(vec![TableField::new(
                "id",
                TableDataType::Number(NumberDataType::Int64),
            )]))
            .unwrap();
        let mut props = HashMap::new();
        assert_eq!(
            resolve_create_format_version(&mut props, &plain_schema, false).unwrap(),
            FormatVersion::V2
        );

        let variant_schema = databend_schema_to_iceberg_schema(&TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("payload", TableDataType::Variant),
        ]))
        .unwrap();
        assert!(schema_requires_v3(&variant_schema));
        let mut auto_props = HashMap::new();
        assert_eq!(
            resolve_create_format_version(&mut auto_props, &variant_schema, true).unwrap(),
            FormatVersion::V3
        );
        assert_eq!(
            auto_props.get(FORMAT_VERSION_PROP).map(String::as_str),
            Some("3")
        );

        let mut bad_v2 = HashMap::from([(FORMAT_VERSION_PROP.to_string(), "2".to_string())]);
        assert!(resolve_create_format_version(&mut bad_v2, &variant_schema, false).is_err());
    }

    #[test]
    fn test_resolve_manifest_entries_lineage_inheritance() {
        let mk_file = |path: &str, rows: u64, explicit_first: Option<i64>| {
            let mut b = DataFileBuilder::default();
            b.content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(1024)
                .record_count(rows)
                .partition(Struct::empty())
                .partition_spec_id(0);
            if let Some(fid) = explicit_first {
                b.first_row_id(Some(fid));
            }
            b.build().unwrap()
        };

        let mf = ManifestFile {
            manifest_path: "s3://b/m0.avro".to_string(),
            manifest_length: 512,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 5,
            min_sequence_number: 2,
            added_snapshot_id: 100,
            added_files_count: Some(2),
            existing_files_count: Some(1),
            deleted_files_count: Some(1),
            added_rows_count: Some(150),
            existing_rows_count: Some(20),
            deleted_rows_count: Some(10),
            partitions: None,
            key_metadata: None,
            first_row_id: Some(1000),
        };

        let entries: Vec<ManifestEntryRef> = vec![
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Existing)
                    .sequence_number(1)
                    .file_sequence_number(1)
                    .data_file(mk_file("s3://b/f_legacy_existing.parquet", 10, None))
                    .build(),
            ),
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(mk_file("s3://b/f1.parquet", 100, None))
                    .build(),
            ),
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Existing)
                    .sequence_number(2)
                    .file_sequence_number(2)
                    .data_file(mk_file("s3://b/f_old.parquet", 20, Some(50)))
                    .build(),
            ),
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Deleted)
                    .sequence_number(1)
                    .file_sequence_number(1)
                    .data_file(mk_file("s3://b/f_del.parquet", 10, Some(10)))
                    .build(),
            ),
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(mk_file("s3://b/f2.parquet", 50, None))
                    .build(),
            ),
        ];

        assert_eq!(resolve_manifest_entries_lineage(&mf, &entries), vec![
            Some((Some(1000), 1)),
            Some((Some(1010), 5)),
            Some((Some(50), 2)),
            None,
            Some((Some(1110), 5)),
        ]);
    }
}
