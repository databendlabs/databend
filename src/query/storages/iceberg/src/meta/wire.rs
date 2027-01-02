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

//! Ephemeral `TableInfo.meta.engine_options` transport wire for distributing Iceberg table
//! descriptors across cluster nodes without re-querying the catalog on workers.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::io::FileIOBuilder;
use serde_json::Value;

use super::statistics::IcebergStatistics;
use super::statistics::IcebergStatisticsWire;

/// Set by [`crate::IcebergTable::navigate_to`] so that every node rebuilding the table from
/// `engine_options` scans the exact same historical snapshot as the coordinator.
pub(crate) const ICEBERG_SNAPSHOT_ID_OPT: &str = "iceberg.snapshot_id";

pub(crate) fn build_engine_options(
    table: &iceberg::table::Table,
    statistics: Option<&IcebergStatistics>,
) -> Result<BTreeMap<String, String>> {
    build_engine_options_for_snapshot(table, None, statistics)
}

pub(crate) fn build_engine_options_for_snapshot(
    table: &iceberg::table::Table,
    target_snapshot_id: Option<i64>,
    statistics: Option<&IcebergStatistics>,
) -> Result<BTreeMap<String, String>> {
    let (file_io_scheme, file_io_props, _) = table.file_io().clone().into_builder().into_parts();
    let file_io_props = serde_json::to_string(&file_io_props)?;
    let metadata_location = table
        .metadata_location()
        .map(|v| v.to_string())
        .unwrap_or_default();
    let metadata = serialize_trimmed_table_metadata(table.metadata(), target_snapshot_id)?;
    let identifier = serde_json::to_string(table.identifier())?;

    let mut opts = BTreeMap::from_iter([
        ("iceberg.file_io.scheme".to_string(), file_io_scheme),
        ("iceberg.file_io.props".to_string(), file_io_props),
        ("iceberg.metadata_location".to_string(), metadata_location),
        ("iceberg.metadata".to_string(), metadata),
        ("iceberg.identifier".to_string(), identifier),
    ]);
    if let Some(statistics) = statistics {
        opts.insert(
            "iceberg.statistics".to_string(),
            serde_json::to_string(&IcebergStatisticsWire::from(statistics))?,
        );
    }
    Ok(opts)
}

/// Serializes `TableMetadata` for intra-cluster Flight transport and `TableInfo` caching while
/// trimming unreferenced historical snapshots, `snapshot-log`, `metadata-log`, dangling `refs`,
/// and historical Puffin statistics entries. Retains at most `{current_snapshot_id} ∪
/// {target_snapshot_id}` (`<= 2` snapshots) so tables with thousands of streaming commits stay
/// `< 4 KiB` on the wire instead of megabytes per query.
fn serialize_trimmed_table_metadata(
    metadata: &iceberg::spec::TableMetadata,
    target_snapshot_id: Option<i64>,
) -> Result<String> {
    let mut keep_ids = HashSet::with_capacity(2);
    if let Some(cur_id) = metadata.current_snapshot_id() {
        keep_ids.insert(cur_id);
    }
    if let Some(target_id) = target_snapshot_id {
        keep_ids.insert(target_id);
    }

    if metadata.snapshots().len() <= keep_ids.len()
        && metadata.history().len() <= keep_ids.len()
        && metadata.metadata_log().is_empty()
        && metadata.statistics_iter().len() <= keep_ids.len()
        && metadata.partition_statistics_iter().len() <= keep_ids.len()
    {
        return Ok(serde_json::to_string(metadata)?);
    }

    let mut val = serde_json::to_value(metadata)?;
    if let Some(obj) = val.as_object_mut() {
        if let Some(snaps) = obj.get_mut("snapshots").and_then(Value::as_array_mut) {
            snaps.retain(|snap| {
                snap.get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| keep_ids.contains(&id))
            });
        }
        if let Some(refs) = obj.get_mut("refs").and_then(Value::as_object_mut) {
            refs.retain(|_, r| {
                r.get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| keep_ids.contains(&id))
            });
        }
        if let Some(snap_log) = obj.get_mut("snapshot-log").and_then(Value::as_array_mut) {
            snap_log.retain(|entry| {
                entry
                    .get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| keep_ids.contains(&id))
            });
        }
        if let Some(meta_log) = obj.get_mut("metadata-log").and_then(Value::as_array_mut) {
            meta_log.clear();
        }
        if let Some(stats) = obj.get_mut("statistics").and_then(Value::as_array_mut) {
            stats.retain(|entry| {
                entry
                    .get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| keep_ids.contains(&id))
            });
        }
        if let Some(part_stats) = obj
            .get_mut("partition-statistics")
            .and_then(Value::as_array_mut)
        {
            part_stats.retain(|entry| {
                entry
                    .get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| keep_ids.contains(&id))
            });
        }
    }
    Ok(serde_json::to_string(&val)?)
}

pub(crate) fn parse_engine_options(
    options: &BTreeMap<String, String>,
) -> Result<(iceberg::table::Table, Option<Arc<IcebergStatistics>>)> {
    let file_io_scheme = options.get("iceberg.file_io.scheme").ok_or_else(|| {
        ErrorCode::ReadTableDataError(
            "Rebuild iceberg table failed: Missing iceberg.file_io.scheme",
        )
    })?;

    let file_io_props: HashMap<String, String> =
        serde_json::from_str(options.get("iceberg.file_io.props").ok_or_else(|| {
            ErrorCode::ReadTableDataError(
                "Rebuild iceberg table failed: Missing iceberg.file_io.props",
            )
        })?)?;

    let metadata_location = options
        .get("iceberg.metadata_location")
        .cloned()
        .unwrap_or_default();

    let metadata: iceberg::spec::TableMetadata =
        serde_json::from_str(options.get("iceberg.metadata").ok_or_else(|| {
            ErrorCode::ReadTableDataError("Rebuild iceberg table failed: Missing iceberg.metadata")
        })?)?;

    let identifier: iceberg::TableIdent =
        serde_json::from_str(options.get("iceberg.identifier").ok_or_else(|| {
            ErrorCode::ReadTableDataError(
                "Rebuild iceberg table failed: Missing iceberg.identifier",
            )
        })?)?;

    let statistics = options
        .get("iceberg.statistics")
        .filter(|s| !s.is_empty())
        .map(|raw| serde_json::from_str::<IcebergStatisticsWire>(raw))
        .transpose()?
        .map(|wire| Arc::new(IcebergStatistics::from(wire)));

    let file_io = FileIOBuilder::new(file_io_scheme)
        .with_props(file_io_props)
        .build()
        .map_err(|err| {
            ErrorCode::ReadTableDataError(format!("Rebuild iceberg table file io failed: {err:?}"))
        })?;

    let builder = iceberg::table::Table::builder()
        .identifier(identifier)
        .metadata(metadata)
        .file_io(file_io)
        .cache_size_bytes(128 * 1024 * 1024);
    let builder = if metadata_location.is_empty() {
        builder
    } else {
        builder.metadata_location(metadata_location)
    };
    let table = builder.build().map_err(|err| {
        ErrorCode::ReadTableDataError(format!("Rebuild iceberg table failed: {err:?}"))
    })?;

    Ok((table, statistics))
}

pub(crate) fn parse_snapshot_id(options: &BTreeMap<String, String>) -> Result<Option<i64>> {
    options
        .get(ICEBERG_SNAPSHOT_ID_OPT)
        .map(|id| {
            id.parse::<i64>().map_err(|err| {
                ErrorCode::ReadTableDataError(format!(
                    "Invalid {ICEBERG_SNAPSHOT_ID_OPT} {id}: {err}"
                ))
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use iceberg::NamespaceIdent;
    use iceberg::TableIdent;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::MAIN_BRANCH;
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

    #[test]
    fn test_wire_metadata_trims_historical_snapshots_and_supports_time_travel() -> Result<()> {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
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
        .unwrap();

        for i in 1..=500_i64 {
            let snap = Snapshot::builder()
                .with_snapshot_id(i)
                .with_parent_snapshot_id((i > 1).then_some(i - 1))
                .with_sequence_number(i)
                .with_timestamp_ms(1_700_000_000_000 + i * 1_000)
                .with_manifest_list(format!("memory:///wh/db/t/metadata/snap-{i}.avro"))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::from([(
                        "total-records".to_string(),
                        i.to_string(),
                    )]),
                })
                .with_schema_id(0)
                .with_row_range((i as u64) * 10, 10)
                .build();
            builder = builder.set_branch_snapshot(snap, MAIN_BRANCH).unwrap();
        }
        // Attach a tag to an older snapshot (id=10) in a separate metadata transaction to verify
        // dangling refs are safely pruned on wire.
        let base_meta = builder.build().unwrap().metadata;
        let full_meta = Arc::new(
            base_meta
                .into_builder(None)
                .set_ref(
                    "old_tag",
                    SnapshotReference::new(10, SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    }),
                )
                .unwrap()
                .build()
                .unwrap()
                .metadata,
        );
        let full_json_len = serde_json::to_string(full_meta.as_ref()).unwrap().len();
        assert!(full_json_len > 100_000, "full_json_len={full_json_len}");

        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::new(
                NamespaceIdent::new("db".to_string()),
                "t".to_string(),
            ))
            .metadata(full_meta)
            .metadata_location("memory:///wh/db/t/metadata/00500.metadata.json")
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();

        // Normal query wire retains only current_snapshot_id (500) -> < 4 KiB instead of > 150 KiB.
        let opts = build_engine_options(&table, None)?;
        let wire_json = opts.get("iceberg.metadata").unwrap();
        assert!(
            wire_json.len() < 4096,
            "wire_json.len()={}",
            wire_json.len()
        );
        let (rebuilt, _) = parse_engine_options(&opts)?;
        assert_eq!(rebuilt.metadata().current_snapshot_id(), Some(500));
        assert_eq!(rebuilt.metadata().snapshots().len(), 1);
        assert!(rebuilt.metadata().snapshot_by_id(500).is_some());

        // Time-travel wire retains both current (500) and target (42) snapshots cleanly.
        let tt_opts = build_engine_options_for_snapshot(&table, Some(42), None)?;
        let (tt_rebuilt, _) = parse_engine_options(&tt_opts)?;
        assert_eq!(tt_rebuilt.metadata().snapshots().len(), 2);
        assert!(tt_rebuilt.metadata().snapshot_by_id(42).is_some());
        assert!(tt_rebuilt.metadata().snapshot_by_id(500).is_some());
        Ok(())
    }
}
