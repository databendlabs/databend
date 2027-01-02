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
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::io::FileIOBuilder;

use super::statistics::IcebergStatistics;
use super::statistics::IcebergStatisticsWire;

/// Set by [`crate::IcebergTable::navigate_to`] so that every node rebuilding the table from
/// `engine_options` scans the exact same historical snapshot as the coordinator.
pub(crate) const ICEBERG_SNAPSHOT_ID_OPT: &str = "iceberg.snapshot_id";

pub(crate) fn build_engine_options(
    table: &iceberg::table::Table,
    statistics: Option<&IcebergStatistics>,
) -> Result<BTreeMap<String, String>> {
    let (file_io_scheme, file_io_props, _) = table.file_io().clone().into_builder().into_parts();
    let file_io_props = serde_json::to_string(&file_io_props)?;
    let metadata_location = table
        .metadata_location()
        .map(|v| v.to_string())
        .unwrap_or_default();
    let metadata = serde_json::to_string(table.metadata())?;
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
