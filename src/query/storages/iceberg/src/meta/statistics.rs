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

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_base::base::OrderedFloat;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::statistics;
use databend_common_catalog::statistics::BasicColumnStatistics;
use databend_common_catalog::table::ColumnStatisticsProvider;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::TableField;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Decimal;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::F32;
use databend_common_expression::types::F64;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::Number;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFileFormat;
use iceberg::spec::Datum;
use iceberg::spec::ManifestContentType;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::PrimitiveType;
use log::warn;

use super::lineage::resolve_manifest_entries_lineage;
use super::manifest_index::SnapshotManifestEntry;
use super::manifest_index::SnapshotManifestIndex;
use super::manifest_index::approx_partition_struct_bytes;
use super::manifest_io::load_manifest_cached;
use super::manifest_io::load_manifest_list_with_io;
use super::ndv::derive_column_ndv;
use super::ndv::extract_puffin_ndvs;
use super::schema::get_table_schema;
use crate::io::IcebergFileIO;
use crate::read::delete_index::SnapshotDeleteIndex;
use crate::read::file_stats::MAX_INDEXED_BYTES_PER_SNAPSHOT;
use crate::read::file_stats::MAX_INDEXED_FILES_PER_SNAPSHOT;
use crate::read::file_stats::collect_prunable_field_types_excluding;
use crate::read::file_stats::extract_data_file_meta;

#[derive(Debug, Clone, Default)]
pub struct IcebergStatistics {
    /// Number of records in this table
    pub record_count: u64,
    /// Total table size in bytes
    pub file_size_in_bytes: u64,
    /// Number of manifest files in this table
    pub number_of_manifest_files: u64,
    /// Number of data files in this table
    pub number_of_data_files: u64,
    /// Whether the snapshot has live position or equality delete files, making data-file
    /// row/null counts upper bounds rather than exact surviving counts.
    pub has_delete_files: bool,

    /// Computed statistics for each column
    pub computed_statistics: HashMap<ColumnId, statistics::BasicColumnStatistics>,
}

// Ephemeral intra-cluster engine-options transport wire. Preserves base facts and any derived
// or Puffin NDV point estimate so workers and coordinators share identical statistics.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct IcebergStatisticsWire {
    record_count: u64,
    file_size_in_bytes: u64,
    number_of_manifest_files: u64,
    number_of_data_files: u64,
    #[serde(default)]
    has_delete_files: bool,
    computed_statistics: HashMap<ColumnId, IcebergColumnStatisticsWire>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct IcebergColumnStatisticsWire {
    min: Option<databend_common_statistics::Datum>,
    max: Option<databend_common_statistics::Datum>,
    null_count: u64,
    in_memory_size: u64,
    #[serde(default)]
    ndv_point: Option<f64>,
}

impl From<&IcebergStatistics> for IcebergStatisticsWire {
    fn from(stats: &IcebergStatistics) -> Self {
        Self {
            record_count: stats.record_count,
            file_size_in_bytes: stats.file_size_in_bytes,
            number_of_manifest_files: stats.number_of_manifest_files,
            number_of_data_files: stats.number_of_data_files,
            has_delete_files: stats.has_delete_files,
            computed_statistics: stats
                .computed_statistics
                .iter()
                .map(|(id, column)| {
                    (*id, IcebergColumnStatisticsWire {
                        min: column.min().cloned(),
                        max: column.max().cloned(),
                        null_count: column.null_count(),
                        in_memory_size: column.in_memory_size(),
                        ndv_point: column.ndv().expected,
                    })
                })
                .collect(),
        }
    }
}

impl From<IcebergStatisticsWire> for IcebergStatistics {
    fn from(stats: IcebergStatisticsWire) -> Self {
        Self {
            record_count: stats.record_count,
            file_size_in_bytes: stats.file_size_in_bytes,
            number_of_manifest_files: stats.number_of_manifest_files,
            number_of_data_files: stats.number_of_data_files,
            has_delete_files: stats.has_delete_files,
            computed_statistics: stats
                .computed_statistics
                .into_iter()
                .filter_map(|(id, column)| {
                    column_statistics_with_ndv(
                        id,
                        column.min,
                        column.max,
                        column.null_count,
                        column.in_memory_size,
                        stats.record_count,
                        column.ndv_point,
                    )
                    .map(|column| (id, column))
                })
                .collect(),
        }
    }
}

impl IcebergStatistics {
    /// Get statistics of an iceberg table.
    pub async fn parse(table: &iceberg::table::Table) -> Result<IcebergStatistics> {
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(IcebergStatistics::default());
        };
        Self::parse_snapshot(table, snapshot).await
    }

    /// Get statistics of the given snapshot.
    ///
    /// Time travel reads a historical snapshot, so its row counts and column bounds must be
    /// computed from that snapshot's manifests instead of the current one.
    pub async fn parse_snapshot(
        table: &iceberg::table::Table,
        snapshot: &iceberg::spec::Snapshot,
    ) -> Result<IcebergStatistics> {
        Self::parse_snapshot_with_manifest_index(table, snapshot)
            .await
            .map(|(stats, _)| stats)
    }

    pub(crate) async fn parse_snapshot_with_manifest_index(
        table: &iceberg::table::Table,
        snapshot: &iceberg::spec::Snapshot,
    ) -> Result<(IcebergStatistics, Option<(usize, SnapshotManifestIndex)>)> {
        const MANIFEST_LOAD_CONCURRENCY: usize = 32;

        let table = table.clone();
        let snapshot = snapshot.clone();
        let fut = async move {
            let mut column_sizes: HashMap<i32, u64> = HashMap::new();
            let mut value_counts: HashMap<i32, u64> = HashMap::new();
            let mut null_value_counts: HashMap<i32, u64> = HashMap::new();
            let mut nan_value_counts: HashMap<i32, u64> = HashMap::new();
            let mut lower_bounds: HashMap<i32, Datum> = HashMap::new();
            let mut upper_bounds: HashMap<i32, Datum> = HashMap::new();

            let mut statistics = IcebergStatistics::default();
            let table_schema = get_table_schema(&table)?;
            let mut initial_default_ids = std::collections::HashSet::new();
            for schema in table.metadata().schemas_iter() {
                for f in schema.as_struct().fields() {
                    if f.initial_default.is_some() {
                        initial_default_ids.insert(f.id);
                    }
                }
            }
            let prunable_fields =
                collect_prunable_field_types_excluding(&table_schema, &initial_default_ids);
            let mut staged_entries: Option<Vec<SnapshotManifestEntry>> = Some(Vec::new());
            let mut current_prefix = {
                let loc = table.metadata().location().trim_end_matches('/');
                if loc.is_empty() {
                    String::new()
                } else {
                    format!("{loc}/")
                }
            };
            let mut interned_partitions: std::collections::HashSet<Arc<iceberg::spec::Struct>> =
                std::collections::HashSet::new();
            let mut delete_index = SnapshotDeleteIndex::default();
            let mut file_index_bytes: usize = 0;
            let mut all_parquet_files = true;
            let mut all_files_filter_direct_safe = true;

            let ice_file_io = Arc::new(IcebergFileIO::new(
                table.file_io().clone(),
                table.metadata().location(),
            ));
            let manifest_list =
                load_manifest_list_with_io(&table, &snapshot, ice_file_io.as_ref()).await?;

            let snapshot_schema = snapshot.schema(table.metadata()).map_err(|err| {
                ErrorCode::TableSchemaMismatch(format!("Iceberg snapshot schema: {err}"))
            })?;

            let manifest_entries = manifest_list.entries().to_vec();
            statistics.number_of_manifest_files = manifest_entries.len() as u64;
            let concurrency = MANIFEST_LOAD_CONCURRENCY.min(manifest_entries.len()).max(1);
            let file_io = table.file_io().clone();

            let mut manifest_stream = stream::iter(manifest_entries)
                .map(|manifest_file| {
                    let ice_file_io = ice_file_io.clone();
                    let file_io = file_io.clone();
                    async move {
                        let manifest =
                            load_manifest_cached(ice_file_io.as_ref(), &file_io, &manifest_file)
                                .await?;
                        Ok::<_, ErrorCode>((manifest_file, manifest))
                    }
                })
                .buffer_unordered(concurrency);

            // Aggregate each manifest as it arrives while indexing all live v2/v3 delete entries
            // and v3 row-lineage ranges (`first_row_id`, `data_sequence_number`).
            while let Some((manifest_file, manifest)) = manifest_stream.try_next().await? {
                let spec_id = manifest_file.partition_spec_id;
                let entry_lineage =
                    resolve_manifest_entries_lineage(&manifest_file, manifest.entries());
                for (entry, lineage) in manifest.entries().iter().zip(entry_lineage) {
                    let Some((first_row_id, data_seq)) = lineage else {
                        continue;
                    };
                    let data_file = entry.data_file();
                    if manifest_file.content == ManifestContentType::Deletes
                        || data_file.content_type() != DataContentType::Data
                    {
                        statistics.has_delete_files = true;
                        delete_index.insert_delete_file(
                            table.metadata(),
                            spec_id,
                            data_seq,
                            data_file,
                        )?;
                        continue;
                    }

                    statistics.record_count += data_file.record_count();
                    statistics.file_size_in_bytes += data_file.file_size_in_bytes();
                    statistics.number_of_data_files += 1;
                    if data_file.file_format() != DataFileFormat::Parquet {
                        all_parquet_files = false;
                    }

                    if let Some(entries) = staged_entries.as_mut() {
                        if entries.len() < MAX_INDEXED_FILES_PER_SNAPSHOT {
                            let file_path = entry.file_path();
                            if !file_path.starts_with(&current_prefix) {
                                let keep_len = common_slash_prefix(&current_prefix, file_path);
                                let delta = &current_prefix[keep_len..];
                                if !delta.is_empty() {
                                    for prev in entries.iter_mut() {
                                        let mut expanded = String::with_capacity(
                                            delta.len() + prev.relative_path.len(),
                                        );
                                        expanded.push_str(delta);
                                        expanded.push_str(&prev.relative_path);
                                        prev.relative_path = expanded.into_boxed_str();
                                    }
                                    file_index_bytes = file_index_bytes
                                        .saturating_add(entries.len().saturating_mul(delta.len()));
                                    current_prefix.truncate(keep_len);
                                }
                            }

                            let spec_opt = table
                                .metadata()
                                .partition_spec_by_id(spec_id)
                                .map(|s| s.as_ref());
                            let (meta, filter_safe) = extract_data_file_meta(
                                data_file,
                                spec_id,
                                spec_opt,
                                &snapshot_schema,
                                &prunable_fields,
                            );
                            all_files_filter_direct_safe &= filter_safe;
                            let (partition, part_bytes) = if let Some(existing) =
                                interned_partitions.get(data_file.partition())
                            {
                                (existing.clone(), 0)
                            } else {
                                let arc = Arc::new(data_file.partition().clone());
                                let bytes = approx_partition_struct_bytes(&arc);
                                interned_partitions.insert(arc.clone());
                                (arc, bytes)
                            };
                            let manifest_entry = SnapshotManifestEntry {
                                relative_path: file_path[current_prefix.len()..].into(),
                                file_size_in_bytes: data_file.file_size_in_bytes(),
                                partition,
                                meta,
                                deletes: Box::new([]),
                                first_row_id,
                                data_sequence_number: Some(data_seq),
                            };
                            let added_bytes = manifest_entry
                                .approx_mem_bytes_excluding_partition()
                                .saturating_add(part_bytes);
                            if file_index_bytes.saturating_add(added_bytes)
                                <= MAX_INDEXED_BYTES_PER_SNAPSHOT
                            {
                                file_index_bytes += added_bytes;
                                entries.push(manifest_entry);
                            } else {
                                staged_entries = None;
                                interned_partitions.clear();
                            }
                        } else {
                            staged_entries = None;
                            interned_partitions.clear();
                        }
                    }

                    for (col_id, size) in data_file.column_sizes() {
                        *column_sizes.entry(*col_id).or_default() += size;
                    }
                    for (col_id, count) in data_file.value_counts() {
                        *value_counts.entry(*col_id).or_default() += count;
                    }
                    for (col_id, count) in data_file.null_value_counts() {
                        *null_value_counts.entry(*col_id).or_default() += count;
                    }
                    for (col_id, count) in data_file.nan_value_counts() {
                        *nan_value_counts.entry(*col_id).or_default() += *count;
                    }

                    for (&col_id, new_value) in data_file.lower_bounds() {
                        lower_bounds
                            .entry(col_id)
                            .and_modify(|existing_value| {
                                if new_value < existing_value {
                                    *existing_value = new_value.clone();
                                }
                            })
                            .or_insert_with(|| new_value.clone());
                    }

                    for (&col_id, new_value) in data_file.upper_bounds() {
                        upper_bounds
                            .entry(col_id)
                            .and_modify(|existing_value| {
                                if new_value > existing_value {
                                    *existing_value = new_value.clone();
                                }
                            })
                            .or_insert_with(|| new_value.clone());
                    }
                }
            }

            let puffin_ndvs = extract_puffin_ndvs(
                table.metadata(),
                &snapshot,
                statistics.record_count,
                statistics.has_delete_files,
            );
            let mut tuple_leaf_ids = std::collections::HashSet::new();
            for f in table_schema.fields() {
                if matches!(
                    f.data_type().remove_nullable(),
                    databend_common_expression::TableDataType::Tuple { .. }
                ) {
                    let span = f.data_type().num_leaf_columns() as u32;
                    for offset in 0..span {
                        if let Some(id) = f.column_id.checked_add(offset) {
                            tuple_leaf_ids.insert(id);
                        }
                    }
                }
            }

            let mut computed_statistics = HashMap::new();
            for field in table_schema.fields() {
                // Iceberg manifests only record column statistics for primitive fields, and
                // `Metadata::add_table` derives `field.column_id .. field.column_id + span` for
                // `Tuple` children; skip non-primitive containers, `Variant`, and columns with
                // Iceberg v3 `initial-default` (whose historical files omit manifest bounds).
                if tuple_leaf_ids.contains(&field.column_id)
                    || initial_default_ids.contains(&(field.column_id as i32))
                    || matches!(
                        field.data_type().remove_nullable(),
                        databend_common_expression::TableDataType::Tuple { .. }
                            | databend_common_expression::TableDataType::Array(_)
                            | databend_common_expression::TableDataType::Map(_)
                            | databend_common_expression::TableDataType::Variant
                    )
                {
                    continue;
                }
                // A column that the scanned snapshot does not know about has no files in it, so
                // it can only report nulls. Lookups stay on the field id, which both schemas share.
                let known_in_snapshot = snapshot_schema
                    .field_by_id(field.column_id as i32)
                    .is_some();
                let column_stats = if known_in_snapshot {
                    get_column_stats(
                        field,
                        &column_sizes,
                        &lower_bounds,
                        &upper_bounds,
                        &null_value_counts,
                        &puffin_ndvs,
                        statistics.record_count,
                    )
                } else {
                    column_statistics(
                        field.column_id,
                        None,
                        None,
                        statistics.record_count,
                        0,
                        statistics.record_count,
                    )
                };
                if let Some(column_stats) = column_stats {
                    computed_statistics.insert(field.column_id, column_stats);
                }
            }

            let index_entries = staged_entries.and_then(|mut staged| {
                if !delete_index.is_empty() {
                    let mut full_path_buf = String::new();
                    for entry in &mut staged {
                        let base_bytes = entry.approx_mem_bytes_excluding_partition();
                        let lookup_path: &str = if current_prefix.is_empty() {
                            &entry.relative_path
                        } else {
                            full_path_buf.clear();
                            full_path_buf.push_str(&current_prefix);
                            full_path_buf.push_str(&entry.relative_path);
                            &full_path_buf
                        };
                        entry.deletes = delete_index
                            .resolve_for_data_file(
                                lookup_path,
                                entry.meta.partition_spec_id,
                                &entry.partition,
                                entry.data_sequence_number.unwrap_or(0),
                            )
                            .into_boxed_slice();
                        let delta_bytes = entry
                            .approx_mem_bytes_excluding_partition()
                            .saturating_sub(base_bytes);
                        file_index_bytes = file_index_bytes.saturating_add(delta_bytes);
                        if file_index_bytes > MAX_INDEXED_BYTES_PER_SNAPSHOT {
                            return None;
                        }
                    }
                }
                Some(staged)
            });

            let can_direct_plan_unfiltered = all_parquet_files;
            let can_direct_plan_filtered =
                can_direct_plan_unfiltered && all_files_filter_direct_safe;
            let prefix_arc: Arc<str> = Arc::from(current_prefix.as_str());
            let manifest_index = index_entries.map(|entries| {
                (
                    file_index_bytes,
                    SnapshotManifestIndex::new_with_prefix(
                        prefix_arc,
                        entries,
                        can_direct_plan_unfiltered,
                        can_direct_plan_filtered,
                    ),
                )
            });
            statistics.computed_statistics = computed_statistics;
            Ok((statistics, manifest_index))
        };

        GlobalQueryRuntime::run("IcebergStatistics::parse_snapshot", fut).await
    }
}

impl ColumnStatisticsProvider for IcebergStatistics {
    fn column_statistics(&self, column_id: ColumnId) -> Option<&statistics::BasicColumnStatistics> {
        self.computed_statistics.get(&column_id)
    }

    fn num_rows(&self) -> Option<u64> {
        Some(self.record_count)
    }

    fn stats_num_rows(&self) -> Option<u64> {
        Some(self.record_count)
    }

    fn has_inexact_row_count(&self) -> bool {
        self.has_delete_files && self.record_count > 0
    }

    fn average_size(&self, column_id: ColumnId) -> Option<u64> {
        self.computed_statistics
            .get(&column_id)
            .and_then(|v| v.in_memory_size().checked_div(self.record_count))
    }
}

/// Returns the byte length of the longest common prefix of `a` and `b` ending with `'/'` (`0` if none).
fn common_slash_prefix(a: &str, b: &str) -> usize {
    let mut last_slash_end = 0;
    for (idx, (ba, bb)) in a.bytes().zip(b.bytes()).enumerate() {
        if ba != bb {
            break;
        }
        if ba == b'/' {
            last_slash_end = idx + 1;
        }
    }
    last_slash_end
}

/// Try get [`ColumnStatistics`] for one column.
fn get_column_stats(
    field: &TableField,
    column_size: &HashMap<i32, u64>,
    lower: &HashMap<i32, Datum>,
    upper: &HashMap<i32, Datum>,
    null_counts: &HashMap<i32, u64>,
    puffin_ndvs: &HashMap<i32, u64>,
    num_rows: u64,
) -> Option<BasicColumnStatistics> {
    let iceberg_col_id = field.column_id as i32;
    column_statistics_with_ndv(
        field.column_id,
        lower
            .get(&iceberg_col_id)
            .and_then(|d| parse_datum_bound(d, false))
            .and_then(Scalar::to_datum),
        upper
            .get(&iceberg_col_id)
            .and_then(|d| parse_datum_bound(d, true))
            .and_then(Scalar::to_datum),
        null_counts
            .get(&iceberg_col_id)
            .copied()
            .unwrap_or_default(),
        column_size
            .get(&iceberg_col_id)
            .copied()
            .unwrap_or_default(),
        num_rows,
        puffin_ndvs.get(&iceberg_col_id).map(|&v| v as f64),
    )
}

fn column_statistics(
    column_id: ColumnId,
    min: Option<databend_common_statistics::Datum>,
    max: Option<databend_common_statistics::Datum>,
    null_count: u64,
    in_memory_size: u64,
    num_rows: u64,
) -> Option<BasicColumnStatistics> {
    column_statistics_with_ndv(
        column_id,
        min,
        max,
        null_count,
        in_memory_size,
        num_rows,
        None,
    )
}

/// Derives [`BasicColumnStatistics`] from Puffin NDV metadata (when present) or manifest bounds
/// and compressed byte density. One-sided bounds are dropped; invalid statistics drop the column.
fn column_statistics_with_ndv(
    column_id: ColumnId,
    min: Option<databend_common_statistics::Datum>,
    max: Option<databend_common_statistics::Datum>,
    null_count: u64,
    in_memory_size: u64,
    num_rows: u64,
    explicit_ndv_point: Option<f64>,
) -> Option<BasicColumnStatistics> {
    let (min, max) = match (min, max) {
        (Some(min), Some(max)) => (Some(min), Some(max)),
        _ => (None, None),
    };
    let upper = |num_rows| {
        BasicColumnStatistics::ndv_upper_bound(min.as_ref(), max.as_ref(), null_count, num_rows)
    };
    let domain = upper(None);
    let upper = upper(Some(num_rows));
    let non_null_rows = num_rows.saturating_sub(null_count);
    let ndv = derive_column_ndv(
        domain,
        upper,
        non_null_rows,
        in_memory_size,
        explicit_ndv_point,
    );
    BasicColumnStatistics::new(min, max, null_count, in_memory_size, ndv, Some(num_rows))
        .inspect_err(|err| warn!("drop invalid iceberg statistics of column {column_id}: {err}"))
        .ok()
}

/// Parses an Iceberg manifest lower/upper bound [`Datum`] to a conservative Databend [`Scalar`].
/// For v3 nanosecond timestamps (`TimestampNs` / `TimestamptzNs`), lower bounds floor to
/// microseconds while upper bounds ceil to microseconds so sub-microsecond timestamps are never
/// false-pruned.
pub(crate) fn parse_datum_bound(data: &Datum, is_upper_bound: bool) -> Option<Scalar> {
    parse_primitive_literal_bound(data.data_type(), data.literal(), is_upper_bound)
}

pub(crate) fn parse_primitive_literal_bound(
    prim_type: &PrimitiveType,
    literal: &PrimitiveLiteral,
    is_upper_bound: bool,
) -> Option<Scalar> {
    match (prim_type, literal) {
        (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => Some(Scalar::Date(*days)),
        (PrimitiveType::Timestamp | PrimitiveType::Timestamptz, PrimitiveLiteral::Long(us)) => {
            Some(Scalar::Timestamp(*us))
        }
        (PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(ns)) => {
            let q = ns.div_euclid(1_000);
            let us = if is_upper_bound && ns.rem_euclid(1_000) != 0 {
                q.saturating_add(1)
            } else {
                q
            };
            Some(Scalar::Timestamp(us))
        }
        (_, PrimitiveLiteral::Boolean(v)) => Some(Scalar::Boolean(*v)),
        (_, PrimitiveLiteral::Int(v)) => Some(Scalar::Number(i32::upcast_scalar(*v))),
        (_, PrimitiveLiteral::Long(v)) => Some(Int64Type::upcast_scalar(*v)),
        (_, PrimitiveLiteral::Float(v)) => {
            Some(Scalar::Number(F32::upcast_scalar(OrderedFloat::from(v.0))))
        }
        (_, PrimitiveLiteral::Double(v)) => {
            Some(Scalar::Number(F64::upcast_scalar(OrderedFloat::from(v.0))))
        }
        (_, PrimitiveLiteral::String(v)) => Some(Scalar::String(v.clone())),
        (_, PrimitiveLiteral::Binary(v)) => Some(Scalar::Binary(v.clone())),
        // Iceberg use i128 to represent decimal
        (PrimitiveType::Decimal { precision, scale }, PrimitiveLiteral::Int128(v)) => Some(
            Scalar::Decimal(
                v.to_scalar(DecimalSize::new_unchecked(*precision as u8, *scale as u8)),
            ),
        ),
        (_, PrimitiveLiteral::Int128(_)) => None,
        // Iceberg UUID columns map to 16-byte big-endian Binary in Databend.
        (_, PrimitiveLiteral::UInt128(v)) => Some(Scalar::Binary(v.to_be_bytes().to_vec())),
        (_, PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin) => None,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_statistics::NdvEstimate;

    use super::*;

    #[test]
    fn test_statistics_engine_options_round_trip() -> Result<()> {
        let column = column_statistics(
            7,
            Some(databend_common_statistics::Datum::Int(1)),
            Some(databend_common_statistics::Datum::Int(50)),
            20,
            800,
            100,
        )
        .unwrap();
        // 80 non-NULL rows over 50 values are taken to hold all of them.
        assert_eq!(column.ndv(), NdvEstimate::exact(50.0));
        let stats = IcebergStatistics {
            record_count: 100,
            file_size_in_bytes: 800,
            number_of_manifest_files: 2,
            number_of_data_files: 3,
            has_delete_files: true,
            computed_statistics: HashMap::from([(7, column.clone())]),
        };
        let json = serde_json::to_string(&IcebergStatisticsWire::from(&stats))?;
        let wire: IcebergStatisticsWire = serde_json::from_str(&json)?;
        let replay = IcebergStatistics::from(wire);
        assert_eq!(replay.record_count, stats.record_count);
        assert_eq!(replay.file_size_in_bytes, stats.file_size_in_bytes);
        assert_eq!(
            replay.number_of_manifest_files,
            stats.number_of_manifest_files
        );
        assert_eq!(replay.number_of_data_files, stats.number_of_data_files);
        assert!(replay.has_delete_files);
        assert_eq!(replay.column_statistics(7), Some(&column));

        // Explicit NDV points (e.g. from Puffin sketches or manifest stride estimates) round-trip
        // faithfully across engine_options so distributed nodes share identical statistics.
        let expected_with_ndv = BasicColumnStatistics::new(
            column.min().cloned(),
            column.max().cloned(),
            20,
            800,
            NdvEstimate::new(10.0, 50.0),
            Some(100),
        )
        .unwrap();
        let mut with_ndv = stats;
        with_ndv
            .computed_statistics
            .insert(7, expected_with_ndv.clone());
        let json = serde_json::to_string(&IcebergStatisticsWire::from(&with_ndv))?;
        let wire: IcebergStatisticsWire = serde_json::from_str(&json)?;
        let replay = IcebergStatistics::from(wire);
        assert_eq!(replay.column_statistics(7), Some(&expected_with_ndv));
        Ok(())
    }

    #[test]
    fn test_zero_ndv_engine_options_round_trip() -> Result<()> {
        // An all-NULL column and a column in a zero-row snapshot both have
        // exact zero NDV, reconstructible from the transported row/NULL counts.
        for num_rows in [100, 0] {
            let column = column_statistics(7, None, None, num_rows, 0, num_rows).unwrap();
            assert_eq!(column.ndv(), NdvEstimate::exact(0.0));
            let stats = IcebergStatistics {
                record_count: num_rows,
                computed_statistics: HashMap::from([(7, column.clone())]),
                ..Default::default()
            };
            let json = serde_json::to_string(&IcebergStatisticsWire::from(&stats))?;
            let wire: IcebergStatisticsWire = serde_json::from_str(&json)?;
            let replay = IcebergStatistics::from(wire);
            assert_eq!(replay.record_count, num_rows);
            assert_eq!(replay.column_statistics(7), Some(&column));
        }
        Ok(())
    }

    #[test]
    fn test_ndv_of_dense_and_sparse_domains() {
        use databend_common_statistics::Datum;
        let ndv = |min, max, num_rows| {
            column_statistics(7, Some(min), Some(max), 0, 0, num_rows)
                .unwrap()
                .ndv()
        };
        // A dense key, up to one row per value.
        assert_eq!(
            ndv(Datum::Int(1), Datum::Int(100), 100),
            NdvEstimate::exact(100.0)
        );
        // A sparse key can have any number of values.
        assert_eq!(
            ndv(Datum::Int(1), Datum::Int(101), 100),
            NdvEstimate::upper_bound(100.0)
        );
        // Strings have no discrete domain.
        assert_eq!(
            ndv(
                Datum::Bytes(b"a".to_vec()),
                Datum::Bytes(b"b".to_vec()),
                100
            ),
            NdvEstimate::upper_bound(100.0)
        );
    }

    #[test]
    fn test_invalid_or_one_sided_statistics() {
        // One-sided bounds keep the column's facts without bounds.
        let column = column_statistics(
            7,
            Some(databend_common_statistics::Datum::Int(1)),
            None,
            20,
            800,
            100,
        )
        .unwrap();
        assert_eq!(column.min(), None);
        assert_eq!(column.ndv(), NdvEstimate::upper_bound(80.0));
        // Invalid statistics drop the column.
        assert!(column_statistics(7, None, None, 101, 0, 100).is_none());
    }

    #[test]
    fn test_parse_datum_bound_scales_v3_nanosecond_timestamps_conservatively() {
        // Exact microsecond in nanoseconds: lower == upper == 1_700_000_000_123_456 us.
        let exact_ns = Datum::timestamp_nanos(1_700_000_000_123_456_000);
        assert_eq!(
            parse_datum_bound(&exact_ns, false),
            Some(Scalar::Timestamp(1_700_000_000_123_456))
        );
        assert_eq!(
            parse_datum_bound(&exact_ns, true),
            Some(Scalar::Timestamp(1_700_000_000_123_456))
        );

        // Positive sub-microsecond: floors lower bound, ceils upper bound.
        let sub_pos = Datum::timestamptz_nanos(1_700_000_000_123_456_789);
        assert_eq!(
            parse_datum_bound(&sub_pos, false),
            Some(Scalar::Timestamp(1_700_000_000_123_456))
        );
        assert_eq!(
            parse_datum_bound(&sub_pos, true),
            Some(Scalar::Timestamp(1_700_000_000_123_457))
        );

        // Negative pre-1970 sub-microsecond (-1500 ns == -1.5 us -> [-2 us, -1 us]).
        let sub_neg = Datum::timestamp_nanos(-1_500);
        assert_eq!(
            parse_datum_bound(&sub_neg, false),
            Some(Scalar::Timestamp(-2))
        );
        assert_eq!(
            parse_datum_bound(&sub_neg, true),
            Some(Scalar::Timestamp(-1))
        );
    }
}
