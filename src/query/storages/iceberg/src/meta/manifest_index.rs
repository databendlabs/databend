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

//! Immutable per-snapshot in-memory manifest file index for zero-IO Iceberg file pruning.
//!
//! When `IcebergStatistics` parses an Iceberg snapshot's manifests (32-way concurrent load),
//! it retains a sorted `Vec<SnapshotManifestEntry>` (bounded by `MAX_INDEXED_FILES_PER_SNAPSHOT`
//! and `MAX_INDEXED_BYTES_PER_SNAPSHOT`, within the node-wide `MAX_GLOBAL_FILE_INDEX_BYTES` LRU).
//!
//! - For Parquet-only snapshots without position/equality delete files (`can_direct_plan == true`)
//!   whose snapshot schema matches the table's current schema, `plan_partitions` prunes files
//!   directly in memory via [`RangePrunerCreator`] in microseconds with **0 S3 manifest downloads
//!   and 0 Avro decoding**, while sorting entries by file path for deterministic `Mod` node
//!   affinity and query-result-cache SHA256 digests.
//! - For snapshots with delete files, ORC files, or historical schema changes, `get_meta` still
//!   serves `O(log N)` binary-search lookups of per-file column bounds and `partition_spec_id`
//!   without retaining a separate `HashMap<String, IcebergDataFileMeta>`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_storages_parquet::DeleteTask;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use iceberg::spec::Literal;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::Struct;
use iceberg::spec::TableMetadata;

use super::partition_pruner::IcebergPartitionPruner;
use crate::read::file_stats::IcebergDataFileMeta;
use crate::read::plan::append_parquet_file_parts;
use crate::read::plan::spec_identity_source_ids;

#[derive(Clone, Debug)]
pub(crate) struct SnapshotManifestEntry {
    pub relative_path: Box<str>,
    pub file_size_in_bytes: u64,
    pub partition: Arc<Struct>,
    pub meta: IcebergDataFileMeta,
    pub deletes: Box<[DeleteTask]>,
    pub first_row_id: Option<i64>,
    pub data_sequence_number: Option<i64>,
}

pub(crate) fn approx_partition_struct_bytes(partition: &Struct) -> usize {
    partition
        .fields()
        .iter()
        .map(|slot| {
            let extra = match slot {
                Some(Literal::Primitive(PrimitiveLiteral::String(s))) => s.capacity(),
                Some(Literal::Primitive(PrimitiveLiteral::Binary(b))) => b.capacity(),
                _ => 0,
            };
            std::mem::size_of::<Option<Literal>>() + extra
        })
        .sum()
}

impl SnapshotManifestEntry {
    /// Approximate per-entry heap + struct bytes excluding shared `Arc<Struct>` partition bytes
    /// (which `IcebergStatistics` charges once per unique interned partition tuple).
    pub fn approx_mem_bytes_excluding_partition(&self) -> usize {
        let deletes_bytes: usize = self
            .deletes
            .iter()
            .map(|d| {
                std::mem::size_of::<DeleteTask>()
                    + d.path.capacity()
                    + d.equality_ids.capacity() * std::mem::size_of::<i32>()
            })
            .sum();
        self.meta.approx_mem_bytes(self.relative_path.len())
            + std::mem::size_of::<Box<str>>()
            + std::mem::size_of::<Arc<Struct>>()
            + std::mem::size_of::<Box<[DeleteTask]>>()
            + std::mem::size_of::<u64>()
            + std::mem::size_of::<Option<i64>>() * 2
            + deletes_bytes
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SnapshotManifestIndex {
    path_prefix: Arc<str>,
    entries: Vec<SnapshotManifestEntry>,
    can_direct_plan_unfiltered: bool,
    can_direct_plan_filtered: bool,
}

impl SnapshotManifestIndex {
    #[cfg(test)]
    pub fn new(
        entries: Vec<SnapshotManifestEntry>,
        can_direct_plan_unfiltered: bool,
        can_direct_plan_filtered: bool,
    ) -> Self {
        Self::new_with_prefix(
            Arc::from(""),
            entries,
            can_direct_plan_unfiltered,
            can_direct_plan_filtered,
        )
    }

    pub fn new_with_prefix(
        path_prefix: Arc<str>,
        mut entries: Vec<SnapshotManifestEntry>,
        can_direct_plan_unfiltered: bool,
        can_direct_plan_filtered: bool,
    ) -> Self {
        entries.sort_unstable_by(|a, b| a.relative_path.cmp(&b.relative_path));
        Self {
            path_prefix,
            entries,
            can_direct_plan_unfiltered,
            can_direct_plan_filtered: can_direct_plan_unfiltered && can_direct_plan_filtered,
        }
    }

    pub fn can_direct_plan(&self, has_filters: bool) -> bool {
        if has_filters {
            self.can_direct_plan_filtered
        } else {
            self.can_direct_plan_unfiltered
        }
    }

    pub fn entries(&self) -> &[SnapshotManifestEntry] {
        &self.entries
    }

    pub fn full_path<'a>(&'a self, entry: &'a SnapshotManifestEntry) -> Cow<'a, str> {
        if self.path_prefix.is_empty() {
            Cow::Borrowed(&entry.relative_path)
        } else {
            let mut full =
                String::with_capacity(self.path_prefix.len() + entry.relative_path.len());
            full.push_str(&self.path_prefix);
            full.push_str(&entry.relative_path);
            Cow::Owned(full)
        }
    }

    pub fn file_id_by_path(&self, path: &str) -> Option<u32> {
        let rel = path.strip_prefix(self.path_prefix.as_ref())?;
        self.entries
            .binary_search_by(|entry| entry.relative_path.as_ref().cmp(rel))
            .ok()
            .and_then(|idx| u32::try_from(idx).ok())
    }

    pub fn get_meta(&self, path: &str) -> Option<&IcebergDataFileMeta> {
        let rel = path.strip_prefix(self.path_prefix.as_ref())?;
        self.entries
            .binary_search_by(|entry| entry.relative_path.as_ref().cmp(rel))
            .ok()
            .map(|idx| &self.entries[idx].meta)
    }

    pub fn plan_partitions(
        &self,
        metadata: &TableMetadata,
        table_schema: &TableSchema,
        func_ctx: FunctionContext,
        push_downs: Option<&PushDownInfo>,
        rowgroup_hint_bytes: u64,
    ) -> Result<(PartStatistics, Partitions)> {
        let effective_filter = push_downs.and_then(|p| p.effective_filters(&BUILTIN_FUNCTIONS));
        let partition_pruner = effective_filter.as_ref().and_then(|filter| {
            IcebergPartitionPruner::try_create(metadata, table_schema, &filter.filter)
        });
        let range_pruner = if let Some(filter) = effective_filter {
            // Strip column `default_expr` (`write-default`) while preserving exact 1-based Iceberg
            // `column_id`s verbatim (never pass `next_column_id = 0` to `new_from_column_ids`,
            // which reassigns 0-based column IDs).
            let pruner_fields: Vec<TableField> = table_schema
                .fields()
                .iter()
                .map(|f| {
                    TableField::new_from_column_id(f.name(), f.data_type().clone(), f.column_id)
                })
                .collect();
            let next_column_id = pruner_fields
                .iter()
                .map(|f| f.column_id)
                .max()
                .unwrap_or(0)
                .max(table_schema.next_column_id)
                .saturating_add(1);
            let pruner_schema = Arc::new(TableSchema {
                fields: pruner_fields,
                metadata: Default::default(),
                next_column_id,
            });
            let filter_expr = filter.filter.as_expr(&BUILTIN_FUNCTIONS);
            Some(RangePrunerCreator::try_create(
                func_ctx,
                &pruner_schema,
                Some(&filter_expr),
            )?)
        } else {
            None
        };

        let field_map: Vec<(i32, ColumnId, DataType)> = table_schema
            .fields()
            .iter()
            .map(|f| {
                (
                    f.column_id as i32,
                    f.column_id,
                    DataType::from(&f.data_type().remove_nullable()),
                )
            })
            .collect();

        let spec_ids_map: HashMap<i32, Vec<i32>> = metadata
            .partition_specs_iter()
            .map(|spec| (spec.spec_id(), spec_identity_source_ids(spec)))
            .collect();
        let default_identity_ids = spec_identity_source_ids(metadata.default_partition_spec());

        let mut read_rows = 0usize;
        let mut read_bytes = 0usize;
        let has_any_pruner = partition_pruner.is_some() || range_pruner.is_some();
        let init_cap = if has_any_pruner {
            self.entries.len().min(1024)
        } else {
            self.entries.len()
        };
        let mut parts: Vec<PartInfoPtr> = Vec::with_capacity(init_cap);
        let mut partition_decision_cache: HashMap<(i32, usize), bool> = HashMap::new();

        for (entry_idx, entry) in self.entries.iter().enumerate() {
            if let Some(part_pruner) = &partition_pruner {
                let cache_key = (
                    entry.meta.partition_spec_id,
                    Arc::as_ptr(&entry.partition) as usize,
                );
                let keep_part = *partition_decision_cache
                    .entry(cache_key)
                    .or_insert_with(|| {
                        part_pruner.should_keep(entry.meta.partition_spec_id, &entry.partition)
                    });
                if !keep_part {
                    continue;
                }
            }
            if let Some(pruner) = &range_pruner {
                if entry.meta.record_count == 0 {
                    continue;
                }
                let stats = build_entry_column_stats(&entry.meta, &field_map);
                if !pruner.should_keep(
                    &RangeIndexInput::new(&stats, entry.meta.record_count, None),
                    None,
                ) {
                    continue;
                }
            }

            let file_id = u32::try_from(entry_idx).map_err(|_| {
                databend_common_exception::ErrorCode::Internal(
                    "Iceberg snapshot exceeds u32 row_id file index limit",
                )
            })?;
            read_rows += entry.meta.record_count as usize;
            read_bytes += entry.file_size_in_bytes as usize;
            let non_null_fill_ids = spec_ids_map
                .get(&entry.meta.partition_spec_id)
                .cloned()
                .unwrap_or_else(|| default_identity_ids.clone());
            let full_path = self.full_path(entry);
            append_parquet_file_parts(
                &full_path,
                entry.file_size_in_bytes,
                rowgroup_hint_bytes,
                non_null_fill_ids,
                entry.meta.to_parquet_file_stats(),
                entry.deletes.to_vec(),
                Some(file_id),
                entry.first_row_id,
                entry.data_sequence_number,
                &mut parts,
            );
        }

        let partitions_total = parts.len();
        Ok((
            PartStatistics::new_exact(read_rows, read_bytes, parts.len(), partitions_total),
            Partitions::create(PartitionsShuffleKind::Mod, parts),
        ))
    }
}

fn build_entry_column_stats(
    meta: &IcebergDataFileMeta,
    field_map: &[(i32, ColumnId, DataType)],
) -> StatisticsOfColumns {
    let mut stats = StatisticsOfColumns::new();
    for &(field_id, column_id, ref expected_ty) in field_map {
        let Ok(idx) = meta.columns.binary_search_by_key(&field_id, |b| b.field_id) else {
            continue;
        };
        let bound = &meta.columns[idx];
        if &bound.min.as_ref().infer_data_type() != expected_ty
            || &bound.max.as_ref().infer_data_type() != expected_ty
        {
            continue;
        }
        stats.insert(
            column_id,
            ColumnStatistics::new(
                bound.min.clone(),
                bound.max.clone(),
                bound.null_count,
                0,
                None,
            ),
        );
    }
    stats
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_catalog::plan::Filters;
    use databend_common_expression::Constant;
    use databend_common_expression::Expr;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_functions::local_fn;
    use databend_common_storages_parquet::ParquetFileColumnBounds;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    fn test_metadata() -> TableMetadata {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "k", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "v", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "s3://bucket/wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn test_snapshot_manifest_index_prunes_disjoint_files_and_keeps_missing_bounds() -> Result<()> {
        let metadata = test_metadata();
        let table_schema = TableSchema::new_from_column_ids(
            vec![
                TableField::new_from_column_id(
                    "k",
                    TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
                    1,
                ),
                TableField::new_from_column_id(
                    "v",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                    2,
                ),
            ],
            Default::default(),
            3,
        );

        let empty_part = Arc::new(Struct::empty());
        let entries = vec![
            SnapshotManifestEntry {
                relative_path: "data/f2.parquet".into(),
                file_size_in_bytes: 1024,
                partition: empty_part.clone(),
                meta: IcebergDataFileMeta {
                    partition_spec_id: 0,
                    record_count: 100,
                    columns: vec![ParquetFileColumnBounds {
                        field_id: 1,
                        min: Scalar::Number(NumberScalar::Int64(200)),
                        max: Scalar::Number(NumberScalar::Int64(300)),
                        null_count: 0,
                    }]
                    .into_boxed_slice(),
                },
                deletes: Box::new([]),
                first_row_id: Some(100),
                data_sequence_number: Some(2),
            },
            SnapshotManifestEntry {
                relative_path: "data/f1.parquet".into(),
                file_size_in_bytes: 1024,
                partition: empty_part.clone(),
                meta: IcebergDataFileMeta {
                    partition_spec_id: 0,
                    record_count: 100,
                    columns: vec![ParquetFileColumnBounds {
                        field_id: 1,
                        min: Scalar::Number(NumberScalar::Int64(1)),
                        max: Scalar::Number(NumberScalar::Int64(50)),
                        null_count: 0,
                    }]
                    .into_boxed_slice(),
                },
                deletes: Box::new([]),
                first_row_id: Some(0),
                data_sequence_number: Some(1),
            },
            // File without bounds for `k` must conservatively survive pruning.
            SnapshotManifestEntry {
                relative_path: "data/f3_unbounded.parquet".into(),
                file_size_in_bytes: 1024,
                partition: empty_part,
                meta: IcebergDataFileMeta {
                    partition_spec_id: 0,
                    record_count: 50,
                    columns: Box::new([]),
                },
                deletes: Box::new([]),
                first_row_id: Some(200),
                data_sequence_number: Some(3),
            },
        ];

        let prefix: Arc<str> = Arc::from("s3://bucket/wh/db/t/");
        let index =
            SnapshotManifestIndex::new_with_prefix(prefix.clone(), entries.clone(), true, true);
        assert!(index.can_direct_plan(false));
        assert!(index.can_direct_plan(true));

        let unfiltered_only = SnapshotManifestIndex::new_with_prefix(prefix, entries, true, false);
        assert!(unfiltered_only.can_direct_plan(false));
        assert!(!unfiltered_only.can_direct_plan(true));
        assert_eq!(
            index
                .get_meta("s3://bucket/wh/db/t/data/f1.parquet")
                .unwrap()
                .record_count,
            100
        );

        // Filter: k >= 150 -> prunes f1 ([1, 50]), keeps f2 ([200, 300]) and f3_unbounded.
        let col_k = Expr::ColumnRef(databend_common_expression::ColumnRef {
            span: None,
            id: "k".to_string(),
            data_type: DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64))),
            display_name: "k".to_string(),
        });
        let lit_150 = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int64(150)),
            data_type: DataType::Number(NumberDataType::Int64),
        });
        let ge_expr = local_fn!("gte").call(vec![col_k, lit_150])?;
        let inv_expr = local_fn!("not").call(vec![ge_expr.clone()])?;
        let push_downs = PushDownInfo {
            filters: Some(Filters {
                filter: ge_expr.as_remote_expr(),
                inverted_filter: inv_expr.as_remote_expr(),
            }),
            ..Default::default()
        };

        let (stats, parts) = index.plan_partitions(
            &metadata,
            &table_schema,
            FunctionContext::default(),
            Some(&push_downs),
            64 * 1024 * 1024,
        )?;
        assert_eq!(parts.len(), 2);
        assert_eq!(stats.read_rows, 150);
        assert_eq!(stats.partitions_total, 2);

        // Regression check: even if a `TableSchema` has `next_column_id == 0`, 1-based Iceberg
        // field IDs must be preserved so `RangePruner` matches `field_id = 1`.
        let zero_next_schema = TableSchema {
            fields: table_schema.fields().clone(),
            metadata: Default::default(),
            next_column_id: 0,
        };
        let (stats_z, parts_z) = index.plan_partitions(
            &metadata,
            &zero_next_schema,
            FunctionContext::default(),
            Some(&push_downs),
            64 * 1024 * 1024,
        )?;
        assert_eq!(parts_z.len(), 2);
        assert_eq!(stats_z.read_rows, 150);
        Ok(())
    }
}
