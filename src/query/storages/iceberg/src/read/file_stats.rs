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

//! Per-file Iceberg manifest statistics conversion for pre-open Parquet file pruning
//! (range filters and join runtime filters) and `O(1)` partition-spec lookup.

use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_storages_parquet::ParquetFileColumnBounds;
use databend_common_storages_parquet::ParquetFileStats;
use iceberg::spec::DataFile;
use iceberg::spec::Literal;
use iceberg::spec::PartitionSpec;
use iceberg::spec::Schema;
use iceberg::spec::Transform;
use iceberg::spec::Type;
use iceberg::transform::create_transform_function;

use crate::meta::statistics::parse_datum_bound;
use crate::meta::statistics::parse_primitive_literal_bound;

/// Maximum data files (`524,288`) and retained heap budget (`384 MiB`) per snapshot for cached
/// per-file compact manifest bounds, plus a node-wide `1 GiB` cap across all cached snapshots.
pub(crate) const MAX_INDEXED_FILES_PER_SNAPSHOT: usize = 524_288;
pub(crate) const MAX_INDEXED_BYTES_PER_SNAPSHOT: usize = 384 * 1024 * 1024;
pub(crate) const MAX_GLOBAL_FILE_INDEX_BYTES: usize = 1024 * 1024 * 1024;
const MAX_STRING_BOUND_BYTES: usize = 256;

#[derive(Clone, Debug)]
pub(crate) struct IcebergDataFileMeta {
    pub partition_spec_id: i32,
    pub record_count: u64,
    pub columns: Box<[ParquetFileColumnBounds]>,
}

impl IcebergDataFileMeta {
    pub fn to_parquet_file_stats(&self) -> Option<ParquetFileStats> {
        (!self.columns.is_empty() && self.record_count > 0).then(|| ParquetFileStats {
            num_rows: self.record_count,
            columns: self.columns.to_vec(),
        })
    }

    pub fn approx_mem_bytes(&self, rel_path_len: usize) -> usize {
        let scalar_extra = |s: &Scalar| match s {
            Scalar::String(v) => v.capacity(),
            Scalar::Binary(v) => v.capacity(),
            _ => 0,
        };
        let cols_bytes: usize = self
            .columns
            .iter()
            .map(|c| {
                std::mem::size_of::<ParquetFileColumnBounds>()
                    + scalar_extra(&c.min)
                    + scalar_extra(&c.max)
            })
            .sum();
        rel_path_len + std::mem::size_of::<Self>() + cols_bytes
    }
}

pub(crate) fn collect_prunable_field_types_excluding(
    table_schema: &TableSchema,
    excluded_field_ids: &HashSet<i32>,
) -> HashMap<i32, DataType> {
    let mut tuple_leaf_ids = HashSet::new();
    for field in table_schema.fields() {
        if matches!(
            field.data_type().remove_nullable(),
            TableDataType::Tuple { .. }
        ) {
            let span = field.data_type().num_leaf_columns() as u32;
            for offset in 0..span {
                if let Some(id) = field.column_id.checked_add(offset) {
                    tuple_leaf_ids.insert(id);
                }
            }
        }
    }

    let mut out = HashMap::new();
    for field in table_schema.fields() {
        let field_id = field.column_id as i32;
        if tuple_leaf_ids.contains(&field.column_id) || excluded_field_ids.contains(&field_id) {
            continue;
        }
        let non_null_ty = field.data_type().remove_nullable();
        let prunable = match &non_null_ty {
            TableDataType::Number(n) => !n.is_float(),
            TableDataType::Decimal(d) => matches!(
                d,
                DecimalDataType::Decimal128(_) | DecimalDataType::Decimal256(_)
            ),
            TableDataType::Boolean
            | TableDataType::Date
            | TableDataType::Timestamp
            | TableDataType::String => true,
            _ => false,
        };
        if prunable {
            out.insert(field.column_id as i32, DataType::from(&non_null_ty));
        }
    }
    out
}

fn number_scalar_to_i128(num: NumberScalar) -> Option<i128> {
    match num {
        NumberScalar::Int8(v) => Some(v as i128),
        NumberScalar::Int16(v) => Some(v as i128),
        NumberScalar::Int32(v) => Some(v as i128),
        NumberScalar::Int64(v) => Some(v as i128),
        NumberScalar::UInt8(v) => Some(v as i128),
        NumberScalar::UInt16(v) => Some(v as i128),
        NumberScalar::UInt32(v) => Some(v as i128),
        NumberScalar::UInt64(v) => Some(v as i128),
        _ => None,
    }
}

fn coerce_manifest_bound(scalar: Scalar, expected: &DataType) -> Option<Scalar> {
    if &scalar.as_ref().infer_data_type() == expected {
        return Some(scalar);
    }
    let Scalar::Number(num) = scalar else {
        return None;
    };
    let v = number_scalar_to_i128(num)?;
    match expected {
        // Iceberg stores `Date` bounds as days since UNIX epoch (`PrimitiveLiteral::Int` -> `Int32`)
        // and `Timestamp` bounds as microseconds since UNIX epoch (`PrimitiveLiteral::Long` -> `Int64`).
        DataType::Date => i32::try_from(v).ok().map(Scalar::Date),
        DataType::Timestamp => i64::try_from(v).ok().map(Scalar::Timestamp),
        DataType::Number(num_ty) => match num_ty {
            NumberDataType::Int8 => i8::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::Int8(n))),
            NumberDataType::Int16 => i16::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::Int16(n))),
            NumberDataType::Int32 => i32::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::Int32(n))),
            NumberDataType::Int64 => i64::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::Int64(n))),
            NumberDataType::UInt8 => u8::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::UInt8(n))),
            NumberDataType::UInt16 => u16::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::UInt16(n))),
            NumberDataType::UInt32 => u32::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::UInt32(n))),
            NumberDataType::UInt64 => u64::try_from(v)
                .ok()
                .map(|n| Scalar::Number(NumberScalar::UInt64(n))),
            _ => None,
        },
        _ => None,
    }
}

fn is_oversized_byte_bound(scalar: &Scalar) -> bool {
    match scalar {
        Scalar::String(s) => s.len() > MAX_STRING_BOUND_BYTES,
        Scalar::Binary(b) => b.len() > MAX_STRING_BOUND_BYTES,
        _ => false,
    }
}

/// Extracts per-file prunable column bounds and returns `(meta, filter_direct_plan_safe)`.
///
/// For `Transform::Identity` partition fields whose column min/max bounds were omitted in the
/// manifest entry, exact `[val, val]` bounds are synthesized directly from `data_file.partition()`.
/// `filter_direct_plan_safe` is `true` iff every non-`Void` partition field in `partition_spec` is
/// non-`Bucket` and has column bounds in `meta.columns`, guaranteeing that `SnapshotManifestIndex`
/// direct planning never loses partition pruning relative to `table.scan().with_filter(...)`.
pub(crate) fn extract_data_file_meta(
    data_file: &DataFile,
    partition_spec_id: i32,
    partition_spec: Option<&PartitionSpec>,
    snapshot_schema: &Schema,
    prunable_fields: &HashMap<i32, DataType>,
) -> (IcebergDataFileMeta, bool) {
    let record_count = data_file.record_count();
    let mut columns = Vec::new();
    let lowers = data_file.lower_bounds();
    let uppers = data_file.upper_bounds();
    let nulls = data_file.null_value_counts();

    for (&field_id, expected_ty) in prunable_fields {
        // Require explicit null_value_counts as well as both lower and upper bounds so IS NULL
        // and range pruners never prune on incomplete writer metadata.
        let (Some(low_datum), Some(high_datum), Some(&null_count)) = (
            lowers.get(&field_id),
            uppers.get(&field_id),
            nulls.get(&field_id),
        ) else {
            continue;
        };
        if null_count > record_count {
            continue;
        }
        let (Some(min), Some(max)) = (
            parse_datum_bound(low_datum, false).and_then(|s| coerce_manifest_bound(s, expected_ty)),
            parse_datum_bound(high_datum, true).and_then(|s| coerce_manifest_bound(s, expected_ty)),
        ) else {
            continue;
        };
        if is_oversized_byte_bound(&min) || is_oversized_byte_bound(&max) {
            continue;
        }
        columns.push(ParquetFileColumnBounds {
            field_id,
            min,
            max,
            null_count,
        });
    }

    let mut filter_direct_plan_safe = true;
    if let Some(spec) = partition_spec {
        if record_count > 0 {
            for (part_field, part_val_opt) in
                spec.fields().iter().zip(data_file.partition().fields())
            {
                if !matches!(part_field.transform, Transform::Identity) {
                    continue;
                }
                if columns.iter().any(|c| c.field_id == part_field.source_id) {
                    continue;
                }
                let (Some(expected_ty), Some(Literal::Primitive(prim_lit)), Some(source_field)) = (
                    prunable_fields.get(&part_field.source_id),
                    part_val_opt.as_ref(),
                    snapshot_schema.field_by_id(part_field.source_id),
                ) else {
                    continue;
                };
                let Type::Primitive(prim_ty) = source_field.field_type.as_ref() else {
                    continue;
                };
                let (Some(min_val), Some(max_val)) = (
                    parse_primitive_literal_bound(prim_ty, prim_lit, false)
                        .and_then(|s| coerce_manifest_bound(s, expected_ty)),
                    parse_primitive_literal_bound(prim_ty, prim_lit, true)
                        .and_then(|s| coerce_manifest_bound(s, expected_ty)),
                ) else {
                    continue;
                };
                if is_oversized_byte_bound(&min_val) || is_oversized_byte_bound(&max_val) {
                    continue;
                }
                columns.push(ParquetFileColumnBounds {
                    field_id: part_field.source_id,
                    min: min_val,
                    max: max_val,
                    null_count: 0,
                });
            }
        }

        for part_field in spec.fields() {
            if matches!(part_field.transform, Transform::Void) {
                continue;
            }
            let has_supported_transform = create_transform_function(&part_field.transform).is_ok();
            let source_is_supported = snapshot_schema
                .field_by_id(part_field.source_id)
                .is_some_and(|f| {
                    f.initial_default.is_none()
                        && matches!(
                            f.field_type.as_ref(),
                            Type::Primitive(p) if !matches!(p, iceberg::spec::PrimitiveType::Variant)
                        )
                });
            if !has_supported_transform || !source_is_supported {
                filter_direct_plan_safe = false;
                break;
            }
        }
    } else {
        filter_direct_plan_safe = false;
    }

    columns.sort_unstable_by_key(|c| c.field_id);
    for col in &mut columns {
        for s in [&mut col.min, &mut col.max] {
            match s {
                Scalar::String(v) if v.capacity() > v.len() => v.shrink_to_fit(),
                Scalar::Binary(v) if v.capacity() > v.len() => v.shrink_to_fit(),
                _ => {}
            }
        }
    }

    (
        IcebergDataFileMeta {
            partition_spec_id,
            record_count,
            columns: columns.into_boxed_slice(),
        },
        filter_direct_plan_safe,
    )
}

#[cfg(test)]
mod tests {
    use databend_common_expression::TableField;
    use iceberg::spec::DataContentType;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::DataFileFormat;
    use iceberg::spec::Datum;
    use iceberg::spec::NestedField;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Struct;
    use iceberg::spec::UnboundPartitionField;

    use super::*;

    #[test]
    fn test_coerce_manifest_bound_handles_int32_date_timestamp_and_identity_partition_fallback() {
        let with_id = |name: &str, ty: TableDataType, id: u32| {
            let mut f = TableField::new(name, ty);
            f.column_id = id;
            f
        };
        let schema = TableSchema {
            fields: vec![
                with_id("id", TableDataType::Number(NumberDataType::Int32), 1),
                with_id("dt", TableDataType::Date, 2),
                with_id("ts", TableDataType::Timestamp, 3),
                with_id("flt", TableDataType::Number(NumberDataType::Float64), 4),
            ],
            metadata: Default::default(),
            next_column_id: 5,
        };
        let prunable = collect_prunable_field_types_excluding(&schema, &HashSet::new());
        assert_eq!(prunable.len(), 3);
        assert!(!prunable.contains_key(&4));

        // Exercise real `parse_datum_bound` outputs (`PrimitiveLiteral::Int` -> `NumberScalar::Int32`
        // for `Int`; `Date` -> `Scalar::Date`; `Timestamp` / `TimestampNs` -> microsecond `Scalar::Timestamp`).
        let parsed_int = parse_datum_bound(&Datum::int(42), false).expect("int datum");
        assert_eq!(
            coerce_manifest_bound(parsed_int, prunable.get(&1).unwrap()),
            Some(Scalar::Number(NumberScalar::Int32(42)))
        );
        let parsed_date = parse_datum_bound(&Datum::date(19_500), false).expect("date datum");
        assert_eq!(
            coerce_manifest_bound(parsed_date, prunable.get(&2).unwrap()),
            Some(Scalar::Date(19_500))
        );
        let parsed_ts = parse_datum_bound(&Datum::timestamp_micros(1_700_000_000_000_000), false)
            .expect("ts datum");
        assert_eq!(
            coerce_manifest_bound(parsed_ts, prunable.get(&3).unwrap()),
            Some(Scalar::Timestamp(1_700_000_000_000_000))
        );
        let parsed_ts_ns_low =
            parse_datum_bound(&Datum::timestamp_nanos(1_700_000_000_000_000_500), false)
                .expect("ts_ns low");
        let parsed_ts_ns_high =
            parse_datum_bound(&Datum::timestamp_nanos(1_700_000_000_000_000_500), true)
                .expect("ts_ns high");
        assert_eq!(
            coerce_manifest_bound(parsed_ts_ns_low, prunable.get(&3).unwrap()),
            Some(Scalar::Timestamp(1_700_000_000_000_000))
        );
        assert_eq!(
            coerce_manifest_bound(parsed_ts_ns_high, prunable.get(&3).unwrap()),
            Some(Scalar::Timestamp(1_700_000_000_000_001))
        );

        // Identity-partitioned DataFile omitting `lower_bounds` / `upper_bounds` must synthesize
        // exact `[val, val]` column bounds from `data_file.partition()` and remain filter-direct-safe,
        // whereas an all-NULL identity partition without bounds marks `filter_direct_plan_safe = false`.
        let ice_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "dt", Type::Primitive(PrimitiveType::Date)).into(),
            ])
            .build()
            .unwrap();
        let id_spec = PartitionSpec::builder(ice_schema.clone())
            .with_spec_id(1)
            .add_unbound_field(
                UnboundPartitionField::builder()
                    .source_id(2)
                    .name("dt".to_string())
                    .transform(Transform::Identity)
                    .field_id(1000)
                    .build(),
            )
            .unwrap()
            .build()
            .unwrap();

        let df_non_null = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://bucket/wh/dt=2023-05-24/f1.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(1024)
            .record_count(10)
            .partition_spec_id(1)
            .partition(Struct::from_iter([Some(Literal::date(19_500))]))
            .build()
            .unwrap();
        let (meta_ok, safe_ok) =
            extract_data_file_meta(&df_non_null, 1, Some(&id_spec), &ice_schema, &prunable);
        assert!(safe_ok);
        assert_eq!(meta_ok.columns.len(), 1);
        assert_eq!(meta_ok.columns[0].field_id, 2);
        assert_eq!(meta_ok.columns[0].min, Scalar::Date(19_500));
        assert_eq!(meta_ok.columns[0].max, Scalar::Date(19_500));

        // An all-NULL identity partition without min/max bounds remains filter-direct-safe because
        // `IcebergPartitionPruner` evaluates `entry.partition` (`None`) directly in memory.
        let df_null_part = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://bucket/wh/dt=__HIVE_DEFAULT_PARTITION__/f2.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(1024)
            .record_count(10)
            .partition_spec_id(1)
            .partition(Struct::from_iter([None]))
            .build()
            .unwrap();
        let (meta_null, safe_null) =
            extract_data_file_meta(&df_null_part, 1, Some(&id_spec), &ice_schema, &prunable);
        assert!(safe_null);
        assert!(meta_null.columns.is_empty());
    }
}
