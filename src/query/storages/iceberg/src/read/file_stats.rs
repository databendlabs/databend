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

use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_storages_parquet::ParquetFileColumnBounds;
use databend_common_storages_parquet::ParquetFileStats;
use iceberg::spec::DataFile;

use crate::meta::statistics::parse_datum;

/// Maximum data files and retained heap budget (`8 MiB`) per snapshot for cached per-file manifest
/// bounds, plus a node-wide `128 MiB` cap across all cached snapshots.
pub(crate) const MAX_INDEXED_FILES_PER_SNAPSHOT: usize = 32_768;
pub(crate) const MAX_INDEXED_BYTES_PER_SNAPSHOT: usize = 8 * 1024 * 1024;
pub(crate) const MAX_GLOBAL_FILE_INDEX_BYTES: usize = 128 * 1024 * 1024;
const MAX_STRING_BOUND_BYTES: usize = 256;

#[derive(Clone, Debug)]
pub(crate) struct IcebergDataFileMeta {
    pub partition_spec_id: i32,
    pub record_count: u64,
    pub columns: Vec<ParquetFileColumnBounds>,
}

impl IcebergDataFileMeta {
    pub fn to_parquet_file_stats(&self) -> Option<ParquetFileStats> {
        (!self.columns.is_empty() && self.record_count > 0).then(|| ParquetFileStats {
            num_rows: self.record_count,
            columns: self.columns.clone(),
        })
    }

    pub fn approx_mem_bytes(&self, path_len: usize) -> usize {
        let scalar_extra = |s: &Scalar| match s {
            Scalar::String(v) => v.capacity(),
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
        path_len + std::mem::size_of::<String>() + std::mem::size_of::<Self>() + cols_bytes
    }
}

/// Top-level prunable primitive columns keyed by Iceberg field ID and expected logical `DataType`.
/// Floats are excluded because SQL orders `NaN` above all numbers while Iceberg/Parquet bounds omit `NaN`.
pub(crate) fn collect_prunable_field_types(table_schema: &TableSchema) -> HashMap<i32, DataType> {
    let mut tuple_leaf_ids = std::collections::HashSet::new();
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
        if tuple_leaf_ids.contains(&field.column_id) {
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

fn coerce_manifest_bound(scalar: Scalar, expected: &DataType) -> Option<Scalar> {
    if &scalar.as_ref().infer_data_type() == expected {
        return Some(scalar);
    }
    match (scalar, expected) {
        // Iceberg stores `Date` bounds as days since UNIX epoch (`PrimitiveLiteral::Int`) and
        // `Timestamp` bounds as microseconds since UNIX epoch (`PrimitiveLiteral::Long`), whereas
        // `parse_datum` upcasts Int/Long to `Int64` for generic `Datum` statistics.
        (
            Scalar::Number(databend_common_expression::types::NumberScalar::Int64(v)),
            DataType::Date,
        ) => i32::try_from(v).ok().map(Scalar::Date),
        (
            Scalar::Number(databend_common_expression::types::NumberScalar::Int64(v)),
            DataType::Timestamp,
        ) => Some(Scalar::Timestamp(v)),
        (
            Scalar::Number(databend_common_expression::types::NumberScalar::Int64(v)),
            DataType::Number(num_ty),
        ) => {
            use databend_common_expression::types::NumberDataType;
            use databend_common_expression::types::NumberScalar;
            match num_ty {
                NumberDataType::Int8 => i8::try_from(v)
                    .ok()
                    .map(|n| Scalar::Number(NumberScalar::Int8(n))),
                NumberDataType::Int16 => i16::try_from(v)
                    .ok()
                    .map(|n| Scalar::Number(NumberScalar::Int16(n))),
                NumberDataType::Int32 => i32::try_from(v)
                    .ok()
                    .map(|n| Scalar::Number(NumberScalar::Int32(n))),
                NumberDataType::Int64 => Some(Scalar::Number(NumberScalar::Int64(v))),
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
            }
        }
        _ => None,
    }
}

pub(crate) fn extract_data_file_meta(
    data_file: &DataFile,
    partition_spec_id: i32,
    prunable_fields: &HashMap<i32, DataType>,
) -> IcebergDataFileMeta {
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
            parse_datum(low_datum).and_then(|s| coerce_manifest_bound(s, expected_ty)),
            parse_datum(high_datum).and_then(|s| coerce_manifest_bound(s, expected_ty)),
        ) else {
            continue;
        };
        if matches!(&min, Scalar::String(s) if s.len() > MAX_STRING_BOUND_BYTES)
            || matches!(&max, Scalar::String(s) if s.len() > MAX_STRING_BOUND_BYTES)
        {
            continue;
        }
        columns.push(ParquetFileColumnBounds {
            field_id,
            min,
            max,
            null_count,
        });
    }
    columns.sort_unstable_by_key(|c| c.field_id);

    IcebergDataFileMeta {
        partition_spec_id,
        record_count,
        columns,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::TableField;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    #[test]
    fn test_coerce_manifest_bound_handles_int32_date_timestamp_and_skips_floats() {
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
        let prunable = collect_prunable_field_types(&schema);
        assert_eq!(prunable.len(), 3);
        assert!(!prunable.contains_key(&4));

        assert_eq!(
            coerce_manifest_bound(
                Scalar::Number(NumberScalar::Int64(42)),
                prunable.get(&1).unwrap()
            ),
            Some(Scalar::Number(NumberScalar::Int32(42)))
        );
        assert_eq!(
            coerce_manifest_bound(
                Scalar::Number(NumberScalar::Int64(19_500)),
                prunable.get(&2).unwrap()
            ),
            Some(Scalar::Date(19_500))
        );
        assert_eq!(
            coerce_manifest_bound(
                Scalar::Number(NumberScalar::Int64(1_700_000_000_000_000)),
                prunable.get(&3).unwrap()
            ),
            Some(Scalar::Timestamp(1_700_000_000_000_000))
        );
    }
}
