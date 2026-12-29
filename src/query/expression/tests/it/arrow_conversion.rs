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

//! What `TableField::try_from` infers for each Arrow field, and the Arrow arrays that
//! `Column::from_arrow_rs` and `Column::from_foreign_arrow` accept for each type, kept as a
//! golden file.

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BinaryViewArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Date64Array;
use arrow_array::Decimal64Array;
use arrow_array::Decimal128Array;
use arrow_array::Decimal256Array;
use arrow_array::DictionaryArray;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::FixedSizeListArray;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int8Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::LargeBinaryArray;
use arrow_array::LargeListArray;
use arrow_array::LargeStringArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::NullArray;
use arrow_array::StringArray;
use arrow_array::StringViewArray;
use arrow_array::StructArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_array::TimestampSecondArray;
use arrow_array::UInt64Array;
use arrow_array::types::Float32Type;
use arrow_array::types::Int32Type;
use arrow_array::types::Int64Type;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::i256;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field;
use arrow_schema::Fields;
use arrow_schema::TimeUnit;
use databend_common_expression::Column;
use databend_common_expression::TableField;
use databend_common_expression::converts::arrow::EXTENSION_KEY;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::VectorDataType;
use goldenfile::Mint;

/// The inputs of the conversions, each with the producers that write it, which make it a case
/// a conversion must keep accepting. An input no producer writes shows what is rejected.
fn sources() -> Vec<(&'static str, ArrayRef)> {
    let item = |ty| Arc::new(Field::new_list_field(ty, true));
    let struct_fields = Fields::from(vec![
        Field::new("a", ArrowDataType::Int8, true),
        Field::new("b", ArrowDataType::Utf8, true),
    ]);
    let entries = StructArray::new(
        Fields::from(vec![
            Field::new("key", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int32, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2", "k3"])),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
        ],
        None,
    );
    let map_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    vec![
        // Numbers and booleans have one layout, written by every producer.
        ("int8", Arc::new(Int8Array::from(vec![1, 2, -3]))),
        ("int32", Arc::new(Int32Array::from(vec![1, 2, 3]))),
        ("int64", Arc::new(Int64Array::from(vec![1, 2, i64::MAX]))),
        ("uint64", Arc::new(UInt64Array::from(vec![1, 2, u64::MAX]))),
        (
            "float32",
            Arc::new(Float32Array::from(vec![1.5, -2.0, 3.25])),
        ),
        (
            "float64",
            Arc::new(Float64Array::from(vec![1.5, 0.0, 1e300])),
        ),
        (
            "boolean",
            Arc::new(BooleanArray::from(vec![true, false, false])),
        ),
        // Fuse reading dictionary pages (`dictionary_values_as_utf8`), the error column of
        // Python script UDFs (arrow-udf-runtime), databend-udf before d016db3 (2024-01), and
        // Parquet strings read without `ARROW:schema`.
        (
            "utf8",
            Arc::new(StringArray::from(vec!["1", "", "2020-01-02"])),
        ),
        // Databend before #16610 (2024-11), databend-udf since d016db3, and pyarrow
        // `large_string`.
        (
            "large_utf8",
            Arc::new(LargeStringArray::from(vec!["x", "{\"a\":1}", "3"])),
        ),
        // Databend since #16610.
        (
            "utf8_view",
            Arc::new(StringViewArray::from(vec!["a", "bb", "a longer string"])),
        ),
        // Indexes read without `ARROW:schema` (`index_loader.rs`, `column_filter_reader.rs`),
        // Databend unloads from #12002 until #16386, named by their legacy key-value metadata
        // (`infer_schema_with_extension`), and Parquet binary columns read without `ARROW:schema`.
        (
            "binary",
            Arc::new(BinaryArray::from(vec![b"ab".as_ref(), b"", b"\x00\x01"])),
        ),
        // Databend, and databend-udf for BINARY and VARIANT.
        (
            "large_binary",
            Arc::new(LargeBinaryArray::from(vec![b"x".as_ref(), b"yz", b""])),
        ),
        // Arrow data of view types, such as pyarrow `binary_view`.
        (
            "binary_view",
            Arc::new(BinaryViewArray::from(vec![
                b"ab".as_ref(),
                b"",
                b"long enough binary",
            ])),
        ),
        // Parquet `FIXED_LEN_BYTE_ARRAY`, such as Iceberg `uuid` and `fixed`.
        (
            "fixed_size_binary_2",
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(vec![b"ab", b"cd", b"\x00\x01"].into_iter())
                    .unwrap(),
            ),
        ),
        // Databend since #19008 (2025-11).
        (
            "decimal64_10_2",
            Arc::new(
                Decimal64Array::from(vec![123, 0, -1])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
        // Databend before #19008, as in column oriented segments and the result cache, and
        // databend-udf below precision 38.
        (
            "decimal128_10_2",
            Arc::new(
                Decimal128Array::from(vec![123, 1_000_000_000_000, -1])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
        // Databend, also for INTERVAL and TIMESTAMP_TZ (#16990, #18892).
        (
            "decimal128_38_0",
            Arc::new(
                Decimal128Array::from(vec![1, 0, i128::MAX / 3])
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ),
        ),
        // Databend above precision 38, and databend-udf from precision 38.
        (
            "decimal256_40_0",
            Arc::new(
                Decimal256Array::from(vec![i256::from(1), i256::from(2), i256::from(-3)])
                    .with_precision_and_scale(40, 0)
                    .unwrap(),
            ),
        ),
        // Databend, databend-udf and Parquet `DATE`.
        ("date32", Arc::new(Date32Array::from(vec![0, 1, 19000]))),
        // Arrow data, UDF servers on other Arrow libraries, and Parquet files whose
        // `ARROW:schema` keeps pyarrow `date64`.
        (
            "date64",
            Arc::new(Date64Array::from(vec![0, 86_400_000, -86_400_000])),
        ),
        // Databend, and databend-udf (`timestamp("us")`).
        (
            "timestamp_us",
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2_000_000, -3])),
        ),
        // Arrow data, UDF servers on other Arrow libraries, and Parquet files whose
        // `ARROW:schema` keeps seconds, such as pyarrow `timestamp("s")`.
        (
            "timestamp_s",
            Arc::new(TimestampSecondArray::from(vec![1, 2, 1_700_000_000])),
        ),
        // Parquet `INT96` (Spark, Hive), read as nanoseconds, UDF servers returning pandas
        // `datetime64[ns]`, and timestamps with a time zone, such as Iceberg `timestamptz` at
        // "+00:00".
        (
            "timestamp_ns_tz",
            Arc::new(
                TimestampNanosecondArray::from(vec![1_000, 2_000_000, 3]).with_timezone("+08:00"),
            ),
        ),
        // Columns with NULLs, as every producer writes them: only a nullable type takes them.
        (
            "int64_with_null",
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
        ),
        (
            "utf8_with_null",
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
        ),
        (
            "list_int32_with_null_row",
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1)]),
                None,
                Some(vec![]),
            ])),
        ),
        (
            "fixed_list_float32_2_with_null_row",
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    vec![Some(vec![Some(1.0), Some(2.0)]), None],
                    2,
                ),
            ),
        ),
        // Arrow writers fill the NULL rows of a fixed size list with NULL items, as
        // `FixedSizeListArray::from_iter_primitive` does, even for items not nullable.
        (
            "fixed_list_int32_2_not_null_items_with_null_row",
            Arc::new(FixedSizeListArray::new(
                Arc::new(Field::new_list_field(ArrowDataType::Int32, false)),
                2,
                Arc::new(Int32Array::from(vec![Some(1), Some(2), None, None])),
                Some(NullBuffer::from(vec![true, false])),
            )),
        ),
        // Timestamps out of the range of Databend: rejected where a row shows them, read
        // where only a NULL row stores them.
        (
            "list_timestamp_s_out_of_range",
            Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(
                    ArrowDataType::Timestamp(TimeUnit::Second, None),
                    true,
                )),
                OffsetBuffer::from_lengths([2]),
                Arc::new(TimestampSecondArray::from(vec![1, 9_223_372_036_855])),
                None,
            )),
        ),
        (
            "list_timestamp_s_out_of_range_in_null_row",
            Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(
                    ArrowDataType::Timestamp(TimeUnit::Second, None),
                    true,
                )),
                OffsetBuffer::from_lengths([1, 1]),
                Arc::new(TimestampSecondArray::from(vec![1, 9_223_372_036_855])),
                Some(NullBuffer::from(vec![true, false])),
            )),
        ),
        // Databend NULL, and Arrow `null` columns of other writers.
        ("null", Arc::new(NullArray::new(3))),
        // databend-udf (`list_`), and Parquet lists read without `ARROW:schema`.
        (
            "list_int32",
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1), Some(2)]),
                Some(vec![Some(3)]),
                Some(vec![]),
            ])),
        ),
        (
            "list_utf8",
            Arc::new(ListArray::new(
                item(ArrowDataType::Utf8),
                OffsetBuffer::from_lengths([1, 0, 2]),
                Arc::new(StringArray::from(vec!["5", "x", "7"])),
                None,
            )),
        ),
        // Databend.
        (
            "large_list_int64",
            Arc::new(LargeListArray::from_iter_primitive::<Int64Type, _, _>(
                vec![Some(vec![Some(1)]), Some(vec![Some(2), None]), Some(vec![])],
            )),
        ),
        // databend-udf VECTOR since 0.2.18, its items marked nullable, and fixed size lists
        // of Arrow data, such as pyarrow `list_(type, size)`.
        (
            "fixed_list_float32_2",
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    vec![
                        Some(vec![Some(1.0), Some(2.0)]),
                        Some(vec![Some(0.5), Some(0.0)]),
                        Some(vec![Some(3.0), Some(4.0)]),
                    ],
                    2,
                ),
            ),
        ),
        // No producer: a NULL item in a row that is not NULL.
        (
            "fixed_list_float32_2_null_item",
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    vec![
                        Some(vec![Some(1.0), None]),
                        Some(vec![Some(3.0), Some(4.0)]),
                    ],
                    2,
                ),
            ),
        ),
        // Databend OPAQUE.
        (
            "fixed_list_uint64_1",
            Arc::new(FixedSizeListArray::new(
                Arc::new(Field::new_list_field(ArrowDataType::UInt64, false)),
                1,
                Arc::new(UInt64Array::from(vec![7, 8, 9])),
                None,
            )),
        ),
        // Databend and databend-udf TUPLE, and Parquet groups.
        (
            "struct_int8_utf8",
            Arc::new(StructArray::new(
                struct_fields,
                vec![
                    Arc::new(Int8Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                ],
                None,
            )),
        ),
        // Databend and databend-udf MAP, and Parquet `MAP`.
        (
            "map_utf8_int32",
            Arc::new(MapArray::new(
                map_field,
                OffsetBuffer::from_lengths([2, 0, 1]),
                entries,
                None,
                false,
            )),
        ),
        // Fuse reading dictionary pages (`dictionary_hint_fields`), and Parquet files whose
        // `ARROW:schema` keeps a dictionary, such as pyarrow `dictionary` and pandas `category`.
        (
            "dictionary_utf8",
            Arc::new(DictionaryArray::new(
                Int32Array::from(vec![1, 0, 1]),
                Arc::new(StringArray::from(vec!["p", "q"])),
            )),
        ),
    ]
}

fn targets() -> Vec<DataType> {
    let int8 = DataType::Number(NumberDataType::Int8);
    let int32 = DataType::Number(NumberDataType::Int32);
    let int64 = DataType::Number(NumberDataType::Int64);
    let decimal = |precision, scale| DataType::Decimal(DecimalSize::new(precision, scale).unwrap());
    vec![
        DataType::Null,
        DataType::EmptyArray,
        DataType::EmptyMap,
        DataType::Boolean,
        DataType::Binary,
        DataType::String,
        int32.clone(),
        int64.clone(),
        DataType::Number(NumberDataType::Float64),
        decimal(10, 2),
        decimal(38, 0),
        DataType::Timestamp,
        DataType::TimestampTz,
        DataType::TimestampNtz,
        DataType::Date,
        DataType::Interval,
        int64.wrap_nullable(),
        DataType::String.wrap_nullable(),
        DataType::Array(Box::new(int32.clone())),
        DataType::Array(Box::new(int32.clone())).wrap_nullable(),
        DataType::Array(Box::new(DataType::Timestamp.wrap_nullable())),
        DataType::Array(Box::new(DataType::Timestamp.wrap_nullable())).wrap_nullable(),
        DataType::Array(Box::new(int64.clone())),
        DataType::Array(Box::new(DataType::String)),
        DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::String,
            int32.wrap_nullable(),
        ]))),
        DataType::Tuple(vec![int8.wrap_nullable(), DataType::String]),
        DataType::Bitmap,
        DataType::Variant,
        DataType::Geometry,
        DataType::Geography,
        DataType::Vector(VectorDataType::Float32(2)),
        DataType::Vector(VectorDataType::Float32(2)).wrap_nullable(),
        DataType::Opaque(1),
    ]
}

/// A field of `ty` named the extension type `name`.
fn ext(name: &str, ty: ArrowDataType) -> Field {
    Field::new(format!("{name}_on_{ty}"), ty, true).with_metadata(HashMap::from([(
        EXTENSION_KEY.to_string(),
        name.to_string(),
    )]))
}

fn fixed(ty: ArrowDataType, n: i32) -> ArrowDataType {
    ArrowDataType::FixedSizeList(Arc::new(Field::new_list_field(ty, false)), n)
}

fn nullable_items(ty: ArrowDataType, n: i32) -> ArrowDataType {
    ArrowDataType::FixedSizeList(Arc::new(Field::new_list_field(ty, true)), n)
}

/// Each extension type, with the Arrow types a field so named may have.
fn extensions() -> Vec<(&'static str, Vec<ArrowDataType>)> {
    let physical = vec![
        ArrowDataType::Boolean,
        ArrowDataType::Int32,
        ArrowDataType::Utf8,
        ArrowDataType::Binary,
        ArrowDataType::LargeBinary,
        ArrowDataType::Decimal128(38, 0),
        ArrowDataType::Decimal128(20, 0),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
    ];
    let mut extensions: Vec<_> = [
        "EmptyArray",
        "EmptyMap",
        "Variant",
        "Bitmap",
        "Geometry",
        "Geography",
        "Interval",
        "TimestampTz",
        "TimestampNtz",
        "Unknown",
    ]
    .into_iter()
    .map(|name| (name, physical.clone()))
    .collect();
    extensions.push(("Vector", vec![
        fixed(ArrowDataType::Float32, 4),
        nullable_items(ArrowDataType::Float32, 4),
        fixed(ArrowDataType::Int8, 0),
        fixed(ArrowDataType::Int64, 4),
        ArrowDataType::Int32,
    ]));
    extensions.push(("Opaque", vec![
        fixed(ArrowDataType::UInt64, 3),
        fixed(ArrowDataType::UInt64, 7),
        nullable_items(ArrowDataType::UInt64, 2),
        ArrowDataType::Int32,
    ]));
    extensions
}

fn fields() -> Vec<Field> {
    let mut fields: Vec<Field> = sources()
        .into_iter()
        .map(|(name, array)| Field::new(name, array.data_type().clone(), true))
        .collect();
    fields.extend([
        Field::new(
            "decimal_negative_scale",
            ArrowDataType::Decimal128(10, -2),
            true,
        ),
        Field::new(
            "timestamp_ms_tz",
            ArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        ),
        Field::new("fixed_binary", ArrowDataType::FixedSizeBinary(4), true),
        Field::new("float16", ArrowDataType::Float16, true),
        Field::new_list(
            "list_of_variant",
            ext("Variant", ArrowDataType::LargeBinary),
            false,
        ),
        Field::new_struct(
            "struct_of_opaque",
            vec![ext("Opaque", fixed(ArrowDataType::UInt64, 1))],
            true,
        ),
        Field::new_map(
            "map_utf8_int32_field",
            "entries",
            Field::new("key", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int32, true),
            false,
            true,
        ),
        Field::new_dictionary(
            "dictionary_large_binary",
            ArrowDataType::Int32,
            ArrowDataType::LargeBinary,
            true,
        ),
    ]);
    fields
}

/// The values of a converted column, if the input was accepted.
fn values(result: databend_common_exception::Result<Column>) -> Option<String> {
    let column = result.ok()?;
    let data_type = column.data_type();
    let array = column.into_arrow_rs();
    let options = arrow_cast::display::FormatOptions::default().with_null("NULL");
    let formatter = arrow_cast::display::ArrayFormatter::try_new(array.as_ref(), &options).unwrap();
    let values = (0..array.len())
        .map(|row| formatter.value(row).to_string())
        .collect::<Vec<_>>();
    Some(format!("{data_type} [{}]", values.join(", ")))
}

#[test]
fn test_arrow_conversion_golden() {
    let mut mint = Mint::new("tests/it/testdata");
    let mut file = mint.new_goldenfile("arrow_conversion.txt").unwrap();

    let infer = |field: &Field| {
        let show = |result: databend_common_exception::Result<TableField>| {
            result.map(|field| field.data_type().to_string())
        };
        (
            show(TableField::try_from(field)),
            show(TableField::from_foreign_arrow(field)),
        )
    };

    writeln!(
        file,
        "# Types inferred by TableField::try_from, and by TableField::from_foreign_arrow if they \
         differ"
    )
    .unwrap();
    for field in fields() {
        let types = match infer(&field) {
            (Ok(own), Ok(foreign)) if own == foreign => own,
            (own, foreign) => format!(
                "{} / {}",
                own.unwrap_or_else(|err| format!("error {}", err.code())),
                foreign.unwrap_or_else(|err| format!("error {}", err.code()))
            ),
        };
        writeln!(file, "{} ({}): {types}", field.name(), field.data_type()).unwrap();
    }

    writeln!(
        file,
        "\n# Arrow types each extension type is inferred on, by both unless noted; on the \
         others it is malformed (error 1010)"
    )
    .unwrap();
    for (name, physical) in extensions() {
        let accepted = physical
            .into_iter()
            .filter_map(|ty| {
                let note = match infer(&ext(name, ty.clone())) {
                    (Ok(_), Ok(_)) => "",
                    (Ok(_), Err(_)) => " (try_from only)",
                    (Err(_), Ok(_)) => " (from_foreign_arrow only)",
                    (Err(_), Err(_)) => return None,
                };
                Some(format!("{ty}{note}"))
            })
            .collect::<Vec<_>>();
        let accepted = if accepted.is_empty() {
            "(none)".to_string()
        } else {
            accepted.join(", ")
        };
        writeln!(file, "{name}: {accepted}").unwrap();
    }

    writeln!(
        file,
        "\n# Inputs accepted for each type by Column::from_arrow_rs (internal) and \
         Column::from_foreign_arrow (import); both reject the others."
    )
    .unwrap();
    for target in targets() {
        writeln!(file, "\n{target}").unwrap();
        for (name, array) in sources() {
            let internal = values(Column::from_arrow_rs(array.clone(), &target));
            let import = values(Column::from_foreign_arrow(array, &target));
            let line = match (&internal, &import) {
                (Some(a), Some(b)) if a == b => a.clone(),
                (Some(a), Some(b)) => format!("internal {a} / import {b}"),
                (Some(a), None) => format!("internal only: {a}"),
                (None, Some(b)) => format!("import only: {b}"),
                (None, None) => continue,
            };
            writeln!(file, "  {name}: {line}").unwrap();
        }
    }
}
