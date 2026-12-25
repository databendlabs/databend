// Copyright 2022 Datafuse Labs.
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

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::DictionaryArray;
use arrow_array::Int32Array;
use arrow_array::StringArray;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;

#[test]
fn test_from_arrow_rs() {
    let array = Arc::new(StringArray::from(vec![
        Some("foo"),
        Some("bar"),
        None,
        Some("baz"),
    ])) as ArrayRef;

    let array_k = Int32Array::from(vec![0, 3, 2, 2]);
    let array_v = Arc::new(StringArray::from(vec![
        Some("foo"),
        Some("bar"),
        None,
        Some("baz"),
    ])) as ArrayRef;

    let array_dict = Arc::new(DictionaryArray::new(array_k, array_v)) as _;

    // Strings of an import, plain and as a dictionary.
    for arr in [array, array_dict] {
        let column =
            Column::from_foreign_arrow(arr.clone(), &DataType::String.wrap_nullable()).unwrap();
        let c = column.into_arrow_rs();
        assert_eq!(c.len(), arr.len());
    }
}

#[test]
fn test_from_arrow_rs_rejects_other_type() {
    use arrow_array::BooleanArray;
    use arrow_array::Decimal128Array;
    use arrow_array::Int8Array;
    use arrow_array::NullArray;
    use arrow_array::StructArray;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use databend_common_expression::types::DecimalSize;

    let int8 = Arc::new(Int8Array::from(vec![1, 2, 3])) as ArrayRef;
    let int64 = DataType::Number(NumberDataType::Int64);
    let decimal =
        |precision, scale| DataType::Decimal(DecimalSize::new_unchecked(precision, scale));
    let decimal_38_2 = Arc::new(
        Decimal128Array::from(vec![1_i128, 2, 3])
            .with_precision_and_scale(38, 2)
            .unwrap(),
    ) as ArrayRef;
    let tuple_one = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("a", ArrowDataType::Int8, false)),
        int8.clone(),
    )])) as ArrayRef;
    let tuple_two = DataType::Tuple(vec![DataType::Number(NumberDataType::Int8), int64.clone()]);
    let nulls = Arc::new(NullArray::new(3)) as ArrayRef;
    let booleans = Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef;

    let cases = [
        (int8.clone(), int64.clone()),
        (int8.clone(), int64.wrap_nullable()),
        (int8.clone(), DataType::Boolean),
        (booleans, int64.clone()),
        (decimal_38_2.clone(), decimal(18, 2)),
        (decimal_38_2, decimal(38, 3)),
        (int8, decimal(18, 2)),
        (tuple_one, tuple_two),
        (nulls.clone(), int64.clone()),
        (nulls.clone(), decimal(18, 2)),
        (nulls, DataType::Boolean),
    ];
    for (array, data_type) in cases {
        let arrow_type = array.data_type().clone();
        assert!(
            Column::from_arrow_rs(array, &data_type).is_err(),
            "{arrow_type:?} should not convert into {data_type}"
        );
    }

    // All NULL reads back as a constant NULL only for a nullable type; a type that is not
    // nullable has no NULL.
    let all_null = Arc::new(Int8Array::from(vec![None, None])) as ArrayRef;
    assert!(Value::from_arrow_rs(all_null.clone(), &int64).is_err());
    let int8_type = DataType::Number(NumberDataType::Int8);
    assert!(Value::from_arrow_rs(all_null.clone(), &int8_type).is_err());
    let value = Value::from_arrow_rs(all_null, &int8_type.wrap_nullable()).unwrap();
    assert_eq!(value.as_scalar(), Some(&Scalar::Null));

    let block = DataBlock::new(vec![Int32Type::from_data(vec![1, 2, 3]).into()], 3);
    let schema = block.infer_schema();
    let batch = block.to_record_batch_with_dataschema(&schema).unwrap();
    let other_schema = DataSchema::new(vec![DataField::new("a", int64)]);
    assert!(DataBlock::from_record_batch(&other_schema, &batch).is_err());
    assert!(DataBlock::from_record_batch_keep_null_const(&other_schema, &batch).is_err());
    let wider_schema = DataSchema::new(vec![
        DataField::new("a", DataType::Number(NumberDataType::Int32)),
        DataField::new("b", DataType::Number(NumberDataType::Int32)),
    ]);
    assert!(DataBlock::from_record_batch(&wider_schema, &batch).is_err());
}

fn null_const_round_trip_block(num_rows: usize) -> DataBlock {
    let nullable_int = DataType::Number(NumberDataType::Int64).wrap_nullable();
    DataBlock::new(
        vec![
            Int32Type::from_data((0..num_rows as i32).collect::<Vec<_>>()).into(),
            BlockEntry::new_const_column(nullable_int.clone(), Scalar::Null, num_rows),
            BlockEntry::new_const_column(DataType::String.wrap_nullable(), Scalar::Null, num_rows),
            // Some NULLs, but not all.
            Int64Type::from_opt_data((0..num_rows as i64).map(|i| (i > 0).then_some(i))).into(),
            // A nullable column that is all NULL as a full column.
            BlockEntry::new_const_column(nullable_int, Scalar::Null, num_rows)
                .to_column()
                .into(),
        ],
        num_rows,
    )
}

#[test]
fn test_from_record_batch_keep_null_const() -> Result<()> {
    let block = null_const_round_trip_block(4);
    let schema = block.infer_schema();
    let batch = block.clone().to_record_batch_with_dataschema(&schema)?;

    // The default conversion keeps every column full.
    let full = DataBlock::from_record_batch(&schema, &batch)?;
    assert!(
        full.columns()
            .iter()
            .all(|entry| entry.as_column().is_some())
    );

    let kept = DataBlock::from_record_batch_keep_null_const(&schema, &batch)?;
    assert_eq!(kept.num_rows(), 4);
    for (offset, is_const) in [false, true, true, false, true].into_iter().enumerate() {
        let entry = kept.get_by_offset(offset);
        assert_eq!(entry.as_scalar().is_some(), is_const, "column {offset}");
        if is_const {
            assert_eq!(entry.as_scalar(), Some(&Scalar::Null));
        }
        assert_eq!(entry.data_type(), block.get_by_offset(offset).data_type());
        assert_eq!(entry.to_column(), block.get_by_offset(offset).to_column());
    }
    Ok(())
}

#[test]
fn test_from_record_batch_keep_null_const_empty() -> Result<()> {
    // No rows: nothing is all NULL, a non-nullable column must stay a column.
    let block = null_const_round_trip_block(0);
    let schema = block.infer_schema();
    let batch = block.to_record_batch_with_dataschema(&schema)?;
    let kept = DataBlock::from_record_batch_keep_null_const(&schema, &batch)?;
    assert_eq!(kept.num_rows(), 0);
    assert!(
        kept.columns()
            .iter()
            .all(|entry| entry.as_column().is_some())
    );
    Ok(())
}

#[test]
fn test_timestamp_ntz_arrow_field_keeps_type() -> Result<()> {
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use arrow_schema::TimeUnit;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;

    // Same Arrow type as TIMESTAMP, told apart only by the extension key.
    let ntz = Field::from(&TableField::new("ts", TableDataType::TimestampNtz));
    assert_eq!(
        ntz.data_type(),
        &ArrowDataType::Timestamp(TimeUnit::Microsecond, None)
    );
    assert_eq!(
        TableField::try_from(&ntz)?.data_type,
        TableDataType::TimestampNtz
    );

    // A plain Arrow timestamp without the key stays TIMESTAMP, as in existing files.
    let plain = Field::new(
        "ts",
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        false,
    );
    assert_eq!(
        TableField::try_from(&plain)?.data_type,
        TableDataType::Timestamp
    );
    Ok(())
}

#[test]
fn test_foreign_arrow_cannot_name_opaque() {
    use std::collections::HashMap;

    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use databend_common_exception::ErrorCode;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_OPAQUE;
    use databend_common_expression::converts::arrow::EXTENSION_KEY;

    // The layout Databend writes for OPAQUE(2), which is internal to the engine.
    let opaque = Field::new(
        "o",
        ArrowDataType::FixedSizeList(
            Arc::new(Field::new_list_field(ArrowDataType::UInt64, false)),
            2,
        ),
        false,
    )
    .with_metadata(HashMap::from([(
        EXTENSION_KEY.to_string(),
        ARROW_EXT_TYPE_OPAQUE.to_string(),
    )]));
    assert_eq!(
        TableField::try_from(&opaque).unwrap().data_type,
        TableDataType::Opaque(2)
    );

    let nested = [
        opaque.clone(),
        Field::new_list("l", opaque.clone(), false),
        Field::new_struct(
            "s",
            vec![Field::new("i", ArrowDataType::Int32, false), opaque],
            false,
        ),
    ];
    for field in nested {
        let err = TableField::from_foreign_arrow(&field).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BAD_DATA_VALUE_TYPE, "{err}");
        let err = TableSchema::from_foreign_arrow(&Schema::new(vec![field])).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BAD_DATA_VALUE_TYPE, "{err}");
    }

    // Other types are inferred as before.
    let int = Field::new("i", ArrowDataType::Int32, true);
    assert_eq!(
        TableField::from_foreign_arrow(&int).unwrap(),
        TableField::try_from(&int).unwrap()
    );
}

/// The HTTP handler writes VARIANT as JSON text in Arrow query results, which a saved result
/// carries into a file; the error says so.
#[test]
fn test_variant_json_text_error_names_query_result() {
    use std::collections::HashMap;

    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use databend_common_exception::ErrorCode;
    use databend_common_expression::TableField;
    use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_VARIANT;
    use databend_common_expression::converts::arrow::EXTENSION_KEY;

    let variant = |data_type| {
        Field::new("v", data_type, true).with_metadata(HashMap::from([(
            EXTENSION_KEY.to_string(),
            ARROW_EXT_TYPE_VARIANT.to_string(),
        )]))
    };
    for (data_type, query_result) in [
        (ArrowDataType::LargeUtf8, true),
        (ArrowDataType::Utf8, true),
        (ArrowDataType::Int32, false),
    ] {
        let err = TableField::from_foreign_arrow(&variant(data_type.clone())).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BAD_DATA_VALUE_TYPE, "{err}");
        assert_eq!(
            err.message().contains("query result"),
            query_result,
            "{data_type}: {err}"
        );
    }
}
