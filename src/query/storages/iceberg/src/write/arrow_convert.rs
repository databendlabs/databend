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

//! Conversion of Databend [`DataBlock`] batches into physical Iceberg Parquet Arrow
//! [`arrow_array::RecordBatch`]es, including recursive parent-null-masked `VARIANT` container
//! (`Struct` / `List` / `LargeList` / `Map`) encoding.

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::StructArray;
use arrow_array::new_null_array;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_storages_parquet::is_parquet_variant_struct_field;
use databend_common_storages_parquet::jsonb_array_to_parquet_variant_with_mask;

/// Converts a Databend [`DataBlock`] into a [`RecordBatch`] matching `arrow_schema`.
pub(crate) fn block_to_record_batch(
    block: DataBlock,
    arrow_schema: Arc<ArrowSchema>,
) -> Result<RecordBatch> {
    let num_rows = block.num_rows();
    if arrow_schema.fields().is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            arrow_schema,
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(num_rows)),
        )?);
    }

    let mut arrays = Vec::with_capacity(block.columns().len());
    for (entry, field) in block.columns().iter().zip(arrow_schema.fields()) {
        let array = entry.to_column().maybe_gc().into_arrow_rs();
        let array = convert_arrow_array_to_iceberg_field_masked(&array, field.as_ref(), None)?;
        arrays.push(array);
    }

    Ok(RecordBatch::try_new(arrow_schema, arrays)?)
}

fn field_requires_recursive_conversion(
    source_type: &ArrowDataType,
    target_field: &ArrowField,
) -> bool {
    if is_parquet_variant_struct_field(target_field) {
        return true;
    }
    if source_type == &ArrowDataType::Int64
        && matches!(
            target_field.data_type(),
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _)
        )
    {
        return true;
    }
    match (source_type, target_field.data_type()) {
        (ArrowDataType::Struct(src_children), ArrowDataType::Struct(tgt_children))
            if src_children.len() == tgt_children.len() =>
        {
            src_children
                .iter()
                .zip(tgt_children.iter())
                .any(|(s, t)| field_requires_recursive_conversion(s.data_type(), t.as_ref()))
        }
        (
            ArrowDataType::List(src_elem) | ArrowDataType::LargeList(src_elem),
            ArrowDataType::List(tgt_elem) | ArrowDataType::LargeList(tgt_elem),
        ) => field_requires_recursive_conversion(src_elem.data_type(), tgt_elem.as_ref()),
        (ArrowDataType::Map(src_entries, _), ArrowDataType::Map(tgt_entries, _)) => {
            field_requires_recursive_conversion(src_entries.data_type(), tgt_entries.as_ref())
        }
        _ => field_contains_parquet_variant(target_field),
    }
}

fn field_contains_parquet_variant(field: &ArrowField) -> bool {
    if is_parquet_variant_struct_field(field) {
        return true;
    }
    match field.data_type() {
        ArrowDataType::Struct(children) => children
            .iter()
            .any(|c| field_contains_parquet_variant(c.as_ref())),
        ArrowDataType::List(elem) | ArrowDataType::LargeList(elem) => {
            field_contains_parquet_variant(elem.as_ref())
        }
        ArrowDataType::Map(entries, _) => field_contains_parquet_variant(entries.as_ref()),
        _ => false,
    }
}

fn expand_offset_mask<O: arrow_array::OffsetSizeTrait>(
    len: usize,
    is_row_null: impl Fn(usize) -> bool,
    parent_mask: Option<&[bool]>,
    offsets: &[O],
    child_len: usize,
) -> Option<Vec<bool>> {
    let mut mask: Option<Vec<bool>> = None;
    for row in 0..len {
        if is_row_null(row) || parent_mask.is_some_and(|m| m[row]) {
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            if start < end {
                let buf = mask.get_or_insert_with(|| vec![false; child_len]);
                for slot in &mut buf[start..end] {
                    *slot = true;
                }
            }
        }
    }
    mask
}

fn convert_arrow_array_to_iceberg_field_masked(
    array: &ArrayRef,
    target_field: &ArrowField,
    masked_rows: Option<&[bool]>,
) -> Result<ArrayRef> {
    if array.data_type() == &ArrowDataType::Null && target_field.is_nullable() {
        return Ok(new_null_array(target_field.data_type(), array.len()));
    }
    if is_parquet_variant_struct_field(target_field) {
        return jsonb_array_to_parquet_variant_with_mask(
            array.as_ref(),
            masked_rows,
            target_field.is_nullable(),
        );
    }
    if let (Some(i64_arr), ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, tz)) = (
        array.as_any().downcast_ref::<arrow_array::Int64Array>(),
        target_field.data_type(),
    ) {
        let mut ts = arrow_array::TimestampNanosecondArray::new(
            i64_arr.values().clone(),
            i64_arr.nulls().cloned(),
        );
        if let Some(tz_str) = tz {
            ts = ts.with_timezone(tz_str.clone());
        }
        return Ok(Arc::new(ts));
    }
    if !field_requires_recursive_conversion(array.data_type(), target_field) {
        if array.data_type() == target_field.data_type() {
            return Ok(array.clone());
        }
        return arrow_cast::cast_with_options(
            array,
            target_field.data_type(),
            &arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .map_err(|err| {
            ErrorCode::TableSchemaMismatch(format!(
                "Cannot cast column '{}' from {:?} to {:?} for the iceberg table: {err}",
                target_field.name(),
                array.data_type(),
                target_field.data_type(),
            ))
        });
    }

    match target_field.data_type() {
        ArrowDataType::Struct(target_children) => {
            let sa = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    ErrorCode::TableSchemaMismatch(format!(
                        "Expected StructArray for column '{}', got {:?}",
                        target_field.name(),
                        array.data_type()
                    ))
                })?;
            if sa.num_columns() != target_children.len() {
                return Err(ErrorCode::TableSchemaMismatch(format!(
                    "Struct column '{}' has {} fields, expected {}",
                    target_field.name(),
                    sa.num_columns(),
                    target_children.len()
                )));
            }
            let child_mask = if sa.null_count() > 0 || masked_rows.is_some() {
                Some(
                    (0..sa.len())
                        .map(|i| sa.is_null(i) || masked_rows.is_some_and(|m| m[i]))
                        .collect::<Vec<bool>>(),
                )
            } else {
                None
            };
            let mut cols = Vec::with_capacity(target_children.len());
            for (col, child_field) in sa.columns().iter().zip(target_children.iter()) {
                cols.push(convert_arrow_array_to_iceberg_field_masked(
                    col,
                    child_field.as_ref(),
                    child_mask.as_deref(),
                )?);
            }
            let out = StructArray::try_new(target_children.clone(), cols, sa.nulls().cloned())?;
            Ok(Arc::new(out))
        }
        ArrowDataType::List(target_elem) => {
            if let Some(la) = array.as_any().downcast_ref::<ListArray>() {
                let elem_mask = if la.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        la.len(),
                        |i| la.is_null(i),
                        masked_rows,
                        la.offsets(),
                        la.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    la.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let out = ListArray::try_new(
                    target_elem.clone(),
                    la.offsets().clone(),
                    values,
                    la.nulls().cloned(),
                )?;
                Ok(Arc::new(out))
            } else if let Some(lla) = array.as_any().downcast_ref::<LargeListArray>() {
                let elem_mask = if lla.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        lla.len(),
                        |i| lla.is_null(i),
                        masked_rows,
                        lla.offsets(),
                        lla.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    lla.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let tmp = LargeListArray::try_new(
                    target_elem.clone(),
                    lla.offsets().clone(),
                    values,
                    lla.nulls().cloned(),
                )?;
                arrow_cast::cast(&tmp, &ArrowDataType::List(target_elem.clone())).map_err(|err| {
                    ErrorCode::BadDataValueType(format!(
                        "Cannot narrow LargeList column '{}' to 32-bit Iceberg List: {err}",
                        target_field.name()
                    ))
                })
            } else {
                Err(ErrorCode::TableSchemaMismatch(format!(
                    "Expected ListArray or LargeListArray for column '{}', got {:?}",
                    target_field.name(),
                    array.data_type()
                )))
            }
        }
        ArrowDataType::LargeList(target_elem) => {
            if let Some(lla) = array.as_any().downcast_ref::<LargeListArray>() {
                let elem_mask = if lla.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        lla.len(),
                        |i| lla.is_null(i),
                        masked_rows,
                        lla.offsets(),
                        lla.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    lla.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let out = LargeListArray::try_new(
                    target_elem.clone(),
                    lla.offsets().clone(),
                    values,
                    lla.nulls().cloned(),
                )?;
                Ok(Arc::new(out))
            } else if let Some(la) = array.as_any().downcast_ref::<ListArray>() {
                let elem_mask = if la.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        la.len(),
                        |i| la.is_null(i),
                        masked_rows,
                        la.offsets(),
                        la.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    la.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let tmp = ListArray::try_new(
                    target_elem.clone(),
                    la.offsets().clone(),
                    values,
                    la.nulls().cloned(),
                )?;
                arrow_cast::cast(&tmp, &ArrowDataType::LargeList(target_elem.clone())).map_err(
                    |err| {
                        ErrorCode::TableSchemaMismatch(format!(
                            "Cannot widen List column '{}' to LargeList: {err}",
                            target_field.name()
                        ))
                    },
                )
            } else {
                Err(ErrorCode::TableSchemaMismatch(format!(
                    "Expected LargeListArray or ListArray for column '{}', got {:?}",
                    target_field.name(),
                    array.data_type()
                )))
            }
        }
        ArrowDataType::Map(target_entries_field, ordered) => {
            let ma = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                ErrorCode::TableSchemaMismatch(format!(
                    "Expected MapArray for column '{}', got {:?}",
                    target_field.name(),
                    array.data_type()
                ))
            })?;
            let elem_mask = if ma.null_count() > 0 || masked_rows.is_some() {
                expand_offset_mask(
                    ma.len(),
                    |i| ma.is_null(i),
                    masked_rows,
                    ma.offsets(),
                    ma.entries().len(),
                )
            } else {
                None
            };
            let entries_ref: ArrayRef = Arc::new(ma.entries().clone());
            let converted_entries = convert_arrow_array_to_iceberg_field_masked(
                &entries_ref,
                target_entries_field.as_ref(),
                elem_mask.as_deref(),
            )?;
            let entries_struct = converted_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("converted Map entries must be StructArray")
                .clone();
            let out = MapArray::try_new(
                target_entries_field.clone(),
                ma.offsets().clone(),
                entries_struct,
                ma.nulls().cloned(),
                *ordered,
            )?;
            Ok(Arc::new(out))
        }
        other => Err(ErrorCode::TableSchemaMismatch(format!(
            "Unsupported nested Variant container {:?} on column '{}'",
            other,
            target_field.name()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::utils::FromData;
    use databend_common_storages_parquet::parquet_variant_array_to_jsonb;

    use super::*;
    use crate::meta::schema::databend_schema_to_iceberg_schema;
    use crate::meta::schema::iceberg_schema_to_parquet_arrow_schema;

    #[test]
    fn test_nested_variant_containers_and_null_parent_mask_convert_cleanly() {
        let db_schema = TableSchema::new(vec![
            TableField::new(
                "arr_v",
                TableDataType::Array(Box::new(TableDataType::Variant)),
            ),
            TableField::new("tup_v", TableDataType::Tuple {
                fields_name: vec!["k".to_string(), "v".to_string()],
                fields_type: vec![TableDataType::String, TableDataType::Variant],
            }),
            TableField::new(
                "map_v",
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![TableDataType::String, TableDataType::Variant],
                })),
            ),
        ]);
        let ice_schema = databend_schema_to_iceberg_schema(&db_schema).unwrap();
        let arrow_schema = Arc::new(iceberg_schema_to_parquet_arrow_schema(&ice_schema).unwrap());

        let jb1 = jsonb::parse_owned_jsonb(br#"{"x":1}"#).unwrap().to_vec();
        let jb2 = jsonb::parse_owned_jsonb(br#"{"y":2}"#).unwrap().to_vec();

        let arr_col = ColumnBuilder::repeat(
            &Scalar::Array(VariantType::from_data(vec![jb1.clone(), jb2.clone()])).as_ref(),
            1,
            &DataType::from(&db_schema.fields()[0].data_type),
        )
        .build();
        let tup_col = ColumnBuilder::repeat(
            &Scalar::Tuple(vec![
                Scalar::String("t1".to_string()),
                Scalar::Variant(jb1.clone()),
            ])
            .as_ref(),
            1,
            &DataType::from(&db_schema.fields()[1].data_type),
        )
        .build();
        let map_col = ColumnBuilder::repeat(
            &Scalar::Map(Column::Tuple(vec![
                StringType::from_data(vec!["mk"]),
                VariantType::from_data(vec![jb2]),
            ]))
            .as_ref(),
            1,
            &DataType::from(&db_schema.fields()[2].data_type),
        )
        .build();

        let rb = block_to_record_batch(
            DataBlock::new_from_columns(vec![arr_col, tup_col, map_col]),
            arrow_schema.clone(),
        )
        .unwrap();
        assert_eq!(rb.num_rows(), 1);
        let list_out = rb.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(
            parquet_variant_array_to_jsonb(list_out.values().as_ref())
                .unwrap()
                .len(),
            2
        );

        // Nullable STRUCT containing a required VARIANT child: NULL parent rows leave `b""` in
        // child storage via `push_default()`, which must be masked by parent validity.
        let nullable_tup_dt = TableDataType::Nullable(Box::new(TableDataType::Tuple {
            fields_name: vec!["k".to_string(), "v".to_string()],
            fields_type: vec![TableDataType::String, TableDataType::Variant],
        }));
        let nullable_ice =
            databend_schema_to_iceberg_schema(&TableSchema::new(vec![TableField::new(
                "opt_tup",
                nullable_tup_dt.clone(),
            )]))
            .unwrap();
        let nullable_arrow =
            Arc::new(iceberg_schema_to_parquet_arrow_schema(&nullable_ice).unwrap());

        let mut builder = ColumnBuilder::with_capacity(&DataType::from(&nullable_tup_dt), 3);
        builder.push_default();
        builder.push(
            Scalar::Tuple(vec![Scalar::String("ok".to_string()), Scalar::Variant(jb1)]).as_ref(),
        );
        builder.push_default();
        let nullable_rb = block_to_record_batch(
            DataBlock::new_from_columns(vec![builder.build()]),
            nullable_arrow,
        )
        .unwrap();
        let opt_struct = nullable_rb
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(opt_struct.is_null(0) && !opt_struct.is_null(1) && opt_struct.is_null(2));
        assert_eq!(opt_struct.column(1).null_count(), 0);
    }

    #[test]
    fn test_compaction_int64_epoch_nanos_preserve_exact_v3_nanosecond_timestamps() {
        use arrow_array::TimestampNanosecondArray;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::NumberDataType;
        use iceberg::spec::ListType;
        use iceberg::spec::NestedField;
        use iceberg::spec::PrimitiveType;
        use iceberg::spec::Schema as IcebergSchema;
        use iceberg::spec::StructType;
        use iceberg::spec::Type as IcebergType;

        let ice_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(
                    1,
                    "ts_ns",
                    IcebergType::Primitive(PrimitiveType::TimestampNs),
                )
                .into(),
                NestedField::optional(
                    2,
                    "tstz_ns",
                    IcebergType::Primitive(PrimitiveType::TimestamptzNs),
                )
                .into(),
                NestedField::optional(
                    3,
                    "nested",
                    IcebergType::Struct(StructType::new(vec![
                        NestedField::required(
                            4,
                            "inner_ns",
                            IcebergType::Primitive(PrimitiveType::TimestampNs),
                        )
                        .into(),
                    ])),
                )
                .into(),
                NestedField::optional(
                    5,
                    "arr_ns",
                    IcebergType::List(ListType::new(
                        NestedField::required(
                            6,
                            "element",
                            IcebergType::Primitive(PrimitiveType::TimestamptzNs),
                        )
                        .into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let arrow_schema = Arc::new(iceberg_schema_to_parquet_arrow_schema(&ice_schema).unwrap());

        let t1 = 1_700_000_000_123_456_789_i64;
        let t2 = -1_000_000_999_i64;
        let tup_col = Column::Tuple(vec![Int64Type::from_data(vec![t1, t2])]);
        let arr_dt = DataType::Array(Box::new(DataType::Number(NumberDataType::Int64)));
        let mut arr_builder = ColumnBuilder::with_capacity(&arr_dt, 2);
        arr_builder.push(Scalar::Array(Int64Type::from_data(vec![t1, t2])).as_ref());
        arr_builder.push(Scalar::Array(Int64Type::from_data(vec![t2])).as_ref());

        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![t1, t2]),
            Int64Type::from_opt_data(vec![Some(t2), None]),
            tup_col,
            arr_builder.build(),
        ]);

        let rb = block_to_record_batch(block, arrow_schema).unwrap();
        let col0 = rb
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(col0.values().as_ref(), &[t1, t2]);

        let col1 = rb
            .column(1)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(col1.value(0), t2);
        assert!(col1.is_null(1));
        assert!(col1.timezone().is_some());

        let col2 = rb.column(2).as_any().downcast_ref::<StructArray>().unwrap();
        let inner = col2
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(inner.values().as_ref(), &[t1, t2]);

        let col3 = rb.column(3).as_any().downcast_ref::<ListArray>().unwrap();
        let elems = col3
            .values()
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(elems.values().as_ref(), &[t1, t2, t2]);
    }
}
