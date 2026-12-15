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

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use databend_common_column::binary::BinaryColumn;
use databend_common_column::binview::StringColumn;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use super::ARROW_EXT_TYPE_BITMAP;
use super::ARROW_EXT_TYPE_EMPTY_ARRAY;
use super::ARROW_EXT_TYPE_EMPTY_MAP;
use super::ARROW_EXT_TYPE_GEOGRAPHY;
use super::ARROW_EXT_TYPE_GEOMETRY;
use super::ARROW_EXT_TYPE_INTERVAL;
use super::ARROW_EXT_TYPE_OPAQUE;
use super::ARROW_EXT_TYPE_TIMESTAMP_NTZ;
use super::ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE;
use super::ARROW_EXT_TYPE_VARIANT;
use super::ARROW_EXT_TYPE_VECTOR;
use super::EXTENSION_KEY;
use crate::BlockEntry;
use crate::Column;
use crate::DataBlock;
use crate::DataField;
use crate::DataSchema;
use crate::Scalar;
use crate::TableDataType;
use crate::TableField;
use crate::TableSchema;
use crate::Value;
use crate::types::AnyType;
use crate::types::ArrayColumn;
use crate::types::DataType;
use crate::types::DecimalColumn;
use crate::types::DecimalDataType;
use crate::types::DecimalSize;
use crate::types::GeographyColumn;
use crate::types::NumberColumn;
use crate::types::NumberDataType;
use crate::types::VectorColumn;
use crate::types::VectorDataType;
use crate::types::opaque::OpaqueColumn;

impl TryFrom<&Field> for DataField {
    type Error = ErrorCode;
    fn try_from(arrow_f: &Field) -> Result<DataField> {
        Ok(DataField::from(&TableField::try_from(arrow_f)?))
    }
}

impl TryFrom<&Field> for TableField {
    type Error = ErrorCode;
    fn try_from(arrow_f: &Field) -> Result<TableField> {
        let mut data_type = match arrow_f
            .metadata()
            .get(EXTENSION_KEY)
            .map(|x| x.as_str())
            .unwrap_or("")
        {
            ARROW_EXT_TYPE_EMPTY_ARRAY => TableDataType::EmptyArray,
            ARROW_EXT_TYPE_EMPTY_MAP => TableDataType::EmptyMap,
            ARROW_EXT_TYPE_BITMAP => TableDataType::Bitmap,
            ARROW_EXT_TYPE_VARIANT => TableDataType::Variant,
            ARROW_EXT_TYPE_GEOMETRY => TableDataType::Geometry,
            ARROW_EXT_TYPE_GEOGRAPHY => TableDataType::Geography,
            ARROW_EXT_TYPE_INTERVAL => TableDataType::Interval,
            ARROW_EXT_TYPE_VECTOR => match arrow_f.data_type() {
                ArrowDataType::FixedSizeList(field, dimension) => {
                    let vector_ty = match field.data_type() {
                        ArrowDataType::Int8 => VectorDataType::Int8(*dimension as u64),
                        ArrowDataType::Float32 => VectorDataType::Float32(*dimension as u64),
                        _ => {
                            return Err(ErrorCode::Internal(format!(
                                "Unsupported FixedSizeList Arrow type: {:?}",
                                field.data_type()
                            )));
                        }
                    };
                    TableDataType::Vector(vector_ty)
                }
                arrow_type => {
                    return Err(ErrorCode::Internal(format!(
                        "Unsupported Arrow type: {:?}",
                        arrow_type
                    )));
                }
            },
            ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE => TableDataType::TimestampTz,
            ARROW_EXT_TYPE_TIMESTAMP_NTZ => TableDataType::TimestampNtz,
            ARROW_EXT_TYPE_OPAQUE => {
                let ArrowDataType::FixedSizeList(_, size) = arrow_f.data_type() else {
                    unreachable!()
                };
                TableDataType::Opaque(*size as _)
            }
            _ => match arrow_f.data_type() {
                ArrowDataType::Null => TableDataType::Null,
                ArrowDataType::Boolean => TableDataType::Boolean,
                ArrowDataType::Int8 => TableDataType::Number(NumberDataType::Int8),
                ArrowDataType::Int16 => TableDataType::Number(NumberDataType::Int16),
                ArrowDataType::Int32 => TableDataType::Number(NumberDataType::Int32),
                ArrowDataType::Int64 => TableDataType::Number(NumberDataType::Int64),
                ArrowDataType::UInt8 => TableDataType::Number(NumberDataType::UInt8),
                ArrowDataType::UInt16 => TableDataType::Number(NumberDataType::UInt16),
                ArrowDataType::UInt32 => TableDataType::Number(NumberDataType::UInt32),
                ArrowDataType::UInt64 => TableDataType::Number(NumberDataType::UInt64),
                ArrowDataType::Float32 => TableDataType::Number(NumberDataType::Float32),
                ArrowDataType::Float64 => TableDataType::Number(NumberDataType::Float64),

                ArrowDataType::FixedSizeBinary(_)
                | ArrowDataType::Binary
                | ArrowDataType::LargeBinary
                | ArrowDataType::BinaryView => TableDataType::Binary,
                ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
                    TableDataType::String
                }
                ArrowDataType::Decimal64(precision, scale) if *scale >= 0 => {
                    TableDataType::Decimal(DecimalDataType::Decimal64(DecimalSize::new(
                        *precision,
                        *scale as _,
                    )?))
                }
                ArrowDataType::Decimal128(precision, scale) if *scale >= 0 => {
                    TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::new(
                        *precision,
                        *scale as _,
                    )?))
                }
                ArrowDataType::Decimal256(precision, scale) if *scale >= 0 => {
                    TableDataType::Decimal(DecimalDataType::Decimal256(DecimalSize::new(
                        *precision,
                        *scale as _,
                    )?))
                }
                ArrowDataType::Timestamp(_, _) => TableDataType::Timestamp,
                ArrowDataType::Date32 | ArrowDataType::Date64 => TableDataType::Date,
                ArrowDataType::List(field)
                | ArrowDataType::LargeList(field)
                | ArrowDataType::FixedSizeList(field, _) => {
                    let inner_type = TableField::try_from(field.as_ref())?;
                    TableDataType::Array(Box::new(inner_type.data_type))
                }
                ArrowDataType::Map(field, _) => {
                    if let ArrowDataType::Struct(fields) = field.data_type() {
                        let fields_name: Vec<String> =
                            fields.iter().map(|f| f.name().clone()).collect();
                        let fields_type: Vec<TableDataType> = fields
                            .iter()
                            .map(|f| TableField::try_from(f.as_ref()).map(|f| f.data_type))
                            .collect::<Result<Vec<_>>>()?;
                        TableDataType::Map(Box::new(TableDataType::Tuple {
                            fields_name,
                            fields_type,
                        }))
                    } else {
                        return Err(ErrorCode::Internal(format!(
                            "Invalid map field type: {:?}",
                            field.data_type()
                        )));
                    }
                }
                ArrowDataType::Struct(fields) => {
                    let fields_name: Vec<String> =
                        fields.iter().map(|f| f.name().clone()).collect();
                    let fields_type: Vec<TableDataType> = fields
                        .iter()
                        .map(|f| TableField::try_from(f.as_ref()).map(|f| f.data_type))
                        .collect::<Result<Vec<_>>>()?;
                    TableDataType::Tuple {
                        fields_name,
                        fields_type,
                    }
                }
                ArrowDataType::Dictionary(_, b) => {
                    let inner_f =
                        Field::new(arrow_f.name(), b.as_ref().clone(), arrow_f.is_nullable());
                    return Self::try_from(&inner_f);
                }
                arrow_type => {
                    return Err(ErrorCode::Internal(format!(
                        "Unsupported Arrow type: {:?}",
                        arrow_type
                    )));
                }
            },
        };
        if arrow_f.is_nullable() {
            data_type = data_type.wrap_nullable();
        }
        Ok(TableField::new(arrow_f.name(), data_type))
    }
}

impl TryFrom<&Schema> for DataSchema {
    type Error = ErrorCode;
    fn try_from(schema: &Schema) -> Result<DataSchema> {
        let fields = schema
            .fields()
            .iter()
            .map(|arrow_f| DataField::try_from(arrow_f.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        Ok(DataSchema::new_from(
            fields,
            schema.metadata().clone().into_iter().collect(),
        ))
    }
}

impl TryFrom<&Schema> for TableSchema {
    type Error = ErrorCode;
    fn try_from(schema: &Schema) -> Result<TableSchema> {
        let fields = schema
            .fields()
            .iter()
            .map(|arrow_f| TableField::try_from(arrow_f.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        Ok(TableSchema::new_from(
            fields,
            schema.metadata().clone().into_iter().collect(),
        ))
    }
}

impl DataBlock {
    pub fn from_record_batch(schema: &DataSchema, batch: &RecordBatch) -> Result<Self> {
        Self::from_record_batch_impl(schema, batch, false)
    }

    /// Like [`Self::from_record_batch`], but reads columns with
    /// [`Value::from_arrow_rs`] as table reads do, so a column whose values are
    /// all NULL is read back as a constant NULL. Arrow has no constant column,
    /// so a constant NULL column is written out in full; reading it back as a
    /// full column would keep it at full width in memory.
    pub fn from_record_batch_keep_null_const(
        schema: &DataSchema,
        batch: &RecordBatch,
    ) -> Result<Self> {
        Self::from_record_batch_impl(schema, batch, true)
    }

    fn from_record_batch_impl(
        schema: &DataSchema,
        batch: &RecordBatch,
        keep_null_const: bool,
    ) -> Result<Self> {
        if schema.fields().len() != batch.num_columns() {
            return Err(ErrorCode::Internal(format!(
                "conversion from RecordBatch to DataBlock failed, schema fields len: {}, RecordBatch columns len: {}",
                schema.fields().len(),
                batch.num_columns()
            )));
        }

        if batch.num_columns() == 0 {
            return Ok(DataBlock::new(vec![], batch.num_rows()));
        }

        let num_rows = batch.num_rows();
        // Value::from_arrow_rs takes an array of no rows as all NULL.
        let keep_null_const = keep_null_const && num_rows > 0;
        let mut entries = Vec::with_capacity(batch.columns().len());
        for (array, field) in batch.columns().iter().zip(schema.fields()) {
            let data_type = field.data_type();
            let entry = if keep_null_const {
                let value = Value::from_arrow_rs(array.clone(), data_type)?;
                BlockEntry::new(value, || (data_type.clone(), num_rows))
            } else {
                Column::from_arrow_rs(array.clone(), data_type)?.into()
            };
            entries.push(entry);
        }

        Ok(DataBlock::new(entries, num_rows))
    }
}

impl Value<AnyType> {
    pub fn from_arrow_rs(array: ArrayRef, data_type: &DataType) -> Result<Self> {
        if array.null_count() == array.len() && data_type.is_nullable_or_null() {
            return Ok(Value::Scalar(Scalar::Null));
        }
        Ok(Value::Column(Column::from_arrow_rs(array, data_type)?))
    }
}

impl Column {
    pub fn arrow_field(&self) -> Field {
        let f = DataField::new("DUMMY", self.data_type());
        Field::from(&f)
    }

    pub fn from_arrow_rs(mut array: ArrayRef, data_type: &DataType) -> Result<Self> {
        if let ArrowDataType::Dictionary(_, v) = array.data_type() {
            array = arrow_cast::cast(array.as_ref(), v.as_ref())?;
        }

        let column = match data_type {
            DataType::Null => Column::Null { len: array.len() },
            DataType::EmptyArray => Column::EmptyArray { len: array.len() },
            DataType::EmptyMap => Column::EmptyMap { len: array.len() },
            DataType::Number(ty) => {
                let col = NumberColumn::try_from_arrow_data(array.to_data())?;
                if col.data_type() != *ty {
                    return Err(arrow_type_mismatch(array.data_type(), data_type));
                }
                Column::Number(col)
            }
            DataType::Boolean => {
                if array.data_type() != &ArrowDataType::Boolean {
                    return Err(arrow_type_mismatch(array.data_type(), data_type));
                }
                Column::Boolean(Bitmap::from_array_data(array.to_data()))
            }
            DataType::String => Column::String(try_to_string_column(array)?),
            DataType::Decimal(size) => {
                let col = DecimalColumn::try_from_arrow_data(array.to_data())?;
                if col.size() != *size {
                    return Err(arrow_type_mismatch(array.data_type(), data_type));
                }
                Column::Decimal(col.strict_decimal())
            }
            DataType::Timestamp => {
                let array = arrow_cast::cast(
                    array.as_ref(),
                    &ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                )?;
                let buffer: Buffer<i64> = array.to_data().buffers()[0].clone().into();
                Column::Timestamp(buffer)
            }
            DataType::TimestampTz => {
                let array = arrow_cast::cast(array.as_ref(), &ArrowDataType::Decimal128(38, 0))?;
                let buffer: Buffer<timestamp_tz> = array.to_data().buffers()[0].clone().into();
                Column::TimestampTz(buffer)
            }
            DataType::TimestampNtz => {
                let array = arrow_cast::cast(
                    array.as_ref(),
                    &ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                )?;
                let buffer: Buffer<i64> = array.to_data().buffers()[0].clone().into();
                Column::TimestampNtz(buffer)
            }
            DataType::Date => {
                let array = arrow_cast::cast(array.as_ref(), &ArrowDataType::Date32)?;
                let buffer: Buffer<i32> = array.to_data().buffers()[0].clone().into();
                Column::Date(buffer)
            }
            DataType::Interval => {
                let array = arrow_cast::cast(array.as_ref(), &ArrowDataType::Decimal128(38, 0))?;
                let buffer: Buffer<months_days_micros> =
                    array.to_data().buffers()[0].clone().into();
                Column::Interval(buffer)
            }
            DataType::Nullable(inner) => {
                if inner.is_nullable_or_null() {
                    return Err(ErrorCode::Internal(format!(
                        "invalid nullable inner type: {inner}"
                    )));
                }
                let validity = match array.nulls() {
                    Some(nulls) => Bitmap::from_null_buffer(nulls.clone()),
                    None => Bitmap::new_constant(true, array.len()),
                };
                let column = Column::from_arrow_rs(array, inner)?;
                column.wrap_nullable(Some(validity))
            }
            DataType::Array(inner) => {
                let f = DataField::new("DUMMY", *inner.clone());
                let inner_f = Field::from(&f);
                let array =
                    arrow_cast::cast(array.as_ref(), &ArrowDataType::LargeList(inner_f.into()))?;

                let array = array
                    .as_any()
                    .downcast_ref::<arrow_array::LargeListArray>()
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "Cannot downcast to LargeListArray from array: {:?}",
                            array
                        ))
                    })?;
                let values = Column::from_arrow_rs(array.values().clone(), inner.as_ref())?;
                let offsets: Buffer<u64> = array.offsets().inner().inner().clone().into();

                let inner_col = ArrayColumn::new(values, offsets);
                Column::Array(Box::new(inner_col))
            }
            DataType::Map(inner) => {
                let array = array
                    .as_any()
                    .downcast_ref::<arrow_array::MapArray>()
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "Cannot downcast to MapArray from array: {:?}",
                            array
                        ))
                    })?;
                let entries = Arc::new(array.entries().clone());
                let values = Column::from_arrow_rs(entries, inner.as_ref())?;
                let offsets: Buffer<i32> = array.offsets().inner().inner().clone().into();
                let offsets = offsets.into_iter().map(|x| x as u64).collect();

                let inner_col = ArrayColumn::new(values, offsets);
                Column::Map(Box::new(inner_col))
            }
            DataType::Tuple(ts) => {
                let array = array
                    .as_any()
                    .downcast_ref::<arrow_array::StructArray>()
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "Cannot downcast to StructArray from array: {:?}",
                            array
                        ))
                    })?;
                if array.num_columns() != ts.len() {
                    return Err(arrow_type_mismatch(array.data_type(), data_type));
                }
                let columns = array
                    .columns()
                    .iter()
                    .zip(ts.iter())
                    .map(|(array, ty)| Column::from_arrow_rs(array.clone(), ty))
                    .collect::<Result<Vec<_>>>()?;
                Column::Tuple(columns)
            }
            DataType::AggregateState(state) => Column::from_arrow_rs(array, state.physical_type())?,

            DataType::Binary => Column::Binary(try_to_binary_column(array)?),
            DataType::Opaque(size) => Column::Opaque(try_to_opaque_column(array, *size)?),

            DataType::Bitmap => Column::Bitmap(try_to_binary_column(array)?),
            DataType::Variant => Column::Variant(try_to_binary_column(array)?),
            DataType::Geometry => Column::Geometry(try_to_binary_column(array)?),
            DataType::Geography => Column::Geography(GeographyColumn(try_to_binary_column(array)?)),
            DataType::Vector(ty) => {
                let (num_ty, inner_ty, dimension) = match ty {
                    VectorDataType::Int8(dimension) => {
                        (NumberDataType::Int8, ArrowDataType::Int8, *dimension as i32)
                    }
                    VectorDataType::Float32(dimension) => (
                        NumberDataType::Float32,
                        ArrowDataType::Float32,
                        *dimension as i32,
                    ),
                };
                let inner_field = Arc::new(Field::new_list_field(inner_ty, false));
                let list_type = ArrowDataType::FixedSizeList(inner_field, dimension);
                let array = arrow_cast::cast(array.as_ref(), &list_type)?;

                let array = array
                    .as_any()
                    .downcast_ref::<arrow_array::FixedSizeListArray>()
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "Cannot downcast to FixedSizeListArray from array: {:?}",
                            array
                        ))
                    })?;
                let col = Column::from_arrow_rs(array.values().clone(), &DataType::Number(num_ty))?;
                let num_values = col.as_number().unwrap();
                match ty {
                    VectorDataType::Int8(dimension) => {
                        let values = num_values.as_int8().unwrap();
                        Column::Vector(VectorColumn::Int8((values.clone(), *dimension as usize)))
                    }
                    VectorDataType::Float32(dimension) => {
                        let values = num_values.as_float32().unwrap();
                        Column::Vector(VectorColumn::Float32((values.clone(), *dimension as usize)))
                    }
                }
            }
            DataType::Generic(_) => unreachable!("Generic type is not supported"),
            DataType::StageLocation => unreachable!("StageLocation type is not supported"),
        };

        Ok(column)
    }
}

fn arrow_type_mismatch(arrow_type: &ArrowDataType, data_type: &DataType) -> ErrorCode {
    ErrorCode::BadDataValueType(format!(
        "cannot convert arrow array of type {arrow_type:?} into column of type {data_type}"
    ))
}

// Convert from `ArrayData` into BinaryColumn ignores the validity
fn try_to_binary_column(array: ArrayRef) -> Result<BinaryColumn> {
    let array = if !matches!(array.data_type(), ArrowDataType::LargeBinary) {
        arrow_cast::cast(array.as_ref(), &ArrowDataType::LargeBinary)?
    } else {
        array
    };

    let data = array.to_data();
    let offsets = data.buffers()[0].clone();
    let values = data.buffers()[1].clone();

    Ok(BinaryColumn::new(values.into(), offsets.into()))
}

// Convert from `ArrayData` into BinaryColumn ignores the validity
fn try_to_string_column(array: ArrayRef) -> Result<StringColumn> {
    let array = if !matches!(array.data_type(), ArrowDataType::Utf8View) {
        arrow_cast::cast(array.as_ref(), &ArrowDataType::Utf8View)?
    } else {
        array
    };

    let data = array.to_data();
    Ok(data.into())
}

fn try_to_opaque_column(array: ArrayRef, size: usize) -> Result<OpaqueColumn> {
    let expected_type = ArrowDataType::FixedSizeList(
        Field::new_list_field(ArrowDataType::UInt64, false).into(),
        size as _,
    );
    let array = if array.data_type() != &expected_type {
        arrow_cast::cast(array.as_ref(), &expected_type)?
    } else {
        array
    };

    let array = array
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeListArray>()
        .ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Cannot downcast to FixedSizeListArray from array: {:?}",
                array
            ))
        })?;

    let data = array.values().to_data();
    OpaqueColumn::try_from_arrow_data(data, size)
}
