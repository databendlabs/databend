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

//! Conversion of Arrow data into Databend types.
//!
//! The inverse of `to.rs`: the type of an Arrow field (`extension_type`, `arrow_type`), and
//! the column of an Arrow array (`Conversion`).

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::OffsetSizeTrait;
use arrow_array::RecordBatch;
use arrow_buffer::BooleanBufferBuilder;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use arrow_schema::TimeUnit;
use databend_common_column::binary::BinaryColumn;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::NativeType;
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
use crate::types::StringColumn;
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
        let mut data_type = match arrow_f.metadata().get(EXTENSION_KEY) {
            Some(extension) => extension_type(extension, arrow_f)?,
            None => arrow_type(arrow_f.data_type())?,
        };
        if arrow_f.is_nullable() {
            data_type = data_type.wrap_nullable();
        }
        Ok(TableField::new(arrow_f.name(), data_type))
    }
}

impl TableField {
    /// For data written by another system, which cannot have the types internal to Databend.
    pub fn from_foreign_arrow(arrow_f: &Field) -> Result<TableField> {
        let field = TableField::try_from(arrow_f)?;
        check_external_type(field.name(), field.data_type())?;
        Ok(field)
    }
}

impl TryFrom<&Schema> for DataSchema {
    type Error = ErrorCode;
    fn try_from(schema: &Schema) -> Result<DataSchema> {
        data_schema(schema, |field| TableField::try_from(field))
    }
}

impl TryFrom<&Schema> for TableSchema {
    type Error = ErrorCode;
    fn try_from(schema: &Schema) -> Result<TableSchema> {
        table_schema(schema, |field| TableField::try_from(field))
    }
}

impl DataSchema {
    /// See [`TableField::from_foreign_arrow`].
    pub fn from_foreign_arrow(schema: &Schema) -> Result<DataSchema> {
        data_schema(schema, TableField::from_foreign_arrow)
    }
}

impl TableSchema {
    /// See [`TableField::from_foreign_arrow`].
    pub fn from_foreign_arrow(schema: &Schema) -> Result<TableSchema> {
        table_schema(schema, TableField::from_foreign_arrow)
    }
}

fn table_schema(
    schema: &Schema,
    field: impl Fn(&Field) -> Result<TableField>,
) -> Result<TableSchema> {
    let fields = schema
        .fields()
        .iter()
        .map(|arrow_f| field(arrow_f))
        .collect::<Result<Vec<_>>>()?;
    Ok(TableSchema::new_from(
        fields,
        schema.metadata().clone().into_iter().collect(),
    ))
}

fn data_schema(
    schema: &Schema,
    field: impl Fn(&Field) -> Result<TableField>,
) -> Result<DataSchema> {
    let fields = schema
        .fields()
        .iter()
        .map(|arrow_f| Ok(DataField::from(&field(arrow_f)?)))
        .collect::<Result<Vec<_>>>()?;
    Ok(DataSchema::new_from(
        fields,
        schema.metadata().clone().into_iter().collect(),
    ))
}

fn check_external_type(name: &str, data_type: &TableDataType) -> Result<()> {
    match data_type {
        TableDataType::Opaque(_) => Err(internal_type(name)),
        TableDataType::Nullable(inner)
        | TableDataType::Array(inner)
        | TableDataType::Map(inner) => check_external_type(name, inner),
        TableDataType::Tuple { fields_type, .. } => fields_type
            .iter()
            .try_for_each(|field_type| check_external_type(name, field_type)),
        _ => Ok(()),
    }
}

fn internal_type(name: &str) -> ErrorCode {
    ErrorCode::BadDataValueType(format!(
        "Arrow field {name:?} has a type internal to Databend"
    ))
}

/// Only Databend writes extension types: in the fields of its Arrow data, in the
/// `ARROW:schema` of its Parquet files, and in the key-value metadata of the Parquet files it
/// unloaded from #12002 until #16386 (`infer_schema_with_extension`). A name is accepted only
/// on an Arrow type Databend has written for it.
fn extension_type(extension: &str, arrow_f: &Field) -> Result<TableDataType> {
    use ArrowDataType as Arrow;
    let physical = arrow_f.data_type();
    let data_type = match (extension, physical) {
        (ARROW_EXT_TYPE_EMPTY_ARRAY, Arrow::Boolean) => TableDataType::EmptyArray,
        (ARROW_EXT_TYPE_EMPTY_MAP, Arrow::Boolean) => TableDataType::EmptyMap,
        // A legacy unloaded file has no `ARROW:schema`, so its columns come back as `Binary`.
        (ARROW_EXT_TYPE_BITMAP, Arrow::LargeBinary | Arrow::Binary) => TableDataType::Bitmap,
        (ARROW_EXT_TYPE_VARIANT, Arrow::LargeBinary | Arrow::Binary) => TableDataType::Variant,
        (ARROW_EXT_TYPE_GEOMETRY, Arrow::LargeBinary | Arrow::Binary) => TableDataType::Geometry,
        (ARROW_EXT_TYPE_GEOGRAPHY, Arrow::LargeBinary | Arrow::Binary) => TableDataType::Geography,
        // #16990, #18892.
        (ARROW_EXT_TYPE_INTERVAL, Arrow::Decimal128(38, 0)) => TableDataType::Interval,
        (ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE, Arrow::Decimal128(38, 0)) => TableDataType::TimestampTz,
        // #21221.
        (ARROW_EXT_TYPE_TIMESTAMP_NTZ, Arrow::Timestamp(TimeUnit::Microsecond, None)) => {
            TableDataType::TimestampNtz
        }
        // #18044. databend-udf marks the items nullable.
        (ARROW_EXT_TYPE_VECTOR, Arrow::FixedSizeList(item, dimension)) if *dimension > 0 => {
            let dimension = *dimension as u64;
            match item.data_type() {
                Arrow::Int8 => TableDataType::Vector(VectorDataType::Int8(dimension)),
                Arrow::Float32 => TableDataType::Vector(VectorDataType::Float32(dimension)),
                _ => return Err(malformed_extension(extension, arrow_f)),
            }
        }
        // #18584.
        (ARROW_EXT_TYPE_OPAQUE, Arrow::FixedSizeList(item, size))
            if *item.data_type() == Arrow::UInt64
                && !item.is_nullable()
                && (1..=6).contains(size) =>
        {
            TableDataType::Opaque(*size as _)
        }
        _ => return Err(malformed_extension(extension, arrow_f)),
    };
    Ok(data_type)
}

fn malformed_extension(extension: &str, arrow_f: &Field) -> ErrorCode {
    let mut message = format!(
        "Arrow field {:?} has a malformed extension type {extension:?} on {:?}",
        arrow_f.name(),
        arrow_f.data_type()
    );
    // The HTTP handler writes VARIANT so in Arrow query results (`blocks_serializer.rs`).
    if extension == ARROW_EXT_TYPE_VARIANT
        && matches!(
            arrow_f.data_type(),
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
        )
    {
        message.push_str(
            ": it holds the JSON text of a Databend query result in Arrow, which is not read \
             back as VARIANT; remove the extension type to read it as a string, then convert \
             it with PARSE_JSON",
        );
    }
    ErrorCode::BadDataValueType(message)
}

/// The type of a field without an extension type, not nullable.
fn arrow_type(physical: &ArrowDataType) -> Result<TableDataType> {
    let child_type = |field: &Field| TableField::try_from(field).map(|field| field.data_type);
    let tuple_type = |fields: &arrow_schema::Fields| -> Result<TableDataType> {
        Ok(TableDataType::Tuple {
            fields_name: fields.iter().map(|f| f.name().clone()).collect(),
            fields_type: fields
                .iter()
                .map(|f| child_type(f))
                .collect::<Result<Vec<_>>>()?,
        })
    };
    let data_type = match physical {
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
        ArrowDataType::Decimal64(precision, scale) if *scale >= 0 => TableDataType::Decimal(
            DecimalDataType::Decimal64(DecimalSize::new(*precision, *scale as _)?),
        ),
        ArrowDataType::Decimal128(precision, scale) if *scale >= 0 => TableDataType::Decimal(
            DecimalDataType::Decimal128(DecimalSize::new(*precision, *scale as _)?),
        ),
        ArrowDataType::Decimal256(precision, scale) if *scale >= 0 => TableDataType::Decimal(
            DecimalDataType::Decimal256(DecimalSize::new(*precision, *scale as _)?),
        ),
        ArrowDataType::Timestamp(_, _) => TableDataType::Timestamp,
        ArrowDataType::Date32 | ArrowDataType::Date64 => TableDataType::Date,
        ArrowDataType::List(item)
        | ArrowDataType::LargeList(item)
        | ArrowDataType::FixedSizeList(item, _) => {
            TableDataType::Array(Box::new(child_type(item)?))
        }
        ArrowDataType::Map(entries, _) => match entries.data_type() {
            ArrowDataType::Struct(fields) => TableDataType::Map(Box::new(tuple_type(fields)?)),
            entries_type => {
                return Err(ErrorCode::Internal(format!(
                    "Invalid map field type: {entries_type:?}"
                )));
            }
        },
        ArrowDataType::Struct(fields) => tuple_type(fields)?,
        ArrowDataType::Dictionary(_, values) => arrow_type(values)?,
        unsupported => {
            return Err(ErrorCode::Internal(format!(
                "Unsupported Arrow type: {unsupported:?}"
            )));
        }
    };
    Ok(data_type)
}

impl DataBlock {
    pub fn from_record_batch(schema: &DataSchema, batch: &RecordBatch) -> Result<Self> {
        Self::from_record_batch_impl(schema, batch, Source::Internal, false)
    }

    /// For data written by another system.
    pub fn from_foreign_record_batch(schema: &DataSchema, batch: &RecordBatch) -> Result<Self> {
        Self::from_record_batch_impl(schema, batch, Source::Import, false)
    }

    /// Reads a column of only NULLs back as a constant NULL, as table reads do: Arrow has no
    /// constant column, so it was written out in full.
    pub fn from_record_batch_keep_null_const(
        schema: &DataSchema,
        batch: &RecordBatch,
    ) -> Result<Self> {
        Self::from_record_batch_impl(schema, batch, Source::Internal, true)
    }

    fn from_record_batch_impl(
        schema: &DataSchema,
        batch: &RecordBatch,
        source: Source,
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
                Conversion::of(source)
                    .column(array.clone(), data_type)?
                    .into()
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
    /// For data written by another system.
    pub fn from_foreign_arrow(array: ArrayRef, data_type: &DataType) -> Result<Self> {
        Conversion::of(Source::Import).column(array, data_type)
    }

    pub fn arrow_field(&self) -> Field {
        let f = DataField::new("DUMMY", self.data_type());
        Field::from(&f)
    }

    pub fn from_arrow_rs(array: ArrayRef, data_type: &DataType) -> Result<Self> {
        Conversion::of(Source::Internal).column(array, data_type)
    }
}

/// Who wrote the Arrow data, which decides the conversions of values a conversion may make.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    /// Databend, or a producer of the types Databend declares to it: table data and indexes,
    /// spill, query exchange, the result cache, column oriented segments and script UDFs. Its
    /// values need no conversion.
    Internal,
    /// Another system: stage files, lake tables, and UDF servers, which declare their own
    /// Arrow types.
    Import,
}

/// A conversion of an Arrow array into a column, carried down into the children of nested
/// types.
///
/// Every source may give a type in any Arrow container of its values: the string, binary and
/// list types, and decimals of any width. Only an import may need its values converted, and
/// only Databend has its internal types. The producers of each input are noted in
/// `tests/it/arrow_conversion.rs`. The inputs noted as not reached would be taken by
/// `arrow_cast`, but no source produces them.
#[derive(Clone, Copy)]
struct Conversion<'a> {
    source: Source,
    /// The rows the column shows, `None` for all. The rows of an enclosing NULL row are not
    /// shown, and may store anything.
    visible: Option<&'a NullBuffer>,
}

impl Conversion<'_> {
    fn of(source: Source) -> Self {
        Conversion {
            source,
            visible: None,
        }
    }

    fn showing<'b>(self, visible: Option<&'b NullBuffer>) -> Conversion<'b> {
        Conversion {
            source: self.source,
            visible,
        }
    }

    /// A type that is not nullable has no NULL in the rows it shows.
    fn column(self, mut array: ArrayRef, data_type: &DataType) -> Result<Column> {
        if let ArrowDataType::Dictionary(_, values) = array.data_type() {
            array = cast(array.as_ref(), values)?;
        }
        match data_type {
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
                let visible = NullBuffer::union(self.visible, array.nulls())
                    .filter(|rows| rows.null_count() > 0);
                let column = self.showing(visible.as_ref()).values(array, inner)?;
                Ok(column.wrap_nullable(Some(validity)))
            }
            // An array of another type reports that rather than its NULLs.
            _ => {
                let column = self.values(array.clone(), data_type)?;
                if !data_type.is_null() && has_visible_null(self.visible, array.as_ref()) {
                    return Err(unexpected_null(data_type));
                }
                Ok(column)
            }
        }
    }

    /// Whether converting a column of `data_type` reads the rows it shows: to check that a
    /// value that is not nullable is not NULL there, or to cast only them. A list works out
    /// the items it shows only then.
    fn reads_visible(self, data_type: &DataType) -> bool {
        match data_type {
            DataType::Nullable(inner) => self.values_read_visible(inner),
            DataType::Null => false,
            _ => true,
        }
    }

    /// Whether [`Self::values`] of `data_type` reads the rows shown.
    fn values_read_visible(self, data_type: &DataType) -> bool {
        match data_type {
            DataType::Timestamp | DataType::Date => self.source == Source::Import,
            DataType::Array(item_type) | DataType::Map(item_type) => self.reads_visible(item_type),
            DataType::Tuple(field_types) => field_types.iter().any(|ty| self.reads_visible(ty)),
            DataType::Vector(_) | DataType::Opaque(_) => true,
            DataType::AggregateState(state) => self.values_read_visible(state.physical_type()),
            _ => false,
        }
    }

    /// The values of `array`, whatever its NULL rows store, as a column of `data_type`, which
    /// is not nullable.
    fn values(self, array: ArrayRef, data_type: &DataType) -> Result<Column> {
        use ArrowDataType as Arrow;
        let len = array.len();
        let decimal_38_0 = Arrow::Decimal128(38, 0);
        let column = match data_type {
            // Inferred only from `Null`.
            DataType::Null => {
                expect(matches!(array.data_type(), Arrow::Null), &array, data_type)?;
                Column::Null { len }
            }
            // Named only by Databend, on `Boolean`.
            DataType::EmptyArray => {
                expect(array.data_type() == &Arrow::Boolean, &array, data_type)?;
                Column::EmptyArray { len }
            }
            DataType::EmptyMap => {
                expect(array.data_type() == &Arrow::Boolean, &array, data_type)?;
                Column::EmptyMap { len }
            }
            DataType::Boolean => {
                expect(array.data_type() == &Arrow::Boolean, &array, data_type)?;
                Column::Boolean(Bitmap::from_array_data(array.to_data()))
            }
            DataType::Number(number_type) => self.number(&array, data_type, *number_type)?,
            DataType::Decimal(size) => {
                let column = DecimalColumn::try_from_arrow_data(array.to_data())?;
                expect(column.size() == *size, &array, data_type)?;
                Column::Decimal(column.strict_decimal())
            }
            DataType::String => Column::String(read_string(array, data_type)?),
            DataType::Binary => Column::Binary(read_binary(array, data_type)?),
            DataType::Variant => Column::Variant(read_binary(array, data_type)?),
            DataType::Bitmap => Column::Bitmap(read_binary(array, data_type)?),
            DataType::Geometry => Column::Geometry(read_binary(array, data_type)?),
            DataType::Geography => {
                Column::Geography(GeographyColumn(read_binary(array, data_type)?))
            }
            DataType::Timestamp => Column::Timestamp(self.timestamp(array, data_type)?),
            // Named only by Databend, on `Timestamp(µs)` (`extension_type`). Not reached: other
            // units and time zones, read as TIMESTAMP.
            DataType::TimestampNtz => {
                let microseconds = Arrow::Timestamp(TimeUnit::Microsecond, None);
                expect(array.data_type() == &microseconds, &array, data_type)?;
                Column::TimestampNtz(values(&array))
            }
            // Named only by Databend, on `Decimal128(38, 0)`. Not reached: other numbers.
            DataType::TimestampTz => {
                expect(array.data_type() == &decimal_38_0, &array, data_type)?;
                Column::TimestampTz(values(&array))
            }
            DataType::Interval => {
                expect(array.data_type() == &decimal_38_0, &array, data_type)?;
                Column::Interval(values(&array))
            }
            DataType::Date => Column::Date(self.date(array, data_type)?),
            DataType::Array(item_type) => self.array(array, data_type, item_type)?,
            DataType::Tuple(field_types) => self.tuple(array, data_type, field_types)?,
            DataType::Map(entry_type) => self.map(array, data_type, entry_type)?,
            DataType::Vector(vector_type) => self.vector(array, data_type, *vector_type)?,
            DataType::Opaque(size) => self.opaque(array, data_type, *size)?,
            DataType::AggregateState(state) => self.values(array, state.physical_type())?,
            DataType::Nullable(_) => unreachable!("NULLs are read by `column`"),
            DataType::Generic(_) => unreachable!("Generic type is not supported"),
            DataType::StageLocation => unreachable!("StageLocation type is not supported"),
        };
        Ok(column)
    }

    /// An import may read dates and timestamps as integers: a file read with
    /// USE_LOGIC_TYPE = FALSE types them so (`schema_date_time_to_int`).
    fn number(
        self,
        array: &ArrayRef,
        data_type: &DataType,
        number_type: NumberDataType,
    ) -> Result<Column> {
        let date_time = matches!(
            array.data_type(),
            ArrowDataType::Timestamp(_, _) | ArrowDataType::Date32 | ArrowDataType::Date64
        );
        expect(
            !date_time || self.source == Source::Import,
            array,
            data_type,
        )?;
        let column = NumberColumn::try_from_arrow_data(array.to_data())?;
        expect(column.data_type() == number_type, array, data_type)?;
        Ok(Column::Number(column))
    }

    /// An import has any unit and time zone. Not reached: dates, numbers and strings, inferred
    /// as other types.
    fn timestamp(self, array: ArrayRef, data_type: &DataType) -> Result<Buffer<i64>> {
        let microseconds = ArrowDataType::Timestamp(TimeUnit::Microsecond, None);
        let array = match array.data_type() {
            ArrowDataType::Timestamp(TimeUnit::Microsecond, time_zone)
                if time_zone.is_none() || self.source == Source::Import =>
            {
                array
            }
            // Scaling may overflow on what the rows not shown store.
            ArrowDataType::Timestamp(_, _) if self.source == Source::Import => {
                cast(mask(array, self.visible)?.as_ref(), &microseconds)?
            }
            other => return Err(arrow_type_mismatch(other, data_type)),
        };
        Ok(values(&array))
    }

    fn date(self, array: ArrayRef, data_type: &DataType) -> Result<Buffer<i32>> {
        let array = match array.data_type() {
            ArrowDataType::Date32 => array,
            ArrowDataType::Date64 if self.source == Source::Import => {
                cast(mask(array, self.visible)?.as_ref(), &ArrowDataType::Date32)?
            }
            other => return Err(arrow_type_mismatch(other, data_type)),
        };
        Ok(values(&array))
    }

    /// Not reached: items of another type, as they are inferred from the same data.
    fn array(self, array: ArrayRef, data_type: &DataType, item_type: &DataType) -> Result<Column> {
        let array = match array.data_type() {
            ArrowDataType::LargeList(_) => array,
            ArrowDataType::List(item) | ArrowDataType::FixedSizeList(item, _) => {
                cast(array.as_ref(), &ArrowDataType::LargeList(item.clone()))?
            }
            other => return Err(arrow_type_mismatch(other, data_type)),
        };
        let array = downcast::<arrow_array::LargeListArray>(&array, "LargeListArray")?;
        let visible = self
            .reads_visible(item_type)
            .then(|| visible_items(self.visible, array.value_offsets(), array.values().len()))
            .flatten();
        let items = self
            .showing(visible.as_ref())
            .column(array.values().clone(), item_type)?;
        let offsets: Buffer<u64> = array.offsets().inner().inner().clone().into();
        Ok(Column::Array(Box::new(ArrayColumn::new(items, offsets))))
    }

    fn tuple(
        self,
        array: ArrayRef,
        data_type: &DataType,
        field_types: &[DataType],
    ) -> Result<Column> {
        let fields = match array.data_type() {
            ArrowDataType::Struct(fields) if fields.len() == field_types.len() => {
                downcast::<arrow_array::StructArray>(&array, "StructArray")?.columns()
            }
            other => return Err(arrow_type_mismatch(other, data_type)),
        };
        let fields = fields
            .iter()
            .zip(field_types)
            .map(|(field, field_type)| self.column(field.clone(), field_type))
            .collect::<Result<Vec<_>>>()?;
        Ok(Column::Tuple(fields))
    }

    fn map(self, array: ArrayRef, data_type: &DataType, entry_type: &DataType) -> Result<Column> {
        let ArrowDataType::Map(_, _) = array.data_type() else {
            return Err(arrow_type_mismatch(array.data_type(), data_type));
        };
        let array = downcast::<arrow_array::MapArray>(&array, "MapArray")?;
        let visible = self
            .reads_visible(entry_type)
            .then(|| visible_items(self.visible, array.value_offsets(), array.entries().len()))
            .flatten();
        let entries = self
            .showing(visible.as_ref())
            .column(Arc::new(array.entries().clone()), entry_type)?;
        let offsets: Buffer<i32> = array.offsets().inner().inner().clone().into();
        let offsets = offsets.into_iter().map(|x| x as u64).collect();
        Ok(Column::Map(Box::new(ArrayColumn::new(entries, offsets))))
    }

    /// Databend writes the items not nullable (#18044), databend-udf marks them nullable.
    /// Not reached: other lists; COPY casts an ARRAY column into a VECTOR one in SQL
    /// (`stage/src/read/cast.rs`).
    fn vector(
        self,
        array: ArrayRef,
        data_type: &DataType,
        vector_type: VectorDataType,
    ) -> Result<Column> {
        let (item_type, dimension) = match vector_type {
            VectorDataType::Int8(dimension) => (ArrowDataType::Int8, dimension as usize),
            VectorDataType::Float32(dimension) => (ArrowDataType::Float32, dimension as usize),
        };
        let items = self
            .fixed_size_list(&array, data_type, &item_type, dimension)?
            .values();
        Ok(Column::Vector(match vector_type {
            VectorDataType::Int8(_) => VectorColumn::Int8((values(items), dimension)),
            VectorDataType::Float32(_) => VectorColumn::Float32((values(items), dimension)),
        }))
    }

    /// Only Databend has OPAQUE, see `TableField::from_foreign_arrow`.
    fn opaque(self, array: ArrayRef, data_type: &DataType, size: usize) -> Result<Column> {
        expect(self.source == Source::Internal, &array, data_type)?;
        let items = self.fixed_size_list(&array, data_type, &ArrowDataType::UInt64, size)?;
        Ok(Column::Opaque(OpaqueColumn::try_from_arrow_data(
            items.values().to_data(),
            size,
        )?))
    }

    /// `array` as a fixed size list, with no NULL item in the rows shown.
    fn fixed_size_list<'a>(
        self,
        array: &'a ArrayRef,
        data_type: &DataType,
        item_type: &ArrowDataType,
        size: usize,
    ) -> Result<&'a arrow_array::FixedSizeListArray> {
        let array = match array.data_type() {
            ArrowDataType::FixedSizeList(item, length)
                if item.data_type() == item_type && *length as usize == size =>
            {
                downcast::<arrow_array::FixedSizeListArray>(array, "FixedSizeListArray")?
            }
            other => return Err(arrow_type_mismatch(other, data_type)),
        };
        if array.values().logical_null_count() == 0 {
            return Ok(array);
        }
        let visible = self.visible.map(|rows| {
            let mut items = BooleanBufferBuilder::new(rows.len() * size);
            for row in 0..rows.len() {
                items.append_n(size, rows.is_valid(row));
            }
            NullBuffer::new(items.finish())
        });
        if has_visible_null(visible.as_ref(), array.values().as_ref()) {
            return Err(unexpected_null(data_type));
        }
        Ok(array)
    }
}

fn read_string(array: ArrayRef, data_type: &DataType) -> Result<StringColumn> {
    let array = match array.data_type() {
        ArrowDataType::Utf8View => array,
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 => {
            cast(array.as_ref(), &ArrowDataType::Utf8View)?
        }
        other => return Err(arrow_type_mismatch(other, data_type)),
    };
    Ok(array.to_data().into())
}

fn read_binary(array: ArrayRef, data_type: &DataType) -> Result<BinaryColumn> {
    let array = match array.data_type() {
        ArrowDataType::LargeBinary => array,
        ArrowDataType::Binary | ArrowDataType::BinaryView | ArrowDataType::FixedSizeBinary(_) => {
            cast(array.as_ref(), &ArrowDataType::LargeBinary)?
        }
        other => return Err(arrow_type_mismatch(other, data_type)),
    };
    let data = array.to_data();
    Ok(BinaryColumn::new(
        data.buffers()[1].clone().into(),
        data.buffers()[0].clone().into(),
    ))
}

fn expect(accepted: bool, array: &ArrayRef, data_type: &DataType) -> Result<()> {
    if accepted {
        Ok(())
    } else {
        Err(arrow_type_mismatch(array.data_type(), data_type))
    }
}

/// Fails on a value `to` cannot hold rather than making it NULL, which would put the values
/// out of step with the NULLs read before the cast.
fn cast(array: &dyn Array, to: &ArrowDataType) -> Result<ArrayRef> {
    let options = arrow_cast::CastOptions {
        safe: false,
        ..Default::default()
    };
    arrow_cast::cast_with_options(array, to, &options).map_err(|err| {
        ErrorCode::BadDataValueType(format!(
            "cannot convert arrow array of type {:?} into {to:?}: {err}",
            array.data_type()
        ))
    })
}

fn has_visible_null(visible: Option<&NullBuffer>, array: &dyn Array) -> bool {
    let Some(nulls) = array.logical_nulls().filter(|nulls| nulls.null_count() > 0) else {
        return false;
    };
    visible.is_none_or(|visible| !visible.contains(&nulls))
}

/// The items of a list shown by its rows `visible`. The items outside `offsets`, as of a
/// slice, are not shown.
fn visible_items<O: OffsetSizeTrait>(
    visible: Option<&NullBuffer>,
    offsets: &[O],
    len: usize,
) -> Option<NullBuffer> {
    let first = offsets.first().map_or(0, |offset| offset.as_usize());
    let last = offsets.last().map_or(0, |offset| offset.as_usize());
    if visible.is_none() && first == 0 && last == len {
        return None;
    }
    let mut items = BooleanBufferBuilder::new(len);
    items.append_n(first, false);
    for (row, range) in offsets.windows(2).enumerate() {
        let shown = visible.is_none_or(|rows| rows.is_valid(row));
        items.append_n(range[1].as_usize() - range[0].as_usize(), shown);
    }
    items.append_n(len - last, false);
    Some(NullBuffer::new(items.finish())).filter(|items| items.null_count() > 0)
}

/// `array` with the rows not `visible` made NULL, so that a cast does not read them.
fn mask(array: ArrayRef, visible: Option<&NullBuffer>) -> Result<ArrayRef> {
    let Some(visible) = visible else {
        return Ok(array);
    };
    let nulls = NullBuffer::union(Some(visible), array.logical_nulls().as_ref());
    if nulls.as_ref().map_or(0, |nulls| nulls.null_count()) == array.logical_null_count() {
        return Ok(array);
    }
    let data = array.to_data().into_builder().nulls(nulls).build()?;
    Ok(arrow_array::make_array(data))
}

fn downcast<'a, T: Array + 'static>(array: &'a ArrayRef, name: &str) -> Result<&'a T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        ErrorCode::Internal(format!("Cannot downcast to {name} from array: {array:?}"))
    })
}

fn values<T: NativeType>(array: &ArrayRef) -> Buffer<T> {
    array.to_data().buffers()[0].clone().into()
}

fn unexpected_null(data_type: &DataType) -> ErrorCode {
    ErrorCode::BadDataValueType(format!(
        "cannot convert arrow array with NULL values into column of type {data_type}"
    ))
}

fn arrow_type_mismatch(arrow_type: &ArrowDataType, data_type: &DataType) -> ErrorCode {
    ErrorCode::BadDataValueType(format!(
        "cannot convert arrow array of type {arrow_type:?} into column of type {data_type}"
    ))
}
