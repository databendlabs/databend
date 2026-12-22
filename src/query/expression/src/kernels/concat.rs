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
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use itertools::Itertools;

use crate::BlockEntry;
use crate::Column;
use crate::ColumnBuilder;
use crate::DataBlock;
use crate::Value;
use crate::types::AccessType;
use crate::types::AnyType;
use crate::types::ArgType;
use crate::types::ArrayType;
use crate::types::DataType;
use crate::types::DateType;
use crate::types::DecimalType;
use crate::types::IntervalType;
use crate::types::MapType;
use crate::types::NumberType;
use crate::types::StringType;
use crate::types::TimestampNtzType;
use crate::types::TimestampType;
use crate::types::ValueType;
use crate::types::VectorColumn;
use crate::types::VectorDataType;
use crate::types::array::ArrayColumnBuilder;
use crate::types::decimal::Decimal;
use crate::types::decimal::DecimalColumn;
use crate::types::i256;
use crate::types::map::KvColumnBuilder;
use crate::types::number::NumberColumn;
use crate::types::opaque::OpaqueType;
use crate::types::string::StringColumn;
use crate::types::string::StringColumnBuilder;
use crate::types::timestamp_tz::TimestampTzType;
use crate::types::vector::VectorColumnBuilder;
use crate::with_decimal_mapped_type;
use crate::with_number_mapped_type;
use crate::with_opaque_size;
use crate::with_vector_number_type;

impl DataBlock {
    pub fn concat(blocks: &[DataBlock]) -> Result<DataBlock> {
        if blocks.is_empty() {
            return Err(ErrorCode::EmptyData("Can't concat empty blocks"));
        }

        if blocks.len() == 1 {
            return Ok(blocks[0].clone());
        }

        let num_rows = blocks.iter().map(|c| c.num_rows()).sum();
        let num_columns = blocks[0].num_columns();
        let mut concat_columns = Vec::with_capacity(num_columns);
        for i in 0..num_columns {
            let entries = blocks
                .iter()
                .map(|b| b.get_by_offset(i))
                .collect::<Vec<_>>();
            concat_columns.push(BlockEntry::new(Self::concat_entries(&entries)?, || {
                (blocks[0].data_type(i), num_rows)
            }))
        }

        Ok(DataBlock::new(concat_columns, num_rows))
    }

    fn concat_entries(entries: &[&BlockEntry]) -> Result<Value<AnyType>> {
        debug_assert!(entries.iter().map(|entry| entry.data_type()).all_equal());

        let entry0 = entries[0];
        if let Some(s0) = entry0.as_scalar()
            && entries[1..].iter().all(|entry| {
                entry
                    .as_scalar()
                    .is_some_and(|s| s0.as_ref().same_stored_value(&s.as_ref()))
            })
        {
            return Ok(entry0.value());
        }

        let columns = entries.iter().map(|entry| entry.to_column()).collect();
        Ok(Value::Column(Column::concat_columns(columns)?))
    }
}

impl Column {
    pub fn concat_columns(columns: Vec<Column>) -> Result<Column> {
        if columns.is_empty() {
            return Err(ErrorCode::EmptyData("Can't concat empty columns"));
        }
        Self::concat_columns_impl(columns)
    }

    /// Decodes the encoded columns and concatenates the result.
    fn concat_decoded(columns: Vec<Column>) -> Result<Column> {
        let decoded = columns
            .into_iter()
            .map(|column| match column {
                Column::Encoded(encoded) => encoded.decode(),
                column => column,
            })
            .collect();
        Self::concat_columns_impl(decoded)
    }

    /// `columns` is not empty.
    ///
    /// The branch is picked by the first column. When it is a regular column, the other columns
    /// may still be encoded (only `Number`, `Decimal`, `Date`, `Timestamp` and `String` columns
    /// can be); the typed downcasts of these branches decode them.
    fn concat_columns_impl(columns: Vec<Column>) -> Result<Column> {
        let capacity = columns.iter().map(Column::len).sum();
        let first_column = &columns[0];
        let data_type = first_column.data_type();
        let column = match first_column {
            Column::Encoded(_) => Self::concat_decoded(columns)?,
            Column::Null { .. } => Column::Null { len: capacity },
            Column::EmptyArray { .. } => Column::EmptyArray { len: capacity },
            Column::EmptyMap { .. } => Column::EmptyMap { len: capacity },
            Column::Number(col) => with_number_mapped_type!(|NUM_TYPE| match col {
                NumberColumn::NUM_TYPE(_) => {
                    type NType = NumberType<NUM_TYPE>;
                    let buffer = Self::concat_primitive_types(
                        columns
                            .into_iter()
                            .map(|col| NType::try_downcast_column(&col).unwrap()),
                        capacity,
                    );
                    NType::upcast_column(buffer)
                }
            }),
            Column::Decimal(col) => with_decimal_mapped_type!(|DECIMAL_TYPE| match col {
                DecimalColumn::DECIMAL_TYPE(_, size) => {
                    let size = *size;
                    type DType = DecimalType<DECIMAL_TYPE>;
                    let buffer = Self::concat_primitive_types(
                        columns
                            .into_iter()
                            .map(|col| DType::try_downcast_column(&col).unwrap()),
                        capacity,
                    );
                    DECIMAL_TYPE::upcast_column(buffer, size)
                }
            }),
            Column::Boolean(_) => Column::Boolean(Self::concat_boolean_types(
                columns.into_iter().map(|col| col.into_boolean().unwrap()),
                capacity,
            )?),
            Column::Timestamp(_) => {
                let buffer = Self::concat_primitive_types(
                    columns
                        .into_iter()
                        .map(|col| TimestampType::try_downcast_column(&col).unwrap()),
                    capacity,
                );
                Column::Timestamp(buffer)
            }
            Column::Date(_) => {
                let buffer = Self::concat_primitive_types(
                    columns
                        .into_iter()
                        .map(|col| DateType::try_downcast_column(&col).unwrap()),
                    capacity,
                );
                Column::Date(buffer)
            }
            Column::Interval(_) => {
                let buffer = Self::concat_primitive_types(
                    columns
                        .into_iter()
                        .map(|col| IntervalType::try_downcast_column(&col).unwrap()),
                    capacity,
                );
                Column::Interval(buffer)
            }
            Column::TimestampTz(_) => {
                let buffer = Self::concat_primitive_types(
                    columns
                        .into_iter()
                        .map(|col| TimestampTzType::try_downcast_column(&col).unwrap()),
                    capacity,
                );
                Column::TimestampTz(buffer)
            }
            Column::TimestampNtz(_) => {
                let buffer = Self::concat_primitive_types(
                    columns
                        .into_iter()
                        .map(|col| TimestampNtzType::try_downcast_column(&col).unwrap()),
                    capacity,
                );
                Column::TimestampNtz(buffer)
            }
            Column::Opaque(first) => {
                let size = first.size();
                with_opaque_size!(|N| match size {
                    N => Self::concat_opaque_column::<N>(columns, capacity),
                    _ => unreachable!("Unsupported Opaque size: {}", size),
                })
            }
            Column::Array(col) => {
                let mut offsets = Vec::with_capacity(capacity + 1);
                offsets.push(0);
                let builder = ColumnBuilder::with_capacity(&col.values().data_type(), capacity);
                let builder = ArrayColumnBuilder { builder, offsets };
                Self::concat_value_types::<ArrayType<AnyType>>(
                    builder,
                    columns.into_iter(),
                    &data_type,
                )
            }
            Column::Map(col) => {
                let mut offsets = Vec::with_capacity(capacity + 1);
                offsets.push(0);
                let builder = ColumnBuilder::from_column(
                    ColumnBuilder::with_capacity(&col.values().data_type(), capacity).build(),
                );
                let (key_builder, val_builder) = match builder {
                    ColumnBuilder::Tuple(fields) => (fields[0].clone(), fields[1].clone()),
                    ty => unreachable!("ty: {}", ty.data_type()),
                };
                let builder = KvColumnBuilder {
                    keys: key_builder,
                    values: val_builder,
                };
                let builder = ArrayColumnBuilder { builder, offsets };
                Self::concat_value_types::<MapType<AnyType, AnyType>>(
                    builder,
                    columns.into_iter(),
                    &data_type,
                )
            }
            Column::Nullable(_) => {
                let (inner, validity): (Vec<_>, Vec<_>) = columns
                    .into_iter()
                    .map(|col| col.into_nullable().unwrap().destructure())
                    .unzip();
                let column = Self::concat_columns_impl(inner)?;
                let validity = Self::concat_boolean_types(validity.into_iter(), capacity)?;
                column.wrap_nullable(Some(validity))
            }
            Column::Tuple(first_fields) => {
                // Transpose rows of fields into columns of fields, moving each field.
                let mut fields = vec![Vec::with_capacity(columns.len()); first_fields.len()];
                for column in columns {
                    for (field, column) in fields.iter_mut().zip(column.into_tuple().unwrap()) {
                        field.push(column);
                    }
                }
                let fields = fields
                    .into_iter()
                    .map(Self::concat_columns_impl)
                    .collect::<Result<_>>()?;
                Column::Tuple(fields)
            }
            Column::Vector(col) => with_vector_number_type!(|NUM_TYPE| match col {
                VectorColumn::NUM_TYPE((_, dimension)) => {
                    let dimension = *dimension;
                    let vector_ty = VectorDataType::NUM_TYPE(dimension as u64);
                    let mut builder = VectorColumnBuilder::with_capacity(&vector_ty, capacity);
                    for column in columns {
                        let vector_column = column.as_vector().unwrap();
                        if vector_column.dimension() as usize != dimension {
                            return Err(ErrorCode::Internal(format!(
                                "Can't concat vector columns with different dimensions, {} and {}",
                                dimension,
                                vector_column.dimension()
                            )));
                        }
                        builder.append_column(&vector_column);
                    }
                    Column::Vector(builder.build())
                }
            }),
            Column::String(_) => Column::String(Self::concat_string_types(
                columns
                    .into_iter()
                    .map(|col| StringType::try_downcast_column(&col).unwrap()),
                capacity,
            )),
            Column::Variant(_)
            | Column::Geometry(_)
            | Column::Geography(_)
            | Column::Binary(_)
            | Column::Bitmap(_) => {
                Self::concat_use_arrow(columns.into_iter(), data_type, capacity)?
            }
        };
        Ok(column)
    }

    pub fn concat_primitive_types<T>(
        cols: impl Iterator<Item = Buffer<T>>,
        num_rows: usize,
    ) -> Buffer<T>
    where
        T: Copy,
    {
        let mut builder: Vec<T> = Vec::with_capacity(num_rows);
        for col in cols {
            builder.extend(col.iter());
        }
        builder.into()
    }

    pub fn concat_string_types(
        cols: impl Iterator<Item = StringColumn>,
        num_rows: usize,
    ) -> StringColumn {
        let mut builder = StringColumnBuilder::with_capacity(num_rows);
        for col in cols {
            builder.append_column_for_concat(&col);
        }
        builder.build()
    }

    fn concat_opaque_column<const N: usize>(columns: Vec<Column>, capacity: usize) -> Column {
        let buffer = Self::concat_primitive_types(
            columns
                .into_iter()
                .map(|col| OpaqueType::<N>::try_downcast_column(&col).unwrap()),
            capacity,
        );
        OpaqueType::<N>::upcast_column_with_type(buffer, &DataType::Opaque(N))
    }

    pub fn concat_use_arrow(
        cols: impl Iterator<Item = Column>,
        data_type: DataType,
        _num_rows: usize,
    ) -> Result<Column> {
        let arrays: Vec<Arc<dyn Array>> = cols.map(|c| c.into_arrow_rs()).collect();
        let arrays = arrays.iter().map(|c| c.as_ref()).collect::<Vec<_>>();
        let result = arrow_select::concat::concat(&arrays)?;
        Column::from_arrow_rs(result, &data_type)
    }

    pub fn concat_boolean_types(
        bitmaps: impl Iterator<Item = Bitmap>,
        num_rows: usize,
    ) -> Result<Bitmap> {
        let cols = bitmaps.map(Column::Boolean);
        Self::concat_use_arrow(cols, DataType::Boolean, num_rows)?
            .into_boolean()
            .map_err(|col| {
                ErrorCode::Internal(format!(
                    "Arrow boolean concat returned {} column",
                    col.data_type()
                ))
            })
    }

    fn concat_value_types<T: ValueType>(
        mut builder: T::ColumnBuilder,
        columns: impl Iterator<Item = Column>,
        data_type: &DataType,
    ) -> Column {
        let columns = columns.map(|c| T::try_downcast_column(&c).unwrap());
        for col in columns {
            T::append_column(&mut builder, &col);
        }
        T::upcast_column_with_type(T::build_column(builder), data_type)
    }
}

#[cfg(test)]
mod tests {
    use crate::Column;
    use crate::FromData;
    use crate::types::BinaryType;
    use crate::types::string::StringColumn;

    #[test]
    fn test_concat_binary_columns_uses_arrow_path() {
        let left = BinaryType::from_data(vec![b"left".as_slice(), b"payload".as_slice()]);
        let right = BinaryType::from_data(vec![b"right".as_slice(), b"bytes".as_slice()]);

        let result = Column::concat_columns(vec![left, right]).unwrap();
        let result = result.into_binary().unwrap();
        let values = result.iter().collect::<Vec<_>>();

        assert_eq!(values, vec![
            b"left".as_slice(),
            b"payload".as_slice(),
            b"right".as_slice(),
            b"bytes".as_slice(),
        ]);
    }

    #[test]
    fn test_concat_string_columns_fast_path() {
        let left = Column::String(StringColumn::from_iter([
            "existing short",
            "existing long string that definitely exceeds inline storage!",
        ]));
        let right = Column::String(StringColumn::from_iter([
            "append short",
            "append another extremely long string to force buffer usage!!!",
        ]));

        let result = Column::concat_columns(vec![left, right]).unwrap();
        let result = result.into_string().unwrap();
        let values = result.iter().collect::<Vec<_>>();

        assert_eq!(values, vec![
            "existing short",
            "existing long string that definitely exceeds inline storage!",
            "append short",
            "append another extremely long string to force buffer usage!!!",
        ]);
    }

    #[test]
    fn test_concat_string_columns_compacts_sparse_buffers() {
        let long = "x".repeat(20_000);
        let source = StringColumn::from_iter((0..8).map(|idx| format!("{idx}-{long}")));
        let source_total_buffer_len = source.total_buffer_len();
        let sparse_left = Column::String(source.clone().sliced(0, 1));
        let sparse_right = Column::String(source.clone().sliced(7, 1));

        let result = Column::concat_columns(vec![sparse_left, sparse_right]).unwrap();
        let result = result.into_string().unwrap();

        assert_eq!(result.iter().collect::<Vec<_>>(), vec![
            format!("0-{long}"),
            format!("7-{long}"),
        ]);
        assert!(
            result.total_buffer_len() < source_total_buffer_len,
            "concat should compact sparse string buffers instead of retaining them"
        );
    }
}
