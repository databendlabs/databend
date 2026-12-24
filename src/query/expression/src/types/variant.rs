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

use core::cmp::Ordering;
use std::fmt::Write as _;
use std::ops::Range;

use chrono_tz::Tz;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_io::deserialize_bitmap;
use geozero::ToJson;
use geozero::wkb::Ewkb;
use jsonb::DuplicateKeyPolicy;
pub use jsonb::JSONB_NULL;
use jsonb::ObjectTemplate;
use jsonb::RawJsonb;
use jsonb::Value;
use jsonb::ValueWriter;
use jsonb::write_jsonb_to;
use smallvec::SmallVec;

use super::AccessType;
use super::AnyType;
use super::ArgType;
use super::BuilderMut;
use super::DataType;
use super::DecimalColumn;
use super::DecimalScalar;
use super::GenericMap;
use super::NumberColumn;
use super::ReturnType;
use super::ValueType;
use super::VectorScalarRef;
use super::binary::BinaryColumn;
use super::binary::BinaryColumnBuilder;
use super::binary::BinaryColumnIter;
use super::column_type_error;
use super::date::date_to_string;
use super::domain_type_error;
use super::number::NumberScalar;
use super::scalar_type_error;
use super::timestamp::timestamp_to_string;
use crate::ColumnBuilder;
use crate::TableDataType;
use crate::property::Domain;
use crate::values::Column;
use crate::values::Scalar;
use crate::values::ScalarRef;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariantType;

impl AccessType for VariantType {
    type Scalar = Vec<u8>;
    type ScalarRef<'a> = &'a [u8];
    type Column = BinaryColumn;
    type Domain = ();
    type ColumnIterator<'a> = BinaryColumnIter<'a>;

    fn to_owned_scalar(scalar: Self::ScalarRef<'_>) -> Self::Scalar {
        scalar.to_vec()
    }

    fn to_scalar_ref(scalar: &Self::Scalar) -> Self::ScalarRef<'_> {
        scalar
    }

    fn try_downcast_scalar<'a>(scalar: &ScalarRef<'a>) -> Result<Self::ScalarRef<'a>> {
        scalar
            .as_variant()
            .cloned()
            .ok_or_else(|| scalar_type_error::<Self>(scalar))
    }

    fn try_downcast_column(col: &Column) -> Result<Self::Column> {
        col.as_variant()
            .cloned()
            .ok_or_else(|| column_type_error::<Self>(col))
    }

    fn try_downcast_domain(domain: &Domain) -> Result<Self::Domain> {
        if domain.is_undefined() {
            Ok(())
        } else {
            Err(domain_type_error::<Self>(domain))
        }
    }

    fn column_len(col: &Self::Column) -> usize {
        col.len()
    }

    fn index_column(col: &Self::Column, index: usize) -> Option<Self::ScalarRef<'_>> {
        col.index(index)
    }

    #[inline(always)]
    unsafe fn index_column_unchecked(col: &Self::Column, index: usize) -> Self::ScalarRef<'_> {
        unsafe { col.index_unchecked(index) }
    }

    fn slice_column(col: &Self::Column, range: Range<usize>) -> Self::Column {
        col.slice(range)
    }

    fn iter_column(col: &Self::Column) -> Self::ColumnIterator<'_> {
        col.iter()
    }

    fn scalar_memory_size(scalar: &Self::ScalarRef<'_>) -> usize {
        scalar.len()
    }

    fn column_memory_size(col: &Self::Column, _gc: bool) -> usize {
        col.memory_size()
    }

    #[inline(always)]
    fn compare(lhs: Self::ScalarRef<'_>, rhs: Self::ScalarRef<'_>) -> Ordering {
        let left_jsonb = RawJsonb::new(lhs);
        let right_jsonb = RawJsonb::new(rhs);
        left_jsonb.cmp(&right_jsonb)
    }
}

impl ValueType for VariantType {
    type ColumnBuilder = BinaryColumnBuilder;
    type ColumnBuilderMut<'a> = BuilderMut<'a, Self>;

    fn upcast_scalar_with_type(scalar: Self::Scalar, data_type: &DataType) -> Scalar {
        debug_assert!(data_type.is_variant());
        Scalar::Variant(scalar)
    }

    fn upcast_domain_with_type(_domain: Self::Domain, data_type: &DataType) -> Domain {
        debug_assert!(data_type.is_variant());
        Domain::Undefined
    }

    fn upcast_column_with_type(col: Self::Column, data_type: &DataType) -> Column {
        debug_assert!(data_type.is_variant());
        Column::Variant(col)
    }

    fn downcast_builder(builder: &mut ColumnBuilder) -> Self::ColumnBuilderMut<'_> {
        builder.as_variant_mut().unwrap().into()
    }

    fn try_upcast_column_builder(
        builder: Self::ColumnBuilder,
        data_type: &DataType,
    ) -> Option<ColumnBuilder> {
        debug_assert!(data_type.is_variant());
        Some(ColumnBuilder::Variant(builder))
    }

    fn column_to_builder(col: Self::Column) -> Self::ColumnBuilder {
        BinaryColumnBuilder::from_column(col)
    }

    fn builder_len(builder: &Self::ColumnBuilder) -> usize {
        builder.len()
    }

    fn builder_len_mut(builder: &Self::ColumnBuilderMut<'_>) -> usize {
        builder.len()
    }

    fn push_item_mut(builder: &mut Self::ColumnBuilderMut<'_>, item: Self::ScalarRef<'_>) {
        builder.put_slice(item);
        builder.commit_row();
    }

    fn push_item_repeat_mut(
        builder: &mut Self::ColumnBuilderMut<'_>,
        item: Self::ScalarRef<'_>,
        n: usize,
    ) {
        builder.push_repeat(item, n);
    }

    fn push_default_mut(builder: &mut Self::ColumnBuilderMut<'_>) {
        builder.commit_row();
    }

    fn append_column_mut(builder: &mut Self::ColumnBuilderMut<'_>, other: &Self::Column) {
        builder.append_column(other);
    }

    fn build_column(builder: Self::ColumnBuilder) -> Self::Column {
        builder.build()
    }

    fn build_scalar(builder: Self::ColumnBuilder) -> Self::Scalar {
        builder.build_scalar()
    }
}

impl ArgType for VariantType {
    fn data_type() -> DataType {
        DataType::Variant
    }

    fn full_domain() -> Self::Domain {}
}

impl ReturnType for VariantType {
    fn create_builder(capacity: usize, _: &GenericMap) -> Self::ColumnBuilder {
        BinaryColumnBuilder::with_capacity(capacity, 0)
    }
}

impl VariantType {
    pub fn create_column_from_variants(variants: &[Value]) -> BinaryColumn {
        let mut builder = BinaryColumnBuilder::with_capacity(variants.len(), 0);
        for v in variants {
            v.write_to_vec(&mut builder.data)
                .expect("failed to encode jsonb value");
            builder.commit_row();
        }
        builder.build()
    }
}

/// Appends the JSONB encoding of `scalar` to `buf`, for values that are known
/// to fit the JSONB limits, such as values read back from storage. Use
/// [`try_cast_scalar_to_variant`] for user input.
pub fn cast_scalar_to_variant(
    scalar: ScalarRef,
    tz: &Tz,
    buf: &mut Vec<u8>,
    table_data_type: Option<&TableDataType>,
) {
    NestedVariantWriter::new(tz)
        .write_scalar_row(buf, scalar, table_data_type)
        .expect("failed to encode scalar as jsonb");
}

/// Appends the JSONB encoding of `scalar` to `buf`.
///
/// Fails when the value exceeds the JSONB limits: a string, binary value or
/// nested array/object of 256 MiB or more, an array/object of 2^29 or more
/// elements, or nesting over 512 levels. `buf` is then left unchanged.
pub fn try_cast_scalar_to_variant(
    scalar: ScalarRef,
    tz: &Tz,
    buf: &mut Vec<u8>,
    table_data_type: Option<&TableDataType>,
) -> Result<()> {
    NestedVariantWriter::new(tz)
        .write_scalar_row(buf, scalar, table_data_type)
        .map_err(jsonb_encode_error)
}

/// Encodes each scalar as JSONB, failing as [`try_cast_scalar_to_variant`] does.
pub fn try_cast_scalars_to_variants(
    scalars: impl IntoIterator<Item = ScalarRef>,
    tz: &Tz,
    table_data_type: Option<&TableDataType>,
) -> Result<BinaryColumn> {
    write_variants(scalars, tz, table_data_type).map_err(jsonb_encode_error)
}

fn write_variants(
    scalars: impl IntoIterator<Item = ScalarRef>,
    tz: &Tz,
    table_data_type: Option<&TableDataType>,
) -> std::result::Result<BinaryColumn, jsonb::Error> {
    let iter = scalars.into_iter();
    let mut builder = BinaryColumnBuilder::with_capacity(iter.size_hint().0, 0);
    let mut writer = NestedVariantWriter::new(tz);
    for scalar in iter {
        writer.write_scalar_row(&mut builder.data, scalar, table_data_type)?;
        builder.commit_row();
    }
    Ok(builder.build())
}

/// Converts a JSONB encoding error, naming the JSONB limit it exceeds.
fn jsonb_encode_error(err: jsonb::Error) -> ErrorCode {
    let reason = match err {
        jsonb::Error::ValueTooLarge => "a string, binary value, array or object reaches the \
            256 MiB limit, or an array or object has 2^29 or more elements"
            .to_string(),
        jsonb::Error::RecursionLimitExceeded => "nesting exceeds 512 levels".to_string(),
        err => err.to_string(),
    };
    ErrorCode::BadArguments(format!("failed to convert value to variant: {reason}"))
}

/// Encodes each scalar as JSONB, for values that are known to fit the JSONB
/// limits. Use [`try_cast_scalars_to_variants`] for user input.
pub fn cast_scalars_to_variants(
    scalars: impl IntoIterator<Item = ScalarRef>,
    tz: &Tz,
    table_data_type: Option<&TableDataType>,
) -> BinaryColumn {
    write_variants(scalars, tz, table_data_type).expect("failed to encode scalars as jsonb")
}

/// How each level of a nested type is encoded, resolved once per column.
struct NestedVariantLayout<'a> {
    table_data_type: Option<&'a TableDataType>,
    kind: LayoutKind<'a>,
}

enum LayoutKind<'a> {
    /// A STRUCT as a JSONB object: `fields[i]` named `names[i]`, written in `order`, which
    /// sorts the members by name as JSONB requires. The object header, key `JEntry`s, zeroed
    /// value `JEntry` slots, and key bytes are precomputed once in `template`.
    Object {
        template: ObjectTemplate,
        order: Vec<usize>,
        fields: Vec<NestedVariantLayout<'a>>,
    },
    Array(Box<NestedVariantLayout<'a>>),
    Map(Box<NestedVariantLayout<'a>>),
    /// Encodes `Array`, `Map`, anonymous `Tuple`, and all scalar columns directly from `Column`
    /// without needing `TableDataType` metadata.
    Dynamic,
    /// Encode through the scalar path, e.g. to report duplicate STRUCT field names.
    Fallback,
}

impl<'a> NestedVariantLayout<'a> {
    const DYNAMIC: Self = Self {
        table_data_type: None,
        kind: LayoutKind::Dynamic,
    };

    fn new(mut table_data_type: &'a TableDataType) -> Self {
        while let TableDataType::Nullable(inner) = table_data_type {
            table_data_type = inner;
        }
        Self {
            table_data_type: Some(table_data_type),
            kind: Self::kind(table_data_type),
        }
    }

    fn kind(table_data_type: &'a TableDataType) -> LayoutKind<'a> {
        match table_data_type {
            TableDataType::Tuple {
                fields_name,
                fields_type,
            } => {
                let mut order = (0..fields_name.len()).collect::<Vec<_>>();
                order.sort_by(|a, b| fields_name[*a].cmp(&fields_name[*b]));
                // Duplicate or oversized names fall back so the scalar writer reports the error.
                let Ok(template) = ObjectTemplate::try_new(
                    order.iter().map(|&i| fields_name[i].as_str()),
                    DuplicateKeyPolicy::Reject,
                ) else {
                    return LayoutKind::Fallback;
                };
                let fields = fields_type.iter().map(Self::new).collect();
                LayoutKind::Object {
                    template,
                    order,
                    fields,
                }
            }
            TableDataType::Array(item) => LayoutKind::Array(Box::new(Self::new(item))),
            TableDataType::Map(entry) => {
                let mut entry = entry.as_ref();
                while let TableDataType::Nullable(inner) = entry {
                    entry = inner;
                }
                match entry {
                    TableDataType::Tuple { fields_type, .. } if fields_type.len() == 2 => {
                        LayoutKind::Map(Box::new(Self::new(&fields_type[1])))
                    }
                    _ => LayoutKind::Dynamic,
                }
            }
            _ => LayoutKind::Dynamic,
        }
    }
}

#[derive(Default)]
struct MapKeyScratch {
    rows: Vec<usize>,
    formatted: String,
    spans: Vec<Range<usize>>,
}

/// Feeds SQL values directly to jsonb's single-buffer writer.
struct NestedVariantWriter<'a> {
    tz: &'a Tz,
    geojson: Vec<u8>,
    // Nested MAPs borrow distinct buffers from the pool until their values are written.
    map_keys: Vec<MapKeyScratch>,
}

impl<'a> NestedVariantWriter<'a> {
    fn new(tz: &'a Tz) -> Self {
        Self {
            tz,
            geojson: Vec::new(),
            map_keys: Vec::new(),
        }
    }

    fn write_scalar_row(
        &mut self,
        out: &mut Vec<u8>,
        scalar: ScalarRef<'_>,
        table_data_type: Option<&TableDataType>,
    ) -> std::result::Result<(), jsonb::Error> {
        if let ScalarRef::Variant(bytes) = scalar {
            out.extend_from_slice(bytes);
            return Ok(());
        }
        write_jsonb_to(out, |writer| {
            self.write_scalar(writer, scalar, table_data_type)
        })
    }

    fn write_scalar(
        &mut self,
        writer: &mut ValueWriter<'_>,
        scalar: ScalarRef<'_>,
        mut table_data_type: Option<&TableDataType>,
    ) -> std::result::Result<(), jsonb::Error> {
        while let Some(TableDataType::Nullable(inner)) = table_data_type {
            table_data_type = Some(inner.as_ref());
        }
        match scalar {
            ScalarRef::Null => writer.null(),
            ScalarRef::EmptyArray => writer.array(0, |_, _| Ok(())),
            ScalarRef::EmptyMap => writer.object(0, |_| Ok(())),
            ScalarRef::Number(n) => match n {
                NumberScalar::Int8(n) => writer.int64(i64::from(n)),
                NumberScalar::Int16(n) => writer.int64(i64::from(n)),
                NumberScalar::Int32(n) => writer.int64(i64::from(n)),
                NumberScalar::Int64(n) => writer.int64(n),
                NumberScalar::UInt8(n) => writer.uint64(u64::from(n)),
                NumberScalar::UInt16(n) => writer.uint64(u64::from(n)),
                NumberScalar::UInt32(n) => writer.uint64(u64::from(n)),
                NumberScalar::UInt64(n) => writer.uint64(n),
                NumberScalar::Float32(n) => writer.float64(f64::from(n.0)),
                NumberScalar::Float64(n) => writer.float64(n.0),
            },
            ScalarRef::Decimal(d) => match d {
                DecimalScalar::Decimal64(n, size) => writer.decimal64(size.scale(), n),
                DecimalScalar::Decimal128(n, size) => writer.decimal128(size.scale(), n),
                DecimalScalar::Decimal256(n, size) => writer.decimal256(size.scale(), n.0),
            },
            ScalarRef::Boolean(b) => writer.boolean(b),
            ScalarRef::Binary(b) => writer.binary(b),
            ScalarRef::Opaque(o) => writer.binary(&o.to_le_bytes()),
            ScalarRef::String(s) => writer.string(s),
            ScalarRef::Timestamp(ts) => writer.timestamp(ts),
            ScalarRef::TimestampTz(ts) => writer.timestamp_tz(ts.timestamp(), ts.seconds_offset()),
            ScalarRef::TimestampNtz(ts) => writer.timestamp_ntz(ts),
            ScalarRef::Date(d) => writer.date(d),
            ScalarRef::Interval(i) => writer.interval(i.months(), i.days(), i.microseconds()),
            ScalarRef::Array(col) => {
                let item_type = match table_data_type {
                    Some(TableDataType::Array(item)) => Some(item.as_ref()),
                    _ => None,
                };
                let mut iter = col.iter();
                writer.array(col.len(), |_, child| {
                    self.write_scalar(
                        child,
                        iter.next().ok_or(jsonb::Error::InvalidJsonb)?,
                        item_type,
                    )
                })
            }
            ScalarRef::Map(col) => {
                let value_type = match table_data_type {
                    Some(TableDataType::Map(entry)) => {
                        let mut entry = entry.as_ref();
                        while let TableDataType::Nullable(inner) = entry {
                            entry = inner;
                        }
                        match entry {
                            TableDataType::Tuple { fields_type, .. } if fields_type.len() == 2 => {
                                Some(&fields_type[1])
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                };
                self.write_map_entries(writer, &col, 0..col.len(), |this, child, values, i| {
                    let scalar = values.index(i).ok_or(jsonb::Error::InvalidJsonb)?;
                    this.write_scalar(child, scalar, value_type)
                })
            }
            ScalarRef::Tuple(mut fields) => match table_data_type {
                Some(TableDataType::Tuple {
                    fields_name,
                    fields_type,
                }) => {
                    if fields.len() != fields_name.len() || fields.len() != fields_type.len() {
                        return Err(jsonb::Error::InvalidObject);
                    }
                    let mut order: SmallVec<[usize; 16]> = (0..fields.len()).collect();
                    order.sort_unstable_by(|&a, &b| fields_name[a].cmp(&fields_name[b]));
                    writer.object_from_sorted_keys(
                        order.iter().map(|&i| fields_name[i].as_str()),
                        DuplicateKeyPolicy::Reject,
                        |i, child| {
                            let i = order[i];
                            self.write_scalar(
                                child,
                                std::mem::take(&mut fields[i]),
                                Some(&fields_type[i]),
                            )
                        },
                    )
                }
                _ => write_positional_tuple(writer, fields.len(), |i, child| {
                    self.write_scalar(child, std::mem::take(&mut fields[i]), None)
                }),
            },
            ScalarRef::Bitmap(b) => {
                let bitmap = deserialize_bitmap(b).unwrap();
                let len = usize::try_from(bitmap.len()).map_err(|_| jsonb::Error::ValueTooLarge)?;
                let mut values = bitmap.iter();
                writer.array(len, |_, child| {
                    child.uint64(values.next().ok_or(jsonb::Error::InvalidJsonb)?)
                })
            }
            ScalarRef::Variant(bytes) => writer.raw(RawJsonb::new(bytes)),
            ScalarRef::Geometry(bytes) => self.write_geometry(writer, bytes),
            ScalarRef::Geography(bytes) => self.write_geometry(writer, bytes.0),
            ScalarRef::Vector(VectorScalarRef::Int8(values)) => {
                writer.array(values.len(), |i, child| child.int64(i64::from(values[i])))
            }
            ScalarRef::Vector(VectorScalarRef::Float32(values)) => writer
                .array(values.len(), |i, child| {
                    child.float64(f64::from(values[i].0))
                }),
        }
    }

    fn write_geometry(
        &mut self,
        writer: &mut ValueWriter<'_>,
        bytes: &[u8],
    ) -> std::result::Result<(), jsonb::Error> {
        let geom = Ewkb(bytes).to_json().expect("failed to decode wkb data");
        self.geojson.clear();
        jsonb::parse_owned_jsonb_with_buf(geom.as_bytes(), &mut self.geojson)?;
        writer.raw(RawJsonb::new(&self.geojson))
    }

    /// Writes one row. Existing top-level VARIANT values pass through unchanged.
    fn write_row(
        &mut self,
        out: &mut Vec<u8>,
        layout: &NestedVariantLayout<'_>,
        mut column: &Column,
        row: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        while let Column::Nullable(nullable) = column {
            if !nullable.validity().get_bit(row) {
                return write_jsonb_to(out, |writer| writer.null());
            }
            column = nullable.column();
        }
        match (&layout.kind, column) {
            (_, Column::Variant(col)) => {
                out.extend_from_slice(col.index(row).ok_or(jsonb::Error::InvalidJsonb)?);
                Ok(())
            }
            (_, Column::Encoded(_)) => {
                let scalar = column.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
                self.write_scalar_row(out, scalar, layout.table_data_type)
            }
            _ => write_jsonb_to(out, |writer| self.write_value(writer, layout, column, row)),
        }
    }

    fn write_value(
        &mut self,
        writer: &mut ValueWriter<'_>,
        layout: &NestedVariantLayout<'_>,
        mut column: &Column,
        row: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        while let Column::Nullable(nullable) = column {
            if !nullable.validity().get_bit(row) {
                return writer.null();
            }
            column = nullable.column();
        }
        match (&layout.kind, column) {
            (_, Column::Null { .. }) => writer.null(),
            (_, Column::Boolean(col)) => writer.boolean(col.get_bit(row)),
            (_, Column::EmptyArray { .. }) => writer.array(0, |_, _| Ok(())),
            (_, Column::EmptyMap { .. }) => writer.object(0, |_| Ok(())),
            (_, Column::Variant(col)) => {
                let bytes = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
                writer.raw(RawJsonb::new(bytes))
            }
            (
                LayoutKind::Object {
                    template,
                    order,
                    fields,
                },
                Column::Tuple(columns),
            ) => writer.object_with_template(template, |i, child| {
                let field = order[i];
                self.write_value(child, &fields[field], &columns[field], row)
            }),
            (LayoutKind::Dynamic, Column::Tuple(columns)) => {
                write_positional_tuple(writer, columns.len(), |i, child| {
                    self.write_value(child, &NestedVariantLayout::DYNAMIC, &columns[i], row)
                })
            }
            (LayoutKind::Array(item), Column::Array(array)) => {
                self.write_array_container(writer, item, array, row)
            }
            (LayoutKind::Dynamic, Column::Array(array)) => {
                self.write_array_container(writer, &NestedVariantLayout::DYNAMIC, array, row)
            }
            (LayoutKind::Map(val_layout), Column::Map(map)) => {
                self.write_map_container(writer, val_layout, map, row)
            }
            (LayoutKind::Dynamic, Column::Map(map)) => {
                self.write_map_container(writer, &NestedVariantLayout::DYNAMIC, map, row)
            }
            (
                _,
                Column::String(_)
                | Column::Number(_)
                | Column::Decimal(_)
                | Column::Binary(_)
                | Column::Date(_)
                | Column::Timestamp(_)
                | Column::TimestampTz(_)
                | Column::TimestampNtz(_)
                | Column::Interval(_)
                | Column::Opaque(_),
            ) => write_leaf_scalar(writer, column, row),
            _ => {
                let scalar = column.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
                self.write_scalar(writer, scalar, layout.table_data_type)
            }
        }
    }

    fn write_array_container(
        &mut self,
        writer: &mut ValueWriter<'_>,
        item_layout: &NestedVariantLayout<'_>,
        array: &super::array::ArrayColumn<AnyType>,
        row: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let offsets = array.offsets();
        let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
        writer.array(end - start, |i, child| {
            self.write_value(child, item_layout, array.values(), start + i)
        })
    }

    fn write_map_container(
        &mut self,
        writer: &mut ValueWriter<'_>,
        val_layout: &NestedVariantLayout<'_>,
        map: &super::array::ArrayColumn<AnyType>,
        row: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let offsets = map.offsets();
        let rows = offsets[row] as usize..offsets[row + 1] as usize;
        self.write_map_entries(writer, map.values(), rows, |this, child, values, i| {
            this.write_value(child, val_layout, values, i)
        })
    }

    fn write_map_entries(
        &mut self,
        writer: &mut ValueWriter<'_>,
        entries: &Column,
        rows: Range<usize>,
        mut write: impl FnMut(
            &mut Self,
            &mut ValueWriter<'_>,
            &Column,
            usize,
        ) -> std::result::Result<(), jsonb::Error>,
    ) -> std::result::Result<(), jsonb::Error> {
        if rows.is_empty() {
            return writer.object(0, |_| Ok(()));
        }
        let Column::Tuple(fields) = entries else {
            return Err(jsonb::Error::InvalidJsonb);
        };
        let [keys_col, values] = fields.as_slice() else {
            return Err(jsonb::Error::InvalidJsonb);
        };

        let mut scratch = self.map_keys.pop().unwrap_or_default();
        let result = (|| {
            let start = rows.start;
            scratch.rows.extend(rows.clone());
            let string_keys = match keys_col {
                Column::String(col) => Some((col, None)),
                Column::Nullable(nullable) => match nullable.column() {
                    Column::String(col) => Some((col, Some(nullable.validity()))),
                    _ => None,
                },
                _ => None,
            };
            // Break ties by input row so KeepLast follows the original MAP order.
            // The writer reads keys through the sorted rows, without collecting them.
            if let Some((col, validity)) = string_keys {
                if let Some(validity) = validity {
                    for i in rows {
                        if !validity.get_bit(i) {
                            return Err(jsonb::Error::InvalidCast);
                        }
                    }
                }
                scratch.rows.sort_unstable_by(|&a, &b| {
                    col.value(a).cmp(col.value(b)).then_with(|| a.cmp(&b))
                });
                writer.object_from_sorted_keys(
                    scratch.rows.iter().map(|&i| col.value(i)),
                    DuplicateKeyPolicy::KeepLast,
                    |i, child| write(self, child, values, scratch.rows[i]),
                )
            } else {
                scratch.formatted.clear();
                scratch.spans.clear();
                for i in rows {
                    let key_start = scratch.formatted.len();
                    let key = keys_col.index(i).ok_or(jsonb::Error::InvalidJsonb)?;
                    format_map_key(&mut scratch.formatted, key, self.tz)?;
                    scratch.spans.push(key_start..scratch.formatted.len());
                }
                let formatted = &scratch.formatted;
                let spans = &scratch.spans;
                let key_at = |i: usize| &formatted[spans[i - start].clone()];
                scratch
                    .rows
                    .sort_unstable_by(|&a, &b| key_at(a).cmp(key_at(b)).then_with(|| a.cmp(&b)));
                writer.object_from_sorted_keys(
                    scratch.rows.iter().map(|&i| key_at(i)),
                    DuplicateKeyPolicy::KeepLast,
                    |i, child| write(self, child, values, scratch.rows[i]),
                )
            }
        })();
        scratch.rows.clear();
        self.map_keys.push(scratch);
        result
    }
}

fn format_map_key(
    buf: &mut String,
    key: ScalarRef<'_>,
    tz: &Tz,
) -> std::result::Result<(), jsonb::Error> {
    let result = match key {
        ScalarRef::String(v) => {
            buf.push_str(v);
            Ok(())
        }
        ScalarRef::Number(v) => write!(buf, "{v}"),
        ScalarRef::Decimal(v) => write!(buf, "{v}"),
        ScalarRef::Boolean(v) => write!(buf, "{v}"),
        ScalarRef::Timestamp(v) => write!(buf, "{}", timestamp_to_string(v, tz)),
        ScalarRef::Date(v) => {
            buf.push_str(&date_to_string(v));
            Ok(())
        }
        _ => return Err(jsonb::Error::InvalidCast),
    };
    result.map_err(|_| jsonb::Error::InvalidCast)
}

fn write_positional_tuple(
    writer: &mut ValueWriter<'_>,
    len: usize,
    mut write: impl FnMut(usize, &mut ValueWriter<'_>) -> std::result::Result<(), jsonb::Error>,
) -> std::result::Result<(), jsonb::Error> {
    const DIGITS: [&str; 9] = ["1", "2", "3", "4", "5", "6", "7", "8", "9"];
    if len <= DIGITS.len() {
        return writer.object_from_sorted_keys(
            DIGITS[..len].iter().copied(),
            DuplicateKeyPolicy::Reject,
            write,
        );
    }
    let mut keys: Vec<_> = (0..len).map(|i| ((i + 1).to_string(), i)).collect();
    keys.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    writer.object(len, |object| {
        for (key, _) in &keys {
            object.key(key)?;
        }
        for (_, i) in keys {
            object.value(|child| write(i, child))?;
        }
        Ok(())
    })
}

/// Encodes a leaf directly from its typed column, without a `ScalarRef` or scratch copy.
#[inline]
fn write_leaf_scalar(
    writer: &mut ValueWriter<'_>,
    column: &Column,
    row: usize,
) -> std::result::Result<(), jsonb::Error> {
    match column {
        Column::String(col) => writer.string(col.value(row)),
        Column::Number(col) => match col {
            NumberColumn::Int8(b) => writer.int64(i64::from(b[row])),
            NumberColumn::Int16(b) => writer.int64(i64::from(b[row])),
            NumberColumn::Int32(b) => writer.int64(i64::from(b[row])),
            NumberColumn::Int64(b) => writer.int64(b[row]),
            NumberColumn::UInt8(b) => writer.uint64(u64::from(b[row])),
            NumberColumn::UInt16(b) => writer.uint64(u64::from(b[row])),
            NumberColumn::UInt32(b) => writer.uint64(u64::from(b[row])),
            NumberColumn::UInt64(b) => writer.uint64(b[row]),
            NumberColumn::Float32(b) => writer.float64(f64::from(b[row].0)),
            NumberColumn::Float64(b) => writer.float64(b[row].0),
        },
        Column::Decimal(col) => match col {
            DecimalColumn::Decimal64(b, size) => writer.decimal64(size.scale(), b[row]),
            DecimalColumn::Decimal128(b, size) => writer.decimal128(size.scale(), b[row]),
            DecimalColumn::Decimal256(b, size) => writer.decimal256(size.scale(), b[row].0),
        },
        Column::Binary(col) => {
            let bytes = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
            writer.binary(bytes)
        }
        Column::Date(col) => writer.date(col[row]),
        Column::Timestamp(col) => writer.timestamp(col[row]),
        Column::TimestampTz(col) => {
            let ts = col[row];
            writer.timestamp_tz(ts.timestamp(), ts.seconds_offset())
        }
        Column::TimestampNtz(col) => writer.timestamp_ntz(col[row]),
        Column::Interval(col) => {
            let iv = col[row];
            writer.interval(iv.months(), iv.days(), iv.microseconds())
        }
        Column::Opaque(col) => {
            let o = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
            writer.binary(&o.to_le_bytes())
        }
        _ => unreachable!("write_leaf_scalar called on non-leaf column"),
    }
}

fn encode_column_with_layout(
    column: &Column,
    layout: &NestedVariantLayout<'_>,
    tz: &Tz,
    mut on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    let mut writer = NestedVariantWriter::new(tz);
    let mut data = Vec::new();
    let mut offsets = Vec::with_capacity(column.len() + 1);
    offsets.push(0u64);
    for row in 0..column.len() {
        // A failed row leaves `data` unchanged.
        if let Err(err) = writer.write_row(&mut data, layout, column, row) {
            data.extend_from_slice(JSONB_NULL);
            on_error(row, jsonb_encode_error(err));
        }
        offsets.push(data.len() as u64);
    }
    if data.capacity().saturating_sub(data.len()) >= 64 * 1024
        && data.capacity() > data.len() + data.len() / 8
    {
        data.shrink_to_fit();
    }
    BinaryColumn::new(data.into(), offsets.into())
}

/// Encodes each row of a nested column (STRUCT, ARRAY, MAP, their nullable forms and anything they
/// contain) as JSONB, naming STRUCT members after `table_data_type`.
///
/// For valid values, the bytes equal [`try_cast_scalar_to_variant`] with
/// `Some(table_data_type)` row by row. A NULL row is the JSONB `null`. Embedded
/// VARIANT values are checked by the streaming writer before they are copied.
pub fn try_cast_nested_column_to_variants(
    column: &Column,
    table_data_type: &TableDataType,
    tz: &Tz,
    on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    let layout = NestedVariantLayout::new(table_data_type);
    encode_column_with_layout(column, &layout, tz, on_error)
}

/// Writes values of any column as JSONB values through a [`ValueWriter`], the
/// way [`try_cast_column_to_variants`] encodes its rows, so callers can place
/// them as members of a container they write. A NULL value is the JSON
/// `null`, and an embedded VARIANT is checked as [`ValueWriter::raw`] does.
pub struct ColumnValueWriter<'a> {
    inner: NestedVariantWriter<'a>,
}

impl<'a> ColumnValueWriter<'a> {
    pub fn new(tz: &'a Tz) -> Self {
        Self {
            inner: NestedVariantWriter::new(tz),
        }
    }

    /// Writes the value of `column` at `row`. An error fails the enclosing
    /// `jsonb::write_jsonb_to`, which then leaves its output unchanged.
    pub fn write(
        &mut self,
        writer: &mut ValueWriter<'_>,
        column: &Column,
        row: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        if row >= column.len() {
            return Err(jsonb::Error::InvalidJsonb);
        }
        self.inner
            .write_value(writer, &NestedVariantLayout::DYNAMIC, column, row)
    }
}

/// Encodes each row of any column (ARRAY, MAP, anonymous Tuple, or scalar) directly as JSONB
/// into a single buffer, matching [`try_cast_scalar_to_variant`] with `None`
/// row by row for valid values. Embedded VARIANT values are checked by the
/// streaming writer; a top-level VARIANT column is reused unchanged.
pub fn try_cast_column_to_variants(
    column: &Column,
    tz: &Tz,
    on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    if let Column::Variant(col) = column {
        return col.clone();
    }
    encode_column_with_layout(column, &NestedVariantLayout::DYNAMIC, tz, on_error)
}

#[cfg(test)]
mod tests {
    use chrono_tz::UTC;
    use databend_common_column::bitmap::Bitmap;
    use databend_common_column::buffer::Buffer;
    use databend_common_column::types::months_days_micros;
    use databend_common_column::types::timestamp_tz;

    use super::*;
    use crate::types::array::ArrayColumn;
    use crate::types::decimal::DecimalSize;
    use crate::types::decimal::i256 as ExprI256;
    use crate::types::nullable::NullableColumn;
    use crate::types::number::F32;
    use crate::types::number::F64;
    use crate::types::string::StringColumn;

    fn assert_matches_scalar_path_with_tz(
        col: &Column,
        table_data_type: Option<&TableDataType>,
        tz: &Tz,
    ) {
        let mut fast_errs = Vec::new();
        let fast = match table_data_type {
            Some(ty) => try_cast_nested_column_to_variants(col, ty, tz, |r, e| {
                fast_errs.push((r, e.code()))
            }),
            None => try_cast_column_to_variants(col, tz, |r, e| fast_errs.push((r, e.code()))),
        };

        let mut slow_errs = Vec::new();
        let mut slow_builder = BinaryColumnBuilder::with_capacity(col.len(), 0);
        for (row, scalar) in col.iter().enumerate() {
            if let Err(err) =
                try_cast_scalar_to_variant(scalar, tz, &mut slow_builder.data, table_data_type)
            {
                slow_builder.put_slice(JSONB_NULL);
                slow_errs.push((row, err.code()));
            }
            slow_builder.commit_row();
        }
        let slow = slow_builder.build();

        assert_eq!(fast_errs, slow_errs, "error mismatch");
        assert_eq!(fast.len(), slow.len());
        for row in 0..fast.len() {
            assert_eq!(
                fast.index(row),
                slow.index(row),
                "byte mismatch at row {row}"
            );
        }
    }

    fn assert_matches_scalar_path(col: &Column, table_data_type: Option<&TableDataType>) {
        assert_matches_scalar_path_with_tz(col, table_data_type, &UTC);
    }

    #[test]
    fn test_direct_scalar_columns_match_scalar_path() {
        assert_matches_scalar_path(&Column::Null { len: 3 }, None);
        assert_matches_scalar_path(&Column::EmptyArray { len: 2 }, None);
        assert_matches_scalar_path(&Column::EmptyMap { len: 2 }, None);
        assert_matches_scalar_path(
            &Column::Boolean(Bitmap::from([true, false, true, false])),
            None,
        );
        assert_matches_scalar_path(
            &Column::String(StringColumn::from_slice(["", "hello", "世界", "a\0b"])),
            None,
        );
        assert_matches_scalar_path(
            &Column::Binary(BinaryColumn::new(
                Buffer::from(vec![0x00u8, 0xff]),
                Buffer::from(vec![0u64, 0, 2]),
            )),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::Int64(Buffer::from(vec![
                0,
                1,
                -1,
                i8::MIN as i64,
                i8::MAX as i64,
                i16::MIN as i64,
                i16::MAX as i64,
                i32::MIN as i64,
                i32::MAX as i64,
                i64::MIN,
                i64::MAX,
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::UInt64(Buffer::from(vec![
                0,
                1,
                u8::MAX as u64,
                u8::MAX as u64 + 1,
                u16::MAX as u64,
                u32::MAX as u64,
                u64::MAX,
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::Float32(Buffer::from(vec![
                F32::from(0.0f32),
                F32::from(-0.0f32),
                F32::from(1.5f32),
                F32::from(f32::NAN),
                F32::from(f32::INFINITY),
                F32::from(f32::NEG_INFINITY),
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::Float64(Buffer::from(vec![
                F64::from(0.0f64),
                F64::from(-0.0f64),
                F64::from(-42.125f64),
                F64::from(f64::NAN),
                F64::from(f64::INFINITY),
                F64::from(f64::NEG_INFINITY),
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Decimal(DecimalColumn::Decimal64(
                Buffer::from(vec![0, 12345, -99999]),
                DecimalSize::new(10, 2).unwrap(),
            )),
            None,
        );
        assert_matches_scalar_path(
            &Column::Decimal(DecimalColumn::Decimal128(
                Buffer::from(vec![0, 123456789012345678901i128, -42]),
                DecimalSize::new(30, 6).unwrap(),
            )),
            None,
        );
        assert_matches_scalar_path(
            &Column::Decimal(DecimalColumn::Decimal256(
                Buffer::from(vec![ExprI256::from(0i64), ExprI256::from(-123456i64)]),
                DecimalSize::new(50, 4).unwrap(),
            )),
            None,
        );
        assert_matches_scalar_path(&Column::Date(Buffer::from(vec![0, 19000, -500])), None);
        assert_matches_scalar_path(
            &Column::Timestamp(Buffer::from(vec![0, 1_700_000_000_000_000, -1])),
            None,
        );
        assert_matches_scalar_path(
            &Column::TimestampTz(Buffer::from(vec![
                timestamp_tz::new(1_700_000_000_000_000, 0),
                timestamp_tz::new(1_700_000_000_000_000, 28800),
            ])),
            None,
        );
        assert_matches_scalar_path(
            &Column::TimestampNtz(Buffer::from(vec![0, 1_700_000_000_000_000])),
            None,
        );
        assert_matches_scalar_path(
            &Column::Interval(Buffer::from(vec![months_days_micros::new(1, 2, 3000)])),
            None,
        );
    }

    #[test]
    fn test_array_map_and_struct_match_scalar_path() {
        // Array<Nullable<String>> without TableDataType
        let inner = Column::Nullable(Box::new(NullableColumn::new(
            Column::String(StringColumn::from_slice(["b", "a", "c", "d"])),
            Bitmap::from([true, false, true, true]),
        )));
        let arr = Column::Array(Box::new(ArrayColumn::new(
            inner,
            Buffer::from(vec![0u64, 0, 2, 4]),
        )));
        assert_matches_scalar_path(&arr, None);

        // Map<String, Int64> with empty row, unsorted keys, and duplicate keys (last wins)
        let keys = Column::String(StringColumn::from_slice(["z", "a", "z", "m"]));
        let vals = Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3, 4])));
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![keys, vals]),
            Buffer::from(vec![0u64, 0, 3, 4]),
        )));
        assert_matches_scalar_path(&map, None);

        // Map<Int64, String> (non-string keys, duplicate key)
        let ikeys = Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 2, 10])));
        let ivals = Column::String(StringColumn::from_slice(["first", "two", "second"]));
        let imap = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![ikeys, ivals]),
            Buffer::from(vec![0u64, 3]),
        )));
        assert_matches_scalar_path(&imap, None);

        // Map<Nullable<String>, Int64> with a null key in row 1 -> error in row 1, valid row 0 & 2
        let nkeys = Column::Nullable(Box::new(NullableColumn::new(
            Column::String(StringColumn::from_slice(["ok", "bad", "after"])),
            Bitmap::from([true, false, true]),
        )));
        let nvals = Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3])));
        let nmap = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![nkeys, nvals]),
            Buffer::from(vec![0u64, 1, 2, 3]),
        )));
        assert_matches_scalar_path(&nmap, None);

        // Struct containing Nullable<String>, Map<String, Struct<x, y>>, Array<Int64>, and Decimal64
        let inner_struct_col = Column::Tuple(vec![
            Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 20, 30]))),
            Column::Boolean(Bitmap::from([true, false, true])),
        ]);
        let nested_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::String(StringColumn::from_slice(["k2", "k1", "k3"])),
                inner_struct_col,
            ]),
            Buffer::from(vec![0u64, 2, 3]),
        )));
        let outer_struct = Column::Tuple(vec![
            Column::Nullable(Box::new(NullableColumn::new(
                Column::String(StringColumn::from_slice(["hello", "ignored"])),
                Bitmap::from([true, false]),
            ))),
            nested_map,
            Column::Decimal(DecimalColumn::Decimal64(
                Buffer::from(vec![123, -456]),
                DecimalSize::new(8, 2).unwrap(),
            )),
        ]);
        let inner_struct_ty = TableDataType::Tuple {
            fields_name: vec!["y".to_string(), "x".to_string()],
            fields_type: vec![
                TableDataType::Number(crate::types::NumberDataType::Int64),
                TableDataType::Boolean,
            ],
        };
        let outer_ty = TableDataType::Tuple {
            fields_name: vec!["name".to_string(), "attrs".to_string(), "price".to_string()],
            fields_type: vec![
                TableDataType::Nullable(Box::new(TableDataType::String)),
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![TableDataType::String, inner_struct_ty],
                })),
                TableDataType::Decimal(crate::types::DecimalDataType::Decimal64(
                    DecimalSize::new(8, 2).unwrap(),
                )),
            ],
        };
        assert_matches_scalar_path(&outer_struct, Some(&outer_ty));

        // Anonymous Tuple with 11 fields ("10" and "11" sort before "2")
        let tup11 = Column::Tuple(
            (0..11)
                .map(|i| Column::Number(NumberColumn::Int64(Buffer::from(vec![i, i * 10]))))
                .collect(),
        );
        assert_matches_scalar_path(&tup11, None);
    }

    #[test]
    fn test_all_integer_widths_and_nullable_wrappers() {
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::Int8(Buffer::from(vec![
                0,
                1,
                -1,
                i8::MIN,
                i8::MAX,
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::Int16(Buffer::from(vec![
                0,
                i8::MIN as i16 - 1,
                i16::MIN,
                i16::MAX,
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::Int32(Buffer::from(vec![
                0,
                i16::MAX as i32 + 1,
                i32::MIN,
                i32::MAX,
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::UInt8(Buffer::from(vec![0, 1, u8::MAX]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::UInt16(Buffer::from(vec![
                0,
                u8::MAX as u16 + 1,
                u16::MAX,
            ]))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Number(NumberColumn::UInt32(Buffer::from(vec![
                0,
                u16::MAX as u32 + 1,
                u32::MAX,
            ]))),
            None,
        );

        // Nullable wrapping scalars, EmptyArray, EmptyMap, Array, Map, and Tuple (all-null & mixed).
        let nullable_str = Column::Nullable(Box::new(NullableColumn::new(
            Column::String(StringColumn::from_slice(["a", "b", "c"])),
            Bitmap::from([false, true, false]),
        )));
        assert_matches_scalar_path(&nullable_str, None);

        let all_null_int = Column::Nullable(Box::new(NullableColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3]))),
            Bitmap::from([false, false, false]),
        )));
        assert_matches_scalar_path(&all_null_int, None);

        let nullable_empty_arr = Column::Nullable(Box::new(NullableColumn::new(
            Column::EmptyArray { len: 3 },
            Bitmap::from([true, false, true]),
        )));
        assert_matches_scalar_path(&nullable_empty_arr, None);

        let nullable_empty_map = Column::Nullable(Box::new(NullableColumn::new(
            Column::EmptyMap { len: 3 },
            Bitmap::from([false, true, true]),
        )));
        assert_matches_scalar_path(&nullable_empty_map, None);

        let struct_with_nulls = Column::Nullable(Box::new(NullableColumn::new(
            Column::Tuple(vec![
                Column::EmptyArray { len: 2 },
                Column::EmptyMap { len: 2 },
                Column::Null { len: 2 },
            ]),
            Bitmap::from([true, false]),
        )));
        let struct_ty = TableDataType::Nullable(Box::new(TableDataType::Tuple {
            fields_name: vec!["ea".to_string(), "em".to_string(), "n".to_string()],
            fields_type: vec![
                TableDataType::EmptyArray,
                TableDataType::EmptyMap,
                TableDataType::Null,
            ],
        }));
        assert_matches_scalar_path(&struct_with_nulls, Some(&struct_ty));
    }

    #[test]
    fn test_map_all_key_types_non_utc_and_nested_maps() {
        // Map<Boolean, String>
        let bmap = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Boolean(Bitmap::from([true, false, true])),
                Column::String(StringColumn::from_slice(["t1", "f", "t2"])),
            ]),
            Buffer::from(vec![0u64, 3]),
        )));
        assert_matches_scalar_path(&bmap, None);

        // Map<Decimal64, Int64>
        let dmap = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Decimal(DecimalColumn::Decimal64(
                    Buffer::from(vec![1050, -25, 1050]),
                    DecimalSize::new(10, 2).unwrap(),
                )),
                Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3]))),
            ]),
            Buffer::from(vec![0u64, 3]),
        )));
        assert_matches_scalar_path(&dmap, None);

        // Map<Date, Int64>
        let dtmap = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Date(Buffer::from(vec![19000, 0, -10])),
                Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3]))),
            ]),
            Buffer::from(vec![0u64, 3]),
        )));
        assert_matches_scalar_path(&dtmap, None);

        // Map<Timestamp, String> under non-UTC timezone.
        let tsmap = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Timestamp(Buffer::from(vec![
                    1_700_000_000_000_000,
                    1_700_086_400_123_456,
                ])),
                Column::String(StringColumn::from_slice(["a", "b"])),
            ]),
            Buffer::from(vec![0u64, 2]),
        )));
        assert_matches_scalar_path_with_tz(&tsmap, None, &chrono_tz::America::Sao_Paulo);

        // Map<Binary, Int64>: empty map row succeeds, non-empty fails with InvalidCast, next empty succeeds.
        let bin_keys = BinaryColumn::new(
            Buffer::from(vec![0x01u8, 0x02]),
            Buffer::from(vec![0u64, 2]),
        );
        let bin_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Binary(bin_keys),
                Column::Number(NumberColumn::Int64(Buffer::from(vec![42]))),
            ]),
            Buffer::from(vec![0u64, 0, 1, 1]),
        )));
        assert_matches_scalar_path(&bin_map, None);

        // Map<Nullable<Int64>, String>: null key in row 1 errors; row 0 and row 2 succeed cleanly.
        let ni_keys = Column::Nullable(Box::new(NullableColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3, 4]))),
            Bitmap::from([true, false, true, true]),
        )));
        let ni_vals = Column::String(StringColumn::from_slice(["v1", "bad", "v3", "v4"]));
        let ni_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![ni_keys, ni_vals]),
            Buffer::from(vec![0u64, 1, 2, 4]),
        )));
        assert_matches_scalar_path(&ni_map, None);

        // Nested Map<String, Map<String, Int64>> exercises scratch reuse across recursion.
        let inner_str_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::String(StringColumn::from_slice(["b", "a", "c", "a"])),
                Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3, 4]))),
            ]),
            Buffer::from(vec![0u64, 2, 4]),
        )));
        let outer_str_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::String(StringColumn::from_slice(["m2", "m1"])),
                inner_str_map,
            ]),
            Buffer::from(vec![0u64, 2]),
        )));
        assert_matches_scalar_path(&outer_str_map, None);

        // Nested Map<Int64, Map<Nullable<Int64>, String>> with an inner error in row 0, valid row 1.
        let inner_int_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Nullable(Box::new(NullableColumn::new(
                    Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 20, 30]))),
                    Bitmap::from([false, true, true]),
                ))),
                Column::String(StringColumn::from_slice(["bad", "ok1", "ok2"])),
            ]),
            Buffer::from(vec![0u64, 1, 3]),
        )));
        let outer_int_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2]))),
                inner_int_map,
            ]),
            Buffer::from(vec![0u64, 1, 2]),
        )));
        assert_matches_scalar_path(&outer_int_map, None);

        // The earlier value has an unsupported inner MAP key, but KeepLast never reads it.
        let inner_bin_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Binary(BinaryColumn::new(
                    Buffer::from(vec![0xABu8]),
                    Buffer::from(vec![0u64, 1]),
                )),
                Column::Number(NumberColumn::Int64(Buffer::from(vec![7]))),
            ]),
            // entry 0: non-empty (invalid binary key); entry 1: empty (valid)
            Buffer::from(vec![0u64, 1, 1]),
        )));
        let dup_shadow_str_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::String(StringColumn::from_slice(["same", "same"])),
                inner_bin_map.clone(),
            ]),
            Buffer::from(vec![0u64, 2]),
        )));
        let dup_shadow_int_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::Int64(Buffer::from(vec![9, 9]))),
                inner_bin_map,
            ]),
            Buffer::from(vec![0u64, 2]),
        )));
        for (column, expected) in [
            (dup_shadow_str_map, br#"{"same":{}}"#.as_slice()),
            (dup_shadow_int_map, br#"{"9":{}}"#.as_slice()),
        ] {
            assert_matches_scalar_path(&column, None);
            let out = try_cast_column_to_variants(&column, &UTC, |_, e| panic!("{e}"));
            let expected = jsonb::parse_owned_jsonb(expected).unwrap();
            assert_eq!(out.index(0), Some(expected.as_ref()));
        }

        // A truncated VARIANT only fails when it is the value that survives.
        let valid_one = jsonb::parse_owned_jsonb(b"1").unwrap();
        let mut vb_discard_bad = BinaryColumnBuilder::with_capacity(2, 16);
        vb_discard_bad.put_slice(&[0xFF]); // truncated/corrupt (discarded)
        vb_discard_bad.commit_row();
        vb_discard_bad.put_slice(valid_one.as_ref()); // valid (surviving)
        vb_discard_bad.commit_row();
        let discard_bad_col = Column::Variant(vb_discard_bad.build());

        let mut vb_survive_bad = BinaryColumnBuilder::with_capacity(2, 16);
        vb_survive_bad.put_slice(valid_one.as_ref()); // valid (discarded)
        vb_survive_bad.commit_row();
        vb_survive_bad.put_slice(&[0xFF]); // truncated/corrupt (surviving)
        vb_survive_bad.commit_row();
        let survive_bad_col = Column::Variant(vb_survive_bad.build());

        for (vals, should_fail) in [(discard_bad_col, false), (survive_bad_col, true)] {
            let str_dup_var_map = Column::Map(Box::new(ArrayColumn::new(
                Column::Tuple(vec![
                    Column::String(StringColumn::from_slice(["k", "k"])),
                    vals.clone(),
                ]),
                Buffer::from(vec![0u64, 2]),
            )));
            let int_dup_var_map = Column::Map(Box::new(ArrayColumn::new(
                Column::Tuple(vec![
                    Column::Number(NumberColumn::Int64(Buffer::from(vec![7, 7]))),
                    vals,
                ]),
                Buffer::from(vec![0u64, 2]),
            )));
            for (column, expected) in [
                (str_dup_var_map, br#"{"k":1}"#.as_slice()),
                (int_dup_var_map, br#"{"7":1}"#.as_slice()),
            ] {
                assert_matches_scalar_path(&column, None);
                let mut errors = Vec::new();
                let out = try_cast_column_to_variants(&column, &UTC, |row, _| errors.push(row));
                if should_fail {
                    assert_eq!(errors, [0]);
                    assert_eq!(out.index(0), Some(JSONB_NULL));
                } else {
                    assert!(errors.is_empty());
                    let expected = jsonb::parse_owned_jsonb(expected).unwrap();
                    assert_eq!(out.index(0), Some(expected.as_ref()));
                }
            }
        }
    }

    #[test]
    fn test_variant_column_and_nested_variant_validation() {
        let mut valid_a = Vec::new();
        jsonb::Value::String("hello".into())
            .write_to_vec(&mut valid_a)
            .unwrap();
        let mut valid_b = Vec::new();
        jsonb::Value::Array(vec![jsonb::Value::Bool(true)])
            .write_to_vec(&mut valid_b)
            .unwrap();

        let mut vb = BinaryColumnBuilder::with_capacity(2, 32);
        vb.put_slice(&valid_a);
        vb.commit_row();
        vb.put_slice(&valid_b);
        vb.commit_row();
        let variant_col = vb.build();

        // Top-level Column::Variant fast path and Nullable<Variant>.
        assert_matches_scalar_path(&Column::Variant(variant_col.clone()), None);
        let nullable_variant = Column::Nullable(Box::new(NullableColumn::new(
            Column::Variant(variant_col),
            Bitmap::from([true, false]),
        )));
        assert_matches_scalar_path(&nullable_variant, None);

        // Nested Variant inside Struct: row 0 valid, row 1 corrupt JSONB (errors), row 2 valid.
        let mut mixed_vb = BinaryColumnBuilder::with_capacity(3, 32);
        mixed_vb.put_slice(&valid_a);
        mixed_vb.commit_row();
        mixed_vb.put_slice(&[0xFF, 0xFF]);
        mixed_vb.commit_row();
        mixed_vb.put_slice(&valid_b);
        mixed_vb.commit_row();
        let struct_with_variant = Column::Tuple(vec![
            Column::Variant(mixed_vb.build()),
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3]))),
        ]);
        let ty = TableDataType::Tuple {
            fields_name: vec!["v".to_string(), "id".to_string()],
            fields_type: vec![
                TableDataType::Variant,
                TableDataType::Number(crate::types::NumberDataType::Int64),
            ],
        };
        assert_matches_scalar_path(&struct_with_variant, Some(&ty));
    }

    #[test]
    fn test_streaming_writer_rejects_truncated_embedded_payload() {
        // Array of one string whose JEntry claims a byte that is missing.
        let truncated = [0x80, 0, 0, 1, 0x10, 0, 0, 1];
        let mut builder = BinaryColumnBuilder::with_capacity(3, 0);
        for value in [JSONB_NULL, truncated.as_slice(), JSONB_NULL] {
            builder.put_slice(value);
            builder.commit_row();
        }
        let column = Column::Variant(builder.build());
        let top_level = try_cast_column_to_variants(&column, &UTC, |_, e| panic!("{e}"));
        assert_eq!(top_level.index(1), Some(truncated.as_slice()));

        let array = Column::Array(Box::new(ArrayColumn::new(
            column,
            Buffer::from(vec![0u64, 1, 2, 3]),
        )));
        let mut errors = Vec::new();
        let values = try_cast_column_to_variants(&array, &UTC, |row, _| errors.push(row));
        let expected = jsonb::parse_owned_jsonb(b"[null]").unwrap();
        assert_eq!(errors, [1]);
        assert_eq!(values.index(0), Some(expected.as_ref()));
        assert_eq!(values.index(1), Some(JSONB_NULL));
        assert_eq!(values.index(2), Some(expected.as_ref()));
    }

    #[test]
    fn test_fallback_column_types_top_level_and_nested() {
        use crate::types::encoded::DictColumn;
        use crate::types::encoded::EncodedColumn;
        use crate::types::encoded::NarrowBuffer;
        use crate::types::opaque::OpaqueColumn;
        use crate::types::vector::VectorColumn;

        // Column::Encoded (DictColumn) top-level and inside Struct.
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::U8(Buffer::from(vec![1u8, 0, 1])),
            Column::String(StringColumn::from_slice(["alpha", "beta"])),
        ))));
        assert_matches_scalar_path(&dict_col, None);

        // Column::Vector top-level and inside Struct.
        let vec_col = Column::Vector(VectorColumn::Float32((
            Buffer::from(vec![
                F32::from(1.0f32),
                F32::from(2.5f32),
                F32::from(-3.0f32),
                F32::from(0.0f32),
                F32::from(4.0f32),
                F32::from(5.0f32),
            ]),
            2,
        )));
        assert_matches_scalar_path(&vec_col, None);

        // Column::Opaque top-level and inside Struct.
        let opaque_col = Column::Opaque(OpaqueColumn::Opaque1(Buffer::from(vec![
            [0x0102_0304_0506_0708u64],
            [0u64],
            [u64::MAX],
        ])));
        assert_matches_scalar_path(&opaque_col, None);

        let wrapped = Column::Tuple(vec![dict_col, vec_col, opaque_col]);
        let ty = TableDataType::Tuple {
            fields_name: vec!["d".to_string(), "v".to_string(), "o".to_string()],
            fields_type: vec![
                TableDataType::String,
                TableDataType::Vector(crate::types::vector::VectorDataType::Float32(2)),
                TableDataType::Opaque(1),
            ],
        };
        assert_matches_scalar_path(&wrapped, Some(&ty));
    }

    #[test]
    fn test_struct_edge_cases_and_duplicate_field_names() {
        // Anonymous Tuple with <= 9 fields (fast path) and 1 field.
        let tup3 = Column::Tuple(vec![
            Column::String(StringColumn::from_slice(["a", "b"])),
            Column::Boolean(Bitmap::from([true, false])),
            Column::Number(NumberColumn::Int32(Buffer::from(vec![10, -20]))),
        ]);
        assert_matches_scalar_path(&tup3, None);

        // Duplicate STRUCT field names must fall back and report the same error as scalar path.
        let dup_col = Column::Tuple(vec![
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2]))),
            Column::Number(NumberColumn::Int64(Buffer::from(vec![3, 4]))),
        ]);
        let dup_ty = TableDataType::Tuple {
            fields_name: vec!["dup".to_string(), "dup".to_string()],
            fields_type: vec![
                TableDataType::Number(crate::types::NumberDataType::Int64),
                TableDataType::Number(crate::types::NumberDataType::Int64),
            ],
        };
        let mut errs = Vec::new();
        let out = try_cast_nested_column_to_variants(&dup_col, &dup_ty, &UTC, |r, e| {
            errs.push((r, e.code()))
        });
        assert_eq!(errs.len(), 2);
        assert_eq!(out.index(0), Some(JSONB_NULL));
        assert_eq!(out.index(1), Some(JSONB_NULL));
    }

    #[test]
    fn test_recursion_limit_512_and_513() {
        // Run on a 32 MiB stack so debug builds do not overflow the default 2 MiB test-thread
        // stack inside `RawJsonb::to_value()` at depth 512 when `RUST_MIN_STACK` is unset.
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(|| {
                fn wrap_arrays(mut col: Column, depth: usize) -> Column {
                    for _ in 0..depth {
                        col = Column::Array(Box::new(ArrayColumn::new(
                            col,
                            Buffer::from(vec![0u64, 1]),
                        )));
                    }
                    col
                }

                fn make_nested_arrays(depth: usize) -> Column {
                    wrap_arrays(
                        Column::Number(NumberColumn::Int64(Buffer::from(vec![7]))),
                        depth,
                    )
                }

                // Depth 512 succeeds identically on both column and scalar paths, and decodes cleanly.
                let ok_col = make_nested_arrays(512);
                assert_matches_scalar_path(&ok_col, None);
                let ok_res =
                    try_cast_column_to_variants(&ok_col, &UTC, |_, e| panic!("unexpected: {e}"));
                assert!(RawJsonb::new(ok_res.index(0).unwrap()).to_value().is_ok());

                // Depth 513 exceeds MAX_NESTING_DEPTH and fails identically on both column and scalar paths.
                let bad_col = make_nested_arrays(513);
                assert_matches_scalar_path(&bad_col, None);
                let mut bad_errs = Vec::new();
                let bad_res = try_cast_column_to_variants(&bad_col, &UTC, |r, e| {
                    bad_errs.push((r, e.message()))
                });
                assert_eq!(bad_errs.len(), 1);
                assert!(
                    bad_errs[0].1.contains("512"),
                    "unexpected err: {:?}",
                    bad_errs
                );
                assert_eq!(bad_res.index(0), Some(JSONB_NULL));

                // Embedded raw VARIANT inside 1 typed ARRAY: 511 + 1 = 512 succeeds & decodes;
                // 512 + 1 = 513 fails on both scalar and column paths.
                let raw_511 =
                    try_cast_column_to_variants(&make_nested_arrays(511), &UTC, |_, e| {
                        panic!("unexpected: {e}")
                    });
                let embedded_512 = wrap_arrays(Column::Variant(raw_511), 1);
                assert_matches_scalar_path(&embedded_512, None);
                let emb_ok = try_cast_column_to_variants(&embedded_512, &UTC, |_, e| {
                    panic!("unexpected: {e}")
                });
                assert!(RawJsonb::new(emb_ok.index(0).unwrap()).to_value().is_ok());

                let raw_512 = ok_res;
                let embedded_513 = wrap_arrays(Column::Variant(raw_512), 1);
                assert_matches_scalar_path(&embedded_513, None);
                let mut emb_errs = Vec::new();
                let _ = try_cast_column_to_variants(&embedded_513, &UTC, |r, e| {
                    emb_errs.push((r, e.message()))
                });
                assert_eq!(emb_errs.len(), 1);
                assert!(emb_errs[0].1.contains("512"));

                // The discarded empty array would be at depth 513. Only the surviving null
                // is written, so both string and numeric MAP keys fit within 512 levels.
                let map_vals = Column::Nullable(Box::new(NullableColumn::new(
                    Column::EmptyArray { len: 2 },
                    Bitmap::from([true, false]),
                )));
                let str_map = wrap_arrays(
                    Column::Map(Box::new(ArrayColumn::new(
                        Column::Tuple(vec![
                            Column::String(StringColumn::from_slice(["k", "k"])),
                            map_vals.clone(),
                        ]),
                        Buffer::from(vec![0u64, 2]),
                    ))),
                    511,
                );
                let int_map = wrap_arrays(
                    Column::Map(Box::new(ArrayColumn::new(
                        Column::Tuple(vec![
                            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 1]))),
                            map_vals,
                        ]),
                        Buffer::from(vec![0u64, 2]),
                    ))),
                    511,
                );
                for map in [str_map, int_map] {
                    assert_matches_scalar_path(&map, None);
                    let result = try_cast_column_to_variants(&map, &UTC, |_, e| {
                        panic!("discarded value should not be checked: {e}")
                    });
                    assert!(RawJsonb::new(result.index(0).unwrap()).to_value().is_ok());
                }

                // Spatial Point produces 2 containers (GeoJSON object + coordinates array):
                // 510 enclosing arrays + Point = 512 succeeds & decodes; 511 + Point = 513 fails
                // identically on both scalar and column paths.
                let mut wkb_point = Vec::with_capacity(21);
                wkb_point.push(1u8); // little-endian
                wkb_point.extend_from_slice(&1u32.to_le_bytes()); // Point
                wkb_point.extend_from_slice(&1.0f64.to_le_bytes());
                wkb_point.extend_from_slice(&2.0f64.to_le_bytes());
                let geom_col = Column::Geometry(BinaryColumn::new(
                    Buffer::from(wkb_point),
                    Buffer::from(vec![0u64, 21]),
                ));

                let geom_512 = wrap_arrays(geom_col.clone(), 510);
                assert_matches_scalar_path(&geom_512, None);
                let g_ok =
                    try_cast_column_to_variants(&geom_512, &UTC, |_, e| panic!("unexpected: {e}"));
                assert!(RawJsonb::new(g_ok.index(0).unwrap()).to_value().is_ok());

                let geom_513 = wrap_arrays(geom_col, 511);
                assert_matches_scalar_path(&geom_513, None);
                let mut g_errs = Vec::new();
                let _ = try_cast_column_to_variants(&geom_513, &UTC, |r, e| {
                    g_errs.push((r, e.message()))
                });
                assert_eq!(g_errs.len(), 1);
                assert!(g_errs[0].1.contains("512"));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn test_empty_columns_and_large_shrink_to_fit() {
        // 0-row columns across scalar, Array, Map, Nullable, Struct.
        assert_matches_scalar_path(
            &Column::String(StringColumn::from_slice([] as [&str; 0])),
            None,
        );
        assert_matches_scalar_path(
            &Column::Array(Box::new(ArrayColumn::new(
                Column::Number(NumberColumn::Int64(Buffer::from(Vec::<i64>::new()))),
                Buffer::from(vec![0u64]),
            ))),
            None,
        );
        assert_matches_scalar_path(
            &Column::Map(Box::new(ArrayColumn::new(
                Column::Tuple(vec![
                    Column::String(StringColumn::from_slice([] as [&str; 0])),
                    Column::Number(NumberColumn::Int64(Buffer::from(Vec::<i64>::new()))),
                ]),
                Buffer::from(vec![0u64]),
            ))),
            None,
        );

        // Large column (> 200 KiB encoded) exercising Vec growth + shrink_to_fit.
        let n = 4096usize;
        let strings: Vec<String> = (0..n)
            .map(|i| format!("payload-value-{i:08}-padding-bytes"))
            .collect();
        let str_refs: Vec<&str> = strings.iter().map(String::as_str).collect();
        let large_struct = Column::Tuple(vec![
            Column::String(StringColumn::from_slice(str_refs)),
            Column::Number(NumberColumn::Int64(Buffer::from(
                (0..n as i64).collect::<Vec<_>>(),
            ))),
            Column::Boolean(Bitmap::from((0..n).map(|i| i % 2 == 0).collect::<Vec<_>>())),
        ]);
        let ty = TableDataType::Tuple {
            fields_name: vec!["s".to_string(), "id".to_string(), "flag".to_string()],
            fields_type: vec![
                TableDataType::String,
                TableDataType::Number(crate::types::NumberDataType::Int64),
                TableDataType::Boolean,
            ],
        };
        assert_matches_scalar_path(&large_struct, Some(&ty));
    }
}
