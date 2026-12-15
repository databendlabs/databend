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
use std::collections::BTreeMap;
use std::io::Write as _;
use std::ops::Range;

use chrono_tz::Tz;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_io::deserialize_bitmap;
use geozero::ToJson;
use geozero::wkb::Ewkb;
use jsonb::OwnedJsonb;
use jsonb::RawJsonb;
use jsonb::Value;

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
use super::jsonb_codec::check_raw_depth;
use super::jsonb_codec::enter_depth;
use super::jsonb_writer::JsonbBufWriter;
use super::jsonb_writer::ObjectTemplate;
use super::map::KvPair;
use super::number::NumberScalar;
use super::scalar_type_error;
use super::timestamp::timestamp_to_string;
use crate::ColumnBuilder;
use crate::TableDataType;
use crate::property::Domain;
use crate::values::Column;
use crate::values::Scalar;
use crate::values::ScalarRef;
use crate::with_vector_number_type;

/// JSONB bytes representation of `null`.
pub const JSONB_NULL: &[u8] = &super::jsonb_codec::JSONB_NULL_BYTES;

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

/// Appends the JSONB encoding of `scalar` to `buf`, or leaves `buf` unchanged
/// and returns the JSONB error.
fn write_variant(
    scalar: ScalarRef,
    tz: &Tz,
    buf: &mut Vec<u8>,
    table_data_type: Option<&TableDataType>,
) -> std::result::Result<(), jsonb::Error> {
    write_variant_with_depth(scalar, tz, buf, table_data_type, 0)
}

fn write_variant_with_depth(
    scalar: ScalarRef,
    tz: &Tz,
    buf: &mut Vec<u8>,
    mut table_data_type: Option<&TableDataType>,
    depth: usize,
) -> std::result::Result<(), jsonb::Error> {
    while let Some(TableDataType::Nullable(inner)) = table_data_type {
        table_data_type = Some(inner.as_ref());
    }
    let opaque_buf;
    let value = match scalar {
        ScalarRef::Null => jsonb::Value::Null,
        ScalarRef::EmptyArray => {
            enter_depth(depth)?;
            jsonb::Value::Array(vec![])
        }
        ScalarRef::EmptyMap => {
            enter_depth(depth)?;
            jsonb::Value::Object(jsonb::Object::new())
        }
        ScalarRef::Number(n) => match n {
            NumberScalar::UInt8(n) => n.into(),
            NumberScalar::UInt16(n) => n.into(),
            NumberScalar::UInt32(n) => n.into(),
            NumberScalar::UInt64(n) => n.into(),
            NumberScalar::Int8(n) => n.into(),
            NumberScalar::Int16(n) => n.into(),
            NumberScalar::Int32(n) => n.into(),
            NumberScalar::Int64(n) => n.into(),
            NumberScalar::Float32(n) => n.0.into(),
            NumberScalar::Float64(n) => n.0.into(),
        },
        ScalarRef::Decimal(x) => match x {
            DecimalScalar::Decimal64(value, size) => {
                let dec = jsonb::Decimal64 {
                    scale: size.scale(),
                    value,
                };
                jsonb::Value::Number(jsonb::Number::Decimal64(dec))
            }
            DecimalScalar::Decimal128(value, size) => {
                let dec = jsonb::Decimal128 {
                    scale: size.scale(),
                    value,
                };
                jsonb::Value::Number(jsonb::Number::Decimal128(dec))
            }
            DecimalScalar::Decimal256(value, size) => {
                let dec = jsonb::Decimal256 {
                    scale: size.scale(),
                    value: value.0,
                };
                jsonb::Value::Number(jsonb::Number::Decimal256(dec))
            }
        },
        ScalarRef::Boolean(b) => jsonb::Value::Bool(b),
        ScalarRef::Binary(s) => jsonb::Value::Binary(s),
        ScalarRef::Opaque(o) => {
            opaque_buf = o.to_le_bytes();
            jsonb::Value::Binary(&opaque_buf)
        }
        ScalarRef::String(s) => jsonb::Value::String(s.into()),
        ScalarRef::Timestamp(ts) => jsonb::Value::Timestamp(jsonb::Timestamp { value: ts }),
        ScalarRef::TimestampTz(ts_tz) => jsonb::Value::TimestampTz(jsonb::TimestampTz {
            value: ts_tz.timestamp(),
            offset: ts_tz.seconds_offset(),
        }),
        ScalarRef::TimestampNtz(ts) => {
            jsonb::Value::TimestampNtz(jsonb::TimestampNtz { value: ts })
        }
        ScalarRef::Date(d) => jsonb::Value::Date(jsonb::Date { value: d }),
        ScalarRef::Interval(i) => {
            let interval = jsonb::Interval {
                months: i.months(),
                days: i.days(),
                micros: i.microseconds(),
            };
            jsonb::Value::Interval(interval)
        }
        ScalarRef::Array(col) => {
            let next_depth = enter_depth(depth)?;
            let typ = if let Some(TableDataType::Array(typ)) = table_data_type {
                Some(typ.remove_nullable())
            } else {
                None
            };
            let items = write_variants_with_depth(col.iter(), tz, typ.as_ref(), next_depth)?;
            let owned_jsonb = OwnedJsonb::build_array(items.iter().map(RawJsonb::new))?;
            buf.extend_from_slice(owned_jsonb.as_ref());
            return Ok(());
        }
        ScalarRef::Map(col) => {
            let next_depth = enter_depth(depth)?;
            // The entries of a MAP are (key, value) tuples; the values are written as values.
            let typ = match table_data_type {
                Some(TableDataType::Map(entry)) => match entry.remove_nullable() {
                    TableDataType::Tuple { fields_type, .. } if fields_type.len() == 2 => {
                        Some(fields_type[1].remove_nullable())
                    }
                    _ => None,
                },
                _ => None,
            };

            let kv_col = KvPair::<AnyType, AnyType>::try_downcast_column(&col).unwrap();
            let mut kvs = BTreeMap::new();
            for (k, v) in kv_col.iter() {
                let key = match k {
                    ScalarRef::String(v) => v.to_string(),
                    ScalarRef::Number(v) => v.to_string(),
                    ScalarRef::Decimal(v) => v.to_string(),
                    ScalarRef::Boolean(v) => v.to_string(),
                    ScalarRef::Timestamp(v) => timestamp_to_string(v, tz).to_string(),
                    ScalarRef::Date(v) => date_to_string(v),
                    // A file can hold a MAP with another key type, BINARY for one.
                    _ => return Err(jsonb::Error::InvalidCast),
                };
                let mut val = vec![];
                write_variant_with_depth(v, tz, &mut val, typ.as_ref(), next_depth)?;
                kvs.insert(key, val);
            }
            let owned_jsonb =
                OwnedJsonb::build_object(kvs.iter().map(|(k, v)| (k, RawJsonb::new(&v[..]))))?;
            buf.extend_from_slice(owned_jsonb.as_ref());
            return Ok(());
        }
        ScalarRef::Bitmap(b) => {
            enter_depth(depth)?;
            return jsonb::Value::Array(
                deserialize_bitmap(b)
                    .unwrap()
                    .iter()
                    .map(|x| x.into())
                    .collect(),
            )
            .write_to_vec(buf);
        }
        ScalarRef::Tuple(fields) => {
            let next_depth = enter_depth(depth)?;
            let owned_jsonb = match table_data_type {
                Some(TableDataType::Tuple {
                    fields_name,
                    fields_type,
                }) => {
                    assert_eq!(fields.len(), fields_type.len());
                    let iter = fields.into_iter();
                    let mut builder = BinaryColumnBuilder::with_capacity(iter.size_hint().0, 0);
                    for (scalar, typ) in iter.zip(fields_type) {
                        write_variant_with_depth(
                            scalar,
                            tz,
                            &mut builder.data,
                            Some(&typ.remove_nullable()),
                            next_depth,
                        )?;
                        builder.commit_row();
                    }
                    let values = builder.build();
                    OwnedJsonb::build_object(
                        values
                            .iter()
                            .enumerate()
                            .map(|(i, bytes)| (fields_name[i].clone(), RawJsonb::new(bytes))),
                    )?
                }
                _ => {
                    let values = write_variants_with_depth(fields, tz, None, next_depth)?;
                    OwnedJsonb::build_object(
                        values
                            .iter()
                            .enumerate()
                            .map(|(i, bytes)| (format!("{}", i + 1), RawJsonb::new(bytes))),
                    )?
                }
            };
            buf.extend_from_slice(owned_jsonb.as_ref());
            return Ok(());
        }
        ScalarRef::Variant(bytes) => {
            if depth > 0 {
                check_raw_depth(bytes, depth)?;
            }
            buf.extend_from_slice(bytes);
            return Ok(());
        }
        ScalarRef::Geometry(bytes) => {
            let geom = Ewkb(bytes).to_json().expect("failed to decode wkb data");
            let start = buf.len();
            jsonb::parse_owned_jsonb_with_buf(geom.as_bytes(), buf)?;
            if depth > 0 {
                check_raw_depth(&buf[start..], depth)?;
            }
            return Ok(());
        }
        ScalarRef::Geography(bytes) => {
            // todo: Implement direct conversion, omitting intermediate processes
            let geom = Ewkb(bytes.0).to_json().expect("failed to decode wkb data");
            let start = buf.len();
            jsonb::parse_owned_jsonb_with_buf(geom.as_bytes(), buf)?;
            if depth > 0 {
                check_raw_depth(&buf[start..], depth)?;
            }
            return Ok(());
        }
        ScalarRef::Vector(scalar) => {
            let next_depth = enter_depth(depth)?;
            with_vector_number_type!(|NUM_TYPE| match scalar {
                VectorScalarRef::NUM_TYPE(vals) => {
                    let items = write_variants_with_depth(
                        vals.iter()
                            .map(|n| ScalarRef::Number(NumberScalar::NUM_TYPE(*n))),
                        tz,
                        None,
                        next_depth,
                    )?;
                    let owned_jsonb = OwnedJsonb::build_array(items.iter().map(RawJsonb::new))?;
                    buf.extend_from_slice(owned_jsonb.as_ref());
                    return Ok(());
                }
            })
        }
    };
    value.write_to_vec(buf)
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
    write_variant(scalar, tz, buf, table_data_type).expect("failed to encode scalar as jsonb");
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
    let start = buf.len();
    write_variant(scalar, tz, buf, table_data_type).map_err(|err| {
        buf.truncate(start);
        jsonb_encode_error(err)
    })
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
    write_variants_with_depth(scalars, tz, table_data_type, 0)
}

fn write_variants_with_depth(
    scalars: impl IntoIterator<Item = ScalarRef>,
    tz: &Tz,
    table_data_type: Option<&TableDataType>,
    depth: usize,
) -> std::result::Result<BinaryColumn, jsonb::Error> {
    let iter = scalars.into_iter();
    let mut builder = BinaryColumnBuilder::with_capacity(iter.size_hint().0, 0);
    for scalar in iter {
        write_variant_with_depth(scalar, tz, &mut builder.data, table_data_type, depth)?;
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
enum NestedVariantLayout {
    /// A STRUCT as a JSONB object: `fields[i]` named `names[i]`, written in `order`, which
    /// sorts the members by name as JSONB requires. The object header, key `JEntry`s, zeroed
    /// value `JEntry` slots, and key bytes are precomputed once in `template`.
    Object {
        template: ObjectTemplate,
        order: Vec<usize>,
        fields: Vec<NestedVariantLayout>,
    },
    Array(Box<NestedVariantLayout>),
    Map(Box<NestedVariantLayout>),
    /// Encodes `Array`, `Map`, anonymous `Tuple`, and all scalar columns directly from `Column`
    /// without needing `TableDataType` metadata.
    Dynamic,
    /// Fallback carrying a `TableDataType` (e.g., duplicate STRUCT field names or oversized
    /// header/key so `write_variant` reports the exact error).
    Value(TableDataType),
}

impl NestedVariantLayout {
    fn new(table_data_type: &TableDataType) -> Self {
        match table_data_type.remove_nullable() {
            TableDataType::Tuple {
                fields_name,
                fields_type,
            } => {
                let mut order = (0..fields_name.len()).collect::<Vec<_>>();
                order.sort_by(|a, b| fields_name[*a].cmp(&fields_name[*b]));
                if order
                    .windows(2)
                    .any(|pair| fields_name[pair[0]] == fields_name[pair[1]])
                {
                    // `write_variant` rejects duplicate keys; let it report the error.
                    return Self::Value(table_data_type.remove_nullable());
                }
                let Ok(template) =
                    ObjectTemplate::try_new(order.iter().map(|&i| fields_name[i].as_bytes()))
                else {
                    return Self::Value(table_data_type.remove_nullable());
                };
                let fields = fields_type.iter().map(Self::new).collect();
                Self::Object {
                    template,
                    order,
                    fields,
                }
            }
            TableDataType::Array(item) => Self::Array(Box::new(Self::new(&item))),
            TableDataType::Map(entry) => match entry.remove_nullable() {
                TableDataType::Tuple { fields_type, .. } if fields_type.len() == 2 => {
                    Self::Map(Box::new(Self::new(&fields_type[1])))
                }
                _ => Self::Dynamic,
            },
            _ => Self::Dynamic,
        }
    }
}

/// Writes JSONB values of a column straight into one buffer using [`JsonbBufWriter`].
pub struct NestedVariantWriter<'a> {
    tz: &'a Tz,
    pub writer: JsonbBufWriter,
    // Reused scratch buffer for rare fallback leaf types (e.g., Geometry/Bitmap/Encoded).
    scratch: Vec<u8>,
    // Reused stack buffers for sorting/deduplicating MAP keys without per-row allocations.
    map_indices: Vec<usize>,
    map_key_buf: Vec<u8>,
    map_key_spans: Vec<(usize, usize, usize)>,
}

impl<'a> NestedVariantWriter<'a> {
    pub fn with_capacity(tz: &'a Tz, cap: usize) -> Self {
        Self {
            tz,
            writer: JsonbBufWriter::with_capacity(cap),
            scratch: Vec::new(),
            map_indices: Vec::new(),
            map_key_buf: Vec::new(),
            map_key_spans: Vec::new(),
        }
    }

    #[inline]
    pub fn write_dynamic_member(&mut self, col: &Column, row: usize) -> Option<u32> {
        if row >= col.len() {
            return None;
        }
        match col {
            Column::Variant(c) => self
                .writer
                .append_raw_member(unsafe { c.index_unchecked(row) }),
            _ => self
                .write_member(&NestedVariantLayout::Dynamic, col, row, 0)
                .ok(),
        }
    }

    /// Writes row `row` of `column` as a top-level JSONB value.
    fn write_row(
        &mut self,
        layout: &NestedVariantLayout,
        column: &Column,
        row: usize,
        depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        match (layout, column) {
            (_, Column::Nullable(nullable)) => {
                if nullable.validity().get_bit(row) {
                    self.write_row(layout, nullable.column(), row, depth)
                } else {
                    self.writer.write_null_row();
                    Ok(())
                }
            }
            (_, Column::Null { .. }) => {
                self.writer.write_null_row();
                Ok(())
            }
            (_, Column::EmptyArray { .. }) => {
                enter_depth(depth)?;
                self.writer.write_empty_array_row();
                Ok(())
            }
            (_, Column::EmptyMap { .. }) => {
                enter_depth(depth)?;
                self.writer.write_empty_object_row();
                Ok(())
            }
            (_, Column::Boolean(col)) => {
                self.writer.write_bool_row(col.get_bit(row));
                Ok(())
            }
            (_, Column::Variant(col)) => {
                let bytes = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
                if depth > 0 {
                    check_raw_depth(bytes, depth)?;
                }
                self.writer.extend_from_slice(bytes);
                Ok(())
            }
            (NestedVariantLayout::Object { .. }, Column::Tuple(_))
            | (NestedVariantLayout::Dynamic, Column::Tuple(_))
            | (NestedVariantLayout::Array(_), Column::Array(_))
            | (NestedVariantLayout::Dynamic, Column::Array(_))
            | (NestedVariantLayout::Map(_), Column::Map(_))
            | (NestedVariantLayout::Dynamic, Column::Map(_)) => {
                self.write_container(layout, column, row, depth)
            }
            (NestedVariantLayout::Value(_), _) => {
                self.write_fallback_row(layout, column, row, depth)
            }
            _ => self.write_scalar_or_fallback_row(layout, column, row, depth),
        }
    }

    #[inline]
    fn write_scalar_or_fallback_row(
        &mut self,
        layout: &NestedVariantLayout,
        column: &Column,
        row: usize,
        depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        match column {
            Column::String(_)
            | Column::Number(_)
            | Column::Decimal(_)
            | Column::Binary(_)
            | Column::Date(_)
            | Column::Timestamp(_)
            | Column::TimestampTz(_)
            | Column::TimestampNtz(_)
            | Column::Interval(_)
            | Column::Opaque(_) => self
                .writer
                .write_scalar_row(|w| write_leaf_scalar_member(w, column, row)),
            _ => self.write_fallback_row(layout, column, row, depth),
        }
    }

    /// Writes a member of a container, returning its `JEntry`.
    fn write_member(
        &mut self,
        layout: &NestedVariantLayout,
        column: &Column,
        row: usize,
        depth: usize,
    ) -> std::result::Result<u32, jsonb::Error> {
        match (layout, column) {
            (_, Column::Nullable(nullable)) => {
                if nullable.validity().get_bit(row) {
                    self.write_member(layout, nullable.column(), row, depth)
                } else {
                    Ok(self.writer.write_null_member())
                }
            }
            (_, Column::Null { .. }) => Ok(self.writer.write_null_member()),
            (_, Column::Boolean(col)) => Ok(self.writer.write_bool_member(col.get_bit(row))),
            (_, Column::EmptyArray { .. }) => {
                enter_depth(depth)?;
                self.writer.write_empty_array_member()
            }
            (_, Column::EmptyMap { .. }) => {
                enter_depth(depth)?;
                self.writer.write_empty_object_member()
            }
            (_, Column::String(col)) => self.writer.write_str_member(col.value(row).as_bytes()),
            (_, Column::Number(_))
            | (_, Column::Decimal(_))
            | (_, Column::Binary(_))
            | (_, Column::Date(_))
            | (_, Column::Timestamp(_))
            | (_, Column::TimestampTz(_))
            | (_, Column::TimestampNtz(_))
            | (_, Column::Interval(_))
            | (_, Column::Opaque(_))
                if !matches!(layout, NestedVariantLayout::Value(_)) =>
            {
                write_leaf_scalar_member(&mut self.writer, column, row)
            }
            (_, Column::Variant(col)) => {
                let bytes = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
                self.writer.append_raw_variant_member(bytes, depth)
            }
            (NestedVariantLayout::Object { .. }, Column::Tuple(_))
            | (NestedVariantLayout::Dynamic, Column::Tuple(_))
            | (NestedVariantLayout::Array(_), Column::Array(_))
            | (NestedVariantLayout::Dynamic, Column::Array(_))
            | (NestedVariantLayout::Map(_), Column::Map(_))
            | (NestedVariantLayout::Dynamic, Column::Map(_)) => {
                let start = self.writer.len();
                self.write_container(layout, column, row, depth)?;
                JsonbBufWriter::finish_container_member(self.writer.len() - start)
            }
            _ => {
                self.scratch.clear();
                let mut scratch = std::mem::take(&mut self.scratch);
                let result = self.encode_fallback_value(layout, column, row, depth, &mut scratch);
                let entry = result.and_then(|_| self.writer.append_encoded_member(&scratch));
                self.scratch = scratch;
                entry
            }
        }
    }

    /// Writes an object, array, or map container directly in place.
    fn write_container(
        &mut self,
        layout: &NestedVariantLayout,
        column: &Column,
        row: usize,
        depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let next_depth = enter_depth(depth)?;
        match (layout, column) {
            (
                NestedVariantLayout::Object {
                    template,
                    order,
                    fields,
                },
                Column::Tuple(columns),
            ) => {
                let mut val_jentry = self.writer.begin_templated_object(template);
                for &i in order {
                    let entry = self.write_member(&fields[i], &columns[i], row, next_depth)?;
                    self.writer.set_jentry(&mut val_jentry, entry);
                }
                Ok(())
            }
            (NestedVariantLayout::Dynamic, Column::Tuple(columns)) => {
                self.write_anonymous_tuple(columns, row, next_depth)
            }
            (NestedVariantLayout::Array(item), Column::Array(array)) => {
                self.write_array_container(item, array, row, next_depth)
            }
            (NestedVariantLayout::Dynamic, Column::Array(array)) => {
                self.write_array_container(&NestedVariantLayout::Dynamic, array, row, next_depth)
            }
            (NestedVariantLayout::Map(val_layout), Column::Map(map)) => {
                self.write_map_container(val_layout, map, row, next_depth)
            }
            (NestedVariantLayout::Dynamic, Column::Map(map)) => {
                self.write_map_container(&NestedVariantLayout::Dynamic, map, row, next_depth)
            }
            _ => unreachable!("write_container is called with a matching layout"),
        }
    }

    fn write_array_container(
        &mut self,
        item_layout: &NestedVariantLayout,
        array: &super::array::ArrayColumn<AnyType>,
        row: usize,
        next_depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let offsets = array.offsets();
        let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
        let mut index = self.writer.begin_array(end - start)?;
        for i in start..end {
            let entry = self.write_member(item_layout, array.values(), i, next_depth)?;
            self.writer.set_jentry(&mut index, entry);
        }
        Ok(())
    }

    fn write_anonymous_tuple(
        &mut self,
        columns: &[Column],
        row: usize,
        next_depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let len = columns.len();
        if len <= 9 {
            // Single-digit keys "1"..="9" are already in lexicographical order.
            let mut index = self.writer.begin_object(len)?;
            for i in 0..len {
                let digit = [b'1' + i as u8];
                self.writer.write_object_key(&mut index, &digit)?;
            }
            for col in columns {
                let entry =
                    self.write_member(&NestedVariantLayout::Dynamic, col, row, next_depth)?;
                self.writer.set_jentry(&mut index, entry);
            }
            return Ok(());
        }
        let mut keys: Vec<(String, usize)> = (0..len).map(|i| (format!("{}", i + 1), i)).collect();
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        let mut index = self.writer.begin_object(len)?;
        for (key, _) in &keys {
            self.writer.write_object_key(&mut index, key.as_bytes())?;
        }
        for (_, col_idx) in keys {
            let entry = self.write_member(
                &NestedVariantLayout::Dynamic,
                &columns[col_idx],
                row,
                next_depth,
            )?;
            self.writer.set_jentry(&mut index, entry);
        }
        Ok(())
    }

    fn write_map_container(
        &mut self,
        val_layout: &NestedVariantLayout,
        map: &super::array::ArrayColumn<AnyType>,
        row: usize,
        next_depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let offsets = map.offsets();
        let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
        if start == end {
            self.writer.write_empty_object_row();
            return Ok(());
        }
        let Column::Tuple(fields) = map.values() else {
            return self.write_fallback_row(
                &NestedVariantLayout::Dynamic,
                &Column::Map(Box::new(map.clone())),
                row,
                next_depth - 1,
            );
        };
        if fields.len() != 2 {
            return Err(jsonb::Error::InvalidJsonb);
        }
        let keys_col = &fields[0];
        let vals_col = &fields[1];

        // Fast path: String (or Nullable<String>) keys — zero string formatting / heap allocs.
        let string_keys = match keys_col {
            Column::String(s) => Some((s, None)),
            Column::Nullable(nullable) => match nullable.column() {
                Column::String(s) => Some((s, Some(nullable.validity()))),
                _ => None,
            },
            _ => None,
        };
        if let Some((str_col, validity)) = string_keys {
            if let Some(validity) = validity {
                for i in start..end {
                    if !validity.get_bit(i) {
                        return Err(jsonb::Error::InvalidCast);
                    }
                }
            }
            let base = self.map_indices.len();
            self.map_indices.extend(start..end);
            let res = (|| -> std::result::Result<(), jsonb::Error> {
                self.map_indices[base..].sort_unstable_by(|&a, &b| {
                    str_col
                        .value(a)
                        .cmp(str_col.value(b))
                        .then_with(|| a.cmp(&b))
                });
                let mut write_pos = base;
                let total_end = self.map_indices.len();
                for read_pos in base..total_end {
                    let idx = self.map_indices[read_pos];
                    if write_pos > base
                        && str_col.value(self.map_indices[write_pos - 1]) == str_col.value(idx)
                    {
                        let shadowed = self.map_indices[write_pos - 1];
                        self.map_indices[write_pos - 1] = idx;
                        // Validate shadowed entry as a standalone row (matching scalar path's
                        // `write_variant_with_depth` before `kvs.insert`, where raw `Variant`
                        // bytes are only validated when embedded for the surviving key).
                        let mark = self.writer.len();
                        self.write_row(val_layout, vals_col, shadowed, next_depth)?;
                        self.writer.truncate(mark);
                    } else {
                        self.map_indices[write_pos] = idx;
                        write_pos += 1;
                    }
                }
                self.map_indices.truncate(write_pos);

                let count = write_pos - base;
                let mut index = self.writer.begin_object(count)?;
                for pos in base..write_pos {
                    let entry_row = self.map_indices[pos];
                    self.writer
                        .write_object_key(&mut index, str_col.value(entry_row).as_bytes())?;
                }
                for pos in base..write_pos {
                    let entry_row = self.map_indices[pos];
                    let entry = self.write_member(val_layout, vals_col, entry_row, next_depth)?;
                    self.writer.set_jentry(&mut index, entry);
                }
                Ok(())
            })();
            self.map_indices.truncate(base);
            return res;
        }

        // General path: format non-string keys into reused stack buffers (zero per-entry allocs).
        let buf_base = self.map_key_buf.len();
        let span_base = self.map_key_spans.len();
        let res = (|| -> std::result::Result<(), jsonb::Error> {
            for i in start..end {
                let key_start = self.map_key_buf.len();
                let scalar = keys_col.index(i).ok_or(jsonb::Error::InvalidJsonb)?;
                match scalar {
                    ScalarRef::String(v) => {
                        self.map_key_buf.extend_from_slice(v.as_bytes());
                    }
                    ScalarRef::Number(v) => {
                        let _ = write!(&mut self.map_key_buf, "{v}");
                    }
                    ScalarRef::Decimal(v) => {
                        let _ = write!(&mut self.map_key_buf, "{v}");
                    }
                    ScalarRef::Boolean(v) => {
                        let _ = write!(&mut self.map_key_buf, "{v}");
                    }
                    ScalarRef::Timestamp(v) => {
                        let _ =
                            write!(&mut self.map_key_buf, "{}", timestamp_to_string(v, self.tz));
                    }
                    ScalarRef::Date(v) => {
                        self.map_key_buf
                            .extend_from_slice(date_to_string(v).as_bytes());
                    }
                    _ => return Err(jsonb::Error::InvalidCast),
                }
                let key_end = self.map_key_buf.len();
                self.map_key_spans.push((key_start, key_end, i));
            }
            let key_buf = &self.map_key_buf;
            self.map_key_spans[span_base..].sort_unstable_by(|a, b| {
                key_buf[a.0..a.1]
                    .cmp(&key_buf[b.0..b.1])
                    .then_with(|| a.2.cmp(&b.2))
            });
            let mut write_pos = span_base;
            let total_end = self.map_key_spans.len();
            for read_pos in span_base..total_end {
                let cur = self.map_key_spans[read_pos];
                if write_pos > span_base {
                    let prev = self.map_key_spans[write_pos - 1];
                    if self.map_key_buf[prev.0..prev.1] == self.map_key_buf[cur.0..cur.1] {
                        self.map_key_spans[write_pos - 1] = cur;
                        // Validate shadowed entry as a standalone row (matching scalar path's
                        // `write_variant_with_depth` before `kvs.insert`, where raw `Variant`
                        // bytes are only validated when embedded for the surviving key).
                        let mark = self.writer.len();
                        self.write_row(val_layout, vals_col, prev.2, next_depth)?;
                        self.writer.truncate(mark);
                        continue;
                    }
                }
                self.map_key_spans[write_pos] = cur;
                write_pos += 1;
            }
            self.map_key_spans.truncate(write_pos);

            let count = write_pos - span_base;
            let mut index = self.writer.begin_object(count)?;
            for pos in span_base..write_pos {
                let (ks, ke, _) = self.map_key_spans[pos];
                self.writer
                    .write_object_key(&mut index, &self.map_key_buf[ks..ke])?;
            }
            for pos in span_base..write_pos {
                let (_, _, entry_row) = self.map_key_spans[pos];
                let entry = self.write_member(val_layout, vals_col, entry_row, next_depth)?;
                self.writer.set_jentry(&mut index, entry);
            }
            Ok(())
        })();
        self.map_key_buf.truncate(buf_base);
        self.map_key_spans.truncate(span_base);
        res
    }

    /// Fallback for rare types (`Geometry`, `Geography`, `Bitmap`, `Vector`, `Encoded`) or
    /// `NestedVariantLayout::Value`.
    fn write_fallback_row(
        &mut self,
        layout: &NestedVariantLayout,
        column: &Column,
        row: usize,
        depth: usize,
    ) -> std::result::Result<(), jsonb::Error> {
        let mut buf = std::mem::take(self.writer.buf_mut());
        let result = self.encode_fallback_value(layout, column, row, depth, &mut buf);
        *self.writer.buf_mut() = buf;
        result
    }

    fn encode_fallback_value(
        &self,
        layout: &NestedVariantLayout,
        column: &Column,
        row: usize,
        depth: usize,
        buf: &mut Vec<u8>,
    ) -> std::result::Result<(), jsonb::Error> {
        let table_data_type = match layout {
            NestedVariantLayout::Value(table_data_type) => Some(table_data_type),
            _ => None,
        };
        let scalar = column.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
        write_variant_with_depth(scalar, self.tz, buf, table_data_type, depth)
    }
}

/// Encodes a leaf scalar column element directly into `writer` as a container member
/// (payload only, returning its `JEntry`), avoiding `ScalarRef` boxing and scratch copies.
#[inline]
fn write_leaf_scalar_member(
    writer: &mut JsonbBufWriter,
    column: &Column,
    row: usize,
) -> std::result::Result<u32, jsonb::Error> {
    match column {
        Column::String(col) => writer.write_str_member(col.value(row).as_bytes()),
        Column::Number(col) => match col {
            NumberColumn::Int8(b) => writer.write_i64_member(b[row] as i64),
            NumberColumn::Int16(b) => writer.write_i64_member(b[row] as i64),
            NumberColumn::Int32(b) => writer.write_i64_member(b[row] as i64),
            NumberColumn::Int64(b) => writer.write_i64_member(b[row]),
            NumberColumn::UInt8(b) => writer.write_u64_member(b[row] as u64),
            NumberColumn::UInt16(b) => writer.write_u64_member(b[row] as u64),
            NumberColumn::UInt32(b) => writer.write_u64_member(b[row] as u64),
            NumberColumn::UInt64(b) => writer.write_u64_member(b[row]),
            NumberColumn::Float32(b) => writer.write_f64_member(b[row].0 as f64),
            NumberColumn::Float64(b) => writer.write_f64_member(b[row].0),
        },
        Column::Decimal(col) => match col {
            DecimalColumn::Decimal64(b, size) => {
                writer.write_decimal64_member(size.scale(), b[row])
            }
            DecimalColumn::Decimal128(b, size) => {
                writer.write_decimal128_member(size.scale(), b[row])
            }
            DecimalColumn::Decimal256(b, size) => {
                writer.write_decimal256_member(size.scale(), b[row].0)
            }
        },
        Column::Binary(col) => {
            let bytes = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
            writer.write_binary_member(bytes)
        }
        Column::Date(col) => writer.write_date_member(col[row]),
        Column::Timestamp(col) => writer.write_timestamp_member(col[row]),
        Column::TimestampTz(col) => {
            let ts = col[row];
            writer.write_timestamp_tz_member(ts.timestamp(), ts.seconds_offset())
        }
        Column::TimestampNtz(col) => writer.write_timestamp_ntz_member(col[row]),
        Column::Interval(col) => {
            let iv = col[row];
            writer.write_interval_member(iv.months(), iv.days(), iv.microseconds())
        }
        Column::Opaque(col) => {
            let o = col.index(row).ok_or(jsonb::Error::InvalidJsonb)?;
            let bytes = o.to_le_bytes();
            writer.write_binary_member(&bytes)
        }
        _ => unreachable!("write_leaf_scalar_member called on non-leaf column"),
    }
}

fn encode_column_with_layout(
    column: &Column,
    layout: &NestedVariantLayout,
    tz: &Tz,
    mut on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    let mut writer = NestedVariantWriter::with_capacity(tz, 0);
    let mut offsets = Vec::with_capacity(column.len() + 1);
    offsets.push(0u64);
    for row in 0..column.len() {
        let start = writer.writer.len();
        if let Err(err) = writer.write_row(layout, column, row, 0) {
            writer.writer.truncate(start);
            writer.writer.write_null_row();
            on_error(row, jsonb_encode_error(err));
        }
        offsets.push(writer.writer.len() as u64);
    }
    let mut data = writer.writer.into_vec();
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
/// The bytes equal [`try_cast_scalar_to_variant`] with `Some(table_data_type)` row by row,
/// and a NULL row is the JSONB `null`.
pub fn try_cast_nested_column_to_variants(
    column: &Column,
    table_data_type: &TableDataType,
    tz: &Tz,
    on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    let layout = NestedVariantLayout::new(table_data_type);
    encode_column_with_layout(column, &layout, tz, on_error)
}

/// Encodes each row of any column (ARRAY, MAP, anonymous Tuple, or scalar) directly as JSONB
/// into a single buffer, matching [`try_cast_scalar_to_variant`] with `None` row by row.
pub fn try_cast_column_to_variants(
    column: &Column,
    tz: &Tz,
    on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    if let Column::Variant(col) = column {
        return col.clone();
    }
    encode_column_with_layout(column, &NestedVariantLayout::Dynamic, tz, on_error)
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

        // Nested Map<String, Map<String, Int64>> (verifies stack-style map_indices recursion safety).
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

        // Duplicate MAP key where the earlier (shadowed) value is invalid (non-empty Map<Binary, Int64>)
        // and the later value is valid (empty Map<Binary, Int64>): both column and scalar paths must fail.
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
        assert_matches_scalar_path(&dup_shadow_str_map, None);

        let dup_shadow_int_map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::Int64(Buffer::from(vec![9, 9]))),
                inner_bin_map,
            ]),
            Buffer::from(vec![0u64, 2]),
        )));
        assert_matches_scalar_path(&dup_shadow_int_map, None);

        // Duplicate MAP(K, Variant): truncated VARIANT on the discarded entry must NOT fail
        // (matching scalar path's last-key-wins), while truncated VARIANT on the surviving
        // entry MUST fail on both paths.
        let mut valid_one = Vec::new();
        jsonb::Value::Number(jsonb::Number::Int64(1))
            .write_to_vec(&mut valid_one)
            .unwrap();
        let mut vb_discard_bad = BinaryColumnBuilder::with_capacity(2, 16);
        vb_discard_bad.put_slice(&[0xFF]); // truncated/corrupt (discarded)
        vb_discard_bad.commit_row();
        vb_discard_bad.put_slice(&valid_one); // valid (surviving)
        vb_discard_bad.commit_row();
        let discard_bad_col = Column::Variant(vb_discard_bad.build());

        let mut vb_survive_bad = BinaryColumnBuilder::with_capacity(2, 16);
        vb_survive_bad.put_slice(&valid_one); // valid (discarded)
        vb_survive_bad.commit_row();
        vb_survive_bad.put_slice(&[0xFF]); // truncated/corrupt (surviving)
        vb_survive_bad.commit_row();
        let survive_bad_col = Column::Variant(vb_survive_bad.build());

        for vals in [discard_bad_col, survive_bad_col] {
            let str_dup_var_map = Column::Map(Box::new(ArrayColumn::new(
                Column::Tuple(vec![
                    Column::String(StringColumn::from_slice(["k", "k"])),
                    vals.clone(),
                ]),
                Buffer::from(vec![0u64, 2]),
            )));
            assert_matches_scalar_path(&str_dup_var_map, None);

            let int_dup_var_map = Column::Map(Box::new(ArrayColumn::new(
                Column::Tuple(vec![
                    Column::Number(NumberColumn::Int64(Buffer::from(vec![7, 7]))),
                    vals,
                ]),
                Buffer::from(vec![0u64, 2]),
            )));
            assert_matches_scalar_path(&int_dup_var_map, None);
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

                // Discarded MAP empty container at depth 512 (511 enclosing arrays + MAP + EmptyArray)
                // must fail identically on both scalar and column paths for string and numeric keys.
                let map_vals = Column::Nullable(Box::new(NullableColumn::new(
                    Column::EmptyArray { len: 2 },
                    Bitmap::from([true, false]),
                )));
                let str_map_513 = wrap_arrays(
                    Column::Map(Box::new(ArrayColumn::new(
                        Column::Tuple(vec![
                            Column::String(StringColumn::from_slice(["k", "k"])),
                            map_vals.clone(),
                        ]),
                        Buffer::from(vec![0u64, 2]),
                    ))),
                    511,
                );
                assert_matches_scalar_path(&str_map_513, None);
                let mut map_errs = Vec::new();
                let _ = try_cast_column_to_variants(&str_map_513, &UTC, |r, e| {
                    map_errs.push((r, e.message()))
                });
                assert_eq!(map_errs.len(), 1);
                assert!(map_errs[0].1.contains("512"));

                let int_map_513 = wrap_arrays(
                    Column::Map(Box::new(ArrayColumn::new(
                        Column::Tuple(vec![
                            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 1]))),
                            map_vals,
                        ]),
                        Buffer::from(vec![0u64, 2]),
                    ))),
                    511,
                );
                assert_matches_scalar_path(&int_map_513, None);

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

        // Out-of-bounds row on public `write_dynamic_member` must return `None` without mutating
        // the writer or invoking unchecked variant indexing.
        let mut raw = Vec::new();
        jsonb::Value::Number(jsonb::Number::Int64(7))
            .write_to_vec(&mut raw)
            .unwrap();
        let mut vb = BinaryColumnBuilder::with_capacity(1, raw.len());
        vb.put_slice(&raw);
        vb.commit_row();
        let one_var = Column::Variant(vb.build());
        let mut w = NestedVariantWriter::with_capacity(&UTC, 16);
        assert!(w.write_dynamic_member(&one_var, 1).is_none());
        assert!(w.write_dynamic_member(&one_var, usize::MAX).is_none());
        assert_eq!(w.writer.len(), 0);
        assert!(w.write_dynamic_member(&one_var, 0).is_some());
        assert!(w.writer.len() > 0);
    }
}
