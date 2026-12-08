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

//! Zero-allocation JSONB fast paths for ETL workloads:
//! 1. Constant-key templated `object_construct` / `object_construct_keep_null` encoding directly
//!    into `BinaryColumnBuilder` (including native recursive `Array` encoding), avoiding
//!    `ColumnBuilder::repeat`, per-row `HashSet` / `BTreeMap`, and per-field `Vec<u8>` allocations.
//! 2. Direct zero-allocation `try_cast_column_to_variants_fast` (`TO_VARIANT` / `CAST(... AS VARIANT)`)
//!    for `Array` and leaf columns.
//! 3. Block-hoisted `JsonPath` / `KeyPath` parsing + direct zero-allocation JSONB extraction
//!    for `get_path`, `get`, `get_by_keypath`, `get_by_keypath_string`, `json_path_query_array`,
//!    `json_path_query_first`, and `json_extract_path_text`.

use std::collections::HashSet;

use chrono_tz::Tz;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_exception::ErrorCode;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::EvalContext;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::Value;
use databend_common_expression::display::error_value;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::ReturnType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::binary::BinaryColumn;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::decimal::DecimalColumn;
use databend_common_expression::types::nullable::NullableColumnBuilder;
use databend_common_expression::types::number::NumberColumn;
use databend_common_expression::types::opaque::OpaqueColumn;
use databend_common_expression::types::string::StringColumn;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_expression::types::variant::JSONB_NULL;
use databend_common_expression::types::variant::try_cast_scalar_to_variant;
use jsonb::OwnedJsonb;
use jsonb::RawJsonb;
use jsonb::jsonpath::JsonPath;
use jsonb::jsonpath::Path;
use jsonb::jsonpath::parse_json_path;
use jsonb::keypath::KeyPath;
use jsonb::keypath::parse_key_paths;
use jsonb::parse_owned_jsonb;

// JSONB binary format constants (exact match to `jsonb 0.6.0`).
const ARRAY_CONTAINER_TAG: u32 = 0x8000_0000;
const OBJECT_CONTAINER_TAG: u32 = 0x4000_0000;
const SCALAR_CONTAINER_TAG: u32 = 0x2000_0000;

const CONTAINER_HEADER_TYPE_MASK: u32 = 0xE000_0000;
const CONTAINER_HEADER_LEN_MASK: u32 = 0x1FFF_FFFF;

const NULL_TAG: u32 = 0x0000_0000;
const STRING_TAG: u32 = 0x1000_0000;
const NUMBER_TAG: u32 = 0x2000_0000;
const FALSE_TAG: u32 = 0x3000_0000;
const TRUE_TAG: u32 = 0x4000_0000;
const CONTAINER_TAG: u32 = 0x5000_0000;
const EXTENSION_TAG: u32 = 0x6000_0000;

const JENTRY_TYPE_MASK: u32 = 0x7000_0000;
const JENTRY_OFF_LEN_MASK: u32 = 0x0FFF_FFFF;

const NO_PAYLOAD_TYPES: u32 =
    (1 << (NULL_TAG >> 28)) | (1 << (FALSE_TAG >> 28)) | (1 << (TRUE_TAG >> 28));

const NUMBER_ZERO: u8 = 0x00;
const NUMBER_NAN: u8 = 0x10;
const NUMBER_INF: u8 = 0x20;
const NUMBER_NEG_INF: u8 = 0x30;
const NUMBER_INT: u8 = 0x40;
const NUMBER_UINT: u8 = 0x50;
const NUMBER_FLOAT: u8 = 0x60;
const NUMBER_DECIMAL: u8 = 0x70;

const EXTENSION_BINARY: u8 = 0x00;
const EXTENSION_DATE: u8 = 0x10;
const EXTENSION_TIMESTAMP: u8 = 0x20;
const EXTENSION_TIMESTAMP_TZ: u8 = 0x30;
const EXTENSION_INTERVAL: u8 = 0x40;
const EXTENSION_TIMESTAMP_NTZ: u8 = 0x50;

const MAX_PREALLOC_BYTES: usize = 256 * 1024 * 1024;
const MAX_INLINE_ARRAY_DEPTH: usize = 64;

#[inline(always)]
fn is_active_row(active_rows: Option<&Bitmap>, input_all_scalars: bool, index: usize) -> bool {
    match active_rows {
        None => true,
        Some(rows) if input_all_scalars => rows.null_count() < rows.len(),
        Some(rows) => rows.get_bit(index),
    }
}

#[inline(always)]
fn encode_jentry(type_code: u32, length: usize) -> Result<u32, ()> {
    if length <= JENTRY_OFF_LEN_MASK as usize {
        Ok(type_code | (length as u32))
    } else {
        Err(())
    }
}

#[inline(always)]
fn read_be_u32(bytes: &[u8], offset: usize) -> Result<u32, ()> {
    let slice = bytes.get(offset..offset + 4).ok_or(())?;
    Ok(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

#[inline(always)]
fn decode_jentry_checked(encoded: u32) -> Result<(u32, usize), ()> {
    let type_code = encoded & JENTRY_TYPE_MASK;
    let length = (encoded & JENTRY_OFF_LEN_MASK) as usize;
    if length != 0 && ((NO_PAYLOAD_TYPES >> (type_code >> 28)) & 1) != 0 {
        return Err(());
    }
    Ok((type_code, length))
}

#[inline(always)]
fn validate_header(bytes: &[u8]) -> Result<(u32, usize), ()> {
    let header = read_be_u32(bytes, 0)?;
    let header_type = header & CONTAINER_HEADER_TYPE_MASK;
    let header_len = (header & CONTAINER_HEADER_LEN_MASK) as usize;
    let jentries_per_item = match header_type {
        SCALAR_CONTAINER_TAG if header_len != 0 => return Err(()),
        SCALAR_CONTAINER_TAG => return Ok((header_type, 0)),
        ARRAY_CONTAINER_TAG => 1,
        OBJECT_CONTAINER_TAG => 2,
        _ => return Err(()),
    };
    let available = (bytes.len() - 4) / 4;
    if header_len > available / jentries_per_item {
        return Err(());
    }
    Ok((header_type, header_len))
}

/// Appends a raw JSONB document (`Variant` bytes) as a container member into `buf`,
/// returning its member `JEntry`. Matches `jsonb::ContainerWriter::push_raw`.
#[inline]
fn append_raw_variant_member(buf: &mut Vec<u8>, raw: &[u8]) -> Result<u32, ()> {
    let (header_type, _) = validate_header(raw)?;
    if header_type == SCALAR_CONTAINER_TAG {
        let jentry_encoded = read_be_u32(raw, 4)?;
        let (type_code, length) = decode_jentry_checked(jentry_encoded)?;
        if type_code == CONTAINER_TAG {
            return Err(());
        }
        let end = 8usize.checked_add(length).ok_or(())?;
        let payload = raw.get(8..end).ok_or(())?;
        if !payload.is_empty() {
            buf.extend_from_slice(payload);
        }
        Ok(type_code | (length as u32))
    } else {
        let jentry = encode_jentry(CONTAINER_TAG, raw.len())?;
        buf.extend_from_slice(raw);
        Ok(jentry)
    }
}

#[inline]
fn write_i64_member(buf: &mut Vec<u8>, v: i64) -> u32 {
    if v == 0 {
        buf.push(NUMBER_ZERO);
        return NUMBER_TAG | 1;
    }
    buf.push(NUMBER_INT);
    if v >= i8::MIN as i64 && v <= i8::MAX as i64 {
        buf.push(v as i8 as u8);
        NUMBER_TAG | 2
    } else if v >= i16::MIN as i64 && v <= i16::MAX as i64 {
        buf.extend_from_slice(&(v as i16).to_be_bytes());
        NUMBER_TAG | 3
    } else if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
        buf.extend_from_slice(&(v as i32).to_be_bytes());
        NUMBER_TAG | 5
    } else {
        buf.extend_from_slice(&v.to_be_bytes());
        NUMBER_TAG | 9
    }
}

#[inline]
fn write_u64_member(buf: &mut Vec<u8>, v: u64) -> u32 {
    if v == 0 {
        buf.push(NUMBER_ZERO);
        return NUMBER_TAG | 1;
    }
    buf.push(NUMBER_UINT);
    if v <= u8::MAX as u64 {
        buf.push(v as u8);
        NUMBER_TAG | 2
    } else if v <= u16::MAX as u64 {
        buf.extend_from_slice(&(v as u16).to_be_bytes());
        NUMBER_TAG | 3
    } else if v <= u32::MAX as u64 {
        buf.extend_from_slice(&(v as u32).to_be_bytes());
        NUMBER_TAG | 5
    } else {
        buf.extend_from_slice(&v.to_be_bytes());
        NUMBER_TAG | 9
    }
}

#[inline]
fn write_f64_member(buf: &mut Vec<u8>, v: f64) -> u32 {
    if v.is_nan() {
        buf.push(NUMBER_NAN);
        NUMBER_TAG | 1
    } else if v.is_infinite() {
        buf.push(if v.is_sign_negative() {
            NUMBER_NEG_INF
        } else {
            NUMBER_INF
        });
        NUMBER_TAG | 1
    } else {
        buf.push(NUMBER_FLOAT);
        buf.extend_from_slice(&v.to_be_bytes());
        NUMBER_TAG | 9
    }
}

#[inline]
fn write_number_column_member(buf: &mut Vec<u8>, col: &NumberColumn, row: usize) -> u32 {
    match col {
        NumberColumn::Int8(b) => write_i64_member(buf, b[row] as i64),
        NumberColumn::Int16(b) => write_i64_member(buf, b[row] as i64),
        NumberColumn::Int32(b) => write_i64_member(buf, b[row] as i64),
        NumberColumn::Int64(b) => write_i64_member(buf, b[row]),
        NumberColumn::UInt8(b) => write_u64_member(buf, b[row] as u64),
        NumberColumn::UInt16(b) => write_u64_member(buf, b[row] as u64),
        NumberColumn::UInt32(b) => write_u64_member(buf, b[row] as u64),
        NumberColumn::UInt64(b) => write_u64_member(buf, b[row]),
        NumberColumn::Float32(b) => write_f64_member(buf, b[row].0 as f64),
        NumberColumn::Float64(b) => write_f64_member(buf, b[row].0),
    }
}

#[inline]
fn write_decimal_column_member(
    buf: &mut Vec<u8>,
    col: &DecimalColumn,
    row: usize,
) -> Result<u32, ()> {
    match col {
        DecimalColumn::Decimal64(b, size) => {
            let v = b[row];
            let scale = size.scale();
            jsonb::Decimal64::new(scale, v).map_err(|_| ())?;
            buf.push(NUMBER_DECIMAL);
            buf.extend_from_slice(&v.to_be_bytes());
            buf.push(scale);
            Ok(NUMBER_TAG | 10)
        }
        DecimalColumn::Decimal128(b, size) => {
            let v = b[row];
            let scale = size.scale();
            jsonb::Decimal128::new(scale, v).map_err(|_| ())?;
            buf.push(NUMBER_DECIMAL);
            buf.extend_from_slice(&v.to_be_bytes());
            buf.push(scale);
            Ok(NUMBER_TAG | 18)
        }
        DecimalColumn::Decimal256(b, size) => {
            let v = b[row].0;
            let scale = size.scale();
            jsonb::Decimal256::new(scale, v).map_err(|_| ())?;
            buf.push(NUMBER_DECIMAL);
            buf.extend_from_slice(&v.to_be_bytes());
            buf.push(scale);
            Ok(NUMBER_TAG | 34)
        }
    }
}

enum FieldSource<'a> {
    AlwaysNull,
    Const {
        jentry: u32,
        payload: Vec<u8>,
    },
    Variant(&'a BinaryColumn),
    String(&'a StringColumn),
    Boolean(&'a Bitmap),
    Number(&'a NumberColumn),
    Decimal(&'a DecimalColumn),
    Binary(&'a BinaryColumn),
    Date(&'a Buffer<i32>),
    Timestamp(&'a Buffer<i64>),
    TimestampTz(&'a Buffer<timestamp_tz>),
    TimestampNtz(&'a Buffer<i64>),
    Interval(&'a Buffer<months_days_micros>),
    EmptyArray,
    EmptyMap,
    Opaque(&'a OpaqueColumn),
    Array {
        offsets: &'a [u64],
        values: Box<ColumnEncoder<'a>>,
        values_len: usize,
    },
    /// Encoded columns may yield `ScalarRef::Null` inside the underlying dictionary/RLE.
    Encoded(&'a Column),
    /// Non-null complex columns (`Map`, `Tuple`, `Geometry`, `Geography`, `Bitmap`, `Vector`, or deep arrays).
    Fallback(&'a Column),
}

struct ColumnEncoder<'a> {
    validity: Option<&'a Bitmap>,
    source: FieldSource<'a>,
}

impl<'a> ColumnEncoder<'a> {
    fn from_column(col: &'a Column, depth: usize) -> Self {
        let len = col.len();
        let (inner, mut validity) = match col {
            Column::Nullable(nc) => (nc.column(), Some(nc.validity())),
            other => (other, None),
        };
        if let Some(bm) = validity {
            let unset = bm.null_count();
            if unset == 0 {
                validity = None;
            } else if unset == len {
                return Self {
                    validity: None,
                    source: FieldSource::AlwaysNull,
                };
            }
        }
        let source = match inner {
            Column::Null { .. } => FieldSource::AlwaysNull,
            Column::Variant(c) => FieldSource::Variant(c),
            Column::String(c) => FieldSource::String(c),
            Column::Boolean(c) => FieldSource::Boolean(c),
            Column::Number(c) => FieldSource::Number(c),
            Column::Decimal(c) => FieldSource::Decimal(c),
            Column::Binary(c) => FieldSource::Binary(c),
            Column::Date(c) => FieldSource::Date(c),
            Column::Timestamp(c) => FieldSource::Timestamp(c),
            Column::TimestampTz(c) => FieldSource::TimestampTz(c),
            Column::TimestampNtz(c) => FieldSource::TimestampNtz(c),
            Column::Interval(c) => FieldSource::Interval(c),
            Column::EmptyArray { .. } => FieldSource::EmptyArray,
            Column::EmptyMap { .. } => FieldSource::EmptyMap,
            Column::Opaque(c) => FieldSource::Opaque(c),
            Column::Array(arr) if depth < MAX_INLINE_ARRAY_DEPTH => FieldSource::Array {
                offsets: arr.offsets().as_slice(),
                values: Box::new(Self::from_column(arr.values(), depth + 1)),
                values_len: arr.values().len(),
            },
            Column::Encoded(_) => FieldSource::Encoded(inner),
            other => FieldSource::Fallback(other),
        };
        Self { validity, source }
    }

    #[inline(always)]
    fn maybe_null(&self) -> bool {
        self.validity.is_some()
            || matches!(
                self.source,
                FieldSource::AlwaysNull | FieldSource::Encoded(_)
            )
    }

    #[inline(always)]
    fn is_null_at(&self, row: usize) -> bool {
        if let Some(validity) = self.validity
            && !validity.get_bit(row)
        {
            return true;
        }
        match self.source {
            FieldSource::AlwaysNull => true,
            FieldSource::Encoded(col) => unsafe { col.index_unchecked(row) == ScalarRef::Null },
            _ => false,
        }
    }

    #[inline]
    fn write_array_container(
        offsets: &[u64],
        values: &ColumnEncoder<'_>,
        row: usize,
        tz: &Tz,
        buf: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, ()> {
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let count = end - start;
        if count > CONTAINER_HEADER_LEN_MASK as usize {
            return Err(());
        }
        let arr_start = buf.len();
        let header = ARRAY_CONTAINER_TAG | (count as u32);
        buf.extend_from_slice(&header.to_be_bytes());
        let mut jentry_pos = buf.len();
        buf.resize(jentry_pos + 4 * count, 0);
        for elem_idx in start..end {
            let elem_jentry = values.write_member_keep_null(elem_idx, tz, buf, scratch)?;
            buf[jentry_pos..jentry_pos + 4].copy_from_slice(&elem_jentry.to_be_bytes());
            jentry_pos += 4;
        }
        Ok(buf.len() - arr_start)
    }

    #[inline]
    fn write_non_null_member(
        &self,
        row: usize,
        tz: &Tz,
        buf: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<u32, ()> {
        match &self.source {
            FieldSource::AlwaysNull => Ok(NULL_TAG),
            FieldSource::Const { jentry, payload } => {
                if !payload.is_empty() {
                    buf.extend_from_slice(payload);
                }
                Ok(*jentry)
            }
            FieldSource::Variant(col) => {
                let raw = unsafe { col.index_unchecked(row) };
                append_raw_variant_member(buf, raw)
            }
            FieldSource::String(col) => {
                let bytes = col.value(row).as_bytes();
                let jentry = encode_jentry(STRING_TAG, bytes.len())?;
                if !bytes.is_empty() {
                    buf.extend_from_slice(bytes);
                }
                Ok(jentry)
            }
            FieldSource::Boolean(col) => Ok(if col.get_bit(row) {
                TRUE_TAG
            } else {
                FALSE_TAG
            }),
            FieldSource::Number(col) => Ok(write_number_column_member(buf, col, row)),
            FieldSource::Decimal(col) => write_decimal_column_member(buf, col, row),
            FieldSource::Binary(col) => {
                let bytes = unsafe { col.index_unchecked(row) };
                let jentry = encode_jentry(EXTENSION_TAG, bytes.len().saturating_add(1))?;
                buf.push(EXTENSION_BINARY);
                buf.extend_from_slice(bytes);
                Ok(jentry)
            }
            FieldSource::Date(col) => {
                buf.push(EXTENSION_DATE);
                buf.extend_from_slice(&col[row].to_be_bytes());
                Ok(EXTENSION_TAG | 5)
            }
            FieldSource::Timestamp(col) => {
                buf.push(EXTENSION_TIMESTAMP);
                buf.extend_from_slice(&col[row].to_be_bytes());
                Ok(EXTENSION_TAG | 9)
            }
            FieldSource::TimestampTz(col) => {
                let ts = col[row];
                buf.push(EXTENSION_TIMESTAMP_TZ);
                buf.extend_from_slice(&ts.timestamp().to_be_bytes());
                buf.extend_from_slice(&ts.seconds_offset().to_be_bytes());
                Ok(EXTENSION_TAG | 13)
            }
            FieldSource::TimestampNtz(col) => {
                buf.push(EXTENSION_TIMESTAMP_NTZ);
                buf.extend_from_slice(&col[row].to_be_bytes());
                Ok(EXTENSION_TAG | 9)
            }
            FieldSource::Interval(col) => {
                let iv = col[row];
                buf.push(EXTENSION_INTERVAL);
                buf.extend_from_slice(&iv.months().to_be_bytes());
                buf.extend_from_slice(&iv.days().to_be_bytes());
                buf.extend_from_slice(&iv.microseconds().to_be_bytes());
                Ok(EXTENSION_TAG | 17)
            }
            FieldSource::EmptyArray => {
                buf.extend_from_slice(&ARRAY_CONTAINER_TAG.to_be_bytes());
                Ok(CONTAINER_TAG | 4)
            }
            FieldSource::EmptyMap => {
                buf.extend_from_slice(&OBJECT_CONTAINER_TAG.to_be_bytes());
                Ok(CONTAINER_TAG | 4)
            }
            FieldSource::Opaque(col) => {
                let o = col.index(row).ok_or(())?;
                let bytes = o.to_le_bytes();
                let jentry = encode_jentry(EXTENSION_TAG, bytes.len().saturating_add(1))?;
                buf.push(EXTENSION_BINARY);
                buf.extend_from_slice(&bytes);
                Ok(jentry)
            }
            FieldSource::Array {
                offsets, values, ..
            } => {
                let len = Self::write_array_container(offsets, values, row, tz, buf, scratch)?;
                encode_jentry(CONTAINER_TAG, len)
            }
            FieldSource::Encoded(col) | FieldSource::Fallback(col) => {
                let scalar = unsafe { col.index_unchecked(row) };
                if scalar == ScalarRef::Null {
                    return Ok(NULL_TAG);
                }
                scratch.clear();
                try_cast_scalar_to_variant(scalar, tz, scratch, None).map_err(|_| ())?;
                append_raw_variant_member(buf, scratch)
            }
        }
    }

    #[inline]
    fn write_member_keep_null(
        &self,
        row: usize,
        tz: &Tz,
        buf: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<u32, ()> {
        if let Some(validity) = self.validity
            && !validity.get_bit(row)
        {
            return Ok(NULL_TAG);
        }
        self.write_non_null_member(row, tz, buf, scratch)
    }

    #[inline]
    fn write_top_level_row(
        &self,
        row: usize,
        tz: &Tz,
        buf: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), ()> {
        if let Some(validity) = self.validity
            && !validity.get_bit(row)
        {
            buf.extend_from_slice(JSONB_NULL);
            return Ok(());
        }
        match &self.source {
            FieldSource::AlwaysNull => {
                buf.extend_from_slice(JSONB_NULL);
                Ok(())
            }
            FieldSource::Variant(col) => {
                let raw = unsafe { col.index_unchecked(row) };
                buf.extend_from_slice(raw);
                Ok(())
            }
            FieldSource::EmptyArray => {
                buf.extend_from_slice(&ARRAY_CONTAINER_TAG.to_be_bytes());
                Ok(())
            }
            FieldSource::EmptyMap => {
                buf.extend_from_slice(&OBJECT_CONTAINER_TAG.to_be_bytes());
                Ok(())
            }
            FieldSource::Array {
                offsets, values, ..
            } => {
                Self::write_array_container(offsets, values, row, tz, buf, scratch)?;
                Ok(())
            }
            FieldSource::Encoded(col) | FieldSource::Fallback(col) => {
                let scalar = unsafe { col.index_unchecked(row) };
                try_cast_scalar_to_variant(scalar, tz, buf, None).map_err(|_| ())
            }
            FieldSource::Const { .. }
            | FieldSource::String(_)
            | FieldSource::Boolean(_)
            | FieldSource::Number(_)
            | FieldSource::Decimal(_)
            | FieldSource::Binary(_)
            | FieldSource::Date(_)
            | FieldSource::Timestamp(_)
            | FieldSource::TimestampTz(_)
            | FieldSource::TimestampNtz(_)
            | FieldSource::Interval(_)
            | FieldSource::Opaque(_) => {
                buf.extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
                let je_pos = buf.len();
                buf.extend_from_slice(&[0u8; 4]);
                let jentry = self.write_non_null_member(row, tz, buf, scratch)?;
                buf[je_pos..je_pos + 4].copy_from_slice(&jentry.to_be_bytes());
                Ok(())
            }
        }
    }

    fn estimated_payload_bytes(&self, cap: usize) -> usize {
        match &self.source {
            FieldSource::AlwaysNull | FieldSource::Boolean(_) => 0,
            FieldSource::Const { payload, .. } => cap.saturating_mul(payload.len()),
            FieldSource::Variant(col) => col.memory_size().saturating_sub(cap.saturating_mul(8)),
            FieldSource::String(col) => col.memory_size(false),
            FieldSource::Number(_) | FieldSource::Timestamp(_) | FieldSource::TimestampNtz(_) => {
                cap.saturating_mul(9)
            }
            FieldSource::Decimal(_) => cap.saturating_mul(18),
            FieldSource::Binary(col) => col
                .memory_size()
                .saturating_sub(cap.saturating_mul(8))
                .saturating_add(cap),
            FieldSource::Date(_) => cap.saturating_mul(5),
            FieldSource::TimestampTz(_) => cap.saturating_mul(13),
            FieldSource::Interval(_) => cap.saturating_mul(17),
            FieldSource::EmptyArray | FieldSource::EmptyMap => cap.saturating_mul(4),
            FieldSource::Array {
                values, values_len, ..
            } => cap
                .saturating_mul(4)
                .saturating_add(values_len.saturating_mul(4))
                .saturating_add(values.estimated_payload_bytes(*values_len)),
            FieldSource::Opaque(_) | FieldSource::Encoded(_) | FieldSource::Fallback(_) => {
                cap.saturating_mul(16)
            }
        }
    }
}

/// Fast zero-allocation column-to-JSONB encoder for `TO_VARIANT` / `CAST(col AS VARIANT)`.
/// Matches `try_cast_scalar_to_variant` byte-for-byte row by row (including error handling).
pub(super) fn try_cast_column_to_variants_fast(
    col: &Column,
    tz: &Tz,
    mut on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    if let Column::Variant(c) = col {
        return c.clone();
    }
    let len = col.len();
    let encoder = ColumnEncoder::from_column(col, 0);
    let est_bytes = encoder
        .estimated_payload_bytes(len)
        .saturating_add(len.saturating_mul(8))
        .min(MAX_PREALLOC_BYTES);
    let mut builder = BinaryColumnBuilder::with_capacity(len, est_bytes);
    let mut scratch = Vec::new();
    for row in 0..len {
        let row_start = builder.data.len();
        if encoder
            .write_top_level_row(row, tz, &mut builder.data, &mut scratch)
            .is_err()
        {
            builder.data.truncate(row_start);
            let scalar = unsafe { col.index_unchecked(row) };
            if let Err(err) = try_cast_scalar_to_variant(scalar, tz, &mut builder.data, None) {
                builder.data.truncate(row_start);
                builder.put_slice(JSONB_NULL);
                on_error(row, err);
            }
        }
        builder.commit_row();
    }
    builder.build()
}

struct FieldPlan<'a> {
    key_bytes: &'a [u8],
    key_jentry_be: [u8; 4],
    encoder: ColumnEncoder<'a>,
}

/// Builds the precomputed JSONB object prefix for a fixed sorted key set:
/// `[object_header (4B)][key_jentries (4*k B)][zeroed val_jentries (4*k B)][key_bytes]`.
fn build_object_template(fields: &[FieldPlan<'_>]) -> Vec<u8> {
    let k = fields.len();
    let total_key_bytes: usize = fields.iter().map(|f| f.key_bytes.len()).sum();
    let mut template = Vec::with_capacity(4 + 8 * k + total_key_bytes);
    let header = OBJECT_CONTAINER_TAG | (k as u32);
    template.extend_from_slice(&header.to_be_bytes());
    for field in fields {
        template.extend_from_slice(&field.key_jentry_be);
    }
    template.resize(4 + 8 * k, 0);
    for field in fields {
        template.extend_from_slice(field.key_bytes);
    }
    template
}

/// Cold error-path fallback for a single row so error precedence and error messages match
/// the legacy implementation identically.
#[cold]
#[inline(never)]
fn fallback_single_row_error(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    keep_null: bool,
    is_scalar: bool,
    idx: usize,
    out_buf: &mut Vec<u8>,
) {
    let mut set = HashSet::new();
    let mut kvs = Vec::with_capacity(args.len() / 2);
    for i in (0..args.len()).step_by(2) {
        let k = match &args[i] {
            Value::Scalar(s) => s.as_ref(),
            Value::Column(c) => unsafe { c.index_unchecked(idx) },
        };
        if k == ScalarRef::Null {
            continue;
        }
        let v = match &args[i + 1] {
            Value::Scalar(s) => s.as_ref(),
            Value::Column(c) => unsafe { c.index_unchecked(idx) },
        };
        if v == ScalarRef::Null && !keep_null {
            continue;
        }
        let key = match k {
            ScalarRef::String(v) => v,
            _ => {
                ctx.set_output_error(is_scalar, idx, "Key must be a string value");
                return;
            }
        };
        if !set.insert(key) {
            ctx.set_output_error(is_scalar, idx, "Keys have to be unique");
            return;
        }
        let mut val = vec![];
        if let Err(err) = try_cast_scalar_to_variant(v, &ctx.func_ctx.tz, &mut val, None) {
            ctx.set_output_error(is_scalar, idx, err.message());
            return;
        }
        kvs.push((key, val));
    }
    match OwnedJsonb::build_object(kvs.iter().map(|(k, v)| (k, RawJsonb::new(&v[..])))) {
        Ok(owned_jsonb) => out_buf.extend_from_slice(owned_jsonb.as_ref()),
        Err(err) => ctx.set_output_error(is_scalar, idx, &err),
    }
}

/// Fast path for `object_construct` and `object_construct_keep_null` when all key arguments
/// are constant `Scalar::String` (or `Scalar::Null`) and non-null keys are distinct.
///
/// Returns `None` if arguments do not qualify (odd arg count, non-constant/non-string keys,
/// duplicate constant keys, or oversized key/constant value), letting the caller fall back
/// to the general path.
pub(super) fn try_object_construct_fast(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    keep_null: bool,
) -> Option<Value<AnyType>> {
    if args.len() % 2 != 0 {
        return None;
    }

    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let cap = len_opt.unwrap_or(1);

    if args.is_empty() {
        let empty = OBJECT_CONTAINER_TAG.to_be_bytes().to_vec();
        return Some(Value::Scalar(Scalar::Variant(empty)));
    }

    let mut pairs: Vec<(&str, &Value<AnyType>)> = Vec::with_capacity(args.len() / 2);
    for i in (0..args.len()).step_by(2) {
        match &args[i] {
            Value::Scalar(Scalar::String(k)) => {
                if k.len() > JENTRY_OFF_LEN_MASK as usize {
                    return None;
                }
                pairs.push((k.as_str(), &args[i + 1]));
            }
            Value::Scalar(Scalar::Null) => continue,
            _ => return None,
        }
    }

    if pairs.len() > CONTAINER_HEADER_LEN_MASK as usize {
        return None;
    }

    // Sort once per block by UTF-8 byte order (identical to `BTreeMap<&str, _>`).
    pairs.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
        // Duplicate constant keys: fall back to general path for exact error / !keep_null semantics.
        return None;
    }

    let mut scratch = Vec::new();
    let mut fields: Vec<FieldPlan<'_>> = Vec::with_capacity(pairs.len());
    for (key, val_arg) in pairs {
        let key_bytes = key.as_bytes();
        let key_jentry_be = (STRING_TAG | (key_bytes.len() as u32)).to_be_bytes();

        match val_arg {
            Value::Scalar(scalar) => {
                if matches!(scalar, Scalar::Null) {
                    if !keep_null {
                        continue;
                    }
                    fields.push(FieldPlan {
                        key_bytes,
                        key_jentry_be,
                        encoder: ColumnEncoder {
                            validity: None,
                            source: FieldSource::AlwaysNull,
                        },
                    });
                } else {
                    scratch.clear();
                    try_cast_scalar_to_variant(
                        scalar.as_ref(),
                        &ctx.func_ctx.tz,
                        &mut scratch,
                        None,
                    )
                    .ok()?;
                    let mut payload = Vec::new();
                    let jentry = append_raw_variant_member(&mut payload, &scratch).ok()?;
                    fields.push(FieldPlan {
                        key_bytes,
                        key_jentry_be,
                        encoder: ColumnEncoder {
                            validity: None,
                            source: FieldSource::Const { jentry, payload },
                        },
                    });
                }
            }
            Value::Column(col) => {
                let encoder = ColumnEncoder::from_column(col, 0);
                if matches!(encoder.source, FieldSource::AlwaysNull) && !keep_null {
                    continue;
                }
                fields.push(FieldPlan {
                    key_bytes,
                    key_jentry_be,
                    encoder,
                });
            }
        }
    }

    // All pairs eliminated (e.g. all keys null or all values null with !keep_null).
    if fields.is_empty() {
        let empty_obj = OBJECT_CONTAINER_TAG.to_be_bytes();
        let mut builder = BinaryColumnBuilder::with_capacity(cap, cap * 4);
        for _ in 0..cap {
            builder.put_slice(&empty_obj);
            builder.commit_row();
        }
        return Some(match len_opt {
            Some(_) => Value::Column(Column::Variant(builder.build())),
            None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
        });
    }

    let template = build_object_template(&fields);
    let val_jentry_rel = 4 + 4 * fields.len();

    let mut est_bytes = cap.saturating_mul(template.len());
    for field in &fields {
        est_bytes = est_bytes.saturating_add(field.encoder.estimated_payload_bytes(cap));
    }
    let mut builder = BinaryColumnBuilder::with_capacity(cap, est_bytes.min(MAX_PREALLOC_BYTES));

    let tz = ctx.func_ctx.tz;
    let is_scalar = len_opt.is_none();
    let all_present = keep_null || fields.iter().all(|f| !f.encoder.maybe_null());

    if all_present {
        for idx in 0..cap {
            let row_start = builder.data.len();
            builder.data.extend_from_slice(&template);
            let mut val_jentry_pos = row_start + val_jentry_rel;
            let mut ok = true;
            for field in &fields {
                match field.encoder.write_member_keep_null(
                    idx,
                    &tz,
                    &mut builder.data,
                    &mut scratch,
                ) {
                    Ok(jentry) => {
                        builder.data[val_jentry_pos..val_jentry_pos + 4]
                            .copy_from_slice(&jentry.to_be_bytes());
                        val_jentry_pos += 4;
                    }
                    Err(()) => {
                        ok = false;
                        break;
                    }
                }
            }
            if !ok {
                builder.data.truncate(row_start);
                fallback_single_row_error(args, ctx, keep_null, is_scalar, idx, &mut builder.data);
            }
            builder.commit_row();
        }
    } else if fields.len() <= 64 {
        let all_mask = if fields.len() == 64 {
            u64::MAX
        } else {
            (1u64 << fields.len()) - 1
        };
        let empty_obj = OBJECT_CONTAINER_TAG.to_be_bytes();

        for idx in 0..cap {
            let mut present_mask = 0u64;
            for (bit, field) in fields.iter().enumerate() {
                if !field.encoder.is_null_at(idx) {
                    present_mask |= 1u64 << bit;
                }
            }
            let row_start = builder.data.len();
            if present_mask == all_mask {
                builder.data.extend_from_slice(&template);
                let mut val_jentry_pos = row_start + val_jentry_rel;
                let mut ok = true;
                for field in &fields {
                    match field.encoder.write_non_null_member(
                        idx,
                        &tz,
                        &mut builder.data,
                        &mut scratch,
                    ) {
                        Ok(jentry) => {
                            builder.data[val_jentry_pos..val_jentry_pos + 4]
                                .copy_from_slice(&jentry.to_be_bytes());
                            val_jentry_pos += 4;
                        }
                        Err(()) => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    builder.data.truncate(row_start);
                    fallback_single_row_error(
                        args,
                        ctx,
                        keep_null,
                        is_scalar,
                        idx,
                        &mut builder.data,
                    );
                }
            } else if present_mask == 0 {
                builder.data.extend_from_slice(&empty_obj);
            } else {
                let count = present_mask.count_ones() as usize;
                let header = OBJECT_CONTAINER_TAG | (count as u32);
                builder.data.extend_from_slice(&header.to_be_bytes());
                let mut m = present_mask;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    builder.data.extend_from_slice(&fields[bit].key_jentry_be);
                }
                let mut val_jentry_pos = builder.data.len();
                builder.data.resize(val_jentry_pos + 4 * count, 0);
                let mut m = present_mask;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    builder.data.extend_from_slice(fields[bit].key_bytes);
                }
                let mut ok = true;
                let mut m = present_mask;
                while m != 0 {
                    let bit = m.trailing_zeros() as usize;
                    m &= m - 1;
                    match fields[bit].encoder.write_non_null_member(
                        idx,
                        &tz,
                        &mut builder.data,
                        &mut scratch,
                    ) {
                        Ok(jentry) => {
                            builder.data[val_jentry_pos..val_jentry_pos + 4]
                                .copy_from_slice(&jentry.to_be_bytes());
                            val_jentry_pos += 4;
                        }
                        Err(()) => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    builder.data.truncate(row_start);
                    fallback_single_row_error(
                        args,
                        ctx,
                        keep_null,
                        is_scalar,
                        idx,
                        &mut builder.data,
                    );
                }
            }
            builder.commit_row();
        }
    } else {
        let mut present_indices = Vec::with_capacity(fields.len());
        let empty_obj = OBJECT_CONTAINER_TAG.to_be_bytes();

        for idx in 0..cap {
            present_indices.clear();
            for (i, field) in fields.iter().enumerate() {
                if !field.encoder.is_null_at(idx) {
                    present_indices.push(i);
                }
            }
            let row_start = builder.data.len();
            if present_indices.len() == fields.len() {
                builder.data.extend_from_slice(&template);
                let mut val_jentry_pos = row_start + val_jentry_rel;
                let mut ok = true;
                for field in &fields {
                    match field.encoder.write_non_null_member(
                        idx,
                        &tz,
                        &mut builder.data,
                        &mut scratch,
                    ) {
                        Ok(jentry) => {
                            builder.data[val_jentry_pos..val_jentry_pos + 4]
                                .copy_from_slice(&jentry.to_be_bytes());
                            val_jentry_pos += 4;
                        }
                        Err(()) => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    builder.data.truncate(row_start);
                    fallback_single_row_error(
                        args,
                        ctx,
                        keep_null,
                        is_scalar,
                        idx,
                        &mut builder.data,
                    );
                }
            } else if present_indices.is_empty() {
                builder.data.extend_from_slice(&empty_obj);
            } else {
                let count = present_indices.len();
                let header = OBJECT_CONTAINER_TAG | (count as u32);
                builder.data.extend_from_slice(&header.to_be_bytes());
                for &i in &present_indices {
                    builder.data.extend_from_slice(&fields[i].key_jentry_be);
                }
                let mut val_jentry_pos = builder.data.len();
                builder.data.resize(val_jentry_pos + 4 * count, 0);
                for &i in &present_indices {
                    builder.data.extend_from_slice(fields[i].key_bytes);
                }
                let mut ok = true;
                for &i in &present_indices {
                    match fields[i].encoder.write_non_null_member(
                        idx,
                        &tz,
                        &mut builder.data,
                        &mut scratch,
                    ) {
                        Ok(jentry) => {
                            builder.data[val_jentry_pos..val_jentry_pos + 4]
                                .copy_from_slice(&jentry.to_be_bytes());
                            val_jentry_pos += 4;
                        }
                        Err(()) => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    builder.data.truncate(row_start);
                    fallback_single_row_error(
                        args,
                        ctx,
                        keep_null,
                        is_scalar,
                        idx,
                        &mut builder.data,
                    );
                }
            }
            builder.commit_row();
        }
    }

    Some(match len_opt {
        Some(_) => Value::Column(Column::Variant(builder.build())),
        None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
    })
}

// ============================================================================
// Direct Zero-Allocation JSONB Field Extraction & Hoisted JSONPath/KeyPath Fast Paths
// ============================================================================

/// Extracts a single object field by exact key bytes from raw JSONB bytes without allocating.
#[inline]
fn extract_object_field_raw<'a>(raw: &'a [u8], key: &[u8]) -> Result<Option<(u32, &'a [u8])>, ()> {
    let (header_type, length) = validate_header(raw)?;
    if header_type != OBJECT_CONTAINER_TAG || length == 0 {
        return Ok(None);
    }

    let mut index = 0usize;
    let mut jentry_offset = 4usize;
    let mut item_offset = 4usize.saturating_add(8usize.saturating_mul(length));
    let mut key_matched = false;
    let name_len = key.len();

    while index < length {
        let key_jentry = read_be_u32(raw, jentry_offset)?;
        let (type_code, key_len) = decode_jentry_checked(key_jentry)?;
        if type_code != STRING_TAG {
            return Err(());
        }
        index += 1;
        jentry_offset += 4;
        let key_start = item_offset;
        item_offset = item_offset.saturating_add(key_len);
        if key_len == name_len {
            let key_data = raw.get(key_start..item_offset).ok_or(())?;
            if key_data == key {
                key_matched = true;
                break;
            }
        }
    }

    if !key_matched {
        return Ok(None);
    }

    let val_index = index - 1;
    let target = length + val_index;
    while index < target {
        let jentry = read_be_u32(raw, jentry_offset)?;
        let (_, len) = decode_jentry_checked(jentry)?;
        index += 1;
        jentry_offset += 4;
        item_offset = item_offset.saturating_add(len);
    }

    let value_jentry = read_be_u32(raw, jentry_offset)?;
    let (type_code, value_len) = decode_jentry_checked(value_jentry)?;
    let value_end = item_offset.saturating_add(value_len);
    let value_data = raw.get(item_offset..value_end).ok_or(())?;

    match type_code {
        NULL_TAG | FALSE_TAG | TRUE_TAG => Ok(Some((type_code, &[]))),
        STRING_TAG => {
            if std::str::from_utf8(value_data).is_err() {
                return Err(());
            }
            Ok(Some((STRING_TAG | (value_len as u32), value_data)))
        }
        NUMBER_TAG | EXTENSION_TAG => Ok(Some((type_code | (value_len as u32), value_data))),
        CONTAINER_TAG => Ok(Some((CONTAINER_TAG, value_data))),
        _ => Err(()),
    }
}

/// Extracts a single array element by signed index (supporting negative indexing) directly
/// from raw JSONB bytes without allocating.
#[inline]
fn extract_array_elem_raw(raw: &[u8], idx: i32) -> Result<Option<(u32, &[u8])>, ()> {
    let (header_type, length) = validate_header(raw)?;
    if header_type != ARRAY_CONTAINER_TAG || length == 0 {
        return Ok(None);
    }
    let len_i64 = length as i64;
    let idx_i64 = idx as i64;
    if idx_i64 >= len_i64 || len_i64 + idx_i64 < 0 {
        return Ok(None);
    }
    let pos = if idx_i64 >= 0 {
        idx_i64 as usize
    } else {
        (len_i64 + idx_i64) as usize
    };

    let mut jentry_offset = 4usize;
    let mut item_offset = 4usize.saturating_add(4usize.saturating_mul(length));
    for _ in 0..pos {
        let jentry = read_be_u32(raw, jentry_offset)?;
        let (_, len) = decode_jentry_checked(jentry)?;
        jentry_offset += 4;
        item_offset = item_offset.saturating_add(len);
    }

    let value_jentry = read_be_u32(raw, jentry_offset)?;
    let (type_code, value_len) = decode_jentry_checked(value_jentry)?;
    let value_end = item_offset.saturating_add(value_len);
    let value_data = raw.get(item_offset..value_end).ok_or(())?;

    match type_code {
        NULL_TAG | FALSE_TAG | TRUE_TAG => Ok(Some((type_code, &[]))),
        STRING_TAG => {
            if std::str::from_utf8(value_data).is_err() {
                return Err(());
            }
            Ok(Some((STRING_TAG | (value_len as u32), value_data)))
        }
        NUMBER_TAG | EXTENSION_TAG => Ok(Some((type_code | (value_len as u32), value_data))),
        CONTAINER_TAG => Ok(Some((CONTAINER_TAG, value_data))),
        _ => Err(()),
    }
}

enum CompiledKeyStep<'a> {
    Name(&'a [u8]),
    Index { idx: i32, as_str: String },
}

enum ExtractedJsonb<'a> {
    RawDoc(&'a [u8]),
    Container(&'a [u8]),
    Scalar(u32, &'a [u8]),
}

#[inline]
fn extract_keypath_raw<'a>(
    raw: &'a [u8],
    steps: &[CompiledKeyStep<'_>],
) -> Result<Option<ExtractedJsonb<'a>>, ()> {
    if steps.is_empty() {
        return Ok(Some(ExtractedJsonb::RawDoc(raw)));
    }
    let mut cur = raw;
    let last = steps.len() - 1;
    for (i, step) in steps.iter().enumerate() {
        let (header_type, _) = validate_header(cur)?;
        let found = match header_type {
            OBJECT_CONTAINER_TAG => {
                let key_bytes = match step {
                    CompiledKeyStep::Name(b) => *b,
                    CompiledKeyStep::Index { as_str, .. } => as_str.as_bytes(),
                };
                extract_object_field_raw(cur, key_bytes)?
            }
            ARRAY_CONTAINER_TAG => match step {
                CompiledKeyStep::Index { idx, .. } => extract_array_elem_raw(cur, *idx)?,
                CompiledKeyStep::Name(_) => return Ok(None),
            },
            _ => return Ok(None),
        };
        match found {
            None => return Ok(None),
            Some((jentry, payload)) => {
                if i < last {
                    if jentry == CONTAINER_TAG {
                        cur = payload;
                    } else {
                        return Ok(None);
                    }
                } else if jentry == CONTAINER_TAG {
                    return Ok(Some(ExtractedJsonb::Container(payload)));
                } else {
                    return Ok(Some(ExtractedJsonb::Scalar(jentry, payload)));
                }
            }
        }
    }
    Ok(None)
}

#[inline]
fn write_extracted_to_string_builder(
    extracted: ExtractedJsonb<'_>,
    str_builder: &mut StringColumnBuilder,
    validity: &mut MutableBitmap,
    scratch: &mut Vec<u8>,
) {
    match extracted {
        ExtractedJsonb::Scalar(NULL_TAG, _) => {
            validity.push(false);
        }
        ExtractedJsonb::Scalar(jentry, payload) if (jentry & JENTRY_TYPE_MASK) == STRING_TAG => {
            str_builder.put_slice(payload);
            validity.push(true);
        }
        ExtractedJsonb::Scalar(jentry, payload) => {
            scratch.clear();
            scratch.extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
            scratch.extend_from_slice(&jentry.to_be_bytes());
            if !payload.is_empty() {
                scratch.extend_from_slice(payload);
            }
            let raw = RawJsonb::new(scratch);
            str_builder.put_str(&raw.to_string());
            validity.push(true);
        }
        ExtractedJsonb::Container(payload) | ExtractedJsonb::RawDoc(payload) => {
            let raw = RawJsonb::new(payload);
            if raw.is_null().unwrap_or_default() {
                validity.push(false);
            } else if let Ok(Some(s)) = raw.as_str() {
                str_builder.put_str(&s);
                validity.push(true);
            } else {
                str_builder.put_str(&raw.to_string());
                validity.push(true);
            }
        }
    }
}

#[inline]
fn write_extracted_to_variant_builder(
    extracted: ExtractedJsonb<'_>,
    var_builder: &mut BinaryColumnBuilder,
    validity: &mut MutableBitmap,
) {
    match extracted {
        ExtractedJsonb::Container(payload) | ExtractedJsonb::RawDoc(payload) => {
            var_builder.put_slice(payload);
            validity.push(true);
        }
        ExtractedJsonb::Scalar(jentry, payload) => {
            var_builder
                .data
                .extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
            var_builder.data.extend_from_slice(&jentry.to_be_bytes());
            if !payload.is_empty() {
                var_builder.data.extend_from_slice(payload);
            }
            validity.push(true);
        }
    }
}

/// Zero-allocation fast path for `get_by_keypath` / `get_by_keypath_string` (which SQL
/// subscript syntax `v['a']['b']` and `v['a'][0]` bind to) when `args[1]` is a constant
/// scalar keypath and `args[0]` is a `Variant` or `Nullable<Variant>` column or scalar.
pub(super) fn try_get_by_keypath_fast(
    args: &[Value<AnyType>],
    _ctx: &mut EvalContext,
    string_res: bool,
) -> Option<Value<AnyType>> {
    let Value::Scalar(Scalar::String(path_str)) = &args[1] else {
        return None;
    };
    let Ok(key_paths) = parse_key_paths(path_str.as_bytes()) else {
        // Let legacy handle keypath parse error reporting identically.
        return None;
    };

    let (var_col, var_validity, len_opt): (Option<&BinaryColumn>, Option<&Bitmap>, Option<usize>) =
        match &args[0] {
            Value::Column(Column::Variant(c)) => (Some(c), None, Some(c.len())),
            Value::Column(Column::Nullable(nc)) => match nc.column() {
                Column::Variant(c) => {
                    let bm = nc.validity();
                    let validity = if bm.null_count() == 0 { None } else { Some(bm) };
                    (Some(c), validity, Some(c.len()))
                }
                _ => return None,
            },
            Value::Scalar(Scalar::Variant(_)) => (None, None, None),
            _ => return None,
        };

    let steps: Vec<CompiledKeyStep<'_>> = key_paths
        .paths
        .iter()
        .map(|kp| match kp {
            KeyPath::Name(s) | KeyPath::QuotedName(s) => CompiledKeyStep::Name(s.as_bytes()),
            KeyPath::Index(idx) => CompiledKeyStep::Index {
                idx: *idx,
                as_str: idx.to_string(),
            },
        })
        .collect();

    let len = len_opt.unwrap_or(1);
    let mut validity = MutableBitmap::with_capacity(len);
    let mut scratch = Vec::new();

    if string_res {
        let mut str_builder = StringColumnBuilder::with_capacity(len);
        for idx in 0..len {
            if let Some(bm) = var_validity
                && !bm.get_bit(idx)
            {
                validity.push(false);
                str_builder.commit_row();
                continue;
            }
            let raw = match var_col {
                Some(c) => unsafe { c.index_unchecked(idx) },
                None => {
                    let Value::Scalar(Scalar::Variant(v)) = &args[0] else {
                        unreachable!()
                    };
                    v.as_slice()
                }
            };
            match extract_keypath_raw(raw, &steps) {
                Ok(Some(extracted)) => {
                    write_extracted_to_string_builder(
                        extracted,
                        &mut str_builder,
                        &mut validity,
                        &mut scratch,
                    );
                }
                Ok(None) => validity.push(false),
                Err(()) => match RawJsonb::new(raw).get_by_keypath(key_paths.paths.iter()) {
                    Ok(Some(res)) => {
                        let raw_jsonb = res.as_raw();
                        if raw_jsonb.is_null().unwrap_or_default() {
                            validity.push(false);
                        } else if let Ok(Some(s)) = raw_jsonb.as_str() {
                            str_builder.put_str(&s);
                            validity.push(true);
                        } else {
                            str_builder.put_str(&raw_jsonb.to_string());
                            validity.push(true);
                        }
                    }
                    _ => validity.push(false),
                },
            }
            str_builder.commit_row();
        }
        let builder = ColumnBuilder::Nullable(Box::new(NullableColumnBuilder {
            builder: ColumnBuilder::String(str_builder),
            validity,
        }));
        Some(match len_opt {
            Some(_) => Value::Column(builder.build()),
            None => Value::Scalar(builder.build_scalar()),
        })
    } else {
        let mut var_builder = BinaryColumnBuilder::with_capacity(len, len.saturating_mul(32));
        for idx in 0..len {
            if let Some(bm) = var_validity
                && !bm.get_bit(idx)
            {
                validity.push(false);
                var_builder.commit_row();
                continue;
            }
            let raw = match var_col {
                Some(c) => unsafe { c.index_unchecked(idx) },
                None => {
                    let Value::Scalar(Scalar::Variant(v)) = &args[0] else {
                        unreachable!()
                    };
                    v.as_slice()
                }
            };
            match extract_keypath_raw(raw, &steps) {
                Ok(Some(extracted)) => {
                    write_extracted_to_variant_builder(extracted, &mut var_builder, &mut validity);
                }
                Ok(None) => validity.push(false),
                Err(()) => match RawJsonb::new(raw).get_by_keypath(key_paths.paths.iter()) {
                    Ok(Some(res)) => {
                        var_builder.put_slice(res.as_ref());
                        validity.push(true);
                    }
                    _ => validity.push(false),
                },
            }
            var_builder.commit_row();
        }
        let builder = ColumnBuilder::Nullable(Box::new(NullableColumnBuilder {
            builder: ColumnBuilder::Variant(var_builder),
            validity,
        }));
        Some(match len_opt {
            Some(_) => Value::Column(builder.build()),
            None => Value::Scalar(builder.build_scalar()),
        })
    }
}

/// Traverses a non-empty chain of object keys (`a`, `a.b`, `a:b`, `$.a.b`) and writes the
/// resulting JSONB value directly into `output` with zero heap allocations.
#[inline]
fn extract_field_chain_into(
    raw: &[u8],
    steps: &[&[u8]],
    output: &mut NullableColumnBuilder<VariantType>,
) -> Result<(), ()> {
    let mut cur = raw;
    let last = steps.len() - 1;
    for (i, &key) in steps.iter().enumerate() {
        match extract_object_field_raw(cur, key)? {
            None => {
                output.push_null();
                return Ok(());
            }
            Some((jentry, payload)) => {
                if i < last {
                    if jentry == CONTAINER_TAG {
                        cur = payload;
                    } else {
                        output.push_null();
                        return Ok(());
                    }
                } else if jentry == CONTAINER_TAG {
                    output.push(payload);
                    return Ok(());
                } else {
                    output
                        .builder
                        .data
                        .extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
                    output.builder.data.extend_from_slice(&jentry.to_be_bytes());
                    if !payload.is_empty() {
                        output.builder.data.extend_from_slice(payload);
                    }
                    output.builder.commit_row();
                    output.validity.push(true);
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

/// If `json_path` is a deterministic chain of object field lookups (optional leading `$`
/// followed by 1+ `DotField` / `ColonField` / `ObjectField`), returns the key byte slices.
fn extract_simple_field_chain<'a>(json_path: &'a JsonPath<'a>) -> Option<Vec<&'a [u8]>> {
    let slice = match json_path.paths.as_slice() {
        [Path::Root, rest @ ..] => rest,
        other => other,
    };
    if slice.is_empty() {
        return None;
    }
    let mut steps = Vec::with_capacity(slice.len());
    for p in slice {
        match p {
            Path::DotField(name) | Path::ColonField(name) | Path::ObjectField(name) => {
                steps.push(name.as_bytes());
            }
            _ => return None,
        }
    }
    Some(steps)
}

#[cold]
#[inline(never)]
fn push_select_value_result(
    v: &[u8],
    json_path: &JsonPath<'_>,
    output: &mut NullableColumnBuilder<VariantType>,
    ctx: &mut EvalContext,
    input_all_scalars: bool,
    index: usize,
) {
    match RawJsonb::new(v)
        .select_value_by_path(json_path)
        .map_err(|err| format!("Select json path failed err: {}", err))
    {
        Ok(Some(owned_jsonb)) => output.push(owned_jsonb.as_ref()),
        Ok(None) => output.push_null(),
        Err(err) => {
            output.push_null();
            ctx.set_output_error(input_all_scalars, index, err);
        }
    }
}

/// Vectorized `get_path(variant, path)` that:
/// 1. Hoists `parse_json_path` once per block when `path` is a constant scalar.
/// 2. Uses zero-allocation direct JSONB key-chain traversal for deterministic object paths.
/// 3. Preserves exact `PartialEvalPolicy::SkipInactiveRows` and error semantics.
pub(super) fn get_path_fast(
    arg1: Value<VariantType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<VariantType>> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
    let input_all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
    let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };
    let mut output = NullableType::<VariantType>::create_builder(process_rows, ctx.generics);

    if let Value::Scalar(path_str) = &arg2 {
        match parse_json_path(path_str.as_bytes()) {
            Ok(json_path) => {
                if let Some(steps) = extract_simple_field_chain(&json_path) {
                    for index in 0..process_rows {
                        if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
                            output.push_null();
                            continue;
                        }
                        let v = unsafe { arg1.index_unchecked(index) };
                        if extract_field_chain_into(v, &steps, &mut output).is_err() {
                            push_select_value_result(
                                v,
                                &json_path,
                                &mut output,
                                ctx,
                                input_all_scalars,
                                index,
                            );
                        }
                    }
                } else {
                    for index in 0..process_rows {
                        if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
                            output.push_null();
                            continue;
                        }
                        let v = unsafe { arg1.index_unchecked(index) };
                        push_select_value_result(
                            v,
                            &json_path,
                            &mut output,
                            ctx,
                            input_all_scalars,
                            index,
                        );
                    }
                }
            }
            Err(_) => {
                let err_msg = format!("Invalid JSON Path '{}'", error_value(path_str.as_str()));
                for index in 0..process_rows {
                    output.push_null();
                    if is_active_row(active_rows.as_ref(), input_all_scalars, index) {
                        ctx.set_output_error(input_all_scalars, index, &err_msg);
                    }
                }
            }
        }
    } else {
        for index in 0..process_rows {
            if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
                output.push_null();
                continue;
            }
            let v = unsafe { arg1.index_unchecked(index) };
            let path = unsafe { arg2.index_unchecked(index) };
            match parse_json_path(path.as_bytes()) {
                Ok(json_path) => {
                    if let Some(steps) = extract_simple_field_chain(&json_path) {
                        if extract_field_chain_into(v, &steps, &mut output).is_err() {
                            push_select_value_result(
                                v,
                                &json_path,
                                &mut output,
                                ctx,
                                input_all_scalars,
                                index,
                            );
                        }
                    } else {
                        push_select_value_result(
                            v,
                            &json_path,
                            &mut output,
                            ctx,
                            input_all_scalars,
                            index,
                        );
                    }
                }
                Err(_) => {
                    output.push_null();
                    ctx.set_output_error(
                        input_all_scalars,
                        index,
                        format!("Invalid JSON Path '{}'", error_value(path)),
                    );
                }
            }
        }
    }

    if input_all_scalars {
        Value::Scalar(NullableType::<VariantType>::build_scalar(output))
    } else {
        Value::Column(NullableType::<VariantType>::build_column(output))
    }
}

/// Zero-allocation vectorized `get(variant, name)` writing directly into `NullableColumnBuilder`.
pub(super) fn get_by_name_fast(
    arg1: Value<VariantType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<VariantType>> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
    let input_all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
    let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };
    let mut output = NullableType::<VariantType>::create_builder(process_rows, ctx.generics);

    for index in 0..process_rows {
        if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
            output.push_null();
            continue;
        }
        let val = unsafe { arg1.index_unchecked(index) };
        let name = unsafe { arg2.index_unchecked(index) };
        if extract_field_chain_into(val, &[name.as_bytes()], &mut output).is_err() {
            match RawJsonb::new(val).get_by_name(name, false) {
                Ok(Some(v)) => output.push(v.as_ref()),
                Ok(None) => output.push_null(),
                Err(err) => {
                    output.push_null();
                    ctx.set_output_error(input_all_scalars, index, err.to_string());
                }
            }
        }
    }

    if input_all_scalars {
        Value::Scalar(NullableType::<VariantType>::build_scalar(output))
    } else {
        Value::Column(NullableType::<VariantType>::build_column(output))
    }
}

/// Hoisted `JsonPath` parsing for `json_path_query_array(variant, path)`.
pub(super) fn json_path_query_array_fast(
    arg1: Value<VariantType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<VariantType>> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
    let input_all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
    let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };
    let mut output = NullableType::<VariantType>::create_builder(process_rows, ctx.generics);

    let scalar_path = arg2.as_scalar().map(|path| {
        parse_json_path(path.as_bytes())
            .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path.as_str())))
    });

    for index in 0..process_rows {
        if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
            output.push_null();
            continue;
        }
        let v = unsafe { arg1.index_unchecked(index) };
        let result = match &scalar_path {
            Some(Ok(json_path)) => RawJsonb::new(v)
                .select_array_by_path(json_path)
                .map_err(|err| format!("Select json path array failed err: {}", err)),
            Some(Err(err)) => Err(err.clone()),
            None => {
                let path = unsafe { arg2.index_unchecked(index) };
                parse_json_path(path.as_bytes())
                    .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))
                    .and_then(|json_path| {
                        RawJsonb::new(v)
                            .select_array_by_path(&json_path)
                            .map_err(|err| format!("Select json path array failed err: {}", err))
                    })
            }
        };
        match result {
            Ok(owned_jsonb) => output.push(owned_jsonb.as_ref()),
            Err(err) => {
                output.push_null();
                ctx.set_output_error(input_all_scalars, index, err);
            }
        }
    }

    if input_all_scalars {
        Value::Scalar(NullableType::<VariantType>::build_scalar(output))
    } else {
        Value::Column(NullableType::<VariantType>::build_column(output))
    }
}

/// Hoisted `JsonPath` parsing for `json_path_query_first(variant, path)`.
pub(super) fn json_path_query_first_fast(
    arg1: Value<VariantType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<VariantType>> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
    let input_all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
    let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };
    let mut output = NullableType::<VariantType>::create_builder(process_rows, ctx.generics);

    let scalar_path = arg2.as_scalar().map(|path| {
        parse_json_path(path.as_bytes())
            .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path.as_str())))
    });

    for index in 0..process_rows {
        if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
            output.push_null();
            continue;
        }
        let v = unsafe { arg1.index_unchecked(index) };
        let result = match &scalar_path {
            Some(Ok(json_path)) => RawJsonb::new(v)
                .select_first_by_path(json_path)
                .map_err(|err| format!("Select json path first failed err: {}", err)),
            Some(Err(err)) => Err(err.clone()),
            None => {
                let path = unsafe { arg2.index_unchecked(index) };
                parse_json_path(path.as_bytes())
                    .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))
                    .and_then(|json_path| {
                        RawJsonb::new(v)
                            .select_first_by_path(&json_path)
                            .map_err(|err| format!("Select json path first failed err: {}", err))
                    })
            }
        };
        match result {
            Ok(Some(owned_jsonb)) => output.push(owned_jsonb.as_ref()),
            Ok(None) => output.push_null(),
            Err(err) => {
                output.push_null();
                ctx.set_output_error(input_all_scalars, index, err);
            }
        }
    }

    if input_all_scalars {
        Value::Scalar(NullableType::<VariantType>::build_scalar(output))
    } else {
        Value::Column(NullableType::<VariantType>::build_column(output))
    }
}

/// Hoisted `JsonPath` parsing for `json_extract_path_text(json_str, path)`.
pub(super) fn json_extract_path_text_fast(
    arg1: Value<StringType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<StringType>> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
    let input_all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
    let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };
    let mut output = NullableType::<StringType>::create_builder(process_rows, ctx.generics);

    let scalar_path = arg2.as_scalar().map(|path| {
        parse_json_path(path.as_bytes())
            .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path.as_str())))
    });

    for index in 0..process_rows {
        if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
            output.push_null();
            continue;
        }
        let s = unsafe { arg1.index_unchecked(index) };
        let result = parse_owned_jsonb(s.as_bytes())
            .map_err(|err| err.to_string())
            .and_then(|owned_jsonb| match &scalar_path {
                Some(Ok(json_path)) => owned_jsonb
                    .as_raw()
                    .select_value_by_path(json_path)
                    .map_err(|err| format!("Select json path text failed err: {}", err)),
                Some(Err(err)) => Err(err.clone()),
                None => {
                    let path = unsafe { arg2.index_unchecked(index) };
                    let json_path = parse_json_path(path.as_bytes())
                        .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))?;
                    owned_jsonb
                        .as_raw()
                        .select_value_by_path(&json_path)
                        .map_err(|err| format!("Select json path text failed err: {}", err))
                }
            });
        match result {
            Ok(Some(v)) => {
                let raw_jsonb = v.as_raw();
                if let Ok(Some(s)) = raw_jsonb.as_str() {
                    output.push(&s);
                } else if raw_jsonb.is_null().unwrap_or_default() {
                    output.push_null();
                } else {
                    output.push(&raw_jsonb.to_string());
                }
            }
            Ok(None) => output.push_null(),
            Err(err) => {
                output.push_null();
                ctx.set_output_error(input_all_scalars, index, err);
            }
        }
    }

    if input_all_scalars {
        Value::Scalar(NullableType::<StringType>::build_scalar(output))
    } else {
        Value::Column(NullableType::<StringType>::build_column(output))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use databend_common_column::bitmap::Bitmap;
    use databend_common_column::buffer::Buffer;
    use databend_common_column::types::months_days_micros;
    use databend_common_column::types::timestamp_tz;
    use databend_common_expression::DataBlock;
    use databend_common_expression::EvalContext;
    use databend_common_expression::Evaluator;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::Value;
    use databend_common_expression::types::AnyType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::GenericMap;
    use databend_common_expression::types::NarrowBuffer;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::types::array::ArrayColumn;
    use databend_common_expression::types::binary::BinaryColumn;
    use databend_common_expression::types::decimal::DecimalColumn;
    use databend_common_expression::types::decimal::DecimalSize;
    use databend_common_expression::types::decimal::i256 as ExprI256;
    use databend_common_expression::types::nullable::NullableColumn;
    use databend_common_expression::types::number::F32;
    use databend_common_expression::types::number::F64;
    use databend_common_expression::types::number::NumberColumn;
    use databend_common_expression::types::string::StringColumn;

    use super::*;
    use crate::scalars::variant::object_construct_impl_legacy;

    fn make_generics(args: &[Value<AnyType>]) -> Vec<DataType> {
        args.iter()
            .map(|a| match a {
                Value::Column(c) => c.data_type(),
                Value::Scalar(s) => match s {
                    Scalar::Null => DataType::Null,
                    Scalar::String(_) => DataType::String,
                    Scalar::Boolean(_) => DataType::Boolean,
                    Scalar::Number(n) => DataType::Number(n.data_type()),
                    Scalar::Variant(_) => DataType::Variant,
                    Scalar::EmptyArray => DataType::EmptyArray,
                    Scalar::EmptyMap => DataType::EmptyMap,
                    other => panic!("unsupported test scalar: {other:?}"),
                },
            })
            .collect()
    }

    fn make_eval_ctx<'a>(
        generics: &'a GenericMap,
        func_ctx: &'a FunctionContext,
        num_rows: usize,
        validity: Option<Bitmap>,
    ) -> EvalContext<'a> {
        EvalContext {
            generics,
            num_rows,
            func_ctx,
            validity,
            errors: None,
            suppress_error: false,
            strict_eval: false,
        }
    }

    fn assert_object_construct_eq_legacy(args: &[Value<AnyType>], keep_null: bool) {
        let generics = make_generics(args);
        let func_ctx = FunctionContext::default();
        let num_rows = args
            .iter()
            .find_map(|a| match a {
                Value::Column(c) => Some(c.len()),
                _ => None,
            })
            .unwrap_or(1);

        let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, num_rows, None);
        let fast = try_object_construct_fast(args, &mut fast_ctx, keep_null)
            .unwrap_or_else(|| object_construct_impl_legacy(args, &mut fast_ctx, keep_null));

        let mut legacy_ctx = make_eval_ctx(&generics, &func_ctx, num_rows, None);
        let legacy = object_construct_impl_legacy(args, &mut legacy_ctx, keep_null);

        assert_eq!(
            fast_ctx.errors, legacy_ctx.errors,
            "error mismatch (keep_null={keep_null})"
        );
        match (&fast, &legacy) {
            (Value::Scalar(Scalar::Variant(f)), Value::Scalar(Scalar::Variant(l))) => {
                assert_eq!(f, l, "scalar JSONB byte mismatch (keep_null={keep_null})");
            }
            (Value::Column(Column::Variant(f)), Value::Column(Column::Variant(l))) => {
                assert_eq!(f.len(), l.len());
                for row in 0..f.len() {
                    assert_eq!(
                        f.index(row),
                        l.index(row),
                        "column JSONB byte mismatch at row {row} (keep_null={keep_null})"
                    );
                }
            }
            _ => panic!("value kind mismatch: fast={fast:?}, legacy={legacy:?}"),
        }
    }

    fn parse_variant_col(jsons: &[&str]) -> BinaryColumn {
        let mut builder = BinaryColumnBuilder::with_capacity(jsons.len(), jsons.len() * 32);
        for s in jsons {
            let owned = parse_owned_jsonb(s.as_bytes()).unwrap();
            builder.put_slice(owned.as_ref());
            builder.commit_row();
        }
        builder.build()
    }

    #[test]
    fn test_object_construct_all_types_byte_exact() {
        let var_col = Column::Variant(parse_variant_col(&[
            "null",
            "true",
            "\"hello\"",
            "{\"nested\":[1,2,3]}",
        ]));
        let str_col = Column::String(StringColumn::from_slice(["", "abc", "世界", "x\0y"]));
        let bool_col = Column::Boolean(Bitmap::from([true, false, true, false]));
        let i8_col = Column::Number(NumberColumn::Int8(Buffer::from(vec![
            0,
            1,
            i8::MIN,
            i8::MAX,
        ])));
        let i16_col = Column::Number(NumberColumn::Int16(Buffer::from(vec![
            0,
            -1,
            i16::MIN,
            i16::MAX,
        ])));
        let i32_col = Column::Number(NumberColumn::Int32(Buffer::from(vec![
            0,
            42,
            i32::MIN,
            i32::MAX,
        ])));
        let i64_col = Column::Number(NumberColumn::Int64(Buffer::from(vec![
            0,
            -100000,
            i64::MIN,
            i64::MAX,
        ])));
        let u8_col = Column::Number(NumberColumn::UInt8(Buffer::from(vec![0, 1, 127, u8::MAX])));
        let u16_col = Column::Number(NumberColumn::UInt16(Buffer::from(vec![
            0,
            256,
            1000,
            u16::MAX,
        ])));
        let u32_col = Column::Number(NumberColumn::UInt32(Buffer::from(vec![
            0,
            70000,
            123456,
            u32::MAX,
        ])));
        let u64_col = Column::Number(NumberColumn::UInt64(Buffer::from(vec![
            0,
            1,
            u32::MAX as u64 + 1,
            u64::MAX,
        ])));
        let f32_col = Column::Number(NumberColumn::Float32(Buffer::from(vec![
            F32::from(0.0f32),
            F32::from(-1.5f32),
            F32::from(f32::NAN),
            F32::from(f32::INFINITY),
        ])));
        let f64_col = Column::Number(NumberColumn::Float64(Buffer::from(vec![
            F64::from(-0.0f64),
            F64::from(42.125f64),
            F64::from(f64::NEG_INFINITY),
            F64::from(f64::NAN),
        ])));
        let dec64_col = Column::Decimal(DecimalColumn::Decimal64(
            Buffer::from(vec![0, 12345, -99999, 1]),
            DecimalSize::new(10, 2).unwrap(),
        ));
        let dec128_col = Column::Decimal(DecimalColumn::Decimal128(
            Buffer::from(vec![0, 123456789012345678901i128, -42, 7]),
            DecimalSize::new(30, 6).unwrap(),
        ));
        let dec256_col = Column::Decimal(DecimalColumn::Decimal256(
            Buffer::from(vec![
                ExprI256::from(0i64),
                ExprI256::from(-123456i64),
                ExprI256::from(999999i64),
                ExprI256::from(1i64),
            ]),
            DecimalSize::new(50, 4).unwrap(),
        ));
        let bin_col = Column::Binary(BinaryColumn::new(
            Buffer::from(vec![0x00u8, 0xaa, 0xff]),
            Buffer::from(vec![0u64, 0, 1, 2, 3]),
        ));
        let date_col = Column::Date(Buffer::from(vec![0, 19000, -500, 1]));
        let ts_col = Column::Timestamp(Buffer::from(vec![0, 1_700_000_000_000_000, -1, 42]));
        let tstz_col = Column::TimestampTz(Buffer::from(vec![
            timestamp_tz::new(0, 0),
            timestamp_tz::new(1_700_000_000_000_000, 28800),
            timestamp_tz::new(1_700_000_000_000_000, -18000),
            timestamp_tz::new(100, 0),
        ]));
        let tsntz_col = Column::TimestampNtz(Buffer::from(vec![0, 1_700_000_000_000_000, -10, 5]));
        let iv_col = Column::Interval(Buffer::from(vec![
            months_days_micros::new(0, 0, 0),
            months_days_micros::new(1, 2, 3000),
            months_days_micros::new(-3, -4, -5000),
            months_days_micros::new(12, 0, 0),
        ]));
        let arr_col = Column::Array(Box::new(ArrayColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 20, 30]))),
            Buffer::from(vec![0u64, 0, 1, 3, 3]),
        )));
        let tup_col = Column::Tuple(vec![
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3, 4]))),
            Column::Boolean(Bitmap::from([true, false, true, false])),
        ]);
        let dict_vals = Column::Nullable(Box::new(NullableColumn::new(
            Column::String(StringColumn::from_slice(["foo", "bar", ""])),
            Bitmap::from([true, true, false]),
        )));
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack([0u64, 2, 1, 2].into_iter(), 2),
            dict_vals,
        ))));

        // Deliberately unsorted key order to verify sorting matches BTreeMap.
        let args = vec![
            Value::Scalar(Scalar::String("z_var".into())),
            Value::Column(var_col),
            Value::Scalar(Scalar::String("a_str".into())),
            Value::Column(str_col),
            Value::Scalar(Scalar::String("m_bool".into())),
            Value::Column(bool_col),
            Value::Scalar(Scalar::String("i8".into())),
            Value::Column(i8_col),
            Value::Scalar(Scalar::String("i16".into())),
            Value::Column(i16_col),
            Value::Scalar(Scalar::String("i32".into())),
            Value::Column(i32_col),
            Value::Scalar(Scalar::String("i64".into())),
            Value::Column(i64_col),
            Value::Scalar(Scalar::String("u8".into())),
            Value::Column(u8_col),
            Value::Scalar(Scalar::String("u16".into())),
            Value::Column(u16_col),
            Value::Scalar(Scalar::String("u32".into())),
            Value::Column(u32_col),
            Value::Scalar(Scalar::String("u64".into())),
            Value::Column(u64_col),
            Value::Scalar(Scalar::String("f32".into())),
            Value::Column(f32_col),
            Value::Scalar(Scalar::String("f64".into())),
            Value::Column(f64_col),
            Value::Scalar(Scalar::String("d64".into())),
            Value::Column(dec64_col),
            Value::Scalar(Scalar::String("d128".into())),
            Value::Column(dec128_col),
            Value::Scalar(Scalar::String("d256".into())),
            Value::Column(dec256_col),
            Value::Scalar(Scalar::String("bin".into())),
            Value::Column(bin_col),
            Value::Scalar(Scalar::String("dt".into())),
            Value::Column(date_col),
            Value::Scalar(Scalar::String("ts".into())),
            Value::Column(ts_col),
            Value::Scalar(Scalar::String("tstz".into())),
            Value::Column(tstz_col),
            Value::Scalar(Scalar::String("tsntz".into())),
            Value::Column(tsntz_col),
            Value::Scalar(Scalar::String("iv".into())),
            Value::Column(iv_col),
            Value::Scalar(Scalar::String("ea".into())),
            Value::Column(Column::EmptyArray { len: 4 }),
            Value::Scalar(Scalar::String("em".into())),
            Value::Column(Column::EmptyMap { len: 4 }),
            Value::Scalar(Scalar::String("null_col".into())),
            Value::Column(Column::Null { len: 4 }),
            Value::Scalar(Scalar::String("arr".into())),
            Value::Column(arr_col),
            Value::Scalar(Scalar::String("tup".into())),
            Value::Column(tup_col),
            Value::Scalar(Scalar::String("dict".into())),
            Value::Column(dict_col),
            Value::Scalar(Scalar::String("const_str".into())),
            Value::Scalar(Scalar::String("CONST".into())),
            Value::Scalar(Scalar::String("const_null".into())),
            Value::Scalar(Scalar::Null),
            Value::Scalar(Scalar::Null),
            Value::Scalar(Scalar::String("dropped_by_null_key".into())),
        ];

        assert_object_construct_eq_legacy(&args, true);
        assert_object_construct_eq_legacy(&args, false);
    }

    #[test]
    fn test_object_construct_nullable_bitmask_and_over_64_keys() {
        // Row 0: all present, Row 1: partial null, Row 2: all null, Row 3: partial null
        let c1 = Column::Nullable(Box::new(NullableColumn::new(
            Column::String(StringColumn::from_slice(["a", "b", "c", "d"])),
            Bitmap::from([true, true, false, false]),
        )));
        let c2 = Column::Nullable(Box::new(NullableColumn::new(
            Column::Variant(parse_variant_col(&["1", "2", "3", "{\"k\":4}"])),
            Bitmap::from([true, false, false, true]),
        )));
        // All-non-null nullable column (fast-path optimization check)
        let c3 = Column::Nullable(Box::new(NullableColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 20, 30, 40]))),
            Bitmap::from([true, true, true, true]),
        )));
        // All-null nullable column (dropped when !keep_null)
        let c4 = Column::Nullable(Box::new(NullableColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3, 4]))),
            Bitmap::from([false, false, false, false]),
        )));

        let args_mixed = vec![
            Value::Scalar(Scalar::String("NAME".into())),
            Value::Column(c1.clone()),
            Value::Scalar(Scalar::String("ID".into())),
            Value::Column(c2.clone()),
            Value::Scalar(Scalar::String("ALWAYS_NULL".into())),
            Value::Column(c4.clone()),
        ];
        assert_object_construct_eq_legacy(&args_mixed, true);
        assert_object_construct_eq_legacy(&args_mixed, false);

        // With all-non-null nullable column + non-nullable column
        let args_non_null = vec![
            Value::Scalar(Scalar::String("B".into())),
            Value::Column(c3),
            Value::Scalar(Scalar::String("A".into())),
            Value::Scalar(Scalar::Boolean(true)),
        ];
        assert_object_construct_eq_legacy(&args_non_null, true);
        assert_object_construct_eq_legacy(&args_non_null, false);

        // > 64 keys (70 keys) with mixed nulls exercising the Vec<usize> present_indices branch
        let mut args_70 = Vec::with_capacity(140);
        for k in 0..70 {
            args_70.push(Value::Scalar(Scalar::String(format!("key_{k:03}"))));
            let v = Column::Nullable(Box::new(NullableColumn::new(
                Column::Number(NumberColumn::Int64(Buffer::from(vec![
                    k as i64,
                    k as i64 + 100,
                    k as i64 + 200,
                ]))),
                Bitmap::from([true, k % 2 == 0, false]),
            )));
            args_70.push(Value::Column(v));
        }
        assert_object_construct_eq_legacy(&args_70, true);
        assert_object_construct_eq_legacy(&args_70, false);
    }

    #[test]
    fn test_object_construct_keys_duplicates_scalars_and_errors() {
        // Empty args
        assert_object_construct_eq_legacy(&[], true);
        assert_object_construct_eq_legacy(&[], false);

        // All null keys -> {}
        let all_null_keys = vec![
            Value::Scalar(Scalar::Null),
            Value::Column(Column::Number(NumberColumn::Int64(Buffer::from(vec![
                1, 2,
            ])))),
        ];
        assert_object_construct_eq_legacy(&all_null_keys, true);
        assert_object_construct_eq_legacy(&all_null_keys, false);

        // All scalar args
        let all_scalars = vec![
            Value::Scalar(Scalar::String("b".into())),
            Value::Scalar(Scalar::String("hello".into())),
            Value::Scalar(Scalar::String("a".into())),
            Value::Scalar(Scalar::Null),
        ];
        assert_object_construct_eq_legacy(&all_scalars, true);
        assert_object_construct_eq_legacy(&all_scalars, false);

        // Duplicate constant keys:
        // Row 0 has second value NULL (succeeds for keep_null=false, errors for keep_null=true).
        // Row 1 has both non-null (errors for both).
        let dup_args = vec![
            Value::Scalar(Scalar::String("k".into())),
            Value::Column(Column::Number(NumberColumn::Int64(Buffer::from(vec![
                1, 2,
            ])))),
            Value::Scalar(Scalar::String("k".into())),
            Value::Column(Column::Nullable(Box::new(NullableColumn::new(
                Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 20]))),
                Bitmap::from([false, true]),
            )))),
        ];
        assert_object_construct_eq_legacy(&dup_args, true);
        assert_object_construct_eq_legacy(&dup_args, false);

        // Odd arg count
        let odd_args = vec![Value::Scalar(Scalar::String("k".into()))];
        assert_object_construct_eq_legacy(&odd_args, true);
        assert_object_construct_eq_legacy(&odd_args, false);

        // Invalid raw Variant bytes in row 1 -> cold error fallback matches legacy
        let mut bad_var_builder = BinaryColumnBuilder::with_capacity(2, 16);
        let good = parse_owned_jsonb(b"\"ok\"").unwrap();
        bad_var_builder.put_slice(good.as_ref());
        bad_var_builder.commit_row();
        bad_var_builder.put_slice(&[0xFF, 0xFF, 0xFF, 0xFF]); // malformed JSONB header
        bad_var_builder.commit_row();
        let bad_var_args = vec![
            Value::Scalar(Scalar::String("v".into())),
            Value::Column(Column::Variant(bad_var_builder.build())),
        ];
        assert_object_construct_eq_legacy(&bad_var_args, true);
        assert_object_construct_eq_legacy(&bad_var_args, false);
    }

    fn run_get_path_legacy(
        arg1: Value<VariantType>,
        arg2: Value<StringType>,
        ctx: &mut EvalContext,
    ) -> Value<NullableType<VariantType>> {
        let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
        let input_all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
        let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };
        let mut output = NullableType::<VariantType>::create_builder(process_rows, ctx.generics);
        for index in 0..process_rows {
            if !is_active_row(active_rows.as_ref(), input_all_scalars, index) {
                output.push_null();
                continue;
            }
            let v = unsafe { arg1.index_unchecked(index) };
            let path = unsafe { arg2.index_unchecked(index) };
            let result = parse_json_path(path.as_bytes())
                .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))
                .and_then(|json_path| {
                    RawJsonb::new(v)
                        .select_value_by_path(&json_path)
                        .map_err(|err| format!("Select json path failed err: {}", err))
                });
            match result {
                Ok(Some(owned_jsonb)) => output.push(owned_jsonb.as_ref()),
                Ok(None) => output.push_null(),
                Err(err) => {
                    output.push_null();
                    ctx.set_output_error(input_all_scalars, index, err);
                }
            }
        }
        if input_all_scalars {
            Value::Scalar(NullableType::<VariantType>::build_scalar(output))
        } else {
            Value::Column(NullableType::<VariantType>::build_column(output))
        }
    }

    #[test]
    fn test_get_path_and_get_byte_exact_and_inactive_rows() {
        let docs = parse_variant_col(&[
            r#"{"ID":"BRAND","NAME":"Brand","VALUE_NAME":"Acme","nested":{"x":42,"arr":[10,20]}}"#,
            r#"{"ID":"COLOR","NAME":null,"VALUE_NAME":"Black","nested":"not_obj"}"#,
            r#"{}"#,
            r#"[1,2,3]"#,
            r#"true"#,
        ]);
        let generics: Vec<DataType> = Vec::new();
        let func_ctx = FunctionContext::default();

        // Scalar paths: simple field, nested colon/dot/bracket, root, array index, wildcard, missing
        for path in [
            "ID",
            "NAME",
            "VALUE_NAME",
            "nested.x",
            "nested:x",
            r#"["nested"]["x"]"#,
            "$.nested.arr",
            "$.nested.arr[1]",
            "$",
            "missing_key",
            "nested.missing",
        ] {
            let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
            let fast = get_path_fast(
                Value::Column(docs.clone()),
                Value::Scalar(path.to_string()),
                &mut fast_ctx,
            );
            let mut leg_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
            let leg = run_get_path_legacy(
                Value::Column(docs.clone()),
                Value::Scalar(path.to_string()),
                &mut leg_ctx,
            );
            assert_eq!(fast_ctx.errors, leg_ctx.errors, "path={path}");
            assert_eq!(fast, leg, "get_path mismatch for path={path}");
        }

        // Direct `get(v, name)` parity vs `RawJsonb::get_by_name`
        for name in ["ID", "NAME", "nested", "missing_key"] {
            let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
            let fast = get_by_name_fast(
                Value::Column(docs.clone()),
                Value::Scalar(name.to_string()),
                &mut fast_ctx,
            );
            assert!(fast_ctx.errors.is_none());
            let Value::Column(fast_col) = fast else {
                panic!("expected column");
            };
            for row in 0..docs.len() {
                let expected = RawJsonb::new(docs.index(row).unwrap())
                    .get_by_name(name, false)
                    .unwrap();
                match expected {
                    Some(owned) => {
                        assert!(fast_col.validity().get_bit(row), "row {row} key {name}");
                        assert_eq!(fast_col.column().index(row), Some(owned.as_ref()));
                    }
                    None => {
                        assert!(!fast_col.validity().get_bit(row), "row {row} key {name}");
                    }
                }
            }
        }

        // Column path argument (with valid & invalid paths in different rows)
        let paths_col = StringColumn::from_slice(["ID", "nested.x", "bad[", "[0]", "missing"]);
        let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
        let fast = get_path_fast(
            Value::Column(docs.clone()),
            Value::Column(paths_col.clone()),
            &mut fast_ctx,
        );
        let mut leg_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
        let leg = run_get_path_legacy(
            Value::Column(docs.clone()),
            Value::Column(paths_col),
            &mut leg_ctx,
        );
        assert_eq!(fast_ctx.errors, leg_ctx.errors);
        assert_eq!(fast, leg);

        // Invalid scalar path with PartialEvalPolicy::SkipInactiveRows:
        // 1. All rows inactive -> MUST NOT report any error!
        let all_inactive = Bitmap::from([false, false, false, false, false]);
        let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), Some(all_inactive));
        let _ = get_path_fast(
            Value::Column(docs.clone()),
            Value::Scalar("invalid[".into()),
            &mut fast_ctx,
        );
        assert!(
            fast_ctx.errors.is_none(),
            "inactive rows must not trigger invalid scalar path error"
        );

        // 2. Partially active -> error ONLY on active rows, matching legacy
        let partial = Bitmap::from([false, true, false, true, false]);
        let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), Some(partial.clone()));
        let fast = get_path_fast(
            Value::Column(docs.clone()),
            Value::Scalar("invalid[".into()),
            &mut fast_ctx,
        );
        let mut leg_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), Some(partial));
        let leg = run_get_path_legacy(
            Value::Column(docs),
            Value::Scalar("invalid[".into()),
            &mut leg_ctx,
        );
        assert_eq!(fast_ctx.errors, leg_ctx.errors);
        assert_eq!(fast, leg);
    }

    #[test]
    fn test_array_transform_outer_capture_and_nested_etl() {
        // End-to-end test via Evaluator::run_lambda + BUILTIN_FUNCTIONS combining:
        // vectorized outer-capture `array_transform` + `get_path` + `object_construct_keep_null`!
        let registry = &crate::BUILTIN_FUNCTIONS;
        let func_ctx = FunctionContext::default();

        // Outer arg 0: item_id (String)
        // Target arg 1: attributes (Nullable<Array<Variant>>)
        //   Row 0: 2 attributes
        //   Row 1: 0 attributes (empty array)
        //   Row 2: NULL array
        //   Row 3: 1 attribute with missing VALUE_NAME
        let item_ids = Column::String(StringColumn::from_slice([
            "ITEM100", "ITEM200", "ITEM300", "ITEM400",
        ]));
        let elem_variants = Column::Variant(parse_variant_col(&[
            r#"{"ID":"BRAND","NAME":"Brand","VALUE_NAME":"Acme"}"#,
            r#"{"ID":"COLOR","NAME":"Color","VALUE_NAME":"Black"}"#,
            r#"{"ID":"SIZE","NAME":"Size"}"#,
        ]));
        let arr_col = ArrayColumn::new(elem_variants, Buffer::from(vec![0u64, 2, 2, 2, 3]));
        let nullable_arr = Column::Nullable(Box::new(NullableColumn::new(
            Column::Array(Box::new(arr_col)),
            Bitmap::from([true, true, false, true]),
        )));

        let lambda_body = databend_common_expression_test_support::parse_raw_expr(
            "object_construct_keep_null('ITEM_ID', item_id, 'ID', get_path(x, 'ID'), 'NAME', get_path(x, 'NAME'), 'VALUE_NAME', get_path(x, 'VALUE_NAME'))",
            &[("item_id", DataType::String), ("x", DataType::Variant)],
            registry,
        );
        let lambda_expr = databend_common_expression::type_check::check(lambda_body, registry)
            .expect("lambda body type check failed");

        let empty_block = DataBlock::empty();
        let evaluator = Evaluator::new(&empty_block, &func_ctx, registry);
        let ret_type = DataType::Nullable(Box::new(DataType::Array(Box::new(DataType::Variant))));
        let result = evaluator
            .run_lambda(
                "array_transform",
                vec![Value::Column(item_ids), Value::Column(nullable_arr)],
                vec![
                    DataType::String,
                    DataType::Nullable(Box::new(DataType::Array(Box::new(DataType::Variant)))),
                ],
                &lambda_expr,
                &ret_type,
                None,
            )
            .expect("run_lambda failed");

        let Value::Column(Column::Nullable(nc)) = result else {
            panic!("expected Nullable(Array(Variant)) column");
        };
        assert!(nc.validity().get_bit(0));
        assert!(nc.validity().get_bit(1));
        assert!(!nc.validity().get_bit(2));
        assert!(nc.validity().get_bit(3));

        let Column::Array(out_arr) = nc.column() else {
            panic!("expected Array");
        };
        assert_eq!(out_arr.offsets().as_slice(), &[0, 2, 2, 2, 3]);
        let Column::Variant(out_vars) = out_arr.values() else {
            panic!("expected Variant values");
        };
        assert_eq!(
            RawJsonb::new(out_vars.index(0).unwrap()).to_string(),
            r#"{"ID":"BRAND","ITEM_ID":"ITEM100","NAME":"Brand","VALUE_NAME":"Acme"}"#
        );
        assert_eq!(
            RawJsonb::new(out_vars.index(1).unwrap()).to_string(),
            r#"{"ID":"COLOR","ITEM_ID":"ITEM100","NAME":"Color","VALUE_NAME":"Black"}"#
        );
        assert_eq!(
            RawJsonb::new(out_vars.index(2).unwrap()).to_string(),
            r#"{"ID":"SIZE","ITEM_ID":"ITEM400","NAME":"Size","VALUE_NAME":null}"#
        );

        // Sliced ArrayColumn + outer-capture `array_filter`
        let i64_ty = DataType::Number(databend_common_expression::types::NumberDataType::Int64);
        let nums = Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 5, 10, 2, 8, 20])));
        let full_arr = Column::Array(Box::new(ArrayColumn::new(
            nums,
            Buffer::from(vec![0u64, 2, 4, 6]),
        )));
        let sliced_arr = full_arr.slice(1..3); // rows: [10, 2] and [8, 20]
        let thresholds = Column::Number(NumberColumn::Int64(Buffer::from(vec![5, 10])));
        let filter_body = databend_common_expression_test_support::parse_raw_expr(
            "x >= thresh",
            &[("thresh", i64_ty.clone()), ("x", i64_ty.clone())],
            registry,
        );
        let filter_expr = databend_common_expression::type_check::check(filter_body, registry)
            .expect("filter type check failed");
        let Value::Column(Column::Array(filtered)) = evaluator
            .run_lambda(
                "array_filter",
                vec![Value::Column(thresholds), Value::Column(sliced_arr)],
                vec![i64_ty.clone(), DataType::Array(Box::new(i64_ty.clone()))],
                &filter_expr,
                &DataType::Array(Box::new(i64_ty.clone())),
                None,
            )
            .unwrap()
        else {
            panic!("expected Array");
        };
        assert_eq!(filtered.offsets().as_slice(), &[0, 1, 2]);
        let Column::Number(NumberColumn::Int64(vals)) = filtered.values() else {
            panic!("expected Int64");
        };
        assert_eq!(vals.as_slice(), &[10, 20]);

        // Scalar outer capture + ArrayColumn (zero-copy scalar expansion path)
        let add_body = databend_common_expression_test_support::parse_raw_expr(
            "x + delta",
            &[("delta", i64_ty.clone()), ("x", i64_ty.clone())],
            registry,
        );
        let add_expr = databend_common_expression::type_check::check(add_body, registry).unwrap();
        let arr2 = Column::Array(Box::new(ArrayColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3]))),
            Buffer::from(vec![0u64, 2, 3]),
        )));
        let Value::Column(Column::Array(added)) = evaluator
            .run_lambda(
                "array_transform",
                vec![
                    Value::Scalar(Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::Int64(100),
                    )),
                    Value::Column(arr2),
                ],
                vec![i64_ty.clone(), DataType::Array(Box::new(i64_ty.clone()))],
                &add_expr,
                &DataType::Array(Box::new(i64_ty.clone())),
                None,
            )
            .unwrap()
        else {
            panic!("expected Array");
        };
        let Column::Number(NumberColumn::Int64(added_vals)) = added.values() else {
            panic!("expected Int64");
        };
        assert_eq!(added_vals.as_slice(), &[101, 102, 103]);

        // Nullable Array where a NULL row carries non-empty underlying elements
        // (must fall back safely and NOT evaluate dead elements).
        let dead_nums = Column::Number(NumberColumn::Int64(Buffer::from(vec![2, 0, 4])));
        let dead_arr = Column::Nullable(Box::new(NullableColumn::new(
            Column::Array(Box::new(ArrayColumn::new(
                dead_nums,
                Buffer::from(vec![0u64, 1, 2, 3]),
            ))),
            Bitmap::from([true, false, true]),
        )));
        let numerators = Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 10, 20])));
        let nullable_arr_ty =
            DataType::Nullable(Box::new(DataType::Array(Box::new(i64_ty.clone()))));
        let Value::Column(Column::Nullable(res_nc)) = evaluator
            .run_lambda(
                "array_transform",
                vec![Value::Column(numerators), Value::Column(dead_arr)],
                vec![i64_ty.clone(), nullable_arr_ty.clone()],
                &add_expr,
                &nullable_arr_ty,
                None,
            )
            .unwrap()
        else {
            panic!("expected Nullable(Array)");
        };
        assert!(res_nc.validity().get_bit(0));
        assert!(!res_nc.validity().get_bit(1));
        assert!(res_nc.validity().get_bit(2));

        // Outer-capture `map_transform_values`
        let map_keys = Column::String(StringColumn::from_slice(["k1", "k2", "k3"]));
        let map_vals = Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 2, 3])));
        let map_col = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![map_keys, map_vals]),
            Buffer::from(vec![0u64, 2, 3]),
        )));
        let map_mult = Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 100])));
        let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::String,
            i64_ty.clone(),
        ])));
        let map_body = databend_common_expression_test_support::parse_raw_expr(
            "v + mult",
            &[
                ("mult", i64_ty.clone()),
                ("k", DataType::String),
                ("v", i64_ty.clone()),
            ],
            registry,
        );
        let map_expr = databend_common_expression::type_check::check(map_body, registry).unwrap();
        let Value::Column(Column::Map(out_map)) = evaluator
            .run_lambda(
                "map_transform_values",
                vec![Value::Column(map_mult), Value::Column(map_col)],
                vec![i64_ty, map_ty.clone()],
                &map_expr,
                &map_ty,
                None,
            )
            .unwrap()
        else {
            panic!("expected Map");
        };
        let Column::Tuple(map_fields) = out_map.values() else {
            panic!("expected Tuple");
        };
        let Column::Number(NumberColumn::Int64(out_mvals)) = &map_fields[1] else {
            panic!("expected Int64");
        };
        assert_eq!(out_mvals.as_slice(), &[11, 12, 103]);

        // Also test json_path_query_array, json_path_query_first, json_extract_path_text with scalar paths
        let json_strs = StringColumn::from_slice([
            r#"{"a":{"b":"hello"}}"#,
            r#"{"a":{"b":null}}"#,
            r#"{"a":{"b":123}}"#,
        ]);
        let generics: Vec<DataType> = Vec::new();
        let mut ctx = make_eval_ctx(&generics, &func_ctx, 3, None);
        let Value::Column(ext) = json_extract_path_text_fast(
            Value::Column(json_strs),
            Value::Scalar("$.a.b".to_string()),
            &mut ctx,
        ) else {
            panic!("expected column");
        };
        assert!(ctx.errors.is_none());
        assert_eq!(ext.column().value(0), "hello");
        assert!(!ext.validity().get_bit(1));
        assert_eq!(ext.column().value(2), "123");

        let var_docs = parse_variant_col(&[r#"{"arr":[1,2,3]}"#, r#"{"arr":[]}"#]);
        let mut ctx = make_eval_ctx(&generics, &func_ctx, 2, None);
        let Value::Column(qa) = json_path_query_array_fast(
            Value::Column(var_docs.clone()),
            Value::Scalar("$.arr[*]".to_string()),
            &mut ctx,
        ) else {
            panic!("expected column");
        };
        assert!(ctx.errors.is_none());
        assert_eq!(
            RawJsonb::new(qa.column().index(0).unwrap()).to_string(),
            "[1,2,3]"
        );
        assert_eq!(
            RawJsonb::new(qa.column().index(1).unwrap()).to_string(),
            "[]"
        );

        let mut ctx = make_eval_ctx(&generics, &func_ctx, 2, None);
        let Value::Column(qf) = json_path_query_first_fast(
            Value::Column(var_docs),
            Value::Scalar("$.arr[*]".to_string()),
            &mut ctx,
        ) else {
            panic!("expected column");
        };
        assert!(ctx.errors.is_none());
        assert_eq!(
            RawJsonb::new(qf.column().index(0).unwrap()).to_string(),
            "1"
        );
        assert!(!qf.validity().get_bit(1));
    }

    #[test]
    fn test_get_by_keypath_and_cast_array_map_and_to_variant_byte_exact() {
        use crate::scalars::variant::get_by_keypath_legacy;
        use crate::scalars::variant::try_cast_column_to_variants_legacy;

        let func_ctx = FunctionContext::default();
        let registry = &crate::BUILTIN_FUNCTIONS;

        // 1. get_by_keypath & get_by_keypath_string byte-exact parity vs legacy
        let docs = parse_variant_col(&[
            r#"{"item":{"id":"ITEM1","variations":[{"id":10,"attrs":[{"name":"Color","val":"Red"}]},{"id":20}]},"0":"zero_key"}"#,
            r#"{"item":{"id":null,"variations":[]}}"#,
            r#"[{"k":"arr0"},{"k":"arr1"}]"#,
            r#"null"#,
            r#"42"#,
        ]);
        let nullable_docs = Column::Nullable(Box::new(NullableColumn::new(
            Column::Variant(docs.clone()),
            Bitmap::from([true, true, true, false, true]),
        )));
        for keypath in [
            r#"{"item","id"}"#,
            r#"{"item","variations",0,"id"}"#,
            r#"{"item","variations",-1,"id"}"#,
            r#"{"item","variations",0,"attrs",0,"val"}"#,
            r#"{"item","variations",99}"#,
            r#"{"item","missing"}"#,
            r#"{0,"k"}"#,
            r#"{-1,"k"}"#,
            r#"{0}"#,
        ] {
            for col in [Column::Variant(docs.clone()), nullable_docs.clone()] {
                for string_res in [false, true] {
                    let args = vec![
                        Value::Column(col.clone()),
                        Value::Scalar(Scalar::String(keypath.to_string())),
                    ];
                    let generics = make_generics(&args);
                    let mut fast_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
                    let fast = try_get_by_keypath_fast(&args, &mut fast_ctx, string_res).unwrap();
                    let mut leg_ctx = make_eval_ctx(&generics, &func_ctx, docs.len(), None);
                    let leg = get_by_keypath_legacy(&args, &mut leg_ctx, string_res);
                    assert_eq!(fast_ctx.errors, leg_ctx.errors, "kp={keypath}");
                    assert_eq!(
                        fast, leg,
                        "get_by_keypath mismatch for kp={keypath} string_res={string_res}"
                    );
                }
            }
        }

        // 2. Native Array(Variant) & Nested Array(Array(Variant)) inside object_construct and to_variant
        let inner_vars = Column::Variant(parse_variant_col(&[
            r#"{"ID":"A","V":1}"#,
            r#"{"ID":"B","V":"two"}"#,
            r#"null"#,
            r#"[1,2]"#,
        ]));
        let nullable_inner_vars = Column::Nullable(Box::new(NullableColumn::new(
            inner_vars.clone(),
            Bitmap::from([true, false, true, true]),
        )));
        let arr_var = Column::Array(Box::new(ArrayColumn::new(
            inner_vars,
            Buffer::from(vec![0u64, 2, 2, 4]),
        )));
        let arr_null_var = Column::Array(Box::new(ArrayColumn::new(
            nullable_inner_vars,
            Buffer::from(vec![0u64, 0, 3, 4]),
        )));
        let nested_arr = Column::Array(Box::new(ArrayColumn::new(
            arr_var.clone(),
            Buffer::from(vec![0u64, 1, 2, 3]),
        )));
        let oc_args = vec![
            Value::Scalar(Scalar::String("ATTRIBUTES".into())),
            Value::Column(arr_var.clone()),
            Value::Scalar(Scalar::String("NULLABLE_ATTRS".into())),
            Value::Column(arr_null_var.clone()),
            Value::Scalar(Scalar::String("NESTED".into())),
            Value::Column(nested_arr.clone()),
        ];
        assert_object_construct_eq_legacy(&oc_args, true);
        assert_object_construct_eq_legacy(&oc_args, false);

        // Verify try_cast_column_to_variants_fast == legacy byte-for-byte
        for col in [arr_var, arr_null_var, nested_arr] {
            let mut fast_errs = Vec::new();
            let fast = try_cast_column_to_variants_fast(&col, &func_ctx.tz, |r, e| {
                fast_errs.push((r, e.code()))
            });
            let mut leg_errs = Vec::new();
            let leg = try_cast_column_to_variants_legacy(&col, &func_ctx.tz, |r, e| {
                leg_errs.push((r, e.code()))
            });
            assert_eq!(fast_errs, leg_errs);
            assert_eq!(fast, leg);
        }

        // 3. CAST(VARIANT AS ARRAY(VARIANT)) & CAST(VARIANT AS MAP(STRING, VARIANT))
        let cast_docs = parse_variant_col(&[
            r#"[{"ID":"BRAND","NAME":"Sony"},{"ID":"COLOR","NAME":null,"NUM":42}]"#,
            r#"[]"#,
            r#"null"#,
            r#"{"not":"an_array","arr":[1,2],"b":true,"n":null}"#,
            r#"12345"#,
        ]);
        let block = DataBlock::new(
            vec![databend_common_expression::BlockEntry::from(
                Column::Variant(cast_docs.clone()),
            )],
            cast_docs.len(),
        );
        let evaluator = Evaluator::new(&block, &func_ctx, registry);

        // CAST(v AS ARRAY(VARIANT))
        let cast_arr_raw = databend_common_expression_test_support::parse_raw_expr(
            "CAST(v AS ARRAY(VARIANT))",
            &[("v", DataType::Variant)],
            registry,
        );
        let cast_arr_expr =
            databend_common_expression::type_check::check(cast_arr_raw, registry).unwrap();
        let Value::Column(Column::Array(out_arr)) = evaluator.run(&cast_arr_expr).unwrap() else {
            panic!("expected Array(Variant)");
        };
        assert_eq!(out_arr.offsets().as_slice(), &[0, 2, 2, 2, 2, 2]);
        let Column::Variant(out_elems) = out_arr.values() else {
            panic!("expected Variant elements");
        };
        assert_eq!(
            RawJsonb::new(out_elems.index(0).unwrap()).to_string(),
            r#"{"ID":"BRAND","NAME":"Sony"}"#
        );
        assert_eq!(
            RawJsonb::new(out_elems.index(1).unwrap()).to_string(),
            r#"{"ID":"COLOR","NAME":null,"NUM":42}"#
        );

        // CAST(v AS MAP(STRING, VARIANT))
        let cast_map_raw = databend_common_expression_test_support::parse_raw_expr(
            "CAST(v AS MAP(STRING, VARIANT))",
            &[("v", DataType::Variant)],
            registry,
        );
        let cast_map_expr =
            databend_common_expression::type_check::check(cast_map_raw, registry).unwrap();
        let Value::Column(Column::Map(out_map)) = evaluator.run(&cast_map_expr).unwrap() else {
            panic!("expected Map(String, Variant)");
        };
        assert_eq!(out_map.offsets().as_slice(), &[0, 0, 0, 0, 4, 4]);
        let Column::Tuple(fields) = out_map.values() else {
            panic!("expected Tuple");
        };
        let Column::String(mkeys) = &fields[0] else {
            panic!("expected String keys");
        };
        let Column::Variant(mvals) = &fields[1] else {
            panic!("expected Variant values");
        };
        assert_eq!(mkeys.value(0), "arr");
        assert_eq!(RawJsonb::new(mvals.index(0).unwrap()).to_string(), "[1,2]");
        assert_eq!(mkeys.value(1), "b");
        assert_eq!(RawJsonb::new(mvals.index(1).unwrap()).to_string(), "true");
        assert_eq!(mkeys.value(2), "n");
        assert_eq!(RawJsonb::new(mvals.index(2).unwrap()).to_string(), "null");
        assert_eq!(mkeys.value(3), "not");
        assert_eq!(
            RawJsonb::new(mvals.index(3).unwrap()).to_string(),
            "\"an_array\""
        );

        // Corrupt JSONB -> TRY_CAST becomes NULL, CAST returns error
        let mut bad_builder = BinaryColumnBuilder::with_capacity(2, 16);
        bad_builder.put_slice(parse_owned_jsonb(b"[1]").unwrap().as_ref());
        bad_builder.commit_row();
        bad_builder.put_slice(&[0xFF, 0xFF, 0xFF, 0xFF]);
        bad_builder.commit_row();
        let bad_block = DataBlock::new(
            vec![databend_common_expression::BlockEntry::from(
                Column::Variant(bad_builder.build()),
            )],
            2,
        );
        let bad_eval = Evaluator::new(&bad_block, &func_ctx, registry);
        assert!(bad_eval.run(&cast_arr_expr).is_err());

        let try_cast_raw = databend_common_expression_test_support::parse_raw_expr(
            "TRY_CAST(v AS ARRAY(VARIANT))",
            &[("v", DataType::Variant)],
            registry,
        );
        let try_cast_expr =
            databend_common_expression::type_check::check(try_cast_raw, registry).unwrap();
        let Value::Column(Column::Nullable(try_res)) = bad_eval.run(&try_cast_expr).unwrap() else {
            panic!("expected Nullable(Array)");
        };
        assert!(try_res.validity().get_bit(0));
        assert!(!try_res.validity().get_bit(1));
    }

    #[test]
    #[ignore]
    fn bench_etl_jsonb_fastpath() {
        const N_ROWS: usize = 2_000_000;
        const BATCH: usize = 65_536;

        // Build realistic 5-key attribute objects (`ID`, `NAME`, `VALUE_ID`, `VALUE_NAME`, `GROUP_NAME`)
        let sample_docs: Vec<OwnedJsonb> = (0..1024)
            .map(|i| {
                let s = format!(
                    r#"{{"ID":"ATTR_{i}","NAME":"Attribute Name {i}","VALUE_ID":"VAL_{}","VALUE_NAME":"Value Name {i}","GROUP_NAME":"MAIN","EXTRA_1":12345,"EXTRA_2":true}}"#,
                    i % 50
                );
                parse_owned_jsonb(s.as_bytes()).unwrap()
            })
            .collect();

        let mut doc_builder = BinaryColumnBuilder::with_capacity(BATCH, BATCH * 140);
        for i in 0..BATCH {
            doc_builder.put_slice(sample_docs[i % sample_docs.len()].as_ref());
            doc_builder.commit_row();
        }
        let doc_col = doc_builder.build();

        let generics: Vec<DataType> = Vec::new();
        let func_ctx = FunctionContext::default();

        // Extract 5 Nullable<Variant> field columns (simulating input to OBJECT_CONSTRUCT_KEEP_NULL)
        let field_names = ["ID", "NAME", "VALUE_ID", "VALUE_NAME", "GROUP_NAME"];
        let mut extracted_cols = Vec::with_capacity(5);
        for &name in &field_names {
            let mut ctx = make_eval_ctx(&generics, &func_ctx, BATCH, None);
            let Value::Column(nc) = get_path_fast(
                Value::Column(doc_col.clone()),
                Value::Scalar(name.to_string()),
                &mut ctx,
            ) else {
                unreachable!()
            };
            extracted_cols.push(Column::Nullable(Box::new(NullableColumn::new(
                Column::Variant(nc.column().clone()),
                nc.validity().clone(),
            ))));
        }

        // Also build a 20%-null version for keep_null = false benchmark
        let mut extracted_20null = Vec::with_capacity(5);
        for (fi, col) in extracted_cols.iter().enumerate() {
            let Column::Nullable(nc) = col else {
                unreachable!()
            };
            let bm: Bitmap = (0..BATCH).map(|r| (r + fi) % 5 != 0).collect();
            extracted_20null.push(Column::Nullable(Box::new(NullableColumn::new(
                nc.column().clone(),
                bm,
            ))));
        }

        let oc_args: Vec<Value<AnyType>> = field_names
            .iter()
            .zip(extracted_cols.iter())
            .flat_map(|(&k, c)| {
                [
                    Value::Scalar(Scalar::String(k.to_string())),
                    Value::Column(c.clone()),
                ]
            })
            .collect();
        let oc_args_20null: Vec<Value<AnyType>> = field_names
            .iter()
            .zip(extracted_20null.iter())
            .flat_map(|(&k, c)| {
                [
                    Value::Scalar(Scalar::String(k.to_string())),
                    Value::Column(c.clone()),
                ]
            })
            .collect();
        let oc_generics = make_generics(&oc_args);

        let iters = N_ROWS / BATCH;
        let total_rows = iters * BATCH;

        // 1. OBJECT_CONSTRUCT_KEEP_NULL (5 keys, Nullable<Variant>)
        let t0 = Instant::now();
        let mut legacy_bytes = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&oc_generics, &func_ctx, BATCH, None);
            let Value::Column(Column::Variant(c)) =
                object_construct_impl_legacy(&oc_args, &mut ctx, true)
            else {
                unreachable!()
            };
            legacy_bytes += c.memory_size();
        }
        let oc_kn_legacy = t0.elapsed();

        let t0 = Instant::now();
        let mut fast_bytes = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&oc_generics, &func_ctx, BATCH, None);
            let Value::Column(Column::Variant(c)) =
                try_object_construct_fast(&oc_args, &mut ctx, true).unwrap()
            else {
                unreachable!()
            };
            fast_bytes += c.memory_size();
        }
        let oc_kn_fast = t0.elapsed();
        assert_eq!(legacy_bytes, fast_bytes);

        // 2. OBJECT_CONSTRUCT (keep_null=false, 5 keys, 20% NULLs)
        let t0 = Instant::now();
        let mut legacy_bytes2 = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&oc_generics, &func_ctx, BATCH, None);
            let Value::Column(Column::Variant(c)) =
                object_construct_impl_legacy(&oc_args_20null, &mut ctx, false)
            else {
                unreachable!()
            };
            legacy_bytes2 += c.memory_size();
        }
        let oc_nonull_legacy = t0.elapsed();

        let t0 = Instant::now();
        let mut fast_bytes2 = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&oc_generics, &func_ctx, BATCH, None);
            let Value::Column(Column::Variant(c)) =
                try_object_construct_fast(&oc_args_20null, &mut ctx, false).unwrap()
            else {
                unreachable!()
            };
            fast_bytes2 += c.memory_size();
        }
        let oc_nonull_fast = t0.elapsed();
        assert_eq!(legacy_bytes2, fast_bytes2);

        // 3. GET_PATH(doc, 'VALUE_NAME')
        let t0 = Instant::now();
        let mut gp_leg_bytes = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&generics, &func_ctx, BATCH, None);
            let Value::Column(c) = run_get_path_legacy(
                Value::Column(doc_col.clone()),
                Value::Scalar("VALUE_NAME".to_string()),
                &mut ctx,
            ) else {
                unreachable!()
            };
            gp_leg_bytes += c.column().memory_size();
        }
        let gp_legacy = t0.elapsed();

        let t0 = Instant::now();
        let mut gp_fast_bytes = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&generics, &func_ctx, BATCH, None);
            let Value::Column(c) = get_path_fast(
                Value::Column(doc_col.clone()),
                Value::Scalar("VALUE_NAME".to_string()),
                &mut ctx,
            ) else {
                unreachable!()
            };
            gp_fast_bytes += c.column().memory_size();
        }
        let gp_fast = t0.elapsed();
        assert_eq!(gp_leg_bytes, gp_fast_bytes);

        // 4. GET(doc, 'VALUE_NAME') (legacy RawJsonb::get_by_name vs get_by_name_fast)
        let t0 = Instant::now();
        let mut g_leg_bytes = 0usize;
        for _ in 0..iters {
            let mut out = NullableType::<VariantType>::create_builder(BATCH, &generics);
            for row in 0..BATCH {
                match RawJsonb::new(unsafe { doc_col.index_unchecked(row) })
                    .get_by_name("VALUE_NAME", false)
                    .unwrap()
                {
                    Some(v) => out.push(v.as_ref()),
                    None => out.push_null(),
                }
            }
            let c = NullableType::<VariantType>::build_column(out);
            g_leg_bytes += c.column().memory_size();
        }
        let g_legacy = t0.elapsed();

        let t0 = Instant::now();
        let mut g_fast_bytes = 0usize;
        for _ in 0..iters {
            let mut ctx = make_eval_ctx(&generics, &func_ctx, BATCH, None);
            let Value::Column(c) = get_by_name_fast(
                Value::Column(doc_col.clone()),
                Value::Scalar("VALUE_NAME".to_string()),
                &mut ctx,
            ) else {
                unreachable!()
            };
            g_fast_bytes += c.column().memory_size();
        }
        let g_fast = t0.elapsed();
        assert_eq!(g_leg_bytes, g_fast_bytes);

        let rps = |d: std::time::Duration| (total_rows as f64) / d.as_secs_f64();
        println!("=== ETL JSONB Fast Path Microbenchmark ({total_rows} rows, batch={BATCH}) ===");
        println!(
            "OBJECT_CONSTRUCT_KEEP_NULL (5 keys): legacy={:.2} ms ({:.2}M rows/s) -> fast={:.2} ms ({:.2}M rows/s) | speedup = {:.2}x",
            oc_kn_legacy.as_secs_f64() * 1000.0,
            rps(oc_kn_legacy) / 1e6,
            oc_kn_fast.as_secs_f64() * 1000.0,
            rps(oc_kn_fast) / 1e6,
            oc_kn_legacy.as_secs_f64() / oc_kn_fast.as_secs_f64(),
        );
        println!(
            "OBJECT_CONSTRUCT (5 keys, 20% null): legacy={:.2} ms ({:.2}M rows/s) -> fast={:.2} ms ({:.2}M rows/s) | speedup = {:.2}x",
            oc_nonull_legacy.as_secs_f64() * 1000.0,
            rps(oc_nonull_legacy) / 1e6,
            oc_nonull_fast.as_secs_f64() * 1000.0,
            rps(oc_nonull_fast) / 1e6,
            oc_nonull_legacy.as_secs_f64() / oc_nonull_fast.as_secs_f64(),
        );
        println!(
            "GET_PATH(doc, 'VALUE_NAME'):         legacy={:.2} ms ({:.2}M rows/s) -> fast={:.2} ms ({:.2}M rows/s) | speedup = {:.2}x",
            gp_legacy.as_secs_f64() * 1000.0,
            rps(gp_legacy) / 1e6,
            gp_fast.as_secs_f64() * 1000.0,
            rps(gp_fast) / 1e6,
            gp_legacy.as_secs_f64() / gp_fast.as_secs_f64(),
        );
        println!(
            "GET(doc, 'VALUE_NAME'):              legacy={:.2} ms ({:.2}M rows/s) -> fast={:.2} ms ({:.2}M rows/s) | speedup = {:.2}x",
            g_legacy.as_secs_f64() * 1000.0,
            rps(g_legacy) / 1e6,
            g_fast.as_secs_f64() * 1000.0,
            rps(g_fast) / 1e6,
            g_legacy.as_secs_f64() / g_fast.as_secs_f64(),
        );
    }
}
