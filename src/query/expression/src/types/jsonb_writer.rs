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

//! Standalone streaming JSONB binary encoder.
//!
//! This module depends only on `std`, `ethnum`, and `jsonb` (no Databend types),
//! so it can be migrated directly into the `jsonb` crate.
//!
//! It encodes containers (arrays and objects) and scalar leaves directly into a
//! single `Vec<u8>` buffer without intermediate `Vec<u8>` allocations or double
//! scalar-header encoding.

use ethnum::i256;
use jsonb::Decimal64;
use jsonb::Decimal128;
use jsonb::Decimal256;
use jsonb::Error;
use jsonb::OwnedJsonb;
use jsonb::RawJsonb;

// Container header tags (top 3 bits).
pub const ARRAY_CONTAINER_TAG: u32 = 0x8000_0000;
pub const OBJECT_CONTAINER_TAG: u32 = 0x4000_0000;
pub const SCALAR_CONTAINER_TAG: u32 = 0x2000_0000;
pub const CONTAINER_HEADER_TYPE_MASK: u32 = 0xE000_0000;
pub const CONTAINER_HEADER_LEN_MASK: u32 = 0x1FFF_FFFF;

// JEntry type tags (bits 28..31) and 28-bit length mask.
pub const NULL_JENTRY: u32 = 0x0000_0000;
pub const STRING_TAG: u32 = 0x1000_0000;
pub const NUMBER_TAG: u32 = 0x2000_0000;
pub const FALSE_JENTRY: u32 = 0x3000_0000;
pub const TRUE_JENTRY: u32 = 0x4000_0000;
pub const CONTAINER_TAG: u32 = 0x5000_0000;
pub const EXTENSION_TAG: u32 = 0x6000_0000;
pub const JENTRY_TYPE_MASK: u32 = 0x7000_0000;
pub const JENTRY_LEN_MASK: u32 = 0x0FFF_FFFF;
const NO_PAYLOAD_TYPES: u32 =
    (1 << (NULL_JENTRY >> 28)) | (1 << (FALSE_JENTRY >> 28)) | (1 << (TRUE_JENTRY >> 28));

#[inline(always)]
pub fn read_be_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let s = bytes.get(offset..offset + 4)?;
    Some(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline(always)]
pub fn decode_jentry(encoded: u32) -> Option<(u32, usize)> {
    let type_code = encoded & JENTRY_TYPE_MASK;
    let length = (encoded & JENTRY_LEN_MASK) as usize;
    if length != 0 && ((NO_PAYLOAD_TYPES >> (type_code >> 28)) & 1) != 0 {
        return None;
    }
    Some((type_code, length))
}

#[inline(always)]
pub fn validate_header(bytes: &[u8]) -> Option<(u32, usize)> {
    let header = read_be_u32(bytes, 0)?;
    let header_type = header & CONTAINER_HEADER_TYPE_MASK;
    let header_len = (header & CONTAINER_HEADER_LEN_MASK) as usize;
    let jentries_per_item = match header_type {
        SCALAR_CONTAINER_TAG if header_len != 0 => return None,
        SCALAR_CONTAINER_TAG => return Some((header_type, 0)),
        ARRAY_CONTAINER_TAG => 1,
        OBJECT_CONTAINER_TAG => 2,
        _ => return None,
    };
    (header_len <= ((bytes.len() - 4) / 4) / jentries_per_item).then_some((header_type, header_len))
}

// Number payload type tags (matching jsonb::core::databend::constants).
const NUMBER_ZERO: u8 = 0x00;
const NUMBER_NAN: u8 = 0x10;
const NUMBER_INF: u8 = 0x20;
const NUMBER_NEG_INF: u8 = 0x30;
const NUMBER_INT: u8 = 0x40;
const NUMBER_UINT: u8 = 0x50;
const NUMBER_FLOAT: u8 = 0x60;
const NUMBER_DECIMAL: u8 = 0x70;

// Extension payload type tags (matching jsonb::core::databend::constants).
const EXTENSION_BINARY: u8 = 0x00;
const EXTENSION_DATE: u8 = 0x10;
const EXTENSION_TIMESTAMP: u8 = 0x20;
const EXTENSION_TIMESTAMP_TZ: u8 = 0x30;
const EXTENSION_INTERVAL: u8 = 0x40;
const EXTENSION_TIMESTAMP_NTZ: u8 = 0x50;

/// Maximum container nesting depth, matching `jsonb::constants::MAX_NESTING_DEPTH`.
const MAX_NESTING_DEPTH: usize = 512;

/// Pre-encoded JSONB bytes for top-level scalar `null`.
pub const JSONB_NULL_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
/// Pre-encoded JSONB bytes for top-level scalar `false`.
const JSONB_FALSE_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00];
/// Pre-encoded JSONB bytes for top-level scalar `true`.
const JSONB_TRUE_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00];
/// Pre-encoded JSONB bytes for empty array `[]`.
const JSONB_EMPTY_ARRAY_BYTES: [u8; 4] = ARRAY_CONTAINER_TAG.to_be_bytes();
/// Pre-encoded JSONB bytes for empty object `{}`.
const JSONB_EMPTY_OBJECT_BYTES: [u8; 4] = OBJECT_CONTAINER_TAG.to_be_bytes();

/// Precomputed constant prefix of a fixed-schema JSONB object:
/// `[4B header][4B * n key jentries][4B * n zeroed value jentries][sorted key bytes]`.
///
/// Writing the entire header, key JEntries, reserved value JEntry slots, and key
/// bytes for each row is then a single `extend_from_slice`.
pub struct ObjectTemplate {
    bytes: Vec<u8>,
    val_jentries_offset: usize,
}

impl ObjectTemplate {
    /// Builds an object template from keys that are already sorted and deduplicated.
    pub fn try_new<'a>(
        sorted_keys: impl ExactSizeIterator<Item = &'a [u8]>,
    ) -> Result<Self, Error> {
        let len = sorted_keys.len();
        let len_field = u32::try_from(len)
            .ok()
            .filter(|l| *l <= CONTAINER_HEADER_LEN_MASK)
            .ok_or(Error::ValueTooLarge)?;

        let keys: Vec<&[u8]> = sorted_keys.collect();
        let mut total_key_bytes = 0usize;
        for key in &keys {
            jentry(STRING_TAG, key.len())?;
            total_key_bytes = total_key_bytes.saturating_add(key.len());
        }

        let val_jentries_offset = 4 + 4 * len;
        let header_and_jentries_len = 4 + 8 * len;
        let mut bytes = Vec::with_capacity(header_and_jentries_len + total_key_bytes);
        bytes.extend_from_slice(&(OBJECT_CONTAINER_TAG | len_field).to_be_bytes());
        for key in &keys {
            let entry = jentry(STRING_TAG, key.len())?;
            bytes.extend_from_slice(&entry.to_be_bytes());
        }
        // Reserve zeroed slots for value JEntries.
        bytes.resize(header_and_jentries_len, 0);
        for key in &keys {
            bytes.extend_from_slice(key);
        }

        Ok(Self {
            bytes,
            val_jentries_offset,
        })
    }
}

#[inline]
pub fn enter_depth(depth: usize) -> Result<usize, Error> {
    if depth >= MAX_NESTING_DEPTH {
        Err(Error::RecursionLimitExceeded)
    } else {
        Ok(depth + 1)
    }
}

/// Verifies that an already-encoded JSONB container does not exceed `MAX_NESTING_DEPTH`
/// when embedded at `depth` enclosing containers.
///
/// Only checks container nesting depth: scalar headers return in O(1), and truncated or
/// malformed inputs return `Ok(())` so structural validation remains with the container
/// builder / surviving-entry check.
pub fn check_raw_depth(raw: &[u8], depth: usize) -> Result<(), Error> {
    let Some(header_bytes) = raw.get(0..4) else {
        return Ok(());
    };
    let header = u32::from_be_bytes(header_bytes.try_into().unwrap());
    let tag = header & CONTAINER_HEADER_TYPE_MASK;
    let len = (header & CONTAINER_HEADER_LEN_MASK) as usize;
    let (val_jentry_start, payload_start) = match tag {
        ARRAY_CONTAINER_TAG => (4usize, 4usize.saturating_add(4usize.saturating_mul(len))),
        OBJECT_CONTAINER_TAG => (
            4usize.saturating_add(4usize.saturating_mul(len)),
            4usize.saturating_add(8usize.saturating_mul(len)),
        ),
        _ => return Ok(()),
    };
    let next_depth = enter_depth(depth)?;
    if payload_start > raw.len() {
        return Ok(());
    }

    let mut offset = payload_start;
    if tag == OBJECT_CONTAINER_TAG {
        for i in 0..len {
            let jpos = 4 + 4 * i;
            let entry = u32::from_be_bytes(raw[jpos..jpos + 4].try_into().unwrap());
            let Some(next_off) = offset.checked_add((entry & JENTRY_LEN_MASK) as usize) else {
                return Ok(());
            };
            offset = next_off;
        }
        if offset > raw.len() {
            return Ok(());
        }
    }

    for i in 0..len {
        let jpos = val_jentry_start + 4 * i;
        let entry = u32::from_be_bytes(raw[jpos..jpos + 4].try_into().unwrap());
        let elen = (entry & JENTRY_LEN_MASK) as usize;
        let Some(end) = offset.checked_add(elen) else {
            return Ok(());
        };
        if end > raw.len() {
            return Ok(());
        }
        if entry & JENTRY_TYPE_MASK == CONTAINER_TAG {
            check_raw_depth(&raw[offset..end], next_depth)?;
        }
        offset = end;
    }
    Ok(())
}

#[inline]
fn jentry(tag: u32, len: usize) -> Result<u32, Error> {
    u32::try_from(len)
        .ok()
        .filter(|len| *len <= JENTRY_LEN_MASK)
        .map(|len| tag | len)
        .ok_or(Error::ValueTooLarge)
}

/// Streaming single-buffer JSONB encoder.
pub struct JsonbBufWriter {
    buf: Vec<u8>,
}

impl JsonbBufWriter {
    #[inline]
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub fn truncate(&mut self, len: usize) {
        self.buf.truncate(len);
    }

    #[inline]
    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }

    #[inline]
    pub fn buf_mut(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    #[inline]
    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Writes a precomputed object template and returns the buffer index of the first
    /// reserved value `JEntry` slot.
    #[inline]
    pub fn begin_templated_object(&mut self, template: &ObjectTemplate) -> usize {
        let base = self.buf.len();
        self.buf.extend_from_slice(&template.bytes);
        base + template.val_jentries_offset
    }

    #[inline]
    pub fn begin_array(&mut self, len: usize) -> Result<usize, Error> {
        self.begin_container(ARRAY_CONTAINER_TAG, len, 1)
    }

    #[inline]
    pub fn begin_object(&mut self, len: usize) -> Result<usize, Error> {
        self.begin_container(OBJECT_CONTAINER_TAG, len, 2)
    }

    #[inline]
    fn begin_container(
        &mut self,
        tag: u32,
        len: usize,
        jentries_per_member: usize,
    ) -> Result<usize, Error> {
        let len_field = u32::try_from(len)
            .ok()
            .filter(|len| *len <= CONTAINER_HEADER_LEN_MASK)
            .ok_or(Error::ValueTooLarge)?;
        self.buf.extend_from_slice(&(tag | len_field).to_be_bytes());
        let index = self.buf.len();
        self.buf.resize(index + 4 * jentries_per_member * len, 0);
        Ok(index)
    }

    #[inline]
    pub fn set_jentry(&mut self, index: &mut usize, entry: u32) {
        self.buf[*index..*index + 4].copy_from_slice(&entry.to_be_bytes());
        *index += 4;
    }

    #[inline]
    pub fn write_object_key(&mut self, index: &mut usize, key: &[u8]) -> Result<(), Error> {
        let entry = jentry(STRING_TAG, key.len())?;
        self.set_jentry(index, entry);
        self.buf.extend_from_slice(key);
        Ok(())
    }

    #[inline]
    pub fn finish_container_member(byte_len: usize) -> Result<u32, Error> {
        jentry(CONTAINER_TAG, byte_len)
    }

    // --- Top-level row helpers ---

    #[inline]
    pub fn write_null_row(&mut self) {
        self.buf.extend_from_slice(&JSONB_NULL_BYTES);
    }

    #[inline]
    pub fn write_bool_row(&mut self, v: bool) {
        self.buf.extend_from_slice(if v {
            &JSONB_TRUE_BYTES
        } else {
            &JSONB_FALSE_BYTES
        });
    }

    #[inline]
    pub fn write_empty_array_row(&mut self) {
        self.buf.extend_from_slice(&JSONB_EMPTY_ARRAY_BYTES);
    }

    #[inline]
    pub fn write_empty_object_row(&mut self) {
        self.buf.extend_from_slice(&JSONB_EMPTY_OBJECT_BYTES);
    }

    /// Writes a top-level scalar container (`SCALAR_CONTAINER_TAG` + `JEntry` + payload)
    /// directly in place using any member encoder.
    #[inline]
    pub fn write_scalar_row(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<u32, Error>,
    ) -> Result<(), Error> {
        let header_pos = self.buf.len();
        self.buf.extend_from_slice(&JSONB_NULL_BYTES);
        let entry = f(self)?;
        self.buf[header_pos + 4..header_pos + 8].copy_from_slice(&entry.to_be_bytes());
        Ok(())
    }

    // --- Direct member encoders (payload only, returning JEntry) ---

    #[inline]
    pub fn write_null_member(&self) -> u32 {
        NULL_JENTRY
    }

    #[inline]
    pub fn write_bool_member(&self, v: bool) -> u32 {
        if v { TRUE_JENTRY } else { FALSE_JENTRY }
    }

    #[inline]
    pub fn write_empty_array_member(&mut self) -> Result<u32, Error> {
        self.buf.extend_from_slice(&JSONB_EMPTY_ARRAY_BYTES);
        Ok(CONTAINER_TAG | 4)
    }

    #[inline]
    pub fn write_empty_object_member(&mut self) -> Result<u32, Error> {
        self.buf.extend_from_slice(&JSONB_EMPTY_OBJECT_BYTES);
        Ok(CONTAINER_TAG | 4)
    }

    #[inline]
    pub fn write_str_member(&mut self, s: &[u8]) -> Result<u32, Error> {
        let entry = jentry(STRING_TAG, s.len())?;
        self.buf.extend_from_slice(s);
        Ok(entry)
    }

    #[inline]
    pub fn write_binary_member(&mut self, b: &[u8]) -> Result<u32, Error> {
        let entry = jentry(EXTENSION_TAG, b.len().saturating_add(1))?;
        self.buf.push(EXTENSION_BINARY);
        self.buf.extend_from_slice(b);
        Ok(entry)
    }

    #[inline]
    pub fn write_i64_member(&mut self, v: i64) -> Result<u32, Error> {
        if v == 0 {
            self.buf.push(NUMBER_ZERO);
            return Ok(NUMBER_TAG | 1);
        }
        self.buf.push(NUMBER_INT);
        let len = if v >= i8::MIN as i64 && v <= i8::MAX as i64 {
            self.buf.push(v as i8 as u8);
            2
        } else if v >= i16::MIN as i64 && v <= i16::MAX as i64 {
            self.buf.extend_from_slice(&(v as i16).to_be_bytes());
            3
        } else if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
            self.buf.extend_from_slice(&(v as i32).to_be_bytes());
            5
        } else {
            self.buf.extend_from_slice(&v.to_be_bytes());
            9
        };
        Ok(NUMBER_TAG | len)
    }

    #[inline]
    pub fn write_u64_member(&mut self, v: u64) -> Result<u32, Error> {
        if v == 0 {
            self.buf.push(NUMBER_ZERO);
            return Ok(NUMBER_TAG | 1);
        }
        self.buf.push(NUMBER_UINT);
        let len = if v <= u8::MAX as u64 {
            self.buf.push(v as u8);
            2
        } else if v <= u16::MAX as u64 {
            self.buf.extend_from_slice(&(v as u16).to_be_bytes());
            3
        } else if v <= u32::MAX as u64 {
            self.buf.extend_from_slice(&(v as u32).to_be_bytes());
            5
        } else {
            self.buf.extend_from_slice(&v.to_be_bytes());
            9
        };
        Ok(NUMBER_TAG | len)
    }

    #[inline]
    pub fn write_f64_member(&mut self, v: f64) -> Result<u32, Error> {
        if v.is_nan() {
            self.buf.push(NUMBER_NAN);
            return Ok(NUMBER_TAG | 1);
        }
        if v.is_infinite() {
            self.buf.push(if v.is_sign_negative() {
                NUMBER_NEG_INF
            } else {
                NUMBER_INF
            });
            return Ok(NUMBER_TAG | 1);
        }
        self.buf.push(NUMBER_FLOAT);
        self.buf.extend_from_slice(&v.to_be_bytes());
        Ok(NUMBER_TAG | 9)
    }

    #[inline]
    pub fn write_decimal64_member(&mut self, scale: u8, value: i64) -> Result<u32, Error> {
        Decimal64::new(scale, value)?;
        self.buf.push(NUMBER_DECIMAL);
        self.buf.extend_from_slice(&value.to_be_bytes());
        self.buf.push(scale);
        Ok(NUMBER_TAG | 10)
    }

    #[inline]
    pub fn write_decimal128_member(&mut self, scale: u8, value: i128) -> Result<u32, Error> {
        Decimal128::new(scale, value)?;
        self.buf.push(NUMBER_DECIMAL);
        self.buf.extend_from_slice(&value.to_be_bytes());
        self.buf.push(scale);
        Ok(NUMBER_TAG | 18)
    }

    #[inline]
    pub fn write_decimal256_member(&mut self, scale: u8, value: i256) -> Result<u32, Error> {
        Decimal256::new(scale, value)?;
        self.buf.push(NUMBER_DECIMAL);
        self.buf.extend_from_slice(&value.to_be_bytes());
        self.buf.push(scale);
        Ok(NUMBER_TAG | 34)
    }

    #[inline]
    pub fn write_date_member(&mut self, days: i32) -> Result<u32, Error> {
        self.buf.push(EXTENSION_DATE);
        self.buf.extend_from_slice(&days.to_be_bytes());
        Ok(EXTENSION_TAG | 5)
    }

    #[inline]
    pub fn write_timestamp_member(&mut self, micros: i64) -> Result<u32, Error> {
        self.buf.push(EXTENSION_TIMESTAMP);
        self.buf.extend_from_slice(&micros.to_be_bytes());
        Ok(EXTENSION_TAG | 9)
    }

    #[inline]
    pub fn write_timestamp_tz_member(&mut self, micros: i64, offset: i32) -> Result<u32, Error> {
        self.buf.push(EXTENSION_TIMESTAMP_TZ);
        self.buf.extend_from_slice(&micros.to_be_bytes());
        self.buf.extend_from_slice(&offset.to_be_bytes());
        Ok(EXTENSION_TAG | 13)
    }

    #[inline]
    pub fn write_timestamp_ntz_member(&mut self, micros: i64) -> Result<u32, Error> {
        self.buf.push(EXTENSION_TIMESTAMP_NTZ);
        self.buf.extend_from_slice(&micros.to_be_bytes());
        Ok(EXTENSION_TAG | 9)
    }

    #[inline]
    pub fn write_interval_member(
        &mut self,
        months: i32,
        days: i32,
        micros: i64,
    ) -> Result<u32, Error> {
        self.buf.push(EXTENSION_INTERVAL);
        self.buf.extend_from_slice(&months.to_be_bytes());
        self.buf.extend_from_slice(&days.to_be_bytes());
        self.buf.extend_from_slice(&micros.to_be_bytes());
        Ok(EXTENSION_TAG | 17)
    }

    /// Appends an already-encoded JSONB value (`raw`) as a container member:
    /// a container whole, a scalar as its `JEntry` and payload.
    #[inline]
    pub fn append_encoded_member(&mut self, raw: &[u8]) -> Result<u32, Error> {
        let word = |at: usize| {
            raw.get(at..at + 4)
                .map(|bytes| u32::from_be_bytes(bytes.try_into().unwrap()))
                .ok_or(Error::InvalidJsonb)
        };
        if word(0)? & CONTAINER_HEADER_TYPE_MASK != SCALAR_CONTAINER_TAG {
            self.buf.extend_from_slice(raw);
            return jentry(CONTAINER_TAG, raw.len());
        }
        let entry = word(4)?;
        self.buf.extend_from_slice(&raw[8..]);
        Ok(entry)
    }

    /// Appends raw JSONB bytes as a container member without intermediate container allocation.
    #[inline]
    pub fn append_raw_member(&mut self, raw: &[u8]) -> Option<u32> {
        let (header_type, _) = validate_header(raw)?;
        if header_type == SCALAR_CONTAINER_TAG {
            let (type_code, length) = decode_jentry(read_be_u32(raw, 4)?)?;
            if type_code == CONTAINER_TAG {
                return None;
            }
            let payload = raw.get(8..8usize.checked_add(length)?)?;
            self.buf.extend_from_slice(payload);
            Some(type_code | (length as u32))
        } else {
            let entry = jentry(CONTAINER_TAG, raw.len()).ok()?;
            self.buf.extend_from_slice(raw);
            Some(entry)
        }
    }

    /// Appends untrusted JSONB bytes as a container member, validating via `jsonb`
    /// and enforcing the remaining nesting depth budget at `depth` enclosing containers.
    #[inline]
    pub fn append_raw_variant_member(&mut self, raw: &[u8], depth: usize) -> Result<u32, Error> {
        let array = OwnedJsonb::build_array([RawJsonb::new(raw)])?;
        check_raw_depth(raw, depth)?;
        let array = array.as_ref();
        let entry = u32::from_be_bytes(array[4..8].try_into().unwrap());
        self.buf.extend_from_slice(&array[8..]);
        Ok(entry)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use jsonb::Date;
    use jsonb::Interval;
    use jsonb::Number;
    use jsonb::Timestamp;
    use jsonb::TimestampNtz;
    use jsonb::TimestampTz;
    use jsonb::Value;

    use super::*;

    fn encode_ref(value: &Value<'_>) -> Vec<u8> {
        let mut buf = Vec::new();
        value.write_to_vec(&mut buf).unwrap();
        buf
    }

    fn encode_row(f: impl FnOnce(&mut JsonbBufWriter) -> Result<(), Error>) -> Vec<u8> {
        let mut w = JsonbBufWriter::with_capacity(0);
        f(&mut w).unwrap();
        w.into_vec()
    }

    #[test]
    fn test_scalar_rows_match_jsonb_encoder() {
        assert_eq!(
            encode_row(|w| {
                w.write_null_row();
                Ok(())
            }),
            encode_ref(&Value::Null)
        );
        assert_eq!(
            encode_row(|w| {
                w.write_bool_row(true);
                Ok(())
            }),
            encode_ref(&Value::Bool(true))
        );
        assert_eq!(
            encode_row(|w| {
                w.write_bool_row(false);
                Ok(())
            }),
            encode_ref(&Value::Bool(false))
        );
        assert_eq!(
            encode_row(|w| {
                w.write_empty_array_row();
                Ok(())
            }),
            encode_ref(&Value::Array(vec![]))
        );
        assert_eq!(
            encode_row(|w| {
                w.write_empty_object_row();
                Ok(())
            }),
            encode_ref(&Value::Object(BTreeMap::new()))
        );

        for s in ["", "ascii", "中文🚀", "a\0b\nc"] {
            let actual = encode_row(|w| w.write_scalar_row(|w| w.write_str_member(s.as_bytes())));
            assert_eq!(actual, encode_ref(&Value::String(s.into())));
        }

        for b in [b"".as_slice(), b"\x00", b"\x00\x01\xfe\xff"] {
            let actual = encode_row(|w| w.write_scalar_row(|w| w.write_binary_member(b)));
            assert_eq!(actual, encode_ref(&Value::Binary(b)));
        }

        // Every compact integer width boundary for i64.
        for v in [
            0i64,
            1,
            -1,
            i8::MIN as i64,
            i8::MAX as i64,
            i8::MIN as i64 - 1,
            i8::MAX as i64 + 1,
            i16::MIN as i64,
            i16::MAX as i64,
            i16::MIN as i64 - 1,
            i16::MAX as i64 + 1,
            i32::MIN as i64,
            i32::MAX as i64,
            i32::MIN as i64 - 1,
            i32::MAX as i64 + 1,
            i64::MIN,
            i64::MAX,
        ] {
            let actual = encode_row(|w| w.write_scalar_row(|w| w.write_i64_member(v)));
            assert_eq!(
                actual,
                encode_ref(&Value::Number(Number::Int64(v))),
                "i64={v}"
            );
        }

        // Every compact integer width boundary for u64.
        for v in [
            0u64,
            1,
            u8::MAX as u64,
            u8::MAX as u64 + 1,
            u16::MAX as u64,
            u16::MAX as u64 + 1,
            u32::MAX as u64,
            u32::MAX as u64 + 1,
            u64::MAX,
        ] {
            let actual = encode_row(|w| w.write_scalar_row(|w| w.write_u64_member(v)));
            assert_eq!(
                actual,
                encode_ref(&Value::Number(Number::UInt64(v))),
                "u64={v}"
            );
        }

        // Floats including signed zero, subnormals, NaN, and infinities.
        for v in [
            0.0f64,
            -0.0,
            1.5,
            -42.125,
            5e-324,
            f64::MIN_POSITIVE,
            f64::MIN,
            f64::MAX,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            let actual = encode_row(|w| w.write_scalar_row(|w| w.write_f64_member(v)));
            assert_eq!(
                actual,
                encode_ref(&Value::Number(Number::Float64(v))),
                "f64={v}"
            );
        }

        // Decimals (64, 128, 256).
        let d64 = encode_row(|w| w.write_scalar_row(|w| w.write_decimal64_member(2, -12345)));
        assert_eq!(
            d64,
            encode_ref(&Value::Number(Number::Decimal64(Decimal64 {
                scale: 2,
                value: -12345
            })))
        );
        let d128 = encode_row(|w| {
            w.write_scalar_row(|w| w.write_decimal128_member(6, 987_654_321_012_345_678_901i128))
        });
        assert_eq!(
            d128,
            encode_ref(&Value::Number(Number::Decimal128(Decimal128 {
                scale: 6,
                value: 987_654_321_012_345_678_901i128
            })))
        );
        let d256 = encode_row(|w| {
            w.write_scalar_row(|w| w.write_decimal256_member(4, i256::from(-999_999_999i64)))
        });
        assert_eq!(
            d256,
            encode_ref(&Value::Number(Number::Decimal256(Decimal256 {
                scale: 4,
                value: i256::from(-999_999_999i64)
            })))
        );

        // Date, Timestamp, TimestampTz, TimestampNtz, Interval.
        assert_eq!(
            encode_row(|w| w.write_scalar_row(|w| w.write_date_member(-365))),
            encode_ref(&Value::Date(Date { value: -365 }))
        );
        assert_eq!(
            encode_row(|w| w.write_scalar_row(|w| w.write_timestamp_member(1_700_000_000_123_456))),
            encode_ref(&Value::Timestamp(Timestamp {
                value: 1_700_000_000_123_456
            }))
        );
        assert_eq!(
            encode_row(|w| w
                .write_scalar_row(|w| w.write_timestamp_tz_member(1_700_000_000_000_000, -10800))),
            encode_ref(&Value::TimestampTz(TimestampTz {
                value: 1_700_000_000_000_000,
                offset: -10800
            }))
        );
        assert_eq!(
            encode_row(|w| w.write_scalar_row(|w| w.write_timestamp_ntz_member(-42))),
            encode_ref(&Value::TimestampNtz(TimestampNtz { value: -42 }))
        );
        assert_eq!(
            encode_row(|w| w.write_scalar_row(|w| w.write_interval_member(-2, 15, 999_000))),
            encode_ref(&Value::Interval(Interval {
                months: -2,
                days: 15,
                micros: 999_000
            }))
        );
    }

    #[test]
    fn test_object_template_and_nested_containers_match_jsonb() {
        let tmpl =
            ObjectTemplate::try_new([b"a".as_slice(), b"arr", b"empty", b"z"].into_iter()).unwrap();

        let actual = encode_row(|w| {
            let mut j = w.begin_templated_object(&tmpl);

            let e0 = w.write_i64_member(42)?;
            w.set_jentry(&mut j, e0);

            let arr_start = w.len();
            let mut aj = w.begin_array(3)?;
            let a0 = w.write_null_member();
            w.set_jentry(&mut aj, a0);
            let a1 = w.write_bool_member(true);
            w.set_jentry(&mut aj, a1);
            let a2 = w.write_str_member(b"hi")?;
            w.set_jentry(&mut aj, a2);
            let e1 = JsonbBufWriter::finish_container_member(w.len() - arr_start)?;
            w.set_jentry(&mut j, e1);

            let e2 = w.write_empty_object_member()?;
            w.set_jentry(&mut j, e2);

            let e3 = w.write_empty_array_member()?;
            w.set_jentry(&mut j, e3);
            Ok(())
        });

        let mut expected_obj = BTreeMap::new();
        expected_obj.insert("a".to_string(), Value::Number(Number::Int64(42)));
        expected_obj.insert(
            "arr".to_string(),
            Value::Array(vec![
                Value::Null,
                Value::Bool(true),
                Value::String("hi".into()),
            ]),
        );
        expected_obj.insert("empty".to_string(), Value::Object(BTreeMap::new()));
        expected_obj.insert("z".to_string(), Value::Array(vec![]));

        assert_eq!(actual, encode_ref(&Value::Object(expected_obj)));
        // Also verify RawJsonb round-trip decoding.
        assert!(RawJsonb::new(&actual).to_value().is_ok());

        // Empty ObjectTemplate matches empty object.
        let empty_tmpl = ObjectTemplate::try_new(std::iter::empty()).unwrap();
        let empty_actual = encode_row(|w| {
            let _ = w.begin_templated_object(&empty_tmpl);
            Ok(())
        });
        assert_eq!(empty_actual, encode_ref(&Value::Object(BTreeMap::new())));
    }

    #[test]
    fn test_append_encoded_and_raw_variant_members() {
        let scalar_raw = encode_ref(&Value::String("nested".into()));
        let obj_raw = encode_ref(&Value::Object(BTreeMap::from([(
            "k".to_string(),
            Value::Bool(false),
        )])));

        let actual = encode_row(|w| {
            let mut j = w.begin_array(3)?;
            let e0 = w.append_encoded_member(&scalar_raw)?;
            w.set_jentry(&mut j, e0);
            let e1 = w.append_encoded_member(&obj_raw)?;
            w.set_jentry(&mut j, e1);
            let e2 = w.append_raw_variant_member(&obj_raw, 1)?;
            w.set_jentry(&mut j, e2);
            Ok(())
        });

        let expected = encode_ref(&Value::Array(vec![
            Value::String("nested".into()),
            Value::Object(BTreeMap::from([("k".to_string(), Value::Bool(false))])),
            Value::Object(BTreeMap::from([("k".to_string(), Value::Bool(false))])),
        ]));
        assert_eq!(actual, expected);

        // Truncated/corrupt bytes must error.
        let mut w = JsonbBufWriter::with_capacity(0);
        assert!(w.append_encoded_member(&[0x20]).is_err());
        assert!(w.append_raw_variant_member(&[0xFF, 0xFF], 1).is_err());

        // Embedded depth budget: 1-level object at depth 511 succeeds (total 512), at 512 fails (513).
        assert!(check_raw_depth(&obj_raw, MAX_NESTING_DEPTH - 1).is_ok());
        assert_eq!(
            check_raw_depth(&obj_raw, MAX_NESTING_DEPTH),
            Err(Error::RecursionLimitExceeded)
        );
        assert_eq!(
            w.append_raw_variant_member(&obj_raw, MAX_NESTING_DEPTH),
            Err(Error::RecursionLimitExceeded)
        );

        // High bit (bit 31) on a JEntry is masked out by jsonb's decoder, so check_raw_depth
        // must still walk nested containers behind it rather than exiting early.
        let mut nested_arr = encode_ref(&Value::Array(vec![Value::Array(vec![])]));
        // Set bit 31 on the outer array's single JEntry at bytes 4..8.
        nested_arr[4] |= 0x80;
        assert!(RawJsonb::new(&nested_arr).to_value().is_ok());
        // 2-level nested array at depth 510 -> total 512 (ok); at depth 511 -> total 513 (err).
        assert!(check_raw_depth(&nested_arr, MAX_NESTING_DEPTH - 2).is_ok());
        assert_eq!(
            check_raw_depth(&nested_arr, MAX_NESTING_DEPTH - 1),
            Err(Error::RecursionLimitExceeded)
        );
    }

    #[test]
    fn test_limits_and_error_cases() {
        // Depth limit: 0..511 succeeds (512 levels), 512 fails.
        for d in 0..MAX_NESTING_DEPTH {
            assert_eq!(enter_depth(d), Ok(d + 1));
        }
        assert_eq!(
            enter_depth(MAX_NESTING_DEPTH),
            Err(Error::RecursionLimitExceeded)
        );

        // JEntry 28-bit length limit.
        assert!(jentry(STRING_TAG, JENTRY_LEN_MASK as usize).is_ok());
        assert_eq!(
            jentry(STRING_TAG, JENTRY_LEN_MASK as usize + 1),
            Err(Error::ValueTooLarge)
        );

        // Container 29-bit element count limit.
        let mut w = JsonbBufWriter::with_capacity(0);
        assert_eq!(
            w.begin_array(CONTAINER_HEADER_LEN_MASK as usize + 1),
            Err(Error::ValueTooLarge)
        );
        assert_eq!(
            w.begin_object(CONTAINER_HEADER_LEN_MASK as usize + 1),
            Err(Error::ValueTooLarge)
        );

        // Out-of-precision decimals must be rejected without writing bytes.
        let before = w.len();
        assert!(w.write_decimal64_member(20, 1).is_err());
        assert!(w.write_decimal128_member(40, 1).is_err());
        assert!(w.write_decimal256_member(80, i256::from(1)).is_err());
        assert_eq!(w.len(), before);
    }
}
