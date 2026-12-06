// Copyright 2026 Datafuse Labs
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
pub const JENTRY_LEN_MASK: u32 = 0x0FFF_FFFF;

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
pub const MAX_NESTING_DEPTH: usize = 512;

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

#[inline]
pub fn jentry(tag: u32, len: usize) -> Result<u32, Error> {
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

    /// Appends untrusted JSONB bytes as a container member, validating via `jsonb`.
    #[inline]
    pub fn append_raw_variant_member(&mut self, raw: &[u8]) -> Result<u32, Error> {
        let array = OwnedJsonb::build_array([RawJsonb::new(raw)])?;
        let array = array.as_ref();
        let entry = u32::from_be_bytes(array[4..8].try_into().unwrap());
        self.buf.extend_from_slice(&array[8..]);
        Ok(entry)
    }
}
