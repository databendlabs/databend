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

//! Zero-intermediate-text binary conversion between Apache Parquet `Variant` and Databend `JSONB`.
//!
//! Eliminates the `Variant -> UTF-8 JSON String -> JSONB` and `JSONB -> UTF-8 JSON String -> Variant`
//! text serialization/parsing bridge on both scan and write paths.

use chrono::DateTime;
use chrono::Duration;
use chrono::NaiveDate;
use chrono::NaiveTime;
use chrono::Timelike;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use jsonb::ArrayVisit;
use jsonb::DuplicateKeyPolicy;
use jsonb::ExtensionValue;
use jsonb::JSONB_NULL;
use jsonb::Leaf;
use jsonb::LeafKind;
use jsonb::LeafSpan;
use jsonb::LeafValue;
use jsonb::LeafVisitor;
use jsonb::Number;
use jsonb::ObjectVisit;
use jsonb::RawJsonb;
use jsonb::ValueWriter;
use jsonb::write_jsonb_to;
use parquet_variant::BuilderSpecificState;
use parquet_variant::ListBuilder;
use parquet_variant::ObjectBuilder;
use parquet_variant::ShortString;
use parquet_variant::Variant;
use parquet_variant::VariantBuilderExt;
use parquet_variant::VariantDecimal4;
use parquet_variant::VariantDecimal8;
use parquet_variant::VariantDecimal16;
use parquet_variant_compute::VariantArrayBuilder;

const UNIX_EPOCH_DATE: NaiveDate = match NaiveDate::from_ymd_opt(1970, 1, 1) {
    Some(d) => d,
    None => unreachable!(),
};

/// Appends the binary `JSONB` encoding of `variant` to `out` without intermediate JSON text.
pub fn write_variant_to_jsonb_vec(variant: &Variant<'_, '_>, out: &mut Vec<u8>) -> Result<()> {
    if matches!(variant, Variant::Null) {
        out.extend_from_slice(JSONB_NULL);
        return Ok(());
    }
    write_jsonb_to(out, |w| write_variant_node(variant, w)).map_err(|e| {
        ErrorCode::ParquetFileInvalid(format!("Failed to encode Parquet Variant into JSONB: {e}"))
    })
}

fn write_variant_node(
    variant: &Variant<'_, '_>,
    w: &mut ValueWriter<'_>,
) -> std::result::Result<(), jsonb::Error> {
    match variant {
        Variant::Null => w.null(),
        Variant::BooleanTrue => w.boolean(true),
        Variant::BooleanFalse => w.boolean(false),
        Variant::Int8(i) => w.int64(i64::from(*i)),
        Variant::Int16(i) => w.int64(i64::from(*i)),
        Variant::Int32(i) => w.int64(i64::from(*i)),
        Variant::Int64(i) => w.int64(*i),
        Variant::Float(f) => {
            if f.is_finite() {
                w.float64(f64::from(*f))
            } else {
                Err(jsonb::Error::InvalidJson)
            }
        }
        Variant::Double(d) => {
            if d.is_finite() {
                w.float64(*d)
            } else {
                Err(jsonb::Error::InvalidJson)
            }
        }
        Variant::Decimal4(d) => w.decimal64(d.scale(), i64::from(d.integer())),
        Variant::Decimal8(d) => w.decimal64(d.scale(), d.integer()),
        Variant::Decimal16(d) => w.decimal128(d.scale(), d.integer()),
        Variant::String(s) => w.string(s),
        Variant::ShortString(s) => w.string(s.as_str()),
        Variant::Date(date) => {
            let days = i32::try_from((*date - UNIX_EPOCH_DATE).num_days())
                .map_err(|_| jsonb::Error::InvalidJsonb)?;
            w.date(days)
        }
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => {
            w.timestamp(ts.timestamp_micros())
        }
        Variant::TimestampNtzMicros(ts) | Variant::TimestampNtzNanos(ts) => {
            w.timestamp_ntz(ts.and_utc().timestamp_micros())
        }
        Variant::Time(time) => {
            let formatted = format_time_ntz(*time);
            w.string(&formatted)
        }
        Variant::Binary(bytes) => w.binary(bytes),
        Variant::Uuid(uuid) => {
            let formatted = uuid.to_string();
            w.string(&formatted)
        }
        Variant::List(list) => w.array(list.len(), |idx, elem_w| {
            let elem = list.get(idx).ok_or(jsonb::Error::InvalidJson)?;
            write_variant_node(&elem, elem_w)
        }),
        Variant::Object(obj) => {
            let len = obj.len();
            if len == 0 {
                return w.object(0, |_| Ok(()));
            }
            // Validated Parquet Variant objects store field names in strictly sorted order.
            let is_sorted = (1..len).all(|i| obj.field_name(i - 1) <= obj.field_name(i));
            if is_sorted {
                let keys = (0..len).map(|i| obj.field_name(i).unwrap_or(""));
                w.object_from_sorted_keys(keys, DuplicateKeyPolicy::KeepLast, |idx, val_w| {
                    let fv = obj.field(idx).ok_or(jsonb::Error::InvalidObject)?;
                    write_variant_node(&fv, val_w)
                })
            } else {
                let mut pairs: Vec<(&str, usize)> = (0..len)
                    .map(|i| (obj.field_name(i).unwrap_or(""), i))
                    .collect();
                pairs.sort_by(|a, b| a.0.cmp(b.0));
                pairs.dedup_by(|a, b| {
                    if a.0 == b.0 {
                        b.1 = a.1;
                        true
                    } else {
                        false
                    }
                });
                let sorted_keys = pairs.iter().map(|(k, _)| *k);
                w.object_from_sorted_keys(
                    sorted_keys,
                    DuplicateKeyPolicy::KeepLast,
                    |sorted_idx, val_w| {
                        let orig_idx = pairs[sorted_idx].1;
                        let fv = obj.field(orig_idx).ok_or(jsonb::Error::InvalidObject)?;
                        write_variant_node(&fv, val_w)
                    },
                )
            }
        }
    }
}

fn format_time_ntz(time: NaiveTime) -> String {
    let micros = time.nanosecond() / 1_000;
    if micros == 0 {
        time.format("%H:%M:%S").to_string()
    } else {
        let frac = format!("{micros:06}");
        let trimmed = frac.trim_end_matches('0');
        format!("{}.{}", time.format("%H:%M:%S"), trimmed)
    }
}

#[derive(Clone, Copy, Debug)]
enum SpanTapeEvent {
    StartObject,
    Key { offset: u32, len: u32 },
    EndObject,
    StartArray,
    EndArray,
    Leaf(LeafSpan),
}

struct JsonbTapeVisitor<'a> {
    doc_base: usize,
    doc_len: usize,
    tape: &'a mut Vec<SpanTapeEvent>,
    key_outside_doc: bool,
}

impl<'doc> LeafVisitor<'doc> for JsonbTapeVisitor<'_> {
    type Node = ();

    fn object(&mut self, _node: (), _len: usize) -> ObjectVisit {
        self.tape.push(SpanTapeEvent::StartObject);
        ObjectVisit::Members
    }

    fn member(&mut self, _parent: (), key: &'doc str) {
        let key_addr = key.as_ptr() as usize;
        let offset = key_addr.wrapping_sub(self.doc_base);
        if offset.saturating_add(key.len()) <= self.doc_len
            && let (Ok(off32), Ok(len32)) = (u32::try_from(offset), u32::try_from(key.len()))
        {
            self.tape.push(SpanTapeEvent::Key {
                offset: off32,
                len: len32,
            });
        } else {
            self.key_outside_doc = true;
        }
    }

    fn end_object(&mut self, _node: ()) {
        self.tape.push(SpanTapeEvent::EndObject);
    }

    fn array(&mut self, _node: (), _len: usize) -> ArrayVisit {
        self.tape.push(SpanTapeEvent::StartArray);
        ArrayVisit::Elements
    }

    fn end_array(&mut self, _node: ()) {
        self.tape.push(SpanTapeEvent::EndArray);
    }

    fn leaf(&mut self, _node: (), leaf: Leaf<'doc>) {
        self.tape.push(SpanTapeEvent::Leaf(leaf.span()));
    }
}

/// Reusable zero-per-row-allocation binary `JSONB -> Parquet Variant` encoder.
#[derive(Default)]
pub struct JsonbToVariantEncoder {
    tape: Vec<SpanTapeEvent>,
}

impl JsonbToVariantEncoder {
    pub fn new() -> Self {
        Self {
            tape: Vec::with_capacity(64),
        }
    }

    pub fn append_raw_jsonb(
        &mut self,
        raw_bytes: &[u8],
        row: usize,
        builder: &mut VariantArrayBuilder,
    ) -> Result<()> {
        if raw_bytes == JSONB_NULL {
            builder.append_variant(Variant::Null);
            return Ok(());
        }

        if self.try_encode_binary_jsonb(raw_bytes, row, builder)? {
            return Ok(());
        }

        // Fallback for non-binary raw UTF-8 JSON inputs: parse via `jsonb::parse_owned_jsonb`
        // (preserving exact 256-bit decimals) and run the exact same lossless Variant encoder.
        let owned = jsonb::parse_owned_jsonb(raw_bytes).map_err(|e| {
            ErrorCode::BadDataValueType(format!(
                "Invalid JSONB payload when encoding Parquet Variant at row {row}: {e}"
            ))
        })?;
        if self.try_encode_binary_jsonb(owned.as_ref(), row, builder)? {
            return Ok(());
        }
        Err(ErrorCode::BadDataValueType(format!(
            "Failed to encode JSONB payload into Parquet Variant binary format at row {row}"
        )))
    }

    fn try_encode_binary_jsonb(
        &mut self,
        raw_bytes: &[u8],
        row: usize,
        builder: &mut VariantArrayBuilder,
    ) -> Result<bool> {
        self.tape.clear();
        let mut visitor = JsonbTapeVisitor {
            doc_base: raw_bytes.as_ptr() as usize,
            doc_len: raw_bytes.len(),
            tape: &mut self.tape,
            key_outside_doc: false,
        };
        if RawJsonb::new(raw_bytes)
            .visit_leaves((), &mut visitor)
            .is_ok()
            && !visitor.key_outside_doc
            && !self.tape.is_empty()
        {
            let mut cursor = 0usize;
            replay_root_value(&self.tape, &mut cursor, raw_bytes, row, builder)?;
            return Ok(true);
        }
        Ok(false)
    }
}

fn slice_key(raw_bytes: &[u8], offset: u32, len: u32, row: usize) -> Result<&str> {
    let start = offset as usize;
    let end = start.saturating_add(len as usize);
    let bytes = raw_bytes.get(start..end).ok_or_else(|| {
        ErrorCode::BadDataValueType(format!("Out-of-bounds JSONB key span at row {row}"))
    })?;
    std::str::from_utf8(bytes).map_err(|e| {
        ErrorCode::BadDataValueType(format!("Invalid UTF-8 JSONB key at row {row}: {e}"))
    })
}

fn compact_int_variant(i: i64) -> Variant<'static, 'static> {
    if let Ok(v) = i8::try_from(i) {
        Variant::Int8(v)
    } else if let Ok(v) = i16::try_from(i) {
        Variant::Int16(v)
    } else if let Ok(v) = i32::try_from(i) {
        Variant::Int32(v)
    } else {
        Variant::Int64(i)
    }
}

fn encode_decimal_i128(
    mut val: i128,
    mut scale: u8,
    row: usize,
) -> Result<Variant<'static, 'static>> {
    if let Ok(v32) = i32::try_from(val)
        && let Ok(vd) = VariantDecimal4::try_new(v32, scale)
    {
        return Ok(Variant::Decimal4(vd));
    }
    if let Ok(v64) = i64::try_from(val)
        && let Ok(vd) = VariantDecimal8::try_new(v64, scale)
    {
        return Ok(Variant::Decimal8(vd));
    }
    if let Ok(vd) = VariantDecimal16::try_new(val, scale) {
        return Ok(Variant::Decimal16(vd));
    }
    // Strip trailing fractional zeros only when needed to fit Parquet Variant's 38-digit limit
    // without losing mathematical precision.
    while scale > 0 && val % 10 == 0 {
        val /= 10;
        scale -= 1;
        if let Ok(vd) = VariantDecimal16::try_new(val, scale) {
            return Ok(Variant::Decimal16(vd));
        }
    }
    Err(ErrorCode::BadDataValueType(format!(
        "Decimal value exceeds Parquet Variant 38-digit precision limit at row {row}"
    )))
}

fn number_to_variant(num: Number, row: usize) -> Result<Variant<'static, 'static>> {
    match num {
        Number::Int64(i) => Ok(compact_int_variant(i)),
        Number::UInt64(u) => {
            if let Ok(i) = i64::try_from(u) {
                Ok(compact_int_variant(i))
            } else if let Ok(d) = VariantDecimal16::try_new(i128::from(u), 0) {
                Ok(Variant::Decimal16(d))
            } else {
                Err(ErrorCode::BadDataValueType(format!(
                    "UInt64 value {u} exceeds Parquet Variant precision limit at row {row}"
                )))
            }
        }
        Number::Float64(f) => {
            if f.is_finite() {
                Ok(Variant::Double(f))
            } else {
                Ok(Variant::Null)
            }
        }
        Number::Decimal64(d) => encode_decimal_i128(i128::from(d.value), d.scale, row),
        Number::Decimal128(d) => encode_decimal_i128(d.value, d.scale, row),
        Number::Decimal256(d) => {
            let mut val = d.value;
            let mut scale = d.scale;
            if let Ok(v128) = i128::try_from(val) {
                return encode_decimal_i128(v128, scale, row);
            }
            while scale > 0 && val % 10 == 0 {
                val /= 10;
                scale -= 1;
                if let Ok(v128) = i128::try_from(val) {
                    return encode_decimal_i128(v128, scale, row);
                }
            }
            Err(ErrorCode::BadDataValueType(format!(
                "Decimal256 value exceeds Parquet Variant 38-digit precision limit at row {row}"
            )))
        }
    }
}

fn string_to_variant<'a>(s: &'a str) -> Variant<'static, 'a> {
    match ShortString::try_new(s) {
        Ok(short) => Variant::ShortString(short),
        Err(_) => Variant::String(s),
    }
}

enum DecodedScalar<'a> {
    Borrowed(Variant<'static, 'a>),
    OwnedString(String),
    EmptyArray,
    EmptyObject,
}

fn decode_leaf_span<'a>(
    span: LeafSpan,
    raw_bytes: &'a [u8],
    row: usize,
) -> Result<DecodedScalar<'a>> {
    if span.is_empty_container() {
        return match span.kind() {
            LeafKind::Array => Ok(DecodedScalar::EmptyArray),
            LeafKind::Object => Ok(DecodedScalar::EmptyObject),
            _ => Err(ErrorCode::BadDataValueType(format!(
                "Unexpected empty container kind {:?} at row {row}",
                span.kind()
            ))),
        };
    }

    let val = span.value(raw_bytes).map_err(|e| {
        ErrorCode::BadDataValueType(format!("Invalid JSONB leaf at row {row}: {e}"))
    })?;
    Ok(match val {
        LeafValue::Null => DecodedScalar::Borrowed(Variant::Null),
        LeafValue::Bool(true) => DecodedScalar::Borrowed(Variant::BooleanTrue),
        LeafValue::Bool(false) => DecodedScalar::Borrowed(Variant::BooleanFalse),
        LeafValue::Number(n) => DecodedScalar::Borrowed(number_to_variant(n, row)?),
        LeafValue::String(s) => DecodedScalar::Borrowed(string_to_variant(s)),
        LeafValue::Extension(ext) => match ext {
            ExtensionValue::Binary(b) => DecodedScalar::Borrowed(Variant::Binary(b)),
            ExtensionValue::Date(d) => {
                match UNIX_EPOCH_DATE.checked_add_signed(Duration::days(i64::from(d.value))) {
                    Some(nd) => DecodedScalar::Borrowed(Variant::Date(nd)),
                    None => DecodedScalar::OwnedString(d.to_string()),
                }
            }
            ExtensionValue::Timestamp(ts) => match DateTime::from_timestamp_micros(ts.value) {
                Some(dt) => DecodedScalar::Borrowed(Variant::TimestampMicros(dt)),
                None => DecodedScalar::OwnedString(ts.to_string()),
            },
            ExtensionValue::TimestampNtz(ts) => match DateTime::from_timestamp_micros(ts.value) {
                Some(dt) => DecodedScalar::Borrowed(Variant::TimestampNtzMicros(dt.naive_utc())),
                None => DecodedScalar::OwnedString(ts.to_string()),
            },
            ExtensionValue::TimestampTz(ts) => DecodedScalar::OwnedString(ts.to_string()),
            ExtensionValue::Interval(iv) => DecodedScalar::OwnedString(iv.to_string()),
        },
        LeafValue::Array(_) => DecodedScalar::EmptyArray,
        LeafValue::Object(_) => DecodedScalar::EmptyObject,
        _ => DecodedScalar::Borrowed(Variant::Null),
    })
}

fn replay_root_value(
    tape: &[SpanTapeEvent],
    cursor: &mut usize,
    raw_bytes: &[u8],
    row: usize,
    builder: &mut VariantArrayBuilder,
) -> Result<()> {
    let ev = *tape.get(*cursor).ok_or_else(|| {
        ErrorCode::BadDataValueType(format!("Unexpected end of JSONB tape at row {row}"))
    })?;
    *cursor += 1;
    match ev {
        SpanTapeEvent::StartObject => {
            let mut obj = builder.new_object();
            replay_object_members(tape, cursor, raw_bytes, row, &mut obj)?;
            obj.finish();
            Ok(())
        }
        SpanTapeEvent::StartArray => {
            let mut list = builder.new_list();
            replay_array_elements(tape, cursor, raw_bytes, row, &mut list)?;
            list.finish();
            Ok(())
        }
        SpanTapeEvent::Leaf(span) => match decode_leaf_span(span, raw_bytes, row)? {
            DecodedScalar::Borrowed(v) => {
                builder.append_variant(v);
                Ok(())
            }
            DecodedScalar::OwnedString(s) => {
                builder.append_variant(string_to_variant(&s));
                Ok(())
            }
            DecodedScalar::EmptyArray => {
                builder.new_list().finish();
                Ok(())
            }
            DecodedScalar::EmptyObject => {
                builder.new_object().finish();
                Ok(())
            }
        },
        other => Err(ErrorCode::BadDataValueType(format!(
            "Invalid root JSONB tape event {other:?} at row {row}"
        ))),
    }
}

fn replay_object_members<S: BuilderSpecificState>(
    tape: &[SpanTapeEvent],
    cursor: &mut usize,
    raw_bytes: &[u8],
    row: usize,
    obj: &mut ObjectBuilder<'_, S>,
) -> Result<()> {
    loop {
        let ev = *tape.get(*cursor).ok_or_else(|| {
            ErrorCode::BadDataValueType(format!("Unclosed JSONB object at row {row}"))
        })?;
        *cursor += 1;
        match ev {
            SpanTapeEvent::EndObject => return Ok(()),
            SpanTapeEvent::Key { offset, len } => {
                let key = slice_key(raw_bytes, offset, len, row)?;
                let val_ev = *tape.get(*cursor).ok_or_else(|| {
                    ErrorCode::BadDataValueType(format!(
                        "Missing JSONB object member value for key '{key}' at row {row}"
                    ))
                })?;
                *cursor += 1;
                match val_ev {
                    SpanTapeEvent::StartObject => {
                        let mut child = obj.try_new_object(key).map_err(|e| {
                            ErrorCode::BadDataValueType(format!(
                                "Failed to build nested Variant object '{key}' at row {row}: {e}"
                            ))
                        })?;
                        replay_object_members(tape, cursor, raw_bytes, row, &mut child)?;
                        child.finish();
                    }
                    SpanTapeEvent::StartArray => {
                        let mut child = obj.try_new_list(key).map_err(|e| {
                            ErrorCode::BadDataValueType(format!(
                                "Failed to build nested Variant list '{key}' at row {row}: {e}"
                            ))
                        })?;
                        replay_array_elements(tape, cursor, raw_bytes, row, &mut child)?;
                        child.finish();
                    }
                    SpanTapeEvent::Leaf(span) => match decode_leaf_span(span, raw_bytes, row)? {
                        DecodedScalar::Borrowed(v) => {
                            obj.try_insert(key, v).map_err(|e| {
                                ErrorCode::BadDataValueType(format!(
                                    "Failed to insert Variant field '{key}' at row {row}: {e}"
                                ))
                            })?;
                        }
                        DecodedScalar::OwnedString(s) => {
                            obj.try_insert(key, string_to_variant(&s)).map_err(|e| {
                                ErrorCode::BadDataValueType(format!(
                                    "Failed to insert Variant string field '{key}' at row {row}: {e}"
                                ))
                            })?;
                        }
                        DecodedScalar::EmptyArray => {
                            let child = obj.try_new_list(key).map_err(|e| {
                                ErrorCode::BadDataValueType(format!(
                                    "Failed to build empty Variant list '{key}' at row {row}: {e}"
                                ))
                            })?;
                            child.finish();
                        }
                        DecodedScalar::EmptyObject => {
                            let child = obj.try_new_object(key).map_err(|e| {
                                ErrorCode::BadDataValueType(format!(
                                    "Failed to build empty Variant object '{key}' at row {row}: {e}"
                                ))
                            })?;
                            child.finish();
                        }
                    },
                    other => {
                        return Err(ErrorCode::BadDataValueType(format!(
                            "Invalid JSONB object member event {other:?} at row {row}"
                        )));
                    }
                }
            }
            other => {
                return Err(ErrorCode::BadDataValueType(format!(
                    "Expected JSONB object key or EndObject, got {other:?} at row {row}"
                )));
            }
        }
    }
}

fn replay_array_elements<S: BuilderSpecificState>(
    tape: &[SpanTapeEvent],
    cursor: &mut usize,
    raw_bytes: &[u8],
    row: usize,
    list: &mut ListBuilder<'_, S>,
) -> Result<()> {
    loop {
        let ev = *tape.get(*cursor).ok_or_else(|| {
            ErrorCode::BadDataValueType(format!("Unclosed JSONB array at row {row}"))
        })?;
        *cursor += 1;
        match ev {
            SpanTapeEvent::EndArray => return Ok(()),
            SpanTapeEvent::StartObject => {
                let mut child = list.new_object();
                replay_object_members(tape, cursor, raw_bytes, row, &mut child)?;
                child.finish();
            }
            SpanTapeEvent::StartArray => {
                let mut child = list.new_list();
                replay_array_elements(tape, cursor, raw_bytes, row, &mut child)?;
                child.finish();
            }
            SpanTapeEvent::Leaf(span) => match decode_leaf_span(span, raw_bytes, row)? {
                DecodedScalar::Borrowed(v) => {
                    list.try_append_value(v).map_err(|e| {
                        ErrorCode::BadDataValueType(format!(
                            "Failed to append Variant array element at row {row}: {e}"
                        ))
                    })?;
                }
                DecodedScalar::OwnedString(s) => {
                    list.try_append_value(string_to_variant(&s)).map_err(|e| {
                        ErrorCode::BadDataValueType(format!(
                            "Failed to append Variant array string at row {row}: {e}"
                        ))
                    })?;
                }
                DecodedScalar::EmptyArray => {
                    list.new_list().finish();
                }
                DecodedScalar::EmptyObject => {
                    list.new_object().finish();
                }
            },
            other => {
                return Err(ErrorCode::BadDataValueType(format!(
                    "Invalid JSONB array element event {other:?} at row {row}"
                )));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_binary_jsonb_variant_roundtrip_scalars_decimals_and_containers() {
        let cases = [
            "null",
            "true",
            "false",
            "0",
            "-42",
            "9007199254740993",
            "18446744073709551610",
            "123.45",
            "-9876543210987654321.123456789",
            "\"\"",
            "\"short_ascii\"",
            "\"long_utf8_payload_synthetic_🚀_0123456789_0123456789_0123456789_0123456789\"",
            "[]",
            "{}",
            r#"{"id":"SKU123456","seller_id":9001001,"is_test":false,"price":1299.95,"tags":["paid","fulfillment"],"nested":{"empty_arr":[],"empty_obj":{},"nil":null}}"#,
        ];

        let mut encoder = JsonbToVariantEncoder::new();
        let mut builder = VariantArrayBuilder::new(cases.len());
        let mut expected = Vec::with_capacity(cases.len());
        for (i, src) in cases.iter().enumerate() {
            let owned = jsonb::parse_owned_jsonb(src.as_bytes()).unwrap();
            encoder
                .append_raw_jsonb(owned.as_ref(), i, &mut builder)
                .unwrap();
            expected.push(owned);
        }

        let va = builder.build();
        let mut out = Vec::new();
        for (i, exp) in expected.iter().enumerate() {
            out.clear();
            let v = va.try_value(i).unwrap();
            write_variant_to_jsonb_vec(&v, &mut out).unwrap();
            assert_eq!(
                RawJsonb::new(&out).to_owned(),
                *exp,
                "round-trip mismatch at case {i}: {}",
                cases[i]
            );
        }
    }

    #[test]
    fn test_typed_extension_scalars_and_overflow_decimal_rejection() {
        let mut typed_docs = Vec::new();
        for writer_fn in [
            (&|w: &mut ValueWriter<'_>| w.date(20_372))
                as &dyn Fn(&mut ValueWriter<'_>) -> std::result::Result<(), jsonb::Error>,
            &|w| w.timestamp(1_746_093_600_123_456),
            &|w| w.timestamp_ntz(1_746_093_600_654_321),
            &|w| w.binary(b"\x00\xffsynthetic_bin"),
        ] {
            let mut buf = Vec::new();
            write_jsonb_to(&mut buf, |w| writer_fn(w)).unwrap();
            typed_docs.push(buf);
        }

        let mut encoder = JsonbToVariantEncoder::new();
        let mut builder = VariantArrayBuilder::new(typed_docs.len());
        for (i, doc) in typed_docs.iter().enumerate() {
            encoder.append_raw_jsonb(doc, i, &mut builder).unwrap();
        }
        let va = builder.build();

        let mut out = Vec::new();
        for (i, doc) in typed_docs.iter().enumerate() {
            out.clear();
            write_variant_to_jsonb_vec(&va.try_value(i).unwrap(), &mut out).unwrap();
            assert_eq!(out, *doc, "typed scalar mismatch at index {i}");
        }
        assert!(RawJsonb::new(&typed_docs[0]).is_date().unwrap());
        assert!(RawJsonb::new(&typed_docs[1]).is_timestamp().unwrap());
        assert!(RawJsonb::new(&typed_docs[3]).is_binary().unwrap());

        // >38 significant decimal digits must fail closed rather than silently rounding to f64.
        let overflow =
            jsonb::parse_owned_jsonb(b"1234567890123456789012345678901234567891").unwrap();
        let mut err_builder = VariantArrayBuilder::new(1);
        let err = encoder
            .append_raw_jsonb(overflow.as_ref(), 0, &mut err_builder)
            .unwrap_err();
        assert!(err.to_string().contains("38-digit precision limit"));

        // Trailing fractional zeros that reduce within 38 digits encode losslessly.
        let reducible =
            jsonb::parse_owned_jsonb(b"12345678901234567890.1234500000000000000000").unwrap();
        let mut ok_builder = VariantArrayBuilder::new(1);
        encoder
            .append_raw_jsonb(reducible.as_ref(), 0, &mut ok_builder)
            .unwrap();
    }
}
