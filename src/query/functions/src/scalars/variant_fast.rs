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

//! Zero-allocation JSONB fast paths for `object_construct*` and direct keypath/`get_path`/`get` extraction.

use std::borrow::Cow;

use chrono_tz::Tz;
use databend_common_expression::display::error_value;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::jsonb_writer::*;
use databend_common_expression::types::nullable::NullableColumnBuilder;
use databend_common_expression::types::string::StringColumn;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_expression::types::variant::try_cast_scalar_to_variant;
use databend_common_expression::types::variant::try_cast_scalar_to_variant_with_depth;
use databend_common_expression::types::*;
use databend_common_expression::*;
use jsonb::RawJsonb;
use jsonb::jsonpath::*;
use jsonb::keypath::*;

const MAX_PREALLOC_BYTES: usize = 256 * 1024 * 1024;
const MAX_INLINE_ARRAY_DEPTH: usize = 64;

// --- Template-based object_construct / object_construct_keep_null fast path ---

enum FieldSource<'a> {
    AlwaysNull,
    Const(u32, Vec<u8>),
    Variant(&'a BinaryColumn, usize),
    String(&'a StringColumn),
    Boolean(&'a Bitmap),
    Number(&'a NumberColumn),
    Array(&'a [u64], Box<ColumnEncoder<'a>>),
    /// Rare types (`Decimal`, `Date`, `Timestamp*`, `Interval`, `Binary`, `Map`, `Tuple`,
    /// `Opaque`, `Encoded`, `EmptyArray`, `EmptyMap`, geo/bitmap/vector, deep arrays),
    /// paired with the enclosing container depth so the 512-level JSONB limit is preserved.
    Fallback(&'a Column, usize),
}

struct ColumnEncoder<'a> {
    validity: Option<&'a Bitmap>,
    source: FieldSource<'a>,
}

impl<'a> ColumnEncoder<'a> {
    fn no_null(source: FieldSource<'a>) -> Self {
        Self {
            validity: None,
            source,
        }
    }
    fn from_column(col: &'a Column, depth: usize) -> Self {
        let (inner, mut validity) = match col {
            Column::Nullable(nc) => (nc.column(), Some(nc.validity())),
            other => (other, None),
        };
        if let Some(bm) = validity {
            if bm.null_count() == col.len() {
                return Self::no_null(FieldSource::AlwaysNull);
            }
            validity = (bm.null_count() > 0).then_some(bm);
        }
        let source = match inner {
            Column::Null { .. } => FieldSource::AlwaysNull,
            Column::Variant(c) => FieldSource::Variant(c, depth),
            Column::String(c) => FieldSource::String(c),
            Column::Boolean(b) => FieldSource::Boolean(b),
            Column::Number(c) => FieldSource::Number(c),
            Column::Array(a) if depth < MAX_INLINE_ARRAY_DEPTH => FieldSource::Array(
                a.offsets(),
                Box::new(Self::from_column(a.values(), depth + 1)),
            ),
            other => FieldSource::Fallback(other, depth),
        };
        Self { validity, source }
    }

    #[inline(always)]
    fn is_null_at(&self, row: usize) -> bool {
        self.validity.is_some_and(|bm| !bm.get_bit(row))
            || matches!(self.source, FieldSource::AlwaysNull)
            || matches!(self.source, FieldSource::Fallback(c @ Column::Encoded(_), _) if matches!(c.index(row), Some(ScalarRef::Null)))
    }

    #[inline]
    fn write_member(
        &self,
        row: usize,
        check_null: bool,
        tz: &Tz,
        writer: &mut JsonbBufWriter,
        scratch: &mut Vec<u8>,
    ) -> Option<u32> {
        if check_null && self.validity.is_some_and(|bm| !bm.get_bit(row)) {
            return Some(NULL_JENTRY);
        }
        match &self.source {
            FieldSource::AlwaysNull => Some(NULL_JENTRY),
            FieldSource::Const(jentry, payload) => {
                writer.extend_from_slice(payload);
                Some(*jentry)
            }
            FieldSource::Variant(c, depth) => {
                let raw = unsafe { c.index_unchecked(row) };
                if *depth > 0 && check_raw_depth(raw, *depth).is_err() {
                    return None;
                }
                writer.append_raw_member(raw)
            }
            FieldSource::String(c) => writer
                .write_str_member(unsafe { c.value_unchecked(row) }.as_bytes())
                .ok(),
            FieldSource::Boolean(b) => Some(writer.write_bool_member(b.get_bit(row))),
            FieldSource::Number(c) => match c {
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
            }
            .ok(),
            FieldSource::Array(offsets, values) => {
                let (s, e) = (offsets[row] as usize, offsets[row + 1] as usize);
                let arr_start = writer.len();
                let mut j = writer.begin_array(e - s).ok()?;
                for i in s..e {
                    let entry = values.write_member(i, true, tz, writer, scratch)?;
                    writer.set_jentry(&mut j, entry);
                }
                JsonbBufWriter::finish_container_member(writer.len() - arr_start).ok()
            }
            FieldSource::Fallback(col, depth) => {
                scratch.clear();
                try_cast_scalar_to_variant_with_depth(
                    unsafe { col.index_unchecked(row) },
                    tz,
                    scratch,
                    None,
                    *depth,
                )
                .ok()?;
                writer.append_encoded_member(scratch).ok()
            }
        }
    }
}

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
    let row_args: Vec<_> = args
        .iter()
        .map(|arg| match arg {
            Value::Scalar(s) => Value::Scalar(s.clone()),
            Value::Column(c) => Value::Column(c.slice(idx..idx + 1)),
        })
        .collect();
    let mut row_ctx = EvalContext {
        generics: ctx.generics,
        num_rows: 1,
        validity: None,
        errors: None,
        func_ctx: ctx.func_ctx,
        strict_eval: ctx.strict_eval,
        suppress_error: ctx.suppress_error,
    };
    let res = super::variant::object_construct_impl_legacy(&row_args, &mut row_ctx, keep_null);
    if let Some(err) = row_ctx.errors {
        ctx.set_output_error(is_scalar, idx, err.into_message());
    } else if let ScalarRef::Variant(bytes) = unsafe { res.index_unchecked(0) } {
        out_buf.extend_from_slice(bytes);
    }
}

/// Fast path for `object_construct` and `object_construct_keep_null` when all keys are
/// constant strings (or null) and unique. Returns `None` to fall back to the legacy path.
pub(super) fn try_object_construct_fast(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    keep_null: bool,
) -> Option<Value<AnyType>> {
    if !args.len().is_multiple_of(2) {
        return None;
    }
    let len_opt = args.iter().find_map(|a| a.as_column().map(Column::len));
    let cap = len_opt.unwrap_or(1);

    let mut pairs: Vec<(&str, &Value<AnyType>)> = Vec::with_capacity(args.len() / 2);
    for i in (0..args.len()).step_by(2) {
        match &args[i] {
            Value::Scalar(Scalar::String(k)) if k.len() <= JENTRY_LEN_MASK as usize => {
                pairs.push((k.as_str(), &args[i + 1]));
            }
            Value::Scalar(Scalar::Null) => continue,
            _ => return None,
        }
    }
    if pairs.len() > CONTAINER_HEADER_LEN_MASK as usize {
        return None;
    }
    pairs.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
        return None;
    }

    let mut scratch = Vec::new();
    let mut fields: Vec<(&[u8], ColumnEncoder<'_>)> = Vec::with_capacity(pairs.len());
    for (key, val_arg) in pairs {
        let enc = match val_arg {
            Value::Scalar(Scalar::Null) if !keep_null => continue,
            Value::Scalar(Scalar::Null) => ColumnEncoder::no_null(FieldSource::AlwaysNull),
            Value::Scalar(scalar) => {
                scratch.clear();
                try_cast_scalar_to_variant(scalar.as_ref(), &ctx.func_ctx.tz, &mut scratch, None)
                    .ok()?;
                let mut pw = JsonbBufWriter::with_capacity(scratch.len());
                let jentry = pw.append_raw_member(&scratch)?;
                ColumnEncoder::no_null(FieldSource::Const(jentry, pw.into_vec()))
            }
            Value::Column(col) => {
                let enc = ColumnEncoder::from_column(col, 0);
                if matches!(enc.source, FieldSource::AlwaysNull) && !keep_null {
                    continue;
                }
                enc
            }
        };
        fields.push((key.as_bytes(), enc));
    }

    let template = ObjectTemplate::try_new(fields.iter().map(|(k, _)| *k)).ok()?;
    let hdr_est = 4 + 8 * fields.len() + fields.iter().map(|(k, _)| k.len()).sum::<usize>();
    let mut writer =
        JsonbBufWriter::with_capacity(cap.saturating_mul(hdr_est + 32).min(MAX_PREALLOC_BYTES));
    let mut offsets = vec![0u64];
    offsets.reserve(cap);
    let (tz, is_scalar) = (ctx.func_ctx.tz, len_opt.is_none());
    let all_present = keep_null
        || fields.iter().all(|(_, e)| {
            e.validity.is_none()
                && !matches!(
                    e.source,
                    FieldSource::AlwaysNull | FieldSource::Fallback(Column::Encoded(_), _)
                )
        });
    let mut present = Vec::with_capacity(fields.len());

    for idx in 0..cap {
        let row_start = writer.len();
        if !all_present {
            present.clear();
            for (i, (_, e)) in fields.iter().enumerate() {
                if !e.is_null_at(idx) {
                    present.push(i);
                }
            }
        }
        let ok = if all_present || present.len() == fields.len() {
            let mut j = writer.begin_templated_object(&template);
            fields.iter().all(|(_, e)| {
                e.write_member(idx, keep_null, &tz, &mut writer, &mut scratch)
                    .map(|ent| writer.set_jentry(&mut j, ent))
                    .is_some()
            })
        } else if present.is_empty() {
            writer.write_empty_object_row();
            true
        } else {
            writer.begin_object(present.len()).is_ok_and(|mut j| {
                present
                    .iter()
                    .all(|&i| writer.write_object_key(&mut j, fields[i].0).is_ok())
                    && present.iter().all(|&i| {
                        fields[i]
                            .1
                            .write_member(idx, false, &tz, &mut writer, &mut scratch)
                            .map(|ent| writer.set_jentry(&mut j, ent))
                            .is_some()
                    })
            })
        };
        if !ok {
            writer.truncate(row_start);
            fallback_single_row_error(args, ctx, keep_null, is_scalar, idx, writer.buf_mut());
        }
        offsets.push(writer.len() as u64);
    }

    Some(match len_opt {
        Some(_) => Value::Column(Column::Variant(BinaryColumn::new(
            writer.into_vec().into(),
            offsets.into(),
        ))),
        None => Value::Scalar(Scalar::Variant(writer.into_vec())),
    })
}

// --- Direct zero-allocation raw-JSONB keypath, `get_path`, and `get` fast paths ---

#[inline]
fn decode_member_at(raw: &[u8], je_off: usize, item_off: usize) -> Option<(u32, &[u8])> {
    let (tc, len) = decode_jentry(read_be_u32(raw, je_off)?)?;
    let data = raw.get(item_off..item_off.checked_add(len)?)?;
    match tc {
        NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY => Some((tc, &[])),
        STRING_TAG if std::str::from_utf8(data).is_ok() => Some((STRING_TAG | (len as u32), data)),
        NUMBER_TAG | EXTENSION_TAG => Some((tc | (len as u32), data)),
        CONTAINER_TAG => Some((CONTAINER_TAG, data)),
        _ => None,
    }
}

#[inline(always)]
fn jentry_at(raw: &[u8], off: usize) -> Result<(u32, usize), ()> {
    decode_jentry(read_be_u32(raw, off).ok_or(())?).ok_or(())
}

#[inline]
fn extract_object_field_raw<'a>(raw: &'a [u8], key: &[u8]) -> Result<Option<(u32, &'a [u8])>, ()> {
    let (hdr_type, length) = validate_header(raw).ok_or(())?;
    if hdr_type != OBJECT_CONTAINER_TAG || length == 0 {
        return Ok(None);
    }
    let (mut idx, mut je_off, mut item_off) = (0usize, 4usize, 4usize + 8 * length);
    let mut matched = false;
    while idx < length {
        let (tc, klen) = jentry_at(raw, je_off)?;
        if tc != STRING_TAG {
            return Err(());
        }
        (idx, je_off) = (idx + 1, je_off + 4);
        let kstart = item_off;
        item_off = item_off.checked_add(klen).ok_or(())?;
        if klen == key.len() && raw.get(kstart..item_off).ok_or(())? == key {
            matched = true;
            break;
        }
    }
    if !matched {
        return Ok(None);
    }
    let target = length + (idx - 1);
    while idx < target {
        item_off = item_off.checked_add(jentry_at(raw, je_off)?.1).ok_or(())?;
        (idx, je_off) = (idx + 1, je_off + 4);
    }
    decode_member_at(raw, je_off, item_off).ok_or(()).map(Some)
}

#[inline]
fn extract_array_elem_raw(raw: &[u8], idx: i32) -> Result<Option<(u32, &[u8])>, ()> {
    let (hdr_type, length) = validate_header(raw).ok_or(())?;
    let (len_i64, idx_i64) = (length as i64, idx as i64);
    if hdr_type != ARRAY_CONTAINER_TAG || idx_i64 >= len_i64 || len_i64 + idx_i64 < 0 {
        return Ok(None);
    }
    let pos = if idx_i64 >= 0 {
        idx_i64
    } else {
        len_i64 + idx_i64
    } as usize;
    let (mut je_off, mut item_off) = (4usize, 4usize + 4 * length);
    for _ in 0..pos {
        item_off = item_off.checked_add(jentry_at(raw, je_off)?.1).ok_or(())?;
        je_off += 4;
    }
    decode_member_at(raw, je_off, item_off).ok_or(()).map(Some)
}

enum KeyStep<'a> {
    Name(Cow<'a, [u8]>),
    Index { idx: i32, as_str: String },
}

enum ExtractedJsonb<'a> {
    Raw(&'a [u8]),
    Scalar(u32, &'a [u8]),
}

#[inline]
fn extract_keypath_raw<'a>(
    raw: &'a [u8],
    steps: &[KeyStep<'_>],
) -> Result<Option<ExtractedJsonb<'a>>, ()> {
    if steps.is_empty() {
        return Ok(Some(ExtractedJsonb::Raw(raw)));
    }
    let (mut cur, last) = (raw, steps.len() - 1);
    for (i, step) in steps.iter().enumerate() {
        let (hdr_type, _) = validate_header(cur).ok_or(())?;
        let found = match (hdr_type, step) {
            (OBJECT_CONTAINER_TAG, KeyStep::Name(b)) => extract_object_field_raw(cur, b)?,
            (OBJECT_CONTAINER_TAG, KeyStep::Index { as_str, .. }) => {
                extract_object_field_raw(cur, as_str.as_bytes())?
            }
            (ARRAY_CONTAINER_TAG, KeyStep::Index { idx, .. }) => extract_array_elem_raw(cur, *idx)?,
            _ => return Ok(None),
        };
        match found {
            None => return Ok(None),
            Some((CONTAINER_TAG, p)) if i < last => cur = p,
            Some((CONTAINER_TAG, p)) => return Ok(Some(ExtractedJsonb::Raw(p))),
            Some(_) if i < last => return Ok(None),
            Some((je, p)) => return Ok(Some(ExtractedJsonb::Scalar(je, p))),
        }
    }
    Ok(None)
}

#[inline]
fn push_extracted_variant(ext: ExtractedJsonb<'_>, out: &mut BinaryColumnBuilder) {
    match ext {
        ExtractedJsonb::Raw(p) => out.put_slice(p),
        ExtractedJsonb::Scalar(je, p) => {
            out.data
                .extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
            out.data.extend_from_slice(&je.to_be_bytes());
            out.data.extend_from_slice(p);
        }
    }
}

#[inline]
fn push_extracted_to_builder(
    ext: ExtractedJsonb<'_>,
    out: &mut ColumnBuilder,
    scratch: &mut Vec<u8>,
) -> bool {
    match out {
        ColumnBuilder::Variant(vb) => {
            push_extracted_variant(ext, vb);
            true
        }
        ColumnBuilder::String(sb) => match ext {
            ExtractedJsonb::Scalar(NULL_JENTRY, _) => false,
            ExtractedJsonb::Scalar(je, p) if (je & JENTRY_TYPE_MASK) == STRING_TAG => {
                sb.put_slice(p);
                true
            }
            ExtractedJsonb::Scalar(je, p) => {
                scratch.clear();
                scratch.extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
                scratch.extend_from_slice(&je.to_be_bytes());
                scratch.extend_from_slice(p);
                sb.put_str(&RawJsonb::new(scratch).to_string());
                true
            }
            ExtractedJsonb::Raw(p) => {
                let raw = RawJsonb::new(p);
                if raw.is_null().unwrap_or_default() {
                    false
                } else {
                    match raw.as_str() {
                        Ok(Some(s)) => sb.put_str(&s),
                        _ => sb.put_str(&raw.to_string()),
                    }
                    true
                }
            }
        },
        _ => unreachable!(),
    }
}

/// Zero-allocation fast path for `get_by_keypath` / `get_by_keypath_string` (`v['a']['b']`).
pub(super) fn try_get_by_keypath_fast(
    args: &[Value<AnyType>],
    _ctx: &mut EvalContext,
    string_res: bool,
) -> Option<Value<AnyType>> {
    let Value::Scalar(Scalar::String(path_str)) = &args[1] else {
        return None;
    };
    let key_paths = parse_key_paths(path_str.as_bytes()).ok()?;
    let (var_col, var_validity, len_opt) = match &args[0] {
        Value::Column(Column::Variant(c)) => (Some(c), None, Some(c.len())),
        Value::Column(Column::Nullable(nc)) => match nc.column() {
            Column::Variant(c) => (
                Some(c),
                (nc.validity().null_count() > 0).then_some(nc.validity()),
                Some(c.len()),
            ),
            _ => return None,
        },
        Value::Scalar(Scalar::Variant(_)) => (None, None, None),
        _ => return None,
    };

    let steps: Vec<KeyStep<'_>> = key_paths
        .paths
        .iter()
        .map(|kp| match kp {
            KeyPath::Name(s) | KeyPath::QuotedName(s) => KeyStep::Name(Cow::Borrowed(s.as_bytes())),
            KeyPath::Index(idx) => KeyStep::Index {
                idx: *idx,
                as_str: idx.to_string(),
            },
        })
        .collect();

    let len = len_opt.unwrap_or(1);
    let mut validity = MutableBitmap::with_capacity(len);
    let mut scratch = Vec::new();
    let mut out = if string_res {
        ColumnBuilder::String(StringColumnBuilder::with_capacity(len))
    } else {
        ColumnBuilder::Variant(BinaryColumnBuilder::with_capacity(
            len,
            len.saturating_mul(32),
        ))
    };

    for idx in 0..len {
        let valid = !var_validity.is_some_and(|bm| !bm.get_bit(idx)) && {
            let raw = match var_col {
                Some(c) => unsafe { c.index_unchecked(idx) },
                None => args[0].as_scalar().unwrap().as_variant().unwrap(),
            };
            match extract_keypath_raw(raw, &steps) {
                Ok(Some(ext)) => push_extracted_to_builder(ext, &mut out, &mut scratch),
                Ok(None) => false,
                Err(()) => RawJsonb::new(raw)
                    .get_by_keypath(key_paths.paths.iter())
                    .ok()
                    .flatten()
                    .is_some_and(|res| {
                        push_extracted_to_builder(
                            ExtractedJsonb::Raw(res.as_ref()),
                            &mut out,
                            &mut scratch,
                        )
                    }),
            }
        };
        validity.push(valid);
        match &mut out {
            ColumnBuilder::String(sb) => sb.commit_row(),
            ColumnBuilder::Variant(vb) => vb.commit_row(),
            _ => unreachable!(),
        }
    }

    let builder = ColumnBuilder::Nullable(Box::new(NullableColumnBuilder {
        builder: out,
        validity,
    }));
    Some(match len_opt {
        Some(_) => Value::Column(builder.build()),
        None => Value::Scalar(builder.build_scalar()),
    })
}

fn extract_simple_field_chain(json_path: &JsonPath<'_>) -> Option<Vec<KeyStep<'static>>> {
    let slice = match json_path.paths.as_slice() {
        [Path::Root, rest @ ..] => rest,
        other => other,
    };
    (!slice.is_empty()).then(|| {
        slice
            .iter()
            .map(|p| match p {
                Path::DotField(n) | Path::ColonField(n) | Path::ObjectField(n) => {
                    Some(KeyStep::Name(Cow::Owned(n.as_bytes().to_vec())))
                }
                _ => None,
            })
            .collect()
    })?
}

fn eval_variant_str_fn(
    arg1: &Value<VariantType>,
    arg2: &Value<StringType>,
    ctx: &mut EvalContext,
    mut eval_row: impl FnMut(&[u8], &str, &mut NullableColumnBuilder<VariantType>) -> Result<(), String>,
) -> Value<NullableType<VariantType>> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);
    let all_scalars = arg1.as_scalar().is_some() && arg2.as_scalar().is_some();
    let rows = if all_scalars { 1 } else { ctx.num_rows };
    let mut output = NullableType::<VariantType>::create_builder(rows, ctx.generics);
    for index in 0..rows {
        let active = active_rows.as_ref().is_none_or(|bm| {
            if all_scalars {
                bm.null_count() < bm.len()
            } else {
                bm.get_bit(index)
            }
        });
        if !active {
            output.push_null();
            continue;
        }
        let v = unsafe { arg1.index_unchecked(index) };
        let s = unsafe { arg2.index_unchecked(index) };
        if let Err(err) = eval_row(v, s, &mut output) {
            output.push_null();
            ctx.set_output_error(all_scalars, index, err);
        }
    }
    if all_scalars {
        Value::Scalar(NullableType::<VariantType>::build_scalar(output))
    } else {
        Value::Column(NullableType::<VariantType>::build_column(output))
    }
}

#[inline]
fn try_push_keypath(
    raw: &[u8],
    steps: &[KeyStep<'_>],
    out: &mut NullableColumnBuilder<VariantType>,
) -> bool {
    match extract_keypath_raw(raw, steps) {
        Ok(Some(ext)) => {
            push_extracted_variant(ext, &mut out.builder);
            out.builder.commit_row();
            out.validity.push(true);
            true
        }
        Ok(None) => {
            out.push_null();
            true
        }
        Err(()) => false,
    }
}

pub(super) fn get_by_name_fast(
    arg1: Value<VariantType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<VariantType>> {
    eval_variant_str_fn(&arg1, &arg2, ctx, |val, name, out| {
        if try_push_keypath(val, &[KeyStep::Name(Cow::Borrowed(name.as_bytes()))], out) {
            return Ok(());
        }
        match RawJsonb::new(val)
            .get_by_name(name, false)
            .map_err(|e| e.to_string())?
        {
            Some(v) => out.push(v.as_ref()),
            None => out.push_null(),
        }
        Ok(())
    })
}

pub(super) fn get_path_fast(
    arg1: Value<VariantType>,
    arg2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NullableType<VariantType>> {
    let scalar_path = arg2.as_scalar().map(|p| {
        parse_json_path(p.as_bytes())
            .map_err(|_| format!("Invalid JSON Path '{}'", error_value(p.as_str())))
    });
    let scalar_steps = scalar_path
        .as_ref()
        .and_then(|r| r.as_ref().ok())
        .and_then(extract_simple_field_chain);

    eval_variant_str_fn(&arg1, &arg2, ctx, |v, path, out| {
        if let Some(steps) = scalar_steps.as_deref()
            && try_push_keypath(v, steps, out)
        {
            return Ok(());
        }
        let select = |jp: &JsonPath<'_>| {
            RawJsonb::new(v)
                .select_value_by_path(jp)
                .map_err(|e| format!("Select json path failed err: {e}"))
        };
        let found = match &scalar_path {
            Some(Ok(jp)) => select(jp)?,
            Some(Err(err)) => return Err(err.clone()),
            None => {
                let jp = parse_json_path(path.as_bytes())
                    .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))?;
                select(&jp)?
            }
        };
        match found {
            Some(owned) => out.push(owned.as_ref()),
            None => out.push_null(),
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use jsonb::parse_owned_jsonb;

    use super::super::variant::get_by_keypath_legacy;
    use super::super::variant::object_construct_impl_legacy;
    use super::*;
    use crate::BUILTIN_FUNCTIONS;

    fn ctx<'a>(
        g: &'a [DataType],
        n: usize,
        v: Option<Bitmap>,
        f: &'a FunctionContext,
    ) -> EvalContext<'a> {
        EvalContext {
            generics: g,
            num_rows: n,
            validity: v,
            errors: None,
            func_ctx: f,
            strict_eval: false,
            suppress_error: false,
        }
    }

    fn mk_variants(jsons: &[&str]) -> BinaryColumn {
        let mut b = BinaryColumnBuilder::with_capacity(jsons.len(), 64);
        for j in jsons {
            b.put_slice(parse_owned_jsonb(j.as_bytes()).unwrap().as_ref());
            b.commit_row();
        }
        b.build()
    }

    fn mk_null(col: Column, valid: &[bool]) -> Column {
        let bm = Bitmap::from_iter(valid.iter().copied());
        Column::Nullable(Box::new(NullableColumn::new(col, bm)))
    }
    #[test]
    fn test_object_construct_and_keypath_fast_parity() {
        let fctx = FunctionContext::default();
        let mut sb = StringColumnBuilder::with_capacity(3);
        ["a", "b", "c"].iter().for_each(|s| sb.put_and_commit(s));
        let docs = mk_variants(&[
            r#"{"a":{"b":"hi","arr":[10,20]},"0":"z","nil":null}"#,
            r#"{"a":{"b":null}}"#,
            "[1,2]",
        ]);
        let nums = Buffer::from(vec![F64::from(1.5), F64::from(f64::NAN), F64::from(0.0)]);
        let i32s = Column::Number(NumberColumn::Int32(Buffer::from(vec![10, 20, 30])));
        let arr = ArrayColumn::new(i32s, Buffer::from(vec![0u64, 2, 2, 3]));
        let ds = DecimalSize::new(10, 2).unwrap();
        let dec = DecimalColumn::Decimal64(Buffer::from(vec![123, -456, 0]), ds);
        let cols: Vec<(&str, Column)> = vec![
            ("z", Column::Variant(docs.clone())),
            (
                "a",
                mk_null(Column::String(sb.build()), &[true, false, true]),
            ),
            ("n", Column::Number(NumberColumn::Float64(nums))),
            ("b", Column::Boolean(Bitmap::from([true, false, true]))),
            ("arr", Column::Array(Box::new(arr))),
            ("dec", Column::Decimal(dec)),
        ];
        let mut args: Vec<Value<AnyType>> = cols
            .into_iter()
            .flat_map(|(k, c)| [Value::Scalar(Scalar::String(k.into())), Value::Column(c)])
            .collect();
        let ss = |s: &str| Value::Scalar(Scalar::String(s.into()));
        args.extend([ss("c"), ss("hi"), Value::Scalar(Scalar::Null), ss("x")]);
        let dts: Vec<_> = args
            .iter()
            .map(|a| match a {
                Value::Column(c) => c.data_type(),
                Value::Scalar(Scalar::Null) => DataType::Null,
                _ => DataType::String,
            })
            .collect();
        for keep_null in [false, true] {
            let (mut fc, mut lc) = (ctx(&dts, 3, None, &fctx), ctx(&dts, 3, None, &fctx));
            let fast = try_object_construct_fast(&args, &mut fc, keep_null).unwrap();
            assert_eq!(
                fast,
                object_construct_impl_legacy(&args, &mut lc, keep_null)
            );
            assert!(fc.errors.is_none() && lc.errors.is_none());
        }
        // Invalid JSONB rolls back and matches legacy raw bytes + error flag.
        let mut bad = BinaryColumnBuilder::with_capacity(2, 16);
        for row in [parse_owned_jsonb(b"1").unwrap().as_ref(), &[0xFF, 0xFF]] {
            bad.put_slice(row);
            bad.commit_row();
        }
        let bad_args = vec![ss("v"), Value::Column(Column::Variant(bad.build()))];
        let bdts = [DataType::String, DataType::Variant];
        let (mut fc, mut lc) = (ctx(&bdts, 2, None, &fctx), ctx(&bdts, 2, None, &fctx));
        let fast = try_object_construct_fast(&bad_args, &mut fc, true).unwrap();
        let leg = object_construct_impl_legacy(&bad_args, &mut lc, true);
        let fv = fast.as_column().unwrap().as_variant().unwrap();
        let lv = leg.as_column().unwrap().as_variant().unwrap();
        assert_eq!(fv.iter().collect::<Vec<_>>(), lv.iter().collect::<Vec<_>>());
        assert_eq!(fc.errors.is_some(), lc.errors.is_some());

        // Keypath, get_path, and get parity + SkipInactiveRows.
        let ndocs = mk_null(Column::Variant(docs.clone()), &[true, false, true]);
        for path in ["{a,b}", "{a,arr,-1}", "{0}", "{nil}", "{missing}", "{1}"] {
            for s in [false, true] {
                let ka = vec![Value::Column(ndocs.clone()), ss(path)];
                let (mut fc, mut lc) = (ctx(&[], 3, None, &fctx), ctx(&[], 3, None, &fctx));
                let fast = try_get_by_keypath_fast(&ka, &mut fc, s).unwrap();
                assert_eq!(fast, get_by_keypath_legacy(&ka, &mut lc, s));
            }
        }
        let mut mctx = ctx(&[], 3, Some(Bitmap::from([true, false, true])), &fctx);
        let gp = get_path_fast(
            Value::Column(docs.clone()),
            Value::Scalar("$.a.b".into()),
            &mut mctx,
        );
        let gpv = gp.into_column().unwrap();
        assert!(
            gpv.validity().get_bit(0) && !gpv.validity().get_bit(1) && !gpv.validity().get_bit(2)
        );
        let g = get_by_name_fast(Value::Column(docs), Value::Scalar("0".into()), &mut mctx);
        assert!(g.into_column().unwrap().validity().get_bit(0) && mctx.errors.is_none());
    }
    #[test]
    fn test_array_filter_null_capture_and_variant_cast() {
        let fctx = FunctionContext::default();
        let cref = |id, data_type| RawExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: String::new(),
        };
        // Regression for 02_0061_function_array.test:589: col2=NULL (dirty slot 4) -> [] not [4]!
        let i32_n = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32)));
        let col1_t = DataType::Nullable(Box::new(DataType::Array(Box::new(i32_n.clone()))));
        let i32c = |v: &[i32]| Column::Number(NumberColumn::Int32(Buffer::from(v.to_vec())));
        let arr = ArrayColumn::new(
            mk_null(i32c(&[1, 2, 3, 4, 5, 7, 8]), &[true; 7]),
            Buffer::from(vec![0u64, 3, 5, 5, 7]),
        );
        let col1 = mk_null(Column::Array(Box::new(arr)), &[true, true, false, true]);
        let col2 = mk_null(i32c(&[2, 4, 4, 5]), &[true, false, true, true]);
        let eq_raw = RawExpr::FunctionCall {
            span: None,
            name: "eq".into(),
            params: vec![],
            args: vec![cref(1, i32_n.clone()), cref(0, i32_n.clone())],
        };
        let eq = type_check::check(eq_raw, &BUILTIN_FUNCTIONS).unwrap();
        let blk = DataBlock::empty_with_rows(4);
        let ev = Evaluator::new(&blk, &fctx, &BUILTIN_FUNCTIONS);
        let args = vec![Value::Column(col2), Value::Column(col1)];
        let dts = vec![i32_n, col1_t.clone()];
        let res = ev
            .run_lambda("array_filter", args, dts, &eq, &col1_t, None)
            .unwrap();
        let Value::Column(Column::Nullable(nc)) = res else {
            panic!()
        };
        assert_eq!(nc.validity(), &Bitmap::from([true, true, false, true]));
        let Column::Array(a) = nc.column() else {
            panic!()
        };
        assert_eq!(a.offsets().as_slice(), &[0, 1, 1, 1, 1]);
        assert_eq!(
            a.values().index(0),
            Some(ScalarRef::Number(NumberScalar::Int32(2)))
        );

        // CAST(VARIANT AS ARRAY(VARIANT)) & CAST(VARIANT AS MAP(String, VARIANT)).
        let vcol = mk_variants(&[r#"[{"a":1},"x",null]"#, r#"{"k1":[1,2],"k2":true}"#, "null"]);
        let vblk = DataBlock::new(vec![BlockEntry::Column(Column::Variant(vcol))], 3);
        let vev = Evaluator::new(&vblk, &fctx, &BUILTIN_FUNCTIONS);
        let cast = |dest_type| {
            let raw = RawExpr::Cast {
                span: None,
                is_try: false,
                expr: Box::new(cref(0, DataType::Variant)),
                dest_type,
            };
            vev.run(&type_check::check(raw, &BUILTIN_FUNCTIONS).unwrap())
                .unwrap()
        };
        let Value::Column(Column::Array(a)) = cast(DataType::Array(Box::new(DataType::Variant)))
        else {
            panic!()
        };
        assert_eq!(a.offsets().as_slice(), &[0, 3, 3, 3]);
        let map_t = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::String,
            DataType::Variant,
        ])));
        let Value::Column(Column::Map(m)) = cast(map_t) else {
            panic!()
        };
        assert_eq!(m.offsets().as_slice(), &[0, 0, 2, 2]);
    }

    #[test]
    fn test_object_construct_deep_array_nesting_depth_parity() {
        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                let wrap_arrays = |mut col: Column, levels: usize| -> Column {
                    for _ in 0..levels {
                        col = Column::Array(Box::new(ArrayColumn::new(
                            col,
                            Buffer::from(vec![0u64, 1]),
                        )));
                    }
                    col
                };
                let fctx = FunctionContext::default();
                let leaf = Column::Number(NumberColumn::Int32(Buffer::from(vec![1])));

                // 511 nested arrays (+ enclosing object = 512): decodable and equal to legacy.
                let arr_511 = wrap_arrays(leaf.clone(), 511);
                let g_511 = [DataType::String, arr_511.data_type()];
                let args_511 = vec![
                    Value::Scalar(Scalar::String("k".into())),
                    Value::Column(arr_511),
                ];
                let (mut fc, mut lc) = (ctx(&g_511, 1, None, &fctx), ctx(&g_511, 1, None, &fctx));
                let fast_511 = try_object_construct_fast(&args_511, &mut fc, false).unwrap();
                let legacy_511 = object_construct_impl_legacy(&args_511, &mut lc, false);
                assert!(fc.errors.is_none() && lc.errors.is_none());
                assert_eq!(fast_511, legacy_511);

                // 512 nested arrays: fast path succeeds with bit-identical JSONB bytes to legacy.
                let arr_512 = wrap_arrays(leaf.clone(), 512);
                let g_512 = [DataType::String, arr_512.data_type()];
                let args_512 = vec![
                    Value::Scalar(Scalar::String("k".into())),
                    Value::Column(arr_512),
                ];
                let (mut fc, mut lc) = (ctx(&g_512, 1, None, &fctx), ctx(&g_512, 1, None, &fctx));
                let fast_512 = try_object_construct_fast(&args_512, &mut fc, false).unwrap();
                let legacy_512 = object_construct_impl_legacy(&args_512, &mut lc, false);
                assert!(fc.errors.is_none() && lc.errors.is_none());
                assert_eq!(
                    fast_512.as_column().unwrap().as_variant().unwrap().index(0),
                    legacy_512
                        .as_column()
                        .unwrap()
                        .as_variant()
                        .unwrap()
                        .index(0),
                );

                // 513 nested arrays: fast path carries enclosing depth into fallback and matches
                // legacy's 512-level recursion limit error.
                let arr_513 = wrap_arrays(leaf, 513);
                let g_513 = [DataType::String, arr_513.data_type()];
                let args_513 = vec![
                    Value::Scalar(Scalar::String("k".into())),
                    Value::Column(arr_513),
                ];
                let (mut fc, mut lc) = (ctx(&g_513, 1, None, &fctx), ctx(&g_513, 1, None, &fctx));
                let _ = try_object_construct_fast(&args_513, &mut fc, false).unwrap();
                let _ = object_construct_impl_legacy(&args_513, &mut lc, false);
                let f_err = fc
                    .errors
                    .expect("expected 512-level depth error on fast path");
                let l_err = lc
                    .errors
                    .expect("expected 512-level depth error on legacy path");
                assert_eq!(f_err.into_message(), l_err.into_message());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn test_lambda_running_difference_and_wide_variant_capture_fallback() {
        let fctx = FunctionContext::default();
        let cref = |id, data_type| RawExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: String::new(),
        };

        // 1. Row-dependent lambda (`running_difference`) must evaluate per array row, not
        // across flattened array boundaries: (1, [10,20]), (5, [30,40]) -> [1,11], [5,15].
        let i64_t = DataType::Number(NumberDataType::Int64);
        let arr_i64_t = DataType::Array(Box::new(i64_t.clone()));
        let k_col = Column::Number(NumberColumn::Int64(Buffer::from(vec![1, 5])));
        let a_col = Column::Array(Box::new(ArrayColumn::new(
            Column::Number(NumberColumn::Int64(Buffer::from(vec![10, 20, 30, 40]))),
            Buffer::from(vec![0u64, 2, 4]),
        )));
        let body_raw = RawExpr::FunctionCall {
            span: None,
            name: "plus".into(),
            params: vec![],
            args: vec![
                RawExpr::FunctionCall {
                    span: None,
                    name: "running_difference".into(),
                    params: vec![],
                    args: vec![cref(1, i64_t.clone())],
                },
                cref(0, i64_t.clone()),
            ],
        };
        let body = type_check::check(body_raw, &BUILTIN_FUNCTIONS).unwrap();
        let blk = DataBlock::empty_with_rows(2);
        let ev = Evaluator::new(&blk, &fctx, &BUILTIN_FUNCTIONS);
        let res = ev
            .run_lambda(
                "array_transform",
                vec![Value::Column(k_col), Value::Column(a_col)],
                vec![i64_t, arr_i64_t.clone()],
                &body,
                &arr_i64_t,
                None,
            )
            .unwrap();
        let Value::Column(Column::Array(out)) = res else {
            panic!("expected Array column");
        };
        assert_eq!(out.offsets().as_slice(), &[0, 2, 4]);
        let Column::Number(NumberColumn::Int64(vals)) = out.values() else {
            panic!("expected Int64 values");
        };
        assert_eq!(vals.as_slice(), &[1, 11, 5, 15]);

        // 2. Wide captured VARIANT column whose expanded byte size exceeds the 64 MiB cap
        // (2 rows * ~1 MiB doc * 40 elements = ~80 MiB) falls back to per-row evaluation
        // without multiplying the payload bytes.
        let big_str = "x".repeat(1024 * 1024);
        let doc0 = format!(r#"{{"a":"{big_str}","0":10,"1":20}}"#);
        let doc1 = format!(r#"{{"a":"{big_str}","0":30,"1":40}}"#);
        let vcol = Column::Variant(mk_variants(&[&doc0, &doc1]));
        let mut elem_vals = Vec::with_capacity(80);
        for i in 0..80i32 {
            elem_vals.push(i % 2);
        }
        let arr_col = Column::Array(Box::new(ArrayColumn::new(
            Column::Number(NumberColumn::Int32(Buffer::from(elem_vals))),
            Buffer::from(vec![0u64, 40, 80]),
        )));
        let i32_t = DataType::Number(NumberDataType::Int32);
        let arr_i32_t = DataType::Array(Box::new(i32_t.clone()));
        let ret_t = DataType::Array(Box::new(DataType::Nullable(Box::new(DataType::Variant))));
        let get_raw = RawExpr::FunctionCall {
            span: None,
            name: "get".into(),
            params: vec![],
            args: vec![cref(0, DataType::Variant), RawExpr::Cast {
                span: None,
                is_try: false,
                expr: Box::new(cref(1, i32_t)),
                dest_type: DataType::String,
            }],
        };
        let get_expr = type_check::check(get_raw, &BUILTIN_FUNCTIONS).unwrap();
        let res = ev
            .run_lambda(
                "array_transform",
                vec![Value::Column(vcol), Value::Column(arr_col)],
                vec![DataType::Variant, arr_i32_t],
                &get_expr,
                &ret_t,
                None,
            )
            .unwrap();
        let Value::Column(Column::Array(out)) = res else {
            panic!("expected Array column");
        };
        assert_eq!(out.offsets().as_slice(), &[0, 40, 80]);
        assert_eq!(
            out.values().index(0),
            Some(ScalarRef::Variant(
                parse_owned_jsonb(b"10").unwrap().as_ref()
            ))
        );
        assert_eq!(
            out.values().index(41),
            Some(ScalarRef::Variant(
                parse_owned_jsonb(b"40").unwrap().as_ref()
            ))
        );
    }
}
