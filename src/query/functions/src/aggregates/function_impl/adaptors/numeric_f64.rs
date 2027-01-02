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

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::decimal::Decimal;
use databend_common_expression::types::number::F64;

use super::AggregateStateSet;

const CHUNK_LEN: usize = 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) enum NumericF64Kind {
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal64,
    Decimal128,
    Decimal256,
}

impl NumericF64Kind {
    pub(crate) fn from_numeric_type(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::Number(NumberDataType::UInt8) => Some(Self::UInt8),
            DataType::Number(NumberDataType::UInt16) => Some(Self::UInt16),
            DataType::Number(NumberDataType::UInt32) => Some(Self::UInt32),
            DataType::Number(NumberDataType::UInt64) => Some(Self::UInt64),
            DataType::Number(NumberDataType::Int8) => Some(Self::Int8),
            DataType::Number(NumberDataType::Int16) => Some(Self::Int16),
            DataType::Number(NumberDataType::Int32) => Some(Self::Int32),
            DataType::Number(NumberDataType::Int64) => Some(Self::Int64),
            DataType::Number(NumberDataType::Float32) => Some(Self::Float32),
            DataType::Number(NumberDataType::Float64) => Some(Self::Float64),
            DataType::Decimal(size) => match size.data_kind() {
                DecimalDataKind::Decimal64 => Some(Self::Decimal64),
                DecimalDataKind::Decimal128 => Some(Self::Decimal128),
                DecimalDataKind::Decimal256 => Some(Self::Decimal256),
            },
            _ => None,
        }
    }

    pub(crate) fn from_number_type(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::Number(_) => Self::from_numeric_type(ty),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum UnsignedU64Kind {
    UInt8,
    UInt16,
    UInt32,
    UInt64,
}

impl UnsignedU64Kind {
    pub(crate) fn from_unsigned_type(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::Number(NumberDataType::UInt8) => Some(Self::UInt8),
            DataType::Number(NumberDataType::UInt16) => Some(Self::UInt16),
            DataType::Number(NumberDataType::UInt32) => Some(Self::UInt32),
            DataType::Number(NumberDataType::UInt64) => Some(Self::UInt64),
            _ => None,
        }
    }
}

#[inline]
fn scalar_to_f64(scalar: &Scalar) -> f64 {
    match scalar {
        Scalar::Number(NumberScalar::UInt8(v)) => *v as f64,
        Scalar::Number(NumberScalar::UInt16(v)) => *v as f64,
        Scalar::Number(NumberScalar::UInt32(v)) => *v as f64,
        Scalar::Number(NumberScalar::UInt64(v)) => *v as f64,
        Scalar::Number(NumberScalar::Int8(v)) => *v as f64,
        Scalar::Number(NumberScalar::Int16(v)) => *v as f64,
        Scalar::Number(NumberScalar::Int32(v)) => *v as f64,
        Scalar::Number(NumberScalar::Int64(v)) => *v as f64,
        Scalar::Number(NumberScalar::Float32(v)) => v.0 as f64,
        Scalar::Number(NumberScalar::Float64(v)) => v.0,
        Scalar::Decimal(DecimalScalar::Decimal64(v, size)) => v.to_float64(size.scale()),
        Scalar::Decimal(DecimalScalar::Decimal128(v, size)) => v.to_float64(size.scale()),
        Scalar::Decimal(DecimalScalar::Decimal256(v, size)) => v.to_float64(size.scale()),
        other => unreachable!("expected numeric scalar, got {other:?}"),
    }
}

#[inline]
fn scalar_to_u64(scalar: &Scalar) -> u64 {
    match scalar {
        Scalar::Number(NumberScalar::UInt8(v)) => *v as u64,
        Scalar::Number(NumberScalar::UInt16(v)) => *v as u64,
        Scalar::Number(NumberScalar::UInt32(v)) => *v as u64,
        Scalar::Number(NumberScalar::UInt64(v)) => *v,
        other => unreachable!("expected unsigned integer scalar, got {other:?}"),
    }
}

fn fill_f64_from_column<'a>(
    col: &'a Column,
    kind: NumericF64Kind,
    start: usize,
    len: usize,
    buf: &'a mut [f64; CHUNK_LEN],
) -> &'a [f64] {
    let end = start + len;
    match (col, kind) {
        (Column::Number(NumberColumn::Float64(b)), _) => {
            let slice: &[F64] = &b.as_slice()[start..end];
            // SAFETY: `F64` (`OrderedFloat<f64>`) is `#[repr(transparent)]` over `f64`.
            unsafe { std::slice::from_raw_parts(slice.as_ptr().cast::<f64>(), slice.len()) }
        }
        (Column::Number(NumberColumn::Float32(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.0 as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::UInt8(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::UInt16(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::UInt32(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::UInt64(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::Int8(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::Int16(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::Int32(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::Int64(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        (Column::Decimal(DecimalColumn::Decimal64(b, size)), _) => {
            let scale = size.scale();
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.to_float64(scale);
            }
            &buf[..len]
        }
        (Column::Decimal(DecimalColumn::Decimal128(b, size)), _) => {
            let scale = size.scale();
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.to_float64(scale);
            }
            &buf[..len]
        }
        (Column::Decimal(DecimalColumn::Decimal256(b, size)), _) => {
            let scale = size.scale();
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.to_float64(scale);
            }
            &buf[..len]
        }
        (Column::Encoded(enc), _) => {
            let decoded = enc.decode();
            match &decoded {
                Column::Number(NumberColumn::Float64(b)) => {
                    for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                        *d = s.0;
                    }
                }
                _ => {
                    fill_f64_from_column(&decoded, kind, start, len, buf);
                }
            }
            &buf[..len]
        }
        _ => unreachable!(
            "unexpected column {} for numeric f64 kind {kind:?}",
            col.data_type()
        ),
    }
}

fn fill_f64_chunk<'a>(
    entry: &'a BlockEntry,
    kind: NumericF64Kind,
    start: usize,
    len: usize,
    buf: &'a mut [f64; CHUNK_LEN],
) -> &'a [f64] {
    match entry {
        BlockEntry::Const(scalar, _, _) => {
            let v = scalar_to_f64(scalar);
            buf[..len].fill(v);
            &buf[..len]
        }
        BlockEntry::Column(col) => fill_f64_from_column(col, kind, start, len, buf),
    }
}

fn fill_u64_from_column<'a>(
    col: &'a Column,
    kind: UnsignedU64Kind,
    start: usize,
    len: usize,
    buf: &'a mut [u64; CHUNK_LEN],
) -> &'a [u64] {
    let end = start + len;
    match (col, kind) {
        (Column::Number(NumberColumn::UInt64(b)), _) => &b.as_slice()[start..end],
        (Column::Number(NumberColumn::UInt32(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::UInt16(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        (Column::Number(NumberColumn::UInt8(b)), _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        (Column::Encoded(enc), _) => {
            let decoded = enc.decode();
            match &decoded {
                Column::Number(NumberColumn::UInt64(b)) => {
                    buf[..len].copy_from_slice(&b.as_slice()[start..end]);
                }
                _ => {
                    fill_u64_from_column(&decoded, kind, start, len, buf);
                }
            }
            &buf[..len]
        }
        _ => unreachable!(
            "unexpected column {} for unsigned u64 kind {kind:?}",
            col.data_type()
        ),
    }
}

fn fill_u64_chunk<'a>(
    entry: &'a BlockEntry,
    kind: UnsignedU64Kind,
    start: usize,
    len: usize,
    buf: &'a mut [u64; CHUNK_LEN],
) -> &'a [u64] {
    match entry {
        BlockEntry::Const(scalar, _, _) => {
            let v = scalar_to_u64(scalar);
            buf[..len].fill(v);
            &buf[..len]
        }
        BlockEntry::Column(col) => fill_u64_from_column(col, kind, start, len, buf),
    }
}

/// Decodes an encoded column once before chunking so callers never re-decode per chunk.
fn normalize_entry<'a>(entry: &'a BlockEntry) -> std::borrow::Cow<'a, BlockEntry> {
    if let BlockEntry::Column(Column::Encoded(enc)) = entry {
        std::borrow::Cow::Owned(BlockEntry::Column(enc.decode()))
    } else {
        std::borrow::Cow::Borrowed(entry)
    }
}

pub(crate) fn read_numeric_f64_row(entry: &BlockEntry, row: usize) -> f64 {
    let scalar = entry.index(row).unwrap().to_owned();
    scalar_to_f64(&scalar)
}

pub(crate) fn read_unsigned_u64_row(entry: &BlockEntry, row: usize) -> u64 {
    let scalar = entry.index(row).unwrap().to_owned();
    scalar_to_u64(&scalar)
}

pub(crate) fn for_each_numeric_f64(
    entry: &BlockEntry,
    kind: NumericF64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(f64),
) {
    for_each_numeric_f64_chunk(entry, kind, validity, |slice, start| match validity {
        Some(v) => {
            for (offset, &val) in slice.iter().enumerate() {
                if v.get_bit(start + offset) {
                    f(val);
                }
            }
        }
        None => {
            for &val in slice {
                f(val);
            }
        }
    });
}

pub(crate) fn for_each_numeric_f64_chunk(
    entry: &BlockEntry,
    kind: NumericF64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(&[f64], usize),
) {
    let num_rows = entry.len();
    if num_rows == 0 || validity.is_some_and(|v| v.true_count() == 0) {
        return;
    }
    let entry = normalize_entry(entry);
    let mut buf = [0.0f64; CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(CHUNK_LEN);
        let values = fill_f64_chunk(&entry, kind, start, len, &mut buf);
        f(values, start);
        start += len;
    }
}

pub(crate) fn for_each_numeric_f64_states<S: Send + 'static>(
    states: AggregateStateSet<'_>,
    entry: &BlockEntry,
    kind: NumericF64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(&mut S, f64),
) -> Result<()> {
    let num_rows = entry.len();
    if num_rows == 0 || validity.is_some_and(|v| v.true_count() == 0) {
        return Ok(());
    }
    let (places, offset) = states.typed_places::<S>()?;
    let entry = normalize_entry(entry);
    let mut buf = [0.0f64; CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(CHUNK_LEN);
        let values = fill_f64_chunk(&entry, kind, start, len, &mut buf);
        let chunk_places = &places[start..start + len];
        match validity {
            Some(v) => {
                for (i, (&place, &val)) in chunk_places.iter().zip(values).enumerate() {
                    if v.get_bit(start + i) {
                        f(place.next(offset).get::<S>(), val);
                    }
                }
            }
            None => {
                for (&place, &val) in chunk_places.iter().zip(values) {
                    f(place.next(offset).get::<S>(), val);
                }
            }
        }
        start += len;
    }
    Ok(())
}

pub(crate) fn for_each_numeric_f64_pair(
    left: &BlockEntry,
    left_kind: NumericF64Kind,
    right: &BlockEntry,
    right_kind: NumericF64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(f64, f64),
) {
    let num_rows = left.len();
    if num_rows == 0 || validity.is_some_and(|v| v.true_count() == 0) {
        return;
    }
    let left = normalize_entry(left);
    let right = normalize_entry(right);
    let mut lbuf = [0.0f64; CHUNK_LEN];
    let mut rbuf = [0.0f64; CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(CHUNK_LEN);
        let lv = fill_f64_chunk(&left, left_kind, start, len, &mut lbuf);
        let rv = fill_f64_chunk(&right, right_kind, start, len, &mut rbuf);
        match validity {
            Some(v) => {
                for (offset, (&l, &r)) in lv.iter().zip(rv.iter()).enumerate() {
                    if v.get_bit(start + offset) {
                        f(l, r);
                    }
                }
            }
            None => {
                for (&l, &r) in lv.iter().zip(rv.iter()) {
                    f(l, r);
                }
            }
        }
        start += len;
    }
}

pub(crate) fn for_each_numeric_f64_pair_states<S: Send + 'static>(
    states: AggregateStateSet<'_>,
    left: &BlockEntry,
    left_kind: NumericF64Kind,
    right: &BlockEntry,
    right_kind: NumericF64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(&mut S, f64, f64),
) -> Result<()> {
    let num_rows = left.len();
    if num_rows == 0 || validity.is_some_and(|v| v.true_count() == 0) {
        return Ok(());
    }
    let (places, offset) = states.typed_places::<S>()?;
    let left = normalize_entry(left);
    let right = normalize_entry(right);
    let mut lbuf = [0.0f64; CHUNK_LEN];
    let mut rbuf = [0.0f64; CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(CHUNK_LEN);
        let lv = fill_f64_chunk(&left, left_kind, start, len, &mut lbuf);
        let rv = fill_f64_chunk(&right, right_kind, start, len, &mut rbuf);
        let chunk_places = &places[start..start + len];
        match validity {
            Some(v) => {
                for (i, ((&place, &l), &r)) in chunk_places
                    .iter()
                    .zip(lv.iter())
                    .zip(rv.iter())
                    .enumerate()
                {
                    if v.get_bit(start + i) {
                        f(place.next(offset).get::<S>(), l, r);
                    }
                }
            }
            None => {
                for ((&place, &l), &r) in chunk_places.iter().zip(lv.iter()).zip(rv.iter()) {
                    f(place.next(offset).get::<S>(), l, r);
                }
            }
        }
        start += len;
    }
    Ok(())
}

pub(crate) fn for_each_numeric_f64_u64_pair(
    values: &BlockEntry,
    value_kind: NumericF64Kind,
    weights: &BlockEntry,
    weight_kind: UnsignedU64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(f64, u64),
) {
    let num_rows = values.len();
    if num_rows == 0 || validity.is_some_and(|v| v.true_count() == 0) {
        return;
    }
    let values = normalize_entry(values);
    let weights = normalize_entry(weights);
    let mut vbuf = [0.0f64; CHUNK_LEN];
    let mut wbuf = [0u64; CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(CHUNK_LEN);
        let vs = fill_f64_chunk(&values, value_kind, start, len, &mut vbuf);
        let ws = fill_u64_chunk(&weights, weight_kind, start, len, &mut wbuf);
        match validity {
            Some(v) => {
                for (offset, (&val, &w)) in vs.iter().zip(ws.iter()).enumerate() {
                    if v.get_bit(start + offset) {
                        f(val, w);
                    }
                }
            }
            None => {
                for (&val, &w) in vs.iter().zip(ws.iter()) {
                    f(val, w);
                }
            }
        }
        start += len;
    }
}

pub(crate) fn for_each_numeric_f64_u64_pair_states<S: Send + 'static>(
    states: AggregateStateSet<'_>,
    values: &BlockEntry,
    value_kind: NumericF64Kind,
    weights: &BlockEntry,
    weight_kind: UnsignedU64Kind,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(&mut S, f64, u64),
) -> Result<()> {
    let num_rows = values.len();
    if num_rows == 0 || validity.is_some_and(|v| v.true_count() == 0) {
        return Ok(());
    }
    let (places, offset) = states.typed_places::<S>()?;
    let values = normalize_entry(values);
    let weights = normalize_entry(weights);
    let mut vbuf = [0.0f64; CHUNK_LEN];
    let mut wbuf = [0u64; CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(CHUNK_LEN);
        let vs = fill_f64_chunk(&values, value_kind, start, len, &mut vbuf);
        let ws = fill_u64_chunk(&weights, weight_kind, start, len, &mut wbuf);
        let chunk_places = &places[start..start + len];
        match validity {
            Some(v) => {
                for (i, ((&place, &val), &w)) in chunk_places
                    .iter()
                    .zip(vs.iter())
                    .zip(ws.iter())
                    .enumerate()
                {
                    if v.get_bit(start + i) {
                        f(place.next(offset).get::<S>(), val, w);
                    }
                }
            }
            None => {
                for ((&place, &val), &w) in chunk_places.iter().zip(vs.iter()).zip(ws.iter()) {
                    f(place.next(offset).get::<S>(), val, w);
                }
            }
        }
        start += len;
    }
    Ok(())
}
