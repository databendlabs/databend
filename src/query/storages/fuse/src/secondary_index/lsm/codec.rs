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

//! One scalar type per index. NULL sorts before every non-null key.

use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::i256;
use roaring::RoaringTreemap;
use twox_hash::XxHash3_64;

use super::invalid;

pub const PREFIX: usize = 32;
pub const MAX_KEY: usize = 1 + PREFIX + 1 + 8;
pub type Key = Vec<u8>;

fn ordered_float(bits: u64, sign: u64) -> u64 {
    if bits & sign == 0 { bits ^ sign } else { !bits }
}

pub fn encode(value: ScalarRef<'_>) -> Result<Key> {
    let mut key = Vec::with_capacity(MAX_KEY);
    encode_into(value, &mut key)?;
    Ok(key)
}

pub fn encode_into(value: ScalarRef<'_>, key: &mut Vec<u8>) -> Result<()> {
    let start = key.len();
    key.push(1);
    macro_rules! signed {
        ($v:expr) => {{
            key.extend($v.to_be_bytes());
            key[start + 1] ^= 0x80;
        }};
    }
    match value {
        ScalarRef::Null => key[start] = 0,
        ScalarRef::Boolean(v) => key.push(v as u8),
        ScalarRef::Date(v) => signed!(v),
        ScalarRef::Timestamp(v) => signed!(v),
        ScalarRef::Number(n) => match n {
            NumberScalar::UInt8(v) => key.push(v),
            NumberScalar::UInt16(v) => key.extend(v.to_be_bytes()),
            NumberScalar::UInt32(v) => key.extend(v.to_be_bytes()),
            NumberScalar::UInt64(v) => key.extend(v.to_be_bytes()),
            NumberScalar::Int8(v) => signed!(v),
            NumberScalar::Int16(v) => signed!(v),
            NumberScalar::Int32(v) => signed!(v),
            NumberScalar::Int64(v) => signed!(v),
            NumberScalar::Float32(v) => {
                let v = if v.is_nan() {
                    f32::NAN
                } else if v.0 == 0.0 {
                    0.0
                } else {
                    v.0
                };
                key.extend((ordered_float(v.to_bits() as u64, 1 << 31) as u32).to_be_bytes());
            }
            NumberScalar::Float64(v) => {
                let v = if v.is_nan() {
                    f64::NAN
                } else if v.0 == 0.0 {
                    0.0
                } else {
                    v.0
                };
                key.extend(ordered_float(v.to_bits(), 1 << 63).to_be_bytes());
            }
        },
        ScalarRef::Decimal(d) => match d {
            DecimalScalar::Decimal64(v, _) => signed!(v),
            DecimalScalar::Decimal128(v, _) => signed!(v),
            DecimalScalar::Decimal256(v, _) => signed!(v),
        },
        ScalarRef::String(v) => {
            let bytes = v.as_bytes();
            if bytes.len() <= PREFIX {
                key.extend(bytes);
                key.push(0);
            } else {
                key.extend(&bytes[..PREFIX]);
                key.push(1);
                key.extend(XxHash3_64::oneshot(bytes).to_be_bytes());
            }
        }
        _ => {
            key.truncate(start);
            return Err(invalid("unsupported scalar"));
        }
    }
    Ok(())
}

/// A hashed suffix has no ordering within its prefix. Even a strict
/// comparison must include both endpoints of that bucket.
pub fn widen(mut key: Key, lower: bool) -> Key {
    if key.len() == MAX_KEY {
        key[PREFIX + 2..].fill(if lower { 0 } else { 255 });
    }
    key
}

/// Only exact keys can be evaluated by a residual expression.
pub fn decode(key: &[u8], ty: &DataType) -> Result<Scalar> {
    if key == [0] {
        return Ok(Scalar::Null);
    }
    let bytes = key
        .strip_prefix(&[1])
        .ok_or_else(|| invalid("key prefix"))?;
    macro_rules! read {
        ($t:ty) => {
            <$t>::from_be_bytes(bytes.try_into().map_err(|_| invalid("key length"))?)
        };
    }
    macro_rules! signed {
        ($t:ty) => {{
            let mut data: [u8; size_of::<$t>()] =
                bytes.try_into().map_err(|_| invalid("signed key length"))?;
            data[0] ^= 128;
            <$t>::from_be_bytes(data)
        }};
    }
    Ok(match ty.remove_nullable() {
        DataType::Boolean => Scalar::Boolean(read!(u8) != 0),
        DataType::Timestamp => Scalar::Timestamp(signed!(i64)),
        DataType::Date => Scalar::Date(signed!(i32)),
        DataType::String => Scalar::String(
            std::str::from_utf8(
                bytes
                    .strip_suffix(&[0])
                    .ok_or_else(|| invalid("string terminator"))?,
            )
            .map_err(invalid)?
            .to_owned(),
        ),
        DataType::Decimal(d) => Scalar::Decimal(match DecimalDataType::from(d) {
            DecimalDataType::Decimal64(s) => DecimalScalar::Decimal64(signed!(i64), s),
            DecimalDataType::Decimal128(s) => DecimalScalar::Decimal128(signed!(i128), s),
            DecimalDataType::Decimal256(s) => DecimalScalar::Decimal256(signed!(i256), s),
        }),
        DataType::Number(n) => Scalar::Number(match n {
            NumberDataType::UInt8 => NumberScalar::UInt8(read!(u8)),
            NumberDataType::UInt16 => NumberScalar::UInt16(read!(u16)),
            NumberDataType::UInt32 => NumberScalar::UInt32(read!(u32)),
            NumberDataType::UInt64 => NumberScalar::UInt64(read!(u64)),
            NumberDataType::Int8 => NumberScalar::Int8(signed!(i8)),
            NumberDataType::Int16 => NumberScalar::Int16(signed!(i16)),
            NumberDataType::Int32 => NumberScalar::Int32(signed!(i32)),
            NumberDataType::Int64 => NumberScalar::Int64(signed!(i64)),
            NumberDataType::Float32 => {
                let n = read!(u32);
                NumberScalar::Float32(
                    f32::from_bits(if n >> 31 == 0 { !n } else { n ^ (1 << 31) }).into(),
                )
            }
            NumberDataType::Float64 => {
                let n = read!(u64);
                NumberScalar::Float64(
                    f64::from_bits(if n >> 63 == 0 { !n } else { n ^ (1 << 63) }).into(),
                )
            }
        }),
        _ => return Err(invalid("unsupported key type")),
    })
}

pub(super) fn varint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

pub fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (value, rest) = input
        .split_at_checked(len)
        .ok_or_else(|| invalid("short record"))?;
    *input = rest;
    Ok(value)
}

pub(super) fn read_varint(input: &mut &[u8]) -> Result<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let b = take(input, 1)?[0];
        if shift == 63 && b > 1 {
            break;
        }
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(n);
        }
    }
    Err(invalid("varint overflow"))
}

const INLINE: usize = 256;

// roaring 0.10 reads portable run containers but only writes arrays and
// bitmaps. Emit a single portable run for a contiguous dense posting.
fn bitmap(seqs: &[u64]) -> Result<Vec<u8>> {
    let first = seqs[0];
    let last = seqs[seqs.len() - 1];
    let mut bytes = Vec::new();
    if first >> 16 == last >> 16 && last - first == seqs.len() as u64 - 1 {
        let span = (last - first) as u16;
        bytes.extend(1u64.to_le_bytes());
        bytes.extend(((first >> 32) as u32).to_le_bytes());
        bytes.extend(12347u32.to_le_bytes()); // SERIAL_COOKIE, one container
        bytes.push(1);
        bytes.extend(((first >> 16) as u16).to_le_bytes());
        bytes.extend(span.to_le_bytes());
        bytes.extend(1u16.to_le_bytes());
        bytes.extend((first as u16).to_le_bytes());
        bytes.extend(span.to_le_bytes());
    } else {
        seqs.iter()
            .copied()
            .collect::<RoaringTreemap>()
            .serialize_into(&mut bytes)?;
    }
    Ok(bytes)
}

pub enum Posting {
    Inline(Vec<u64>),
    Overflow { offset: u64, len: u32, count: u32 },
    Saturated,
}

/// The caller supplies sorted, distinct sequences and writes overflow
/// regions independently, so a point miss never decodes a hot posting.
pub fn put_posting(
    out: &mut Vec<u8>,
    seqs: &[u64],
    base: u64,
    associated: u64,
    overflow: impl FnOnce(Vec<u8>) -> Result<(u64, u32)>,
) -> Result<()> {
    if seqs.len() == 1 {
        out.push(0);
        varint(seqs[0] - base, out);
        return Ok(());
    }
    if associated >= 32 && seqs.len() as u64 * 10 >= associated * 9 {
        out.push(4);
        return Ok(());
    }
    if seqs.len() <= 128 {
        let start = out.len();
        out.push(1);
        varint(seqs.len() as u64, out);
        let mut prev = base;
        for &seq in seqs {
            varint(seq - prev, out);
            prev = seq;
        }
        if out.len() - start <= INLINE {
            return Ok(());
        }
        out.truncate(start);
    }
    let bytes = bitmap(seqs)?;
    if bytes.len() <= INLINE {
        out.push(2);
        varint(bytes.len() as u64, out);
        out.extend(bytes);
    } else {
        let (offset, len) = overflow(bytes)?;
        out.push(3);
        out.extend(offset.to_le_bytes());
        out.extend(len.to_le_bytes());
        out.extend(u32::try_from(seqs.len())?.to_le_bytes());
    }
    Ok(())
}

pub fn posting(input: &mut &[u8], base: u64) -> Result<Posting> {
    Ok(match take(input, 1)?[0] {
        tag @ (0 | 1) => {
            let count = if tag == 0 { 1 } else { read_varint(input)? };
            if !(1..=128).contains(&count) {
                return Err(invalid("posting count"));
            }
            let mut seq = base;
            let mut seqs = Vec::with_capacity(count as usize);
            for _ in 0..count {
                seq = seq
                    .checked_add(read_varint(input)?)
                    .ok_or_else(|| invalid("sequence overflow"))?;
                seqs.push(seq);
            }
            Posting::Inline(seqs)
        }
        2 => {
            let len = read_varint(input)? as usize;
            Posting::Inline(
                RoaringTreemap::deserialize_from(take(input, len)?)?
                    .into_iter()
                    .collect(),
            )
        }
        3 => Posting::Overflow {
            offset: u64::from_le_bytes(take(input, 8)?.try_into().unwrap()),
            len: u32::from_le_bytes(take(input, 4)?.try_into().unwrap()),
            count: u32::from_le_bytes(take(input, 4)?.try_into().unwrap()),
        },
        4 => Posting::Saturated,
        _ => return Err(invalid("posting tag")),
    })
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DecimalSize;

    use super::*;

    #[test]
    fn key_order_and_truncation() -> Result<()> {
        let keys = [
            f64::NEG_INFINITY,
            -5.,
            -0.,
            0.,
            2.,
            f64::INFINITY,
            f64::NAN,
            f64::from_bits(u64::MAX),
        ]
        .map(|v| encode(ScalarRef::Number(NumberScalar::Float64(v.into()))).unwrap());
        assert!(keys.is_sorted());
        assert_eq!(keys[2], keys[3]);
        assert_eq!(keys[6], keys[7]);
        for key in &keys {
            assert_eq!(
                &encode(decode(key, &DataType::Number(NumberDataType::Float64))?.as_ref())?,
                key
            );
        }
        let size = DecimalSize::new(60, 4)?;
        let mut prev = vec![0];
        for n in [-123456i128, -1, 0, 1, i128::MAX] {
            let value = Scalar::Decimal(DecimalScalar::Decimal256(i256::from(n), size));
            let key = encode(value.as_ref())?;
            assert!(prev < key);
            assert_eq!(decode(&key, &DataType::Decimal(size))?, value);
            prev = key;
        }
        let short = "x".repeat(PREFIX);
        let lo = encode(ScalarRef::String(&format!("{short}a")))?;
        let hi = encode(ScalarRef::String(&format!("{short}b")))?;
        assert_eq!(lo.len(), MAX_KEY);
        assert!(encode(ScalarRef::String(&short))? < lo);
        for candidate in [&lo, &hi] {
            assert!(
                &widen(lo.clone(), true) <= candidate && candidate <= &widen(hi.clone(), false)
            );
        }
        assert!(encode(ScalarRef::Null)? < encode(ScalarRef::Date(i32::MIN))?);
        Ok(())
    }

    #[test]
    fn adaptive_postings() -> Result<()> {
        let base = 1u64 << 40;
        for (tag, values) in [
            vec![base + 900],
            vec![base + 1, base + 200],
            (base..base + 150).collect(),
            (base..base + 800).step_by(2).collect(),
            (base..base + 900).collect(),
        ]
        .into_iter()
        .enumerate()
        {
            let mut out = Vec::new();
            let mut body = Vec::new();
            put_posting(&mut out, &values, base, 1000, |bytes| {
                body = bytes;
                Ok((99, body.len() as u32))
            })?;
            assert_eq!(out[0] as usize, tag);
            match posting(&mut out.as_slice(), base)? {
                Posting::Inline(seqs) => assert_eq!(seqs, values),
                Posting::Overflow { offset, len, count } => {
                    assert_eq!((offset, len, count), (99, body.len() as u32, 400));
                    assert!(
                        RoaringTreemap::deserialize_from(body.as_slice())?
                            .iter()
                            .eq(values)
                    );
                }
                Posting::Saturated => assert_eq!(out, [4]),
            }
        }
        Ok(())
    }
}
