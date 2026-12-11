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

//! JSONB binary wire-format constants, reader/cursor primitives, validators,
//! and zero-copy container slicing helpers.

use jsonb::Error;

use crate::types::BinaryColumn;
use crate::types::binary::BinaryColumnBuilder;
use crate::types::string::StringColumnBuilder;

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

// Number payload type tags (matching jsonb::core::databend::constants).
pub const NUMBER_ZERO: u8 = 0x00;
pub const NUMBER_NAN: u8 = 0x10;
pub const NUMBER_INF: u8 = 0x20;
pub const NUMBER_NEG_INF: u8 = 0x30;
pub const NUMBER_INT: u8 = 0x40;
pub const NUMBER_UINT: u8 = 0x50;
pub const NUMBER_FLOAT: u8 = 0x60;
pub const NUMBER_DECIMAL: u8 = 0x70;

// Extension payload type tags (matching jsonb::core::databend::constants).
pub const EXTENSION_BINARY: u8 = 0x00;
pub const EXTENSION_DATE: u8 = 0x10;
pub const EXTENSION_TIMESTAMP: u8 = 0x20;
pub const EXTENSION_TIMESTAMP_TZ: u8 = 0x30;
pub const EXTENSION_INTERVAL: u8 = 0x40;
pub const EXTENSION_TIMESTAMP_NTZ: u8 = 0x50;

/// Maximum container nesting depth, matching `jsonb::constants::MAX_NESTING_DEPTH`.
pub const MAX_NESTING_DEPTH: usize = 512;

/// Pre-encoded JSONB bytes for top-level scalar `null`.
pub const JSONB_NULL_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
/// Pre-encoded JSONB bytes for top-level scalar `false`.
pub const JSONB_FALSE_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00];
/// Pre-encoded JSONB bytes for top-level scalar `true`.
pub const JSONB_TRUE_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00];

/// Result of looking up a member inside a raw JSONB container.
pub enum MemberLookup<'a> {
    Found(u32, &'a [u8]),
    NotFound,
    Invalid,
}

#[inline(always)]
pub fn read_be_u32(b: &[u8], off: usize) -> Option<u32> {
    b.get(off..off + 4)?.try_into().ok().map(u32::from_be_bytes)
}

#[inline(always)]
pub fn decode_jentry(e: u32) -> Option<(u32, usize)> {
    let (tc, len) = (e & JENTRY_TYPE_MASK, (e & JENTRY_LEN_MASK) as usize);
    (tc != JENTRY_TYPE_MASK
        && (len == 0 || !matches!(tc, NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY)))
    .then_some((tc, len))
}

#[inline(always)]
pub fn write_scalar_bytes(buf: &mut Vec<u8>, je: u32, payload: &[u8]) {
    buf.extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
    buf.extend_from_slice(&je.to_be_bytes());
    buf.extend_from_slice(payload);
}

#[inline(always)]
pub fn validate_header(b: &[u8]) -> Option<(u32, usize)> {
    let h = read_be_u32(b, 0)?;
    let (t, n) = (
        h & CONTAINER_HEADER_TYPE_MASK,
        (h & CONTAINER_HEADER_LEN_MASK) as usize,
    );
    match t {
        SCALAR_CONTAINER_TAG => (n == 0).then_some((t, 0)),
        ARRAY_CONTAINER_TAG if n <= (b.len() - 4) / 4 => Some((t, n)),
        OBJECT_CONTAINER_TAG if n <= (b.len() - 4) / 8 => Some((t, n)),
        _ => None,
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

#[inline(always)]
pub fn validate_number(p: &[u8]) -> bool {
    let Some((&ty, rest)) = p.split_first() else {
        return false;
    };
    let len = rest.len();
    match ty {
        NUMBER_ZERO | NUMBER_NAN | NUMBER_INF | NUMBER_NEG_INF => len == 0,
        NUMBER_INT | NUMBER_UINT => matches!(len, 1 | 2 | 4 | 8),
        NUMBER_FLOAT => len == 8,
        NUMBER_DECIMAL => matches!(len, 9 | 17 | 18 | 33 | 34),
        _ => false,
    }
}

#[inline(always)]
pub fn validate_extension(p: &[u8]) -> bool {
    let Some((&ty, rest)) = p.split_first() else {
        return false;
    };
    let len = rest.len();
    match ty {
        EXTENSION_BINARY => true,
        EXTENSION_DATE => len == 4,
        EXTENSION_TIMESTAMP | EXTENSION_TIMESTAMP_NTZ => len == 8,
        EXTENSION_TIMESTAMP_TZ => len == 9 || len == 12,
        EXTENSION_INTERVAL => len == 16,
        _ => false,
    }
}

#[inline(always)]
pub fn validate_utf8(p: &[u8]) -> bool {
    p.is_ascii() || std::str::from_utf8(p).is_ok()
}

#[inline]
pub fn decode_member(raw: &[u8], je: usize, off: usize) -> Option<(u32, &[u8])> {
    let (tc, len) = decode_jentry(read_be_u32(raw, je)?)?;
    let d = raw.get(off..off.checked_add(len)?)?;
    match tc {
        NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY => Some((tc, &[])),
        STRING_TAG if validate_utf8(d) => Some((tc | len as u32, d)),
        NUMBER_TAG | EXTENSION_TAG => Some((tc | len as u32, d)),
        CONTAINER_TAG => Some((CONTAINER_TAG, d)),
        _ => None,
    }
}

#[inline]
pub fn skip_jentries(
    raw: &[u8],
    mut je: usize,
    mut off: usize,
    n: usize,
) -> Option<(usize, usize)> {
    for _ in 0..n {
        let len = decode_jentry(read_be_u32(raw, je)?)?.1;
        (je, off) = (je + 4, off.checked_add(len)?);
    }
    Some((je, off))
}

#[inline]
pub fn find_object_member<'a>(raw: &'a [u8], len: usize, key: &[u8]) -> MemberLookup<'a> {
    let (mut je, mut off) = (4, 4 + 8 * len);
    for _ in 0..len {
        let Some((tc, kl)) = read_be_u32(raw, je).and_then(decode_jentry) else {
            return MemberLookup::Invalid;
        };
        if tc != STRING_TAG {
            return MemberLookup::Invalid;
        }
        je += 4;
        let Some(end) = off.checked_add(kl) else {
            return MemberLookup::Invalid;
        };
        if kl == key.len() {
            let Some(kbytes) = raw.get(off..end) else {
                return MemberLookup::Invalid;
            };
            if kbytes == key {
                return match skip_jentries(raw, je, end, len - 1)
                    .and_then(|(je, off)| decode_member(raw, je, off))
                {
                    Some((tc, p)) => MemberLookup::Found(tc, p),
                    None => MemberLookup::Invalid,
                };
            }
        }
        off = end;
    }
    MemberLookup::NotFound
}

#[inline]
pub fn get_array_member<'a>(raw: &'a [u8], len: usize, idx: i32) -> MemberLookup<'a> {
    let p = if idx >= 0 {
        idx as i64
    } else {
        len as i64 + idx as i64
    };
    if p < 0 || p >= len as i64 {
        return MemberLookup::NotFound;
    }
    match skip_jentries(raw, 4, 4 + 4 * len, p as usize)
        .and_then(|(je, off)| decode_member(raw, je, off))
    {
        Some((tc, d)) => MemberLookup::Found(tc, d),
        None => MemberLookup::Invalid,
    }
}

/// Depth below which [`validate_container`] recurses directly without invoking
/// `#[recursive::recursive]` (`stacker::maybe_grow`), avoiding per-container
/// stack-probe overhead on shallow JSONB documents while keeping deep
/// containers stack-safe up to [`MAX_NESTING_DEPTH`].
const VALIDATE_STACK_CHECK_DEPTH: usize = 32;

/// Recursively validates an array or object JSONB container in-place without
/// heap allocations, enforcing `MAX_NESTING_DEPTH`, UTF-8 keys/strings, sorted
/// unique object keys, and valid number/extension payload lengths.
#[inline]
pub fn validate_container(x: &[u8], depth: usize) -> Option<()> {
    if depth < VALIDATE_STACK_CHECK_DEPTH {
        validate_container_inner(x, depth)
    } else {
        validate_container_deep(x, depth)
    }
}

#[inline]
fn validate_container_inner(x: &[u8], depth: usize) -> Option<()> {
    if depth >= MAX_NESTING_DEPTH {
        return None;
    }
    let next_depth = depth + 1;
    match validate_header(x)? {
        (ARRAY_CONTAINER_TAG, n) => {
            let mut off = 4 + 4 * n;
            for i in 0..n {
                off = val_mem(x, read_be_u32(x, 4 + 4 * i)?, off, next_depth)?.2;
            }
            Some(())
        }
        (OBJECT_CONTAINER_TAG, n) => {
            let mut ko = 4 + 8 * n;
            let mut prev_key: Option<&[u8]> = None;
            for i in 0..n {
                let (tc, kl) = decode_jentry(read_be_u32(x, 4 + 4 * i)?)?;
                if tc != STRING_TAG {
                    return None;
                }
                let next = ko.checked_add(kl)?;
                let kp = x.get(ko..next)?;
                if !validate_utf8(kp) || prev_key.is_some_and(|prev| prev >= kp) {
                    return None;
                }
                prev_key = Some(kp);
                ko = next;
            }
            let mut vo = ko;
            for i in 0..n {
                vo = val_mem(x, read_be_u32(x, 4 + 4 * (n + i))?, vo, next_depth)?.2;
            }
            Some(())
        }
        _ => None,
    }
}

#[cold]
#[recursive::recursive]
fn validate_container_deep(x: &[u8], depth: usize) -> Option<()> {
    validate_container_inner(x, depth)
}

#[inline]
fn val_mem(x: &[u8], je: u32, off: usize, depth: usize) -> Option<(u32, &[u8], usize)> {
    let (tc, len) = decode_jentry(je)?;
    let p = x.get(off..off.checked_add(len)?)?;
    let ok = match tc {
        CONTAINER_TAG => validate_container(p, depth).is_some(),
        STRING_TAG => validate_utf8(p),
        NUMBER_TAG => validate_number(p),
        EXTENSION_TAG => validate_extension(p),
        NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY => true,
        _ => false,
    };
    ok.then_some((tc, p, off + len))
}

#[inline]
fn push_mem(b: &mut BinaryColumnBuilder, tc: u32, p: &[u8]) {
    if tc == CONTAINER_TAG {
        b.data.extend_from_slice(p);
    } else {
        write_scalar_bytes(&mut b.data, tc | p.len() as u32, p);
    }
    b.commit_row();
}

#[inline]
fn container_len(x: &[u8], want: u32, other: u32) -> Option<Option<usize>> {
    if x == JSONB_NULL_BYTES {
        return Some(None);
    }
    match validate_header(x)? {
        (t, n) if t == want => Some(Some(n)),
        (t, _) if t == other => {
            validate_container(x, 0)?;
            Some(None)
        }
        (SCALAR_CONTAINER_TAG, _) => {
            (val_mem(x, read_be_u32(x, 4)?, 8, 0)?.0 != CONTAINER_TAG).then_some(None)
        }
        _ => None,
    }
}

pub(crate) fn builder_for(c: &BinaryColumn) -> BinaryColumnBuilder {
    let cap = c.memory_size().saturating_sub(c.len() * 8).min(256 << 20);
    BinaryColumnBuilder::with_capacity(c.len(), cap)
}

#[inline]
pub(crate) fn slice_array(x: &[u8], b: &mut BinaryColumnBuilder) -> Option<()> {
    let Some(n) = container_len(x, ARRAY_CONTAINER_TAG, OBJECT_CONTAINER_TAG)? else {
        return Some(());
    };
    let (sd, sr, mut off) = (b.data.len(), b.len(), 4 + 4 * n);
    for i in 0..n {
        let Some((tc, p, next)) = read_be_u32(x, 4 + 4 * i).and_then(|j| val_mem(x, j, off, 1))
        else {
            b.data.truncate(sd);
            b.offsets.truncate(sr + 1);
            return None;
        };
        off = next;
        push_mem(b, tc, p);
    }
    Some(())
}

#[inline]
pub(crate) fn slice_object(
    x: &[u8],
    kb: &mut StringColumnBuilder,
    vb: &mut BinaryColumnBuilder,
) -> Option<()> {
    let Some(n) = container_len(x, OBJECT_CONTAINER_TAG, ARRAY_CONTAINER_TAG)? else {
        return Some(());
    };
    let mut ko = 4 + 8 * n;
    let mut prev_key: Option<&[u8]> = None;
    for i in 0..n {
        let (tc, kp, next) = val_mem(x, read_be_u32(x, 4 + 4 * i)?, ko, 1)?;
        if tc != STRING_TAG || prev_key.is_some_and(|prev| prev >= kp) {
            return None;
        }
        prev_key = Some(kp);
        ko = next;
    }
    let (mut vo, v0) = (ko, ko);
    for i in 0..n {
        vo = val_mem(x, read_be_u32(x, 4 + 4 * (n + i))?, vo, 1)?.2;
    }
    (ko, vo) = (4 + 8 * n, v0);
    for i in 0..n {
        let (kj, vj) = (read_be_u32(x, 4 + 4 * i)?, read_be_u32(x, 4 + 4 * (n + i))?);
        let (kl, vl) = (
            (kj & JENTRY_LEN_MASK) as usize,
            (vj & JENTRY_LEN_MASK) as usize,
        );
        kb.put_and_commit(unsafe { std::str::from_utf8_unchecked(&x[ko..ko + kl]) });
        push_mem(vb, vj & JENTRY_TYPE_MASK, &x[vo..vo + vl]);
        (ko, vo) = (ko + kl, vo + vl);
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;

    use super::*;
    use crate::Column;
    use crate::Evaluator;

    #[test]
    fn test_jsonb_slice() {
        let enc = |s: &str| jsonb::parse_value(s.as_bytes()).unwrap().to_vec().unwrap();
        let dec = |c: &Column| -> String {
            let v = c.as_variant().unwrap();
            let it = v.iter().map(|b| jsonb::from_slice(b).unwrap().to_string());
            it.collect::<Vec<_>>().join(",")
        };
        let w = |ws: &[u32], t: &[u8]| {
            let mut v: Vec<u8> = ws.iter().flat_map(|x| x.to_be_bytes()).collect();
            v.extend_from_slice(t);
            v
        };
        let bcol = |rows: &[Vec<u8>]| {
            let mut b = BinaryColumnBuilder::with_capacity(rows.len(), 64);
            for r in rows {
                b.put_slice(r);
                b.commit_row();
            }
            b.build()
        };
        let (at, obj, sc) = (
            ARRAY_CONTAINER_TAG,
            OBJECT_CONTAINER_TAG,
            SCALAR_CONTAINER_TAG,
        );
        let (ct, st, tr, nl) = (CONTAINER_TAG, STRING_TAG, TRUE_JENTRY, NULL_JENTRY);
        let bad_a = w(&[at | 2, tr, st | 99], &[]);
        let val = Bitmap::from([true, true, true, true, true, false, true]);
        let inv_e = Some(Bitmap::from([true, true, true, true, true, true, false]));
        let a_mix = enc(r#"[null,true,false,42,"hi",[1,2],{"a":"b"}]"#);
        let acol = bcol(&[
            a_mix,
            enc("[]"),
            JSONB_NULL_BYTES.to_vec(),
            enc(r#"{"k":1}"#),
            enc("123"),
            vec![9; 2],
            bad_a.clone(),
        ]);
        assert!(Evaluator::variant_array_elements(&acol, Some(&val), false).is_err());
        let (el, off, inv) = Evaluator::variant_array_elements(&acol, Some(&val), true).unwrap();
        assert_eq!(dec(&el), r#"null,true,false,42,"hi",[1,2],{"a":"b"}"#);
        assert_eq!((off, inv), (vec![0, 7, 7, 7, 7, 7, 7, 7], inv_e.clone()));

        let bad_o = w(&[obj | 2, st | 1, st | 1, tr, st | 50], b"km");
        let o_mix = enc(r#"{"a":1,"b":"hi","c":null,"d":[10],"e":{"x":true}}"#);
        let ocol = bcol(&[
            o_mix,
            enc("{}"),
            JSONB_NULL_BYTES.to_vec(),
            enc("[1,2]"),
            enc("42"),
            vec![9; 2],
            bad_o.clone(),
        ]);
        assert!(Evaluator::variant_object_entries(&ocol, Some(&val), false).is_err());
        let (ks, vs, off, inv) =
            Evaluator::variant_object_entries(&ocol, Some(&val), true).unwrap();
        assert_eq!(ks.as_string().unwrap().iter().collect::<Vec<_>>(), [
            "a", "b", "c", "d", "e"
        ]);
        assert_eq!(dec(&vs), r#"1,"hi",null,[10],{"x":true}"#);
        assert_eq!((off, inv), (vec![0, 5, 5, 5, 5, 5, 5, 5], inv_e));

        let mut ab = BinaryColumnBuilder::with_capacity(4, 32);
        let b1 = w(&[at | 1, st | 2], &[0xFF, 0xFE]);
        let b2 = w(&[at | 1, ct | 8, sc, nl], &[]);
        let b3 = w(&[sc, ct | 4, at], &[]);
        for b in [vec![], vec![0x80, 0], b1, b2, b3, bad_a] {
            assert!(slice_array(&b, &mut ab).is_none() && ab.is_empty() && ab.data.is_empty());
        }
        let mut kb = StringColumnBuilder::with_capacity(4);
        let mut vb = BinaryColumnBuilder::with_capacity(4, 32);
        for b in [bad_o, w(&[obj | 1, tr, nl], &[])] {
            assert!(slice_object(&b, &mut kb, &mut vb).is_none() && kb.len() == 0 && vb.is_empty());
        }
    }

    #[test]
    fn test_jsonb_slice_validation_parity_with_from_slice() {
        // Run on a 16 MiB stack because debug builds of `jsonb::from_slice` recurse 512 frames.
        std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(run_jsonb_slice_validation_parity_with_from_slice)
            .unwrap()
            .join()
            .unwrap();
    }

    fn run_jsonb_slice_validation_parity_with_from_slice() {
        let w = |ws: &[u32], t: &[u8]| {
            let mut v: Vec<u8> = ws.iter().flat_map(|x| x.to_be_bytes()).collect();
            v.extend_from_slice(t);
            v
        };
        let bcol = |rows: &[Vec<u8>]| {
            let mut b = BinaryColumnBuilder::with_capacity(rows.len(), 64);
            for r in rows {
                b.put_slice(r);
                b.commit_row();
            }
            b.build()
        };
        let (at, obj) = (ARRAY_CONTAINER_TAG, OBJECT_CONTAINER_TAG);
        let (ct, st, nt, xt) = (CONTAINER_TAG, STRING_TAG, NUMBER_TAG, EXTENSION_TAG);

        // 1. Illegal reserved JEntry tag (0x7000_0000) rejected by decode_jentry and slice_array.
        assert!(decode_jentry(JENTRY_TYPE_MASK).is_none());
        assert!(decode_jentry(JENTRY_TYPE_MASK | 4).is_none());
        let bad_tag = w(&[at | 1, JENTRY_TYPE_MASK], &[]);
        assert!(jsonb::from_slice(&bad_tag).is_err());

        // 2. Corrupted number payload inside array must fail / mark row invalid (NOT yield [NULL]).
        let bad_num_array = w(&[at | 1, nt | 1], &[0xFF]);
        assert!(jsonb::from_slice(&bad_num_array).is_err());
        let bad_ext_array = w(&[at | 1, xt | 2], &[EXTENSION_DATE, 0x01]);
        assert!(jsonb::from_slice(&bad_ext_array).is_err());

        // 3. Corrupted `other` container (corrupted object passed to slice_array, corrupted array to slice_object).
        let bad_other_obj = w(&[obj | 1, st | 1, nt | 1], &[b'a', 0xFF]);
        assert!(jsonb::from_slice(&bad_other_obj).is_err());
        let bad_other_arr = w(&[at | 1, nt | 1], &[0xFF]);

        // 4. 512-level nesting succeeds; 513-level nesting is rejected (matching MAX_NESTING_DEPTH).
        let mk_nested = |depth: usize| {
            let mut cur = w(&[at], &[]); // 1 level: []
            for _ in 1..depth {
                let len = cur.len() as u32;
                cur = w(&[at | 1, ct | len], &cur);
            }
            cur
        };
        let depth_512 = mk_nested(512);
        let depth_513 = mk_nested(513);
        assert!(jsonb::from_slice(&depth_512).is_ok());
        assert!(jsonb::from_slice(&depth_513).is_err());
        // Shallow/deep `validate_container` boundary (depth 0, 31, 32, 512 vs 513).
        assert!(validate_container(&mk_nested(31), 0).is_some());
        assert!(validate_container(&mk_nested(32), 0).is_some());
        assert!(validate_container(&mk_nested(33), 0).is_some());
        assert!(validate_container(&depth_512, 0).is_some());
        assert!(validate_container(&depth_513, 0).is_none());

        let mut ab = BinaryColumnBuilder::with_capacity(4, 32);
        assert!(slice_array(&depth_512, &mut ab).is_some());
        ab.data.clear();
        ab.offsets.truncate(1);
        for bad in [
            &bad_tag,
            &bad_num_array,
            &bad_ext_array,
            &bad_other_obj,
            &depth_513,
        ] {
            assert!(slice_array(bad, &mut ab).is_none());
            assert!(ab.is_empty() && ab.data.is_empty());
        }
        let col = bcol(&[
            bad_tag,
            bad_num_array,
            bad_ext_array,
            bad_other_obj,
            depth_513,
        ]);
        assert!(Evaluator::variant_array_elements(&col, None, false).is_err());
        let (el, off, inv) = Evaluator::variant_array_elements(&col, None, true).unwrap();
        assert_eq!(el.len(), 0);
        assert_eq!(off, vec![0, 0, 0, 0, 0, 0]);
        assert_eq!(inv, Some(Bitmap::from([false, false, false, false, false])));

        let mut kb = StringColumnBuilder::with_capacity(4);
        let mut vb = BinaryColumnBuilder::with_capacity(4, 32);
        assert!(slice_object(&bad_other_arr, &mut kb, &mut vb).is_none());
        let ocol = bcol(&[bad_other_arr]);
        assert!(Evaluator::variant_object_entries(&ocol, None, false).is_err());
        let (_, _, _, inv) = Evaluator::variant_object_entries(&ocol, None, true).unwrap();
        assert_eq!(inv, Some(Bitmap::from([false])));

        // 5. Duplicate-key object falls back to jsonb::from_slice (last value wins, 1 unique key).
        let dup_obj = w(&[obj | 2, st | 1, st | 1, nt | 2, nt | 2], &[
            b'k', b'k', NUMBER_INT, 1, NUMBER_INT, 2,
        ]);
        assert!(slice_object(&dup_obj, &mut kb, &mut vb).is_none());
        let dup_col = bcol(&[dup_obj.clone()]);
        let (ks, vs, off, inv) = Evaluator::variant_object_entries(&dup_col, None, true).unwrap();
        let expected = jsonb::from_slice(&dup_obj).unwrap();
        let expected_obj = expected.as_object().unwrap();
        assert_eq!(ks.as_string().unwrap().iter().collect::<Vec<_>>(), vec![
            "k"
        ]);
        assert_eq!(off, vec![0, expected_obj.len() as u64]);
        assert_eq!(inv, None);
        assert_eq!(
            jsonb::from_slice(vs.as_variant().unwrap().index(0).unwrap()).unwrap(),
            expected_obj["k"]
        );
    }

    #[test]
    fn test_validate_container_deep_object_corruption_and_bool_constants() {
        assert_eq!(
            jsonb::from_slice(&JSONB_FALSE_BYTES).unwrap(),
            jsonb::Value::Bool(false)
        );
        assert_eq!(
            jsonb::from_slice(&JSONB_TRUE_BYTES).unwrap(),
            jsonb::Value::Bool(true)
        );

        let w = |ws: &[u32], t: &[u8]| {
            let mut v: Vec<u8> = ws.iter().flat_map(|x| x.to_be_bytes()).collect();
            v.extend_from_slice(t);
            v
        };
        let wrap_in_nested_objects = |inner: Vec<u8>, inner_is_container: bool, levels: usize| {
            let mut cur = inner;
            let mut is_ct = inner_is_container;
            for i in 0..levels {
                let val_je = if is_ct {
                    CONTAINER_TAG | (cur.len() as u32)
                } else {
                    cur.len() as u32
                };
                if i % 3 == 1 {
                    cur = w(&[ARRAY_CONTAINER_TAG | 1, val_je], &cur);
                } else {
                    let mut payload = vec![b'k'];
                    payload.extend_from_slice(&cur);
                    cur = w(
                        &[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 1, val_je],
                        &payload,
                    );
                }
                is_ct = true;
            }
            cur
        };

        // Valid mixed object/array chains crossing VALIDATE_STACK_CHECK_DEPTH (31, 32, 33, 48).
        let empty_obj = w(&[OBJECT_CONTAINER_TAG], &[]);
        for depth in [1usize, 31, 32, 33, 48] {
            let doc = wrap_in_nested_objects(empty_obj.clone(), true, depth - 1);
            assert!(
                validate_container(&doc, 0).is_some(),
                "valid depth={depth} rejected"
            );
            assert!(jsonb::from_slice(&doc).is_ok());
        }

        // Corrupt payloads placed at depth > VALIDATE_STACK_CHECK_DEPTH (40) must all be rejected.
        let unsorted_keys = w(
            &[
                OBJECT_CONTAINER_TAG | 2,
                STRING_TAG | 1,
                STRING_TAG | 1,
                TRUE_JENTRY,
                FALSE_JENTRY,
            ],
            b"ba",
        );
        let dup_keys = w(
            &[
                OBJECT_CONTAINER_TAG | 2,
                STRING_TAG | 1,
                STRING_TAG | 1,
                TRUE_JENTRY,
                FALSE_JENTRY,
            ],
            b"aa",
        );
        let bad_utf8_key = w(&[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 2, TRUE_JENTRY], &[
            0xFF, 0xFE,
        ]);
        let bad_utf8_val = w(
            &[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 1, STRING_TAG | 2],
            &[b'k', 0xFF, 0xFE],
        );
        let bad_num = w(
            &[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 1, NUMBER_TAG | 4],
            &[b'k', NUMBER_INT, 1, 2, 3],
        );
        let bad_ext = w(
            &[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 1, EXTENSION_TAG | 2],
            &[b'k', EXTENSION_TIMESTAMP, 0],
        );
        let truncated_val = w(
            &[OBJECT_CONTAINER_TAG | 1, STRING_TAG | 1, STRING_TAG | 5],
            b"khi",
        );

        for (name, bad_inner, invalid_wire) in [
            ("unsorted_keys", unsorted_keys, false),
            ("dup_keys", dup_keys, false),
            ("bad_utf8_key", bad_utf8_key, true),
            ("bad_utf8_val", bad_utf8_val, true),
            ("bad_num", bad_num, true),
            ("bad_ext", bad_ext, true),
            ("truncated_val", truncated_val, true),
        ] {
            assert_eq!(
                jsonb::from_slice(&bad_inner).is_err(),
                invalid_wire,
                "{name}"
            );
            let deep_bad = wrap_in_nested_objects(bad_inner, true, 40);
            assert!(
                validate_container(&deep_bad, 0).is_none(),
                "deep {name} must fail validate_container"
            );
        }
    }
}
