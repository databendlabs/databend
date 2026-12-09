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

use crate::types::BinaryColumn;
use crate::types::binary::BinaryColumnBuilder;
use crate::types::jsonb_writer::*;
use crate::types::string::StringColumnBuilder;
use crate::types::variant::JSONB_NULL;

#[inline]
fn val_mem(x: &[u8], je: u32, off: usize) -> Option<(u32, &[u8], usize)> {
    let (tc, len) = decode_jentry(je)?;
    let p = x.get(off..off.checked_add(len)?)?;
    let ok = match tc {
        CONTAINER_TAG => validate_header(p)?.0 != SCALAR_CONTAINER_TAG,
        STRING_TAG => std::str::from_utf8(p).is_ok(),
        NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY | NUMBER_TAG | EXTENSION_TAG => true,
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
    if x == JSONB_NULL {
        return Some(None);
    }
    match validate_header(x)? {
        (t, n) if t == want => Some(Some(n)),
        (t, _) if t == other => Some(None),
        (SCALAR_CONTAINER_TAG, _) => {
            (val_mem(x, read_be_u32(x, 4)?, 8)?.0 != CONTAINER_TAG).then_some(None)
        }
        _ => None,
    }
}

pub(super) fn builder_for(c: &BinaryColumn) -> BinaryColumnBuilder {
    let cap = c.memory_size().saturating_sub(c.len() * 8).min(256 << 20);
    BinaryColumnBuilder::with_capacity(c.len(), cap)
}

#[inline]
pub(super) fn slice_array(x: &[u8], b: &mut BinaryColumnBuilder) -> Option<()> {
    let Some(n) = container_len(x, ARRAY_CONTAINER_TAG, OBJECT_CONTAINER_TAG)? else {
        return Some(());
    };
    let (sd, sr, mut off) = (b.data.len(), b.len(), 4 + 4 * n);
    for i in 0..n {
        let Some((tc, p, next)) = read_be_u32(x, 4 + 4 * i).and_then(|j| val_mem(x, j, off)) else {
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
pub(super) fn slice_object(
    x: &[u8],
    kb: &mut StringColumnBuilder,
    vb: &mut BinaryColumnBuilder,
) -> Option<()> {
    let Some(n) = container_len(x, OBJECT_CONTAINER_TAG, ARRAY_CONTAINER_TAG)? else {
        return Some(());
    };
    let mut ko = 4 + 8 * n;
    for i in 0..n {
        let (tc, _, next) = val_mem(x, read_be_u32(x, 4 + 4 * i)?, ko)?;
        (tc == STRING_TAG).then_some(())?;
        ko = next;
    }
    let (mut vo, v0) = (ko, ko);
    for i in 0..n {
        vo = val_mem(x, read_be_u32(x, 4 + 4 * (n + i))?, vo)?.2;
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
            JSONB_NULL.to_vec(),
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
            JSONB_NULL.to_vec(),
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
}
