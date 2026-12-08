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
fn validate_jsonb_member(x: &[u8], jentry: u32, offset: usize) -> Option<(u32, &[u8], usize)> {
    let (type_code, elem_len) = decode_jentry(jentry)?;
    let end = offset.checked_add(elem_len)?;
    let payload = x.get(offset..end)?;
    match type_code {
        CONTAINER_TAG => {
            let (sub, _) = validate_header(payload)?;
            matches!(sub, ARRAY_CONTAINER_TAG | OBJECT_CONTAINER_TAG).then_some(())?;
        }
        STRING_TAG => {
            std::str::from_utf8(payload).ok()?;
        }
        NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY | NUMBER_TAG | EXTENSION_TAG => {}
        _ => return None,
    }
    Some((type_code, payload, end))
}

#[inline]
fn push_jsonb_member(builder: &mut BinaryColumnBuilder, type_code: u32, payload: &[u8]) {
    if type_code == CONTAINER_TAG {
        builder.data.extend_from_slice(payload);
    } else {
        builder
            .data
            .extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
        builder
            .data
            .extend_from_slice(&(type_code | (payload.len() as u32)).to_be_bytes());
        builder.data.extend_from_slice(payload);
    }
    builder.commit_row();
}

pub(super) fn variant_builder_for(col: &BinaryColumn) -> BinaryColumnBuilder {
    let cap = col
        .memory_size()
        .saturating_sub(col.len() * 8)
        .min(256 * 1024 * 1024);
    BinaryColumnBuilder::with_capacity(col.len(), cap)
}

/// Slices top-level JSONB array elements directly from raw bytes; returns `None` to trigger fallback.
#[inline]
pub(super) fn try_slice_jsonb_array_elements(
    x: &[u8],
    builder: &mut BinaryColumnBuilder,
) -> Option<()> {
    if x == JSONB_NULL {
        return Some(());
    }
    let (header_type, length) = validate_header(x)?;
    match header_type {
        ARRAY_CONTAINER_TAG => {
            let mut offset = 4 + 4 * length;
            for i in 0..length {
                let (tc, payload, next) =
                    validate_jsonb_member(x, read_be_u32(x, 4 + 4 * i)?, offset)?;
                offset = next;
                push_jsonb_member(builder, tc, payload);
            }
            Some(())
        }
        SCALAR_CONTAINER_TAG => {
            (validate_jsonb_member(x, read_be_u32(x, 4)?, 8)?.0 != CONTAINER_TAG).then_some(())
        }
        OBJECT_CONTAINER_TAG => Some(()),
        _ => None,
    }
}

/// Slices top-level JSONB object entries directly from raw bytes; validates before mutating builders.
#[inline]
pub(super) fn try_slice_jsonb_object_entries(
    x: &[u8],
    key_builder: &mut StringColumnBuilder,
    value_builder: &mut BinaryColumnBuilder,
) -> Option<()> {
    if x == JSONB_NULL {
        return Some(());
    }
    let (header_type, length) = validate_header(x)?;
    match header_type {
        OBJECT_CONTAINER_TAG => {
            let mut key_off = 4 + 8 * length;
            for i in 0..length {
                let (tc, _, next) = validate_jsonb_member(x, read_be_u32(x, 4 + 4 * i)?, key_off)?;
                (tc == STRING_TAG).then_some(())?;
                key_off = next;
            }
            let val_start = key_off;
            let mut val_off = val_start;
            for i in 0..length {
                val_off =
                    validate_jsonb_member(x, read_be_u32(x, 4 + 4 * (length + i))?, val_off)?.2;
            }
            let (mut k_off, mut v_off) = (4 + 8 * length, val_start);
            for i in 0..length {
                let k_len = (read_be_u32(x, 4 + 4 * i)? & JENTRY_LEN_MASK) as usize;
                key_builder.put_and_commit(unsafe {
                    std::str::from_utf8_unchecked(&x[k_off..k_off + k_len])
                });
                k_off += k_len;
                let vj = read_be_u32(x, 4 + 4 * (length + i))?;
                let v_len = (vj & JENTRY_LEN_MASK) as usize;
                push_jsonb_member(
                    value_builder,
                    vj & JENTRY_TYPE_MASK,
                    &x[v_off..v_off + v_len],
                );
                v_off += v_len;
            }
            Some(())
        }
        SCALAR_CONTAINER_TAG => {
            (validate_jsonb_member(x, read_be_u32(x, 4)?, 8)?.0 != CONTAINER_TAG).then_some(())
        }
        ARRAY_CONTAINER_TAG => Some(()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;

    use super::*;
    use crate::Column;
    use crate::Evaluator;
    use crate::types::BinaryColumn;
    use crate::types::binary::BinaryColumnBuilder;
    use crate::types::string::StringColumnBuilder;

    fn encode_json(s: &str) -> Vec<u8> {
        jsonb::parse_value(s.as_bytes()).unwrap().to_vec().unwrap()
    }

    fn decode_variants(col: &Column) -> Vec<String> {
        let Column::Variant(bin) = col else {
            panic!("expected Variant column, got {col:?}");
        };
        bin.iter()
            .map(|b| jsonb::from_slice(b).unwrap().to_string())
            .collect()
    }

    fn build_binary_col(rows: &[Vec<u8>]) -> BinaryColumn {
        let mut b = BinaryColumnBuilder::with_capacity(rows.len(), 64);
        for r in rows {
            b.put_slice(r);
            b.commit_row();
        }
        b.build()
    }

    #[test]
    fn test_try_slice_jsonb_array_elements_valid_and_non_array() {
        let mut builder = BinaryColumnBuilder::with_capacity(8, 128);

        // Mixed scalars + nested array + nested object.
        let arr = encode_json(r#"[null, true, false, 42, "hello", [1, 2], {"a": "b"}]"#);
        assert!(try_slice_jsonb_array_elements(&arr, &mut builder).is_some());
        assert_eq!(builder.len(), 7);

        // Empty array, JSONB_NULL, object, and scalar all succeed with 0 added elements.
        for non_array in [
            encode_json("[]"),
            JSONB_NULL.to_vec(),
            encode_json(r#"{"k": 1}"#),
            encode_json("123"),
            encode_json(r#""str""#),
            encode_json("true"),
        ] {
            let before = builder.len();
            assert!(try_slice_jsonb_array_elements(&non_array, &mut builder).is_some());
            assert_eq!(builder.len(), before);
        }

        let got = decode_variants(&Column::Variant(builder.build()));
        assert_eq!(got, vec![
            "null",
            "true",
            "false",
            "42",
            r#""hello""#,
            "[1,2]",
            r#"{"a":"b"}"#
        ]);
    }

    #[test]
    fn test_try_slice_jsonb_array_elements_corrupt_triggers_fallback() {
        let mut builder = BinaryColumnBuilder::with_capacity(4, 64);

        // Empty / truncated header.
        assert!(try_slice_jsonb_array_elements(&[], &mut builder).is_none());
        assert!(try_slice_jsonb_array_elements(&[0x80, 0x00], &mut builder).is_none());

        // Array header claiming 1 string element with invalid UTF-8 bytes.
        let mut bad_utf8 = Vec::new();
        bad_utf8.extend_from_slice(&(ARRAY_CONTAINER_TAG | 1).to_be_bytes());
        bad_utf8.extend_from_slice(&(STRING_TAG | 2).to_be_bytes());
        bad_utf8.extend_from_slice(&[0xFF, 0xFE]);
        assert!(try_slice_jsonb_array_elements(&bad_utf8, &mut builder).is_none());

        // Array with nested container jentry pointing to a scalar tag (invalid container).
        let mut bad_nested = Vec::new();
        bad_nested.extend_from_slice(&(ARRAY_CONTAINER_TAG | 1).to_be_bytes());
        bad_nested.extend_from_slice(&(CONTAINER_TAG | 8).to_be_bytes());
        bad_nested.extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
        bad_nested.extend_from_slice(&NULL_JENTRY.to_be_bytes());
        assert!(try_slice_jsonb_array_elements(&bad_nested, &mut builder).is_none());

        // Scalar container wrapping a CONTAINER_TAG jentry is rejected.
        let mut bad_scalar = Vec::new();
        bad_scalar.extend_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());
        bad_scalar.extend_from_slice(&(CONTAINER_TAG | 4).to_be_bytes());
        bad_scalar.extend_from_slice(&ARRAY_CONTAINER_TAG.to_be_bytes());
        assert!(try_slice_jsonb_array_elements(&bad_scalar, &mut builder).is_none());
    }

    #[test]
    fn test_try_slice_jsonb_object_entries_valid_and_atomic_fallback() {
        let mut keys = StringColumnBuilder::with_capacity(8);
        let mut vals = BinaryColumnBuilder::with_capacity(8, 128);

        let obj = encode_json(r#"{"a": 1, "b": "hi", "c": null, "d": [10], "e": {"x": true}}"#);
        assert!(try_slice_jsonb_object_entries(&obj, &mut keys, &mut vals).is_some());
        assert_eq!(keys.len(), 5);
        assert_eq!(vals.len(), 5);

        // Non-object values succeed with 0 added entries.
        for non_obj in [
            encode_json("{}"),
            JSONB_NULL.to_vec(),
            encode_json("[1, 2]"),
            encode_json("42"),
            encode_json(r#""text""#),
        ] {
            let before = keys.len();
            assert!(try_slice_jsonb_object_entries(&non_obj, &mut keys, &mut vals).is_some());
            assert_eq!(keys.len(), before);
            assert_eq!(vals.len(), before);
        }

        // Corrupt object: 2 entries where first key is valid, second value is truncated.
        // Builders must NOT be mutated when returning None.
        let mut corrupt_obj = Vec::new();
        corrupt_obj.extend_from_slice(&(OBJECT_CONTAINER_TAG | 2).to_be_bytes());
        corrupt_obj.extend_from_slice(&(STRING_TAG | 1).to_be_bytes()); // key 0: "k"
        corrupt_obj.extend_from_slice(&(STRING_TAG | 1).to_be_bytes()); // key 1: "m"
        corrupt_obj.extend_from_slice(&TRUE_JENTRY.to_be_bytes()); // val 0: true
        corrupt_obj.extend_from_slice(&(STRING_TAG | 50).to_be_bytes()); // val 1: out of bounds
        corrupt_obj.extend_from_slice(b"km");

        let (k_before, v_before, v_data_before) = (keys.len(), vals.len(), vals.data.len());
        assert!(try_slice_jsonb_object_entries(&corrupt_obj, &mut keys, &mut vals).is_none());
        assert_eq!(keys.len(), k_before);
        assert_eq!(vals.len(), v_before);
        assert_eq!(vals.data.len(), v_data_before);

        // Non-string key in object triggers fallback without mutating builders.
        let mut non_str_key = Vec::new();
        non_str_key.extend_from_slice(&(OBJECT_CONTAINER_TAG | 1).to_be_bytes());
        non_str_key.extend_from_slice(&TRUE_JENTRY.to_be_bytes());
        non_str_key.extend_from_slice(&NULL_JENTRY.to_be_bytes());
        assert!(try_slice_jsonb_object_entries(&non_str_key, &mut keys, &mut vals).is_none());
        assert_eq!(keys.len(), k_before);

        let key_col = keys.build();
        let got_keys: Vec<String> = key_col.iter().map(|s| s.to_string()).collect();
        let got_vals = decode_variants(&Column::Variant(vals.build()));
        assert_eq!(got_keys, vec!["a", "b", "c", "d", "e"]);
        assert_eq!(got_vals, vec![
            "1",
            r#""hi""#,
            "null",
            "[10]",
            r#"{"x":true}"#
        ]);
    }

    #[test]
    fn test_variant_array_elements_cast_vs_try_cast_and_validity() {
        // Row 0: valid array [1, 2]
        // Row 1: invalid bytes, but masked NULL via validity -> ignored!
        // Row 2: non-array object {"x": 1} -> 0 elements
        // Row 3: partially valid array (element 0 ok, element 1 truncated) -> triggers rollback + fallback error
        let mut partial_bad_arr = Vec::new();
        partial_bad_arr.extend_from_slice(&(ARRAY_CONTAINER_TAG | 2).to_be_bytes());
        partial_bad_arr.extend_from_slice(&TRUE_JENTRY.to_be_bytes());
        partial_bad_arr.extend_from_slice(&(STRING_TAG | 99).to_be_bytes());

        let col = build_binary_col(&[
            encode_json("[1, 2]"),
            vec![0xFF, 0xFF],
            encode_json(r#"{"x": 1}"#),
            partial_bad_arr,
        ]);
        let validity = Bitmap::from([true, false, true, true]);

        // CAST mode (invalid_as_null = false): errors on row 3.
        assert!(Evaluator::variant_array_elements(&col, Some(&validity), false).is_err());

        // TRY_CAST mode (invalid_as_null = true): rolls back element 0 of row 3, marks row 3 invalid.
        let (elems, offsets, invalid) =
            Evaluator::variant_array_elements(&col, Some(&validity), true).unwrap();
        assert_eq!(decode_variants(&elems), vec!["1", "2"]);
        assert_eq!(offsets, vec![0, 2, 2, 2, 2]);
        assert_eq!(invalid.unwrap(), Bitmap::from([true, true, true, false]));
    }

    #[test]
    fn test_variant_object_entries_cast_vs_try_cast_and_validity() {
        let col = build_binary_col(&[
            encode_json(r#"{"k1": 10, "k2": [1]}"#),
            vec![0xDE, 0xAD],
            encode_json("[1, 2, 3]"),
            vec![0xBA, 0xAD],
        ]);
        let validity = Bitmap::from([true, false, true, true]);

        // CAST mode errors on row 3.
        assert!(Evaluator::variant_object_entries(&col, Some(&validity), false).is_err());

        // TRY_CAST mode succeeds, keeps row 0 entries, marks row 3 invalid.
        let (keys, vals, offsets, invalid) =
            Evaluator::variant_object_entries(&col, Some(&validity), true).unwrap();
        let Column::String(key_str) = keys else {
            panic!("expected String column");
        };
        let got_keys: Vec<String> = key_str.iter().map(|s| s.to_string()).collect();
        assert_eq!(got_keys, vec!["k1", "k2"]);
        assert_eq!(decode_variants(&vals), vec!["10", "[1]"]);
        assert_eq!(offsets, vec![0, 2, 2, 2, 2]);
        assert_eq!(invalid.unwrap(), Bitmap::from([true, true, true, false]));
    }
}
