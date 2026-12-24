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

//! Fast paths for VARIANT functions. The `jsonb` crate does all JSONB encoding
//! and lookups; these plan the work once per block and write each row straight
//! into the output column.

use databend_common_expression::display::error_value;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::nullable::NullableColumnBuilder;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_expression::types::variant::*;
use databend_common_expression::types::*;
use databend_common_expression::*;
use jsonb::DuplicateKeyPolicy;
use jsonb::ObjectTemplate;
use jsonb::RawJsonb;
use jsonb::ValueWriter;
use jsonb::jsonpath::*;
use jsonb::keypath::*;
use jsonb::write_jsonb_to;

type NVar = NullableType<VariantType>;

const MAX_PREALLOC_BYTES: usize = 256 << 20;

enum FieldVal<'a> {
    Null,
    /// A constant value, encoded once as a JSONB value of its own.
    Const(Vec<u8>),
    /// A column, with the validity of a nullable column that has NULL rows, and
    /// whether it is encoded, as an encoded column may hold NULL values too.
    Col(&'a Column, Option<&'a Bitmap>, bool),
}

impl FieldVal<'_> {
    #[inline]
    fn is_null_at(&self, row: usize) -> bool {
        match self {
            FieldVal::Null => true,
            FieldVal::Const(_) => false,
            FieldVal::Col(col, validity, encoded) => {
                validity.is_some_and(|bm| !bm.get_bit(row))
                    || (*encoded && col.index(row) == Some(ScalarRef::Null))
            }
        }
    }

    #[inline]
    fn write(
        &self,
        w: &mut ValueWriter<'_>,
        values: &mut ColumnValueWriter<'_>,
        row: usize,
    ) -> Result<(), jsonb::Error> {
        match self {
            FieldVal::Null => w.null(),
            FieldVal::Const(bytes) => w.raw(RawJsonb::new(bytes)),
            FieldVal::Col(col, ..) => values.write(w, col, row),
        }
    }
}

/// Repeats one row on the general path, for its exact result or error.
#[cold]
#[inline(never)]
fn fallback_row(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    keep_null: bool,
    scalar_output: bool,
    i: usize,
    out: &mut Vec<u8>,
) {
    let rargs: Vec<_> = args
        .iter()
        .map(|a| match a {
            Value::Scalar(s) => Value::Scalar(s.clone()),
            Value::Column(c) => Value::Column(c.slice(i..i + 1)),
        })
        .collect();
    let mut rctx = EvalContext {
        generics: ctx.generics,
        num_rows: 1,
        validity: None,
        errors: None,
        func_ctx: ctx.func_ctx,
        strict_eval: ctx.strict_eval,
        suppress_error: ctx.suppress_error,
    };
    let res = super::variant::object_construct_impl_legacy(&rargs, &mut rctx, keep_null);
    if let Some(err) = rctx.errors {
        ctx.set_output_error(scalar_output, i, err.into_message());
    } else if let ScalarRef::Variant(b) = unsafe { res.index_unchecked(0) } {
        out.extend_from_slice(b);
    }
}

/// `object_construct` / `object_construct_keep_null` when every key is a constant string
/// or NULL and the non-NULL keys are distinct. Returns `None` to leave the call to the
/// general path: odd arguments, other keys, duplicate or oversized keys, or a constant
/// value that is not valid JSONB.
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
    let mut pairs = Vec::with_capacity(args.len() / 2);
    for [k, v] in args.as_chunks::<2>().0 {
        match k {
            Value::Scalar(Scalar::String(k)) => pairs.push((k.as_str(), v)),
            Value::Scalar(Scalar::Null) => {}
            _ => return None,
        }
    }
    pairs.sort_unstable_by(|a, b| a.0.cmp(b.0));
    if pairs.windows(2).any(|w| w[0].0 == w[1].0) {
        return None;
    }

    let tz = ctx.func_ctx.tz;
    let mut fields = Vec::with_capacity(pairs.len());
    for (k, v) in pairs {
        let fv = match v {
            Value::Scalar(Scalar::Null) if !keep_null => continue,
            Value::Scalar(Scalar::Null) => FieldVal::Null,
            Value::Scalar(s) => {
                let mut bytes = Vec::new();
                try_cast_scalar_to_variant(s.as_ref(), &tz, &mut bytes, None).ok()?;
                // Check the constant once instead of failing every row.
                write_jsonb_to(&mut Vec::new(), |w| w.raw(RawJsonb::new(&bytes))).ok()?;
                FieldVal::Const(bytes)
            }
            Value::Column(col) => {
                let (inner, bm) = match col {
                    Column::Nullable(nc) => (nc.column(), Some(nc.validity())),
                    c => (c, None),
                };
                let all_null = matches!(inner, Column::Null { .. })
                    || bm.is_some_and(|b| b.null_count() == col.len());
                if all_null {
                    if !keep_null {
                        continue;
                    }
                    FieldVal::Null
                } else {
                    let validity = bm.filter(|b| b.null_count() > 0);
                    FieldVal::Col(col, validity, matches!(inner, Column::Encoded(_)))
                }
            }
        };
        fields.push((k, fv));
    }

    let mut empty_object = Vec::new();
    write_jsonb_to(&mut empty_object, |w| w.object(0, |_| Ok(()))).ok()?;
    // Oversized keys or too many fields are left to the general path.
    let tpl =
        ObjectTemplate::try_new(fields.iter().map(|(k, _)| *k), DuplicateKeyPolicy::Reject).ok()?;
    let hdr = 4 + 8 * fields.len() + fields.iter().map(|(k, _)| k.len()).sum::<usize>();
    let est = cap.saturating_mul(hdr + 32).min(MAX_PREALLOC_BYTES);
    let mut builder = BinaryColumnBuilder::with_capacity(cap, est);
    let mut values = ColumnValueWriter::new(&tz);
    let scalar_output = len_opt.is_none();
    let all_present = keep_null
        || fields
            .iter()
            .all(|(_, f)| matches!(f, FieldVal::Const(_) | FieldVal::Col(_, None, false)));
    let mut pres = Vec::with_capacity(fields.len());
    for i in 0..cap {
        if !all_present {
            pres.clear();
            pres.extend((0..fields.len()).filter(|&fi| !fields[fi].1.is_null_at(i)));
        }
        // A failed row leaves no bytes.
        let written = if all_present || pres.len() == fields.len() {
            write_jsonb_to(&mut builder.data, |w| {
                w.object_with_template(&tpl, |fi, child| fields[fi].1.write(child, &mut values, i))
            })
        } else if pres.is_empty() {
            builder.data.extend_from_slice(&empty_object);
            Ok(())
        } else {
            write_jsonb_to(&mut builder.data, |w| {
                w.object_from_sorted_keys(
                    pres.iter().map(|&fi| fields[fi].0),
                    DuplicateKeyPolicy::Reject,
                    |j, child| fields[pres[j]].1.write(child, &mut values, i),
                )
            })
        };
        if written.is_err() {
            fallback_row(args, ctx, keep_null, scalar_output, i, &mut builder.data);
        }
        builder.commit_row();
    }
    Some(match len_opt {
        Some(_) => Value::Column(Column::Variant(builder.build())),
        None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
    })
}

/// Finishes a VARIANT output row after a lookup appended its value to the row data:
/// the value if found, else NULL. Returns the lookup error for the caller to report.
#[inline]
fn finish_lookup(
    found: Result<bool, jsonb::Error>,
    out: &mut NullableColumnBuilder<VariantType>,
) -> Result<(), jsonb::Error> {
    match found {
        Ok(true) => {
            out.builder.commit_row();
            out.validity.push(true);
            Ok(())
        }
        Ok(false) => {
            out.push_null();
            Ok(())
        }
        Err(err) => {
            out.push_null();
            Err(err)
        }
    }
}

/// Appends the text of a JSONB value: a JSON string without quotes, anything else as
/// JSON text. Returns false for JSON null, which the text functions return as SQL NULL.
#[inline]
fn put_text(value: &[u8], out: &mut StringColumnBuilder) -> bool {
    let value = RawJsonb::new(value);
    if value.is_null().unwrap_or_default() {
        return false;
    }
    match value.as_str() {
        Ok(Some(s)) => out.put_str(&s),
        _ => out.put_str(&value.to_string()),
    }
    true
}

/// `get_by_keypath` / `get_by_keypath_string`, which `v['a']['b']` and `v['a'][0]` bind
/// to, when the key path is a constant and the value a VARIANT, nullable or not. A lookup
/// error is NULL, as on the general path.
pub(super) fn try_get_by_keypath_fast(
    args: &[Value<AnyType>],
    _ctx: &mut EvalContext,
    str_res: bool,
) -> Option<Value<AnyType>> {
    let Value::Scalar(Scalar::String(ps)) = &args[1] else {
        return None;
    };
    let kps = parse_key_paths(ps.as_bytes()).ok()?;
    let (vcol, vval, len_opt) = match &args[0] {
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
    let scalar: &[u8] = match &args[0] {
        Value::Scalar(Scalar::Variant(v)) => v,
        _ => &[],
    };
    let lookup = |i: usize, out: &mut Vec<u8>| {
        if vval.is_some_and(|bm| !bm.get_bit(i)) {
            return false;
        }
        let raw = vcol.map_or(scalar, |c| unsafe { c.index_unchecked(i) });
        matches!(
            RawJsonb::new(raw).get_by_keypath_to(kps.paths.iter(), out),
            Ok(true)
        )
    };
    let len = len_opt.unwrap_or(1);
    let mut val = MutableBitmap::with_capacity(len);
    let out = if str_res {
        let (mut sb, mut tmp) = (StringColumnBuilder::with_capacity(len), Vec::new());
        for i in 0..len {
            tmp.clear();
            val.push(lookup(i, &mut tmp) && put_text(&tmp, &mut sb));
            sb.commit_row();
        }
        ColumnBuilder::String(sb)
    } else {
        let mut vb = BinaryColumnBuilder::with_capacity(len, len.saturating_mul(32));
        for i in 0..len {
            val.push(lookup(i, &mut vb.data));
            vb.commit_row();
        }
        ColumnBuilder::Variant(vb)
    };
    let b = ColumnBuilder::Nullable(Box::new(NullableColumnBuilder {
        builder: out,
        validity: val,
    }));
    Some(match len_opt {
        Some(_) => Value::Column(b.build()),
        None => Value::Scalar(b.build_scalar()),
    })
}

pub(super) fn get_by_name_fast(
    a1: Value<VariantType>,
    a2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NVar> {
    let f = try_vectorize_with_builder_2_arg_with_policy::<VariantType, StringType, NVar, _>(
        PartialEvalPolicy::SkipInactiveRows,
        |v, n, o, _| {
            let found = RawJsonb::new(v).get_by_name_to(n, false, &mut o.builder.data);
            finish_lookup(found, o).map_err(|e| e.to_string())
        },
    );
    f(a1, a2, ctx)
}

/// `get_path`, parsing a constant path once per block. `jsonb` looks up a path of
/// object fields only without the general selector.
pub(super) fn get_path_fast(
    a1: Value<VariantType>,
    a2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NVar> {
    fn parse_jp(p: &str) -> Result<JsonPath<'_>, String> {
        parse_json_path(p.as_bytes()).map_err(|_| format!("Invalid JSON Path '{}'", error_value(p)))
    }
    fn select(
        v: &[u8],
        jp: &JsonPath<'_>,
        o: &mut NullableColumnBuilder<VariantType>,
    ) -> Result<(), String> {
        let found = RawJsonb::new(v).select_value_by_path_to(jp, &mut o.builder.data);
        finish_lookup(found, o).map_err(|e| format!("Select json path failed err: {e}"))
    }
    let sp_str = a2.as_scalar().cloned();
    let sp = sp_str.as_deref().map(parse_jp);
    let f = try_vectorize_with_builder_2_arg_with_policy::<VariantType, StringType, NVar, _>(
        PartialEvalPolicy::SkipInactiveRows,
        |v, path, o, _| {
            let parsed;
            let jp = match &sp {
                Some(Ok(jp)) => jp,
                Some(Err(e)) => {
                    o.push_null();
                    return Err(e.clone());
                }
                None => {
                    parsed = parse_jp(path);
                    match &parsed {
                        Ok(jp) => jp,
                        Err(e) => {
                            o.push_null();
                            return Err(e.clone());
                        }
                    }
                }
            };
            select(v, jp, o)
        },
    );
    f(a1, a2, ctx)
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use jsonb::parse_owned_jsonb;

    use super::super::variant::get_by_keypath_legacy;
    use super::super::variant::object_construct_impl_legacy;
    use super::*;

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

    #[test]
    fn test_variant_jsonb() {
        let fctx = FunctionContext::default();
        let ss = |s: &str| Value::Scalar(Scalar::String(s.into()));
        let mut vb = BinaryColumnBuilder::with_capacity(3, 64);
        let js = [
            r#"{"a":{"b":"hi","arr":[10,20]},"0":"z","nil":null}"#,
            r#"{"a":{"b":null}}"#,
            "[1,2]",
        ];
        for j in js {
            vb.put_slice(parse_owned_jsonb(j.as_bytes()).unwrap().as_ref());
            vb.commit_row();
        }
        let docs = vb.build();
        let mk_null = |c, v: &[bool]| {
            Column::Nullable(Box::new(NullableColumn::new(
                c,
                Bitmap::from_iter(v.iter().copied()),
            )))
        };
        let i32c = Column::Number(NumberColumn::Int32(Buffer::from(vec![10, 20, 30])));
        let arr = ArrayColumn::new(i32c, Buffer::from(vec![0u64, 2, 2, 3]));
        let f64s = Buffer::from(vec![F64::from(1.5), F64::from(f64::NAN), F64::from(0.0)]);
        let dec = DecimalColumn::Decimal64(
            Buffer::from(vec![123, -456, 0]),
            DecimalSize::new(10, 2).unwrap(),
        );
        let cols: [(&str, Column); 6] = [
            ("z", Column::Variant(docs.clone())),
            (
                "a",
                mk_null(StringType::from_data(vec!["a", "b", "c"]), &[
                    true, false, true,
                ]),
            ),
            ("n", Column::Number(NumberColumn::Float64(f64s))),
            ("b", Column::Boolean(Bitmap::from([true, false, true]))),
            ("arr", Column::Array(Box::new(arr))),
            ("dec", Column::Decimal(dec)),
        ];
        let mut args: Vec<Value<AnyType>> = cols
            .into_iter()
            .flat_map(|(k, c)| [ss(k), Value::Column(c)])
            .collect();
        args.extend([ss("c"), ss("hi"), Value::Scalar(Scalar::Null), ss("x")]);
        let dts: Vec<_> = args
            .iter()
            .map(|a| match a {
                Value::Column(c) => c.data_type(),
                Value::Scalar(Scalar::Null) => DataType::Null,
                _ => DataType::String,
            })
            .collect();
        for kn in [false, true] {
            let (mut fc, mut lc) = (ctx(&dts, 3, None, &fctx), ctx(&dts, 3, None, &fctx));
            let fast = try_object_construct_fast(&args, &mut fc, kn).unwrap();
            assert_eq!(fast, object_construct_impl_legacy(&args, &mut lc, kn));
            assert!(fc.errors.is_none() && lc.errors.is_none());
        }
        let mut bad = BinaryColumnBuilder::with_capacity(2, 16);
        for r in [parse_owned_jsonb(b"1").unwrap().as_ref(), &[0xFF, 0xFF]] {
            bad.put_slice(r);
            bad.commit_row();
        }
        let bargs = vec![ss("v"), Value::Column(Column::Variant(bad.build()))];
        let bdts = [DataType::String, DataType::Variant];
        let (mut fc, mut lc) = (ctx(&bdts, 2, None, &fctx), ctx(&bdts, 2, None, &fctx));
        let fast = try_object_construct_fast(&bargs, &mut fc, true).unwrap();
        let leg = object_construct_impl_legacy(&bargs, &mut lc, true);
        let fv: Vec<_> = fast
            .as_column()
            .unwrap()
            .as_variant()
            .unwrap()
            .iter()
            .collect();
        let lv: Vec<_> = leg
            .as_column()
            .unwrap()
            .as_variant()
            .unwrap()
            .iter()
            .collect();
        assert_eq!((fv, fc.errors.is_some()), (lv, lc.errors.is_some()));

        let ndocs = mk_null(Column::Variant(docs.clone()), &[true, false, true]);
        for p in ["{a,b}", "{a,arr,-1}", "{0}", "{nil}", "{missing}", "{1}"] {
            for s in [false, true] {
                let ka = vec![Value::Column(ndocs.clone()), ss(p)];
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

        std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(|| {
                let fctx = FunctionContext::default();
                let leaf = Column::Number(NumberColumn::Int32(Buffer::from(vec![1])));
                for lv in [511usize, 512, 513] {
                    let mut c = leaf.clone();
                    for _ in 0..lv {
                        c = Column::Array(Box::new(ArrayColumn::new(
                            c,
                            Buffer::from(vec![0u64, 1]),
                        )));
                    }
                    let g = [DataType::String, c.data_type()];
                    let a = vec![Value::Scalar(Scalar::String("k".into())), Value::Column(c)];
                    let (mut fc, mut lc) = (ctx(&g, 1, None, &fctx), ctx(&g, 1, None, &fctx));
                    let f = try_object_construct_fast(&a, &mut fc, false).unwrap();
                    let l = object_construct_impl_legacy(&a, &mut lc, false);
                    if lv == 513 {
                        assert_eq!(
                            fc.errors.unwrap().into_message(),
                            lc.errors.unwrap().into_message()
                        );
                    } else {
                        assert!(fc.errors.is_none() && lc.errors.is_none());
                        let fb = f.as_column().unwrap().as_variant().unwrap().index(0);
                        let lb = l.as_column().unwrap().as_variant().unwrap().index(0);
                        assert_eq!(fb, lb);
                    }
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
