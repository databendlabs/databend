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

use databend_common_expression::display::error_value;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::jsonb_writer::*;
use databend_common_expression::types::nullable::NullableColumnBuilder;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_expression::types::variant::*;
use databend_common_expression::types::*;
use databend_common_expression::*;
use jsonb::RawJsonb;
use jsonb::jsonpath::*;
use jsonb::keypath::*;

type NVar = NullableType<VariantType>;

enum FieldVal<'a> {
    Null,
    Const(u32, Vec<u8>),
    Col(&'a Column, Option<&'a Bitmap>),
}

#[cold]
#[inline(never)]
fn fallback_row(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    kn: bool,
    sc: bool,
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
    let res = super::variant::object_construct_impl_legacy(&rargs, &mut rctx, kn);
    if let Some(err) = rctx.errors {
        ctx.set_output_error(sc, i, err.into_message());
    } else if let ScalarRef::Variant(b) = unsafe { res.index_unchecked(0) } {
        out.extend_from_slice(b);
    }
}

pub(super) fn try_object_construct_fast(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    kn: bool,
) -> Option<Value<AnyType>> {
    if !args.len().is_multiple_of(2) {
        return None;
    }
    let len_opt = args.iter().find_map(|a| a.as_column().map(Column::len));
    let cap = len_opt.unwrap_or(1);
    let mut pairs = Vec::with_capacity(args.len() / 2);
    for [k, v] in args.as_chunks::<2>().0 {
        match k {
            Value::Scalar(Scalar::String(k)) if k.len() <= JENTRY_LEN_MASK as usize => {
                pairs.push((k.as_str(), v))
            }
            Value::Scalar(Scalar::Null) => {}
            _ => return None,
        }
    }
    pairs.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    if pairs.len() > CONTAINER_HEADER_LEN_MASK as usize
        || pairs.windows(2).any(|w| w[0].0 == w[1].0)
    {
        return None;
    }

    let (mut tmp, mut fields) = (Vec::new(), Vec::with_capacity(pairs.len()));
    for (k, v) in pairs {
        let fv = match v {
            Value::Scalar(Scalar::Null) if !kn => continue,
            Value::Scalar(Scalar::Null) => FieldVal::Null,
            Value::Scalar(s) => {
                tmp.clear();
                try_cast_scalar_to_variant(s.as_ref(), &ctx.func_ctx.tz, &mut tmp, None).ok()?;
                let mut pw = JsonbBufWriter::with_capacity(tmp.len());
                FieldVal::Const(pw.append_raw_member(&tmp)?, pw.into_vec())
            }
            Value::Column(col) => {
                let (inner, bm) = match col {
                    Column::Nullable(nc) => (nc.column(), Some(nc.validity())),
                    c => (c, None),
                };
                let all_null = matches!(inner, Column::Null { .. })
                    || bm.is_some_and(|b| b.null_count() == col.len());
                if all_null {
                    if !kn {
                        continue;
                    }
                    FieldVal::Null
                } else {
                    FieldVal::Col(inner, bm.filter(|b| b.null_count() > 0))
                }
            }
        };
        fields.push((k.as_bytes(), fv));
    }
    let tpl = ObjectTemplate::try_new(fields.iter().map(|(k, _)| *k)).ok()?;
    let hdr = 4 + 8 * fields.len() + fields.iter().map(|(k, _)| k.len()).sum::<usize>();
    let est = cap.saturating_mul(hdr + 32).min(256 << 20);
    let mut nvw = NestedVariantWriter::with_capacity(&ctx.func_ctx.tz, est);
    let mut offs = Vec::with_capacity(cap + 1);
    offs.push(0u64);
    let sc = len_opt.is_none();
    let all_ok = kn
        || fields.iter().all(|(_, f)| match f {
            FieldVal::Const(..) => true,
            FieldVal::Col(c, None) => !matches!(c, Column::Encoded(_)),
            _ => false,
        });
    let mut pres = Vec::with_capacity(fields.len());
    macro_rules! put {
        ($f:expr, $chk:expr, $i:expr, $j:expr) => {{
            let ent = match $f {
                FieldVal::Null => Some(NULL_JENTRY),
                FieldVal::Const(je, p) => {
                    nvw.writer.extend_from_slice(p);
                    Some(*je)
                }
                FieldVal::Col(_, Some(bm)) if $chk && !bm.get_bit($i) => Some(NULL_JENTRY),
                FieldVal::Col(c, _) => nvw.write_dynamic_member(c, $i),
            };
            ent.map(|x| nvw.writer.set_jentry(&mut $j, x)).is_some()
        }};
    }
    for i in 0..cap {
        let start = nvw.writer.len();
        if !all_ok {
            pres.clear();
            for (fi, (_, f)) in fields.iter().enumerate() {
                let is_null = match f {
                    FieldVal::Null => true,
                    FieldVal::Const(..) => false,
                    FieldVal::Col(c, bm) => {
                        bm.is_some_and(|b| !b.get_bit(i))
                            || matches!(c, Column::Encoded(_) if matches!(c.index(i), Some(ScalarRef::Null)))
                    }
                };
                if !is_null {
                    pres.push(fi);
                }
            }
        }
        let ok = if all_ok || pres.len() == fields.len() {
            let mut j = nvw.writer.begin_templated_object(&tpl);
            fields.iter().all(|(_, f)| put!(f, kn, i, j))
        } else if pres.is_empty() {
            nvw.writer.write_empty_object_row();
            true
        } else {
            nvw.writer.begin_object(pres.len()).is_ok_and(|mut j| {
                pres.iter()
                    .all(|&fi| nvw.writer.write_object_key(&mut j, fields[fi].0).is_ok())
                    && pres.iter().all(|&fi| put!(&fields[fi].1, false, i, j))
            })
        };
        if !ok {
            nvw.writer.truncate(start);
            fallback_row(args, ctx, kn, sc, i, nvw.writer.buf_mut());
        }
        offs.push(nvw.writer.len() as u64);
    }
    let data = nvw.writer.into_vec();
    Some(match len_opt {
        Some(_) => Value::Column(Column::Variant(BinaryColumn::new(data.into(), offs.into()))),
        None => Value::Scalar(Scalar::Variant(data)),
    })
}

enum Step<'a> {
    Name(&'a [u8]),
    Index(i32, String),
}
enum Ext<'a> {
    Raw(&'a [u8]),
    Scalar(u32, &'a [u8]),
}

#[inline]
fn dec_mem(raw: &[u8], je: usize, off: usize) -> Option<(u32, &[u8])> {
    let (tc, len) = decode_jentry(read_be_u32(raw, je)?)?;
    let d = raw.get(off..off.checked_add(len)?)?;
    match tc {
        NULL_JENTRY | FALSE_JENTRY | TRUE_JENTRY => Some((tc, &[])),
        STRING_TAG if std::str::from_utf8(d).is_ok() => Some((tc | len as u32, d)),
        NUMBER_TAG | EXTENSION_TAG => Some((tc | len as u32, d)),
        CONTAINER_TAG => Some((CONTAINER_TAG, d)),
        _ => None,
    }
}

#[inline]
fn skip_je(raw: &[u8], mut je: usize, mut off: usize, n: usize) -> Result<(usize, usize), ()> {
    for _ in 0..n {
        let len = decode_jentry(read_be_u32(raw, je).ok_or(())?).ok_or(())?.1;
        (je, off) = (je + 4, off.checked_add(len).ok_or(())?);
    }
    Ok((je, off))
}

#[inline]
fn extract_kp<'a>(raw: &'a [u8], steps: &[Step<'_>]) -> Result<Option<Ext<'a>>, ()> {
    if steps.is_empty() {
        return Ok(Some(Ext::Raw(raw)));
    }
    let (mut cur, last) = (raw, steps.len() - 1);
    for (si, step) in steps.iter().enumerate() {
        let (hdr, len) = validate_header(cur).ok_or(())?;
        let found = match (hdr, step) {
            (OBJECT_CONTAINER_TAG, s) => {
                let k = match s {
                    Step::Name(k) => *k,
                    Step::Index(_, s) => s.as_bytes(),
                };
                let (mut je, mut off, mut hit) = (4, 4 + 8 * len, None);
                for _ in 0..len {
                    let (tc, kl) = decode_jentry(read_be_u32(cur, je).ok_or(())?).ok_or(())?;
                    if tc != STRING_TAG {
                        return Err(());
                    }
                    je += 4;
                    let end = off.checked_add(kl).ok_or(())?;
                    if kl == k.len() && cur.get(off..end).ok_or(())? == k {
                        let (je, off) = skip_je(cur, je, end, len - 1)?;
                        hit = Some(dec_mem(cur, je, off).ok_or(())?);
                        break;
                    }
                    off = end;
                }
                hit
            }
            (ARRAY_CONTAINER_TAG, Step::Index(idx, _)) => {
                let p = if *idx >= 0 {
                    *idx as i64
                } else {
                    len as i64 + *idx as i64
                };
                if p < 0 || p >= len as i64 {
                    None
                } else {
                    let (je, off) = skip_je(cur, 4, 4 + 4 * len, p as usize)?;
                    Some(dec_mem(cur, je, off).ok_or(())?)
                }
            }
            _ => return Ok(None),
        };
        let Some((tc, p)) = found else {
            return Ok(None);
        };
        if tc == CONTAINER_TAG {
            if si < last {
                cur = p;
                continue;
            }
            return Ok(Some(Ext::Raw(p)));
        }
        return Ok((si == last).then_some(Ext::Scalar(tc, p)));
    }
    Ok(None)
}

#[inline]
fn push_ext(ext: Ext<'_>, out: &mut ColumnBuilder, tmp: &mut Vec<u8>) -> bool {
    match (out, ext) {
        (ColumnBuilder::Variant(vb), Ext::Raw(p)) => vb.put_slice(p),
        (ColumnBuilder::Variant(vb), Ext::Scalar(je, p)) => write_scalar_bytes(&mut vb.data, je, p),
        (ColumnBuilder::String(_), Ext::Scalar(NULL_JENTRY, _)) => return false,
        (ColumnBuilder::String(sb), Ext::Scalar(je, p))
            if (je & JENTRY_TYPE_MASK) == STRING_TAG =>
        {
            sb.put_slice(p);
        }
        (ColumnBuilder::String(sb), Ext::Scalar(je, p)) => {
            tmp.clear();
            write_scalar_bytes(tmp, je, p);
            sb.put_str(&RawJsonb::new(tmp).to_string());
        }
        (ColumnBuilder::String(sb), Ext::Raw(p)) => {
            let r = RawJsonb::new(p);
            if r.is_null().unwrap_or_default() {
                return false;
            }
            match r.as_str() {
                Ok(Some(s)) => sb.put_str(&s),
                _ => sb.put_str(&r.to_string()),
            }
        }
        _ => unreachable!(),
    }
    true
}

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
    let steps: Vec<_> = kps
        .paths
        .iter()
        .map(|kp| match kp {
            KeyPath::Name(s) | KeyPath::QuotedName(s) => Step::Name(s.as_bytes()),
            KeyPath::Index(i) => Step::Index(*i, i.to_string()),
        })
        .collect();
    let len = len_opt.unwrap_or(1);
    let (mut val, mut tmp) = (MutableBitmap::with_capacity(len), Vec::new());
    let mut out = if str_res {
        ColumnBuilder::String(StringColumnBuilder::with_capacity(len))
    } else {
        ColumnBuilder::Variant(BinaryColumnBuilder::with_capacity(
            len,
            len.saturating_mul(32),
        ))
    };
    for i in 0..len {
        let ok = !vval.is_some_and(|bm| !bm.get_bit(i)) && {
            let raw = match vcol {
                Some(c) => unsafe { c.index_unchecked(i) },
                None => args[0]
                    .as_scalar()
                    .unwrap()
                    .as_variant()
                    .unwrap()
                    .as_slice(),
            };
            match extract_kp(raw, &steps) {
                Ok(Some(e)) => push_ext(e, &mut out, &mut tmp),
                Ok(None) => false,
                Err(()) => RawJsonb::new(raw)
                    .get_by_keypath(kps.paths.iter())
                    .ok()
                    .flatten()
                    .is_some_and(|r| push_ext(Ext::Raw(r.as_ref()), &mut out, &mut tmp)),
            }
        };
        val.push(ok);
        match &mut out {
            ColumnBuilder::String(sb) => sb.commit_row(),
            ColumnBuilder::Variant(vb) => vb.commit_row(),
            _ => unreachable!(),
        }
    }
    let b = ColumnBuilder::Nullable(Box::new(NullableColumnBuilder {
        builder: out,
        validity: val,
    }));
    Some(match len_opt {
        Some(_) => Value::Column(b.build()),
        None => Value::Scalar(b.build_scalar()),
    })
}

#[inline]
fn push_kp(raw: &[u8], steps: &[Step<'_>], out: &mut NullableColumnBuilder<VariantType>) -> bool {
    match extract_kp(raw, steps) {
        Ok(Some(Ext::Raw(p))) => out.push(p),
        Ok(Some(Ext::Scalar(je, p))) => {
            write_scalar_bytes(&mut out.builder.data, je, p);
            out.builder.commit_row();
            out.validity.push(true);
        }
        Ok(None) => out.push_null(),
        Err(()) => return false,
    }
    true
}

#[inline]
fn finish_opt(
    res: Result<Option<jsonb::OwnedJsonb>, String>,
    out: &mut NullableColumnBuilder<VariantType>,
) -> Result<(), String> {
    match res {
        Ok(Some(r)) => out.push(r.as_ref()),
        Ok(None) => out.push_null(),
        Err(e) => {
            out.push_null();
            return Err(e);
        }
    }
    Ok(())
}

pub(super) fn get_by_name_fast(
    a1: Value<VariantType>,
    a2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NVar> {
    let f = try_vectorize_with_builder_2_arg_with_policy::<VariantType, StringType, NVar, _>(
        PartialEvalPolicy::SkipInactiveRows,
        |v, n, o, _| {
            if push_kp(v, &[Step::Name(n.as_bytes())], o) {
                return Ok(());
            }
            finish_opt(
                RawJsonb::new(v)
                    .get_by_name(n, false)
                    .map_err(|e| e.to_string()),
                o,
            )
        },
    );
    f(a1, a2, ctx)
}

pub(super) fn get_path_fast(
    a1: Value<VariantType>,
    a2: Value<StringType>,
    ctx: &mut EvalContext,
) -> Value<NVar> {
    fn parse_jp(p: &str) -> Result<JsonPath<'_>, String> {
        parse_json_path(p.as_bytes()).map_err(|_| format!("Invalid JSON Path '{}'", error_value(p)))
    }
    let sp_str = a2.as_scalar().cloned();
    let sp = sp_str.as_deref().map(parse_jp);
    let ssteps: Option<Vec<_>> = sp.as_ref().and_then(|r| r.as_ref().ok()).and_then(|jp| {
        let s = match jp.paths.as_slice() {
            [Path::Root, r @ ..] => r,
            r => r,
        };
        (!s.is_empty()).then(|| {
            s.iter()
                .map(|p| match p {
                    Path::DotField(n) | Path::ColonField(n) | Path::ObjectField(n) => {
                        Some(Step::Name(n.as_bytes()))
                    }
                    _ => None,
                })
                .collect()
        })?
    });
    let f = try_vectorize_with_builder_2_arg_with_policy::<VariantType, StringType, NVar, _>(
        PartialEvalPolicy::SkipInactiveRows,
        |v, path, o, _| {
            if let Some(steps) = ssteps.as_deref()
                && push_kp(v, steps, o)
            {
                return Ok(());
            }
            let sel = |jp: &JsonPath<'_>| {
                RawJsonb::new(v)
                    .select_value_by_path(jp)
                    .map_err(|e| format!("Select json path failed err: {e}"))
            };
            let r = match &sp {
                Some(Ok(jp)) => sel(jp),
                Some(Err(e)) => Err(e.clone()),
                None => parse_jp(path).and_then(|jp| sel(&jp)),
            };
            finish_opt(r, o)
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
    fn test_variant_fast() {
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
