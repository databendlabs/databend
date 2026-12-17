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
use databend_common_column::buffer::Buffer;
use databend_common_exception::Result;

use crate::expression::Expr;
use crate::kernels::RepeatIndex;
use crate::types::*;
use crate::*;

pub(super) type VectorizedLambda = (Column, Buffer<u64>, Option<Bitmap>, Vec<BlockEntry>);
const MAX_CAPTURE_BYTES: usize = 64 << 20;

pub(super) fn filter_bitmap(col: Column) -> Bitmap {
    match col {
        Column::Boolean(bm) => bm,
        Column::Nullable(n) => n.column().as_boolean().map_or_else(
            || Bitmap::new_constant(false, n.len()),
            |b| b & n.validity(),
        ),
        Column::Null { len } => Bitmap::new_constant(false, len),
        _ => unreachable!("filter predicate must be boolean"),
    }
}

#[recursive::recursive]
fn uses_captured_col(captured_cols: &[bool], expr: &Expr) -> bool {
    match expr {
        Expr::Constant(_) => false,
        Expr::ColumnRef(c) => captured_cols.get(c.id).copied().unwrap_or(false),
        Expr::Cast(c) => uses_captured_col(captured_cols, &c.expr),
        Expr::FunctionCall(c) => c.args.iter().any(|a| uses_captured_col(captured_cols, a)),
        Expr::LambdaFunctionCall(c) => c.args.iter().any(|a| uses_captured_col(captured_cols, a)),
    }
}

#[recursive::recursive]
fn needs_per_array_eval(
    reg: &FunctionRegistry,
    seeded_rand: bool,
    captured_cols: &[bool],
    expr: &Expr,
) -> bool {
    match expr {
        Expr::Constant(_) | Expr::ColumnRef(_) => false,
        Expr::Cast(c) => needs_per_array_eval(reg, seeded_rand, captured_cols, &c.expr),
        Expr::FunctionCall(c) => {
            (seeded_rand && c.args.is_empty() && c.function.signature.name == "rand")
                || reg
                    .get_property(&c.function.signature.name)
                    .is_some_and(|p| {
                        p.depends_on_other_rows
                            || p.scalar_args_from.is_some_and(|start| {
                                c.args.get(start..).is_some_and(|tail| {
                                    tail.iter().any(|a| uses_captured_col(captured_cols, a))
                                })
                            })
                    })
                || c.args
                    .iter()
                    .any(|a| needs_per_array_eval(reg, seeded_rand, captured_cols, a))
        }
        Expr::LambdaFunctionCall(c) => {
            if c.args
                .iter()
                .any(|a| needs_per_array_eval(reg, seeded_rand, captured_cols, a))
            {
                return true;
            }
            let inner_captured: Vec<bool> = if c.name == "json_path_transform" {
                c.args
                    .get(2..)
                    .unwrap_or_default()
                    .iter()
                    .map(|a| uses_captured_col(captured_cols, a))
                    .collect()
            } else {
                Vec::new()
            };
            needs_per_array_eval(reg, seeded_rand, &inner_captured, &c.lambda_expr)
        }
    }
}

fn est_bytes(col: &Column, rep: &[RepeatIndex], n: usize, olen: usize, max_c: usize) -> usize {
    use Column::*;
    let bin = |o: &Buffer<u64>| {
        rep.iter().fold(n.saturating_mul(8), |a, r| {
            let i = r.row as usize;
            a.saturating_add(((o[i + 1] - o[i]) as usize).saturating_mul(r.count as usize))
        })
    };
    match col {
        Nullable(c) => n
            .div_ceil(8)
            .saturating_add(est_bytes(c.column(), rep, n, olen, max_c)),
        String(_) => n.saturating_mul(16),
        Variant(c) | Binary(c) | Bitmap(c) | Geometry(c) => bin(c.offsets()),
        Geography(c) => bin(c.0.offsets()),
        Tuple(fs) => fs.iter().fold(0, |a, f| {
            a.saturating_add(est_bytes(f, rep, n, olen, max_c))
        }),
        Array(_) | Map(_) | Vector(_) | Encoded(_) => col.memory_size(false).saturating_mul(max_c),
        Null { .. } | EmptyArray { .. } | EmptyMap { .. } => 0,
        _ => col
            .memory_size(false)
            .div_ceil(olen.max(1))
            .saturating_mul(n),
    }
}

pub(super) fn prepare(
    reg: &FunctionRegistry,
    seeded_rand: bool,
    args: &[Value<AnyType>],
    types: &[DataType],
    li: usize,
    expr: &Expr,
) -> Result<Option<VectorizedLambda>> {
    let captured_cols: Vec<bool> = args[..li].iter().map(|a| a.as_column().is_some()).collect();
    if needs_per_array_eval(reg, seeded_rand, &captured_cols, expr) {
        return Ok(None);
    }
    let (col, raw_val) = match &args[li] {
        Value::Column(Column::Nullable(nc)) => (nc.column(), Some(nc.validity())),
        Value::Column(c) => (c, None),
        _ => return Ok(None),
    };
    let (inner, offs) = match col {
        Column::Array(deref!(a)) => (a.underlying_column(), a.underlying_offsets()),
        Column::Map(deref!(m)) => (m.underlying_column(), m.underlying_offsets()),
        _ => return Ok(None),
    };
    let out_val = raw_val.filter(|_| types[li].is_nullable_or_null()).cloned();
    if li == 0 {
        return Ok(Some((inner, offs, out_val, Vec::new())));
    }
    let olen = offs.len() - 1;
    if let Some(bm) = raw_val
        && bm.null_count() > 0
        && ((bm.null_count() == olen && inner.len() == 0)
            || offs
                .as_slice()
                .windows(2)
                .enumerate()
                .any(|(r, w)| !bm.get_bit(r) && w[1] != w[0]))
    {
        return Ok(None);
    }
    let entries = if args[..li].iter().all(|a| a.as_scalar().is_some()) {
        (0..li)
            .map(|i| {
                let s = args[i].as_scalar().unwrap().clone();
                BlockEntry::new_const_column(types[i].clone(), s, inner.len())
            })
            .collect()
    } else if u32::try_from(olen).is_ok() {
        let (mut rep, mut max_c) = (Vec::with_capacity(olen), 0usize);
        for (r, w) in offs.as_slice().windows(2).enumerate() {
            if w[1] > w[0] {
                let Ok(count) = u32::try_from(w[1] - w[0]) else {
                    return Ok(None);
                };
                max_c = max_c.max(count as usize);
                rep.push(RepeatIndex {
                    row: r as u32,
                    count,
                });
            }
        }
        let mut total = 0usize;
        for c in args[..li].iter().filter_map(Value::as_column) {
            total = total.saturating_add(est_bytes(c, &rep, inner.len(), olen, max_c));
            if total > MAX_CAPTURE_BYTES {
                return Ok(None);
            }
        }
        let raw = (0..li)
            .map(|i| BlockEntry::new(args[i].clone(), || (types[i].clone(), olen)))
            .collect();
        DataBlock::new(raw, olen)
            .take_compacted_indices(&rep, inner.len())?
            .take_columns()
    } else {
        return Ok(None);
    };
    Ok(Some((inner, offs, out_val, entries)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::property::FunctionDomain;
    use crate::type_check::check;
    use crate::types::array::ArrayColumn;
    use crate::types::binary::BinaryColumnBuilder;
    use crate::types::nullable::NullableColumn;

    #[test]
    fn test_vectorized_lambda() {
        let mut r = FunctionRegistry::empty();
        r.register_2_arg::<Int64Type, Int64Type, BooleanType, _>(
            "gt",
            |_, _, _| FunctionDomain::Full,
            |a, b, _| a > b,
        );
        let prop = FunctionProperty::default()
            .non_deterministic()
            .depends_on_other_rows();
        r.properties.insert("rd".into(), prop);
        r.register_1_arg_core::<Int64Type, Int64Type, _, _>(
            "rd",
            |_, _| FunctionDomain::Full,
            |v, _| match v {
                Value::Scalar(_) => Value::Scalar(0i64),
                Value::Column(c) => {
                    assert!(!c.is_empty(), "rd kernel must not be invoked on 0 rows");
                    let (mut p, mut out) = (0, Vec::with_capacity(c.len()));
                    for (i, &x) in c.iter().enumerate() {
                        out.push(if i == 0 { 0 } else { x - p });
                        p = x;
                    }
                    Value::Column(out.into())
                }
            },
        );
        r.register_0_arg_core::<Int64Type, _>(
            "rand",
            |_| FunctionDomain::Full,
            |ctx| Value::Column((0..ctx.num_rows as i64).collect::<Vec<_>>().into()),
        );
        r.properties.insert(
            "fmt_fn".into(),
            FunctionProperty::default().scalar_args_from(1),
        );
        r.register_2_arg_core::<Int64Type, Int64Type, Int64Type, _, _>(
            "fmt_fn",
            |_, _, _| FunctionDomain::MayThrow,
            |v, fmt, ctx| {
                let Some(f) = fmt.as_scalar().copied() else {
                    ctx.set_all_error("format must be scalar");
                    return Value::Scalar(0);
                };
                match v {
                    Value::Scalar(x) => Value::Scalar(x + f),
                    Value::Column(c) => {
                        Value::Column(c.iter().map(|&x| x + f).collect::<Vec<_>>().into())
                    }
                }
            },
        );
        r.register_1_arg::<Int64Type, Int64Type, _>(
            "inc",
            |_, _| FunctionDomain::Full,
            |x, _| x + 1,
        );
        let it = DataType::Number(NumberDataType::Int64);
        let at = DataType::Array(Box::new(it.clone()));
        let nit = DataType::Nullable(Box::new(it.clone()));
        let nat = DataType::Nullable(Box::new(at.clone()));
        let mt = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::String,
            it.clone(),
        ])));
        let cr = |id, dt| RawExpr::ColumnRef {
            span: None,
            id,
            data_type: dt,
            display_name: String::new(),
        };
        let fc = |n: &str, args| RawExpr::FunctionCall {
            span: None,
            name: n.into(),
            params: vec![],
            args,
        };
        let bm = |v: &[bool]| Bitmap::from_iter(v.iter().copied());
        let arr = |rows: &[&[i64]]| {
            let (mut f, mut o) = (Vec::new(), vec![0u64]);
            for row in rows {
                f.extend_from_slice(row);
                o.push(f.len() as u64);
            }
            Column::Array(Box::new(ArrayColumn::new(
                Int64Type::from_data(f),
                o.into(),
            )))
        };
        let map = |rows: &[&[(&str, i64)]]| {
            let (mut ks, mut vs, mut o) = (Vec::new(), Vec::new(), vec![0u64]);
            for row in rows {
                for &(k, v) in *row {
                    ks.push(k);
                    vs.push(v);
                }
                o.push(ks.len() as u64);
            }
            let t = Column::Tuple(vec![StringType::from_data(ks), Int64Type::from_data(vs)]);
            Column::Map(Box::new(ArrayColumn::new(t, o.into())))
        };

        let db = NullableColumn::new(Column::Boolean(bm(&[true, true])), bm(&[true, false]));
        assert_eq!(
            filter_bitmap(Column::Boolean(bm(&[true, false]))),
            bm(&[true, false])
        );
        assert_eq!(
            filter_bitmap(Column::Nullable(Box::new(db))),
            bm(&[true, false])
        );
        assert_eq!(filter_bitmap(Column::Null { len: 2 }), bm(&[false, false]));

        let agt = check(fc("gt", vec![cr(1, it.clone()), cr(0, nit.clone())]), &r).unwrap();
        let mgt = check(fc("gt", vec![cr(2, it.clone()), cr(0, nit.clone())]), &r).unwrap();
        let rd = check(fc("rd", vec![cr(0, it.clone())]), &r).unwrap();
        let crd_e = RawExpr::Cast {
            span: None,
            is_try: false,
            expr: Box::new(fc("rd", vec![cr(0, it.clone())])),
            dest_type: nit.clone(),
        };
        let crd = check(crd_e, &r).unwrap();
        let rand0 = check(fc("rand", vec![]), &r).unwrap();
        let fmt_cap = check(fc("fmt_fn", vec![cr(1, it.clone()), cr(0, it.clone())]), &r).unwrap();
        let fmt_wrap = check(
            fc("fmt_fn", vec![
                cr(1, it.clone()),
                fc("inc", vec![cr(0, it.clone())]),
            ]),
            &r,
        )
        .unwrap();
        let fmt_const = check(
            fc("fmt_fn", vec![cr(1, it.clone()), RawExpr::Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::Int64(7)),
                data_type: None,
            }]),
            &r,
        )
        .unwrap();
        assert!(!needs_per_array_eval(&r, false, &[], &agt));
        assert!(
            needs_per_array_eval(&r, false, &[], &rd) && needs_per_array_eval(&r, false, &[], &crd)
        );
        assert!(
            !needs_per_array_eval(&r, false, &[], &rand0)
                && needs_per_array_eval(&r, true, &[], &rand0)
        );
        assert!(needs_per_array_eval(&r, false, &[true], &fmt_cap));
        assert!(needs_per_array_eval(&r, false, &[true], &fmt_wrap));
        assert!(!needs_per_array_eval(&r, false, &[false], &fmt_cap));
        assert!(!needs_per_array_eval(&r, false, &[true], &fmt_const));

        let id1 = check(cr(1, it.clone()), &r).unwrap();
        let prep =
            |a: &[Value<AnyType>], t: &[DataType], i, e| prepare(&r, false, a, t, i, e).unwrap();
        let sc5 = Value::Scalar(Scalar::Number(NumberScalar::Int64(5)));
        let a3 = Value::Column(arr(&[&[10, 20], &[], &[30]]));
        let t_ia = [it.clone(), at.clone()];
        let (_, o, _, e) = prep(&[sc5, a3], &t_ia, 1, &id1).unwrap();
        assert!(o.as_slice() == [0, 2, 2, 3] && e[0].is_const());

        let o2 = Value::Column(Int64Type::from_data(vec![10, 20]));
        let sl_a = arr(&[&[1, 2], &[3], &[4, 5]]).slice(1..3);
        let sl_m = map(&[&[("a", 1), ("b", 2)], &[("c", 3)], &[("d", 4), ("e", 5)]]).slice(1..3);
        let exp2 = Int64Type::from_data(vec![10, 20, 20]);
        for (c, ty) in [(sl_a, at.clone()), (sl_m, mt.clone())] {
            let a = [o2.clone(), Value::Column(c)];
            let (ic, o, _, e) = prep(&a, &[it.clone(), ty], 1, &id1).unwrap();
            assert_eq!((ic.len(), o.as_slice()), (3, &[0, 1, 3][..]));
            assert_eq!(e[0].as_column().unwrap(), &exp2);
        }
        let nts = [it.clone(), nat];
        let ncases: [(&[&[i64]], [bool; 2], bool); 3] = [
            (&[&[1, 2], &[]], [true, false], true),
            (&[&[1, 2], &[9]], [true, false], false),
            (&[&[], &[]], [false, false], false),
        ];
        for (rows, v, ok) in ncases {
            let nc = Column::Nullable(Box::new(NullableColumn::new(arr(rows), bm(&v))));
            assert_eq!(
                prep(&[o2.clone(), Value::Column(nc)], &nts, 1, &id1).is_some(),
                ok
            );
        }
        let mut bb = BinaryColumnBuilder::with_capacity(1, 200 << 10);
        bb.put_slice(&vec![0x78u8; 200 << 10]);
        bb.commit_row();
        let big: Vec<i64> = (0..400).collect();
        let wa = [
            Value::Column(Column::Binary(bb.build())),
            Value::Column(arr(&[&big])),
        ];
        assert!(prep(&wa, &[DataType::Binary, at.clone()], 1, &id1).is_none());
        let ra = arr(&[&[10, 15], &[], &[100, 102]]);
        assert!(prep(&[Value::Column(ra.clone())], &[at.clone()], 0, &rd).is_none());
        let cap_rand_args = [o2.clone(), Value::Column(arr(&[&[1], &[2]]))];
        assert!(
            prepare(
                &r,
                true,
                &cap_rand_args,
                &[it.clone(), at.clone()],
                1,
                &rand0
            )
            .unwrap()
            .is_none()
        );
        assert!(
            prepare(
                &r,
                false,
                &cap_rand_args,
                &[it.clone(), at.clone()],
                1,
                &rand0
            )
            .unwrap()
            .is_some()
        );

        let (fctx, blk) = (FunctionContext::default(), DataBlock::empty());
        let ev = Evaluator::new(&blk, &fctx, &r);
        let run = |f, a, t, e, rt| ev.run_lambda(f, a, t, e, rt, None).unwrap();
        let lim = Value::Column(Int64Type::from_opt_data(vec![Some(2), None, Some(10)]));
        let fa = Value::Column(arr(&[&[1, 3, 5], &[1, 2], &[5, 15]]));
        let fm = Value::Column(map(&[&[("a", 1), ("b", 4)], &[("c", 9)], &[
            ("d", 5),
            ("e", 20),
        ]]));
        let r1 = run(
            "array_filter",
            vec![lim.clone(), fa],
            vec![nit.clone(), at.clone()],
            &agt,
            &at,
        );
        assert_eq!(r1, Value::Column(arr(&[&[3, 5], &[], &[15]])));
        let r2 = run(
            "map_filter",
            vec![lim, fm],
            vec![nit, mt.clone()],
            &mgt,
            &mt,
        );
        assert_eq!(r2, Value::Column(map(&[&[("b", 4)], &[], &[("e", 20)]])));
        let r3 = run(
            "array_transform",
            vec![Value::Column(ra)],
            vec![at.clone()],
            &rd,
            &at,
        );
        assert_eq!(r3, Value::Column(arr(&[&[0, 5], &[], &[0, 2]])));
        let seeded_fctx = FunctionContext {
            random_function_seed: true,
            ..FunctionContext::default()
        };
        let seeded_ev = Evaluator::new(&blk, &seeded_fctx, &r);
        let r_rand = seeded_ev
            .run_lambda(
                "array_transform",
                cap_rand_args.to_vec(),
                vec![it.clone(), at.clone()],
                &rand0,
                &at,
                None,
            )
            .unwrap();
        assert_eq!(r_rand, Value::Column(arr(&[&[0], &[0]])));
        let r_fmt = run(
            "array_transform",
            cap_rand_args.to_vec(),
            vec![it.clone(), at.clone()],
            &fmt_cap,
            &at,
        );
        assert_eq!(r_fmt, Value::Column(arr(&[&[11], &[22]])));
        let r_fmt_wrap = run(
            "array_transform",
            cap_rand_args.to_vec(),
            vec![it, at.clone()],
            &fmt_wrap,
            &at,
        );
        assert_eq!(r_fmt_wrap, Value::Column(arr(&[&[12], &[23]])));
    }
}
