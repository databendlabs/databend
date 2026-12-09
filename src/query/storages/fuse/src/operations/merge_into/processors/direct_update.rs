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

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::*;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::physical_plans::MatchExpr;

#[derive(Clone, Copy)]
enum DirectUpdateSource {
    Direct(usize),
    Eval(usize),
}

pub(super) struct DirectUpdatePlan {
    exprs: Vec<Expr>,
    sources: Vec<DirectUpdateSource>,
}

impl DirectUpdatePlan {
    pub(super) fn build(
        m: &MatchExpr,
        im: &HashMap<usize, usize>,
        out: &[usize],
        target_schema: &DataSchema,
    ) -> Result<Self> {
        let [(None, Some(us))] = m.as_slice() else {
            return Err(ErrorCode::Internal("direct_update requires single update"));
        };
        assert_eq!(out.len(), target_schema.num_fields());
        let upds: HashMap<_, _> = us.iter().map(|(k, v)| (*k, v)).collect();
        let (mut exprs, mut sources) = (Vec::new(), Vec::with_capacity(out.len()));
        for (pos, &idx) in out.iter().enumerate() {
            let target_dt = target_schema.field(pos).data_type();
            let source = match upds.get(&idx).copied() {
                Some(rem) => {
                    // Strip non-TRY Cast directly to the target column's exact type when
                    // wrapping a plain ColumnRef: `cast_blk` performs the identical cast after
                    // projection, so pure column updates stay on the zero-eval projection path.
                    let stripped = match rem {
                        RemoteExpr::Cast {
                            is_try: false,
                            expr,
                            dest_type,
                            ..
                        } if dest_type == target_dt => expr.as_ref(),
                        other => other,
                    };
                    if let RemoteExpr::ColumnRef { id, .. } = stripped {
                        DirectUpdateSource::Direct(*id)
                    } else {
                        let expr_idx = exprs.len();
                        exprs.push(rem.as_expr(&BUILTIN_FUNCTIONS));
                        DirectUpdateSource::Eval(expr_idx)
                    }
                }
                None => DirectUpdateSource::Direct(
                    *im.get(&idx).ok_or_else(|| ErrorCode::Internal("missing"))?,
                ),
            };
            sources.push(source);
        }
        Ok(Self { exprs, sources })
    }
    pub(super) fn try_into_input_projections(&self) -> Option<Vec<usize>> {
        self.exprs.is_empty().then(|| {
            self.sources
                .iter()
                .map(|s| match *s {
                    DirectUpdateSource::Direct(col_idx) => col_idx,
                    DirectUpdateSource::Eval(_) => unreachable!("exprs is empty"),
                })
                .collect()
        })
    }
    pub(super) fn execute(&self, f: &FunctionContext, b: &DataBlock) -> Result<DataBlock> {
        let ev = Evaluator::new(b, f, &BUILTIN_FUNCTIONS);
        let mut out = DataBlock::new(Vec::with_capacity(self.sources.len()), b.num_rows());
        for &source in &self.sources {
            match source {
                DirectUpdateSource::Direct(col_idx) => {
                    out.add_entry(b.get_by_offset(col_idx).clone());
                }
                DirectUpdateSource::Eval(expr_idx) => {
                    let e = &self.exprs[expr_idx];
                    out.add_value(ev.run(e)?, e.data_type().clone());
                }
            }
        }
        Ok(out)
    }
}
pub(super) fn cast_blk(f: &FunctionContext, t: &DataSchemaRef, b: DataBlock) -> Result<DataBlock> {
    let cs = b.columns();
    assert_eq!(t.fields.len(), cs.len());
    let ok = cs
        .iter()
        .zip(&t.fields)
        .all(|(c, f)| &c.data_type() == f.data_type());
    if b.is_empty() || ok {
        return Ok(b);
    }
    let ev = Evaluator::new(&b, f, &BUILTIN_FUNCTIONS);
    let (mut o, n) = (Default::default(), &String::new);
    let mut out = DataBlock::new(Vec::with_capacity(t.fields.len()), b.num_rows());
    for (c, tf) in cs.iter().zip(&t.fields) {
        let (dt, src) = (tf.data_type(), c.data_type());
        if &src == dt {
            out.add_entry(c.clone());
        } else {
            let v = ev.run_cast(None, false, &src, dt, c.value(), None, n, &mut o)?;
            out.add_value(v, dt.clone());
        }
    }
    Ok(out)
}
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::types::*;

    use super::*;
    #[test]
    fn test_direct_update_and_target_schema_cast() -> Result<()> {
        use DataType::*;
        use NumberDataType::*;
        let (i64t, ctx) = (Number(Int64), FunctionContext::default());
        let (emp, m0) = (HashMap::new(), HashMap::from([(0, 0)]));
        let ce = |id, data_type| {
            let display_name = "".into();
            Expr::ColumnRef(ColumnRef {
                span: None,
                id,
                data_type,
                display_name,
            })
        };
        let c = |id, dt| ce(id, dt).as_remote_expr();
        let u = |k, e| vec![(None, Some(vec![(k, e)]))];
        let mk = DirectUpdatePlan::build;
        let sc = Arc::new(DataSchema::new(vec![
            DataField::new("n", String),
            DataField::new("c", i64t.clone()),
        ]));
        let sc_str = DataSchema::new(vec![
            DataField::new("n", String),
            DataField::new("s", String),
        ]);
        let sc1 = DataSchema::new(vec![DataField::new("c", i64t.clone())]);
        let p = mk(&u(2, c(1, String)), &m0, &[0, 2], &sc_str)?;
        assert_eq!(p.try_into_input_projections(), Some(vec![0, 1]));
        let g = vec![(Some(c(0, Boolean)), Some(vec![(0, c(1, i64t.clone()))]))];
        assert!(mk(&vec![(None, None)], &emp, &[0], &sc1).is_err());
        assert!(mk(&g, &emp, &[0], &sc1).is_err());
        assert!(mk(&u(1, c(1, i64t.clone())), &emp, &[0, 1], &sc).is_err());

        // Non-TRY Cast of a ColumnRef to the exact target column type is stripped to Direct.
        let (e, bf) = (ce(1, Number(Int32)), &BUILTIN_FUNCTIONS);
        let cast_to_target = type_check::check_cast(None, false, e.clone(), &i64t, bf)?;
        let stripped_plan = mk(&u(1, cast_to_target.as_remote_expr()), &m0, &[0, 1], &sc)?;
        assert_eq!(stripped_plan.try_into_input_projections(), Some(vec![0, 1]));

        // TRY_CAST must NOT be stripped (keeps null-on-error semantics).
        let try_cast = type_check::check_cast(
            None,
            true,
            ce(1, String),
            &Nullable(Box::new(i64t.clone())),
            bf,
        )?;
        let sc_nullable = DataSchema::new(vec![
            DataField::new("n", String),
            DataField::new("c", Nullable(Box::new(i64t.clone()))),
        ]);
        let try_plan = mk(&u(1, try_cast.as_remote_expr()), &m0, &[0, 1], &sc_nullable)?;
        assert!(try_plan.try_into_input_projections().is_none());

        // Non-TRY Cast to a different type than the target column must NOT be stripped.
        let cast_to_i16 = type_check::check_cast(None, false, e, &Number(Int16), bf)?;
        let eval_plan = mk(&u(1, cast_to_i16.as_remote_expr()), &m0, &[0, 1], &sc)?;
        let (b, sa) = (
            DataBlock::new_from_columns,
            StringType::from_data(vec!["a"]),
        );
        let i3 = Int32Type::from_data(vec![7]);
        let o = eval_plan.execute(&ctx, &b(vec![sa.clone(), i3.clone()]))?;
        let i16c = Int16Type::from_data(vec![7]);
        let oc = |i| o.get_by_offset(i).as_column();
        assert!(eval_plan.try_into_input_projections().is_none());
        assert!(oc(0) == Some(&sa) && oc(1) == Some(&i16c));
        let i6 = Int64Type::from_data(vec![7]);
        let ns = StringType::from_data_with_validity(vec!["x"], vec![true]);
        for blk in [b(vec![sa, i6]), b(vec![ns, i3])] {
            let r = cast_blk(&ctx, &sc, blk)?;
            let dt = |i| r.get_by_offset(i).data_type();
            assert!(dt(0) == String && dt(1) == i64t);
        }
        Ok(())
    }
}
