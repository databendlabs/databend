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

//! Fast paths require the indexed scalar type on both sides. Keep casts,
//! arbitrary functions and mixed disjunctions in the expression evaluator.

use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;

use super::codec::Key;
use super::codec::MAX_KEY;
use super::codec::decode;
use super::codec::encode;
use super::codec::widen;
use super::invalid;
use crate::secondary_index::predicate::bind_to_key;
use crate::secondary_index::predicate::covers;
use crate::secondary_index::predicate::index_predicate;

/// Runtime IN lists currently arrive as an OR of equalities. Use the compact constant-array
/// form for the index scan, so every run can use point lookups.
pub fn runtime_index_predicate(entry: &RuntimeFilterEntry, column: &str) -> Option<Expr<String>> {
    let filter = entry.inlist.as_ref()?;
    if !covers(filter, column) || index_predicate(filter, column).ok()??.column_refs().len() != 1 {
        return None;
    }
    let ty = entry.probe_expr.data_type().remove_nullable();
    let mut values = ColumnBuilder::with_capacity(&ty, entry.inlist_value_count);
    let mut pending = vec![filter];
    while let Some(expr) = pending.pop() {
        let Expr::FunctionCall(call) = expr else {
            return None;
        };
        match (call.function.signature.name.as_str(), call.args.as_slice()) {
            ("or_filters" | "or", args) => pending.extend(args.iter().rev()),
            ("eq", [probe, Expr::Constant(value)]) if probe == &entry.probe_expr => {
                if !value.scalar.is_null() {
                    values.push(value.scalar.as_ref());
                }
            }
            _ => return None,
        }
    }
    if values.len() == 0 {
        return Some(Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Boolean(false),
            data_type: DataType::Boolean,
        }));
    }
    let array = Expr::Constant(Constant {
        span: None,
        data_type: DataType::Array(Box::new(ty)),
        scalar: Scalar::Array(values.build()),
    });
    local_fn!("contains")
        .call(vec![array, entry.probe_expr.clone()])
        .ok()
}

#[derive(Debug, PartialEq)]
pub enum Plan {
    Points(Vec<Key>),
    /// Half-open, including all suffix hashes in a truncated boundary bucket.
    Range(Key, Key),
    Residual,
}

fn after(mut key: Key) -> Key {
    key.push(0);
    key
}

// The type checker wraps literal keys and IN arrays to match nullable
// probes. Strip only the nullability wrapper, never a value conversion.
fn strip_nullable(mut expr: &Expr<String>) -> &Expr<String> {
    while let Expr::Cast(c) = expr
        && c.dest_type.is_nullable()
        && c.dest_type.remove_nullable() == c.expr.data_type().remove_nullable()
    {
        expr = &c.expr;
    }
    expr
}

fn column(expr: &Expr<String>, ty: &DataType) -> bool {
    match expr {
        Expr::ColumnRef(c) => c.data_type.remove_nullable() == *ty,
        Expr::Cast(c) => c.dest_type.remove_nullable() == *ty && column(&c.expr, ty),
        _ => false,
    }
}

impl Plan {
    fn parse(expr: &Expr<String>, ty: &DataType) -> Option<Self> {
        let Expr::FunctionCall(call) = strip_nullable(expr) else {
            return None;
        };
        let name = call.function.signature.name.as_str();
        match (name, call.args.as_slice()) {
            ("is_true", [arg]) => Self::parse(arg, ty),
            ("is_null", [arg]) if column(arg, ty) => Some(Self::Points(vec![vec![0]])),
            ("not", [Expr::FunctionCall(inner)])
                if inner.function.signature.name == "is_not_null"
                    && matches!(inner.args.as_slice(), [arg] if column(arg, ty)) =>
            {
                Some(Self::Points(vec![vec![0]]))
            }
            ("or" | "or_filters", args) => {
                let mut keys = vec![];
                for arg in args {
                    let Self::Points(set) = Self::parse(arg, ty)? else {
                        return None;
                    };
                    keys.extend(set);
                }
                keys.sort_unstable();
                keys.dedup();
                Some(Self::Points(keys))
            }
            ("and" | "and_filters", args) => {
                let (mut lo, mut hi) = (vec![1], vec![2]);
                for arg in args {
                    let Self::Range(a, b) = Self::parse(arg, ty)? else {
                        return None;
                    };
                    lo = lo.max(a);
                    hi = hi.min(b);
                }
                Some(Self::Range(lo, hi))
            }
            ("contains", [array, arg]) if column(arg, ty) => {
                let Expr::Constant(array) = strip_nullable(array) else {
                    return None;
                };
                let Scalar::Array(values) = &array.scalar else {
                    return None;
                };
                if values.data_type().remove_nullable() != *ty {
                    return None;
                }
                let mut keys = values.iter().map(encode).collect::<Result<Vec<_>>>().ok()?;
                keys.sort_unstable();
                keys.dedup();
                Some(Self::Points(keys))
            }
            ("like" | "starts_with", [arg, pattern]) if column(arg, ty) => {
                let Expr::Constant(c) = strip_nullable(pattern) else {
                    return None;
                };
                let Scalar::String(pattern) = &c.scalar else {
                    return None;
                };
                let prefix = if name == "like" {
                    let s = pattern.strip_suffix('%')?;
                    if s.contains(['%', '_', '\\']) {
                        return None;
                    }
                    s
                } else {
                    pattern.as_str()
                };
                let key = encode(databend_common_expression::ScalarRef::String(prefix)).ok()?;
                if key.len() == MAX_KEY {
                    return Some(Self::Range(
                        widen(key.clone(), true),
                        after(widen(key, false)),
                    ));
                }
                let mut hi = key.clone();
                hi.pop();
                *hi.last_mut()? += 1; // UTF-8 never ends in 0xff
                hi.push(0);
                Some(Self::Range(key, hi))
            }
            (_, [a, b]) => {
                let (value, reverse) = match (strip_nullable(a), strip_nullable(b)) {
                    (arg, Expr::Constant(c)) if column(arg, ty) => (c, false),
                    (Expr::Constant(c), arg) if column(arg, ty) => (c, true),
                    _ => return None,
                };
                if value.data_type.remove_nullable() != *ty || value.scalar.is_null() {
                    return None;
                }
                let key = encode(value.scalar.as_ref()).ok()?;
                if name == "eq" {
                    return Some(Self::Points(vec![key]));
                }
                let lower = match name {
                    "gt" | "gte" => !reverse,
                    "lt" | "lte" => reverse,
                    _ => return None,
                };
                let inclusive = matches!(name, "gte" | "lte") || key.len() == MAX_KEY;
                let bound = widen(key, lower);
                Some(if lower {
                    Self::Range(if inclusive { bound } else { after(bound) }, vec![2])
                } else {
                    Self::Range(vec![1], if inclusive { after(bound) } else { bound })
                })
            }
            _ => None,
        }
    }

    pub fn overlaps(&self, min: &[u8], max: &[u8]) -> bool {
        match self {
            Self::Points(keys) => keys
                .get(keys.partition_point(|k| k.as_slice() < min))
                .is_some_and(|k| k.as_slice() <= max),
            Self::Range(lo, hi) => lo.as_slice() <= max && min < hi.as_slice() && lo < hi,
            Self::Residual => true,
        }
    }
}

pub struct Query {
    pub plan: Plan,
    residual: Option<(Expr, DataType, FunctionContext)>,
}

impl Query {
    pub fn new(predicate: &Expr<String>, key_type: DataType, ctx: FunctionContext) -> Result<Self> {
        let plan = Plan::parse(predicate, &key_type.remove_nullable()).unwrap_or(Plan::Residual);
        let residual = if plan == Plan::Residual {
            let expr =
                bind_to_key(predicate, "index_key", &key_type)?.project_column_ref(|_| Ok(0))?;
            Some((expr, key_type, ctx))
        } else {
            None
        };
        Ok(Self { plan, residual })
    }

    pub fn select<T>(&self, rows: Vec<(Key, T)>) -> Result<Vec<(Key, T)>> {
        let Some((expr, ty, ctx)) = &self.residual else {
            return Ok(rows
                .into_iter()
                .filter(|(k, _)| self.plan.overlaps(k, k))
                .collect());
        };
        let mut values = ColumnBuilder::with_capacity(ty, rows.len());
        for (key, _) in &rows {
            if key.len() != MAX_KEY {
                values.push(decode(key, ty)?.as_ref());
            }
        }
        let block = DataBlock::new_from_columns(vec![values.build()]);
        if block.num_rows() == 0 {
            return Ok(rows);
        }
        let value = Evaluator::new(&block, ctx, &BUILTIN_FUNCTIONS).run(expr)?;
        let Column::Boolean(mask) = value.into_full_column(expr.data_type(), block.num_rows())
        else {
            return Err(invalid("residual is not boolean"));
        };
        let mut mask = mask.iter();
        Ok(rows
            .into_iter()
            .filter(|(key, _)| key.len() == MAX_KEY || mask.next() == Some(true))
            .collect())
    }
}

/// A covered miss is the only case where a block may be eliminated.
/// The flag is the proof available to both Bloom and runtime IN pruning.
pub fn delta_candidate(
    hits: &std::collections::HashMap<u64, bool>,
    seq: Option<u64>,
) -> Option<bool> {
    match seq {
        Some(seq) => hits.get(&seq).copied(),
        None => Some(false),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;

    use super::*;
    use crate::secondary_index::lsm::sst::Hits;

    #[test]
    fn exact_approximate_and_uncovered() {
        let mut hits = Hits::default();
        hits.insert(1, true);
        hits.insert(2, false);
        hits.insert(2, true);
        assert_eq!(delta_candidate(&hits.blocks, Some(1)), Some(true));
        assert_eq!(delta_candidate(&hits.blocks, Some(2)), Some(false));
        assert_eq!(delta_candidate(&hits.blocks, Some(3)), None);
        assert_eq!(delta_candidate(&hits.blocks, None), Some(false));
    }

    #[test]
    fn strict_long_bounds_and_prefix_are_conservative() -> Result<()> {
        let col = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "k".to_string(),
            display_name: "k".to_string(),
            data_type: DataType::String,
        });
        let comparison = |op: &str, s: String| {
            let arg = Expr::Constant(Constant {
                span: None,
                scalar: Scalar::String(s),
                data_type: DataType::String,
            });
            let expr = databend_common_expression::type_check::check_function(
                None,
                op,
                &[],
                vec![col.clone(), arg],
                &BUILTIN_FUNCTIONS,
            )?;
            Ok::<_, databend_common_exception::ErrorCode>(
                Plan::parse(&expr, &DataType::String).unwrap(),
            )
        };
        let prefix = "a".repeat(32);
        let key = encode(Scalar::String(format!("{prefix}zz")).as_ref())?;
        for plan in [
            comparison("gt", format!("{prefix}a"))?,
            comparison("lt", format!("{prefix}zzz"))?,
            comparison("like", format!("{prefix}z%"))?,
        ] {
            assert!(plan.overlaps(&key, &key));
        }
        Ok(())
    }

    #[test]
    fn null_and_residual_keep_only_possible_matches() -> Result<()> {
        let ty = DataType::String.wrap_nullable();
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "k".into(),
            display_name: "k".into(),
            data_type: ty.clone(),
        });
        let present = local_fn!("is_not_null").call(vec![column.clone()])?;
        let null = local_fn!("not").call(vec![present])?;
        assert_eq!(
            Plan::parse(&null, &DataType::String),
            Some(Plan::Points(vec![vec![0]]))
        );
        let pattern = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::String("%z".into()),
            data_type: DataType::String,
        });
        let expr = local_fn!("like").call(vec![column, pattern])?;
        let query = Query::new(&expr, ty, FunctionContext::default())?;
        assert_eq!(query.plan, Plan::Residual);
        let mut rows = vec![(vec![0], 0)];
        for (i, s) in ["az", "ab", &"x".repeat(33)].into_iter().enumerate() {
            rows.push((encode(Scalar::String(s.into()).as_ref())?, i + 1));
        }
        let ids = query
            .select(rows)?
            .into_iter()
            .map(|(_, i)| i)
            .collect::<Vec<_>>();
        assert_eq!(ids, [1, 3]);
        Ok(())
    }

    #[test]
    fn runtime_inlist_uses_points() -> Result<()> {
        let probe = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "contract".to_string(),
            display_name: "contract".to_string(),
            data_type: DataType::String.wrap_nullable(),
        });
        let eq = |key: &str| {
            local_fn!("eq").call(vec![
                probe.clone(),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::String(key.to_string()),
                    data_type: probe.data_type().clone(),
                }),
            ])
        };
        let entry = RuntimeFilterEntry {
            id: 4,
            probe_expr: probe.clone(),
            bloom: None,
            exact: None,
            inlist: Some(local_fn!("or_filters").call(vec![eq("a")?, eq("z")?])?),
            inlist_value_count: 2,
            min_max: None,
            stats: Default::default(),
            build_rows: 2,
            build_table_rows: None,
            enabled: true,
        };
        let ty = probe.data_type();
        let predicate = runtime_index_predicate(&entry, "contract").unwrap();
        assert!(runtime_index_predicate(&entry, "other").is_none());
        let query = Query::new(&predicate, ty.clone(), FunctionContext::default())?;
        assert!(matches!(query.plan, Plan::Points(keys) if keys.len() == 2));
        Ok(())
    }
}
