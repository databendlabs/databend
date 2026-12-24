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

//! The condition on index keys that a filter on the base table implies.

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnRef;
use databend_common_expression::Expr;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;

use crate::pruning::conjunction;
use crate::pruning::conjuncts;

/// The conjuncts of `filter` that read `column` and nothing else: true for a value of the
/// column whenever `filter` is true for a row that holds it. `None` if no conjunct qualifies.
///
/// A conjunct must also give the same result for values that a refresh keeps once per block,
/// that is equal under sorting. These are the same value except for floating point numbers,
/// where `0.0 = -0.0` and NaNs are equal: on those only comparisons qualify.
pub fn index_predicate(filter: &Expr<String>, column: &str) -> Result<Option<Expr<String>>> {
    let parts = conjuncts(filter.clone())
        .into_iter()
        .filter(|part| qualifies(part, column))
        .collect();
    conjunction(parts)
}

/// Whether [`index_predicate`] keeps every conjunct of `filter` that reads `column`: then a
/// block holding a key that matches it holds a value of the column for which each of them
/// is true, and no other conjunct reads the column.
pub fn covers(filter: &Expr<String>, column: &str) -> bool {
    conjuncts(filter.clone())
        .iter()
        .all(|part| !part.column_refs().contains_key(column) || qualifies(part, column))
}

fn qualifies(part: &Expr<String>, column: &str) -> bool {
    let refs = part.column_refs();
    refs.len() == 1
        && refs
            .get(column)
            .is_some_and(|data_type| !is_float(data_type) || compares_only(part))
        && part.is_deterministic(&BUILTIN_FUNCTIONS)
        && !has_disallowed_call(part)
}

/// `predicate`, of [`index_predicate`], over the column `key` of type `key_type` instead: the
/// index keys of a column may differ from it in nullability. Every call is type-checked again,
/// and NULL fails the result.
pub fn bind_to_key(
    predicate: &Expr<String>,
    key: &str,
    key_type: &DataType,
) -> Result<Expr<String>> {
    cast_expr_to_non_null_boolean(rebind(predicate, key, key_type)?)
}

fn rebind(predicate: &Expr<String>, key: &str, key_type: &DataType) -> Result<Expr<String>> {
    match predicate {
        Expr::Constant(_) => Ok(predicate.clone()),
        Expr::ColumnRef(column) => Ok(Expr::ColumnRef(ColumnRef {
            id: key.to_string(),
            data_type: key_type.clone(),
            ..column.clone()
        })),
        Expr::Cast(cast) => {
            let expr = rebind(&cast.expr, key, key_type)?;
            // A NULL key is cast to NULL, not to an error.
            let dest_type = match expr.data_type().is_nullable_or_null() {
                true => cast.dest_type.wrap_nullable(),
                false => cast.dest_type.clone(),
            };
            check_cast(cast.span, cast.is_try, expr, &dest_type, &BUILTIN_FUNCTIONS)
        }
        Expr::FunctionCall(call) => {
            let args = call
                .args
                .iter()
                .map(|arg| rebind(arg, key, key_type))
                .collect::<Result<Vec<_>>>()?;
            let name = call.id.name();
            check_function(call.span, &name, call.id.params(), args, &BUILTIN_FUNCTIONS)
        }
        Expr::LambdaFunctionCall(_) => Err(ErrorCode::Internal(
            "index predicates have no lambda functions",
        )),
    }
}

fn is_float(data_type: &DataType) -> bool {
    matches!(data_type.remove_nullable(), DataType::Number(n) if n.is_float())
}

/// Rejects lambdas and functions whose output depends on static column nullability (e.g.
/// `typeof(x)` returns `"INT"` on `INT NOT NULL` but `"INT NULL"` on the nullable index key).
fn has_disallowed_call(expr: &Expr<String>) -> bool {
    match expr {
        Expr::ColumnRef(_) | Expr::Constant(_) => false,
        Expr::Cast(cast) => has_disallowed_call(&cast.expr),
        Expr::FunctionCall(call) => {
            call.function.signature.name == "typeof" || call.args.iter().any(has_disallowed_call)
        }
        Expr::LambdaFunctionCall(_) => true,
    }
}

/// Whether `expr` only compares the column, after casts to numbers, with constants.
fn compares_only(expr: &Expr<String>) -> bool {
    match expr {
        Expr::ColumnRef(_) | Expr::Constant(_) => true,
        Expr::Cast(cast) => {
            matches!(
                cast.dest_type.remove_nullable(),
                DataType::Number(_) | DataType::Decimal(_) | DataType::Boolean
            ) && compares_only(&cast.expr)
        }
        Expr::FunctionCall(call) => {
            matches!(
                call.function.signature.name.as_str(),
                "eq" | "noteq"
                    | "lt"
                    | "lte"
                    | "gt"
                    | "gte"
                    | "is_not_null"
                    | "is_true"
                    | "not"
                    | "and"
                    | "or"
                    | "and_filters"
                    | "or_filters"
                    | "contains"
            ) && call.args.iter().all(compares_only)
        }
        Expr::LambdaFunctionCall(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Constant;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::F64;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    fn column(name: &str, data_type: NumberDataType) -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: name.to_string(),
            data_type: DataType::Number(data_type),
            display_name: name.to_string(),
        })
    }

    fn constant(scalar: NumberScalar) -> Expr<String> {
        Expr::Constant(Constant {
            span: None,
            data_type: DataType::Number(scalar.data_type()),
            scalar: Scalar::Number(scalar),
        })
    }

    fn call(name: &str, args: Vec<Expr<String>>) -> Expr<String> {
        check_function(None, name, &[], args, &BUILTIN_FUNCTIONS).unwrap()
    }

    fn refs(expr: &Option<Expr<String>>) -> Vec<String> {
        let mut names: Vec<_> = expr
            .iter()
            .flat_map(|e| e.column_refs().into_keys())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn test_index_predicate_keeps_conjuncts_on_the_column() -> Result<()> {
        let b = || column("b", NumberDataType::Int32);
        let a = || column("a", NumberDataType::Int32);
        let b_eq = call("eq", vec![b(), constant(NumberScalar::Int32(42))]);
        let b_or = call("or", vec![
            b_eq.clone(),
            call("eq", vec![b(), constant(NumberScalar::Int32(73))]),
        ]);
        let a_gt = call("gt", vec![a(), constant(NumberScalar::Int32(0))]);

        // `b = 42 AND a > 0` keeps `b = 42`; `b = 42 OR b = 73` is kept whole.
        let filter = call("and_filters", vec![b_eq.clone(), a_gt.clone(), b_or]);
        let predicate = index_predicate(&filter, "b")?;
        assert_eq!(refs(&predicate), vec!["b".to_string()]);
        assert!(matches!(
            &predicate,
            Some(Expr::FunctionCall(call)) if call.function.signature.name == "and_filters"
        ));

        // Over the keys, which are nullable.
        let key_type = DataType::Number(NumberDataType::Int32).wrap_nullable();
        let bound = bind_to_key(&predicate.unwrap(), "index_key", &key_type)?;
        assert_eq!(bound.column_refs().remove("index_key"), Some(key_type));
        assert_eq!(bound.data_type(), &DataType::Boolean);

        assert!(covers(&filter, "b"));

        // `b = 42 OR a > 0` and conjuncts on other columns only give nothing.
        let or = call("or", vec![b_eq.clone(), a_gt.clone()]);
        assert!(index_predicate(&or, "b")?.is_none());
        // `b = 42 AND (b = 42 OR a > 0)` keeps `b = 42`, without all it says of `b`.
        let partial = call("and_filters", vec![b_eq.clone(), or.clone()]);
        assert!(index_predicate(&partial, "b")?.is_some());
        assert!(!covers(&partial, "b"));
        assert!(index_predicate(&a_gt, "b")?.is_none());
        assert!(index_predicate(&b_eq, "a")?.is_none());

        // `b IS NULL`, of a nullable column.
        let mut nullable = b();
        if let Expr::ColumnRef(column) = &mut nullable {
            column.data_type = column.data_type.wrap_nullable();
        }
        let is_null = call("not", vec![call("is_not_null", vec![nullable])]);
        assert!(index_predicate(&is_null, "b")?.is_some());
        Ok(())
    }

    #[test]
    fn test_index_predicate_on_floats_only_compares() -> Result<()> {
        let f = || column("f", NumberDataType::Float64);
        let number = |n: f64| constant(NumberScalar::Float64(F64::from(n)));
        let eq = call("eq", vec![f(), number(0.0)]);
        assert!(index_predicate(&eq, "f")?.is_some());

        // `1 / f` tells 0.0 from -0.0, which a refresh keeps once.
        let divide = call("gt", vec![
            call("divide", vec![number(1.0), f()]),
            number(0.0),
        ]);
        assert!(index_predicate(&divide, "f")?.is_none());
        let both = call("and_filters", vec![eq, divide]);
        assert!(index_predicate(&both, "f")?.is_some());
        assert!(!covers(&both, "f"));
        Ok(())
    }

    #[test]
    fn test_index_predicate_rejects_typeof() -> Result<()> {
        let b = column("b", NumberDataType::Int32);
        let typeof_b = call("typeof", vec![b.clone()]);
        let eq = call("eq", vec![
            typeof_b,
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::String("INT".to_string()),
                data_type: DataType::String,
            }),
        ]);
        assert!(index_predicate(&eq, "b")?.is_none());
        assert!(!covers(&eq, "b"));

        let b_eq = call("eq", vec![b, constant(NumberScalar::Int32(1))]);
        let both = call("and_filters", vec![b_eq, eq]);
        assert!(index_predicate(&both, "b")?.is_some());
        assert!(!covers(&both, "b"));
        Ok(())
    }
}
