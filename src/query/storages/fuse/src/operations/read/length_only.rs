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

//! Identifies columns that expressions read only through value-eliding predicates:
//! - `length_only_columns[_of]`: `String` / `Nullable(String)` columns read only via
//!   `octet_length(c)` or comparisons with `''` (`BlockReader::with_length_only_columns`).
//! - `null_only_variant_columns_of`: `Nullable(Variant)` columns read only via `is_not_null(c)`
//!   (`IS NULL` / `is_null(c)` lower to `not(is_not_null(c))` before physical planning),
//!   allowing virtual-column sidecar reads to skip JSONB re-serialization.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_expression::Cast;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;

/// The `String` and `Nullable(String)` columns `filter` reads only the byte lengths of.
pub fn length_only_columns<I: ColumnIndex>(filter: &Expr<I>) -> impl Iterator<Item = I> {
    length_only_columns_of([filter])
}

/// The `String` and `Nullable(String)` columns that `exprs` read only the byte lengths of; none
/// if one of them has a lambda.
pub fn length_only_columns_of<I: ColumnIndex>(
    exprs: impl IntoIterator<Item = impl Borrow<Expr<I>>>,
) -> impl Iterator<Item = I> {
    qualifying_columns_of(exprs, length_of)
}

/// The `Nullable(Variant)` columns referenced in `exprs` solely via `is_not_null(col)`.
pub fn null_only_variant_columns_of<I: ColumnIndex>(
    exprs: impl IntoIterator<Item = impl Borrow<Expr<I>>>,
) -> HashSet<I> {
    qualifying_columns_of(exprs, null_only_variant_of).collect()
}

fn qualifying_columns_of<I: ColumnIndex>(
    exprs: impl IntoIterator<Item = impl Borrow<Expr<I>>>,
    qualifies: fn(&FunctionCall<I>) -> Option<&I>,
) -> impl Iterator<Item = I> {
    fn visit<I: ColumnIndex>(
        expr: &Expr<I>,
        qualifies: fn(&FunctionCall<I>) -> Option<&I>,
        state: &mut HashMap<I, bool>,
    ) -> bool {
        match expr {
            Expr::Constant(_) => true,
            Expr::ColumnRef(column) => {
                state.insert(column.id.clone(), false);
                true
            }
            Expr::Cast(Cast { expr, .. }) => visit(expr, qualifies, state),
            Expr::FunctionCall(call) => {
                if let Some(column) = qualifies(call) {
                    state.entry(column.clone()).or_insert(true);
                    return true;
                }
                call.args.iter().all(|arg| visit(arg, qualifies, state))
            }
            Expr::LambdaFunctionCall(_) => false,
        }
    }

    exprs
        .into_iter()
        .try_fold(HashMap::new(), |mut state, expr| {
            visit(expr.borrow(), qualifies, &mut state).then_some(state)
        })
        .into_iter()
        .flatten()
        .filter_map(|(column, ok)| ok.then_some(column))
}

fn length_of<I: ColumnIndex>(call: &FunctionCall<I>) -> Option<&I> {
    match (call.function.signature.name.as_str(), call.args.as_slice()) {
        ("octet_length", [arg]) => string_column(arg),
        ("eq" | "noteq" | "gt" | "gte" | "lt" | "lte", [left, right]) => {
            match (string_column(left), string_column(right)) {
                (Some(column), None) if is_empty_string(right) => Some(column),
                (None, Some(column)) if is_empty_string(left) => Some(column),
                _ => None,
            }
        }
        _ => None,
    }
}

fn null_only_variant_of<I: ColumnIndex>(call: &FunctionCall<I>) -> Option<&I> {
    match (call.function.signature.name.as_str(), call.args.as_slice()) {
        ("is_not_null", [Expr::ColumnRef(col)])
            if col.data_type == DataType::Nullable(Box::new(DataType::Variant)) =>
        {
            Some(&col.id)
        }
        _ => None,
    }
}

fn string_column<I: ColumnIndex>(expr: &Expr<I>) -> Option<&I> {
    match expr {
        Expr::ColumnRef(column) if column.data_type.remove_nullable() == DataType::String => {
            Some(&column.id)
        }
        _ => None,
    }
}

fn is_empty_string<I: ColumnIndex>(expr: &Expr<I>) -> bool {
    match expr {
        Expr::Constant(constant) => matches!(&constant.scalar, Scalar::String(s) if s.is_empty()),
        Expr::Cast(Cast { expr, .. }) => is_empty_string(expr),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::NumberDataType;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use itertools::Itertools;

    use super::*;

    fn column(name: &str, data_type: DataType) -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: name.to_string(),
            data_type,
            display_name: name.to_string(),
        })
    }

    fn string(value: &str) -> Expr<String> {
        Expr::Constant(databend_common_expression::Constant {
            span: None,
            scalar: Scalar::String(value.to_string()),
            data_type: DataType::String,
        })
    }

    fn call(name: &str, args: &[Expr<String>]) -> Expr<String> {
        check_function(None, name, &[], args.to_vec(), &BUILTIN_FUNCTIONS).unwrap()
    }

    fn columns(filter: &Expr<String>) -> Vec<String> {
        length_only_columns(filter).sorted().collect()
    }

    #[test]
    fn test_length_only_columns() {
        let url = column("url", DataType::String);
        let title = column("title", DataType::String.wrap_nullable());
        let id = column("id", DataType::Number(NumberDataType::Int64));

        let filter = call("and_filters", &[
            call("noteq", &[url.clone(), string("")]),
            call("eq", &[string(""), title.clone()]),
            call("gt", &[
                call("octet_length", &[url.clone()]),
                call("to_uint64", &[id.clone()]),
            ]),
        ]);
        assert_eq!(columns(&filter), ["title", "url"]);

        let filter = call("and_filters", &[
            call("gt", &[url.clone(), string("")]),
            call("lte", &[string(""), title.clone()]),
        ]);
        assert_eq!(columns(&filter), ["title", "url"]);

        let filter = call("and_filters", &[
            call("noteq", &[url.clone(), string("")]),
            call("noteq", &[title.clone(), string("a")]),
            call("like", &[url.clone(), string("%a%")]),
        ]);
        assert!(columns(&filter).is_empty());
        assert!(columns(&call("eq", &[url.clone(), title])).is_empty());
        assert!(
            columns(&call("gt", &[
                call("length", &[url]),
                call("to_uint64", &[id]),
            ]))
            .is_empty()
        );
    }

    #[test]
    fn test_null_only_variant_columns() {
        let v_id = column("v['id']", DataType::Nullable(Box::new(DataType::Variant)));
        let v_obj = column("v['item']", DataType::Nullable(Box::new(DataType::Variant)));
        let v_str = column("v['id']::String", DataType::String.wrap_nullable());

        let expr = call("and_filters", &[
            call("is_not_null", &[v_id.clone()]),
            call("not", &[call("is_not_null", &[v_obj.clone()])]),
            call("is_not_null", &[v_str]),
        ]);
        assert_eq!(
            null_only_variant_columns_of([&expr]),
            HashSet::from(["v['id']".to_string(), "v['item']".to_string()])
        );

        let mixed = call("and_filters", &[
            call("is_not_null", &[v_id]),
            call("is_not_null", &[v_obj.clone()]),
            call("is_not_null", &[call("get", &[v_obj, string("k")])]),
        ]);
        assert_eq!(
            null_only_variant_columns_of([&mixed]),
            HashSet::from(["v['id']".to_string()])
        );
    }
}
