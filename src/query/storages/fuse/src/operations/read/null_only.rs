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

//! Identifies `Nullable(Variant)` columns consumed exclusively through SQL null checks
//! (`IS NULL` / `IS NOT NULL`), allowing virtual-column sidecar reads to evaluate validity
//! bitmaps directly without re-serializing scalars or objects back into JSONB bytes.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_expression::Cast;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::types::DataType;

/// Returns the `Nullable(Variant)` columns referenced in `exprs` solely via `is_not_null(col)`.
/// (`IS NULL` and `is_null(col)` lower to `not(is_not_null(col))` before physical planning.)
pub fn null_only_variant_columns_of<I: ColumnIndex>(
    exprs: impl IntoIterator<Item = impl Borrow<Expr<I>>>,
) -> HashSet<I> {
    exprs
        .into_iter()
        .try_fold(HashMap::new(), |mut state, expr| {
            visit(expr.borrow(), &mut state).then_some(state)
        })
        .into_iter()
        .flatten()
        .filter_map(|(col, null_only)| null_only.then_some(col))
        .collect()
}

fn visit<I: ColumnIndex>(expr: &Expr<I>, state: &mut HashMap<I, bool>) -> bool {
    match expr {
        Expr::Constant(_) => true,
        Expr::ColumnRef(column) => {
            state.insert(column.id.clone(), false);
            true
        }
        Expr::Cast(Cast { expr, .. }) => visit(expr, state),
        Expr::FunctionCall(call) => {
            if call.function.signature.name == "is_not_null"
                && let [Expr::ColumnRef(column)] = call.args.as_slice()
                && column.data_type == DataType::Nullable(Box::new(DataType::Variant))
            {
                state.entry(column.id.clone()).or_insert(true);
                return true;
            }
            call.args.iter().all(|arg| visit(arg, state))
        }
        Expr::LambdaFunctionCall(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check::check_function;
    use databend_common_functions::BUILTIN_FUNCTIONS;

    use super::*;

    fn col(name: &str, ty: DataType) -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: name.to_string(),
            data_type: ty,
            display_name: name.to_string(),
        })
    }

    fn call(name: &str, args: &[Expr<String>]) -> Expr<String> {
        check_function(None, name, &[], args.to_vec(), &BUILTIN_FUNCTIONS).unwrap()
    }

    #[test]
    fn test_null_only_variant_columns() {
        let v_id = col("v['id']", DataType::Nullable(Box::new(DataType::Variant)));
        let v_obj = col("v['item']", DataType::Nullable(Box::new(DataType::Variant)));
        let v_str = col("v['id']::String", DataType::String.wrap_nullable());

        // `IS NOT NULL` and `IS NULL` (`not(is_not_null)`) qualify for Nullable(Variant);
        // typed `String` virtual columns are ignored here (already direct).
        let expr = call("and_filters", &[
            call("is_not_null", &[v_id.clone()]),
            call("not", &[call("is_not_null", &[v_obj.clone()])]),
            call("is_not_null", &[v_str.clone()]),
        ]);
        let cols = null_only_variant_columns_of([&expr]);
        assert_eq!(
            cols,
            HashSet::from(["v['id']".to_string(), "v['item']".to_string()])
        );

        // Any value read disqualifies that column while leaving independent null-only columns intact.
        let lit = Expr::Constant(databend_common_expression::Constant {
            span: None,
            scalar: Scalar::String("k".to_string()),
            data_type: DataType::String,
        });
        let mixed = call("and_filters", &[
            call("is_not_null", &[v_id.clone()]),
            call("is_not_null", &[v_obj.clone()]),
            call("is_not_null", &[call("get", &[v_obj.clone(), lit])]),
        ]);
        assert_eq!(
            null_only_variant_columns_of([&mixed]),
            HashSet::from(["v['id']".to_string()])
        );
    }
}
