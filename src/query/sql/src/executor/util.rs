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

use std::sync::LazyLock;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::type_check;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use regex::Regex;

use crate::IndexType;

/// Format the display name and index of a column into `"{display_name}"_index` format.
pub fn format_field_name(display_name: &str, index: IndexType) -> String {
    format!("\"{}\"_{}", display_name, index)
}

static FIELD_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("\"([^\"]*)\"_([0-9]+)").unwrap());

/// Decode a field name into display name and index
pub fn decode_field_name(field_name: &str) -> Result<(String, IndexType)> {
    let result = FIELD_NAME_RE.captures(field_name);
    match result {
        Some(res) => {
            if res.len() != 3 {
                Err(ErrorCode::Internal(format!(
                    "Invalid field name: {field_name}"
                )))
            } else {
                let name = res[1].to_string();
                let index = res[2].parse::<IndexType>()?;
                Ok((name, index))
            }
        }
        None => Err(ErrorCode::Internal(format!(
            "Invalid field name: {field_name}"
        ))),
    }
}

/// Wrap the expression into `is_true(try_cast(<expr> as boolean))` to make sure the expression
/// will always return a boolean value.
pub fn cast_expr_to_non_null_boolean<Index: ColumnIndex>(expr: Expr<Index>) -> Result<Expr<Index>> {
    if expr.data_type() == &DataType::Boolean {
        Ok(expr)
    } else {
        local_fn!("is_true").call(vec![type_check::check_cast(
            None,
            true,
            expr,
            &DataType::Boolean,
            &BUILTIN_FUNCTIONS,
        )?])
    }
}

/// Normalizes a filter predicate to non-null `DataType::Boolean`, rewriting positive top-level
/// `and` / `or` chains into short-circuiting `and_filters` / `or_filters` so both
/// `FilterExecutor` and `Evaluator::partial_run` (including inside `if(...)` pre-filters)
/// short-circuit conjunctions and disjunctions uniformly.
pub fn prepare_short_circuit_filter_expr<Index: ColumnIndex>(
    expr: Expr<Index>,
) -> Result<Expr<Index>> {
    fn rewrite_positive<Index: ColumnIndex>(expr: Expr<Index>) -> Result<Expr<Index>> {
        match expr {
            Expr::FunctionCall(mut call) => match call.function.signature.name.as_str() {
                "and" | "and_filters" if call.args.len() >= 2 => {
                    let args = call
                        .args
                        .into_iter()
                        .map(rewrite_positive)
                        .collect::<Result<Vec<_>>>()?;
                    local_fn!("and_filters").call(args)
                }
                "or" | "or_filters" if call.args.len() >= 2 => {
                    let args = call
                        .args
                        .into_iter()
                        .map(rewrite_positive)
                        .collect::<Result<Vec<_>>>()?;
                    local_fn!("or_filters").call(args)
                }
                "is_true"
                    if call.args.len() == 1
                        && (call.args[0].data_type().is_null()
                            || call.args[0].data_type().remove_nullable() == DataType::Boolean) =>
                {
                    rewrite_positive(call.args.pop().unwrap())
                }
                _ => Ok(Expr::FunctionCall(call)),
            },
            other => Ok(other),
        }
    }

    cast_expr_to_non_null_boolean(rewrite_positive(expr)?)
}
