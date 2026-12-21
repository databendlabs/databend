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

use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::conversion::ConversionClass;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::plans::ConstantExpr;
use crate::plans::FunctionCall;
use crate::plans::ScalarExpr;

/// `left IS NOT DISTINCT FROM right`, which the type checker lowers to
/// `assume_not_null(if(left IS NULL AND right IS NULL, true, is_true(left = right)))`, or to
/// `assume_not_null(is_true(left = right))` if it knows that one side is not NULL.
pub struct NullSafeEquality<'a> {
    pub left: &'a ScalarExpr,
    pub right: &'a ScalarExpr,
    /// Whether a pair of NULLs is accepted. If not, the predicate accepts the same rows as `=`.
    pub matches_nulls: bool,
}

impl<'a> NullSafeEquality<'a> {
    pub fn match_scalar(scalar: &'a ScalarExpr) -> Option<Self> {
        let [result] = call_arguments(scalar, "assume_not_null")?;
        let (both_null, compare) = match call_arguments(result, "if") {
            Some([both_null, both_null_result, compare]) => {
                let ScalarExpr::ConstantExpr(ConstantExpr {
                    value: Scalar::Boolean(true),
                    ..
                }) = both_null_result
                else {
                    return None;
                };
                (Some(both_null), compare)
            }
            None => (None, result),
        };
        let [equal] = call_arguments(compare, "is_true")?;
        let [left, right] = call_arguments(equal, "eq")?;
        if let Some(both_null) = both_null {
            let [left_null, right_null] = call_arguments(both_null, "and")?;
            if is_null_operand(left_null)? != left || is_null_operand(right_null)? != right {
                return None;
            }
        }
        // Two NULLs can't meet if one side has none.
        let matches_nulls = both_null.is_some()
            && left.data_type().is_nullable_or_null()
            && right.data_type().is_nullable_or_null();
        Some(Self {
            left,
            right,
            matches_nulls,
        })
    }

    /// The predicate that `match_scalar` matches.
    pub fn to_scalar(&self) -> Result<ScalarExpr> {
        let equal = call("eq", vec![self.left.clone(), self.right.clone()])?;
        let mut result = call("is_true", vec![equal])?;
        if self.matches_nulls {
            let both_null = call("and", vec![is_null(self.left)?, is_null(self.right)?])?;
            let accept = ConstantExpr {
                span: None,
                value: Scalar::Boolean(true),
            };
            result = call("if", vec![both_null, accept.into(), result])?;
        }
        call("assume_not_null", vec![result])
    }

    /// Whether a hash join on the two sides as keys matches the same pairs of rows. A key is
    /// evaluated once per row rather than once per pair of rows.
    pub fn is_join_key(&self) -> bool {
        [self.left, self.right]
            .iter()
            .all(|side| side.is_deterministic() && !side.has_subquery())
            && same_equality_as_key(&self.left.data_type(), &self.right.data_type())
    }
}

/// Whether `left = right` holds for exactly the values that are the same hash join key. Both
/// cast to the common type of a comparison. For a key, that cast must not turn a value into
/// NULL, which would then match a NULL of the other side. A variant is excluded because equal
/// numbers can be encoded differently.
fn same_equality_as_key(left: &DataType, right: &DataType) -> bool {
    let cast_rules = BUILTIN_FUNCTIONS.comparison_cast_rules();
    let Some(common_type) = common_super_type(left.clone(), right.clone(), cast_rules) else {
        return false;
    };
    matches!(
        common_type.remove_nullable(),
        DataType::Boolean
            | DataType::String
            | DataType::Number(_)
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampTz
    ) && [left, right].into_iter().all(|side| {
        matches!(
            classify_conversion(side, &common_type),
            ConversionClass::Identity | ConversionClass::LosslessInjective
        )
    })
}

fn call(func_name: &str, arguments: Vec<ScalarExpr>) -> Result<ScalarExpr> {
    Ok(FunctionCall::new(None, func_name, vec![], arguments)?.into())
}

fn call_arguments<'a, const N: usize>(
    scalar: &'a ScalarExpr,
    func_name: &str,
) -> Option<&'a [ScalarExpr; N]> {
    match scalar {
        ScalarExpr::FunctionCall(func) if func.func_name == func_name => {
            func.arguments.as_slice().try_into().ok()
        }
        _ => None,
    }
}

fn is_null(scalar: &ScalarExpr) -> Result<ScalarExpr> {
    call("not", vec![call("is_not_null", vec![scalar.clone()])?])
}

/// Return `x` of `x IS NULL`.
fn is_null_operand(scalar: &ScalarExpr) -> Option<&ScalarExpr> {
    let [is_not_null] = call_arguments(scalar, "not")?;
    let [operand] = call_arguments(is_not_null, "is_not_null")?;
    Some(operand)
}
