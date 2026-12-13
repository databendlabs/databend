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

use databend_common_expression::ColumnRef;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::plans::FunctionCall;
use crate::plans::ScalarExpr;

/// Name of the planner-only predicate that carries a join runtime filter
/// through filter push-down rules: `__runtime_filter(id)(probe_key)`.
pub const RUNTIME_FILTER_FUNC_NAME: &str = "__runtime_filter";

/// Comparison operator enforced by a join runtime filter (`probe_key <op> build_key`).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum RuntimeFilterOp {
    #[default]
    Eq,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl RuntimeFilterOp {
    /// Parse a binary comparison function name into a range runtime-filter operator.
    pub fn from_range_func_name(name: &str) -> Option<Self> {
        match name {
            "gt" => Some(Self::Gt),
            "gte" => Some(Self::Gte),
            "lt" => Some(Self::Lt),
            "lte" => Some(Self::Lte),
            _ => None,
        }
    }

    /// Flip operand direction when rewriting `build_key <op> probe_key` into `probe_key <op> build_key`.
    pub fn reverse(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::Gt => Self::Lt,
            Self::Gte => Self::Lte,
            Self::Lt => Self::Gt,
            Self::Lte => Self::Gte,
        }
    }

    pub fn func_name(self) -> Option<&'static str> {
        match self {
            Self::Eq => None,
            Self::Gt => Some("gt"),
            Self::Gte => Some("gte"),
            Self::Lt => Some("lt"),
            Self::Lte => Some("lte"),
        }
    }

    pub fn sql_symbol(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::Lt => "<",
            Self::Lte => "<=",
        }
    }
}

/// Whether `data_type` (unwrapped of nullability) supports Min/Max runtime filters.
pub fn is_min_max_runtime_filter_type(data_type: &DataType) -> bool {
    data_type.is_number()
        || data_type.is_date()
        || data_type.is_string()
        || matches!(
            data_type,
            DataType::Timestamp | DataType::TimestampNtz | DataType::Decimal(_)
        )
}

/// Resolve the common comparison type for a range runtime filter `probe_ty <op> build_ty`.
///
/// Uses the actual comparison overload resolved by `check_function` and requires both operands
/// to coerce to the same min/max-supported type. Heterogeneous comparison overloads (such as
/// `string_integer_cmp` / `string_float_cmp` or mismatched-scale decimals) return `None` because
/// casting to `common_super_type` does not preserve their comparison semantics.
pub fn range_runtime_filter_common_type(
    op: RuntimeFilterOp,
    probe_ty: &DataType,
    build_ty: &DataType,
) -> Option<DataType> {
    let func_name = op.func_name()?;
    let col = |id, data_type: &DataType| {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id,
            data_type: data_type.clone(),
            display_name: String::new(),
        })
    };
    let Expr::FunctionCall(call) = check_function(
        None,
        func_name,
        &[],
        vec![col(0usize, probe_ty), col(1usize, build_ty)],
        &BUILTIN_FUNCTIONS,
    )
    .ok()?
    else {
        return None;
    };
    let [lhs, rhs] = call.args.as_slice() else {
        return None;
    };
    let lhs_ty = lhs.data_type().remove_nullable();
    let rhs_ty = rhs.data_type().remove_nullable();
    if lhs_ty != rhs_ty || !is_min_max_runtime_filter_type(&lhs_ty) {
        return None;
    }
    Some(if probe_ty.is_nullable() || build_ty.is_nullable() {
        lhs_ty.wrap_nullable()
    } else {
        lhs_ty
    })
}

/// A runtime filter built from the build side of a join.
///
/// For `Eq`, `probe_key` and `build_key` are the canonical keys of one equi
/// condition (see `JoinEquiCondition::canonical_keys`). For range operators,
/// they come from one non-equi comparison normalized to `probe_key <op> build_key`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct JoinRuntimeFilter {
    pub id: usize,
    pub op: RuntimeFilterOp,
    pub probe_key: ScalarExpr,
    pub build_key: ScalarExpr,
}

/// A runtime filter target that reached a table scan. `probe_key` is the
/// join probe key rewritten over the columns of this scan.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ScanRuntimeFilter {
    pub id: usize,
    pub probe_key: ScalarExpr,
}

/// Build the predicate `__runtime_filter(id)(probe_key)`.
pub fn runtime_filter_predicate(
    id: usize,
    probe_key: ScalarExpr,
) -> databend_common_exception::Result<ScalarExpr> {
    Ok(FunctionCall::new(
        None,
        RUNTIME_FILTER_FUNC_NAME,
        vec![Scalar::Number(NumberScalar::UInt64(id as u64))],
        vec![probe_key],
    )?
    .into())
}

/// Return the runtime filter id and probe key if `predicate` is a runtime filter predicate.
pub fn as_runtime_filter_predicate(predicate: &ScalarExpr) -> Option<(usize, &ScalarExpr)> {
    let ScalarExpr::FunctionCall(func) = predicate else {
        return None;
    };
    if func.func_name != RUNTIME_FILTER_FUNC_NAME {
        return None;
    }
    let ([param], [probe_key]) = (func.params.as_slice(), func.arguments.as_slice()) else {
        return None;
    };
    let id = usize::try_from(param.get_i64()?).ok()?;
    Some((id, probe_key))
}

pub fn is_runtime_filter_predicate(predicate: &ScalarExpr) -> bool {
    as_runtime_filter_predicate(predicate).is_some()
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Symbol;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;

    #[test]
    fn test_runtime_filter_predicate_round_trip() {
        let column = ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                "a".to_string(),
                Symbol::new(3),
                Box::new(DataType::Number(NumberDataType::Int32)),
                Visibility::Visible,
            )
            .build(),
        });
        let predicate = runtime_filter_predicate(7, column.clone()).unwrap();
        assert_eq!(as_runtime_filter_predicate(&predicate), Some((7, &column)));
        assert!(!is_runtime_filter_predicate(&column));
    }
}
