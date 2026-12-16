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

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::conversion::ConversionClass;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::binder::JoinPredicate;
use crate::binder::NullSafeEquality;
use crate::optimizer::Optimizer;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::SExpr;
use crate::plans::Join;
use crate::plans::JoinEquiCondition;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;

/// Make `a IS NOT DISTINCT FROM b` join conditions equi conditions, so that the join is executed
/// with a hash table and ordered by its keys instead of comparing all pairs of rows.
///
/// It runs after the rewrites that express equi conditions as `eq` predicates, which can't
/// represent a NULL-safe condition.
pub struct NullSafeJoinKeyOptimizer;

impl NullSafeJoinKeyOptimizer {
    #[recursive::recursive]
    fn rewrite(s_expr: SExpr) -> Result<SExpr> {
        let mut children = Vec::with_capacity(s_expr.arity());
        for child in s_expr.children() {
            children.push(Arc::new(Self::rewrite(child.clone())?));
        }
        let s_expr = s_expr.replace_children(children);

        let RelOperator::Join(join) = s_expr.plan() else {
            return Ok(s_expr);
        };
        if !supported_join(join)
            || !join
                .non_equi_conditions
                .iter()
                .any(|condition| NullSafeEquality::match_scalar(condition).is_some())
        {
            return Ok(s_expr);
        }

        let rel_expr = RelExpr::with_s_expr(&s_expr);
        let left_prop = rel_expr.derive_relational_prop_child(0)?;
        let right_prop = rel_expr.derive_relational_prop_child(1)?;
        let mut join = join.clone();
        for condition in std::mem::take(&mut join.non_equi_conditions) {
            match equi_condition(&condition, &left_prop, &right_prop) {
                Some(equi_condition) => join.equi_conditions.push(equi_condition),
                None => join.non_equi_conditions.push(condition),
            }
        }
        Ok(s_expr.replace_plan(Arc::new(join.into())))
    }
}

fn supported_join(join: &Join) -> bool {
    // The boundary of an ASOF join was computed per partition of its equi keys. A mark join
    // uses a NULL-equal key to compute its three-valued marker.
    !join.join_type.is_asof_join()
        && !join.join_type.is_mark_join()
        && join.build_side_cache_info.is_none()
}

fn equi_condition(
    condition: &ScalarExpr,
    left_prop: &RelationalProperty,
    right_prop: &RelationalProperty,
) -> Option<JoinEquiCondition> {
    let matches_nulls = NullSafeEquality::match_scalar(condition)?.matches_nulls;
    let JoinPredicate::Both { left, right, .. } =
        JoinPredicate::new(condition, left_prop, right_prop)
    else {
        return None;
    };
    // A key is evaluated once per row rather than once per pair of rows.
    if !left.is_deterministic() || !right.is_deterministic() {
        return None;
    }
    let (left_type, right_type) = (left.data_type(), right.data_type());
    if !same_equality_as_key(&left_type, &right_type) {
        return None;
    }
    // Two NULLs can't meet if one side has none. An ordinary key can use a runtime filter.
    let is_null_equal =
        matches_nulls && left_type.is_nullable_or_null() && right_type.is_nullable_or_null();
    Some(JoinEquiCondition::new(
        left.into_owned(),
        right.into_owned(),
        is_null_equal,
    ))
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

#[async_trait::async_trait]
impl Optimizer for NullSafeJoinKeyOptimizer {
    fn name(&self) -> String {
        "NullSafeJoinKeyOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        Self::rewrite(s_expr)
    }
}
