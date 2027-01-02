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

//! How the keys of a join condition are compared.
//!
//! `JoinKeyType` decides the type two keys are compared as and casts each key to it. The hash
//! join, the exchanges that shuffle its inputs, the range join and the join statistics use it
//! instead of choosing the common type themselves. `JoinEquiCondition::canonical_keys` decides
//! the form of the keys used by the hash join, its exchanges, and the statistics.

use databend_common_exception::Result;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::auto_cast_rules::is_auto_try_cast;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::binder::wrap_cast;
use crate::plans::CastExpr;
use crate::plans::JoinEquiCondition;
use crate::plans::ScalarExpr;

/// How the two keys of a comparison are compared: the type both convert to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKeyType(DataType);

impl JoinKeyType {
    /// The keys of an equality, compared as `=` compares them. Keys that differ in nullability
    /// (or compare a non-nullable `Variant` via `TRY_CAST`) and have no common type as they are
    /// compared as both nullable.
    pub fn equality(left: &DataType, right: &DataType) -> Option<Self> {
        let rules = BUILTIN_FUNCTIONS.comparison_cast_rules();
        let compare_type = common_super_type(left.clone(), right.clone(), rules).or_else(|| {
            (left.is_nullable() != right.is_nullable()
                || matches!(left, DataType::Variant)
                || matches!(right, DataType::Variant))
            .then(|| common_super_type(left.wrap_nullable(), right.wrap_nullable(), rules))
            .flatten()
        })?;
        Some(Self(compare_type))
    }

    /// The keys of the comparison `func_name`, compared as the function compares them.
    pub fn comparison(func_name: &str, left: &DataType, right: &DataType) -> Option<Self> {
        let rules = BUILTIN_FUNCTIONS.get_auto_cast_rules(func_name);
        common_super_type(left.clone(), right.clone(), rules).map(Self)
    }

    /// The type the keys are compared as.
    pub fn compare_type(&self) -> &DataType {
        &self.0
    }

    /// `key` as the compare type.
    pub fn cast_scalar(&self, key: &ScalarExpr) -> ScalarExpr {
        let source_type = key.data_type();
        if source_type.as_ref() == self.compare_type() {
            key.clone()
        } else if is_auto_try_cast(&source_type, self.compare_type()) {
            CastExpr {
                span: key.span(),
                is_try: true,
                argument: Box::new(key.clone()),
                target_type: Box::new(self.compare_type().clone()),
            }
            .into()
        } else {
            wrap_cast(key, self.compare_type())
        }
    }

    /// `key`, checked, as the compare type.
    pub fn cast_expr<Index: ColumnIndex>(&self, key: Expr<Index>) -> Result<Expr<Index>> {
        let is_try = is_auto_try_cast(key.data_type(), self.compare_type());
        check_cast(
            key.span(),
            is_try,
            key,
            self.compare_type(),
            &BUILTIN_FUNCTIONS,
        )
    }
}

/// Whether equal values of `data_type` have identical representations, so that any function of
/// them, such as a hash, is equal too. Floating point and timestamp-with-offset equality do not
/// guarantee it.
pub fn has_exact_equality(data_type: &DataType) -> bool {
    match data_type.remove_nullable() {
        DataType::Boolean
        | DataType::String
        | DataType::Binary
        | DataType::Decimal(_)
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz => true,
        DataType::Number(number) => number.is_integer(),
        _ => false,
    }
}

/// Whether hash-partitioning rows by `required` puts each row where hash-partitioning by
/// `delivered` does. A shuffle hashes integers as their value as `u64` and a nullable value as
/// the value. Adding nullability and widening an integer without losing information therefore
/// do not move a row.
pub fn same_hash_partitioning(required: &[ScalarExpr], delivered: &[ScalarExpr]) -> bool {
    required.len() == delivered.len()
        && required.iter().zip(delivered).all(|(required, delivered)| {
            strip_hash_preserving_casts(required) == strip_hash_preserving_casts(delivered)
        })
}

fn strip_hash_preserving_casts(key: &ScalarExpr) -> &ScalarExpr {
    match key {
        ScalarExpr::CastExpr(cast)
            if cast_preserves_hash(&cast.argument.data_type(), &cast.target_type, cast.is_try) =>
        {
            strip_hash_preserving_casts(&cast.argument)
        }
        _ => key,
    }
}

pub(super) fn cast_preserves_hash(source: &DataType, target: &DataType, is_try: bool) -> bool {
    // Do not elide casts that can fail (including unwrapping a nullable value).
    !is_try
        && classify_conversion(source, target).is_lossless_injective()
        && (source.remove_nullable() == target.remove_nullable()
            || matches!(
                (source.remove_nullable(), target.remove_nullable()),
                (DataType::Number(source), DataType::Number(target))
                    if source.is_integer() && target.is_integer()
            ))
}

impl JoinEquiCondition {
    /// The canonical keys cast to their comparison type, before either input is partitioned.
    pub(crate) fn shuffle_keys(&self) -> (ScalarExpr, ScalarExpr) {
        let (probe, build) = self.canonical_keys();
        match JoinKeyType::equality(&probe.data_type(), &build.data_type()) {
            Some(ty) => (ty.cast_scalar(probe), ty.cast_scalar(build)),
            // The hash join reports an error for keys without a common type.
            None => (probe.clone(), build.clone()),
        }
    }

    /// The keys in the form both statistics and execution compare them in: without an
    /// integer-to-string round trip of one of them, see `unwrap_integer_to_string_cast`.
    pub fn canonical_keys(&self) -> (&ScalarExpr, &ScalarExpr) {
        if let Some(right) = unwrap_integer_to_string_cast(&self.left, &self.right) {
            return (&self.left, right);
        }
        if let Some(left) = unwrap_integer_to_string_cast(&self.right, &self.left) {
            return (left, &self.right);
        }
        (&self.left, &self.right)
    }
}

/// Remove an integer-to-string round trip when the other equality key is an integer.
///
/// Mixed string/integer equality normally uses `Decimal(38, 5)` as the hash key. That coercion is
/// needed for arbitrary strings such as `"1.2"`, but it is unnecessary when the string is produced
/// directly from another integer. Both integers must fit losslessly in their normal common numeric
/// type, so formatting and parsing the value cannot change equality.
fn unwrap_integer_to_string_cast<'a>(
    integer_expr: &ScalarExpr,
    string_expr: &'a ScalarExpr,
) -> Option<&'a ScalarExpr> {
    let ScalarExpr::CastExpr(cast) = string_expr else {
        return None;
    };
    if cast.is_try || !matches!(cast.target_type.remove_nullable(), DataType::String) {
        return None;
    }

    let integer_type = integer_expr.data_type();
    let DataType::Number(integer_type) = integer_type.remove_nullable() else {
        return None;
    };
    if !integer_type.is_integer() {
        return None;
    }

    let source_type = cast.argument.data_type();
    let DataType::Number(source_type) = source_type.remove_nullable() else {
        return None;
    };
    if !source_type.is_integer() {
        return None;
    }

    let integer_type = DataType::Number(integer_type);
    let source_type = DataType::Number(source_type);
    let common_type = common_super_type(
        integer_type.clone(),
        source_type.clone(),
        BUILTIN_FUNCTIONS.default_cast_rules(),
    );
    let Some(common_type @ DataType::Number(_)) = common_type else {
        return None;
    };
    let preserves_equality = classify_conversion(&integer_type, &common_type)
        .is_safe_for_equality_inference()
        && classify_conversion(&source_type, &common_type).is_safe_for_equality_inference();
    preserves_equality.then_some(cast.argument.as_ref())
}
