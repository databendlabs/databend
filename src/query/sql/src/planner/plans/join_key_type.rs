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
//! the form of the keys compared by the hash join and estimated by the statistics.
//! `PhysicalEquiKey` holds, for an implemented join, the keys its hash join compares and the keys
//! its inputs are shuffled by.

use databend_common_exception::Result;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::binder::wrap_cast;
use crate::optimizer::ir::Side;
use crate::plans::FunctionCall;
use crate::plans::JoinEquiCondition;
use crate::plans::ScalarExpr;
use crate::plans::Visitor;

/// How the two keys of a comparison are compared: the type both convert to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKeyType {
    left: KeyConversion,
    right: KeyConversion,
}

/// How one key of a comparison converts to the type the keys are compared as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyConversion {
    source_type: DataType,
    compare_type: DataType,
}

impl JoinKeyType {
    /// The keys of an equality, compared as `=` compares them. Keys that differ in nullability
    /// and have no common type as they are compared as both nullable.
    pub fn equality(left: &DataType, right: &DataType) -> Option<Self> {
        let rules = BUILTIN_FUNCTIONS.comparison_cast_rules();
        let compare_type = common_super_type(left.clone(), right.clone(), rules).or_else(|| {
            (left.is_nullable() != right.is_nullable())
                .then(|| common_super_type(left.wrap_nullable(), right.wrap_nullable(), rules))
                .flatten()
        })?;
        Some(Self::new(left, right, &compare_type))
    }

    /// The keys of the comparison `func_name`, compared as the function compares them.
    pub fn comparison(func_name: &str, left: &DataType, right: &DataType) -> Option<Self> {
        let rules = BUILTIN_FUNCTIONS.get_auto_cast_rules(func_name);
        let compare_type = common_super_type(left.clone(), right.clone(), rules)?;
        Some(Self::new(left, right, &compare_type))
    }

    fn new(left: &DataType, right: &DataType, compare_type: &DataType) -> Self {
        Self {
            left: KeyConversion::new(left, compare_type),
            right: KeyConversion::new(right, compare_type),
        }
    }

    /// The type the keys are compared as.
    pub fn compare_type(&self) -> &DataType {
        &self.left.compare_type
    }

    pub fn left(&self) -> &KeyConversion {
        &self.left
    }

    pub fn right(&self) -> &KeyConversion {
        &self.right
    }
}

impl KeyConversion {
    fn new(source_type: &DataType, compare_type: &DataType) -> Self {
        Self {
            source_type: source_type.clone(),
            compare_type: compare_type.clone(),
        }
    }

    /// `key` as the compare type.
    pub fn cast_scalar(&self, key: &ScalarExpr) -> ScalarExpr {
        match self.source_type == self.compare_type {
            true => key.clone(),
            false => wrap_cast(key, &self.compare_type),
        }
    }

    /// `key`, checked, as the compare type.
    pub fn cast_expr<Index: ColumnIndex>(&self, key: Expr<Index>) -> Result<Expr<Index>> {
        check_cast(
            key.span(),
            false,
            key,
            &self.compare_type,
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
/// the value, so a change of nullability and a cast between integer types, which keep the
/// value, do not move a row. This lets an input partitioned by a key serve a join that compares
/// the key as a wider or nullable type.
pub fn same_hash_partitioning(required: &[ScalarExpr], delivered: &[ScalarExpr]) -> bool {
    required.len() == delivered.len()
        && required.iter().zip(delivered).all(|(required, delivered)| {
            strip_hash_preserving_casts(required) == strip_hash_preserving_casts(delivered)
        })
}

fn strip_hash_preserving_casts(key: &ScalarExpr) -> &ScalarExpr {
    let ScalarExpr::CastExpr(cast) = key else {
        return key;
    };
    let source = cast.argument.data_type();
    let (source, target) = (source.remove_nullable(), cast.target_type.remove_nullable());
    let preserves_hash = source == target
        || matches!((&source, &target), (DataType::Number(source), DataType::Number(target))
            if source.is_integer() && target.is_integer());
    // A TRY_CAST may turn a value into NULL, which hashes differently.
    match !cast.is_try && preserves_hash {
        true => strip_hash_preserving_casts(&cast.argument),
        false => key,
    }
}

/// The two keys of one equi condition of a join, probe side first.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct JoinKeyPair {
    pub probe: ScalarExpr,
    pub build: ScalarExpr,
}

impl JoinKeyPair {
    fn new(probe: &ScalarExpr, build: &ScalarExpr) -> Self {
        Self {
            probe: probe.clone(),
            build: build.clone(),
        }
    }
}

/// The keys execution reads for one equi condition of a `PhysicalJoin`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PhysicalEquiKey {
    hash: JoinKeyPair,
    shuffle: JoinKeyPair,
    shuffled: bool,
}

impl PhysicalEquiKey {
    /// The keys of `condition`; `shuffled` tells whether a shuffle join partitions its inputs by
    /// them.
    pub(crate) fn new(condition: &JoinEquiCondition, shuffled: bool) -> Self {
        let (probe, build) = condition.canonical_keys();
        Self {
            hash: JoinKeyPair::new(probe, build),
            shuffle: shuffle_keys(condition),
            shuffled,
        }
    }

    /// The keys the hash join compares, before they are cast to the type they are compared as.
    /// That type depends on the nullability the join gives each side, so the hash join decides
    /// it with `JoinKeyType::equality` on its input schemas.
    pub fn hash(&self) -> &JoinKeyPair {
        &self.hash
    }

    /// The keys the inputs are hash-partitioned by when they are partitioned by this condition,
    /// cast to the type they are compared as so that equal keys hash equally on both sides.
    pub fn shuffle(&self) -> &JoinKeyPair {
        &self.shuffle
    }

    /// Every key, to replace the constants in them.
    pub(crate) fn scalars_mut(&mut self) -> impl Iterator<Item = &mut ScalarExpr> {
        let Self {
            hash,
            shuffle,
            shuffled: _,
        } = self;
        [hash, shuffle]
            .into_iter()
            .flat_map(|pair| [&mut pair.probe, &mut pair.build])
    }

    /// Read the key of `side` from `column`, which computes its shuffle key below the exchange
    /// of that input. The shuffle key is then also the key the hash join compares.
    pub(crate) fn materialize(&mut self, side: Side, column: ScalarExpr) {
        let (hash, shuffle) = match side {
            Side::Left => (&mut self.hash.probe, &mut self.shuffle.probe),
            Side::Right => (&mut self.hash.build, &mut self.shuffle.build),
        };
        *hash = column.clone();
        *shuffle = column;
    }

    /// Whether a shuffle join partitions its inputs by this condition. It does not when the
    /// other partitioning keys already determine these, see `hash_join_shuffled_conditions`.
    pub fn is_shuffled(&self) -> bool {
        self.shuffled
    }
}

/// The keys of `condition` cast to the type they are compared as. The inputs are partitioned by
/// the condition as written rather than by its canonical keys; both hash equal keys equally.
fn shuffle_keys(condition: &JoinEquiCondition) -> JoinKeyPair {
    let (probe, build) = (&condition.left, &condition.right);
    match JoinKeyType::equality(&probe.data_type(), &build.data_type()) {
        Some(key_type) => JoinKeyPair {
            probe: key_type.left().cast_scalar(probe),
            build: key_type.right().cast_scalar(build),
        },
        // Keys without a common type cannot be joined; the hash join reports it.
        None => JoinKeyPair::new(probe, build),
    }
}

impl JoinEquiCondition {
    /// Whether `key` may be a key of an equi condition: each evaluation of it for a row gives
    /// the same value. A join evaluates its keys more than once, e.g. in the exchange below a
    /// shuffle join and again in the hash join, or on each node a broadcast input reaches. An
    /// equality of other keys remains a join condition, evaluated once for each pair of rows.
    /// Functions such as `now()` give one value within a query and may be in a key.
    pub fn is_valid_key(key: &ScalarExpr) -> bool {
        struct Volatile(bool);

        impl<'a> Visitor<'a> for Volatile {
            fn visit_function_call(&mut self, func: &'a FunctionCall) -> Result<()> {
                if BUILTIN_FUNCTIONS
                    .get_property(&func.func_name)
                    .is_some_and(|property| property.volatile)
                {
                    self.0 = true;
                    return Ok(());
                }
                func.arguments.iter().try_for_each(|arg| self.visit(arg))
            }
        }

        let mut visitor = Volatile(false);
        visitor.visit(key).unwrap();
        !visitor.0 && !key.depends_on_other_rows()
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
