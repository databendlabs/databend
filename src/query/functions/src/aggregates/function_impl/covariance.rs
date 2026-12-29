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

use std::alloc::Layout;
use std::marker::PhantomData;

use borsh::BorshDeserialize;
use borsh::BorshSerialize;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::ColumnView;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::compute_view::NumberConvertView;
use databend_common_expression::types::number::F64;
use databend_common_expression::with_number_mapped_type;
use num_traits::AsPrimitive;

use super::AggregateRegistration;
use super::adaptors::*;
use super::serialized_scalar_at;

pub const COVAR_POP: u8 = 0;
pub const COVAR_SAMP: u8 = 1;

struct CovarianceBuilder;

impl CovarianceBuilder {
    fn register(registry: &mut AggregateRegistry) {
        Self::route::<COVAR_POP>().register(registry);
        Self::route::<COVAR_SAMP>().register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: CovarianceBuilder::register,
    }
}

impl CovarianceBuilder {
    fn route<const TYPE: u8>() -> NameRoute {
        let (names, metadata) = match TYPE {
            COVAR_POP => (&["covar_pop"][..], Self::COVAR_POP_METADATA),
            COVAR_SAMP => (&["covar_samp"][..], Self::COVAR_SAMP_METADATA),
            _ => unreachable!(),
        };
        NameRoute::new(
            names,
            Self::covariance_arguments(),
            metadata,
            NullInput::Filter,
        )
        .then(MergeRoute::multi_arg(false, Self::create::<TYPE>))
        .then(MergeRoute::multi_arg(true, Self::create::<TYPE>))
        .then(PlainRoute::multi_arg(Self::create::<TYPE>))
        .then(IfRoute::multi_arg(Self::create::<TYPE>))
        .then(StateRoute::multi_arg(Self::create::<TYPE>))
        .then(DistinctRoute::<true>::multi_arg(Self::create::<TYPE>))
    }

    fn covariance_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![
            ArgumentPattern::any_number(),
            ArgumentPattern::any_number(),
        ])
    }

    const COVAR_POP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates population covariance",
            definition: "covar_pop(left, right)",
            example: "select covar_pop(a, b) from t",
        },
    };

    const COVAR_SAMP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates sample covariance",
            definition: "covar_samp(left, right)",
            example: "select covar_samp(a, b) from t",
        },
    };
}

#[derive(Default, BorshSerialize, BorshDeserialize)]
pub struct CovarianceState<const TYPE: u8> {
    count: u64,
    co_moments: f64,
    left_mean: f64,
    right_mean: f64,
}

// Source: "Numerically Stable, Single-Pass, Parallel Statistics Algorithms"
// (J. Bennett et al., Sandia National Laboratories,
// 2009 IEEE International Conference on Cluster Computing)
impl<const TYPE: u8> CovarianceState<TYPE> {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(None),
        ])
    }

    fn add_value(&mut self, left: f64, right: f64) {
        let left_delta = left - self.left_mean;
        let right_delta = right - self.right_mean;
        let prev_count = self.count;

        self.count += 1;
        if (left_delta.is_finite() && right_delta.is_finite())
            || prev_count == 0
            || !(left.is_finite()
                && right.is_finite()
                && self.left_mean.is_finite()
                && self.right_mean.is_finite())
        {
            let new_left_mean = self.left_mean + left_delta / self.count as f64;
            let new_right_mean = self.right_mean + right_delta / self.count as f64;

            self.co_moments += (left - new_left_mean) * (right - self.right_mean);
            self.left_mean = new_left_mean;
            self.right_mean = new_right_mean;
        } else {
            let factor = prev_count as f64 / self.count as f64;
            self.co_moments += delta_product(left, self.left_mean, right, self.right_mean, factor);
            self.left_mean = merge_mean(prev_count, self.left_mean, 1, left);
            self.right_mean = merge_mean(prev_count, self.right_mean, 1, right);
        }
    }

    fn merge_state(&mut self, rhs: &Self) {
        if rhs.count == 0 {
            return;
        }
        if self.count == 0 {
            self.count = rhs.count;
            self.co_moments = rhs.co_moments;
            self.left_mean = rhs.left_mean;
            self.right_mean = rhs.right_mean;
            return;
        }

        let total = self.count + rhs.count;
        let total_f = total as f64;
        let factor = (self.count as f64 / total_f) * rhs.count as f64;

        self.co_moments += rhs.co_moments
            + delta_product(
                self.left_mean,
                rhs.left_mean,
                self.right_mean,
                rhs.right_mean,
                factor,
            );
        self.left_mean = merge_mean(self.count, self.left_mean, rhs.count, rhs.left_mean);
        self.right_mean = merge_mean(self.count, self.right_mean, rhs.count, rhs.right_mean);
        self.count = total;
    }

    fn result_value(&self) -> f64 {
        match TYPE {
            COVAR_POP => {
                if self.count == 0 {
                    f64::INFINITY
                } else if self.count == 1 {
                    0.0
                } else {
                    self.co_moments / self.count as f64
                }
            }
            COVAR_SAMP => {
                if self.count < 2 {
                    f64::INFINITY
                } else {
                    self.co_moments / (self.count - 1) as f64
                }
            }
            _ => unreachable!(),
        }
    }
}

/// Computes `(a1 - a2) * (b1 - b2) * factor` without spurious `Inf * 0 = NaN`
/// when finite inputs have an overflowing difference, while preserving `NaN`/`Inf`
/// semantics for genuinely non-finite inputs.
#[inline]
fn delta_product(a1: f64, a2: f64, b1: f64, b2: f64, factor: f64) -> f64 {
    let da = a1 - a2;
    let db = b1 - b2;
    if da.is_finite() && db.is_finite() {
        return scaled_product(da, db, factor);
    }
    if !(a1.is_finite() && a2.is_finite() && b1.is_finite() && b2.is_finite()) {
        return scaled_product(da, db, factor);
    }
    match (da.is_finite(), db.is_finite()) {
        (false, true) => scaled_product(0.5 * a1 - 0.5 * a2, db, 2.0 * factor),
        (true, false) => scaled_product(da, 0.5 * b1 - 0.5 * b2, 2.0 * factor),
        (false, false) => scaled_product(0.5 * a1 - 0.5 * a2, 0.5 * b1 - 0.5 * b2, 4.0 * factor),
        (true, true) => unreachable!(),
    }
}

/// Computes `a * b * factor` without premature intermediate overflow.
/// Scales the larger magnitude term when `factor <= 1.0`, or the smaller term
/// when `factor > 1.0`.
#[inline]
fn scaled_product(a: f64, b: f64, factor: f64) -> f64 {
    if (factor <= 1.0) == (a.abs() >= b.abs()) {
        (a * factor) * b
    } else {
        a * (b * factor)
    }
}

#[inline]
fn merge_mean(lhs_count: u64, lhs_mean: f64, rhs_count: u64, rhs_mean: f64) -> f64 {
    let total = (lhs_count + rhs_count) as f64;
    let delta = rhs_mean - lhs_mean;
    if delta.is_finite() && !large_and_comparable(lhs_count, rhs_count) {
        if lhs_count >= rhs_count {
            lhs_mean + delta * (rhs_count as f64 / total)
        } else {
            rhs_mean - delta * (lhs_count as f64 / total)
        }
    } else {
        (lhs_count as f64 / total) * lhs_mean + (rhs_count as f64 / total) * rhs_mean
    }
}

fn large_and_comparable(a: u64, b: u64) -> bool {
    if a == 0 || b == 0 {
        return false;
    }

    let sensitivity = 0.001_f64;
    let threshold = 10000_f64;

    let min = a.min(b) as f64;
    let max = a.max(b) as f64;
    (1.0 - min / max) < sensitivity && min > threshold
}

impl CovarianceBuilder {
    fn create<const TYPE: u8>(
        build: MultiArgBuildContext<'_, impl Combinator>,
    ) -> Result<AggregateCallRef> {
        let left_type = build.args_type()[0].clone();
        let right_type = build.args_type()[1].clone();
        let display_name = build.name().to_string();

        with_number_mapped_type!(|LEFT| match &left_type {
            DataType::Number(NumberDataType::LEFT) => {
                with_number_mapped_type!(|RIGHT| match &right_type {
                    DataType::Number(NumberDataType::RIGHT) => {
                        type Left = NumberConvertView<LEFT, F64>;
                        type Right = NumberConvertView<RIGHT, F64>;
                        Self::create_instance::<TYPE, Left, Right>(build)
                    }
                    _ => Err(ErrorCode::BadDataValueType(format!(
                        "{} does not support type '{:?}'",
                        display_name,
                        [left_type.clone(), right_type.clone()]
                    ))),
                })
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name,
                [left_type.clone(), right_type]
            ))),
        })
    }

    fn create_instance<const TYPE: u8, L, R>(
        build: MultiArgBuildContext<'_, impl Combinator>,
    ) -> Result<AggregateCallRef>
    where
        L: AccessType,
        L::Scalar: AsPrimitive<f64>,
        R: AccessType,
        R::Scalar: AsPrimitive<f64>,
    {
        let eval = CovarianceEval::<TYPE, L, R>::new();
        let return_type = Float64Type::data_type();
        let state = CovarianceState::<TYPE>::state_description();

        build.create_multi_arg_or_null(return_type.wrap_nullable(), state, eval)
    }
}

struct CovarianceEval<const TYPE: u8, L, R>
where
    L: AccessType,
    R: AccessType,
{
    _p: PhantomData<fn(L, R)>,
}

impl<const TYPE: u8, L, R> CovarianceEval<TYPE, L, R>
where
    L: AccessType,
    R: AccessType,
{
    fn new() -> Self {
        Self { _p: PhantomData }
    }
}

impl<const TYPE: u8, L, R> AggregateEval for CovarianceEval<TYPE, L, R>
where
    L: AccessType,
    L::Scalar: AsPrimitive<f64>,
    R: AccessType,
    R::Scalar: AsPrimitive<f64>,
{
    fn init_state(&self, state: AggrState<'_>) {
        state.write(CovarianceState::<TYPE>::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let left = input.columns[0].downcast::<L>().unwrap();
        let right = input.columns[1].downcast::<R>().unwrap();
        let state = input.state.get::<CovarianceState<TYPE>>();
        add_batch::<TYPE, L, R>(state, left, right, input.validity);
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        let left = input.columns[0].downcast::<L>().unwrap();
        let right = input.columns[1].downcast::<R>().unwrap();
        input
            .states
            .for_each_state_value::<CovarianceState<TYPE>, _>(
                left.iter().zip(right.iter()),
                input.validity,
                |state, (left, right)| {
                    state.add_value(
                        L::to_owned_scalar(left).as_(),
                        R::to_owned_scalar(right).as_(),
                    );
                },
            )
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let left = input.columns[0].downcast::<L>().unwrap();
        let right = input.columns[1].downcast::<R>().unwrap();
        let left = unsafe { left.index_unchecked(input.row) };
        let right = unsafe { right.index_unchecked(input.row) };
        input.state.get::<CovarianceState<TYPE>>().add_value(
            L::to_owned_scalar(left).as_(),
            R::to_owned_scalar(right).as_(),
        );
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let binary_builder = input.builders[0].as_binary_mut().unwrap();
        input
            .states
            .try_for_each_state::<CovarianceState<TYPE>>(None, |state| {
                BorshSerialize::serialize(state, &mut binary_builder.data)?;
                binary_builder.commit_row();
                Ok(())
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        input.try_for_each_state::<CovarianceState<TYPE>>(|state, row| {
            let ScalarRef::Binary(mut data) = serialized_scalar_at(input.state, row, 0) else {
                unreachable!()
            };
            let rhs = CovarianceState::<TYPE>::deserialize_reader(&mut data)?;
            state.merge_state(&rhs);
            Ok(())
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<CovarianceState<TYPE>>();
        let rhs = input.rhs.get::<CovarianceState<TYPE>>();
        state.merge_state(rhs);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let state = input.state.get::<CovarianceState<TYPE>>();
        let mut builder = Float64Type::downcast_builder(input.builder);
        builder.push_item(F64::from(state.result_value()));
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<CovarianceState<TYPE>>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

fn add_batch<const TYPE: u8, L, R>(
    state: &mut CovarianceState<TYPE>,
    left: ColumnView<L>,
    right: ColumnView<R>,
    validity: Option<&Bitmap>,
) where
    L: AccessType,
    L::Scalar: AsPrimitive<f64>,
    R: AccessType,
    R::Scalar: AsPrimitive<f64>,
{
    for_each_selected(left.iter().zip(right.iter()), validity, |(left, right)| {
        state.add_value(
            L::to_owned_scalar(left).as_(),
            R::to_owned_scalar(right).as_(),
        );
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_empty_state_is_identity_for_large_means() {
        let mut populated = CovarianceState::<COVAR_POP>::default();
        populated.add_value(1e200, 1e200);
        populated.add_value(1e200, 1e200);

        let empty = CovarianceState::<COVAR_POP>::default();

        let mut lhs = CovarianceState::<COVAR_POP>::default();
        lhs.merge_state(&populated);
        assert_eq!(lhs.count, 2);
        assert_eq!(lhs.result_value(), 0.0);

        lhs.merge_state(&empty);
        assert_eq!(lhs.count, 2);
        assert_eq!(lhs.result_value(), 0.0);
    }

    #[test]
    fn merge_state_avoids_premature_product_overflow() {
        let mut lhs = CovarianceState::<COVAR_POP>::default();
        lhs.add_value(-7e153, -7e153);
        let mut rhs = CovarianceState::<COVAR_POP>::default();
        rhs.add_value(7e153, 7e153);

        lhs.merge_state(&rhs);
        assert_eq!(lhs.count, 2);
        assert_eq!(lhs.left_mean, 0.0);
        assert_eq!(lhs.right_mean, 0.0);
        let covar = lhs.result_value();
        assert!(covar.is_finite());
        assert!((covar - 4.9e307).abs() / 4.9e307 < 1e-12);

        // Asymmetric large/small delta where `left_delta * right_delta` overflows
        // before multiplying by `factor = 0.5`.
        let mut a = CovarianceState::<COVAR_POP>::default();
        a.add_value(-1e200, -5e107);
        let mut b = CovarianceState::<COVAR_POP>::default();
        b.add_value(1e200, 5e107);
        a.merge_state(&b);
        let asym = a.result_value();
        assert!(asym.is_finite());
        assert!((asym - 5e307).abs() / 5e307 < 1e-12);
    }

    #[test]
    fn finite_delta_overflow_avoids_nan_while_preserving_non_finite_inputs() {
        // `add_value` delta overflow on finite inputs (both argument orders, POP & SAMP).
        for swapped in [false, true] {
            let mut pop = CovarianceState::<COVAR_POP>::default();
            let mut samp = CovarianceState::<COVAR_SAMP>::default();
            for x in [-1e308, 1e308, 0.0, 0.0] {
                let (l, r) = if swapped { (1.0, x) } else { (x, 1.0) };
                pop.add_value(l, r);
                samp.add_value(l, r);
            }
            assert_eq!(pop.result_value(), 0.0);
            assert_eq!(samp.result_value(), 0.0);
        }

        // `merge_state` delta overflow between finite means (both argument orders, POP & SAMP).
        for swapped in [false, true] {
            let mut front_pop = CovarianceState::<COVAR_POP>::default();
            let mut back_pop = CovarianceState::<COVAR_POP>::default();
            let mut front_samp = CovarianceState::<COVAR_SAMP>::default();
            let mut back_samp = CovarianceState::<COVAR_SAMP>::default();
            for x in [1e308, 1e308] {
                let (l, r) = if swapped { (1.0, x) } else { (x, 1.0) };
                front_pop.add_value(l, r);
                front_samp.add_value(l, r);
            }
            for x in [-7e307, -1.2e308] {
                let (l, r) = if swapped { (1.0, x) } else { (x, 1.0) };
                back_pop.add_value(l, r);
                back_samp.add_value(l, r);
            }
            front_pop.merge_state(&back_pop);
            front_samp.merge_state(&back_samp);
            assert_eq!(front_pop.result_value(), 0.0);
            assert_eq!(front_samp.result_value(), 0.0);
        }

        // True Inf / NaN inputs still propagate NaN in both `add_value` and `merge_state`.
        for non_finite in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let mut seq = CovarianceState::<COVAR_SAMP>::default();
            seq.add_value(0.0, 1.0);
            seq.add_value(non_finite, 1.0);
            assert!(seq.result_value().is_nan());

            let mut lhs = CovarianceState::<COVAR_SAMP>::default();
            lhs.add_value(non_finite, 1.0);
            let mut rhs = CovarianceState::<COVAR_SAMP>::default();
            rhs.add_value(0.0, 1.0);
            lhs.merge_state(&rhs);
            assert!(lhs.result_value().is_nan());
        }
    }
}
