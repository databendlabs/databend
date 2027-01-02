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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::ArrayType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::array::ArrayColumnBuilderMut;
use databend_common_expression::types::decimal::Decimal;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::F64;
use databend_common_expression::with_decimal_mapped_type;
use num_bigint::BigInt;
use num_bigint::BigUint;
use num_traits::One;

use super::super::common::get_levels;
use super::AggregateRegistration;
use super::adaptors::*;

struct QuantileContBuilder;

impl QuantileContBuilder {
    fn register(registry: &mut AggregateRegistry) {
        NameRoute::new(
            &["quantile_cont"],
            QuantileContBuilder::quantile_cont_arguments(),
            QuantileContBuilder::QUANTILE_CONT_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::unary(false, Self::create))
        .then(MergeRoute::unary(true, Self::create))
        .then(PlainRoute::unary(Self::create))
        .then(IfRoute::unary(Self::create))
        .then(StateRoute::unary(Self::create))
        .then(DistinctRoute::<true>::unary(Self::create))
        .register(registry);
        NameRoute::new(
            &["median"],
            QuantileContBuilder::quantile_cont_arguments(),
            QuantileContBuilder::MEDIAN_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::unary(false, Self::create_median))
        .then(MergeRoute::unary(true, Self::create_median))
        .then(PlainRoute::unary(Self::create_median))
        .then(IfRoute::unary(Self::create_median))
        .then(StateRoute::unary(Self::create_median))
        .then(DistinctRoute::<true>::unary(Self::create_median))
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: QuantileContBuilder::register,
    }
}

impl QuantileContBuilder {
    fn create_median(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        if !build.params().is_empty() {
            return Err(ErrorCode::BadArguments(format!(
                "{} expects no parameters",
                build.name()
            )));
        }
        Self::create(build)
    }

    fn quantile_cont_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()])
    }

    const QUANTILE_CONT_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns a continuous quantile value",
            definition: "quantile_cont(level)(expr)",
            example: "select quantile_cont(0.5)(number) from numbers(10)",
        },
    };

    const MEDIAN_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns the median input value",
            definition: "median(expr)",
            example: "select median(number) from numbers(10)",
        },
    };
}

pub struct QuantileContData {
    levels: Vec<f64>,
}

#[derive(Default)]
pub struct AggregateNumberQuantileContState {
    value: Vec<F64>,
}

impl AggregateNumberQuantileContState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(DataType::Array(Box::new(Float64Type::data_type()))),
        ])
        .with_manual_drop(true)
    }

    fn compute_result(&mut self, whole: usize, frac: f64, value_len: usize) -> f64 {
        self.value.select_nth_unstable(whole);
        let value = self.value.get(whole).unwrap().0;
        let value1 = if whole + 1 >= value_len {
            value
        } else {
            self.value.select_nth_unstable(whole + 1);
            self.value.get(whole + 1).unwrap().0
        };

        value + (value1 - value) * frac
    }

    fn merge_owned_state(&mut self, rhs: &mut Self) {
        self.value.append(&mut rhs.value);
    }

    fn serialize_state(&self, builder: &mut ColumnBuilder) -> Result<()> {
        let mut builder = ArrayType::<Float64Type>::downcast_builder(builder);
        for value in &self.value {
            builder.put_item(value.0.into());
        }
        builder.commit_row();
        Ok(())
    }

    fn merge_serialized_state(&mut self, value: ScalarRef<'_>) -> Result<()> {
        let ScalarRef::Array(values) = value else {
            unreachable!()
        };
        let values = Float64Type::try_downcast_column(&values).unwrap();
        self.value.extend(Float64Type::iter_column(&values));
        Ok(())
    }

    fn merge_result_array(
        &mut self,
        mut builder: ArrayColumnBuilderMut<'_, Float64Type>,
        function_info: &QuantileContData,
    ) -> Result<()> {
        let value_len = self.value.len();
        for level in &function_info.levels {
            let (frac, whole) = libm::modf((value_len - 1) as f64 * (*level));
            let whole = whole as usize;
            if whole >= value_len {
                builder.push_default();
            } else {
                let value = self.compute_result(whole, frac, value_len);
                builder.put_item(value.into());
            }
        }
        builder.commit_row();
        Ok(())
    }

    fn merge_result_scalar(
        &mut self,
        mut builder: <Float64Type as ValueType>::ColumnBuilderMut<'_>,
        function_info: &QuantileContData,
    ) -> Result<()> {
        let value_len = self.value.len();
        let (frac, whole) = libm::modf((value_len - 1) as f64 * function_info.levels[0]);
        let whole = whole as usize;
        if whole >= value_len {
            builder.push_default();
        } else {
            let value = self.compute_result(whole, frac, value_len);
            builder.push_item(value.into());
        }
        Ok(())
    }
}

struct NumberQuantileContEval {
    input_kind: NumericF64Kind,
    data: QuantileContData,
    is_array: bool,
}

impl AggregateEval for NumberQuantileContEval {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(AggregateNumberQuantileContState::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let state = input.state.get::<AggregateNumberQuantileContState>();
        let reserve = match input.validity {
            Some(v) => v.true_count(),
            None => input.columns[0].len(),
        };
        state.value.reserve(reserve);
        for_each_numeric_f64_chunk(
            &input.columns[0],
            self.input_kind,
            input.validity,
            |chunk, start| match input.validity {
                Some(v) => {
                    for (offset, &val) in chunk.iter().enumerate() {
                        if v.get_bit(start + offset) {
                            state.value.push(F64::from(val));
                        }
                    }
                }
                None => {
                    // SAFETY: `F64` (`OrderedFloat<f64>`) is `#[repr(transparent)]` over `f64`.
                    let f64_slice = unsafe {
                        std::slice::from_raw_parts(chunk.as_ptr().cast::<F64>(), chunk.len())
                    };
                    state.value.extend_from_slice(f64_slice);
                }
            },
        );
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        for_each_numeric_f64_states::<AggregateNumberQuantileContState>(
            input.states,
            &input.columns[0],
            self.input_kind,
            input.validity,
            |state, val| state.value.push(F64::from(val)),
        )
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let val = read_numeric_f64_row(&input.columns[0], input.row);
        input
            .state
            .get::<AggregateNumberQuantileContState>()
            .value
            .push(F64::from(val));
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let builder = &mut input.builders[0];
        input
            .states
            .try_for_each_state::<AggregateNumberQuantileContState>(None, |state| {
                state.serialize_state(builder)
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        input.try_for_each_state::<AggregateNumberQuantileContState>(|state, row| {
            state.merge_serialized_state(super::serialized_scalar_at(input.state, row, 0))
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<AggregateNumberQuantileContState>();
        let rhs = input.rhs.get::<AggregateNumberQuantileContState>();
        state.merge_owned_state(rhs);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let state = input.state.get::<AggregateNumberQuantileContState>();
        if self.is_array {
            let builder = ArrayType::<Float64Type>::downcast_builder(input.builder);
            state.merge_result_array(builder, &self.data)
        } else {
            let builder = Float64Type::downcast_builder(input.builder);
            state.merge_result_scalar(builder, &self.data)
        }
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<AggregateNumberQuantileContState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

pub struct AggregateDecimalQuantileContState<T: ValueType> {
    value: Vec<T::Scalar>,
}

impl<T> Default for AggregateDecimalQuantileContState<T>
where T: ValueType
{
    fn default() -> Self {
        Self { value: vec![] }
    }
}

impl<T> AggregateDecimalQuantileContState<T>
where
    T: ValueType,
    T::Scalar: Decimal,
{
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            // Persist raw decimal integers with v1's storage-kind metadata;
            // the result's precision/scale still comes from the call.
            StateSerdeItem::DataType(DataType::Array(Box::new(DataType::Decimal(
                T::Scalar::default_decimal_size(),
            )))),
        ])
        .with_manual_drop(true)
    }

    fn compute_result(&mut self, whole: usize, frac: f64, value_len: usize) -> Result<T::Scalar> {
        self.value.select_nth_unstable(whole);
        let value = *self.value.get(whole).unwrap();
        let value1 = if whole + 1 >= value_len {
            value
        } else {
            self.value.select_nth_unstable(whole + 1);
            *self.value.get(whole + 1).unwrap()
        };

        interpolate_decimal(value, value1, frac)
            .ok_or_else(|| ErrorCode::Overflow("Decimal overflow when interpolate"))
    }

    fn merge_state(&mut self, rhs: &Self) {
        self.value.extend(
            rhs.value
                .iter()
                .map(|value| T::to_owned_scalar(T::to_scalar_ref(value))),
        );
    }

    fn merge_owned_state(&mut self, rhs: &mut Self) {
        self.value.append(&mut rhs.value);
    }

    fn serialize_state(&self, builder: &mut ColumnBuilder) -> Result<()> {
        let mut builder = ArrayType::<T>::downcast_builder(builder);
        for value in &self.value {
            builder.put_item(T::to_scalar_ref(value));
        }
        builder.commit_row();
        Ok(())
    }

    fn merge_serialized_state(&mut self, value: ScalarRef<'_>) -> Result<()> {
        let ScalarRef::Array(values) = value else {
            unreachable!()
        };
        let values = T::try_downcast_column(&values).unwrap();
        self.value
            .extend(T::iter_column(&values).map(T::to_owned_scalar));
        Ok(())
    }
}

/// Returns `lower + (upper - lower) * frac` on decimal coefficients, rounded
/// half away from zero to the input scale. `frac` is decoded to its exact
/// binary value `mantissa * 2^exponent`, so the interpolation is exact before
/// the single final rounding, and `upper - lower` is never materialized in the
/// storage width, where it may overflow (e.g. `-max` to `max` in Decimal128).
fn interpolate_decimal<D: Decimal>(lower: D, upper: D, frac: f64) -> Option<D> {
    if frac == 0.0 || lower == upper {
        return Some(lower);
    }
    let (mantissa, exponent, _) = num_traits::Float::integer_decode(frac);
    // `frac` comes from `modf` on a non-negative finite position, so it is in
    // (0, 1) here and its binary exponent is negative.
    debug_assert!((0.0..1.0).contains(&frac) && exponent < 0);
    let shift = exponent.unsigned_abs() as usize;
    let lower = decimal_to_bigint(lower);
    let upper = decimal_to_bigint(upper);
    let numerator = (&lower << shift) + (upper - &lower) * mantissa;
    let (sign, magnitude) = numerator.into_parts();
    let magnitude = (magnitude + (BigUint::one() << (shift - 1))) >> shift;
    D::from_bigint(BigInt::from_biguint(sign, magnitude))
}

fn decimal_to_bigint<D: Decimal>(value: D) -> BigInt {
    BigInt::from_signed_bytes_le(&value.as_decimal::<i256>().to_le_bytes())
}

impl<T> UnaryState<T, ArrayType<T>> for AggregateDecimalQuantileContState<T>
where
    T: ValueType,
    T::Scalar: Decimal,
{
    type FunctionInfo = QuantileContData;

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: T::ScalarRef<'_>, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.value.push(T::to_owned_scalar(value));
        Ok(())
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.merge_state(rhs);
        Ok(())
    }

    fn merge_owned(&mut self, rhs: &mut Self) -> Result<()> {
        self.merge_owned_state(rhs);
        Ok(())
    }

    fn merge_result(
        &mut self,
        mut builder: ArrayColumnBuilderMut<'_, T>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value_len = self.value.len();
        for level in &function_info.levels {
            let (frac, whole) = libm::modf((value_len - 1) as f64 * (*level));
            let whole = whole as usize;
            if whole >= value_len {
                builder.push_default();
            } else {
                let value = self.compute_result(whole, frac, value_len)?;
                builder.put_item(T::to_scalar_ref(&value));
            }
        }
        builder.commit_row();
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.serialize_state(builder)
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.merge_serialized_state(value)
    }
}

impl<T> UnaryState<T, T> for AggregateDecimalQuantileContState<T>
where
    T: ValueType,
    T::Scalar: Decimal,
{
    type FunctionInfo = QuantileContData;

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: T::ScalarRef<'_>, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.value.push(T::to_owned_scalar(value));
        Ok(())
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.merge_state(rhs);
        Ok(())
    }

    fn merge_owned(&mut self, rhs: &mut Self) -> Result<()> {
        self.merge_owned_state(rhs);
        Ok(())
    }

    fn merge_result(
        &mut self,
        mut builder: T::ColumnBuilderMut<'_>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value_len = self.value.len();
        let (frac, whole) = libm::modf((value_len - 1) as f64 * function_info.levels[0]);
        let whole = whole as usize;
        if whole >= value_len {
            builder.push_default();
        } else {
            let value = self.compute_result(whole, frac, value_len)?;
            builder.push_item(T::to_scalar_ref(&value));
        }
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.serialize_state(builder)
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        self.merge_serialized_state(value)
    }
}

impl QuantileContBuilder {
    fn create(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        let data_type = build.arg_type().clone();
        let display_name = build.name().to_string();
        let levels = get_levels(build.params())?;

        if let Some(input_kind) = NumericF64Kind::from_number_type(&data_type) {
            let is_array = levels.len() > 1;
            let return_type = if is_array {
                DataType::Array(Box::new(Float64Type::data_type()))
            } else {
                Float64Type::data_type()
            };
            return build.create_eval_or_null(
                return_type.wrap_nullable(),
                AggregateNumberQuantileContState::state_description(),
                NumberQuantileContEval {
                    input_kind,
                    data: QuantileContData { levels },
                    is_array,
                },
            );
        }

        match &data_type {
            DataType::Decimal(size) => {
                with_decimal_mapped_type!(|DECIMAL| match size.data_kind() {
                    DecimalDataKind::DECIMAL => {
                        let data_type = DataType::Decimal(*size);
                        if levels.len() > 1 {
                            Self::create_decimal_typed::<
                                DecimalType<DECIMAL>,
                                ArrayType<DecimalType<DECIMAL>>,
                            >(
                                build, DataType::Array(Box::new(data_type)), levels
                            )
                        } else {
                            Self::create_decimal_typed::<DecimalType<DECIMAL>, DecimalType<DECIMAL>>(
                                build, data_type, levels,
                            )
                        }
                    }
                })
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name, data_type
            ))),
        }
    }

    fn create_decimal_typed<I, R>(
        build: UnaryBuildContext<'_>,
        return_type: DataType,
        levels: Vec<f64>,
    ) -> Result<AggregateCallRef>
    where
        I: AccessType + ValueType,
        I::Scalar: Decimal,
        R: ValueType,
        AggregateDecimalQuantileContState<I>: UnaryState<I, R, FunctionInfo = QuantileContData>,
    {
        Self::create_typed::<I, R, AggregateDecimalQuantileContState<I>>(
            build,
            AggregateDecimalQuantileContState::<I>::state_description(),
            return_type,
            levels,
        )
    }

    fn create_typed<I, R, S>(
        build: UnaryBuildContext<'_>,
        state: AggregateStateDescription,
        return_type: DataType,
        levels: Vec<f64>,
    ) -> Result<AggregateCallRef>
    where
        I: AccessType + ValueType,
        R: ValueType,
        S: UnaryState<I, R, FunctionInfo = QuantileContData>,
    {
        build.create_unary_or_null::<S, I, R>(
            return_type.wrap_nullable(),
            state,
            QuantileContData { levels },
        )
    }
}
