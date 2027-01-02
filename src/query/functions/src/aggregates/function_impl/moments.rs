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
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::number::F64;

use super::AggregateRegistration;
use super::adaptors::*;

struct MomentsBuilder;

impl MomentsBuilder {
    fn register(registry: &mut AggregateRegistry) {
        NameRoute::new(
            &["skewness", "skew"],
            MomentsBuilder::moments_arguments(),
            MomentsBuilder::SKEWNESS_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::unary(false, Self::create_skewness))
        .then(MergeRoute::unary(true, Self::create_skewness))
        .then(PlainRoute::unary(Self::create_skewness))
        .then(IfRoute::unary(Self::create_skewness))
        .then(StateRoute::unary(Self::create_skewness))
        .then(DistinctRoute::<true>::unary(Self::create_skewness))
        .register(registry);
        NameRoute::new(
            &["kurtosis"],
            MomentsBuilder::moments_arguments(),
            MomentsBuilder::KURTOSIS_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::unary(false, Self::create_kurtosis))
        .then(MergeRoute::unary(true, Self::create_kurtosis))
        .then(PlainRoute::unary(Self::create_kurtosis))
        .then(IfRoute::unary(Self::create_kurtosis))
        .then(StateRoute::unary(Self::create_kurtosis))
        .then(DistinctRoute::<true>::unary(Self::create_kurtosis))
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: MomentsBuilder::register,
    }
}

impl MomentsBuilder {
    fn moments_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()])
    }

    const SKEWNESS_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates skewness",
            definition: "skewness(expr)",
            example: "select skewness(number) from numbers(10)",
        },
    };

    const KURTOSIS_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates kurtosis",
            definition: "kurtosis(expr)",
            example: "select kurtosis(number) from numbers(10)",
        },
    };
}

#[derive(Default, BorshSerialize, BorshDeserialize)]
pub struct AggregateSkewnessState {
    n: u64,
    sum: F64,
    sum_sqr: F64,
    sum_cub: F64,
}

impl AggregateSkewnessState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(Some(32)),
        ])
    }

    #[inline]
    fn add_value(&mut self, value: f64) {
        self.n += 1;
        self.sum += value;
        self.sum_sqr += value.powi(2);
        self.sum_cub += value.powi(3);
    }

    fn merge_state(&mut self, rhs: &Self) {
        if rhs.n == 0 {
            return;
        }
        self.n += rhs.n;
        self.sum += rhs.sum;
        self.sum_sqr += rhs.sum_sqr;
        self.sum_cub += rhs.sum_cub;
    }

    fn result_value(&self) -> F64 {
        if self.n <= 2 {
            return F64::from(0_f64);
        }

        let (n, sum, sum_sqr, sum_cub) = (self.n as f64, *self.sum, *self.sum_sqr, *self.sum_cub);
        let temp = 1.0 / n;
        let div = (temp * (sum_sqr - sum * sum * temp)).powi(3).sqrt();
        if div == 0.0 {
            return F64::from(0_f64);
        }
        let temp1 = (n * (n - 1.0)).sqrt() / (n - 2.0);
        let value =
            temp1 * temp * (sum_cub - 3.0 * sum_sqr * sum * temp + 2.0 * sum.powi(3) * temp * temp)
                / div;

        F64::from(if value.is_finite() { value } else { f64::NAN })
    }
}

#[derive(Default, BorshSerialize, BorshDeserialize)]
pub struct AggregateKurtosisState {
    n: u64,
    sum: F64,
    sum_sqr: F64,
    sum_cub: F64,
    sum_four: F64,
}

impl AggregateKurtosisState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(Some(40)),
        ])
    }

    #[inline]
    fn add_value(&mut self, value: f64) {
        self.n += 1;
        self.sum += value;
        self.sum_sqr += value.powi(2);
        self.sum_cub += value.powi(3);
        self.sum_four += value.powi(4);
    }

    fn merge_state(&mut self, rhs: &Self) {
        if rhs.n == 0 {
            return;
        }
        self.n += rhs.n;
        self.sum += rhs.sum;
        self.sum_sqr += rhs.sum_sqr;
        self.sum_cub += rhs.sum_cub;
        self.sum_four += rhs.sum_four;
    }

    fn result_value(&self) -> F64 {
        if self.n <= 3 {
            return F64::from(0_f64);
        }

        let (n, sum, sum_sqr, sum_cub, sum_four) = (
            self.n as f64,
            *self.sum,
            *self.sum_sqr,
            *self.sum_cub,
            *self.sum_four,
        );

        let temp = 1.0 / n;
        if sum_sqr - sum * sum * temp == 0.0 {
            return F64::from(0_f64);
        }
        let m4 = temp
            * (sum_four - 4.0 * sum_cub * sum * temp + 6.0 * sum_sqr * sum * sum * temp * temp
                - 3.0 * sum.powi(4) * temp.powi(3));
        let m2 = temp * (sum_sqr - sum * sum * temp);
        if m2 <= 0.0 || (n - 2.0) * (n - 3.0) == 0.0 {
            return F64::from(0_f64);
        }
        let value =
            (n - 1.0) * ((n + 1.0) * m4 / (m2 * m2) - 3.0 * (n - 1.0)) / ((n - 2.0) * (n - 3.0));

        F64::from(if value.is_finite() { value } else { f64::NAN })
    }
}

trait MomentState: Send + Default + BorshSerialize + BorshDeserialize + 'static {
    fn state_description() -> AggregateStateDescription;
    fn add_value(&mut self, value: f64);
    fn add_slice(&mut self, values: &[f64]);
    fn add_i64_slice(&mut self, values: &[i64]);
    fn merge_state(&mut self, rhs: &Self);
    fn result_value(&self) -> F64;
}

impl MomentState for AggregateSkewnessState {
    fn state_description() -> AggregateStateDescription {
        AggregateSkewnessState::state_description()
    }
    #[inline]
    fn add_value(&mut self, value: f64) {
        AggregateSkewnessState::add_value(self, value);
    }
    fn add_slice(&mut self, values: &[f64]) {
        let mut sum = *self.sum;
        let mut sum_sqr = *self.sum_sqr;
        let mut sum_cub = *self.sum_cub;
        for &v in values {
            let v2 = v * v;
            sum += v;
            sum_sqr += v2;
            sum_cub += v2 * v;
        }
        self.n += values.len() as u64;
        self.sum = F64::from(sum);
        self.sum_sqr = F64::from(sum_sqr);
        self.sum_cub = F64::from(sum_cub);
    }
    fn add_i64_slice(&mut self, values: &[i64]) {
        let mut sum = *self.sum;
        let mut sum_sqr = *self.sum_sqr;
        let mut sum_cub = *self.sum_cub;
        for &raw in values {
            let v = raw as f64;
            let v2 = v * v;
            sum += v;
            sum_sqr += v2;
            sum_cub += v2 * v;
        }
        self.n += values.len() as u64;
        self.sum = F64::from(sum);
        self.sum_sqr = F64::from(sum_sqr);
        self.sum_cub = F64::from(sum_cub);
    }
    fn merge_state(&mut self, rhs: &Self) {
        AggregateSkewnessState::merge_state(self, rhs);
    }
    fn result_value(&self) -> F64 {
        AggregateSkewnessState::result_value(self)
    }
}

impl MomentState for AggregateKurtosisState {
    fn state_description() -> AggregateStateDescription {
        AggregateKurtosisState::state_description()
    }
    #[inline]
    fn add_value(&mut self, value: f64) {
        AggregateKurtosisState::add_value(self, value);
    }
    fn add_slice(&mut self, values: &[f64]) {
        let mut sum = *self.sum;
        let mut sum_sqr = *self.sum_sqr;
        let mut sum_cub = *self.sum_cub;
        let mut sum_four = *self.sum_four;
        for &v in values {
            let v2 = v * v;
            sum += v;
            sum_sqr += v2;
            sum_cub += v2 * v;
            sum_four += v2 * v2;
        }
        self.n += values.len() as u64;
        self.sum = F64::from(sum);
        self.sum_sqr = F64::from(sum_sqr);
        self.sum_cub = F64::from(sum_cub);
        self.sum_four = F64::from(sum_four);
    }
    fn add_i64_slice(&mut self, values: &[i64]) {
        let mut sum = *self.sum;
        let mut sum_sqr = *self.sum_sqr;
        let mut sum_cub = *self.sum_cub;
        let mut sum_four = *self.sum_four;
        for &raw in values {
            let v = raw as f64;
            let v2 = v * v;
            sum += v;
            sum_sqr += v2;
            sum_cub += v2 * v;
            sum_four += v2 * v2;
        }
        self.n += values.len() as u64;
        self.sum = F64::from(sum);
        self.sum_sqr = F64::from(sum_sqr);
        self.sum_cub = F64::from(sum_cub);
        self.sum_four = F64::from(sum_four);
    }
    fn merge_state(&mut self, rhs: &Self) {
        AggregateKurtosisState::merge_state(self, rhs);
    }
    fn result_value(&self) -> F64 {
        AggregateKurtosisState::result_value(self)
    }
}

struct MomentEval<S: MomentState> {
    input_kind: NumericF64Kind,
    _p: PhantomData<fn(S)>,
}

impl<S: MomentState> AggregateEval for MomentEval<S> {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(S::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let state = input.state.get::<S>();
        if input.validity.is_none()
            && let databend_common_expression::BlockEntry::Column(
                databend_common_expression::Column::Number(
                    databend_common_expression::types::NumberColumn::Int64(col),
                ),
            ) = &input.columns[0]
        {
            state.add_i64_slice(col.as_slice());
            return Ok(());
        }
        for_each_numeric_f64_chunk(
            &input.columns[0],
            self.input_kind,
            input.validity,
            |chunk, start| match input.validity {
                Some(v) => {
                    for (offset, &val) in chunk.iter().enumerate() {
                        if v.get_bit(start + offset) {
                            state.add_value(val);
                        }
                    }
                }
                None => state.add_slice(chunk),
            },
        );
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        for_each_numeric_f64_states::<S>(
            input.states,
            &input.columns[0],
            self.input_kind,
            input.validity,
            |state, val| state.add_value(val),
        )
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let val = read_numeric_f64_row(&input.columns[0], input.row);
        input.state.get::<S>().add_value(val);
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let binary_builder = input.builders[0].as_binary_mut().unwrap();
        input.states.try_for_each_state::<S>(None, |state| {
            BorshSerialize::serialize(state, &mut binary_builder.data)?;
            binary_builder.commit_row();
            Ok(())
        })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        try_merge_serialized_field::<S, BinaryType>(input, |state, mut data| {
            let rhs = S::deserialize_reader(&mut data)?;
            state.merge_state(&rhs);
            Ok(())
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<S>();
        let rhs = input.rhs.get::<S>();
        state.merge_state(rhs);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let state = input.state.get::<S>();
        let mut builder = Float64Type::downcast_builder(input.builder);
        builder.push_item(state.result_value());
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<S>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

impl MomentsBuilder {
    fn create_skewness(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        Self::create_instance::<AggregateSkewnessState>(build)
    }

    fn create_kurtosis(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        Self::create_instance::<AggregateKurtosisState>(build)
    }

    fn create_instance<S: MomentState>(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        let display_name = build.name().to_string();
        let data_type = build.arg_type().clone();
        let Some(input_kind) = NumericF64Kind::from_numeric_type(&data_type) else {
            return Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name, data_type
            )));
        };
        build.create_eval_or_null(
            Float64Type::data_type().wrap_nullable(),
            S::state_description(),
            MomentEval::<S> {
                input_kind,
                _p: PhantomData,
            },
        )
    }
}
