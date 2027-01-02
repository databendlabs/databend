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

use borsh::BorshDeserialize;
use borsh::BorshSerialize;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::ArrayType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::ValueType;

use super::super::common::get_levels;
use super::AggregateRegistration;
use super::adaptors::*;
use super::quantile_tdigest::QuantileTDigestState;

struct QuantileTDigestWeightedBuilder;

impl QuantileTDigestWeightedBuilder {
    fn register(registry: &mut AggregateRegistry) {
        NameRoute::new(
            &["quantile_tdigest_weighted"],
            QuantileTDigestWeightedBuilder::quantile_tdigest_weighted_arguments(),
            QuantileTDigestWeightedBuilder::QUANTILE_TDIGEST_WEIGHTED_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::multi_arg(false, Self::create))
        .then(MergeRoute::multi_arg(true, Self::create))
        .then(PlainRoute::multi_arg(Self::create))
        .then(IfRoute::multi_arg(Self::create))
        .then(StateRoute::multi_arg(Self::create))
        .then(DistinctRoute::<true>::multi_arg(Self::create))
        .register(registry);
        NameRoute::new(
            &["median_tdigest_weighted"],
            QuantileTDigestWeightedBuilder::quantile_tdigest_weighted_arguments(),
            QuantileTDigestWeightedBuilder::MEDIAN_TDIGEST_WEIGHTED_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::multi_arg(false, Self::create_median))
        .then(MergeRoute::multi_arg(true, Self::create_median))
        .then(PlainRoute::multi_arg(Self::create_median))
        .then(IfRoute::multi_arg(Self::create_median))
        .then(StateRoute::multi_arg(Self::create_median))
        .then(DistinctRoute::<true>::multi_arg(Self::create_median))
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: QuantileTDigestWeightedBuilder::register,
    }
}

impl QuantileTDigestWeightedBuilder {
    fn create_median(build: MultiArgBuildContext<'_>) -> Result<AggregateCallRef> {
        if !build.params().is_empty() {
            return Err(ErrorCode::BadArguments(format!(
                "{} expects no parameters",
                build.name()
            )));
        }
        Self::create(build)
    }

    fn quantile_tdigest_weighted_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![
            ArgumentPattern::any_number(),
            ArgumentPattern::any_number(),
        ])
    }

    const QUANTILE_TDIGEST_WEIGHTED_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns an approximate weighted quantile value using t-digest",
            definition: "quantile_tdigest_weighted(level)(expr, weight)",
            example: "select quantile_tdigest_weighted(0.5)(number, weight) from t",
        },
    };

    const MEDIAN_TDIGEST_WEIGHTED_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns the approximate weighted median input value using t-digest",
            definition: "median_tdigest_weighted(expr, weight)",
            example: "select median_tdigest_weighted(number, weight) from t",
        },
    };
}

pub struct QuantileTDigestWeightedData {
    levels: Vec<f64>,
}

struct QuantileTDigestWeightedEval {
    value_kind: NumericF64Kind,
    weight_kind: UnsignedU64Kind,
    data: QuantileTDigestWeightedData,
    is_array: bool,
}

impl AggregateEval for QuantileTDigestWeightedEval {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(QuantileTDigestState::new);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let state = input.state.get::<QuantileTDigestState>();
        for_each_numeric_f64_u64_pair(
            &input.columns[0],
            self.value_kind,
            &input.columns[1],
            self.weight_kind,
            input.validity,
            |value, weight| state.add_weighted_value(value, weight),
        );
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        for_each_numeric_f64_u64_pair_states::<QuantileTDigestState>(
            input.states,
            &input.columns[0],
            self.value_kind,
            &input.columns[1],
            self.weight_kind,
            input.validity,
            |state, value, weight| state.add_weighted_value(value, weight),
        )
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let value = read_numeric_f64_row(&input.columns[0], input.row);
        let weight = read_unsigned_u64_row(&input.columns[1], input.row);
        input
            .state
            .get::<QuantileTDigestState>()
            .add_weighted_value(value, weight);
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let binary_builder = input.builders[0].as_binary_mut().unwrap();
        input
            .states
            .try_for_each_state::<QuantileTDigestState>(None, |state| {
                BorshSerialize::serialize(state, &mut binary_builder.data)?;
                binary_builder.commit_row();
                Ok(())
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        try_merge_serialized_field::<QuantileTDigestState, BinaryType>(input, |state, mut data| {
            let mut rhs = QuantileTDigestState::deserialize_reader(&mut data)?;
            state.merge_state(&mut rhs)
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<QuantileTDigestState>();
        let rhs = input.rhs.get::<QuantileTDigestState>();
        let mut rhs = rhs.clone_for_merge();
        state.merge_state(&mut rhs)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let state = input.state.get::<QuantileTDigestState>();
        if self.is_array {
            let mut builder = ArrayType::<Float64Type>::downcast_builder(input.builder);
            for level in &self.data.levels {
                builder.put_item(state.quantile(*level).into());
            }
            builder.commit_row();
        } else {
            let mut builder = Float64Type::downcast_builder(input.builder);
            builder.push_item(state.quantile(self.data.levels[0]).into());
        }
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<QuantileTDigestState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

impl QuantileTDigestWeightedBuilder {
    fn create(build: MultiArgBuildContext<'_>) -> Result<AggregateCallRef> {
        let value_type = build.args_type()[0].clone();
        let weight_type = build.args_type()[1].clone();
        let display_name = build.name().to_string();
        let levels = get_levels(build.params())?;

        let Some(value_kind) = NumericF64Kind::from_number_type(&value_type) else {
            return Err(ErrorCode::BadDataValueType(format!(
                "{} just support numeric type, but got '{:?}'",
                display_name, value_type
            )));
        };
        let Some(weight_kind) = UnsignedU64Kind::from_unsigned_type(&weight_type) else {
            return Err(ErrorCode::BadDataValueType(format!(
                "weight just support unsigned integer type, but got '{:?}'",
                weight_type
            )));
        };

        let is_array = levels.len() > 1;
        let return_type = if is_array {
            DataType::Array(Box::new(Float64Type::data_type()))
        } else {
            Float64Type::data_type()
        };
        build.create_multi_arg_or_null(
            return_type.wrap_nullable(),
            QuantileTDigestState::state_description(),
            QuantileTDigestWeightedEval {
                value_kind,
                weight_kind,
                data: QuantileTDigestWeightedData { levels },
                is_array,
            },
        )
    }
}
