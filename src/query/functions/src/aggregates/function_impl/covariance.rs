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
pub struct CovarianceState {
    count: u64,
    co_moments: f64,
    left_mean: f64,
    right_mean: f64,
}

// Source: "Numerically Stable, Single-Pass, Parallel Statistics Algorithms"
// (J. Bennett et al., Sandia National Laboratories,
// 2009 IEEE International Conference on Cluster Computing)
impl CovarianceState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(None),
        ])
    }

    #[inline]
    fn add_value(&mut self, left: f64, right: f64) {
        let left_delta = left - self.left_mean;
        let right_delta = right - self.right_mean;

        self.count += 1;
        let new_left_mean = self.left_mean + left_delta / self.count as f64;
        let new_right_mean = self.right_mean + right_delta / self.count as f64;

        self.co_moments += (left - new_left_mean) * (right - self.right_mean);
        self.left_mean = new_left_mean;
        self.right_mean = new_right_mean;
    }

    fn merge_state(&mut self, rhs: &Self) {
        let total = self.count + rhs.count;
        if total == 0 {
            return;
        }

        let factor = self.count as f64 * rhs.count as f64 / total as f64;
        let left_delta = self.left_mean - rhs.left_mean;
        let right_delta = self.right_mean - rhs.right_mean;

        self.co_moments += rhs.co_moments + left_delta * right_delta * factor;

        if large_and_comparable(self.count, rhs.count) {
            self.left_mean = (self.left_sum() + rhs.left_sum()) / total as f64;
            self.right_mean = (self.right_sum() + rhs.right_sum()) / total as f64;
        } else {
            self.left_mean = rhs.left_mean + left_delta * self.count as f64 / total as f64;
            self.right_mean = rhs.right_mean + right_delta * self.count as f64 / total as f64;
        }

        self.count = total;
    }

    fn left_sum(&self) -> f64 {
        self.count as f64 * self.left_mean
    }

    fn right_sum(&self) -> f64 {
        self.count as f64 * self.right_mean
    }

    fn result_value(&self, kind: u8) -> f64 {
        match kind {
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
    fn create<const TYPE: u8>(build: MultiArgBuildContext<'_>) -> Result<AggregateCallRef> {
        let left_type = build.args_type()[0].clone();
        let right_type = build.args_type()[1].clone();
        let display_name = build.name().to_string();

        let (Some(left_kind), Some(right_kind)) = (
            NumericF64Kind::from_number_type(&left_type),
            NumericF64Kind::from_number_type(&right_type),
        ) else {
            return Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name,
                [left_type, right_type]
            )));
        };

        let eval = CovarianceEval {
            kind: TYPE,
            left_kind,
            right_kind,
        };
        build.create_multi_arg_or_null(
            Float64Type::data_type().wrap_nullable(),
            CovarianceState::state_description(),
            eval,
        )
    }
}

struct CovarianceEval {
    kind: u8,
    left_kind: NumericF64Kind,
    right_kind: NumericF64Kind,
}

impl AggregateEval for CovarianceEval {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(CovarianceState::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let state = input.state.get::<CovarianceState>();
        for_each_numeric_f64_pair(
            &input.columns[0],
            self.left_kind,
            &input.columns[1],
            self.right_kind,
            input.validity,
            |left, right| state.add_value(left, right),
        );
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        for_each_numeric_f64_pair_states::<CovarianceState>(
            input.states,
            &input.columns[0],
            self.left_kind,
            &input.columns[1],
            self.right_kind,
            input.validity,
            |state, left, right| state.add_value(left, right),
        )
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let left = read_numeric_f64_row(&input.columns[0], input.row);
        let right = read_numeric_f64_row(&input.columns[1], input.row);
        input.state.get::<CovarianceState>().add_value(left, right);
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let binary_builder = input.builders[0].as_binary_mut().unwrap();
        input
            .states
            .try_for_each_state::<CovarianceState>(None, |state| {
                BorshSerialize::serialize(state, &mut binary_builder.data)?;
                binary_builder.commit_row();
                Ok(())
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        try_merge_serialized_field::<CovarianceState, BinaryType>(input, |state, mut data| {
            let rhs = CovarianceState::deserialize_reader(&mut data)?;
            state.merge_state(&rhs);
            Ok(())
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<CovarianceState>();
        let rhs = input.rhs.get::<CovarianceState>();
        state.merge_state(rhs);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let state = input.state.get::<CovarianceState>();
        let mut builder = Float64Type::downcast_builder(input.builder);
        builder.push_item(F64::from(state.result_value(self.kind)));
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<CovarianceState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}
