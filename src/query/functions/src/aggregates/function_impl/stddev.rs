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
use databend_common_column::bitmap::Bitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::BlockEntry;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::number::F64;
use databend_common_expression::utils::column_merge_validity;

use super::AggregateRegistration;
use super::adaptors::*;

pub const STD_POP: u8 = 0;
pub const STD_SAMP: u8 = 1;
pub const VAR_POP: u8 = 2;
pub const VAR_SAMP: u8 = 3;

struct StddevBuilder;

impl StddevBuilder {
    fn register(registry: &mut AggregateRegistry) {
        Self::route::<STD_POP>().register(registry);
        Self::route::<STD_SAMP>().register(registry);
        Self::route::<VAR_POP>().register(registry);
        Self::route::<VAR_SAMP>().register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: StddevBuilder::register,
    }
}

impl StddevBuilder {
    fn route<const TYPE: u8>() -> NameRoute {
        let (names, metadata) = match TYPE {
            STD_POP => (&["stddev_pop", "std"][..], Self::STDDEV_POP_METADATA),
            STD_SAMP => (&["stddev_samp", "stddev"][..], Self::STDDEV_SAMP_METADATA),
            VAR_POP => (&["var_pop", "variance_pop"][..], Self::VAR_POP_METADATA),
            VAR_SAMP => (
                &["var_samp", "variance_samp", "variance"][..],
                Self::VAR_SAMP_METADATA,
            ),
            _ => unreachable!(),
        };
        NameRoute::new(names, Self::stddev_arguments(), metadata, NullInput::Filter)
            .then(MergeRoute::unary(false, Self::create_for_type::<TYPE>))
            .then(MergeRoute::unary(true, Self::create_for_type::<TYPE>))
            .then(PlainRoute::unary(Self::create_for_type::<TYPE>))
            .then(IfRoute::unary(Self::create_for_type::<TYPE>))
            .then(StateRoute::unary(Self::create_for_type::<TYPE>))
            .then(DistinctRoute::<true>::unary(Self::create_for_type::<TYPE>))
    }

    fn stddev_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()])
    }

    const STDDEV_POP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates population standard deviation",
            definition: "stddev_pop(expr)",
            example: "select stddev_pop(number) from numbers(10)",
        },
    };

    const STDDEV_SAMP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates sample standard deviation",
            definition: "stddev_samp(expr)",
            example: "select stddev_samp(number) from numbers(10)",
        },
    };

    const VAR_POP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates population variance",
            definition: "var_pop(expr)",
            example: "select var_pop(number) from numbers(10)",
        },
    };

    const VAR_SAMP_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "calculates sample variance",
            definition: "var_samp(expr)",
            example: "select var_samp(number) from numbers(10)",
        },
    };
}

#[derive(BorshSerialize, BorshDeserialize, Default)]
pub struct AggregateStddevState {
    count: u64,
    mean: f64,
    dsquared: f64,
}

impl AggregateStddevState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(Some(24)),
        ])
    }

    #[inline]
    fn add_value(&mut self, value: f64) {
        self.count += 1;
        let mean_differential = (value - self.mean) / self.count as f64;
        let new_mean = self.mean + mean_differential;
        let dsquared_increment = (value - new_mean) * (value - self.mean);
        let new_dsquared = self.dsquared + dsquared_increment;

        self.mean = new_mean;
        self.dsquared = new_dsquared;
    }

    fn add_slice(&mut self, values: &[f64]) {
        let mut count = self.count;
        let mut mean = self.mean;
        let mut dsquared = self.dsquared;
        for &val in values {
            count += 1;
            let delta = val - mean;
            mean += delta / count as f64;
            dsquared += delta * (val - mean);
        }
        self.count = count;
        self.mean = mean;
        self.dsquared = dsquared;
    }

    fn add_i64_slice(&mut self, values: &[i64]) {
        let mut count = self.count;
        let mut mean = self.mean;
        let mut dsquared = self.dsquared;
        for &raw in values {
            let val = raw as f64;
            count += 1;
            let delta = val - mean;
            mean += delta / count as f64;
            dsquared += delta * (val - mean);
        }
        self.count = count;
        self.mean = mean;
        self.dsquared = dsquared;
    }

    fn merge_state(&mut self, rhs: &Self) {
        if self.count == 0 {
            self.count = rhs.count;
            self.mean = rhs.mean;
            self.dsquared = rhs.dsquared;
            return;
        }

        if rhs.count > 0 {
            let count = self.count + rhs.count;
            let mean = (self.count as f64 * self.mean + rhs.count as f64 * rhs.mean) / count as f64;
            let delta = rhs.mean - self.mean;

            self.dsquared = rhs.dsquared
                + self.dsquared
                + delta * delta * rhs.count as f64 * self.count as f64 / count as f64;

            self.mean = mean;
            self.count = count;
        }
    }

    fn result(&self, kind: u8) -> Option<f64> {
        // No effective samples has the same result whether NULLs were filtered
        // by the unary evaluator or by DISTINCT before replay.
        if self.count == 0 || (self.count == 1 && (kind == VAR_SAMP || kind == STD_SAMP)) {
            return None;
        }

        Some(match kind {
            STD_POP => (self.dsquared / self.count as f64).sqrt(),
            STD_SAMP => (self.dsquared / (self.count - 1) as f64).sqrt(),
            VAR_POP => self.dsquared / self.count as f64,
            VAR_SAMP => self.dsquared / (self.count - 1) as f64,
            _ => unreachable!(),
        })
    }
}

struct StddevEval {
    kind: u8,
    input_kind: NumericF64Kind,
    maybe_null: bool,
}

impl StddevEval {
    #[inline]
    fn prepare_column(
        &self,
        entry: &BlockEntry,
        validity: Option<&Bitmap>,
    ) -> (BlockEntry, Option<Bitmap>) {
        if self.maybe_null {
            let validity = column_merge_validity(entry, validity.cloned());
            (
                entry.clone().remove_nullable(),
                Bitmap::map_all_sets_to_none(validity),
            )
        } else {
            (entry.clone(), validity.cloned())
        }
    }
}

impl AggregateEval for StddevEval {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(AggregateStddevState::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let (entry, validity) = self.prepare_column(&input.columns[0], input.validity);
        let state = input.state.get::<AggregateStddevState>();
        if validity.is_none()
            && let BlockEntry::Column(databend_common_expression::Column::Number(
                databend_common_expression::types::NumberColumn::Int64(col),
            )) = &entry
        {
            state.add_i64_slice(col.as_slice());
            return Ok(());
        }
        for_each_numeric_f64_chunk(
            &entry,
            self.input_kind,
            validity.as_ref(),
            |chunk, start| match validity.as_ref() {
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
        let (entry, validity) = self.prepare_column(&input.columns[0], input.validity);
        for_each_numeric_f64_states::<AggregateStddevState>(
            input.states,
            &entry,
            self.input_kind,
            validity.as_ref(),
            |state, val| state.add_value(val),
        )
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let (entry, validity) = self.prepare_column(&input.columns[0], None);
        if validity
            .as_ref()
            .is_some_and(|v| !v.get(input.row).unwrap())
        {
            return Ok(());
        }
        let val = read_numeric_f64_row(&entry, input.row);
        input.state.get::<AggregateStddevState>().add_value(val);
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let binary_builder = input.builders[0].as_binary_mut().unwrap();
        input
            .states
            .try_for_each_state::<AggregateStddevState>(None, |state| {
                BorshSerialize::serialize(state, &mut binary_builder.data)?;
                binary_builder.commit_row();
                Ok(())
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        try_merge_serialized_field::<AggregateStddevState, BinaryType>(input, |state, mut data| {
            let rhs = AggregateStddevState::deserialize_reader(&mut data)?;
            state.merge_state(&rhs);
            Ok(())
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<AggregateStddevState>();
        let rhs = input.rhs.get::<AggregateStddevState>();
        state.merge_state(rhs);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let state = input.state.get::<AggregateStddevState>();
        let mut builder = NullableType::<Float64Type>::downcast_builder(input.builder);
        match state.result(self.kind) {
            Some(value) => builder.push_item(Some(F64::from(value))),
            None => builder.push_item(None),
        }
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<AggregateStddevState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

impl StddevBuilder {
    fn create_for_type<const TYPE: u8>(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        let display_name = build.name();
        let data_type = build.arg_type().clone();
        let Some(input_kind) = NumericF64Kind::from_numeric_type(&data_type) else {
            return Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name, data_type
            )));
        };
        let maybe_null = build.is_nullable_input();
        build.create_eval(
            Float64Type::data_type().wrap_nullable(),
            AggregateStddevState::state_description(),
            StddevEval {
                kind: TYPE,
                input_kind,
                maybe_null,
            },
        )
    }
}
