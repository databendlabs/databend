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
use databend_common_expression::ProjectedBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate::DenseGroupPlaces;
use databend_common_expression::aggregate::MAX_DENSE_GROUPS;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::ValueType;
use databend_common_expression::utils::column_merge_validity;

use super::AggregateRegistration;
use super::adaptors::*;
use super::uniq::UniqBuilder;

#[derive(Default)]
pub struct CountState {
    count: u64,
}

pub struct CountEval {
    has_argument: bool,
}

struct CountBuilder;

impl CountBuilder {
    fn legacy_signatures(_params: &[Scalar], state_type: &DataType) -> Vec<Vec<DataType>> {
        match state_type {
            DataType::Tuple(fields)
                if matches!(
                    fields.first(),
                    Some(DataType::Number(NumberDataType::UInt64))
                ) =>
            {
                vec![vec![UInt64Type::data_type()]]
            }
            _ => Vec::new(),
        }
    }

    fn register(registry: &mut AggregateRegistry) {
        let state_arguments =
            ArgumentsPattern::variadic(vec![], ArgumentPattern::any(), 0, Some(32));
        NameRoute::new(
            &["count"],
            Self::count_arguments(),
            Self::COUNT_METADATA,
            NullInput::Filter,
        )
        .with_distinct_target("count_distinct")
        .then(
            MergeRoute::new(false, Self::create)
                .with_legacy_signature_resolver(Self::legacy_signatures),
        )
        .then(
            MergeRoute::new(true, Self::create)
                .with_legacy_signature_resolver(Self::legacy_signatures),
        )
        .then(PlainRoute::new(Self::create))
        .then(IfRoute::direct(Self::create).with_metadata(Self::COUNT_IF_METADATA))
        .then(
            StateRoute::direct(Self::create)
                .with_arguments(state_arguments)
                .with_metadata(Self::COUNT_STATE_METADATA),
        )
        .register(registry);
        NameRoute::new(
            &["count_distinct"],
            CountBuilder::count_distinct_arguments(),
            CountBuilder::COUNT_DISTINCT_METADATA,
            NullInput::Native,
        )
        .then(PlainRoute::new(Self::create_distinct).hidden())
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: CountBuilder::register,
    }
}

impl CountBuilder {
    fn count_arguments() -> ArgumentsPattern {
        ArgumentsPattern::one_of(vec![
            ArgumentsPattern::fixed(vec![]),
            ArgumentsPattern::fixed(vec![ArgumentPattern::any()]),
        ])
    }

    fn count_distinct_arguments() -> ArgumentsPattern {
        ArgumentsPattern::variadic(vec![], ArgumentPattern::any(), 1, Some(32))
    }

    const COUNT_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::UInt64Zero,
        eager_aggregation: EagerAggregation::Count,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "counts input rows or non-null argument values",
            definition: "count([expr])",
            example: "select count(*) from numbers(10)",
        },
    };

    const COUNT_DISTINCT_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::UInt64Zero,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "counts distinct non-null input rows",
            definition: "count_distinct(expr[, ...])",
            example: "select count_distinct(number) from numbers(10)",
        },
    };

    const COUNT_IF_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::UInt64Zero,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "counts rows matching a boolean condition",
            definition: "count_if(cond)",
            example: "select count_if(number > 0) from numbers(10)",
        },
    };

    const COUNT_STATE_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::UInt64Zero,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns the serialized aggregate state",
            definition: "aggregate_state(args...)",
            example: "select count_state(number) from numbers(10)",
        },
    };
}

impl CountBuilder {
    fn create_distinct(build: DirectBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        if !build.params().is_empty() {
            return Err(ErrorCode::BadArguments(format!(
                "{} expects no parameters",
                build.name()
            )));
        }

        UniqBuilder::create(build)
    }

    fn create(build: DirectBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        let has_argument = !build.args_type().is_empty();

        build.create(
            UInt64Type::data_type(),
            CountEval::state_description(),
            CountEval::new(has_argument),
        )
    }
}

impl CountEval {
    pub fn new(has_argument: bool) -> Self {
        Self { has_argument }
    }

    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(
            vec![AggrStateType::Custom(Layout::new::<CountState>())],
            vec![StateSerdeItem::DataType(UInt64Type::data_type())],
        )
    }

    fn argument_validity(columns: ProjectedBlock<'_>, validity: Option<&Bitmap>) -> Option<Bitmap> {
        columns.iter().fold(validity.cloned(), |acc, entry| {
            column_merge_validity(&entry.clone(), acc)
        })
    }

    fn count_valid_rows(rows: usize, validity: Option<&Bitmap>) -> u64 {
        (rows - validity.map(Bitmap::null_count).unwrap_or(0)) as u64
    }

    fn row_is_valid(columns: ProjectedBlock<'_>, row: usize) -> bool {
        Self::argument_validity(columns, None).is_none_or(|validity| validity.get(row).unwrap())
    }
}

impl AggregateEval for CountEval {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(CountState::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        if !self.has_argument {
            return Err(ErrorCode::BadArguments("count(*) expects rows-only input"));
        }

        let validity = Self::argument_validity(input.columns, input.validity);
        input.state.get::<CountState>().count +=
            Self::count_valid_rows(input.columns.num_rows(), validity.as_ref());
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        if !self.has_argument {
            if let Some(validity) = input.validity {
                let places = filter_state_places(&input.states, validity);
                return self.accumulate_row_count_keys(AccumulateRowCountKeysInput {
                    states: input.states.with_places(&places),
                });
            }
            return self.accumulate_row_count_keys(AccumulateRowCountKeysInput {
                states: input.states,
            });
        }

        let validity = Self::argument_validity(input.columns, input.validity);
        if validity.is_none()
            && let Some(dense) = input.states.dense()
        {
            return count_dense_groups(input.states, dense);
        }
        input
            .states
            .for_each_state::<CountState>(validity.as_ref(), |state| {
                state.count += 1;
            })
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        if !self.has_argument || Self::row_is_valid(input.columns, input.row) {
            input.state.get::<CountState>().count += 1;
        }
        Ok(())
    }

    fn accumulate_row_count(&self, input: AccumulateRowCountInput<'_>) -> Result<()> {
        if self.has_argument {
            return Err(ErrorCode::BadArguments("count(expr) expects column input"));
        }
        input.state.get::<CountState>().count += input.rows as u64;
        Ok(())
    }

    fn accumulate_row_count_keys(&self, input: AccumulateRowCountKeysInput<'_>) -> Result<()> {
        if self.has_argument {
            return Err(ErrorCode::BadArguments("count(expr) expects column input"));
        }
        if let Some(dense) = input.states.dense() {
            return count_dense_groups(input.states, dense);
        }
        input.states.for_each_state::<CountState>(None, |state| {
            state.count += 1;
        })
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        serialize_counts(input.states, &mut input.builders[0])
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        merge_serialized_field::<CountState, UInt64Type>(input, |state, count| state.count += count)
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        input.state.get::<CountState>().count += input.rhs.get::<CountState>().count;
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        input.builder.push(ScalarRef::Number(NumberScalar::UInt64(
            input.state.get::<CountState>().count,
        )));
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        unsafe { std::ptr::drop_in_place(state.get::<CountState>()) };
    }
}

impl<T> UnaryState<T, UInt64Type> for CountState
where T: ValueType
{
    type FunctionInfo = ();

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, _value: T::ScalarRef<'_>, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.count += 1;
        Ok(())
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.count += rhs.count;
        Ok(())
    }

    fn merge_result(
        &mut self,
        mut builder: <UInt64Type as ValueType>::ColumnBuilderMut<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        builder.push_item(self.count);
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        builder.push(ScalarRef::Number(NumberScalar::UInt64(self.count)));
        Ok(())
    }

    fn serialize_batch(
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        serialize_counts(states, builder)
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let ScalarRef::Number(NumberScalar::UInt64(count)) = value else {
            unreachable!()
        };
        self.count += count;
        Ok(())
    }

    fn merge_serialized_batch(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        merge_serialized_field::<CountState, UInt64Type>(input, |state, count| state.count += count)
    }
}

fn count_dense_groups(states: AggregateStateSet<'_>, dense: DenseGroupPlaces<'_>) -> Result<()> {
    let (places, offset) = states.typed_places::<CountState>()?;
    match dense {
        DenseGroupPlaces::Single(place) => {
            place.next(offset).get::<CountState>().count += places.len() as u64;
        }
        DenseGroupPlaces::Indexed {
            group_places,
            group_ids,
        } => {
            let num_groups = group_places.len();
            let mut counts = [0u64; MAX_DENSE_GROUPS * 4];
            let (chunks, rem) = group_ids.as_chunks::<4>();
            for c in chunks {
                counts[(c[0] as usize) << 2] += 1;
                counts[((c[1] as usize) << 2) | 1] += 1;
                counts[((c[2] as usize) << 2) | 2] += 1;
                counts[((c[3] as usize) << 2) | 3] += 1;
            }
            for &g in rem {
                counts[(g as usize) << 2] += 1;
            }
            for (g, place) in group_places.iter().enumerate().take(num_groups) {
                let b = g << 2;
                let total = counts[b] + counts[b + 1] + counts[b + 2] + counts[b + 3];
                place.next(offset).get::<CountState>().count += total;
            }
        }
    }
    Ok(())
}

fn serialize_counts(states: AggregateStateSet<'_>, builder: &mut ColumnBuilder) -> Result<()> {
    let mut builder = UInt64Type::downcast_builder(builder);
    states.for_each_state::<CountState>(None, |state| {
        builder.push_item(state.count);
    })
}
