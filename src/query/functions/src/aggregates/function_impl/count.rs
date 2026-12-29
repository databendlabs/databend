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

        build.with_native_null_input().create(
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
            column_merge_validity(entry, acc)
        })
    }

    fn count_valid_rows(rows: usize, validity: Option<&Bitmap>) -> u64 {
        (rows - validity.map(Bitmap::null_count).unwrap_or(0)) as u64
    }

    fn row_is_valid(columns: ProjectedBlock<'_>, row: usize) -> bool {
        columns
            .iter()
            .all(|entry| entry_row_is_not_null(entry, row))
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
        if input.columns.iter().any(is_all_null_entry) {
            return Ok(());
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
        if input.columns.iter().any(is_all_null_entry) {
            return Ok(());
        }

        let validity = Self::argument_validity(input.columns, input.validity);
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

fn serialize_counts(states: AggregateStateSet<'_>, builder: &mut ColumnBuilder) -> Result<()> {
    let mut builder = UInt64Type::downcast_builder(builder);
    states.for_each_state::<CountState>(None, |state| {
        builder.push_item(state.count);
    })
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::aggregate::aggregate_function::AggregateStateOwner;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::aggregates::AGGR_REGISTRY;

    fn eval_count_value(
        agg: &AggregateCallRef,
        entries: &[BlockEntry],
        row_by_row: bool,
    ) -> Result<u64> {
        let owner = AggregateStateOwner::new(vec![agg.clone()])?;
        let state = owner.state(0);
        if row_by_row {
            for row in 0..entries[0].len() {
                agg.accumulate_row(state, entries.into(), row)?;
            }
        } else {
            agg.accumulate(state, entries.into())?;
        }
        let mut builder = ColumnBuilder::with_capacity(&agg.signature().return_type, 1);
        agg.merge_result(state, &mut builder)?;
        let col = builder.build();
        let Some(ScalarRef::Number(NumberScalar::UInt64(v))) = col.index(0) else {
            panic!("expected UInt64 count result");
        };
        Ok(v)
    }

    #[test]
    fn count_and_count_if_null_and_const_nullable_string_semantics() -> Result<()> {
        let n = 8;
        let null_entry = BlockEntry::Const(Scalar::Null, DataType::Null, n);
        let null_col = BlockEntry::Column(Column::Null { len: n });
        let true_entry = BlockEntry::Const(Scalar::Boolean(true), DataType::Boolean, n);
        let false_entry = BlockEntry::Const(Scalar::Boolean(false), DataType::Boolean, n);
        let cond_col: BlockEntry =
            BooleanType::from_data(vec![true, false, true, true, false, true, false, true]).into();
        let large_const = BlockEntry::Const(
            Scalar::String("a".repeat(65536)),
            DataType::String.wrap_nullable(),
            n,
        );

        let count_null = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count",
            params: &[],
            args_type: &[DataType::Null],
            distinct: false,
            order_by: &[],
        })?;
        for row_by_row in [false, true] {
            assert_eq!(
                eval_count_value(&count_null, std::slice::from_ref(&null_entry), row_by_row)?,
                0
            );
            assert_eq!(
                eval_count_value(&count_null, std::slice::from_ref(&null_col), row_by_row)?,
                0
            );
        }

        let count_if_null_true = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_if",
            params: &[],
            args_type: &[DataType::Null, DataType::Boolean],
            distinct: false,
            order_by: &[],
        })?;
        for row_by_row in [false, true] {
            assert_eq!(
                eval_count_value(
                    &count_if_null_true,
                    &[null_entry.clone(), true_entry.clone()],
                    row_by_row
                )?,
                0
            );
            assert_eq!(
                eval_count_value(
                    &count_if_null_true,
                    &[null_col.clone(), true_entry.clone()],
                    row_by_row
                )?,
                0
            );
        }

        let count_if_val_null = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_if",
            params: &[],
            args_type: &[DataType::String.wrap_nullable(), DataType::Null],
            distinct: false,
            order_by: &[],
        })?;
        for row_by_row in [false, true] {
            assert_eq!(
                eval_count_value(
                    &count_if_val_null,
                    &[large_const.clone(), null_entry.clone()],
                    row_by_row
                )?,
                0
            );
        }

        let count_if_str = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_if",
            params: &[],
            args_type: &[DataType::String.wrap_nullable(), DataType::Boolean],
            distinct: false,
            order_by: &[],
        })?;
        for row_by_row in [false, true] {
            assert_eq!(
                eval_count_value(
                    &count_if_str,
                    &[large_const.clone(), true_entry.clone()],
                    row_by_row
                )?,
                n as u64
            );
            assert_eq!(
                eval_count_value(
                    &count_if_str,
                    &[large_const.clone(), false_entry.clone()],
                    row_by_row
                )?,
                0
            );
            assert_eq!(
                eval_count_value(
                    &count_if_str,
                    &[large_const.clone(), cond_col.clone()],
                    row_by_row
                )?,
                5
            );
        }

        // Also check `accumulate_keys` for `count_if(NULL, true)` and `count_if(Const(Nullable(String)), true)`.
        for (agg, entries, expected) in [
            (
                &count_if_null_true,
                vec![null_entry.clone(), true_entry.clone()],
                vec![0u64, 0],
            ),
            (
                &count_if_str,
                vec![large_const.clone(), cond_col.clone()],
                vec![2u64, 3],
            ),
        ] {
            let owners = (0..2)
                .map(|_| AggregateStateOwner::new(vec![agg.clone()]))
                .collect::<Result<Vec<_>>>()?;
            let places: Vec<_> = (0..n).map(|i| owners[i % 2].state(0).addr).collect();
            let loc = owners[0].state(0).loc;
            agg.accumulate_keys(AggregateStateSet::new(&places, loc), (&entries).into())?;
            let mut got = Vec::new();
            for owner in &owners {
                let mut builder = ColumnBuilder::with_capacity(&agg.signature().return_type, 1);
                agg.merge_result(owner.state(0), &mut builder)?;
                let col = builder.build();
                let Some(ScalarRef::Number(NumberScalar::UInt64(v))) = col.index(0) else {
                    panic!("expected UInt64");
                };
                got.push(v);
            }
            assert_eq!(got, expected);
        }

        // `count_state(NULL)` + `count_merge` keeps `UInt64(0)` state compatibility.
        let count_state_null = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_state",
            params: &[],
            args_type: &[DataType::Null],
            distinct: false,
            order_by: &[],
        })?;
        let state_owner = AggregateStateOwner::new(vec![count_state_null.clone()])?;
        count_state_null.accumulate(state_owner.state(0), (&[null_entry][..]).into())?;
        let mut state_builder =
            ColumnBuilder::with_capacity(&count_state_null.signature().return_type, 1);
        count_state_null.merge_result(state_owner.state(0), &mut state_builder)?;
        let state_col = state_builder.build();
        let count_merge = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_merge",
            params: &[],
            args_type: &[count_state_null.signature().return_type.clone()],
            distinct: false,
            order_by: &[],
        })?;
        assert_eq!(
            eval_count_value(&count_merge, &[BlockEntry::Column(state_col)], false)?,
            0
        );

        // `count_state(Const(Nullable(String)))` + `count_merge` preserves exact count.
        let count_state_str = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_state",
            params: &[],
            args_type: &[DataType::String.wrap_nullable()],
            distinct: false,
            order_by: &[],
        })?;
        let str_state_owner = AggregateStateOwner::new(vec![count_state_str.clone()])?;
        count_state_str.accumulate(
            str_state_owner.state(0),
            std::slice::from_ref(&large_const).into(),
        )?;
        let mut str_state_builder =
            ColumnBuilder::with_capacity(&count_state_str.signature().return_type, 1);
        count_state_str.merge_result(str_state_owner.state(0), &mut str_state_builder)?;
        let str_state_col = str_state_builder.build();
        let count_merge_str = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count_merge",
            params: &[],
            args_type: &[count_state_str.signature().return_type.clone()],
            distinct: false,
            order_by: &[],
        })?;
        assert_eq!(
            eval_count_value(
                &count_merge_str,
                &[BlockEntry::Column(str_state_col)],
                false
            )?,
            n as u64
        );
        Ok(())
    }
}
