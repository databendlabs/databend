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
use std::sync::Arc;

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::StateSerdeType;
use databend_common_expression::types::AggregateFunctionParam;
use databend_common_expression::types::AggregateStateDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::utils::column_merge_validity;

use super::*;

pub(crate) fn aggregate_state_data_type(
    function_name: &str,
    params: &[databend_common_expression::Scalar],
    argument_types: Vec<DataType>,
    physical_type: DataType,
    state_version: u64,
) -> Result<DataType> {
    debug_assert_ne!(state_version, EXECUTION_ONLY_STATE_VERSION);
    let params = params
        .iter()
        .cloned()
        .map(AggregateFunctionParam::try_from)
        .collect::<Result<Vec<_>>>()?;
    Ok(DataType::AggregateState(Box::new(AggregateStateDataType {
        function_name: function_name.to_string(),
        params,
        argument_types,
        state_type: Box::new(physical_type),
        state_version,
    })))
}

pub(crate) struct StateEval {
    nested: Box<dyn AggregateEval>,
    strip_nullable_input: bool,
    nullable_input_result_flag: bool,
}

impl StateEval {
    pub(crate) fn new(
        nested: Box<dyn AggregateEval>,
        strip_nullable_input: bool,
        nullable_input_result_flag: bool,
    ) -> Self {
        Self {
            nested,
            strip_nullable_input,
            nullable_input_result_flag,
        }
    }

    fn nested_state<'a>(&self, state: AggrState<'a>) -> AggrState<'a> {
        if self.nullable_input_result_flag {
            state.remove_last_loc()
        } else {
            state
        }
    }

    fn nested_states<'a>(&self, states: AggregateStateSet<'a>) -> AggregateStateSet<'a> {
        if self.nullable_input_result_flag {
            states.without_last_loc()
        } else {
            states
        }
    }

    fn nullable_input_flag(state: AggrState<'_>) -> &mut u8 {
        debug_assert!(state.loc.last().unwrap().is_bool());
        state
            .addr
            .next(state.loc.last().unwrap().offset())
            .get::<u8>()
    }

    fn mark_nullable_input_seen(rows: usize, validity: Option<&Bitmap>) -> bool {
        rows > 0 && validity.is_none_or(|validity| validity.null_count() != rows)
    }

    fn strip_nullable_columns(
        columns: ProjectedBlock<'_>,
        validity: Option<Bitmap>,
    ) -> (Vec<BlockEntry>, Option<Bitmap>) {
        let mut not_null_columns = Vec::with_capacity(columns.len());
        let mut validity = validity;
        for entry in columns.iter() {
            validity = column_merge_validity(entry, validity);
            not_null_columns.push(entry.clone().remove_nullable());
        }
        (not_null_columns, Bitmap::map_all_sets_to_none(validity))
    }
}

impl AggregateEval for StateEval {
    fn init_state(&self, state: AggrState<'_>) {
        if self.nullable_input_result_flag {
            *Self::nullable_input_flag(state) = 0;
        }
        self.nested.init_state(self.nested_state(state))
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        if self.strip_nullable_input {
            let (columns, validity) =
                Self::strip_nullable_columns(input.columns, input.validity.cloned());
            if self.nullable_input_result_flag
                && Self::mark_nullable_input_seen(input.columns.num_rows(), validity.as_ref())
            {
                *Self::nullable_input_flag(input.state) = 1;
            }
            return self.nested.accumulate(AccumulateInput {
                state: self.nested_state(input.state),
                columns: (&columns).into(),
                validity: validity.as_ref(),
            });
        }
        self.nested.accumulate(input)
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        if self.strip_nullable_input {
            let (columns, validity) =
                Self::strip_nullable_columns(input.columns, input.validity.cloned());
            let columns: ProjectedBlock<'_> = (&columns).into();
            if self.nullable_input_result_flag {
                input.states.mark_last_flag(validity.as_ref())?;
            }
            return self.nested.accumulate_keys(AccumulateKeysInput {
                states: self.nested_states(input.states),
                columns,
                validity: validity.as_ref(),
            });
        }
        self.nested.accumulate_keys(input)
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        if self.strip_nullable_input {
            let (columns, validity) = Self::strip_nullable_columns(input.columns, None);
            if validity
                .as_ref()
                .is_some_and(|validity| !validity.get(input.row).unwrap())
            {
                return Ok(());
            }
            if self.nullable_input_result_flag {
                *Self::nullable_input_flag(input.state) = 1;
            }
            return self.nested.accumulate_row(AccumulateRowInput {
                state: self.nested_state(input.state),
                columns: (&columns).into(),
                row: input.row,
            });
        }
        self.nested.accumulate_row(input)
    }

    fn accumulate_row_count(&self, input: AccumulateRowCountInput<'_>) -> Result<()> {
        if self.nullable_input_result_flag {
            if input.rows > 0 {
                *Self::nullable_input_flag(input.state) = 1;
            }
            return self.nested.accumulate_row_count(AccumulateRowCountInput {
                state: self.nested_state(input.state),
                rows: input.rows,
            });
        }
        self.nested.accumulate_row_count(input)
    }

    fn accumulate_row_count_keys(&self, input: AccumulateRowCountKeysInput<'_>) -> Result<()> {
        if self.nullable_input_result_flag {
            input.states.mark_last_flag(None)?;
            return self
                .nested
                .accumulate_row_count_keys(AccumulateRowCountKeysInput {
                    states: self.nested_states(input.states),
                });
        }
        self.nested.accumulate_row_count_keys(input)
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        if self.nullable_input_result_flag {
            let (nested_builders, flag_builder) =
                input.builders.split_at_mut(input.builders.len() - 1);
            input.states.serialize_last_flag(&mut flag_builder[0])?;
            return self.nested.serialize(SerializeInput {
                states: self.nested_states(input.states),
                builders: nested_builders,
            });
        }
        self.nested.serialize(input)
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        if self.nullable_input_result_flag {
            let field_count = serialized_field_count(input.state);
            let flag_field = field_count - 1;
            let flag_filter =
                combined_serialized_flag_filter(input.state, input.filter, flag_field);
            input.states.mark_last_flag(flag_filter.as_ref())?;
            let nested_state = project_serialized_fields(input.state, 0, flag_field);
            return self.nested.merge_serialized(MergeSerializedInput {
                states: self.nested_states(input.states),
                state: &nested_state,
                filter: flag_filter.as_ref(),
            });
        }
        self.nested.merge_serialized(input)
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        if self.nullable_input_result_flag {
            if *Self::nullable_input_flag(input.rhs) != 0 {
                *Self::nullable_input_flag(input.state) = 1;
            }
            return self.nested.merge_states(MergeStatesInput {
                state: self.nested_state(input.state),
                rhs: self.nested_state(input.rhs),
            });
        }
        self.nested.merge_states(input)
    }

    fn merge_states_keys(&self, states: AggregateStateSet<'_>, rhs: &[StateAddr]) -> Result<()> {
        if self.nullable_input_result_flag {
            for (state, rhs) in states.iter().zip(states.with_places(rhs).iter()) {
                if *Self::nullable_input_flag(rhs) != 0 {
                    *Self::nullable_input_flag(state) = 1;
                }
            }
        }
        self.nested
            .merge_states_keys(self.nested_states(states), rhs)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let places = [input.state.addr];
        let builders = input.builder.as_tuple_mut().unwrap().as_mut_slice();
        if self.nullable_input_result_flag {
            let (nested_builders, flag_builder) = builders.split_at_mut(builders.len() - 1);
            flag_builder[0].push(ScalarRef::Boolean(
                *Self::nullable_input_flag(input.state) != 0,
            ));
            return self.nested.serialize(SerializeInput {
                states: AggregateStateSet::new(&places, input.state.loc).without_last_loc(),
                builders: nested_builders,
            });
        }
        self.nested.serialize(SerializeInput {
            states: AggregateStateSet::new(&places, input.state.loc),
            builders,
        })
    }

    fn merge_result_keys(
        &self,
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
    ) -> Result<()> {
        let builders = builder.as_tuple_mut().unwrap().as_mut_slice();
        self.serialize(SerializeInput { states, builders })
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        self.merge_result(input)
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        unsafe { self.nested.drop_state(self.nested_state(state)) };
    }
}

pub(crate) fn nullable_input_state_description(
    state: &AggregateStateDescription,
) -> AggregateStateDescription {
    let mut fields = state.fields().to_vec();
    fields.push(AggrStateType::Bool);
    let mut serde_items = state.serde_items().to_vec();
    serde_items.push(StateSerdeItem::DataType(DataType::Boolean));
    AggregateStateDescription::new(fields, serde_items)
        .with_manual_drop(state.need_manual_drop())
        .with_state_version(state.state_version())
}

pub(crate) fn create_state_null_result_function(
    request: RawAggregateCall<'_>,
    call_metadata: AggregateMetadata,
    state_version: u64,
) -> Result<AggregateCallRef> {
    let (data_type, result) = call_metadata.null_argument_result.value();
    let serde_item = StateSerdeItem::DataType(data_type);
    let physical_type = StateSerdeType::new(vec![serde_item.clone()]).data_type();
    let function_name = request
        .name
        .strip_suffix("_state")
        .expect("state combinator names must end with _state");
    let return_type = aggregate_state_data_type(
        function_name,
        request.params,
        request.args_type.to_vec(),
        physical_type,
        state_version,
    )?;
    let signature = AggregateSignature {
        name: request.name.to_string(),
        params: request.params.to_vec(),
        args_type: request.args_type.to_vec(),
        distinct: request.distinct,
        order_by: request.order_by.to_vec(),
        return_type,
    };
    let state =
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<u8>())], vec![
            serde_item,
        ])
        .with_state_version(state_version);
    Ok(Arc::new(AggregateCallInstance::new(
        signature,
        FunctionInputLayout::Identity,
        call_metadata.into_features(),
        state,
        Box::new(StateNullResultEval { result }),
    )))
}

struct StateNullResultEval {
    result: Scalar,
}

impl StateNullResultEval {
    fn push_result(&self, builder: &mut ColumnBuilder) {
        builder.push(self.result.as_ref());
    }
}

impl AggregateEval for StateNullResultEval {
    fn init_state(&self, _state: AggrState<'_>) {}

    fn accumulate(&self, _input: AccumulateInput<'_>) -> Result<()> {
        Ok(())
    }

    fn accumulate_keys(&self, _input: AccumulateKeysInput<'_>) -> Result<()> {
        Ok(())
    }

    fn accumulate_row(&self, _input: AccumulateRowInput<'_>) -> Result<()> {
        Ok(())
    }

    fn accumulate_row_count(&self, _input: AccumulateRowCountInput<'_>) -> Result<()> {
        Ok(())
    }

    fn accumulate_row_count_keys(&self, _input: AccumulateRowCountKeysInput<'_>) -> Result<()> {
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        for _ in 0..input.states.len() {
            self.push_result(&mut input.builders[0]);
        }
        Ok(())
    }

    fn merge_serialized(&self, _input: MergeSerializedInput<'_>) -> Result<()> {
        Ok(())
    }

    fn merge_states(&self, _input: MergeStatesInput<'_>) -> Result<()> {
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        if let Some(fields) = input.builder.as_tuple_mut() {
            self.push_result(&mut fields[0]);
        } else {
            self.push_result(input.builder);
        }
        Ok(())
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        self.merge_result(input)
    }

    unsafe fn drop_state(&self, _state: AggrState<'_>) {}
}
