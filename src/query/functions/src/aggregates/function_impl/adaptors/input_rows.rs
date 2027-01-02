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

use super::*;

/// Physical layout of v0 state when the outer input-rows flag is present.
/// This describes a migration, not a setting selecting the output format.
pub(crate) fn state_type_with_input_rows_flag(current: &DataType) -> DataType {
    let mut fields = match current {
        DataType::Tuple(fields) => fields.clone(),
        other => vec![other.clone()],
    };
    fields.push(DataType::Boolean);
    DataType::Tuple(fields)
}

/// Convert a v0 state by filtering rows whose outer flag is false and
/// projecting away that flag before merging into a newer layout.
pub(crate) fn remove_serialized_input_rows_flag(
    state: &BlockEntry,
    validity: Option<&Bitmap>,
) -> (BlockEntry, Option<Bitmap>) {
    let flag = serialized_field_count(state) - 1;
    let validity = combined_serialized_flag_filter(state, validity, flag);
    (project_serialized_fields(state, 0, flag), validity)
}

/// Preserve v1's outer input-presence flag separately from the nested non-null
/// flag. An all-NULL batch can have input rows without contributing a value.
/// The nested evaluator owns non-empty result nullability; this flag is part of the
/// persisted state contract, including ordinary aggregation used by compaction.
/// V1 layered OrNull over its nullable-input adaptor, so the two Boolean fields
/// represent different facts and cannot be collapsed or reconstructed from each
/// other. Keep this compatibility detail out of the nested aggregate evaluator.
/// `enabled` must match the extra flag in the state description; the builder
/// controls both; semantically required flags are independent of the setting.
pub(super) fn with_input_rows_flag(
    nested: Box<dyn AggregateEval>,
    enabled: bool,
) -> Box<dyn AggregateEval> {
    if enabled {
        Box::new(InputRowsEval { nested })
    } else {
        nested
    }
}

struct InputRowsEval {
    nested: Box<dyn AggregateEval>,
}

// Flag storage and column handling do not depend on the nested evaluator.
fn input_rows_flag(state: AggrState<'_>) -> &mut u8 {
    state_at(state, state.loc.len() - 1)
}

impl AggregateEval for InputRowsEval {
    fn init_state(&self, state: AggrState<'_>) {
        *input_rows_flag(state) = 0;
        self.nested.init_state(state.remove_last_loc());
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let rows = input.columns.num_rows();
        if rows > 0 && input.validity.is_none_or(|v| v.null_count() != rows) {
            *input_rows_flag(input.state) = 1;
        }
        self.nested.accumulate(AccumulateInput {
            state: input.state.remove_last_loc(),
            ..input
        })
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        input.states.mark_last_flag(input.validity)?;
        self.nested.accumulate_keys(AccumulateKeysInput {
            states: input.states.without_last_loc(),
            ..input
        })
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        *input_rows_flag(input.state) = 1;
        self.nested.accumulate_row(AccumulateRowInput {
            state: input.state.remove_last_loc(),
            ..input
        })
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let (builders, flag) = input.builders.split_at_mut(input.builders.len() - 1);
        input.states.serialize_last_flag(&mut flag[0])?;
        self.nested.serialize(SerializeInput {
            states: input.states.without_last_loc(),
            builders,
        })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        let flag_field = serialized_field_count(input.state) - 1;
        let filter = combined_serialized_flag_filter(input.state, input.filter, flag_field);
        input.states.mark_last_flag(filter.as_ref())?;
        let state = project_serialized_fields(input.state, 0, flag_field);
        self.nested.merge_serialized(MergeSerializedInput {
            states: input.states.without_last_loc(),
            state: &state,
            filter: filter.as_ref(),
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        if *input_rows_flag(input.rhs) == 0 {
            return Ok(());
        }
        *input_rows_flag(input.state) = 1;
        self.nested.merge_states(MergeStatesInput {
            state: input.state.remove_last_loc(),
            rhs: input.rhs.remove_last_loc(),
        })
    }

    fn merge_states_keys(&self, states: AggregateStateSet<'_>, rhs: &[StateAddr]) -> Result<()> {
        let (places, rhs): (Vec<_>, Vec<_>) = states
            .iter()
            .zip(states.with_places(rhs).iter())
            .filter(|(_, rhs)| *input_rows_flag(*rhs) != 0)
            .map(|(state, rhs)| {
                *input_rows_flag(state) = 1;
                (state.addr, rhs.addr)
            })
            .unzip();
        self.nested
            .merge_states_keys(states.with_places(&places).without_last_loc(), &rhs)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        // Preserve the legacy outer OrNull flag: when no input rows arrived,
        // return NULL without finalizing the native nullable kernel.
        if *input_rows_flag(input.state) == 0 {
            input.builder.push(ScalarRef::Null);
            return Ok(());
        }
        self.nested.merge_result(MergeResultInput {
            state: input.state.remove_last_loc(),
            ..input
        })
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        if *input_rows_flag(input.state) == 0 {
            input.builder.push(ScalarRef::Null);
            return Ok(());
        }
        self.nested.merge_result_read_only(MergeResultInput {
            state: input.state.remove_last_loc(),
            ..input
        })
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        unsafe { self.nested.drop_state(state.remove_last_loc()) }
    }
}
