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

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateAddr;
use databend_common_expression::utils::column_merge_validity;

use super::*;

/// Type-erased single-argument nullable wrapper that manages the trailing
/// non-empty-input flag without duplicating evaluator monomorphizations per
/// state type and without heap-allocating a 1-element column slice.
pub(crate) struct UnaryOrNullEval {
    nested: Box<dyn AggregateEval>,
}

impl UnaryOrNullEval {
    pub(crate) fn new(nested: impl AggregateEval) -> Self {
        Self::from_boxed(Box::new(nested))
    }

    pub(crate) fn from_boxed(nested: Box<dyn AggregateEval>) -> Self {
        Self { nested }
    }

    #[inline]
    fn flag(state: AggrState<'_>) -> &mut u8 {
        state_at(state, state.loc.len() - 1)
    }

    #[inline]
    fn mark_seen(rows: usize, validity: Option<&Bitmap>) -> bool {
        rows > 0 && validity.is_none_or(|validity| validity.null_count() != rows)
    }

    #[inline]
    fn strip_nullable_column(
        column: &BlockEntry,
        validity: Option<Bitmap>,
    ) -> (BlockEntry, Option<Bitmap>) {
        let validity = column_merge_validity(column, validity);
        (
            column.clone().remove_nullable(),
            Bitmap::map_all_sets_to_none(validity),
        )
    }
}

impl AggregateEval for UnaryOrNullEval {
    fn init_state(&self, state: AggrState<'_>) {
        *Self::flag(state) = 0;
        self.nested.init_state(state.remove_last_loc());
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let rows = input.columns[0].len();
        let (column, validity) =
            Self::strip_nullable_column(&input.columns[0], input.validity.cloned());
        if !Self::mark_seen(rows, validity.as_ref()) {
            return Ok(());
        }
        *Self::flag(input.state) = 1;
        let columns = [column];
        self.nested.accumulate(AccumulateInput {
            state: input.state.remove_last_loc(),
            columns: (&columns[..]).into(),
            validity: validity.as_ref(),
        })
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        let (column, validity) =
            Self::strip_nullable_column(&input.columns[0], input.validity.cloned());
        input.states.mark_last_flag(validity.as_ref())?;
        let columns = [column];
        self.nested.accumulate_keys(AccumulateKeysInput {
            states: input.states.without_last_loc(),
            columns: (&columns[..]).into(),
            validity: validity.as_ref(),
        })
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let (column, validity) = Self::strip_nullable_column(&input.columns[0], None);
        if validity
            .as_ref()
            .is_some_and(|validity| !validity.get(input.row).unwrap())
        {
            return Ok(());
        }
        *Self::flag(input.state) = 1;
        let columns = [column];
        self.nested.accumulate_row(AccumulateRowInput {
            state: input.state.remove_last_loc(),
            columns: (&columns[..]).into(),
            row: input.row,
        })
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let (inner_builders, flag_builder) = input.builders.split_at_mut(input.builders.len() - 1);
        input.states.serialize_last_flag(&mut flag_builder[0])?;
        self.nested.serialize(SerializeInput {
            states: input.states.without_last_loc(),
            builders: inner_builders,
        })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        let field_count = serialized_field_count(input.state);
        let flag_field = field_count - 1;
        let flag_filter = combined_serialized_flag_filter(input.state, input.filter, flag_field);
        input.states.mark_last_flag(flag_filter.as_ref())?;
        let inner_state = project_serialized_fields(input.state, 0, flag_field);
        self.nested.merge_serialized(MergeSerializedInput {
            states: input.states.without_last_loc(),
            state: &inner_state,
            filter: flag_filter.as_ref(),
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        if *Self::flag(input.rhs) != 0 {
            *Self::flag(input.state) = 1;
        }
        self.nested.merge_states(MergeStatesInput {
            state: input.state.remove_last_loc(),
            rhs: input.rhs.remove_last_loc(),
        })
    }

    fn merge_states_keys(&self, states: AggregateStateSet<'_>, rhs: &[StateAddr]) -> Result<()> {
        for (dst, src) in states.iter().zip(states.with_places(rhs).iter()) {
            if *Self::flag(src) != 0 {
                *Self::flag(dst) = 1;
            }
        }
        self.nested
            .merge_states_keys(states.without_last_loc(), rhs)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        if *Self::flag(input.state) == 0 {
            input.builder.push(ScalarRef::Null);
            return Ok(());
        }
        if let ColumnBuilder::Nullable(inner) = input.builder {
            self.nested.merge_result(MergeResultInput {
                state: input.state.remove_last_loc(),
                builder: &mut inner.builder,
            })?;
            inner.validity.push(true);
            return Ok(());
        }
        self.nested.merge_result(MergeResultInput {
            state: input.state.remove_last_loc(),
            builder: input.builder,
        })
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        if *Self::flag(input.state) == 0 {
            input.builder.push(ScalarRef::Null);
            return Ok(());
        }
        if let ColumnBuilder::Nullable(inner) = input.builder {
            self.nested.merge_result_read_only(MergeResultInput {
                state: input.state.remove_last_loc(),
                builder: &mut inner.builder,
            })?;
            inner.validity.push(true);
            return Ok(());
        }
        self.nested.merge_result_read_only(MergeResultInput {
            state: input.state.remove_last_loc(),
            builder: input.builder,
        })
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        unsafe { self.nested.drop_state(state.remove_last_loc()) };
    }
}
