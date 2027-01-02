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

use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::StateSerdeType;
use databend_common_expression::types::DataType;

use super::AccumulateInput;
use super::AccumulateKeysInput;
use super::AccumulateRowCountInput;
use super::AccumulateRowCountKeysInput;
use super::AccumulateRowInput;
use super::AggregateBoundOrderByItem;
use super::AggregateBoundOrderBySource;
use super::AggregateCallInstance;
use super::AggregateCallRef;
use super::AggregateEval;
use super::AggregateMetadata;
use super::AggregateSignature;
use super::AggregateStateDescription;
use super::AggregateStateSettings;
use super::FunctionInputLayout;
use super::MergeResultInput;
use super::MergeSerializedInput;
use super::MergeStatesInput;
use super::MultiArgOrNullEval;
use super::MultiArgSkipNullEval;
use super::SerializeInput;
use super::StateCombinatorPlan;
use super::if_combinator;
use super::merge_combinator::MergeCombinator;
use super::sort_combinator;
use super::state_combinator;

/// Aggregate composition is part of each concrete function's build context.
///
/// Name routes select a combinator and pass it into a `UnaryBuildContext`,
/// `MultiArgBuildContext`, or `DirectBuildContext`. Using a concrete enum here
/// keeps function builders compiled once rather than duplicated per combinator
/// while keeping plain non-ordered calls unboxed at the execution boundary.
pub(crate) enum Combinator {
    Plain,
    If(IfCombinator),
    State(StateCombinator),
    Merge(MergeCombinator),
    UnaryDistinct {
        skip_nulls: bool,
        arg_type: DataType,
    },
    MultiArgDistinct(MultiArgDistinctCombinator),
    DistinctOrNull(Box<Combinator>),
}

#[derive(Debug, Clone)]
pub(crate) struct IfCombinator {
    pub(crate) nested_args_type: Vec<DataType>,
    pub(crate) condition_index: usize,
    pub(crate) always_false: bool,
    pub(crate) strip_nullable_input: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct StateCombinator {
    pub(crate) plan: StateCombinatorPlan,
}

#[derive(Debug, Clone)]
pub(crate) struct MultiArgDistinctCombinator {
    pub(crate) args_type: Vec<DataType>,
}

struct BoxedEval(Box<dyn AggregateEval>);

impl AggregateEval for BoxedEval {
    fn init_state(&self, state: databend_common_expression::AggrState<'_>) {
        self.0.init_state(state)
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        self.0.accumulate(input)
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        self.0.accumulate_keys(input)
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        self.0.accumulate_row(input)
    }

    fn accumulate_row_count(&self, input: AccumulateRowCountInput<'_>) -> Result<()> {
        self.0.accumulate_row_count(input)
    }

    fn accumulate_row_count_keys(&self, input: AccumulateRowCountKeysInput<'_>) -> Result<()> {
        self.0.accumulate_row_count_keys(input)
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        self.0.serialize(input)
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        self.0.merge_serialized(input)
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        self.0.merge_states(input)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        self.0.merge_result(input)
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        self.0.merge_result_read_only(input)
    }

    unsafe fn drop_state(&self, state: databend_common_expression::AggrState<'_>) {
        unsafe { self.0.drop_state(state) }
    }
}

fn finish<I>(
    signature: AggregateSignature,
    call_metadata: AggregateMetadata,
    state: AggregateStateDescription,
    eval: I,
) -> AggregateCallRef
where
    I: AggregateEval,
{
    Arc::new(AggregateCallInstance::new(
        signature,
        FunctionInputLayout::Identity,
        call_metadata.into_features(),
        state,
        eval,
    ))
}

fn finish_with_input_layout<I>(
    signature: AggregateSignature,
    input_layout: FunctionInputLayout,
    call_metadata: AggregateMetadata,
    state: AggregateStateDescription,
    eval: I,
) -> AggregateCallRef
where
    I: AggregateEval,
{
    Arc::new(AggregateCallInstance::new(
        signature,
        input_layout,
        call_metadata.into_features(),
        state,
        eval,
    ))
}

fn finish_boxed_with_order_by(
    signature: AggregateSignature,
    call_metadata: AggregateMetadata,
    state: AggregateStateDescription,
    eval: Box<dyn AggregateEval>,
) -> AggregateCallRef {
    if signature.order_by.is_empty() {
        return finish(signature, call_metadata, state, BoxedEval(eval));
    }

    let (input_types, order_by) =
        sort_combinator::sort_runtime_inputs(&signature.args_type, &signature.order_by);
    let state = sort_combinator::sort_state_description(&state);
    let eval = sort_combinator::SortEval::from_boxed(eval, input_types, order_by);
    finish(signature, call_metadata, state, eval)
}

impl Combinator {
    /// The evaluator consumes nullable columns itself. Retain them through
    /// input adaptors so input-presence and non-null presence stay distinct.
    pub(crate) fn with_native_null_input(self) -> Self {
        match self {
            Self::If(mut c) => {
                c.strip_nullable_input = false;
                Self::If(c)
            }
            Self::State(mut c) => {
                c.plan.strip_nullable_input = false;
                Self::State(c)
            }
            other => other,
        }
    }

    /// The caller selected explicit write-side settings. MERGE also uses
    /// them when resolving declared older physical layouts.
    pub(crate) fn with_state_settings(self, settings: AggregateStateSettings) -> Self {
        match self {
            Self::Merge(c) => Self::Merge(c.with_state_settings(settings)),
            other => other,
        }
    }

    pub(crate) fn create<const ORDERED: bool>(
        self,
        signature: AggregateSignature,
        call_metadata: AggregateMetadata,
        state: AggregateStateDescription,
        eval: impl AggregateEval,
    ) -> Result<AggregateCallRef> {
        if matches!(self, Self::Plain) && (!ORDERED || signature.order_by.is_empty()) {
            return Ok(finish(signature, call_metadata, state, eval));
        }
        self.create_boxed(ORDERED, signature, call_metadata, state, Box::new(eval))
    }

    pub(crate) fn create_boxed(
        self,
        ordered: bool,
        signature: AggregateSignature,
        call_metadata: AggregateMetadata,
        state: AggregateStateDescription,
        eval: Box<dyn AggregateEval>,
    ) -> Result<AggregateCallRef> {
        match self {
            Self::Plain => {
                if ordered {
                    Ok(finish_boxed_with_order_by(
                        signature,
                        call_metadata,
                        state,
                        eval,
                    ))
                } else {
                    Ok(finish(signature, call_metadata, state, BoxedEval(eval)))
                }
            }
            Self::If(combinator) => {
                combinator.create_boxed(ordered, signature, call_metadata, state, eval)
            }
            Self::State(combinator) => {
                combinator.create_boxed(ordered, signature, call_metadata, state, eval)
            }
            Self::Merge(combinator) => combinator.create_boxed(ordered, signature, state, eval),
            Self::UnaryDistinct {
                skip_nulls,
                arg_type,
            } => create_unary_distinct_combinator(
                skip_nulls,
                arg_type,
                ordered,
                signature,
                call_metadata,
                state,
                eval,
            ),
            Self::MultiArgDistinct(combinator) => {
                if !signature.order_by.is_empty() {
                    return Err(ErrorCode::BadArguments(
                        "multi-argument DISTINCT does not support ORDER BY",
                    ));
                }
                super::multi_arg_distinct::create_multi_arg_distinct(
                    signature,
                    call_metadata,
                    eval,
                    state,
                    combinator.args_type,
                )
            }
            Self::DistinctOrNull(inner) => {
                let state = state.with_null_flag();
                let eval = MultiArgSkipNullEval::from_boxed(Box::new(
                    MultiArgOrNullEval::from_boxed(eval),
                ));
                inner.create_boxed(ordered, signature, call_metadata, state, Box::new(eval))
            }
        }
    }
}

impl IfCombinator {
    fn create_boxed(
        self,
        ordered: bool,
        signature: AggregateSignature,
        call_metadata: AggregateMetadata,
        state: AggregateStateDescription,
        eval: Box<dyn AggregateEval>,
    ) -> Result<AggregateCallRef> {
        if !ordered || signature.order_by.is_empty() {
            let eval = if_combinator::IfEval::new(
                eval,
                self.condition_index,
                self.nested_args_type.len(),
                self.always_false,
                self.strip_nullable_input,
            );
            return Ok(finish(signature, call_metadata, state, eval));
        }

        // Runtime inputs place the condition last, making the nested ordered
        // inputs a contiguous prefix: [args..., derived keys..., condition].
        let derived_key_count = signature
            .order_by
            .iter()
            .filter(|item| matches!(item.source, AggregateBoundOrderBySource::Derived))
            .count();
        let logical_input_len = signature.args_type.len() + derived_key_count;
        let mut projection = Vec::with_capacity(logical_input_len);
        projection.extend(0..self.condition_index);
        projection.extend(signature.args_type.len()..logical_input_len);
        projection.push(self.condition_index);
        let input_layout = FunctionInputLayout::new(logical_input_len, projection)?;
        let runtime_condition_index = logical_input_len - 1;

        // After FILTER, ordering by the condition is constant and can be
        // removed. References after it shift left because condition is absent
        // from the nested Sort input.
        let nested_order_by = signature
            .order_by
            .iter()
            .filter_map(|item| {
                let source = match item.source {
                    AggregateBoundOrderBySource::Argument { index }
                        if index == self.condition_index =>
                    {
                        return None;
                    }
                    AggregateBoundOrderBySource::Argument { index } => {
                        AggregateBoundOrderBySource::Argument {
                            index: index - usize::from(index > self.condition_index),
                        }
                    }
                    AggregateBoundOrderBySource::Derived => AggregateBoundOrderBySource::Derived,
                };
                Some(AggregateBoundOrderByItem {
                    source,
                    ..item.clone()
                })
            })
            .collect::<Vec<_>>();
        if nested_order_by.is_empty() {
            let eval = if_combinator::IfEval::new(
                eval,
                runtime_condition_index,
                self.nested_args_type.len(),
                self.always_false,
                self.strip_nullable_input,
            );
            return Ok(finish_with_input_layout(
                signature,
                input_layout,
                call_metadata,
                state,
                eval,
            ));
        }

        let (input_types, order_by) =
            sort_combinator::sort_runtime_inputs(&self.nested_args_type, &nested_order_by);
        let state = sort_combinator::sort_state_description(&state);
        let eval = Box::new(sort_combinator::SortEval::from_boxed(
            eval,
            input_types,
            order_by,
        ));
        let eval = if_combinator::IfEval::new(
            eval,
            runtime_condition_index,
            self.nested_args_type.len(),
            self.always_false,
            self.strip_nullable_input,
        );
        Ok(finish_with_input_layout(
            signature,
            input_layout,
            call_metadata,
            state,
            eval,
        ))
    }
}

fn create_unary_distinct_combinator(
    skip_nulls: bool,
    arg_type: DataType,
    ordered: bool,
    signature: AggregateSignature,
    call_metadata: AggregateMetadata,
    state: AggregateStateDescription,
    eval: Box<dyn AggregateEval>,
) -> Result<AggregateCallRef> {
    // No values can enter the distinct set for a statically NULL argument.
    if skip_nulls && arg_type.is_null() {
        return Combinator::Plain.create_boxed(ordered, signature, call_metadata, state, eval);
    }
    let (state, eval) = if ordered && !signature.order_by.is_empty() {
        // DISTINCT retains only the argument; independent sort keys cannot
        // be reconstructed when the unique values are replayed.
        if signature.order_by.iter().any(|item| {
            !matches!(item.source, AggregateBoundOrderBySource::Argument {
                index: 0
            })
        }) {
            return Err(ErrorCode::BadArguments(
                "DISTINCT aggregate ORDER BY must reference its argument",
            ));
        }
        let (input_types, order_by) = sort_combinator::sort_runtime_inputs(
            std::slice::from_ref(&arg_type),
            &signature.order_by,
        );
        let state = sort_combinator::sort_state_description(&state);
        let eval: Box<dyn AggregateEval> = Box::new(sort_combinator::SortEval::from_boxed(
            eval,
            input_types,
            order_by,
        ));
        (state, eval)
    } else {
        (state, eval)
    };
    if skip_nulls {
        super::create_unary_distinct::<true>(
            Combinator::Plain,
            signature,
            call_metadata,
            eval,
            &state,
            arg_type,
        )
    } else {
        super::create_unary_distinct::<false>(
            Combinator::Plain,
            signature,
            call_metadata,
            eval,
            &state,
            arg_type,
        )
    }
}

impl StateCombinator {
    fn create_boxed(
        self,
        ordered: bool,
        signature: AggregateSignature,
        call_metadata: AggregateMetadata,
        state: AggregateStateDescription,
        eval: Box<dyn AggregateEval>,
    ) -> Result<AggregateCallRef> {
        let state = if self.plan.nullable_input_result_flag {
            state_combinator::nullable_input_state_description(&state)
        } else {
            state
        };
        let physical_type = StateSerdeType::new(state.serde_items().to_vec()).data_type();
        let function_name = signature
            .name
            .strip_suffix("_state")
            .expect("state combinator names must end with _state");
        let return_type = state_combinator::aggregate_state_data_type(
            function_name,
            &signature.params,
            signature.args_type.clone(),
            physical_type,
            state.state_version(),
        )?;
        let signature = AggregateSignature {
            return_type,
            ..signature
        };
        let eval = state_combinator::StateEval::new(
            eval,
            self.plan.strip_nullable_input,
            self.plan.nullable_input_result_flag,
        );
        if ordered && !signature.order_by.is_empty() {
            Ok(finish_boxed_with_order_by(
                signature,
                call_metadata,
                state,
                Box::new(eval),
            ))
        } else {
            Ok(finish(signature, call_metadata, state, eval))
        }
    }
}
