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

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Scalar;
use databend_common_expression::StateAddr;
use databend_common_expression::StateSerdeType;
use databend_common_expression::types::AggregateFunctionParam;
use databend_common_expression::types::AggregateStateDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::utils::column_merge_validity;

use super::AccumulateInput;
use super::AccumulateKeysInput;
use super::AccumulateRowInput;
use super::AggregateCallInstance;
use super::AggregateCallRef;
use super::AggregateEval;
use super::AggregateMetadata;
use super::AggregateSignature;
use super::AggregateStateDescription;
use super::AggregateStateSet;
use super::AggregateStateSettings;
use super::ArgumentsPattern;
use super::Combinator;
use super::EXECUTION_ONLY_STATE_VERSION;
use super::FunctionInputLayout;
use super::MergeResultInput;
use super::MergeSerializedInput;
use super::MergeStatesInput;
use super::RawAggregateCall;
use super::SerializeInput;
use super::combine_validity;
use super::input_rows::remove_serialized_input_rows_flag;
use super::input_rows::state_type_with_input_rows_flag;
use super::state_combinator::aggregate_state_data_type;

type MergeBuild<'a> = dyn Fn(&[Scalar], &[DataType]) -> Result<AggregateCallRef> + 'a;

pub(crate) type LegacySignatureResolver = fn(&[Scalar], &DataType) -> Vec<Vec<DataType>>;

pub(super) fn create(
    request: RawAggregateCall<'_>,
    nested_name: &str,
    nested_aliases: &[&str],
    nested_arguments: &ArgumentsPattern,
    legacy_signature_resolver: Option<LegacySignatureResolver>,
    build_merge: &MergeBuild<'_>,
    returns_state: bool,
) -> Result<AggregateCallRef> {
    let combinator_name = if returns_state {
        "merge_state"
    } else {
        "merge"
    };
    let [argument_type] = request.args_type else {
        return Err(ErrorCode::NumberArgumentsNotMatch(format!(
            "Aggregate function {nested_name}_{combinator_name} expects exactly one state argument"
        )));
    };
    let merge_request = MergeRequest {
        name: nested_name,
        aliases: nested_aliases,
        arguments: nested_arguments,
        legacy_signature_resolver,
        build: build_merge,
        params: request.params,
    };

    let state_type = argument_type.remove_nullable();
    if let DataType::AggregateState(state) = &state_type {
        create_from_metadata(merge_request, state, combinator_name)
    } else {
        create_from_legacy_state(merge_request, &state_type, combinator_name)
    }
}

/// Inserts MERGE while the implementation and its state layout are still concrete.
/// The function builder receives this combinator directly; it must not first
/// build an inner AggregateCall and retain that call inside MergeEval.
pub(crate) struct MergeCombinator {
    pub(crate) signature: AggregateSignature,
    pub(crate) metadata: AggregateMetadata,
    pub(crate) returns_state: bool,
    pub(crate) state_settings: AggregateStateSettings,
}

/// How MERGE reads an incoming persisted state that predates the current layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StateMigration {
    /// The input has a trailing input-rows flag and the output does not.
    DropInputRowsFlag,
}

impl Combinator for MergeCombinator {
    fn with_state_settings(mut self, settings: AggregateStateSettings) -> Self {
        self.state_settings = settings;
        self
    }

    fn create<const ORDERED: bool>(
        self,
        signature: AggregateSignature,
        _metadata: AggregateMetadata,
        state: AggregateStateDescription,
        eval: Box<dyn AggregateEval>,
    ) -> Result<AggregateCallRef> {
        if ORDERED && !signature.order_by.is_empty() {
            let (input_types, order_by) = super::sort_combinator::sort_runtime_inputs(
                &signature.args_type,
                &signature.order_by,
            );
            let state = super::sort_combinator::sort_state_description(&state);
            let eval = Box::new(super::sort_combinator::SortEval::new(
                eval,
                input_types,
                order_by,
            ));
            self.finish(signature, state, eval)
        } else {
            self.finish(signature, state, eval)
        }
    }
}

impl MergeCombinator {
    fn finish(
        mut self,
        nested_signature: AggregateSignature,
        state: AggregateStateDescription,
        eval: Box<dyn AggregateEval>,
    ) -> Result<AggregateCallRef> {
        let state_type = StateSerdeType::new(state.serde_items().to_vec()).data_type();
        let argument_type = self.signature.args_type[0].remove_nullable();
        let persisted_type = match &argument_type {
            DataType::AggregateState(persisted) => persisted.state_type.as_ref(),
            legacy => legacy,
        };
        let migration = self.resolve_migration(&state_type, persisted_type)?;
        // _merge_state uses the output format selected by the write policy,
        // even if the input must first be converted to the execution layout.
        self.signature.return_type = if self.returns_state {
            debug_assert_ne!(state.state_version(), EXECUTION_ONLY_STATE_VERSION);
            match argument_type {
                DataType::AggregateState(persisted) => {
                    DataType::AggregateState(Box::new(AggregateStateDataType {
                        state_type: Box::new(state_type),
                        state_version: state.state_version(),
                        ..*persisted
                    }))
                }
                _ => aggregate_state_data_type(
                    &nested_signature.name,
                    &nested_signature.params,
                    nested_signature.args_type,
                    state_type,
                    state.state_version(),
                )?,
            }
        } else {
            nested_signature.return_type
        };
        Ok(Arc::new(AggregateCallInstance::new(
            self.signature,
            FunctionInputLayout::Identity,
            self.metadata.into_features(),
            state,
            Box::new(MergeEval {
                nested: eval,
                returns_state: self.returns_state,
                migration,
            }),
        )))
    }

    /// The function selector validates input versions and supplies the input
    /// and output layout settings. Equal physical layouts need no conversion
    /// even if their versions differ; this only handles physical conversion.
    /// Currently we can drop an old input-rows flag, but cannot add one back.
    fn resolve_migration(
        &self,
        state_type: &DataType,
        persisted_type: &DataType,
    ) -> Result<Option<StateMigration>> {
        if persisted_type == state_type {
            return Ok(None);
        }
        if self.state_settings.input_nullable_input_rows_flag
            && !self.state_settings.preserve_nullable_input_rows_flag
            && *persisted_type == state_type_with_input_rows_flag(state_type)
        {
            return Ok(Some(StateMigration::DropInputRowsFlag));
        }
        Err(ErrorCode::BadDataValueType(format!(
            "Aggregate state layout does not match the signature of {}",
            self.signature.name
        )))
    }
}

/// Resolves implementation arguments and builds the final MERGE call through
/// MergeCombinator; no inner AggregateCall is constructed.
#[derive(Clone, Copy)]
struct MergeRequest<'a> {
    name: &'a str,
    aliases: &'a [&'a str],
    arguments: &'a ArgumentsPattern,
    legacy_signature_resolver: Option<LegacySignatureResolver>,
    build: &'a MergeBuild<'a>,
    params: &'a [Scalar],
}

fn create_from_metadata(
    request: MergeRequest<'_>,
    state: &AggregateStateDataType,
    combinator_name: &str,
) -> Result<AggregateCallRef> {
    let nested_name = request.name;
    if !std::iter::once(request.name)
        .chain(request.aliases.iter().copied())
        .any(|name| state.function_name.eq_ignore_ascii_case(name))
    {
        return Err(ErrorCode::BadDataValueType(format!(
            "Aggregate state for '{}' cannot be merged by {nested_name}_{combinator_name}",
            state.function_name
        )));
    }

    if !request.params.is_empty() && persist_params(request.params)? != state.params {
        return Err(ErrorCode::BadArguments(format!(
            "Aggregate function parameters for {nested_name}_{combinator_name} do not match the persisted state parameters"
        )));
    }

    let nested_params = state
        .params
        .iter()
        .cloned()
        .map(Scalar::from)
        .collect::<Vec<_>>();
    (request.build)(&nested_params, &state.argument_types)
}

fn create_from_legacy_state(
    request: MergeRequest<'_>,
    state_type: &DataType,
    combinator_name: &str,
) -> Result<AggregateCallRef> {
    let resolved = match request.legacy_signature_resolver {
        Some(resolve) => resolve(request.params, state_type)
            .into_iter()
            .find_map(|argument_types| try_legacy_signature(request, argument_types)),
        None => LegacySignatureSearch::new(request, state_type).run(),
    };
    let Some(function) = resolved else {
        let nested_name = request.name;
        return Err(ErrorCode::BadDataValueType(format!(
            "Cannot infer the original aggregate argument from state type '{state_type}' for {nested_name}_{combinator_name}"
        )));
    };
    Ok(function)
}

fn try_legacy_signature(
    request: MergeRequest<'_>,
    argument_types: Vec<DataType>,
) -> Option<AggregateCallRef> {
    if !request.arguments.matches_types(&argument_types) {
        return None;
    }
    let function = (request.build)(request.params, &argument_types).ok()?;
    if legacy_signature_has_ambiguous_decimal_scale(request, &argument_types) {
        return None;
    }
    Some(function)
}

fn collect_candidates(data_type: &DataType, candidates: &mut Vec<DataType>) {
    if let DataType::Tuple(fields) = data_type {
        for field in fields {
            collect_candidates(field, candidates);
        }
        return;
    }

    if !candidates.contains(data_type) {
        candidates.push(data_type.clone());
    }
    let non_null_type = data_type.remove_nullable();
    if non_null_type != *data_type && !candidates.contains(&non_null_type) {
        candidates.push(non_null_type);
    }
}

/// Recovers the nested signature of a legacy state column, which carries no
/// metadata, by searching candidate argument lists for one whose serialized
/// layout equals the state type.
///
/// The search state (candidates, attempt budget, the list being built) lives
/// here instead of being threaded through recursive calls as positional
/// arguments.
struct LegacySignatureSearch<'a> {
    request: MergeRequest<'a>,
    candidates: Vec<DataType>,
    argument_types: Vec<DataType>,
    attempts: usize,
}

impl<'a> LegacySignatureSearch<'a> {
    /// Legacy states were only ever produced by aggregates of this arity or
    /// less, so the search never considers wider argument lists.
    const MAX_ARGUMENTS: usize = 3;
    /// Bounds the work spent on a single resolution; the candidate set grows
    /// with the state's tuple width, so the product is capped rather than the
    /// per-arity count.
    const MAX_ATTEMPTS: usize = 4096;

    fn new(request: MergeRequest<'a>, state_type: &'a DataType) -> Self {
        let mut candidates = Vec::new();
        collect_candidates(state_type, &mut candidates);
        Self {
            request,
            candidates,
            argument_types: Vec::new(),
            attempts: 0,
        }
    }

    fn run(mut self) -> Option<AggregateCallRef> {
        // Arity 0 is tried last: it only applies to `count`, and trying it first
        // would let a zero-argument state shadow a genuine single-argument one.
        for arity in (1..=Self::MAX_ARGUMENTS).chain(std::iter::once(0)) {
            // The nested function's own argument pattern rules out most arities
            // up front, so those branches are never expanded.
            if !self.request.arguments.accepts_arity(arity) {
                continue;
            }
            self.argument_types.clear();
            self.argument_types.reserve(arity);
            if let Some(signature) = self.search(arity) {
                return Some(signature);
            }
            if self.exhausted() {
                break;
            }
        }
        None
    }

    fn exhausted(&self) -> bool {
        self.attempts >= Self::MAX_ATTEMPTS
    }

    fn search(&mut self, arity: usize) -> Option<AggregateCallRef> {
        if self.argument_types.len() == arity {
            return self.try_current();
        }

        for index in 0..self.candidates.len() {
            if self.exhausted() {
                return None;
            }
            self.argument_types.push(self.candidates[index].clone());
            let found = self.search(arity);
            if found.is_some() {
                return found;
            }
            self.argument_types.pop();
        }
        None
    }

    /// Checks the fully built argument list, returning the MERGE call when
    /// it reproduces the state layout unambiguously.
    fn try_current(&mut self) -> Option<AggregateCallRef> {
        self.attempts += 1;
        try_legacy_signature(self.request, self.argument_types.clone())
    }
}

/// A state layout keeps a decimal's scale but not its precision, so when a
/// different scale would produce the same layout the original arguments cannot
/// be recovered and the state is refused rather than guessed.
fn legacy_signature_has_ambiguous_decimal_scale(
    request: MergeRequest<'_>,
    argument_types: &[DataType],
) -> bool {
    if request.name.eq_ignore_ascii_case("sum")
        && argument_types.iter().any(is_legacy_decimal_sum_argument)
    {
        return true;
    }

    argument_types.iter().enumerate().any(|(index, data_type)| {
        alternate_decimal_scales(data_type)
            .into_iter()
            .any(|alternate_type| {
                let mut alternate = argument_types.to_vec();
                alternate[index] = alternate_type;
                (request.build)(request.params, &alternate).is_ok()
            })
    })
}

fn is_legacy_decimal_sum_argument(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal(size) => size.scale() == 0 && matches!(size.precision(), 18 | 38 | 76),
        DataType::Nullable(inner) => is_legacy_decimal_sum_argument(inner),
        _ => false,
    }
}

fn alternate_decimal_scales(data_type: &DataType) -> Vec<DataType> {
    match data_type {
        DataType::Decimal(size) => {
            let alternate_scale = if size.scale() == 0 { 1 } else { 0 };
            DecimalSize::new(size.precision(), alternate_scale)
                .map(|size| vec![DataType::Decimal(size)])
                .unwrap_or_default()
        }
        DataType::Nullable(inner) => alternate_decimal_scales(inner)
            .into_iter()
            .map(|alternate| DataType::Nullable(Box::new(alternate)))
            .collect(),
        DataType::Array(inner) => alternate_decimal_scales(inner)
            .into_iter()
            .map(|alternate| DataType::Array(Box::new(alternate)))
            .collect(),
        DataType::Map(inner) => alternate_decimal_scales(inner)
            .into_iter()
            .map(|alternate| DataType::Map(Box::new(alternate)))
            .collect(),
        DataType::Tuple(fields) => fields
            .iter()
            .enumerate()
            .flat_map(|(index, field)| {
                alternate_decimal_scales(field)
                    .into_iter()
                    .map(move |alternate| {
                        let mut alternate_fields = fields.clone();
                        alternate_fields[index] = alternate;
                        DataType::Tuple(alternate_fields)
                    })
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn persist_params(params: &[Scalar]) -> Result<Vec<AggregateFunctionParam>> {
    params
        .iter()
        .cloned()
        .map(AggregateFunctionParam::try_from)
        .collect()
}

struct MergeEval {
    nested: Box<dyn AggregateEval>,
    returns_state: bool,
    migration: Option<StateMigration>,
}

impl MergeEval {
    fn physical_input(&self, entry: &BlockEntry) -> (BlockEntry, Option<Bitmap>) {
        let validity = column_merge_validity(entry, None);
        let entry = entry.clone().remove_nullable();
        let entry = match entry {
            BlockEntry::Const(value, DataType::AggregateState(state), rows) => {
                BlockEntry::new_const_column(state.physical_type().clone(), value, rows)
            }
            entry => entry,
        };
        match self.migration {
            None => (entry, validity),
            Some(StateMigration::DropInputRowsFlag) => {
                remove_serialized_input_rows_flag(&entry, validity.as_ref())
            }
        }
    }
}

impl AggregateEval for MergeEval {
    fn init_state(&self, state: AggrState<'_>) {
        self.nested.init_state(state)
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let entry = &input.columns[0];
        let (state, validity) = self.physical_input(entry);
        let validity = match (validity, input.validity) {
            (Some(validity), Some(input_validity)) => Some(&validity & input_validity),
            (Some(validity), None) => Some(validity),
            (None, Some(input_validity)) => Some(input_validity.clone()),
            (None, None) => None,
        };
        let places = vec![input.state.addr; state.len()];
        self.nested.merge_serialized(MergeSerializedInput {
            states: AggregateStateSet::new(&places, input.state.loc),
            state: &state,
            filter: validity.as_ref(),
        })
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        let (state, validity) = self.physical_input(&input.columns[0]);
        let validity = combine_validity(validity, input.validity);
        self.nested.merge_serialized(MergeSerializedInput {
            states: input.states,
            state: &state,
            filter: validity.as_ref(),
        })
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let (state, validity) = self.physical_input(&input.columns[0]);
        if validity
            .as_ref()
            .is_some_and(|validity| !validity.get(input.row).unwrap())
        {
            return Ok(());
        }
        let state = state.slice(input.row..input.row + 1);
        let places = [input.state.addr];
        self.nested.merge_serialized(MergeSerializedInput {
            states: AggregateStateSet::new(&places, input.state.loc),
            state: &state,
            filter: None,
        })
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        self.nested.serialize(input)
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        self.nested.merge_serialized(input)
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        self.nested.merge_states(input)
    }

    fn merge_states_keys(&self, states: AggregateStateSet<'_>, rhs: &[StateAddr]) -> Result<()> {
        self.nested.merge_states_keys(states, rhs)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        if self.returns_state {
            let places = [input.state.addr];
            let builders = input.builder.as_tuple_mut().unwrap().as_mut_slice();
            self.nested.serialize(SerializeInput {
                states: AggregateStateSet::new(&places, input.state.loc),
                builders,
            })
        } else {
            self.nested.merge_result(input)
        }
    }

    fn merge_result_keys(
        &self,
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
    ) -> Result<()> {
        if self.returns_state {
            let builders = builder.as_tuple_mut().unwrap().as_mut_slice();
            self.nested.serialize(SerializeInput { states, builders })
        } else {
            self.nested.merge_result_keys(states, builder)
        }
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        if self.returns_state {
            self.merge_result(input)
        } else {
            self.nested.merge_result_read_only(input)
        }
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        unsafe { self.nested.drop_state(state) }
    }
}
