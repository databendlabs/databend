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
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnView;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateAddr;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate::AggrState;
pub use databend_common_expression::aggregate::aggregate_function::*;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::DataType;
use databend_common_expression::with_column_view_iter;

use super::serialized_scalar_at;

mod array_collect;
mod build_context;
mod combinator;
pub(crate) mod if_combinator;
mod input_rows;
pub(super) mod merge_combinator;
mod multi_arg_distinct;
pub(crate) mod multi_arg_nullable;
mod name_route;
mod null_argument_result;
mod sort_combinator;
pub(crate) mod state_combinator;
mod unary;
mod unary_distinct;
mod unary_nullable;

pub(super) use array_collect::ArrayCollectEval;
pub(super) use array_collect::ArrayCollectState;
pub(super) use combinator::Combinator;
pub(super) use combinator::IfCombinator;
pub(super) use combinator::MultiArgDistinctCombinator;
pub(super) use combinator::PlainCombinator;
pub(super) use combinator::StateCombinator;
pub(super) use combinator::UnaryDistinctCombinator;
pub(super) use merge_combinator::LegacySignatureResolver;
pub(super) use multi_arg_distinct::RowUniqEval;
pub(super) use multi_arg_distinct::RowUniqSet;
pub(super) use multi_arg_nullable::MultiArgOrNullEval;
pub(super) use multi_arg_nullable::MultiArgSkipNullEval;
pub(super) use name_route::*;
#[cfg(test)]
pub(super) use null_argument_result::try_create_null_argument_result_function;
pub(super) use unary::*;
pub(super) use unary_distinct::create_unary_distinct;
pub(super) use unary_nullable::UnaryOrNull;

/// Visits only items selected by `validity`, while keeping the no-validity
/// path as a direct iteration.
#[inline]
pub(super) fn for_each_selected<T>(
    items: impl IntoIterator<Item = T>,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(T),
) {
    match validity {
        Some(validity) => {
            for (item, selected) in items.into_iter().zip(validity.iter()) {
                if selected {
                    f(item);
                }
            }
        }
        None => {
            for item in items {
                f(item);
            }
        }
    }
}

/// Fallible variant of [`for_each_selected`].
#[inline]
pub(super) fn try_for_each_selected<T>(
    items: impl IntoIterator<Item = T>,
    validity: Option<&Bitmap>,
    mut f: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    match validity {
        Some(validity) => {
            for (item, selected) in items.into_iter().zip(validity.iter()) {
                if selected {
                    f(item)?;
                }
            }
        }
        None => {
            for item in items {
                f(item)?;
            }
        }
    }
    Ok(())
}

/// Per-row validity check matching [`column_merge_validity`], avoiding
/// full-block bitmap allocation/ANDing and `BlockEntry` cloning on single-row paths.
#[inline]
pub(super) fn entry_row_is_valid(entry: &BlockEntry, row: usize) -> bool {
    match entry {
        BlockEntry::Const(scalar, data_type, _) => !(scalar.is_null() && data_type.is_nullable()),
        BlockEntry::Column(Column::Nullable(c)) => c.validity().get(row).unwrap(),
        _ => true,
    }
}

/// Per-row non-null check matching `merge_entry_validity` / `merge_nullable_validity`.
#[inline]
pub(super) fn entry_row_is_not_null(entry: &BlockEntry, row: usize) -> bool {
    match entry {
        BlockEntry::Const(scalar, _, _) if scalar.is_null() => false,
        BlockEntry::Column(Column::Null { .. }) => false,
        BlockEntry::Column(Column::Nullable(c)) => c.validity().get(row).unwrap(),
        _ => true,
    }
}

/// Per-row boolean predicate check without allocating a block-sized validity bitmap.
#[inline]
pub(super) fn entry_row_is_true(entry: &BlockEntry, row: usize) -> bool {
    match entry {
        BlockEntry::Const(Scalar::Boolean(b), _, _) => *b,
        BlockEntry::Const(Scalar::Null, _, _) | BlockEntry::Column(Column::Null { .. }) => false,
        BlockEntry::Column(Column::Boolean(bits)) => bits.get(row).unwrap(),
        BlockEntry::Column(Column::Nullable(c)) => {
            c.validity().get(row).unwrap()
                && match c.column() {
                    Column::Boolean(bits) => bits.get(row).unwrap(),
                    other => matches!(other.index(row), Some(ScalarRef::Boolean(true))),
                }
        }
        other => matches!(other.index(row), Some(ScalarRef::Boolean(true))),
    }
}

#[inline]
pub(super) fn entry_is_nullable(entry: &BlockEntry) -> bool {
    matches!(
        entry,
        BlockEntry::Column(Column::Nullable(_)) | BlockEntry::Const(_, DataType::Nullable(_), _)
    )
}

#[inline]
pub(super) fn is_all_null_entry(entry: &BlockEntry) -> bool {
    matches!(
        entry,
        BlockEntry::Const(Scalar::Null, _, _) | BlockEntry::Column(Column::Null { .. })
    )
}

#[inline]
pub(super) fn strip_entry_nullable(entry: &BlockEntry) -> BlockEntry {
    match entry {
        BlockEntry::Column(Column::Nullable(c)) => BlockEntry::Column(c.column().clone()),
        other => other.clone().remove_nullable(),
    }
}

/// Strips `Nullable` wrappers from the first `strip_count` columns without heap
/// allocation for common 0-, 1-, and 2-argument aggregate calls.
#[inline]
pub(super) fn with_stripped_nullable<R>(
    columns: ProjectedBlock<'_>,
    strip_count: usize,
    f: impl FnOnce(ProjectedBlock<'_>) -> R,
) -> R {
    let needs_strip = columns.iter().take(strip_count).any(entry_is_nullable);
    if !needs_strip {
        return f(columns);
    }
    match columns.len() {
        1 => {
            let entry = if strip_count >= 1 {
                strip_entry_nullable(&columns[0])
            } else {
                columns[0].clone()
            };
            let slice = [entry];
            f((&slice[..]).into())
        }
        2 => {
            let e0 = if strip_count >= 1 {
                strip_entry_nullable(&columns[0])
            } else {
                columns[0].clone()
            };
            let e1 = if strip_count >= 2 {
                strip_entry_nullable(&columns[1])
            } else {
                columns[1].clone()
            };
            let slice = [e0, e1];
            f((&slice[..]).into())
        }
        _ => {
            let stripped: Vec<BlockEntry> = columns
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    if i < strip_count {
                        strip_entry_nullable(e)
                    } else {
                        e.clone()
                    }
                })
                .collect();
            f((&stripped).into())
        }
    }
}

/// Builds an implementation while retaining the complete external call contract.
pub(super) struct UnaryBuildContext<'a, C> {
    // Keep the complete call unchanged when adapting implementation inputs.
    call: RawAggregateCall<'a>,
    metadata: AggregateMetadata,
    combinator: C,
    input_type: DataType,
    state_settings: AggregateStateSettings,
}

pub(super) struct MultiArgBuildContext<'a, C> {
    call: RawAggregateCall<'a>,
    metadata: AggregateMetadata,
    combinator: C,
    input_types: Vec<DataType>,
    state_settings: AggregateStateSettings,
}

pub(super) struct DirectBuildContext<'a, C> {
    call: RawAggregateCall<'a>,
    metadata: AggregateMetadata,
    combinator: C,
    // Includes nullable types when the implementation handles NULL itself.
    input_types: &'a [DataType],
    state_settings: AggregateStateSettings,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum NullInput {
    #[default]
    /// The routing adaptors filter NULLs before invoking the implementation.
    Filter,
    /// The implementation owns NULL input handling; this does not imply retaining NULLs.
    Native,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StateCombinatorPlan {
    pub(crate) strip_nullable_input: bool,
    pub(crate) nullable_input_result_flag: bool,
}

pub(super) type UnaryBuildFn<C> = for<'a> fn(UnaryBuildContext<'a, C>) -> Result<AggregateCallRef>;

pub(super) type MultiArgBuildFn<C> =
    for<'a> fn(MultiArgBuildContext<'a, C>) -> Result<AggregateCallRef>;

pub(super) type DirectBuildFn<C> =
    for<'a> fn(DirectBuildContext<'a, C>) -> Result<AggregateCallRef>;

fn state_at<T>(state: AggrState<'_>, index: usize) -> &mut T
where T: Send + 'static {
    state.addr.next(state.loc[index].offset()).get::<T>()
}

pub(super) fn filter_state_places(
    states: &AggregateStateSet<'_>,
    filter: &Bitmap,
) -> Vec<StateAddr> {
    states
        .iter()
        .zip(filter.iter())
        .filter_map(|(state, valid)| valid.then_some(state.addr))
        .collect()
}

pub(super) fn combine_validity(left: Option<Bitmap>, right: Option<&Bitmap>) -> Option<Bitmap> {
    match (left, right) {
        (Some(left), Some(right)) => Some(&left & right),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right.clone()),
        (None, None) => None,
    }
}

fn write_state_at<T>(state: AggrState<'_>, index: usize, value: T)
where T: Send + 'static {
    state
        .addr
        .next(state.loc[index].offset())
        .write_state(value)
}

fn serialized_field_count(state: &BlockEntry) -> usize {
    match state.data_type() {
        DataType::Tuple(fields) => fields.len(),
        _ => 1,
    }
}

pub fn project_serialized_fields(state: &BlockEntry, start: usize, end: usize) -> BlockEntry {
    debug_assert!(start < end);
    match state {
        BlockEntry::Column(Column::Tuple(fields)) => {
            if end - start == 1 {
                fields[start].clone().into()
            } else {
                Column::Tuple(fields[start..end].to_vec()).into()
            }
        }
        BlockEntry::Const(Scalar::Tuple(values), DataType::Tuple(data_types), num_rows) => {
            if end - start == 1 {
                BlockEntry::new_const_column(
                    data_types[start].clone(),
                    values[start].clone(),
                    *num_rows,
                )
            } else {
                BlockEntry::new_const_column(
                    DataType::Tuple(data_types[start..end].to_vec()),
                    Scalar::Tuple(values[start..end].to_vec()),
                    *num_rows,
                )
            }
        }
        _ => {
            debug_assert_eq!(start, 0);
            debug_assert_eq!(end, 1);
            state.clone()
        }
    }
}

pub(crate) fn serialized_bool_at(state: &BlockEntry, row: usize, field: usize) -> bool {
    match serialized_scalar_at(state, row, field) {
        ScalarRef::Boolean(value) => value,
        other => unreachable!("expected serialized boolean field, got {other:?}"),
    }
}

pub(crate) fn serialized_binary_at(state: &BlockEntry, row: usize, field: usize) -> &[u8] {
    match serialized_scalar_at(state, row, field) {
        ScalarRef::Binary(value) => value,
        other => unreachable!("expected serialized binary field, got {other:?}"),
    }
}

pub fn combined_serialized_flag_filter(
    state: &BlockEntry,
    filter: Option<&Bitmap>,
    field: usize,
) -> Option<Bitmap> {
    if let Some(filter) = filter
        && filter.true_count() == 0
    {
        return (state.len() > 0).then(|| filter.clone());
    }

    let flag_column = match state {
        BlockEntry::Column(Column::Tuple(fields)) => Some(&fields[field]),
        BlockEntry::Column(column) => {
            debug_assert_eq!(field, 0);
            Some(column)
        }
        BlockEntry::Const(scalar, _, num_rows) => {
            let flag = match scalar {
                Scalar::Tuple(values) => match values.get(field) {
                    Some(Scalar::Boolean(flag)) => Some(*flag),
                    _ => None,
                },
                Scalar::Boolean(flag) if field == 0 => Some(*flag),
                _ => None,
            };
            if let Some(flag) = flag {
                return if flag {
                    filter.filter(|f| f.null_count() > 0).cloned()
                } else {
                    (*num_rows > 0).then(|| Bitmap::new_zeroed(*num_rows))
                };
            }
            None
        }
    };

    if let Some(Column::Boolean(flag_bitmap)) = flag_column {
        return if flag_bitmap.null_count() == 0 {
            filter.filter(|f| f.null_count() > 0).cloned()
        } else {
            Some(match filter {
                Some(filter) => filter & flag_bitmap,
                None => flag_bitmap.clone(),
            })
        };
    }

    let mut values = Vec::with_capacity(state.len());
    let mut has_false = false;
    for row in 0..state.len() {
        let value = filter.is_none_or(|filter| filter.get(row).unwrap())
            && serialized_bool_at(state, row, field);
        has_false |= !value;
        values.push(value);
    }
    has_false.then(|| Bitmap::from(values))
}

pub fn merge_serialized_field<S, T>(
    input: MergeSerializedInput<'_>,
    mut f: impl FnMut(&mut S, T::ScalarRef<'_>),
) -> Result<()>
where
    S: Send + 'static,
    T: AccessType,
{
    if input.filter.is_some_and(|filter| filter.true_count() == 0) {
        return Ok(());
    }
    let entry = project_serialized_fields(input.state, 0, 1);
    if let Ok(values) = entry.downcast::<T>() {
        return with_column_view_iter!(T, &values, |values| {
            input
                .states
                .for_each_state_value::<S, _>(values, input.filter, |state, value| f(state, value))
        });
    }
    input.try_for_each_state::<S>(|state, row| {
        let value = entry.index(row).unwrap();
        f(state, T::try_downcast_scalar(&value)?);
        Ok(())
    })
}

pub fn try_merge_serialized_values<S, T>(
    states: AggregateStateSet<'_>,
    values: &BlockEntry,
    filter: Option<&Bitmap>,
    mut f: impl FnMut(&mut S, T::ScalarRef<'_>) -> Result<()>,
) -> Result<()>
where
    S: Send + 'static,
    T: AccessType,
{
    if filter.is_some_and(|filter| filter.true_count() == 0) {
        return Ok(());
    }
    if let Ok(col) = values.downcast::<T>() {
        return with_column_view_iter!(T, &col, |col| {
            states.try_for_each_state_value::<S, _>(col, filter, |state, value| f(state, value))
        });
    }
    MergeSerializedInput {
        states,
        state: values,
        filter,
    }
    .try_for_each_state::<S>(|state, row| {
        let value = values.index(row).unwrap();
        f(state, T::try_downcast_scalar(&value)?)
    })
}

pub fn try_merge_serialized_field<S, T>(
    input: MergeSerializedInput<'_>,
    f: impl FnMut(&mut S, T::ScalarRef<'_>) -> Result<()>,
) -> Result<()>
where
    S: Send + 'static,
    T: AccessType,
{
    if input.filter.is_some_and(|filter| filter.true_count() == 0) {
        return Ok(());
    }
    let entry = project_serialized_fields(input.state, 0, 1);
    try_merge_serialized_values::<S, T>(input.states, &entry, input.filter, f)
}

pub fn try_merge_serialized_pair<S, T0, T1>(
    states: AggregateStateSet<'_>,
    state: &BlockEntry,
    filter: Option<&Bitmap>,
    field0: usize,
    field1: usize,
    mut f: impl FnMut(&mut S, T0::ScalarRef<'_>, T1::ScalarRef<'_>) -> Result<()>,
) -> Result<()>
where
    S: Send + 'static,
    T0: AccessType,
    T1: AccessType,
{
    if filter.is_some_and(|filter| filter.true_count() == 0) {
        return Ok(());
    }
    let entry0 = project_serialized_fields(state, field0, field0 + 1);
    let entry1 = project_serialized_fields(state, field1, field1 + 1);
    if let (Ok(col0), Ok(col1)) = (entry0.downcast::<T0>(), entry1.downcast::<T1>()) {
        return match (&col0, &col1) {
            (ColumnView::Column(col0), ColumnView::Column(col1)) => states
                .try_for_each_state_value::<S, _>(
                    T0::iter_column(col0).zip(T1::iter_column(col1)),
                    filter,
                    |state, (v0, v1)| f(state, v0, v1),
                ),
            _ => states.try_for_each_state_value::<S, _>(
                col0.iter().zip(col1.iter()),
                filter,
                |state, (v0, v1)| f(state, v0, v1),
            ),
        };
    }
    MergeSerializedInput {
        states,
        state,
        filter,
    }
    .try_for_each_state::<S>(|st, row| {
        let v0 = entry0.index(row).unwrap();
        let v1 = entry1.index(row).unwrap();
        f(
            st,
            T0::try_downcast_scalar(&v0)?,
            T1::try_downcast_scalar(&v1)?,
        )
    })
}

#[cfg(test)]
mod tests {
    use std::alloc::Layout;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_exception::Result;
    use databend_common_expression::FromData;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::aggregate::AggrStateType;
    use databend_common_expression::types::ArgType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::UInt64Type;

    use super::super::uniq::TypedUniqSet;
    use super::sort_combinator::AggregateSortState;
    use super::sort_combinator::SortEval;
    use super::unary_distinct::UnaryDistinctEval;
    use super::*;

    struct SumState {
        value: u64,
    }

    #[derive(Clone)]
    enum SumDropCounter {
        Shared(Arc<AtomicUsize>),
    }

    impl SumDropCounter {
        fn increment(&self) {
            match self {
                Self::Shared(drop_count) => {
                    drop_count.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    }

    struct SumInfo {
        drop_count: SumDropCounter,
    }

    struct SumEval {
        function_info: Arc<SumInfo>,
    }

    impl SumEval {
        fn new(function_info: Arc<SumInfo>) -> Self {
            Self { function_info }
        }

        fn add_value(state: &mut SumState, value: ScalarRef<'_>) {
            let ScalarRef::Number(NumberScalar::UInt64(value)) = value else {
                unreachable!()
            };
            state.value += value;
        }
    }

    impl AggregateEval for SumEval {
        fn init_state(&self, state: AggrState<'_>) {
            state.write(|| SumState { value: 0 });
        }

        fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
            let state = input.state.get::<SumState>();
            let values = input.columns[0].downcast::<UInt64Type>().unwrap();
            for_each_selected(0..input.columns.num_rows(), input.validity, |row| {
                state.value += values.index(row).unwrap();
            });
            Ok(())
        }

        fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
            try_for_each_selected(
                input.states.iter().enumerate(),
                input.validity,
                |(row, state)| {
                    self.accumulate_row(AccumulateRowInput {
                        state,
                        columns: input.columns,
                        row,
                    })
                },
            )
        }

        fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
            let value = input.columns[0].index(input.row).unwrap();
            Self::add_value(input.state.get::<SumState>(), value);
            Ok(())
        }

        fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
            for state in input.states.iter() {
                input.builders[0].push(ScalarRef::Number(NumberScalar::UInt64(
                    state.get::<SumState>().value,
                )));
            }
            Ok(())
        }

        fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
            for_each_selected(
                input.states.iter().enumerate(),
                input.filter,
                |(row, state)| {
                    Self::add_value(
                        state.get::<SumState>(),
                        serialized_scalar_at(input.state, row, 0),
                    );
                },
            );
            Ok(())
        }

        fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
            input.state.get::<SumState>().value += input.rhs.get::<SumState>().value;
            Ok(())
        }

        fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
            input.builder.push(ScalarRef::Number(NumberScalar::UInt64(
                input.state.get::<SumState>().value,
            )));
            Ok(())
        }

        unsafe fn drop_state(&self, state: AggrState<'_>) {
            self.function_info.drop_count.increment();
            unsafe { std::ptr::drop_in_place(state.get::<SumState>()) };
        }
    }

    fn plain_sum(drop_count: Arc<AtomicUsize>) -> impl AggregateEval {
        plain_sum_with_counter(SumDropCounter::Shared(drop_count))
    }

    fn plain_sum_with_counter(drop_count: SumDropCounter) -> impl AggregateEval {
        let function_info = sum_function_info(drop_count);
        SumEval::new(function_info)
    }

    fn sum_function_info(drop_count: SumDropCounter) -> Arc<SumInfo> {
        Arc::new(SumInfo { drop_count })
    }

    fn distinct_sum(drop_count: Arc<AtomicUsize>) -> impl AggregateEval {
        UnaryDistinctEval::<TypedUniqSet<UInt64Type>, false>::new(
            Box::new(plain_sum(drop_count)),
            UInt64Type::data_type(),
        )
    }

    fn distinct_sum_state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(
            vec![
                AggrStateType::Custom(Layout::new::<
                    unary_distinct::UnaryDistinctState<
                        super::super::uniq::TypedUniqSet<UInt64Type>,
                    >,
                >()),
                AggrStateType::Custom(Layout::new::<SumState>()),
            ],
            vec![StateSerdeItem::DataType(DataType::Array(Box::new(
                UInt64Type::data_type(),
            )))],
        )
        .with_manual_drop(true)
    }

    fn full_modifier_state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(
            vec![
                AggrStateType::Custom(Layout::new::<AggregateSortState>()),
                AggrStateType::Custom(Layout::new::<
                    unary_distinct::UnaryDistinctState<
                        super::super::uniq::TypedUniqSet<UInt64Type>,
                    >,
                >()),
                AggrStateType::Custom(Layout::new::<SumState>()),
                AggrStateType::Bool,
            ],
            vec![
                StateSerdeItem::Binary(None),
                StateSerdeItem::DataType(DataType::Array(Box::new(UInt64Type::data_type()))),
                StateSerdeItem::DataType(DataType::Boolean),
            ],
        )
        .with_manual_drop(true)
    }

    fn or_null_sum_state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(
            vec![
                AggrStateType::Custom(Layout::new::<SumState>()),
                AggrStateType::Bool,
            ],
            vec![
                StateSerdeItem::DataType(UInt64Type::data_type()),
                StateSerdeItem::DataType(DataType::Boolean),
            ],
        )
        .with_manual_drop(true)
    }

    #[test]
    fn state_adaptors_preserve_protocol_version() {
        let state = AggregateStateDescription::new(
            vec![AggrStateType::Custom(Layout::new::<SumState>())],
            vec![StateSerdeItem::DataType(UInt64Type::data_type())],
        )
        .with_state_version(7);

        assert_eq!(
            state_combinator::nullable_input_state_description(&state).state_version(),
            7
        );
        assert_eq!(
            sort_combinator::sort_state_description(&state).state_version(),
            7
        );
    }

    fn state_serde_data_type(item: &StateSerdeItem) -> DataType {
        match item {
            StateSerdeItem::DataType(data_type) => data_type.clone(),
            StateSerdeItem::Binary(_) => DataType::Binary,
        }
    }

    fn serialize_state(
        function: &AggregateCallRef,
        owner: &AggregateStateOwner,
    ) -> Result<BlockEntry> {
        let data_types = function
            .state()
            .serde_items()
            .iter()
            .map(state_serde_data_type)
            .collect::<Vec<_>>();
        let mut builders = data_types
            .iter()
            .map(|data_type| ColumnBuilder::with_capacity(data_type, 1))
            .collect::<Vec<_>>();
        function.serialize(owner.state_set(0), &mut builders)?;
        let columns = builders
            .into_iter()
            .map(ColumnBuilder::build)
            .collect::<Vec<_>>();
        Ok(if columns.len() == 1 {
            columns.into_iter().next().unwrap().into()
        } else {
            Column::Tuple(columns).into()
        })
    }

    fn full_modifier_order_by() -> Vec<AggregateRuntimeOrderByItem> {
        vec![AggregateRuntimeOrderByItem {
            input: AggregateRuntimeOrderByInput::SortKey { offset: 1 },
            data_type: UInt64Type::data_type(),
            asc: true,
            nulls_first: false,
        }]
    }

    fn full_modifier_function(
        drop_count: Arc<AtomicUsize>,
        order_by: Vec<AggregateRuntimeOrderByItem>,
    ) -> AggregateCallRef {
        let eval = MultiArgOrNullEval::new(SortEval::new(
            Box::new(distinct_sum(drop_count)),
            vec![UInt64Type::data_type(), UInt64Type::data_type()],
            order_by,
        ));
        Arc::new(AggregateCallInstance::new(
            AggregateSignature {
                name: "sum_probe_full_modifiers".to_string(),
                params: vec![],
                args_type: vec![UInt64Type::data_type()],
                distinct: true,
                order_by: vec![],
                return_type: UInt64Type::data_type().wrap_nullable(),
            },
            FunctionInputLayout::Identity,
            AggregateFeatures {
                eager_aggregation: EagerAggregation::Unsupported,
                supports_filter: false,
                sort_policy: SortPolicy::Required,
                distinct_policy: DistinctPolicy::Unsupported,
                ..Default::default()
            },
            full_modifier_state_description(),
            Box::new(eval),
        ))
    }

    fn full_modifier_entries() -> Vec<BlockEntry> {
        vec![
            UInt64Type::from_data(vec![2, 2, 5, 9, 0, 1]).into(),
            UInt64Type::from_data(vec![3, 1, 2, 0, 4, 5]).into(),
        ]
    }

    #[test]
    fn test_internal_accumulate_keys_honors_validity() -> Result<()> {
        let drop_count = Arc::new(AtomicUsize::new(0));
        let function: AggregateCallRef = Arc::new(AggregateCallInstance::new(
            AggregateSignature {
                name: "sum_probe_keyed_validity".to_string(),
                params: vec![],
                args_type: vec![UInt64Type::data_type()],
                distinct: false,
                order_by: vec![],
                return_type: UInt64Type::data_type(),
            },
            FunctionInputLayout::Identity,
            AggregateFeatures::default(),
            AggregateStateDescription::new(
                vec![AggrStateType::Custom(Layout::new::<SumState>())],
                vec![StateSerdeItem::DataType(UInt64Type::data_type())],
            )
            .with_manual_drop(true),
            Box::new(plain_sum(drop_count.clone())),
        ));
        let owners = (0..3)
            .map(|_| AggregateStateOwner::new(vec![function.clone()]))
            .collect::<Result<Vec<_>>>()?;
        let places = owners
            .iter()
            .map(|owner| owner.state(0).addr)
            .collect::<Vec<_>>();
        let entries = [UInt64Type::from_data(vec![10, 20, 30]).into()];
        let validity = Bitmap::from([true, false, true]);

        plain_sum(Arc::new(AtomicUsize::new(0))).accumulate_keys(AccumulateKeysInput {
            states: AggregateStateSet::new(&places, owners[0].state(0).loc),
            columns: (&entries).into(),
            validity: Some(&validity),
        })?;

        let values = owners
            .iter()
            .map(|owner| owner.state(0).get::<SumState>().value)
            .collect::<Vec<_>>();
        assert_eq!(values, vec![10, 0, 30]);

        drop(owners);
        assert_eq!(drop_count.load(Ordering::SeqCst), 3);
        Ok(())
    }

    #[test]
    fn test_or_null_emits_null_without_input_rows() -> Result<()> {
        let drop_count = Arc::new(AtomicUsize::new(0));
        let function: AggregateCallRef = Arc::new(AggregateCallInstance::new(
            AggregateSignature {
                name: "sum_probe_or_null".to_string(),
                params: vec![],
                args_type: vec![UInt64Type::data_type()],
                distinct: false,
                order_by: vec![],
                return_type: UInt64Type::data_type().wrap_nullable(),
            },
            FunctionInputLayout::Identity,
            AggregateFeatures::default(),
            or_null_sum_state_description(),
            Box::new(MultiArgOrNullEval::new(plain_sum(drop_count.clone()))),
        ));

        {
            let owner = AggregateStateOwner::new(vec![function.clone()])?;
            let mut builder =
                ColumnBuilder::with_capacity(&UInt64Type::data_type().wrap_nullable(), 1);
            function.merge_result(owner.state(0), &mut builder)?;
            let column = builder.build();
            assert_eq!(unsafe { column.index_unchecked(0) }, ScalarRef::Null);
        }

        assert_eq!(drop_count.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[test]
    fn test_distinct_serialized_merge_restores_key_set() -> Result<()> {
        let drop_count = Arc::new(AtomicUsize::new(0));
        let function: AggregateCallRef = Arc::new(AggregateCallInstance::new(
            AggregateSignature {
                name: "sum_probe_distinct".to_string(),
                params: vec![],
                args_type: vec![UInt64Type::data_type()],
                distinct: true,
                order_by: vec![],
                return_type: UInt64Type::data_type(),
            },
            FunctionInputLayout::Identity,
            AggregateFeatures {
                distinct_policy: DistinctPolicy::Unsupported,
                ..Default::default()
            },
            distinct_sum_state_description(),
            Box::new(distinct_sum(drop_count.clone())),
        ));

        {
            let source_owner = AggregateStateOwner::new(vec![function.clone()])?;
            let entries = [UInt64Type::from_data(vec![2, 2, 5]).into()];
            function.accumulate(source_owner.state(0), (&entries).into())?;
            let mut snapshot = ColumnBuilder::with_capacity(&UInt64Type::data_type(), 1);
            function.merge_result_read_only(source_owner.state(0), &mut snapshot)?;
            assert_eq!(
                snapshot.build().index(0).unwrap(),
                ScalarRef::Number(NumberScalar::UInt64(7))
            );
            let more = [UInt64Type::from_data(vec![5, 3]).into()];
            function.accumulate(source_owner.state(0), (&more).into())?;
            let mut snapshot = ColumnBuilder::with_capacity(&UInt64Type::data_type(), 1);
            function.merge_result_read_only(source_owner.state(0), &mut snapshot)?;
            assert_eq!(
                snapshot.build().index(0).unwrap(),
                ScalarRef::Number(NumberScalar::UInt64(10))
            );
            let serialized_state = serialize_state(&function, &source_owner)?;

            let serialized_owner = AggregateStateOwner::new(vec![function.clone()])?;
            function.merge_serialized(serialized_owner.state_set(0), &serialized_state)?;

            let mut builder = ColumnBuilder::with_capacity(&UInt64Type::data_type(), 1);
            function.merge_result(serialized_owner.state(0), &mut builder)?;
            let column = builder.build();
            assert_eq!(
                unsafe { column.index_unchecked(0) },
                ScalarRef::Number(NumberScalar::UInt64(10))
            );
        }

        assert_eq!(drop_count.load(Ordering::SeqCst), 3);
        Ok(())
    }

    #[test]
    fn test_intrusive_modifiers_compose_as_concrete_evals() -> Result<()> {
        let drop_count = Arc::new(AtomicUsize::new(0));
        let function = full_modifier_function(drop_count.clone(), full_modifier_order_by());

        {
            let owner = AggregateStateOwner::new(vec![function.clone()])?;
            let entries = full_modifier_entries();

            function.accumulate(owner.state(0), (&entries).into())?;

            let mut builder =
                ColumnBuilder::with_capacity(&UInt64Type::data_type().wrap_nullable(), 1);
            function.merge_result(owner.state(0), &mut builder)?;
            let column = builder.build();
            assert_eq!(
                unsafe { column.index_unchecked(0) },
                ScalarRef::Number(NumberScalar::UInt64(17))
            );
        }

        {
            let left = AggregateStateOwner::new(vec![function.clone()])?;
            let right = AggregateStateOwner::new(vec![function.clone()])?;
            let left_entries: Vec<BlockEntry> = vec![
                UInt64Type::from_data(vec![2, 5]).into(),
                UInt64Type::from_data(vec![1, 2]).into(),
            ];
            function.accumulate(left.state(0), (&left_entries).into())?;

            let right_entries: Vec<BlockEntry> = vec![
                UInt64Type::from_data(vec![2, 1]).into(),
                UInt64Type::from_data(vec![0, 3]).into(),
            ];
            function.accumulate(right.state(0), (&right_entries).into())?;

            function.merge_states(left.state(0), right.state(0))?;

            let mut builder =
                ColumnBuilder::with_capacity(&UInt64Type::data_type().wrap_nullable(), 1);
            function.merge_result(left.state(0), &mut builder)?;
            let column = builder.build();
            assert_eq!(
                unsafe { column.index_unchecked(0) },
                ScalarRef::Number(NumberScalar::UInt64(8))
            );
        }

        {
            let source_owner = AggregateStateOwner::new(vec![function.clone()])?;
            let entries: Vec<BlockEntry> = vec![
                UInt64Type::from_data(vec![2, 2, 5, 9, 0, 1]).into(),
                UInt64Type::from_data(vec![3, 1, 2, 0, 4, 5]).into(),
            ];

            function.accumulate(source_owner.state(0), (&entries).into())?;
            let serialized_state = serialize_state(&function, &source_owner)?;

            let serialized_owner = AggregateStateOwner::new(vec![function.clone()])?;
            function.merge_serialized(serialized_owner.state_set(0), &serialized_state)?;

            let mut builder =
                ColumnBuilder::with_capacity(&UInt64Type::data_type().wrap_nullable(), 1);
            function.merge_result(serialized_owner.state(0), &mut builder)?;
            let column = builder.build();
            assert_eq!(
                unsafe { column.index_unchecked(0) },
                ScalarRef::Number(NumberScalar::UInt64(17))
            );
        }

        assert_eq!(drop_count.load(Ordering::SeqCst), 8);
        Ok(())
    }

    #[test]
    fn test_sorted_window_results_drop_previous_inner_state() -> Result<()> {
        let drop_count = Arc::new(AtomicUsize::new(0));
        let function = full_modifier_function(drop_count.clone(), full_modifier_order_by());
        let owner = AggregateStateOwner::new(vec![function.clone()])?;
        let entries = full_modifier_entries();
        let mut builder =
            ColumnBuilder::with_capacity(&UInt64Type::data_type().wrap_nullable(), 12);

        let expected = [2, 2, 7, 16, 16, 17];
        for (row, expected) in expected.into_iter().enumerate() {
            function.accumulate_row(owner.state(0), (&entries).into(), row)?;
            // Repeated reads must preserve the sort buffer while releasing each
            // previous inner state, including the initial empty state.
            for read in 0..2 {
                function.merge_result_read_only(owner.state(0), &mut builder)?;
                assert_eq!(drop_count.load(Ordering::SeqCst), row * 2 + read + 1);
            }
            let column = builder.clone().build();
            assert_eq!(
                column.index(row * 2),
                Some(ScalarRef::Number(NumberScalar::UInt64(expected)))
            );
            assert_eq!(column.index(row * 2), column.index(row * 2 + 1));
        }
        drop(owner);
        assert_eq!(drop_count.load(Ordering::SeqCst), 13);
        Ok(())
    }
}
