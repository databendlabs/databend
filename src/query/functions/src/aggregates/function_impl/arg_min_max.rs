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
use std::cmp::Ordering;
use std::marker::PhantomData;

use argminmax::ArgMinMax;
use argminmax::ArgMinMaxMasked;
use argminmax::NaNArgMinMax;
use argminmax::NaNArgMinMaxMasked;
use borsh::BorshDeserialize;
use borsh::BorshSerialize;
use databend_common_column::binview::ViewProbe;
use databend_common_column::bitmap::TrueIdxIter;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnView;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::Decimal;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::EmptyArrayType;
use databend_common_expression::types::EmptyMapType;
use databend_common_expression::types::F32;
use databend_common_expression::types::F64;
use databend_common_expression::types::NullType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringColumn;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::ValueType;
use databend_common_expression::with_number_mapped_type;
use num_traits::Float;

use super::AggregateRegistration;
use super::adaptors::*;
use super::min_max_any::TYPE_MAX;
use super::min_max_any::TYPE_MIN;

struct ArgMinMaxBuilder;

impl ArgMinMaxBuilder {
    fn register(registry: &mut AggregateRegistry) {
        NameRoute::new(
            &["arg_min", "min_by"],
            ArgMinMaxBuilder::arg_min_max_arguments(),
            ArgMinMaxBuilder::ARG_MIN_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::multi_arg(false, Self::create::<TYPE_MIN>))
        .then(MergeRoute::multi_arg(true, Self::create::<TYPE_MIN>))
        .then(PlainRoute::multi_arg(Self::create::<TYPE_MIN>))
        .then(IfRoute::multi_arg(Self::create::<TYPE_MIN>))
        .then(StateRoute::multi_arg(Self::create::<TYPE_MIN>))
        .then(DistinctAliasRoute::multi_arg(Self::create::<TYPE_MIN>))
        .register(registry);
        NameRoute::new(
            &["arg_max", "max_by"],
            ArgMinMaxBuilder::arg_min_max_arguments(),
            ArgMinMaxBuilder::ARG_MAX_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::multi_arg(false, Self::create::<TYPE_MAX>))
        .then(MergeRoute::multi_arg(true, Self::create::<TYPE_MAX>))
        .then(PlainRoute::multi_arg(Self::create::<TYPE_MAX>))
        .then(IfRoute::multi_arg(Self::create::<TYPE_MAX>))
        .then(StateRoute::multi_arg(Self::create::<TYPE_MAX>))
        .then(DistinctAliasRoute::multi_arg(Self::create::<TYPE_MAX>))
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: ArgMinMaxBuilder::register,
    }
}

impl ArgMinMaxBuilder {
    fn arg_min_max_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any(), ArgumentPattern::any()])
    }

    const ARG_MIN_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns the argument associated with the minimum value",
            definition: "arg_min(arg, value)",
            example: "select arg_min(name, score) from t",
        },
    };

    const ARG_MAX_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns the argument associated with the maximum value",
            definition: "arg_max(arg, value)",
            example: "select arg_max(name, score) from t",
        },
    };
}

#[derive(Clone)]
enum ArgSlot {
    String(String),
    Number(NumberScalar),
    Boolean(bool),
    Date(i32),
    Timestamp(i64),
    Boxed(Box<Scalar>),
}

impl ArgSlot {
    #[inline]
    fn from_scalar_ref(scalar: ScalarRef<'_>) -> Self {
        match scalar {
            ScalarRef::String(v) => ArgSlot::String(v.to_owned()),
            ScalarRef::Number(v) => ArgSlot::Number(v),
            ScalarRef::Boolean(v) => ArgSlot::Boolean(v),
            ScalarRef::Date(v) => ArgSlot::Date(v),
            ScalarRef::Timestamp(v) => ArgSlot::Timestamp(v),
            other => ArgSlot::Boxed(Box::new(other.to_owned())),
        }
    }

    #[inline]
    fn update_string(&mut self, value: &str) {
        match self {
            ArgSlot::String(buf) => {
                buf.clear();
                buf.push_str(value);
            }
            _ => *self = ArgSlot::String(value.to_owned()),
        }
    }

    #[inline]
    fn update_scalar_ref(&mut self, scalar: ScalarRef<'_>) {
        match (self, scalar) {
            (ArgSlot::String(buf), ScalarRef::String(v)) => {
                buf.clear();
                buf.push_str(v);
            }
            (slot, other) => *slot = Self::from_scalar_ref(other),
        }
    }

    #[inline]
    fn as_scalar_ref(&self) -> ScalarRef<'_> {
        match self {
            ArgSlot::String(v) => ScalarRef::String(v.as_str()),
            ArgSlot::Number(v) => ScalarRef::Number(*v),
            ArgSlot::Boolean(v) => ScalarRef::Boolean(*v),
            ArgSlot::Date(v) => ScalarRef::Date(*v),
            ArgSlot::Timestamp(v) => ScalarRef::Timestamp(*v),
            ArgSlot::Boxed(v) => (**v).as_ref(),
        }
    }
}

pub(super) struct ArgMinMaxState<V, const CMP_TYPE: u8>
where V: ValueType
{
    data: Option<(V::Scalar, ArgSlot)>,
}

impl<V, const CMP_TYPE: u8> Default for ArgMinMaxState<V, CMP_TYPE>
where V: ValueType
{
    fn default() -> Self {
        Self { data: None }
    }
}

impl<V, const CMP_TYPE: u8> ArgMinMaxState<V, CMP_TYPE>
where
    V: ExtremeValue,
    V::Scalar: BorshSerialize + BorshDeserialize,
    for<'a, 'b> V::ScalarRef<'a>: PartialOrd<V::ScalarRef<'b>>,
{
    pub fn state_description(
        arg_type: DataType,
        value_type: DataType,
    ) -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(BooleanType::data_type()),
            StateSerdeItem::DataType(value_type),
            StateSerdeItem::DataType(arg_type),
        ])
        .with_manual_drop(true)
    }

    #[inline]
    fn add(&mut self, value: V::ScalarRef<'_>, arg: ScalarRef<'_>) {
        if self.should_change(&value) {
            self.set_scalar_ref(value, arg);
        }
    }

    #[inline]
    fn set_string(&mut self, value: V::ScalarRef<'_>, arg: &str) {
        match &mut self.data {
            Some((cur_val, cur_arg)) => {
                *cur_val = V::to_owned_scalar(value);
                cur_arg.update_string(arg);
            }
            None => self.data = Some((V::to_owned_scalar(value), ArgSlot::String(arg.to_owned()))),
        }
    }

    #[inline]
    fn set_scalar_ref(&mut self, value: V::ScalarRef<'_>, arg: ScalarRef<'_>) {
        match &mut self.data {
            Some((cur_val, cur_arg)) => {
                *cur_val = V::to_owned_scalar(value);
                cur_arg.update_scalar_ref(arg);
            }
            None => self.data = Some((V::to_owned_scalar(value), ArgSlot::from_scalar_ref(arg))),
        }
    }

    fn add_batch(&mut self, args: &BlockEntry, values: ColumnView<V>, validity: Option<&Bitmap>) {
        let candidate = match (
            batch_extreme_row::<V, CMP_TYPE>(&values, validity),
            validity,
        ) {
            (ExtremeRow::Row(row), _) => Some((row, values.index(row).unwrap())),
            (ExtremeRow::NoValidRow, _) => None,
            (ExtremeRow::Fallback, Some(validity)) => values
                .iter()
                .enumerate()
                .zip(validity.iter())
                .filter_map(|(item, valid)| valid.then_some(item))
                .reduce(|current, (row, value)| {
                    if should_change::<V, CMP_TYPE>(&current.1, &value) {
                        (row, value)
                    } else {
                        current
                    }
                }),
            (ExtremeRow::Fallback, None) => {
                values.iter().enumerate().reduce(|current, (row, value)| {
                    if should_change::<V, CMP_TYPE>(&current.1, &value) {
                        (row, value)
                    } else {
                        current
                    }
                })
            }
        };
        // Read and copy the argument only for the batch winner, and retain the
        // existing argument on ties, just as in the row and merge paths.
        if let Some((row, value)) = candidate
            && self.should_change(&value)
        {
            self.set_scalar_ref(value, args.index(row).unwrap());
        }
    }

    #[inline]
    fn should_change(&self, value: &V::ScalarRef<'_>) -> bool {
        match &self.data {
            Some((current, _)) => should_change::<V, CMP_TYPE>(&V::to_scalar_ref(current), value),
            None => true,
        }
    }

    fn merge(&mut self, rhs: &Self) {
        if let Some((value, arg)) = &rhs.data
            && self.should_change(&V::to_scalar_ref(value))
        {
            self.set_scalar_ref(V::to_scalar_ref(value), arg.as_scalar_ref());
        }
    }

    fn merge_result(&self, builder: &mut ColumnBuilder) {
        match &self.data {
            Some((_, arg)) => builder.push(arg.as_scalar_ref()),
            None => builder.push_default(),
        }
    }
}

fn should_change<V, const CMP_TYPE: u8>(
    current: &V::ScalarRef<'_>,
    value: &V::ScalarRef<'_>,
) -> bool
where
    V: ValueType,
    for<'a, 'b> V::ScalarRef<'a>: PartialOrd<V::ScalarRef<'b>>,
{
    match CMP_TYPE {
        TYPE_MIN => matches!(current.partial_cmp(value), Some(Ordering::Greater)),
        TYPE_MAX => matches!(current.partial_cmp(value), Some(Ordering::Less)),
        _ => unreachable!(),
    }
}

/// The result of a batch extreme-row kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExtremeRow {
    /// The first row holding the minimum, or the maximum.
    Row(usize),
    /// No row of the batch is valid, so the batch changes nothing.
    NoValidRow,
    /// The kernel does not handle this type or batch: use the generic loop.
    Fallback,
}

/// Batch extreme-row selection for the value types of `min`, `max`, `arg_min` and `arg_max`.
/// Types without a batch kernel leave the batch to the generic loop.
pub(super) trait ExtremeValue: ValueType {
    fn extreme_row(_values: &Self::Column, _validity: Option<&Bitmap>, _max: bool) -> ExtremeRow {
        ExtremeRow::Fallback
    }
}

impl ExtremeValue for StringType {
    fn extreme_row(values: &Self::Column, validity: Option<&Bitmap>, max: bool) -> ExtremeRow {
        if max {
            string_extreme_row::<true>(values, validity)
        } else {
            string_extreme_row::<false>(values, validity)
        }
    }
}

/// The first row holding the minimum, or the maximum if `MAX`, of a string column among the
/// rows set in `validity`.
///
/// The running extreme is kept as a probe, so each row is compared by its view and reads its
/// bytes only when the length and the first bytes do not decide. A row that replaces the extreme
/// rebuilds the probe from its bytes: copying the column's view instead, or comparing both rows
/// in place, measured 13-18% slower for `min` on long values.
fn string_extreme_row<const MAX: bool>(
    values: &StringColumn,
    validity: Option<&Bitmap>,
) -> ExtremeRow {
    let mut rows = TrueIdxIter::new(values.len(), validity);
    let Some(mut best) = rows.next() else {
        return ExtremeRow::NoValidRow;
    };
    // SAFETY: `TrueIdxIter` yields rows below `values.len()`.
    let mut probe = ViewProbe::new(unsafe { values.index_unchecked_bytes(best) });
    for row in rows {
        let order = values.compare_probe(row, &probe);
        if if MAX { order.is_gt() } else { order.is_lt() } {
            best = row;
            probe = ViewProbe::new(unsafe { values.index_unchecked_bytes(row) });
        }
    }
    ExtremeRow::Row(best)
}

impl ExtremeValue for BooleanType {}
impl ExtremeValue for NullType {}
impl ExtremeValue for EmptyArrayType {}
impl ExtremeValue for EmptyMapType {}
impl ExtremeValue for AnyType {}
impl<D: Decimal> ExtremeValue for DecimalType<D> {}

macro_rules! impl_int_extreme_row {
    ($($t:ty),* $(,)?) => {$(
        impl ExtremeValue for $t {
            fn extreme_row(
                values: &Self::Column,
                validity: Option<&Bitmap>,
                max: bool,
            ) -> ExtremeRow {
                int_extreme_row(values.as_slice(), validity, max)
            }
        }
    )*};
}

impl_int_extreme_row!(
    NumberType<i8>,
    NumberType<i16>,
    NumberType<i32>,
    NumberType<i64>,
    NumberType<u8>,
    NumberType<u16>,
    NumberType<u32>,
    NumberType<u64>,
    DateType,
    TimestampType,
);

macro_rules! impl_float_extreme_row {
    ($($ordered:ty => $float:ty),* $(,)?) => {$(
        impl ExtremeValue for NumberType<$ordered> {
            fn extreme_row(
                values: &Self::Column,
                validity: Option<&Bitmap>,
                max: bool,
            ) -> ExtremeRow {
                // SAFETY: OrderedFloat is #[repr(transparent)].
                let values = unsafe {
                    std::mem::transmute::<&[$ordered], &[$float]>(values.as_slice())
                };
                float_extreme_row(values, validity, max)
            }
        }
    )*};
}

impl_float_extreme_row!(F32 => f32, F64 => f64);

/// The row of the first minimum (`TYPE_MIN`) or maximum, if a batch kernel can select it.
/// Constants and encoded columns use the generic loop.
pub(super) fn batch_extreme_row<V: ExtremeValue, const CMP_TYPE: u8>(
    values: &ColumnView<V>,
    validity: Option<&Bitmap>,
) -> ExtremeRow {
    match values {
        _ if values.is_empty() => ExtremeRow::NoValidRow,
        ColumnView::Column(col) => V::extreme_row(col, validity, CMP_TYPE == TYPE_MAX),
        _ => ExtremeRow::Fallback,
    }
}

fn int_extreme_row<T>(values: &[T], validity: Option<&Bitmap>, max: bool) -> ExtremeRow
where for<'a> &'a [T]: ArgMinMax + ArgMinMaxMasked {
    let row = match (validity.map(Bitmap::as_slice), max) {
        (None, false) => Some(values.argmin()),
        (None, true) => Some(values.argmax()),
        (Some((bytes, offset, _)), false) => values.argmin_masked(bytes, offset),
        (Some((bytes, offset, _)), true) => values.argmax_masked(bytes, offset),
    };
    row.map_or(ExtremeRow::NoValidRow, ExtremeRow::Row)
}

/// F32 and F64 treat -0.0 as equal to 0.0, as argminmax does, and put NaN above every
/// number. So the minimum skips NaN (`argmin`), and the maximum is a NaN when there
/// is one (`nanargmax`). A NaN row goes to the generic loop: with NaNs of different
/// bits, `nanargmax` can return a NaN after the first one.
fn float_extreme_row<T: Float>(values: &[T], validity: Option<&Bitmap>, max: bool) -> ExtremeRow
where for<'a> &'a [T]: ArgMinMax + ArgMinMaxMasked + NaNArgMinMax + NaNArgMinMaxMasked {
    let row = match (validity.map(Bitmap::as_slice), max) {
        (None, false) => Some(values.argmin()),
        (None, true) => Some(values.nanargmax()),
        (Some((bytes, offset, _)), false) => values.argmin_masked(bytes, offset),
        (Some((bytes, offset, _)), true) => values.nanargmax_masked(bytes, offset),
    };
    match row {
        None => ExtremeRow::NoValidRow,
        Some(row) if values[row].is_nan() => ExtremeRow::Fallback,
        Some(row) => ExtremeRow::Row(row),
    }
}

impl ArgMinMaxBuilder {
    fn create<const CMP_TYPE: u8>(build: MultiArgBuildContext<'_>) -> Result<AggregateCallRef> {
        let arg_type = build.args_type()[0].clone();
        let value_type = build.args_type()[1].clone();
        match &value_type {
            DataType::String => {
                Self::create_instance::<StringType, CMP_TYPE>(build, arg_type, value_type)
            }
            DataType::Boolean => {
                Self::create_instance::<BooleanType, CMP_TYPE>(build, arg_type, value_type)
            }
            DataType::Timestamp => {
                Self::create_instance::<TimestampType, CMP_TYPE>(build, arg_type, value_type)
            }
            DataType::Date => {
                Self::create_instance::<DateType, CMP_TYPE>(build, arg_type, value_type)
            }
            DataType::Number(_) => {
                with_number_mapped_type!(|NUM| match &value_type {
                    DataType::Number(NumberDataType::NUM) => {
                        Self::create_instance::<NumberType<NUM>, CMP_TYPE>(
                            build, arg_type, value_type,
                        )
                    }
                    _ => unreachable!(),
                })
            }
            _ => Self::create_instance::<AnyType, CMP_TYPE>(build, arg_type, value_type),
        }
    }

    fn create_instance<V, const CMP_TYPE: u8>(
        build: MultiArgBuildContext<'_>,
        arg_type: DataType,
        value_type: DataType,
    ) -> Result<AggregateCallRef>
    where
        V: ExtremeValue,
        V::Scalar: BorshSerialize + BorshDeserialize,
        for<'a, 'b> V::ScalarRef<'a>: PartialOrd<V::ScalarRef<'b>>,
    {
        let state = ArgMinMaxState::<V, CMP_TYPE>::state_description(arg_type.clone(), value_type);
        let eval = ArgMinMaxEval::<V, CMP_TYPE>::new();
        build.create_multi_arg_or_null(arg_type.wrap_nullable(), state, eval)
    }
}

struct ArgMinMaxEval<V, const CMP_TYPE: u8>
where V: ValueType
{
    _p: PhantomData<fn(V)>,
}

impl<V, const CMP_TYPE: u8> ArgMinMaxEval<V, CMP_TYPE>
where V: ValueType
{
    fn new() -> Self {
        Self { _p: PhantomData }
    }
}

impl<V, const CMP_TYPE: u8> AggregateEval for ArgMinMaxEval<V, CMP_TYPE>
where
    V: ExtremeValue,
    V::Scalar: BorshSerialize + BorshDeserialize,
    for<'a, 'b> V::ScalarRef<'a>: PartialOrd<V::ScalarRef<'b>>,
{
    fn init_state(&self, state: AggrState<'_>) {
        state.write(ArgMinMaxState::<V, CMP_TYPE>::default);
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let args = &input.columns[0];
        let values = input.columns[1].downcast::<V>().unwrap();
        input
            .state
            .get::<ArgMinMaxState<V, CMP_TYPE>>()
            .add_batch(args, values, input.validity);
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        let args = &input.columns[0];
        let values = input.columns[1].downcast::<V>().unwrap();
        match (args, &values) {
            (BlockEntry::Column(Column::String(str_col)), ColumnView::Column(val_col)) => input
                .states
                .for_each_state_value::<ArgMinMaxState<V, CMP_TYPE>, _>(
                    V::iter_column(val_col).enumerate(),
                    input.validity,
                    |state, (row, value)| {
                        if state.should_change(&value) {
                            // SAFETY: `row` comes from enumerating a column of equal length.
                            let arg = unsafe { str_col.index_unchecked(row) };
                            state.set_string(value, arg);
                        }
                    },
                ),
            (BlockEntry::Column(Column::String(str_col)), view) => input
                .states
                .for_each_state_value::<ArgMinMaxState<V, CMP_TYPE>, _>(
                    view.iter().enumerate(),
                    input.validity,
                    |state, (row, value)| {
                        if state.should_change(&value) {
                            // SAFETY: `row` comes from enumerating a column of equal length.
                            let arg = unsafe { str_col.index_unchecked(row) };
                            state.set_string(value, arg);
                        }
                    },
                ),
            (_, ColumnView::Column(val_col)) => input
                .states
                .for_each_state_value::<ArgMinMaxState<V, CMP_TYPE>, _>(
                    V::iter_column(val_col).enumerate(),
                    input.validity,
                    |state, (row, value)| {
                        if state.should_change(&value) {
                            state.set_scalar_ref(value, args.index(row).unwrap());
                        }
                    },
                ),
            (_, view) => input
                .states
                .for_each_state_value::<ArgMinMaxState<V, CMP_TYPE>, _>(
                    view.iter().enumerate(),
                    input.validity,
                    |state, (row, value)| {
                        if state.should_change(&value) {
                            state.set_scalar_ref(value, args.index(row).unwrap());
                        }
                    },
                ),
        }
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let arg = input.columns[0].index(input.row).unwrap();
        let values = input.columns[1].downcast::<V>().unwrap();
        let value = values.index(input.row).unwrap();
        input
            .state
            .get::<ArgMinMaxState<V, CMP_TYPE>>()
            .add(value, arg);
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let (flag_builders, builders) = input.builders.split_at_mut(1);
        let (value_builders, arg_builders) = builders.split_at_mut(1);
        let mut flag_builder = BooleanType::downcast_builder(&mut flag_builders[0]);
        let mut value_builder = V::downcast_builder(&mut value_builders[0]);
        let arg_builder = &mut arg_builders[0];
        input
            .states
            .try_for_each_state::<ArgMinMaxState<V, CMP_TYPE>>(None, |state| {
                match &state.data {
                    Some((value, arg)) => {
                        flag_builder.push_item(true);
                        value_builder.push_item(V::to_scalar_ref(value));
                        arg_builder.push(arg.as_scalar_ref());
                    }
                    None => {
                        flag_builder.push_item(false);
                        value_builder.push_default();
                        arg_builder.push_default();
                    }
                }
                Ok(())
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        let flag_filter = combined_serialized_flag_filter(input.state, input.filter, 0);
        try_merge_serialized_pair::<ArgMinMaxState<V, CMP_TYPE>, V, AnyType>(
            input.states,
            input.state,
            flag_filter.as_ref(),
            1,
            2,
            |state, value, arg| {
                state.add(value, arg);
                Ok(())
            },
        )
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<ArgMinMaxState<V, CMP_TYPE>>();
        let rhs = input.rhs.get::<ArgMinMaxState<V, CMP_TYPE>>();
        state.merge(rhs);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        input
            .state
            .get::<ArgMinMaxState<V, CMP_TYPE>>()
            .merge_result(input.builder);
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<ArgMinMaxState<V, CMP_TYPE>>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::Number;
    use databend_common_expression::types::ReturnType;

    use super::*;

    fn check_batch<const CMP: u8>(values: Vec<i64>) {
        let mut state = ArgMinMaxState::<Int64Type, CMP>::default();
        let args: BlockEntry = StringType::upcast_column(StringType::column_from_iter(
            ["filtered", "first", "tie", "worse"]
                .into_iter()
                .map(str::to_owned),
            &[],
        ))
        .into();
        let validity: Bitmap = [false, true, true, true].into_iter().collect();
        state.add_batch(&args, ColumnView::Column(values.into()), Some(&validity));
        assert_eq!(
            state.data.as_ref().unwrap().1.as_scalar_ref(),
            ScalarRef::String("first")
        );
        let winner = state.data.as_ref().unwrap().0;
        let tie_args =
            BlockEntry::Const(Scalar::String("later tie".to_owned()), DataType::String, 2);
        state.add_batch(&tie_args, ColumnView::Const(winner, 2), None);
        assert_eq!(
            state.data.as_ref().unwrap().1.as_scalar_ref(),
            ScalarRef::String("first")
        );
        let invalid: Bitmap = [false, false].into_iter().collect();
        let invalid_args =
            BlockEntry::Const(Scalar::String("invalid".to_owned()), DataType::String, 2);
        state.add_batch(
            &invalid_args,
            ColumnView::Const(if CMP == TYPE_MIN { i64::MIN } else { i64::MAX }, 2),
            Some(&invalid),
        );
        assert_eq!(
            state.data.as_ref().unwrap().1.as_scalar_ref(),
            ScalarRef::String("first")
        );
        let empty_args = BlockEntry::Const(Scalar::String("empty".to_owned()), DataType::String, 0);
        state.add_batch(&empty_args, ColumnView::Const(0, 0), None);
        assert_eq!(
            state.data.as_ref().unwrap().1.as_scalar_ref(),
            ScalarRef::String("first")
        );
    }

    #[test]
    fn batch_winner_and_ties() {
        check_batch::<TYPE_MIN>(vec![-100, 1, 1, 2]);
        check_batch::<TYPE_MAX>(vec![100, 2, 2, 1]);
    }

    /// The row that the generic loop of `add_batch` picks.
    fn generic_extreme_row<T: Number, const CMP: u8>(
        values: &[T],
        validity: Option<&Bitmap>,
    ) -> Option<usize> {
        (0..values.len())
            .filter(|&row| validity.is_none_or(|v| v.get_bit(row)))
            .reduce(|best, row| {
                match should_change::<NumberType<T>, CMP>(&values[best], &values[row]) {
                    true => row,
                    false => best,
                }
            })
    }

    /// Compatibility with the old loop, including the final result after NaN fallback.
    /// Hand-computed semantic cases live in tests/it/aggregates/arg_min_max.rs.
    fn check_batch_matches_generic<T, const CMP: u8>(values: &[T], validity: Option<&Bitmap>)
    where
        T: Number + BorshSerialize + BorshDeserialize,
        for<'a> NumberType<T>: ExtremeValue<Column = Buffer<T>, Scalar = T, ScalarRef<'a> = T>,
    {
        let expected = generic_extreme_row::<T, CMP>(values, validity).map(|row| {
            Scalar::Number(databend_common_expression::types::NumberScalar::Int64(
                row as i64,
            ))
        });
        let args: BlockEntry =
            Int64Type::from_data((0..values.len() as i64).collect::<Vec<_>>()).into();
        let view = ColumnView::<NumberType<T>>::Column(values.to_vec().into());
        let mut state = ArgMinMaxState::<NumberType<T>, CMP>::default();
        state.add_batch(&args, view, validity);
        assert_eq!(
            state.data.map(|(_, arg)| arg.as_scalar_ref().to_owned()),
            expected,
            "CMP {CMP} {values:?} {validity:?}",
        );
    }

    /// Wiring checks only: these do not establish which CPU instructions the library uses.
    #[test]
    fn numeric_plain_columns_have_fast_path() {
        macro_rules! check_integer {
            ($($t:ty),* $(,)?) => {$(
                let values = ColumnView::<$t>::Column(vec![1, 3, 3].into());
                assert_eq!(batch_extreme_row::<_, TYPE_MIN>(&values, None), ExtremeRow::Row(0));
                assert_eq!(batch_extreme_row::<_, TYPE_MAX>(&values, None), ExtremeRow::Row(1));
            )*};
        }
        check_integer!(
            NumberType<i8>,
            NumberType<i16>,
            NumberType<i32>,
            NumberType<i64>,
            NumberType<u8>,
            NumberType<u16>,
            NumberType<u32>,
            NumberType<u64>,
            DateType,
            TimestampType,
        );
        let f32s =
            ColumnView::<NumberType<F32>>::Column(vec![F32::from(1.0), F32::from(3.0)].into());
        assert_eq!(
            batch_extreme_row::<_, TYPE_MIN>(&f32s, None),
            ExtremeRow::Row(0)
        );
        assert_eq!(
            batch_extreme_row::<_, TYPE_MAX>(&f32s, None),
            ExtremeRow::Row(1)
        );
        let f64s =
            ColumnView::<NumberType<F64>>::Column(vec![F64::from(1.0), F64::from(3.0)].into());
        assert_eq!(
            batch_extreme_row::<_, TYPE_MIN>(&f64s, None),
            ExtremeRow::Row(0)
        );
        assert_eq!(
            batch_extreme_row::<_, TYPE_MAX>(&f64s, None),
            ExtremeRow::Row(1)
        );
    }

    #[test]
    fn seeded_batches_match_generic_loop() {
        use rand::Rng;
        use rand::SeedableRng;
        use rand::rngs::StdRng;

        let mut rng = StdRng::seed_from_u64(0x5EED);
        let specials = [
            f64::NAN,
            -f64::NAN,
            f64::from_bits(f64::NAN.to_bits() | 1),
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        for case in 0..3000 {
            let len = rng.gen_range(1..300);
            // Only values <= 0 or >= 0 in two of three cases: then -0.0 and 0.0 are
            // often the maximum or minimum.
            let (low, high) = [(-3, 4), (-3, 1), (0, 4)][case % 3];
            let ints: Vec<i64> = (0..len).map(|_| rng.gen_range(low..high)).collect();
            let mut floats: Vec<f64> = ints
                .iter()
                .map(|&v| match v {
                    0 if rng.gen_bool(0.5) => -0.0,
                    v => v as f64,
                })
                .collect();
            if case % 2 == 0 {
                for _ in 0..rng.gen_range(1..4) {
                    floats[rng.gen_range(0..len)] = specials[rng.gen_range(0..specials.len())];
                }
            }
            let offset = rng.gen_range(0..9);
            let validity: Option<Bitmap> = rng.gen_bool(0.4).then(|| {
                let bits: Bitmap = (0..offset + len).map(|_| rng.gen_bool(0.7)).collect();
                bits.sliced(offset, len)
            });
            let validity = validity.as_ref();
            // 125..=131: across the sign bit, which unsigned SIMD compares must handle.
            let bytes: Vec<u8> = ints.iter().map(|&v| (v + 128) as u8).collect();
            let floats32: Vec<F32> = floats.iter().map(|&v| F32::from(v as f32)).collect();
            let floats: Vec<F64> = floats.into_iter().map(F64::from).collect();
            check_batch_matches_generic::<i64, TYPE_MIN>(&ints, validity);
            check_batch_matches_generic::<i64, TYPE_MAX>(&ints, validity);
            check_batch_matches_generic::<u8, TYPE_MIN>(&bytes, validity);
            check_batch_matches_generic::<u8, TYPE_MAX>(&bytes, validity);
            check_batch_matches_generic::<F64, TYPE_MIN>(&floats, validity);
            check_batch_matches_generic::<F64, TYPE_MAX>(&floats, validity);
            check_batch_matches_generic::<F32, TYPE_MIN>(&floats32, validity);
            check_batch_matches_generic::<F32, TYPE_MAX>(&floats32, validity);
        }
    }

    /// The first valid row holding the minimum, or the maximum if `max`, compared as `&str`.
    fn model_extreme_row(values: &[String], validity: Option<&Bitmap>, max: bool) -> Option<usize> {
        let mut best: Option<usize> = None;
        for (row, value) in values.iter().enumerate() {
            if validity.is_some_and(|v| !v.get_bit(row)) {
                continue;
            }
            let replace = match best {
                None => true,
                Some(b) if max => value.as_str() > values[b].as_str(),
                Some(b) => value.as_str() < values[b].as_str(),
            };
            if replace {
                best = Some(row);
            }
        }
        best
    }

    #[test]
    fn string_extreme_row_matches_model() {
        use rand::Rng;
        use rand::SeedableRng;
        use rand::rngs::StdRng;

        // Values around the 12-byte inline limit that share prefixes and hold `\0`, so rows tie
        // on their views and on their whole value.
        const PREFIXES: [&str; 4] = ["", "ab", "abcd", "https://www.example.com/"];
        let mut rng = StdRng::seed_from_u64(0x5EED);
        for _ in 0..2000 {
            let len = rng.gen_range(0..40);
            let values: Vec<String> = (0..len)
                .map(|_| {
                    let mut value = PREFIXES[rng.gen_range(0..PREFIXES.len())].to_string();
                    let tail = rng.gen_range(0..=14);
                    value.extend((0..tail).map(|_| ['\0', 'a', 'b', 'z'][rng.gen_range(0..4)]));
                    value
                })
                .collect();
            let offset = rng.gen_range(0..9);
            let validity: Option<Bitmap> = rng.gen_bool(0.5).then(|| {
                let bits: Bitmap = (0..offset + len).map(|_| rng.gen_bool(0.6)).collect();
                bits.sliced(offset, len)
            });
            let column = StringType::column_from_iter(values.iter().cloned(), &[]);
            for max in [false, true] {
                let expected = model_extreme_row(&values, validity.as_ref(), max);
                let expected = expected.map_or(ExtremeRow::NoValidRow, ExtremeRow::Row);
                let actual = StringType::extreme_row(&column, validity.as_ref(), max);
                assert_eq!(actual, expected, "max = {max}, values = {values:?}");
            }
        }
    }
}
