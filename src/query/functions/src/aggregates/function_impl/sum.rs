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

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::TrueIdxIter;
use databend_common_column::types::months_days_micros;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrStateType;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnView;
use databend_common_expression::SELECTIVITY_THRESHOLD;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate::DenseGroupPlaces;
use databend_common_expression::aggregate::MAX_DENSE_GROUPS;
use databend_common_expression::aggregate::StateAddr;
use databend_common_expression::aggregate_function::AggregateStateSettings;
use databend_common_expression::aggregate_function::AggregateStateSettingsSelector;
use databend_common_expression::aggregate_function::AggregateStateWritePolicy;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::EncodedView;
use databend_common_expression::types::IntervalType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::decimal::Decimal;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::F32;
use databend_common_expression::types::number::F64;
use databend_common_expression::types::number::Number;
use databend_common_expression::utils::arithmetics_type::ResultTypeOfUnary;
use databend_common_expression::with_column_view_iter;
use databend_common_expression::with_decimal_mapped_type;
use databend_common_expression::with_narrow_buffer;
use databend_common_expression::with_number_mapped_type;
use num_traits::AsPrimitive;

use super::AggregateRegistration;
use super::adaptors::*;

pub struct AggregateNumberSumState<R>
where R: ArgType
{
    value: R::Scalar,
}

impl<R> Default for AggregateNumberSumState<R>
where
    R: ArgType,
    R::Scalar: Default,
{
    fn default() -> Self {
        Self {
            value: R::Scalar::default(),
        }
    }
}

pub type AggregateSumUInt64State = AggregateNumberSumState<NumberType<u64>>;

struct SumBuilder;

struct SumStateSettings;

impl SumStateSettings {
    fn fixed_null_state(request: &RawAggregateCall<'_>) -> bool {
        match request.args_type {
            [DataType::Null] => true,
            [state_type] => matches!(
                state_type.remove_nullable(),
                DataType::AggregateState(state)
                    if matches!(state.argument_types.as_slice(), [DataType::Null])
            ),
            _ => false,
        }
    }

    fn compact() -> AggregateStateSettings {
        AggregateStateSettings {
            state_version: 1,
            preserve_nullable_input_rows_flag: false,
            input_nullable_input_rows_flag: false,
        }
    }

    /// SUM's persisted format map: v0 retains the nullable input-rows flag,
    /// v1 is compact. Ordinary execution uses the compact layout without
    /// assigning it a persisted version; production writes select v0.
    fn versioned(request: &RawAggregateCall<'_>, version: u64) -> Result<AggregateStateSettings> {
        match version {
            0 => Ok(AggregateStateSettings::v0_compatibility()),
            1 => Ok(Self::compact()),
            _ => Err(ErrorCode::BadDataValueType(format!(
                "Aggregate state version {version} is not supported by {} (expected version 0 or 1)",
                request.name
            ))),
        }
    }
}

impl AggregateStateSettingsSelector for SumStateSettings {
    fn execution(&self, request: &RawAggregateCall<'_>) -> Result<AggregateStateSettings> {
        Ok(AggregateStateSettings {
            state_version: EXECUTION_ONLY_STATE_VERSION,
            preserve_nullable_input_rows_flag: request.distinct,
            input_nullable_input_rows_flag: request.distinct,
        })
    }

    fn read(
        &self,
        request: &RawAggregateCall<'_>,
        input_version: Option<u64>,
    ) -> Result<AggregateStateSettings> {
        let Some(input_version) = input_version else {
            // Legacy physical states use the v0 layout without an output format version.
            return Ok(AggregateStateSettings {
                state_version: EXECUTION_ONLY_STATE_VERSION,
                preserve_nullable_input_rows_flag: true,
                input_nullable_input_rows_flag: true,
            });
        };
        let input = Self::versioned(request, input_version)?;
        let mut settings = self.execution(request)?;
        settings.input_nullable_input_rows_flag = input.preserve_nullable_input_rows_flag;
        Ok(settings)
    }

    fn write(
        &self,
        request: &RawAggregateCall<'_>,
        policy: AggregateStateWritePolicy,
    ) -> Result<AggregateStateSettings> {
        // SUM(NULL) uses the same fixed state in both layouts, including
        // _merge_state; no new persisted format version is needed.
        let version = match policy {
            AggregateStateWritePolicy::Compatible => 0,
            AggregateStateWritePolicy::Latest if Self::fixed_null_state(request) => 0,
            AggregateStateWritePolicy::Latest => 1,
        };
        Self::versioned(request, version)
    }

    fn rewrite(
        &self,
        request: &RawAggregateCall<'_>,
        policy: AggregateStateWritePolicy,
        input_version: Option<u64>,
    ) -> Result<AggregateStateSettings> {
        let mut settings = self.write(request, policy)?;
        if let Some(input_version) = input_version {
            let input = Self::versioned(request, input_version)?;
            if input_version > settings.state_version && !Self::fixed_null_state(request) {
                return Err(ErrorCode::BadDataValueType(format!(
                    "Cannot write aggregate state version {} from input version {input_version}",
                    settings.state_version
                )));
            }
            settings.input_nullable_input_rows_flag = input.preserve_nullable_input_rows_flag;
        }
        Ok(settings)
    }
}

impl SumBuilder {
    fn legacy_signatures(_params: &[Scalar], state_type: &DataType) -> Vec<Vec<DataType>> {
        let DataType::Tuple(fields) = state_type else {
            return Vec::new();
        };
        let Some(accumulator_type) = fields.first() else {
            return Vec::new();
        };
        match accumulator_type {
            DataType::Number(NumberDataType::UInt64)
            | DataType::Number(NumberDataType::Int64)
            | DataType::Number(NumberDataType::Float64)
            | DataType::Interval => vec![vec![accumulator_type.clone()]],
            _ => Vec::new(),
        }
    }

    fn register(registry: &mut AggregateRegistry) {
        Self::sum_route().register(registry);
        Self::sum_distinct_route().register(registry);
        Self::sum0_route().register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: SumBuilder::register,
    }
}

impl SumBuilder {
    fn sum_route() -> NameRoute {
        NameRoute::new(
            &["sum"],
            Self::sum_arguments(),
            Self::SUM_METADATA,
            NullInput::Filter,
        )
        .with_distinct_target("sum_distinct")
        .with_state_settings(SumStateSettings)
        .then(
            MergeRoute::unary(false, Self::create)
                .with_legacy_signature_resolver(Self::legacy_signatures),
        )
        .then(
            MergeRoute::unary(true, Self::create)
                .with_legacy_signature_resolver(Self::legacy_signatures),
        )
        .then(PlainRoute::unary(Self::create))
        .then(IfRoute::unary(Self::create).with_metadata(Self::SUM_IF_METADATA))
        .then(StateRoute::unary(Self::create).with_metadata(Self::STATE_METADATA))
    }

    fn sum0_route() -> NameRoute {
        NameRoute::new(
            &["sum0", "sum_zero"],
            Self::sum_zero_arguments(),
            Self::SUM_ZERO_METADATA,
            NullInput::Filter,
        )
        .then(
            MergeRoute::unary(false, Self::create_zero)
                .with_legacy_signature_resolver(Self::legacy_signatures),
        )
        .then(
            MergeRoute::unary(true, Self::create_zero)
                .with_legacy_signature_resolver(Self::legacy_signatures),
        )
        .then(PlainRoute::unary(Self::create_zero).with_validator(Self::validate_sum0_plain))
        .then(
            StateRoute::unary(Self::create_zero).with_metadata(AggregateMetadata {
                null_argument_result: NullArgumentResult::UInt64Zero,
                ..Self::STATE_METADATA
            }),
        )
        .then(DistinctRoute::<true>::unary(Self::create_zero))
    }

    fn sum_distinct_route() -> NameRoute {
        NameRoute::new(
            &["sum_distinct"],
            Self::sum_distinct_arguments(),
            Self::SUM_DISTINCT_METADATA,
            NullInput::Filter,
        )
        .then(PlainRoute::unary(Self::create_distinct).hidden())
    }

    fn validate_sum0_plain(request: &RawAggregateCall<'_>) -> Result<()> {
        if request.args_type.iter().any(DataType::is_null) {
            Err(ErrorCode::InvalidArgument(format!(
                "Invalid argument type for {}, must be uint64",
                request.name
            )))
        } else {
            Ok(())
        }
    }

    fn sum_arguments() -> ArgumentsPattern {
        ArgumentsPattern::one_of(vec![
            ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()]),
            ArgumentsPattern::fixed(vec![ArgumentPattern::exact(DataType::Interval)]),
        ])
    }

    fn sum_zero_arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::exact(NumberType::<u64>::data_type())])
    }

    fn sum_distinct_arguments() -> ArgumentsPattern {
        ArgumentsPattern::one_of(vec![
            ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()]),
            ArgumentsPattern::fixed(vec![ArgumentPattern::exact(DataType::Interval)]),
        ])
    }

    const SUM_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Sum,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "sums non-null numeric or interval values",
            definition: "sum(expr)",
            example: "select sum(number) from numbers(10)",
        },
    };

    const SUM_DISTINCT_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "sums distinct non-null numeric or interval values",
            definition: "sum_distinct(expr)",
            example: "select sum_distinct(number) from numbers(10)",
        },
    };

    const SUM_ZERO_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::UInt64Zero,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "sums UInt64 values and returns zero when no values are aggregated",
            definition: "sum0(expr)",
            example: "select sum0(number) from numbers(10)",
        },
    };

    const SUM_IF_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "sums input values matching a boolean condition",
            definition: "sum_if(expr, cond)",
            example: "select sum_if(number, number > 0) from numbers(10)",
        },
    };

    const STATE_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "returns the serialized aggregate state",
            definition: "aggregate_state(args...)",
            example: "select sum_state(number) from numbers(10)",
        },
    };
}

impl<R> AggregateNumberSumState<R>
where R: ArgType
{
    pub fn state_description(data_type: DataType) -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(data_type),
        ])
    }
}

fn sum_selected<T, R>(
    values: impl Iterator<Item = T>,
    value_at: impl Fn(usize) -> T,
    validity: Option<&Bitmap>,
) -> R
where
    T: AsPrimitive<R>,
    R: Number + std::ops::AddAssign,
{
    let mut sum = R::default();
    match validity {
        Some(validity)
            if (validity.true_count() as f64 / validity.len() as f64) < SELECTIVITY_THRESHOLD =>
        {
            for index in TrueIdxIter::new(validity.len(), Some(validity)) {
                sum += value_at(index).as_();
            }
        }
        Some(validity) => {
            for (value, valid) in values.zip(validity.iter()) {
                if valid {
                    sum += value.as_();
                }
            }
        }
        None => {
            sum = values.fold(sum, |mut sum, value| {
                sum += value.as_();
                sum
            });
        }
    }
    sum
}

trait NumberSumOps: Number + std::ops::AddAssign {
    const IS_INTEGER: bool;

    fn wrapping_add_sum(self, rhs: Self) -> Self;

    fn wrapping_mul_count(self, count: usize) -> Self;
}

macro_rules! impl_int_number_sum_ops {
    ($($ty:ty),*) => {
        $(
            impl NumberSumOps for $ty {
                const IS_INTEGER: bool = true;

                #[inline(always)]
                fn wrapping_add_sum(self, rhs: Self) -> Self {
                    self.wrapping_add(rhs)
                }

                #[inline(always)]
                fn wrapping_mul_count(self, count: usize) -> Self {
                    self.wrapping_mul(count as $ty)
                }
            }
        )*
    };
}

impl_int_number_sum_ops!(i8, i16, i32, i64, u8, u16, u32, u64);

impl NumberSumOps for F32 {
    const IS_INTEGER: bool = false;

    #[inline(always)]
    fn wrapping_add_sum(self, rhs: Self) -> Self {
        self + rhs
    }

    #[inline(always)]
    fn wrapping_mul_count(self, count: usize) -> Self {
        Self::from(self.0 * count as f32)
    }
}

impl NumberSumOps for F64 {
    const IS_INTEGER: bool = false;

    #[inline(always)]
    fn wrapping_add_sum(self, rhs: Self) -> Self {
        self + rhs
    }

    #[inline(always)]
    fn wrapping_mul_count(self, count: usize) -> Self {
        Self::from(self.0 * count as f64)
    }
}

#[inline]
fn all_places_equal(places: &[StateAddr]) -> Option<StateAddr> {
    let &first = places.first()?;
    if places.last().copied()? != first {
        return None;
    }
    let first_addr = first.as_usize();
    let mut diff = 0usize;
    for &p in places {
        diff |= p.as_usize() ^ first_addr;
    }
    (diff == 0).then_some(first)
}

impl<T, R> UnaryState<NumberType<T>, NumberType<R>> for AggregateNumberSumState<NumberType<R>>
where
    T: Number + AsPrimitive<R>,
    R: NumberSumOps + AsPrimitive<f64>,
{
    type FunctionInfo = ();

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: T, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.value += value.as_();
        Ok(())
    }

    fn add_batch(
        &mut self,
        column: ColumnView<NumberType<T>>,
        validity: Option<&Bitmap>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        match column {
            ColumnView::Const(value, rows) => {
                let value: R = value.as_();
                let count = validity.map_or(rows, Bitmap::true_count);
                if R::IS_INTEGER {
                    self.value = self.value.wrapping_add_sum(value.wrapping_mul_count(count));
                } else {
                    for _ in 0..count {
                        self.value += value;
                    }
                }
            }
            ColumnView::Column(buffer) => {
                let delta = sum_selected(
                    buffer.iter().copied(),
                    // SAFETY: called with the indices of `validity`, which has the length of the column.
                    |i| unsafe { *buffer.get_unchecked(i) },
                    validity,
                );
                if R::IS_INTEGER {
                    self.value = self.value.wrapping_add_sum(delta);
                } else {
                    self.value += delta;
                }
            }
            // Keep validity-aware iteration on the original path below.
            column @ ColumnView::Encoded(_) if validity.is_none() => {
                with_column_view_iter!(NumberType<T>, &column, |values| {
                    let delta =
                        sum_selected(values, |i| unsafe { column.index_unchecked(i) }, None);
                    if R::IS_INTEGER {
                        self.value = self.value.wrapping_add_sum(delta);
                    } else {
                        self.value += delta;
                    }
                });
            }
            ColumnView::Encoded(view) => {
                let delta = sum_selected(
                    view.iter(),
                    // SAFETY: as above.
                    |i| unsafe { view.index_unchecked(i) },
                    validity,
                );
                if R::IS_INTEGER {
                    self.value = self.value.wrapping_add_sum(delta);
                } else {
                    self.value += delta;
                }
            }
        }
        Ok(())
    }

    fn add_keys(
        states: AggregateStateSet<'_>,
        column: ColumnView<NumberType<T>>,
        validity: Option<&Bitmap>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        if !R::IS_INTEGER {
            return with_column_view_iter!(NumberType<T>, &column, |values| {
                states.try_for_each_state_value::<Self, _>(values, validity, |state, value| {
                    state.add(value, function_info)
                })
            });
        }

        let (places, offset) = states.typed_places::<Self>()?;
        let validity = validity.filter(|validity| validity.null_count() > 0);
        match states.dense() {
            Some(DenseGroupPlaces::Single(place)) => {
                return place
                    .next(offset)
                    .get::<Self>()
                    .add_batch(column, validity, function_info);
            }
            Some(DenseGroupPlaces::Indexed {
                group_places,
                group_ids,
            }) => {
                let num_groups = group_places.len();
                if let ColumnView::Const(value, _) = column {
                    let value: R = value.as_();
                    let mut counts = [0usize; MAX_DENSE_GROUPS];
                    match validity {
                        Some(validity) => {
                            for (&gid, valid) in group_ids.iter().zip(validity.iter()) {
                                counts[gid as usize] += valid as usize;
                            }
                        }
                        None => {
                            for &gid in group_ids {
                                counts[gid as usize] += 1;
                            }
                        }
                    }
                    for (g, place) in group_places.iter().enumerate().take(num_groups) {
                        let state = place.next(offset).get::<Self>();
                        state.value = state
                            .value
                            .wrapping_add_sum(value.wrapping_mul_count(counts[g]));
                    }
                    return Ok(());
                }

                let mut sums = [R::default(); MAX_DENSE_GROUPS * 4];
                if let (ColumnView::Column(buffer), None) = (&column, validity) {
                    let vals = buffer.as_slice();
                    let (val_chunks, val_rem) = vals.as_chunks::<4>();
                    let (id_chunks, id_rem) = group_ids.as_chunks::<4>();
                    for (vc, ic) in val_chunks.iter().zip(id_chunks.iter()) {
                        let s0 = (ic[0] as usize) << 2;
                        let s1 = ((ic[1] as usize) << 2) | 1;
                        let s2 = ((ic[2] as usize) << 2) | 2;
                        let s3 = ((ic[3] as usize) << 2) | 3;
                        sums[s0] = sums[s0].wrapping_add_sum(vc[0].as_());
                        sums[s1] = sums[s1].wrapping_add_sum(vc[1].as_());
                        sums[s2] = sums[s2].wrapping_add_sum(vc[2].as_());
                        sums[s3] = sums[s3].wrapping_add_sum(vc[3].as_());
                    }
                    for (&v, &g) in val_rem.iter().zip(id_rem) {
                        let s = (g as usize) << 2;
                        sums[s] = sums[s].wrapping_add_sum(v.as_());
                    }
                } else {
                    with_column_view_iter!(NumberType<T>, &column, |values| match validity {
                        Some(validity) => {
                            for ((value, &gid), valid) in
                                values.zip(group_ids.iter()).zip(validity.iter())
                            {
                                if valid {
                                    let s = (gid as usize) << 2;
                                    sums[s] = sums[s].wrapping_add_sum(value.as_());
                                }
                            }
                        }
                        None => {
                            for (idx, (value, &gid)) in values.zip(group_ids.iter()).enumerate() {
                                let s = ((gid as usize) << 2) | (idx & 3);
                                sums[s] = sums[s].wrapping_add_sum(value.as_());
                            }
                        }
                    });
                }

                for (g, place) in group_places.iter().enumerate().take(num_groups) {
                    let b = g << 2;
                    let delta = sums[b]
                        .wrapping_add_sum(sums[b + 1])
                        .wrapping_add_sum(sums[b + 2].wrapping_add_sum(sums[b + 3]));
                    let state = place.next(offset).get::<Self>();
                    state.value = state.value.wrapping_add_sum(delta);
                }
                return Ok(());
            }
            None => {
                if let Some(single) = all_places_equal(places) {
                    return single.next(offset).get::<Self>().add_batch(
                        column,
                        validity,
                        function_info,
                    );
                }
            }
        }

        with_column_view_iter!(NumberType<T>, &column, |values| {
            states.try_for_each_state_value::<Self, _>(values, validity, |state, value| {
                state.value = state.value.wrapping_add_sum(value.as_());
                Ok(())
            })
        })
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.value += rhs.value;
        Ok(())
    }

    fn merge_result(
        &mut self,
        mut builder: <NumberType<R> as ValueType>::ColumnBuilderMut<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        builder.push_item(NumberType::<R>::to_scalar_ref(&self.value));
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = NumberType::<R>::downcast_builder(builder);
        builder.push_item(NumberType::<R>::to_scalar_ref(&self.value));
        Ok(())
    }

    fn serialize_batch(
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = NumberType::<R>::downcast_builder(builder);
        states.for_each_state::<Self>(None, |state| {
            builder.push_item(NumberType::<R>::to_scalar_ref(&state.value));
        })
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value = NumberType::<R>::try_downcast_scalar(&value)?;
        self.value += NumberType::<R>::to_owned_scalar(value);
        Ok(())
    }

    fn merge_serialized_batch(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        merge_serialized_field::<Self, NumberType<R>>(input, |state, value| state.value += value)
    }
}

pub struct AggregateDecimalSumState<const SHOULD_CHECK_OVERFLOW: bool, T>
where T: Decimal
{
    value: T::U64Array,
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> Default
    for AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, T>
where T: Decimal
{
    fn default() -> Self {
        Self {
            value: T::U64Array::default(),
        }
    }
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, T>
where T: Decimal
{
    pub fn state_description(data_type: DataType) -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(data_type),
        ])
    }
}

const DECIMAL_SUM_CHUNK_SIZE: usize = 4096;

#[inline]
fn checked_decimal_add<const SHOULD_CHECK_OVERFLOW: bool, T: Decimal>(
    sum: T,
    value: T,
) -> Result<T> {
    if SHOULD_CHECK_OVERFLOW {
        let Some(next) = sum.checked_add(value) else {
            return Err(decimal_sum_overflow_pair(sum, value));
        };
        if next > T::DECIMAL_MAX || next < T::DECIMAL_MIN {
            return Err(decimal_sum_overflow(next));
        }
        Ok(next)
    } else {
        let mut next = sum;
        next += value;
        Ok(next)
    }
}

fn decimal_add_batch_fallback<const SHOULD_CHECK_OVERFLOW: bool, T: Decimal>(
    sum: &mut T,
    column: &ColumnView<DecimalType<T>>,
    validity: Option<&Bitmap>,
) -> Result<()> {
    let result;
    with_column_view_iter!(DecimalType<T>, column, |values| {
        result = (|| {
            match validity {
                Some(validity) => {
                    for (value, valid) in values.zip(validity.iter()) {
                        if valid {
                            *sum = checked_decimal_add::<SHOULD_CHECK_OVERFLOW, T>(*sum, value)?;
                        }
                    }
                }
                None => {
                    for value in values {
                        *sum = checked_decimal_add::<SHOULD_CHECK_OVERFLOW, T>(*sum, value)?;
                    }
                }
            }
            Ok(())
        })();
    });
    result
}

fn decimal_add_keys_fallback<const SHOULD_CHECK_OVERFLOW: bool, T: Decimal>(
    places: &[StateAddr],
    offset: usize,
    column: &ColumnView<DecimalType<T>>,
    validity: Option<&Bitmap>,
) -> Result<()> {
    let result;
    with_column_view_iter!(DecimalType<T>, column, |values| {
        result = (|| {
            match validity {
                Some(validity) => {
                    for ((place, value), valid) in places.iter().zip(values).zip(validity.iter()) {
                        if valid {
                            let state = place
                                .next(offset)
                                .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, T>>();
                            let sum = T::from_u64_array(state.value);
                            let next = checked_decimal_add::<SHOULD_CHECK_OVERFLOW, T>(sum, value)?;
                            state.value = next.to_u64_array();
                        }
                    }
                }
                None => {
                    for (place, value) in places.iter().zip(values) {
                        let state = place
                            .next(offset)
                            .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, T>>();
                        let sum = T::from_u64_array(state.value);
                        let next = checked_decimal_add::<SHOULD_CHECK_OVERFLOW, T>(sum, value)?;
                        state.value = next.to_u64_array();
                    }
                }
            }
            Ok(())
        })();
    });
    result
}

pub(super) trait DecimalSumOps: Decimal {
    fn add_batch_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        state_value: &mut Self::U64Array,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()>;

    fn add_keys_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        states: AggregateStateSet<'_>,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()>;
}

impl DecimalSumOps for i64 {
    fn add_batch_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        state_value: &mut Self::U64Array,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let validity = validity.filter(|validity| validity.null_count() > 0);
        let mut sum = i64::from_u64_array(*state_value);
        let result = match &column {
            ColumnView::Const(value, rows) => {
                let count = validity.map_or(*rows, Bitmap::true_count);
                add_const_i64::<SHOULD_CHECK_OVERFLOW>(&mut sum, *value, count)
            }
            ColumnView::Column(buffer) => match validity {
                None => add_slice_i64::<SHOULD_CHECK_OVERFLOW>(&mut sum, buffer.as_slice()),
                Some(validity) => add_slice_valid_i64::<SHOULD_CHECK_OVERFLOW>(
                    &mut sum,
                    buffer.as_slice(),
                    validity,
                ),
            },
            ColumnView::Encoded(EncodedView::For(for_col)) if validity.is_none() => {
                let base = for_col.base();
                let n = for_col.len();
                let safe_margin = if SHOULD_CHECK_OVERFLOW {
                    (i64::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs() as u128)
                } else {
                    u128::MAX
                };
                with_narrow_buffer!(for_col.deltas(), |deltas| {
                    let slice = deltas.as_slice();
                    let mut max_delta = 0u64;
                    let mut delta_sum = 0u128;
                    for &d in slice {
                        #[allow(clippy::unnecessary_cast)]
                        let d = d as u64;
                        max_delta |= d;
                        delta_sum += d as u128;
                    }
                    let lo = base;
                    let hi = base.saturating_add(max_delta as i128);
                    let max_abs = lo.unsigned_abs().max(hi.unsigned_abs());
                    let safe = !SHOULD_CHECK_OVERFLOW
                        || (n as u128)
                            .checked_mul(max_abs)
                            .is_some_and(|ex| ex <= safe_margin);
                    if safe {
                        let total = (n as i128)
                            .wrapping_mul(base)
                            .wrapping_add(delta_sum as i128);
                        sum = sum.wrapping_add(total as i64);
                        Ok(())
                    } else {
                        decimal_add_batch_fallback::<SHOULD_CHECK_OVERFLOW, i64>(
                            &mut sum, &column, None,
                        )
                    }
                })
            }
            ColumnView::Encoded(EncodedView::Dict { keys, values }) if validity.is_none() => {
                let dict = values.as_slice();
                let mut abs_mask = 0u64;
                for &v in dict {
                    abs_mask |= (v ^ (v >> 63)) as u64;
                }
                let max_excursion = (keys.len() as u128) * ((abs_mask as u128) + 1);
                let safe_margin = if SHOULD_CHECK_OVERFLOW {
                    (i64::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs() as u128)
                } else {
                    u128::MAX
                };
                if !SHOULD_CHECK_OVERFLOW || max_excursion <= safe_margin {
                    with_narrow_buffer!(keys, |keys| {
                        let slice = keys.as_slice();
                        let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
                        let (chunks, rem) = slice.as_chunks::<4>();
                        for c in chunks {
                            // SAFETY: dictionary keys are guaranteed in bounds of `dict`.
                            unsafe {
                                s0 = s0.wrapping_add(*dict.get_unchecked(c[0] as usize));
                                s1 = s1.wrapping_add(*dict.get_unchecked(c[1] as usize));
                                s2 = s2.wrapping_add(*dict.get_unchecked(c[2] as usize));
                                s3 = s3.wrapping_add(*dict.get_unchecked(c[3] as usize));
                            }
                        }
                        for &k in rem {
                            // SAFETY: dictionary keys are guaranteed in bounds of `dict`.
                            unsafe {
                                s0 = s0.wrapping_add(*dict.get_unchecked(k as usize));
                            }
                        }
                        let delta = s0.wrapping_add(s1).wrapping_add(s2.wrapping_add(s3));
                        sum = sum.wrapping_add(delta);
                    });
                    Ok(())
                } else {
                    decimal_add_batch_fallback::<SHOULD_CHECK_OVERFLOW, i64>(
                        &mut sum, &column, None,
                    )
                }
            }
            _ => decimal_add_batch_fallback::<SHOULD_CHECK_OVERFLOW, i64>(
                &mut sum, &column, validity,
            ),
        };
        *state_value = sum.to_u64_array();
        result
    }

    fn add_keys_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        states: AggregateStateSet<'_>,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let (places, offset) =
            states.typed_places::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>()?;
        let validity = validity.filter(|validity| validity.null_count() > 0);
        match states.dense() {
            Some(DenseGroupPlaces::Single(place)) => {
                let state = place
                    .next(offset)
                    .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>();
                return Self::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(
                    &mut state.value,
                    column,
                    validity,
                );
            }
            Some(DenseGroupPlaces::Indexed {
                group_places,
                group_ids,
            }) => {
                if add_keys_dense_i64::<SHOULD_CHECK_OVERFLOW>(
                    group_places,
                    offset,
                    group_ids,
                    &column,
                    validity,
                )? {
                    return Ok(());
                }
                return decimal_add_keys_fallback::<SHOULD_CHECK_OVERFLOW, i64>(
                    places, offset, &column, validity,
                );
            }
            None => {
                if let Some(single) = all_places_equal(places) {
                    let state = single
                        .next(offset)
                        .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>();
                    return Self::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(
                        &mut state.value,
                        column,
                        validity,
                    );
                }
            }
        }
        decimal_add_keys_fallback::<SHOULD_CHECK_OVERFLOW, i64>(places, offset, &column, validity)
    }
}

fn add_const_i64<const SHOULD_CHECK_OVERFLOW: bool>(
    sum: &mut i64,
    value: i64,
    count: usize,
) -> Result<()> {
    if count == 0 || value == 0 {
        return Ok(());
    }
    if !SHOULD_CHECK_OVERFLOW {
        *sum = sum.wrapping_add(value.wrapping_mul(count as i64));
        return Ok(());
    }
    // Every step moves monotonically in the sign of `value`. If the initial and final sums
    // both lie in `[DECIMAL_MIN, DECIMAL_MAX]`, every intermediate sum does too.
    if *sum <= i64::DECIMAL_MAX
        && *sum >= i64::DECIMAL_MIN
        && let Some(delta) = (value as i128).checked_mul(count as i128)
        && let Some(final_sum) = (*sum as i128).checked_add(delta)
        && final_sum <= i64::DECIMAL_MAX as i128
        && final_sum >= i64::DECIMAL_MIN as i128
    {
        *sum = final_sum as i64;
        return Ok(());
    }
    for _ in 0..count {
        *sum = checked_decimal_add::<true, i64>(*sum, value)?;
    }
    Ok(())
}

fn add_slice_i64<const SHOULD_CHECK_OVERFLOW: bool>(sum: &mut i64, values: &[i64]) -> Result<()> {
    for chunk in values.chunks(DECIMAL_SUM_CHUNK_SIZE) {
        let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
        if !SHOULD_CHECK_OVERFLOW {
            let (chunks, rem) = chunk.as_chunks::<4>();
            for c in chunks {
                s0 = s0.wrapping_add(c[0]);
                s1 = s1.wrapping_add(c[1]);
                s2 = s2.wrapping_add(c[2]);
                s3 = s3.wrapping_add(c[3]);
            }
            for &v in rem {
                s0 = s0.wrapping_add(v);
            }
            *sum = sum.wrapping_add(s0.wrapping_add(s1).wrapping_add(s2.wrapping_add(s3)));
            continue;
        }

        let (mut m0, mut m1, mut m2, mut m3) = (0u64, 0u64, 0u64, 0u64);
        let (chunks, rem) = chunk.as_chunks::<4>();
        for c in chunks {
            let (v0, v1, v2, v3) = (c[0], c[1], c[2], c[3]);
            s0 = s0.wrapping_add(v0);
            s1 = s1.wrapping_add(v1);
            s2 = s2.wrapping_add(v2);
            s3 = s3.wrapping_add(v3);
            m0 |= (v0 ^ (v0 >> 63)) as u64;
            m1 |= (v1 ^ (v1 >> 63)) as u64;
            m2 |= (v2 ^ (v2 >> 63)) as u64;
            m3 |= (v3 ^ (v3 >> 63)) as u64;
        }
        for &v in rem {
            s0 = s0.wrapping_add(v);
            m0 |= (v ^ (v >> 63)) as u64;
        }
        let abs_mask = m0 | m1 | m2 | m3;
        let max_excursion = (chunk.len() as u128) * ((abs_mask as u128) + 1);
        let safe_margin = (i64::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs() as u128);
        if max_excursion <= safe_margin {
            let delta = s0.wrapping_add(s1).wrapping_add(s2.wrapping_add(s3));
            *sum += delta;
        } else {
            for &v in chunk {
                *sum = checked_decimal_add::<true, i64>(*sum, v)?;
            }
        }
    }
    Ok(())
}

fn add_slice_valid_i64<const SHOULD_CHECK_OVERFLOW: bool>(
    sum: &mut i64,
    values: &[i64],
    validity: &Bitmap,
) -> Result<()> {
    let mut offset = 0usize;
    for chunk in values.chunks(DECIMAL_SUM_CHUNK_SIZE) {
        let mut chunk_sum = 0i64;
        let mut abs_mask = 0u64;
        for (i, &v) in chunk.iter().enumerate() {
            // SAFETY: `validity` has the same length as `values`.
            let valid = unsafe { validity.get_bit_unchecked(offset + i) };
            let mask = -(valid as i64);
            let x = v & mask;
            chunk_sum = chunk_sum.wrapping_add(x);
            abs_mask |= (x ^ (x >> 63)) as u64;
        }
        let max_excursion = (chunk.len() as u128) * ((abs_mask as u128) + 1);
        let safe_margin = if SHOULD_CHECK_OVERFLOW {
            (i64::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs() as u128)
        } else {
            u128::MAX
        };
        if !SHOULD_CHECK_OVERFLOW || max_excursion <= safe_margin {
            *sum = sum.wrapping_add(chunk_sum);
        } else {
            for (i, &v) in chunk.iter().enumerate() {
                // SAFETY: `validity` has the same length as `values`.
                if unsafe { validity.get_bit_unchecked(offset + i) } {
                    *sum = checked_decimal_add::<true, i64>(*sum, v)?;
                }
            }
        }
        offset += chunk.len();
    }
    Ok(())
}

/// Accumulates `column` into 4-lane per-group stack accumulators for `<= MAX_DENSE_GROUPS`
/// distinct groups. Returns `Ok(true)` if handled, or `Ok(false)` (leaving all group states
/// untouched) if the batch needs exact row-by-row overflow checking.
fn add_keys_dense_i64<const SHOULD_CHECK_OVERFLOW: bool>(
    group_places: &[StateAddr],
    offset: usize,
    group_ids: &[u8],
    column: &ColumnView<DecimalType<i64>>,
    validity: Option<&Bitmap>,
) -> Result<bool> {
    let num_groups = group_places.len();
    let n = group_ids.len();
    if let ColumnView::Const(value, _) = column {
        let value = *value;
        if value == 0 {
            return Ok(true);
        }
        let mut counts = [0usize; MAX_DENSE_GROUPS];
        match validity {
            Some(validity) => {
                for (&gid, valid) in group_ids.iter().zip(validity.iter()) {
                    counts[gid as usize] += valid as usize;
                }
            }
            None => {
                for &gid in group_ids {
                    counts[gid as usize] += 1;
                }
            }
        }
        if SHOULD_CHECK_OVERFLOW {
            for (g, place) in group_places.iter().enumerate().take(num_groups) {
                if counts[g] == 0 {
                    continue;
                }
                let state = place
                    .next(offset)
                    .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>();
                let cur = i64::from_u64_array(state.value);
                let ok = (i64::DECIMAL_MIN..=i64::DECIMAL_MAX).contains(&cur)
                    && (value as i128)
                        .checked_mul(counts[g] as i128)
                        .and_then(|d| (cur as i128).checked_add(d))
                        .is_some_and(|s| {
                            (i64::DECIMAL_MIN as i128..=i64::DECIMAL_MAX as i128).contains(&s)
                        });
                if !ok {
                    return Ok(false);
                }
            }
        }
        for (g, place) in group_places.iter().enumerate().take(num_groups) {
            if counts[g] == 0 {
                continue;
            }
            let state = place
                .next(offset)
                .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>();
            let cur = i64::from_u64_array(state.value);
            let next = cur.wrapping_add(value.wrapping_mul(counts[g] as i64));
            state.value = next.to_u64_array();
        }
        return Ok(true);
    }

    let mut sums = [0i64; MAX_DENSE_GROUPS * 4];
    let mut abs_mask = 0u64;
    match (column, validity) {
        (ColumnView::Column(buffer), None) => {
            let vals = buffer.as_slice();
            let (val_chunks, val_rem) = vals.as_chunks::<4>();
            let (id_chunks, id_rem) = group_ids.as_chunks::<4>();
            for (vc, ic) in val_chunks.iter().zip(id_chunks.iter()) {
                let (v0, v1, v2, v3) = (vc[0], vc[1], vc[2], vc[3]);
                let s0 = (ic[0] as usize) << 2;
                let s1 = ((ic[1] as usize) << 2) | 1;
                let s2 = ((ic[2] as usize) << 2) | 2;
                let s3 = ((ic[3] as usize) << 2) | 3;
                sums[s0] = sums[s0].wrapping_add(v0);
                sums[s1] = sums[s1].wrapping_add(v1);
                sums[s2] = sums[s2].wrapping_add(v2);
                sums[s3] = sums[s3].wrapping_add(v3);
                abs_mask |=
                    ((v0 ^ (v0 >> 63)) | (v1 ^ (v1 >> 63)) | (v2 ^ (v2 >> 63)) | (v3 ^ (v3 >> 63)))
                        as u64;
            }
            for (&v, &g) in val_rem.iter().zip(id_rem) {
                let s = (g as usize) << 2;
                sums[s] = sums[s].wrapping_add(v);
                abs_mask |= (v ^ (v >> 63)) as u64;
            }
        }
        (ColumnView::Column(buffer), Some(validity)) => {
            let vals = buffer.as_slice();
            for (idx, (&v, &g)) in vals.iter().zip(group_ids.iter()).enumerate() {
                // SAFETY: `validity` has the same length as `vals`.
                let valid = unsafe { validity.get_bit_unchecked(idx) };
                let x = v & -(valid as i64);
                let s = ((g as usize) << 2) | (idx & 3);
                sums[s] = sums[s].wrapping_add(x);
                abs_mask |= (x ^ (x >> 63)) as u64;
            }
        }
        (ColumnView::Encoded(EncodedView::Dict { keys, values }), None) => {
            let dict = values.as_slice();
            for &v in dict {
                abs_mask |= (v ^ (v >> 63)) as u64;
            }
            with_narrow_buffer!(keys, |keys| {
                let slice = keys.as_slice();
                let (k_chunks, k_rem) = slice.as_chunks::<4>();
                let (id_chunks, id_rem) = group_ids.as_chunks::<4>();
                for (kc, ic) in k_chunks.iter().zip(id_chunks.iter()) {
                    // SAFETY: dictionary keys are guaranteed in bounds of `dict`.
                    let (v0, v1, v2, v3) = unsafe {
                        (
                            *dict.get_unchecked(kc[0] as usize),
                            *dict.get_unchecked(kc[1] as usize),
                            *dict.get_unchecked(kc[2] as usize),
                            *dict.get_unchecked(kc[3] as usize),
                        )
                    };
                    let s0 = (ic[0] as usize) << 2;
                    let s1 = ((ic[1] as usize) << 2) | 1;
                    let s2 = ((ic[2] as usize) << 2) | 2;
                    let s3 = ((ic[3] as usize) << 2) | 3;
                    sums[s0] = sums[s0].wrapping_add(v0);
                    sums[s1] = sums[s1].wrapping_add(v1);
                    sums[s2] = sums[s2].wrapping_add(v2);
                    sums[s3] = sums[s3].wrapping_add(v3);
                }
                for (&k, &g) in k_rem.iter().zip(id_rem) {
                    // SAFETY: dictionary keys are guaranteed in bounds of `dict`.
                    let v = unsafe { *dict.get_unchecked(k as usize) };
                    let s = (g as usize) << 2;
                    sums[s] = sums[s].wrapping_add(v);
                }
            });
        }
        _ => {
            with_column_view_iter!(DecimalType<i64>, column, |values| match validity {
                Some(validity) => {
                    for (idx, ((v, &g), valid)) in values
                        .zip(group_ids.iter())
                        .zip(validity.iter())
                        .enumerate()
                    {
                        let x = v & -(valid as i64);
                        let s = ((g as usize) << 2) | (idx & 3);
                        sums[s] = sums[s].wrapping_add(x);
                        abs_mask |= (x ^ (x >> 63)) as u64;
                    }
                }
                None => {
                    for (idx, (v, &g)) in values.zip(group_ids.iter()).enumerate() {
                        let s = ((g as usize) << 2) | (idx & 3);
                        sums[s] = sums[s].wrapping_add(v);
                        abs_mask |= (v ^ (v >> 63)) as u64;
                    }
                }
            });
        }
    }

    if SHOULD_CHECK_OVERFLOW {
        let max_excursion = (n as u128) * ((abs_mask as u128) + 1);
        if max_excursion > i64::MAX as u128 {
            return Ok(false);
        }
        for place in group_places.iter().take(num_groups) {
            let state = place
                .next(offset)
                .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>();
            let cur = i64::from_u64_array(state.value);
            let safe_margin = (i64::DECIMAL_MAX as u128).saturating_sub(cur.unsigned_abs() as u128);
            if max_excursion > safe_margin {
                return Ok(false);
            }
        }
    }

    for (g, place) in group_places.iter().enumerate().take(num_groups) {
        let b = g << 2;
        let delta = sums[b]
            .wrapping_add(sums[b + 1])
            .wrapping_add(sums[b + 2].wrapping_add(sums[b + 3]));
        let state = place
            .next(offset)
            .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i64>>();
        let cur = i64::from_u64_array(state.value);
        state.value = cur.wrapping_add(delta).to_u64_array();
    }
    Ok(true)
}

impl DecimalSumOps for i128 {
    fn add_batch_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        state_value: &mut Self::U64Array,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let validity = validity.filter(|validity| validity.null_count() > 0);
        let mut sum = i128::from_u64_array(*state_value);
        let result = match &column {
            ColumnView::Const(value, rows) => {
                let count = validity.map_or(*rows, Bitmap::true_count);
                add_const_i128::<SHOULD_CHECK_OVERFLOW>(&mut sum, *value, count)
            }
            ColumnView::Column(buffer) => match validity {
                None => add_slice_i128::<SHOULD_CHECK_OVERFLOW>(&mut sum, buffer.as_slice()),
                Some(validity) => add_slice_valid_i128::<SHOULD_CHECK_OVERFLOW>(
                    &mut sum,
                    buffer.as_slice(),
                    validity,
                ),
            },
            ColumnView::Encoded(EncodedView::Dict { keys, values }) if validity.is_none() => {
                let dict = values.as_slice();
                let mut hi_mismatch = 0u64;
                let mut abs_mask_lo = 0u64;
                for &v in dict {
                    let lo = v as i64;
                    let hi = (v >> 64) as i64;
                    let sign = lo >> 63;
                    hi_mismatch |= (hi ^ sign) as u64;
                    abs_mask_lo |= (lo ^ sign) as u64;
                }
                let max_excursion = (keys.len() as u128) * ((abs_mask_lo as u128) + 1);
                let safe_margin = if SHOULD_CHECK_OVERFLOW {
                    (i128::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs())
                } else {
                    u128::MAX
                };
                if hi_mismatch == 0
                    && max_excursion <= i64::MAX as u128
                    && max_excursion <= safe_margin
                {
                    with_narrow_buffer!(keys, |keys| {
                        let slice = keys.as_slice();
                        let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
                        let (chunks, rem) = slice.as_chunks::<4>();
                        for c in chunks {
                            // SAFETY: dictionary keys are guaranteed in bounds of `dict`.
                            unsafe {
                                s0 = s0.wrapping_add(*dict.get_unchecked(c[0] as usize) as i64);
                                s1 = s1.wrapping_add(*dict.get_unchecked(c[1] as usize) as i64);
                                s2 = s2.wrapping_add(*dict.get_unchecked(c[2] as usize) as i64);
                                s3 = s3.wrapping_add(*dict.get_unchecked(c[3] as usize) as i64);
                            }
                        }
                        for &k in rem {
                            // SAFETY: dictionary keys are guaranteed in bounds of `dict`.
                            unsafe {
                                s0 = s0.wrapping_add(*dict.get_unchecked(k as usize) as i64);
                            }
                        }
                        let delta = (s0 as i128 + s1 as i128) + (s2 as i128 + s3 as i128);
                        sum = sum.wrapping_add(delta);
                    });
                    Ok(())
                } else {
                    decimal_add_batch_fallback::<SHOULD_CHECK_OVERFLOW, i128>(
                        &mut sum, &column, None,
                    )
                }
            }
            _ => decimal_add_batch_fallback::<SHOULD_CHECK_OVERFLOW, i128>(
                &mut sum, &column, validity,
            ),
        };
        *state_value = sum.to_u64_array();
        result
    }

    fn add_keys_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        states: AggregateStateSet<'_>,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let (places, offset) =
            states.typed_places::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>()?;
        let validity = validity.filter(|validity| validity.null_count() > 0);
        match states.dense() {
            Some(DenseGroupPlaces::Single(place)) => {
                let state = place
                    .next(offset)
                    .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>();
                return Self::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(
                    &mut state.value,
                    column,
                    validity,
                );
            }
            Some(DenseGroupPlaces::Indexed {
                group_places,
                group_ids,
            }) => {
                if add_keys_dense_i128::<SHOULD_CHECK_OVERFLOW>(
                    group_places,
                    offset,
                    group_ids,
                    &column,
                    validity,
                )? {
                    return Ok(());
                }
                return decimal_add_keys_fallback::<SHOULD_CHECK_OVERFLOW, i128>(
                    places, offset, &column, validity,
                );
            }
            None => {
                if let Some(single) = all_places_equal(places) {
                    let state = single
                        .next(offset)
                        .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>();
                    return Self::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(
                        &mut state.value,
                        column,
                        validity,
                    );
                }
            }
        }
        decimal_add_keys_fallback::<SHOULD_CHECK_OVERFLOW, i128>(places, offset, &column, validity)
    }
}

fn add_const_i128<const SHOULD_CHECK_OVERFLOW: bool>(
    sum: &mut i128,
    value: i128,
    count: usize,
) -> Result<()> {
    if count == 0 || value == 0 {
        return Ok(());
    }
    if !SHOULD_CHECK_OVERFLOW {
        *sum = sum.wrapping_add(value.wrapping_mul(count as i128));
        return Ok(());
    }
    if (i128::DECIMAL_MIN..=i128::DECIMAL_MAX).contains(sum)
        && let Some(delta) = value.checked_mul(count as i128)
        && let Some(final_sum) = sum.checked_add(delta)
        && (i128::DECIMAL_MIN..=i128::DECIMAL_MAX).contains(&final_sum)
    {
        *sum = final_sum;
        return Ok(());
    }
    for _ in 0..count {
        *sum = checked_decimal_add::<true, i128>(*sum, value)?;
    }
    Ok(())
}

fn add_slice_i128<const SHOULD_CHECK_OVERFLOW: bool>(
    sum: &mut i128,
    values: &[i128],
) -> Result<()> {
    for chunk in values.chunks(DECIMAL_SUM_CHUNK_SIZE) {
        let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
        let mut hi_mismatch = 0u64;
        let mut abs_mask_lo = 0u64;
        let (chunks, rem) = chunk.as_chunks::<4>();
        for c in chunks {
            macro_rules! step {
                ($s:ident, $v:expr) => {{
                    let v = $v;
                    let lo = v as i64;
                    let hi = (v >> 64) as i64;
                    let sign = lo >> 63;
                    $s = $s.wrapping_add(lo);
                    hi_mismatch |= (hi ^ sign) as u64;
                    abs_mask_lo |= (lo ^ sign) as u64;
                }};
            }
            step!(s0, c[0]);
            step!(s1, c[1]);
            step!(s2, c[2]);
            step!(s3, c[3]);
        }
        for &v in rem {
            let lo = v as i64;
            let hi = (v >> 64) as i64;
            let sign = lo >> 63;
            s0 = s0.wrapping_add(lo);
            hi_mismatch |= (hi ^ sign) as u64;
            abs_mask_lo |= (lo ^ sign) as u64;
        }
        let max_excursion = (chunk.len() as u128) * ((abs_mask_lo as u128) + 1);
        let safe_margin = if SHOULD_CHECK_OVERFLOW {
            (i128::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs())
        } else {
            u128::MAX
        };
        if hi_mismatch == 0 && max_excursion <= i64::MAX as u128 && max_excursion <= safe_margin {
            let delta = (s0 as i128 + s1 as i128) + (s2 as i128 + s3 as i128);
            *sum = sum.wrapping_add(delta);
        } else if !SHOULD_CHECK_OVERFLOW {
            let mut delta = 0i128;
            for &v in chunk {
                delta = delta.wrapping_add(v);
            }
            *sum = sum.wrapping_add(delta);
        } else {
            // Wide values (> 64 bits) can still avoid per-row overflow checks if the
            // worst-case excursion stays within `safe_margin`.
            let mut delta = 0i128;
            let mut abs_mask_128 = 0u128;
            for &v in chunk {
                delta = delta.wrapping_add(v);
                abs_mask_128 |= (v ^ (v >> 127)) as u128;
            }
            let safe_128 = abs_mask_128
                .checked_add(1)
                .and_then(|bound| (chunk.len() as u128).checked_mul(bound))
                .is_some_and(|ex| ex <= safe_margin);
            if safe_128 {
                *sum += delta;
            } else {
                for &v in chunk {
                    *sum = checked_decimal_add::<true, i128>(*sum, v)?;
                }
            }
        }
    }
    Ok(())
}

fn add_slice_valid_i128<const SHOULD_CHECK_OVERFLOW: bool>(
    sum: &mut i128,
    values: &[i128],
    validity: &Bitmap,
) -> Result<()> {
    let mut offset = 0usize;
    for chunk in values.chunks(DECIMAL_SUM_CHUNK_SIZE) {
        let mut chunk_sum = 0i64;
        let mut hi_mismatch = 0u64;
        let mut abs_mask_lo = 0u64;
        for (i, &v) in chunk.iter().enumerate() {
            // SAFETY: `validity` has the same length as `values`.
            let valid = unsafe { validity.get_bit_unchecked(offset + i) };
            let mask = -(valid as i64);
            let lo = (v as i64) & mask;
            let hi = ((v >> 64) as i64) & mask;
            let sign = lo >> 63;
            chunk_sum = chunk_sum.wrapping_add(lo);
            hi_mismatch |= (hi ^ sign) as u64;
            abs_mask_lo |= (lo ^ sign) as u64;
        }
        let max_excursion = (chunk.len() as u128) * ((abs_mask_lo as u128) + 1);
        let safe_margin = if SHOULD_CHECK_OVERFLOW {
            (i128::DECIMAL_MAX as u128).saturating_sub(sum.unsigned_abs())
        } else {
            u128::MAX
        };
        if hi_mismatch == 0 && max_excursion <= i64::MAX as u128 && max_excursion <= safe_margin {
            *sum = sum.wrapping_add(chunk_sum as i128);
        } else {
            for (i, &v) in chunk.iter().enumerate() {
                // SAFETY: `validity` has the same length as `values`.
                if unsafe { validity.get_bit_unchecked(offset + i) } {
                    *sum = checked_decimal_add::<SHOULD_CHECK_OVERFLOW, i128>(*sum, v)?;
                }
            }
        }
        offset += chunk.len();
    }
    Ok(())
}

/// 4-lane 64-bit stack accumulation for `Decimal128` across `<= MAX_DENSE_GROUPS` distinct
/// groups. Falls back (`Ok(false)`) without mutating any state if any value exceeds 64 bits
/// or any group's worst-case excursion could approach `DECIMAL_MAX`.
fn add_keys_dense_i128<const SHOULD_CHECK_OVERFLOW: bool>(
    group_places: &[StateAddr],
    offset: usize,
    group_ids: &[u8],
    column: &ColumnView<DecimalType<i128>>,
    validity: Option<&Bitmap>,
) -> Result<bool> {
    let num_groups = group_places.len();
    let n = group_ids.len();
    if let ColumnView::Const(value, _) = column {
        let value = *value;
        if value == 0 {
            return Ok(true);
        }
        let mut counts = [0usize; MAX_DENSE_GROUPS];
        match validity {
            Some(validity) => {
                for (&gid, valid) in group_ids.iter().zip(validity.iter()) {
                    counts[gid as usize] += valid as usize;
                }
            }
            None => {
                for &gid in group_ids {
                    counts[gid as usize] += 1;
                }
            }
        }
        if SHOULD_CHECK_OVERFLOW {
            for (g, place) in group_places.iter().enumerate().take(num_groups) {
                if counts[g] == 0 {
                    continue;
                }
                let state = place
                    .next(offset)
                    .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>();
                let cur = i128::from_u64_array(state.value);
                let ok = (i128::DECIMAL_MIN..=i128::DECIMAL_MAX).contains(&cur)
                    && value
                        .checked_mul(counts[g] as i128)
                        .and_then(|d| cur.checked_add(d))
                        .is_some_and(|s| (i128::DECIMAL_MIN..=i128::DECIMAL_MAX).contains(&s));
                if !ok {
                    return Ok(false);
                }
            }
        }
        for (g, place) in group_places.iter().enumerate().take(num_groups) {
            if counts[g] == 0 {
                continue;
            }
            let state = place
                .next(offset)
                .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>();
            let cur = i128::from_u64_array(state.value);
            let next = cur.wrapping_add(value.wrapping_mul(counts[g] as i128));
            state.value = next.to_u64_array();
        }
        return Ok(true);
    }

    let mut sums = [0i64; MAX_DENSE_GROUPS * 4];
    let mut hi_mismatch = 0u64;
    let mut abs_mask_lo = 0u64;
    match (column, validity) {
        (ColumnView::Column(buffer), None) => {
            let vals = buffer.as_slice();
            let (val_chunks, val_rem) = vals.as_chunks::<4>();
            let (id_chunks, id_rem) = group_ids.as_chunks::<4>();
            for (vc, ic) in val_chunks.iter().zip(id_chunks.iter()) {
                macro_rules! step {
                    ($v:expr, $gid:expr, $lane:expr) => {{
                        let v = $v;
                        let lo = v as i64;
                        let hi = (v >> 64) as i64;
                        let sign = lo >> 63;
                        let slot = (($gid as usize) << 2) | $lane;
                        sums[slot] = sums[slot].wrapping_add(lo);
                        hi_mismatch |= (hi ^ sign) as u64;
                        abs_mask_lo |= (lo ^ sign) as u64;
                    }};
                }
                step!(vc[0], ic[0], 0);
                step!(vc[1], ic[1], 1);
                step!(vc[2], ic[2], 2);
                step!(vc[3], ic[3], 3);
            }
            for (&v, &g) in val_rem.iter().zip(id_rem) {
                let lo = v as i64;
                let hi = (v >> 64) as i64;
                let sign = lo >> 63;
                let slot = (g as usize) << 2;
                sums[slot] = sums[slot].wrapping_add(lo);
                hi_mismatch |= (hi ^ sign) as u64;
                abs_mask_lo |= (lo ^ sign) as u64;
            }
        }
        (ColumnView::Column(buffer), Some(validity)) => {
            let vals = buffer.as_slice();
            for (idx, (&v, &g)) in vals.iter().zip(group_ids.iter()).enumerate() {
                // SAFETY: `validity` has the same length as `vals`.
                let valid = unsafe { validity.get_bit_unchecked(idx) };
                let mask = -(valid as i64);
                let lo = (v as i64) & mask;
                let hi = ((v >> 64) as i64) & mask;
                let sign = lo >> 63;
                let slot = ((g as usize) << 2) | (idx & 3);
                sums[slot] = sums[slot].wrapping_add(lo);
                hi_mismatch |= (hi ^ sign) as u64;
                abs_mask_lo |= (lo ^ sign) as u64;
            }
        }
        _ => {
            with_column_view_iter!(DecimalType<i128>, column, |values| match validity {
                Some(validity) => {
                    for (idx, ((v, &g), valid)) in values
                        .zip(group_ids.iter())
                        .zip(validity.iter())
                        .enumerate()
                    {
                        let mask = -(valid as i64);
                        let lo = (v as i64) & mask;
                        let hi = ((v >> 64) as i64) & mask;
                        let sign = lo >> 63;
                        let slot = ((g as usize) << 2) | (idx & 3);
                        sums[slot] = sums[slot].wrapping_add(lo);
                        hi_mismatch |= (hi ^ sign) as u64;
                        abs_mask_lo |= (lo ^ sign) as u64;
                    }
                }
                None => {
                    for (idx, (v, &g)) in values.zip(group_ids.iter()).enumerate() {
                        let lo = v as i64;
                        let hi = (v >> 64) as i64;
                        let sign = lo >> 63;
                        let slot = ((g as usize) << 2) | (idx & 3);
                        sums[slot] = sums[slot].wrapping_add(lo);
                        hi_mismatch |= (hi ^ sign) as u64;
                        abs_mask_lo |= (lo ^ sign) as u64;
                    }
                }
            });
        }
    }

    let max_excursion = (n as u128) * ((abs_mask_lo as u128) + 1);
    if hi_mismatch != 0 || max_excursion > i64::MAX as u128 {
        return Ok(false);
    }
    if SHOULD_CHECK_OVERFLOW {
        for place in group_places.iter().take(num_groups) {
            let state = place
                .next(offset)
                .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>();
            let cur = i128::from_u64_array(state.value);
            let safe_margin = (i128::DECIMAL_MAX as u128).saturating_sub(cur.unsigned_abs());
            if max_excursion > safe_margin {
                return Ok(false);
            }
        }
    }

    for (g, place) in group_places.iter().enumerate().take(num_groups) {
        let b = g << 2;
        let delta =
            (sums[b] as i128 + sums[b + 1] as i128) + (sums[b + 2] as i128 + sums[b + 3] as i128);
        let state = place
            .next(offset)
            .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i128>>();
        let cur = i128::from_u64_array(state.value);
        state.value = cur.wrapping_add(delta).to_u64_array();
    }
    Ok(true)
}

#[inline(always)]
fn i256_fits_i64(v: i256) -> (i64, u64, u64) {
    let (hi128, lo128) = v.0.into_words();
    let lo = lo128 as i64;
    let sign = lo >> 63;
    let sign128 = sign as i128;
    let lo_hi_mismatch = (((lo128 >> 64) as i64) ^ sign) as u64;
    let hi_xor = hi128 ^ sign128;
    let hi_mismatch = lo_hi_mismatch | (hi_xor as u64) | ((hi_xor >> 64) as u64);
    let abs_lo = (lo ^ sign) as u64;
    (lo, hi_mismatch, abs_lo)
}

#[inline]
fn i256_within_i64_margin(sum: i256) -> bool {
    let limit = i256::DECIMAL_MAX.0 - i256::from_i64(i64::MAX).0;
    sum.0 <= limit && sum.0 >= -limit
}

impl DecimalSumOps for i256 {
    fn add_batch_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        state_value: &mut Self::U64Array,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let validity = validity.filter(|validity| validity.null_count() > 0);
        let mut sum = i256::from_u64_array(*state_value);
        let result = match (&column, validity) {
            (ColumnView::Column(buffer), None) => {
                let mut res = Ok(());
                for chunk in buffer.as_slice().chunks(DECIMAL_SUM_CHUNK_SIZE) {
                    let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
                    let mut hi_mismatch = 0u64;
                    let mut abs_mask_lo = 0u64;
                    let (chunks, rem) = chunk.as_chunks::<4>();
                    for c in chunks {
                        let (l0, h0, a0) = i256_fits_i64(c[0]);
                        let (l1, h1, a1) = i256_fits_i64(c[1]);
                        let (l2, h2, a2) = i256_fits_i64(c[2]);
                        let (l3, h3, a3) = i256_fits_i64(c[3]);
                        s0 = s0.wrapping_add(l0);
                        s1 = s1.wrapping_add(l1);
                        s2 = s2.wrapping_add(l2);
                        s3 = s3.wrapping_add(l3);
                        hi_mismatch |= h0 | h1 | h2 | h3;
                        abs_mask_lo |= a0 | a1 | a2 | a3;
                    }
                    for &v in rem {
                        let (l0, h0, a0) = i256_fits_i64(v);
                        s0 = s0.wrapping_add(l0);
                        hi_mismatch |= h0;
                        abs_mask_lo |= a0;
                    }
                    let max_excursion = (chunk.len() as u128) * ((abs_mask_lo as u128) + 1);
                    if hi_mismatch == 0
                        && max_excursion <= i64::MAX as u128
                        && (!SHOULD_CHECK_OVERFLOW || i256_within_i64_margin(sum))
                    {
                        let delta = (s0 as i128 + s1 as i128) + (s2 as i128 + s3 as i128);
                        sum += i256::from_i128_uncheck(delta);
                    } else {
                        for &v in chunk {
                            match checked_decimal_add::<SHOULD_CHECK_OVERFLOW, i256>(sum, v) {
                                Ok(next) => sum = next,
                                Err(err) => {
                                    res = Err(err);
                                    break;
                                }
                            }
                        }
                        if res.is_err() {
                            break;
                        }
                    }
                }
                res
            }
            _ => decimal_add_batch_fallback::<SHOULD_CHECK_OVERFLOW, i256>(
                &mut sum, &column, validity,
            ),
        };
        *state_value = sum.to_u64_array();
        result
    }

    fn add_keys_decimal<const SHOULD_CHECK_OVERFLOW: bool>(
        states: AggregateStateSet<'_>,
        column: ColumnView<DecimalType<Self>>,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let (places, offset) =
            states.typed_places::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i256>>()?;
        let validity = validity.filter(|validity| validity.null_count() > 0);
        match states.dense() {
            Some(DenseGroupPlaces::Single(place)) => {
                let state = place
                    .next(offset)
                    .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i256>>();
                return Self::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(
                    &mut state.value,
                    column,
                    validity,
                );
            }
            Some(DenseGroupPlaces::Indexed {
                group_places,
                group_ids,
            }) if validity.is_none() => {
                if let ColumnView::Column(buffer) = &column {
                    let num_groups = group_places.len();
                    let n = group_ids.len();
                    let mut sums = [0i64; MAX_DENSE_GROUPS * 4];
                    let mut hi_mismatch = 0u64;
                    let mut abs_mask_lo = 0u64;
                    for (idx, (&v, &g)) in
                        buffer.as_slice().iter().zip(group_ids.iter()).enumerate()
                    {
                        let (lo, hm, al) = i256_fits_i64(v);
                        let slot = ((g as usize) << 2) | (idx & 3);
                        sums[slot] = sums[slot].wrapping_add(lo);
                        hi_mismatch |= hm;
                        abs_mask_lo |= al;
                    }
                    let max_excursion = (n as u128) * ((abs_mask_lo as u128) + 1);
                    let safe = hi_mismatch == 0
                        && max_excursion <= i64::MAX as u128
                        && (!SHOULD_CHECK_OVERFLOW
                            || group_places.iter().take(num_groups).all(|place| {
                                let state = place
                                    .next(offset)
                                    .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i256>>();
                                i256_within_i64_margin(i256::from_u64_array(state.value))
                            }));
                    if safe {
                        for (g, place) in group_places.iter().enumerate().take(num_groups) {
                            let b = g << 2;
                            let delta = (sums[b] as i128 + sums[b + 1] as i128)
                                + (sums[b + 2] as i128 + sums[b + 3] as i128);
                            let state = place
                                .next(offset)
                                .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i256>>();
                            let mut cur = i256::from_u64_array(state.value);
                            cur += i256::from_i128_uncheck(delta);
                            state.value = cur.to_u64_array();
                        }
                        return Ok(());
                    }
                }
            }
            Some(DenseGroupPlaces::Indexed { .. }) => {}
            None => {
                if let Some(single) = all_places_equal(places) {
                    let state = single
                        .next(offset)
                        .get::<AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, i256>>();
                    return Self::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(
                        &mut state.value,
                        column,
                        validity,
                    );
                }
            }
        }
        decimal_add_keys_fallback::<SHOULD_CHECK_OVERFLOW, i256>(places, offset, &column, validity)
    }
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> UnaryState<DecimalType<T>, DecimalType<T>>
    for AggregateDecimalSumState<SHOULD_CHECK_OVERFLOW, T>
where T: DecimalSumOps
{
    type FunctionInfo = ();

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    #[inline]
    fn add(&mut self, value: T, _function_info: &Self::FunctionInfo) -> Result<()> {
        let sum = T::from_u64_array(self.value);
        let next = checked_decimal_add::<SHOULD_CHECK_OVERFLOW, T>(sum, value)?;
        self.value = next.to_u64_array();
        Ok(())
    }

    fn add_batch(
        &mut self,
        column: ColumnView<DecimalType<T>>,
        validity: Option<&Bitmap>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        T::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(&mut self.value, column, validity)
    }

    fn add_keys(
        states: AggregateStateSet<'_>,
        column: ColumnView<DecimalType<T>>,
        validity: Option<&Bitmap>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        T::add_keys_decimal::<SHOULD_CHECK_OVERFLOW>(states, column, validity)
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        self.add(T::from_u64_array(rhs.value), &())
    }

    fn merge_result(
        &mut self,
        mut builder: <DecimalType<T> as ValueType>::ColumnBuilderMut<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value = T::from_u64_array(self.value);
        builder.push_item(DecimalType::<T>::to_scalar_ref(&value));
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value = T::from_u64_array(self.value);
        let mut builder = DecimalType::<T>::downcast_builder(builder);
        builder.push_item(DecimalType::<T>::to_scalar_ref(&value));
        Ok(())
    }

    fn serialize_batch(
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = DecimalType::<T>::downcast_builder(builder);
        states.for_each_state::<Self>(None, |state| {
            let value = T::from_u64_array(state.value);
            builder.push_item(DecimalType::<T>::to_scalar_ref(&value));
        })
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value = DecimalType::<T>::try_downcast_scalar(&value)?;
        self.add(value, &())
    }

    fn merge_serialized_batch(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        try_merge_serialized_field::<Self, DecimalType<T>>(input, |state, value| {
            state.add(value, &())
        })
    }
}

/// Kept out of line: building the error is never on the hot path.
#[cold]
#[inline(never)]
fn decimal_sum_overflow<T: Decimal>(sum: T) -> ErrorCode {
    ErrorCode::Overflow(format!(
        "Decimal overflow: {:?} not in [{}, {}]",
        sum,
        T::DECIMAL_MIN,
        T::DECIMAL_MAX,
    ))
}

#[cold]
#[inline(never)]
fn decimal_sum_overflow_pair<T: Decimal>(lhs: T, rhs: T) -> ErrorCode {
    ErrorCode::Overflow(format!(
        "Decimal overflow: {:?} + {:?} not in [{}, {}]",
        lhs,
        rhs,
        T::DECIMAL_MIN,
        T::DECIMAL_MAX,
    ))
}

#[derive(Default)]
pub struct AggregateIntervalSumState {
    value: months_days_micros,
}

/// `lhs + rhs` component-wise, or an error when a component overflows.
#[inline]
fn checked_interval_add(
    lhs: months_days_micros,
    rhs: months_days_micros,
) -> Result<months_days_micros> {
    let months = lhs.months().checked_add(rhs.months());
    let days = lhs.days().checked_add(rhs.days());
    let micros = lhs.microseconds().checked_add(rhs.microseconds());
    match (months, days, micros) {
        (Some(months), Some(days), Some(micros)) => {
            Ok(months_days_micros::new(months, days, micros))
        }
        _ => Err(interval_sum_overflow()),
    }
}

/// Kept out of line: building the error is never on the hot path.
#[cold]
#[inline(never)]
fn interval_sum_overflow() -> ErrorCode {
    ErrorCode::Overflow(
        "Interval overflow: the months, days or microseconds of the sum are out of range",
    )
}

impl AggregateIntervalSumState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(DataType::Interval),
        ])
    }
}

impl UnaryState<IntervalType, IntervalType> for AggregateIntervalSumState {
    type FunctionInfo = ();

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(
        &mut self,
        value: months_days_micros,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        // Intervals keep months, days and microseconds as separate components: a
        // month is not a fixed number of days, so folding through `total_micros`
        // would normalise 1 month to 30 days and lose the calendar semantics.
        self.value = checked_interval_add(self.value, value)?;
        Ok(())
    }

    fn merge(&mut self, rhs: &Self) -> Result<()> {
        // Component-wise as in `add`, so that the sum does not depend on how the
        // rows are split into partial states.
        self.value = checked_interval_add(self.value, rhs.value)?;
        Ok(())
    }

    fn merge_result(
        &mut self,
        mut builder: <IntervalType as ValueType>::ColumnBuilderMut<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        builder.push_item(IntervalType::to_scalar_ref(&self.value));
        Ok(())
    }

    fn serialize(
        &self,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = IntervalType::downcast_builder(builder);
        builder.push_item(IntervalType::to_scalar_ref(&self.value));
        Ok(())
    }

    fn serialize_batch(
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let mut builder = IntervalType::downcast_builder(builder);
        states.for_each_state::<Self>(None, |state| {
            builder.push_item(IntervalType::to_scalar_ref(&state.value));
        })
    }

    fn merge_serialized(
        &mut self,
        value: ScalarRef<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value = IntervalType::try_downcast_scalar(&value)?;
        // Deserialising yields a peer state, so this goes through `merge` rather
        // than `add`, mirroring v1's `batch_merge`.
        self.merge(&Self { value })
    }

    fn merge_serialized_batch(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        try_merge_serialized_field::<Self, IntervalType>(input, |state, value| {
            state.merge(&Self { value })
        })
    }
}

impl SumBuilder {
    fn create(build: UnaryBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        let data_type = build.arg_type().clone();

        #[rustfmt::skip]
        let function = with_number_mapped_type!(|NUM| match &data_type {
            DataType::Number(NumberDataType::NUM) => {
                type ResultNumber = <NUM as ResultTypeOfUnary>::Sum;
                type State = AggregateNumberSumState<NumberType<ResultNumber>>;
                build.create_unary_or_null::<
                    State,
                    NumberType<NUM>,
                    NumberType<ResultNumber>,
                >(
                    NumberType::<ResultNumber>::data_type().wrap_nullable(),
                    State::state_description(NumberType::<ResultNumber>::data_type()),
                    (),
                )
            }
            DataType::Interval => build.create_unary_or_null::<
                AggregateIntervalSumState,
                IntervalType,
                IntervalType,
            >(
                DataType::Interval.wrap_nullable(),
                AggregateIntervalSumState::state_description(),
                (),
            ),
            DataType::Decimal(size) => {
                with_decimal_mapped_type!(|DECIMAL| match size.data_kind() {
                    DecimalDataKind::DECIMAL => {
                        let decimal_size =
                            DecimalSize::new_unchecked(DECIMAL::MAX_PRECISION, size.scale());
                        let return_type = DataType::Decimal(decimal_size);
                        // Decimal64 has no wider accumulator: it needs the same
                        // precision checks as the other decimal storage widths.
                        build.create_unary_or_null::<
                            AggregateDecimalSumState<true, DECIMAL>,
                            DecimalType<DECIMAL>,
                            DecimalType<DECIMAL>,
                        >(
                            return_type.wrap_nullable(),
                            AggregateDecimalSumState::<true, DECIMAL>::state_description(
                                return_type,
                            ),
                            (),
                        )
                    }
                })
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "sum does not support type '{:?}'",
                data_type
            ))),
        });
        function
    }

    fn create_distinct(build: UnaryBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        let data_type = build.arg_type().clone();

        #[rustfmt::skip]
        let function = with_number_mapped_type!(|NUM| match &data_type {
            DataType::Number(NumberDataType::NUM) => {
                type ResultNumber = <NUM as ResultTypeOfUnary>::Sum;
                type State = AggregateNumberSumState<NumberType<ResultNumber>>;
                build.create_unary_distinct_or_null::<
                    State,
                    NumberType<NUM>,
                    NumberType<ResultNumber>,
                >(
                    NumberType::<ResultNumber>::data_type().wrap_nullable(),
                    State::state_description(NumberType::<ResultNumber>::data_type()),
                    (),
                )
            }
            DataType::Interval => build.create_unary_distinct_or_null::<
                AggregateIntervalSumState,
                IntervalType,
                IntervalType,
            >(
                DataType::Interval.wrap_nullable(),
                AggregateIntervalSumState::state_description(),
                (),
            ),
            DataType::Decimal(size) => {
                with_decimal_mapped_type!(|DECIMAL| match size.data_kind() {
                    DecimalDataKind::DECIMAL => {
                        let decimal_size =
                            DecimalSize::new_unchecked(DECIMAL::MAX_PRECISION, size.scale());
                        let return_type = DataType::Decimal(decimal_size);
                        build.create_unary_distinct_or_null::<
                            AggregateDecimalSumState<true, DECIMAL>,
                            DecimalType<DECIMAL>,
                            DecimalType<DECIMAL>,
                        >(
                            return_type.wrap_nullable(),
                            AggregateDecimalSumState::<true, DECIMAL>::state_description(
                                return_type,
                            ),
                            (),
                        )
                    }
                })
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "sum_distinct does not support type '{:?}'",
                data_type
            ))),
        });
        function
    }

    fn create_zero(build: UnaryBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        if build.arg_type().remove_nullable() != NumberType::<u64>::data_type() {
            return Err(ErrorCode::InvalidArgument(format!(
                "Invalid argument type for {}, must be uint64",
                build.name()
            )));
        }

        build.create_unary::<AggregateSumUInt64State, NumberType<u64>, NumberType<u64>>(
            NumberType::<u64>::data_type(),
            AggregateSumUInt64State::state_description(NumberType::<u64>::data_type()),
            (),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bumpalo::Bump;
    use databend_common_expression::AggrStateLoc;
    use databend_common_expression::AggregateHashTable;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::HashTableConfig;
    use databend_common_expression::PayloadFlushState;
    use databend_common_expression::ProbeState;
    use databend_common_expression::ProjectedBlock;
    use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
    use databend_common_expression::types::DecimalColumn;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::ForColumn;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NarrowBuffer;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::string::StringType;

    use super::*;
    use crate::aggregates::AGGR_REGISTRY;

    #[test]
    fn numeric_batch_accumulation_order() -> Result<()> {
        let mut state = AggregateNumberSumState::<Float64Type>::default();
        state.add_batch(
            ColumnView::<Float64Type>::Column(vec![1e16.into()].into()),
            None,
            &(),
        )?;
        state.add_batch(
            ColumnView::<Float64Type>::Column(vec![(-1e16).into(), 1.0.into()].into()),
            None,
            &(),
        )?;
        assert_eq!(state.value, 0.0);

        state.value = 1e16.into();
        state.add_batch(ColumnView::<Float64Type>::Const(1.0.into(), 2), None, &())?;
        assert_eq!(state.value, 1e16);
        Ok(())
    }

    #[test]
    fn numeric_batch_validity() -> Result<()> {
        for bits in [
            vec![true; 10],
            vec![true, true, true, true, true, true, true, true, false, true],
            vec![
                false, false, true, false, false, false, false, false, true, false,
            ],
            vec![false; 10],
            vec![],
        ] {
            let values: Vec<i64> = (1..=bits.len() as i64).collect();
            let expected: i64 = values
                .iter()
                .zip(&bits)
                .filter(|(_, b)| **b)
                .map(|(v, _)| v)
                .sum();
            let validity: Bitmap = bits.into_iter().collect();
            let mut state = AggregateNumberSumState::<Int64Type> { value: 7 };
            state.add_batch(
                ColumnView::<Int64Type>::Column(values.into()),
                Some(&validity),
                &(),
            )?;
            assert_eq!(state.value, 7 + expected);
            state.add_batch(
                ColumnView::<Int64Type>::Const(3, validity.len()),
                Some(&validity),
                &(),
            )?;
            assert_eq!(state.value, 7 + expected + 3 * validity.true_count() as i64);
        }
        Ok(())
    }

    #[test]
    fn decimal_batch_intermediate_overflow() -> Result<()> {
        let max = <i128 as Decimal>::DECIMAL_MAX;
        let mut checked = AggregateDecimalSumState::<true, i128>::default();
        assert!(
            checked
                .add_batch(ColumnView::Column(vec![max, 1, -1].into()), None, &())
                .is_err()
        );
        assert_eq!(i128::from_u64_array(checked.value), max);

        let validity: Bitmap = [true, false, true].into_iter().collect();
        let mut checked = AggregateDecimalSumState::<true, i128>::default();
        checked.add_batch(
            ColumnView::Column(vec![max, 1, -1].into()),
            Some(&validity),
            &(),
        )?;
        assert_eq!(i128::from_u64_array(checked.value), max - 1);

        let mut unchecked = AggregateDecimalSumState::<false, i128>::default();
        unchecked.add_batch(
            ColumnView::Column(vec![10, 100, -3].into()),
            Some(&validity),
            &(),
        )?;
        unchecked.add_batch(ColumnView::Const(2, 3), None, &())?;
        assert_eq!(i128::from_u64_array(unchecked.value), 13);
        Ok(())
    }

    #[test]
    fn decimal64_batch_fast_paths_and_overflow() -> Result<()> {
        // Multi-chunk plain slice (> 4096 rows) with positive and negative values.
        let values: Vec<i64> = (0..10_000i64)
            .map(|i| if i % 3 == 0 { -i * 100 } else { i * 50 })
            .collect();
        let expected: i64 = values.iter().sum();
        let mut state = AggregateDecimalSumState::<true, i64>::default();
        state.add_batch(ColumnView::Column(values.clone().into()), None, &())?;
        assert_eq!(i64::from_u64_array(state.value), expected);

        // Validity bitmap.
        let validity: Bitmap = (0..values.len()).map(|i| i % 5 != 0).collect();
        let expected_valid: i64 = values
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 5 != 0)
            .map(|(_, &v)| v)
            .sum();
        let mut state_v = AggregateDecimalSumState::<true, i64>::default();
        state_v.add_batch(ColumnView::Column(values.into()), Some(&validity), &())?;
        assert_eq!(i64::from_u64_array(state_v.value), expected_valid);

        // Dictionary encoded Decimal64.
        let dict_vals = vec![100i64, 250, -50, 5000];
        let dict_keys: Vec<u8> = (0..5000).map(|i| (i % 4) as u8).collect();
        let dict_expected: i64 = dict_keys.iter().map(|&k| dict_vals[k as usize]).sum();
        let dict_view = ColumnView::<DecimalType<i64>>::Encoded(EncodedView::Dict {
            keys: NarrowBuffer::U8(dict_keys.into()),
            values: dict_vals.into(),
        });
        let mut state_dict = AggregateDecimalSumState::<true, i64>::default();
        state_dict.add_batch(dict_view, None, &())?;
        assert_eq!(i64::from_u64_array(state_dict.value), dict_expected);

        // FOR encoded Decimal64.
        let size = DecimalSize::new_unchecked(15, 2);
        let deltas: Vec<u16> = (0..4500u16).map(|i| i % 500).collect();
        let for_expected: i64 = deltas.iter().map(|&d| 1000i64 + d as i64).sum();
        let for_col = ForColumn::new(
            DataType::Decimal(size),
            1000,
            499,
            NarrowBuffer::U16(deltas.into()),
        );
        let mut state_for = AggregateDecimalSumState::<true, i64>::default();
        state_for.add_batch(ColumnView::Encoded(EncodedView::For(for_col)), None, &())?;
        assert_eq!(i64::from_u64_array(state_for.value), for_expected);

        // Const fast path & overflow.
        let mut state_const = AggregateDecimalSumState::<true, i64>::default();
        state_const.add_batch(ColumnView::Const(1234, 1000), None, &())?;
        assert_eq!(i64::from_u64_array(state_const.value), 1_234_000);

        let max = i64::DECIMAL_MAX;
        let mut ov = AggregateDecimalSumState::<true, i64>::default();
        assert!(
            ov.add_batch(ColumnView::Column(vec![max, 1, -1].into()), None, &())
                .is_err()
        );
        assert_eq!(i64::from_u64_array(ov.value), max);

        let min = i64::DECIMAL_MIN;
        let mut under = AggregateDecimalSumState::<true, i64>::default();
        assert!(
            under
                .add_batch(ColumnView::Column(vec![min, -1, 1].into()), None, &())
                .is_err()
        );
        assert_eq!(i64::from_u64_array(under.value), min);
        Ok(())
    }

    #[test]
    fn decimal128_and_256_batch_wide_and_overflow() -> Result<()> {
        // Decimal128 narrow (fits i64) + wide (> i64::MAX) + cancellation overflow.
        let narrow: Vec<i128> = (0..5000i128).map(|i| i * 1_000_000 - 2_000_000).collect();
        let expected_narrow: i128 = narrow.iter().sum();
        let mut s128 = AggregateDecimalSumState::<true, i128>::default();
        s128.add_batch(ColumnView::Column(narrow.into()), None, &())?;
        assert_eq!(i128::from_u64_array(s128.value), expected_narrow);

        let wide_val: i128 = 100_000_000_000_000_000_000_000i128; // 10^23 > i64::MAX
        let wide = vec![wide_val, -wide_val / 2, wide_val * 3];
        let mut s128_wide = AggregateDecimalSumState::<true, i128>::default();
        s128_wide.add_batch(ColumnView::Column(wide.into()), None, &())?;
        assert_eq!(
            i128::from_u64_array(s128_wide.value),
            wide_val + (-wide_val / 2) + wide_val * 3
        );

        // Two DECIMAL_MAX values would wrap raw i128 if not checked_add.
        let mut s128_wrap = AggregateDecimalSumState::<true, i128>::default();
        assert!(
            s128_wrap
                .add_batch(
                    ColumnView::Column(vec![i128::DECIMAL_MAX, i128::DECIMAL_MAX].into()),
                    None,
                    &()
                )
                .is_err()
        );
        assert_eq!(i128::from_u64_array(s128_wrap.value), i128::DECIMAL_MAX);

        // Decimal256 narrow fast path + wide + overflow.
        let d256_narrow: Vec<i256> = (0..5000i64).map(|i| i256::from_i64(i * 10 - 500)).collect();
        let expected_256: i128 = (0..5000i128).map(|i| i * 10 - 500).sum();
        let mut s256 = AggregateDecimalSumState::<true, i256>::default();
        s256.add_batch(ColumnView::Column(d256_narrow.into()), None, &())?;
        assert_eq!(
            i256::from_u64_array(s256.value),
            i256::from_i128_uncheck(expected_256)
        );

        let mut s256_ov = AggregateDecimalSumState::<true, i256>::default();
        assert!(
            s256_ov
                .add_batch(
                    ColumnView::Column(vec![i256::DECIMAL_MAX, i256::ONE, i256::MINUS_ONE].into()),
                    None,
                    &()
                )
                .is_err()
        );
        assert_eq!(i256::from_u64_array(s256_ov.value), i256::DECIMAL_MAX);
        Ok(())
    }

    #[test]
    fn decimal_and_int_add_keys_dense_and_overflow_exactness() -> Result<()> {
        let loc = [AggrStateLoc::Custom(0, 0)];

        for num_groups in [1usize, 2, 4, 16, 64] {
            let n = 1024usize;
            let mut states64: Vec<AggregateDecimalSumState<true, i64>> = (0..num_groups)
                .map(|_| AggregateDecimalSumState::default())
                .collect();
            let group_places: Vec<StateAddr> = states64
                .iter_mut()
                .map(|s| {
                    StateAddr::from((s as *mut AggregateDecimalSumState<true, i64>).cast::<u8>())
                })
                .collect();
            let group_ids: Vec<u8> = (0..n).map(|i| (i % num_groups) as u8).collect();
            let places: Vec<StateAddr> = group_ids
                .iter()
                .map(|&g| group_places[g as usize])
                .collect();
            let vals: Vec<i64> = (0..n as i64)
                .map(|i| if i % 7 == 0 { -i * 10 } else { i * 100 + 1 })
                .collect();
            let dense = if num_groups == 1 {
                Some(DenseGroupPlaces::Single(group_places[0]))
            } else {
                Some(DenseGroupPlaces::Indexed {
                    group_places: &group_places,
                    group_ids: &group_ids,
                })
            };
            let state_set = AggregateStateSet::new_with_dense(&places, &loc, dense);
            AggregateDecimalSumState::<true, i64>::add_keys(
                state_set,
                ColumnView::Column(vals.clone().into()),
                None,
                &(),
            )?;

            let mut expected = vec![0i64; num_groups];
            for (i, &v) in vals.iter().enumerate() {
                expected[i % num_groups] += v;
            }
            for g in 0..num_groups {
                assert_eq!(i64::from_u64_array(states64[g].value), expected[g]);
            }

            // Same check for Decimal128 with validity bitmap.
            let mut states128: Vec<AggregateDecimalSumState<true, i128>> = (0..num_groups)
                .map(|_| AggregateDecimalSumState::default())
                .collect();
            let group_places128: Vec<StateAddr> = states128
                .iter_mut()
                .map(|s| {
                    StateAddr::from((s as *mut AggregateDecimalSumState<true, i128>).cast::<u8>())
                })
                .collect();
            let places128: Vec<StateAddr> = group_ids
                .iter()
                .map(|&g| group_places128[g as usize])
                .collect();
            let vals128: Vec<i128> = vals.iter().map(|&v| v as i128 * 1_000_000).collect();
            let validity: Bitmap = (0..n).map(|i| i % 3 != 0).collect();
            let dense128 = if num_groups == 1 {
                Some(DenseGroupPlaces::Single(group_places128[0]))
            } else {
                Some(DenseGroupPlaces::Indexed {
                    group_places: &group_places128,
                    group_ids: &group_ids,
                })
            };
            let state_set128 = AggregateStateSet::new_with_dense(&places128, &loc, dense128);
            AggregateDecimalSumState::<true, i128>::add_keys(
                state_set128,
                ColumnView::Column(vals128.clone().into()),
                Some(&validity),
                &(),
            )?;

            let mut expected128 = vec![0i128; num_groups];
            for (i, &v) in vals128.iter().enumerate() {
                if i % 3 != 0 {
                    expected128[i % num_groups] += v;
                }
            }
            for g in 0..num_groups {
                assert_eq!(i128::from_u64_array(states128[g].value), expected128[g]);
            }
        }

        // Overflow inside ONE group of a 2-group dense batch must fall back cleanly without
        // mutating states via the 4-lane stack buffer before row-by-row processing.
        let mut states = [
            AggregateDecimalSumState::<true, i64> {
                value: (i64::DECIMAL_MAX - 5).to_u64_array(),
            },
            AggregateDecimalSumState::<true, i64> {
                value: 100i64.to_u64_array(),
            },
        ];
        let gp = [
            StateAddr::from(
                (&mut states[0] as *mut AggregateDecimalSumState<true, i64>).cast::<u8>(),
            ),
            StateAddr::from(
                (&mut states[1] as *mut AggregateDecimalSumState<true, i64>).cast::<u8>(),
            ),
        ];
        // Row 0: group 1 += 50 -> 150
        // Row 1: group 0 += 5  -> DECIMAL_MAX
        // Row 2: group 0 += 1  -> OVERFLOW!
        // Row 3: group 0 += -1 -> never reached!
        let gids = [1u8, 0, 0, 0];
        let places = [gp[1], gp[0], gp[0], gp[0]];
        let state_set = AggregateStateSet::new_with_dense(
            &places,
            &loc,
            Some(DenseGroupPlaces::Indexed {
                group_places: &gp,
                group_ids: &gids,
            }),
        );
        let err = AggregateDecimalSumState::<true, i64>::add_keys(
            state_set,
            ColumnView::Column(vec![50i64, 5, 1, -1].into()),
            None,
            &(),
        );
        assert!(err.is_err());
        assert_eq!(i64::from_u64_array(states[0].value), i64::DECIMAL_MAX);
        assert_eq!(i64::from_u64_array(states[1].value), 150);

        // Integer grouped add_keys parity.
        let mut int_states = [
            AggregateNumberSumState::<Int64Type>::default(),
            AggregateNumberSumState::<Int64Type>::default(),
        ];
        let igp = [
            StateAddr::from(
                (&mut int_states[0] as *mut AggregateNumberSumState<Int64Type>).cast::<u8>(),
            ),
            StateAddr::from(
                (&mut int_states[1] as *mut AggregateNumberSumState<Int64Type>).cast::<u8>(),
            ),
        ];
        let iplaces = [igp[0], igp[1], igp[0], igp[1], igp[0]];
        let igids = [0u8, 1, 0, 1, 0];
        let iset = AggregateStateSet::new_with_dense(
            &iplaces,
            &loc,
            Some(DenseGroupPlaces::Indexed {
                group_places: &igp,
                group_ids: &igids,
            }),
        );
        <AggregateNumberSumState<Int64Type> as UnaryState<Int64Type, Int64Type>>::add_keys(
            iset,
            ColumnView::Column(vec![10i64, 20, 30, 40, 50].into()),
            None,
            &(),
        )?;
        assert_eq!(int_states[0].value, 90);
        assert_eq!(int_states[1].value, 60);
        Ok(())
    }

    #[test]
    fn aggregate_hashtable_dense_groups_and_null_only_group() -> Result<()> {
        let dec64_size = DecimalSize::new_unchecked(15, 2);
        let dec128_size = DecimalSize::new_unchecked(30, 4);
        let dec64_ty = DataType::Decimal(dec64_size);
        let dec128_ty = DataType::Decimal(dec128_size);
        let nullable_dec64_ty = dec64_ty.clone().wrap_nullable();

        let sum_d64 = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: std::slice::from_ref(&nullable_dec64_ty),
            distinct: false,
            order_by: &[],
        })?;
        let sum_d128 = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: std::slice::from_ref(&dec128_ty),
            distinct: false,
            order_by: &[],
        })?;
        let count_all = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count",
            params: &[],
            args_type: &[],
            distinct: false,
            order_by: &[],
        })?;

        #[allow(clippy::arc_with_non_send_sync)]
        let arena = Arc::new(Bump::new());
        let mut ht = AggregateHashTable::new(
            vec![DataType::String],
            vec![sum_d64, sum_d128, count_all],
            HashTableConfig::partial_aggregate(),
            arena,
        );
        let mut probe = ProbeState::default();

        // Batch 1: 4 groups ("A", "B", "C", "D") where "D" has ONLY NULL values in col0.
        let n = 400usize;
        let dict_keys = NarrowBuffer::U8((0..n).map(|i| (i % 4) as u8).collect());
        let dict_vals = StringType::from_data(vec!["A", "B", "C", "D"]);
        let group_entry = BlockEntry::Column(Column::Encoded(Box::new(
            databend_common_expression::types::EncodedColumn::Dict(DictColumn::new(
                dict_keys, dict_vals,
            )),
        )));
        let col0_vals: Vec<i64> = (0..n as i64).map(|i| (i + 1) * 10).collect();
        let col0_valid: Bitmap = (0..n).map(|i| i % 4 != 3).collect();
        let col0_entry = BlockEntry::Column(
            Column::Decimal(DecimalColumn::Decimal64(
                col0_vals.clone().into(),
                dec64_size,
            ))
            .wrap_nullable(Some(col0_valid)),
        );
        let col1_vals: Vec<i128> = (0..n as i128).map(|i| (i + 1) * 1_000_000).collect();
        let col1_entry = BlockEntry::Column(Column::Decimal(DecimalColumn::Decimal128(
            col1_vals.clone().into(),
            dec128_size,
        )));

        let groups = [group_entry];
        let p0 = [col0_entry];
        let p1 = [col1_entry];
        let p2: [BlockEntry; 0] = [];
        let params = [
            ProjectedBlock::from(&p0[..]),
            ProjectedBlock::from(&p1[..]),
            ProjectedBlock::from(&p2[..]),
        ];
        ht.add_groups(&mut probe, (&groups[..]).into(), &params, (&[]).into(), n)?;

        // Batch 2: single group "A" only (must NOT touch group "D"'s null flag!).
        let n2 = 50usize;
        let g2 = [BlockEntry::Column(StringType::from_data(vec!["A"; n2]))];
        let c0_2 = [BlockEntry::Column(
            Column::Decimal(DecimalColumn::Decimal64(
                vec![100i64; n2].into(),
                dec64_size,
            ))
            .wrap_nullable(None),
        )];
        let c1_2 = [BlockEntry::Column(Column::Decimal(
            DecimalColumn::Decimal128(vec![500i128; n2].into(), dec128_size),
        ))];
        let params2 = [
            ProjectedBlock::from(&c0_2[..]),
            ProjectedBlock::from(&c1_2[..]),
            ProjectedBlock::from(&p2[..]),
        ];
        ht.add_groups(&mut probe, (&g2[..]).into(), &params2, (&[]).into(), n2)?;

        let mut flush = PayloadFlushState::default();
        let mut results = std::collections::HashMap::new();
        for payload in ht.into_payloads() {
            while let Some(block) = payload.merge_result(&mut flush)? {
                let s0 = block.get_by_offset(0).to_column();
                let s1 = block.get_by_offset(1).to_column();
                let cnt = block.get_by_offset(2).to_column();
                let grp = block.get_by_offset(3).to_column();
                for r in 0..block.num_rows() {
                    let ScalarRef::String(k) = grp.index(r).unwrap() else {
                        unreachable!()
                    };
                    let v0 = match s0.index(r).unwrap() {
                        ScalarRef::Null => None,
                        ScalarRef::Decimal(
                            databend_common_expression::types::DecimalScalar::Decimal64(v, _),
                        ) => Some(v),
                        other => panic!("unexpected s0: {other:?}"),
                    };
                    let ScalarRef::Decimal(
                        databend_common_expression::types::DecimalScalar::Decimal128(v1, _),
                    ) = s1.index(r).unwrap()
                    else {
                        unreachable!()
                    };
                    let ScalarRef::Number(databend_common_expression::types::NumberScalar::UInt64(
                        c,
                    )) = cnt.index(r).unwrap()
                    else {
                        unreachable!()
                    };
                    results.insert(k.to_string(), (v0, v1, c));
                }
            }
        }

        assert_eq!(results.len(), 4);
        let expected_a0: i64 = (0..n as i64)
            .filter(|i| i % 4 == 0)
            .map(|i| (i + 1) * 10)
            .sum::<i64>()
            + 100 * n2 as i64;
        let expected_a1: i128 = (0..n as i128)
            .filter(|i| i % 4 == 0)
            .map(|i| (i + 1) * 1_000_000)
            .sum::<i128>()
            + 500 * n2 as i128;
        assert_eq!(
            results["A"],
            (Some(expected_a0), expected_a1, 100 + n2 as u64)
        );
        // Group "D" had only NULLs in col0 -> MUST stay NULL!
        let expected_d1: i128 = (0..n as i128)
            .filter(|i| i % 4 == 3)
            .map(|i| (i + 1) * 1_000_000)
            .sum();
        assert_eq!(results["D"], (None, expected_d1, 100));
        // Also check UInt64Type sum0 / number path compiles cleanly.
        let _ = UInt64Type::data_type();
        Ok(())
    }
}
