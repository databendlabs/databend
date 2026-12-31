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
use std::marker::PhantomData;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnView;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate::DenseGroupPlaces;
use databend_common_expression::aggregate::MAX_DENSE_GROUPS;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::EncodedView;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::decimal::Decimal;
use databend_common_expression::types::i256;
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
use super::sum::DecimalSumOps;

struct AvgBuilder;

impl AvgBuilder {
    const NAME: &'static str = "avg";

    const METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::Null,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "averages non-null numeric values",
            definition: "avg(expr)",
            example: "select avg(number) from numbers(10)",
        },
    };

    fn arguments() -> ArgumentsPattern {
        ArgumentsPattern::fixed(vec![ArgumentPattern::any_numeric()])
    }

    fn register(registry: &mut AggregateRegistry) {
        NameRoute::new(
            &[Self::NAME],
            Self::arguments(),
            Self::METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::unary(false, Self::create))
        .then(MergeRoute::unary(true, Self::create))
        .then(PlainRoute::unary(Self::create))
        .then(IfRoute::unary(Self::create))
        .then(StateRoute::unary(Self::create))
        .then(DistinctRoute::<true>::unary(Self::create))
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: AvgBuilder::register,
    }
}

pub struct AggregateNumberAvgState<I, S>
where S: ArgType
{
    value: S::Scalar,
    count: u64,
    _i: PhantomData<fn(I)>,
}

impl<I, S> Default for AggregateNumberAvgState<I, S>
where
    I: ValueType,
    S: ArgType,
    I::Scalar: Number + AsPrimitive<S::Scalar>,
    S::Scalar: Number + AsPrimitive<f64> + std::ops::AddAssign,
{
    fn default() -> Self {
        Self {
            value: S::Scalar::default(),
            count: 0,
            _i: PhantomData,
        }
    }
}

impl<I, S> AggregateNumberAvgState<I, S>
where
    I: ValueType,
    S: ArgType,
    I::Scalar: Number + AsPrimitive<S::Scalar>,
    S::Scalar: Number + AsPrimitive<f64> + std::ops::AddAssign,
{
    pub fn state_description(sum_type: DataType) -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(sum_type),
            StateSerdeItem::DataType(UInt64Type::data_type()),
        ])
    }
}

impl<I, S> AvgState<I, Float64Type> for AggregateNumberAvgState<I, S>
where
    I: ValueType,
    S: ArgType,
    I::Scalar: Number + AsPrimitive<S::Scalar>,
    S::Scalar: Number + AsPrimitive<f64> + std::ops::AddAssign,
{
    type FunctionInfo = ();

    fn state_description(sum_type: DataType) -> AggregateStateDescription {
        AggregateNumberAvgState::<I, S>::state_description(sum_type)
    }

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: I::ScalarRef<'_>, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.count += 1;
        self.value += I::to_owned_scalar(value).as_();
        Ok(())
    }

    fn add_batch(
        &mut self,
        values: ColumnView<I>,
        validity: Option<&Bitmap>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let len = values.len();
        let valid_count = match validity {
            None => len,
            Some(v) => v.true_count(),
        };
        if valid_count == 0 {
            return Ok(());
        }
        self.count += valid_count as u64;
        with_column_view_iter!(I, &values, |iter| {
            match validity {
                None => {
                    for value in iter {
                        self.value += I::to_owned_scalar(value).as_();
                    }
                }
                Some(validity) => {
                    for (value, valid) in iter.zip(validity.iter()) {
                        if valid {
                            self.value += I::to_owned_scalar(value).as_();
                        }
                    }
                }
            }
        });
        Ok(())
    }

    fn add_keys(
        states: AggregateStateSet<'_>,
        values: ColumnView<I>,
        validity: Option<&Bitmap>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let (_places, offset) = states.typed_places::<Self>()?;
        if let Some(DenseGroupPlaces::Single(place)) = states.dense() {
            let state = place.next(offset).get::<Self>();
            return state.add_batch(values, validity, function_info);
        }
        if validity.is_none()
            && !matches!(
                S::data_type(),
                DataType::Number(NumberDataType::Float32 | NumberDataType::Float64)
            )
            && let Some(DenseGroupPlaces::Indexed {
                group_places,
                group_ids,
            }) = states.dense()
        {
            let num_groups = group_places.len();
            if num_groups <= MAX_DENSE_GROUPS {
                let mut sums = [S::Scalar::default(); MAX_DENSE_GROUPS];
                let mut counts = [0u64; MAX_DENSE_GROUPS];
                with_column_view_iter!(I, &values, |iter| {
                    for (&gid, v) in group_ids.iter().zip(iter) {
                        let g = gid as usize;
                        sums[g] += I::to_owned_scalar(v).as_();
                        counts[g] += 1;
                    }
                });
                for (g, &place) in group_places.iter().enumerate() {
                    let state = place.next(offset).get::<Self>();
                    state.value += sums[g];
                    state.count += counts[g];
                }
                return Ok(());
            }
        }
        with_column_view_iter!(I, &values, |values| {
            states.try_for_each_state_value::<Self, _>(values, validity, |state, value| {
                state.add(value, function_info)
            })
        })
    }

    fn merge(&mut self, rhs: &Self, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.count += rhs.count;
        self.value += rhs.value;
        Ok(())
    }

    fn serialize(
        states: AggregateStateSet<'_>,
        builders: &mut [ColumnBuilder],
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let (sum_builders, count_builders) = builders.split_at_mut(1);
        let mut sum_builder = S::downcast_builder(&mut sum_builders[0]);
        let mut count_builder = UInt64Type::downcast_builder(&mut count_builders[0]);
        states.for_each_state::<Self>(None, |state| {
            sum_builder.push_item(S::to_scalar_ref(&state.value));
            count_builder.push_item(state.count);
        })
    }

    fn merge_serialized(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        try_merge_serialized_pair::<Self, S, UInt64Type>(
            input.states,
            input.state,
            input.filter,
            0,
            1,
            |state, sum, count| {
                state.value += S::to_owned_scalar(sum);
                state.count += count;
                Ok(())
            },
        )
    }

    fn merge_result(
        &mut self,
        mut builder: <Float64Type as ValueType>::ColumnBuilderMut<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let value = self.value.as_() / (self.count as f64);
        builder.push_item(F64::from(value));
        Ok(())
    }
}

pub struct AggregateDecimalAvgState<const SHOULD_CHECK_OVERFLOW: bool, T>
where T: Decimal
{
    value: T,
    count: u64,
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> Default
    for AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, T>
where T: Decimal
{
    fn default() -> Self {
        Self {
            value: T::default(),
            count: 0,
        }
    }
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, T>
where T: Decimal
{
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::DataType(DataType::Decimal(T::default_decimal_size())),
            StateSerdeItem::DataType(UInt64Type::data_type()),
        ])
    }
}

pub struct DecimalAvgData {
    scale_add: u8,
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, T>
where T: DecimalSumOps + std::ops::AddAssign
{
    fn add_internal(&mut self, count: u64, value: T) -> Result<()> {
        self.count += count;
        self.value += value;
        if SHOULD_CHECK_OVERFLOW && (self.value > T::DECIMAL_MAX || self.value < T::DECIMAL_MIN) {
            return Err(ErrorCode::Overflow(format!(
                "Decimal overflow: {:?} not in [{}, {}]",
                self.value,
                T::DECIMAL_MIN,
                T::DECIMAL_MAX,
            )));
        }
        Ok(())
    }
}

trait DecimalAvgFastOps: DecimalSumOps + std::ops::AddAssign {
    fn try_add_keys_dense<const SHOULD_CHECK_OVERFLOW: bool>(
        offset: usize,
        group_places: &[databend_common_expression::StateAddr],
        group_ids: &[u8],
        values: &ColumnView<DecimalType<Self>>,
    ) -> Option<Result<()>>;
}

impl DecimalAvgFastOps for i64 {
    fn try_add_keys_dense<const SHOULD_CHECK_OVERFLOW: bool>(
        offset: usize,
        group_places: &[databend_common_expression::StateAddr],
        group_ids: &[u8],
        values: &ColumnView<DecimalType<Self>>,
    ) -> Option<Result<()>> {
        let num_groups = group_places.len();
        if num_groups == 0 || num_groups > MAX_DENSE_GROUPS {
            return None;
        }
        match values {
            ColumnView::Column(buf) => {
                let slice = buf.as_slice();
                let n = slice.len();
                let mut sums = [0i128; MAX_DENSE_GROUPS * 4];
                let mut counts = [0u64; MAX_DENSE_GROUPS * 4];
                let mut max_abs = 0u64;
                let mut i = 0usize;
                while i + 4 <= n {
                    let g0 = (group_ids[i] as usize) << 2;
                    let g1 = ((group_ids[i + 1] as usize) << 2) | 1;
                    let g2 = ((group_ids[i + 2] as usize) << 2) | 2;
                    let g3 = ((group_ids[i + 3] as usize) << 2) | 3;
                    let v0 = slice[i];
                    let v1 = slice[i + 1];
                    let v2 = slice[i + 2];
                    let v3 = slice[i + 3];
                    max_abs = max_abs
                        .max(v0.unsigned_abs())
                        .max(v1.unsigned_abs())
                        .max(v2.unsigned_abs())
                        .max(v3.unsigned_abs());
                    sums[g0] += v0 as i128;
                    sums[g1] += v1 as i128;
                    sums[g2] += v2 as i128;
                    sums[g3] += v3 as i128;
                    counts[g0] += 1;
                    counts[g1] += 1;
                    counts[g2] += 1;
                    counts[g3] += 1;
                    i += 4;
                }
                while i < n {
                    let g = (group_ids[i] as usize) << 2;
                    let v = slice[i];
                    max_abs = max_abs.max(v.unsigned_abs());
                    sums[g] += v as i128;
                    counts[g] += 1;
                    i += 1;
                }

                // Verify no intermediate prefix in any group could have exceeded DECIMAL_MAX.
                let mut total_sums = [0i128; MAX_DENSE_GROUPS];
                let mut total_counts = [0u64; MAX_DENSE_GROUPS];
                for g in 0..num_groups {
                    let base = g << 2;
                    let ds = sums[base] + sums[base + 1] + sums[base + 2] + sums[base + 3];
                    let dc = counts[base] + counts[base + 1] + counts[base + 2] + counts[base + 3];
                    total_sums[g] = ds;
                    total_counts[g] = dc;
                    if SHOULD_CHECK_OVERFLOW {
                        let state = group_places[g]
                            .next(offset)
                            .get::<AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, i64>>();
                        let worst = (state.value as i128).abs() + (max_abs as i128) * (dc as i128);
                        if worst > i64::DECIMAL_MAX as i128 {
                            return None;
                        }
                    }
                }
                for g in 0..num_groups {
                    let state = group_places[g]
                        .next(offset)
                        .get::<AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, i64>>();
                    state.value = state.value.wrapping_add(total_sums[g] as i64);
                    state.count += total_counts[g];
                }
                Some(Ok(()))
            }
            ColumnView::Encoded(EncodedView::Dict { keys, values: dict }) => {
                let dict_slice = dict.as_slice();
                let mut max_abs = 0u64;
                for &v in dict_slice {
                    max_abs = max_abs.max(v.unsigned_abs());
                }
                let mut sums = [0i128; MAX_DENSE_GROUPS * 4];
                let mut counts = [0u64; MAX_DENSE_GROUPS * 4];
                with_narrow_buffer!(keys, |codes| {
                    let n = codes.len();
                    let mut i = 0usize;
                    while i + 4 <= n {
                        let g0 = (group_ids[i] as usize) << 2;
                        let g1 = ((group_ids[i + 1] as usize) << 2) | 1;
                        let g2 = ((group_ids[i + 2] as usize) << 2) | 2;
                        let g3 = ((group_ids[i + 3] as usize) << 2) | 3;
                        // SAFETY: dictionary codes are guaranteed in bounds of `dict_slice`.
                        unsafe {
                            sums[g0] += *dict_slice.get_unchecked(codes[i] as usize) as i128;
                            sums[g1] += *dict_slice.get_unchecked(codes[i + 1] as usize) as i128;
                            sums[g2] += *dict_slice.get_unchecked(codes[i + 2] as usize) as i128;
                            sums[g3] += *dict_slice.get_unchecked(codes[i + 3] as usize) as i128;
                        }
                        counts[g0] += 1;
                        counts[g1] += 1;
                        counts[g2] += 1;
                        counts[g3] += 1;
                        i += 4;
                    }
                    while i < n {
                        let g = (group_ids[i] as usize) << 2;
                        // SAFETY: dictionary codes are guaranteed in bounds of `dict_slice`.
                        sums[g] += unsafe { *dict_slice.get_unchecked(codes[i] as usize) as i128 };
                        counts[g] += 1;
                        i += 1;
                    }
                });
                let mut total_sums = [0i128; MAX_DENSE_GROUPS];
                let mut total_counts = [0u64; MAX_DENSE_GROUPS];
                for g in 0..num_groups {
                    let base = g << 2;
                    let ds = sums[base] + sums[base + 1] + sums[base + 2] + sums[base + 3];
                    let dc = counts[base] + counts[base + 1] + counts[base + 2] + counts[base + 3];
                    total_sums[g] = ds;
                    total_counts[g] = dc;
                    if SHOULD_CHECK_OVERFLOW {
                        let state = group_places[g]
                            .next(offset)
                            .get::<AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, i64>>();
                        let worst = (state.value as i128).abs() + (max_abs as i128) * (dc as i128);
                        if worst > i64::DECIMAL_MAX as i128 {
                            return None;
                        }
                    }
                }
                for g in 0..num_groups {
                    let state = group_places[g]
                        .next(offset)
                        .get::<AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, i64>>();
                    state.value = state.value.wrapping_add(total_sums[g] as i64);
                    state.count += total_counts[g];
                }
                Some(Ok(()))
            }
            _ => None,
        }
    }
}

impl DecimalAvgFastOps for i128 {
    fn try_add_keys_dense<const SHOULD_CHECK_OVERFLOW: bool>(
        offset: usize,
        group_places: &[databend_common_expression::StateAddr],
        group_ids: &[u8],
        values: &ColumnView<DecimalType<Self>>,
    ) -> Option<Result<()>> {
        let num_groups = group_places.len();
        if num_groups == 0 || num_groups > MAX_DENSE_GROUPS {
            return None;
        }
        let ColumnView::Column(buf) = values else {
            return None;
        };
        let slice = buf.as_slice();
        let n = slice.len();
        // Fast path when all values in this batch fit in i64 and all existing states are
        // well within i128::DECIMAL_MAX - i64::MAX.
        if SHOULD_CHECK_OVERFLOW {
            let safe_limit = i128::DECIMAL_MAX - (i64::MAX as i128);
            for &place in group_places {
                let state = place
                    .next(offset)
                    .get::<AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, i128>>();
                if state.value > safe_limit || state.value < -safe_limit {
                    return None;
                }
            }
        }
        let mut sums = [0i64; MAX_DENSE_GROUPS * 4];
        let mut counts = [0u64; MAX_DENSE_GROUPS * 4];
        let mut hi_mismatch = 0u64;
        let mut max_abs = 0u64;
        let mut i = 0usize;
        while i + 4 <= n {
            let v0 = slice[i];
            let v1 = slice[i + 1];
            let v2 = slice[i + 2];
            let v3 = slice[i + 3];
            let lo0 = v0 as i64;
            let lo1 = v1 as i64;
            let lo2 = v2 as i64;
            let lo3 = v3 as i64;
            hi_mismatch |= ((v0 >> 64) as u64) ^ ((lo0 >> 63) as u64);
            hi_mismatch |= ((v1 >> 64) as u64) ^ ((lo1 >> 63) as u64);
            hi_mismatch |= ((v2 >> 64) as u64) ^ ((lo2 >> 63) as u64);
            hi_mismatch |= ((v3 >> 64) as u64) ^ ((lo3 >> 63) as u64);
            max_abs = max_abs
                .max(lo0.unsigned_abs())
                .max(lo1.unsigned_abs())
                .max(lo2.unsigned_abs())
                .max(lo3.unsigned_abs());
            let g0 = (group_ids[i] as usize) << 2;
            let g1 = ((group_ids[i + 1] as usize) << 2) | 1;
            let g2 = ((group_ids[i + 2] as usize) << 2) | 2;
            let g3 = ((group_ids[i + 3] as usize) << 2) | 3;
            sums[g0] = sums[g0].wrapping_add(lo0);
            sums[g1] = sums[g1].wrapping_add(lo1);
            sums[g2] = sums[g2].wrapping_add(lo2);
            sums[g3] = sums[g3].wrapping_add(lo3);
            counts[g0] += 1;
            counts[g1] += 1;
            counts[g2] += 1;
            counts[g3] += 1;
            i += 4;
        }
        while i < n {
            let v = slice[i];
            let lo = v as i64;
            hi_mismatch |= ((v >> 64) as u64) ^ ((lo >> 63) as u64);
            max_abs = max_abs.max(lo.unsigned_abs());
            let g = (group_ids[i] as usize) << 2;
            sums[g] = sums[g].wrapping_add(lo);
            counts[g] += 1;
            i += 1;
        }
        if hi_mismatch != 0 || (max_abs as u128) * (n as u128) > i64::MAX as u128 {
            return None;
        }
        for (g, place) in group_places.iter().enumerate().take(num_groups) {
            let base = g << 2;
            let ds = sums[base] as i128
                + sums[base + 1] as i128
                + sums[base + 2] as i128
                + sums[base + 3] as i128;
            let dc = counts[base] + counts[base + 1] + counts[base + 2] + counts[base + 3];
            let state = place
                .next(offset)
                .get::<AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, i128>>();
            state.value += ds;
            state.count += dc;
        }
        Some(Ok(()))
    }
}

impl DecimalAvgFastOps for i256 {
    fn try_add_keys_dense<const SHOULD_CHECK_OVERFLOW: bool>(
        _offset: usize,
        _group_places: &[databend_common_expression::StateAddr],
        _group_ids: &[u8],
        _values: &ColumnView<DecimalType<Self>>,
    ) -> Option<Result<()>> {
        None
    }
}

impl<const SHOULD_CHECK_OVERFLOW: bool, T> AvgState<DecimalType<T>, DecimalType<T>>
    for AggregateDecimalAvgState<SHOULD_CHECK_OVERFLOW, T>
where T: DecimalAvgFastOps
{
    type FunctionInfo = DecimalAvgData;

    fn state_description(_sum_type: DataType) -> AggregateStateDescription {
        AggregateDecimalAvgState::<SHOULD_CHECK_OVERFLOW, T>::state_description()
    }

    fn init(_function_info: &Self::FunctionInfo) -> Self {
        Self::default()
    }

    fn add(&mut self, value: T, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.add_internal(1, value)
    }

    fn add_batch(
        &mut self,
        values: ColumnView<DecimalType<T>>,
        validity: Option<&Bitmap>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let valid_count = match validity {
            None => values.len(),
            Some(v) => v.true_count(),
        };
        if valid_count == 0 {
            return Ok(());
        }
        let mut raw = self.value.to_u64_array();
        let res = T::add_batch_decimal::<SHOULD_CHECK_OVERFLOW>(&mut raw, values, validity);
        self.value = T::from_u64_array(raw);
        res?;
        self.count += valid_count as u64;
        Ok(())
    }

    fn add_keys(
        states: AggregateStateSet<'_>,
        values: ColumnView<DecimalType<T>>,
        validity: Option<&Bitmap>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let (_places, offset) = states.typed_places::<Self>()?;
        if let Some(DenseGroupPlaces::Single(place)) = states.dense() {
            let state = place.next(offset).get::<Self>();
            return state.add_batch(values, validity, function_info);
        }
        if validity.is_none()
            && let Some(DenseGroupPlaces::Indexed {
                group_places,
                group_ids,
            }) = states.dense()
            && let Some(res) = T::try_add_keys_dense::<SHOULD_CHECK_OVERFLOW>(
                offset,
                group_places,
                group_ids,
                &values,
            )
        {
            return res;
        }
        with_column_view_iter!(DecimalType<T>, &values, |values| {
            states.try_for_each_state_value::<Self, _>(values, validity, |state, value| {
                state.add(value, function_info)
            })
        })
    }

    fn merge(&mut self, rhs: &Self, _function_info: &Self::FunctionInfo) -> Result<()> {
        self.add_internal(rhs.count, rhs.value)
    }

    fn serialize(
        states: AggregateStateSet<'_>,
        builders: &mut [ColumnBuilder],
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        let (sum_builders, count_builders) = builders.split_at_mut(1);
        let mut sum_builder = DecimalType::<T>::downcast_builder(&mut sum_builders[0]);
        let mut count_builder = UInt64Type::downcast_builder(&mut count_builders[0]);
        states.for_each_state::<Self>(None, |state| {
            sum_builder.push_item(DecimalType::<T>::to_scalar_ref(&state.value));
            count_builder.push_item(state.count);
        })
    }

    fn merge_serialized(
        input: MergeSerializedInput<'_>,
        _function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        try_merge_serialized_pair::<Self, DecimalType<T>, UInt64Type>(
            input.states,
            input.state,
            input.filter,
            0,
            1,
            |state, sum, count| state.add_internal(count, sum),
        )
    }

    fn merge_result(
        &mut self,
        mut builder: <DecimalType<T> as ValueType>::ColumnBuilderMut<'_>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        match self
            .value
            .checked_mul(T::e(function_info.scale_add))
            .and_then(|v| v.checked_div(T::from_i128_uncheck(self.count.into())))
        {
            Some(value) => {
                builder.push_item(DecimalType::<T>::to_scalar_ref(&value));
                Ok(())
            }
            None => Err(ErrorCode::Overflow(format!(
                "Decimal overflow: {} mul {}",
                self.value,
                T::e(function_info.scale_add)
            ))),
        }
    }
}

impl AvgBuilder {
    fn create(build: UnaryBuildContext<'_, impl Combinator>) -> Result<AggregateCallRef> {
        let data_type = build.arg_type().clone();
        let display_name = build.name().to_string();

        with_number_mapped_type!(|NUM| match &data_type {
            DataType::Number(NumberDataType::NUM) => {
                type SumNumber = <NUM as ResultTypeOfUnary>::Sum;
                type State = AggregateNumberAvgState<NumberType<NUM>, NumberType<SumNumber>>;
                Self::create_number::<State, NumberType<NUM>>(
                    build,
                    NumberType::<SumNumber>::data_type(),
                )
            }
            DataType::Decimal(size) => {
                with_decimal_mapped_type!(|DECIMAL| match size.data_kind() {
                    DecimalDataKind::DECIMAL => {
                        let decimal_size =
                            DecimalSize::new_unchecked(DECIMAL::MAX_PRECISION, size.scale().max(4));
                        let scale_add = decimal_size.scale() - size.scale();
                        let return_type = DataType::Decimal(decimal_size);
                        let function_info = DecimalAvgData { scale_add };

                        // Division cannot recover a sum that has already overflowed,
                        // including when the input uses Decimal64 storage.
                        Self::create_decimal::<AggregateDecimalAvgState<true, DECIMAL>, DECIMAL>(
                            build,
                            return_type,
                            function_info,
                        )
                    }
                })
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "{} does not support type '{:?}'",
                display_name, data_type
            ))),
        })
    }

    fn create_number<S, I>(
        build: UnaryBuildContext<'_, impl Combinator>,
        sum_type: DataType,
    ) -> Result<AggregateCallRef>
    where
        S: AvgState<I, Float64Type, FunctionInfo = ()>,
        I: AccessType,
    {
        let state = S::state_description(sum_type);
        Self::create_instance::<S, I, Float64Type>(
            build,
            Float64Type::data_type(),
            state,
            Arc::new(()),
        )
    }

    fn create_decimal<S, T>(
        build: UnaryBuildContext<'_, impl Combinator>,
        return_type: DataType,
        function_info: DecimalAvgData,
    ) -> Result<AggregateCallRef>
    where
        S: AvgState<DecimalType<T>, DecimalType<T>, FunctionInfo = DecimalAvgData>,
        T: Decimal,
    {
        Self::create_instance::<S, DecimalType<T>, DecimalType<T>>(
            build,
            return_type,
            S::state_description(DataType::Null),
            Arc::new(function_info),
        )
    }

    fn create_instance<S, I, R>(
        build: UnaryBuildContext<'_, impl Combinator>,
        return_type: DataType,
        state: AggregateStateDescription,
        function_info: Arc<S::FunctionInfo>,
    ) -> Result<AggregateCallRef>
    where
        S: AvgState<I, R>,
        I: AccessType,
        R: ValueType,
    {
        let eval = AvgEval::<S, I, R>::new(function_info);
        build.create_unary_or_null_with_eval::<I, R, _>(return_type.wrap_nullable(), state, eval)
    }
}

trait AvgState<I, R>: Send + 'static
where
    I: AccessType,
    R: ValueType,
{
    type FunctionInfo: Send + Sync + 'static;

    fn init(function_info: &Self::FunctionInfo) -> Self;

    fn add(&mut self, value: I::ScalarRef<'_>, function_info: &Self::FunctionInfo) -> Result<()>;

    fn add_batch(
        &mut self,
        values: ColumnView<I>,
        validity: Option<&Bitmap>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()> {
        with_column_view_iter!(I, &values, |values| {
            try_for_each_selected(values, validity, |value| self.add(value, function_info))
        })
    }

    fn add_keys(
        states: AggregateStateSet<'_>,
        values: ColumnView<I>,
        validity: Option<&Bitmap>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()>
    where
        Self: Sized,
    {
        with_column_view_iter!(I, &values, |values| {
            states.try_for_each_state_value::<Self, _>(values, validity, |state, value| {
                state.add(value, function_info)
            })
        })
    }

    fn merge(&mut self, rhs: &Self, function_info: &Self::FunctionInfo) -> Result<()>;

    fn merge_owned(&mut self, rhs: &mut Self, function_info: &Self::FunctionInfo) -> Result<()> {
        self.merge(rhs, function_info)
    }

    fn serialize(
        states: AggregateStateSet<'_>,
        builders: &mut [ColumnBuilder],
        function_info: &Self::FunctionInfo,
    ) -> Result<()>;

    fn merge_serialized(
        input: MergeSerializedInput<'_>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()>;

    fn merge_result(
        &mut self,
        builder: R::ColumnBuilderMut<'_>,
        function_info: &Self::FunctionInfo,
    ) -> Result<()>;

    unsafe fn drop_state(state: &mut Self, _function_info: &Self::FunctionInfo) {
        unsafe { std::ptr::drop_in_place(state) };
    }

    fn state_description(sum_type: DataType) -> AggregateStateDescription;
}

struct AvgEval<S, I, R>
where
    S: AvgState<I, R>,
    I: AccessType,
    R: ValueType,
{
    function_info: Arc<S::FunctionInfo>,
    _p: PhantomData<fn(S, I, R)>,
}

impl<S, I, R> AvgEval<S, I, R>
where
    S: AvgState<I, R>,
    I: AccessType,
    R: ValueType,
{
    fn new(function_info: Arc<S::FunctionInfo>) -> Self {
        Self {
            function_info,
            _p: PhantomData,
        }
    }
}

impl<S, I, R> UnaryEval<I, R> for AvgEval<S, I, R>
where
    S: AvgState<I, R>,
    I: AccessType,
    R: ValueType,
{
    fn init_state(&self, state: AggrState<'_>) {
        state.write(|| S::init(&self.function_info));
    }

    fn accumulate(&self, input: UnaryAccumulateInput<'_>) -> Result<()> {
        let values = input.column.downcast::<I>().unwrap();
        let state = input.state.get::<S>();
        state.add_batch(values, input.validity, &self.function_info)
    }

    fn accumulate_keys(&self, input: UnaryAccumulateKeysInput<'_>) -> Result<()> {
        let values = input.column.downcast::<I>().unwrap();
        S::add_keys(input.states, values, input.validity, &self.function_info)
    }

    fn accumulate_row(&self, input: UnaryAccumulateRowInput<'_>) -> Result<()> {
        let values = input.column.downcast::<I>().unwrap();
        let value = values.index(input.row).unwrap();
        let state = input.state.get::<S>();
        state.add(value, &self.function_info)
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        S::serialize(input.states, input.builders, &self.function_info)
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        S::merge_serialized(input, &self.function_info)
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        input
            .state
            .get::<S>()
            .merge_owned(input.rhs.get::<S>(), &self.function_info)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let builder = R::downcast_builder(input.builder);
        input
            .state
            .get::<S>()
            .merge_result(builder, &self.function_info)
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<S>();
        unsafe { S::drop_state(state, &self.function_info) };
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::AggrStateLoc;
    use databend_common_expression::StateAddr;
    use databend_common_expression::types::NarrowBuffer;

    use super::*;

    #[test]
    fn decimal_avg_dense_groups_and_overflow() -> Result<()> {
        let loc = [AggrStateLoc::Custom(0, 0)];
        let mut states = [
            AggregateDecimalAvgState::<true, i64>::default(),
            AggregateDecimalAvgState::<true, i64>::default(),
            AggregateDecimalAvgState::<true, i64>::default(),
            AggregateDecimalAvgState::<true, i64>::default(),
        ];
        let gp: Vec<StateAddr> = states
            .iter_mut()
            .map(|s| StateAddr::from((s as *mut AggregateDecimalAvgState<true, i64>).cast::<u8>()))
            .collect();
        let n = 500usize;
        let gids: Vec<u8> = (0..n).map(|i| (i % 4) as u8).collect();
        let places: Vec<StateAddr> = gids.iter().map(|&g| gp[g as usize]).collect();
        let vals: Vec<i64> = (0..n as i64).map(|i| (i + 1) * 100).collect();
        let info = DecimalAvgData { scale_add: 2 };

        // Plain Column dense fast path
        AggregateDecimalAvgState::<true, i64>::add_keys(
            AggregateStateSet::new_with_dense(
                &places,
                &loc,
                Some(DenseGroupPlaces::Indexed {
                    group_places: &gp,
                    group_ids: &gids,
                }),
            ),
            ColumnView::Column(vals.clone().into()),
            None,
            &info,
        )?;
        // Dict Column dense fast path
        let dict_vals = vec![10i64, 20, 30, 40];
        let codes: Vec<u8> = (0..n).map(|i| (i % 4) as u8).collect();
        AggregateDecimalAvgState::<true, i64>::add_keys(
            AggregateStateSet::new_with_dense(
                &places,
                &loc,
                Some(DenseGroupPlaces::Indexed {
                    group_places: &gp,
                    group_ids: &gids,
                }),
            ),
            ColumnView::Encoded(EncodedView::Dict {
                keys: NarrowBuffer::U8(codes.into()),
                values: dict_vals.clone().into(),
            }),
            None,
            &info,
        )?;

        for g in 0..4usize {
            let expected_sum: i64 = (0..n as i64)
                .filter(|&i| i as usize % 4 == g)
                .map(|i| (i + 1) * 100 + dict_vals[g])
                .sum();
            assert_eq!(states[g].value, expected_sum);
            assert_eq!(states[g].count, (n / 4 * 2) as u64);
        }

        // Overflow near DECIMAL_MAX falls back cleanly and returns Err.
        let mut ov = [AggregateDecimalAvgState::<true, i64> {
            value: i64::DECIMAL_MAX - 1,
            count: 1,
        }];
        let ov_gp = [StateAddr::from(
            (&mut ov[0] as *mut AggregateDecimalAvgState<true, i64>).cast::<u8>(),
        )];
        let ov_places = [ov_gp[0], ov_gp[0], ov_gp[0]];
        let ov_gids = [0u8, 0, 0];
        let res = AggregateDecimalAvgState::<true, i64>::add_keys(
            AggregateStateSet::new_with_dense(
                &ov_places,
                &loc,
                Some(DenseGroupPlaces::Indexed {
                    group_places: &ov_gp,
                    group_ids: &ov_gids,
                }),
            ),
            ColumnView::Column(vec![1i64, 1, -1].into()),
            None,
            &info,
        );
        assert!(res.is_err());
        Ok(())
    }
}
