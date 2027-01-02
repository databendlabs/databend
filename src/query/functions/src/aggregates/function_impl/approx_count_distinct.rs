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
use std::hash::Hash;

use borsh::BorshSerialize;
use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateType;
use databend_common_expression::BlockEntry;
use databend_common_expression::Scalar;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::BuilderExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::ValueType;
use databend_common_expression::utils::column_merge_validity;
use databend_common_expression::with_number_mapped_type;
use simple_hll::Hasher as HllHasher;
use simple_hll::HyperLogLog;

use super::AggregateRegistration;
use super::adaptors::*;
use crate::aggregates::common::extract_number_param;

struct ApproxCountDistinctBuilder;

impl ApproxCountDistinctBuilder {
    fn register(registry: &mut AggregateRegistry) {
        NameRoute::new(
            &["approx_count_distinct", "hll"],
            ArgumentsPattern::fixed(vec![ArgumentPattern::any()]),
            Self::APPROX_COUNT_DISTINCT_METADATA,
            NullInput::Filter,
        )
        .then(MergeRoute::unary(false, Self::create))
        .then(MergeRoute::unary(true, Self::create))
        .then(PlainRoute::unary(Self::create))
        .then(IfRoute::unary(Self::create))
        .then(StateRoute::unary(Self::create))
        .register(registry);
    }
}

inventory::submit! {
    AggregateRegistration {
        register: ApproxCountDistinctBuilder::register,
    }
}

impl ApproxCountDistinctBuilder {
    const APPROX_COUNT_DISTINCT_METADATA: AggregateMetadata = AggregateMetadata {
        null_argument_result: NullArgumentResult::UInt64Zero,
        eager_aggregation: EagerAggregation::Unsupported,
        sort_policy: SortPolicy::Unsupported,
        documentation: AggregateDocumentation {
            category: "Aggregate",
            description: "estimates the number of distinct input values",
            definition: "approx_count_distinct(expr)",
            example: "select approx_count_distinct(number) from numbers(10)",
        },
    };
}

macro_rules! dispatch_hll {
    ($hll:expr, |$inner:ident| $body:expr) => {
        match $hll {
            Hll::P14($inner) => $body,
            Hll::P13($inner) => $body,
            Hll::P12($inner) => $body,
            Hll::P11($inner) => $body,
            Hll::P10($inner) => $body,
            Hll::P9($inner) => $body,
            Hll::P8($inner) => $body,
            Hll::P7($inner) => $body,
            Hll::P6($inner) => $body,
            Hll::P5($inner) => $body,
            Hll::P4($inner) => $body,
        }
    };
}

enum Hll {
    P4(HyperLogLog<4>),
    P5(HyperLogLog<5>),
    P6(HyperLogLog<6>),
    P7(HyperLogLog<7>),
    P8(HyperLogLog<8>),
    P9(HyperLogLog<9>),
    P10(HyperLogLog<10>),
    P11(HyperLogLog<11>),
    P12(HyperLogLog<12>),
    P13(HyperLogLog<13>),
    P14(HyperLogLog<14>),
}

impl Hll {
    fn new(p: u8) -> Self {
        match p {
            4 => Self::P4(HyperLogLog::default()),
            5 => Self::P5(HyperLogLog::default()),
            6 => Self::P6(HyperLogLog::default()),
            7 => Self::P7(HyperLogLog::default()),
            8 => Self::P8(HyperLogLog::default()),
            9 => Self::P9(HyperLogLog::default()),
            10 => Self::P10(HyperLogLog::default()),
            11 => Self::P11(HyperLogLog::default()),
            12 => Self::P12(HyperLogLog::default()),
            13 => Self::P13(HyperLogLog::default()),
            14 => Self::P14(HyperLogLog::default()),
            _ => unreachable!(),
        }
    }

    #[inline]
    fn add_hash(&mut self, hash: u64) {
        dispatch_hll!(self, |h| h.add_hash(hash));
    }

    fn add_hashes(&mut self, hashes: &[u64]) {
        dispatch_hll!(self, |h| {
            for &hash in hashes {
                h.add_hash(hash);
            }
        });
    }

    fn merge(&mut self, rhs: &Self) {
        match (self, rhs) {
            (Self::P14(l), Self::P14(r)) => l.merge(r),
            (Self::P13(l), Self::P13(r)) => l.merge(r),
            (Self::P12(l), Self::P12(r)) => l.merge(r),
            (Self::P11(l), Self::P11(r)) => l.merge(r),
            (Self::P10(l), Self::P10(r)) => l.merge(r),
            (Self::P9(l), Self::P9(r)) => l.merge(r),
            (Self::P8(l), Self::P8(r)) => l.merge(r),
            (Self::P7(l), Self::P7(r)) => l.merge(r),
            (Self::P6(l), Self::P6(r)) => l.merge(r),
            (Self::P5(l), Self::P5(r)) => l.merge(r),
            (Self::P4(l), Self::P4(r)) => l.merge(r),
            _ => unreachable!("HLL precision mismatch"),
        }
    }

    fn count(&self) -> u64 {
        dispatch_hll!(self, |h| h.count() as u64)
    }

    fn serialize_into(&self, data: &mut Vec<u8>) -> Result<()> {
        dispatch_hll!(self, |h| {
            BorshSerialize::serialize(h, data)?;
        });
        Ok(())
    }

    fn merge_serialized(&mut self, mut data: &[u8]) -> Result<()> {
        dispatch_hll!(self, |h| {
            h.merge_borsh_reader(&mut data)?;
        });
        Ok(())
    }
}

/// Non-generic HyperLogLog state shared across all input types and precisions so
/// `approx_count_distinct` does not instantiate the `P x DataType x MAYBE_NULL` product.
pub struct ApproxCountDistinctState {
    hll: Hll,
}

impl ApproxCountDistinctState {
    pub fn state_description() -> AggregateStateDescription {
        AggregateStateDescription::new(vec![AggrStateType::Custom(Layout::new::<Self>())], vec![
            StateSerdeItem::Binary(None),
        ])
        .with_manual_drop(true)
    }
}

#[inline]
fn hll_hash_value<T: ?Sized + Hash>(value: &T) -> u64 {
    <simple_hll::FrozenAHash as HllHasher>::hll_hash(value)
}

fn hash_typed_into_hll<T>(entry: &BlockEntry, validity: Option<&Bitmap>, state: &mut Hll)
where
    T: ValueType,
    for<'a> T::ScalarRef<'a>: Hash,
{
    const CHUNK: usize = 1024;
    let mut hashes = [0u64; CHUNK];
    let mut len = 0usize;
    let view = entry.downcast::<T>().unwrap();
    match &view {
        databend_common_expression::ColumnView::Column(col) => {
            for_each_selected(T::iter_column(col), validity, |value| {
                hashes[len] = hll_hash_value(&value);
                len += 1;
                if len == CHUNK {
                    state.add_hashes(&hashes);
                    len = 0;
                }
            });
        }
        _ => {
            for_each_selected(view.iter(), validity, |value| {
                hashes[len] = hll_hash_value(&value);
                len += 1;
                if len == CHUNK {
                    state.add_hashes(&hashes);
                    len = 0;
                }
            });
        }
    }
    if len > 0 {
        state.add_hashes(&hashes[..len]);
    }
}

#[inline(never)]
fn hash_string_p14(
    view: &databend_common_expression::ColumnView<StringType>,
    validity: Option<&Bitmap>,
    h: &mut HyperLogLog<14>,
) {
    match view {
        databend_common_expression::ColumnView::Column(col) => match validity {
            Some(v) => {
                for (value, selected) in StringType::iter_column(col).zip(v.iter()) {
                    if selected {
                        h.add_object(&value);
                    }
                }
            }
            None => {
                for value in StringType::iter_column(col) {
                    h.add_object(&value);
                }
            }
        },
        _ => {
            for_each_selected(view.iter(), validity, |value| {
                h.add_object(&value);
            });
        }
    }
}

fn hash_string_into_hll(entry: &BlockEntry, validity: Option<&Bitmap>, state: &mut Hll) {
    let view = entry.downcast::<StringType>().unwrap();
    if let Hll::P14(h) = state {
        hash_string_p14(&view, validity, h);
        return;
    }
    const CHUNK: usize = 1024;
    let mut hashes = [0u64; CHUNK];
    let mut len = 0usize;
    match &view {
        databend_common_expression::ColumnView::Column(col) => {
            for_each_selected(StringType::iter_column(col), validity, |value| {
                hashes[len] = hll_hash_value(value);
                len += 1;
                if len == CHUNK {
                    state.add_hashes(&hashes);
                    len = 0;
                }
            });
        }
        _ => {
            for_each_selected(view.iter(), validity, |value| {
                hashes[len] = hll_hash_value(value);
                len += 1;
                if len == CHUNK {
                    state.add_hashes(&hashes);
                    len = 0;
                }
            });
        }
    }
    if len > 0 {
        state.add_hashes(&hashes[..len]);
    }
}

fn hash_typed_keys<T>(
    entry: &BlockEntry,
    validity: Option<&Bitmap>,
    states: &AggregateStateSet<'_>,
) -> Result<()>
where
    T: ValueType,
    for<'a> T::ScalarRef<'a>: Hash,
{
    let view = entry.downcast::<T>().unwrap();
    match &view {
        databend_common_expression::ColumnView::Column(col) => states
            .for_each_state_value::<ApproxCountDistinctState, _>(
                T::iter_column(col),
                validity,
                |state, value| {
                    state.hll.add_hash(hll_hash_value(&value));
                },
            ),
        _ => states.for_each_state_value::<ApproxCountDistinctState, _>(
            view.iter(),
            validity,
            |state, value| {
                state.hll.add_hash(hll_hash_value(&value));
            },
        ),
    }
}

fn hash_string_keys(
    entry: &BlockEntry,
    validity: Option<&Bitmap>,
    states: &AggregateStateSet<'_>,
) -> Result<()> {
    let view = entry.downcast::<StringType>().unwrap();
    match &view {
        databend_common_expression::ColumnView::Column(col) => states
            .for_each_state_value::<ApproxCountDistinctState, _>(
                StringType::iter_column(col),
                validity,
                |state, value| {
                    state.hll.add_hash(hll_hash_value(value));
                },
            ),
        _ => states.for_each_state_value::<ApproxCountDistinctState, _>(
            view.iter(),
            validity,
            |state, value| {
                state.hll.add_hash(hll_hash_value(value));
            },
        ),
    }
}

fn hash_single_row(entry: &BlockEntry, arg_type: &DataType, row: usize) -> u64 {
    with_number_mapped_type!(|NUM_TYPE| match arg_type {
        DataType::Number(NumberDataType::NUM_TYPE) => {
            let view = entry.downcast::<NumberType<NUM_TYPE>>().unwrap();
            hll_hash_value(&view.index(row).unwrap())
        }
        DataType::String => {
            let view = entry.downcast::<StringType>().unwrap();
            hll_hash_value(view.index(row).unwrap())
        }
        DataType::Date => {
            let view = entry.downcast::<DateType>().unwrap();
            hll_hash_value(&view.index(row).unwrap())
        }
        DataType::Timestamp => {
            let view = entry.downcast::<TimestampType>().unwrap();
            hll_hash_value(&view.index(row).unwrap())
        }
        _ => {
            let view = entry.downcast::<AnyType>().unwrap();
            hll_hash_value(&view.index(row).unwrap())
        }
    })
}

struct ApproxCountDistinctEval {
    p: u8,
    arg_type: DataType,
    maybe_null: bool,
}

impl ApproxCountDistinctEval {
    fn prepare_column(
        &self,
        entry: &BlockEntry,
        validity: Option<&Bitmap>,
    ) -> (BlockEntry, Option<Bitmap>) {
        if self.maybe_null {
            let validity = column_merge_validity(entry, validity.cloned());
            (
                entry.clone().remove_nullable(),
                Bitmap::map_all_sets_to_none(validity),
            )
        } else {
            (entry.clone(), validity.cloned())
        }
    }
}

impl AggregateEval for ApproxCountDistinctEval {
    fn init_state(&self, state: AggrState<'_>) {
        state.write(|| ApproxCountDistinctState {
            hll: Hll::new(self.p),
        });
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        let (entry, validity) = self.prepare_column(&input.columns[0], input.validity);
        let state = &mut input.state.get::<ApproxCountDistinctState>().hll;
        with_number_mapped_type!(|NUM_TYPE| match &self.arg_type {
            DataType::Number(NumberDataType::NUM_TYPE) => {
                hash_typed_into_hll::<NumberType<NUM_TYPE>>(&entry, validity.as_ref(), state);
            }
            DataType::String => hash_string_into_hll(&entry, validity.as_ref(), state),
            DataType::Date => hash_typed_into_hll::<DateType>(&entry, validity.as_ref(), state),
            DataType::Timestamp => {
                hash_typed_into_hll::<TimestampType>(&entry, validity.as_ref(), state);
            }
            _ => hash_typed_into_hll::<AnyType>(&entry, validity.as_ref(), state),
        });
        Ok(())
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        let (entry, validity) = self.prepare_column(&input.columns[0], input.validity);
        with_number_mapped_type!(|NUM_TYPE| match &self.arg_type {
            DataType::Number(NumberDataType::NUM_TYPE) => {
                hash_typed_keys::<NumberType<NUM_TYPE>>(&entry, validity.as_ref(), &input.states)
            }
            DataType::String => hash_string_keys(&entry, validity.as_ref(), &input.states),
            DataType::Date => hash_typed_keys::<DateType>(&entry, validity.as_ref(), &input.states),
            DataType::Timestamp => {
                hash_typed_keys::<TimestampType>(&entry, validity.as_ref(), &input.states)
            }
            _ => hash_typed_keys::<AnyType>(&entry, validity.as_ref(), &input.states),
        })
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        let (entry, validity) = self.prepare_column(&input.columns[0], None);
        if validity
            .as_ref()
            .is_some_and(|v| !v.get(input.row).unwrap())
        {
            return Ok(());
        }
        let hash = hash_single_row(&entry, &self.arg_type, input.row);
        input
            .state
            .get::<ApproxCountDistinctState>()
            .hll
            .add_hash(hash);
        Ok(())
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        let binary_builder = input.builders[0].as_binary_mut().unwrap();
        input
            .states
            .try_for_each_state::<ApproxCountDistinctState>(None, |state| {
                state.hll.serialize_into(&mut binary_builder.data)?;
                binary_builder.commit_row();
                Ok(())
            })
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        try_merge_serialized_field::<ApproxCountDistinctState, BinaryType>(input, |state, data| {
            state.hll.merge_serialized(data)
        })
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        let state = input.state.get::<ApproxCountDistinctState>();
        let rhs = input.rhs.get::<ApproxCountDistinctState>();
        state.hll.merge(&rhs.hll);
        Ok(())
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        let mut builder = UInt64Type::downcast_builder(input.builder);
        let count = input.state.get::<ApproxCountDistinctState>().hll.count();
        builder.push_item(count);
        Ok(())
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        let state = state.get::<ApproxCountDistinctState>();
        unsafe { std::ptr::drop_in_place(state) };
    }
}

impl ApproxCountDistinctBuilder {
    fn create(build: UnaryBuildContext<'_>) -> Result<AggregateCallRef> {
        let mut p = 14u64;
        if !build.params().is_empty() {
            let error_rate = Self::extract_f64_param(build.params()[0].clone())?;
            p = ((1.04f64 / error_rate).log2() * 2.0).ceil() as u64;
            p = p.clamp(4, 14);
        }

        let arg_type = build.arg_type().clone();
        let maybe_null = build.is_nullable_input();
        build.create_eval(
            UInt64Type::data_type(),
            ApproxCountDistinctState::state_description(),
            ApproxCountDistinctEval {
                p: p as u8,
                arg_type,
                maybe_null,
            },
        )
    }

    fn extract_f64_param(param: Scalar) -> Result<f64> {
        Ok(extract_number_param::<databend_common_expression::types::F64>(param)?.0)
    }
}
