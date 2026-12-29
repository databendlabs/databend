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

use std::cell::Cell;
use std::collections::VecDeque;

use databend_common_base::runtime::drop_guard;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateLoc;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::StateAddr;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
use databend_common_expression::aggregate_function::AggregateBoundOrderBySource;
use databend_common_expression::aggregate_function::get_states_layout;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::aggregates::AGGR_REGISTRY;
use databend_common_sql::executor::physical_plans::window::LagLeadDefault;
use databend_common_sql::executor::physical_plans::window::WindowFunction;

use super::sliding_minmax_deque::MinMaxDequeWindow;
use super::sliding_rmq::BitmaskRmqWindow;
use super::sliding_two_stack::TwoStackWindow;
use super::sliding_two_stack::is_eligible_for_two_stack;
use super::transform_window::RowPtr;
use super::transform_window::WindowBlock;

#[derive(Clone)]
pub enum WindowFunctionInfo {
    // (func instance, argument offsets)
    Aggregate(AggregateCallRef, Vec<usize>),
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    LagLead(WindowFuncLagLeadImpl),
    NthValue(WindowFuncNthValueImpl),
    Ntile(WindowFuncNtileImpl),
    CumeDist,
}

type Arena = bumpalo::Bump;
pub struct WindowFuncAggImpl {
    // Need to hold arena until `drop`.
    _arena: Arena,
    agg: AggregateCallRef,
    addr: StateAddr,
    loc: Box<[AggrStateLoc]>,
    args: Vec<usize>,
    initialized: Cell<bool>,
}

unsafe impl Send for WindowFuncAggImpl {}

impl WindowFuncAggImpl {
    pub(super) fn try_create(agg: AggregateCallRef, args: Vec<usize>) -> Result<Self> {
        let arena = Arena::new();
        let mut states_layout = get_states_layout(std::slice::from_ref(&agg))?;
        let addr = arena.alloc_layout(states_layout.layout).into();
        let loc = states_layout.states_loc.pop().unwrap();
        let agg = Self {
            agg,
            addr,
            loc,
            args,
            _arena: arena,
            initialized: Cell::new(false),
        };
        agg.reset();
        Ok(agg)
    }

    #[inline]
    pub fn reset(&self) {
        if self.initialized.replace(false) && self.agg.state().need_manual_drop() {
            unsafe {
                self.agg.drop_state(AggrState::new(self.addr, &self.loc));
            }
        }
        self.agg.init_state(AggrState::new(self.addr, &self.loc));
        self.initialized.set(true);
    }

    #[inline]
    pub fn arg_columns<'a>(&'a self, data: &'a DataBlock) -> ProjectedBlock<'a> {
        ProjectedBlock::project(&self.args, data)
    }

    #[inline]
    pub fn accumulate_row(&self, args: ProjectedBlock, row: usize) -> Result<()> {
        self.agg
            .accumulate_row(AggrState::new(self.addr, &self.loc), args, row)
    }

    #[inline]
    pub fn merge_result(&self, builder: &mut ColumnBuilder) -> Result<()> {
        self.agg
            .merge_result_read_only(AggrState::new(self.addr, &self.loc), builder)
    }
}

impl Drop for WindowFuncAggImpl {
    fn drop(&mut self) {
        drop_guard(move || {
            if self.initialized.get() && self.agg.state().need_manual_drop() {
                unsafe {
                    self.agg.drop_state(AggrState::new(self.addr, &self.loc));
                }
            }
        })
    }
}

#[derive(Clone)]
pub struct WindowFuncLagLeadImpl {
    pub arg: usize,
    pub default: Option<usize>,
    pub return_type: DataType,
}

#[derive(Clone)]
pub struct WindowFuncNthValueImpl {
    pub n: Option<u64>,
    pub arg: usize,
    pub return_type: DataType,
    pub ignore_null: bool,
}

#[derive(Clone)]
pub struct WindowFuncNtileImpl {
    /// number of buckets
    pub n: usize,
    pub return_type: DataType,
}

impl WindowFuncNtileImpl {
    pub(crate) fn compute_nitle(
        &self,
        current_row_in_partition: usize,
        num_partition_rows: usize,
    ) -> usize {
        if self.n > num_partition_rows {
            // buckets more than partition rows
            current_row_in_partition
        } else {
            NtileBucket::new(self.n, num_partition_rows)
                .compute_bucket_value(current_row_in_partition - 1)
        }
    }
}

struct NtileBucket {
    // number of rows in a bucket: `(number of rows in partition) / (number of buckets)`.
    rows_per_bucket: usize,
    // partition rows might not be exactly divisible by number of buckets,
    // so some buckets could have `rows_per_bucket + 1` rows
    // `extra_buckets`: (number of rows in partition) % (number of buckets).
    extra_buckets: usize,
    // the first extra_buckets will have (rows_per_bucket + 1) rows.
    // this row number in partition at this boundary is extra_buckets_boundary.
    // `extra_buckets_boundary`: extra_buckets * (rows_per_bucket + 1).
    // for each rows in partition beyond this row number,
    // their belong to bucket have only `rows_per_bucket` number of rows.
    // this field is used to computing the bucket value.
    extra_buckets_boundary: usize,
}

impl NtileBucket {
    fn new(num_buckets: usize, num_partition_rows: usize) -> Self {
        let rows_per_bucket = num_partition_rows / num_buckets;
        let extra_buckets = num_partition_rows % num_buckets;
        let extra_buckets_boundary = (rows_per_bucket + 1) * extra_buckets;
        Self {
            rows_per_bucket,
            extra_buckets,
            extra_buckets_boundary,
        }
    }

    fn compute_bucket_value(&self, row_number: usize) -> usize {
        if row_number < self.extra_buckets_boundary {
            return row_number / (self.rows_per_bucket + 1) + 1;
        }
        (row_number - self.extra_buckets) / self.rows_per_bucket + 1
    }
}

pub(super) enum WindowAggregateImpl {
    SingleState(WindowFuncAggImpl),
    BitmaskRmq(BitmaskRmqWindow),
    MinMaxDeque(MinMaxDequeWindow),
    TwoStack(TwoStackWindow),
}

impl WindowAggregateImpl {
    pub(super) fn try_create(
        agg: AggregateCallRef,
        args: Vec<usize>,
        is_sliding: bool,
    ) -> Result<Self> {
        if is_sliding {
            if let Some(rmq) = BitmaskRmqWindow::try_create(&agg, &args) {
                return Ok(Self::BitmaskRmq(rmq));
            }
            if let Some(deque) = MinMaxDequeWindow::try_create(&agg, &args) {
                return Ok(Self::MinMaxDeque(deque));
            }
            if is_eligible_for_two_stack(&agg) {
                return Ok(Self::TwoStack(TwoStackWindow::try_create(agg, args)?));
            }
        }
        Ok(Self::SingleState(WindowFuncAggImpl::try_create(agg, args)?))
    }

    #[inline]
    pub(super) fn return_type(&self) -> DataType {
        match self {
            Self::SingleState(agg) => agg.agg.signature().return_type.clone(),
            Self::BitmaskRmq(rmq) => rmq.return_type(),
            Self::MinMaxDeque(deque) => deque.return_type(),
            Self::TwoStack(two_stack) => two_stack.return_type(),
        }
    }

    #[inline]
    pub(super) fn reset(&mut self) {
        match self {
            Self::SingleState(agg) => agg.reset(),
            Self::BitmaskRmq(rmq) => rmq.reset(),
            Self::MinMaxDeque(deque) => deque.reset(),
            Self::TwoStack(two_stack) => two_stack.reset(),
        }
    }

    #[inline]
    pub(super) fn release(&mut self) {
        match self {
            Self::SingleState(agg) => agg.reset(),
            Self::BitmaskRmq(rmq) => rmq.release(),
            Self::MinMaxDeque(deque) => deque.release(),
            Self::TwoStack(two_stack) => two_stack.release(),
        }
    }

    #[inline]
    pub(super) fn emit_result(
        &mut self,
        blocks: &mut VecDeque<WindowBlock>,
        first_block: usize,
        current_row: RowPtr,
    ) -> Result<()> {
        let cur_idx = current_row.block - first_block;
        match self {
            Self::SingleState(agg) => agg.merge_result(&mut blocks[cur_idx].builder),
            Self::BitmaskRmq(rmq) => rmq.merge_result(&mut blocks[cur_idx].builder),
            Self::MinMaxDeque(deque) => {
                deque.emit_result(blocks, first_block, cur_idx);
                Ok(())
            }
            Self::TwoStack(two_stack) => two_stack.merge_result(&mut blocks[cur_idx].builder),
        }
    }
}

pub enum WindowFunctionImpl {
    Aggregate(WindowAggregateImpl),
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    LagLead(WindowFuncLagLeadImpl),
    NthValue(WindowFuncNthValueImpl),
    Ntile(WindowFuncNtileImpl),
    CumeDist,
}

impl WindowFunctionInfo {
    pub fn try_create(window: &WindowFunction, schema: &DataSchema) -> Result<Self> {
        Ok(match window {
            WindowFunction::Aggregate(agg) => {
                let input_len = agg.arg_indices.len() + agg.sig.order_by.len();
                let mut args = Vec::with_capacity(input_len);

                for p in agg.arg_indices.iter() {
                    args.push(schema.index_of(&p.to_string())?);
                }
                for item in &agg.sig.order_by {
                    if matches!(item.source, AggregateBoundOrderBySource::Derived) {
                        args.push(schema.index_of(&item.index.to_string())?);
                    }
                }

                let agg_func = AGGR_REGISTRY.resolve(RawAggregateCall {
                    name: agg.sig.name.as_str(),
                    params: &agg.sig.params.clone(),
                    args_type: &agg.sig.args.clone(),
                    distinct: false,
                    order_by: &agg.sig.order_by,
                })?;
                let args = agg_func.input_layout().project(&args)?.into_owned();
                Self::Aggregate(agg_func, args)
            }
            WindowFunction::RowNumber => Self::RowNumber,
            WindowFunction::Rank => Self::Rank,
            WindowFunction::DenseRank => Self::DenseRank,
            WindowFunction::PercentRank => Self::PercentRank,
            WindowFunction::LagLead(ll) => Self::LagLead(WindowFuncLagLeadImpl {
                arg: schema.index_of(&ll.arg.to_string())?,
                default: match &ll.default {
                    LagLeadDefault::Null => None,
                    LagLeadDefault::Index(i) => Some(schema.index_of(&i.to_string())?),
                },
                return_type: ll.return_type.clone(),
            }),
            WindowFunction::NthValue(func) => {
                let new_arg = schema.index_of(&func.arg.to_string())?;
                Self::NthValue(WindowFuncNthValueImpl {
                    n: func.n,
                    arg: new_arg,
                    return_type: func.return_type.clone(),
                    ignore_null: func.ignore_null,
                })
            }
            WindowFunction::Ntile(func) => Self::Ntile(WindowFuncNtileImpl {
                n: func.n as usize,
                return_type: func.return_type.clone(),
            }),
            WindowFunction::CumeDist => Self::CumeDist,
        })
    }
}

impl WindowFunctionImpl {
    pub(crate) fn try_create(window: WindowFunctionInfo, is_sliding: bool) -> Result<Self> {
        Ok(match window {
            WindowFunctionInfo::Aggregate(agg, args) => {
                Self::Aggregate(WindowAggregateImpl::try_create(agg, args, is_sliding)?)
            }
            WindowFunctionInfo::RowNumber => Self::RowNumber,
            WindowFunctionInfo::Rank => Self::Rank,
            WindowFunctionInfo::DenseRank => Self::DenseRank,
            WindowFunctionInfo::PercentRank => Self::PercentRank,
            WindowFunctionInfo::LagLead(ll) => Self::LagLead(ll),
            WindowFunctionInfo::NthValue(func) => Self::NthValue(func),
            WindowFunctionInfo::Ntile(func) => Self::Ntile(func),
            WindowFunctionInfo::CumeDist => Self::CumeDist,
        })
    }

    pub fn return_type(&self) -> Result<DataType> {
        Ok(match self {
            Self::Aggregate(agg) => agg.return_type(),
            Self::RowNumber | Self::Rank | Self::DenseRank => {
                DataType::Number(NumberDataType::UInt64)
            }
            Self::PercentRank | Self::CumeDist => DataType::Number(NumberDataType::Float64),
            Self::LagLead(f) => f.return_type.clone(),
            Self::NthValue(f) => f.return_type.clone(),
            Self::Ntile(f) => f.return_type.clone(),
        })
    }

    #[inline]
    pub fn reset(&mut self) {
        if let Self::Aggregate(agg) = self {
            agg.reset();
        }
    }

    #[inline]
    pub fn release(&mut self) {
        if let Self::Aggregate(agg) = self {
            agg.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::Layout;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_exception::Result;
    use databend_common_expression::AggrStateType;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::StateSerdeItem;
    use databend_common_expression::aggregate::aggregate_function::AggregateCall;
    use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
    use databend_common_expression::aggregate::aggregate_function::AggregateFeatures;
    use databend_common_expression::aggregate::aggregate_function::AggregateSignature;
    use databend_common_expression::aggregate::aggregate_function::AggregateStateDescription;
    use databend_common_expression::aggregate::aggregate_function::AggregateStateSet;
    use databend_common_expression::aggregate_function::EagerAggregation;
    use databend_common_expression::aggregate_function::FunctionInputLayout;

    use super::*;

    struct DropCountingState {
        drops: Arc<AtomicUsize>,
    }

    impl Drop for DropCountingState {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct DropCountingAggregate {
        drops: Arc<AtomicUsize>,
    }

    impl fmt::Display for DropCountingAggregate {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "drop_counting_aggregate")
        }
    }

    impl AggregateCall for DropCountingAggregate {
        fn signature(&self) -> &AggregateSignature {
            static SIGNATURE: std::sync::LazyLock<AggregateSignature> =
                std::sync::LazyLock::new(|| AggregateSignature {
                    name: "drop_counting_aggregate".to_string(),
                    params: vec![],
                    args_type: vec![],
                    distinct: false,
                    order_by: vec![],
                    return_type: DataType::Null,
                });
            &SIGNATURE
        }

        fn features(&self) -> &AggregateFeatures {
            static FEATURES: AggregateFeatures = AggregateFeatures {
                eager_aggregation: EagerAggregation::Unsupported,
                supports_filter: false,
                supports_state: false,
                sort_policy: databend_common_expression::aggregate::aggregate_function::SortPolicy::Unsupported,
                distinct_policy: databend_common_expression::aggregate::aggregate_function::DistinctPolicy::Unsupported,
                category: "",
                description: "",
                definition: "",
                example: "",
                hide_doc: false,
            };
            &FEATURES
        }

        fn input_layout(&self) -> &FunctionInputLayout {
            &FunctionInputLayout::Identity
        }

        fn state(&self) -> &AggregateStateDescription {
            static STATE: std::sync::LazyLock<AggregateStateDescription> =
                std::sync::LazyLock::new(|| {
                    AggregateStateDescription::new(
                        vec![AggrStateType::Custom(Layout::new::<DropCountingState>())],
                        vec![StateSerdeItem::DataType(DataType::Null)],
                    )
                    .with_manual_drop(true)
                });
            &STATE
        }

        fn init_state(&self, state: AggrState) {
            let drops = self.drops.clone();
            state.write(|| DropCountingState { drops });
        }

        fn accumulate(&self, _state: AggrState<'_>, _columns: ProjectedBlock<'_>) -> Result<()> {
            Ok(())
        }

        fn accumulate_keys(
            &self,
            _states: AggregateStateSet<'_>,
            _columns: ProjectedBlock<'_>,
        ) -> Result<()> {
            Ok(())
        }

        fn accumulate_row(
            &self,
            _state: AggrState<'_>,
            _columns: ProjectedBlock<'_>,
            _row: usize,
        ) -> Result<()> {
            Ok(())
        }

        fn accumulate_row_count(&self, _state: AggrState<'_>, _rows: usize) -> Result<()> {
            Ok(())
        }

        fn serialize(
            &self,
            _states: AggregateStateSet<'_>,
            _builders: &mut [ColumnBuilder],
        ) -> Result<()> {
            Ok(())
        }

        fn merge_serialized(
            &self,
            _states: AggregateStateSet<'_>,
            _state: &BlockEntry,
        ) -> Result<()> {
            Ok(())
        }

        fn merge_states(&self, _state: AggrState<'_>, _rhs: AggrState<'_>) -> Result<()> {
            Ok(())
        }

        fn merge_result(&self, _state: AggrState<'_>, _builder: &mut ColumnBuilder) -> Result<()> {
            Ok(())
        }

        fn merge_result_read_only(
            &self,
            state: AggrState<'_>,
            builder: &mut ColumnBuilder,
        ) -> Result<()> {
            self.merge_result(state, builder)
        }

        unsafe fn drop_state(&self, state: AggrState) {
            let state = state.get::<DropCountingState>();
            unsafe { std::ptr::drop_in_place(state) };
        }
    }

    #[test]
    fn reset_drops_existing_manual_state_before_reinitializing() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let agg: AggregateCallRef = Arc::new(DropCountingAggregate {
            drops: drops.clone(),
        });
        let arena = Arena::new();
        let mut states_layout = get_states_layout(std::slice::from_ref(&agg))?;
        let addr = arena.alloc_layout(states_layout.layout).into();
        let loc = states_layout.states_loc.pop().unwrap();

        let window_agg = WindowFuncAggImpl {
            _arena: arena,
            agg,
            addr,
            loc,
            args: vec![],
            initialized: Cell::new(false),
        };

        window_agg.reset();
        assert_eq!(drops.load(Ordering::SeqCst), 0);

        window_agg.reset();
        assert_eq!(drops.load(Ordering::SeqCst), 1);

        drop(window_agg);
        assert_eq!(drops.load(Ordering::SeqCst), 2);

        Ok(())
    }
}
