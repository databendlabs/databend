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
use std::time::Instant;
use std::vec;

use bumpalo::Bump;
use databend_common_base::base::convert_byte_size;
use databend_common_base::base::convert_number_size;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::StateAddr;
use databend_common_expression::StatesLayout;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::aggregate::aggregate_function::AggregateStateSet;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline_transforms::processors::AccumulatingTransform;
use databend_common_pipeline_transforms::processors::AccumulatingTransformer;
use itertools::Itertools;

use crate::pipelines::processors::transforms::aggregator::AggregatorParams;

/// Serializes a single-group aggregate state row at `addr` into a 1-row `DataBlock`.
pub(super) fn serialize_single_state(
    addr: StateAddr,
    states_layout: &StatesLayout,
    funcs: &[AggregateCallRef],
) -> Result<DataBlock> {
    let mut builders = states_layout.serialize_builders(1);

    for ((func, loc), builder) in funcs
        .iter()
        .zip(states_layout.states_loc.iter())
        .zip(builders.iter_mut())
    {
        let builders = builder.as_tuple_mut().unwrap().as_mut_slice();
        func.serialize(
            AggregateStateSet::new(std::slice::from_ref(&addr), loc),
            builders,
        )?;
        debug_assert!(builders.iter().map(ColumnBuilder::len).all_equal());
    }

    let columns = builders.into_iter().map(|b| b.build()).collect();
    Ok(DataBlock::new_from_columns(columns))
}

/// SELECT COUNT | SUM FROM table;
pub struct PartialSingleStateAggregator {
    #[allow(dead_code)]
    arena: Bump,
    addr: StateAddr,
    states_layout: StatesLayout,
    arg_indices: Vec<Vec<usize>>,
    funcs: Vec<AggregateCallRef>,

    start: Instant,
    first_block_start: Option<Instant>,
    rows: usize,
    bytes: usize,
}

unsafe impl Send for PartialSingleStateAggregator {}

impl PartialSingleStateAggregator {
    pub fn try_new(params: &Arc<AggregatorParams>) -> Result<Self> {
        let arena = Bump::new();
        let state_layout = params
            .states_layout
            .as_ref()
            .ok_or_else(|| ErrorCode::LayoutError("[TRANSFORM-AGGREGATOR] Layout cannot be None"))?
            .clone();

        let addr: StateAddr = arena.alloc_layout(state_layout.layout).into();
        for (func, loc) in params
            .aggregate_functions
            .iter()
            .zip(state_layout.states_loc.iter())
        {
            func.init_state(AggrState::new(addr, loc));
        }

        Ok(PartialSingleStateAggregator {
            arena,
            addr,
            states_layout: state_layout,
            funcs: params.aggregate_functions.clone(),
            arg_indices: params.aggregate_functions_arguments.clone(),
            start: Instant::now(),
            first_block_start: None,
            rows: 0,
            bytes: 0,
        })
    }
}

impl AccumulatingTransform for PartialSingleStateAggregator {
    const NAME: &'static str = "AggregatorPartialTransform";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        if self.first_block_start.is_none() {
            self.first_block_start = Some(Instant::now());
        }

        for ((place, columns), func) in self
            .states_layout
            .states_loc
            .iter()
            .map(|loc| AggrState::new(self.addr, loc))
            .zip(
                self.arg_indices
                    .iter()
                    .map(|indices| ProjectedBlock::project(indices.as_slice(), &block)),
            )
            .zip(self.funcs.iter())
        {
            if columns.is_empty() {
                func.accumulate_row_count(place, block.num_rows())?;
            } else {
                func.accumulate(place, columns)?;
            }
        }

        self.rows += block.num_rows();
        self.bytes += block.memory_size();

        Ok(vec![])
    }

    fn on_finish(&mut self, generate_data: bool) -> Result<Vec<DataBlock>> {
        let blocks = if generate_data {
            vec![serialize_single_state(
                self.addr,
                &self.states_layout,
                &self.funcs,
            )?]
        } else {
            vec![]
        };

        // destroy states
        for (loc, func) in self.states_layout.states_loc.iter().zip(self.funcs.iter()) {
            if func.state().need_manual_drop() {
                unsafe { func.drop_state(AggrState::new(self.addr, loc)) }
            }
        }

        log::info!(
            "[TRANSFORM-AGGREGATOR] Single key aggregation completed: {} → 1 rows in {:.2}s (real: {:.2}s), throughput: {} rows/sec, {}/sec, total: {}",
            self.rows,
            self.start.elapsed().as_secs_f64(),
            if let Some(t) = &self.first_block_start {
                t.elapsed().as_secs_f64()
            } else {
                self.start.elapsed().as_secs_f64()
            },
            convert_number_size(self.rows as f64 / self.start.elapsed().as_secs_f64()),
            convert_byte_size(self.bytes as f64 / self.start.elapsed().as_secs_f64()),
            convert_byte_size(self.bytes as _),
        );

        Ok(blocks)
    }
}

/// SELECT COUNT | SUM FROM table;
pub struct FinalSingleStateAggregator {
    arena: Bump,
    states_layout: StatesLayout,
    to_merge_data: Vec<DataBlock>,
    funcs: Vec<AggregateCallRef>,
}

impl FinalSingleStateAggregator {
    pub fn try_create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        params: &Arc<AggregatorParams>,
    ) -> Result<Box<dyn Processor>> {
        let arena = Bump::new();
        let states_layout = params
            .states_layout
            .as_ref()
            .ok_or_else(|| ErrorCode::LayoutError("[TRANSFORM-AGGREGATOR] Layout cannot be None"))?
            .clone();

        assert!(!states_layout.states_loc.is_empty());

        Ok(AccumulatingTransformer::create(
            input,
            output,
            FinalSingleStateAggregator {
                arena,
                states_layout,
                funcs: params.aggregate_functions.clone(),
                to_merge_data: Vec::new(),
            },
        ))
    }
}

impl AccumulatingTransform for FinalSingleStateAggregator {
    const NAME: &'static str = "AggregatorFinalTransform";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        if !block.is_empty() {
            self.to_merge_data.push(block);
        }

        Ok(vec![])
    }

    fn on_finish(&mut self, generate_data: bool) -> Result<Vec<DataBlock>> {
        // The serialized partial states are only needed for this merge; the
        // processor is kept until the query ends, so do not keep them in it.
        let to_merge_data = std::mem::take(&mut self.to_merge_data);
        if !generate_data {
            return Ok(vec![]);
        }

        let main_addr: StateAddr = self.arena.alloc_layout(self.states_layout.layout).into();

        for (func, loc) in self.funcs.iter().zip(self.states_layout.states_loc.iter()) {
            func.init_state(AggrState::new(main_addr, loc));
        }

        let mut result_builders = self
            .funcs
            .iter()
            .map(|f| Ok(ColumnBuilder::with_capacity(&f.signature().return_type, 1)))
            .collect::<Result<Vec<_>>>()?;

        for (idx, ((func, loc), builder)) in self
            .funcs
            .iter()
            .zip(self.states_layout.states_loc.iter())
            .zip(result_builders.iter_mut())
            .enumerate()
        {
            for block in to_merge_data.iter() {
                func.merge_serialized(
                    AggregateStateSet::new(std::slice::from_ref(&main_addr), loc),
                    block.get_by_offset(idx),
                )?;
            }
            func.merge_result(AggrState::new(main_addr, loc), builder)?;
        }

        let columns = result_builders.into_iter().map(|b| b.build()).collect();

        // destroy states
        for (func, loc) in self.funcs.iter().zip(self.states_layout.states_loc.iter()) {
            if func.state().need_manual_drop() {
                unsafe { func.drop_state(AggrState::new(main_addr, loc)) }
            }
        }

        Ok(vec![DataBlock::new_from_columns(columns)])
    }
}
