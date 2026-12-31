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

use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::basic::mark_scan_map_row;
use super::basic::null_block;
use super::basic::take_probe_block;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::common::wrap_nullable_block;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

pub struct OuterRightHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
    pub(crate) finished: bool,
}

impl OuterRightHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(OuterRightHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
            finished: false,
        })
    }
}

impl Join for OuterRightHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<true>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        if data.is_empty() || *self.basic_hash_join.state.build_rows == 0 {
            return Ok(Box::new(EmptyJoinStream));
        }

        let prepared = self.basic_hash_join.prepare_probe::<true>(data)?;
        match prepared.filter_executor {
            None => Ok(OuterRightHashJoinStream::<false>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                None,
                prepared.both_batch_limit,
                prepared.scan_map_marked,
            )),
            Some(filter_executor) => Ok(OuterRightHashJoinStream::<true>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                Some(filter_executor),
                prepared.both_batch_limit,
                prepared.scan_map_marked,
            )),
        }
    }

    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        self.basic_hash_join.finalize_chunks();

        if self.finished {
            return Ok(None);
        }

        self.finished = true;
        let batch_limit = self.basic_hash_join.build_batch_limit();

        Ok(Some(OuterRightHashJoinFinalStream::<false>::create(
            batch_limit,
            self.basic_hash_join.desc.clone(),
            self.basic_hash_join.state.clone(),
        )))
    }
}

/// Probes with a right outer join and marks matched build rows in `scan_map`, unless
/// `scan_map_marked` says the probe stream has marked them already.
struct OuterRightHashJoinStream<'a, const CONJUNCT: bool> {
    desc: Arc<HashJoinDesc>,
    probe_data_block: DataBlock,
    join_state: Arc<BasicHashJoinState>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    filter_executor: Option<&'a mut FilterExecutor>,
    batch_limit: BatchRowLimit,
    scan_map_marked: bool,
}

impl<'a, const CONJUNCT: bool> JoinStream for OuterRightHashJoinStream<'a, CONJUNCT> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_keys_stream
                .advance(self.probed_rows, self.batch_limit.max_rows())?;

            if self.probed_rows.is_empty() {
                return Ok(None);
            }

            if self.probed_rows.matched_probe.is_empty() {
                continue;
            }

            let probe_block = match self.probe_data_block.num_columns() {
                0 => None,
                _ => Some(wrap_nullable_block(&take_probe_block(
                    &self.probe_data_block,
                    self.probed_rows.matched_probe.as_slice(),
                )?)),
            };

            let build_block = self
                .join_state
                .take_build_block(self.probed_rows.matched_build.as_slice());

            let data_block = final_result_block(
                &self.desc,
                probe_block,
                build_block,
                self.probed_rows.matched_build.len(),
            );
            self.batch_limit.observe(&data_block);

            let Some(filter_executor) = CONJUNCT.then_some(self.filter_executor.as_mut()).flatten()
            else {
                if !self.scan_map_marked {
                    let scan_map = self.join_state.scan_map.as_mut();
                    for &row_ptr in &self.probed_rows.matched_build {
                        mark_scan_map_row(scan_map, row_ptr);
                    }
                }
                return Ok(Some(data_block));
            };

            if !data_block.is_empty() {
                let res_rows = filter_executor.select(&data_block)?;
                if res_rows == 0 {
                    continue;
                }

                let scan_map = self.join_state.scan_map.as_mut();
                for idx in filter_executor.true_selection().iter().take(res_rows) {
                    let row_ptr = self.probed_rows.matched_build[*idx as usize];
                    mark_scan_map_row(scan_map, row_ptr);
                }

                let num_rows = data_block.num_rows();
                return Ok(Some(filter_executor.take(data_block, num_rows, res_rows)?));
            }
        }
    }
}

impl<'a, const CONJUNCT: bool> OuterRightHashJoinStream<'a, CONJUNCT> {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        probe_data_block: DataBlock,
        join_state: Arc<BasicHashJoinState>,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        desc: Arc<HashJoinDesc>,
        probed_rows: &'a mut ProbedRows,
        filter_executor: Option<&'a mut FilterExecutor>,
        batch_limit: BatchRowLimit,
        scan_map_marked: bool,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(OuterRightHashJoinStream::<'a, CONJUNCT> {
            desc,
            join_state,
            probed_rows,
            probe_data_block,
            probe_keys_stream,
            filter_executor,
            batch_limit,
            scan_map_marked,
        })
    }
}

/// Emits the build rows not marked in `scan_map`, with NULL probe columns. With
/// `NULLABLE_BUILD` (full join), the build columns are nullable as well.
pub(super) struct OuterRightHashJoinFinalStream<'a, const NULLABLE_BUILD: bool> {
    batch_limit: BatchRowLimit,
    desc: Arc<HashJoinDesc>,
    join_state: Arc<BasicHashJoinState>,
    scan_idx: Vec<RowPtr>,
    scan_progress: Option<(usize, usize)>,
    types: Vec<DataType>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a, const NULLABLE_BUILD: bool> JoinStream
    for OuterRightHashJoinFinalStream<'a, NULLABLE_BUILD>
{
    fn next(&mut self) -> Result<Option<DataBlock>> {
        self.join_state.collect_scan_rows::<0>(
            &mut self.scan_progress,
            &mut self.scan_idx,
            self.batch_limit.max_rows(),
        )?;

        if self.scan_idx.is_empty() {
            return Ok(None);
        }

        let num_rows = self.scan_idx.len();
        let probe_block = null_block(&self.types, num_rows);
        let build_block = self.join_state.take_build_block(self.scan_idx.as_slice());
        let build_block = match NULLABLE_BUILD {
            true => build_block.map(|block| wrap_nullable_block(&block)),
            false => build_block,
        };
        self.scan_idx.clear();

        let out = final_result_block(&self.desc, probe_block, build_block, num_rows);
        self.batch_limit.observe(&out);
        Ok(Some(out))
    }
}

impl<'a, const NULLABLE_BUILD: bool> OuterRightHashJoinFinalStream<'a, NULLABLE_BUILD> {
    pub fn create(
        batch_limit: BatchRowLimit,
        desc: Arc<HashJoinDesc>,
        join_state: Arc<BasicHashJoinState>,
    ) -> Box<dyn JoinStream + 'a> {
        let scan_progress = join_state.steal_scan_chunk_index();
        let types = desc
            .probe_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| desc.probe_projection.contains(i))
            .map(|(_, field)| field.data_type().clone())
            .collect();

        Box::new(OuterRightHashJoinFinalStream::<'a, NULLABLE_BUILD> {
            desc,
            types,
            batch_limit,
            join_state,
            scan_progress,
            scan_idx: Vec::with_capacity(batch_limit.max_rows()),
            _marker: Default::default(),
        })
    }
}
