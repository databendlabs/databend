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
use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::basic::null_block;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::pipelines::processors::transforms::Join;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::new_hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::new_hash_join::join::SlicedBlockJoinStream;
use crate::pipelines::processors::transforms::new_hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::wrap_nullable_block;
use crate::pipelines::processors::transforms::wrap_true_validity;

pub struct OuterLeftHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
}

impl OuterLeftHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(OuterLeftHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
        })
    }
}

impl Join for OuterLeftHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<false>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        if data.is_empty() {
            return Ok(Box::new(EmptyJoinStream));
        }

        if *self.basic_hash_join.state.build_rows == 0 {
            let desc = &self.basic_hash_join.desc;
            let num_rows = data.num_rows();
            let types = desc
                .build_schema
                .fields
                .iter()
                .map(|x| x.data_type().clone())
                .collect::<Vec<_>>();

            let build_block =
                null_block(&types, num_rows).map(|b| b.project(&desc.build_projection));
            let probe_block = data.project(&desc.probe_projection);
            let batch_limit = self.basic_hash_join.probe_batch_limit(&probe_block);
            let result_block = final_result_block(desc, Some(probe_block), build_block, num_rows);
            return Ok(SlicedBlockJoinStream::create(result_block, batch_limit));
        }

        let prepared = self.basic_hash_join.prepare_probe::<false, false>(data)?;
        match prepared.filter_executor {
            None => Ok(OuterLeftHashJoinStream::<false, false>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                None,
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            )),
            Some(filter_executor) => Ok(OuterLeftHashJoinStream::<true, false>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                Some(filter_executor),
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            )),
        }
    }
}

/// Probes with a left outer join. With `FULL`, the probe columns are nullable and every
/// matched build row that passes the join condition is marked in `scan_map` for the final
/// scan of unmatched build rows.
pub(super) struct OuterLeftHashJoinStream<'a, const CONJUNCT: bool, const FULL: bool> {
    desc: Arc<HashJoinDesc>,
    probe_data_block: DataBlock,
    join_state: Arc<BasicHashJoinState>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    conjunct_unmatched: Vec<u8>,
    unmatched_rows: Vec<u64>,
    unmatched_offset: usize,
    probing_done: bool,
    filter_executor: Option<&'a mut FilterExecutor>,
    both_batch_limit: BatchRowLimit,
    probe_batch_limit: BatchRowLimit,
}

unsafe impl<'a, const CONJUNCT: bool, const FULL: bool> Send
    for OuterLeftHashJoinStream<'a, CONJUNCT, FULL>
{
}
unsafe impl<'a, const CONJUNCT: bool, const FULL: bool> Sync
    for OuterLeftHashJoinStream<'a, CONJUNCT, FULL>
{
}

impl<'a, const CONJUNCT: bool, const FULL: bool> JoinStream
    for OuterLeftHashJoinStream<'a, CONJUNCT, FULL>
{
    fn next(&mut self) -> Result<Option<DataBlock>> {
        while !self.probing_done {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_keys_stream
                .advance(self.probed_rows, self.both_batch_limit.max_rows())?;

            if !CONJUNCT && !self.probed_rows.unmatched.is_empty() {
                self.unmatched_rows
                    .extend_from_slice(&self.probed_rows.unmatched);
            }

            if self.probed_rows.is_empty() {
                self.probing_done = true;
                if CONJUNCT && !self.conjunct_unmatched.is_empty() {
                    self.unmatched_rows = std::mem::take(&mut self.conjunct_unmatched)
                        .into_iter()
                        .enumerate()
                        .filter_map(|(row_id, matched)| (matched == 0).then_some(row_id as u64))
                        .collect();
                }
                break;
            }

            if self.probed_rows.matched_probe.is_empty() {
                continue;
            }

            let probe_block = match self.probe_data_block.num_columns() {
                0 => None,
                _ => Some(self.take_probe(self.probed_rows.matched_probe.as_slice())?),
            };

            let row_ptrs = self.probed_rows.matched_build.as_slice();
            let build_block = self.join_state.take_build_block(row_ptrs).map(|blk| {
                let true_validity = Bitmap::new_constant(true, row_ptrs.len());
                let entries = blk
                    .columns()
                    .iter()
                    .map(|c| wrap_true_validity(c, row_ptrs.len(), &true_validity));
                DataBlock::from_iter(entries, row_ptrs.len())
            });

            let mut result_block =
                final_result_block(&self.desc, probe_block, build_block, row_ptrs.len());
            self.both_batch_limit.observe(&result_block);

            if CONJUNCT && let Some(filter_executor) = self.filter_executor.as_mut() {
                let result_count = filter_executor.select(&result_block)?;

                if result_count == 0 {
                    continue;
                }

                let true_sel = filter_executor.true_selection();

                for idx in true_sel.iter().take(result_count) {
                    let row_id = self.probed_rows.matched_probe[*idx as usize] as usize;
                    self.conjunct_unmatched[row_id] = 1;

                    if FULL {
                        let row_ptr = self.probed_rows.matched_build[*idx as usize];
                        self.join_state.scan_map.as_mut()[row_ptr.chunk_index as usize]
                            [row_ptr.row_index as usize] = 1;
                    }
                }

                let origin_rows = result_block.num_rows();
                result_block = filter_executor.take(result_block, origin_rows, result_count)?;
            } else if FULL {
                for row_ptr in &self.probed_rows.matched_build {
                    self.join_state.scan_map.as_mut()[row_ptr.chunk_index as usize]
                        [row_ptr.row_index as usize] = 1;
                }
            }

            return Ok(Some(result_block));
        }

        if self.unmatched_offset >= self.unmatched_rows.len() {
            return Ok(None);
        }

        check_interrupt()?;
        let end = (self.unmatched_offset + self.probe_batch_limit.max_rows())
            .min(self.unmatched_rows.len());
        let slice = &self.unmatched_rows[self.unmatched_offset..end];
        self.unmatched_offset = end;

        let probe_block = match self.probe_data_block.num_columns() {
            0 => None,
            _ => Some(self.take_probe(slice)?),
        };
        let build_block = null_block(&self.join_state.column_types, slice.len());
        let out = final_result_block(&self.desc, probe_block, build_block, slice.len());
        self.probe_batch_limit.observe(&out);
        Ok(Some(out))
    }
}

impl<'a, const CONJUNCT: bool, const FULL: bool> OuterLeftHashJoinStream<'a, CONJUNCT, FULL> {
    fn take_probe(&self, rows: &[u64]) -> Result<DataBlock> {
        let probe_block = DataBlock::take(&self.probe_data_block, rows)?;
        Ok(match FULL {
            true => wrap_nullable_block(&probe_block),
            false => probe_block,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create(
        probe_data_block: DataBlock,
        join_state: Arc<BasicHashJoinState>,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        desc: Arc<HashJoinDesc>,
        probed_rows: &'a mut ProbedRows,
        filter_executor: Option<&'a mut FilterExecutor>,
        both_batch_limit: BatchRowLimit,
        probe_batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        let num_rows = probe_data_block.num_rows();
        let conjunct_unmatched = if CONJUNCT {
            vec![0; num_rows]
        } else {
            Vec::new()
        };
        let unmatched_rows = if CONJUNCT {
            Vec::new()
        } else {
            Vec::with_capacity(num_rows)
        };

        Box::new(OuterLeftHashJoinStream::<'a, CONJUNCT, FULL> {
            desc,
            join_state,
            probed_rows,
            probe_data_block,
            probe_keys_stream,
            filter_executor,
            unmatched_rows,
            unmatched_offset: 0,
            probing_done: false,
            conjunct_unmatched,
            both_batch_limit,
            probe_batch_limit,
        })
    }
}
