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
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::mark::MARK_FALSE;
use super::mark::MARK_NULL;
use super::mark::MARK_TRUE;
use super::mark::SubqueryFacts;
use super::mark::eval_condition;
use super::mark::marker_entry;
use super::mark::non_null_keys;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::pipelines::processors::transforms::Join;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::new_hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::new_hash_join::performance::BatchRowLimit;

/// The condition of the build row was NULL for some pair.
const NULL_CONDITION: u8 = 1;
/// The key of the build row is NULL.
const NULL_KEY: u8 = 2;

/// The `mark_nulls` of a chunk when its build finishes: only the NULL keys are known.
///
/// Probe threads mark the same build row concurrently with plain stores, so `scan_map` records the
/// true pairs and `mark_nulls` the reasons for NULL: one byte for both could lose a true pair.
///
/// `keys` are those of the chunk after `final_build` moved the rows with NULL keys that never
/// match to its end, so the rows past the keys have NULL keys.
pub(crate) fn build_mark_nulls(desc: &HashJoinDesc, keys: &DataBlock, num_rows: usize) -> Vec<u8> {
    let mut mark_nulls = vec![0; num_rows];
    if !desc.mark_nulls_from_key {
        return mark_nulls;
    }

    mark_nulls[keys.num_rows()..].fill(NULL_KEY);
    if let Some(non_null) = non_null_keys(keys.get_by_offset(0)) {
        for (mark_null, non_null) in mark_nulls.iter_mut().zip(non_null.iter()) {
            if !non_null {
                *mark_null = NULL_KEY;
            }
        }
    }
    mark_nulls
}

/// Marks each build row against the subquery on the probe side. The marks are known only after all
/// probe rows, so probing records them in the scan map and `final_probe` outputs the build rows.
pub struct LeftMarkHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
    pub(crate) finished: bool,
    facts: Arc<SubqueryFacts>,
}

impl LeftMarkHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
        facts: Arc<SubqueryFacts>,
    ) -> Result<Self> {
        Ok(LeftMarkHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
            finished: false,
            facts,
        })
    }
}

impl Join for LeftMarkHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<true>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        let function_ctx = self.basic_hash_join.function_ctx.clone();
        let prepared = self.basic_hash_join.prepare_probe::<true, false>(data)?;
        let batch_limit = match prepared.desc.mark_condition.is_some() {
            true => prepared.both_batch_limit,
            false => prepared.full_batch_limit,
        };

        Ok(Box::new(LeftMarkProbeStream {
            desc: prepared.desc,
            state: prepared.state,
            probe_block: prepared.probe_block,
            probe_stream: prepared.probe_stream,
            probed_rows: prepared.probed_rows,
            batch_limit,
            function_ctx,
        }))
    }

    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        self.basic_hash_join.finalize_chunks();

        if self.finished {
            return Ok(None);
        }

        self.finished = true;
        let state = self.basic_hash_join.state.clone();
        Ok(Some(Box::new(LeftMarkFinalStream {
            progress: state.steal_scan_chunk_index(),
            batch_limit: self.basic_hash_join.build_batch_limit(),
            mark_nulls_from_key: self.basic_hash_join.desc.mark_nulls_from_key,
            facts: self.facts.clone(),
            state,
        })))
    }
}

struct LeftMarkProbeStream<'a> {
    desc: Arc<HashJoinDesc>,
    state: Arc<BasicHashJoinState>,
    probe_block: DataBlock,
    probe_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    batch_limit: BatchRowLimit,
    function_ctx: FunctionContext,
}

unsafe impl Send for LeftMarkProbeStream<'_> {}
unsafe impl Sync for LeftMarkProbeStream<'_> {}

impl LeftMarkProbeStream<'_> {
    fn mark_true(&self, row_ptr: RowPtr) {
        self.state.scan_map.as_mut()[row_ptr.chunk_index as usize][row_ptr.row_index as usize] =
            MARK_TRUE;
    }

    fn mark_null_condition(&self, row_ptr: RowPtr) {
        self.state.mark_nulls.as_mut()[row_ptr.chunk_index as usize][row_ptr.row_index as usize] =
            NULL_CONDITION;
    }
}

impl JoinStream for LeftMarkProbeStream<'_> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_stream
                .advance(self.probed_rows, self.batch_limit.max_rows())?;

            if self.probed_rows.is_empty() {
                return Ok(None);
            }

            let matched_build = &self.probed_rows.matched_build;
            if matched_build.is_empty() {
                continue;
            }

            let Some(condition) = &self.desc.mark_condition else {
                for row_ptr in matched_build {
                    self.mark_true(*row_ptr);
                }
                continue;
            };

            let probe_pairs = match self.probe_block.num_columns() {
                0 => None,
                _ => Some(DataBlock::take(
                    &self.probe_block,
                    self.probed_rows.matched_probe.as_slice(),
                )?),
            };
            let build_pairs = self.state.take_build_block(matched_build.as_slice());
            let pairs =
                final_result_block(&self.desc, probe_pairs, build_pairs, matched_build.len());
            self.batch_limit.observe(&pairs);

            let (truth, validity) = eval_condition(&pairs, condition, &self.function_ctx)?;
            for (pair, row_ptr) in matched_build.iter().enumerate() {
                if truth.get_bit(pair) {
                    self.mark_true(*row_ptr);
                } else if validity.as_ref().is_some_and(|v| !v.get_bit(pair)) {
                    self.mark_null_condition(*row_ptr);
                }
            }
        }
    }
}

struct LeftMarkFinalStream {
    state: Arc<BasicHashJoinState>,
    progress: Option<(usize, usize)>,
    batch_limit: BatchRowLimit,
    mark_nulls_from_key: bool,
    facts: Arc<SubqueryFacts>,
}

impl LeftMarkFinalStream {
    fn marker(&self, matched: u8, mark_null: u8) -> u8 {
        if matched == MARK_TRUE {
            return MARK_TRUE;
        }

        let is_null = match mark_null {
            NULL_CONDITION => true,
            // `x IN (subquery)` with a NULL `x` is NULL, unless the subquery is empty.
            NULL_KEY => self.facts.has_rows(),
            // An unmatched `x IN (subquery)` is NULL when the subquery has a NULL.
            _ => self.mark_nulls_from_key && self.facts.has_null_key(),
        };

        match is_null {
            true => MARK_NULL,
            false => MARK_FALSE,
        }
    }
}

impl JoinStream for LeftMarkFinalStream {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;

            let Some((chunk_index, row_index)) = self.progress else {
                return Ok(None);
            };

            let scan_map = &self.state.scan_map[chunk_index];
            let mark_nulls = &self.state.mark_nulls[chunk_index];
            let num_rows = scan_map.len();
            if row_index >= num_rows {
                self.progress = self.state.steal_scan_chunk_index();
                continue;
            }

            let end = num_rows.min(row_index + self.batch_limit.max_rows());
            self.progress = Some((chunk_index, end));

            let row_ptrs = (row_index..end)
                .map(|row| RowPtr {
                    chunk_index: chunk_index as u32,
                    row_index: row as u32,
                })
                .collect::<Vec<_>>();
            let mut result = self
                .state
                .take_build_block(&row_ptrs)
                .unwrap_or_else(|| DataBlock::new(vec![], row_ptrs.len()));
            self.batch_limit.observe(&result);

            let markers = (row_index..end)
                .map(|row| self.marker(scan_map[row], mark_nulls[row]))
                .collect::<Vec<_>>();
            result.add_entry(marker_entry(markers.into_iter()));
            return Ok(Some(result));
        }
    }
}
