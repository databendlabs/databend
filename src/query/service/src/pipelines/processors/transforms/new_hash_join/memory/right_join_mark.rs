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
use super::mark::mark_pairs;
use super::mark::marker_entry;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::pipelines::processors::transforms::Join;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::new_hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::new_hash_join::performance::BatchRowLimit;

/// Marks each probe row against the subquery on the build side. All marks of a probe row are
/// known once its block is probed.
pub struct RightMarkHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
    facts: Arc<SubqueryFacts>,
}

impl RightMarkHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
        facts: Arc<SubqueryFacts>,
    ) -> Result<Self> {
        Ok(RightMarkHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
            facts,
        })
    }
}

impl Join for RightMarkHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<false>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        let function_ctx = self.basic_hash_join.function_ctx.clone();
        let facts = self.facts.clone();
        let prepared = self.basic_hash_join.prepare_probe::<true, false>(data)?;
        let batch_limit = match prepared.desc.mark_condition.is_some() {
            true => prepared.both_batch_limit,
            false => prepared.full_batch_limit,
        };

        Ok(Box::new(RightMarkStream {
            markers: vec![MARK_FALSE; prepared.probe_block.num_rows()],
            desc: prepared.desc,
            state: prepared.state,
            probe_block: Some(prepared.probe_block),
            non_null_keys: prepared.non_null_keys,
            probe_stream: prepared.probe_stream,
            probed_rows: prepared.probed_rows,
            batch_limit,
            function_ctx,
            facts,
        }))
    }

    fn final_probe(&mut self) -> Result<Option<Box<dyn JoinStream + '_>>> {
        Ok(None)
    }
}

struct RightMarkStream<'a> {
    desc: Arc<HashJoinDesc>,
    state: Arc<BasicHashJoinState>,
    probe_block: Option<DataBlock>,
    non_null_keys: Option<Bitmap>,
    probe_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    batch_limit: BatchRowLimit,
    function_ctx: FunctionContext,
    facts: Arc<SubqueryFacts>,
    markers: Vec<u8>,
}

unsafe impl Send for RightMarkStream<'_> {}
unsafe impl Sync for RightMarkStream<'_> {}

impl RightMarkStream<'_> {
    fn mark_matched(&mut self, probe_block: &DataBlock) -> Result<()> {
        loop {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_stream
                .advance(self.probed_rows, self.batch_limit.max_rows())?;

            if self.probed_rows.is_empty() {
                return Ok(());
            }

            let matched_probe = &self.probed_rows.matched_probe;
            if matched_probe.is_empty() {
                continue;
            }

            let Some(condition) = &self.desc.mark_condition else {
                for &row in matched_probe {
                    self.markers[row as usize] = MARK_TRUE;
                }
                continue;
            };

            let probe_pairs = match probe_block.num_columns() {
                0 => None,
                _ => Some(DataBlock::take(probe_block, matched_probe.as_slice())?),
            };
            let build_pairs = self
                .state
                .take_build_block(self.probed_rows.matched_build.as_slice());
            let pairs =
                final_result_block(&self.desc, probe_pairs, build_pairs, matched_probe.len());
            self.batch_limit.observe(&pairs);

            let (truth, validity) = eval_condition(&pairs, condition, &self.function_ctx)?;
            mark_pairs(
                &mut self.markers,
                matched_probe.iter().map(|row| *row as usize),
                &truth,
                validity.as_ref(),
            );
        }
    }

    /// An unmatched row of `x IN (subquery)` is NULL when its key or a key of the subquery is
    /// NULL, unless the subquery is empty.
    fn mark_null_keys(&mut self) {
        if !self.desc.mark_nulls_from_key || !self.facts.has_rows() {
            return;
        }

        let subquery_has_null = self.facts.has_null_key();
        for (row, marker) in self.markers.iter_mut().enumerate() {
            if *marker == MARK_FALSE
                && (subquery_has_null
                    || self
                        .non_null_keys
                        .as_ref()
                        .is_some_and(|keys| !keys.get_bit(row)))
            {
                *marker = MARK_NULL;
            }
        }
    }
}

impl JoinStream for RightMarkStream<'_> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        let Some(probe_block) = self.probe_block.take() else {
            return Ok(None);
        };

        if probe_block.is_empty() {
            return Ok(None);
        }

        self.mark_matched(&probe_block)?;
        self.mark_null_keys();

        let mut result = probe_block;
        result.add_entry(marker_entry(self.markers.iter().copied()));
        Ok(Some(result))
    }
}
