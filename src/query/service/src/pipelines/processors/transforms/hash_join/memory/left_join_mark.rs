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
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::left_join_semi::MAX_PEEL_ROUNDS;
use super::left_join_semi::filter_and_peel_deferred;
use super::left_join_semi::filter_and_peel_initial;
use super::mark::MARK_FALSE;
use super::mark::MARK_NULL;
use super::mark::MARK_TRUE;
use super::mark::SubqueryFacts;
use super::mark::eval_condition;
use super::mark::marker_entry;
use super::mark::non_null_keys;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

/// The condition of the build row was NULL for some pair.
const NULL_CONDITION: u8 = 1;
/// The key of the build row is NULL.
const NULL_KEY: u8 = 2;

#[inline]
fn scan_map_flag(state: &BasicHashJoinState, row_ptr: RowPtr) -> &AtomicU8 {
    let flag =
        &mut state.scan_map.as_mut()[row_ptr.chunk_index as usize][row_ptr.row_index as usize];
    // Safety: during the probe phase of `LeftMarkHashJoin`, the outer/inner `Vec` lengths are
    // frozen and every concurrent access to `scan_map` bytes goes through `AtomicU8::from_ptr`.
    unsafe { AtomicU8::from_ptr(flag) }
}

#[inline]
fn mark_null_flag(state: &BasicHashJoinState, row_ptr: RowPtr) -> &AtomicU8 {
    let flag =
        &mut state.mark_nulls.as_mut()[row_ptr.chunk_index as usize][row_ptr.row_index as usize];
    // Safety: during the probe phase of `LeftMarkHashJoin`, the outer/inner `Vec` lengths are
    // frozen and every concurrent access to `mark_nulls` bytes goes through `AtomicU8::from_ptr`.
    unsafe { AtomicU8::from_ptr(flag) }
}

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
        let prepared = self.basic_hash_join.prepare_probe::<true>(data)?;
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
            deferred_probe: Vec::new(),
            deferred_build: Vec::new(),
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
    deferred_probe: Vec<u64>,
    deferred_build: Vec<RowPtr>,
}

impl LeftMarkProbeStream<'_> {
    #[inline]
    fn mark_true(&self, row_ptr: RowPtr) {
        let flag = scan_map_flag(&self.state, row_ptr);
        if flag.load(Ordering::Relaxed) != MARK_TRUE {
            flag.store(MARK_TRUE, Ordering::Relaxed);
        }
    }

    #[inline]
    fn mark_null_condition(&self, row_ptr: RowPtr) {
        let flag = mark_null_flag(&self.state, row_ptr);
        if flag.load(Ordering::Relaxed) != NULL_CONDITION {
            flag.store(NULL_CONDITION, Ordering::Relaxed);
        }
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

            if self.probed_rows.matched_build.is_empty() {
                continue;
            }

            let Some(condition) = self.desc.mark_condition.as_ref() else {
                for &row_ptr in &self.probed_rows.matched_build {
                    self.mark_true(row_ptr);
                }
                continue;
            };

            // Only `MARK_TRUE` is terminal; rows currently marked NULL still need to be evaluated
            // because a later pair may satisfy the condition and promote the mark to TRUE.
            filter_and_peel_initial(
                self.probed_rows,
                &mut self.deferred_probe,
                &mut self.deferred_build,
                |_, row_ptr| row_ptr,
                |_, row_ptr| {
                    scan_map_flag(&self.state, row_ptr).load(Ordering::Relaxed) == MARK_TRUE
                },
            );

            let mut peel_round = 0usize;
            loop {
                let active_len = self.probed_rows.matched_build.len();
                if active_len == 0 {
                    break;
                }

                let probe_pairs = match self.probe_block.num_columns() {
                    0 => None,
                    _ => Some(DataBlock::take(
                        &self.probe_block,
                        self.probed_rows.matched_probe.as_slice(),
                    )?),
                };
                let build_pairs = self
                    .state
                    .take_build_block(self.probed_rows.matched_build.as_slice());
                let pairs = final_result_block(&self.desc, probe_pairs, build_pairs, active_len);
                self.batch_limit.observe(&pairs);

                let (truth, validity) = eval_condition(&pairs, condition, &self.function_ctx)?;
                let mut true_count = 0usize;
                for (pair, &row_ptr) in self.probed_rows.matched_build.iter().enumerate() {
                    if truth.get_bit(pair) {
                        self.mark_true(row_ptr);
                        true_count += 1;
                    } else if validity.as_ref().is_some_and(|v| !v.get_bit(pair)) {
                        self.mark_null_condition(row_ptr);
                    }
                }

                if self.deferred_build.is_empty() {
                    break;
                }

                peel_round += 1;
                let allow_peel = peel_round < MAX_PEEL_ROUNDS && true_count * 4 >= active_len;
                filter_and_peel_deferred(
                    self.probed_rows,
                    &mut self.deferred_probe,
                    &mut self.deferred_build,
                    allow_peel,
                    |_, row_ptr| row_ptr,
                    |_, row_ptr| {
                        scan_map_flag(&self.state, row_ptr).load(Ordering::Relaxed) == MARK_TRUE
                    },
                );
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

#[cfg(test)]
mod tests {
    use databend_common_expression::Column;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::Symbol;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use databend_common_meta_app::tenant::Tenant;
    use databend_common_sql::plans::JoinType;

    use super::*;
    use crate::physical_plans::ConstantTableScan;
    use crate::physical_plans::HashJoin;
    use crate::physical_plans::PhysicalPlan;
    use crate::physical_plans::PhysicalPlanMeta;

    #[test]
    fn test_left_mark_short_circuit_preserves_null_to_true_promotion() -> Result<()> {
        let int64 = DataType::Number(NumberDataType::Int64);
        let nullable_i64 = int64.wrap_nullable();
        let schema = Arc::new(DataSchema::new(vec![
            DataField::new("k", int64.clone()),
            DataField::new("v", nullable_i64.clone()),
        ]));
        let scan = PhysicalPlan::new(ConstantTableScan {
            meta: PhysicalPlanMeta::new("ConstantTableScan"),
            values: vec![],
            num_rows: 0,
            output_schema: schema,
        });
        let key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: int64.clone(),
            display_name: "k".into(),
        })
        .as_remote_expr();
        let p_v = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: nullable_i64.clone(),
            display_name: "pv".into(),
        });
        let b_v = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 1,
            data_type: nullable_i64.clone(),
            display_name: "bv".into(),
        });
        let pred =
            check_function(None, "gt", &[], vec![p_v, b_v], &BUILTIN_FUNCTIONS)?.as_remote_expr();

        let hj = HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: [0, 1].into_iter().collect(),
            probe_projections: [1].into_iter().collect(),
            build_projections: [1].into_iter().collect(),
            probe: scan.clone(),
            build: scan,
            probe_keys: vec![key.clone()],
            build_keys: vec![key],
            is_null_equal: vec![false],
            non_equi_conditions: vec![pred],
            join_type: JoinType::LeftMark,
            marker_index: Some(Symbol::new(99)),
            mark_nulls_from_key: false,
            probe_to_build: vec![],
            output_schema: Arc::new(DataSchema::empty()),
            stat_info: None,
            single_to_inner: None,
            build_side_cache_info: None,
            runtime_filter: Default::default(),
            broadcast_id: None,
            broadcast_right_sync_id: None,
            broadcast_row_id_offset: None,
        };
        let desc = Arc::new(HashJoinDesc::create(&hj)?);
        let method = DataBlock::choose_hash_method_with_types(&[int64])?;

        // Build rows:
        // - key 1 (val 10): probe yields NULL first, then TRUE (20 > 10), then FALSE -> must be TRUE!
        // - key 2 (val 10): probe yields NULL, then FALSE -> must be NULL!
        // - key 3 (val 10): probe yields TRUE (50 > 10), then NULL -> must stay TRUE!
        // - key 4 (val 10): probe yields only FALSE -> must be FALSE!
        let build = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1, 2, 3, 4]),
            Int64Type::from_opt_data(vec![Some(10), Some(10), Some(10), Some(10)]),
        ]);
        let probe = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 4, 4]),
            Int64Type::from_opt_data(vec![
                None,
                Some(20),
                Some(5),
                None,
                Some(5),
                Some(50),
                None,
                Some(1),
                Some(2),
            ]),
        ]);

        for max_block_size in [2, 64] {
            let settings = Settings::create(Tenant::new_literal("test"));
            settings.set_setting("max_block_size".into(), max_block_size.to_string())?;
            settings.set_setting("max_block_bytes".into(), (1024 * 1024).to_string())?;
            let state = Arc::new(BasicHashJoinState::create());
            let facts = Arc::new(SubqueryFacts::default());
            let mut join = LeftMarkHashJoin::create(
                &settings,
                FunctionContext::default(),
                method.clone(),
                desc.clone(),
                state,
                facts,
            )?;
            join.add_block(Some(build.clone()))?;
            join.add_block(None)?;
            while join.final_build()?.is_some() {}
            {
                let mut probe_stream = join.probe_block(probe.clone())?;
                while probe_stream.next()?.is_some() {}
            }

            let mut marks = Vec::new();
            if let Some(mut final_stream) = join.final_probe()? {
                while let Some(block) = final_stream.next()? {
                    let Column::Nullable(col) = block.get_by_offset(1).as_column().unwrap() else {
                        panic!("expected nullable bool marker");
                    };
                    let Column::Boolean(vals) = col.column() else {
                        panic!("expected bool marker");
                    };
                    for i in 0..block.num_rows() {
                        marks.push(if !col.validity().get_bit(i) {
                            None
                        } else {
                            Some(vals.get_bit(i))
                        });
                    }
                }
            }
            assert_eq!(marks, vec![Some(true), None, Some(true), Some(false)]);
        }
        Ok(())
    }
}
