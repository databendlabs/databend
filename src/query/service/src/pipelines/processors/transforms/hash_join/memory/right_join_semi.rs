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
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::basic::final_result_block;
use super::left_join_semi::MAX_PEEL_ROUNDS;
use super::left_join_semi::filter_and_peel_deferred;
use super::left_join_semi::filter_and_peel_initial;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

pub type SemiRightHashJoin = RightSemiAntiHashJoin<1>;
pub type AntiRightHashJoin = RightSemiAntiHashJoin<0>;

pub struct RightSemiAntiHashJoin<const MATCH_FLAG: u8> {
    pub(crate) basic_hash_join: BasicHashJoin,
    pub(crate) finished: bool,
}

impl<const MATCH_FLAG: u8> RightSemiAntiHashJoin<MATCH_FLAG> {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(Self {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
            finished: false,
        })
    }
}

impl<const MATCH_FLAG: u8> Join for RightSemiAntiHashJoin<MATCH_FLAG> {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<true>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        let prepared = self.basic_hash_join.prepare_probe::<true>(data)?;
        match prepared.filter_executor {
            None => Ok(SemiRightHashJoinStream::<false>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                None,
                prepared.full_batch_limit,
            )),
            Some(filter_executor) => Ok(SemiRightHashJoinStream::<true>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                Some(filter_executor),
                prepared.both_batch_limit,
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

        Ok(Some(RightSemiAntiFinalStream::<MATCH_FLAG>::create(
            batch_limit,
            self.basic_hash_join.state.clone(),
        )))
    }
}

#[inline]
fn scan_map_flag(state: &BasicHashJoinState, row_ptr: RowPtr) -> &AtomicU8 {
    let flag =
        &mut state.scan_map.as_mut()[row_ptr.chunk_index as usize][row_ptr.row_index as usize];
    // Safety: during the probe phase of `RightSemiAntiHashJoin`, the outer/inner `Vec`
    // lengths are frozen and every concurrent access to `scan_map` bytes goes through
    // `AtomicU8::from_ptr`.
    unsafe { AtomicU8::from_ptr(flag) }
}

struct SemiRightHashJoinStream<'a, const CONJUNCT: bool> {
    desc: Arc<HashJoinDesc>,
    probe_data_block: DataBlock,
    join_state: Arc<BasicHashJoinState>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    filter_executor: Option<&'a mut FilterExecutor>,
    batch_limit: BatchRowLimit,
    deferred_probe: Vec<u64>,
    deferred_build: Vec<RowPtr>,
}

impl<'a, const CONJUNCT: bool> JoinStream for SemiRightHashJoinStream<'a, CONJUNCT> {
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

            let Some(filter_executor) = CONJUNCT.then_some(self.filter_executor.as_mut()).flatten()
            else {
                for &row_ptr in &self.probed_rows.matched_build {
                    let flag = scan_map_flag(&self.join_state, row_ptr);
                    if flag.load(Ordering::Relaxed) == 0 {
                        flag.store(1, Ordering::Relaxed);
                    }
                }
                continue;
            };

            // Round 0: drop already-matched build rows in place and defer consecutive duplicates
            // of the same build row so an early hit skips materialization and predicate evaluation
            // for the rest of the run.
            filter_and_peel_initial(
                self.probed_rows,
                &mut self.deferred_probe,
                &mut self.deferred_build,
                |_, row_ptr| row_ptr,
                |_, row_ptr| scan_map_flag(&self.join_state, row_ptr).load(Ordering::Relaxed) != 0,
            );

            let mut peel_round = 0usize;
            loop {
                let active_len = self.probed_rows.matched_build.len();
                if active_len == 0 {
                    break;
                }

                let probe_block = match self.probe_data_block.num_columns() {
                    0 => None,
                    _ => Some(DataBlock::take(
                        &self.probe_data_block,
                        self.probed_rows.matched_probe.as_slice(),
                    )?),
                };

                let build_block = self
                    .join_state
                    .take_build_block(self.probed_rows.matched_build.as_slice());

                let result_block =
                    final_result_block(&self.desc, probe_block, build_block, active_len);
                self.batch_limit.observe(&result_block);

                let mut matched_count = 0usize;
                if !result_block.is_empty() {
                    let result_count = filter_executor.select(&result_block)?;
                    matched_count = result_count;
                    for idx in filter_executor.true_selection().iter().take(result_count) {
                        let row_ptr = self.probed_rows.matched_build[*idx as usize];
                        let flag = scan_map_flag(&self.join_state, row_ptr);
                        if flag.load(Ordering::Relaxed) == 0 {
                            flag.store(1, Ordering::Relaxed);
                        }
                    }
                }

                if self.deferred_build.is_empty() {
                    break;
                }

                // Only keep peeling consecutive duplicates when the last round eliminated a
                // meaningful share of candidates (>= 25%) and within the round cap; otherwise
                // evaluate every remaining unmatched pair in one vectorized batch.
                peel_round += 1;
                let allow_peel = peel_round < MAX_PEEL_ROUNDS && matched_count * 4 >= active_len;
                filter_and_peel_deferred(
                    self.probed_rows,
                    &mut self.deferred_probe,
                    &mut self.deferred_build,
                    allow_peel,
                    |_, row_ptr| row_ptr,
                    |_, row_ptr| {
                        scan_map_flag(&self.join_state, row_ptr).load(Ordering::Relaxed) != 0
                    },
                );
            }
        }
    }
}

impl<'a, const CONJUNCT: bool> SemiRightHashJoinStream<'a, CONJUNCT> {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        probe_data_block: DataBlock,
        join_state: Arc<BasicHashJoinState>,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        desc: Arc<HashJoinDesc>,
        probed_rows: &'a mut ProbedRows,
        filter_executor: Option<&'a mut FilterExecutor>,
        batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(SemiRightHashJoinStream::<'a, CONJUNCT> {
            desc,
            join_state,
            probed_rows,
            probe_data_block,
            probe_keys_stream,
            filter_executor,
            batch_limit,
            deferred_probe: Vec::new(),
            deferred_build: Vec::new(),
        })
    }
}

struct RightSemiAntiFinalStream<'a, const MATCH_FLAG: u8> {
    batch_limit: BatchRowLimit,
    join_state: Arc<BasicHashJoinState>,
    scan_idx: Vec<RowPtr>,
    scan_progress: Option<(usize, usize)>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a, const MATCH_FLAG: u8> JoinStream for RightSemiAntiFinalStream<'a, MATCH_FLAG> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        self.join_state.collect_scan_rows::<MATCH_FLAG>(
            &mut self.scan_progress,
            &mut self.scan_idx,
            self.batch_limit.max_rows(),
        )?;

        if self.scan_idx.is_empty() {
            return Ok(None);
        }

        let num_rows = self.scan_idx.len();
        let build_block = self
            .join_state
            .take_build_block(self.scan_idx.as_slice())
            .unwrap_or_else(|| DataBlock::new(vec![], num_rows));
        self.scan_idx.clear();

        self.batch_limit.observe(&build_block);
        Ok(Some(build_block))
    }
}

impl<'a, const MATCH_FLAG: u8> RightSemiAntiFinalStream<'a, MATCH_FLAG> {
    pub fn create(
        batch_limit: BatchRowLimit,
        join_state: Arc<BasicHashJoinState>,
    ) -> Box<dyn JoinStream + 'a> {
        let scan_progress = join_state.steal_scan_chunk_index();

        Box::new(RightSemiAntiFinalStream::<'a, MATCH_FLAG> {
            batch_limit,
            join_state,
            scan_progress,
            scan_idx: Vec::with_capacity(batch_limit.max_rows()),
            _marker: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::AccessType;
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

    fn make_right_semi_anti_join<const MATCH_FLAG: u8>(
        join_type: JoinType,
        with_noteq_residual: bool,
        max_block_size: usize,
    ) -> Result<RightSemiAntiHashJoin<MATCH_FLAG>> {
        let settings = Settings::create(Tenant::new_literal("test"));
        settings.set_setting("max_block_size".into(), max_block_size.to_string())?;
        settings.set_setting("max_block_bytes".into(), (1024 * 1024).to_string())?;

        let int64 = DataType::Number(NumberDataType::Int64);
        let nullable_i64 = int64.wrap_nullable();
        let schema = Arc::new(DataSchema::new(vec![
            DataField::new("k", nullable_i64.clone()),
            DataField::new("v", int64.clone()),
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
            data_type: nullable_i64.clone(),
            display_name: "k".into(),
        })
        .as_remote_expr();

        // Result block columns during predicate eval: [probe.v (0), build.v (1)].
        let non_equi = if with_noteq_residual {
            let p_v = Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: int64.clone(),
                display_name: "pv".into(),
            });
            let b_v = Expr::ColumnRef(ColumnRef {
                span: None,
                id: 1,
                data_type: int64.clone(),
                display_name: "bv".into(),
            });
            vec![
                check_function(None, "noteq", &[], vec![p_v, b_v], &BUILTIN_FUNCTIONS)?
                    .as_remote_expr(),
            ]
        } else {
            vec![]
        };

        let hj = HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: [0, 1].into_iter().collect(),
            probe_projections: if with_noteq_residual {
                [1].into_iter().collect()
            } else {
                Default::default()
            },
            build_projections: [1].into_iter().collect(),
            probe: scan.clone(),
            build: scan,
            probe_keys: vec![key.clone()],
            build_keys: vec![key],
            is_null_equal: vec![false],
            non_equi_conditions: non_equi,
            join_type,
            marker_index: None,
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
        let state = Arc::new(BasicHashJoinState::create());
        RightSemiAntiHashJoin::<MATCH_FLAG>::create(
            &settings,
            FunctionContext::default(),
            method,
            desc,
            state,
        )
    }

    fn make_block(keys: &[Option<i64>], vals: &[i64]) -> DataBlock {
        DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(keys.iter().copied()),
            Int64Type::from_data(vals.iter().copied()),
        ])
    }

    fn collect_values<const MATCH_FLAG: u8>(
        join: &mut RightSemiAntiHashJoin<MATCH_FLAG>,
    ) -> Result<Vec<i64>> {
        let mut out = Vec::new();
        if let Some(mut stream) = join.final_probe()? {
            while let Some(block) = stream.next()? {
                let col =
                    Int64Type::try_downcast_column(block.get_by_offset(0).as_column().unwrap())
                        .unwrap();
                out.extend(col.iter().copied());
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    #[test]
    fn test_right_semi_anti_short_circuit_with_duplicates_and_nulls() -> Result<()> {
        // Build side has:
        // - key 1 (val 10): matches probe key 1 on 2nd row (1st has val 10, 2nd..5th have val 20..50)
        // - key 2 (val 20): matches probe key 2 on 1st row, followed by many duplicates
        // - key 3 (val 30): matches probe key 3 many times, ALL with val 30 (residual always false -> tests low-hit fallback)
        // - key 4 (val 40): no probe key match
        // - key NULL (val 50): NULL key never matches
        // - key 2 duplicate build row (val 99): matches probe key 2 immediately
        let build = make_block(&[Some(1), Some(2), Some(3), Some(4), None, Some(2)], &[
            10, 20, 30, 40, 50, 99,
        ]);
        // Probe split across two blocks to exercise both intra-batch peeling and cross-block scan_map skipping.
        let probe1 = make_block(
            &[
                Some(1),
                Some(1),
                Some(1),
                Some(2),
                Some(2),
                Some(2),
                Some(3),
                Some(3),
                Some(3),
                Some(3),
                None,
            ],
            &[10, 20, 30, 21, 22, 23, 30, 30, 30, 30, 999],
        );
        let probe2 = make_block(&[Some(1), Some(2), Some(3), Some(3)], &[99, 99, 30, 30]);

        for max_block_size in [2, 64] {
            let mut semi =
                make_right_semi_anti_join::<1>(JoinType::RightSemi, true, max_block_size)?;
            semi.add_block(Some(build.clone()))?;
            semi.add_block(None)?;
            while semi.final_build()?.is_some() {}
            for probe in [probe1.clone(), probe2.clone()] {
                let mut stream = semi.probe_block(probe)?;
                while stream.next()?.is_some() {}
            }
            // Matched build rows: key 1 (10), key 2 (20), key 2 (99).
            assert_eq!(collect_values(&mut semi)?, vec![10, 20, 99]);

            let mut anti =
                make_right_semi_anti_join::<0>(JoinType::RightAnti, true, max_block_size)?;
            anti.add_block(Some(build.clone()))?;
            anti.add_block(None)?;
            while anti.final_build()?.is_some() {}
            for probe in [probe1.clone(), probe2.clone()] {
                let mut stream = anti.probe_block(probe)?;
                while stream.next()?.is_some() {}
            }
            // Unmatched build rows: key 3 (30), key 4 (40), NULL (50).
            assert_eq!(collect_values(&mut anti)?, vec![30, 40, 50]);
        }

        // Also verify without residual predicate (scan_map check-before-write path).
        let mut semi_no_res = make_right_semi_anti_join::<1>(JoinType::RightSemi, false, 16)?;
        semi_no_res.add_block(Some(build.clone()))?;
        semi_no_res.add_block(None)?;
        while semi_no_res.final_build()?.is_some() {}
        for probe in [probe1, probe2] {
            let mut stream = semi_no_res.probe_block(probe)?;
            while stream.next()?.is_some() {}
        }
        assert_eq!(collect_values(&mut semi_no_res)?, vec![10, 20, 30, 99]);
        Ok(())
    }
}
