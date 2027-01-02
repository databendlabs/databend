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
use databend_common_base::hints::assume;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_pipeline::core::check_interrupt;
use databend_common_settings::Settings;

use super::basic::BasicHashJoin;
use super::peel::PairMarks;
use super::peel::PairPeeler;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::join::EmptyJoinStream;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::join::SelectedProbeEmitter;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

pub struct SemiLeftHashJoin {
    pub(crate) basic_hash_join: BasicHashJoin,
}

impl SemiLeftHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        Ok(SemiLeftHashJoin {
            basic_hash_join: BasicHashJoin::create(settings, function_ctx, method, desc, state)?,
        })
    }
}

impl Join for SemiLeftHashJoin {
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        self.basic_hash_join.add_block(data)
    }

    fn final_build(&mut self) -> Result<Option<ProgressValues>> {
        self.basic_hash_join.final_build::<false>()
    }

    fn probe_block(&mut self, data: DataBlock) -> Result<Box<dyn JoinStream + '_>> {
        if data.is_empty() || *self.basic_hash_join.state.build_rows == 0 {
            return Ok(Box::new(EmptyJoinStream));
        }

        let prepared = self.basic_hash_join.prepare_probe::<true>(data)?;
        match prepared.filter_executor {
            None => Ok(LeftSemiHashJoinStream::create(
                prepared.probe_block,
                prepared.probe_stream,
                prepared.probed_rows,
                prepared.probe_batch_limit,
            )),
            Some(filter_executor) => Ok(LeftSemiAntiFilterStream::<true>::create(
                prepared.probe_block,
                prepared.state,
                prepared.probe_stream,
                prepared.desc,
                prepared.probed_rows,
                filter_executor,
                prepared.both_batch_limit,
                prepared.probe_batch_limit,
            )),
        }
    }
}

struct LeftSemiHashJoinStream<'a> {
    probe_data_block: DataBlock,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    batch_limit: BatchRowLimit,
}

impl<'a> LeftSemiHashJoinStream<'a> {
    pub fn create(
        probe_data_block: DataBlock,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        probed_rows: &'a mut ProbedRows,
        batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(LeftSemiHashJoinStream {
            probed_rows,
            probe_data_block,
            probe_keys_stream,
            batch_limit,
        })
    }
}

impl<'a> JoinStream for LeftSemiHashJoinStream<'a> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        loop {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_keys_stream
                .advance(self.probed_rows, self.batch_limit.max_rows())?;

            if self.probed_rows.is_empty() {
                return Ok(None);
            }

            if self.probed_rows.is_all_unmatched() {
                continue;
            }

            let block = DataBlock::take(
                &self.probe_data_block,
                self.probed_rows.matched_probe.as_slice(),
            )?;
            self.batch_limit.observe(&block);
            return Ok(Some(block));
        }
    }
}

/// The probe rows that the join outputs. A passing pair selects the row of a semi join and drops
/// that of an anti join.
struct ProbeSelection<'a, const IS_SEMI: bool> {
    selected: &'a mut [bool],
    filter_executor: &'a mut FilterExecutor,
}

impl<const IS_SEMI: bool> PairMarks for ProbeSelection<'_, IS_SEMI> {
    type Key = u64;

    #[inline]
    fn key(probe_idx: u64, _: RowPtr) -> u64 {
        probe_idx
    }

    #[inline]
    fn is_decided(&self, probe_idx: u64, _: RowPtr) -> bool {
        assume((probe_idx as usize) < self.selected.len());
        self.selected[probe_idx as usize] == IS_SEMI
    }

    fn mark(&mut self, rows: &ProbedRows, pairs: &DataBlock) -> Result<usize> {
        let selected_rows = self.filter_executor.select(pairs)?;

        if selected_rows == pairs.num_rows() {
            for probe_idx in &rows.matched_probe {
                assume((*probe_idx as usize) < self.selected.len());
                self.selected[*probe_idx as usize] = IS_SEMI;
            }
        } else if selected_rows != 0 {
            let selection = self.filter_executor.true_selection();
            for idx in &selection[..selected_rows] {
                assume((*idx as usize) < rows.matched_probe.len());
                let idx = rows.matched_probe[*idx as usize];
                assume((idx as usize) < self.selected.len());
                self.selected[idx as usize] = IS_SEMI;
            }
        }
        Ok(selected_rows)
    }
}

pub(super) struct LeftSemiAntiFilterStream<'a, const IS_SEMI: bool> {
    desc: Arc<HashJoinDesc>,
    probe_data_block: Option<DataBlock>,
    join_state: Arc<BasicHashJoinState>,
    probe_keys_stream: Box<dyn ProbeStream + 'a>,
    probed_rows: &'a mut ProbedRows,
    filter_executor: &'a mut FilterExecutor,
    eval_batch_limit: BatchRowLimit,
    emitter: SelectedProbeEmitter,
}

impl<'a, const IS_SEMI: bool> LeftSemiAntiFilterStream<'a, IS_SEMI> {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        probe_data_block: DataBlock,
        join_state: Arc<BasicHashJoinState>,
        probe_keys_stream: Box<dyn ProbeStream + 'a>,
        desc: Arc<HashJoinDesc>,
        probed_rows: &'a mut ProbedRows,
        filter_executor: &'a mut FilterExecutor,
        eval_batch_limit: BatchRowLimit,
        output_batch_limit: BatchRowLimit,
    ) -> Box<dyn JoinStream + 'a> {
        Box::new(Self {
            desc,
            join_state,
            probed_rows,
            filter_executor,
            probe_keys_stream,
            probe_data_block: Some(probe_data_block),
            eval_batch_limit,
            emitter: SelectedProbeEmitter::new(output_batch_limit),
        })
    }
}

impl<'a, const IS_SEMI: bool> JoinStream for LeftSemiAntiFilterStream<'a, IS_SEMI> {
    fn next(&mut self) -> Result<Option<DataBlock>> {
        if let Some(probe_data_block) = self.probe_data_block.take() {
            let num_rows = probe_data_block.num_rows();
            let mut selected = vec![!IS_SEMI; num_rows];
            let mut peeler = PairPeeler::default();

            loop {
                check_interrupt()?;

                self.probed_rows.clear();
                self.probe_keys_stream
                    .advance(self.probed_rows, self.eval_batch_limit.max_rows())?;

                if self.probed_rows.is_empty() {
                    break;
                }

                if self.probed_rows.is_all_unmatched() {
                    continue;
                }

                peeler.eval_pairs(
                    &self.desc,
                    &self.join_state,
                    &probe_data_block,
                    self.probed_rows,
                    &mut self.eval_batch_limit,
                    &mut ProbeSelection::<IS_SEMI> {
                        selected: &mut selected,
                        filter_executor: self.filter_executor,
                    },
                )?;
            }

            self.emitter.init(probe_data_block, selected);
        }

        self.emitter.next_batch()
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
    use crate::pipelines::processors::transforms::hash_join::memory::AntiLeftHashJoin;

    fn make_desc(
        join_type: JoinType,
    ) -> Result<(Arc<Settings>, HashMethodKind, Arc<HashJoinDesc>)> {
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
            data_type: nullable_i64,
            display_name: "k".into(),
        })
        .as_remote_expr();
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
        let pred = check_function(None, "noteq", &[], vec![p_v, b_v], &BUILTIN_FUNCTIONS)?
            .as_remote_expr();

        let hj = HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: [0].into_iter().collect(),
            probe_projections: [1].into_iter().collect(),
            build_projections: [1].into_iter().collect(),
            probe: scan.clone(),
            build: scan,
            probe_keys: vec![key.clone()],
            build_keys: vec![key],
            is_null_equal: vec![false],
            non_equi_conditions: vec![pred],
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
        let settings = Settings::create(Tenant::new_literal("test"));
        settings.set_setting("max_block_bytes".into(), (1024 * 1024).to_string())?;
        Ok((settings, method, desc))
    }

    fn make_block(keys: &[Option<i64>], vals: &[i64]) -> DataBlock {
        DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(keys.iter().copied()),
            Int64Type::from_data(vals.iter().copied()),
        ])
    }

    #[test]
    fn test_left_semi_anti_filter_short_circuit_with_duplicates_and_nulls() -> Result<()> {
        // Build side has duplicate keys per group:
        // - key 1: vals [10, 20, 30, 40] -> probe(1, 10) fails on 10, succeeds on 20, skips 30/40
        // - key 2: vals [50, 50, 50, 50] -> probe(2, 50) always fails residual (low-hit fallback)
        // - key 3: vals [1, 2, 3]        -> probe(3, 99) matches on 1st row, skips rest
        // - NULL key: never matches
        let build = make_block(
            &[
                Some(1),
                Some(1),
                Some(1),
                Some(1),
                Some(2),
                Some(2),
                Some(2),
                Some(2),
                Some(3),
                Some(3),
                Some(3),
                None,
            ],
            &[10, 20, 30, 40, 50, 50, 50, 50, 1, 2, 3, 999],
        );
        let probe = make_block(&[Some(1), Some(2), Some(3), Some(4), None], &[
            10, 50, 99, 77, 88,
        ]);

        for max_block_size in [2, 64] {
            let (settings, method, desc) = make_desc(JoinType::LeftSemi)?;
            settings.set_setting("max_block_size".into(), max_block_size.to_string())?;
            let state = Arc::new(BasicHashJoinState::create());
            let mut semi = SemiLeftHashJoin::create(
                &settings,
                FunctionContext::default(),
                method,
                desc,
                state,
            )?;
            semi.add_block(Some(build.clone()))?;
            semi.add_block(None)?;
            while semi.final_build()?.is_some() {}

            let mut out = Vec::new();
            let mut stream = semi.probe_block(probe.clone())?;
            while let Some(block) = stream.next()? {
                let col =
                    Int64Type::try_downcast_column(block.get_by_offset(0).as_column().unwrap())
                        .unwrap();
                out.extend(col.iter().copied());
            }
            assert_eq!(out, vec![10, 99]);

            let (settings, method, desc) = make_desc(JoinType::LeftAnti)?;
            settings.set_setting("max_block_size".into(), max_block_size.to_string())?;
            let state = Arc::new(BasicHashJoinState::create());
            let mut anti = AntiLeftHashJoin::create(
                &settings,
                FunctionContext::default(),
                method,
                desc,
                state,
            )?;
            anti.add_block(Some(build.clone()))?;
            anti.add_block(None)?;
            while anti.final_build()?.is_some() {}

            let mut out = Vec::new();
            let mut stream = anti.probe_block(probe.clone())?;
            while let Some(block) = stream.next()? {
                let col =
                    Int64Type::try_downcast_column(block.get_by_offset(0).as_column().unwrap())
                        .unwrap();
                out.extend(col.iter().copied());
            }
            assert_eq!(out, vec![50, 77, 88]);
        }
        Ok(())
    }
}
