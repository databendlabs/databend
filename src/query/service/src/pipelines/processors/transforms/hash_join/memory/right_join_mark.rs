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
use super::left_join_semi::MAX_PEEL_ROUNDS;
use super::left_join_semi::filter_and_peel_deferred;
use super::left_join_semi::filter_and_peel_initial;
use super::mark::MARK_FALSE;
use super::mark::MARK_NULL;
use super::mark::MARK_TRUE;
use super::mark::SubqueryFacts;
use super::mark::eval_condition;
use super::mark::mark_pairs;
use super::mark::marker_entry;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::join::Join;
use crate::pipelines::processors::transforms::hash_join::join::JoinStream;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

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
        let prepared = self.basic_hash_join.prepare_probe::<true>(data)?;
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

impl RightMarkStream<'_> {
    fn mark_matched(&mut self, probe_block: &DataBlock) -> Result<()> {
        let mut deferred_probe: Vec<u64> = Vec::new();
        let mut deferred_build: Vec<RowPtr> = Vec::new();

        loop {
            check_interrupt()?;

            self.probed_rows.clear();
            self.probe_stream
                .advance(self.probed_rows, self.batch_limit.max_rows())?;

            if self.probed_rows.is_empty() {
                return Ok(());
            }

            if self.probed_rows.matched_probe.is_empty() {
                continue;
            }

            let Some(condition) = self.desc.mark_condition.as_ref() else {
                for &row in &self.probed_rows.matched_probe {
                    self.markers[row as usize] = MARK_TRUE;
                }
                continue;
            };

            // Only `MARK_TRUE` is terminal; rows currently marked NULL still need evaluation so a
            // later TRUE pair can override NULL.
            filter_and_peel_initial(
                self.probed_rows,
                &mut deferred_probe,
                &mut deferred_build,
                |probe_idx, _| probe_idx,
                |probe_idx, _| self.markers[probe_idx as usize] == MARK_TRUE,
            );

            let mut peel_round = 0usize;
            loop {
                let active_len = self.probed_rows.matched_probe.len();
                if active_len == 0 {
                    break;
                }

                let probe_pairs = match probe_block.num_columns() {
                    0 => None,
                    _ => Some(DataBlock::take(
                        probe_block,
                        self.probed_rows.matched_probe.as_slice(),
                    )?),
                };
                let build_pairs = self
                    .state
                    .take_build_block(self.probed_rows.matched_build.as_slice());
                let pairs = final_result_block(&self.desc, probe_pairs, build_pairs, active_len);
                self.batch_limit.observe(&pairs);

                let (truth, validity) = eval_condition(&pairs, condition, &self.function_ctx)?;
                let true_count = truth.true_count();
                mark_pairs(
                    &mut self.markers,
                    self.probed_rows
                        .matched_probe
                        .iter()
                        .map(|row| *row as usize),
                    &truth,
                    validity.as_ref(),
                );

                if deferred_probe.is_empty() {
                    break;
                }

                peel_round += 1;
                let allow_peel = peel_round < MAX_PEEL_ROUNDS && true_count * 4 >= active_len;
                filter_and_peel_deferred(
                    self.probed_rows,
                    &mut deferred_probe,
                    &mut deferred_build,
                    allow_peel,
                    |probe_idx, _| probe_idx,
                    |probe_idx, _| self.markers[probe_idx as usize] == MARK_TRUE,
                );
            }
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
    fn test_right_mark_short_circuit_preserves_null_to_true_promotion() -> Result<()> {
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
            join_type: JoinType::RightMark,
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

        // Build rows (subquery):
        // - key 1: [None, Some(5), Some(100)] -> probe(1, 20): NULL, TRUE (20 > 5), FALSE -> TRUE!
        // - key 2: [None, Some(100)]          -> probe(2, 20): NULL, FALSE -> NULL!
        // - key 3: [Some(1), None, Some(2)]   -> probe(3, 20): TRUE, NULL, TRUE -> TRUE!
        // - key 4: [Some(50), Some(60)]       -> probe(4, 20): FALSE, FALSE -> FALSE!
        let build = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3, 4, 4]),
            Int64Type::from_opt_data(vec![
                None,
                Some(5),
                Some(100),
                None,
                Some(100),
                Some(1),
                None,
                Some(2),
                Some(50),
                Some(60),
            ]),
        ]);
        let probe = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1, 2, 3, 4]),
            Int64Type::from_opt_data(vec![Some(20), Some(20), Some(20), Some(20)]),
        ]);

        for max_block_size in [2, 64] {
            let settings = Settings::create(Tenant::new_literal("test"));
            settings.set_setting("max_block_size".into(), max_block_size.to_string())?;
            settings.set_setting("max_block_bytes".into(), (1024 * 1024).to_string())?;
            let state = Arc::new(BasicHashJoinState::create());
            let facts = Arc::new(SubqueryFacts::default());
            let mut join = RightMarkHashJoin::create(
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

            let mut marks = Vec::new();
            let mut stream = join.probe_block(probe.clone())?;
            while let Some(block) = stream.next()? {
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
            assert_eq!(marks, vec![Some(true), None, Some(true), Some(false)]);
        }
        Ok(())
    }
}
