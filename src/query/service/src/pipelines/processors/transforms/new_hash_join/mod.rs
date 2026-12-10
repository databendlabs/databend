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

mod broadcast_right_sync;
mod common;
mod exact_filter;
mod grace;
mod hash_join_factory;
mod hashtable;
mod hybrid;
mod join;
pub mod memory;
mod performance;
mod runtime_filter;
mod transform_hash_join;

pub use broadcast_right_sync::BroadcastRightSyncDesc;
pub use grace::GraceHashJoin;
pub use grace::GraceMemoryJoin;
pub use hash_join_factory::HashJoinFactory;
pub use hybrid::HybridHashJoin;
pub use hybrid::HybridHashJoinState;
pub use join::Join;
pub use join::JoinStream;
pub use memory::BasicHashJoinState;
pub use memory::InnerHashJoin;
pub use runtime_filter::RuntimeFiltersDesc;
pub use transform_hash_join::TransformHashJoin;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;
    use databend_common_meta_app::tenant::Tenant;
    use databend_common_settings::Settings;
    use databend_common_sql::plans::JoinType;

    use super::*;
    use crate::physical_plans::ConstantTableScan;
    use crate::physical_plans::HashJoin;
    use crate::physical_plans::PhysicalPlan;
    use crate::physical_plans::PhysicalPlanMeta;
    use crate::pipelines::processors::HashJoinDesc;
    use crate::pipelines::processors::transforms::memory::AntiLeftHashJoin;
    use crate::pipelines::processors::transforms::memory::AntiRightHashJoin;
    use crate::pipelines::processors::transforms::memory::OuterLeftHashJoin;
    use crate::pipelines::processors::transforms::memory::OuterRightHashJoin;
    use crate::pipelines::processors::transforms::memory::SemiLeftHashJoin;
    use crate::pipelines::processors::transforms::memory::SemiRightHashJoin;

    const MAX_BLOCK_BYTES: usize = 1024 * 1024;

    fn test_settings(max_block_size: usize, max_block_bytes: usize) -> Result<Arc<Settings>> {
        let s = Settings::create(Tenant::new_literal("test"));
        s.set_setting("max_block_size".into(), max_block_size.to_string())?;
        s.set_setting("max_block_bytes".into(), max_block_bytes.to_string())?;
        Ok(s)
    }

    fn scan_plan(block: &DataBlock, prefix: &str) -> PhysicalPlan {
        let fields = block
            .columns()
            .iter()
            .enumerate()
            .map(|(i, e)| DataField::new(&format!("{prefix}{i}"), e.data_type()))
            .collect();
        PhysicalPlan::new(ConstantTableScan {
            meta: PhysicalPlanMeta::new("ConstantTableScan"),
            values: block.columns().iter().map(|e| e.to_column()).collect(),
            num_rows: block.num_rows(),
            output_schema: Arc::new(DataSchema::new(fields)),
        })
    }

    fn make_desc(
        join_type: JoinType,
        probe_sample: &DataBlock,
        build_sample: &DataBlock,
        with_predicate: bool,
    ) -> Result<Arc<HashJoinDesc>> {
        let int64 = DataType::Number(NumberDataType::Int64);
        let probe_key_ty = if join_type == JoinType::Right {
            int64.wrap_nullable()
        } else {
            int64.clone()
        };
        let build_key_ty = if join_type == JoinType::Left {
            int64.wrap_nullable()
        } else {
            int64
        };

        let probe_projections: BTreeSet<usize> =
            if matches!(join_type, JoinType::RightSemi | JoinType::RightAnti) && !with_predicate {
                BTreeSet::new()
            } else {
                (0..probe_sample.num_columns()).collect()
            };
        let build_projections: BTreeSet<usize> =
            if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) && !with_predicate {
                BTreeSet::new()
            } else {
                (0..build_sample.num_columns()).collect()
            };

        let non_equi_conditions = if with_predicate {
            let flag_ty = if join_type == JoinType::Right {
                DataType::Boolean.wrap_nullable()
            } else {
                DataType::Boolean
            };
            vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: 1,
                    data_type: flag_ty,
                    display_name: "p_flag".into(),
                })
                .as_remote_expr(),
            ]
        } else {
            vec![]
        };

        let probe = scan_plan(probe_sample, "p");
        let build = scan_plan(build_sample, "b");
        let out_cols = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => probe_sample.num_columns(),
            JoinType::RightSemi | JoinType::RightAnti => build_sample.num_columns(),
            _ => probe_sample.num_columns() + build_sample.num_columns(),
        };

        let hj = HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: (0..out_cols).collect(),
            probe_projections,
            build_projections,
            probe,
            build,
            probe_keys: vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: 0,
                    data_type: probe_key_ty,
                    display_name: "pk".into(),
                })
                .as_remote_expr(),
            ],
            build_keys: vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: 0,
                    data_type: build_key_ty,
                    display_name: "bk".into(),
                })
                .as_remote_expr(),
            ],
            is_null_equal: vec![false],
            non_equi_conditions,
            join_type,
            marker_index: None,
            from_correlated_subquery: false,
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
        Ok(Arc::new(HashJoinDesc::create(&hj)?))
    }

    fn create_memory_join(
        join_type: JoinType,
        settings: &Settings,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Box<dyn GraceMemoryJoin>> {
        let fctx = FunctionContext::default();
        let method =
            DataBlock::choose_hash_method_with_types(&[DataType::Number(NumberDataType::Int64)])?;
        Ok(match join_type {
            JoinType::Inner => {
                Box::new(InnerHashJoin::create(settings, fctx, method, desc, state)?)
            }
            JoinType::Left => Box::new(OuterLeftHashJoin::create(
                settings, fctx, method, desc, state,
            )?),
            JoinType::Right => Box::new(OuterRightHashJoin::create(
                settings, fctx, method, desc, state,
            )?),
            JoinType::LeftSemi => Box::new(SemiLeftHashJoin::create(
                settings, fctx, method, desc, state,
            )?),
            JoinType::LeftAnti => Box::new(AntiLeftHashJoin::create(
                settings, fctx, method, desc, state,
            )?),
            JoinType::RightSemi => Box::new(SemiRightHashJoin::create(
                settings, fctx, method, desc, state,
            )?),
            JoinType::RightAnti => Box::new(AntiRightHashJoin::create(
                settings, fctx, method, desc, state,
            )?),
            _ => unreachable!(),
        })
    }

    fn run_join(
        join: &mut dyn Join,
        build_blocks: Vec<DataBlock>,
        probe_blocks: Vec<DataBlock>,
    ) -> Result<Vec<DataBlock>> {
        for b in build_blocks {
            join.add_block(Some(b))?;
        }
        join.add_block(None)?;
        while join.final_build()?.is_some() {}

        let mut out = Vec::new();
        for p in probe_blocks {
            let mut stream = join.probe_block(p)?;
            while let Some(blk) = stream.next()? {
                blk.check_valid()?;
                if !blk.is_empty() {
                    out.push(blk);
                }
            }
        }
        while let Some(mut stream) = join.final_probe()? {
            let mut produced = false;
            while let Some(blk) = stream.next()? {
                blk.check_valid()?;
                produced = true;
                if !blk.is_empty() {
                    out.push(blk);
                }
            }
            if !produced {
                break;
            }
        }
        Ok(out)
    }

    fn wide_block(keys: std::ops::Range<i64>, ch: char, payload_bytes: usize) -> DataBlock {
        let ks: Vec<i64> = keys.collect();
        let flags: Vec<bool> = ks.iter().map(|k| k % 2 == 0).collect();
        let payload = ch.to_string().repeat(payload_bytes);
        let strs: Vec<&str> = vec![payload.as_str(); ks.len()];
        DataBlock::new_from_columns(vec![
            Int64Type::from_data(ks),
            BooleanType::from_data(flags),
            StringType::from_data(strs),
        ])
    }

    fn extract_i64_col(blocks: &[DataBlock], col_idx: usize) -> Vec<Option<i64>> {
        let mut vals = Vec::new();
        for blk in blocks {
            let entry = blk.get_by_offset(col_idx);
            for row in 0..blk.num_rows() {
                match unsafe { entry.index_unchecked(row) } {
                    ScalarRef::Null => vals.push(None),
                    ScalarRef::Number(NumberScalar::Int64(v)) => vals.push(Some(v)),
                    other => panic!("unexpected scalar: {other:?}"),
                }
            }
        }
        vals
    }

    #[test]
    fn test_all_memory_joins_bound_output_blocks_by_max_block_bytes() -> Result<()> {
        // max_block_size is 65536, while max_block_bytes is 1 MiB.
        // Each side carries 16 KiB/row (~32 KiB/row combined), so 120..160 rows span ~2-5 MiB
        // and must be split into multiple ~1 MiB blocks by every streaming join path.
        let settings = test_settings(65_536, MAX_BLOCK_BYTES)?;
        let probe = wide_block(0..160, 'P', 16 * 1024);
        let build = wide_block(40..200, 'B', 16 * 1024);
        let max_allowed_block_bytes = MAX_BLOCK_BYTES + 64 * 1024;

        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ] {
            for with_pred in [false, true] {
                let desc = make_desc(join_type, &probe, &build, with_pred)?;
                let state = Arc::new(BasicHashJoinState::create());
                let mut join = create_memory_join(join_type, &settings, desc, state)?;
                let blocks = run_join(join.as_mut(), vec![build.clone()], vec![probe.clone()])?;

                // LeftAnti evaluates a single bitmap filter over the input probe block;
                // every other wide multi-megabyte stream must split into byte-bounded batches.
                if join_type != JoinType::LeftAnti {
                    let total_bytes: usize = blocks.iter().map(DataBlock::memory_size).sum();
                    if total_bytes > max_allowed_block_bytes {
                        assert!(
                            blocks.len() >= 2,
                            "{join_type:?} (pred={with_pred}) did not split {total_bytes} bytes"
                        );
                    }
                    for (i, blk) in blocks.iter().enumerate() {
                        assert!(
                            blk.memory_size() <= max_allowed_block_bytes,
                            "{join_type:?} (pred={with_pred}) block #{i} ({} rows) has {} bytes > {max_allowed_block_bytes}",
                            blk.num_rows(),
                            blk.memory_size()
                        );
                    }
                }

                // Verify exact key multiset against ground truth.
                let key_col = match join_type {
                    JoinType::Right => 3, // build key sits after 3 probe columns
                    _ => 0,
                };
                let mut actual: Vec<i64> = extract_i64_col(&blocks, key_col)
                    .into_iter()
                    .map(|v| v.expect("primary key column must not be null"))
                    .collect();
                actual.sort_unstable();

                let expected: Vec<i64> = match (join_type, with_pred) {
                    (JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi, false) => {
                        (40..160).collect()
                    }
                    (JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi, true) => {
                        (40..160).filter(|k| k % 2 == 0).collect()
                    }
                    (JoinType::Left, _) => (0..160).collect(),
                    (JoinType::Right, _) => (40..200).collect(),
                    (JoinType::LeftAnti, false) => (0..40).collect(),
                    (JoinType::LeftAnti, true) => {
                        (0..40).chain((40..160).filter(|k| k % 2 != 0)).collect()
                    }
                    (JoinType::RightAnti, false) => (160..200).collect(),
                    (JoinType::RightAnti, true) => {
                        (40..160).filter(|k| k % 2 != 0).chain(160..200).collect()
                    }
                    _ => unreachable!(),
                };
                assert_eq!(actual, expected, "{join_type:?} (pred={with_pred})");

                // For OuterLeft / OuterRight, also verify NULL extension count on the outer side.
                if join_type == JoinType::Left {
                    let rhs_keys = extract_i64_col(&blocks, 3);
                    let non_null = rhs_keys.iter().filter(|v| v.is_some()).count();
                    assert_eq!(non_null, if with_pred { 60 } else { 120 });
                } else if join_type == JoinType::Right {
                    let lhs_keys = extract_i64_col(&blocks, 0);
                    let non_null = lhs_keys.iter().filter(|v| v.is_some()).count();
                    assert_eq!(non_null, if with_pred { 60 } else { 120 });
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_left_join_all_unmatched_tail_splits_by_max_block_bytes() -> Result<()> {
        let settings = test_settings(65_536, MAX_BLOCK_BYTES)?;
        // 160 probe rows x 16 KiB = 2.56 MiB, completely disjoint from build keys 1000..1010.
        let probe = wide_block(0..160, 'U', 16 * 1024);
        let build = wide_block(1000..1010, 'B', 16 * 1024);

        for with_pred in [false, true] {
            let desc = make_desc(JoinType::Left, &probe, &build, with_pred)?;
            let state = Arc::new(BasicHashJoinState::create());
            let mut join = create_memory_join(JoinType::Left, &settings, desc, state)?;
            let blocks = run_join(join.as_mut(), vec![build.clone()], vec![probe.clone()])?;

            assert!(
                blocks.len() >= 3,
                "expected >= 3 blocks, got {}",
                blocks.len()
            );
            for blk in &blocks {
                assert!(blk.memory_size() <= MAX_BLOCK_BYTES + 48 * 1024);
            }
            let mut lhs: Vec<i64> = extract_i64_col(&blocks, 0)
                .into_iter()
                .map(Option::unwrap)
                .collect();
            lhs.sort_unstable();
            assert_eq!(lhs, (0..160).collect::<Vec<_>>());
            assert!(extract_i64_col(&blocks, 3).into_iter().all(|v| v.is_none()));
        }
        Ok(())
    }

    #[test]
    fn test_const_build_column_skewed_rows_and_reset_memory() -> Result<()> {
        let settings = test_settings(65_536, MAX_BLOCK_BYTES)?;

        // 1. BlockEntry::Const on build side: unexpanded block memory_size is ~18 KiB total,
        //    but finalize_chunks expands it to 160 * 16 KiB = 2.56 MiB. Even the first batch
        //    of Right join final_probe must see projected_row_bytes >= 16 KiB and split.
        let const_str = "C".repeat(16 * 1024);
        let build_const = DataBlock::new(
            vec![
                Int64Type::from_data((0..160).collect::<Vec<i64>>()).into(),
                BooleanType::from_data(vec![true; 160]).into(),
                BlockEntry::new_const_column(DataType::String, Scalar::String(const_str), 160),
            ],
            160,
        );
        let probe_empty_match = wide_block(500..510, 'P', 64);
        let desc = make_desc(JoinType::Right, &probe_empty_match, &build_const, false)?;
        let state = Arc::new(BasicHashJoinState::create());
        let mut right_join = create_memory_join(JoinType::Right, &settings, desc, state.clone())?;
        let blocks = run_join(right_join.as_mut(), vec![build_const], vec![
            probe_empty_match.clone(),
        ])?;
        assert!(state.projected_row_bytes() >= 16 * 1024);
        assert!(blocks.len() >= 3, "got {} blocks", blocks.len());
        assert!(blocks[0].memory_size() <= MAX_BLOCK_BYTES + 48 * 1024);

        // 2. GraceMemoryJoin::reset_memory must clear projected_row_bytes, finished flag, and columns
        //    so subsequent restored partitions size batches independently.
        right_join.reset_memory();
        assert_eq!(state.projected_row_bytes(), 0);
        assert_eq!(*state.build_rows, 0);
        assert!(state.columns.is_empty());
        let narrow_build = wide_block(500..520, 'N', 32);
        let reused_blocks = run_join(right_join.as_mut(), vec![narrow_build], vec![
            probe_empty_match,
        ])?;
        assert_eq!(
            reused_blocks.iter().map(DataBlock::num_rows).sum::<usize>(),
            20
        );

        // 3. Skewed build rows: 400 tiny 4-byte rows (keys 1000..1400) + 120 huge 32 KiB rows
        //    (keys 0..120). Table-wide average is ~7.4 KiB/row (initial batch ~135 rows),
        //    while probe matches only the 32 KiB rows. Batch 0 observes 32 KiB/row and must
        //    tighten batch 1+ down to <= ~33 rows (~1 MiB).
        let mut skew_keys: Vec<i64> = (1000..1400).chain(0..120).collect();
        let skew_flags = vec![true; skew_keys.len()];
        let big = "S".repeat(32 * 1024);
        let skew_payloads: Vec<&str> = (0..400)
            .map(|_| "tiny")
            .chain((0..120).map(|_| big.as_str()))
            .collect();
        let build_skew = DataBlock::new_from_columns(vec![
            Int64Type::from_data(std::mem::take(&mut skew_keys)),
            BooleanType::from_data(skew_flags),
            StringType::from_data(skew_payloads),
        ]);
        // Probe 240 rows matching the 32 KiB keys twice (keys 0..120 repeated -> 240 matches).
        let probe_skew_keys: Vec<i64> = (0..240).map(|i| i % 120).collect();
        let probe_skew = DataBlock::new_from_columns(vec![
            Int64Type::from_data(probe_skew_keys),
            BooleanType::from_data(vec![true; 240]),
            StringType::from_data(vec!["p"; 240]),
        ]);
        let skew_desc = make_desc(JoinType::Inner, &probe_skew, &build_skew, false)?;
        let skew_state = Arc::new(BasicHashJoinState::create());
        let mut inner_join = create_memory_join(JoinType::Inner, &settings, skew_desc, skew_state)?;
        let skew_blocks = run_join(inner_join.as_mut(), vec![build_skew], vec![probe_skew])?;

        assert_eq!(
            skew_blocks.iter().map(DataBlock::num_rows).sum::<usize>(),
            240
        );
        assert!(skew_blocks.len() >= 4, "got {} blocks", skew_blocks.len());
        // After batch 0 observes the 32 KiB outliers, batch 1+ must tighten below batch 0's row count
        // and fit within the 1 MiB budget.
        assert!(
            skew_blocks[1].num_rows() < skew_blocks[0].num_rows(),
            "batch 1 ({} rows) did not tighten below batch 0 ({} rows)",
            skew_blocks[1].num_rows(),
            skew_blocks[0].num_rows()
        );
        for blk in &skew_blocks[1..] {
            assert!(
                blk.memory_size() <= MAX_BLOCK_BYTES + 48 * 1024,
                "post-adaptation block has {} bytes ({} rows)",
                blk.memory_size(),
                blk.num_rows()
            );
        }
        Ok(())
    }
}
