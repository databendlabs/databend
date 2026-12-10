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

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::number::Int64Type;
use databend_common_expression::types::number::NumberScalar;
use databend_common_sql::plans::JoinType;
use databend_query::physical_plans::ConstantTableScan;
use databend_query::physical_plans::HashJoin;
use databend_query::physical_plans::PhysicalPlan;
use databend_query::physical_plans::PhysicalPlanMeta;
use databend_query::pipelines::PipelineBuilder;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelinePullingExecutor;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextSpillProgress;
use databend_query::test_kits::TestFixture;

const MAX_BLOCK_BYTES: usize = 1024 * 1024;

fn scan(block: DataBlock, prefix: &str) -> PhysicalPlan {
    let fields = block
        .columns()
        .iter()
        .enumerate()
        .map(|(i, entry)| DataField::new(&format!("{prefix}{i}"), entry.data_type()))
        .collect();
    PhysicalPlan::new(ConstantTableScan {
        meta: PhysicalPlanMeta::new("ConstantTableScan"),
        values: block
            .columns()
            .iter()
            .map(|entry| entry.to_column())
            .collect(),
        num_rows: block.num_rows(),
        output_schema: Arc::new(DataSchema::new(fields)),
    })
}

fn wide_kv_block(keys: std::ops::Range<i64>, ch: char, payload_bytes: usize) -> DataBlock {
    let ks: Vec<i64> = keys.collect();
    let payload = ch.to_string().repeat(payload_bytes);
    let strs: Vec<&str> = vec![payload.as_str(); ks.len()];
    DataBlock::new_from_columns(vec![Int64Type::from_data(ks), StringType::from_data(strs)])
}

fn build_equi_hash_join(join_type: JoinType, probe: DataBlock, build: DataBlock) -> HashJoin {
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
        if matches!(join_type, JoinType::RightSemi | JoinType::RightAnti) {
            BTreeSet::new()
        } else {
            (0..probe.num_columns()).collect()
        };
    let build_projections: BTreeSet<usize> =
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            BTreeSet::new()
        } else {
            (0..build.num_columns()).collect()
        };

    let probe_plan = scan(probe, "p");
    let build_plan = scan(build, "b");
    let p_schema = probe_plan.output_schema().unwrap();
    let b_schema = build_plan.output_schema().unwrap();

    let fields: Vec<DataField> = match join_type {
        JoinType::Inner => p_schema
            .fields()
            .iter()
            .chain(b_schema.fields().iter())
            .cloned()
            .collect(),
        JoinType::Left => p_schema
            .fields()
            .iter()
            .cloned()
            .chain(
                b_schema
                    .fields()
                    .iter()
                    .map(|f| DataField::new(f.name(), f.data_type().wrap_nullable())),
            )
            .collect(),
        JoinType::Right => p_schema
            .fields()
            .iter()
            .map(|f| DataField::new(f.name(), f.data_type().wrap_nullable()))
            .chain(b_schema.fields().iter().cloned())
            .collect(),
        JoinType::LeftSemi | JoinType::LeftAnti => p_schema.fields().clone(),
        JoinType::RightSemi | JoinType::RightAnti => b_schema.fields().clone(),
        _ => unreachable!(),
    };

    HashJoin {
        meta: PhysicalPlanMeta::new("HashJoin"),
        projections: (0..fields.len()).collect(),
        probe_projections,
        build_projections,
        probe: probe_plan,
        build: build_plan,
        probe_keys: vec![
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: probe_key_ty,
                display_name: "p0".into(),
            })
            .as_remote_expr(),
        ],
        build_keys: vec![
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: build_key_ty,
                display_name: "b0".into(),
            })
            .as_remote_expr(),
        ],
        is_null_equal: vec![false],
        non_equi_conditions: vec![],
        join_type,
        marker_index: None,
        from_correlated_subquery: false,
        probe_to_build: vec![],
        output_schema: Arc::new(DataSchema::new(fields)),
        stat_info: None,
        single_to_inner: None,
        build_side_cache_info: None,
        runtime_filter: Default::default(),
        broadcast_id: None,
        broadcast_right_sync_id: None,
        broadcast_row_id_offset: None,
    }
}

async fn execute_hash_join(
    fixture: &TestFixture,
    join: HashJoin,
    spill: bool,
) -> anyhow::Result<Vec<DataBlock>> {
    fixture
        .default_session()
        .get_settings()
        .set_max_threads(2)?;
    let ctx = fixture.new_query_ctx().await?;
    let settings = ctx.get_settings();
    settings.set_setting("max_block_size".into(), "65536".into())?;
    settings.set_setting("max_block_bytes".into(), MAX_BLOCK_BYTES.to_string())?;
    settings.set_setting("force_join_data_spill".into(), u8::from(spill).to_string())?;
    settings.set_setting("enable_experimental_new_join".into(), "1".into())?;

    let mut plan = PhysicalPlan::new(join);
    plan.adjust_plan_id(&mut 0);
    let mut pipelines = PipelineBuilder::create(ctx.get_function_context()?, settings, ctx.clone())
        .finalize(&plan)?;
    let display = pipelines.main_pipeline.display_indent().to_string();
    assert!(display.contains("TransformHashJoin"), "{display}");

    pipelines.set_max_threads(2);
    let mut executor = PipelinePullingExecutor::from_pipelines(
        pipelines,
        ExecutorSettings::try_create(ctx.clone())?,
    )?;
    ctx.set_executor(executor.get_inner())?;
    executor.start();

    let blocks = tokio::time::timeout(Duration::from_secs(60), async {
        let mut blocks = Vec::new();
        while let Some(block) = executor.pull_data().await? {
            block.check_valid()?;
            if !block.is_empty() {
                blocks.push(block);
            }
        }
        Ok::<_, databend_common_exception::ErrorCode>(blocks)
    })
    .await??;

    if spill {
        let progress = ctx.get_join_spill_progress().get_values();
        assert!(progress.rows > 0, "expected Grace hash join spill rows");
        assert!(progress.bytes > 0, "expected Grace hash join spill bytes");
    }
    Ok(blocks)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_transform_hash_join_bounds_blocks_across_memory_and_grace_restore()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    // 240 rows/side x 16 KiB payload (~32 KiB combined) -> ~3.8-7.6 MiB total output.
    // Even across 16 Grace partitions (~15 rows/partition on average, plus a skewed key cluster
    // landing in the same partition), no single emitted DataBlock may exceed the 1 MiB budget.
    let probe = wide_kv_block(0..240, 'P', 16 * 1024);
    let build = wide_kv_block(60..300, 'B', 16 * 1024);
    let max_allowed_block_bytes = MAX_BLOCK_BYTES + 64 * 1024;

    for spill in [false, true] {
        for (join_type, key_col, expected_keys) in [
            (JoinType::Inner, 0usize, (60..240).collect::<Vec<i64>>()),
            (JoinType::Left, 0, (0..240).collect()),
            (JoinType::Right, 2, (60..300).collect()),
            (JoinType::LeftSemi, 0, (60..240).collect()),
            (JoinType::RightSemi, 0, (60..240).collect()),
            (JoinType::RightAnti, 0, (240..300).collect()),
        ] {
            let join = build_equi_hash_join(join_type, probe.clone(), build.clone());
            let blocks = execute_hash_join(&fixture, join, spill).await?;

            if !spill {
                // In single-table memory mode, multi-megabyte outputs must split into multiple blocks.
                let total_bytes: usize = blocks.iter().map(DataBlock::memory_size).sum();
                if total_bytes > max_allowed_block_bytes {
                    assert!(
                        blocks.len() >= 2,
                        "spill={spill} {join_type:?} did not split {total_bytes} bytes"
                    );
                }
            }

            for (i, blk) in blocks.iter().enumerate() {
                assert!(
                    blk.memory_size() <= max_allowed_block_bytes,
                    "spill={spill} {join_type:?} block #{i} ({} rows) has {} bytes > {max_allowed_block_bytes}",
                    blk.num_rows(),
                    blk.memory_size()
                );
            }

            let mut actual = Vec::new();
            for blk in &blocks {
                let col = blk.get_by_offset(key_col);
                for row in 0..blk.num_rows() {
                    if let Some(ScalarRef::Number(NumberScalar::Int64(v))) = col.index(row) {
                        actual.push(v);
                    } else {
                        panic!("expected non-null Int64 key in {join_type:?} (spill={spill})");
                    }
                }
            }
            actual.sort_unstable();
            assert_eq!(actual, expected_keys, "spill={spill} {join_type:?}");
        }
    }

    // Dedicated Grace Restore single-partition stress: 160 build rows and 160 probe rows all sharing
    // the SAME join key (key = 42, 16 KiB/row, 160 rows when unique or 160x1 = 160 matched rows
    // all landing in the exact SAME Grace partition!). Even inside one Grace partition during
    // RestoreProbe and RestoreProbeFinal, output blocks must split by max_block_bytes.
    let single_part_probe = DataBlock::new_from_columns(vec![
        Int64Type::from_data(vec![42i64; 1]),
        StringType::from_data(vec!["P".repeat(16 * 1024).as_str(); 1]),
    ]);
    let build_payload = "B".repeat(16 * 1024);
    let mut same_part_build_keys = vec![42i64; 120];
    // Add 120 unmatched rows that also hash to the same key=99 partition? No — 120 duplicate keys=99
    // all land in ONE Grace partition so RestoreProbeFinal of that single partition has 120 * 16 KiB = 1.92 MiB > 1 MiB!
    same_part_build_keys.extend(std::iter::repeat_n(99i64, 120));
    let single_part_build = DataBlock::new_from_columns(vec![
        Int64Type::from_data(same_part_build_keys),
        StringType::from_data(vec![build_payload.as_str(); 240]),
    ]);
    let join = build_equi_hash_join(JoinType::Right, single_part_probe, single_part_build);
    let blocks = execute_hash_join(&fixture, join, true).await?;
    assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 240);
    // 120 matched (key=42, ~3.84 MiB) -> >= 4 RestoreProbe blocks;
    // 120 unmatched (key=99, ~1.92 MiB) -> >= 2 RestoreProbeFinal blocks!
    assert!(
        blocks.len() >= 6,
        "expected Grace RestoreProbe + RestoreProbeFinal to split single-partition output into >= 6 blocks, got {}",
        blocks.len()
    );
    for (i, blk) in blocks.iter().enumerate() {
        assert!(
            blk.memory_size() <= max_allowed_block_bytes,
            "Grace single-partition block #{i} ({} rows) has {} bytes > {max_allowed_block_bytes}",
            blk.num_rows(),
            blk.memory_size()
        );
    }

    Ok(())
}
