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

use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::encoded::DictColumn;
use databend_common_expression::types::encoded::EncodedColumn;
use databend_common_expression::types::encoded::NarrowBuffer;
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
use databend_query::pipelines::processors::HashJoinDesc;
use databend_query::pipelines::processors::transforms::HashJoinFactory;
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

fn build_hash_join(
    join_type: JoinType,
    probe: DataBlock,
    build: DataBlock,
    with_predicate: bool,
) -> HashJoin {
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
            (0..probe.num_columns()).collect()
        };
    let build_projections: BTreeSet<usize> =
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) && !with_predicate {
            BTreeSet::new()
        } else {
            (0..build.num_columns()).collect()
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
        non_equi_conditions,
        join_type,
        marker_index: None,
        from_correlated_subquery: false,
        mark_nulls_from_key: false,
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
    threads: u64,
) -> anyhow::Result<Vec<DataBlock>> {
    fixture
        .default_session()
        .get_settings()
        .set_max_threads(threads)?;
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

    pipelines.set_max_threads(threads as usize);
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

fn extract_i64_col(blocks: &[DataBlock], col_idx: usize) -> Vec<Option<i64>> {
    let mut vals = Vec::new();
    for blk in blocks {
        let col = blk.get_by_offset(col_idx);
        for row in 0..blk.num_rows() {
            match col.index(row) {
                None | Some(ScalarRef::Null) => vals.push(None),
                Some(ScalarRef::Number(NumberScalar::Int64(v))) => vals.push(Some(v)),
                other => panic!("unexpected scalar: {other:?}"),
            }
        }
    }
    vals
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_all_join_modes_bound_blocks_across_memory_and_grace_restore() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    // 160 rows/side x 16 KiB payload (~32 KiB combined) -> ~2-5 MiB total output,
    // which must split into <= ~1 MiB batches even with max_block_size = 65536.
    let probe = wide_block(0..160, 'P', 16 * 1024);
    let build = wide_block(40..200, 'B', 16 * 1024);
    let max_allowed_block_bytes = MAX_BLOCK_BYTES + 64 * 1024;

    for spill in [false, true] {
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
                let join = build_hash_join(join_type, probe.clone(), build.clone(), with_pred);
                let blocks = execute_hash_join(&fixture, join, spill, 2).await?;

                if !spill {
                    let total_bytes: usize = blocks.iter().map(DataBlock::memory_size).sum();
                    if total_bytes > max_allowed_block_bytes {
                        assert!(
                            blocks.len() >= 2,
                            "spill={spill} {join_type:?} (pred={with_pred}) did not split {total_bytes} bytes"
                        );
                    }
                }
                for (i, blk) in blocks.iter().enumerate() {
                    assert!(
                        blk.memory_size() <= max_allowed_block_bytes,
                        "spill={spill} {join_type:?} (pred={with_pred}) block #{i} ({} rows) has {} bytes > {max_allowed_block_bytes}",
                        blk.num_rows(),
                        blk.memory_size()
                    );
                }

                let key_col = if join_type == JoinType::Right { 3 } else { 0 };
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
                assert_eq!(
                    actual, expected,
                    "spill={spill} {join_type:?} (pred={with_pred})"
                );

                if join_type == JoinType::Left {
                    let non_null = extract_i64_col(&blocks, 3).into_iter().flatten().count();
                    assert_eq!(non_null, if with_pred { 60 } else { 120 });
                } else if join_type == JoinType::Right {
                    let non_null = extract_i64_col(&blocks, 0).into_iter().flatten().count();
                    assert_eq!(non_null, if with_pred { 60 } else { 120 });
                }
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_left_unmatched_tail_skewed_rows_and_single_grace_partition() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let max_allowed = MAX_BLOCK_BYTES + 64 * 1024;

    // 1. 100%-unmatched wide LEFT JOIN tail must also split by max_block_bytes.
    let probe_unmatched = wide_block(0..160, 'U', 16 * 1024);
    let build_disjoint = wide_block(1000..1010, 'B', 16 * 1024);
    for with_pred in [false, true] {
        let join = build_hash_join(
            JoinType::Left,
            probe_unmatched.clone(),
            build_disjoint.clone(),
            with_pred,
        );
        let blocks = execute_hash_join(&fixture, join, false, 1).await?;
        assert!(blocks.len() >= 3, "got {} blocks", blocks.len());
        assert!(blocks.iter().all(|b| b.memory_size() <= max_allowed));
        assert!(extract_i64_col(&blocks, 3).into_iter().all(|v| v.is_none()));
    }

    // 1b. Empty-build wide LEFT and LEFT ANTI must slice oversized probe blocks instead of
    //     forwarding one whole block.
    let empty_build = wide_block(0..0, 'E', 16);
    for jt in [JoinType::Left, JoinType::LeftAnti] {
        let blocks = execute_hash_join(
            &fixture,
            build_hash_join(jt, probe_unmatched.clone(), empty_build.clone(), false),
            false,
            1,
        )
        .await?;
        assert!(
            blocks.len() >= 3,
            "{jt:?} empty-build got {} blocks",
            blocks.len()
        );
        assert!(blocks.iter().all(|b| b.memory_size() <= max_allowed));
        assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 160);
    }

    // 2. Skewed build rows: 400 tiny 4-byte rows + 120 huge 32 KiB rows.
    //    Probe input #1 matches only the huge rows: block 0 is sized from the build average,
    //    then `observe` tightens the rest of that input.
    //    Probe input #2 matches only the tiny rows: it must not inherit input #1's wide feedback
    //    and stays at the build-average batch size (~137 rows at 1 MiB).
    let big = "S".repeat(32 * 1024);
    let skew_payloads: Vec<&str> = (0..400)
        .map(|_| "tiny")
        .chain((0..120).map(|_| big.as_str()))
        .collect();
    let build_skew = DataBlock::new_from_columns(vec![
        Int64Type::from_data((1000..1400).chain(0..120).collect::<Vec<i64>>()),
        BooleanType::from_data(vec![true; 520]),
        StringType::from_data(skew_payloads),
    ]);
    let probe_skew = DataBlock::new_from_columns(vec![
        Int64Type::from_data((0..240).map(|i| i % 120).collect::<Vec<i64>>()),
        BooleanType::from_data(vec![true; 240]),
        StringType::from_data(vec!["p"; 240]),
    ]);
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings()
        .set_setting("max_block_size".into(), "65536".into())?;
    ctx.get_settings()
        .set_setting("max_block_bytes".into(), MAX_BLOCK_BYTES.to_string())?;
    let hj_plan = build_hash_join(
        JoinType::Inner,
        probe_skew.clone(),
        build_skew.clone(),
        false,
    );
    let desc = Arc::new(HashJoinDesc::create(&hj_plan)?);
    let method =
        DataBlock::choose_hash_method_with_types(&[DataType::Number(NumberDataType::Int64)])?;
    let factory = HashJoinFactory::create(ctx.clone(), ctx.get_function_context()?, method, desc);
    let mut skew_join =
        factory.create_hash_join(JoinType::Inner, factory.create_level_states(0)?)?;
    skew_join.add_block(Some(build_skew))?;
    skew_join.add_block(None)?;
    while skew_join.final_build()?.is_some() {}

    let mut first_input_blocks = Vec::new();
    {
        let mut s1 = skew_join.probe_block(probe_skew.clone())?;
        while let Some(b) = s1.next()? {
            first_input_blocks.push(b);
        }
    }
    assert_eq!(
        first_input_blocks
            .iter()
            .map(DataBlock::num_rows)
            .sum::<usize>(),
        240
    );
    assert!(first_input_blocks.len() >= 4);
    assert!(first_input_blocks[1].num_rows() < first_input_blocks[0].num_rows());
    assert!(
        first_input_blocks[1..]
            .iter()
            .all(|b| b.memory_size() <= max_allowed)
    );

    let probe_narrow = DataBlock::new_from_columns(vec![
        Int64Type::from_data((1000..1400).collect::<Vec<i64>>()),
        BooleanType::from_data(vec![true; 400]),
        StringType::from_data(vec!["p"; 400]),
    ]);
    let mut second_input_blocks = Vec::new();
    {
        let mut s2 = skew_join.probe_block(probe_narrow)?;
        while let Some(b) = s2.next()? {
            second_input_blocks.push(b);
        }
    }
    assert_eq!(
        second_input_blocks
            .iter()
            .map(DataBlock::num_rows)
            .sum::<usize>(),
        400
    );
    assert!(
        second_input_blocks.len() <= 4,
        "narrow probe input inherited wide feedback: {:?}",
        second_input_blocks
            .iter()
            .map(DataBlock::num_rows)
            .collect::<Vec<_>>()
    );
    assert!(
        second_input_blocks
            .iter()
            .all(|b| b.memory_size() <= max_allowed)
    );

    // 3. Single Grace partition stress: 120 matched rows (key=42) + 120 unmatched rows (key=99)
    //    all land in their single respective Grace partitions, exercising multi-block splitting
    //    inside both RestoreProbe and RestoreProbeFinal of one partition.
    let single_probe = DataBlock::new_from_columns(vec![
        Int64Type::from_data(vec![42i64; 1]),
        BooleanType::from_data(vec![true; 1]),
        StringType::from_data(vec!["P".repeat(16 * 1024).as_str(); 1]),
    ]);
    let b_str = "B".repeat(16 * 1024);
    let single_build = DataBlock::new_from_columns(vec![
        Int64Type::from_data(
            std::iter::repeat_n(42i64, 120)
                .chain(std::iter::repeat_n(99i64, 120))
                .collect::<Vec<_>>(),
        ),
        BooleanType::from_data(vec![true; 240]),
        StringType::from_data(vec![b_str.as_str(); 240]),
    ]);
    let grace_blocks = execute_hash_join(
        &fixture,
        build_hash_join(JoinType::Right, single_probe, single_build, false),
        true,
        2,
    )
    .await?;
    assert_eq!(
        grace_blocks.iter().map(DataBlock::num_rows).sum::<usize>(),
        240
    );
    assert!(grace_blocks.len() >= 6, "got {} blocks", grace_blocks.len());
    assert!(grace_blocks.iter().all(|b| b.memory_size() <= max_allowed));

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shared_dictionary_exceeding_max_block_bytes_does_not_collapse_batches()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    // Build carries a DictColumn whose shared dictionary is 2 MiB (> 1 MiB max_block_bytes),
    // referenced by 500 rows (250 matched + 250 unmatched in RIGHT JOIN). Because `take_column_vec`
    // shares the dictionary across output blocks without copying it, neither `probe_block` nor
    // `final_probe` may degenerate into 1-row blocks.
    let dict_vals: Vec<String> = (0..128)
        .map(|i| format!("{i:04}{}", "D".repeat(16 * 1024 - 4)))
        .collect();
    let values_col =
        StringType::from_data(dict_vals.iter().map(String::as_str).collect::<Vec<_>>());
    let keys = NarrowBuffer::pack((0..500usize).map(|i| (i % 128) as u64), 127);
    let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
        keys, values_col,
    ))));
    let build = DataBlock::new(
        vec![
            BlockEntry::Column(Int64Type::from_data((0..500i64).collect::<Vec<_>>())),
            BlockEntry::Column(BooleanType::from_data(vec![true; 500])),
            BlockEntry::Column(dict_col),
        ],
        500,
    );
    let probe = DataBlock::new_from_columns(vec![
        Int64Type::from_data((0..250i64).collect::<Vec<_>>()),
        BooleanType::from_data(vec![true; 250]),
        StringType::from_data(vec!["p"; 250]),
    ]);

    let join = build_hash_join(JoinType::Right, probe, build, false);
    let blocks = execute_hash_join(&fixture, join, false, 1).await?;

    assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 500);
    // 1 block from probe_block (250 matched rows) + 1 block from final_probe (250 unmatched rows),
    // NOT hundreds of 1-row blocks.
    assert_eq!(
        blocks.len(),
        2,
        "shared dictionary caused batch collapse into {} blocks",
        blocks.len()
    );

    // Wide constant BINARY probe payload in RIGHT JOIN must remain `BlockEntry::Const` when wrapped
    // nullable (`wrap_nullable_block`), rather than expanding to `payload_len * matched_rows`.
    let probe_const_bin = DataBlock::new(
        vec![
            BlockEntry::Column(Int64Type::from_data((0..200i64).collect::<Vec<_>>())),
            BlockEntry::Column(BooleanType::from_data(vec![true; 200])),
            BlockEntry::new_const_column(
                DataType::Binary,
                Scalar::Binary(vec![b'X'; 64 * 1024]),
                200,
            ),
        ],
        200,
    );
    let build_small = wide_block(0..200, 'B', 16);
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings()
        .set_setting("max_block_size".into(), "65536".into())?;
    ctx.get_settings()
        .set_setting("max_block_bytes".into(), MAX_BLOCK_BYTES.to_string())?;
    let right_plan = build_hash_join(
        JoinType::Right,
        probe_const_bin.clone(),
        build_small.clone(),
        false,
    );
    let right_desc = Arc::new(HashJoinDesc::create(&right_plan)?);
    let right_method =
        DataBlock::choose_hash_method_with_types(&[DataType::Number(NumberDataType::Int64)])?;
    let right_factory = HashJoinFactory::create(
        ctx.clone(),
        ctx.get_function_context()?,
        right_method,
        right_desc,
    );
    let mut right_join =
        right_factory.create_hash_join(JoinType::Right, right_factory.create_level_states(0)?)?;
    right_join.add_block(Some(build_small))?;
    right_join.add_block(None)?;
    while right_join.final_build()?.is_some() {}

    let mut const_out = Vec::new();
    {
        let mut s = right_join.probe_block(probe_const_bin)?;
        while let Some(b) = s.next()? {
            const_out.push(b);
        }
    }
    assert_eq!(const_out.len(), 1);
    assert_eq!(const_out[0].num_rows(), 200);
    assert!(
        const_out[0].get_by_offset(2).is_const(),
        "RIGHT JOIN expanded Const BINARY probe payload into full column"
    );
    assert!(
        const_out[0].memory_size() < 128 * 1024,
        "expanded Const BINARY allocated {} bytes",
        const_out[0].memory_size()
    );
    Ok(())
}
