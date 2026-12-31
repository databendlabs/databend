//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_base::base::tokio;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::runtime_filter_info::RuntimeFilterBloom;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterInfo;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_catalog::sbbf::Sbbf;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::hash_util::hash_by_method_for_bloom;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::io::DataItem;
use databend_common_storages_fuse::io::WriteSettings;
use databend_common_storages_fuse::io::serialize_block;
use databend_common_storages_fuse::operations::BlockScanStats;
use databend_common_storages_fuse::operations::ReadState;
use databend_common_storages_fuse::operations::ReadStateOutput;
use databend_common_storages_fuse::operations::RuntimeFilterPredicateRef;
use databend_query::sessions::TableContext;
use databend_query::sessions::TableContextRuntimeFilter;
use databend_query::test_kits::TestFixture;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::Compression;
use opendal::Buffer;

#[tokio::test(flavor = "multi_thread")]
async fn test_prewhere() -> Result<()> {
    run_prewhere_test_with_threshold(50, false).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prewhere_without_row_selection_pushdown() -> Result<()> {
    run_prewhere_test_with_threshold(10, false).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prewhere_with_single_reader() -> Result<()> {
    run_prewhere_test_with_threshold(0, true).await
}

// Finish filtering the deciding batch, then skip subsequent low-yield applies.
#[tokio::test(flavor = "multi_thread")]
async fn test_low_yield_bloom_skips_second_probe_block() -> Result<()> {
    // Keep the fixture alive until its context and readers have been dropped.
    let PrewhereTestSetup {
        _fixture,
        ctx,
        block_reader,
        scan_id,
        ..
    } = prepare_prewhere_data().await?;
    let _ = _fixture;
    let mut state = ReadState::create(ctx, scan_id, None, false, block_reader)?;
    state.runtime_filters.truncate(1);
    let filter = &mut state.runtime_filters[0];
    filter.kind = RuntimeFilterPredicateRef::Bloom {
        probe_expr: Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: "probe".into(),
        }),
        filter: Arc::new(create_bloom_filter(Int32Type::from_data(vec![1]))),
    };
    let stats = filter.stats.clone();

    // Just two distinct values in one repeated primitive column, no large
    // business fixture or SQL. This reaches the production minimum sample
    // using only APIs already present on the parent revision.
    let mut values = vec![1; 1_000_000];
    values[0] = 2;
    let block = DataBlock::new_from_columns(vec![Int32Type::from_data(values)]);
    let bitmap = state.runtime_filter(&block, block.num_rows())?.unwrap();
    assert_eq!(bitmap.null_count(), 1); // Current batch still filters.
    assert_eq!(stats.snapshot().bloom_rows_filtered, 1);
    assert!(state.runtime_filter(&block, block.num_rows())?.is_none());
    assert_eq!(stats.snapshot().bloom_rows_filtered, 1);
    Ok(())
}

// A small sample isolates skip/bitmap behavior from the production threshold.
// The second filter remains active after the first one is disabled.
#[tokio::test(flavor = "multi_thread")]
async fn test_adaptive_bloom_keeps_current_bitmap_and_other_filter() -> Result<()> {
    // Match the existing prewhere tests' fixture/context destruction order.
    let PrewhereTestSetup {
        _fixture,
        ctx,
        block_reader,
        scan_id,
        ..
    } = prepare_prewhere_data().await?;
    let _ = _fixture;
    let mut state = ReadState::create(ctx, scan_id, None, false, block_reader)?;
    for (filter, value) in state.runtime_filters.iter_mut().zip([1, 2]) {
        filter.kind = RuntimeFilterPredicateRef::Bloom {
            probe_expr: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Number(NumberDataType::Int32),
                display_name: "probe".into(),
            }),
            filter: Arc::new(create_bloom_filter(Int32Type::from_data(vec![value]))),
        };
        filter.sample_rows = 100;
    }
    let low = state.runtime_filters[0].stats.clone();
    let high = state.runtime_filters[1].stats.clone();
    let mut values = vec![1; 100];
    values[0] = 2;
    let block = DataBlock::new_from_columns(vec![Int32Type::from_data(values)]);
    // The low-yield filter still rejects row 0 in its deciding batch. The
    // high-yield filter rejects every other row: their AND must reject all.
    let bitmap = state.runtime_filter(&block, block.num_rows())?.unwrap();
    assert_eq!(bitmap.null_count(), 100);
    assert!(low.bloom_disabled());
    assert!(!high.bloom_disabled());
    let bitmap = state.runtime_filter(&block, block.num_rows())?.unwrap();
    assert_eq!(bitmap.null_count(), 99);
    assert_eq!(low.snapshot().bloom_rows_checked, 100);
    assert_eq!(low.snapshot().bloom_rows_filtered, 1);
    assert_eq!(high.snapshot().bloom_rows_checked, 200);
    assert_eq!(high.snapshot().bloom_rows_filtered, 198);
    Ok(())
}

async fn run_prewhere_test_with_threshold(
    selectivity_threshold: u64,
    expect_single_reader: bool,
) -> Result<()> {
    let PrewhereTestSetup {
        _fixture,
        ctx,
        prewhere_info,
        block_reader,
        column_chunks,
        part,
        num_rows,
        scan_id,
        runtime_filter_stats,
    } = prepare_prewhere_data().await?;
    let _ = _fixture;

    ctx.get_settings().set_setting(
        "prewhere_selectivity_threshold".to_string(),
        selectivity_threshold.to_string(),
    )?;

    // Create ReadState which combines prewhere and runtime filter logic
    let mut read_state = ReadState::create(
        ctx.clone(),
        scan_id,
        Some(&prewhere_info),
        false,
        block_reader.clone(),
    )?;
    assert_eq!(read_state.use_single_prewhere_reader, expect_single_reader);
    if !expect_single_reader {
        // x, y and z are decoded once in early, despite being output and y also being
        // probed by a Bloom filter. Only the second Bloom filter needs a newly decoded column.
        let late_fields = read_state.pre_reader.data_fields();
        assert_eq!(late_fields.len(), 1);
        assert_eq!(late_fields[0].name(), "d");
    }

    // Use the new unified API that handles all states internally
    let ReadStateOutput {
        block: data_block,
        bitmap_selection,
        scan_stats,
    } = read_state.deserialize_and_filter(column_chunks.clone(), &part, false, None, false)?;

    // Scan statistics describe the whole block that was read and decoded,
    // not the single row left after prewhere and runtime filters. All five
    // Int32 columns are projected, so the block is 5 rows * 5 * 4 bytes.
    assert_eq!(scan_stats, BlockScanStats {
        rows: num_rows,
        bytes: num_rows * 5 * std::mem::size_of::<i32>(),
    });

    // Static prewhere leaves one row, and both Bloom filters match it. A zero
    // filtered-row count proves Bloom was not evaluated on the four rows that
    // prewhere had already rejected.
    for stats in runtime_filter_stats {
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.bloom_rows_filtered, 0);
        assert_eq!(snapshot.bloom_rows_checked, 1);
    }

    // Verify the final data_block (all columns in order: x, y, z, d, e)
    // The new API internally handles all filter stages (prewhere + runtime filters)
    {
        assert_eq!(data_block.num_rows(), 1); // Only 1 row should pass all filters
        assert_eq!(data_block.num_columns(), 5); // All 5 columns

        // Verify column order matches src_schema: x, y, z, d, e
        let col_x: Vec<i32> =
            Int32Type::try_downcast_column(&data_block.get_by_offset(0).to_column())
                .unwrap()
                .iter()
                .copied()
                .collect();
        assert_eq!(col_x, vec![3]);

        let col_y: Vec<i32> =
            Int32Type::try_downcast_column(&data_block.get_by_offset(1).to_column())
                .unwrap()
                .iter()
                .copied()
                .collect();
        assert_eq!(col_y, vec![30]);

        let col_z: Vec<i32> =
            Int32Type::try_downcast_column(&data_block.get_by_offset(2).to_column())
                .unwrap()
                .iter()
                .copied()
                .collect();
        assert_eq!(col_z, vec![300]);

        let col_d: Vec<i32> =
            Int32Type::try_downcast_column(&data_block.get_by_offset(3).to_column())
                .unwrap()
                .iter()
                .copied()
                .collect();
        assert_eq!(col_d, vec![3000]);

        let col_e: Vec<i32> =
            Int32Type::try_downcast_column(&data_block.get_by_offset(4).to_column())
                .unwrap()
                .iter()
                .copied()
                .collect();
        assert_eq!(col_e, vec![7]);
    }

    // Verify the bitmap_selection is present and has the correct format
    {
        assert!(bitmap_selection.is_some());
        let bitmap = bitmap_selection.unwrap();
        // Row 2 (x=3, y=30, z=300, d=3000) should be the only one selected
        // Bitmap should reflect the filtering result
        assert_eq!(bitmap.len(), num_rows);
        assert_eq!(bitmap.null_count(), num_rows - 1); // 4 out of 5 rows filtered out
    }

    Ok(())
}

fn create_bloom_filter(column: Column) -> Sbbf {
    let data_type = column.data_type();
    let num_rows = column.len();
    let method =
        DataBlock::choose_hash_method_with_types(std::slice::from_ref(&data_type)).unwrap();
    let entries = &[column.into()];
    let group_columns = entries.into();
    let mut hashes = Vec::with_capacity(num_rows);
    hash_by_method_for_bloom(&method, group_columns, num_rows, &mut hashes).unwrap();

    let mut filter = Sbbf::new_with_ndv_fpp(num_rows as u64, 0.01).unwrap();
    filter.insert_hash_batch(&hashes);
    filter
}

struct PrewhereTestSetup {
    _fixture: TestFixture,
    ctx: Arc<dyn TableContext>,
    prewhere_info: PrewhereInfo,
    block_reader: Arc<BlockReader>,
    column_chunks: HashMap<ColumnId, DataItem<'static>>,
    part: FuseBlockPartInfo,
    num_rows: usize,
    scan_id: usize,
    runtime_filter_stats: Vec<Arc<RuntimeFilterStats>>,
}

async fn prepare_prewhere_data() -> Result<PrewhereTestSetup> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    // Create schema: x, y, z (prewhere), d-e (remain)
    let schema: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("x", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("y", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("z", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("d", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("e", TableDataType::Number(NumberDataType::Int32)),
    ]));

    // Create test data
    let values_x: Vec<i32> = vec![1, 2, 3, 4, 5];
    let values_y: Vec<i32> = vec![10, 20, 30, 40, 50];
    let values_z: Vec<i32> = vec![100, 200, 300, 400, 500];
    let values_d: Vec<i32> = vec![1000, 2000, 3000, 4000, 5000];
    let values_e: Vec<i32> = vec![7, 7, 7, 7, 7];
    let num_rows = values_x.len();

    // Create and serialize DataBlock
    let block = DataBlock::new_from_columns(vec![
        Int32Type::from_data(values_x.clone()),
        Int32Type::from_data(values_y.clone()),
        Int32Type::from_data(values_z.clone()),
        Int32Type::from_data(values_d.clone()),
        Int32Type::from_data(values_e.clone()),
    ]);

    let write_settings = WriteSettings::default();
    let compression: Compression = write_settings.table_compression.into();
    let (column_metas, buf) = serialize_block(&write_settings, &schema, block)?;
    let parquet_bytes = buf.to_bytes();

    // Create operator (memory-based for testing)
    let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;

    // Build filter expression: z == 300 AND x > 2 AND y < 40
    let col_x_expr: Expr<String> = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "x".to_string(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "x".to_string(),
    });
    let col_y_expr: Expr<String> = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "y".to_string(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "y".to_string(),
    });
    let col_z_expr: Expr<String> = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "z".to_string(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "z".to_string(),
    });

    let const_2_expr: Expr<String> = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Number(NumberScalar::Int32(2)),
        data_type: DataType::Number(NumberDataType::Int32),
    });
    let const_40_expr: Expr<String> = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Number(NumberScalar::Int32(40)),
        data_type: DataType::Number(NumberDataType::Int32),
    });
    let const_300_expr: Expr<String> = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Number(NumberScalar::Int32(300)),
        data_type: DataType::Number(NumberDataType::Int32),
    });

    let filter_x = check_function(
        None,
        "gt",
        &[],
        vec![col_x_expr, const_2_expr],
        &BUILTIN_FUNCTIONS,
    )?;
    let filter_y = check_function(
        None,
        "lt",
        &[],
        vec![col_y_expr, const_40_expr],
        &BUILTIN_FUNCTIONS,
    )?;
    let filter_z = check_function(
        None,
        "eq",
        &[],
        vec![col_z_expr, const_300_expr],
        &BUILTIN_FUNCTIONS,
    )?;

    let filter_zy = check_function(
        None,
        "and_filters",
        &[],
        vec![filter_z, filter_y],
        &BUILTIN_FUNCTIONS,
    )?;
    let filter_expr = check_function(
        None,
        "and_filters",
        &[],
        vec![filter_zy, filter_x],
        &BUILTIN_FUNCTIONS,
    )?;

    // Create PrewhereInfo
    let prewhere_info = PrewhereInfo {
        output_columns: Projection::Columns(vec![0, 1, 2, 3, 4]),
        prewhere_columns: Projection::Columns(vec![2, 0, 1]),
        remain_columns: Projection::Columns(vec![3, 4]),
        filter: filter_expr.as_remote_expr(),
        virtual_column_ids: None,
    };

    let block_reader = BlockReader::create(
        ctx.clone(),
        Default::default(),
        operator.clone(),
        schema.clone(),
        prewhere_info.output_columns.clone(),
        CachePolicy::READ_ONLY,
    )?;

    // Extract column chunks from parquet bytes
    let column_chunks = extract_column_chunks(&parquet_bytes, &column_metas)?;

    // Construct FuseBlockPartInfo for deserialize_and_apply_prewhere
    let part = FuseBlockPartInfo {
        location: "test_block".to_string(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        create_on: None,
        nums_rows: num_rows,
        columns_meta: column_metas.clone(),
        columns_stat: None,
        compression,
        sort_min_max: None,
        block_meta_index: None,
        column_groups: vec![],
    };

    let bloom_y_plus_ten = create_bloom_filter(Int64Type::from_data(vec![40]));
    let bloom_d = create_bloom_filter(Int32Type::from_data(vec![3000]));
    let probe_y = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "y".to_string(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "y".to_string(),
    });
    let ten = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Number(NumberScalar::Int32(10)),
        data_type: DataType::Number(NumberDataType::Int32),
    });
    let probe_y_plus_ten =
        check_function(None, "plus", &[], vec![probe_y, ten], &BUILTIN_FUNCTIONS)?;
    let probe_d = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "d".to_string(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "d".to_string(),
    });

    let scan_id = 999;
    let bloom_y_stats = Arc::new(RuntimeFilterStats::default());
    let bloom_d_stats = Arc::new(RuntimeFilterStats::default());
    let mut filters = HashMap::new();
    filters.insert(scan_id, RuntimeFilterInfo {
        filters: vec![
            RuntimeFilterEntry {
                id: 0,
                probe_expr: probe_y_plus_ten,
                bloom: Some(RuntimeFilterBloom {
                    filter: Arc::new(bloom_y_plus_ten),
                }),
                exact: None,
                inlist: None,
                inlist_value_count: 0,
                min_max: None,
                stats: bloom_y_stats.clone(),
                build_rows: 1,
                build_table_rows: None,
                enabled: true,
            },
            RuntimeFilterEntry {
                id: 1,
                probe_expr: probe_d,
                bloom: Some(RuntimeFilterBloom {
                    filter: Arc::new(bloom_d),
                }),
                exact: None,
                inlist: None,
                inlist_value_count: 0,
                min_max: None,
                stats: bloom_d_stats.clone(),
                build_rows: 1,
                build_table_rows: None,
                enabled: true,
            },
        ],
    });
    ctx.set_runtime_filter(filters);

    Ok(PrewhereTestSetup {
        _fixture: fixture,
        ctx,
        prewhere_info,
        block_reader,
        column_chunks,
        part,
        num_rows,
        scan_id,
        runtime_filter_stats: vec![bloom_y_stats, bloom_d_stats],
    })
}

/// Extract column chunks from parquet bytes based on column metadata.
fn extract_column_chunks(
    parquet_bytes: &bytes::Bytes,
    column_metas: &HashMap<ColumnId, ColumnMeta>,
) -> Result<HashMap<ColumnId, DataItem<'static>>> {
    let mut chunks = HashMap::new();

    for (column_id, meta) in column_metas {
        let (offset, len) = meta.offset_length();
        let data = parquet_bytes.slice(offset as usize..(offset + len) as usize);
        chunks.insert(*column_id, DataItem::RawData(Buffer::from(data)));
    }

    Ok(chunks)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_read_state_composite_exact_and_single_column_bloom_fallback() -> Result<()> {
    use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterExact;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::types::Bitmap;

    struct PairExact;
    impl ExactKeyFilter for PairExact {
        fn filter_columns(&self, c: &[Column], n: usize) -> Result<Bitmap> {
            Ok((0..n)
                .map(|i| {
                    matches!(
                        (c[0].index(i), c[1].index(i)),
                        (
                            Some(ScalarRef::Number(NumberScalar::Int32(20))),
                            Some(ScalarRef::Number(NumberScalar::Int32(200)))
                        )
                    )
                })
                .collect())
        }
    }

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let i32_t = TableDataType::Number(NumberDataType::Int32);
    let schema: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("k1", i32_t.clone()),
        TableField::new("k2", i32_t.clone()),
        TableField::new("v", i32_t),
    ]));
    let blk = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![10, 20, 20]),
        Int32Type::from_data(vec![100, 100, 200]),
        Int32Type::from_data(vec![1, 2, 3]),
    ]);
    let ws = WriteSettings::default();
    let (metas, buf) = serialize_block(&ws, &schema, blk)?;
    let bytes = buf.to_bytes();
    let chunks = extract_column_chunks(&bytes, &metas)?;
    let part = FuseBlockPartInfo {
        location: "composite_rf.parquet".into(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        create_on: None,
        nums_rows: 3,
        columns_meta: metas,
        columns_stat: None,
        compression: ws.table_compression.into(),
        sort_min_max: None,
        block_meta_index: None,
        column_groups: vec![],
    };
    let cref = |n: &str| {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: n.into(),
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: n.into(),
        })
    };
    let (k1, k2) = (cref("k1"), cref("k2"));
    let bloom_k1 = create_bloom_filter(Int32Type::from_data(vec![20]));
    let bloom_k2 = create_bloom_filter(Int32Type::from_data(vec![200]));

    let stats_k1 = Arc::new(RuntimeFilterStats::default());
    let stats_k2 = Arc::new(RuntimeFilterStats::default());
    let rf_k1 = RuntimeFilterEntry {
        id: 10,
        probe_expr: k1.clone(),
        bloom: Some(RuntimeFilterBloom {
            filter: Arc::new(bloom_k1),
        }),
        exact: Some(RuntimeFilterExact {
            probe_exprs: vec![k1, k2.clone()],
            covered_filter_ids: vec![10, 11],
            filter: Arc::new(PairExact),
        }),
        inlist: None,
        inlist_value_count: 0,
        min_max: None,
        stats: stats_k1.clone(),
        build_rows: 1,
        build_table_rows: None,
        enabled: true,
    };
    let rf_k2 = RuntimeFilterEntry {
        id: 11,
        probe_expr: k2,
        bloom: Some(RuntimeFilterBloom {
            filter: Arc::new(bloom_k2),
        }),
        exact: None,
        inlist: None,
        inlist_value_count: 0,
        min_max: None,
        stats: stats_k2.clone(),
        build_rows: 1,
        build_table_rows: None,
        enabled: true,
    };
    ctx.set_runtime_filter(HashMap::from([(202, RuntimeFilterInfo {
        filters: vec![rf_k1, rf_k2],
    })]));

    let op = opendal::Operator::new(opendal::services::Memory::default())?.finish();
    // 1) All columns read -> composite Exact runs (leaves only row 2: (20, 200, 3))
    //    and covered k2 Bloom is suppressed (`stats_k2.bloom_rows_checked == 0`).
    let full_rdr = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op.clone(),
        schema.clone(),
        Projection::Columns(vec![0, 1, 2]),
        CachePolicy::BYPASS,
    )?;
    let mut full_state = ReadState::create(ctx.clone(), 202, None, false, full_rdr)?;
    let res_full = full_state.deserialize_and_filter(chunks.clone(), &part, false, None, false)?;
    assert_eq!(res_full.block.num_rows(), 1);
    assert_eq!(stats_k2.snapshot().bloom_rows_checked, 0);

    // 2) `create_all_true` reading only `[k1, v]` (k2 not in read columns) -> composite Exact
    //    cannot run at preread time and falls back to k1's single-column Bloom (keeps 2 rows with k1=20).
    let partial_rdr = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op,
        schema,
        Projection::Columns(vec![0, 2]),
        CachePolicy::BYPASS,
    )?;
    let mut partial_state = ReadState::create_all_true(ctx, 202, partial_rdr)?;
    let only_k1_v: HashMap<_, _> = chunks
        .into_iter()
        .filter(|(cid, _)| *cid == 0 || *cid == 2)
        .collect();
    let res_partial = partial_state.deserialize_and_filter(only_k1_v, &part, false, None, false)?;
    assert_eq!(res_partial.block.num_rows(), 2);
    Ok(())
}

// Sparse RowSelection pushdown on PLAIN-encoded String columns must compact pinned Parquet page
// buffers instead of retaining the full block's uncompressed string pages.
#[tokio::test(flavor = "multi_thread")]
async fn test_sparse_row_selection_compacts_string_view_buffers() -> Result<()> {
    use databend_common_expression::types::StringType;

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let i32_t = TableDataType::Number(NumberDataType::Int32);
    let schema: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("k", i32_t),
        TableField::new("s", TableDataType::String),
    ]));

    // 20,000 unique ~64-byte strings so Parquet uses PLAIN encoding across multiple data pages.
    let n = 20_000usize;
    let ks: Vec<i32> = (0..n as i32).collect();
    let ss: Vec<String> = (0..n)
        .map(|i| format!("payload_row_{i:06}_abcdefghijklmnopqrstuvwxyz_0123456789"))
        .collect();
    let blk = DataBlock::new_from_columns(vec![
        Int32Type::from_data(ks),
        StringType::from_data(ss.iter().map(String::as_str).collect::<Vec<_>>()),
    ]);
    let full_string_bytes = blk.get_by_offset(1).memory_size();
    let ws = WriteSettings::default();
    let (metas, buf) = serialize_block(&ws, &schema, blk)?;
    let bytes = buf.to_bytes();
    let chunks = extract_column_chunks(&bytes, &metas)?;
    let part = FuseBlockPartInfo {
        location: "sparse_string_gc.parquet".into(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        create_on: None,
        nums_rows: n,
        columns_meta: metas,
        columns_stat: None,
        compression: ws.table_compression.into(),
        sort_min_max: None,
        block_meta_index: None,
        column_groups: vec![],
    };

    // Select 1% of rows evenly scattered across every Parquet data page.
    let prewhere_expr = check_function(
        None,
        "eq",
        &[],
        vec![
            check_function(
                None,
                "modulo",
                &[],
                vec![
                    Expr::ColumnRef(ColumnRef {
                        span: None,
                        id: "k".into(),
                        data_type: DataType::Number(NumberDataType::Int32),
                        display_name: "k".into(),
                    }),
                    Expr::Constant(Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(100)),
                        data_type: DataType::Number(NumberDataType::Int32),
                    }),
                ],
                &BUILTIN_FUNCTIONS,
            )?,
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::Int32(0)),
                data_type: DataType::Number(NumberDataType::Int32),
            }),
        ],
        &BUILTIN_FUNCTIONS,
    )?;
    let prewhere_info = PrewhereInfo {
        output_columns: Projection::Columns(vec![0, 1]),
        prewhere_columns: Projection::Columns(vec![0]),
        remain_columns: Projection::Columns(vec![1]),
        filter: prewhere_expr.as_remote_expr(),
        virtual_column_ids: None,
    };

    let op = opendal::Operator::new(opendal::services::Memory::default())?.finish();
    let reader = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op,
        schema,
        Projection::Columns(vec![0, 1]),
        CachePolicy::BYPASS,
    )?;
    let mut state = ReadState::create(ctx, 0, Some(&prewhere_info), false, reader)?;
    let out = state.deserialize_and_filter(chunks, &part, false, None, false)?;
    assert_eq!(out.block.num_rows(), 200);
    let out_string_bytes = out.block.get_by_offset(1).memory_size();
    assert!(
        out_string_bytes * 5 < full_string_bytes,
        "expected compacted StringView buffers after sparse RowSelection pushdown, got {out_string_bytes} vs full {full_string_bytes}"
    );
    Ok(())
}

/// Multi-stage column-by-column prewhere covering:
/// 1) NULLs across filter columns (NULL must never match equality/range predicates),
/// 2) Empty result early exit (stage 0 rejects all rows; later stages and remain skipped),
/// 3) Per-stage min/max all-true skipping (both early stage 0 and final pre_reader stage),
/// 4) Condition cache cold-miss recording and warm-hit reuse across 3+ prewhere stages.
#[tokio::test(flavor = "multi_thread")]
async fn test_multistage_prewhere_nulls_empty_all_true_and_condition_cache() -> Result<()> {
    use databend_common_expression::types::StringType;
    use databend_common_storages_fuse::operations::read::condition_cache;
    use databend_query::sessions::TableContextSettings;
    use databend_storages_common_table_meta::meta::ColumnStatistics;

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let i32_t = TableDataType::Number(NumberDataType::Int32);
    let schema: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Nullable(Box::new(i32_t.clone()))),
        TableField::new("b", TableDataType::Nullable(Box::new(i32_t.clone()))),
        TableField::new("c", TableDataType::Nullable(Box::new(i32_t.clone()))),
        TableField::new("s", TableDataType::String),
        TableField::new("v", i32_t),
    ]));

    // 10 rows with NULLs scattered across a, b, c; only rows 2 and 7 pass
    // `a >= 10 AND b > 20 AND c < 50 AND s = 'keep'`.
    let col_a = Int32Type::from_opt_data(vec![
        None,
        Some(5),
        Some(10),
        Some(15),
        Some(20),
        Some(25),
        Some(30),
        Some(35),
        Some(40),
        None,
    ]);
    let col_b = Int32Type::from_opt_data(vec![
        Some(100),
        Some(100),
        Some(30),
        None,
        Some(10),
        Some(40),
        Some(50),
        Some(60),
        Some(70),
        Some(80),
    ]);
    let col_c = Int32Type::from_opt_data(vec![
        Some(1),
        Some(1),
        Some(10),
        Some(10),
        Some(10),
        None,
        Some(90),
        Some(20),
        Some(30),
        Some(1),
    ]);
    let col_s = StringType::from_data(vec![
        "keep", "keep", "keep", "keep", "keep", "keep", "keep", "keep", "drop", "keep",
    ]);
    let col_v = Int32Type::from_data(vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    let num_rows = 10usize;

    let blk = DataBlock::new_from_columns(vec![col_a, col_b, col_c, col_s, col_v]);
    let ws = WriteSettings::default();
    let (metas, buf) = serialize_block(&ws, &schema, blk)?;
    let bytes = buf.to_bytes();
    let chunks = extract_column_chunks(&bytes, &metas)?;

    let col_ref = |name: &str, dt: DataType| {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: name.to_string(),
            data_type: dt,
            display_name: name.to_string(),
        })
    };
    let i32_const = |v: i32| {
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(v)),
            data_type: DataType::Number(NumberDataType::Int32),
        })
    };
    let str_const = |v: &str| {
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::String(v.to_string()),
            data_type: DataType::String,
        })
    };

    let n_i32 = DataType::Number(NumberDataType::Int32).wrap_nullable();
    let p_a = check_function(
        None,
        "gte",
        &[],
        vec![col_ref("a", n_i32.clone()), i32_const(10)],
        &BUILTIN_FUNCTIONS,
    )?;
    let p_b = check_function(
        None,
        "gt",
        &[],
        vec![col_ref("b", n_i32.clone()), i32_const(20)],
        &BUILTIN_FUNCTIONS,
    )?;
    let p_c = check_function(
        None,
        "lt",
        &[],
        vec![col_ref("c", n_i32), i32_const(50)],
        &BUILTIN_FUNCTIONS,
    )?;
    let p_s = check_function(
        None,
        "eq",
        &[],
        vec![col_ref("s", DataType::String), str_const("keep")],
        &BUILTIN_FUNCTIONS,
    )?;
    let filter_expr = check_function(
        None,
        "and_filters",
        &[],
        vec![p_a, p_b, p_c, p_s],
        &BUILTIN_FUNCTIONS,
    )?;

    // Output only `b` (retained from stage 1) and `v` (remain column); `a`, `c`, `s` are filter-only.
    let prewhere_info = PrewhereInfo {
        output_columns: Projection::Columns(vec![1, 4]),
        prewhere_columns: Projection::Columns(vec![0, 1, 2, 3]),
        remain_columns: Projection::Columns(vec![4]),
        filter: filter_expr.as_remote_expr(),
        virtual_column_ids: None,
    };

    let op = opendal::Operator::new(opendal::services::Memory::default())?.finish();
    let reader = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op.clone(),
        schema.clone(),
        Projection::Columns(vec![0, 1, 2, 3, 4]),
        CachePolicy::BYPASS,
    )?;
    let part = FuseBlockPartInfo {
        location: "multistage_nulls_cc.parquet".into(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        create_on: None,
        nums_rows: num_rows,
        columns_meta: metas.clone(),
        columns_stat: None,
        compression: ws.table_compression.into(),
        sort_min_max: None,
        block_meta_index: None,
        column_groups: vec![],
    };

    // Case 1 + 4: Multi-stage with NULLs + condition cache enabled (cold miss -> warm hit).
    let mut state = ReadState::create(ctx.clone(), 0, Some(&prewhere_info), true, reader.clone())?;
    // `pre_reader` should hold only the final column (`s`), while `a`, `b`, `c` are 3 early stages.
    assert_eq!(state.pre_reader.data_fields().len(), 1);
    assert_eq!(state.pre_reader.data_fields()[0].name(), "s");

    let v_idx = state.output_schema.index_of("v")?;
    let out_cold = state.deserialize_and_filter(chunks.clone(), &part, false, None, false)?;
    assert_eq!(out_cold.block.num_rows(), 2);
    let v_vals: Vec<i32> =
        Int32Type::try_downcast_column(&out_cold.block.get_by_offset(v_idx).to_column())
            .unwrap()
            .iter()
            .copied()
            .collect();
    assert_eq!(v_vals, vec![2, 7]);

    // Warm condition cache hit should reuse exact whole entry and produce identical rows.
    let keys =
        condition_cache::condition_keys(&prewhere_info, &schema, &ctx.get_function_context()?)
            .unwrap();
    let cached =
        condition_cache::lookup_condition(&keys, &part).expect("condition cache must be populated");
    let out_warm =
        state.deserialize_and_filter(chunks.clone(), &part, false, Some(&cached), false)?;
    assert_eq!(out_warm.block.num_rows(), 2);
    let v_vals_warm: Vec<i32> =
        Int32Type::try_downcast_column(&out_warm.block.get_by_offset(v_idx).to_column())
            .unwrap()
            .iter()
            .copied()
            .collect();
    assert_eq!(v_vals_warm, vec![2, 7]);

    // Case 2: Empty result early exit — stage 0 rejects every row (`a >= 1000`).
    let p_impossible = check_function(
        None,
        "gte",
        &[],
        vec![
            col_ref("a", DataType::Number(NumberDataType::Int32).wrap_nullable()),
            i32_const(1000),
        ],
        &BUILTIN_FUNCTIONS,
    )?;
    let empty_filter = check_function(
        None,
        "and_filters",
        &[],
        vec![
            p_impossible,
            check_function(
                None,
                "gt",
                &[],
                vec![
                    col_ref("b", DataType::Number(NumberDataType::Int32).wrap_nullable()),
                    i32_const(0),
                ],
                &BUILTIN_FUNCTIONS,
            )?,
            check_function(
                None,
                "eq",
                &[],
                vec![col_ref("s", DataType::String), str_const("keep")],
                &BUILTIN_FUNCTIONS,
            )?,
        ],
        &BUILTIN_FUNCTIONS,
    )?;
    let empty_info = PrewhereInfo {
        output_columns: Projection::Columns(vec![4]),
        prewhere_columns: Projection::Columns(vec![0, 1, 3]),
        remain_columns: Projection::Columns(vec![4]),
        filter: empty_filter.as_remote_expr(),
        virtual_column_ids: None,
    };
    let mut empty_state = ReadState::create(ctx.clone(), 0, Some(&empty_info), false, reader)?;
    let out_empty =
        empty_state.deserialize_and_filter(chunks.clone(), &part, false, None, false)?;
    assert_eq!(out_empty.block.num_rows(), 0);
    let sel_empty = out_empty.bitmap_selection.unwrap();
    assert_eq!(sel_empty.len(), num_rows);
    assert_eq!(sel_empty.null_count(), num_rows);

    // Case 3: Per-stage min/max all-true skipping on BOTH stage 0 (`a`) AND final `pre_reader` (`s`),
    // while stage 1 (`b`) still filters and retains `b` for output alongside remain column `v`.
    let non_null_schema: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("b", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("s", TableDataType::String),
        TableField::new("v", TableDataType::Number(NumberDataType::Int32)),
    ]));
    let nn_blk = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![100, 101, 102, 103]),
        Int32Type::from_data(vec![10, 30, 5, 40]),
        StringType::from_data(vec!["keep", "keep", "keep", "keep"]),
        Int32Type::from_data(vec![1000, 2000, 3000, 4000]),
    ]);
    let (nn_metas, nn_buf) = serialize_block(&ws, &non_null_schema, nn_blk)?;
    let nn_bytes = nn_buf.to_bytes();
    let nn_chunks = extract_column_chunks(&nn_bytes, &nn_metas)?;
    let mut nn_stats = HashMap::new();
    nn_stats.insert(0, ColumnStatistics {
        min: Scalar::Number(NumberScalar::Int32(100)),
        max: Scalar::Number(NumberScalar::Int32(103)),
        null_count: 0,
        in_memory_size: 16,
        distinct_of_values: None,
        sum: None,
    });
    nn_stats.insert(1, ColumnStatistics {
        min: Scalar::Number(NumberScalar::Int32(5)),
        max: Scalar::Number(NumberScalar::Int32(40)),
        null_count: 0,
        in_memory_size: 16,
        distinct_of_values: None,
        sum: None,
    });
    nn_stats.insert(2, ColumnStatistics {
        min: Scalar::String("keep".to_string()),
        max: Scalar::String("keep".to_string()),
        null_count: 0,
        in_memory_size: 16,
        distinct_of_values: None,
        sum: None,
    });
    nn_stats.insert(3, ColumnStatistics {
        min: Scalar::Number(NumberScalar::Int32(1000)),
        max: Scalar::Number(NumberScalar::Int32(4000)),
        null_count: 0,
        in_memory_size: 16,
        distinct_of_values: None,
        sum: None,
    });
    let nn_part = FuseBlockPartInfo {
        location: "multistage_all_true.parquet".into(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        create_on: None,
        nums_rows: 4,
        columns_meta: nn_metas,
        columns_stat: Some(nn_stats),
        compression: ws.table_compression.into(),
        sort_min_max: None,
        block_meta_index: None,
        column_groups: vec![],
    };

    let i32_dt = DataType::Number(NumberDataType::Int32);
    let nn_filter = check_function(
        None,
        "and_filters",
        &[],
        vec![
            check_function(
                None,
                "gte",
                &[],
                vec![col_ref("a", i32_dt.clone()), i32_const(50)],
                &BUILTIN_FUNCTIONS,
            )?,
            check_function(
                None,
                "gt",
                &[],
                vec![col_ref("b", i32_dt), i32_const(20)],
                &BUILTIN_FUNCTIONS,
            )?,
            check_function(
                None,
                "eq",
                &[],
                vec![col_ref("s", DataType::String), str_const("keep")],
                &BUILTIN_FUNCTIONS,
            )?,
        ],
        &BUILTIN_FUNCTIONS,
    )?;
    // Output `[b, v]`: stage 0 (`a >= 50`) is KeepAll + not retained; stage 1 (`b > 20`) filters
    // and retains `b`; final pre_reader (`s = 'keep'`) is KeepAll + not in output -> both `a` and
    // `s` skip decoding completely! Even omitting their raw chunks proves neither was decoded.
    let nn_info = PrewhereInfo {
        output_columns: Projection::Columns(vec![1, 3]),
        prewhere_columns: Projection::Columns(vec![0, 1, 2]),
        remain_columns: Projection::Columns(vec![3]),
        filter: nn_filter.as_remote_expr(),
        virtual_column_ids: None,
    };
    let nn_reader = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op,
        non_null_schema,
        Projection::Columns(vec![0, 1, 2, 3]),
        CachePolicy::BYPASS,
    )?;
    let mut nn_state = ReadState::create(ctx, 0, Some(&nn_info), false, nn_reader)?;
    let mut corrupted_unused_chunks = nn_chunks;
    // Replace chunks for `a` (col 0) and `s` (col 2) with empty buffers: if either stage
    // attempted Parquet decoding, deserialization would fail!
    corrupted_unused_chunks.insert(0, DataItem::RawData(Buffer::new()));
    corrupted_unused_chunks.insert(2, DataItem::RawData(Buffer::new()));
    let out_skip =
        nn_state.deserialize_and_filter(corrupted_unused_chunks, &nn_part, false, None, false)?;
    assert_eq!(out_skip.block.num_rows(), 2);
    let out_b: Vec<i32> =
        Int32Type::try_downcast_column(&out_skip.block.get_by_offset(0).to_column())
            .unwrap()
            .iter()
            .copied()
            .collect();
    let out_v: Vec<i32> =
        Int32Type::try_downcast_column(&out_skip.block.get_by_offset(1).to_column())
            .unwrap()
            .iter()
            .copied()
            .collect();
    assert_eq!(out_b, vec![30, 40]);
    assert_eq!(out_v, vec![2000, 4000]);

    Ok(())
}

/// End-to-end batched (>8192 rows) multi-stage prewhere test exercising `ReadState::start_batches`,
/// single-table predicate ordering (fixed-width before string, fallible guard preservation),
/// Date + INTERVAL narrowing, NULLs, all-true stage skipping, and condition cache reuse.
#[tokio::test(flavor = "multi_thread")]
async fn test_multistage_prewhere_batched_sql_end_to_end() -> Result<()> {
    use futures::TryStreamExt;

    let fixture = TestFixture::setup().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE DATABASE {db}"))
        .await?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.t (
                id INT,
                d DATE,
                b INT NULL,
                c INT NULL,
                s STRING,
                payload INT
            )"
        ))
        .await?;
    // 20,000 rows in one block (> BATCH_ROWS = 8192) to hit `ReadState::start_batches`.
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t
             SELECT
                 number::INT,
                 add_days('1994-01-01'::DATE, (number % 400)::INT),
                 CASE WHEN number % 17 = 0 THEN NULL WHEN number % 11 = 0 THEN 0 ELSE (number % 100)::INT END,
                 CASE WHEN number % 13 = 0 THEN NULL ELSE (number % 50)::INT END,
                 CASE WHEN number % 4 = 0 THEN '123' WHEN number % 4 = 1 THEN 'SHIP' ELSE 'not_a_number' END,
                 (number * 3)::INT
             FROM numbers(20000)"
        ))
        .await?;

    let query_sum = |sql: String| {
        let fixture = &fixture;
        async move {
            let blocks: Vec<DataBlock> = fixture.execute_query(&sql).await?.try_collect().await?;
            let block = blocks.iter().find(|b| b.num_rows() > 0).unwrap();
            let cnt = block.get_by_offset(0).index(0).unwrap().to_string();
            let sum = block.get_by_offset(1).index(0).unwrap().to_string();
            Ok::<_, databend_common_exception::ErrorCode>((cnt, sum))
        }
    };

    // Query 1: String predicate + guarded fallible modulo written BEFORE nullable Int and
    // Date+INTERVAL range. Fixed-width predicates (`d`, `c`) are promoted ahead of `s` and
    // the complex CASE expression, and `d < '1994-01-01' + INTERVAL '1' YEAR` narrows to a
    // direct `Date` comparison (`t.d < '1995-01-01'`).
    let predicates = "s IN ('123', 'SHIP')
                      AND CASE WHEN b <> 0 THEN 100 % b > 2 ELSE false END
                      AND c < 25
                      AND d >= '1994-01-01'::DATE
                      AND d < '1994-01-01'::DATE + INTERVAL '1' YEAR";
    let base_sql = format!(
        "SETTINGS (prewhere_selectivity_threshold = 0, enable_condition_cache = 0)
         SELECT count(*), sum(payload) FROM {db}.t WHERE {predicates}"
    );
    let staged_sql = format!(
        "SETTINGS (prewhere_selectivity_threshold = 50, enable_condition_cache = 0)
         SELECT count(*), sum(payload) FROM {db}.t WHERE {predicates}"
    );
    let cached_sql = format!(
        "SETTINGS (prewhere_selectivity_threshold = 50, enable_condition_cache = 1)
         SELECT count(*), sum(payload) FROM {db}.t WHERE {predicates}"
    );

    // Verify Date + INTERVAL comparison narrowed to a direct Date literal in physical pushdowns.
    let explain_blocks: Vec<DataBlock> = fixture
        .execute_query(&format!("EXPLAIN {staged_sql}"))
        .await?
        .try_collect()
        .await?;
    let explain_text: String = explain_blocks
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                b.get_by_offset(0)
                    .index(r)
                    .unwrap()
                    .as_string()
                    .unwrap()
                    .to_string()
            })
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_text.contains("< '1995-01-01'") && !explain_text.contains("AS Timestamp"),
        "expected narrowed Date comparison in EXPLAIN, got:\n{explain_text}"
    );

    let expected = query_sum(base_sql).await?;
    assert_eq!(query_sum(staged_sql).await?, expected);
    // Cold miss + warm hit with condition cache enabled.
    assert_eq!(query_sum(cached_sql.clone()).await?, expected);
    assert_eq!(query_sum(cached_sql).await?, expected);

    // Query 2: Stage 0 (`d >= '1990-01-01'`) is all-true on the block while later stages filter.
    let all_true_base = format!(
        "SETTINGS (prewhere_selectivity_threshold = 0)
         SELECT count(*), sum(payload) FROM {db}.t
         WHERE d >= '1990-01-01'::DATE AND b > 50 AND c < 20 AND s = 'SHIP'"
    );
    let all_true_staged = format!(
        "SETTINGS (prewhere_selectivity_threshold = 50)
         SELECT count(*), sum(payload) FROM {db}.t
         WHERE d >= '1990-01-01'::DATE AND b > 50 AND c < 20 AND s = 'SHIP'"
    );
    assert_eq!(
        query_sum(all_true_staged).await?,
        query_sum(all_true_base).await?
    );

    // Query 3: Empty result (early stage drops all rows).
    let empty_sql = format!(
        "SETTINGS (prewhere_selectivity_threshold = 50)
         SELECT count(*), coalesce(sum(payload), 0) FROM {db}.t
         WHERE d >= '2099-01-01'::DATE AND b > 10 AND s = 'MAIL'"
    );
    assert_eq!(
        query_sum(empty_sql).await?,
        ("0".to_string(), "0".to_string())
    );

    Ok(())
}
