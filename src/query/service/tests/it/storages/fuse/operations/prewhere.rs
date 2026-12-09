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
async fn test_late_rf_exact_composite_zero_phase2_and_null_parity() -> Result<()> {
    use std::collections::HashSet;
    use std::ops::Range;
    use std::sync::Mutex;

    use databend_common_catalog::plan::*;
    use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterExact;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::types::Bitmap;
    use databend_common_expression::types::StringType;
    use databend_common_storages_fuse::FuseStorageFormat;
    use databend_common_storages_fuse::operations::read::build_fuse_source_pipeline;
    use databend_query::pipelines::executor::*;
    use opendal::raw::*;

    type RecReads = Arc<Mutex<Vec<(String, Range<u64>)>>>;
    #[derive(Clone, Debug, Default)]
    struct Rec(RecReads);
    #[derive(Clone, Debug)]
    struct RecA<A: Access>(A, RecReads);
    impl<A: Access> Layer<A> for Rec {
        type LayeredAccess = RecA<A>;
        fn layer(&self, i: A) -> RecA<A> {
            RecA(i, self.0.clone())
        }
    }
    impl<A: Access> LayeredAccess for RecA<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;
        fn inner(&self) -> &A {
            &self.0
        }
        async fn read(&self, p: &str, a: OpRead) -> opendal::Result<(RpRead, A::Reader)> {
            if let Some(sz) = a.range().size() {
                self.1
                    .lock()
                    .unwrap()
                    .push((p.into(), a.range().offset()..a.range().offset() + sz));
            }
            self.0.read(p, a).await
        }
        async fn write(&self, p: &str, a: OpWrite) -> opendal::Result<(RpWrite, A::Writer)> {
            self.0.write(p, a).await
        }
        async fn list(&self, p: &str, a: OpList) -> opendal::Result<(RpList, A::Lister)> {
            self.0.list(p, a).await
        }
        async fn delete(&self) -> opendal::Result<(RpDelete, A::Deleter)> {
            self.0.delete().await
        }
    }
    struct PairExact(HashSet<(i32, String)>);
    impl ExactKeyFilter for PairExact {
        fn filter_columns(&self, c: &[Column], n: usize) -> Result<Bitmap> {
            Ok((0..n).map(|i| matches!((c[0].index(i), c[1].index(i)),
                (Some(ScalarRef::Number(NumberScalar::Int32(a))), Some(ScalarRef::String(b))) if self.0.contains(&(a, b.to_string())))).collect())
        }
    }

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let rec = Rec::default();
    let op = opendal::Operator::new(opendal::services::Memory::default())?
        .layer(rec.clone())
        .finish();
    let i32_n = TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32)));
    let str_n = TableDataType::Nullable(Box::new(TableDataType::String));
    let s: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("k1", i32_n),
        TableField::new("k2", str_n.clone()),
        TableField::new("p1", str_n),
    ]));
    let ws = WriteSettings::default();
    // Incompressible distinct payloads so `p1` exceeds `MIN_LATE_RF_REMAIN_BYTES` (64 KiB)
    // and exercises the two-phase late-column read path.
    let wide_rows: Vec<String> = (0..4u64)
        .map(|seed| {
            let mut x = seed.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            (0..24 * 1024)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (b'!' + (x % 90) as u8) as char
                })
                .collect()
        })
        .collect();
    let (mut parts, mut p1_r) = (vec![], 0..0u64);
    for (loc, k1, k2, p1) in [
        (
            "b0.parquet",
            vec![Some(10), Some(20), None, Some(10)],
            vec![Some("S2"), Some("S1"), Some("S1"), None],
            wide_rows.iter().map(|s| Some(s.as_str())).collect(),
        ),
        (
            "b1.parquet",
            vec![Some(10), Some(20), Some(10), Some(30)],
            vec![Some("S2"), Some("S2"), Some("S1"), Some("S3")],
            vec![
                Some(wide_rows[0].as_str()),
                Some("HIT"),
                None,
                Some(wide_rows[1].as_str()),
            ],
        ),
    ] {
        let blk = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(k1),
            StringType::from_opt_data(k2),
            StringType::from_opt_data(p1),
        ]);
        let (ms, buf) = serialize_block(&ws, &s, blk)?;
        op.write(loc, buf.to_bytes()).await?;
        parts.push(FuseBlockPartInfo::create(
            loc.into(),
            None,
            0,
            4,
            ms.clone(),
            None,
            ws.table_compression.into(),
            None,
            None,
            None,
            vec![],
        ));
        if loc == "b0.parquet" {
            let (o, l) = ms[&s.field(2).column_id()].offset_length();
            assert!(l >= 64 * 1024, "expected wide p1 chunk >= 64 KiB, got {l}");
            p1_r = o..o + l;
        }
    }
    let cref = |n: &str, ty| {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: n.into(),
            data_type: ty,
            display_name: n.into(),
        })
    };
    let k1 = cref(
        "k1",
        DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
    );
    let k2 = cref("k2", DataType::Nullable(Box::new(DataType::String)));
    let exact = RuntimeFilterExact {
        probe_exprs: vec![k1.clone(), k2],
        filter: Arc::new(PairExact(HashSet::from([
            (10, "S1".into()),
            (20, "S2".into()),
        ]))),
        covered_filter_ids: vec![0, 1],
    };
    let rf = RuntimeFilterEntry {
        id: 0,
        probe_expr: k1,
        bloom: None,
        exact: Some(exact),
        inlist: None,
        inlist_value_count: 0,
        min_max: None,
        stats: Default::default(),
        build_rows: 2,
        build_table_rows: None,
        enabled: true,
    };
    ctx.set_runtime_filter(HashMap::from([(106, RuntimeFilterInfo {
        filters: vec![rf],
    })]));
    rec.0.lock().unwrap().clear();
    let rdr = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op,
        s.clone(),
        Projection::Columns(vec![0, 1, 2]),
        CachePolicy::BYPASS,
    )?;
    let (tx, rx) = async_channel::unbounded();
    for p in parts {
        tx.send(Ok(p)).await.unwrap();
    }
    tx.close();
    let plan = DataSourcePlan {
        source_info: DataSourceInfo::TableSource(Default::default()),
        output_schema: s.clone(),
        parts: Default::default(),
        statistics: Default::default(),
        description: "rf".into(),
        tbl_args: None,
        push_downs: None,
        internal_columns: None,
        base_block_ids: None,
        block_meta_options: Default::default(),
        table_index: 0,
        scan_id: 106,
    };
    let mut pipe = databend_common_pipeline::core::Pipeline::create();
    build_fuse_source_pipeline(
        ctx.clone(),
        FuseStorageFormat::Parquet,
        s,
        &mut pipe,
        rdr,
        1,
        &plan,
        1,
        Arc::new(None),
        Some(rx),
    )?;
    let mut ex = PipelinePullingExecutor::try_create(pipe, ExecutorSettings::try_create(ctx)?)?;
    ex.start();
    let mut out = vec![];
    while let Some(b) = ex.pull_data().await? {
        if b.num_rows() > 0 {
            out.push(b);
        }
    }
    assert_eq!(out.iter().map(DataBlock::num_rows).sum::<usize>(), 2);
    let p1 = out[0].get_by_offset(2).as_column().unwrap();
    assert_eq!(
        (p1.index(0), p1.index(1)),
        (Some(ScalarRef::String("HIT")), Some(ScalarRef::Null))
    );
    let b0: Vec<_> = rec
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, _)| p == "b0.parquet")
        .cloned()
        .collect();
    assert!(
        !b0.is_empty()
            && b0
                .iter()
                .all(|(_, r)| !(r.start < p1_r.end && p1_r.start < r.end))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_late_rf_plan_bloom_disabled_disables_has_active_even_with_inlist() -> Result<()> {
    use databend_common_catalog::table_context::TableContext;
    use databend_storages_fuse::operations::read::runtime_filter_late_read::LateRfPlan;

    let fixture = TestFixture::setup().await?;
    let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
    let op = opendal::Operator::new(opendal::services::Memory::default())?.finish();
    let i32_ty = TableDataType::Number(NumberDataType::Int32);
    let schema: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("k1", i32_ty.clone()),
        TableField::new("p1", TableDataType::String),
    ]));
    let rdr = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op,
        schema,
        Projection::Columns(vec![0, 1]),
        CachePolicy::BYPASS,
    )?;
    let k1 = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "k1".into(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "k1".into(),
    });
    let inlist = check_function(
        None,
        "eq",
        &[],
        vec![
            k1.clone(),
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::Int32(10)),
                data_type: DataType::Number(NumberDataType::Int32),
            }),
        ],
        &BUILTIN_FUNCTIONS,
    )?;
    let stats = Arc::new(RuntimeFilterStats::default());
    let rf = RuntimeFilterEntry {
        id: 0,
        probe_expr: k1,
        bloom: Some(RuntimeFilterBloom {
            filter: Arc::new(create_bloom_filter(Int32Type::from_data(vec![10]))),
        }),
        exact: None,
        inlist: Some(inlist),
        inlist_value_count: 1,
        min_max: None,
        stats: stats.clone(),
        build_rows: 1,
        build_table_rows: None,
        enabled: true,
    };
    let plan = LateRfPlan::try_create(
        &ctx,
        FuseStorageFormat::Parquet,
        &rdr,
        &[rf],
        &ctx.get_function_context()?,
    )?
    .expect("expected active LateRfPlan");
    assert!(plan.has_active());

    // Once Bloom self-disables due to low selectivity, LateRfPlan must become inactive
    // even though the RuntimeFilterEntry also carried an `inlist` expression.
    stats.record_bloom(0, 0, 1_000, 1_000);
    assert!(stats.bloom_disabled());
    assert!(!plan.has_active());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_late_rf_defers_prewhere_scan_to_read_state() -> Result<()> {
    use databend_common_catalog::plan::PushDownInfo;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::nullable::NullableColumn;
    use databend_common_meta_types::TableDataType;
    use databend_query::pipelines::executor::ExecutorSettings;
    use databend_query::pipelines::executor::PipelinePullingExecutor;
    use databend_storages_fuse::io::WriteSettings;
    use databend_storages_fuse::io::write_block;
    use databend_storages_fuse::operations::read::build_fuse_source_pipeline;

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let op = opendal::Operator::new(opendal::services::Memory::default())?.finish();
    let i32_n = TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32)));
    let str_n = TableDataType::Nullable(Box::new(TableDataType::String));
    let s: TableSchemaRef = Arc::new(TableSchema::new(vec![
        TableField::new("k1", i32_n),
        TableField::new("k2", str_n.clone()),
        TableField::new("p1", str_n),
    ]));
    let wide_rows: Vec<String> = (0..4u64)
        .map(|seed| {
            let mut x = seed.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            (0..24 * 1024)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (b'!' + (x % 90) as u8) as char
                })
                .collect()
        })
        .collect();
    let blk = DataBlock::new_from_columns(vec![
        Column::Nullable(Box::new(NullableColumn::new(
            Int32Type::from_data(vec![10, 20, 30, 40]),
            Bitmap::from([true, true, true, true]),
        ))),
        Column::Nullable(Box::new(NullableColumn::new(
            StringType::from_data(vec!["a", "b", "c", "d"]),
            Bitmap::from([true, true, true, true]),
        ))),
        Column::Nullable(Box::new(NullableColumn::new(
            StringType::from_data(wide_rows.iter().map(|s| s.as_str()).collect::<Vec<_>>()),
            Bitmap::from([true, true, true, true]),
        ))),
    ]);
    let ws = WriteSettings::default();
    let mut buf = Vec::new();
    let (_, _, _, ms) = write_block(&ws, s.clone(), blk, &mut buf)?;
    op.write("pw_rf.parquet", buf).await?;
    let part = FuseBlockPartInfo::create(
        "pw_rf.parquet".into(),
        None,
        0,
        4,
        ms,
        None,
        ws.table_compression.into(),
        None,
        None,
        None,
        vec![],
    );

    // 100%-selective static prewhere: `k1 = 999` rejects every row before RF and remain columns.
    let k1_expr = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "k1".into(),
        data_type: DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
        display_name: "k1".into(),
    });
    let pw_filter = check_function(
        None,
        "eq",
        &[],
        vec![
            k1_expr,
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::Int32(999)),
                data_type: DataType::Number(NumberDataType::Int32),
            }),
        ],
        &BUILTIN_FUNCTIONS,
    )?;
    let prewhere_info = PrewhereInfo {
        output_columns: Projection::Columns(vec![0, 1, 2]),
        prewhere_columns: Projection::Columns(vec![0]),
        remain_columns: Projection::Columns(vec![1, 2]),
        filter: pw_filter.as_remote_expr(),
        virtual_column_ids: None,
    };

    // Active Bloom RF on `k2`; if `try_late_rf` ran ahead of prewhere, `bloom_rows_checked` would be 4.
    let k2_expr = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "k2".into(),
        data_type: DataType::Nullable(Box::new(DataType::String)),
        display_name: "k2".into(),
    });
    let rf_stats = Arc::new(RuntimeFilterStats::default());
    let rf = RuntimeFilterEntry {
        id: 0,
        probe_expr: k2_expr,
        bloom: Some(RuntimeFilterBloom {
            filter: Arc::new(create_bloom_filter(StringType::from_data(vec!["a"]))),
        }),
        exact: None,
        inlist: None,
        inlist_value_count: 0,
        min_max: None,
        stats: rf_stats.clone(),
        build_rows: 1,
        build_table_rows: None,
        enabled: true,
    };
    ctx.set_runtime_filter(HashMap::from([(107, RuntimeFilterInfo {
        filters: vec![rf],
    })]));

    let rdr = BlockReader::create(
        ctx.clone(),
        Default::default(),
        op,
        s.clone(),
        Projection::Columns(vec![0, 1, 2]),
        CachePolicy::BYPASS,
    )?;
    let (tx, rx) = async_channel::unbounded();
    tx.send(Ok(part)).await.unwrap();
    tx.close();
    let plan = DataSourcePlan {
        source_info: DataSourceInfo::TableSource(Default::default()),
        output_schema: s.clone(),
        parts: Default::default(),
        statistics: Default::default(),
        description: "pw_rf".into(),
        tbl_args: None,
        push_downs: Some(PushDownInfo {
            prewhere: Some(prewhere_info),
            ..Default::default()
        }),
        internal_columns: None,
        base_block_ids: None,
        block_meta_options: Default::default(),
        table_index: 0,
        scan_id: 107,
    };
    let mut pipe = databend_common_pipeline::core::Pipeline::create();
    build_fuse_source_pipeline(
        ctx.clone(),
        FuseStorageFormat::Parquet,
        s,
        &mut pipe,
        rdr,
        1,
        &plan,
        1,
        Arc::new(None),
        Some(rx),
    )?;
    let mut ex = PipelinePullingExecutor::try_create(pipe, ExecutorSettings::try_create(ctx)?)?;
    ex.start();
    let mut rows = 0usize;
    while let Some(b) = ex.pull_data().await? {
        rows += b.num_rows();
    }
    assert_eq!(rows, 0);
    assert_eq!(
        rf_stats.snapshot().bloom_rows_checked,
        0,
        "100%-selective static prewhere must reject all rows before RF evaluation"
    );
    Ok(())
}
