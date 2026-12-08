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
    let mut state = ReadState::create(ctx, scan_id, None, block_reader)?;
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
    let mut state = ReadState::create(ctx, scan_id, None, block_reader)?;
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

mod late_rf_read_tests {
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::Mutex;

    use databend_common_catalog::plan::BlockMetaOptions;
    use databend_common_catalog::plan::DataSourceInfo;
    use databend_common_catalog::plan::DataSourcePlan;
    use databend_common_catalog::plan::PartInfoPtr;
    use databend_common_catalog::plan::PartStatistics;
    use databend_common_catalog::plan::Partitions;
    use databend_common_catalog::plan::PrewhereInfo;
    use databend_common_catalog::plan::Projection;
    use databend_common_catalog::plan::PushDownInfo;
    use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterBloom;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterExact;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterInfo;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
    use databend_common_exception::Result;
    use databend_common_expression::ColumnId;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::TableSchemaRef;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_pipeline::core::Pipeline;
    use databend_common_storages_fuse::FuseBlockPartInfo;
    use databend_common_storages_fuse::FuseStorageFormat;
    use databend_common_storages_fuse::io::BlockReader;
    use databend_common_storages_fuse::io::WriteSettings;
    use databend_common_storages_fuse::io::serialize_block;
    use databend_common_storages_fuse::operations::read::build_fuse_source_pipeline;
    use databend_query::pipelines::executor::ExecutorSettings;
    use databend_query::pipelines::executor::PipelinePullingExecutor;
    use databend_query::sessions::TableContext;
    use databend_query::sessions::TableContextRuntimeFilter;
    use databend_query::test_kits::TestFixture;
    use databend_storages_common_cache::CachePolicy;
    use databend_storages_common_table_meta::meta::ColumnMeta;
    use databend_storages_common_table_meta::meta::Compression;
    use opendal::Operator;
    use opendal::raw::Access;
    use opendal::raw::Layer;
    use opendal::raw::LayeredAccess;
    use opendal::raw::OpList;
    use opendal::raw::OpRead;
    use opendal::raw::OpWrite;
    use opendal::raw::RpDelete;
    use opendal::raw::RpList;
    use opendal::raw::RpRead;
    use opendal::raw::RpWrite;
    use opendal::services::Memory;

    use super::create_bloom_filter;

    type RecordedReads = Arc<Mutex<Vec<(String, Range<u64>)>>>;

    #[derive(Clone, Debug, Default)]
    struct RecordingLayer {
        reads: RecordedReads,
    }

    impl RecordingLayer {
        fn clear(&self) {
            self.reads.lock().unwrap().clear();
        }

        fn snapshot(&self) -> Vec<(String, Range<u64>)> {
            self.reads.lock().unwrap().clone()
        }
    }

    impl<A: Access> Layer<A> for RecordingLayer {
        type LayeredAccess = RecordingAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            RecordingAccessor {
                inner,
                reads: self.reads.clone(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct RecordingAccessor<A: Access> {
        inner: A,
        reads: RecordedReads,
    }

    impl<A: Access> LayeredAccess for RecordingAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            let range = args.range();
            if let Some(size) = range.size() {
                self.reads
                    .lock()
                    .unwrap()
                    .push((path.to_string(), range.offset()..range.offset() + size));
            }
            self.inner.read(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            self.inner.write(path, args).await
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    fn ranges_overlap(a: &Range<u64>, b: &Range<u64>) -> bool {
        a.start < b.end && b.start < a.end
    }

    fn col_range(metas: &HashMap<ColumnId, ColumnMeta>, id: ColumnId) -> Range<u64> {
        let (off, len) = metas.get(&id).unwrap().offset_length();
        off..off + len
    }

    fn four_col_schema() -> TableSchemaRef {
        Arc::new(TableSchema::new(vec![
            TableField::new(
                "k1",
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32))),
            ),
            TableField::new(
                "k2",
                TableDataType::Nullable(Box::new(TableDataType::String)),
            ),
            TableField::new(
                "p1",
                TableDataType::Nullable(Box::new(TableDataType::String)),
            ),
            TableField::new("p2", TableDataType::Number(NumberDataType::Int64)),
        ]))
    }

    async fn write_part(
        op: &Operator,
        schema: &TableSchemaRef,
        location: &str,
        k1: Vec<Option<i32>>,
        k2: Vec<Option<&str>>,
        p1: Vec<Option<String>>,
        p2: Vec<i64>,
    ) -> Result<(PartInfoPtr, HashMap<ColumnId, ColumnMeta>)> {
        let num_rows = k1.len();
        let p1_refs: Vec<Option<&str>> = p1.iter().map(|s| s.as_deref()).collect();
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(k1),
            StringType::from_opt_data(k2),
            StringType::from_opt_data(p1_refs),
            Int64Type::from_data(p2),
        ]);
        let write_settings = WriteSettings::default();
        let compression: Compression = write_settings.table_compression.into();
        let (column_metas, buf) = serialize_block(&write_settings, schema, block)?;
        op.write(location, buf.to_bytes()).await?;
        let part = FuseBlockPartInfo {
            location: location.to_string(),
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
        Ok((Arc::new(Box::new(part)), column_metas))
    }

    fn make_bloom_rf_entry(
        id: usize,
        col_name: &str,
        data_type: DataType,
        build_col: databend_common_expression::Column,
    ) -> RuntimeFilterEntry {
        RuntimeFilterEntry {
            id,
            probe_expr: Expr::ColumnRef(ColumnRef {
                span: None,
                id: col_name.to_string(),
                data_type,
                display_name: col_name.to_string(),
            }),
            bloom: Some(RuntimeFilterBloom {
                filter: Arc::new(create_bloom_filter(build_col)),
            }),
            exact: None,
            inlist: None,
            inlist_value_count: 0,
            min_max: None,
            stats: Arc::new(RuntimeFilterStats::default()),
            build_rows: 1,
            build_table_rows: None,
            enabled: true,
        }
    }

    async fn run_fuse_scan(
        ctx: Arc<dyn TableContext>,
        op: Operator,
        schema: TableSchemaRef,
        projection: Projection,
        output_schema: TableSchemaRef,
        prewhere: Option<PrewhereInfo>,
        scan_id: usize,
        parts: Vec<PartInfoPtr>,
    ) -> Result<Vec<DataBlock>> {
        let block_reader = BlockReader::create(
            ctx.clone(),
            Default::default(),
            op,
            schema.clone(),
            projection,
            CachePolicy::BYPASS,
        )?;
        let (tx, rx) = async_channel::unbounded();
        for part in parts {
            tx.send(Ok(part)).await.unwrap();
        }
        tx.close();

        let plan = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(TableInfo::default()),
            output_schema,
            parts: Partitions::default(),
            statistics: PartStatistics::default(),
            description: "late_rf_test".to_string(),
            tbl_args: None,
            push_downs: prewhere.map(|pw| PushDownInfo {
                prewhere: Some(pw),
                ..Default::default()
            }),
            internal_columns: None,
            base_block_ids: None,
            block_meta_options: BlockMetaOptions::default(),
            table_index: 0,
            scan_id,
        };

        let mut pipeline = Pipeline::create();
        build_fuse_source_pipeline(
            ctx.clone(),
            FuseStorageFormat::Parquet,
            schema,
            &mut pipeline,
            block_reader,
            1,
            &plan,
            1,
            Arc::new(None),
            Some(rx),
        )?;

        let settings = ExecutorSettings::try_create(ctx)?;
        let mut executor = PipelinePullingExecutor::try_create(pipeline, settings)?;
        executor.start();
        let mut out = Vec::new();
        while let Some(block) = executor.pull_data().await? {
            if block.num_rows() > 0 {
                out.push(block);
            }
        }
        Ok(out)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_late_rf_zero_surviving_rows_skips_remain_io() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let recording = RecordingLayer::default();
        let op = Operator::new(Memory::default())?
            .layer(recording.clone())
            .finish();
        let schema = four_col_schema();

        let wide = "payload_".repeat(256);
        let (part, metas) = write_part(
            &op,
            &schema,
            "block_zero.parquet",
            vec![Some(1), Some(2), Some(3), Some(4)],
            vec![Some("a"), Some("b"), Some("c"), Some("d")],
            vec![
                Some(wide.clone()),
                Some(wide.clone()),
                Some(wide.clone()),
                Some(wide),
            ],
            vec![10, 20, 30, 40],
        )
        .await?;

        // Bloom RF matches key 999999 (0 surviving rows in this block).
        let scan_id = 101;
        let rf = make_bloom_rf_entry(
            0,
            "k1",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            Int32Type::from_data(vec![999_999]),
        );
        ctx.set_runtime_filter(HashMap::from([(scan_id, RuntimeFilterInfo {
            filters: vec![rf],
        })]));

        recording.clear();
        let blocks = run_fuse_scan(
            ctx,
            op,
            schema.clone(),
            Projection::Columns(vec![0, 1, 2, 3]),
            schema.clone(),
            None,
            scan_id,
            vec![part],
        )
        .await?;

        assert!(blocks.is_empty(), "expected 0 surviving blocks");

        let p1_range = col_range(&metas, schema.field(2).column_id());
        let p2_range = col_range(&metas, schema.field(3).column_id());
        let k1_range = col_range(&metas, schema.field(0).column_id());
        let reads = recording.snapshot();
        assert!(!reads.is_empty(), "Phase 1 must read rf column k1");
        assert!(
            reads.iter().any(|(_, r)| ranges_overlap(r, &k1_range)),
            "expected Phase 1 read covering k1"
        );
        assert!(
            reads
                .iter()
                .all(|(_, r)| !ranges_overlap(r, &p1_range) && !ranges_overlap(r, &p2_range)),
            "0 surviving rows must NEVER fetch remain columns p1/p2! reads={reads:?}, p1={p1_range:?}, p2={p2_range:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_late_rf_partial_surviving_rows_exact_value_null_and_schema_parity() -> Result<()>
    {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let recording = RecordingLayer::default();
        let op = Operator::new(Memory::default())?
            .layer(recording.clone())
            .finish();
        let schema = four_col_schema();

        // Include matching rows, non-matching rows, NULL keys, and NULL payloads.
        let (part, _metas) = write_part(
            &op,
            &schema,
            "block_partial.parquet",
            vec![Some(10), None, Some(20), Some(30), Some(10), None],
            vec![
                Some("hit"),
                Some("hit"),
                Some("miss"),
                Some("hit"),
                Some("miss"),
                None,
            ],
            vec![
                Some("p_row0".to_string()),
                Some("p_row1".to_string()),
                Some("p_row2".to_string()),
                None,
                Some("p_row4".to_string()),
                Some("p_row5".to_string()),
            ],
            vec![100, 200, 300, 400, 500, 600],
        )
        .await?;

        // Multi-column RF: k1 in {10, 30} AND k2 in {"hit"} -> rows 0 and 3 survive (row 1 has k1=NULL,
        // whose underlying 0 is not in {10, 30}; row 4 has k2="miss").
        let scan_id = 102;
        let rf_k1 = make_bloom_rf_entry(
            0,
            "k1",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            Int32Type::from_data(vec![10, 30]),
        );
        let rf_k2 = make_bloom_rf_entry(
            1,
            "k2",
            DataType::Nullable(Box::new(DataType::String)),
            StringType::from_data(vec!["hit"]),
        );
        ctx.set_runtime_filter(HashMap::from([(scan_id, RuntimeFilterInfo {
            filters: vec![rf_k1, rf_k2],
        })]));

        // Reordered output schema: [p2, k1, p1, k2] to verify exact column-order parity!
        let reordered_output = Arc::new(TableSchema::new(vec![
            schema.field(3).clone(),
            schema.field(0).clone(),
            schema.field(2).clone(),
            schema.field(1).clone(),
        ]));

        let blocks = run_fuse_scan(
            ctx,
            op,
            schema.clone(),
            Projection::Columns(vec![0, 1, 2, 3]),
            reordered_output,
            None,
            scan_id,
            vec![part],
        )
        .await?;

        assert_eq!(blocks.len(), 1);
        let block = &blocks[0];
        assert_eq!(block.num_columns(), 4);
        assert_eq!(block.num_rows(), 2);

        // Row 0: p2=100, k1=Some(10), p1=Some("p_row0"), k2=Some("hit")
        // Row 3: p2=400, k1=Some(30), p1=None,           k2=Some("hit")
        assert_eq!(
            block.get_by_offset(0).index(0).unwrap(),
            ScalarRef::Number(NumberScalar::Int64(100))
        );
        assert_eq!(
            block.get_by_offset(0).index(1).unwrap(),
            ScalarRef::Number(NumberScalar::Int64(400))
        );
        assert_eq!(
            block.get_by_offset(1).index(0).unwrap(),
            ScalarRef::Number(NumberScalar::Int32(10))
        );
        assert_eq!(
            block.get_by_offset(1).index(1).unwrap(),
            ScalarRef::Number(NumberScalar::Int32(30))
        );
        assert_eq!(
            block.get_by_offset(2).index(0).unwrap(),
            ScalarRef::String("p_row0")
        );
        assert_eq!(block.get_by_offset(2).index(1).unwrap(), ScalarRef::Null);
        assert_eq!(
            block.get_by_offset(3).index(0).unwrap(),
            ScalarRef::String("hit")
        );
        assert_eq!(
            block.get_by_offset(3).index(1).unwrap(),
            ScalarRef::String("hit")
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_late_rf_with_prewhere_and_mid_scan_arrival() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let recording = RecordingLayer::default();
        let op = Operator::new(Memory::default())?
            .layer(recording.clone())
            .finish();
        let schema = four_col_schema();

        // Part 1 matches prewhere (p2 > 150) AND RF (k1 = 10) on row 1.
        let (part1, _metas1) = write_part(
            &op,
            &schema,
            "pw_part1.parquet",
            vec![Some(10), Some(10), Some(20)],
            vec![Some("a"), Some("b"), Some("c")],
            vec![
                Some("x".to_string()),
                Some("y".to_string()),
                Some("z".to_string()),
            ],
            vec![100, 200, 300],
        )
        .await?;
        // Part 2 has 0 rows matching RF (k1 = 10), so even with prewhere present, Phase 2 is skipped!
        let (part2, metas2) = write_part(
            &op,
            &schema,
            "pw_part2.parquet",
            vec![Some(50), Some(60)],
            vec![Some("d"), Some("e")],
            vec![Some("p".repeat(512)), Some("q".repeat(512))],
            vec![500, 600],
        )
        .await?;

        // Build prewhere: p2 > 150
        let p2_expr: Expr<String> = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "p2".to_string(),
            data_type: DataType::Number(NumberDataType::Int64),
            display_name: "p2".to_string(),
        });
        let c150: Expr<String> = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int64(150)),
            data_type: DataType::Number(NumberDataType::Int64),
        });
        let filter_expr = check_function(None, "gt", &[], vec![p2_expr, c150], &BUILTIN_FUNCTIONS)?;
        let prewhere_info = PrewhereInfo {
            output_columns: Projection::Columns(vec![0, 1, 2, 3]),
            prewhere_columns: Projection::Columns(vec![3]),
            remain_columns: Projection::Columns(vec![0, 1, 2]),
            filter: filter_expr.as_remote_expr(),
            virtual_column_ids: None,
        };

        // Install Bloom RF k1 in {10} with prewhere present.
        let scan_id = 103;
        let rf_k1 = make_bloom_rf_entry(
            0,
            "k1",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            Int32Type::from_data(vec![10]),
        );
        ctx.set_runtime_filter(HashMap::from([(scan_id, RuntimeFilterInfo {
            filters: vec![rf_k1.clone()],
        })]));

        recording.clear();
        let blocks = run_fuse_scan(
            ctx.clone(),
            op.clone(),
            schema.clone(),
            Projection::Columns(vec![0, 1, 2, 3]),
            schema.clone(),
            Some(prewhere_info),
            scan_id,
            vec![part1.clone(), part2.clone()],
        )
        .await?;

        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].num_rows(), 1);
        assert_eq!(
            blocks[0].get_by_offset(3).index(0).unwrap(),
            ScalarRef::Number(NumberScalar::Int64(200))
        );

        let p1_range2 = col_range(&metas2, schema.field(2).column_id());
        let p2_range2 = col_range(&metas2, schema.field(3).column_id());
        let reads_part2: Vec<_> = recording
            .snapshot()
            .into_iter()
            .filter(|(path, _)| path == "pw_part2.parquet")
            .collect();
        assert!(!reads_part2.is_empty());
        assert!(
            reads_part2
                .iter()
                .all(|(_, r)| !ranges_overlap(r, &p1_range2) && !ranges_overlap(r, &p2_range2)),
            "part2 with 0 RF survivors must skip remain/prewhere I/O! reads={reads_part2:?}"
        );

        // Also verify mid-scan RF arrival: scan starts with NO RF, then RF arrives before part2!
        let ctx2 = fixture.new_query_ctx().await?;
        let scan_id_mid = 104;
        let block_reader = BlockReader::create(
            ctx2.clone(),
            Default::default(),
            op.clone(),
            schema.clone(),
            Projection::Columns(vec![0, 1, 2, 3]),
            CachePolicy::BYPASS,
        )?;
        let (tx, rx) = async_channel::unbounded();
        let plan = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(TableInfo::default()),
            output_schema: schema.clone(),
            parts: Partitions::default(),
            statistics: PartStatistics::default(),
            description: "mid_scan_rf_test".to_string(),
            tbl_args: None,
            push_downs: None,
            internal_columns: None,
            base_block_ids: None,
            block_meta_options: BlockMetaOptions::default(),
            table_index: 0,
            scan_id: scan_id_mid,
        };
        let mut pipeline = Pipeline::create();
        build_fuse_source_pipeline(
            ctx2.clone(),
            FuseStorageFormat::Parquet,
            schema.clone(),
            &mut pipeline,
            block_reader,
            1,
            &plan,
            1,
            Arc::new(None),
            Some(rx),
        )?;
        let settings = ExecutorSettings::try_create(ctx2.clone())?;
        let mut executor = PipelinePullingExecutor::try_create(pipeline, settings)?;
        executor.start();

        // Send part1 BEFORE RF is ready -> all 3 rows returned.
        recording.clear();
        tx.send(Ok(part1)).await.unwrap();
        let b1 = executor.pull_data().await?.unwrap();
        assert_eq!(b1.num_rows(), 3);

        // Now install RF mid-scan and send part2 (0 survivors) -> skips remain I/O and yields EOF!
        ctx2.set_runtime_filter(HashMap::from([(scan_id_mid, RuntimeFilterInfo {
            filters: vec![rf_k1],
        })]));
        tx.send(Ok(part2)).await.unwrap();
        tx.close();
        assert!(executor.pull_data().await?.is_none());

        let reads_part2_mid: Vec<_> = recording
            .snapshot()
            .into_iter()
            .filter(|(path, _)| path == "pw_part2.parquet")
            .collect();
        assert!(!reads_part2_mid.is_empty());
        assert!(
            reads_part2_mid
                .iter()
                .all(|(_, r)| !ranges_overlap(r, &p1_range2) && !ranges_overlap(r, &p2_range2)),
            "mid-scan RF must activate two-phase read and skip remain I/O! reads={reads_part2_mid:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_late_rf_adaptive_fallback_on_high_pass_rate() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let recording = RecordingLayer::default();
        let op = Operator::new(Memory::default())?
            .layer(recording.clone())
            .finish();
        let schema = four_col_schema();

        // Create 12 blocks that ALL have surviving rows (100% pass rate > 50% threshold).
        let mut parts = Vec::new();
        for i in 0..12 {
            let loc = format!("high_pass_{i}.parquet");
            let (part, _) = write_part(
                &op,
                &schema,
                &loc,
                vec![Some(10), Some(20)],
                vec![Some("a"), Some("b")],
                vec![Some("p".repeat(128)), Some("q".repeat(128))],
                vec![1, 2],
            )
            .await?;
            parts.push(part);
        }

        let scan_id = 105;
        let rf = make_bloom_rf_entry(
            0,
            "k1",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            Int32Type::from_data(vec![10]),
        );
        ctx.set_runtime_filter(HashMap::from([(scan_id, RuntimeFilterInfo {
            filters: vec![rf],
        })]));

        recording.clear();
        let blocks = run_fuse_scan(
            ctx,
            op,
            schema.clone(),
            Projection::Columns(vec![0, 1, 2, 3]),
            schema.clone(),
            None,
            scan_id,
            parts,
        )
        .await?;

        let total_rows: usize = blocks.iter().map(DataBlock::num_rows).sum();
        assert_eq!(total_rows, 12, "each of 12 blocks has 1 matching row");

        let reads = recording.snapshot();
        // Blocks 0..8 ran two-phase (2 GETs per block); blocks 8..12 fell back to single-pass (1 GET per block).
        for i in 0..8 {
            let loc = format!("high_pass_{i}.parquet");
            let count = reads.iter().filter(|(p, _)| p == &loc).count();
            assert_eq!(count, 2, "warmup block {i} should issue 2 phase reads");
        }
        for i in 8..12 {
            let loc = format!("high_pass_{i}.parquet");
            let count = reads.iter().filter(|(p, _)| p == &loc).count();
            assert_eq!(
                count, 1,
                "post-fallback block {i} should issue 1 coalesced single-pass read"
            );
        }
        Ok(())
    }

    struct CompositePairExactFilter {
        allowed: std::collections::HashSet<(i32, String)>,
    }

    impl ExactKeyFilter for CompositePairExactFilter {
        fn filter_columns(
            &self,
            probe_columns: &[databend_common_expression::Column],
            num_rows: usize,
        ) -> Result<databend_common_expression::types::Bitmap> {
            let mut bm =
                databend_common_expression::types::MutableBitmap::from_len_zeroed(num_rows);
            for row in 0..num_rows {
                let v0 = probe_columns[0].index(row);
                let v1 = probe_columns[1].index(row);
                if let (
                    Some(databend_common_expression::ScalarRef::Number(
                        databend_common_expression::types::NumberScalar::Int32(k1),
                    )),
                    Some(databend_common_expression::ScalarRef::String(k2)),
                ) = (v0, v1)
                    && self.allowed.contains(&(k1, k2.to_string()))
                {
                    bm.set(row, true);
                }
            }
            Ok(bm.into())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_late_rf_exact_broadcast_skips_phase2_reads_on_non_matching_blocks() -> Result<()>
    {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let recording = RecordingLayer::default();
        let op = Operator::new(Memory::default())?
            .layer(recording.clone())
            .finish();
        let schema = four_col_schema();

        // Build side allows ONLY composite pairs (10, "MLA") and (20, "MLB").
        // Block 0 has (10, "MLB"), (20, "MLA"), (NULL, "MLA"), (10, NULL):
        // every individual column value overlaps the build side, yet ZERO composite pairs match!
        let (part0, meta0) = write_part(
            &op,
            &schema,
            "exact_non_match.parquet",
            vec![Some(10), Some(20), None, Some(10)],
            vec![Some("MLB"), Some("MLA"), Some("MLA"), None],
            vec![
                Some("W".repeat(512)),
                Some("X".repeat(512)),
                Some("Y".repeat(512)),
                Some("Z".repeat(512)),
            ],
            vec![100, 200, 300, 400],
        )
        .await?;
        let p1_range0 = col_range(&meta0, schema.field_with_name("p1")?.column_id());
        let p2_range0 = col_range(&meta0, schema.field_with_name("p2")?.column_id());

        // Block 1 has 1 true composite match (20, "MLB") and 2 non-matches.
        let (part1, _meta1) = write_part(
            &op,
            &schema,
            "exact_match.parquet",
            vec![Some(10), Some(20), Some(30)],
            vec![Some("MLB"), Some("MLB"), Some("MLM")],
            vec![
                Some("A".repeat(512)),
                Some("HIT_PAYLOAD".to_string()),
                Some("C".repeat(512)),
            ],
            vec![1, 42, 3],
        )
        .await?;

        let k1_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "k1".to_string(),
            data_type: DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            display_name: "k1".to_string(),
        });
        let k2_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "k2".to_string(),
            data_type: DataType::Nullable(Box::new(DataType::String)),
            display_name: "k2".to_string(),
        });

        let exact_filter: Arc<dyn ExactKeyFilter> = Arc::new(CompositePairExactFilter {
            allowed: std::collections::HashSet::from([
                (10, "MLA".to_string()),
                (20, "MLB".to_string()),
            ]),
        });

        let scan_id = 106;
        let rf_exact = RuntimeFilterEntry {
            id: 0,
            probe_expr: k1_expr.clone(),
            bloom: None,
            exact: Some(RuntimeFilterExact {
                probe_exprs: vec![k1_expr, k2_expr],
                filter: exact_filter,
                covered_filter_ids: vec![0, 1],
            }),
            inlist: None,
            inlist_value_count: 0,
            min_max: None,
            stats: Arc::new(RuntimeFilterStats::default()),
            build_rows: 2,
            build_table_rows: None,
            enabled: true,
        };
        ctx.set_runtime_filter(HashMap::from([(scan_id, RuntimeFilterInfo {
            filters: vec![rf_exact],
        })]));

        recording.clear();
        let blocks = run_fuse_scan(
            ctx,
            op,
            schema.clone(),
            Projection::Columns(vec![0, 1, 2, 3]),
            schema.clone(),
            None,
            scan_id,
            vec![part0, part1],
        )
        .await?;

        let total_rows: usize = blocks.iter().map(DataBlock::num_rows).sum();
        assert_eq!(total_rows, 1, "only (20, MLB) from block 1 must survive");
        let p2_col = blocks[0].get_by_offset(3).as_column().unwrap();
        assert_eq!(
            p2_col.index(0),
            Some(databend_common_expression::ScalarRef::Number(
                databend_common_expression::types::NumberScalar::Int64(42)
            ))
        );

        let reads_block0: Vec<_> = recording
            .snapshot()
            .into_iter()
            .filter(|(path, _)| path == "exact_non_match.parquet")
            .collect();
        assert!(
            !reads_block0.is_empty(),
            "Phase 1 must read key columns of block 0"
        );
        assert!(
            reads_block0
                .iter()
                .all(|(_, r)| !ranges_overlap(r, &p1_range0) && !ranges_overlap(r, &p2_range0)),
            "0%-FPP exact filter must skip Phase 2 payload reads completely on non-matching block! reads={reads_block0:?}"
        );
        Ok(())
    }
}
