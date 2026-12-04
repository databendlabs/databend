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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::Engine;
use databend_common_base::runtime::GlobalPruningRuntime;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::number::Int64Type;
use databend_common_expression::types::number::UInt64Type;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::parse_to_filters;
use databend_common_sql::plans::CreateTablePlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SnapshotReader;
use databend_common_storages_fuse::pruning::FusePruner;
use databend_common_storages_fuse::pruning::create_segment_location_vector;
use databend_query::interpreters::CreateTableInterpreter;
use databend_query::interpreters::Interpreter;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContext;
use databend_query::sessions::TableContextTableAccess;
use databend_query::storages::fuse::FUSE_OPT_KEY_BLOCK_PER_SEGMENT;
use databend_query::storages::fuse::FUSE_OPT_KEY_ROW_PER_BLOCK;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use opendal::Operator;

async fn apply_block_pruning(
    table_snapshot: Arc<TableSnapshot>,
    schema: TableSchemaRef,
    push_down: &Option<PushDownInfo>,
    ctx: Arc<QueryContext>,
    op: Operator,
    bloom_index_cols: BloomIndexColumns,
) -> Result<Vec<Arc<BlockMeta>>> {
    let ctx: Arc<dyn TableContext> = ctx;
    let segment_locs = table_snapshot.segments.clone();
    let segment_locs = create_segment_location_vector(segment_locs, None);
    FusePruner::create(
        &ctx,
        Arc::new(TableInfo::default()),
        op,
        schema,
        push_down,
        None,
        bloom_index_cols,
        vec![],
        HashSet::new(),
        None,
    )?
    .read_pruning(segment_locs)
    .await
    .map(|v| v.into_iter().map(|(_, v)| v).collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_block_pruner() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    fixture.create_default_database().await?;

    let test_tbl_name = "test_index_helper";
    let test_schema = TableSchemaRefExt::create(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::UInt64)),
        TableField::new("b", TableDataType::Number(NumberDataType::UInt64)),
    ]);

    let num_blocks = 10;
    let row_per_block = 10;
    let num_blocks_opt = row_per_block.to_string();

    // create test table
    let create_table_plan = CreateTablePlan {
        catalog: "default".to_owned(),
        create_option: CreateOption::Create,
        tenant: fixture.default_tenant(),
        database: fixture.default_db_name(),
        table: test_tbl_name.to_string(),
        schema: test_schema.clone(),
        engine: Engine::Fuse,
        engine_options: Default::default(),
        storage_params: None,
        options: [
            (FUSE_OPT_KEY_ROW_PER_BLOCK.to_owned(), num_blocks_opt),
            (FUSE_OPT_KEY_BLOCK_PER_SEGMENT.to_owned(), "1".to_owned()),
            (OPT_KEY_DATABASE_ID.to_owned(), "1".to_owned()),
        ]
        .into(),
        field_comments: vec![],
        field_stats_truncate_len: vec![],
        as_select: None,
        cluster_key: None,
        ttl: None,
        table_indexes: None,
        table_constraints: None,
        clone: None,
        attached_columns: None,
        table_partition: None,
        table_properties: None,
        index_user_dictionaries: None,
    };

    let interpreter = CreateTableInterpreter::try_create(ctx.clone(), create_table_plan)?;
    let _ = interpreter.execute(ctx.clone()).await?;

    // get table
    let catalog = ctx.get_catalog("default").await?;
    let table = catalog
        .get_table(
            &fixture.default_tenant(),
            fixture.default_db_name().as_str(),
            test_tbl_name,
        )
        .await?;

    let gen_col =
        |value, rows| UInt64Type::from_data(std::iter::repeat_n(value, rows).collect::<Vec<u64>>());

    // prepare test blocks
    // - there will be `num_blocks` blocks, for each block, it comprises of `row_per_block` rows,
    //    in our case, there will be 10 blocks, and 10 rows for each block
    let blocks = (0..num_blocks)
        .map(|idx| {
            DataBlock::new_from_columns(vec![
                // value of column a always equals  1
                gen_col(1, row_per_block),
                // for column b
                // - for all block `B` in blocks, whose index is `i`
                // - for all row in `B`, value of column b  equals `i`
                gen_col(idx as u64, row_per_block),
            ])
        })
        .collect::<Vec<_>>();

    fixture
        .append_commit_blocks(table.clone(), blocks, false, true)
        .await?;

    // get the latest tbl
    let table = catalog
        .get_table(
            &fixture.default_tenant(),
            fixture.default_db_name().as_str(),
            test_tbl_name,
        )
        .await?;

    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    let snapshot_loc = table
        .get_table_info()
        .options()
        .get(OPT_KEY_SNAPSHOT_LOCATION)
        .unwrap();

    let reader = SnapshotReader::new(fuse_table.get_operator());
    let snapshot = FuseCaches::instance()
        .snapshots
        .with_policy(CachePolicy::READ_ONLY)
        .get(&reader, snapshot_loc.clone(), TableSnapshot::VERSION)
        .await?;

    // nothing is pruned
    let e1 = PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "a > 3")?),
        ..Default::default()
    };

    // some blocks pruned
    let mut e2 = PushDownInfo::default();
    let max_val_of_b = 6u64;

    e2.filters = Some(parse_to_filters(
        ctx.clone(),
        table.clone(),
        "a > 0 and b > 6",
    )?);
    let b2 = num_blocks - max_val_of_b as usize - 1;

    // Sort asc Limit: TopN-pruner.
    let e3 = PushDownInfo {
        order_by: vec![(
            RemoteExpr::ColumnRef {
                span: None,
                id: "b".to_string(),
                data_type: Int64Type::data_type(),
                display_name: "b".to_string(),
            },
            true,
            false,
        )],
        limit: Some(3),
        ..Default::default()
    };

    // Sort desc Limit: TopN-pruner.
    let e4 = PushDownInfo {
        order_by: vec![(
            RemoteExpr::ColumnRef {
                span: None,
                id: "b".to_string(),
                data_type: Int64Type::data_type(),
                display_name: "b".to_string(),
            },
            false,
            false,
        )],
        limit: Some(4),
        ..Default::default()
    };

    // Limit push-down, Limit-pruner.
    let e5 = PushDownInfo {
        order_by: vec![],
        limit: Some(11),
        ..Default::default()
    };

    let extras = vec![
        (None, num_blocks, num_blocks * row_per_block),
        (Some(e1), 0, 0),
        (Some(e2), b2, b2 * row_per_block),
        // ORDER BY + LIMIT without an inverted-index filter is not pruned
        // statically; the runtime TopN filter prunes blocks during the scan.
        (Some(e3), num_blocks, num_blocks * row_per_block),
        // Same behavior applies to the DESC variant.
        (Some(e4), num_blocks, num_blocks * row_per_block),
        (Some(e5), 2, 2 * row_per_block),
    ];

    for (extra, expected_blocks, expected_rows) in extras {
        let blocks = apply_block_pruning(
            snapshot.clone(),
            table.get_table_info().schema(),
            &extra,
            ctx.clone(),
            fuse_table.get_operator(),
            fuse_table.bloom_index_cols(),
        )
        .await?;

        let rows = blocks.iter().map(|b| b.row_count as usize).sum::<usize>();
        assert_eq!(expected_rows, rows);
        assert_eq!(expected_blocks, blocks.len());
    }

    // The blocks where the statistics show the prewhere filter true for every row. In block `i`,
    // every `b` is `i`.
    let all_true = |filters: &str, prewhere: &str| {
        let ctx: Arc<dyn TableContext> = ctx.clone();
        let table = table.clone();
        let snapshot = snapshot.clone();
        let fuse_table = fuse_table.clone();
        let filters = filters.to_string();
        let prewhere = prewhere.to_string();
        async move {
            let push_down = Some(PushDownInfo {
                filters: Some(parse_to_filters(ctx.clone(), table.clone(), &filters)?),
                prewhere: Some(PrewhereInfo {
                    output_columns: Projection::Columns(vec![0, 1]),
                    prewhere_columns: Projection::Columns(vec![0, 1]),
                    remain_columns: Projection::Columns(vec![]),
                    filter: parse_to_filters(ctx.clone(), table.clone(), &prewhere)?.filter,
                    virtual_column_ids: None,
                }),
                ..Default::default()
            });
            let segment_locs = create_segment_location_vector(snapshot.segments.clone(), None);
            let mut blocks = FusePruner::create(
                &ctx,
                Arc::new(fuse_table.get_table_info().clone()),
                fuse_table.get_operator(),
                table.get_table_info().schema(),
                &push_down,
                None,
                fuse_table.bloom_index_cols(),
                vec![],
                HashSet::new(),
                None,
            )?
            .read_pruning(segment_locs)
            .await?
            .into_iter()
            .map(|(index, meta)| (meta.col_stats[&1].min().clone(), index.prewhere_all_true))
            .collect::<Vec<_>>();
            blocks.sort_by(|(l, _), (r, _)| l.cmp(r));
            Ok::<_, ErrorCode>(
                blocks
                    .into_iter()
                    .filter_map(|(b, all_true)| all_true.then(|| b.to_string()))
                    .collect::<Vec<_>>(),
            )
        }
    };
    // The prewhere filter is the pushed-down filter.
    assert_eq!(all_true("b > 6", "b > 6").await?, ["7", "8", "9"]);
    // A conjunct of the pushed-down filter.
    assert_eq!(all_true("a = 1 and b > 6", "b > 6").await?, ["7", "8", "9"]);
    // Not implied by the pushed-down filter: by its own statistics only.
    assert_eq!(all_true("a = 1", "b < 2").await?, ["0", "1"]);
    assert_eq!(
        all_true("b > 6", "b > 6 and a > 1").await?,
        Vec::<String>::new()
    );
    // Equal to a single value: the Bloom index keeps the block without being read.
    assert_eq!(all_true("b = 6", "b = 6").await?, ["6"]);

    // With the global pruning runtime, the queries prune on it, with the same
    // result. The filter makes the pruning tasks read bloom indexes.
    if GlobalPruningRuntime::try_instance().is_none() {
        GlobalPruningRuntime::init(2)?;
    }
    let bloom_filter = Some(PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "b = 6")?),
        ..Default::default()
    });
    // Share the pruning runtime unless it would exceed the query's thread limit.
    let global = GlobalPruningRuntime::try_instance().unwrap();
    let workers = global.inner().metrics().num_workers();
    for (threads, on_global) in [(workers, true), (1, workers == 1)] {
        // A query context takes the session's settings each time it reads them.
        let settings = fixture.default_session().get_settings();
        let max_threads = settings.get_max_threads()?;
        settings.set_setting("max_threads".to_string(), threads.to_string())?;
        let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
        let pruner = FusePruner::create(
            &ctx,
            Arc::new(fuse_table.get_table_info().clone()),
            fuse_table.get_operator(),
            table.get_table_info().schema(),
            &bloom_filter,
            None,
            fuse_table.bloom_index_cols(),
            vec![],
            HashSet::new(),
            None,
        )?;
        let runtime = pruner.pruning_ctx.pruning_runtime()?;
        assert_eq!(
            Arc::ptr_eq(&runtime, &global),
            on_global,
            "{threads} threads"
        );
        settings.set_setting("max_threads".to_string(), max_threads.to_string())?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let blocks = apply_block_pruning(
        snapshot.clone(),
        table.get_table_info().schema(),
        &bloom_filter,
        ctx.clone(),
        fuse_table.get_operator(),
        fuse_table.bloom_index_cols(),
    )
    .await?;
    assert_eq!(blocks.len(), 1);

    // A killed query stops pruning: on a runtime that the queries share, its
    // tasks must not run to their end.
    ctx.get_current_session()
        .force_kill_query(ErrorCode::aborting());
    for push_down in [&bloom_filter, &None] {
        let killed = apply_block_pruning(
            snapshot.clone(),
            table.get_table_info().schema(),
            push_down,
            ctx.clone(),
            fuse_table.get_operator(),
            fuse_table.bloom_index_cols(),
        )
        .await;
        assert_eq!(killed.unwrap_err().code(), ErrorCode::ABORTED_QUERY);
    }

    Ok(())
}
