//  Copyright 2023 Datafuse Labs.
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

use databend_common_base::base::OrderedFloat;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::block_debug::assert_blocks_eq;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::UInt64Type;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_sql::Planner;
use databend_common_sql::plans::AddColumnOption;
use databend_common_sql::plans::AddTableColumnPlan;
use databend_common_sql::plans::DropTableColumnPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::io::SnapshotReader;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::AddTableColumnInterpreter;
use databend_query::interpreters::DropTableColumnInterpreter;
use databend_query::interpreters::Interpreter;
use databend_query::interpreters::InterpreterFactory;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use futures_util::TryStreamExt;

// Installs a schema that SQL cannot produce, e.g. a pre-#21319 default without a timezone
// offset, in both metadata copies directly.
async fn install_schema(
    fixture: &TestFixture,
    name: &str,
    change: impl FnOnce(&mut TableSchema) -> Result<()>,
) -> anyhow::Result<()> {
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    let table = ctx
        .get_table("default", &fixture.default_db_name(), name)
        .await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let info = table.get_table_info();
    let mut meta = info.meta.clone();
    change(Arc::make_mut(&mut meta.schema))?;
    let location = fuse.snapshot_loc().unwrap();
    let mut snapshot = fuse.read_table_snapshot().await?.unwrap();
    Arc::make_mut(&mut snapshot).schema = meta.schema.as_ref().clone();
    fuse.get_operator()
        .write(&location, snapshot.to_bytes()?)
        .await?;
    FuseCaches::instance().snapshots.evict(&location);
    catalog
        .update_single_table_meta(
            &fixture.default_tenant(),
            UpdateTableMetaReq {
                table_id: info.ident.table_id,
                seq: MatchSeq::Exact(info.ident.seq),
                new_table_meta: meta,
                base_snapshot_location: Some(location),
                lvt_check: None,
            },
            info,
        )
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_legacy_timestamp_missing_blocks() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    // The value the old row reads, in the session that changes the default, is kept as the
    // initial default: a literal read in the session time zone.
    let name = "legacy_local";
    let t = format!("{db}.{name}");
    fixture
        .execute_command(&format!("CREATE TABLE {t}(id INT)"))
        .await?;
    fixture
        .execute_command(&format!("INSERT INTO {t} VALUES (1)"))
        .await?;
    fixture
        .execute_command(&format!("ALTER TABLE {t} ADD COLUMN ts TIMESTAMP NULL"))
        .await?;
    // A physically stored NULL is not a missing column: only the first block lacks ts.
    fixture
        .execute_command(&format!("INSERT INTO {t} VALUES (2,NULL),(3,'2023-01-01')"))
        .await?;
    install_schema(&fixture, name, |schema| {
        let index = schema.index_of("ts")?;
        schema.fields[index].default_expr = Some("'2020-01-01 00:00:00'".into());
        Ok(())
    })
    .await?;
    let before = fixture
        .new_query_ctx()
        .await?
        .get_table("default", &db, name)
        .await?;
    fixture
        .execute_command("SET enable_experimental_column_initial_default = 1")
        .await?;
    fixture
        .execute_command(&format!(
            "ALTER TABLE {t} MODIFY COLUMN ts TIMESTAMP NULL DEFAULT '2024-01-01'"
        ))
        .await?;
    fixture
        .execute_command("UNSET enable_experimental_column_initial_default")
        .await?;
    let after = fixture
        .new_query_ctx()
        .await?
        .get_table("default", &db, name)
        .await?;
    let old = FuseTable::try_from_table(before.as_ref())?;
    let new = FuseTable::try_from_table(after.as_ref())?;
    // The block that lacks ts is kept: only the metadata changes.
    assert_eq!(
        old.read_table_snapshot().await?.unwrap().segments,
        new.read_table_snapshot().await?.unwrap().segments
    );
    let schema = &after.get_table_info().meta.schema;
    let ts = schema.field_with_name("ts")?.column_id;
    assert!(schema.initial_default(ts).is_some());
    // The stored NULL stays NULL; the old row keeps a value, not the new default.
    let blocks = fixture
        .execute_query(&format!(
            "SELECT count(ts), count_if(ts = '2024-01-01'::TIMESTAMP) FROM {t}"
        ))
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    assert_blocks_eq(
        vec![
            "+----------+----------+",
            "| Column 0 | Column 1 |",
            "+----------+----------+",
            "| 2        | 0        |",
            "+----------+----------+",
        ],
        &blocks,
    );

    // An older version that changes the type of the column keeps an initial default it does
    // not know, which may not read as the new type. The old row then reads the default.
    install_schema(&fixture, name, |schema| {
        schema.set_initial_default(ts, "'not a timestamp'".into());
        Ok(())
    })
    .await?;
    let blocks = fixture
        .execute_query(&format!(
            "SELECT count(ts), count_if(ts = '2024-01-01'::TIMESTAMP) FROM {t}"
        ))
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    assert_blocks_eq(
        vec![
            "+----------+----------+",
            "| Column 0 | Column 1 |",
            "+----------+----------+",
            "| 2        | 1        |",
            "+----------+----------+",
        ],
        &blocks,
    );
    Ok(())
}

async fn check_segment_column_ids(
    fixture: &TestFixture,
    expected_column_ids: Option<Vec<ColumnId>>,
    expected_column_min_max: Option<Vec<(ColumnId, (Scalar, Scalar))>>,
) -> Result<()> {
    let catalog = fixture
        .new_query_ctx()
        .await?
        .get_catalog("default")
        .await?;
    // get the latest tbl
    let table = catalog
        .get_table(
            &fixture.default_tenant(),
            fixture.default_db_name().as_str(),
            fixture.default_table_name().as_str(),
        )
        .await?;

    let snapshot_loc = table
        .get_table_info()
        .options()
        .get(OPT_KEY_SNAPSHOT_LOCATION)
        .unwrap();
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    let reader = SnapshotReader::new(fuse_table.get_operator());
    let snapshot = FuseCaches::instance()
        .snapshots
        .with_policy(CachePolicy::READ_ONLY)
        .get(&reader, snapshot_loc.clone(), TableSnapshot::VERSION)
        .await?;
    if let Some(expected_column_min_max) = expected_column_min_max {
        for (column_id, (min, max)) in &expected_column_min_max {
            if let Some(stat) = snapshot.summary.col_stats.get(column_id) {
                assert_eq!(min, stat.min());
                assert_eq!(max, stat.max());
            }
        }
    }

    if let Some(expected_column_ids) = expected_column_ids {
        let expected_column_ids =
            HashSet::<ColumnId>::from_iter(expected_column_ids.clone().iter().cloned());
        let compact_segment_reader = SegmentInfoReader::new(
            fuse_table.get_operator(),
            TestFixture::default_table_schema(),
        );
        for (seg_loc, _) in &snapshot.segments {
            let compact_segment_info = compact_segment_reader
                .read(
                    &(seg_loc.clone(), SegmentInfo::VERSION),
                    &CachePolicy::BYPASS,
                )
                .await?;
            let segment_info = SegmentInfo::try_from(compact_segment_info)?;

            segment_info.blocks.iter().for_each(|block_meta| {
                assert_eq!(
                    HashSet::from_iter(
                        block_meta
                            .col_stats
                            .keys()
                            .cloned()
                            .collect::<Vec<ColumnId>>()
                            .iter()
                            .cloned()
                    ),
                    expected_column_ids,
                );
            });
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_table_optimize_alter_table() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;

    let tbl_name = fixture.default_table_name();
    let db_name = fixture.default_db_name();
    let catalog_name = fixture.default_catalog_name();

    fixture.create_normal_table().await?;

    // insert values
    let table = fixture.latest_default_table().await?;
    let num_blocks = 1;
    let stream = TestFixture::gen_sample_blocks_stream(num_blocks, 1);

    let blocks = stream.try_collect().await?;
    fixture
        .append_commit_blocks(table.clone(), blocks, false, true)
        .await?;

    // check column ids
    // the table contains two fields: id int32, t tuple(int32, int32)
    let expected_leaf_column_ids = vec![0, 1, 2];
    check_segment_column_ids(&fixture, Some(expected_leaf_column_ids), None).await?;

    // drop a column
    let drop_table_column_plan = DropTableColumnPlan {
        catalog: fixture.default_catalog_name(),
        database: fixture.default_db_name(),
        table: fixture.default_table_name(),
        column: "t".to_string(),
    };
    let ctx = fixture.new_query_ctx().await?;
    let interpreter = DropTableColumnInterpreter::try_create(ctx.clone(), drop_table_column_plan)?;
    let _ = interpreter.execute(ctx.clone()).await?;

    // add a column of uint64 with default value `(1,15.0)`
    let field = TableField::new("b", TableDataType::Tuple {
        fields_name: vec!["b1".to_string(), "b2".to_string()],
        fields_type: vec![
            TableDataType::Number(NumberDataType::UInt64),
            TableDataType::Number(NumberDataType::Float64),
        ],
    })
    .with_default_expr(Some("(1,15.0)".to_string()));

    let add_table_column_plan = AddTableColumnPlan {
        tenant: fixture.default_tenant(),
        catalog: fixture.default_catalog_name(),
        database: fixture.default_db_name(),
        table: fixture.default_table_name(),
        if_not_exists: false,
        field,
        comment: "".to_string(),
        option: AddColumnOption::End,
        bound_default: None,
        is_nextval: false,
        is_autoincrement: false,
    };
    let interpreter = AddTableColumnInterpreter::try_create(ctx.clone(), add_table_column_plan)?;
    let _ = interpreter.execute(ctx.clone()).await?;

    // insert values for new schema
    let block = {
        let column0 = Int32Type::from_data(vec![1, 2]);
        let column3 = UInt64Type::from_data(vec![3, 4]);
        let column4 = Float64Type::from_data(vec![13.0, 14.0]);
        let tuple_column = Column::Tuple(vec![column3, column4]);

        DataBlock::new_from_columns(vec![column0, tuple_column])
    };

    // get the latest tbl
    let table = fixture
        .new_query_ctx()
        .await?
        .get_catalog(&catalog_name)
        .await?
        .get_table(
            &fixture.default_tenant(),
            fixture.default_db_name().as_str(),
            fixture.default_table_name().as_str(),
        )
        .await?;

    fixture
        .append_commit_blocks(table.clone(), vec![block], false, true)
        .await?;

    // verify statistics min and max value
    check_segment_column_ids(
        &fixture,
        None,
        Some(vec![
            (
                3,
                (
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::UInt64(1),
                    ),
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::UInt64(4),
                    ),
                ),
            ),
            (
                4,
                (
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::Float64(
                            OrderedFloat(13.0),
                        ),
                    ),
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::Float64(
                            OrderedFloat(15.0),
                        ),
                    ),
                ),
            ),
        ]),
    )
    .await?;

    // do compact
    let query = format!("optimize table {db_name}.{tbl_name} compact");
    let ctx = fixture.new_query_ctx().await?;
    let mut planner = Planner::new(ctx.clone());
    let (plan, _) = planner.plan_sql(&query).await?;
    let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
    ctx.get_settings().set_max_threads(1)?;
    let data_stream = interpreter.execute(ctx.clone()).await?;
    let _ = data_stream.try_collect::<Vec<_>>().await;

    // verify statistics and min\max values
    let expected_column_ids = vec![0, 3, 4];
    check_segment_column_ids(
        &fixture,
        Some(expected_column_ids),
        Some(vec![
            (
                3,
                (
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::UInt64(1),
                    ),
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::UInt64(4),
                    ),
                ),
            ),
            (
                4,
                (
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::Float64(
                            OrderedFloat(13.0),
                        ),
                    ),
                    Scalar::Number(
                        databend_common_expression::types::number::NumberScalar::Float64(
                            OrderedFloat(15.0),
                        ),
                    ),
                ),
            ),
        ]),
    )
    .await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_table_add_column_if_not_exists() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;

    let catalog_name = fixture.default_catalog_name();
    let db_name = fixture.default_db_name();
    let table_name = fixture.default_table_name();

    fixture
        .execute_command(&format!("CREATE TABLE {}.{} (a INT)", db_name, table_name))
        .await?;

    let add_column_sql = format!(
        "ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS b STRING NOT NULL DEFAULT 'x'",
        db_name, table_name
    );
    fixture.execute_command(&add_column_sql).await?;
    fixture.execute_command(&add_column_sql).await?;

    let table = fixture
        .new_query_ctx()
        .await?
        .get_catalog(&catalog_name)
        .await?
        .get_table(
            &fixture.default_tenant(),
            db_name.as_str(),
            table_name.as_str(),
        )
        .await?;
    let schema = table.schema();
    assert_eq!(schema.num_fields(), 2);
    assert!(schema.index_of("b").is_ok());

    let err = fixture
        .execute_command(&format!(
            "ALTER TABLE {}.{} ADD COLUMN b STRING NOT NULL DEFAULT 'x'",
            db_name, table_name
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), 1108);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_table_add_column_if_not_exists_validates_after_column() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;

    let db_name = fixture.default_db_name();
    let table_name = fixture.default_table_name();

    fixture
        .execute_command(&format!(
            "CREATE TABLE {}.{} (a INT, b STRING)",
            db_name, table_name
        ))
        .await?;

    let err = fixture
        .execute_command(&format!(
            "ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS b STRING AFTER missing_col",
            db_name, table_name
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), 1006);
    assert!(err.message().contains("missing_col"));

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_table_add_column_if_not_exists_skips_autoincrement_checks_for_duplicates()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;

    let db_name = fixture.default_db_name();
    let table_name = fixture.default_table_name();

    fixture
        .execute_command(&format!(
            "CREATE TABLE {}.{} (a INT, b INT)",
            db_name, table_name
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {}.{} VALUES (1, 10)",
            db_name, table_name
        ))
        .await?;

    fixture
        .execute_command(&format!(
            "ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS b INT AUTOINCREMENT ORDER",
            db_name, table_name
        ))
        .await?;

    let rows = fixture
        .execute_query(&format!(
            "SELECT * FROM {}.{} ORDER BY a",
            db_name, table_name
        ))
        .await?;
    let blocks = rows.try_collect::<Vec<_>>().await?;
    let expected = vec![
        "+----------+----------+",
        "| Column 0 | Column 1 |",
        "+----------+----------+",
        "| 1        | 10       |",
        "+----------+----------+",
    ];
    assert_blocks_eq(expected, &blocks);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_table_add_column_if_not_exists_skips_binder_validation_for_duplicates()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;

    let db_name = fixture.default_db_name();
    let table_name = fixture.default_table_name();

    fixture
        .execute_command(&format!(
            "CREATE TABLE {}.{} (a INT, b INT)",
            db_name, table_name
        ))
        .await?;

    fixture
        .execute_command(&format!(
            "ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS b INT AS (TO_INT32(a + 1)) STORED",
            db_name, table_name
        ))
        .await?;

    let table = fixture
        .new_query_ctx()
        .await?
        .get_catalog(&fixture.default_catalog_name())
        .await?
        .get_table(
            &fixture.default_tenant(),
            db_name.as_str(),
            table_name.as_str(),
        )
        .await?;
    let schema = table.schema();
    assert_eq!(schema.num_fields(), 2);
    assert!(schema.field_with_name("b")?.computed_expr().is_none());

    Ok(())
}
