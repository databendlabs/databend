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

use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::FunctionContext;
use databend_common_expression::ORIGIN_BLOCK_ID_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::block_debug::pretty_format_blocks;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_sql::StreamContext;
use databend_common_sql::binder::STREAM_COLUMN_FACTORY;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_meta_client::types::MatchSeq;
use databend_query::physical_plans::RowFetch;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::TryStreamExt;

async fn query(fixture: &TestFixture, sql: &str) -> Result<String> {
    let stream = fixture.execute_query(sql).await?;
    let blocks = stream.try_collect::<Vec<DataBlock>>().await?;
    pretty_format_blocks(&blocks)
}

async fn snapshot_location(fixture: &TestFixture, table: &str) -> Result<Option<String>> {
    let ctx = fixture.new_query_ctx().await?;
    let table = ctx
        .get_catalog("default")
        .await?
        .get_table(&ctx.get_tenant(), &fixture.default_db_name(), table)
        .await?;
    Ok(FuseTable::try_from_table(table.as_ref())?.snapshot_loc())
}

async fn block_count(fixture: &TestFixture, table: &str) -> Result<u64> {
    let ctx = fixture.new_query_ctx().await?;
    let table = ctx
        .get_catalog("default")
        .await?
        .get_table(&ctx.get_tenant(), &fixture.default_db_name(), table)
        .await?;
    let snapshot = FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?;
    Ok(snapshot.unwrap().summary.block_count)
}

fn assert_error(result: Result<String>, code: u16, sql: &str) {
    match result {
        Ok(rows) => panic!("{sql} returned\n{rows}"),
        Err(err) => assert_eq!(err.code(), code, "{sql}: {err}"),
    }
}

/// A table snapshot whose schema has a column named like a stream column, of another type,
/// and a column named like the row id column. Scans append these columns to the schema of a
/// table with change tracking. DDL rejects these names.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_columns_named_as_appended_columns() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.t(a INT, b STRING) CLUSTER BY (a) CHANGE_TRACKING = true"
        ))
        .await?;
    for values in ["(3, 'z'), (1, 'x')", "(2, 'y')"] {
        fixture
            .execute_command(&format!("INSERT INTO {db}.t VALUES {values}"))
            .await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    let table = catalog.get_table(&ctx.get_tenant(), &db, "t").await?;
    let table = FuseTable::try_from_table(table.as_ref())?;
    let mut snapshot = TableSnapshot::try_from_previous(
        table.read_table_snapshot().await?.unwrap(),
        table.cluster_key_info(),
        None,
        TestFixture::default_table_meta_timestamps(),
    )?;
    let string = TableDataType::String.wrap_nullable();
    snapshot.schema.add_columns(&[
        TableField::new("_origin_version", string.clone()),
        TableField::new("_row_id", string),
    ])?;
    let snapshot_id = snapshot.snapshot_id.simple().to_string();
    table
        .commit_to_meta_server(
            ctx.as_ref(),
            table.get_table_info(),
            table.meta_location_generator(),
            snapshot,
            None,
            &None,
            table.get_operator_ref(),
        )
        .await?;

    // Time travel reads the table with the schema of the snapshot, which has a column named
    // like a stream column of the table.
    let at = format!("{db}.t AT (SNAPSHOT => '{snapshot_id}')");
    for sql in [
        format!("SELECT a, b FROM {at} ORDER BY a"),
        format!("SELECT a, b, _row_id FROM {at} ORDER BY a LIMIT 1"),
        format!("SELECT * FROM {at} ORDER BY _row_id LIMIT 1"),
    ] {
        assert_error(
            query(&fixture, &sql).await,
            ErrorCode::TABLE_SCHEMA_MISMATCH,
            &sql,
        );
    }

    // FLASHBACK gives the table meta the schema of the snapshot.
    fixture
        .execute_command(&format!("INSERT INTO {db}.t VALUES (4, 'v')"))
        .await?;
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.t FLASHBACK TO (SNAPSHOT => '{snapshot_id}')"
        ))
        .await?;
    let location = snapshot_location(&fixture, "t").await?;
    assert!(location.as_ref().unwrap().contains(&snapshot_id));
    // With the setting, INSERT compacts the table after it writes a block.
    let insert = |values: &str| {
        format!(
            "SETTINGS (auto_compaction_imperfect_blocks_threshold = 1) \
             INSERT INTO {db}.t (a, b) VALUES {values}"
        )
    };
    for sql in [
        format!("SELECT a, b FROM {db}.t ORDER BY a"),
        insert("(5, 'w')"),
        format!("REPLACE INTO {db}.t (a, b) ON (a) VALUES (1, 'r')"),
        format!("UPDATE {db}.t SET b = 'w' WHERE a = 1"),
        format!("DELETE FROM {db}.t WHERE a = 2"),
        format!(
            "MERGE INTO {db}.t USING (SELECT 3 AS a, 'm' AS b) s ON t.a = s.a \
             WHEN MATCHED THEN UPDATE SET t.b = s.b"
        ),
        format!(
            "SETTINGS (enable_merge_into_row_fetch = 0) MERGE INTO {db}.t \
             USING (SELECT 3 AS a, 'm' AS b) s ON t.a = s.a \
             WHEN MATCHED THEN UPDATE SET t.b = s.b"
        ),
        format!("OPTIMIZE TABLE {db}.t COMPACT"),
        format!("ALTER TABLE {db}.t RECLUSTER FINAL"),
    ] {
        assert_error(
            query(&fixture, &sql).await,
            ErrorCode::TABLE_SCHEMA_MISMATCH,
            &sql,
        );
    }
    assert_eq!(snapshot_location(&fixture, "t").await?, location);

    // Without change tracking, the table has no stream columns. The row id column is still
    // taken by the table column.
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.t SET OPTIONS (change_tracking = false)"
        ))
        .await?;
    let sql = format!("SELECT a, b, _origin_version, _row_id FROM {db}.t ORDER BY a");
    let expected = [
        "+----------+----------+----------+----------+",
        "| Column 0 | Column 1 | Column 2 | Column 3 |",
        "+----------+----------+----------+----------+",
        "| 1        | 'x'      | NULL     | NULL     |",
        "| 2        | 'y'      | NULL     | NULL     |",
        "| 3        | 'z'      | NULL     | NULL     |",
        "+----------+----------+----------+----------+",
    ];
    assert_eq!(query(&fixture, &sql).await?, expected.join("\n"), "{sql}");
    // Lazy row fetch and MERGE need the row id of the table.
    for sql in [
        format!("SELECT a, b FROM {db}.t WHERE _row_id IS NULL ORDER BY a LIMIT 1"),
        format!("SELECT * FROM {db}.t ORDER BY _row_id LIMIT 1"),
        format!(
            "MERGE INTO {db}.t USING (SELECT 3 AS a, 'm' AS b) s ON t.a = s.a \
             WHEN MATCHED THEN UPDATE SET t.b = s.b"
        ),
        format!(
            "SETTINGS (enable_merge_into_row_fetch = 0) MERGE INTO {db}.t \
             USING (SELECT 3 AS a, 'm' AS b) s ON t.a = s.a \
             WHEN MATCHED THEN UPDATE SET t.b = s.b"
        ),
    ] {
        assert_error(
            query(&fixture, &sql).await,
            ErrorCode::TABLE_SCHEMA_MISMATCH,
            &sql,
        );
    }
    // UPDATE and DELETE read the blocks without the row id.
    for sql in [
        format!("UPDATE {db}.t SET b = 'w' WHERE a = 1"),
        format!("DELETE FROM {db}.t WHERE a = 2"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    // The compaction after INSERT merges the new block with the others.
    fixture.execute_command(&insert("(5, 'w')")).await?;
    assert_eq!(block_count(&fixture, "t").await?, 1);
    let sql = format!("SELECT a, b, _origin_version, _row_id FROM {db}.t ORDER BY a");
    let expected = [
        "+----------+----------+----------+----------+",
        "| Column 0 | Column 1 | Column 2 | Column 3 |",
        "+----------+----------+----------+----------+",
        "| 1        | 'w'      | NULL     | NULL     |",
        "| 3        | 'z'      | NULL     | NULL     |",
        "| 5        | 'w'      | NULL     | NULL     |",
        "+----------+----------+----------+----------+",
    ];
    assert_eq!(query(&fixture, &sql).await?, expected.join("\n"), "{sql}");

    // With the column renamed, change tracking works again. UPDATE rewrites the only block,
    // and gives its rows the stream columns.
    for sql in [
        format!("ALTER TABLE {db}.t RENAME COLUMN _origin_version TO v"),
        format!("ALTER TABLE {db}.t SET OPTIONS (change_tracking = true)"),
        format!("UPDATE {db}.t SET b = 'x' WHERE a = 1"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    let sql = format!("SELECT a, b, v, _origin_version IS NOT NULL FROM {db}.t ORDER BY a");
    let expected = [
        "+----------+----------+----------+----------+",
        "| Column 0 | Column 1 | Column 2 | Column 3 |",
        "+----------+----------+----------+----------+",
        "| 1        | 'x'      | NULL     | true     |",
        "| 3        | 'z'      | NULL     | true     |",
        "| 5        | 'w'      | NULL     | true     |",
        "+----------+----------+----------+----------+",
    ];
    assert_eq!(query(&fixture, &sql).await?, expected.join("\n"), "{sql}");
    Ok(())
}

/// A table column named like a stream column, of another type, with the column id of the
/// stream column. DDL rejects these names and never allocates these column ids.
#[tokio::test(flavor = "multi_thread")]
async fn test_table_column_with_stream_column_id() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for table in ["t", "t_meta"] {
        fixture
            .execute_command(&format!(
                "CREATE TABLE {db}.{table}(a INT, b STRING) CHANGE_TRACKING = true"
            ))
            .await?;
        fixture
            .execute_command(&format!("INSERT INTO {db}.{table} VALUES (1, 'x')"))
            .await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    let column = TableField::new_from_column_id(
        ORIGIN_VERSION_COL_NAME,
        TableDataType::String,
        ORIGIN_VERSION_COLUMN_ID,
    );

    // A snapshot with the column is rejected when it is read.
    let table = catalog.get_table(&ctx.get_tenant(), &db, "t").await?;
    let table = FuseTable::try_from_table(table.as_ref())?;
    let mut snapshot = TableSnapshot::try_from_previous(
        table.read_table_snapshot().await?.unwrap(),
        None,
        None,
        TestFixture::default_table_meta_timestamps(),
    )?;
    snapshot.schema.add_internal_field(
        column.name(),
        column.data_type().clone(),
        column.column_id(),
    )?;
    table
        .commit_to_meta_server(
            ctx.as_ref(),
            table.get_table_info(),
            table.meta_location_generator(),
            snapshot,
            None,
            &None,
            table.get_operator_ref(),
        )
        .await?;
    // The commit puts the snapshot into the cache, read it from storage.
    let table = table.refresh(ctx.as_ref()).await?;
    let location = FuseTable::try_from_table(table.as_ref())?
        .snapshot_loc()
        .unwrap();
    FuseCaches::instance().snapshots.evict(&location);
    let sql = format!("SELECT a, b FROM {db}.t");
    assert_error(query(&fixture, &sql).await, ErrorCode::STORAGE_OTHER, &sql);

    // A table meta with the column: the stream column of the same name can not be appended.
    let table = catalog.get_table(&ctx.get_tenant(), &db, "t_meta").await?;
    let start = FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap()
        .snapshot_id
        .simple()
        .to_string();
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t_meta VALUES (2, 'y'), (3, 'z')"
        ))
        .await?;
    let table = table.refresh(ctx.as_ref()).await?;
    let table_info = table.get_table_info();
    let mut meta = table_info.meta.clone();
    let mut schema = meta.schema.as_ref().clone();
    schema.add_internal_field(
        column.name(),
        column.data_type().clone(),
        column.column_id(),
    )?;
    meta.schema = Arc::new(schema);
    catalog
        .update_single_table_meta(
            &fixture.default_tenant(),
            UpdateTableMetaReq {
                table_id: table_info.ident.table_id,
                seq: MatchSeq::Exact(table_info.ident.seq),
                new_table_meta: meta,
                base_snapshot_location: FuseTable::try_from_table(table.as_ref())?.snapshot_loc(),
                lvt_check: None,
            },
            table_info,
        )
        .await?;
    let location = snapshot_location(&fixture, "t_meta").await?;
    for sql in [
        format!("SELECT a, b FROM {db}.t_meta ORDER BY a"),
        // The query of CHANGES refers to the stream columns by name.
        format!(
            "SELECT a, b, change$action FROM {db}.t_meta \
             CHANGES(INFORMATION => DEFAULT) AT (SNAPSHOT => '{start}') ORDER BY a"
        ),
        format!("INSERT INTO {db}.t_meta VALUES (4, 'v')"),
        format!("UPDATE {db}.t_meta SET b = 'w' WHERE a = 1"),
        format!("DELETE FROM {db}.t_meta WHERE a = 2"),
        format!(
            "MERGE INTO {db}.t_meta USING (SELECT 3 AS a, 'm' AS b) s ON t_meta.a = s.a \
             WHEN MATCHED THEN UPDATE SET t_meta.b = s.b"
        ),
        format!(
            "SETTINGS (enable_merge_into_row_fetch = 0) MERGE INTO {db}.t_meta \
             USING (SELECT 3 AS a, 'm' AS b) s ON t_meta.a = s.a \
             WHEN MATCHED THEN UPDATE SET t_meta.b = s.b"
        ),
        format!("OPTIMIZE TABLE {db}.t_meta COMPACT"),
    ] {
        assert_error(
            query(&fixture, &sql).await,
            ErrorCode::TABLE_SCHEMA_MISMATCH,
            &sql,
        );
    }
    assert_eq!(snapshot_location(&fixture, "t_meta").await?, location);
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.t_meta SET OPTIONS (change_tracking = false)"
        ))
        .await?;
    let sql = format!("SELECT a, b FROM {db}.t_meta ORDER BY a");
    let expected = [
        "+----------+----------+",
        "| Column 0 | Column 1 |",
        "+----------+----------+",
        "| 1        | 'x'      |",
        "| 2        | 'y'      |",
        "| 3        | 'z'      |",
        "+----------+----------+",
    ];
    assert_eq!(query(&fixture, &sql).await?, expected.join("\n"), "{sql}");
    Ok(())
}

#[test]
fn test_row_fetch_fetched_fields() {
    let schema = TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("b", TableDataType::String),
    ]);
    let cols_to_fetch = Projection::Columns(vec![1]);
    let field = |data_type| vec![DataField::new("1", data_type)];
    let check = |fields: &[DataField], need_wrap_nullable| {
        RowFetch::check_fetched_fields(&schema, &cols_to_fetch, fields, need_wrap_nullable)
    };

    assert!(check(&field(DataType::String), false).is_ok());
    assert!(check(&field(DataType::String.wrap_nullable()), true).is_ok());
    for (fields, need_wrap_nullable) in [
        (field(DataType::Number(NumberDataType::UInt64)), false),
        (field(DataType::String.wrap_nullable()), false),
        (field(DataType::String), true),
        (vec![], false),
    ] {
        let err = check(&fields, need_wrap_nullable).unwrap_err();
        assert_eq!(err.code(), ErrorCode::TABLE_SCHEMA_MISMATCH, "{fields:?}");
    }
}

/// The stream columns of the input of a [`StreamContext`] are looked up by name.
#[test]
fn test_stream_context_input_schema() {
    let [version, block_id, row_num] = [
        ORIGIN_VERSION_COL_NAME,
        ORIGIN_BLOCK_ID_COL_NAME,
        ORIGIN_BLOCK_ROW_NUM_COL_NAME,
    ]
    .map(|name| {
        STREAM_COLUMN_FACTORY
            .get_stream_column(name)
            .unwrap()
            .table_field()
    });
    let create = |fields: &[TableField]| {
        StreamContext::try_create_with_input_schema(
            FunctionContext::default(),
            &TableSchema {
                fields: fields.to_vec(),
                ..Default::default()
            },
            1,
            false,
            false,
        )
    };
    let a = TableField::new("a", TableDataType::Number(NumberDataType::Int32));
    let fields = [
        a.clone(),
        version.clone(),
        block_id.clone(),
        row_num.clone(),
    ];
    if let Err(err) = create(&fields) {
        panic!("{err}");
    }

    let user_version =
        TableField::new_from_column_id(ORIGIN_VERSION_COL_NAME, TableDataType::String, 1);
    let version_of_another_type = TableField::new_from_column_id(
        ORIGIN_VERSION_COL_NAME,
        TableDataType::String,
        ORIGIN_VERSION_COLUMN_ID,
    );
    let block_id_of_another_id =
        TableField::new_from_column_id(ORIGIN_BLOCK_ID_COL_NAME, block_id.data_type().clone(), 1);
    let mismatch = ErrorCode::TABLE_SCHEMA_MISMATCH;
    for (fields, code) in [
        // A table column of the same name comes before the stream column.
        (
            vec![
                a.clone(),
                user_version,
                version.clone(),
                block_id.clone(),
                row_num.clone(),
            ],
            mismatch,
        ),
        (
            vec![
                a.clone(),
                version_of_another_type,
                block_id.clone(),
                row_num.clone(),
            ],
            mismatch,
        ),
        (
            vec![
                a.clone(),
                version.clone(),
                block_id_of_another_id,
                row_num.clone(),
            ],
            mismatch,
        ),
        // A stream column is missing.
        (vec![a, version, block_id], ErrorCode::BAD_ARGUMENTS),
    ] {
        match create(&fields) {
            Ok(_) => panic!("{fields:?}"),
            Err(err) => assert_eq!(err.code(), code, "{fields:?}: {err}"),
        }
    }
}
