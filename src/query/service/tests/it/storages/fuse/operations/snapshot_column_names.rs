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
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::block_debug::pretty_format_blocks;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::UpdateTableMetaReq;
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
            "CREATE TABLE {db}.t(a INT, b STRING) CHANGE_TRACKING = true"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t VALUES (1, 'x'), (2, 'y'), (3, 'z')"
        ))
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    let table = catalog.get_table(&ctx.get_tenant(), &db, "t").await?;
    let table = FuseTable::try_from_table(table.as_ref())?;
    let mut snapshot = TableSnapshot::try_from_previous(
        table.read_table_snapshot().await?.unwrap(),
        None,
        None,
        TestFixture::default_table_meta_timestamps(),
    )?;
    let string = TableDataType::String.wrap_nullable();
    snapshot.schema.add_columns(&[
        TableField::new("_origin_version", string.clone()),
        TableField::new("_row_id", string),
    ])?;
    let snapshot_id = snapshot.snapshot_id.simple().to_string();
    let schema = Arc::new(snapshot.schema.clone());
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

    // Time travel reads the table with the schema of the snapshot.
    let at = format!("{db}.t AT (SNAPSHOT => '{snapshot_id}')");
    let sql = format!("SELECT a, b, _row_id FROM {at} ORDER BY a LIMIT 1");
    let expected = [
        "+----------+----------+----------+",
        "| Column 0 | Column 1 | Column 2 |",
        "+----------+----------+----------+",
        "| 1        | 'x'      | NULL     |",
        "+----------+----------+----------+",
    ];
    assert_eq!(query(&fixture, &sql).await?, expected.join("\n"), "{sql}");
    let sql = format!("SELECT a, _origin_version FROM {at} ORDER BY a LIMIT 1");
    assert_error(query(&fixture, &sql).await, ErrorCode::SEMANTIC_ERROR, &sql);
    // Lazy row fetch needs the row id of the table, but the name is taken by the column.
    for sql in [
        format!("SELECT a, b FROM {at} WHERE _row_id IS NULL ORDER BY a LIMIT 1"),
        format!("SELECT * FROM {at} ORDER BY _row_id LIMIT 1"),
    ] {
        assert_error(
            query(&fixture, &sql).await,
            ErrorCode::TABLE_SCHEMA_MISMATCH,
            &sql,
        );
    }

    // The table meta takes the schema of the snapshot, as ATTACH TABLE does. Mutations read
    // the stream columns of the table.
    let table = table.refresh(ctx.as_ref()).await?;
    let table_info = table.get_table_info();
    let mut meta = table_info.meta.clone();
    meta.schema = schema;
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
    for sql in [
        format!("UPDATE {db}.t SET b = 'w' WHERE a = 1"),
        format!("DELETE FROM {db}.t WHERE a = 2"),
        format!(
            "MERGE INTO {db}.t USING (SELECT 3 AS a, 'm' AS b) s ON t.a = s.a \
             WHEN MATCHED THEN UPDATE SET t.b = s.b"
        ),
        // Without row fetch, the scan reads the table column and the stream column.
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
    let sql = format!("SELECT a, b FROM {db}.t ORDER BY a");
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
    );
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

    // A table meta with the column: the queries do not take the table column for the stream
    // column, which has the same name and column id.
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
    );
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
    for sql in [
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
    ] {
        assert_error(
            query(&fixture, &sql).await,
            ErrorCode::TABLE_SCHEMA_MISMATCH,
            &sql,
        );
    }
    // The query of CHANGES refers to the stream columns by name.
    let sql = format!(
        "SELECT a, b, change$action FROM {db}.t_meta \
         CHANGES(INFORMATION => DEFAULT) AT (SNAPSHOT => '{start}') ORDER BY a"
    );
    assert_error(query(&fixture, &sql).await, ErrorCode::SEMANTIC_ERROR, &sql);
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
