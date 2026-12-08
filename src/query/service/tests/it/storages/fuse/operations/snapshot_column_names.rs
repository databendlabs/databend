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

use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::block_debug::pretty_format_blocks;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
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

/// Commits a snapshot of table `t` whose schema has the extra `columns`, as a snapshot written
/// outside of Databend would, and returns its id.
async fn commit_snapshot_with_columns(
    fixture: &TestFixture,
    columns: &[TableField],
) -> anyhow::Result<String> {
    let ctx = fixture.new_query_ctx().await?;
    let table = ctx
        .get_catalog("default")
        .await?
        .get_table(&ctx.get_tenant(), &fixture.default_db_name(), "t")
        .await?;
    let table = FuseTable::try_from_table(table.as_ref())?;
    let mut snapshot = TableSnapshot::try_from_previous(
        table.read_table_snapshot().await?.unwrap(),
        None,
        None,
        TestFixture::default_table_meta_timestamps(),
    )?;
    snapshot.schema.fields.extend_from_slice(columns);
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
    // The commit puts the snapshot into the cache, read it from storage.
    let table = table.refresh(ctx.as_ref()).await?;
    let location = FuseTable::try_from_table(table.as_ref())?
        .snapshot_loc()
        .unwrap();
    FuseCaches::instance().snapshots.evict(&location);
    Ok(snapshot_id)
}

/// Stream columns and internal columns are appended to the table schema and looked up by
/// name, so the snapshot reader rejects a table column that takes the name or the column id
/// of one of them. DDL rejects these names and never allocates these column ids.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_columns_named_as_appended_columns() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    let string = TableDataType::String.wrap_nullable();
    let cases = [
        // The names of a stream column and of the row id column.
        vec![
            TableField::new_from_column_id(ORIGIN_VERSION_COL_NAME, string.clone(), 2),
            TableField::new_from_column_id(ROW_ID_COL_NAME, string.clone(), 3),
        ],
        // The name and the column id of a stream column.
        vec![TableField::new_from_column_id(
            ORIGIN_VERSION_COL_NAME,
            string.clone(),
            ORIGIN_VERSION_COLUMN_ID,
        )],
        // The column id of a stream column.
        vec![TableField::new_from_column_id(
            "v",
            string,
            ORIGIN_VERSION_COLUMN_ID,
        )],
    ];
    for columns in cases {
        fixture
            .execute_command(&format!(
                "CREATE OR REPLACE TABLE {db}.t(a INT, b STRING) CHANGE_TRACKING = true"
            ))
            .await?;
        fixture
            .execute_command(&format!("INSERT INTO {db}.t VALUES (1, 'x'), (2, 'y')"))
            .await?;
        let snapshot_id = commit_snapshot_with_columns(&fixture, &columns).await?;
        for sql in [
            format!("SELECT a, b FROM {db}.t ORDER BY a"),
            format!("SELECT a, b FROM {db}.t AT (SNAPSHOT => '{snapshot_id}') ORDER BY a"),
            format!("UPDATE {db}.t SET b = 'w' WHERE a = 1"),
            format!("DELETE FROM {db}.t WHERE a = 2"),
            format!(
                "MERGE INTO {db}.t USING (SELECT 1 AS a, 'm' AS b) s ON t.a = s.a \
                 WHEN MATCHED THEN UPDATE SET t.b = s.b"
            ),
            format!("INSERT INTO {db}.t VALUES (3, 'z')"),
            format!("OPTIMIZE TABLE {db}.t COMPACT"),
        ] {
            assert_error(query(&fixture, &sql).await, ErrorCode::STORAGE_OTHER, &sql);
        }
    }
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
