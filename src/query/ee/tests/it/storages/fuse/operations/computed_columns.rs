// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use databend_common_config::MetaConfig;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::schema::SecurityPolicyColumnMap;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_meta_store::MetaStoreProvider;
use databend_common_storages_fuse::FuseTable;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_meta_client::types::MatchSeq;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::*;
use futures::TryStreamExt;

#[tokio::test(flavor = "multi_thread")]
async fn test_computed_column() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;

    fixture.create_default_database().await?;
    fixture.create_computed_table().await?;

    let db = fixture.default_db_name();
    let tbl = fixture.default_table_name();
    for i in 0..2 {
        let table = fixture.latest_default_table().await?;
        let num_blocks = 1;
        let stream = TestFixture::gen_computed_sample_blocks_stream(num_blocks, i);

        let blocks = stream.try_collect().await?;
        fixture
            .append_commit_blocks(table.clone(), blocks, false, true)
            .await?;
    }

    // insert
    {
        let query = format!("select * from {}.{} order by id", db, tbl);
        let expected = vec![
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| Column 0 | Column 1 | Column 2 | Column 3 | Column 4 | Column 5 | Column 6 |",
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| 0        | '0-0-s'  | 'S-0-0'  | 2        | 3        | 's-0-0'  | 0        |",
            "| 1        | '1-0-s'  | 'S-0-1'  | 3        | 6        | 's-0-1'  | 1        |",
            "| 2        | '2-0-s'  | 'S-0-2'  | 4        | 9        | 's-0-2'  | 2        |",
            "| 3        | '0-1-s'  | 'S-1-0'  | 12       | 33       | 's-1-0'  | 10       |",
            "| 4        | '1-1-s'  | 'S-1-1'  | 13       | 36       | 's-1-1'  | 11       |",
            "| 5        | '2-1-s'  | 'S-1-2'  | 14       | 39       | 's-1-2'  | 12       |",
            "+----------+----------+----------+----------+----------+----------+----------+",
        ];
        expects_ok(
            "check insert computed columns",
            fixture.execute_query(query.as_str()).await,
            expected,
        )
        .await?;
    }

    // update
    {
        let update = format!("update {}.{} set c = 'abc', d = 100 where id = 0", db, tbl);
        fixture.execute_command(&update).await?;

        let query = format!("select * from {}.{} order by id", db, tbl);
        let expected = vec![
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| Column 0 | Column 1 | Column 2 | Column 3 | Column 4 | Column 5 | Column 6 |",
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| 0        | 'cba'    | 'ABC'    | 102      | 303      | 'abc'    | 100      |",
            "| 1        | '1-0-s'  | 'S-0-1'  | 3        | 6        | 's-0-1'  | 1        |",
            "| 2        | '2-0-s'  | 'S-0-2'  | 4        | 9        | 's-0-2'  | 2        |",
            "| 3        | '0-1-s'  | 'S-1-0'  | 12       | 33       | 's-1-0'  | 10       |",
            "| 4        | '1-1-s'  | 'S-1-1'  | 13       | 36       | 's-1-1'  | 11       |",
            "| 5        | '2-1-s'  | 'S-1-2'  | 14       | 39       | 's-1-2'  | 12       |",
            "+----------+----------+----------+----------+----------+----------+----------+",
        ];
        expects_ok(
            "check update computed columns",
            fixture.execute_query(query.as_str()).await,
            expected,
        )
        .await?;

        let update = format!("update {}.{} set c = 'xyz', d = 30 where b1 = 12", db, tbl);
        fixture.execute_command(&update).await?;

        let query = format!("select * from {}.{} order by id", db, tbl);
        let expected = vec![
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| Column 0 | Column 1 | Column 2 | Column 3 | Column 4 | Column 5 | Column 6 |",
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| 0        | 'cba'    | 'ABC'    | 102      | 303      | 'abc'    | 100      |",
            "| 1        | '1-0-s'  | 'S-0-1'  | 3        | 6        | 's-0-1'  | 1        |",
            "| 2        | '2-0-s'  | 'S-0-2'  | 4        | 9        | 's-0-2'  | 2        |",
            "| 3        | 'zyx'    | 'XYZ'    | 32       | 93       | 'xyz'    | 30       |",
            "| 4        | '1-1-s'  | 'S-1-1'  | 13       | 36       | 's-1-1'  | 11       |",
            "| 5        | '2-1-s'  | 'S-1-2'  | 14       | 39       | 's-1-2'  | 12       |",
            "+----------+----------+----------+----------+----------+----------+----------+",
        ];
        expects_ok(
            "check update computed columns",
            fixture.execute_query(query.as_str()).await,
            expected,
        )
        .await?;
    }

    // delete
    {
        let delete = format!("delete from {}.{} where id >= 4", db, tbl);
        fixture.execute_command(&delete).await?;

        let query = format!("select * from {}.{} order by id", db, tbl);
        let expected = vec![
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| Column 0 | Column 1 | Column 2 | Column 3 | Column 4 | Column 5 | Column 6 |",
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| 0        | 'cba'    | 'ABC'    | 102      | 303      | 'abc'    | 100      |",
            "| 1        | '1-0-s'  | 'S-0-1'  | 3        | 6        | 's-0-1'  | 1        |",
            "| 2        | '2-0-s'  | 'S-0-2'  | 4        | 9        | 's-0-2'  | 2        |",
            "| 3        | 'zyx'    | 'XYZ'    | 32       | 93       | 'xyz'    | 30       |",
            "+----------+----------+----------+----------+----------+----------+----------+",
        ];
        expects_ok(
            "check delete computed columns",
            fixture.execute_query(query.as_str()).await,
            expected,
        )
        .await?;

        let delete = format!("delete from {}.{} where b1 = 3 or b2 = 9", db, tbl);
        fixture.execute_command(&delete).await?;

        let query = format!("select * from {}.{} order by id", db, tbl);
        let expected = vec![
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| Column 0 | Column 1 | Column 2 | Column 3 | Column 4 | Column 5 | Column 6 |",
            "+----------+----------+----------+----------+----------+----------+----------+",
            "| 0        | 'cba'    | 'ABC'    | 102      | 303      | 'abc'    | 100      |",
            "| 3        | 'zyx'    | 'XYZ'    | 32       | 93       | 'xyz'    | 30       |",
            "+----------+----------+----------+----------+----------+----------+----------+",
        ];
        expects_ok(
            "check delete computed columns",
            fixture.execute_query(query.as_str()).await,
            expected,
        )
        .await?;
    }

    Ok(())
}

// Before ADD COLUMN checked it, a table could get a computed column reading a masked
// column. SQL cannot create this state anymore, so attach the policy through the metadata.
#[tokio::test(flavor = "multi_thread")]
async fn test_masking_beside_legacy_computed_column() -> anyhow::Result<()> {
    // Catalog metadata and policy APIs must share one Meta service, as they do in production.
    let meta = MetaStoreProvider::new(MetaConfig::default().to_meta_grpc_client_conf())
        .create_default_meta_store()
        .await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.inner().endpoints.clone();
    let fixture = TestFixture::setup_with_custom(setup).await?;
    for sql in [
        "CREATE DATABASE legacy_mask",
        "CREATE TABLE legacy_mask.t(a STRING, b STRING, c STRING NULL AS (a) STORED)",
        "CREATE TABLE legacy_mask.holder(v STRING)",
        "CREATE MASKING POLICY legacy_mask_p AS (val STRING) RETURNS STRING -> '***'",
        "ALTER TABLE legacy_mask.holder MODIFY COLUMN v SET MASKING POLICY legacy_mask_p",
    ] {
        fixture.execute_command(sql).await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let holder = catalog.get_table(&tenant, "legacy_mask", "holder").await?;
    let policy_id = holder.get_table_info().meta.column_mask_policy_columns_ids[&0].policy_id;
    let table = catalog.get_table(&tenant, "legacy_mask", "t").await?;
    let info = table.get_table_info();
    let a = table.schema().field_with_name("a")?.column_id;
    let mut new_meta = info.meta.clone();
    new_meta
        .column_mask_policy_columns_ids
        .insert(a, SecurityPolicyColumnMap::new(policy_id, vec![a]));
    catalog
        .update_single_table_meta(
            &tenant,
            UpdateTableMetaReq {
                table_id: info.ident.table_id,
                seq: MatchSeq::Exact(info.ident.seq),
                new_table_meta: new_meta,
                base_snapshot_location: FuseTable::try_from_table(table.as_ref())?.snapshot_loc(),
                lvt_check: None,
            },
            info,
        )
        .await?;

    // `c` reads `a`, not `b`: masking `b` is unaffected.
    fixture
        .execute_command(
            "ALTER TABLE legacy_mask.t MODIFY COLUMN b SET MASKING POLICY legacy_mask_p",
        )
        .await?;
    // Setting the policy of `a` again still meets `c`.
    let err = fixture
        .execute_command(
            "ALTER TABLE legacy_mask.t MODIFY COLUMN a SET MASKING POLICY legacy_mask_p",
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::ALTER_TABLE_ERROR, "{err}");
    assert!(err.message().contains("Computed column 'c'"), "{err}");
    Ok(())
}
