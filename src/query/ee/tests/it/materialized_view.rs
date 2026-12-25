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

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_meta_api::TableApi;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::OPT_KEY_MATERIALIZED_VIEW_COUNT;
use databend_common_meta_app::schema::OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON;
use databend_common_meta_app::schema::RenameTableReq;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_meta_store::LocalMetaService;
use databend_common_users::UserApiProvider;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_meta_client::types::MatchSeq;
use databend_meta_runtime::DatabendRuntime;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_storages_common_table_meta::table::MATERIALIZED_VIEW_SOURCE_SCHEMA_CHANGED_REASON;
use futures_util::TryStreamExt;

#[tokio::test(flavor = "multi_thread")]
async fn test_materialized_view_revoke_all_legacy_grants() -> anyhow::Result<()> {
    let meta = LocalMetaService::new_testing::<DatabendRuntime>("mv-legacy-grants").await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.get_cached_endpoints().await?;
    let fixture = TestFixture::setup_with_custom(setup).await?;
    for sql in [
        "CREATE DATABASE mv_legacy_grants",
        "CREATE TABLE mv_legacy_grants.source(c INT) CHANGE_TRACKING = true",
        "CREATE MATERIALIZED VIEW mv_legacy_grants.mv AS SELECT c FROM mv_legacy_grants.source",
        "CREATE ROLE mv_legacy_reader",
    ] {
        fixture.execute_command(sql).await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let db_id = catalog
        .get_database(&tenant, "mv_legacy_grants")
        .await?
        .get_db_info()
        .database_id
        .db_id;
    let table_id = catalog
        .get_table(&tenant, "mv_legacy_grants", "mv")
        .await?
        .get_id();
    let users = UserApiProvider::instance();
    // Old GRANT ALL accepted table privileges on MVs. Seed persisted grants through
    // the same API, since the explicit MV syntax intentionally cannot create them.
    for object in [
        GrantObject::TableById("default".into(), db_id, table_id),
        GrantObject::Table("default".into(), "mv_legacy_grants".into(), "mv".into()),
    ] {
        let privileges = object.available_privileges(false);
        users
            .grant_privileges_to_role(&tenant, "mv_legacy_reader", object, privileges)
            .await?;
    }
    let before = users.get_role(&tenant, "mv_legacy_reader".into()).await?;
    assert_eq!(before.grants.entries().len(), 2);
    fixture
        .execute_command(
            "REVOKE ALL ON MATERIALIZED VIEW mv_legacy_grants.mv FROM ROLE mv_legacy_reader",
        )
        .await?;
    let after = users.get_role(&tenant, "mv_legacy_reader".into()).await?;
    assert!(after.grants.entries().is_empty(), "{:?}", after.grants);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_materialized_view_rejects_source_moved_across_databases() -> anyhow::Result<()> {
    let meta = LocalMetaService::new_testing::<DatabendRuntime>("mv-moved-source").await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.get_cached_endpoints().await?;
    let fixture = TestFixture::setup_with_custom(setup).await?;
    for sql in [
        "CREATE DATABASE mv_moved_old",
        "CREATE DATABASE mv_moved_new",
        "CREATE TABLE mv_moved_old.t(id INT) CHANGE_TRACKING = true",
    ] {
        fixture.execute_command(sql).await?;
    }
    // The binder has rejected cross-database RENAME TABLE since #14098; older versions moved the
    // table without updating its recorded database id. Seed that state through the catalog.
    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    ctx.get_default_catalog()?
        .rename_table(RenameTableReq {
            if_exists: false,
            name_ident: TableNameIdent {
                tenant: tenant.clone(),
                db_name: "mv_moved_old".to_string(),
                table_name: "t".to_string(),
            },
            new_db_name: "mv_moved_new".to_string(),
            new_table_name: "t".to_string(),
        })
        .await?;

    let error = fixture
        .execute_command(
            "CREATE MATERIALIZED VIEW mv_moved_new.mv AS SELECT id FROM mv_moved_new.t WHERE 1 = 1",
        )
        .await
        .unwrap_err();
    assert_eq!(
        ErrorCode::INVALID_MATERIALIZED_VIEW,
        error.code(),
        "{error}"
    );
    Ok(())
}

/// Clear the invalid reason of MV `mv_id`, as if the write after source DDL was lost.
async fn clear_mv_invalid_reason(mv_id: u64) -> anyhow::Result<()> {
    UserApiProvider::instance()
        .get_meta_store_client()
        .upsert_table_option(UpsertTableOptionReq {
            table_id: mv_id,
            seq: MatchSeq::Any,
            options: HashMap::from([(OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON.to_string(), None)]),
        })
        .await?;
    Ok(())
}

async fn mv_invalid_reason(fixture: &TestFixture, mv_id: u64) -> anyhow::Result<Option<String>> {
    let ctx = fixture.new_query_ctx().await?;
    let table_meta = ctx
        .get_default_catalog()?
        .get_table_meta_by_id(mv_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("materialized view {mv_id} must exist"))?;
    Ok(table_meta
        .data
        .materialized_view_invalid_reason()
        .map(str::to_string))
}

/// A column change whose invalid reason was lost: reads reject it, and REFRESH records it while
/// the definition still binds; once it no longer binds, both fail without recording it.
#[tokio::test(flavor = "multi_thread")]
async fn test_materialized_view_lost_invalid_reason() -> anyhow::Result<()> {
    let meta = LocalMetaService::new_testing::<DatabendRuntime>("mv-lost-reason").await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.get_cached_endpoints().await?;
    let fixture = TestFixture::setup_with_custom(setup).await?;
    for sql in [
        "CREATE DATABASE mv_reason",
        // Empty, so a type change does not rewrite the data, which CHANGE_TRACKING rejects.
        "CREATE TABLE mv_reason.source(a INT, b INT) CHANGE_TRACKING = true",
        "CREATE MATERIALIZED VIEW mv_reason.mv AS SELECT a, b FROM mv_reason.source WHERE a > 0",
        "REFRESH MATERIALIZED VIEW mv_reason.mv",
    ] {
        fixture.execute_command(sql).await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    let mv_id = ctx
        .get_default_catalog()?
        .get_table(&ctx.get_tenant(), "mv_reason", "mv")
        .await?
        .get_id();
    let select = "SELECT * FROM mv_reason.mv";
    let refresh = "REFRESH MATERIALIZED VIEW mv_reason.mv";

    fixture
        .execute_command("ALTER TABLE mv_reason.source MODIFY COLUMN b BIGINT")
        .await?;
    clear_mv_invalid_reason(mv_id).await?;
    for sql in [select, refresh] {
        let error = fixture.execute_command(sql).await.unwrap_err();
        assert_eq!(
            ErrorCode::INVALID_MATERIALIZED_VIEW,
            error.code(),
            "{error}"
        );
    }
    assert_eq!(
        mv_invalid_reason(&fixture, mv_id).await?.as_deref(),
        Some(MATERIALIZED_VIEW_SOURCE_SCHEMA_CHANGED_REASON)
    );

    fixture
        .execute_command("ALTER TABLE mv_reason.source RENAME COLUMN b TO b2")
        .await?;
    clear_mv_invalid_reason(mv_id).await?;
    for sql in [select, refresh] {
        let error = fixture.execute_command(sql).await.unwrap_err();
        assert_eq!(
            ErrorCode::INVALID_MATERIALIZED_VIEW,
            error.code(),
            "{error}"
        );
    }
    assert_eq!(mv_invalid_reason(&fixture, mv_id).await?, None);
    Ok(())
}

async fn source_mv_count(fixture: &TestFixture, table_id: u64) -> anyhow::Result<Option<u64>> {
    let ctx = fixture.new_query_ctx().await?;
    let table_meta = ctx
        .get_default_catalog()?
        .get_table_meta_by_id(table_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("table {table_id} must exist"))?;
    Ok(table_meta.data.materialized_view_count())
}

/// Whether the plan of `sql` reads materialized view `mv`.
async fn reads_mv(fixture: &TestFixture, sql: &str, mv: &str) -> anyhow::Result<bool> {
    let blocks = fixture
        .execute_query(&format!("EXPLAIN {sql}"))
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    let block = DataBlock::concat(&blocks)?;
    let explain = (0..block.num_rows())
        .map(|row| block.columns()[0].index(row).unwrap().to_string())
        .collect::<Vec<_>>()
        .join("\n");
    Ok(explain.contains(&format!("table: default.mv_count.{mv}")))
}

/// A source table records how many MVs read it, so a query on a table without MV skips listing
/// them, and a table of an older version, which records none, gets the count at its next commit.
#[tokio::test(flavor = "multi_thread")]
async fn test_materialized_view_count_of_source() -> anyhow::Result<()> {
    let meta = LocalMetaService::new_testing::<DatabendRuntime>("mv-count").await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.get_cached_endpoints().await?;
    let fixture = TestFixture::setup_with_custom(setup).await?;
    for sql in [
        "CREATE DATABASE mv_count",
        "CREATE TABLE mv_count.source(a INT, b INT)",
        "INSERT INTO mv_count.source SELECT number % 3, number FROM numbers(3000)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    let source_id = ctx
        .get_default_catalog()?
        .get_table(&ctx.get_tenant(), "mv_count", "source")
        .await?
        .get_id();
    let query = "SELECT a, sum(b) FROM mv_count.source GROUP BY a";
    assert_eq!(source_mv_count(&fixture, source_id).await?, Some(0));

    for sql in [
        "CREATE MATERIALIZED VIEW mv_count.mv AS SELECT a, sum(b) AS s FROM mv_count.source GROUP BY a",
        "REFRESH MATERIALIZED VIEW mv_count.mv",
    ] {
        fixture.execute_command(sql).await?;
    }
    assert_eq!(source_mv_count(&fixture, source_id).await?, Some(1));
    assert!(reads_mv(&fixture, query, "mv").await?);

    // A source of an older version records no count: its MVs are listed, and its next commit
    // records the count.
    UserApiProvider::instance()
        .get_meta_store_client()
        .upsert_table_option(UpsertTableOptionReq {
            table_id: source_id,
            seq: MatchSeq::Any,
            options: HashMap::from([(OPT_KEY_MATERIALIZED_VIEW_COUNT.to_string(), None)]),
        })
        .await?;
    assert_eq!(source_mv_count(&fixture, source_id).await?, None);
    fixture
        .execute_command("REFRESH MATERIALIZED VIEW mv_count.mv")
        .await?;
    assert!(reads_mv(&fixture, query, "mv").await?);
    fixture
        .execute_command("INSERT INTO mv_count.source VALUES (1, 1)")
        .await?;
    assert_eq!(source_mv_count(&fixture, source_id).await?, Some(1));

    fixture
        .execute_command("DROP MATERIALIZED VIEW mv_count.mv")
        .await?;
    assert_eq!(source_mv_count(&fixture, source_id).await?, Some(0));
    Ok(())
}

fn decode_refresh_outcomes(blocks: &[DataBlock]) -> Vec<(String, String, Option<String>)> {
    let mut out = Vec::new();
    for block in blocks {
        for r in 0..block.num_rows() {
            let get_str = |c: usize| {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::String(s) => s.to_string(),
                    other => panic!("expected String at col {c}, got {other:?}"),
                }
            };
            let err_val = block.get_by_offset(9).value();
            let err = match unsafe { err_val.index_unchecked(r) } {
                ScalarRef::Null => None,
                ScalarRef::String(s) => Some(s.to_string()),
                other => panic!("expected Nullable(String) at col 9, got {other:?}"),
            };
            out.push((get_str(1), get_str(7), err));
        }
    }
    out
}

async fn count_mv_snapshots(fixture: &TestFixture, db: &str, mv: &str) -> anyhow::Result<u64> {
    let blocks = fixture
        .execute_query(&format!(
            "SELECT count(*) FROM fuse_snapshot('{db}', '{mv}')"
        ))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let val = blocks[0].columns()[0].index(0).unwrap();
    Ok(val.to_string().parse::<u64>()?)
}

/// Database-scoped refreshes (`REFRESH DATABASE` / `REFRESH TABLES FROM`) must check `SELECT`
/// privileges on every MV source table before executing incremental/full MV refresh.
#[tokio::test(flavor = "multi_thread")]
async fn test_batch_refresh_database_enforces_cross_db_mv_source_select() -> anyhow::Result<()> {
    let meta = LocalMetaService::new_testing::<DatabendRuntime>("mv-batch-refresh-rbac").await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.get_cached_endpoints().await?;
    let fixture = TestFixture::setup_with_custom(setup).await?;

    let session = fixture.default_session();
    let mut admin = session.get_current_user()?;
    admin.grants.grant_role("account_admin".to_string());
    session.set_authed_user(admin.clone(), None).await?;
    session.set_current_role_checked("account_admin").await?;

    for sql in [
        "CREATE DATABASE mv_rbac_src",
        "CREATE DATABASE mv_rbac_dst",
        "CREATE TABLE mv_rbac_src.source(id INT) CHANGE_TRACKING = true",
        "INSERT INTO mv_rbac_src.source VALUES (1)",
        "CREATE MATERIALIZED VIEW mv_rbac_dst.mv AS SELECT id FROM mv_rbac_src.source",
        "INSERT INTO mv_rbac_src.source VALUES (2)",
    ] {
        fixture.execute_command(sql).await?;
    }
    assert_eq!(count_mv_snapshots(&fixture, "mv_rbac_dst", "mv").await?, 0);

    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let src_db_id = catalog
        .get_database(&tenant, "mv_rbac_src")
        .await?
        .get_db_info()
        .database_id
        .db_id;
    let src_table_id = catalog
        .get_table(&tenant, "mv_rbac_src", "source")
        .await?
        .get_id();
    let dst_db_id = catalog
        .get_database(&tenant, "mv_rbac_dst")
        .await?
        .get_db_info()
        .database_id
        .db_id;
    let mv_id = catalog
        .get_table(&tenant, "mv_rbac_dst", "mv")
        .await?
        .get_id();

    // Switch to a restricted user with ALTER + SELECT on `mv_rbac_dst` and `mv`,
    // but NO SELECT on `mv_rbac_src.source`.
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    let mut dst_alter = UserInfo::new("mv_dst_alter", "%", AuthInfo::None);
    let dst_db_grant = GrantObject::DatabaseById("default".into(), dst_db_id);
    for priv_type in [
        UserPrivilegeType::Usage,
        UserPrivilegeType::Alter,
        UserPrivilegeType::Select,
    ] {
        dst_alter
            .grants
            .grant_privileges(&dst_db_grant, priv_type.into());
    }
    let mv_grant = GrantObject::TableById("default".into(), dst_db_id, mv_id);
    for priv_type in [UserPrivilegeType::Select, UserPrivilegeType::Alter] {
        dst_alter
            .grants
            .grant_privileges(&mv_grant, priv_type.into());
    }
    session.set_authed_user(dst_alter.clone(), None).await?;

    // Direct object refresh fails upfront with PERMISSION_DENIED.
    let direct_err = fixture
        .execute_command("REFRESH mv_rbac_dst.mv")
        .await
        .unwrap_err();
    assert_eq!(
        direct_err.code(),
        ErrorCode::PERMISSION_DENIED,
        "{direct_err}"
    );

    // Batch refreshes isolate `mv` as FAILED with Permission denied without refreshing it.
    for sql in [
        "REFRESH DATABASE mv_rbac_dst",
        "REFRESH TABLES FROM mv_rbac_dst",
    ] {
        let blocks = fixture
            .execute_query(sql)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let outcomes = decode_refresh_outcomes(&blocks);
        assert_eq!(outcomes.len(), 1, "{sql}: {outcomes:?}");
        assert_eq!(outcomes[0].0, "mv");
        assert_eq!(outcomes[0].1, "FAILED");
        let msg = outcomes[0].2.as_deref().unwrap_or_default();
        assert!(
            msg.contains("Permission denied"),
            "expected Permission denied in {sql}, got: {msg}"
        );
    }

    // Verify `mv_rbac_dst.mv` did not advance while unauthorized.
    session.set_authed_user(admin.clone(), None).await?;
    session.set_current_role_checked("account_admin").await?;
    assert_eq!(count_mv_snapshots(&fixture, "mv_rbac_dst", "mv").await?, 0);

    // Grant SELECT on `mv_rbac_src.source` and re-run batch refresh: `mv` now converges!
    let src_db_grant = GrantObject::DatabaseById("default".into(), src_db_id);
    dst_alter
        .grants
        .grant_privileges(&src_db_grant, UserPrivilegeType::Usage.into());
    let src_tbl_grant = GrantObject::TableById("default".into(), src_db_id, src_table_id);
    dst_alter
        .grants
        .grant_privileges(&src_tbl_grant, UserPrivilegeType::Select.into());
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    session.set_authed_user(dst_alter, None).await?;

    let blocks_ok = fixture
        .execute_query("REFRESH DATABASE mv_rbac_dst")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let outcomes_ok = decode_refresh_outcomes(&blocks_ok);
    assert_eq!(outcomes_ok.len(), 1);
    assert_eq!(outcomes_ok[0].0, "mv");
    assert_eq!(outcomes_ok[0].1, "REFRESHED");
    assert!(outcomes_ok[0].2.is_none());

    session.set_authed_user(admin, None).await?;
    session.set_current_role_checked("account_admin").await?;
    assert_eq!(count_mv_snapshots(&fixture, "mv_rbac_dst", "mv").await?, 1);
    Ok(())
}
