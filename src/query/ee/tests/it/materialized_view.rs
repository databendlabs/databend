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

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_refresh_database_enforces_cross_db_mv_source_select() -> anyhow::Result<()> {
    let meta = LocalMetaService::new_testing::<DatabendRuntime>("mv-batch-refresh-rbac").await?;
    let mut setup = EESetup::new();
    setup.config_mut().meta.endpoints = meta.get_cached_endpoints().await?;
    let f = TestFixture::setup_with_custom(setup).await?;
    let snaps = || async {
        let sql = "SELECT count(*) FROM fuse_snapshot('mv_rbac_dst', 'mv')";
        let b: Vec<_> = f.execute_query(sql).await?.try_collect().await?;
        Ok::<u64, anyhow::Error>(b[0].columns()[0].index(0).unwrap().to_string().parse()?)
    };
    let ref_db = || async {
        let q = "REFRESH DATABASE mv_rbac_dst";
        let b: Vec<_> = f.execute_query(q).await?.try_collect().await?;
        let c = |i| b[0].get_by_offset(i).index(0).unwrap();
        let s = |i| c(i).into_string().unwrap().to_string();
        Ok::<_, anyhow::Error>((s(1), s(7), c(9).into_string().ok().map(str::to_string)))
    };
    let s = f.default_session();
    let mut admin = s.get_current_user()?;
    admin.grants.grant_role("account_admin".into());
    let as_user = |u: UserInfo, role: &'static str| {
        let s = s.clone();
        async move {
            s.set_current_role_checked("public").await?;
            s.set_secondary_roles_checked(Some(vec![])).await?;
            s.set_authed_user(u, None).await?;
            s.set_current_role_checked(role).await?;
            Ok::<_, anyhow::Error>(())
        }
    };
    as_user(admin.clone(), "account_admin").await?;
    let ddl = "CREATE DATABASE mv_rbac_src; CREATE DATABASE mv_rbac_dst; CREATE TABLE mv_rbac_src.source(id INT) CHANGE_TRACKING = true; INSERT INTO mv_rbac_src.source VALUES (1); CREATE MATERIALIZED VIEW mv_rbac_dst.mv AS SELECT id FROM mv_rbac_src.source; INSERT INTO mv_rbac_src.source VALUES (2)";
    for sql in ddl.split(';') {
        f.execute_command(sql).await?;
    }
    assert_eq!(snaps().await?, 0);

    use UserPrivilegeType as P;
    let ctx = f.new_query_ctx().await?;
    let (t, cat) = (ctx.get_tenant(), ctx.get_default_catalog()?);
    let d0 = cat.get_database(&t, "mv_rbac_src").await?;
    let d1 = cat.get_database(&t, "mv_rbac_dst").await?;
    let src_db = d0.get_db_info().database_id.db_id;
    let dst_db = d1.get_db_info().database_id.db_id;
    let src_tbl = cat.get_table(&t, "mv_rbac_src", "source").await?.get_id();
    let mv_id = cat.get_table(&t, "mv_rbac_dst", "mv").await?.get_id();
    let g_db = |d| GrantObject::DatabaseById("default".into(), d);
    let g_tb = |d, i| GrantObject::TableById("default".into(), d, i);
    let gr = |u: &mut UserInfo, o, p: P| u.grants.grant_privileges(&o, p.into());

    let mut u_sup = UserInfo::new("mv_vc_super_no_sel", "%", AuthInfo::None);
    gr(&mut u_sup, GrantObject::Global, P::Super);
    gr(&mut u_sup, g_db(dst_db), P::Usage);
    as_user(u_sup, "public").await?;
    let vc_q = "REFRESH VIRTUAL COLUMN FOR mv_rbac_dst.mv WHERE id = 1 OVERWRITE";
    let deny = ErrorCode::PERMISSION_DENIED;
    assert_eq!(f.execute_command(vc_q).await.unwrap_err().code(), deny);

    let mut u = UserInfo::new("mv_dst_alter", "%", AuthInfo::None);
    u.grants
        .grant_privileges(&g_db(dst_db), (P::Usage | P::Alter | P::Select).into());
    u.grants
        .grant_privileges(&g_tb(dst_db, mv_id), (P::Select | P::Alter).into());
    as_user(u.clone(), "public").await?;
    let mv_q = "REFRESH mv_rbac_dst.mv";
    assert_eq!(f.execute_command(mv_q).await.unwrap_err().code(), deny);
    let (obj, st, msg) = ref_db().await?;
    assert!((&*obj, &*st) == ("mv", "FAILED") && msg.unwrap().contains("Permission denied"));

    as_user(admin.clone(), "account_admin").await?;
    assert_eq!(snaps().await?, 0);
    gr(&mut u, g_db(src_db), P::Usage);
    gr(&mut u, g_tb(src_db, src_tbl), P::Select);
    as_user(u, "public").await?;
    assert_eq!(ref_db().await?, ("mv".into(), "REFRESHED".into(), None));
    as_user(admin, "account_admin").await?;
    assert_eq!(snaps().await?, 1);
    Ok(())
}
