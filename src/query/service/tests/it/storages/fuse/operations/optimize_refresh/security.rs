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

use databend_common_catalog::session_type::SessionType;
use databend_common_exception::ErrorCode;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeSet;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::SetSecurityPolicyAction;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReq;
use databend_common_meta_app::schema::SetTableRowAccessPolicyReq;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_sql::Planner;
use databend_common_version::BUILD_INFO;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::InterpreterFactory;
use databend_query::interpreters::InterpreterPtr;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::expects_err;
use databend_query::test_kits::set_meta_user;

use super::fixture::exec_on;
use super::fixture::fuse_table;
use super::fixture::optimize_rows;
use super::fixture::query_u64_row_on;
use super::fixture::segment_blocks;
use super::fixture::setup_fixture;
use super::fixture::snapshot_segments;

async fn authorize(
    session: &Arc<Session>,
    sql: &str,
) -> anyhow::Result<(Arc<QueryContext>, InterpreterPtr)> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
    let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
    Ok((ctx, interpreter))
}

async fn become_account_admin(session: &Arc<Session>) -> anyhow::Result<UserInfo> {
    let mut admin = session.get_current_user()?;
    admin.grants.grant_role("account_admin".into());
    session.set_authed_user(admin.clone(), None).await?;
    session.set_current_role_checked("account_admin").await?;
    Ok(admin)
}

async fn login_as(
    session: &Arc<Session>,
    name: &'static str,
    grants: Vec<(GrantObject, UserPrivilegeSet)>,
) -> anyhow::Result<()> {
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    let mut user = UserInfo::new(name, "%", AuthInfo::None);
    for (object, privileges) in grants {
        user.grants.grant_privileges(&object, privileges);
    }
    set_meta_user(session, user).await?;
    Ok(())
}

/// Every maintenance plan (single-stage, multi-stage, database-scoped batch, and temp-table
/// shadowed resolution) pins the exact database ID, table ID, and temporary status checked during
/// authorization and rejects swaps, renames, drop-recreates, or temp-table drops before execution.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_target_pinning_blocks_swaps_renames_and_temp_shadowing() -> anyhow::Result<()>
{
    use UserPrivilegeType as Privilege;

    let (fixture, db) = setup_fixture().await?;
    let default_session = fixture.default_session();
    let admin = become_account_admin(&default_session).await?;

    for sql in [
        "CREATE DATABASE db_allowed",
        "CREATE DATABASE db_private",
        "CREATE TABLE db_private.t (id INT, body STRING)",
        "INSERT INTO db_private.t VALUES (1, 'secret')",
        "CREATE ASYNC INVERTED INDEX idx ON db_private.t(body)",
        "CREATE TABLE t (id INT) CLUSTER BY (id)",
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t VALUES (2)",
        "CREATE TABLE t_other (id INT) CLUSTER BY (id)",
        "INSERT INTO t_other VALUES (1)",
        "INSERT INTO t_other VALUES (2)",
        "CREATE TABLE t_shadow (id INT, body STRING)",
        "INSERT INTO t_shadow VALUES (1, 'protected_1')",
        "INSERT INTO t_shadow VALUES (2, 'protected_2')",
        "CREATE ASYNC INVERTED INDEX idx_shadow ON t_shadow(body)",
    ] {
        fixture.execute_command(sql).await?;
    }

    // 1. Database rename between authorization and execution of OPTIMIZE TABLES FROM <db>.
    let (batch_ctx, batch_interp) =
        authorize(&default_session, "OPTIMIZE TABLES FROM db_allowed REFRESH").await?;
    fixture
        .execute_command("ALTER DATABASE db_allowed RENAME TO db_moved")
        .await?;
    fixture
        .execute_command("ALTER DATABASE db_private RENAME TO db_allowed")
        .await?;
    expects_err(
        "renamed database",
        ErrorCode::INVALID_OPERATION,
        batch_interp.execute(batch_ctx).await,
    );

    // 2. Both single-stage and multi-stage table actions reject SWAP WITH after authorization.
    for sql in [
        "OPTIMIZE TABLE t",
        "OPTIMIZE TABLE t COMPACT",
        "OPTIMIZE TABLE t COMPACT SEGMENT",
        "OPTIMIZE TABLE t RECLUSTER",
        "OPTIMIZE TABLE t REFRESH",
        "OPTIMIZE TABLE t COMPACT SEGMENT, REFRESH",
    ] {
        let (ctx, interp) = authorize(&default_session, sql).await?;
        fixture
            .execute_command("ALTER TABLE t SWAP WITH t_other")
            .await?;
        expects_err(sql, ErrorCode::INVALID_OPERATION, interp.execute(ctx).await);
    }

    // 3. Temporary-table shadow privilege escalation defense: an unprivileged session authorizes
    //    maintenance on its own TEMP TABLE `t_shadow`, then drops the temp table so `t_shadow`
    //    resolves to the protected permanent `db.t_shadow`. Execution must abort without touching
    //    the permanent table.
    let permanent_snaps_before = query_u64_row_on(
        &default_session,
        &format!("SELECT count() FROM fuse_snapshot('{db}', 't_shadow')"),
        1,
    )
    .await?[0];

    let client_session = fixture.new_session_with_type(SessionType::MySQL).await?;
    client_session.set_authed_user(admin, None).await?;
    client_session.set_current_database(db.clone());
    login_as(&client_session, "temp_shadow_user", vec![(
        GrantObject::Database("default".into(), db.clone()),
        (Privilege::Usage | Privilege::Create).into(),
    )])
    .await?;

    exec_on(
        &client_session,
        "CREATE TEMP TABLE t_shadow (id INT, body STRING)",
    )
    .await?;
    exec_on(&client_session, "INSERT INTO t_shadow VALUES (10, 'tmp')").await?;
    let (temp_refresh_ctx, temp_refresh) =
        authorize(&client_session, "OPTIMIZE TABLE t_shadow REFRESH").await?;
    let (temp_compact_ctx, temp_compact) =
        authorize(&client_session, "OPTIMIZE TABLE t_shadow COMPACT").await?;
    exec_on(&client_session, "DROP TABLE t_shadow").await?;

    expects_err(
        "temp shadow refresh",
        ErrorCode::UNKNOWN_TABLE,
        temp_refresh.execute(temp_refresh_ctx).await,
    );
    expects_err(
        "temp shadow compact",
        ErrorCode::UNKNOWN_TABLE,
        temp_compact.execute(temp_compact_ctx).await,
    );

    let permanent_snaps_after = query_u64_row_on(
        &default_session,
        &format!("SELECT count() FROM fuse_snapshot('{db}', 't_shadow')"),
        1,
    )
    .await?[0];
    assert_eq!(permanent_snaps_before, permanent_snaps_after);
    Ok(())
}

/// Predicate-based refresh counts reveal matching blocks, so `WHERE` requires `SELECT`, blocks
/// masked columns (including nested tuple paths and `STORED`/`VIRTUAL` columns derived from masked
/// columns), and re-checks row access policies set after authorization.
#[tokio::test(flavor = "multi_thread")]
async fn test_selection_must_not_probe_protected_columns() -> anyhow::Result<()> {
    use UserPrivilegeType as Privilege;

    let (fixture, db) = setup_fixture().await?;
    let session = fixture.default_session();
    become_account_admin(&session).await?;
    for sql in [
        "CREATE TABLE t (id INT, secret STRING)",
        "INSERT INTO t VALUES (1, 'topsecret')",
        "CREATE ASYNC INVERTED INDEX idx ON t(secret)",
        "CREATE TABLE t_loc_race (id INT, secret STRING)",
        "INSERT INTO t_loc_race VALUES (1, 'topsecret')",
        "CREATE ASYNC INVERTED INDEX idx_race ON t_loc_race(secret)",
        "CREATE TABLE t_seed (id INT, secret TUPLE(a INT, b TUPLE(x INT, y INT)), public TUPLE(p INT, q INT))",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (ctx, fuse) = fuse_table(&fixture, &db, "t").await?;
    let (catalog, tenant) = (ctx.get_default_catalog()?, ctx.get_tenant());
    let segs = snapshot_segments(&fuse).await?;
    let block = segment_blocks(&fuse, &segs[0]).await?.remove(0);

    // Register computed columns deriving from the masked tuple via catalog API for OSS build coverage.
    let int_ty = TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32)));
    let computed =
        |name, expr| TableField::new(name, int_ty.clone()).with_computed_expr(Some(expr));
    let seed = catalog.get_table(&tenant, &db, "t_seed").await?;
    let mut meta = seed.get_table_info().meta.clone();
    let mut fields = meta.schema.fields().clone();
    fields.insert(1, computed("v_id", ComputedExpr::Virtual("id + 1".into())));
    fields.push(computed(
        "s_leak",
        ComputedExpr::Stored("secret.2.2".into()),
    ));
    fields.push(computed(
        "v_leak",
        ComputedExpr::Virtual("secret.2.2".into()),
    ));
    meta.schema = Arc::new(TableSchema::new(fields));
    catalog
        .create_table(CreateTableReq {
            create_option: CreateOption::Create,
            catalog_name: None,
            name_ident: TableNameIdent::new(&tenant, &db, "t_derived"),
            table_meta: meta,
            source_table_option: None,
            as_dropped: false,
            materialized_view: None,
            clone: None,
            table_properties: None,
            table_partition: None,
        })
        .await?;

    login_as(&session, "alter_only", vec![
        (
            GrantObject::Database("default".into(), db.clone()),
            Privilege::Usage.into(),
        ),
        (
            GrantObject::Table("default".into(), db.clone(), "t".into()),
            Privilege::Alter.into(),
        ),
        (
            GrantObject::Table("default".into(), db.clone(), "t_loc_race".into()),
            Privilege::Alter.into(),
        ),
    ])
    .await?;

    expects_err(
        "where without select",
        ErrorCode::PERMISSION_DENIED,
        fixture
            .execute_command("OPTIMIZE TABLE t REFRESH WHERE secret = 'topsecret'")
            .await,
    );
    // Pure block_location selection reveals nothing about row contents.
    fixture
        .execute_command(&format!(
            "OPTIMIZE TABLE t REFRESH WHERE block_location = '{}' LIMIT 0",
            block.location.0
        ))
        .await?;
    expects_err(
        "missing block_location",
        ErrorCode::BAD_ARGUMENTS,
        fixture
            .execute_command("OPTIMIZE TABLE t REFRESH WHERE block_location = 'no/such/block'")
            .await,
    );

    // TOCTOU: authorizing `WHERE segment_location = ...` without `SELECT` and then renaming a data
    // column to `segment_location` before round execution must enforce `SELECT` rather than push
    // down a data predicate that skipped `SELECT` authorization.
    let (race_ctx, race_interp) = authorize(
        &session,
        "OPTIMIZE TABLE t_loc_race REFRESH WHERE segment_location = 'topsecret'",
    )
    .await?;
    fixture
        .execute_command("ALTER TABLE t_loc_race RENAME COLUMN secret TO segment_location")
        .await?;
    expects_err(
        "location-to-column rename toctou",
        ErrorCode::PERMISSION_DENIED,
        race_interp.execute(race_ctx).await,
    );

    for (tbl_name, policy_id, col_name) in [("t", 9001, "secret"), ("t_derived", 9002, "secret")] {
        let tbl = catalog.get_table(&tenant, &db, tbl_name).await?;
        let col_id = tbl.schema().field_with_name(col_name)?.column_id();
        catalog
            .set_table_column_mask_policy(SetTableColumnMaskPolicyReq {
                tenant: tenant.clone(),
                table_id: tbl.get_id(),
                seq: MatchSeq::Exact(tbl.get_table_info().ident.seq),
                action: SetSecurityPolicyAction::Set(policy_id, vec![col_id]),
                where_use_unmasked_value: true,
            })
            .await?;
    }
    login_as(&session, "select_and_alter", vec![
        (
            GrantObject::Database("default".into(), db.clone()),
            Privilege::Usage.into(),
        ),
        (
            GrantObject::Table("default".into(), db.clone(), "t".into()),
            (Privilege::Select | Privilege::Alter).into(),
        ),
        (
            GrantObject::Table("default".into(), db.clone(), "t_derived".into()),
            (Privilege::Select | Privilege::Alter).into(),
        ),
    ])
    .await?;

    for (tbl, predicate) in [
        ("t", "secret = 'topsecret'"),
        ("t_derived", "secret.1 = 10"),
        ("t_derived", "secret.2.2 = 30"),
        ("t_derived", "secret:b:y = 30"),
        ("t_derived", "s_leak = 30"),
        ("t_derived", "v_leak = 30"),
    ] {
        let sql = format!("OPTIMIZE TABLE {tbl} REFRESH INDEX WHERE {predicate}");
        expects_err(
            &sql,
            ErrorCode::PERMISSION_DENIED,
            fixture.execute_command(&sql).await,
        );
    }
    fixture
        .execute_command("OPTIMIZE TABLE t REFRESH WHERE id = 1 LIMIT 0")
        .await?;
    fixture
        .execute_command(
            "OPTIMIZE TABLE t_derived REFRESH INDEX WHERE v_id = 2 AND public.2 = 200 LIMIT 0",
        )
        .await?;
    expects_err(
        "subquery in refresh where",
        ErrorCode::BAD_ARGUMENTS,
        fixture
            .execute_command("OPTIMIZE TABLE t REFRESH WHERE id IN (SELECT 1)")
            .await,
    );

    // Row access policy attached after authorization still rejects execution.
    let (filtered_ctx, filtered_interp) =
        authorize(&session, "OPTIMIZE TABLE t REFRESH WHERE id = 1").await?;
    let tbl = catalog.get_table(&tenant, &db, "t").await?;
    let id_col = tbl.schema().field_with_name("id")?.column_id();
    catalog
        .set_table_row_access_policy(SetTableRowAccessPolicyReq {
            tenant,
            table_id: tbl.get_id(),
            action: SetSecurityPolicyAction::Set(9003, vec![id_col]),
        })
        .await?;
    expects_err(
        "late row access policy",
        ErrorCode::PERMISSION_DENIED,
        filtered_interp.execute(filtered_ctx).await,
    );

    let unfiltered = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH").await?[0];
    assert_eq!(
        (
            unfiltered.components.as_str(),
            unfiltered.refreshed_blocks,
            unfiltered.status.as_str()
        ),
        ("index", 1, "DONE")
    );
    Ok(())
}

/// Multi-stage authorization rejects before any stage commits when virtual columns or compaction
/// require `SUPER`, and re-checks `SUPER` if `enable_virtual_column` is toggled on after planning.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_privileges_and_virtual_column_toctou() -> anyhow::Result<()> {
    use UserPrivilegeType as Privilege;

    let (fixture, db) = setup_fixture().await?;
    let session = fixture.default_session();
    let admin = become_account_admin(&session).await?;

    for sql in [
        "CREATE TABLE t_vc (id INT, body STRING, v VARIANT) CLUSTER BY (id) ROW_PER_BLOCK = 2 ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_vc VALUES (1, 'alpha', '{\"k\": 1}'), (3, 'gamma', '{\"k\": 3}')",
        "INSERT INTO t_vc VALUES (2, 'beta', '{\"k\": 2}')",
        "CREATE ASYNC INVERTED INDEX idx_vc ON t_vc(body)",
        "CREATE TABLE t_toggle (id INT, body STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = FALSE",
        "INSERT INTO t_toggle VALUES (1, 'one', '{\"k\": 1}')",
        "CREATE ASYNC INVERTED INDEX idx_toggle ON t_toggle(body)",
        "CREATE TABLE t_recreate (id INT, body STRING)",
        "INSERT INTO t_recreate VALUES (1, 'orig')",
        "INSERT INTO t_recreate VALUES (2, 'orig')",
    ] {
        fixture.execute_command(sql).await?;
    }

    let admin_session = fixture.new_session_with_type(SessionType::Dummy).await?;
    admin_session.set_authed_user(admin, None).await?;
    admin_session
        .set_current_role_checked("account_admin")
        .await?;
    admin_session.set_current_database(db.clone());

    login_as(&session, "opt_alter_only", vec![
        (
            GrantObject::Database("default".into(), db.clone()),
            Privilege::Usage.into(),
        ),
        (
            GrantObject::Table("default".into(), db.clone(), "t_vc".into()),
            Privilege::Alter.into(),
        ),
        (
            GrantObject::Table("default".into(), db.clone(), "t_toggle".into()),
            Privilege::Alter.into(),
        ),
    ])
    .await?;

    let snaps_before = query_u64_row_on(
        &admin_session,
        &format!("SELECT count() FROM fuse_snapshot('{db}', 't_vc')"),
        1,
    )
    .await?[0];
    for sql in [
        "OPTIMIZE TABLE t_vc",
        "OPTIMIZE TABLE t_vc COMPACT, REFRESH",
        "OPTIMIZE TABLE t_vc RECLUSTER, REFRESH",
        "OPTIMIZE TABLE t_vc REFRESH VIRTUAL COLUMN",
        &format!("OPTIMIZE TABLES FROM {db} REFRESH"),
        "OPTIMIZE TABLES REFRESH",
    ] {
        expects_err(
            sql,
            ErrorCode::PERMISSION_DENIED,
            fixture.execute_command(sql).await,
        );
    }
    let snaps_after = query_u64_row_on(
        &admin_session,
        &format!("SELECT count() FROM fuse_snapshot('{db}', 't_vc')"),
        1,
    )
    .await?[0];
    assert_eq!(
        snaps_before, snaps_after,
        "denied statements must not commit stage 1"
    );

    // Narrowing to REFRESH INDEX leaves virtual columns untouched, so ALTER suffices.
    let allowed = optimize_rows(&fixture, "OPTIMIZE TABLE t_vc RECLUSTER, REFRESH INDEX").await?;
    assert_eq!(allowed.len(), 2);
    assert_eq!(
        (allowed[0].action.as_str(), allowed[1].action.as_str()),
        ("RECLUSTER", "REFRESH")
    );

    // TOCTOU: authorize while enable_virtual_column = false, then toggle it on before execution.
    let (toctou_ctx, toctou_interp) =
        authorize(&session, "OPTIMIZE TABLE t_toggle REFRESH").await?;
    exec_on(
        &admin_session,
        "ALTER TABLE t_toggle SET OPTIONS(enable_virtual_column = true)",
    )
    .await?;
    expects_err(
        "virtual column toctou",
        ErrorCode::PERMISSION_DENIED,
        toctou_interp.execute(toctou_ctx).await,
    );
    let (_, toggle_fuse) = fuse_table(&fixture, &db, "t_toggle").await?;
    let toggle_segs = snapshot_segments(&toggle_fuse).await?;
    assert!(
        segment_blocks(&toggle_fuse, &toggle_segs[0]).await?[0]
            .virtual_block_meta
            .is_none()
    );

    // Drop and recreate with the same table name invalidates pre-authorized single- or multi-stage plans.
    let (drop_ctx, drop_interp) = authorize(&admin_session, "OPTIMIZE TABLE t_recreate").await?;
    for sql in [
        "DROP TABLE t_recreate",
        "CREATE TABLE t_recreate (id INT, body STRING)",
        "INSERT INTO t_recreate VALUES (10, 'new1')",
        "INSERT INTO t_recreate VALUES (20, 'new2')",
    ] {
        exec_on(&admin_session, sql).await?;
    }
    expects_err(
        "drop recreate invalidation",
        ErrorCode::INVALID_OPERATION,
        drop_interp.execute(drop_ctx).await,
    );
    let (_, recreated_fuse) = fuse_table(&fixture, &db, "t_recreate").await?;
    assert_eq!(snapshot_segments(&recreated_fuse).await?.len(), 2);
    Ok(())
}
