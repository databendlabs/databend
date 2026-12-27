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
use databend_meta_client::types::MatchSeq;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::set_meta_user;

use super::Env;
use super::Result;
use super::authorize_on;
use super::exec_on;
use super::snapshot_count_on;

async fn become_account_admin(session: &Arc<Session>) -> Result<UserInfo> {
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
) -> Result {
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    let mut user = UserInfo::new(name, "%", AuthInfo::None);
    for (object, privileges) in grants {
        user.grants.grant_privileges(&object, privileges);
    }
    set_meta_user(session, user).await?;
    Ok(())
}

fn db_grant(db: &str, privileges: UserPrivilegeSet) -> (GrantObject, UserPrivilegeSet) {
    (
        GrantObject::Database("default".into(), db.to_string()),
        privileges,
    )
}

fn table_grant(
    db: &str,
    table: &str,
    privileges: UserPrivilegeSet,
) -> (GrantObject, UserPrivilegeSet) {
    (
        GrantObject::Table("default".into(), db.to_string(), table.to_string()),
        privileges,
    )
}

/// A statement maintains the objects it was authorized for, not those that take their names.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_does_not_follow_a_name_to_another_object() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE DATABASE db_allowed",
        "CREATE DATABASE db_private",
        "CREATE TABLE db_private.t (id INT, body STRING)",
        "INSERT INTO db_private.t VALUES (1, 'secret')",
        "CREATE ASYNC INVERTED INDEX idx ON db_private.t(body)",
        "CREATE TABLE t (id INT)",
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t VALUES (2)",
        "CREATE TABLE t_other (id INT)",
        "INSERT INTO t_other VALUES (1)",
        "INSERT INTO t_other VALUES (2)",
    ])
    .await?;

    let (batch_ctx, batch) = env
        .authorize("OPTIMIZE TABLES FROM db_allowed REFRESH")
        .await?;
    env.run(&[
        "ALTER DATABASE db_allowed RENAME TO db_moved",
        "ALTER DATABASE db_private RENAME TO db_allowed",
    ])
    .await?;
    let error = batch.execute(batch_ctx).await.err().unwrap();
    assert_eq!(error.code(), ErrorCode::INVALID_OPERATION);

    for sql in [
        "OPTIMIZE TABLE t",
        "OPTIMIZE TABLE t COMPACT SEGMENT, REFRESH",
    ] {
        let (ctx, stages) = env.authorize(sql).await?;
        env.run(&["ALTER TABLE t SWAP WITH t_other"]).await?;
        let error = stages.execute(ctx).await.err().unwrap();
        assert_eq!(error.code(), ErrorCode::INVALID_OPERATION, "{sql}");
    }
    Ok(())
}

/// The number of refreshed blocks tells which rows match a predicate, so a predicate takes
/// what reading its columns takes.
#[tokio::test(flavor = "multi_thread")]
async fn test_selection_must_not_probe_protected_columns() -> Result {
    use UserPrivilegeType as Privilege;

    let env = Env::setup().await?;
    let session = env.fixture.default_session();
    become_account_admin(&session).await?;
    env.run(&[
        "CREATE TABLE t (id INT, secret STRING)",
        "INSERT INTO t VALUES (1, 'topsecret')",
        "CREATE ASYNC INVERTED INDEX idx ON t(secret)",
        "CREATE TABLE t_seed (id INT, secret TUPLE(a INT, b TUPLE(x INT, y INT)), public TUPLE(p INT, q INT))",
    ])
    .await?;
    let (ctx, _) = env.table("t").await?;
    let (catalog, tenant) = (ctx.get_default_catalog()?, ctx.get_tenant());
    let block = env.first_block("t").await?;

    // Computed columns that derive from the protected tuple. Only EE creates them by SQL.
    let int = TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32)));
    let computed = |name, expr| TableField::new(name, int.clone()).with_computed_expr(Some(expr));
    let seed = catalog.get_table(&tenant, &env.database, "t_seed").await?;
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
            name_ident: TableNameIdent::new(&tenant, &env.database, "t_derived"),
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
        db_grant(&env.database, Privilege::Usage.into()),
        table_grant(&env.database, "t", Privilege::Alter.into()),
    ])
    .await?;
    let denied = ErrorCode::PERMISSION_DENIED;
    let refresh = "OPTIMIZE TABLE t REFRESH";
    assert_eq!(
        env.error_code(&format!("{refresh} WHERE secret = 'topsecret'"))
            .await,
        denied
    );
    // The location of a block tells nothing about its rows.
    env.run(&[&format!(
        "{refresh} WHERE block_location = '{}' LIMIT 0",
        block.location.0
    )])
    .await?;
    assert_eq!(
        env.error_code(&format!("{refresh} WHERE block_location = 'no/such/block'"))
            .await,
        ErrorCode::BAD_ARGUMENTS
    );

    for (table, policy, column) in [("t", 9001, "secret"), ("t_derived", 9002, "secret")] {
        let table = catalog.get_table(&tenant, &env.database, table).await?;
        let column = table.schema().field_with_name(column)?.column_id();
        catalog
            .set_table_column_mask_policy(SetTableColumnMaskPolicyReq {
                tenant: tenant.clone(),
                table_id: table.get_id(),
                seq: MatchSeq::Exact(table.get_table_info().ident.seq),
                action: SetSecurityPolicyAction::Set(policy, vec![column]),
                where_use_unmasked_value: true,
            })
            .await?;
    }
    login_as(&session, "select_and_alter", vec![
        db_grant(&env.database, Privilege::Usage.into()),
        table_grant(
            &env.database,
            "t",
            (Privilege::Select | Privilege::Alter).into(),
        ),
        table_grant(
            &env.database,
            "t_derived",
            (Privilege::Select | Privilege::Alter).into(),
        ),
    ])
    .await?;
    for (table, predicate) in [
        ("t", "secret = 'topsecret'"),
        ("t_derived", "secret.1 = 10"),
        ("t_derived", "secret.2.2 = 30"),
        ("t_derived", "secret:b:y = 30"),
        ("t_derived", "s_leak = 30"),
        ("t_derived", "v_leak = 30"),
    ] {
        let sql = format!("OPTIMIZE TABLE {table} REFRESH INDEX WHERE {predicate}");
        assert_eq!(env.error_code(&sql).await, denied, "{sql}");
    }
    env.run(&[
        "OPTIMIZE TABLE t REFRESH WHERE id = 1 LIMIT 0",
        "OPTIMIZE TABLE t_derived REFRESH INDEX WHERE v_id = 2 AND public.2 = 200 LIMIT 0",
    ])
    .await?;
    assert_eq!(
        env.error_code("OPTIMIZE TABLE t REFRESH WHERE id IN (SELECT 1)")
            .await,
        ErrorCode::BAD_ARGUMENTS
    );

    // A policy set after the access check still applies.
    let (ctx, filtered) = env
        .authorize("OPTIMIZE TABLE t REFRESH WHERE id = 1")
        .await?;
    let table = catalog.get_table(&tenant, &env.database, "t").await?;
    let id = table.schema().field_with_name("id")?.column_id();
    catalog
        .set_table_row_access_policy(SetTableRowAccessPolicyReq {
            tenant,
            table_id: table.get_id(),
            action: SetSecurityPolicyAction::Set(9003, vec![id]),
        })
        .await?;
    assert_eq!(filtered.execute(ctx).await.err().unwrap().code(), denied);
    assert_eq!(env.row(refresh).await?.summary(), ("t", "index", 1, "DONE"));
    Ok(())
}

/// Multi-stage authorization must reject before any stage commits, including when virtual
/// columns require `SUPER`, and must not be bypassed if `enable_virtual_column` is toggled on
/// after authorization or if the target table is dropped and recreated with the same name.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_privileges_and_virtual_column_toctou() -> Result {
    use UserPrivilegeType as Privilege;

    let env = Env::setup().await?;
    let session = env.fixture.default_session();
    let admin = become_account_admin(&session).await?;

    env.run(&[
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
    ])
    .await?;

    let admin_session = env
        .fixture
        .new_session_with_type(SessionType::Dummy)
        .await?;
    admin_session.set_authed_user(admin, None).await?;
    admin_session
        .set_current_role_checked("account_admin")
        .await?;
    admin_session.set_current_database(env.database.clone());

    login_as(&session, "opt_alter_only", vec![
        db_grant(&env.database, Privilege::Usage.into()),
        table_grant(&env.database, "t_vc", Privilege::Alter.into()),
        table_grant(&env.database, "t_toggle", Privilege::Alter.into()),
    ])
    .await?;

    let denied = ErrorCode::PERMISSION_DENIED;
    let before_snaps = snapshot_count_on(&admin_session, &env.database, "t_vc").await?;
    for sql in [
        "OPTIMIZE TABLE t_vc",
        "OPTIMIZE TABLE t_vc COMPACT, REFRESH",
        "OPTIMIZE TABLE t_vc RECLUSTER, REFRESH",
        "OPTIMIZE TABLE t_vc REFRESH VIRTUAL COLUMN",
        &format!("OPTIMIZE TABLES FROM {} REFRESH", env.database),
        "OPTIMIZE TABLES REFRESH",
    ] {
        assert_eq!(env.error_code(sql).await, denied, "{sql}");
    }
    assert_eq!(
        snapshot_count_on(&admin_session, &env.database, "t_vc").await?,
        before_snaps,
        "denied statements must not commit any stage"
    );

    // Narrowing to REFRESH INDEX does not touch virtual columns, so ALTER suffices.
    let rows = env
        .rows("OPTIMIZE TABLE t_vc RECLUSTER, REFRESH INDEX")
        .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].action, "RECLUSTER");
    assert_eq!(rows[1].action, "REFRESH");

    // TOCTOU: authorize while enable_virtual_column = false, then flip it on before execution.
    let (toctou_ctx, toctou_interp) = env.authorize("OPTIMIZE TABLE t_toggle REFRESH").await?;
    exec_on(
        &admin_session,
        "ALTER TABLE t_toggle SET OPTIONS(enable_virtual_column = true)",
    )
    .await?;
    assert_eq!(
        toctou_interp
            .execute(toctou_ctx)
            .await
            .err()
            .unwrap()
            .code(),
        denied
    );
    assert!(
        env.first_block("t_toggle")
            .await?
            .virtual_block_meta
            .is_none()
    );

    // Dropping and recreating a table with the same name must invalidate a pre-authorized plan.
    let (drop_ctx, drop_interp) = authorize_on(&admin_session, "OPTIMIZE TABLE t_recreate").await?;
    for sql in [
        "DROP TABLE t_recreate",
        "CREATE TABLE t_recreate (id INT, body STRING)",
        "INSERT INTO t_recreate VALUES (10, 'new1')",
        "INSERT INTO t_recreate VALUES (20, 'new2')",
    ] {
        exec_on(&admin_session, sql).await?;
    }
    assert_eq!(
        drop_interp.execute(drop_ctx).await.err().unwrap().code(),
        ErrorCode::INVALID_OPERATION
    );
    assert_eq!(env.segments("t_recreate").await?.len(), 2);
    Ok(())
}
