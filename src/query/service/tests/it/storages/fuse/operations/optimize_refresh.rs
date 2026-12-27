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

//! `OPTIMIZE ... REFRESH` on states that SQL alone cannot produce: lost and corrupted files,
//! metadata of older versions, and statements that run between the steps of a refresh. What
//! SQL can reach is covered by `09_0074_optimize_table.test`.

use std::sync::Arc;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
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
use databend_common_sql::parse_to_filters;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::operations::PlannedUnifiedRefresh;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::InterpreterFactory;
use databend_query::interpreters::InterpreterPtr;
use databend_query::physical_plans::build_refresh_physical_plan;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelineCompleteExecutor;
use databend_query::schedulers::build_query_pipeline_without_render_result_set;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContextQueryState;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::set_meta_user;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::MetaCompression;
use databend_storages_common_table_meta::meta::MetaEncoding;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use databend_storages_common_table_meta::meta::Versioned;
use futures_util::TryStreamExt;

type Result<T = ()> = anyhow::Result<T>;

/// A result row of `OPTIMIZE`.
#[derive(Debug)]
struct Row {
    table: String,
    action: String,
    blocks: (u64, u64),
    components: String,
    refreshed_blocks: u64,
    read_bytes: u64,
    written_bytes: u64,
    status: String,
    error: Option<String>,
}

impl Row {
    fn summary(&self) -> (&str, &str, u64, &str) {
        (
            &self.table,
            &self.components,
            self.refreshed_blocks,
            &self.status,
        )
    }
}

struct Env {
    fixture: TestFixture,
    database: String,
}

impl Env {
    async fn setup() -> Result<Self> {
        let fixture = TestFixture::setup().await?;
        fixture.create_default_database().await?;
        let database = fixture.default_db_name();
        let env = Self { fixture, database };
        env.run(&[
            &format!("USE {}", env.database),
            "SET enable_compact_after_write = 0",
        ])
        .await?;
        Ok(env)
    }

    async fn run(&self, statements: &[&str]) -> Result {
        for sql in statements {
            self.fixture.execute_command(sql).await?;
        }
        Ok(())
    }

    async fn rows(&self, sql: &str) -> Result<Vec<Row>> {
        let blocks: Vec<_> = self.fixture.execute_query(sql).await?.try_collect().await?;
        let mut rows = Vec::new();
        for block in &blocks {
            for row in 0..block.num_rows() {
                let value = |column: usize| block.get_by_offset(column).index(row).unwrap();
                let string = |column| value(column).into_string().unwrap().to_string();
                let number = |column| value(column).to_string().parse::<u64>().unwrap();
                rows.push(Row {
                    table: string(1),
                    action: string(2),
                    status: string(3),
                    blocks: (number(4), number(5)),
                    refreshed_blocks: number(6),
                    components: string(7),
                    read_bytes: number(8),
                    written_bytes: number(9),
                    error: value(11).into_string().ok().map(str::to_string),
                });
            }
        }
        Ok(rows)
    }

    async fn error_code(&self, sql: &str) -> u16 {
        let result = self.fixture.execute_command(sql).await;
        result.expect_err(sql).code()
    }

    async fn table(&self, name: &str) -> Result<(Arc<QueryContext>, Arc<dyn Table>)> {
        let ctx = self.fixture.new_query_ctx().await?;
        let table = ctx.get_table("default", &self.database, name).await?;
        Ok((ctx, table))
    }

    /// Authorizes a statement without running it.
    async fn authorize(&self, sql: &str) -> Result<(Arc<QueryContext>, InterpreterPtr)> {
        let ctx = self.fixture.new_query_ctx().await?;
        let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
        let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
        Ok((ctx, interpreter))
    }
}

fn fuse(table: &Arc<dyn Table>) -> &FuseTable {
    FuseTable::try_from_table(table.as_ref()).unwrap()
}

async fn segments(table: &FuseTable) -> Result<Vec<Location>> {
    Ok(table.read_table_snapshot().await?.unwrap().segments.clone())
}

async fn blocks_of(table: &FuseTable, segment: &Location) -> Result<Vec<Arc<BlockMeta>>> {
    let reader = SegmentInfoReader::new(table.get_operator(), table.schema());
    Ok(reader
        .read(segment, &CachePolicy::BYPASS)
        .await?
        .block_metas()?)
}

async fn plan_all(
    ctx: Arc<QueryContext>,
    table: &FuseTable,
    push_down: Option<PushDownInfo>,
) -> databend_common_exception::Result<Option<PlannedUnifiedRefresh>> {
    let component = RefreshComponentFilter::All;
    plan_unified_refresh(ctx, table, &component, push_down, None, None).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_reports_each_action() -> Result {
    let env = Env::setup().await?;
    env.run(&["CREATE TABLE t (id INT, body STRING) CLUSTER BY (id) ROW_PER_BLOCK = 1000"])
        .await?;
    // Two full blocks that overlap, two small ones that are merged into one of them, and a full
    // one that only the refresh touches.
    for (rows, first) in [(1000, 0), (1000, 0), (100, 3000), (100, 4000), (1000, 9000)] {
        env.run(&[&format!(
            "INSERT INTO t SELECT number + {first}, concat('w', to_string(number)) FROM numbers({rows})"
        )])
        .await?;
    }
    env.run(&["CREATE ASYNC INVERTED INDEX idx ON t(body)"])
        .await?;

    let rows = env.rows("OPTIMIZE TABLE t").await?;
    let actions: Vec<_> = rows
        .iter()
        .map(|row| (row.action.as_str(), row.status.as_str(), row.blocks))
        .collect();
    assert_eq!(actions, [
        ("COMPACT", "DONE", (5, 3)),
        ("RECLUSTER", "DONE", (3, 3)),
        ("REFRESH", "DONE", (3, 3)),
    ]);
    assert_eq!(rows[2].refreshed_blocks, 1);
    assert!(
        rows.iter()
            .all(|row| row.read_bytes > 0 && row.written_bytes > 0)
    );

    let rows = env.rows("OPTIMIZE TABLE t").await?;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row.status == "CLEAN"), "{rows:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_reports_a_failed_table_and_refreshes_the_others() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t_broken (id INT, body STRING)",
        "INSERT INTO t_broken VALUES (1, 'alpha')",
        "CREATE ASYNC INVERTED INDEX idx_broken ON t_broken(body)",
        "CREATE TABLE t_healthy (id INT, body STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_healthy VALUES (1, 'beta', '{\"k\": 42}')",
        "CREATE ASYNC INVERTED INDEX idx_healthy ON t_healthy(body)",
    ])
    .await?;
    let (_, broken) = env.table("t_broken").await?;
    let broken = fuse(&broken);
    let block = blocks_of(broken, &segments(broken).await?[0]).await?[0].clone();
    broken.get_operator().delete(&block.location.0).await?;

    let batch = format!("OPTIMIZE TABLES FROM {} REFRESH", env.database);
    let mut rows = env.rows(&batch).await?;
    rows.sort_by(|a, b| a.table.cmp(&b.table));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].summary(), ("t_broken", "-", 0, "FAILED"));
    assert!(rows[0].error.is_some());
    assert_eq!(rows[1].summary(), ("t_healthy", "index+virtual", 1, "DONE"));
    assert!(rows[1].error.is_none());
    assert!(rows[1].read_bytes > 0 && rows[1].written_bytes > 0);

    // Only the failed table is tried again.
    let rows = env.rows(&batch).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].table, "t_broken");
    let rows = env.rows("OPTIMIZE TABLE t_healthy REFRESH").await?;
    assert_eq!(rows[0].summary(), ("t_healthy", "-", 0, "CLEAN"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_builds_a_lost_index_file_again() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, body STRING) ROW_PER_BLOCK = 1",
        "INSERT INTO t SELECT number, concat('doc_', to_string(number)) FROM numbers(4)",
        "CREATE ASYNC INVERTED INDEX idx ON t(body)",
    ])
    .await?;
    let rows = env.rows("OPTIMIZE TABLE t REFRESH LIMIT 3").await?;
    assert_eq!(rows[0].summary(), ("t", "index", 3, "PARTIAL_LIMIT"));
    // The limit covers the last block that misses the index.
    let rows = env.rows("OPTIMIZE TABLE t REFRESH LIMIT 1").await?;
    assert_eq!(rows[0].summary(), ("t", "index", 1, "DONE"));

    let (_, table) = env.table("t").await?;
    let table = fuse(&table);
    let block = blocks_of(table, &segments(table).await?[0]).await?[3].clone();
    let index = &block.inverted_index_metas.as_ref().unwrap()[0].location.0;
    table.get_operator().delete(index).await?;
    let rows = env.rows("OPTIMIZE TABLE t REFRESH INDEX (idx)").await?;
    assert_eq!(rows[0].summary(), ("t", "index", 1, "DONE"));
    let rows = env.rows("OPTIMIZE TABLE t REFRESH INDEX (idx)").await?;
    assert_eq!(rows[0].summary(), ("t", "-", 0, "CLEAN"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_superseded_by_a_concurrent_one_commits_nothing() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, a STRING, b STRING)",
        "INSERT INTO t VALUES (1, 'alpha', 'beta')",
        "CREATE ASYNC INVERTED INDEX idx_a ON t(a)",
        "CREATE ASYNC INVERTED INDEX idx_b ON t(b)",
    ])
    .await?;
    let (ctx, table) = env.table("t").await?;
    let plan = plan_all(ctx.clone(), fuse(&table), None).await?.unwrap();
    assert_eq!(plan.active_indexes.len(), 2);
    let receipt = RefreshCommitReceipt::default();
    let plan = build_refresh_physical_plan(&ctx, fuse(&table), plan, Some(receipt.clone()))?;

    env.run(&["OPTIMIZE TABLE t REFRESH INDEX (idx_a)"]).await?;

    let mut build_res = build_query_pipeline_without_render_result_set(&ctx, &plan).await?;
    build_res.set_max_threads(2);
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);
    PipelineCompleteExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?
        .execute()
        .await?;
    assert_eq!(*receipt.lock(), Some(RefreshCommitOutcome::SupersededNoop));

    let rows = env.rows("OPTIMIZE TABLE t REFRESH").await?;
    assert_eq!(rows[0].summary(), ("t", "index", 1, "DONE"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_planning_stops_on_abort() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, body STRING)",
        "INSERT INTO t VALUES (1, 'alpha')",
        "CREATE ASYNC INVERTED INDEX idx ON t(body)",
    ])
    .await?;
    let (ctx, table) = env.table("t").await?;
    ctx.get_abort_notify().notify_waiters();
    let error = plan_all(ctx, fuse(&table), None).await.err().unwrap();
    assert_eq!(error.code(), ErrorCode::ABORTED_QUERY);
    Ok(())
}

/// The statistics in the header of a segment rule it out before its blocks are decoded.
#[tokio::test(flavor = "multi_thread")]
async fn test_selection_does_not_decode_the_blocks_of_other_segments() -> Result {
    let env = Env::setup().await?;
    env.run(&["CREATE TABLE t (id INT, body STRING)"]).await?;
    for id in 1..=3 {
        env.run(&[&format!("INSERT INTO t VALUES ({id}, 'doc{id}')")])
            .await?;
    }
    env.run(&["CREATE ASYNC INVERTED INDEX idx ON t(body)"])
        .await?;
    let (ctx, table) = env.table("t").await?;
    let operator = fuse(&table).get_operator();
    // The newest segment comes first, so the last one holds the row of ID 1.
    let path = segments(fuse(&table)).await?.pop().unwrap().0;
    let intact = operator.read(&path).await?.to_vec();
    let metas = CompactSegmentInfo::from_reader(intact.as_slice())?
        .raw_block_metas
        .bytes;
    let offset = intact
        .windows(metas.len())
        .position(|window| window == &*metas)
        .unwrap();
    let mut corrupted = intact.clone();
    corrupted[offset..offset + metas.len()].fill(0xFF);
    assert!(
        CompactSegmentInfo::from_reader(corrupted.as_slice())?
            .block_metas()
            .is_err()
    );
    operator.write(&path, corrupted).await?;
    FuseCaches::instance().segments.evict(&path);

    let push_down = PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "id = 3")?),
        ..Default::default()
    };
    let plan = plan_all(ctx, fuse(&table), Some(push_down)).await?.unwrap();
    assert_eq!(plan.parts.len(), 1);
    Ok(())
}

/// Segments written before the statistics had `is_valid` read as all-zero bounds, which must
/// not pass for a block that has nothing to index.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_indexes_blocks_with_legacy_spatial_statistics() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, g GEOMETRY NULL)",
        "INSERT INTO t VALUES (1, to_geometry('POINT(0 0)'))",
        "CREATE ASYNC SPATIAL INDEX idx ON t(g)",
    ])
    .await?;
    let (_, table) = env.table("t").await?;
    let operator = fuse(&table).get_operator();
    let location = segments(fuse(&table)).await?.remove(0);
    let segment: SegmentInfo = SegmentInfoReader::new(operator.clone(), table.schema())
        .read(&location, &CachePolicy::BYPASS)
        .await?
        .try_into()?;
    let to_legacy_json = |json: String| {
        json.replace(",\"has_empty_rect\":false,\"is_valid\":true", "")
            .into_bytes()
    };
    let blocks = to_legacy_json(serde_json::to_string(&segment.blocks)?);
    let summary = to_legacy_json(serde_json::to_string(&segment.summary)?);
    let mut bytes = Vec::from(SegmentInfo::VERSION.to_le_bytes());
    bytes.extend([MetaEncoding::Json as u8, MetaCompression::None as u8]);
    bytes.extend((blocks.len() as u64).to_le_bytes());
    bytes.extend((summary.len() as u64).to_le_bytes());
    bytes.extend(blocks);
    bytes.extend(summary);
    operator.write(&location.0, bytes).await?;
    FuseCaches::instance().segments.evict(&location.0);

    let statistics = |block: &BlockMeta| {
        let columns = block.spatial_stats.as_ref().unwrap();
        columns.values().next().unwrap().clone()
    };
    let block = blocks_of(fuse(&table), &location).await?.remove(0);
    assert_eq!(statistics(&block), SpatialStatistics::default());

    let rows = env.rows("OPTIMIZE TABLE t REFRESH").await?;
    assert_eq!(rows[0].summary(), ("t", "index", 1, "DONE"));
    let (_, table) = env.table("t").await?;
    let location = segments(fuse(&table)).await?.remove(0);
    let block = blocks_of(fuse(&table), &location).await?.remove(0);
    assert!(block.spatial_index_location.is_some() && statistics(&block).is_valid);
    Ok(())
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
    // Objects belong to the role that creates them, and every user has the default one.
    let session = env.fixture.default_session();
    let mut admin = session.get_current_user()?;
    admin.grants.grant_role("account_admin".into());
    session.set_authed_user(admin, None).await?;
    session.set_current_role_checked("account_admin").await?;
    env.run(&[
        "CREATE TABLE t (id INT, secret STRING)",
        "INSERT INTO t VALUES (1, 'topsecret')",
        "CREATE ASYNC INVERTED INDEX idx ON t(secret)",
        "CREATE TABLE t_seed (id INT, secret TUPLE(a INT, b TUPLE(x INT, y INT)), public TUPLE(p INT, q INT))",
    ])
    .await?;
    let (ctx, table) = env.table("t").await?;
    let (catalog, tenant) = (ctx.get_default_catalog()?, ctx.get_tenant());
    let block = blocks_of(fuse(&table), &segments(fuse(&table)).await?[0])
        .await?
        .remove(0);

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

    let grant = |object: GrantObject, privileges: UserPrivilegeSet| (object, privileges);
    let database = GrantObject::Database("default".into(), env.database.clone());
    let on =
        |table: &str| GrantObject::Table("default".into(), env.database.clone(), table.to_string());
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    let login = |name: &'static str, grants: Vec<(GrantObject, UserPrivilegeSet)>| {
        let session = session.clone();
        async move {
            let mut user = UserInfo::new(name, "%", AuthInfo::None);
            for (object, privileges) in grants {
                user.grants.grant_privileges(&object, privileges);
            }
            set_meta_user(&session, user).await
        }
    };

    login("alter_only", vec![
        grant(database.clone(), Privilege::Usage.into()),
        grant(on("t"), Privilege::Alter.into()),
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
    login("select_and_alter", vec![
        grant(database, Privilege::Usage.into()),
        grant(on("t"), (Privilege::Select | Privilege::Alter).into()),
        grant(
            on("t_derived"),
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
    let rows = env.rows(refresh).await?;
    assert_eq!(rows[0].summary(), ("t", "index", 1, "DONE"));
    Ok(())
}
