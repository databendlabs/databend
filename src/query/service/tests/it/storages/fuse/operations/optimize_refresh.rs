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

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::session_type::SessionType;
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
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::RefreshPlanOptions;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_common_version::BUILD_INFO;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::InterpreterFactory;
use databend_query::interpreters::InterpreterPtr;
use databend_query::locks::CoordinationManager;
use databend_query::physical_plans::build_refresh_physical_plan;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelineCompleteExecutor;
use databend_query::schedulers::build_query_pipeline_without_render_result_set;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextQueryState;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use databend_query::test_kits::execute_query;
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
    let outcome = plan_unified_refresh(ctx, table, &component, RefreshPlanOptions {
        push_down,
        ..Default::default()
    })
    .await?;
    Ok(outcome.plan)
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

/// Multi-stage authorization must reject before any stage commits, including when virtual
/// columns require `SUPER`, and must not be bypassed if `enable_virtual_column` is toggled on
/// after authorization or if the target table is dropped and recreated with the same name.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_privileges_and_virtual_column_toctou() -> Result {
    use UserPrivilegeType as Privilege;

    let env = Env::setup().await?;
    let session = env.fixture.default_session();
    let mut admin = session.get_current_user()?;
    admin.grants.grant_role("account_admin".into());
    session.set_authed_user(admin.clone(), None).await?;
    session.set_current_role_checked("account_admin").await?;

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

    let snapshot_count = |table: &str| {
        let admin_session = admin_session.clone();
        let db = env.database.clone();
        let table = table.to_string();
        async move {
            let ctx = admin_session.create_query_context(&BUILD_INFO).await?;
            let blocks: Vec<_> = execute_query(
                ctx,
                &format!("SELECT count() FROM fuse_snapshot('{db}', '{table}')"),
            )
            .await?
            .try_collect()
            .await?;
            let count = blocks[0]
                .get_by_offset(0)
                .index(0)
                .unwrap()
                .to_string()
                .parse::<u64>()?;
            Ok::<_, anyhow::Error>(count)
        }
    };

    // Switch to a user with only ALTER on the tables (no SUPER).
    let database = GrantObject::Database("default".into(), env.database.clone());
    let on =
        |table: &str| GrantObject::Table("default".into(), env.database.clone(), table.to_string());
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    let mut alter_user = UserInfo::new("opt_alter_only", "%", AuthInfo::None);
    alter_user
        .grants
        .grant_privileges(&database, Privilege::Usage.into());
    for tbl in ["t_vc", "t_toggle"] {
        alter_user
            .grants
            .grant_privileges(&on(tbl), Privilege::Alter.into());
    }
    set_meta_user(&session, alter_user).await?;

    let denied = ErrorCode::PERMISSION_DENIED;
    let before_snaps = snapshot_count("t_vc").await?;
    // Default OPTIMIZE (includes COMPACT), explicit COMPACT, VIRTUAL COLUMN, batch OPTIMIZE
    // TABLES, and RECLUSTER + REFRESH on a VC-enabled table all require SUPER and must reject
    // before any stage commits.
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
        snapshot_count("t_vc").await?,
        before_snaps,
        "denied statements must not commit any stage"
    );

    // Explicitly narrowing to REFRESH INDEX does not touch virtual columns, so ALTER suffices.
    let rows = env
        .rows("OPTIMIZE TABLE t_vc RECLUSTER, REFRESH INDEX")
        .await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].action, "RECLUSTER");
    assert_eq!(rows[1].action, "REFRESH");

    // TOCTOU: authorize `OPTIMIZE TABLE t_toggle REFRESH` while enable_virtual_column = false,
    // then flip enable_virtual_column = true as admin before execution.
    let (toctou_ctx, toctou_interp) = env.authorize("OPTIMIZE TABLE t_toggle REFRESH").await?;
    let admin_ctx = admin_session.create_query_context(&BUILD_INFO).await?;
    execute_command(
        admin_ctx.clone(),
        "ALTER TABLE t_toggle SET OPTIONS(enable_virtual_column = true)",
    )
    .await?;

    let err = toctou_interp.execute(toctou_ctx).await.err().unwrap();
    assert_eq!(err.code(), denied);

    // No virtual column sidecar was built for t_toggle.
    let (_, toggle_tbl) = env.table("t_toggle").await?;
    let toggle_block = blocks_of(fuse(&toggle_tbl), &segments(fuse(&toggle_tbl)).await?[0])
        .await?
        .remove(0);
    assert!(toggle_block.virtual_block_meta.is_none());

    // Dropping and recreating a table with the same name must invalidate a pre-authorized plan.
    let (drop_ctx, drop_interp) = {
        let ctx = admin_session.create_query_context(&BUILD_INFO).await?;
        let (plan, _) = Planner::new(ctx.clone())
            .plan_sql("OPTIMIZE TABLE t_recreate")
            .await?;
        let interp = InterpreterFactory::get(ctx.clone(), &plan).await?;
        (ctx, interp)
    };
    for sql in [
        "DROP TABLE t_recreate",
        "CREATE TABLE t_recreate (id INT, body STRING)",
        "INSERT INTO t_recreate VALUES (10, 'new1')",
        "INSERT INTO t_recreate VALUES (20, 'new2')",
    ] {
        execute_command(admin_session.create_query_context(&BUILD_INFO).await?, sql).await?;
    }
    let err = drop_interp.execute(drop_ctx).await.err().unwrap();
    assert_eq!(err.code(), ErrorCode::INVALID_OPERATION);
    // The recreated table was not compacted (still has 2 blocks).
    let (_, recreated) = env.table("t_recreate").await?;
    assert_eq!(segments(fuse(&recreated)).await?.len(), 2);
    Ok(())
}

/// When a concurrent mutation replaces one of two planned segments during refresh, commit
/// conflict resolution preserves the refreshed index on the untouched segment, never overwrites
/// the concurrent DML on the replaced segment, and a subsequent refresh finishes cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_partial_segment_conflict_keeps_untouched_and_replans() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, body STRING) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t VALUES (1, 'seg0_alpha'), (2, 'seg0_beta')",
        "INSERT INTO t VALUES (3, 'seg1_gamma'), (4, 'seg1_delta')",
        "CREATE ASYNC INVERTED INDEX idx_inv ON t(body)",
        "CREATE ASYNC NGRAM INDEX idx_ng ON t(body) gram_size = 3",
    ])
    .await?;

    let (ctx, table) = env.table("t").await?;
    let segs_before = segments(fuse(&table)).await?;
    assert_eq!(segs_before.len(), 2);

    // Plan refresh covering both segments, then mutate only the second segment before executing.
    let plan = plan_all(ctx.clone(), fuse(&table), None).await?.unwrap();
    assert_eq!(plan.parts.len(), 2);
    let receipt = RefreshCommitReceipt::default();
    let phys_plan = build_refresh_physical_plan(&ctx, fuse(&table), plan, Some(receipt.clone()))?;

    env.run(&["DELETE FROM t WHERE id = 4"]).await?;

    let index_coverage = || {
        let env = &env;
        async move {
            let blocks: Vec<_> = env
                .fixture
                .execute_query(&format!(
                    "SELECT count(), count_if(inverted_index_size > 0), count_if(ngram_index_size > 0) FROM fuse_block('{}', 't')",
                    env.database
                ))
                .await?
                .try_collect()
                .await?;
            let get = |c: usize| -> u64 {
                blocks[0]
                    .get_by_offset(c)
                    .index(0)
                    .unwrap()
                    .to_string()
                    .parse()
                    .unwrap()
            };
            Ok::<(u64, u64, u64), anyhow::Error>((get(0), get(1), get(2)))
        }
    };
    // Before the pre-planned refresh commits, untouched segment 0 still has neither index
    // (only the block rewritten by DELETE may have been indexed by the post-write hook).
    let (total_before, inv_before, ng_before) = index_coverage().await?;
    assert_eq!(total_before, 2);
    assert!(inv_before < 2 && ng_before < 2);

    let mut build_res = build_query_pipeline_without_render_result_set(&ctx, &phys_plan).await?;
    build_res.set_max_threads(2);
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);
    PipelineCompleteExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?
        .execute()
        .await?;

    let outcome = receipt.lock().take();
    match outcome {
        Some(RefreshCommitOutcome::Committed(_, direct, superseded)) => {
            assert!(!direct, "commit had to rebase onto the concurrent DELETE");
            assert_eq!(
                superseded.len(),
                1,
                "only the mutated segment should be superseded"
            );
        }
        other => panic!("expected partial rebase commit, got {other:?}"),
    }

    // Untouched segment 0 kept its refreshed indexes after rebase, and any remaining block
    // converges cleanly on a follow-up refresh without resurrecting deleted row 4.
    let (total_after, inv_after, ng_after) = index_coverage().await?;
    assert_eq!(total_after, 2);
    assert!(
        inv_after > inv_before && ng_after > ng_before,
        "partial rebase should preserve refreshed indexes on untouched segment 0"
    );
    let rows = env.rows("OPTIMIZE TABLE t REFRESH").await?;
    if inv_after < 2 || ng_after < 2 {
        assert_eq!(rows[0].summary(), ("t", "index", 1, "DONE"));
        let rows = env.rows("OPTIMIZE TABLE t REFRESH").await?;
        assert_eq!(rows[0].summary(), ("t", "-", 0, "CLEAN"));
    } else {
        assert_eq!(rows[0].summary(), ("t", "-", 0, "CLEAN"));
    }
    assert_eq!(index_coverage().await?, (2, 2, 2));

    let ids: Vec<i64> = {
        let blocks: Vec<_> = env
            .fixture
            .execute_query("SELECT id FROM t ORDER BY id")
            .await?
            .try_collect()
            .await?;
        blocks
            .iter()
            .flat_map(|b| {
                (0..b.num_rows()).map(|r| {
                    b.get_by_offset(0)
                        .index(r)
                        .unwrap()
                        .to_string()
                        .parse()
                        .unwrap()
                })
            })
            .collect()
    };
    assert_eq!(ids, vec![1, 2, 3]);
    let match_blocks: Vec<_> = env
        .fixture
        .execute_query(
            "SELECT id FROM t WHERE match(body, 'seg0_alpha') OR body LIKE '%gamma%' ORDER BY id",
        )
        .await?
        .try_collect()
        .await?;
    let matched: Vec<i64> = match_blocks
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                b.get_by_offset(0)
                    .index(r)
                    .unwrap()
                    .to_string()
                    .parse()
                    .unwrap()
            })
        })
        .collect();
    assert_eq!(matched, vec![1, 3]);
    Ok(())
}

/// Concurrent `OPTIMIZE TABLES REFRESH` batches on the same node skip a table already claimed
/// by another batch (`SKIPPED_BUSY`) without corrupting or failing the rest of the batch.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_tables_skips_busy_table_claimed_by_another_batch() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t_busy (id INT, body STRING)",
        "INSERT INTO t_busy VALUES (1, 'busy_doc')",
        "CREATE ASYNC INVERTED INDEX idx_busy ON t_busy(body)",
        "CREATE TABLE t_free (id INT, body STRING)",
        "INSERT INTO t_free VALUES (1, 'free_doc')",
        "CREATE ASYNC INVERTED INDEX idx_free ON t_free(body)",
    ])
    .await?;

    let (ctx, busy_tbl) = env.table("t_busy").await?;
    let claim = RefreshCleanLedger::instance()
        .try_claim_table(&ctx.get_tenant().tenant, "default", busy_tbl.get_id())
        .expect("table should be unclaimed");

    let batch = format!("OPTIMIZE TABLES FROM {} REFRESH", env.database);
    let mut rows = env.rows(&batch).await?;
    rows.sort_by(|a, b| a.table.cmp(&b.table));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].summary(), ("t_busy", "-", 0, "SKIPPED_BUSY"));
    assert!(rows[0].error.is_none());
    assert_eq!(rows[1].summary(), ("t_free", "index", 1, "DONE"));

    drop(claim);
    let rows = env.rows(&batch).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].summary(), ("t_busy", "index", 1, "DONE"));

    let rows = env.rows(&batch).await?;
    assert!(rows.is_empty());
    Ok(())
}

fn is_expected_concurrency_error(err: &ErrorCode) -> bool {
    matches!(
        err.code(),
        ErrorCode::COMMIT_TABLE_META_ERROR
            | ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNRESOLVABLE_CONFLICT
            | ErrorCode::SNAPSHOT_TIMESTAMP_CONFLICT
            | ErrorCode::STORAGE_OTHER
            | ErrorCode::REFRESH_INDEX_ERROR
    ) || err.message().contains("conflict")
        || err.message().contains("Conflict")
        || err.message().contains("Lock")
        || err.message().contains("lock")
        || err.message().contains("Concurrent statements")
}

async fn new_worker_session(
    fixture: &TestFixture,
    database: &str,
    enable_table_lock: u64,
) -> Result<Arc<Session>> {
    let session = fixture.new_session_with_type(SessionType::Dummy).await?;
    let user = fixture.default_session().get_current_user()?;
    session.set_authed_user(user, None).await?;
    session.set_current_database(database.to_string());
    let settings = session.get_settings();
    settings.set_enable_table_lock(enable_table_lock)?;
    settings.set_setting("enable_compact_after_write".to_string(), "0".to_string())?;
    settings.set_setting("vector_index_build_threshold".to_string(), "0".to_string())?;
    Ok(session)
}

async fn query_i64_col(session: &Arc<Session>, sql: &str) -> Result<Vec<i64>> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let blocks: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
    let mut out = Vec::new();
    for block in &blocks {
        for r in 0..block.num_rows() {
            out.push(
                block
                    .get_by_offset(0)
                    .index(r)
                    .unwrap()
                    .to_string()
                    .parse::<i64>()?,
            );
        }
    }
    Ok(out)
}

/// Concurrent multi-session `OPTIMIZE TABLE`, DML (`INSERT`/`UPDATE`/`DELETE`), and indexed reads
/// (tested both with and without table locks) must never corrupt data, drop committed writes,
/// corrupt historical snapshots, or cause index queries to diverge from a full scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_concurrent_optimize_and_dml_preserves_data_and_indexes() -> Result {
    for enable_table_lock in [1u64, 0u64] {
        run_concurrent_optimize_and_dml(enable_table_lock).await?;
    }
    Ok(())
}

async fn run_concurrent_optimize_and_dml(enable_table_lock: u64) -> Result {
    let env = Arc::new(Env::setup().await?);
    env.run(&[
        "SET vector_index_build_threshold = 0",
        "CREATE TABLE t (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY, v VARIANT) CLUSTER BY (id) ROW_PER_BLOCK = 4 BLOCK_PER_SEGMENT = 2 ENABLE_VIRTUAL_COLUMN = TRUE",
    ])
    .await?;

    let mut initial_model = BTreeMap::<i64, String>::new();
    for batch in 0..4i64 {
        let mut vals = Vec::new();
        for j in 0..3i64 {
            let id = batch * 10 + j;
            let body = format!("row{id} ver0 tok{} common", id % 7);
            initial_model.insert(id, body.clone());
            vals.push(format!(
                "({id}, '{body}', [{}, {}, 1], to_geometry('POINT({} {})'), '{{\"k\": {}}}')",
                id % 5,
                id % 3,
                id % 10,
                id % 10,
                id % 11
            ));
        }
        env.run(&[&format!("INSERT INTO t VALUES {}", vals.join(", "))])
            .await?;
    }
    env.run(&[
        "CREATE ASYNC INVERTED INDEX inv_body ON t(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = 3",
        "CREATE ASYNC VECTOR INDEX vec_idx ON t(vec) distance = 'l2'",
        "CREATE ASYNC SPATIAL INDEX sp_idx ON t(geom)",
        "OPTIMIZE TABLE t REFRESH",
    ])
    .await?;

    // Capture a pre-concurrency snapshot to prove concurrent ngram/index refreshes and rewrites
    // never overwrite or corrupt files referenced by historical snapshots.
    let snap_before = {
        let blocks: Vec<_> = env
            .fixture
            .execute_query(&format!(
                "SELECT snapshot_id FROM fuse_snapshot('{}', 't') ORDER BY timestamp DESC LIMIT 1",
                env.database
            ))
            .await?
            .try_collect()
            .await?;
        blocks[0]
            .get_by_offset(0)
            .index(0)
            .unwrap()
            .into_string()
            .unwrap()
            .to_string()
    };

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // Two concurrent OPTIMIZE workers running overlapping multi-stage and refresh commands.
    for worker in 0..2usize {
        let env = env.clone();
        let stop = stop.clone();
        handles.push(GlobalIORuntime::instance().spawn(async move {
            let session =
                new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
            let cmds = [
                "OPTIMIZE TABLE t",
                "OPTIMIZE TABLE t COMPACT, REFRESH",
                "OPTIMIZE TABLE t RECLUSTER, REFRESH",
                "OPTIMIZE TABLE t REFRESH",
            ];
            let mut i = worker;
            while !stop.load(Ordering::Relaxed) {
                let sql = cmds[i % cmds.len()];
                i += 1;
                let ctx = session.create_query_context(&BUILD_INFO).await?;
                if let Err(err) = execute_command(ctx, sql).await {
                    assert!(
                        is_expected_concurrency_error(&err),
                        "lock={enable_table_lock} unexpected optimize error on `{sql}`: {err}"
                    );
                }
            }
            Ok::<_, anyhow::Error>(BTreeMap::<i64, Option<String>>::new())
        }));
    }

    // Concurrent reader checking index queries never return corrupt errors or duplicate IDs.
    {
        let env = env.clone();
        let stop = stop.clone();
        handles.push(GlobalIORuntime::instance().spawn(async move {
            let session =
                new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
            let mut step = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let tok = step % 7;
                step += 1;
                let sql = if step.is_multiple_of(2) {
                    format!("SELECT id FROM t WHERE match(body, 'tok{tok}')")
                } else {
                    format!("SELECT id FROM t WHERE body LIKE '%tok{tok} common%'")
                };
                match query_i64_col(&session, &sql).await {
                    Ok(ids) => {
                        let unique: HashSet<_> = ids.iter().copied().collect();
                        assert_eq!(
                            ids.len(),
                            unique.len(),
                            "lock={enable_table_lock} duplicate ids during concurrent read"
                        );
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        assert!(
                            msg.contains("conflict")
                                || msg.contains("Lock")
                                || msg.contains("lock"),
                            "lock={enable_table_lock} unexpected read error: {err}"
                        );
                    }
                }
            }
            Ok::<_, anyhow::Error>(BTreeMap::<i64, Option<String>>::new())
        }));
    }

    // DML writer performing INSERT, UPDATE, and DELETE on disjoint IDs and recording every
    // committed mutation into a ground-truth delta map.
    let writer_handle = {
        let env = env.clone();
        let stop = stop.clone();
        GlobalIORuntime::instance().spawn(async move {
            let session = new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
            let mut committed = BTreeMap::<i64, Option<String>>::new();
            for step in 0..12i64 {
                let id = 100 + step;
                let body0 = format!("row{id} ver0 tok{} common", id % 7);
                let ins = format!(
                    "INSERT INTO t VALUES ({id}, '{body0}', [{}, {}, 1], to_geometry('POINT({} {})'), '{{\"k\": {}}}')",
                    id % 5,
                    id % 3,
                    id % 10,
                    id % 10,
                    id % 11
                );
                let ctx = session.create_query_context(&BUILD_INFO).await?;
                match execute_command(ctx, &ins).await {
                    Ok(()) => {
                        committed.insert(id, Some(body0));
                    }
                    Err(err) => {
                        assert!(
                            is_expected_concurrency_error(&err),
                            "lock={enable_table_lock} unexpected insert error: {err}"
                        );
                        continue;
                    }
                }
                if step % 3 == 1 {
                    let body1 = format!("row{id} ver1 tok{} common", id % 7);
                    let upd = format!("UPDATE t SET body = '{body1}' WHERE id = {id}");
                    let ctx = session.create_query_context(&BUILD_INFO).await?;
                    match execute_command(ctx, &upd).await {
                        Ok(()) => {
                            committed.insert(id, Some(body1));
                        }
                        Err(err) => {
                            assert!(
                                is_expected_concurrency_error(&err),
                                "lock={enable_table_lock} unexpected update error: {err}"
                            );
                        }
                    }
                } else if step % 3 == 2 {
                    let del = format!("DELETE FROM t WHERE id = {id}");
                    let ctx = session.create_query_context(&BUILD_INFO).await?;
                    match execute_command(ctx, &del).await {
                        Ok(()) => {
                            committed.insert(id, None);
                        }
                        Err(err) => {
                            assert!(
                                is_expected_concurrency_error(&err),
                                "lock={enable_table_lock} unexpected delete error: {err}"
                            );
                        }
                    }
                }
            }
            stop.store(true, Ordering::Relaxed);
            Ok::<_, anyhow::Error>(committed)
        })
    };

    let delta = writer_handle.await??;
    for handle in handles {
        handle.await??;
    }

    let mut expected = initial_model.clone();
    for (id, body) in delta {
        match body {
            Some(b) => {
                expected.insert(id, b);
            }
            None => {
                expected.remove(&id);
            }
        }
    }

    // Converge with OPTIMIZE TABLE t and ensure a second pass is completely CLEAN.
    for _ in 0..4 {
        let rows = env.rows("OPTIMIZE TABLE t").await?;
        assert!(rows.iter().all(|r| r.status != "FAILED"), "{rows:?}");
        if rows.iter().all(|r| r.status == "CLEAN") {
            break;
        }
    }
    let clean = env.rows("OPTIMIZE TABLE t").await?;
    assert!(
        clean.iter().all(|r| r.status == "CLEAN"),
        "lock={enable_table_lock} expected convergence to CLEAN, got {clean:?}"
    );

    // 1. Exact row-by-row equality against ground-truth model.
    let got_blocks: Vec<_> = env
        .fixture
        .execute_query("SELECT id, body, v['k']::INT FROM t ORDER BY id")
        .await?
        .try_collect()
        .await?;
    let mut got = BTreeMap::new();
    for block in &got_blocks {
        for r in 0..block.num_rows() {
            let id: i64 = block
                .get_by_offset(0)
                .index(r)
                .unwrap()
                .to_string()
                .parse()?;
            let body = block
                .get_by_offset(1)
                .index(r)
                .unwrap()
                .into_string()
                .unwrap()
                .to_string();
            let vk: i64 = block
                .get_by_offset(2)
                .index(r)
                .unwrap()
                .to_string()
                .parse()?;
            assert_eq!(vk, id % 11);
            assert!(got.insert(id, body).is_none(), "duplicate id {id}");
        }
    }
    assert_eq!(
        got, expected,
        "lock={enable_table_lock} table contents diverged from committed DML model"
    );

    // 2. 100% index and virtual-column coverage across every block.
    let cov: Vec<_> = env
        .fixture
        .execute_query(&format!(
            "SELECT count(), count_if(inverted_index_size > 0), count_if(ngram_index_size > 0), count_if(vector_index_size > 0), count_if(spatial_index_size > 0), count_if(virtual_column_size > 0) FROM fuse_block('{}', 't')",
            env.database
        ))
        .await?
        .try_collect()
        .await?;
    let nums: Vec<u64> = (0..6)
        .map(|c| {
            cov[0]
                .get_by_offset(c)
                .index(0)
                .unwrap()
                .to_string()
                .parse()
                .unwrap()
        })
        .collect();
    assert!(nums[0] > 0);
    assert!(
        nums.iter().all(|&n| n == nums[0]),
        "lock={enable_table_lock} incomplete index coverage: {nums:?}"
    );

    // 3. Every index type (inverted, ngram, spatial, vector) matches ground-truth model.
    let check_session = new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
    for tok in 0..7i64 {
        let mut exp_ids: Vec<i64> = expected
            .keys()
            .copied()
            .filter(|id| id % 7 == tok)
            .collect();
        exp_ids.sort_unstable();
        let inv_ids = query_i64_col(
            &check_session,
            &format!("SELECT id FROM t WHERE match(body, 'tok{tok}') ORDER BY id"),
        )
        .await?;
        let ng_ids = query_i64_col(
            &check_session,
            &format!("SELECT id FROM t WHERE body LIKE '%tok{tok} common%' ORDER BY id"),
        )
        .await?;
        assert_eq!(inv_ids, exp_ids, "inverted index mismatch for tok{tok}");
        assert_eq!(ng_ids, exp_ids, "ngram index mismatch for tok{tok}");
    }
    let exp_sp: Vec<i64> = expected.keys().copied().filter(|id| id % 10 == 0).collect();
    let got_sp = query_i64_col(
        &check_session,
        "SELECT id FROM t WHERE ST_INTERSECTS(geom, to_geometry('POINT(0 0)')) ORDER BY id",
    )
    .await?;
    assert_eq!(got_sp, exp_sp, "spatial index mismatch");
    let vec_hits = query_i64_col(
        &check_session,
        "SELECT id FROM t ORDER BY l2_distance(vec, [0, 0, 1]::VECTOR(3)) LIMIT 3",
    )
    .await?;
    assert!(!vec_hits.is_empty());

    // 4. Historical snapshot captured before concurrency still returns exact initial rows.
    let mut exp_initial: Vec<i64> = initial_model.keys().copied().collect();
    exp_initial.sort_unstable();
    let hist_all = query_i64_col(
        &check_session,
        &format!("SELECT id FROM t AT (SNAPSHOT => '{snap_before}') ORDER BY id"),
    )
    .await?;
    assert_eq!(hist_all, exp_initial, "historical snapshot rows corrupted");
    let exp_hist_tok1: Vec<i64> = initial_model
        .keys()
        .copied()
        .filter(|id| id % 7 == 1)
        .collect();
    let hist_ng = query_i64_col(
        &check_session,
        &format!(
            "SELECT id FROM t AT (SNAPSHOT => '{snap_before}') WHERE body LIKE '%tok1 common%' ORDER BY id"
        ),
    )
    .await?;
    assert_eq!(
        hist_ng, exp_hist_tok1,
        "historical snapshot ngram query corrupted"
    );
    Ok(())
}

/// Concurrent index DDL (`CREATE OR REPLACE` / `DROP`) racing with `OPTIMIZE TABLE` must never
/// corrupt block metadata, lose rows, or resurrect a dropped index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_optimize_concurrent_index_ddl_safety() -> Result {
    let env = Arc::new(Env::setup().await?);
    env.run(&[
        "CREATE TABLE t (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 2",
        "INSERT INTO t VALUES (1, 'alpha needle'), (2, 'beta stone')",
        "INSERT INTO t VALUES (3, 'gamma needle'), (4, 'delta stone')",
        "CREATE ASYNC INVERTED INDEX inv_body ON t(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = 3",
    ])
    .await?;

    let stop = Arc::new(AtomicBool::new(false));
    let opt_env = env.clone();
    let opt_stop = stop.clone();
    let opt_task = GlobalIORuntime::instance().spawn(async move {
        let session = new_worker_session(&opt_env.fixture, &opt_env.database, 0).await?;
        while !opt_stop.load(Ordering::Relaxed) {
            let ctx = session.create_query_context(&BUILD_INFO).await?;
            if let Err(err) = execute_command(ctx, "OPTIMIZE TABLE t").await {
                assert!(
                    is_expected_concurrency_error(&err),
                    "unexpected optimize error under concurrent index DDL: {err}"
                );
            }
        }
        Ok::<_, anyhow::Error>(())
    });

    let ddl_session = new_worker_session(&env.fixture, &env.database, 0).await?;
    for round in 0..6 {
        let gram = if round % 2 == 0 { 4 } else { 3 };
        for sql in [
            format!("CREATE OR REPLACE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = {gram}"),
            "CREATE OR REPLACE ASYNC INVERTED INDEX inv_body ON t(body)".to_string(),
        ] {
            let ctx = ddl_session.create_query_context(&BUILD_INFO).await?;
            if let Err(err) = execute_command(ctx, &sql).await {
                assert!(
                    is_expected_concurrency_error(&err),
                    "unexpected index DDL error: {err}"
                );
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    opt_task.await??;

    // Final OPTIMIZE converges and both index queries match all rows.
    env.run(&["OPTIMIZE TABLE t"]).await?;
    let needle_inv = query_i64_col(
        &ddl_session,
        "SELECT id FROM t WHERE match(body, 'needle') ORDER BY id",
    )
    .await?;
    let needle_ng = query_i64_col(
        &ddl_session,
        "SELECT id FROM t WHERE body LIKE '%needle%' ORDER BY id",
    )
    .await?;
    let all_ids = query_i64_col(&ddl_session, "SELECT id FROM t ORDER BY id").await?;
    assert_eq!(all_ids, vec![1, 2, 3, 4]);
    assert_eq!(needle_inv, vec![1, 3]);
    assert_eq!(needle_ng, vec![1, 3]);
    Ok(())
}

/// `OPTIMIZE TABLE` (`COMPACT`, `COMPACT SEGMENT`, `REFRESH` including ngram & virtual columns)
/// must never acquire or wait on `LockKey::Table`, must cooperate via segment claims so DML and
/// other maintenance tasks make progress on disjoint segments, and must commit large refreshes
/// in bounded rounds so work is never lost on conflict or cancellation.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_does_not_hold_or_wait_on_table_lock_and_batches_work() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "SET vector_index_build_threshold = 0",
        "SET compact_newest_data_wait_secs = 0",
        "CREATE TABLE t_nolock (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY, v VARIANT) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 4 ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_nolock VALUES (1, 'alpha one', [1, 0, 0], to_geometry('POINT(0 0)'), '{\"k\": 1}')",
        "INSERT INTO t_nolock VALUES (2, 'beta two', [0, 1, 0], to_geometry('POINT(1 1)'), '{\"k\": 2}')",
        "INSERT INTO t_nolock VALUES (3, 'gamma three', [0, 0, 1], to_geometry('POINT(2 2)'), '{\"k\": 3}'), (4, 'delta four', [1, 1, 0], to_geometry('POINT(3 3)'), '{\"k\": 4}')",
        "CREATE ASYNC INVERTED INDEX inv_nl ON t_nolock(body)",
        "CREATE ASYNC NGRAM INDEX ng_nl ON t_nolock(body) gram_size = 3",
        "CREATE ASYNC VECTOR INDEX vec_nl ON t_nolock(vec) distance = 'l2'",
        "CREATE ASYNC SPATIAL INDEX sp_nl ON t_nolock(geom)",
    ])
    .await?;

    // 1. Hold `LockKey::Table` (simulating a long-running UPDATE/DELETE/MERGE). `COMPACT`,
    //    `COMPACT SEGMENT`, and `REFRESH` (with ngram + virtual column) must all complete
    //    immediately without waiting on `LockKey::Table`.
    let (holder_ctx, tbl) = env.table("t_nolock").await?;
    let table_id = tbl.get_id();
    let table_lock = holder_ctx
        .clone()
        .acquire_table_lock_by_id("default", table_id, &LockTableOption::LockWithRetry)
        .await?
        .expect("table lock enabled by default");

    let rows = env.rows("OPTIMIZE TABLE t_nolock COMPACT, REFRESH").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].action, "COMPACT");
    assert_eq!(rows[0].status, "DONE");
    assert_eq!(rows[0].blocks, (3, 2));
    assert_eq!(rows[1].action, "REFRESH");
    assert_eq!(rows[1].status, "DONE");

    // Add two more full 1-block segments and run COMPACT SEGMENT while `LockKey::Table` is still held.
    env.run(&[
        "INSERT INTO t_nolock VALUES (5, 'eps five', [0, 1, 1], to_geometry('POINT(4 4)'), '{\"k\": 5}'), (6, 'zeta six', [1, 0, 1], to_geometry('POINT(5 5)'), '{\"k\": 6}')",
        "INSERT INTO t_nolock VALUES (7, 'eta seven', [1, 1, 1], to_geometry('POINT(6 6)'), '{\"k\": 7}'), (8, 'theta eight', [0, 0, 0], to_geometry('POINT(7 7)'), '{\"k\": 8}')",
    ])
    .await?;
    let (_, tbl_before_seg) = env.table("t_nolock").await?;
    assert_eq!(segments(fuse(&tbl_before_seg)).await?.len(), 3);
    let seg_rows = env
        .rows("OPTIMIZE TABLE t_nolock COMPACT SEGMENT, REFRESH")
        .await?;
    assert_eq!(seg_rows.len(), 2);
    assert_eq!(seg_rows[0].action, "COMPACT SEGMENT");
    assert_eq!(seg_rows[0].status, "DONE");
    let (_, tbl_after_seg) = env.table("t_nolock").await?;
    assert_eq!(segments(fuse(&tbl_after_seg)).await?.len(), 1);
    let seg_clean = env
        .rows("OPTIMIZE TABLE t_nolock COMPACT SEGMENT, REFRESH")
        .await?;
    assert_eq!(seg_clean[0].status, "CLEAN");
    assert_eq!(seg_clean[1].status, "CLEAN");
    drop(table_lock);
    env.run(&["UNSET compact_newest_data_wait_secs"]).await?;

    // 2. While a segment claim is held on segment 0 (simulating another concurrent OPTIMIZE),
    //    DML (`UPDATE` / `DELETE`) succeeds immediately without blocking, and a concurrent
    //    `OPTIMIZE TABLE ... REFRESH` skips the claimed segment, refreshes the unclaimed
    //    segment, and does NOT falsely certify the table clean.
    env.run(&[
        "CREATE TABLE t_claim (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t_claim VALUES (1, 'seg0_doc')",
        "INSERT INTO t_claim VALUES (2, 'seg1_doc')",
        "CREATE ASYNC INVERTED INDEX inv_cl ON t_claim(body)",
        "CREATE ASYNC NGRAM INDEX ng_cl ON t_claim(body) gram_size = 3",
    ])
    .await?;
    let (claim_ctx, claim_tbl) = env.table("t_claim").await?;
    let claim_segs = segments(fuse(&claim_tbl)).await?;
    assert_eq!(claim_segs.len(), 2);
    let seg_claim = CoordinationManager::instance()
        .try_segment_claim(claim_ctx.clone(), claim_tbl.get_id(), vec![
            claim_segs[0].0.clone(),
        ])
        .await?
        .expect("segment 0 should be claimable");

    // Concurrent refresh skips claimed segment 0 (newest: id=2) and finishes unclaimed segment 1 (id=1).
    let rows = env.rows("OPTIMIZE TABLE t_claim REFRESH").await?;
    assert_eq!(rows[0].summary(), ("t_claim", "index", 1, "DONE"));
    // DML on the table is completely unblocked while the segment claim is held.
    env.run(&["UPDATE t_claim SET body = 'seg0_updated' WHERE id = 1"])
        .await?;
    drop(seg_claim);
    CoordinationManager::instance()
        .wait_query_segment_claims_released(claim_ctx.as_ref(), claim_tbl.get_id())
        .await;

    // Once the claim drops, the skipped segment 0 (id=2) is still refreshed (not wrongly cached clean),
    // and both segments end up fully indexed.
    let rows = env.rows("OPTIMIZE TABLE t_claim REFRESH").await?;
    assert_eq!(rows[0].summary(), ("t_claim", "index", 1, "DONE"));
    let rows = env.rows("OPTIMIZE TABLE t_claim REFRESH").await?;
    assert_eq!(rows[0].status, "CLEAN");
    let cov: Vec<_> = env
        .fixture
        .execute_query(&format!(
            "SELECT count(), count_if(inverted_index_size > 0), count_if(ngram_index_size > 0) FROM fuse_block('{}', 't_claim')",
            env.database
        ))
        .await?
        .try_collect()
        .await?;
    let c0: u64 = cov[0]
        .get_by_offset(0)
        .index(0)
        .unwrap()
        .to_string()
        .parse()?;
    let c1: u64 = cov[0]
        .get_by_offset(1)
        .index(0)
        .unwrap()
        .to_string()
        .parse()?;
    let c2: u64 = cov[0]
        .get_by_offset(2)
        .index(0)
        .unwrap()
        .to_string()
        .parse()?;
    assert_eq!((c0, c1, c2), (2, 2, 2));

    // 3. Bounded multi-round REFRESH commits in chunks of `compact_max_block_selection` so
    //    multi-hour refreshes never risk losing all progress or expiring writer leases.
    env.run(&[
        "CREATE TABLE t_batch (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t_batch VALUES (1, 'b1'), (2, 'b2'), (3, 'b3'), (4, 'b4'), (5, 'b5')",
        "CREATE ASYNC INVERTED INDEX inv_b ON t_batch(body)",
    ])
    .await?;
    let snaps = |tbl: &str| {
        let env = &env;
        let tbl = tbl.to_string();
        async move {
            let blocks: Vec<_> = env
                .fixture
                .execute_query(&format!(
                    "SELECT count() FROM fuse_snapshot('{}', '{tbl}')",
                    env.database
                ))
                .await?
                .try_collect()
                .await?;
            Ok::<u64, anyhow::Error>(
                blocks[0]
                    .get_by_offset(0)
                    .index(0)
                    .unwrap()
                    .to_string()
                    .parse()?,
            )
        }
    };
    let snaps_before = snaps("t_batch").await?;
    env.run(&["SET compact_max_block_selection = 2"]).await?;
    let rows = env.rows("OPTIMIZE TABLE t_batch REFRESH").await?;
    env.run(&["UNSET compact_max_block_selection"]).await?;
    let snaps_after = snaps("t_batch").await?;
    assert_eq!(rows[0].summary(), ("t_batch", "index", 5, "DONE"));
    assert_eq!(
        snaps_after - snaps_before,
        3,
        "5 blocks with batch size 2 should commit across 3 bounded rounds (2 + 2 + 1)"
    );
    let rows = env.rows("OPTIMIZE TABLE t_batch REFRESH").await?;
    assert_eq!(rows[0].status, "CLEAN");
    Ok(())
}

/// Pins logical and physical `EXPLAIN` plan shapes for `OPTIMIZE TABLE`, `COMPACT`,
/// `COMPACT SEGMENT`, `RECLUSTER`, `REFRESH`, and `OPTIMIZE TABLES`, and proves `EXPLAIN`
/// (including `COMPACT SEGMENT`) never writes segment or stats files to storage.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_explain_plan_shapes() -> Result {
    let env = Env::setup().await?;
    let explain = |sql: &str| {
        let env = &env;
        let sql = sql.to_string();
        async move {
            let blocks: Vec<_> = env.fixture.execute_query(&sql).await?.try_collect().await?;
            let mut lines = Vec::new();
            for block in &blocks {
                for r in 0..block.num_rows() {
                    lines.push(
                        block
                            .get_by_offset(0)
                            .index(r)
                            .unwrap()
                            .into_string()
                            .unwrap()
                            .replace(&env.database, "<db>"),
                    );
                }
            }
            Ok::<String, anyhow::Error>(lines.join("\n"))
        }
    };

    env.run(&[
        "SET compact_newest_data_wait_secs = 0",
        "SET vector_index_build_threshold = 0",
        "SET max_threads = 4",
        "CREATE TABLE t_plain (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY NOT NULL, v VARIANT NOT NULL) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 4 ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_plain VALUES (1, 'alpha one', [1, 0, 0], to_geometry('POINT(0 0)'), '{\"k\": 1}')",
        "INSERT INTO t_plain VALUES (2, 'beta two', [0, 1, 0], to_geometry('POINT(1 1)'), '{\"k\": 2}')",
        "INSERT INTO t_plain VALUES (3, 'gamma three', [0, 0, 1], to_geometry('POINT(2 2)'), '{\"k\": 3}'), (4, 'delta four', [1, 1, 0], to_geometry('POINT(3 3)'), '{\"k\": 4}')",
        "CREATE ASYNC INVERTED INDEX inv_body ON t_plain(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t_plain(body) gram_size = 3",
        "CREATE ASYNC VECTOR INDEX vec_idx ON t_plain(vec) distance = 'l2'",
        "CREATE ASYNC SPATIAL INDEX sp_idx ON t_plain(geom)",
    ])
    .await?;

    assert_eq!(
        explain("EXPLAIN (LOGICAL) OPTIMIZE TABLE t_plain").await?,
        "\
OptimizeTable: default.<db>.t_plain
├── Stage 1/2: OptimizeCompactBlock: default.<db>.t_plain
└── Stage 2/2: Refresh: default.<db>.t_plain (components=ALL)"
    );

    assert_eq!(
        explain("EXPLAIN OPTIMIZE TABLE t_plain").await?,
        "\
OptimizeTable: <db>.t_plain
├── Stage 1/2: COMPACT
│   └── CommitSink
│       └── CompactSource
│           ├── table: <db>.t_plain
│           ├── mode: eager
│           ├── parts: 2, input_blocks: 2, rows: 2
│           ├── touched_segments: 3, stopped_at_limit: false
│           ├── ttl_filter: false
│           └── coordination: segment_claims (max_segments_per_round: 64)
└── Stage 2/2: REFRESH
    └── CommitSink
        └── RefreshSource
            ├── table: <db>.t_plain
            ├── execution: local (nodes: 1)
            ├── round_blocks: 3 (segments: 3, exhausted: true)
            ├── components: [index: 3, virtual: 3]
            ├── indexes: [inv_body, ng_body, sp_idx, vec_idx]
            ├── virtual_segments: 3
            └── coordination: segment_claims (max_segments_per_round: 128)"
    );

    env.run(&["SET compact_max_block_selection = 2"]).await?;
    assert_eq!(
        explain("EXPLAIN OPTIMIZE TABLE t_plain REFRESH").await?,
        "\
CommitSink
└── RefreshSource
    ├── table: <db>.t_plain
    ├── execution: local (nodes: 1)
    ├── round_blocks: 2 (segments: 2, exhausted: false)
    ├── components: [index: 2, virtual: 2]
    ├── indexes: [inv_body, ng_body, sp_idx, vec_idx]
    ├── virtual_segments: 2
    └── coordination: segment_claims (max_segments_per_round: 128)"
    );
    env.run(&["UNSET compact_max_block_selection"]).await?;

    env.run(&["OPTIMIZE TABLE t_plain"]).await?;
    assert_eq!(
        explain("EXPLAIN OPTIMIZE TABLE t_plain").await?,
        "\
OptimizeTable: <db>.t_plain
├── Stage 1/2: COMPACT
│   └── CompactBlockNoOp
└── Stage 2/2: REFRESH
    └── RefreshNoOp"
    );

    // COMPACT SEGMENT EXPLAIN must match exact plan shape and write zero files to storage.
    env.run(&[
        "INSERT INTO t_plain VALUES (5, 'eps five', [0, 1, 1], to_geometry('POINT(4 4)'), '{\"k\": 5}'), (6, 'zeta six', [1, 0, 1], to_geometry('POINT(5 5)'), '{\"k\": 6}')",
        "INSERT INTO t_plain VALUES (7, 'eta seven', [1, 1, 1], to_geometry('POINT(6 6)'), '{\"k\": 7}'), (8, 'theta eight', [0, 0, 0], to_geometry('POINT(7 7)'), '{\"k\": 8}')",
    ])
    .await?;
    let (_, plain_tbl) = env.table("t_plain").await?;
    let op = fuse(&plain_tbl).get_operator();
    let tbl_prefix = format!("{}/", fuse(&plain_tbl).meta_location_generator().prefix());
    let mut files_before: Vec<String> = op
        .list_with(&tbl_prefix)
        .recursive(true)
        .await?
        .into_iter()
        .map(|e| e.path().to_string())
        .collect();
    files_before.sort();

    assert_eq!(
        explain("EXPLAIN OPTIMIZE TABLE t_plain COMPACT SEGMENT").await?,
        "\
CommitSink
└── CompactSegment
    ├── table: <db>.t_plain
    ├── removed_segments: 2, replaced_segments: 1, touched_segments: 3
    ├── stopped_at_limit: false
    └── coordination: segment_claims (max_segments_per_round: 128)"
    );
    let mut files_after: Vec<String> = op
        .list_with(&tbl_prefix)
        .recursive(true)
        .await?
        .into_iter()
        .map(|e| e.path().to_string())
        .collect();
    files_after.sort();
    assert_eq!(
        files_before, files_after,
        "EXPLAIN COMPACT SEGMENT must not write any files to storage"
    );

    env.run(&["OPTIMIZE TABLE t_plain COMPACT SEGMENT"]).await?;
    assert_eq!(
        explain("EXPLAIN OPTIMIZE TABLE t_plain COMPACT SEGMENT").await?,
        "CompactSegmentNoOp"
    );

    // Clustered table: 3-stage expansion and canonical reordering.
    env.run(&[
        "CREATE TABLE t_clustered (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 4",
        "INSERT INTO t_clustered VALUES (1, 'one'), (3, 'three')",
        "INSERT INTO t_clustered VALUES (2, 'two')",
        "INSERT INTO t_clustered VALUES (4, 'four')",
        "CREATE ASYNC INVERTED INDEX inv_cl ON t_clustered(body)",
    ])
    .await?;
    assert_eq!(
        explain("EXPLAIN (LOGICAL) OPTIMIZE TABLE t_clustered REFRESH INDEX (inv_cl) LIMIT 10, RECLUSTER FINAL LIMIT 5, COMPACT LIMIT 2").await?,
        "\
OptimizeTable: default.<db>.t_clustered
├── Stage 1/3: OptimizeCompactBlock: default.<db>.t_clustered (segment_limit=2)
├── Stage 2/3: ReclusterTable: default.<db>.t_clustered (final=true, limit=5)
└── Stage 3/3: Refresh: default.<db>.t_clustered (components=INDEX (inv_cl), limit=10)"
    );
    assert_eq!(
        explain("EXPLAIN OPTIMIZE TABLE t_clustered").await?,
        "\
OptimizeTable: <db>.t_clustered
├── Stage 1/3: COMPACT
│   └── CommitSink
│       └── CompactSource
│           ├── table: <db>.t_clustered
│           ├── mode: eager
│           ├── parts: 2, input_blocks: 2, rows: 2
│           ├── touched_segments: 3, stopped_at_limit: false
│           ├── ttl_filter: false
│           └── coordination: segment_claims (max_segments_per_round: 64)
├── Stage 2/3: RECLUSTER
│   └── CommitSink
│       └── ReclusterRangeSink
│           ├── table: <db>.t_clustered, cluster_key: (id), target_level: 1
│           ├── mode: lineage_single
│           ├── execution: local (nodes: 1)
│           ├── input_blocks: 2, rows: 3, commit: [removed_segments: 2, retained_blocks: 0]
│           ├── pipeline: [KeyScan -> StreamingPageGather -> BlockSerialize]
│           ├── features: [index_merge: false, virtual_column: false, ttl_filter: false]
│           └── ReclusterRangeSource
│               └── phase_a_blocks: 0 (bypassed)
└── Stage 3/3: REFRESH
    └── CommitSink
        └── RefreshSource
            ├── table: <db>.t_clustered
            ├── execution: local (nodes: 1)
            ├── round_blocks: 3 (segments: 3, exhausted: true)
            ├── components: [index: 3]
            ├── indexes: [inv_cl]
            └── coordination: segment_claims (max_segments_per_round: 128)"
    );

    assert_eq!(
        explain(&format!(
            "EXPLAIN OPTIMIZE TABLES FROM {} REFRESH LIMIT 50",
            env.database
        ))
        .await?,
        "\
RefreshTables
├── scope: default.<db>
├── limit: 50
└── coordination: segment_claims (max_segments_per_round: 128)"
    );
    assert_eq!(
        explain("EXPLAIN (LOGICAL) OPTIMIZE TABLES REFRESH").await?,
        "RefreshTables: default.*"
    );
    Ok(())
}

/// When an `OPTIMIZE TABLES REFRESH LIMIT N` target commits an early bounded round and fails on
/// a later round, its `FAILED` report preserves the committed block count and deducts those blocks
/// from the batch-wide `LIMIT` before continuing to subsequent tables.
#[tokio::test(flavor = "multi_thread")]
async fn test_batch_failure_preserves_committed_progress_and_respects_limit() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE a_partial_fail (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO a_partial_fail VALUES (1, 'old_corrupt')",
        "INSERT INTO a_partial_fail VALUES (2, 'mid_ok')",
        "INSERT INTO a_partial_fail VALUES (3, 'new_ok')",
        "CREATE ASYNC INVERTED INDEX inv_fail ON a_partial_fail(body)",
        "CREATE TABLE b_next (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO b_next VALUES (1, 'padding_for_larger_size_row_1_xxxxxxxxxxxxxxxxxxxx')",
        "INSERT INTO b_next VALUES (2, 'padding_for_larger_size_row_2_xxxxxxxxxxxxxxxxxxxx')",
        "INSERT INTO b_next VALUES (3, 'padding_for_larger_size_row_3_xxxxxxxxxxxxxxxxxxxx')",
        "CREATE ASYNC INVERTED INDEX inv_next ON b_next(body)",
    ])
    .await?;

    // Delete the oldest segment's data block (last in newest-first snapshot order) so round 1
    // refreshes and commits the 2 newer blocks cleanly, then round 2 fails reading the 3rd block.
    let (_, fail_tbl) = env.table("a_partial_fail").await?;
    let fail_segs = segments(fuse(&fail_tbl)).await?;
    assert_eq!(fail_segs.len(), 3);
    let oldest_block = blocks_of(fuse(&fail_tbl), &fail_segs[2]).await?.remove(0);
    fuse(&fail_tbl)
        .get_operator()
        .delete(&oldest_block.location.0)
        .await?;

    env.run(&["SET compact_max_block_selection = 2"]).await?;
    let rows = env
        .rows(&format!(
            "OPTIMIZE TABLES FROM {} REFRESH LIMIT 3",
            env.database
        ))
        .await?;
    env.run(&["UNSET compact_max_block_selection"]).await?;

    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0].table, "a_partial_fail");
    assert_eq!(rows[0].status, "FAILED");
    assert_eq!(rows[0].refreshed_blocks, 2);
    assert!(rows[0].error.is_some());

    assert_eq!(rows[1].table, "b_next");
    assert_eq!(rows[1].status, "PARTIAL_LIMIT");
    assert_eq!(rows[1].refreshed_blocks, 1);
    assert!(rows[1].error.is_none());
    Ok(())
}
