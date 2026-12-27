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

//! Integration tests for `OPTIMIZE TABLE` / `OPTIMIZE TABLES` / unified `REFRESH` covering
//! recovery from corrupted/legacy metadata, RBAC/masking/TOCTOU security, lock-free segment-claim
//! concurrency, and logical/physical `EXPLAIN` plan shapes.

mod concurrency;
mod explain;
mod recovery;
mod security;

use std::sync::Arc;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_sql::Planner;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::operations::PlannedUnifiedRefresh;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::RefreshPlanOptions;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_common_version::BUILD_INFO;
use databend_query::interpreters::InterpreterFactory;
use databend_query::interpreters::InterpreterPtr;
use databend_query::physical_plans::build_refresh_physical_plan;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelineCompleteExecutor;
use databend_query::schedulers::build_query_pipeline_without_render_result_set;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use databend_query::test_kits::execute_query;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use futures_util::TryStreamExt;

pub(super) type Result<T = ()> = anyhow::Result<T>;

/// A result row of `OPTIMIZE`.
#[derive(Debug)]
pub(super) struct Row {
    pub table: String,
    pub action: String,
    pub blocks: (u64, u64),
    pub components: String,
    pub refreshed_blocks: u64,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub status: String,
    pub error: Option<String>,
}

impl Row {
    pub fn summary(&self) -> (&str, &str, u64, &str) {
        (
            &self.table,
            &self.components,
            self.refreshed_blocks,
            &self.status,
        )
    }
}

pub(super) struct Env {
    pub fixture: TestFixture,
    pub database: String,
}

impl Env {
    pub async fn setup() -> Result<Self> {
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

    pub async fn run(&self, statements: &[&str]) -> Result {
        for sql in statements {
            self.fixture.execute_command(sql).await?;
        }
        Ok(())
    }

    pub async fn rows(&self, sql: &str) -> Result<Vec<Row>> {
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

    pub async fn row(&self, sql: &str) -> Result<Row> {
        let mut rows = self.rows(sql).await?;
        assert_eq!(rows.len(), 1, "expected 1 row from `{sql}`, got {rows:?}");
        Ok(rows.remove(0))
    }

    pub async fn error_code(&self, sql: &str) -> u16 {
        self.fixture
            .execute_command(sql)
            .await
            .expect_err(sql)
            .code()
    }

    pub async fn table(&self, name: &str) -> Result<(Arc<QueryContext>, Arc<dyn Table>)> {
        let ctx = self.fixture.new_query_ctx().await?;
        let table = ctx.get_table("default", &self.database, name).await?;
        Ok((ctx, table))
    }

    pub async fn segments(&self, name: &str) -> Result<Vec<Location>> {
        let (_, table) = self.table(name).await?;
        segments(fuse(&table)).await
    }

    pub async fn first_block(&self, name: &str) -> Result<Arc<BlockMeta>> {
        let (_, table) = self.table(name).await?;
        let f = fuse(&table);
        let segs = segments(f).await?;
        Ok(blocks_of(f, &segs[0]).await?.remove(0))
    }

    /// Authorizes a statement without running it.
    pub async fn authorize(&self, sql: &str) -> Result<(Arc<QueryContext>, InterpreterPtr)> {
        authorize_on(&self.fixture.default_session(), sql).await
    }

    pub async fn snapshot_count(&self, table: &str) -> Result<u64> {
        snapshot_count_on(&self.fixture.default_session(), &self.database, table).await
    }

    pub async fn latest_snapshot_id(&self, table: &str) -> Result<String> {
        let sql = format!(
            "SELECT snapshot_id FROM fuse_snapshot('{}', '{table}') ORDER BY timestamp DESC LIMIT 1",
            self.database
        );
        Ok(self.query_string_col(&sql).await?.remove(0))
    }

    pub async fn fuse_block_counts(&self, table: &str, exprs: &[&str]) -> Result<Vec<u64>> {
        let sql = format!(
            "SELECT {} FROM fuse_block('{}', '{table}')",
            exprs.join(", "),
            self.database
        );
        query_u64_row_on(&self.fixture.default_session(), &sql, exprs.len()).await
    }

    pub async fn query_i64_col(&self, sql: &str) -> Result<Vec<i64>> {
        Ok(query_i64_col_on(&self.fixture.default_session(), sql).await?)
    }

    pub async fn query_string_col(&self, sql: &str) -> Result<Vec<String>> {
        let blocks: Vec<_> = self.fixture.execute_query(sql).await?.try_collect().await?;
        let mut out = Vec::new();
        for block in &blocks {
            for r in 0..block.num_rows() {
                out.push(
                    block
                        .get_by_offset(0)
                        .index(r)
                        .unwrap()
                        .into_string()
                        .unwrap()
                        .to_string(),
                );
            }
        }
        Ok(out)
    }

    pub async fn explain(&self, sql: &str) -> Result<String> {
        let lines: Vec<String> = self
            .query_string_col(sql)
            .await?
            .into_iter()
            .map(|line| line.replace(&self.database, "<db>"))
            .collect();
        Ok(lines.join("\n"))
    }

    pub async fn seed_all_index_table(&self, name: &str, prefix: &str) -> Result {
        self.run(&[
            "SET compact_newest_data_wait_secs = 0",
            "SET vector_index_build_threshold = 0",
            &format!(
                "CREATE TABLE {name} (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY NOT NULL, v VARIANT NOT NULL) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 4 ENABLE_VIRTUAL_COLUMN = TRUE"
            ),
            &format!(
                "INSERT INTO {name} VALUES (1, 'alpha one', [1, 0, 0], to_geometry('POINT(0 0)'), '{{\"k\": 1}}')"
            ),
            &format!(
                "INSERT INTO {name} VALUES (2, 'beta two', [0, 1, 0], to_geometry('POINT(1 1)'), '{{\"k\": 2}}')"
            ),
            &format!(
                "INSERT INTO {name} VALUES (3, 'gamma three', [0, 0, 1], to_geometry('POINT(2 2)'), '{{\"k\": 3}}'), (4, 'delta four', [1, 1, 0], to_geometry('POINT(3 3)'), '{{\"k\": 4}}')"
            ),
            &format!("CREATE ASYNC INVERTED INDEX inv_{prefix} ON {name}(body)"),
            &format!("CREATE ASYNC NGRAM INDEX ng_{prefix} ON {name}(body) gram_size = 3"),
            &format!("CREATE ASYNC VECTOR INDEX vec_{prefix} ON {name}(vec) distance = 'l2'"),
            &format!("CREATE ASYNC SPATIAL INDEX sp_{prefix} ON {name}(geom)"),
        ])
        .await
    }

    pub async fn append_two_full_segments(&self, name: &str) -> Result {
        self.run(&[
            &format!(
                "INSERT INTO {name} VALUES (5, 'eps five', [0, 1, 1], to_geometry('POINT(4 4)'), '{{\"k\": 5}}'), (6, 'zeta six', [1, 0, 1], to_geometry('POINT(5 5)'), '{{\"k\": 6}}')"
            ),
            &format!(
                "INSERT INTO {name} VALUES (7, 'eta seven', [1, 1, 1], to_geometry('POINT(6 6)'), '{{\"k\": 7}}'), (8, 'theta eight', [0, 0, 0], to_geometry('POINT(7 7)'), '{{\"k\": 8}}')"
            ),
        ])
        .await
    }

    pub async fn list_table_files(&self, name: &str) -> Result<Vec<String>> {
        let (_, table) = self.table(name).await?;
        let f = fuse(&table);
        let prefix = format!("{}/", f.meta_location_generator().prefix());
        let mut files: Vec<String> = f
            .get_operator()
            .list_with(&prefix)
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        files.sort();
        Ok(files)
    }
}

pub(super) fn fuse(table: &Arc<dyn Table>) -> &FuseTable {
    FuseTable::try_from_table(table.as_ref()).unwrap()
}

pub(super) async fn segments(table: &FuseTable) -> Result<Vec<Location>> {
    Ok(table.read_table_snapshot().await?.unwrap().segments.clone())
}

pub(super) async fn blocks_of(
    table: &FuseTable,
    segment: &Location,
) -> Result<Vec<Arc<BlockMeta>>> {
    let reader = SegmentInfoReader::new(table.get_operator(), table.schema());
    Ok(reader
        .read(segment, &CachePolicy::BYPASS)
        .await?
        .block_metas()?)
}

pub(super) async fn plan_all(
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

pub(super) async fn execute_refresh_plan(
    ctx: Arc<QueryContext>,
    table: &FuseTable,
    plan: PlannedUnifiedRefresh,
) -> Result<Option<RefreshCommitOutcome>> {
    let receipt = RefreshCommitReceipt::default();
    let phys_plan = build_refresh_physical_plan(&ctx, table, plan, Some(receipt.clone()))?;
    let mut build_res = build_query_pipeline_without_render_result_set(&ctx, &phys_plan).await?;
    build_res.set_max_threads(2);
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);
    PipelineCompleteExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?
        .execute()
        .await?;
    let outcome = receipt.lock().take();
    Ok(outcome)
}

pub(super) async fn authorize_on(
    session: &Arc<Session>,
    sql: &str,
) -> Result<(Arc<QueryContext>, InterpreterPtr)> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
    let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
    Ok((ctx, interpreter))
}

pub(super) async fn exec_on(
    session: &Arc<Session>,
    sql: &str,
) -> databend_common_exception::Result<()> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    execute_command(ctx, sql).await
}

pub(super) async fn query_i64_col_on(
    session: &Arc<Session>,
    sql: &str,
) -> databend_common_exception::Result<Vec<i64>> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let blocks: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
    let mut out = Vec::new();
    for block in &blocks {
        for r in 0..block.num_rows() {
            let value = block
                .get_by_offset(0)
                .index(r)
                .unwrap()
                .to_string()
                .parse::<i64>()
                .unwrap();
            out.push(value);
        }
    }
    Ok(out)
}

pub(super) async fn query_u64_row_on(
    session: &Arc<Session>,
    sql: &str,
    cols: usize,
) -> Result<Vec<u64>> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let blocks: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
    let mut out = Vec::with_capacity(cols);
    for c in 0..cols {
        out.push(
            blocks[0]
                .get_by_offset(c)
                .index(0)
                .unwrap()
                .to_string()
                .parse::<u64>()?,
        );
    }
    Ok(out)
}

pub(super) async fn snapshot_count_on(
    session: &Arc<Session>,
    db: &str,
    table: &str,
) -> Result<u64> {
    let sql = format!("SELECT count() FROM fuse_snapshot('{db}', '{table}')");
    Ok(query_u64_row_on(session, &sql, 1).await?[0])
}
