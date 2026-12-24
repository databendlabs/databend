// Copyright 2026 Datafuse Labs.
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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::ContextDep;
use databend_common_expression::ContextDeps;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::NumberScalar;
use databend_common_sql::Planner;
use databend_common_sql::plans::Plan;
use databend_common_sql::resolve_context_values;
use databend_common_version::BUILD_INFO;
use databend_query::sessions::TableContextCluster;
use databend_query::sessions::TableContextVariables;
use databend_query::test_kits::ClusterDescriptor;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_query;
use futures_util::TryStreamExt;
use itertools::Itertools;

/// Plans `sql` on a cluster of `nodes`, the first of them local, and tells whether the plan is
/// distributed.
async fn plans_distributed(fixture: &TestFixture, nodes: &[&str], sql: &str) -> Result<bool> {
    let mut cluster = ClusterDescriptor::new();
    for (i, node) in nodes.iter().enumerate() {
        cluster = cluster.with_node_info(
            *node,
            format!("127.0.0.1:{}", 9090 + i),
            "cluster",
            "warehouse",
        );
    }
    let ctx = fixture
        .new_query_ctx_with_cluster(cluster.with_local_id(nodes[0]))
        .await?;
    let (plan, _) = Planner::new(ctx).plan_sql(sql).await?;
    let Plan::Query { s_expr, .. } = plan else {
        panic!("expected a query plan for {sql}");
    };
    Ok(s_expr.planned()?.expr().has_merge_exchange())
}

// A plan cached on a cluster is not served to a single node, where it would fail, and a plan
// cached on a single node is not served to a cluster, which it would leave unused.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_keeps_distributed_and_local_plans_apart() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE TABLE {db}.t (n INT)"))
        .await?;
    fixture
        .execute_command(&format!("INSERT INTO {db}.t VALUES (1)"))
        .await?;

    let cluster = ["node-a", "node-b"];
    let single_node = ["node-a"];

    let sql = format!("SELECT count(*) FROM {db}.t WHERE n > 0");
    assert!(plans_distributed(&fixture, &cluster, &sql).await?);
    assert!(!plans_distributed(&fixture, &single_node, &sql).await?);

    let sql = format!("SELECT count(*) FROM {db}.t WHERE n > 1");
    assert!(!plans_distributed(&fixture, &single_node, &sql).await?);
    assert!(plans_distributed(&fixture, &cluster, &sql).await?);
    Ok(())
}

// A plan that holds the value of `today()` is reused only on the date it was planned on.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_reuses_plans_of_today_only_on_their_date() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE TABLE {db}.t (n INT)"))
        .await?;
    fixture
        .execute_command(&format!("INSERT INTO {db}.t VALUES (1)"))
        .await?;
    let cluster = fixture.new_query_ctx().await?.get_cluster();

    // `VALUES` is evaluated while planning, so the plan holds the date.
    let sql = format!("SELECT d::STRING FROM {db}.t, (VALUES (today())) AS v(d)");
    // 2024-10-04 01:00:00 UTC.
    let start = UNIX_EPOCH + Duration::from_secs(20_000 * 86_400 + 3_600);
    for (hours_later, today) in [(0, "2024-10-04"), (1, "2024-10-04"), (24, "2024-10-05")] {
        let ctx = fixture
            .default_session()
            .create_query_context_with_cluster(
                cluster.clone(),
                &BUILD_INFO,
                Some(start + Duration::from_secs(hours_later * 3_600)),
            )?;
        let blocks = execute_query(ctx, &sql)
            .await?
            .try_collect::<Vec<DataBlock>>()
            .await?;
        let block = DataBlock::concat(&blocks)?;
        assert_eq!(
            block.columns()[0].index(0).unwrap().to_owned(),
            Scalar::String(today.to_string()),
            "{hours_later} hours after the first query"
        );
    }
    Ok(())
}

// Every context a value may depend on resolves for a query, so that the caches can be keyed
// by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_every_context_dependency_resolves() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let values = resolve_context_values(ctx.as_ref(), ContextDeps::all()).await?;
    assert_eq!(values.len(), ContextDeps::all().len());
    Ok(())
}

// Session variables of the same digits but distinct types, or of distinct floats that print
// alike, key the caches apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_variables_key_values_by_type() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let mut keys = Vec::new();
    for value in [
        Scalar::Date(19000),
        Scalar::Timestamp(19000),
        Scalar::Number(19000i32.into()),
        Scalar::String("19000".to_string()),
        Scalar::Number(NumberScalar::Float64(0f64.into())),
        Scalar::Number(NumberScalar::Float64(1e-11f64.into())),
    ] {
        let ctx = fixture.new_query_ctx().await?;
        ctx.set_variable("v".to_string(), value);
        keys.extend(resolve_context_values(ctx.as_ref(), ContextDep::Variables.into()).await?);
    }
    assert_eq!(keys.iter().unique().count(), keys.len(), "{keys:?}");
    Ok(())
}

/// Plans `sql` and returns the first table of the plan. Binding resolves a new table instance,
/// so a plan that comes from the cache, as it is or with its literals replaced, has the table
/// of the cached plan.
async fn plan_root(fixture: &TestFixture, sql: &str) -> Result<Arc<dyn Table>> {
    let ctx = fixture.new_query_ctx().await?;
    let (plan, _) = Planner::new(ctx).plan_sql(sql).await?;
    let Plan::Query { metadata, .. } = plan else {
        panic!("expected a query plan for {sql}");
    };
    let table = metadata.read().table(0).table();
    Ok(table)
}

// A statement differing from a cached one in the literals compared with columns, or in the
// query vector of a distance function, reuses its plan, and a statement differing in any other
// literal does not. What the statements return is tested by `20_0020_planner_cache.test`; that
// a plan is reused shows only here.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_reuses_plans_for_other_literals() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.t (id INT, name STRING, price DECIMAL(10, 2))"),
        format!("CREATE TABLE {db}.t2 (id INT, v STRING)"),
        format!(
            "CREATE TABLE {db}.t_vector_index (id INT, embedding VECTOR(3), \
             VECTOR INDEX idx (embedding) distance = 'cosine')"
        ),
        format!("CREATE TABLE {db}.t_vector (id INT, embedding VECTOR(3))"),
        // A plan is cached only for tables that have a snapshot.
        format!("INSERT INTO {db}.t VALUES (1, 'a', 1.50)"),
        format!("INSERT INTO {db}.t2 VALUES (1, 'x')"),
        format!("INSERT INTO {db}.t_vector_index VALUES (1, [1, 0, 0])"),
        format!("INSERT INTO {db}.t_vector VALUES (1, [1, 0, 0])"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    // The statement of the cached plan, another statement of the same form, and whether the
    // second reuses the plan.
    let cases = [
        (
            "SELECT id FROM t WHERE id = 1",
            "SELECT id FROM t WHERE id = 2",
            true,
        ),
        (
            "SELECT id FROM t WHERE 2 >= id",
            "SELECT id FROM t WHERE 3 >= id",
            true,
        ),
        (
            "SELECT id FROM t WHERE id > -1",
            "SELECT id FROM t WHERE id > -128",
            true,
        ),
        (
            "SELECT id FROM t WHERE name = 'a'",
            "SELECT id FROM t WHERE name = 'ab'",
            true,
        ),
        (
            "SELECT id FROM t WHERE price > 1.50",
            "SELECT id FROM t WHERE price > 2.25",
            true,
        ),
        (
            "SELECT id FROM t WHERE id BETWEEN 1 AND 2",
            "SELECT id FROM t WHERE id BETWEEN 2 AND 3",
            true,
        ),
        (
            "SELECT count(*) FROM t WHERE id > 0 AND name <> 'a'",
            "SELECT count(*) FROM t WHERE id > 1 AND name <> 'b'",
            true,
        ),
        (
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t2.v = 'x'",
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t2.v = 'y'",
            true,
        ),
        // The query vector of a distance function, whether the scan reads a vector index or
        // computes the distance.
        (
            "SELECT id FROM t_vector_index ORDER BY cosine_distance(embedding, [1, 0, 0]::VECTOR(3)) LIMIT 1",
            "SELECT id FROM t_vector_index ORDER BY cosine_distance(embedding, [0.1, 1, 0]::VECTOR(3)) LIMIT 1",
            true,
        ),
        (
            "SELECT id FROM t_vector ORDER BY cosine_distance(embedding, [1, 0, 0]::VECTOR(3)) LIMIT 1",
            "SELECT id FROM t_vector ORDER BY cosine_distance(embedding, [0.1, 1, 0]::VECTOR(3)) LIMIT 1",
            true,
        ),
        // A literal of a select target names its column and stays in the key.
        (
            "SELECT id, id = 1 FROM t WHERE id = 1",
            "SELECT id, id = 1 FROM t WHERE id = 2",
            true,
        ),
        (
            "SELECT id, id = 1 FROM t WHERE id = 1",
            "SELECT id, id = 2 FROM t WHERE id = 1",
            false,
        ),
        (
            "SELECT id, cosine_distance(embedding, [1, 0, 0]::VECTOR(3)) FROM t_vector ORDER BY 2 LIMIT 1",
            "SELECT id, cosine_distance(embedding, [0, 1, 0]::VECTOR(3)) FROM t_vector ORDER BY 2 LIMIT 1",
            false,
        ),
        // A literal of a group key stays in the key too: the other expressions of the statement
        // are matched with it.
        (
            "SELECT count(*) FROM t WHERE id > 0 GROUP BY id > 1",
            "SELECT count(*) FROM t WHERE id > 1 GROUP BY id > 1",
            true,
        ),
        (
            "SELECT count(*) FROM t GROUP BY id > 1",
            "SELECT count(*) FROM t GROUP BY id > 2",
            false,
        ),
        // A literal of another type keys another plan.
        (
            "SELECT id FROM t WHERE price > 1.5",
            "SELECT id FROM t WHERE price > 2.25",
            false,
        ),
        (
            "SELECT id FROM t WHERE id = 1",
            "SELECT id FROM t WHERE id = 300",
            false,
        ),
        // A literal that binding or optimization looks at is not a parameter.
        (
            "SELECT id FROM t WHERE name LIKE 'a%'",
            "SELECT id FROM t WHERE name LIKE 'a'",
            false,
        ),
        (
            "SELECT id FROM t ORDER BY id LIMIT 1",
            "SELECT id FROM t ORDER BY id LIMIT 2",
            false,
        ),
    ];

    let qualify = |sql: &str| {
        let mut sql = sql.to_string();
        for table in ["t_vector_index", "t_vector", "t2", "t"] {
            for (from, to) in [
                (format!(" FROM {table} "), format!(" FROM {db}.{table} ")),
                (format!(" JOIN {table} "), format!(" JOIN {db}.{table} ")),
            ] {
                sql = sql.replace(&from, &to);
            }
        }
        sql
    };
    // A statement that is invalid because an expression is not a group key stays invalid after
    // a statement of the same form, with that group key, is cached.
    for (valid, invalid) in [
        (
            "SELECT id = 1, count(*) FROM t GROUP BY id = 1",
            "SELECT id = 1, count(*) FROM t GROUP BY id = 2",
        ),
        (
            "SELECT count(*) FROM t GROUP BY id > 1 HAVING id > 1",
            "SELECT count(*) FROM t GROUP BY id > 1 HAVING id > 2",
        ),
    ] {
        plan_root(&fixture, &qualify(valid)).await?;
        assert!(
            plan_root(&fixture, &qualify(invalid)).await.is_err(),
            "{invalid} after {valid}"
        );
    }

    for (cached, other, reused) in cases {
        let (cached, other) = (qualify(cached), qualify(other));
        let cached_root = plan_root(&fixture, &cached).await?;
        assert!(
            Arc::ptr_eq(&cached_root, &plan_root(&fixture, &cached).await?),
            "{cached} must be cached"
        );
        let other_root = plan_root(&fixture, &other).await?;
        assert_eq!(Arc::ptr_eq(&cached_root, &other_root), reused, "{other}");
        // A statement of the same form does not evict the plan: it is still served from the
        // cache, from its own plan or from the plan of the other statement.
        let again = plan_root(&fixture, &cached).await?;
        assert!(
            Arc::ptr_eq(&again, &cached_root) || Arc::ptr_eq(&again, &other_root),
            "{cached} must still be cached after {other}"
        );
    }
    Ok(())
}

// A statement that reads CTEs, views, or functions the binder rewrites, such as `coalesce`, is
// cached, and is cached again once a table or a view it reads changes. That a changed table or
// view is read is checked in `20_0020_planner_cache.test`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_caches_ctes_and_views() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.t (n INT)"),
        format!("INSERT INTO {db}.t VALUES (1), (2)"),
        format!("CREATE VIEW {db}.v AS SELECT n FROM {db}.t WHERE n > 0"),
        format!("CREATE VIEW {db}.vv AS SELECT n FROM {db}.v"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let statements = [
        format!("WITH c AS (SELECT n FROM {db}.t) SELECT n FROM c"),
        // A CTE read twice is materialized.
        format!("WITH c AS (SELECT n FROM {db}.t) SELECT a.n FROM c AS a JOIN c AS b ON a.n = b.n"),
        format!("SELECT n FROM {db}.v"),
        format!("SELECT n FROM {db}.vv"),
        format!("WITH c AS (SELECT n FROM {db}.v) SELECT n FROM c"),
        // The plan does not read the view of an unused CTE.
        format!("WITH u AS (SELECT n FROM {db}.v) SELECT n FROM {db}.t"),
        format!("SETTINGS (max_threads = 2) WITH c AS (SELECT n FROM {db}.t) SELECT n FROM c"),
        format!(
            "WITH RECURSIVE r AS (SELECT max(n) AS n FROM {db}.t \
             UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT n FROM r"
        ),
        format!("SELECT n, coalesce(nullif(n, 1), 0) FROM {db}.t"),
    ];
    let changes = [
        None,
        Some(format!("INSERT INTO {db}.t VALUES (3)")),
        Some(format!(
            "CREATE OR REPLACE VIEW {db}.v AS SELECT n + 10 AS n FROM {db}.t"
        )),
    ];
    for (step, change) in changes.iter().enumerate() {
        if let Some(change) = change {
            fixture.execute_command(change).await?;
        }
        for sql in &statements {
            let root = plan_root(&fixture, sql).await?;
            assert!(
                Arc::ptr_eq(&root, &plan_root(&fixture, sql).await?),
                "{sql} must be cached at step {step}"
            );
        }
    }
    Ok(())
}

// A plan is reused only while the names of the statement are the tables it was planned with, and
// holds those names, which the access check reads. What such a statement returns is tested by
// `20_0020_planner_cache.test`; whether the plan is reused, and its names, show only here.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_reuses_plans_for_the_same_tables() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    for sql in [
        "CREATE DATABASE pc_a",
        "CREATE DATABASE pc_b",
        "CREATE TABLE pc_a.t (n INT)",
        "CREATE TABLE pc_b.t (n INT)",
        "INSERT INTO pc_a.t VALUES (1)",
        "INSERT INTO pc_b.t VALUES (2)",
        "USE pc_a",
    ] {
        fixture.execute_command(sql).await?;
    }

    // Planned in `pc_a`: a statement that names its tables in full, and one that does not.
    let qualified = "SELECT n FROM pc_a.t";
    let unqualified = "SELECT n FROM t";
    let mut cached = Vec::new();
    for sql in [qualified, unqualified] {
        let root = plan_root(&fixture, sql).await?;
        assert!(
            Arc::ptr_eq(&root, &plan_root(&fixture, sql).await?),
            "{sql} must be cached"
        );
        cached.push(root);
    }

    // Another database has its own plan of the unqualified name, and takes away neither.
    fixture.execute_command("USE pc_b").await?;
    assert!(Arc::ptr_eq(
        &cached[0],
        &plan_root(&fixture, qualified).await?
    ));
    let other = plan_root(&fixture, unqualified).await?;
    assert!(!Arc::ptr_eq(&cached[1], &other));
    let cte = "WITH t AS (SELECT n FROM pc_a.t) SELECT n FROM t";
    assert!(
        Arc::ptr_eq(
            &plan_root(&fixture, cte).await?,
            &plan_root(&fixture, cte).await?
        ),
        "{cte} must be cached"
    );
    fixture.execute_command("USE pc_a").await?;
    assert!(Arc::ptr_eq(
        &cached[1],
        &plan_root(&fixture, unqualified).await?
    ));

    // The table of a renamed database keeps its id and its metadata.
    fixture
        .execute_command("ALTER DATABASE pc_a RENAME TO pc_c")
        .await?;
    fixture.execute_command("USE pc_c").await?;
    let ctx = fixture.new_query_ctx().await?;
    let (plan, _) = Planner::new(ctx).plan_sql(unqualified).await?;
    let Plan::Query { metadata, .. } = plan else {
        panic!("expected a query plan for {unqualified}");
    };
    assert_eq!(metadata.read().table(0).database(), "pc_c");
    Ok(())
}
