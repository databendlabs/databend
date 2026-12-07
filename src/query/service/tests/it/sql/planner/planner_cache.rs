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
use databend_query::sessions::TableContextSettings;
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

async fn query_ids(fixture: &TestFixture, sql: &str) -> Result<Vec<String>> {
    let ctx = fixture.new_query_ctx().await?;
    let blocks = execute_query(ctx, sql)
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    let block = DataBlock::concat(&blocks)?;
    Ok((0..block.num_rows())
        .map(|row| block.columns()[0].index(row).unwrap().to_string())
        .collect())
}

// A vector search plan cached for one query vector is reused for another, with the vector
// replaced, whether the scan reads a vector index or computes the distance.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_reuses_vector_search_plans_for_other_vectors() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for (table, index) in [
        (
            "t_vector_index",
            ", VECTOR INDEX idx (embedding) distance = 'cosine'",
        ),
        ("t_vector", ""),
    ] {
        fixture
            .execute_command(&format!(
                "CREATE TABLE {db}.{table} (id INT, embedding VECTOR(3){index})"
            ))
            .await?;
        fixture
            .execute_command(&format!(
                "INSERT INTO {db}.{table} VALUES (1, [1, 0, 0]), (2, [0, 1, 0]), (3, [0, 0, 1]), (4, [1, 1, 0])"
            ))
            .await?;

        // The nearest row of each query vector.
        let searches = [
            ("[1, 0, 0]", "1"),
            ("[0.1, 1, 0]", "2"),
            ("[0, -0.1, 1]", "3"),
            ("[0.9, 1, 0.0]", "4"),
            ("[1, 0, 0]", "1"),
        ];
        let search = |vector: &str| {
            format!(
                "SELECT id FROM {db}.{table} ORDER BY cosine_distance(embedding, {vector}::VECTOR(3)) LIMIT 1"
            )
        };
        let cached_root = plan_root(&fixture, &search(searches[0].0)).await?;
        for (vector, nearest) in searches {
            let sql = search(vector);
            assert!(
                Arc::ptr_eq(&cached_root, &plan_root(&fixture, &sql).await?),
                "the plan of {sql} must come from the cache"
            );
            assert_eq!(query_ids(&fixture, &sql).await?, vec![nearest], "{sql}");
        }

        // An output column named after the vector cannot be reused for another vector.
        let select_distance = |vector: &str| {
            format!(
                "SELECT id, cosine_distance(embedding, {vector}::VECTOR(3)) FROM {db}.{table} ORDER BY 2 LIMIT 1"
            )
        };
        let first = plan_root(&fixture, &select_distance("[1, 0, 0]")).await?;
        let second = plan_root(&fixture, &select_distance("[0, 1, 0]")).await?;
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(
            query_ids(&fixture, &select_distance("[0, 1, 0]")).await?,
            vec!["2"]
        );
    }
    Ok(())
}

async fn query_rows(fixture: &TestFixture, sql: &str, planner_cache: bool) -> Result<Vec<String>> {
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_setting(
        "enable_planner_cache".to_string(),
        (planner_cache as u8).to_string(),
    )?;
    let blocks = execute_query(ctx, sql)
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    let mut rows = blocks
        .iter()
        .flat_map(|block| {
            (0..block.num_rows()).map(move |row| {
                block
                    .columns()
                    .iter()
                    .map(|column| column.index(row).unwrap().to_string())
                    .join("|")
            })
        })
        .collect::<Vec<_>>();
    rows.sort();
    Ok(rows)
}

// A statement differing from a cached one in the literals compared with columns reuses its plan,
// with the literals replaced, and a plan that holds a literal in another form is not reused for
// other values. Either way a statement returns what it returns without the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planner_cache_reuses_plans_for_other_literals() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.t (id INT, name STRING, price DECIMAL(10, 2), d DATE)"),
        format!(
            "INSERT INTO {db}.t VALUES (1, 'a', 1.50, '2024-01-01'), (2, 'b', 2.25, '2024-01-02'), \
             (3, 'ab', 3.00, '2024-01-03'), (-1, 'c', 0.10, '2024-01-04')"
        ),
        format!("CREATE TABLE {db}.t2 (id INT, v STRING)"),
        format!("INSERT INTO {db}.t2 VALUES (1, 'x'), (2, 'y'), (3, 'x')"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    // The statement of the cached plan, another statement of the same form, and whether the
    // second reuses the plan; `None` where it may or may not.
    let cases: Vec<(String, String, Option<bool>)> = [
        (
            "SELECT id FROM t WHERE id = 1",
            "SELECT id FROM t WHERE id = 2",
            Some(true),
        ),
        (
            "SELECT id FROM t WHERE 2 >= id",
            "SELECT id FROM t WHERE 3 >= id",
            Some(true),
        ),
        (
            "SELECT id FROM t WHERE id = -1",
            "SELECT id FROM t WHERE id = -2",
            Some(true),
        ),
        (
            "SELECT id FROM t WHERE name = 'a'",
            "SELECT id FROM t WHERE name = 'ab'",
            Some(true),
        ),
        (
            "SELECT id FROM t WHERE price > 1.50",
            "SELECT id FROM t WHERE price > 2.25",
            Some(true),
        ),
        (
            "SELECT id FROM t WHERE id BETWEEN 1 AND 2",
            "SELECT id FROM t WHERE id BETWEEN 2 AND 3",
            Some(true),
        ),
        (
            "SELECT count(*) FROM t WHERE id > 0 AND name <> 'a'",
            "SELECT count(*) FROM t WHERE id > 1 AND name <> 'b'",
            Some(true),
        ),
        (
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t2.v = 'x'",
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t2.v = 'y'",
            Some(true),
        ),
        // A literal of a select target names its column and stays in the key.
        (
            "SELECT id, id = 1 FROM t WHERE id = 1",
            "SELECT id, id = 1 FROM t WHERE id = 2",
            Some(true),
        ),
        (
            "SELECT id, id = 1 FROM t WHERE id = 1",
            "SELECT id, id = 2 FROM t WHERE id = 1",
            Some(false),
        ),
        // A literal of another type keys another plan.
        (
            "SELECT id FROM t WHERE price > 1.5",
            "SELECT id FROM t WHERE price > 2.25",
            Some(false),
        ),
        (
            "SELECT id FROM t WHERE id = 1",
            "SELECT id FROM t WHERE id = 300",
            Some(false),
        ),
        // A literal that binding or optimization looks at is not a parameter.
        (
            "SELECT id FROM t WHERE name LIKE 'a%'",
            "SELECT id FROM t WHERE name LIKE 'a'",
            Some(false),
        ),
        (
            "SELECT id FROM t ORDER BY id LIMIT 1",
            "SELECT id FROM t ORDER BY id LIMIT 2",
            Some(false),
        ),
        (
            "SELECT id FROM t WHERE id = 2.0",
            "SELECT id FROM t WHERE id = 2.5",
            None,
        ),
        (
            "SELECT id FROM t WHERE d = '2024-01-01'",
            "SELECT id FROM t WHERE d = '2024-01-02'",
            None,
        ),
        (
            "SELECT id FROM t WHERE id > 1 AND id > 2",
            "SELECT id FROM t WHERE id > 3 AND id > 2",
            None,
        ),
        (
            "SELECT id FROM t WHERE id = 1 AND id = 2",
            "SELECT id FROM t WHERE id = 1 AND id = 1",
            None,
        ),
        (
            "SELECT id FROM t WHERE id = 1 OR id = 1",
            "SELECT id FROM t WHERE id = 1 OR id = 2",
            None,
        ),
        // Predicates that filter inference merges, absorbs, or derives from each other.
        (
            "SELECT id FROM t WHERE id >= 1 AND id <= 1",
            "SELECT id FROM t WHERE id >= 1 AND id <= 3",
            None,
        ),
        (
            "SELECT id FROM t WHERE id = 1 AND id > 0",
            "SELECT id FROM t WHERE id = 1 AND id > 5",
            None,
        ),
        (
            "SELECT id FROM t WHERE id > 0 AND id <> 2",
            "SELECT id FROM t WHERE id > 2 AND id <> 2",
            None,
        ),
        (
            "SELECT id FROM t WHERE id <> 1 AND id <> 2",
            "SELECT id FROM t WHERE id <> 1 AND id <> 1",
            None,
        ),
        (
            "SELECT id FROM t WHERE id > 1 AND id < 3",
            "SELECT id FROM t WHERE id > 3 AND id < 1",
            None,
        ),
        (
            "SELECT id FROM t WHERE id > -1",
            "SELECT id FROM t WHERE id > -128",
            Some(true),
        ),
        (
            "SELECT id FROM t WHERE price = 1.50 AND price > 1.00",
            "SELECT id FROM t WHERE price = 1.50 AND price > 2.00",
            None,
        ),
        (
            "SELECT id FROM t WHERE name = 'a' AND name = 'b'",
            "SELECT id FROM t WHERE name = 'a' AND name = 'a'",
            None,
        ),
        (
            "SELECT id FROM t WHERE id = 1 OR id = 2",
            "SELECT id FROM t WHERE id = 3 OR id = 3",
            None,
        ),
        ("SELECT id, id = 1 FROM t", "SELECT id, id = 2 FROM t", None),
        (
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t.id = 1 AND t2.id < 3",
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t.id = 3 AND t2.id < 3",
            None,
        ),
        (
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t.id > 1",
            "SELECT t.id FROM t JOIN t2 ON t.id = t2.id WHERE t.id > 2",
            None,
        ),
        (
            "SELECT id FROM t WHERE id = (SELECT max(id) FROM t WHERE id < 2)",
            "SELECT id FROM t WHERE id = (SELECT max(id) FROM t WHERE id < 3)",
            None,
        ),
    ]
    .into_iter()
    .map(|(cached, other, reused)| {
        let qualify = |sql: &str| {
            sql.replace(" t ", &format!(" {db}.t "))
                .replace(" t2 ", &format!(" {db}.t2 "))
                .replace(" FROM t", &format!(" FROM {db}.t"))
        };
        (qualify(cached), qualify(other), reused)
    })
    .collect();

    for (cached, other, reused) in cases {
        let cached_root = plan_root(&fixture, &cached).await?;
        assert!(
            Arc::ptr_eq(&cached_root, &plan_root(&fixture, &cached).await?),
            "{cached} must be cached"
        );
        let other_root = plan_root(&fixture, &other).await?;
        if let Some(reused) = reused {
            assert_eq!(Arc::ptr_eq(&cached_root, &other_root), reused, "{other}");
        }
        // A statement of the same form does not evict the plan: it is still served from the
        // cache, from its own plan or from the plan of the other statement.
        let again = plan_root(&fixture, &cached).await?;
        assert!(
            Arc::ptr_eq(&again, &cached_root) || Arc::ptr_eq(&again, &other_root),
            "{cached} must still be cached after {other}"
        );
        for sql in [&other, &cached] {
            assert_eq!(
                query_rows(&fixture, sql, true).await?,
                query_rows(&fixture, sql, false).await?,
                "{sql} after {cached}"
            );
        }
    }
    Ok(())
}
