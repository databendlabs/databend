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

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;

use super::table_statistics;
use crate::framework::LiteTableContext;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_title;

struct CteRuntimeFilterCase {
    name: &'static str,
    description: &'static str,
    sql: &'static str,
    settings: &'static [(&'static str, &'static str)],
}

const TABLES: [(&str, u64); 4] = [
    (
        "CREATE TABLE cte_rf_fact (k INT NOT NULL, v INT NOT NULL)",
        1_000_000,
    ),
    (
        "CREATE TABLE cte_rf_fact2 (k INT NOT NULL, v INT NOT NULL)",
        1_000_000,
    ),
    ("CREATE TABLE cte_rf_mid (k INT NOT NULL)", 100_000),
    ("CREATE TABLE cte_rf_dim (k INT NOT NULL)", 100),
];

async fn setup_context(settings: &[(&str, &str)]) -> Result<Arc<LiteTableContext>> {
    let ctx = LiteTableContext::create().await?;
    for (ddl, rows) in TABLES {
        ctx.register_table_sql_with_stats(
            ddl,
            Some(table_statistics(rows)),
            HashMap::new(),
            HashMap::new(),
        )
        .await?;
    }
    for (name, value) in [
        ("enable_materialized_cte", "1"),
        ("enable_auto_materialize_cte", "1"),
        ("enable_cse_optimizer", "0"),
    ]
    .iter()
    .chain(settings)
    {
        ctx.get_settings()
            .set_setting(name.to_string(), value.to_string())?;
    }
    Ok(ctx)
}

async fn write_case(file: &mut impl std::io::Write, case: &CteRuntimeFilterCase) -> Result<()> {
    let ctx = setup_context(case.settings).await?;
    let raw_plan = ctx.bind_sql(case.sql).await?;
    let optimized_plan = ctx.optimize_plan(raw_plan).await?;

    write_case_title(file, case.name, case.description)?;
    writeln!(file, "sql: {}", case.sql)?;
    writeln!(file, "optimized_plan:")?;
    writeln!(
        file,
        "{}",
        optimized_plan.format_indent(Default::default(), &ctx.stat_context()?)?
    )?;
    writeln!(file)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_materialized_cte_runtime_filter() -> Result<()> {
    let mut file = open_golden_file("optimizer", "materialized_cte_runtime_filter.txt")?;

    let cases = [
        CteRuntimeFilterCase {
            name: "union_of_consumer_filters",
            description: "Each consumer receives the filter of a different join. The producer scan receives a filter on the union of both.",
            sql: "WITH c AS (SELECT k, sum(v) AS s FROM cte_rf_fact GROUP BY k)
SELECT sum(s) FROM c JOIN cte_rf_dim d ON c.k = d.k
UNION ALL
SELECT sum(s) FROM c JOIN cte_rf_mid m ON c.k = m.k",
            settings: &[],
        },
        CteRuntimeFilterCase {
            name: "superset_source_for_dependent_build",
            description: "The second IN joins its consumer with a build side that reads the first consumer. The first IN's filter holds every key of that build side, so it replaces it as a source.",
            sql: "WITH c AS (SELECT f1.k FROM cte_rf_fact f1 JOIN cte_rf_fact2 f2 ON f1.k = f2.k AND f1.v <> f2.v)
SELECT count(*) FROM cte_rf_dim d
WHERE d.k IN (SELECT k FROM c)
  AND d.k IN (SELECT m.k FROM cte_rf_mid m, c WHERE m.k = c.k)",
            settings: &[],
        },
        CteRuntimeFilterCase {
            name: "producer_union_all",
            description: "The producer filter is pushed through UNION ALL inside the producer to both scans.",
            sql: "WITH c AS (SELECT k, v FROM cte_rf_fact UNION ALL SELECT k, v FROM cte_rf_fact2)
SELECT sum(c.v) FROM c JOIN cte_rf_dim d ON c.k = d.k
UNION ALL
SELECT sum(c.v) FROM c JOIN cte_rf_mid m ON c.k = m.k",
            settings: &[],
        },
        CteRuntimeFilterCase {
            name: "uncovered_consumer",
            description: "One consumer is not below a join on the key, so the producer keeps every row.",
            sql: "WITH c AS (SELECT k, sum(v) AS s FROM cte_rf_fact GROUP BY k)
SELECT count(*) FROM c
UNION ALL
SELECT sum(s) FROM c JOIN cte_rf_dim d ON c.k = d.k",
            settings: &[],
        },
        CteRuntimeFilterCase {
            name: "source_reads_the_producer",
            description: "The only join covering a consumer builds from the other consumer, so the producer would wait for itself. No producer filter is planned.",
            sql: "WITH c AS (SELECT k, sum(v) AS s FROM cte_rf_fact GROUP BY k)
SELECT count(*) FROM c c1 JOIN c c2 ON c1.k = c2.k",
            settings: &[],
        },
        CteRuntimeFilterCase {
            name: "setting_disabled",
            description: "enable_materialized_cte_runtime_filter = 0 keeps the consumer filters out of the plan.",
            sql: "WITH c AS (SELECT k, sum(v) AS s FROM cte_rf_fact GROUP BY k)
SELECT sum(s) FROM c JOIN cte_rf_dim d ON c.k = d.k
UNION ALL
SELECT sum(s) FROM c JOIN cte_rf_mid m ON c.k = m.k",
            settings: &[("enable_materialized_cte_runtime_filter", "0")],
        },
    ];

    for case in &cases {
        write_case(&mut file, case).await?;
    }
    Ok(())
}
