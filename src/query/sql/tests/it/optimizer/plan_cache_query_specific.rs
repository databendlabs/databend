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

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;
use databend_common_expression::ContextDep;
use databend_common_expression::ContextDeps;

use super::column_stat;
use super::table_statistics;
use crate::framework::LiteTableContext;

/// Plans each query with the binder and the production optimizer, and checks whether planning
/// computed a value valid only for this query, and the context binding and planning took
/// values from. The planner
/// cache does not store a plan of the first kind, and keys one by the values of the context.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_planning_records_query_specific_values() -> Result<()> {
    const NONE: ContextDeps = ContextDeps::EMPTY;
    // The current date is a date in the session time zone.
    let current_date = ContextDep::CurrentDate | ContextDep::Timezone;
    let cases = [
        (
            false,
            NONE,
            "SELECT k FROM l WHERE ts > now() - INTERVAL 1 HOUR",
        ),
        (false, NONE, "SELECT rand(), k FROM l"),
        (
            false,
            NONE,
            "SELECT l.k FROM l LEFT JOIN r ON l.k = r.k WHERE l.ts > now()",
        ),
        (
            true,
            NONE,
            "SELECT l.k FROM l LEFT JOIN r ON l.k = r.k WHERE r.ts > now()",
        ),
        (true, NONE, "SELECT * FROM (VALUES (now())) AS v(n)"),
        (true, NONE, "SELECT k < (SELECT rand()) FROM l"),
        (
            false,
            current_date,
            "SELECT k FROM l WHERE ts > today() - 1",
        ),
        (
            false,
            ContextDep::CurrentUser | ContextDep::CurrentDatabase,
            "SELECT current_user(), database(), k FROM l",
        ),
        (
            false,
            current_date,
            "SELECT l.k FROM l LEFT JOIN r ON l.k = r.k WHERE r.ts > current_date",
        ),
        (
            false,
            current_date,
            "SELECT * FROM (VALUES (today())) AS v(d)",
        ),
        (
            true,
            current_date,
            "SELECT * FROM (VALUES (today(), now())) AS v(d, n)",
        ),
    ];

    for (query, deps, sql) in cases {
        let ctx = LiteTableContext::create().await?;
        for table in ["l", "r"] {
            // Statistics on `ts` make cardinality estimation fold `now()`.
            ctx.register_table_sql_with_stats(
                &format!("CREATE TABLE {table} (k INTEGER, ts TIMESTAMP)"),
                Some(table_statistics(1000)),
                HashMap::from([(
                    "ts".to_string(),
                    column_stat(
                        r#"{"min": 0, "max": 86400000000, "ndv": 1000, "null_count": 0}"#,
                        1000,
                    )?,
                )]),
                HashMap::new(),
            )
            .await?;
        }
        let plan = ctx.bind_sql(sql).await?;
        ctx.optimize_plan(plan).await?;
        let values = ctx.get_function_context()?.query_specific_values;
        assert_eq!(values.recorded(), query, "{sql}");
        assert_eq!(values.deps(), deps, "{sql}");
    }

    Ok(())
}
