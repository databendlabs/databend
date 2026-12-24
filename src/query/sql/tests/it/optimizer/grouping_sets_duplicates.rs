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

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;

use crate::framework::LiteTableContext;

/// A grouping-sets aggregate whose sets are all empty, such as
/// `GROUPING SETS ((), ())`, groups only by `_grouping_id`. The expansion before
/// the partial aggregate computes it, so a distributed plan must not hash the
/// aggregate input by it. Repeating duplicate sets also reads it above the
/// aggregate.
#[tokio::test(flavor = "multi_thread")]
async fn test_grouping_sets_without_keys_plan_in_cluster() -> Result<()> {
    let queries = [
        "SELECT n FROM (SELECT sum(a) AS n FROM t GROUP BY GROUPING SETS (())) g",
        "SELECT count(*), count(DISTINCT n) FROM (SELECT sum(a) AS n FROM t GROUP BY GROUPING SETS ((), ())) g",
        "SELECT a, b, grouping(a, b), count(*) FROM t GROUP BY GROUPING SETS ((a, b), (b, a), (b), ())",
        "SELECT a, count(*) OVER () FROM t GROUP BY GROUPING SETS ((a), (a), ())",
    ];
    for union in ["0", "1"] {
        for nodes in [1, 3] {
            let ctx = LiteTableContext::create().await?;
            ctx.set_cluster_node_num(nodes);
            ctx.set_table_warehouse_distribution(true);
            ctx.register_setup_sql("CREATE TABLE t(a INT, b INT)")
                .await?;
            ctx.get_settings()
                .set_setting("grouping_sets_to_union".to_string(), union.to_string())?;
            for sql in queries {
                let plan = ctx.bind_sql(sql).await?;
                ctx.optimize_plan(plan).await.map_err(|e| {
                    e.add_message_back(format!(
                        " (grouping_sets_to_union={union}, nodes={nodes}, sql={sql})"
                    ))
                })?;
            }
        }
    }
    Ok(())
}
