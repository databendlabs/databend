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

use databend_common_exception::Result;

use crate::framework::golden::SqlTestCase;
use crate::framework::golden::SqlTestOutcome;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::setup_context;
use crate::framework::golden::write_case_header;
use crate::framework::golden::write_case_outcome;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_optimize_table_plans() -> Result<()> {
    let setup: &[&str] = &[
        "CREATE TABLE t_plain (id INT NOT NULL, body STRING NOT NULL, v VARIANT, label STRING AS (LOWER(body)) STORED) ENGINE = FUSE",
        "CREATE TABLE t_clustered (id INT NOT NULL, body STRING NOT NULL, v VARIANT) CLUSTER BY (id) ENGINE = FUSE",
        "CREATE ASYNC INVERTED INDEX inv_body ON t_clustered(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t_clustered(body) gram_size = 3",
    ];

    let cases = [
        SqlTestCase {
            name: "default_unclustered_expands_to_compact_then_refresh",
            description: "Default OPTIMIZE TABLE on an unclustered table runs COMPACT followed by single-pass REFRESH.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain",
        },
        SqlTestCase {
            name: "default_clustered_expands_to_compact_recluster_refresh",
            description: "Default OPTIMIZE TABLE on a clustered table runs COMPACT, RECLUSTER, then single-pass REFRESH.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_clustered",
        },
        SqlTestCase {
            name: "explicit_actions_reordered_rewrites_before_refresh",
            description: "Explicit multi-stage actions are canonically ordered COMPACT -> RECLUSTER -> REFRESH regardless of SQL order.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_clustered REFRESH INDEX (inv_body, ng_body) LIMIT 20, RECLUSTER FINAL WHERE id > 10 LIMIT 5, COMPACT SEGMENT LIMIT 8",
        },
        SqlTestCase {
            name: "single_compact_block_with_limit",
            description: "Single COMPACT action binds directly to OptimizeCompactBlock with segment limit.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain COMPACT LIMIT 4",
        },
        SqlTestCase {
            name: "single_compact_segment_with_limit",
            description: "Single COMPACT SEGMENT action binds directly to OptimizeCompactSegment with limit.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain COMPACT SEGMENT LIMIT 12",
        },
        SqlTestCase {
            name: "single_refresh_all_with_where_and_limit",
            description: "Table-scoped REFRESH ALL carries filter predicate and block limit.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain REFRESH WHERE id >= 100 LIMIT 50",
        },
        SqlTestCase {
            name: "single_refresh_stored_columns_subset",
            description: "REFRESH STORED COLUMN narrows the component filter to specific stored columns.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain REFRESH STORED COLUMN (label)",
        },
        SqlTestCase {
            name: "single_refresh_virtual_column_overwrite_with_segment_location",
            description: "REFRESH VIRTUAL COLUMN OVERWRITE parses segment_location selector cleanly.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain REFRESH VIRTUAL COLUMN OVERWRITE WHERE segment_location = '1/seg0.json'",
        },
        SqlTestCase {
            name: "optimize_tables_database_scoped",
            description: "OPTIMIZE TABLES FROM <db> REFRESH binds to RefreshTables scoped to that database.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLES FROM default REFRESH LIMIT 100",
        },
        SqlTestCase {
            name: "optimize_tables_global_scoped",
            description: "OPTIMIZE TABLES REFRESH binds to RefreshTables across all user databases.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLES REFRESH",
        },
        SqlTestCase {
            name: "legacy_refresh_inverted_index_preserves_scalar_output",
            description: "Legacy REFRESH INVERTED INDEX routes through unified RefreshPlan with legacy_scalar output.",
            setup_sqls: setup,
            sql: "REFRESH INVERTED INDEX inv_body ON t_clustered LIMIT 10",
        },
        SqlTestCase {
            name: "legacy_refresh_virtual_column_zero_limit_means_unbounded",
            description: "Legacy REFRESH VIRTUAL COLUMN treats LIMIT 0 as unbounded and preserves legacy_scalar output.",
            setup_sqls: setup,
            sql: "REFRESH VIRTUAL COLUMN FOR t_plain LIMIT 0",
        },
        SqlTestCase {
            name: "duplicate_stage_rejected",
            description: "Specifying the same stage category twice fails during binding.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain COMPACT, COMPACT SEGMENT",
        },
        SqlTestCase {
            name: "duplicate_recluster_stage_rejected",
            description: "Specifying RECLUSTER twice fails during binding.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_clustered RECLUSTER, REFRESH, RECLUSTER FINAL",
        },
        SqlTestCase {
            name: "duplicate_refresh_stage_rejected",
            description: "Specifying REFRESH twice fails during binding.",
            setup_sqls: setup,
            sql: "OPTIMIZE TABLE t_plain REFRESH INDEX, REFRESH VIRTUAL COLUMN",
        },
    ];

    let mut file = open_golden_file("optimizer", "optimize_table.txt")?;
    for case in &cases {
        let ctx = setup_context(case).await?;
        write_case_header(&mut file, case)?;
        let outcome = match ctx.bind_sql(case.sql).await {
            Ok(plan) => {
                SqlTestOutcome::Plan(plan.format_indent(Default::default(), &ctx.stat_context()?)?)
            }
            Err(err) => SqlTestOutcome::Error {
                code: err.code(),
                message: err.message(),
            },
        };
        write_case_outcome(&mut file, &outcome)?;
    }
    Ok(())
}
