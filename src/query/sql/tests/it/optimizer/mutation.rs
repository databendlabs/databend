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
use std::io::Write;

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::optimizer::OptimizerContext;
use databend_common_sql::optimizer::ir::MutationPlan;
use databend_common_sql::optimizer::optimize;
use databend_common_sql::plans::Plan;

use crate::framework::LiteTableContext;
use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_header;

#[derive(Clone, Copy, Default)]
struct ExpectedMutation {
    direct: bool,
    truncate: bool,
    no_effect: bool,
    empty_target: bool,
    local_retry: bool,
    predicate_column: bool,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_mutation_preparation() -> Result<()> {
    let mut file = open_golden_file("optimizer", "mutation.txt")?;
    let cases = [
        (
            "direct_update",
            "UPDATE target SET v = v + 1 WHERE k > 10",
            ExpectedMutation {
                direct: true,
                predicate_column: true,
                ..Default::default()
            },
        ),
        (
            "direct_update_false",
            "UPDATE target SET v = v + 1 WHERE false",
            ExpectedMutation {
                direct: true,
                no_effect: true,
                ..Default::default()
            },
        ),
        (
            "direct_delete_filter",
            "DELETE FROM target WHERE k > 10",
            ExpectedMutation {
                direct: true,
                ..Default::default()
            },
        ),
        (
            "direct_delete_all",
            "DELETE FROM target",
            ExpectedMutation {
                direct: true,
                truncate: true,
                ..Default::default()
            },
        ),
        (
            "direct_delete_true",
            "DELETE FROM target WHERE true",
            ExpectedMutation {
                direct: true,
                truncate: true,
                ..Default::default()
            },
        ),
        (
            "direct_delete_false",
            "DELETE FROM target WHERE false",
            ExpectedMutation {
                direct: true,
                no_effect: true,
                ..Default::default()
            },
        ),
        (
            "subquery_update",
            "UPDATE target SET v = v + 1 WHERE k IN (SELECT k FROM source)",
            ExpectedMutation::default(),
        ),
        (
            "subquery_delete",
            "DELETE FROM target WHERE k IN (SELECT k FROM source)",
            ExpectedMutation::default(),
        ),
        (
            "matched_merge",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v",
            ExpectedMutation::default(),
        ),
        (
            "insert_only_merge",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            ExpectedMutation::default(),
        ),
        (
            "mixed_merge",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            ExpectedMutation::default(),
        ),
        (
            "aggregate_source_local_retry",
            "MERGE INTO target t USING (SELECT max(k) AS k, max(v) AS v FROM source) s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            ExpectedMutation {
                local_retry: true,
                ..Default::default()
            },
        ),
        (
            "empty_target_local_retry",
            "MERGE INTO target t USING (SELECT max(k) AS k, max(v) AS v FROM source) s ON t.k = s.k AND t.k > 10 AND t.k < 0 WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            ExpectedMutation {
                empty_target: true,
                local_retry: true,
                ..Default::default()
            },
        ),
        (
            "empty_target_merge",
            "MERGE INTO target t USING source s ON t.k = s.k AND t.k > 10 AND t.k < 0 WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            ExpectedMutation {
                empty_target: true,
                ..Default::default()
            },
        ),
        (
            "empty_source_merge",
            "MERGE INTO target t USING (SELECT * FROM source WHERE false) s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            ExpectedMutation {
                no_effect: true,
                ..Default::default()
            },
        ),
    ];
    for (name, sql, expected) in cases {
        for distributed in [false, true] {
            let case = SqlTestCase {
                name,
                description: "Mutation logical preparation precedes plan selection; distribution finalization keeps its legacy policy.",
                setup_sqls: &[
                    "CREATE TABLE target(k Int64 NOT NULL, v Int64 NOT NULL)",
                    "CREATE TABLE source(k Int64 NOT NULL, v Int64 NOT NULL)",
                ],
                sql,
            };
            let ctx = LiteTableContext::create().await?;
            ctx.set_cluster_node_num(if distributed { 2 } else { 1 });
            ctx.set_table_warehouse_distribution(distributed);
            for setup in case.setup_sqls {
                ctx.register_setup_sql(setup).await?;
            }
            let raw = ctx.bind_sql(sql).await?;
            let Plan::DataMutation {
                s_expr: bound_expr,
                metadata,
                schema,
            } = &raw
            else {
                unreachable!()
            };
            assert!(matches!(bound_expr.as_ref(), MutationPlan::Logical(_)));
            assert!(
                bound_expr.planned().is_err(),
                "bound mutation must not reach execution"
            );
            raw.capture_bound_query_lineage();
            let bound_lineage = raw.query_lineage()?;
            let bound_udfs = bound_expr
                .input_udfs()?
                .into_iter()
                .cloned()
                .collect::<std::collections::HashSet<_>>();
            let opt_ctx =
                OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                    .with_settings(&ctx.get_settings())?;
            opt_ctx.set_enable_distributed_optimization(distributed);
            let optimized = optimize(opt_ctx, raw.clone()).await?;
            let Plan::DataMutation {
                s_expr,
                schema: optimized_schema,
                ..
            } = &optimized
            else {
                unreachable!()
            };
            assert!(matches!(s_expr.as_ref(), MutationPlan::Planned(_)));
            assert!(
                s_expr.logical().is_err(),
                "planned mutation must not reenter logical preparation"
            );
            assert_eq!(bound_lineage, optimized.query_lineage()?);
            assert_eq!(
                bound_udfs,
                s_expr.input_udfs()?.into_iter().cloned().collect()
            );
            let s_expr = s_expr.planned()?;
            let mutation = s_expr.plan().as_mutation().unwrap();
            assert_eq!(
                schema, optimized_schema,
                "bound result schema changed: {name}"
            );
            assert_eq!(
                mutation.strategy == MutationStrategy::Direct,
                expected.direct,
                "{name}"
            );
            assert_eq!(mutation.truncate_table, expected.truncate, "{name}");
            assert_eq!(mutation.no_effect, expected.no_effect, "{name}");
            assert_eq!(
                mutation.predicate_column_index.is_some(),
                expected.predicate_column,
                "{name}"
            );
            if expected.empty_target {
                assert!(
                    !mutation.no_effect,
                    "unmatched inserts must survive an empty target"
                );
                assert!(
                    mutation
                        .matched_evaluators
                        .iter()
                        .all(|action| action.update.is_none())
                );
                assert!(!mutation.can_try_update_column_only);
            }
            if expected.local_retry && distributed {
                assert!(
                    !mutation.distributed,
                    "an internal Merge requires local retry"
                );
                assert!(!s_expr.child(0)?.has_merge_exchange());
            }
            if expected.direct && !expected.truncate && !expected.no_effect {
                assert!(!mutation.direct_filter.is_empty(), "{name}");
            }
            if let Some(predicate) = mutation.predicate_column_index {
                assert!(mutation.required_columns.contains(&predicate), "{name}");
            }
            s_expr.child(0)?.validate_types(metadata)?;
            s_expr.child(0)?.validate_column_scope(metadata)?;
            if !distributed {
                write_case_header(&mut file, &case)?;
                writeln!(
                    file,
                    "raw_plan:\n{}",
                    raw.format_indent(Default::default(), &ctx.stat_context()?)?
                )?;
            }
            writeln!(file, "requested_distributed: {distributed}")?;
            writeln!(
                file,
                "optimized_plan:\n{}",
                optimized.format_indent(Default::default(), &ctx.stat_context()?)?
            )?;
            writeln!(
                file,
                "mutation_state: strategy={:?}, distributed={}, row_id_shuffle={}, no_effect={}, truncate={}, predicate_column={:?}, direct_filter_count={}, matched_update_count={}",
                mutation.strategy,
                mutation.distributed,
                mutation.row_id_shuffle,
                mutation.no_effect,
                mutation.truncate_table,
                mutation.predicate_column_index,
                mutation.direct_filter.len(),
                mutation
                    .matched_evaluators
                    .iter()
                    .filter(|action| action.update.is_some())
                    .count()
            )?;
            writeln!(file)?;
        }
    }
    Ok(())
}

/// The in-place path of MERGE INTO and UPDATE ... FROM: the input carries `_row_id` and only
/// the source columns the clauses read. A broadcast join that keeps each target row on the
/// node that scanned it needs no row id shuffle for an inner join; `matched_merge` of
/// `mutation.txt` shows a hashed target that keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_in_place_mutation_planning() -> Result<()> {
    let mut file = open_golden_file("optimizer", "mutation_in_place.txt")?;
    // (name, sql, source columns the input carries, row id shuffle when distributed)
    let cases: [(&str, &str, &[&str], bool); 6] = [
        (
            "update_two_of_six_source_columns",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v, w = s.x1",
            &["v", "x1"],
            false,
        ),
        (
            "delete_condition_and_insert",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED AND s.x2 > 0 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v, w) VALUES (s.k, s.v, s.x3)",
            &["k", "v", "x2", "x3"],
            true,
        ),
        (
            "update_star_reads_the_target_named_columns",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE * WHEN NOT MATCHED THEN INSERT *",
            &["k", "v", "w"],
            true,
        ),
        (
            "update_a_constant",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = 0",
            &[],
            false,
        ),
        (
            "update_from",
            "UPDATE target t SET v = s.v FROM source s WHERE t.k = s.k",
            &["v"],
            false,
        ),
        (
            "update_from_filter",
            "UPDATE target t SET v = s.v + s.x1 FROM source s WHERE t.k = s.k AND s.x2 > 0",
            &["v", "x1"],
            false,
        ),
    ];
    const TARGET: &str =
        "CREATE TABLE target(k Int64 NOT NULL, v Int64 NOT NULL, w Int64 NOT NULL) ENGINE = FUSE";
    const SOURCE: &str = "CREATE TABLE source(k Int64 NOT NULL, v Int64 NOT NULL, w Int64 NOT NULL, x1 Int64 NOT NULL, x2 Int64 NOT NULL, x3 Int64 NOT NULL)";
    for (name, sql, source_columns, row_id_shuffle) in cases {
        let case = SqlTestCase {
            name,
            description: "In-place mutation: pruned source columns; a broadcast source keeps the target rows of an inner join on their node.",
            setup_sqls: &[TARGET, SOURCE],
            sql,
        };
        write_case_header(&mut file, &case)?;
        for distributed in [false, true] {
            let ctx = LiteTableContext::create().await?;
            ctx.set_cluster_node_num(if distributed { 2 } else { 1 });
            ctx.set_table_warehouse_distribution(distributed);
            ctx.get_settings().set_setting(
                "enable_mutation_in_place_update".to_string(),
                "1".to_string(),
            )?;
            // A large target and a small source: the source is broadcast.
            for (setup, rows) in [(TARGET, 1_000_000), (SOURCE, 100)] {
                ctx.register_table_sql_with_stats(
                    setup,
                    Some(super::table_statistics(rows)),
                    HashMap::new(),
                    HashMap::new(),
                )
                .await?;
            }
            let raw = ctx.bind_sql(sql).await?;
            let Plan::DataMutation { metadata, .. } = &raw else {
                unreachable!()
            };
            let opt_ctx =
                OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                    .with_settings(&ctx.get_settings())?;
            opt_ctx.set_enable_distributed_optimization(distributed);
            let optimized = optimize(opt_ctx, raw.clone()).await?;
            let Plan::DataMutation { s_expr, .. } = &optimized else {
                unreachable!()
            };
            let s_expr = s_expr.planned()?;
            let mutation = s_expr.plan().as_mutation().unwrap();
            assert!(mutation.in_place.is_some(), "{name}: not in place");
            let required = {
                let metadata = metadata.read();
                let mut required = mutation
                    .required_columns
                    .iter()
                    .filter(|column| **column != mutation.row_id_index)
                    .map(|column| {
                        let entry = metadata.column(*column);
                        assert_ne!(
                            entry.table_index(),
                            Some(mutation.target_table_index),
                            "{name}: a target column in the input"
                        );
                        entry.name()
                    })
                    .collect::<Vec<_>>();
                required.sort();
                required
            };
            assert_eq!(required, source_columns, "{name}");
            assert!(mutation.required_columns.contains(&mutation.row_id_index));
            assert_eq!(mutation.distributed, distributed, "{name}");
            assert_eq!(
                mutation.row_id_shuffle,
                !distributed || row_id_shuffle,
                "{name} distributed={distributed}"
            );
            writeln!(file, "requested_distributed: {distributed}")?;
            writeln!(
                file,
                "optimized_plan:\n{}",
                optimized.format_indent(Default::default(), &ctx.stat_context()?)?
            )?;
            writeln!(
                file,
                "mutation_state: strategy={:?}, distributed={}, row_id_shuffle={}, source_columns={:?}",
                mutation.strategy, mutation.distributed, mutation.row_id_shuffle, required
            )?;
            writeln!(file)?;
        }
    }
    Ok(())
}
