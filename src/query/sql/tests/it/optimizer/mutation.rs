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

struct InPlaceCase {
    name: &'static str,
    sql: &'static str,
    /// The source and the target columns the input of the mutation carries.
    source_columns: &'static [&'static str],
    target_columns: &'static [&'static str],
    /// The row id shuffle of the distributed plan.
    row_id_shuffle: bool,
}

/// The in-place path of MERGE INTO and UPDATE ... FROM: the input carries `_row_id`, the source
/// columns the clauses read, and the target columns of an early matched guard: at most 8
/// fixed-size scalars that every matched condition reads. A broadcast join that keeps each
/// target row on the node that scanned it needs no row id shuffle; `matched_merge` of
/// `mutation.txt` shows a hashed target that keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_in_place_mutation_planning() -> Result<()> {
    let mut file = open_golden_file("optimizer", "mutation_in_place.txt")?;
    let cases = [
        InPlaceCase {
            name: "update_two_of_six_source_columns",
            sql: "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v, w = s.x1",
            source_columns: &["v", "x1"],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "delete_condition_and_insert",
            sql: "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED AND s.x2 > 0 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v, w) VALUES (s.k, s.v, s.x3)",
            source_columns: &["k", "v", "x2", "x3"],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "update_from",
            sql: "UPDATE target t SET v = s.v FROM source s WHERE t.k = s.k",
            source_columns: &["v"],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "guard_on_a_small_target_column",
            sql: "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED AND t.v < s.v THEN UPDATE SET v = s.v",
            source_columns: &["v"],
            target_columns: &["v"],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "guard_on_a_small_target_column_and_insert",
            sql: "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED AND t.v < s.v THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v, w) VALUES (s.k, s.v, s.x1)",
            source_columns: &["k", "v", "x1"],
            target_columns: &["v"],
            row_id_shuffle: false,
        },
    ];
    const TARGET: &str =
        "CREATE TABLE target(k Int64 NOT NULL, v Int64 NOT NULL, w Int64 NOT NULL) ENGINE = FUSE";
    const SOURCE: &str = "CREATE TABLE source(k Int64 NOT NULL, v Int64 NOT NULL, w Int64 NOT NULL, x1 Int64 NOT NULL, x2 Int64 NOT NULL, x3 Int64 NOT NULL)";
    for InPlaceCase {
        name,
        sql,
        source_columns,
        target_columns,
        row_id_shuffle,
    } in cases
    {
        let case = SqlTestCase {
            name,
            description: "In-place mutation: pruned source columns, scanned target guard columns; a broadcast source keeps the target rows of an inner join on their node.",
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
            let (mut required, mut required_target) = (vec![], vec![]);
            {
                let metadata = metadata.read();
                for column in mutation.required_columns.iter() {
                    let entry = metadata.column(*column);
                    if *column == mutation.row_id_index {
                        continue;
                    } else if entry.table_index() == Some(mutation.target_table_index) {
                        required_target.push(entry.name());
                    } else {
                        required.push(entry.name());
                    }
                }
            }
            required.sort();
            required_target.sort();
            assert_eq!(required, source_columns, "{name}");
            assert_eq!(required_target, target_columns, "{name}");
            assert!(mutation.required_columns.contains(&mutation.row_id_index));
            assert_eq!(mutation.distributed, distributed, "{name}");
            assert_eq!(
                mutation.row_id_shuffle,
                !distributed || row_id_shuffle,
                "{name} distributed={distributed}"
            );
            writeln!(file, "requested_distributed: {distributed}")?;
            // explain/merge_into_in_place_update.test shows the local plans.
            if distributed {
                writeln!(
                    file,
                    "optimized_plan:\n{}",
                    optimized.format_indent(Default::default(), &ctx.stat_context()?)?
                )?;
            }
            writeln!(
                file,
                "mutation_state: strategy={:?}, distributed={}, row_id_shuffle={}, source_columns={:?}, target_columns={:?}",
                mutation.strategy,
                mutation.distributed,
                mutation.row_id_shuffle,
                required,
                required_target
            )?;
            writeln!(file)?;
        }
    }
    Ok(())
}

/// A matched clause that reads other rows keeps the RowFetch-based path: the in-place path
/// evaluates the clauses per target block, over its rows in `_row_id` order.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_in_place_mutation_fallback() -> Result<()> {
    let cases = [
        (
            "update_value_reads_its_row",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v + 1",
            true,
        ),
        (
            "update_value_reads_other_rows",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = running_difference(s.v)",
            false,
        ),
        (
            "condition_reads_other_rows",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED AND running_difference(s.v) > 0 THEN UPDATE SET v = s.v",
            false,
        ),
        (
            "update_from_value_reads_other_rows",
            "UPDATE target t SET v = running_difference(s.v) FROM source s WHERE t.k = s.k",
            false,
        ),
        // `json_path_transform` evaluates its lambda over the matched values of all the rows.
        (
            "lambda_update_value_reads_its_row",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET doc = json_path_transform(s.doc, '$.n', x -> to_variant(x::Int64 + 1))",
            true,
        ),
        (
            "lambda_update_value_reads_other_rows",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET doc = json_path_transform(s.doc, '$.n', x -> to_variant(running_difference(x::Int64)))",
            false,
        ),
        (
            "lambda_condition_reads_other_rows",
            "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED AND json_path_transform(s.doc, '$.n', x -> to_variant(running_difference(x::Int64)))::Int64 > 0 THEN UPDATE SET v = s.v",
            false,
        ),
        // The target columns are mapped to the stored fields by name.
        (
            "table_alias",
            "MERGE INTO abc AS d USING (SELECT 1 AS id) s ON d.b = s.id WHEN MATCHED THEN UPDATE SET c = d.a",
            true,
        ),
        (
            "quoted_table_alias",
            "MERGE INTO abc AS \"Dst\" USING (SELECT 1 AS id) s ON \"Dst\".b = s.id WHEN MATCHED THEN UPDATE SET c = \"Dst\".a",
            true,
        ),
        (
            "column_alias_list_keeps_names",
            "MERGE INTO abc AS d(a, b, c) USING (SELECT 1 AS id) s ON d.b = s.id WHEN MATCHED THEN UPDATE SET c = d.a",
            true,
        ),
        (
            "column_alias_list_renames",
            "MERGE INTO abc AS d(b, a, c) USING (SELECT 1 AS id) s ON d.b = s.id WHEN MATCHED THEN UPDATE SET c = d.a",
            false,
        ),
        // The not matched rows are sorted for the cluster or partition layout over the fields
        // with the virtual computed ones, but serialized over the stored fields.
        (
            "clustered_virtual_field_matched_only",
            "MERGE INTO cv t USING source s ON t.id = s.k WHEN MATCHED THEN UPDATE SET x = s.v",
            true,
        ),
        (
            "clustered_virtual_field_mixed_matched",
            "MERGE INTO cv t USING source s ON t.id = s.k WHEN MATCHED THEN UPDATE SET x = s.v WHEN NOT MATCHED THEN INSERT (id, k, x) VALUES (s.k, s.k, s.v)",
            false,
        ),
        (
            "partitioned_virtual_field_matched_only",
            "MERGE INTO pv t USING source s ON t.id = s.k WHEN MATCHED THEN UPDATE SET x = s.v",
            true,
        ),
        (
            "partitioned_virtual_field_mixed_matched",
            "MERGE INTO pv t USING source s ON t.id = s.k WHEN MATCHED THEN UPDATE SET x = s.v WHEN NOT MATCHED THEN INSERT (id, k, x) VALUES (s.k, s.k, s.v)",
            false,
        ),
        (
            "clustered_mixed_matched",
            "MERGE INTO c t USING source s ON t.id = s.k WHEN MATCHED THEN UPDATE SET x = s.v WHEN NOT MATCHED THEN INSERT (id, k, x) VALUES (s.k, s.k, s.v)",
            true,
        ),
    ];
    for (name, sql, in_place) in cases {
        let ctx = LiteTableContext::create().await?;
        ctx.get_settings().set_setting(
            "enable_mutation_in_place_update".to_string(),
            "1".to_string(),
        )?;
        for setup in [
            "CREATE TABLE target(k Int64 NOT NULL, v Int64 NOT NULL, doc Variant) ENGINE = FUSE",
            "CREATE TABLE source(k Int64 NOT NULL, v Int64 NOT NULL, doc Variant)",
            "CREATE TABLE abc(a Int64 NOT NULL, b Int64 NOT NULL, c Int64 NOT NULL) ENGINE = FUSE",
            "CREATE TABLE cv(id Int64 NOT NULL, v Int64 NOT NULL AS (id + 1) VIRTUAL, k Int64 NOT NULL, x Int64 NOT NULL) ENGINE = FUSE CLUSTER BY (k)",
            "CREATE TABLE pv(id Int64 NOT NULL, v Int64 NOT NULL AS (id + 1) VIRTUAL, k Int64 NOT NULL, x Int64 NOT NULL) ENGINE = FUSE partition_by = '(k)'",
            "CREATE TABLE c(id Int64 NOT NULL, k Int64 NOT NULL, x Int64 NOT NULL) ENGINE = FUSE CLUSTER BY (k)",
        ] {
            ctx.register_table_sql(setup).await?;
        }
        let raw = ctx.bind_sql(sql).await?;
        let Plan::DataMutation { metadata, .. } = &raw else {
            unreachable!()
        };
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .with_settings(&ctx.get_settings())?;
        let optimized = optimize(opt_ctx, raw.clone()).await?;
        let Plan::DataMutation { s_expr, .. } = &optimized else {
            unreachable!()
        };
        let s_expr = s_expr.planned()?;
        let mutation = s_expr.plan().as_mutation().unwrap();
        assert_eq!(mutation.in_place.is_some(), in_place, "{name}");
    }
    Ok(())
}
