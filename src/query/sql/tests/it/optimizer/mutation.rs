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
            "direct_delete_block_and_segment_name",
            "DELETE FROM target AS t WHERE (t._segment_name IN ('s1', 's2') OR t._block_name = 'b') AND k > 10",
            ExpectedMutation {
                direct: true,
                ..Default::default()
            },
        ),
        (
            "row_id_delete",
            "DELETE FROM target WHERE _row_id > 0 AND _block_name = 'b'",
            ExpectedMutation::default(),
        ),
        (
            "block_name_update",
            "UPDATE target SET v = v + 1 WHERE _block_name = 'b'",
            ExpectedMutation::default(),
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
            if mutation.strategy == MutationStrategy::NotMatchedOnly && !mutation.no_effect {
                assert!(
                    mutation.row_id_index.is_dummy_column(),
                    "{name}: NotMatchedOnly must not bind target _row_id"
                );
                let meta_guard = metadata.read();
                assert!(
                    mutation
                        .required_columns
                        .iter()
                        .all(|col| meta_guard.column(*col).name() != "_row_id"),
                    "{name}: NotMatchedOnly must not require target _row_id"
                );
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
                "mutation_state: strategy={:?}, in_place={}, distributed={}, row_id_shuffle={}, no_effect={}, truncate={}, predicate_column={:?}, direct_filter_count={}, matched_update_count={}",
                mutation.strategy,
                mutation.in_place.is_some(),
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
        InPlaceCase {
            name: "subquery_delete",
            sql: "DELETE FROM target WHERE k IN (SELECT k FROM source)",
            source_columns: &[],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "subquery_not_in_delete",
            sql: "DELETE FROM target WHERE k NOT IN (SELECT k FROM source)",
            source_columns: &[],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "subquery_update",
            sql: "UPDATE target SET v = v + 1 WHERE k IN (SELECT k FROM source)",
            source_columns: &[],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "folded_constant_update_from",
            sql: "UPDATE target SET v = s.v FROM (SELECT 42 AS v) s WHERE target.k > 10",
            source_columns: &["v"],
            target_columns: &[],
            row_id_shuffle: false,
        },
        InPlaceCase {
            name: "column_alias_merge",
            sql: "MERGE INTO target AS d(w, k, v) USING source s ON d.w = s.k WHEN MATCHED THEN UPDATE SET w = d.v + s.v",
            source_columns: &["v"],
            target_columns: &[],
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

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_not_matched_insert_values_skips_computed_columns() -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.register_setup_sql(
        "CREATE TABLE target_comp(a Int64, b Int64 AS (a + 1) VIRTUAL, c Int64 AS (a * 2) STORED, d String) ENGINE = FUSE",
    )
    .await?;
    ctx.register_setup_sql("CREATE TABLE source_comp(a Int64, d String)")
        .await?;

    for sql in [
        "MERGE INTO target_comp t USING source_comp s ON t.a = s.a WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.d)",
        "MERGE INTO target_comp t USING source_comp s ON t.a = s.a WHEN MATCHED THEN UPDATE * WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.d)",
    ] {
        let raw = ctx.bind_sql(sql).await?;
        let Plan::DataMutation { metadata, .. } = &raw else {
            unreachable!()
        };
        let metadata = metadata.clone();
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .with_settings(&ctx.get_settings())?;
        let optimized = optimize(opt_ctx, raw).await?;
        let Plan::DataMutation { s_expr, .. } = &optimized else {
            unreachable!()
        };
        let s_expr = s_expr.planned()?;
        let mutation = s_expr.plan().as_mutation().unwrap();
        assert_eq!(mutation.unmatched_evaluators.len(), 1);
        let ev = &mutation.unmatched_evaluators[0];
        let insert_cols: Vec<_> = ev
            .source_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(insert_cols, vec!["a", "d"]);
        assert_eq!(ev.values.len(), 2);
        s_expr.child(0)?.validate_types(&metadata)?;
        s_expr.child(0)?.validate_column_scope(&metadata)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_cow_correlated_update_marks_only_target_scan_lazy() -> Result<()> {
    use databend_common_sql::optimizer::ir::PExpr;
    use databend_common_sql::plans::PhysicalRelOperator;

    fn collect_target_scans(node: &PExpr, table_index: usize, out: &mut Vec<(usize, bool)>) {
        if let PhysicalRelOperator::Scan(scan) = node.plan()
            && scan.table_index == table_index
        {
            out.push((scan.scan_id, scan.is_lazy_table));
        }
        for child in node.children() {
            collect_target_scans(child, table_index, out);
        }
    }

    let ctx = LiteTableContext::create().await?;
    ctx.get_settings().set_setting(
        "enable_mutation_in_place_update".to_string(),
        "0".to_string(),
    )?;
    ctx.register_setup_sql(
        "CREATE TABLE target_corr(id Int64, grp Int64, v Int64, pad String) ENGINE = FUSE",
    )
    .await?;
    ctx.register_setup_sql("CREATE TABLE src_corr(id Int64)")
        .await?;

    let sql = "UPDATE target_corr SET v = v + 1 WHERE id IN (SELECT s.id FROM src_corr s WHERE s.id < target_corr.grp)";
    let raw = ctx.bind_sql(sql).await?;
    let Plan::DataMutation { metadata, .. } = &raw else {
        unreachable!()
    };
    let metadata = metadata.clone();
    let opt_ctx = OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
        .with_settings(&ctx.get_settings())?;
    let optimized = optimize(opt_ctx, raw).await?;
    let Plan::DataMutation { s_expr, .. } = &optimized else {
        unreachable!()
    };
    let s_expr = s_expr.planned()?;
    let mutation = s_expr.plan().as_mutation().unwrap();
    assert!(mutation.in_place.is_none());

    let mut scans = Vec::new();
    collect_target_scans(s_expr, mutation.target_table_index, &mut scans);
    assert_eq!(
        scans.len(),
        2,
        "expected target scan + decorrelated outer scan copy, got {scans:?}"
    );
    assert_ne!(scans[0].0, scans[1].0, "scan_ids must be distinct");
    assert_eq!(
        scans.iter().filter(|(_, is_lazy)| *is_lazy).count(),
        1,
        "only the real mutation target scan may be marked is_lazy_table: {scans:?}"
    );
    s_expr.child(0)?.validate_types(&metadata)?;
    s_expr.child(0)?.validate_column_scope(&metadata)?;
    Ok(())
}

/// On a change tracking table, the target scan of a copy-on-write DELETE neither fills in nor
/// requires the stream columns: the DELETE computes them when it rewrites a block. A
/// copy-on-write UPDATE still fills them in.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_cow_delete_target_scan_skips_stream_columns() -> Result<()> {
    use databend_common_sql::optimizer::ir::PExpr;
    use databend_common_sql::plans::PhysicalRelOperator;

    fn target_scan_fills_stream_columns(node: &PExpr, table_index: usize) -> Option<bool> {
        if let PhysicalRelOperator::Scan(scan) = node.plan()
            && scan.table_index == table_index
        {
            return Some(scan.update_stream_columns);
        }
        node.children()
            .find_map(|child| target_scan_fills_stream_columns(child, table_index))
    }

    let ctx = LiteTableContext::create().await?;
    ctx.register_setup_sql(
        "CREATE TABLE target_ct(a Int64, b Int64) ENGINE = FUSE change_tracking = true",
    )
    .await?;
    ctx.register_setup_sql("CREATE TABLE source_ct(a Int64)")
        .await?;

    for (sql, is_delete) in [
        ("DELETE FROM target_ct WHERE _snapshot_name != ''", true),
        (
            "DELETE FROM target_ct WHERE a IN (SELECT a FROM source_ct) AND _origin_block_id IS NULL",
            true,
        ),
        (
            "UPDATE target_ct SET b = b + 1 WHERE _block_name != ''",
            false,
        ),
    ] {
        let raw = ctx.bind_sql(sql).await?;
        let Plan::DataMutation { metadata, .. } = &raw else {
            unreachable!()
        };
        let metadata = metadata.clone();
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .with_settings(&ctx.get_settings())?;
        let optimized = optimize(opt_ctx, raw).await?;
        let Plan::DataMutation { s_expr, .. } = &optimized else {
            unreachable!()
        };
        let s_expr = s_expr.planned()?;
        let mutation = s_expr.plan().as_mutation().unwrap();
        assert!(mutation.in_place.is_none(), "{sql}: not copy-on-write");

        let fills = target_scan_fills_stream_columns(s_expr, mutation.target_table_index);
        assert_eq!(fills, Some(!is_delete), "{sql}");
        let requires_stream_column = {
            let metadata = metadata.read();
            mutation
                .required_columns
                .iter()
                .any(|column| metadata.column(*column).is_stream_column())
        };
        assert_eq!(requires_stream_column, !is_delete, "{sql}");
        s_expr.child(0)?.validate_types(&metadata)?;
        s_expr.child(0)?.validate_column_scope(&metadata)?;
    }
    Ok(())
}

struct LocalityCase {
    name: &'static str,
    sql: &'static str,
    in_place: bool,
    enforce_shuffle_join: bool,
    target_rows: u64,
    source_rows: u64,
    expected_row_id_shuffle: bool,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_distributed_mutation_row_id_shuffle_locality() -> Result<()> {
    let mut file = open_golden_file("optimizer", "mutation_locality.txt")?;
    const TARGET: &str =
        "CREATE TABLE target(k Int64 NOT NULL, v Int64 NOT NULL, w Int64 NULL) ENGINE = FUSE";
    const SOURCE: &str =
        "CREATE TABLE source(k Int64 NOT NULL, v Int64 NOT NULL, nk Int64 NULL) ENGINE = FUSE";

    let cases = [
        LocalityCase {
            name: "cow_no_join_filter_delete",
            sql: "DELETE FROM target WHERE k > 10",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: true, /* Direct strategy uses MutationSource, row_id_shuffle unused */
        },
        LocalityCase {
            name: "cow_internal_col_no_join_delete",
            sql: "DELETE FROM target WHERE _row_id IS NOT NULL AND k > 10",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_subquery_in_update_left_semi",
            sql: "UPDATE target SET v = v + 1 WHERE k IN (SELECT k FROM source)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_subquery_not_in_delete_right_mark",
            sql: "DELETE FROM target WHERE k NOT IN (SELECT k FROM source)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_not_exists_delete_left_anti",
            sql: "DELETE FROM target WHERE NOT EXISTS (SELECT 1 FROM source s WHERE s.k = target.k)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_nullable_not_in_delete_right_mark",
            sql: "DELETE FROM target WHERE w NOT IN (SELECT nk FROM source)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_correlated_scalar_subquery_left_single",
            sql: "UPDATE target SET v = v + 1 WHERE k = 1 OR v = (SELECT s.v FROM source s WHERE s.k = target.k)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_correlated_exists_non_equi_skips_shuffle",
            sql: "UPDATE target SET v = v + 1 WHERE EXISTS (SELECT 1 FROM source s WHERE s.k = target.k AND s.v < target.v)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_decorrelated_scan_copy_commuted_keeps_shuffle",
            sql: "UPDATE target SET v = v + 1 WHERE k IN (SELECT s.k FROM source s WHERE s.v < target.v)",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 500,
            source_rows: 10,
            expected_row_id_shuffle: true,
        },
        LocalityCase {
            name: "cow_update_from_broadcast_inner",
            sql: "UPDATE target t SET v = s.v FROM source s WHERE t.k = s.k",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_folded_constant_update_from",
            sql: "UPDATE target SET v = s.v FROM (SELECT 42 AS v) s WHERE target.k > 10",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "in_place_folded_constant_update_from",
            sql: "UPDATE target SET v = s.v FROM (SELECT 42 AS v) s WHERE target.k > 10",
            in_place: true,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "cow_folded_constant_merge",
            sql: "MERGE INTO target t USING (SELECT 1 AS k, 42 AS v) s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "mixed_merge_outer_right_join",
            sql: "MERGE INTO target t USING source s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            in_place: true,
            enforce_shuffle_join: false,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: false,
        },
        LocalityCase {
            name: "shuffle_hash_join_keeps_row_id_shuffle",
            sql: "UPDATE target SET v = v + 1 WHERE k IN (SELECT k FROM source)",
            in_place: true,
            enforce_shuffle_join: true,
            target_rows: 1_000_000,
            source_rows: 100,
            expected_row_id_shuffle: true,
        },
        LocalityCase {
            name: "small_target_on_build_side_keeps_row_id_shuffle",
            sql: "UPDATE target t SET v = s.v FROM source s WHERE t.k = s.k",
            in_place: false,
            enforce_shuffle_join: false,
            target_rows: 10,
            source_rows: 1_000_000,
            expected_row_id_shuffle: true,
        },
    ];

    for case in cases {
        let test_case = SqlTestCase {
            name: case.name,
            description: "Distributed mutation target-block locality and row_id_shuffle decision.",
            setup_sqls: &[TARGET, SOURCE],
            sql: case.sql,
        };
        write_case_header(&mut file, &test_case)?;

        let ctx = LiteTableContext::create().await?;
        ctx.set_cluster_node_num(2);
        ctx.set_table_warehouse_distribution(true);
        ctx.get_settings().set_setting(
            "enable_mutation_in_place_update".to_string(),
            if case.in_place { "1" } else { "0" }.to_string(),
        )?;
        if case.enforce_shuffle_join {
            ctx.get_settings()
                .set_setting("enforce_shuffle_join".to_string(), "1".to_string())?;
        }
        for (setup, rows) in [(TARGET, case.target_rows), (SOURCE, case.source_rows)] {
            ctx.register_table_sql_with_stats(
                setup,
                Some(super::table_statistics(rows)),
                HashMap::new(),
                HashMap::new(),
            )
            .await?;
        }

        let raw = ctx.bind_sql(case.sql).await?;
        let opt_metadata = match &raw {
            Plan::DataMutation { metadata, .. } => metadata.clone(),
            _ => unreachable!(),
        };
        let opt_ctx = OptimizerContext::new(ctx.clone(), opt_metadata, ctx.get_function_context()?)
            .with_settings(&ctx.get_settings())?;
        opt_ctx.set_enable_distributed_optimization(true);
        let optimized = optimize(opt_ctx, raw).await?;
        let Plan::DataMutation {
            s_expr, metadata, ..
        } = &optimized
        else {
            unreachable!()
        };
        let s_expr = s_expr.planned()?;
        let mutation = s_expr.plan().as_mutation().unwrap();
        let formatted_plan = optimized.format_indent(Default::default(), &ctx.stat_context()?)?;
        writeln!(file, "optimized_plan:\n{formatted_plan}")?;
        writeln!(
            file,
            "mutation_state: strategy={:?}, in_place={}, distributed={}, row_id_shuffle={}",
            mutation.strategy,
            mutation.in_place.is_some(),
            mutation.distributed,
            mutation.row_id_shuffle,
        )?;
        writeln!(file)?;

        assert_eq!(
            mutation.in_place.is_some(),
            case.in_place,
            "{}:\n{formatted_plan}",
            case.name
        );
        assert_eq!(
            mutation.row_id_shuffle, case.expected_row_id_shuffle,
            "{}:\n{formatted_plan}",
            case.name
        );
        s_expr.child(0)?.validate_types(metadata)?;
        s_expr.child(0)?.validate_column_scope(metadata)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_iceberg_mutation_routes_delete_update_merge_to_row_delta() -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(2);
    ctx.set_table_warehouse_distribution(true);
    ctx.register_table_sql_with_stats(
        "CREATE TABLE target(k INT, v INT)",
        Some(super::table_statistics(100_000)),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    ctx.register_table_sql_with_stats(
        "CREATE TABLE source(k INT, v INT)",
        Some(super::table_statistics(1_000)),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    ctx.set_table_engine("default", "target", "ICEBERG");

    for (sql, expected_strategy) in [
        ("DELETE FROM target", MutationStrategy::MatchedOnly),
        (
            "DELETE FROM target WHERE k > 10",
            MutationStrategy::MatchedOnly,
        ),
        (
            "UPDATE target SET v = v + 1 WHERE k > 10",
            MutationStrategy::MatchedOnly,
        ),
        (
            "UPDATE target t SET v = s.v FROM source s WHERE t.k = s.k",
            MutationStrategy::MatchedOnly,
        ),
        (
            "MERGE INTO target t USING source s ON t.k = s.k \
             WHEN MATCHED AND s.v < 0 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET v = s.v \
             WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
            MutationStrategy::MixedMatched,
        ),
    ] {
        let raw = ctx.bind_sql(sql).await?;
        let opt_metadata = match &raw {
            Plan::DataMutation { metadata, .. } => metadata.clone(),
            _ => panic!("expected DataMutation for {sql}"),
        };
        let opt_ctx = OptimizerContext::new(ctx.clone(), opt_metadata, ctx.get_function_context()?)
            .with_settings(&ctx.get_settings())?;
        opt_ctx.set_enable_distributed_optimization(true);
        let optimized = optimize(opt_ctx, raw).await?;
        let Plan::DataMutation {
            s_expr, metadata, ..
        } = &optimized
        else {
            unreachable!()
        };
        let planned = s_expr.planned()?;
        let mutation = planned.plan().as_mutation().unwrap();
        assert_eq!(mutation.strategy, expected_strategy, "sql: {sql}");
        assert!(mutation.in_place.is_none(), "sql: {sql}");
        assert!(!mutation.truncate_table, "sql: {sql}");
        assert!(mutation.distributed, "sql: {sql}");
        planned.child(0)?.validate_types(metadata)?;
        planned.child(0)?.validate_column_scope(metadata)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_iceberg_lazy_materialization_and_variant_virtual_column_pushdown() -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(2);
    ctx.set_table_warehouse_distribution(true);
    for (ddl, rows) in [
        (
            "CREATE TABLE target(k BIGINT, v BIGINT, doc VARIANT)",
            1_000_000,
        ),
        (
            "CREATE TABLE source(k BIGINT, v BIGINT, doc VARIANT)",
            1_000,
        ),
    ] {
        ctx.register_table_sql_with_stats(
            ddl,
            Some(super::table_statistics(rows)),
            HashMap::new(),
            HashMap::new(),
        )
        .await?;
    }
    ctx.set_table_engine("default", "target", "ICEBERG");
    ctx.set_table_engine("default", "source", "ICEBERG");

    let optimize_sql = |sql: &'static str| {
        let ctx = ctx.clone();
        async move {
            let raw = ctx.bind_sql(sql).await?;
            let meta = match &raw {
                Plan::Query { metadata, .. } | Plan::DataMutation { metadata, .. } => {
                    metadata.clone()
                }
                _ => unreachable!(),
            };
            let opt_ctx = OptimizerContext::new(ctx.clone(), meta, ctx.get_function_context()?)
                .with_settings(&ctx.get_settings())?;
            opt_ctx.set_enable_distributed_optimization(true);
            let opt = optimize(opt_ctx, raw).await?;
            let formatted = opt.format_indent(Default::default(), &ctx.stat_context()?)?;
            match &opt {
                Plan::Query {
                    s_expr, metadata, ..
                } => {
                    let root = s_expr.planned()?;
                    root.expr().validate_types(metadata)?;
                    root.expr().validate_column_scope(metadata)?;
                }
                Plan::DataMutation {
                    s_expr, metadata, ..
                } => {
                    let root = s_expr.planned()?;
                    root.child(0)?.validate_types(metadata)?;
                    root.child(0)?.validate_column_scope(metadata)?;
                }
                _ => {}
            }
            Ok::<_, databend_common_exception::ErrorCode>((opt, formatted))
        }
    };

    // 1. Iceberg Variant path expressions and internal columns (including inside JOIN ON)
    //    bind pushed-down VirtualColumns / InternalColumns with valid column scopes.
    let (vc_plan, _) = optimize_sql(
        "SELECT k, doc['item']['id']::STRING FROM target WHERE TRY_CAST(doc['is_test'] AS BOOLEAN) = FALSE",
    )
    .await?;
    if let Plan::Query { metadata, .. } = &vc_plan {
        assert_eq!(metadata.read().virtual_columns_by_table_index(0).count(), 2);
    }
    optimize_sql(
        "SELECT count(*) FROM target a JOIN source b ON a.k = b.k AND a._iceberg_row_id = b._iceberg_row_id",
    )
    .await?;
    optimize_sql(
        "SELECT array_transform([1], x -> a._iceberg_row_id) FROM target a JOIN source b ON a._iceberg_row_id = b.k",
    )
    .await?;
    optimize_sql(
        "SELECT count(*) FROM target a LEFT SEMI JOIN source b ON a.doc['item']['id']::STRING = b.doc['item']['id']::STRING",
    )
    .await?;

    // 2. ASOF JOIN over pushed-down Variant virtual columns retains equality keys in
    //    `Join::equi_conditions` and `Window::partition_by`, and preserves `TRY_CAST`
    //    on untyped `Variant = <typed>` equality keys.
    use databend_common_sql::optimizer::ir::PExpr;
    use databend_common_sql::plans::PhysicalRelOperator;
    use databend_common_sql::plans::ScalarExpr;

    fn has_partitioned_window(node: &PExpr) -> bool {
        matches!(node.plan(), PhysicalRelOperator::Window(w) if !w.partition_by.is_empty())
            || node.children().any(has_partitioned_window)
    }
    fn has_try_cast_equi_join(node: &PExpr) -> bool {
        matches!(
            node.plan(),
            PhysicalRelOperator::Join(j)
                if j.equi_conditions.iter().any(|c| {
                    matches!(&c.left, ScalarExpr::CastExpr(cast) if cast.is_try)
                        || matches!(&c.right, ScalarExpr::CastExpr(cast) if cast.is_try)
                })
        ) || node.children().any(has_try_cast_equi_join)
    }
    let (asof_typed, asof_typed_fmt) = optimize_sql(
        "SELECT a.k, b.k FROM target a ASOF JOIN source b ON a.doc['item']['id']::STRING = b.doc['item']['id']::STRING AND a.k >= b.k",
    )
    .await?;
    if let Plan::Query { s_expr, .. } = &asof_typed {
        assert!(
            has_partitioned_window(s_expr.planned()?.expr()),
            "{asof_typed_fmt}"
        );
    }
    let (asof_untyped, asof_untyped_fmt) = optimize_sql(
        "SELECT a.k, b.k FROM target a ASOF JOIN source b ON a.doc['item']['id'] = b.k AND a.k >= b.k",
    )
    .await?;
    if let Plan::Query { s_expr, .. } = &asof_untyped {
        let root = s_expr.planned()?.expr();
        assert!(
            has_partitioned_window(root) && has_try_cast_equi_join(root),
            "{asof_untyped_fmt}"
        );
    }
    let (non_null_variant_join, non_null_variant_fmt) = optimize_sql(
        "SELECT a.k, b.k FROM target a LEFT JOIN source b ON assume_not_null(a.k) = assume_not_null(b.doc['item']['id'])",
    )
    .await?;
    if let Plan::Query { s_expr, .. } = &non_null_variant_join {
        assert!(
            has_try_cast_equi_join(s_expr.planned()?.expr()),
            "{non_null_variant_fmt}"
        );
    }
    use databend_common_sql::optimizer::ir::SExpr;
    use databend_common_sql::plans::RelOperator;
    fn has_bound_equi_join(node: &SExpr) -> bool {
        matches!(node.plan(), RelOperator::Join(j) if j.equi_conditions.len() == 1)
            || node.children().any(has_bound_equi_join)
    }
    let bound_incompatible_using = ctx
        .bind_sql(
            "SELECT * FROM (SELECT true AS k) a JOIN (SELECT '2024-01-01'::DATE AS k) b USING (k)",
        )
        .await?;
    let Plan::Query { s_expr, .. } = &bound_incompatible_using else {
        unreachable!();
    };
    assert!(has_bound_equi_join(s_expr.logical()?));

    // 3. Top-N SELECT and partial UPDATE ... FROM enable `RowFetch` lazy materialization.

    let (topn_plan, topn_fmt) =
        optimize_sql("SELECT k, doc FROM target ORDER BY k ASC LIMIT 20").await?;
    if let Plan::Query {
        s_expr, metadata, ..
    } = &topn_plan
    {
        assert!(metadata.read().row_id_index_by_table_index(0).is_some());
        let PhysicalRelOperator::TopN(topn) = s_expr.planned()?.expr().plan() else {
            panic!("expected root TopN:\n{topn_fmt}");
        };
        assert!(!topn.lazy_columns.is_empty(), "{topn_fmt}");
    }

    fn has_lazy_target_scan(node: &PExpr) -> bool {
        matches!(node.plan(), PhysicalRelOperator::Scan(s) if s.table_index == 0 && s.is_lazy_table)
            || node.children().any(has_lazy_target_scan)
    }
    let (upd_plan, upd_fmt) =
        optimize_sql("UPDATE target t SET v = s.v FROM source s WHERE t.k = s.k").await?;
    if let Plan::DataMutation { s_expr, .. } = &upd_plan {
        assert!(
            has_lazy_target_scan(s_expr.planned()?.child(0)?),
            "{upd_fmt}"
        );
    }

    // 3. Both default `OPTIMIZE TABLE` and `OPTIMIZE TABLE ... COMPACT` bind `OptimizeCompactBlock`.
    for sql in ["OPTIMIZE TABLE target", "OPTIMIZE TABLE target COMPACT"] {
        assert!(matches!(
            ctx.bind_sql(sql).await?,
            Plan::OptimizeCompactBlock(_)
        ));
    }
    Ok(())
}
