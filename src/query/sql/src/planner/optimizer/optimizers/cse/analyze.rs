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

use databend_common_exception::Result;

use super::rewrite::SExprReplacement;
use super::table_signature::collect_table_signatures;
use crate::optimizer::ir::SExpr;
use crate::planner::metadata::Metadata;
use crate::plans::MaterializedCTE;
use crate::plans::MaterializedCTERef;
use crate::plans::RelOperator;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CseMode {
    /// Materialize any eligible duplicate scan / cross-join subtree (`>= 2` occurrences).
    Full,
    /// Out-of-the-box adaptive mode: materialize only when `>= 3` occurrences each feed a
    /// directly filtered `Aggregate` branch (`Filter` -> `EvalScalar`* -> `Aggregate`), so
    /// multi-bucket KPI/TPC-DS fact scans share one union-filtered scan without buffering
    /// unfiltered self-joins.
    AdaptiveMultiAggregate,
}

const ADAPTIVE_MIN_OCCURRENCES: usize = 3;

#[cfg(test)]
pub fn analyze_common_subexpression(
    s_expr: &SExpr,
    metadata: &mut Metadata,
) -> Result<(Vec<SExprReplacement>, Vec<SExpr>)> {
    analyze_common_subexpression_with_mode(s_expr, metadata, CseMode::Full)
}

pub fn analyze_common_subexpression_with_mode(
    s_expr: &SExpr,
    metadata: &mut Metadata,
    mode: CseMode,
) -> Result<(Vec<SExprReplacement>, Vec<SExpr>)> {
    // Skip CSE optimization if the expression contains recursive CTE
    if contains_recursive_cte(s_expr) {
        return Ok((vec![], vec![]));
    }

    let signature_to_exprs = collect_table_signatures(s_expr, metadata);
    let mut expr_groups = signature_to_exprs.into_values().collect::<Vec<_>>();
    // Keep CSE materialization order deterministic by following the first
    // occurrence of each candidate group in the plan tree.
    expr_groups.sort_by(|lhs, rhs| lhs[0].0.cmp(&rhs[0].0));
    let mut replacements = vec![];
    let mut materialized_ctes = vec![];
    let mut selected_paths = vec![];
    for exprs in &expr_groups {
        process_candidate_expressions(
            s_expr,
            exprs,
            mode,
            metadata,
            &mut replacements,
            &mut materialized_ctes,
            &mut selected_paths,
        )?;
    }
    Ok((replacements, materialized_ctes))
}

fn process_candidate_expressions(
    root: &SExpr,
    candidates: &[(Vec<usize>, SExpr)],
    mode: CseMode,
    metadata: &mut Metadata,
    replacements: &mut Vec<SExprReplacement>,
    materialized_ctes: &mut Vec<SExpr>,
    selected_paths: &mut Vec<Vec<usize>>,
) -> Result<()> {
    let min_occurrences = match mode {
        CseMode::Full => 2,
        CseMode::AdaptiveMultiAggregate => ADAPTIVE_MIN_OCCURRENCES,
    };
    let candidates = candidates
        .iter()
        .filter(|(path, _)| {
            !selected_paths
                .iter()
                .any(|selected| paths_overlap(path, selected))
                && (mode == CseMode::Full || is_filtered_aggregate_branch(root, path))
        })
        .cloned()
        .collect::<Vec<_>>();
    if candidates.len() < min_occurrences {
        return Ok(());
    }

    let cte_def = refresh_scan_ids(&candidates[0].1, metadata)?;
    let cte_def = Arc::new(cte_def);

    let cte_def_columns = cte_def.derive_relational_prop()?.output_columns.clone();
    let cte_name = format!("cte_cse_{}", materialized_ctes.len());

    let cte_plan = MaterializedCTE::new(cte_name.clone(), None);
    let cte_expr = SExpr::create_unary(Arc::new(RelOperator::MaterializedCTE(cte_plan)), cte_def);
    materialized_ctes.push(cte_expr);

    for (path, expr) in candidates {
        let cte_ref_columns = expr.derive_relational_prop()?.output_columns.clone();
        let column_mapping = cte_ref_columns
            .iter()
            .copied()
            .zip(cte_def_columns.iter().copied())
            .collect::<HashMap<_, _>>();
        let cte_ref = MaterializedCTERef {
            cte_name: cte_name.clone(),
            output_columns: cte_ref_columns.iter().copied().collect(),
            def: expr,
            column_mapping,
            stat_info: None,
        };
        let cte_ref_expr = Arc::new(SExpr::create_leaf(Arc::new(
            RelOperator::MaterializedCTERef(cte_ref),
        )));
        replacements.push(SExprReplacement {
            path: path.clone(),
            new_expr: cte_ref_expr,
        });
        selected_paths.push(path);
    }
    Ok(())
}

#[recursive::recursive]
fn refresh_scan_ids(s_expr: &SExpr, metadata: &mut Metadata) -> Result<SExpr> {
    let new_children = s_expr
        .children()
        .map(|child| refresh_scan_ids(child, metadata))
        .collect::<Result<Vec<_>>>()?;

    let mut result = if new_children
        .iter()
        .zip(s_expr.children())
        .any(|(new, old)| !new.eq(old))
    {
        s_expr.replace_children(new_children.into_iter().map(Arc::new))
    } else {
        s_expr.clone()
    };

    if let RelOperator::Scan(scan) = result.plan.as_ref() {
        let mut scan = scan.clone();
        scan.scan_id = metadata.next_scan_id();
        result = result.replace_plan(Arc::new(RelOperator::Scan(scan)));
    }

    Ok(result)
}

fn paths_overlap(lhs: &[usize], rhs: &[usize]) -> bool {
    lhs.starts_with(rhs) || rhs.starts_with(lhs)
}

/// Returns true iff `path` sits beneath an `Aggregate` ancestor via unary `Filter` /
/// `EvalScalar` operators only, with at least one `Filter` between the candidate and
/// `Aggregate` so `CTEFilterPushdownOptimizer` can push the union of branch filters into
/// the shared scan.
fn is_filtered_aggregate_branch(root: &SExpr, path: &[usize]) -> bool {
    if path.is_empty() {
        return false;
    }
    let mut ancestors = Vec::with_capacity(path.len());
    let mut cur = root;
    for &idx in path {
        ancestors.push(cur);
        let Ok(child) = cur.child(idx) else {
            return false;
        };
        cur = child;
    }

    let mut saw_deterministic_filter = false;
    for ancestor in ancestors.into_iter().rev() {
        match ancestor.plan() {
            RelOperator::Filter(filter) => {
                if filter
                    .predicates
                    .iter()
                    .any(|pred| !pred.is_deterministic())
                {
                    return false;
                }
                if !filter.predicates.is_empty() {
                    saw_deterministic_filter = true;
                }
            }
            RelOperator::EvalScalar(eval_scalar) => {
                if eval_scalar
                    .items
                    .iter()
                    .any(|item| !item.scalar.is_deterministic())
                {
                    return false;
                }
            }
            RelOperator::Aggregate(_) => {
                return saw_deterministic_filter;
            }
            _ => {
                return false;
            }
        }
    }
    false
}

fn contains_recursive_cte(expr: &SExpr) -> bool {
    if matches!(expr.plan(), RelOperator::RecursiveCteScan(_)) {
        return true;
    }

    expr.children().any(contains_recursive_cte)
}

#[cfg(test)]
mod tests {
    use std::any::Any;

    use databend_common_catalog::table::Table;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_meta_app::schema::CatalogInfo;
    use databend_common_meta_app::schema::DatabaseType;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;

    use super::*;
    use crate::planner::metadata::Metadata;
    use crate::plans::Join;
    use crate::plans::JoinType;
    use crate::plans::RelOperator;
    use crate::plans::Scan;

    #[derive(Debug)]
    struct FakeTable {
        table_info: TableInfo,
    }

    #[async_trait::async_trait]
    impl Table for FakeTable {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn get_table_info(&self) -> &TableInfo {
            &self.table_info
        }

        fn support_column_projection(&self) -> bool {
            true
        }
    }

    fn fake_fuse_table(table_id: u64, table_name: &str) -> Arc<dyn Table> {
        Arc::new(FakeTable {
            table_info: TableInfo {
                ident: TableIdent::new(table_id, 0),
                desc: format!("'default'.'{table_name}'"),
                name: table_name.to_string(),
                meta: TableMeta {
                    schema: Arc::new(TableSchema::new(vec![TableField::new(
                        "a",
                        TableDataType::Number(NumberDataType::UInt64),
                    )])),
                    engine: "FUSE".to_string(),
                    ..Default::default()
                },
                catalog_info: Arc::new(CatalogInfo::default()),
                db_type: DatabaseType::NormalDB,
            },
        })
    }

    fn add_table(metadata: &mut Metadata, table: Arc<dyn Table>) -> usize {
        metadata.add_table(
            "default".to_string(),
            "default".to_string(),
            table,
            None,
            false,
            false,
            None,
        )
    }

    fn scan_expr(metadata: &Metadata, table_index: usize) -> SExpr {
        let columns = metadata
            .columns_by_table_index(table_index)
            .map(|column| column.index())
            .collect();
        SExpr::create_leaf(Arc::new(RelOperator::Scan(Scan {
            table_index,
            columns,
            ..Default::default()
        })))
    }

    fn cross_join_expr(left: SExpr, right: SExpr) -> SExpr {
        SExpr::create_binary(
            Arc::new(RelOperator::Join(Join {
                join_type: JoinType::Cross,
                ..Default::default()
            })),
            Arc::new(left),
            Arc::new(right),
        )
    }

    #[test]
    fn test_analyze_common_subexpression_prefers_cross_join_subtree() {
        let mut metadata = Metadata::default();
        let t1 = fake_fuse_table(1, "t1");
        let t2 = fake_fuse_table(2, "t2");

        let t1_left = add_table(&mut metadata, t1.clone());
        let t2_left = add_table(&mut metadata, t2.clone());
        let t1_right = add_table(&mut metadata, t1);
        let t2_right = add_table(&mut metadata, t2);

        let left = cross_join_expr(scan_expr(&metadata, t1_left), scan_expr(&metadata, t2_left));
        let right = cross_join_expr(
            scan_expr(&metadata, t1_right),
            scan_expr(&metadata, t2_right),
        );
        let root = cross_join_expr(left, right);

        let (replacements, materialized_ctes) =
            analyze_common_subexpression(&root, &mut metadata).unwrap();

        assert_eq!(replacements.len(), 2);
        assert_eq!(materialized_ctes.len(), 1);

        let cte_def = materialized_ctes[0].child(0).unwrap();
        let RelOperator::Join(join) = cte_def.plan() else {
            panic!(
                "expected cross join materialized cte, got {:?}",
                cte_def.plan()
            );
        };
        assert_eq!(join.join_type, JoinType::Cross);
    }

    #[test]
    fn test_analyze_common_subexpression_keeps_cross_join_operand_order() {
        let mut metadata = Metadata::default();
        let t1 = fake_fuse_table(1, "t1");
        let t2 = fake_fuse_table(2, "t2");

        let t1_left = add_table(&mut metadata, t1.clone());
        let t2_left = add_table(&mut metadata, t2.clone());
        let t1_right = add_table(&mut metadata, t1);
        let t2_right = add_table(&mut metadata, t2);

        let left = cross_join_expr(scan_expr(&metadata, t1_left), scan_expr(&metadata, t2_left));
        let right = cross_join_expr(
            scan_expr(&metadata, t2_right),
            scan_expr(&metadata, t1_right),
        );
        let root = cross_join_expr(left, right);

        let (_replacements, materialized_ctes) =
            analyze_common_subexpression(&root, &mut metadata).unwrap();

        assert_eq!(materialized_ctes.len(), 2);
        assert!(
            materialized_ctes
                .iter()
                .all(|cte| matches!(cte.child(0).unwrap().plan(), RelOperator::Scan(_)))
        );
    }

    fn fake_iceberg_table(table_name: &str, snapshot_id: Option<&str>) -> Arc<dyn Table> {
        let mut engine_options = std::collections::BTreeMap::new();
        if let Some(snap) = snapshot_id {
            engine_options.insert("iceberg.snapshot_id".to_string(), snap.to_string());
        }
        Arc::new(FakeTable {
            table_info: TableInfo {
                ident: TableIdent::new(0, 0),
                desc: format!("demo.{table_name}"),
                name: table_name.to_string(),
                meta: TableMeta {
                    schema: Arc::new(TableSchema::new(vec![TableField::new(
                        "a",
                        TableDataType::Number(NumberDataType::UInt64),
                    )])),
                    engine: "ICEBERG".to_string(),
                    engine_options,
                    ..Default::default()
                },
                catalog_info: Arc::new(CatalogInfo::default()),
                db_type: DatabaseType::NormalDB,
            },
        })
    }

    #[test]
    fn test_analyze_cse_supports_external_iceberg_and_isolates_time_travel_snapshots() {
        let mut metadata = Metadata::default();
        let ice_cur_a = add_table(&mut metadata, fake_iceberg_table("store_sales", None));
        let ice_cur_b = add_table(&mut metadata, fake_iceberg_table("store_sales", None));
        let same_snap_root = cross_join_expr(
            scan_expr(&metadata, ice_cur_a),
            scan_expr(&metadata, ice_cur_b),
        );
        let (replacements, ctes) =
            analyze_common_subexpression(&same_snap_root, &mut metadata).unwrap();
        assert_eq!(replacements.len(), 2);
        assert_eq!(ctes.len(), 1);

        // Distinct `iceberg.snapshot_id` time-travel targets must NEVER merge into one CTE.
        let mut tt_metadata = Metadata::default();
        let ice_s1 = add_table(
            &mut tt_metadata,
            fake_iceberg_table("store_sales", Some("101")),
        );
        let ice_s2 = add_table(
            &mut tt_metadata,
            fake_iceberg_table("store_sales", Some("102")),
        );
        let diff_snap_root = cross_join_expr(
            scan_expr(&tt_metadata, ice_s1),
            scan_expr(&tt_metadata, ice_s2),
        );
        let (tt_replacements, tt_ctes) =
            analyze_common_subexpression(&diff_snap_root, &mut tt_metadata).unwrap();
        assert!(tt_replacements.is_empty());
        assert!(tt_ctes.is_empty());
    }

    #[test]
    fn test_adaptive_multi_aggregate_cse_fuses_three_filtered_aggregates_and_skips_self_joins() {
        use databend_common_ast::Span;
        use databend_common_expression::Scalar;

        use crate::plans::Aggregate;
        use crate::plans::ConstantExpr;
        use crate::plans::Filter;
        use crate::plans::FunctionCall;
        use crate::plans::ScalarExpr;

        let det_pred: ScalarExpr = ConstantExpr {
            span: None,
            value: Scalar::Boolean(true),
        }
        .into();
        let volatile_pred: ScalarExpr = FunctionCall::new(Span::None, "rand", vec![], vec![])
            .unwrap()
            .into();

        let filtered_agg_branch =
            |metadata: &Metadata, table_idx: usize, predicate: ScalarExpr| -> SExpr {
                let scan = scan_expr(metadata, table_idx);
                let filtered = SExpr::create_unary(
                    Arc::new(RelOperator::Filter(Filter {
                        predicates: vec![predicate],
                    })),
                    Arc::new(scan),
                );
                SExpr::create_unary(
                    Arc::new(RelOperator::Aggregate(Aggregate::default())),
                    Arc::new(filtered),
                )
            };

        // 3 deterministic filtered aggregate branches on an Iceberg fact table fuse under AdaptiveMultiAggregate.
        let mut metadata = Metadata::default();
        let b1 = add_table(&mut metadata, fake_iceberg_table("fact_sales", None));
        let b2 = add_table(&mut metadata, fake_iceberg_table("fact_sales", None));
        let b3 = add_table(&mut metadata, fake_iceberg_table("fact_sales", None));
        let tree_3way = cross_join_expr(
            cross_join_expr(
                filtered_agg_branch(&metadata, b1, det_pred.clone()),
                filtered_agg_branch(&metadata, b2, det_pred.clone()),
            ),
            filtered_agg_branch(&metadata, b3, det_pred),
        );
        let (replacements, ctes) = analyze_common_subexpression_with_mode(
            &tree_3way,
            &mut metadata,
            CseMode::AdaptiveMultiAggregate,
        )
        .unwrap();
        assert_eq!(replacements.len(), 3);
        assert_eq!(ctes.len(), 1);

        // Volatile branch filters (e.g. `rand() < 0.5`) must NOT fuse under AdaptiveMultiAggregate.
        let mut vol_metadata = Metadata::default();
        let v1 = add_table(&mut vol_metadata, fake_fuse_table(9, "t_vol"));
        let v2 = add_table(&mut vol_metadata, fake_fuse_table(9, "t_vol"));
        let v3 = add_table(&mut vol_metadata, fake_fuse_table(9, "t_vol"));
        let vol_tree = cross_join_expr(
            cross_join_expr(
                filtered_agg_branch(&vol_metadata, v1, volatile_pred.clone()),
                filtered_agg_branch(&vol_metadata, v2, volatile_pred.clone()),
            ),
            filtered_agg_branch(&vol_metadata, v3, volatile_pred),
        );
        let (vol_replacements, vol_ctes) = analyze_common_subexpression_with_mode(
            &vol_tree,
            &mut vol_metadata,
            CseMode::AdaptiveMultiAggregate,
        )
        .unwrap();
        assert!(vol_replacements.is_empty());
        assert!(vol_ctes.is_empty());

        // 3-way unaggregated self-join (e.g. TPC-H Q21 shape) must NOT materialize a CTE in adaptive mode.
        let mut sj_metadata = Metadata::default();
        let l1 = add_table(&mut sj_metadata, fake_fuse_table(7, "lineitem"));
        let l2 = add_table(&mut sj_metadata, fake_fuse_table(7, "lineitem"));
        let l3 = add_table(&mut sj_metadata, fake_fuse_table(7, "lineitem"));
        let inner_join = |lhs: SExpr, rhs: SExpr| {
            SExpr::create_binary(
                Arc::new(RelOperator::Join(Join {
                    join_type: JoinType::Inner,
                    ..Default::default()
                })),
                Arc::new(lhs),
                Arc::new(rhs),
            )
        };
        let self_join_root = inner_join(
            inner_join(scan_expr(&sj_metadata, l1), scan_expr(&sj_metadata, l2)),
            scan_expr(&sj_metadata, l3),
        );
        let (sj_replacements, sj_ctes) = analyze_common_subexpression_with_mode(
            &self_join_root,
            &mut sj_metadata,
            CseMode::AdaptiveMultiAggregate,
        )
        .unwrap();
        assert!(sj_replacements.is_empty());
        assert!(sj_ctes.is_empty());
    }
}
