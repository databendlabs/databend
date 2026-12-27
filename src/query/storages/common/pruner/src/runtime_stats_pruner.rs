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

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_index::stored_column_domain;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use log::info;

use crate::ProfileGuard;

#[derive(Clone, Copy)]
pub enum RuntimeFilterExprKind {
    Inlist,
    MinMax,
}

#[derive(Clone)]
pub struct RuntimeFilterExpr {
    pub filter_id: usize,
    pub kind: RuntimeFilterExprKind,
    pub inlist_value_count: usize,
    pub expr: Expr<String>,
    pub stats: Arc<RuntimeFilterStats>,
}

impl RuntimeFilterExpr {
    pub fn from_entry(entry: &RuntimeFilterEntry) -> Vec<Self> {
        let mut exprs = Vec::new();
        if let Some(expr) = entry.inlist.clone() {
            exprs.push(Self {
                filter_id: entry.id,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: entry.inlist_value_count,
                expr,
                stats: entry.stats.clone(),
            });
        }
        if let Some(expr) = entry.min_max.clone() {
            exprs.push(Self {
                filter_id: entry.id,
                kind: RuntimeFilterExprKind::MinMax,
                inlist_value_count: 0,
                expr,
                stats: entry.stats.clone(),
            });
        }
        exprs
    }

    pub fn statistics_from_entry(entry: &RuntimeFilterEntry) -> Vec<Self> {
        let mut exprs = Vec::new();
        if let Some(expr) = entry.min_max.clone() {
            exprs.push(Self {
                filter_id: entry.id,
                kind: RuntimeFilterExprKind::MinMax,
                inlist_value_count: 0,
                expr,
                stats: entry.stats.clone(),
            });
        }
        if let Some(expr) = entry.inlist.clone() {
            exprs.push(Self {
                filter_id: entry.id,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: entry.inlist_value_count,
                expr,
                stats: entry.stats.clone(),
            });
        }
        exprs
    }
}

#[derive(Clone)]
pub struct RuntimeStatsPruner {
    func_ctx: FunctionContext,
    table_schema: TableSchemaRef,
    exprs: Vec<RuntimeFilterExpr>,
}

impl RuntimeStatsPruner {
    pub fn new(
        func_ctx: FunctionContext,
        table_schema: TableSchemaRef,
        exprs: Vec<RuntimeFilterExpr>,
    ) -> Self {
        Self {
            func_ctx,
            table_schema,
            exprs,
        }
    }

    pub fn try_create(
        func_ctx: FunctionContext,
        table_schema: TableSchemaRef,
        entries: &[RuntimeFilterEntry],
    ) -> Option<Arc<Self>> {
        let exprs = entries
            .iter()
            .flat_map(RuntimeFilterExpr::statistics_from_entry)
            .collect::<Vec<_>>();
        (!exprs.is_empty()).then(|| Arc::new(Self::new(func_ctx, table_schema, exprs)))
    }

    pub fn is_always_false(&self) -> bool {
        self.exprs.iter().any(|entry| {
            matches!(
                entry.expr,
                Expr::Constant(Constant {
                    scalar: Scalar::Boolean(false),
                    ..
                })
            )
        })
    }

    pub fn should_prune(&self, column_stats: Option<&StatisticsOfColumns>, rows: usize) -> bool {
        self.should_prune_with_parts(column_stats, rows, 1)
    }

    pub fn should_prune_with_parts(
        &self,
        column_stats: Option<&StatisticsOfColumns>,
        rows: usize,
        parts: usize,
    ) -> bool {
        let _profile_guard =
            ProfileGuard::new(ProfileStatisticsName::RuntimeFilterInlistMinMaxTime);
        for entry in self.exprs.iter() {
            let start = Instant::now();
            let should_prune = prune_by_statistics(
                &self.func_ctx,
                &self.table_schema,
                &entry.expr,
                column_stats,
                rows as u64,
            );
            let elapsed = start.elapsed();
            entry.stats.record_inlist_min_max(
                elapsed.as_nanos() as u64,
                if should_prune { rows as u64 } else { 0 },
                if should_prune { parts as u64 } else { 0 },
            );

            if should_prune {
                Profile::record_usize_profile(
                    ProfileStatisticsName::RuntimeFilterPruneParts,
                    parts,
                );
                return true;
            }
        }

        false
    }
}

/// Whether the statistics of `row_count` rows show that `filter` keeps none of them.
pub fn prune_by_statistics(
    func_ctx: &FunctionContext,
    table_schema: &TableSchemaRef,
    filter: &Expr<String>,
    column_stats: Option<&StatisticsOfColumns>,
    row_count: u64,
) -> bool {
    if matches!(
        filter,
        Expr::Constant(Constant {
            scalar: Scalar::Boolean(false),
            ..
        })
    ) {
        return true;
    }

    let column_refs = filter.column_refs();
    debug_assert!(column_refs.len() == 1);
    let ty = column_refs.values().last().unwrap();
    let name = column_refs.keys().last().unwrap();

    if let Some(stats) = column_stats {
        let column = table_schema.inner_column(name);
        let column_ids = column
            .as_ref()
            .map_or_else(Vec::new, |c| c.leaf_column_ids());
        if column_ids.len() == 1
            && let Some(stat) = stats.get(&column_ids[0])
        {
            let has_nullable_ancestor = column.is_some_and(|c| c.has_nullable_ancestor());
            let domain =
                stored_column_domain(vec![stat], ty, Some(row_count), has_nullable_ancestor);

            let mut input_domains = HashMap::new();
            input_domains.insert(name.to_string(), domain);

            let (new_expr, _) = ConstantFolder::fold_with_domain(
                Cow::Borrowed(filter),
                &input_domains,
                func_ctx,
                &BUILTIN_FUNCTIONS,
            );
            return matches!(
                new_expr.as_ref(),
                Expr::Constant(Constant {
                    scalar: Scalar::Boolean(false),
                    ..
                })
            );
        }
    } else {
        info!(
            "Can't prune the partition by runtime filter, because there is no statistics for the partition"
        );
    }

    false
}

#[cfg(test)]
mod tests {
    use databend_common_exception::Result;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_storages_common_table_meta::meta::ColumnStatistics;

    use super::*;

    /// Blocks written before a field of a nullable tuple read as NULL where the tuple is NULL
    /// counted no NULL for those rows, so a probe expression on its NULLs cannot prune by a
    /// null count of 0.
    #[test]
    fn test_runtime_stats_pruner_keeps_null_tuple_fields() -> Result<()> {
        let int = TableDataType::Number(NumberDataType::Int32);
        let tuple = |nullable: bool| {
            let tuple = TableDataType::Tuple {
                fields_name: vec!["x".to_string()],
                fields_type: vec![int.clone()],
            };
            if nullable {
                tuple.wrap_nullable()
            } else {
                tuple
            }
        };
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("v", tuple(true)),
            TableField::new("w", tuple(false)),
        ]));
        // The fields store 0 in every row, counted as no NULL.
        let zero = Scalar::Number(NumberScalar::Int32(0));
        let stats: StatisticsOfColumns = ["v:x", "w:x"]
            .into_iter()
            .map(|name| {
                let stat = ColumnStatistics::new(zero.clone(), zero.clone(), 0, 0, None);
                (schema.leaf_columns_of(&name.to_string())[0], stat)
            })
            .collect();
        for (name, pruned) in [("v:x", false), ("w:x", true)] {
            let column = Expr::ColumnRef(ColumnRef {
                span: None,
                id: name.to_string(),
                data_type: DataType::Number(NumberDataType::Int32).wrap_nullable(),
                display_name: name.to_string(),
            });
            let is_not_null =
                check_function(None, "is_not_null", &[], vec![column], &BUILTIN_FUNCTIONS)?;
            let is_null = check_function(None, "not", &[], vec![is_not_null], &BUILTIN_FUNCTIONS)?;
            assert_eq!(
                prune_by_statistics(
                    &FunctionContext::default(),
                    &schema,
                    &is_null,
                    Some(&stats),
                    3
                ),
                pruned,
                "{name}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_runtime_stats_pruner_prunes_block_by_min_max_statistics() -> Result<()> {
        let schema = test_schema();
        let stats = Arc::new(RuntimeFilterStats::default());
        let pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema.clone(), vec![
            RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::MinMax,
                inlist_value_count: 0,
                expr: min_max_expr("y", 50, 60)?,
                stats: stats.clone(),
            },
        ]);
        let block = column_stats(&schema, 10, 40);

        assert!(pruner.should_prune(Some(&block), 4));

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.min_max_rows_filtered, 4);
        assert_eq!(snapshot.min_max_partitions_pruned, 1);
        Ok(())
    }

    #[test]
    fn test_runtime_stats_pruner_keeps_overlapping_block() -> Result<()> {
        let schema = test_schema();
        let stats = Arc::new(RuntimeFilterStats::default());
        let pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema.clone(), vec![
            RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::MinMax,
                inlist_value_count: 0,
                expr: min_max_expr("y", 30, 60)?,
                stats: stats.clone(),
            },
        ]);
        let block = column_stats(&schema, 10, 40);

        assert!(!pruner.should_prune(Some(&block), 4));

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.min_max_rows_filtered, 0);
        assert_eq!(snapshot.min_max_partitions_pruned, 0);
        Ok(())
    }

    #[test]
    fn test_runtime_stats_pruner_folds_full_probe_expression() -> Result<()> {
        let schema = test_schema();
        let stats = Arc::new(RuntimeFilterStats::default());
        let pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema.clone(), vec![
            RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::MinMax,
                inlist_value_count: 0,
                // The block domain is y=[10,40], so y+10=[20,50] cannot
                // intersect the runtime-filter range [51,60].
                expr: min_max_expr_plus("y", 10, 51, 60)?,
                stats: stats.clone(),
            },
        ]);
        let block = column_stats(&schema, 10, 40);

        assert!(pruner.should_prune(Some(&block), 4));
        Ok(())
    }

    #[test]
    fn test_runtime_stats_pruner_always_false_and_one_sided_range() -> Result<()> {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "ts",
            TableDataType::Timestamp,
        )]));
        let col_id = schema.column_id_of("ts")?;
        let mk_entry = |id, expr| RuntimeFilterExpr {
            filter_id: id,
            kind: RuntimeFilterExprKind::MinMax,
            inlist_value_count: 0,
            expr,
            stats: Arc::new(RuntimeFilterStats::default()),
        };
        let const_bool = |v| {
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(v),
                data_type: DataType::Boolean,
            })
        };

        let false_pruner = RuntimeStatsPruner::new(
            FunctionContext::default(),
            schema.clone(),
            vec![mk_entry(0, const_bool(false))],
        );
        assert!(false_pruner.is_always_false() && false_pruner.should_prune(None, 0));
        let true_pruner = RuntimeStatsPruner::new(
            FunctionContext::default(),
            schema.clone(),
            vec![mk_entry(0, const_bool(true))],
        );
        assert!(!true_pruner.is_always_false());

        let col_ref = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "ts".to_string(),
            data_type: DataType::Timestamp,
            display_name: "ts".to_string(),
        });
        let bound = |v| {
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Timestamp(v),
                data_type: DataType::Timestamp,
            })
        };
        let pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema, vec![
            mk_entry(
                0,
                check_function(
                    None,
                    "gte",
                    &[],
                    vec![col_ref.clone(), bound(1_000)],
                    &BUILTIN_FUNCTIONS,
                )?,
            ),
            mk_entry(
                1,
                check_function(
                    None,
                    "lt",
                    &[],
                    vec![col_ref, bound(2_000)],
                    &BUILTIN_FUNCTIONS,
                )?,
            ),
        ]);
        let stats = |lo, hi| {
            HashMap::from([(
                col_id,
                ColumnStatistics::new(Scalar::Timestamp(lo), Scalar::Timestamp(hi), 0, 0, None),
            )])
        };
        assert!(pruner.should_prune(Some(&stats(100, 999)), 100));
        assert!(pruner.should_prune(Some(&stats(2_000, 2_500)), 100));
        assert!(!pruner.should_prune(Some(&stats(950, 1_050)), 100));
        Ok(())
    }

    fn test_schema() -> TableSchemaRef {
        Arc::new(TableSchema::new(vec![TableField::new(
            "y",
            TableDataType::Number(NumberDataType::Int32),
        )]))
    }

    fn column_stats(schema: &TableSchemaRef, min: i32, max: i32) -> StatisticsOfColumns {
        HashMap::from([(
            schema.column_id_of("y").unwrap(),
            ColumnStatistics::new(
                Scalar::Number(NumberScalar::Int32(min)),
                Scalar::Number(NumberScalar::Int32(max)),
                0,
                0,
                None,
            ),
        )])
    }

    fn plus_expr(column_name: &str, value: i32) -> Result<Expr<String>> {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: column_name.to_string(),
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: column_name.to_string(),
        });
        let value = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(value)),
            data_type: DataType::Number(NumberDataType::Int32),
        });
        check_function(None, "plus", &[], vec![column, value], &BUILTIN_FUNCTIONS)
    }

    fn min_max_expr(column_name: &str, min: i32, max: i32) -> Result<Expr<String>> {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: column_name.to_string(),
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: column_name.to_string(),
        });
        let min = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(min)),
            data_type: DataType::Number(NumberDataType::Int32),
        });
        let max = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(max)),
            data_type: DataType::Number(NumberDataType::Int32),
        });

        let gte = check_function(
            None,
            "gte",
            &[],
            vec![column.clone(), min],
            &BUILTIN_FUNCTIONS,
        )?;
        let lte = check_function(None, "lte", &[], vec![column, max], &BUILTIN_FUNCTIONS)?;
        check_function(None, "and_filters", &[], vec![gte, lte], &BUILTIN_FUNCTIONS)
    }

    fn min_max_expr_plus(column_name: &str, add: i32, min: i64, max: i64) -> Result<Expr<String>> {
        let probe_expr = plus_expr(column_name, add)?;
        let min = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int64(min)),
            data_type: DataType::Number(NumberDataType::Int64),
        });
        let max = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int64(max)),
            data_type: DataType::Number(NumberDataType::Int64),
        });
        let gte = check_function(
            None,
            "gte",
            &[],
            vec![probe_expr.clone(), min],
            &BUILTIN_FUNCTIONS,
        )?;
        let lte = check_function(None, "lte", &[], vec![probe_expr, max], &BUILTIN_FUNCTIONS)?;
        check_function(None, "and_filters", &[], vec![gte, lte], &BUILTIN_FUNCTIONS)
    }
}
