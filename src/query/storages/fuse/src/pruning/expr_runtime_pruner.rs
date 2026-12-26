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
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_exception::Result;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::stored_column_domain;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use log::info;
use log::warn;
use opendal::Operator;

use super::profile_guard::ProfileGuard;
use crate::FuseBlockPartInfo;
use crate::pruning::bloom_pruner::should_prune_runtime_inlist_by_bloom_index;

/// Runtime pruner that uses expressions to prune partitions.
pub struct ExprRuntimePruner {
    func_ctx: FunctionContext,
    table_schema: TableSchemaRef,
    dal: Operator,
    settings: ReadSettings,
    cache_policy: CachePolicy,
    inlist_bloom_prune_threshold: usize,
    exprs: Vec<RuntimeFilterExpr>,
}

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

    pub fn should_prune_part(&self, part: &FuseBlockPartInfo) -> bool {
        self.should_prune(part.columns_stat.as_ref(), part.nums_rows)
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

impl ExprRuntimePruner {
    /// Create a new expression runtime pruner.
    pub fn new(
        func_ctx: FunctionContext,
        table_schema: TableSchemaRef,
        dal: Operator,
        settings: ReadSettings,
        cache_policy: CachePolicy,
        inlist_bloom_prune_threshold: usize,
        exprs: Vec<RuntimeFilterExpr>,
    ) -> Self {
        Self {
            func_ctx,
            table_schema,
            dal,
            settings,
            cache_policy,
            inlist_bloom_prune_threshold,
            exprs,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.exprs.is_empty()
    }

    /// Prune a partition based on expressions.
    /// Returns true if the partition should be pruned.
    pub async fn prune(&self, part: &PartInfoPtr) -> Result<bool> {
        let _profile_guard =
            ProfileGuard::new(ProfileStatisticsName::RuntimeFilterInlistMinMaxTime);
        if self.exprs.is_empty() {
            return Ok(false);
        }

        let part = FuseBlockPartInfo::from_part(part)?;
        let mut partition_pruned = false;
        for entry in self.exprs.iter() {
            let start = Instant::now();
            let filter = &entry.expr;
            let mut should_prune = prune_by_statistics(
                &self.func_ctx,
                &self.table_schema,
                filter,
                part.columns_stat.as_ref(),
                part.nums_rows as u64,
            );

            if !should_prune
                && matches!(entry.kind, RuntimeFilterExprKind::Inlist)
                && entry.inlist_value_count > 0
                && entry.inlist_value_count <= self.inlist_bloom_prune_threshold
                && !part
                    .block_meta_index
                    .as_ref()
                    .is_some_and(|meta| meta.runtime_inlist_proven.contains(&entry.filter_id))
            {
                should_prune = match self.prune_inlist_by_bloom_index(filter, part).await {
                    Ok(pruned) => pruned,
                    Err(err) => {
                        warn!(
                            "failed to prune runtime inlist filter #{} by bloom index, returning keep block. {}",
                            entry.filter_id, err
                        );
                        false
                    }
                };
            }

            let elapsed = start.elapsed();
            entry.stats.record_inlist_min_max(
                elapsed.as_nanos() as u64,
                if should_prune {
                    part.nums_rows as u64
                } else {
                    0
                },
                if should_prune { 1 } else { 0 },
            );

            if should_prune {
                partition_pruned = true;
                break;
            }
        }

        if partition_pruned {
            Profile::record_usize_profile(ProfileStatisticsName::RuntimeFilterPruneParts, 1);
        }

        Ok(partition_pruned)
    }

    async fn prune_inlist_by_bloom_index(
        &self,
        filter: &Expr<String>,
        part: &FuseBlockPartInfo,
    ) -> Result<bool> {
        should_prune_runtime_inlist_by_bloom_index(
            &self.func_ctx,
            &self.dal,
            &self.settings,
            self.cache_policy,
            &self.table_schema,
            filter,
            part,
        )
        .await
    }
}

fn prune_by_statistics(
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
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_base::base::tokio;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
    use databend_common_expression::ColumnId;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::UInt64Type;
    use databend_storages_common_blocks::blocks_to_parquet;
    use databend_storages_common_index::BloomIndexBuilder;
    use databend_storages_common_index::BloomIndexType;
    use databend_storages_common_index::filters::BlockFilter;
    use databend_storages_common_io::ReadSettings;
    use databend_storages_common_table_meta::meta::ColumnGroupBloomMeta;
    use databend_storages_common_table_meta::meta::ColumnMeta;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;
    use databend_storages_common_table_meta::meta::Versioned;
    use databend_storages_common_table_meta::table::TableCompression;
    use opendal::Buffer;

    use super::*;
    use crate::fuse_part::PartColumnGroup;
    use crate::test_utils::init_test_globals;

    fn test_read_settings() -> ReadSettings {
        ReadSettings {
            max_gap_size: 0,
            max_range_size: 0,
            parquet_fast_read_bytes: u64::MAX,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_prunes_by_bloom_index() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema();
        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![10, 20, 30, 40])]);
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let (index_location, index_size) = write_bloom_index(&operator, &schema, &block).await?;
        let part = make_part(&schema, index_location, index_size, 10, 40);
        let expr = inlist_expr("y", &[11, 21, 31])?;
        let stats = Arc::new(RuntimeFilterStats::default());
        let pruner = ExprRuntimePruner::new(
            FunctionContext::default(),
            schema,
            operator,
            test_read_settings(),
            CachePolicy::DEFAULT,
            3,
            vec![RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: 3,
                expr,
                stats: stats.clone(),
            }],
        );

        assert!(pruner.prune(&part).await?);

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.min_max_rows_filtered, 4);
        assert_eq!(snapshot.min_max_partitions_pruned, 1);

        // Give the pruner a false negative as a canary: the Bloom file is still
        // consulted for an unrelated proof ID but never for the proven IN list.
        let part = FuseBlockPartInfo::from_part(&part)?;
        for (proven_id, pruned) in [(1, true), (0, false)] {
            let proved_part = FuseBlockPartInfo::create(
                part.location.clone(),
                part.bloom_filter_index_location.clone(),
                part.bloom_filter_index_size,
                part.nums_rows as u64,
                part.columns_meta.clone(),
                part.columns_stat.clone(),
                part.compression,
                None,
                Some(databend_storages_common_pruner::BlockMetaIndex {
                    runtime_inlist_proven: vec![proven_id],
                    ..Default::default()
                }),
                None,
                vec![],
            );
            assert_eq!(pruner.prune(&proved_part).await?, pruned);
        }
        Ok(())
    }

    /// A split part reads the filter of `y` from the index file of the group that serves `y`.
    /// The legacy group's index file still holds a filter of `y` for the values before the
    /// split, which would prune the block for a value it holds now.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_prunes_split_part_by_group_bloom_index() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema();
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let before = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1, 2, 3, 4])]);
        let after = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![10, 20, 30, 40])]);
        let y = schema.column_id_of("y")?;
        let part = make_split_part(
            &schema,
            vec![
                part_group(
                    "legacy",
                    &[y + 1],
                    write_bloom_index(&operator, &schema, &before).await?,
                ),
                part_group(
                    "group",
                    &[y],
                    write_bloom_index(&operator, &schema, &after).await?,
                ),
            ],
            10,
            40,
        );

        for (values, pruned) in [(&[11, 21, 31], true), (&[10, 11, 12], false)] {
            let pruner = ExprRuntimePruner::new(
                FunctionContext::default(),
                schema.clone(),
                operator.clone(),
                test_read_settings(),
                CachePolicy::DEFAULT,
                3,
                vec![RuntimeFilterExpr {
                    filter_id: 0,
                    kind: RuntimeFilterExprKind::Inlist,
                    inlist_value_count: 3,
                    expr: inlist_expr("y", values)?,
                    stats: Arc::new(RuntimeFilterStats::default()),
                }],
            );
            assert_eq!(pruner.prune(&part).await?, pruned, "{values:?}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_keeps_block_when_any_value_may_exist() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema();
        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![10, 20, 30, 40])]);
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let (index_location, index_size) = write_bloom_index(&operator, &schema, &block).await?;
        let part = make_part(&schema, index_location, index_size, 10, 40);
        let pruner = ExprRuntimePruner::new(
            FunctionContext::default(),
            schema,
            operator,
            test_read_settings(),
            CachePolicy::DEFAULT,
            3,
            vec![RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: 3,
                expr: inlist_expr("y", &[11, 20, 31])?,
                stats: Arc::new(RuntimeFilterStats::default()),
            }],
        );

        assert!(!pruner.prune(&part).await?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_keeps_block_without_bloom_index() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema();
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let part = make_part(&schema, None, 0, 10, 40);
        let pruner = ExprRuntimePruner::new(
            FunctionContext::default(),
            schema,
            operator,
            test_read_settings(),
            CachePolicy::DEFAULT,
            3,
            vec![RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: 3,
                expr: inlist_expr("y", &[11, 21, 31])?,
                stats: Arc::new(RuntimeFilterStats::default()),
            }],
        );

        assert!(!pruner.prune(&part).await?);
        Ok(())
    }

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
        let part = make_part(&schema, None, 0, 10, 40);
        let part = FuseBlockPartInfo::from_part(&part)?;

        assert!(pruner.should_prune_part(part));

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
        let part = make_part(&schema, None, 0, 10, 40);
        let part = FuseBlockPartInfo::from_part(&part)?;

        assert!(!pruner.should_prune_part(part));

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
        let part = make_part(&schema, None, 0, 10, 40);
        let part = FuseBlockPartInfo::from_part(&part)?;

        assert!(pruner.should_prune_part(part));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_complex_expression_keeps_bloom_index() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema();
        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![10, 20, 30, 40])]);
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let (index_location, index_size) = write_bloom_index(&operator, &schema, &block).await?;
        let part = make_part(&schema, index_location, index_size, 10, 40);
        let pruner = ExprRuntimePruner::new(
            FunctionContext::default(),
            schema,
            operator,
            test_read_settings(),
            CachePolicy::DEFAULT,
            1,
            vec![RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: 1,
                expr: inlist_expr_plus("y", 10, 25)?,
                stats: Arc::new(RuntimeFilterStats::default()),
            }],
        );

        // The static Bloom index stores y, not y+10. It cannot safely answer
        // this expression and must conservatively keep the block.
        assert!(!pruner.prune(&part).await?);
        Ok(())
    }

    fn test_schema() -> TableSchemaRef {
        Arc::new(TableSchema::new(vec![TableField::new(
            "y",
            TableDataType::Number(NumberDataType::Int32),
        )]))
    }

    fn make_part(
        schema: &TableSchemaRef,
        bloom_filter_index_location: Option<(String, u64)>,
        bloom_filter_index_size: u64,
        min: i32,
        max: i32,
    ) -> databend_common_catalog::plan::PartInfoPtr {
        let column_id = schema.column_id_of("y").unwrap();
        let mut column_stats = HashMap::new();
        column_stats.insert(
            column_id,
            ColumnStatistics::new(
                Scalar::Number(NumberScalar::Int32(min)),
                Scalar::Number(NumberScalar::Int32(max)),
                0,
                0,
                None,
            ),
        );

        FuseBlockPartInfo::create(
            "memory:///block".to_string(),
            bloom_filter_index_location,
            bloom_filter_index_size,
            4,
            column_metas(&[column_id]),
            Some(column_stats),
            Compression::Lz4Raw,
            None,
            None,
            None,
            vec![],
        )
    }

    /// A part of a split block whose `y` has the values `min..=max`, read from `groups`.
    fn make_split_part(
        schema: &TableSchemaRef,
        groups: Vec<PartColumnGroup>,
        min: i32,
        max: i32,
    ) -> databend_common_catalog::plan::PartInfoPtr {
        let part = make_part(schema, None, 0, min, max);
        let part = FuseBlockPartInfo::from_part(&part).unwrap();
        FuseBlockPartInfo::create(
            part.location.clone(),
            None,
            groups
                .iter()
                .filter_map(|group| group.bloom.as_ref())
                .map(|bloom| bloom.file_size)
                .sum(),
            part.nums_rows as u64,
            part.columns_meta.clone(),
            part.columns_stat.clone(),
            part.compression,
            None,
            None,
            None,
            groups,
        )
    }

    fn part_group(
        name: &str,
        column_ids: &[ColumnId],
        bloom: (Option<(String, u64)>, u64),
    ) -> PartColumnGroup {
        PartColumnGroup {
            location: name.to_string(),
            columns_meta: column_metas(column_ids),
            compression: Compression::Lz4Raw,
            bloom: bloom.0.map(|location| ColumnGroupBloomMeta {
                location,
                file_size: bloom.1,
            }),
        }
    }

    fn column_metas(column_ids: &[ColumnId]) -> HashMap<ColumnId, ColumnMeta> {
        column_ids
            .iter()
            .map(|id| {
                (
                    *id,
                    ColumnMeta::Parquet(SingleColumnMeta {
                        offset: 0,
                        len: 1,
                        num_values: 4,
                    }),
                )
            })
            .collect()
    }

    fn inlist_expr(column_name: &str, values: &[i32]) -> Result<Expr<String>> {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: column_name.to_string(),
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: column_name.to_string(),
        });

        let eq_exprs = values
            .iter()
            .map(|value| {
                let constant = Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int32(*value)),
                    data_type: DataType::Number(NumberDataType::Int32),
                });
                check_function(
                    None,
                    "eq",
                    &[],
                    vec![column.clone(), constant],
                    &BUILTIN_FUNCTIONS,
                )
            })
            .collect::<Result<Vec<_>>>()?;

        if eq_exprs.len() == 1 {
            return Ok(eq_exprs[0].clone());
        }

        check_function(None, "or_filters", &[], eq_exprs, &BUILTIN_FUNCTIONS)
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

    fn inlist_expr_plus(column_name: &str, add: i32, value: i64) -> Result<Expr<String>> {
        let probe_expr = plus_expr(column_name, add)?;
        let value = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int64(value)),
            data_type: DataType::Number(NumberDataType::Int64),
        });
        check_function(None, "eq", &[], vec![probe_expr, value], &BUILTIN_FUNCTIONS)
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

    async fn write_bloom_index(
        operator: &opendal::Operator,
        schema: &TableSchemaRef,
        block: &DataBlock,
    ) -> Result<(Option<(String, u64)>, u64)> {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let (_, field) = schema.column_with_name("y").unwrap();
        let bloom_columns_map = BTreeMap::from([(0usize, field.clone())]);
        let mut builder = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::default(),
            bloom_columns_map,
            &[],
        )?;
        builder.add_block(block)?;
        let bloom_index = builder.finalize()?.unwrap();

        let index_block = bloom_index.serialize_to_data_block()?;
        let location = (
            format!("block_bloom_{}", NEXT_ID.fetch_add(1, Ordering::Relaxed)),
            BlockFilter::VERSION,
        );
        let serialized = blocks_to_parquet(
            &bloom_index.filter_schema,
            vec![index_block],
            TableCompression::None,
            false,
            None,
        )?;
        let size = serialized.len() as u64;
        operator
            .write(&location.0, Buffer::from(serialized.payload))
            .await?;
        Ok((Some(location), size))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_keeps_block_when_threshold_too_small() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema();
        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![10, 20, 30, 40])]);
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let (index_location, index_size) = write_bloom_index(&operator, &schema, &block).await?;
        let part = make_part(&schema, index_location, index_size, 10, 40);
        let pruner = ExprRuntimePruner::new(
            FunctionContext::default(),
            schema,
            operator,
            test_read_settings(),
            CachePolicy::DEFAULT,
            2,
            vec![RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: 3,
                expr: inlist_expr("y", &[11, 21, 31])?,
                stats: Arc::new(RuntimeFilterStats::default()),
            }],
        );

        assert!(!pruner.prune(&part).await?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_runtime_inlist_prunes_u64_block_with_wide_min_max() -> Result<()> {
        init_test_globals()?;
        let schema = test_schema_u64();
        let values = (0u64..1000)
            .map(|value| value * 100 + 42)
            .collect::<Vec<_>>();
        let block = DataBlock::new_from_columns(vec![UInt64Type::from_data(values)]);
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let (index_location, index_size) = write_bloom_index(&operator, &schema, &block).await?;
        let part = make_part_u64(&schema, index_location, index_size, 42, 99942);
        let pruner = ExprRuntimePruner::new(
            FunctionContext::default(),
            schema,
            operator,
            test_read_settings(),
            CachePolicy::DEFAULT,
            10,
            vec![RuntimeFilterExpr {
                filter_id: 0,
                kind: RuntimeFilterExprKind::Inlist,
                inlist_value_count: 10,
                expr: inlist_expr_u64("y", &(50000u64..50010).collect::<Vec<_>>())?,
                stats: Arc::new(RuntimeFilterStats::default()),
            }],
        );

        assert!(pruner.prune(&part).await?);
        Ok(())
    }

    fn test_schema_u64() -> TableSchemaRef {
        Arc::new(TableSchema::new(vec![TableField::new(
            "y",
            TableDataType::Number(NumberDataType::UInt64),
        )]))
    }

    fn make_part_u64(
        schema: &TableSchemaRef,
        bloom_filter_index_location: Option<(String, u64)>,
        bloom_filter_index_size: u64,
        min: u64,
        max: u64,
    ) -> databend_common_catalog::plan::PartInfoPtr {
        let column_id = schema.column_id_of("y").unwrap();
        let mut column_stats = HashMap::new();
        column_stats.insert(
            column_id,
            ColumnStatistics::new(
                Scalar::Number(NumberScalar::UInt64(min)),
                Scalar::Number(NumberScalar::UInt64(max)),
                0,
                0,
                None,
            ),
        );

        FuseBlockPartInfo::create(
            "memory:///block".to_string(),
            bloom_filter_index_location,
            bloom_filter_index_size,
            1000,
            column_metas(&[column_id]),
            Some(column_stats),
            Compression::Lz4Raw,
            None,
            None,
            None,
            vec![],
        )
    }

    fn inlist_expr_u64(column_name: &str, values: &[u64]) -> Result<Expr<String>> {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: column_name.to_string(),
            data_type: DataType::Number(NumberDataType::UInt64),
            display_name: column_name.to_string(),
        });

        let eq_exprs = values
            .iter()
            .map(|value| {
                let constant = Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::UInt64(*value)),
                    data_type: DataType::Number(NumberDataType::UInt64),
                });
                check_function(
                    None,
                    "eq",
                    &[],
                    vec![column.clone(), constant],
                    &BUILTIN_FUNCTIONS,
                )
            })
            .collect::<Result<Vec<_>>>()?;

        if eq_exprs.len() == 1 {
            return Ok(eq_exprs[0].clone());
        }

        check_function(None, "or_filters", &[], eq_exprs, &BUILTIN_FUNCTIONS)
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
}
