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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F64;
use databend_common_expression::types::NumberScalar;
use databend_common_meta_app::schema::SecurityPolicyColumnMap;
use databend_common_statistics::Histogram;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_common_users::UserApiProvider;
use databend_enterprise_row_access_policy_feature::get_row_access_policy_handler;
use databend_storages_common_table_meta::meta::LegacyHistogram;
use educe::Educe;
use serde::Serialize;

use crate::BaseTableColumn;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::MetadataRef;
use crate::ScalarExpr;
use crate::Symbol;
use crate::TableEntry;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::statistics::trace::ColumnStatisticsTrace;
use crate::plans::ConstantExpr;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::Operator;
use crate::plans::RelOperator;
use crate::plans::Scan;
use crate::plans::ScanColumnStatistics;
use crate::plans::Statistics;
use crate::plans::UDFCall;
use crate::plans::Visitor;

#[derive(Clone, Default)]
pub struct StatisticsTraceCollector {
    trace: Arc<Mutex<Option<serde_json::Value>>>,
}

struct StatisticsColumn {
    index: Symbol,
    id: ColumnId,
    name: String,
    spacing_unit: f64,
    /// Whether the column is a field of the table, not one nested in a Tuple.
    top_level: bool,
}

/// Persisted column statistics are collected per *leaf* column, keyed by the leaf's
/// `ColumnId`. A nested field (array, map, tuple) shares its `ColumnId` with its first
/// leaf, so looking the field up by id would return the leaf's statistics: the leaf's
/// `null_count` counts NULL elements, not NULL rows, and its min/max describe element
/// values. Those must not be attributed to the field, e.g. `count(array_col)` would be
/// folded to the row count. Only scalar fields have field-level statistics.
fn has_field_level_statistics(data_type: &TableDataType) -> bool {
    !matches!(
        data_type.remove_nullable(),
        TableDataType::Array(_) | TableDataType::Map(_) | TableDataType::Tuple { .. }
    )
}

impl StatisticsTraceCollector {
    pub fn take(self) -> Option<serde_json::Value> {
        self.trace.lock().unwrap().take()
    }
}

// The CollectStatisticsOptimizer will collect statistics for each leaf node in SExpr.
pub struct CollectStatisticsOptimizer {
    table_ctx: Arc<dyn TableContext>,
    metadata: MetadataRef,
    enable_trace: bool,
    trace_collector: Option<StatisticsTraceCollector>,
}

impl CollectStatisticsOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        CollectStatisticsOptimizer {
            table_ctx: opt_ctx.get_table_ctx(),
            metadata: opt_ctx.get_metadata(),
            enable_trace: log::log_enabled!(log::Level::Debug),
            trace_collector: None,
        }
    }

    pub fn with_trace_collector(mut self, trace_collector: StatisticsTraceCollector) -> Self {
        self.trace_collector = Some(trace_collector);
        self
    }

    async fn optimize_async(&mut self, s_expr: SExpr) -> Result<SExpr> {
        let mut collector = TraceCollector::default();
        let s_expr = self
            .collect(&s_expr, &mut collector)
            .await?
            .unwrap_or(s_expr);
        // Candidate read plans live in metadata, not in the query tree. Collect their
        // scan statistics so materialized-view rewrite can compare rewrite costs.
        self.collect_materialized_view_candidates().await?;
        if self.should_collect_trace() {
            self.finalize_trace(&s_expr, &mut collector)?;
            if self.enable_trace {
                let TraceCollector {
                    views,
                    udfs,
                    table_stats,
                    column_stats,
                    scan_mappings,
                } = &collector;
                log::debug!(
                    views:serde,
                    table_stats:serde,
                    column_stats:serde,
                    scan_mappings:serde,
                    udfs:serde; "optimizer statistics trace");
            }
            if let Some(trace_collector) = &self.trace_collector {
                *trace_collector.trace.lock().unwrap() = Some(serde_json::to_value(collector)?);
            }
        }
        Ok(s_expr)
    }

    async fn collect_materialized_view_candidates(&mut self) -> Result<()> {
        if !self.metadata.read().has_materialized_view_candidates() {
            return Ok(());
        }

        let source_table_ids: Vec<u64> = self
            .metadata
            .read()
            .materialized_view_candidates()
            .keys()
            .copied()
            .collect();
        // Candidate traces must not leak into the query statistics replay.
        let mut collector = TraceCollector::default();
        for source_table_id in source_table_ids {
            let read_plans: Vec<SExpr> = self
                .metadata
                .read()
                .get_materialized_view_candidates(source_table_id)
                .unwrap_or_default()
                .iter()
                .map(|candidate| candidate.read_plan.clone())
                .collect();
            if read_plans.is_empty() {
                continue;
            }
            let mut updated = Vec::with_capacity(read_plans.len());
            for read_plan in read_plans {
                let collected = self.collect(&read_plan, &mut collector).await?;
                updated.push(collected.unwrap_or(read_plan));
            }
            self.metadata
                .write()
                .replace_materialized_view_candidate_read_plans(source_table_id, updated);
        }
        Ok(())
    }

    fn should_collect_trace(&self) -> bool {
        self.enable_trace || self.trace_collector.is_some()
    }

    fn finalize_trace(&self, s_expr: &SExpr, collector: &mut TraceCollector) -> Result<()> {
        collector.record_views(&self.metadata);
        collector.record_udfs(s_expr)?;
        Ok(())
    }

    #[async_recursion::async_recursion(#[recursive::recursive])]
    async fn collect(
        &mut self,
        s_expr: &SExpr,
        collector: &mut TraceCollector,
    ) -> Result<Option<SExpr>> {
        match s_expr.plan.as_ref() {
            RelOperator::Scan(scan) => {
                let (
                    table_entry,
                    columns,
                    column_data_types,
                    virtual_columns,
                    stored_columns,
                    total_table_columns,
                ) = {
                    let metadata = self.metadata.read();
                    let table_entry = metadata.table(scan.table_index).clone();
                    let schema = table_entry.table().schema();
                    let has_stored_columns = schema
                        .fields()
                        .iter()
                        .any(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))));
                    let mut top_level_col_id_to_sym = HashMap::new();
                    let mut column_data_types = HashMap::new();
                    let mut virtual_columns = ColumnSet::new();
                    let mut total_table_columns = 0usize;
                    let columns = metadata
                        .columns_by_table_index(scan.table_index)
                        .filter_map(|column| match column {
                            ColumnEntry::BaseTableColumn(BaseTableColumn {
                                column_index,
                                column_id,
                                column_name,
                                data_type,
                                virtual_expr,
                                path_indices,
                                ..
                            }) => {
                                total_table_columns += 1;
                                if has_stored_columns && path_indices.is_none() {
                                    top_level_col_id_to_sym.insert(*column_id, *column_index);
                                }
                                let logical_type = DataType::from(data_type);
                                column_data_types.insert(*column_index, logical_type.clone());
                                if virtual_expr.is_none() && has_field_level_statistics(data_type) {
                                    Some(StatisticsColumn {
                                        index: *column_index,
                                        id: *column_id,
                                        name: column_name.clone(),
                                        spacing_unit: Statistics::histogram_spacing_unit(
                                            &logical_type,
                                        ),
                                        top_level: path_indices.is_none(),
                                    })
                                } else {
                                    None
                                }
                            }
                            ColumnEntry::InternalColumn(internal) => {
                                column_data_types.insert(
                                    internal.column_index,
                                    internal.internal_column.data_type(),
                                );
                                None
                            }
                            ColumnEntry::VirtualColumn(virtual_col) => {
                                virtual_columns.insert(virtual_col.column_index);
                                column_data_types.insert(
                                    virtual_col.column_index,
                                    DataType::from(&virtual_col.data_type),
                                );
                                None
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    let stored_columns: Vec<(Symbol, Vec<ColumnId>)> = if has_stored_columns {
                        schema
                            .fields()
                            .iter()
                            .filter(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
                            .filter_map(|f| {
                                top_level_col_id_to_sym
                                    .get(&f.column_id())
                                    .map(|&sym| (sym, f.leaf_column_ids()))
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    (
                        table_entry,
                        columns,
                        column_data_types,
                        virtual_columns,
                        stored_columns,
                        total_table_columns,
                    )
                };
                let table = table_entry.table();

                let column_statistics_provider = table
                    .column_statistics_provider(self.table_ctx.clone())
                    .await?;
                let table_stats = table
                    .table_statistics(self.table_ctx.clone(), true, scan.change_type.clone())
                    .await?;

                let table_empty = table_stats.as_ref().and_then(|ts| ts.num_rows) == Some(0);
                let materialized_stored_columns: ColumnSet = stored_columns
                    .into_iter()
                    .filter(|(_, leaf_ids)| {
                        table_empty
                            || (!leaf_ids.is_empty()
                                && leaf_ids.iter().all(|id| {
                                    column_statistics_provider.column_statistics(*id).is_some()
                                }))
                    })
                    .map(|(sym, _)| sym)
                    .collect();

                let mut column_stats = HashMap::new();
                let mut histograms = HashMap::new();
                let mut top_n = HashMap::new();
                let mut count_min_sketch = HashMap::new();
                let mut approx_top_n = HashMap::new();
                let collect_frequency_stats = scan.change_type.is_none();
                // Only the heavy hitter aggregation reads possibly stale top-N stats.
                let collect_approx_top_n = collect_frequency_stats
                    && self
                        .table_ctx
                        .get_settings()
                        .get_enable_heavy_hitter_aggregate()?;
                for column in &columns {
                    let col_stat = column_statistics_provider.column_statistics(column.id);
                    column_stats.insert(
                        column.index,
                        col_stat.cloned().map(|basic| ScanColumnStatistics {
                            basic,
                            histogram_spacing_unit: column.spacing_unit,
                            sum: column
                                .top_level
                                .then(|| column_statistics_provider.column_sum(column.id))
                                .flatten(),
                        }),
                    );
                    let histogram = column_statistics_provider.histogram(column.id);
                    histograms.insert(column.index, histogram);
                    if collect_frequency_stats
                        && let Some(column_top_n) = column_statistics_provider.top_n(column.id)
                    {
                        top_n.insert(column.index, column_top_n);
                    }
                    if collect_frequency_stats
                        && let Some(column_count_min_sketch) =
                            column_statistics_provider.count_min_sketch(column.id)
                    {
                        count_min_sketch.insert(column.index, column_count_min_sketch);
                    }
                    if collect_approx_top_n
                        && let Some(column_top_n) =
                            column_statistics_provider.approx_top_n(column.id)
                    {
                        approx_top_n.insert(column.index, column_top_n);
                    }
                }

                if self.should_collect_trace() {
                    let row_access_policy = self
                        .record_replay_row_access_policy(
                            table.schema().fields(),
                            table
                                .get_table_info()
                                .meta
                                .row_access_policy_columns_ids
                                .as_ref(),
                        )
                        .await?;
                    collector.record_scan(
                        scan,
                        &table_entry,
                        &columns,
                        table.schema().fields(),
                        &table_stats,
                        &column_stats,
                        &histograms,
                        row_access_policy,
                    );
                }

                let mut scan = scan.clone();
                scan.statistics = Arc::new(Statistics {
                    table_stats,
                    column_stats,
                    histograms,
                    top_n,
                    count_min_sketch,
                    approx_top_n,
                    column_data_types,
                    virtual_columns,
                    materialized_stored_columns,
                    total_table_columns,
                });
                let mut s_expr = s_expr.replace_plan(scan.clone());
                if let Some(sample) = &scan.sample {
                    // Only process row-level sampling in optimizer phase.
                    if let Some(row_level) = &sample.row_level {
                        if let Some(stats) = &table_stats
                            && let Some(probability) =
                                row_level.sample_probability(stats.num_rows)?
                        {
                            let rand_expr = ScalarExpr::FunctionCall(FunctionCall::new(
                                None,
                                "rand".to_string(),
                                vec![],
                                vec![],
                            )?);
                            let filter = ScalarExpr::FunctionCall(FunctionCall::new(
                                None,
                                "lte".to_string(),
                                vec![],
                                vec![
                                    rand_expr,
                                    ScalarExpr::ConstantExpr(ConstantExpr {
                                        span: None,
                                        value: Scalar::Number(NumberScalar::Float64(F64::from(
                                            probability,
                                        ))),
                                    }),
                                ],
                            )?);
                            s_expr = SExpr::create_unary(
                                Arc::new(
                                    Filter {
                                        predicates: vec![filter],
                                    }
                                    .into(),
                                ),
                                Arc::new(s_expr),
                            );
                        }
                    }
                }
                Ok(Some(s_expr))
            }
            RelOperator::MaterializedCTERef(cte_ref) => {
                let Some(def_with_stats) = self.collect(&cte_ref.def, collector).await? else {
                    return Ok(None);
                };
                let mut new_cte_ref = cte_ref.clone();
                new_cte_ref.def = def_with_stats;

                Ok(Some(s_expr.replace_plan(new_cte_ref)))
            }
            _ => {
                let mut children: Option<Vec<_>> = None;
                for (index, child) in s_expr.children.iter().enumerate() {
                    if let Some(new_child) = Box::pin(self.collect(child, collector)).await? {
                        children.get_or_insert_with(|| s_expr.children.clone())[index] =
                            Arc::new(new_child);
                    }
                }
                Ok(children.map(|children| s_expr.replace_children(children)))
            }
        }
    }

    async fn record_replay_row_access_policy(
        &self,
        fields: &[TableField],
        policy: Option<&SecurityPolicyColumnMap>,
    ) -> Result<Option<ReplayRowAccessPolicy>> {
        let Some(policy) = policy else {
            return Ok(None);
        };

        let columns = policy
            .columns_ids
            .iter()
            .map(|column_id| {
                fields
                    .iter()
                    .find(|field| field.column_id == *column_id)
                    .map(|field| field.name().to_string())
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "unable to collect row access policy column id {}. Valid fields: {:?}",
                            column_id,
                            fields.iter().map(|field| field.name()).collect::<Vec<_>>()
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;

        let meta_api = UserApiProvider::instance().get_meta_store_client();
        let tenant = self.table_ctx.get_tenant();
        let policy_id = policy.policy_id;
        let seq_v = get_row_access_policy_handler()
            .get_row_access_policy_by_id(meta_api, &tenant, policy_id)
            .await?;
        let meta = seq_v.data;

        Ok(Some(ReplayRowAccessPolicy {
            policy_id,
            columns,
            args: meta.args,
            body: meta.body,
        }))
    }
}

#[derive(Default, Serialize)]
struct TraceCollector {
    views: ViewSet,
    udfs: UdfSet,
    table_stats: BTreeMap<usize, ReplayTable>,
    column_stats: ColumnStatisticsMap,
    scan_mappings: Vec<ScanStatisticsMapping>,
}

#[derive(Educe, serde::Serialize)]
#[educe(PartialEq, Eq, PartialOrd, Ord)]
struct ReplayView {
    catalog: String,
    database: String,
    view: String,
    #[educe(PartialEq(ignore), PartialOrd(ignore))]
    query: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[educe(PartialEq(ignore), PartialOrd(ignore))]
    query_namespace: Option<(String, String)>,
}

#[derive(Educe, serde::Serialize)]
#[educe(PartialEq, Eq, PartialOrd, Ord)]
struct ReplayUdf {
    name: String,
    #[educe(PartialEq(ignore), PartialOrd(ignore))]
    arg_types: Vec<DataType>,
    #[educe(PartialEq(ignore), PartialOrd(ignore))]
    return_type: DataType,
}

#[derive(serde::Serialize)]
struct ReplayTable {
    statistics: Option<TableStatistics>,
    fields: Vec<TableField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    row_access_policy: Option<ReplayRowAccessPolicy>,
}

#[derive(serde::Serialize)]
struct ReplayRowAccessPolicy {
    policy_id: u64,
    columns: Vec<String>,
    args: Vec<(String, String)>,
    body: String,
}

#[derive(serde::Serialize)]
struct ScanStatisticsMapping {
    scan_id: usize,
    table_index: usize,
    catalog: String,
    database: String,
    table: String,
    change_type: Option<String>,
}

#[derive(Default)]
struct ColumnStatisticsMap(BTreeMap<(usize, String), ColumnStatisticsEntry>);

struct ColumnStatisticsEntry {
    statistics: Option<ColumnStatisticsTrace>,
    histogram: Option<LegacyHistogram>,
}

#[derive(Default)]
struct ViewSet(BTreeSet<ReplayView>);

#[derive(Default)]
struct UdfSet(BTreeSet<ReplayUdf>);

impl Serialize for ViewSet {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: serde::Serializer {
        use serde::ser::SerializeSeq;

        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for view in &self.0 {
            seq.serialize_element(view)?;
        }
        seq.end()
    }
}

impl Serialize for UdfSet {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: serde::Serializer {
        use serde::ser::SerializeSeq;

        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for udf in &self.0 {
            seq.serialize_element(udf)?;
        }
        seq.end()
    }
}

impl Serialize for ColumnStatisticsMap {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: serde::Serializer {
        use serde::ser::SerializeSeq;

        #[derive(serde::Serialize)]
        struct ColumnStatisticsMapEntry<'a> {
            table_index: usize,
            column_name: &'a str,
            statistics: &'a Option<ColumnStatisticsTrace>,
            histogram: &'a Option<LegacyHistogram>,
        }

        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for ((table_index, column_name), entry) in &self.0 {
            seq.serialize_element(&ColumnStatisticsMapEntry {
                table_index: *table_index,
                column_name,
                statistics: &entry.statistics,
                histogram: &entry.histogram,
            })?;
        }
        seq.end()
    }
}

impl TraceCollector {
    fn record_views(&mut self, metadata: &MetadataRef) {
        let metadata = metadata.read();
        for table_entry in metadata.tables() {
            let table = table_entry.table();
            if table.engine() != VIEW_ENGINE {
                continue;
            }
            let Some(query) = table.get_table_info().meta.options.get(QUERY) else {
                continue;
            };

            self.views.0.insert(ReplayView {
                catalog: table_entry.catalog().to_string(),
                database: table_entry.database().to_string(),
                view: table_entry.name().to_string(),
                query: query.clone(),
                query_namespace: databend_storages_common_table_meta::table::stored_query_namespace(
                    table.options(),
                ),
            });
        }
    }

    fn record_udfs(&mut self, s_expr: &SExpr) -> Result<()> {
        for scalar in s_expr.plan().scalar_expr_iter() {
            self.udfs.record_scalar(scalar)?;
        }

        for child in s_expr.children() {
            self.record_udfs(child)?;
        }

        Ok(())
    }

    fn record_scan(
        &mut self,
        scan: &Scan,
        table_entry: &TableEntry,
        columns: &[StatisticsColumn],
        table_fields: &[TableField],
        table_stats: &Option<TableStatistics>,
        column_stats: &HashMap<Symbol, Option<ScanColumnStatistics>>,
        histograms: &HashMap<Symbol, Option<Histogram>>,
        row_access_policy: Option<ReplayRowAccessPolicy>,
    ) {
        self.table_stats
            .entry(scan.table_index)
            .or_insert_with(|| ReplayTable {
                statistics: *table_stats,
                fields: table_fields.to_vec(),
                row_access_policy,
            });

        for column in columns {
            let column_stat = column_stats
                .get(&column.index)
                .and_then(Option::as_ref)
                .map(|stat| &stat.basic);
            let histogram = histograms.get(&column.index).and_then(Option::as_ref);
            let entry = self
                .column_stats
                .0
                .entry((scan.table_index, column.name.clone()))
                .or_insert_with(|| ColumnStatisticsEntry {
                    statistics: None,
                    histogram: None,
                });
            if entry.statistics.is_none() {
                entry.statistics = column_stat.map(ColumnStatisticsTrace::from);
            }
            if entry.histogram.is_none() {
                entry.histogram = histogram.map(LegacyHistogram::from);
            }
        }

        self.scan_mappings.push(ScanStatisticsMapping {
            scan_id: scan.scan_id,
            table_index: scan.table_index,
            catalog: table_entry.catalog().to_string(),
            database: table_entry.database().to_string(),
            table: table_entry.name().to_string(),
            change_type: scan
                .change_type
                .as_ref()
                .map(|change_type| format!("{change_type:?}")),
        });
    }
}

impl UdfSet {
    fn record_scalar(&mut self, scalar: &ScalarExpr) -> Result<()> {
        let mut visitor = UdfTraceVisitor { udfs: self };
        visitor.visit(scalar)
    }
}

struct UdfTraceVisitor<'a> {
    udfs: &'a mut UdfSet,
}

impl<'a> Visitor<'a> for UdfTraceVisitor<'_> {
    fn visit_udf_call(&mut self, udf: &'a UDFCall) -> Result<()> {
        for argument in &udf.arguments {
            self.visit(argument)?;
        }

        self.udfs.0.insert(ReplayUdf {
            name: udf.name.clone(),
            arg_types: udf.arg_types.clone(),
            return_type: (*udf.return_type).clone(),
        });
        Ok(())
    }
}

#[async_trait::async_trait]
impl Optimizer for CollectStatisticsOptimizer {
    fn name(&self) -> String {
        "CollectStatisticsOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_async(s_expr).await
    }
}
