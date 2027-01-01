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
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContextCluster;
use databend_common_catalog::table_context::TableContextSettings;
use databend_common_catalog::table_context::TableContextTableManagement;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::NumberScalar;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_settings::Settings;
use databend_common_sql::BindContext;
use databend_common_sql::Planner;
use databend_common_sql::plans::AnalyzeTablePlan;
use databend_common_sql::plans::Plan;
use databend_common_statistics::DEFAULT_HISTOGRAM_BUCKETS;
use databend_common_storages_factory::Table;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::AnalyzeHistogramInfo;
use databend_common_storages_fuse::operations::AnalyzeOptions;
use databend_common_storages_fuse::operations::HistogramInfoSink;
use databend_common_storages_iceberg::IcebergTable;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR;
use futures::TryStreamExt;
use log::info;

use crate::interpreters::Interpreter;
use crate::interpreters::InterpreterFactory;
use crate::interpreters::QueryFinishHooks;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCachePolicy;
use crate::sessions::TableContextTableAccess;

pub struct AnalyzeTableInterpreter {
    ctx: Arc<QueryContext>,
    plan: AnalyzeTablePlan,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AnalyzeHistogramAlgorithm {
    Window,
    KllFast,
    KllFull,
}

impl AnalyzeHistogramAlgorithm {
    fn from_policy(
        settings: &Settings,
        override_algorithm: Option<&str>,
        table_options: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let algorithm = match override_algorithm {
            Some(algorithm) => algorithm.to_lowercase(),
            None => match table_options.get(OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM) {
                Some(algorithm) => algorithm.to_lowercase(),
                None => settings.get_analyze_histogram_algorithm()?,
            },
        };
        match algorithm.as_str() {
            "window" => Ok(Self::Window),
            "kll_fast" => Ok(Self::KllFast),
            "kll_full" => Ok(Self::KllFull),
            algorithm => Err(ErrorCode::InvalidConfig(format!(
                "unsupported analyze histogram algorithm: {algorithm}"
            ))),
        }
    }
}

fn has_table_histogram_policy(table_options: &BTreeMap<String, String>) -> bool {
    table_options.contains_key(OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM)
        || table_options.contains_key(OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR)
}

fn analyze_histogram_kll_relative_error(
    settings: &Settings,
    override_relative_error: Option<f64>,
    table_options: &BTreeMap<String, String>,
) -> Result<f64> {
    let relative_error = match override_relative_error {
        Some(relative_error) => relative_error,
        None => match table_options.get(OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR) {
            Some(relative_error) => relative_error.parse::<f64>().map_err(|_| {
                ErrorCode::WrongValueForVariable(format!(
                    "Invalid analyze histogram KLL error rate value: {relative_error}"
                ))
            })?,
            None => settings.get_analyze_histogram_kll_relative_error()?,
        },
    };
    if relative_error <= 0.0 || !relative_error.is_finite() {
        return Err(ErrorCode::WrongValueForVariable(format!(
            "analyze histogram KLL error rate must be finite and greater than zero, got {relative_error}"
        )));
    }
    Ok(relative_error)
}

impl AnalyzeTableInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: AnalyzeTablePlan) -> Result<Self> {
        Ok(AnalyzeTableInterpreter { ctx, plan })
    }

    async fn plan_sql(
        &self,
        sql: String,
        force_disable_distributed_optimization: bool,
    ) -> Result<(PhysicalPlan, BindContext)> {
        let mut planner = Planner::new(self.ctx.clone());
        let extras = planner.parse_sql(&sql)?;
        let plan = planner
            .plan_stmt(&extras.statement, force_disable_distributed_optimization)
            .await?;

        let (select_plan, bind_context) = match &plan {
            Plan::Query {
                s_expr,
                metadata,
                bind_context,
                ..
            } => {
                let mut builder =
                    PhysicalPlanBuilder::new(metadata.clone(), self.ctx.clone(), false);
                (
                    builder
                        .build_query(s_expr.planned()?, bind_context.column_set())
                        .await?,
                    (**bind_context).clone(),
                )
            }
            _ => unreachable!(),
        };
        Ok((select_plan, bind_context))
    }

    async fn execute_iceberg_analyze(&self, iceberg_table: &IcebergTable) -> Result<()> {
        const ANALYZE_COLUMNS_PER_BATCH: usize = 64;

        if self.plan.no_scan {
            if self.plan.histogram_requested {
                return Err(ErrorCode::BadArguments(
                    "ANALYZE TABLE NOSCAN cannot be used with histogram collection because histogram collection must scan table data",
                ));
            }
            return Ok(());
        }

        let Some(snapshot_id) = iceberg_table
            .iceberg_table()
            .metadata()
            .current_snapshot_id()
        else {
            return Ok(());
        };
        let columns = iceberg_table.analyzable_columns()?;
        if columns.is_empty() {
            return Ok(());
        }

        let quote = self
            .ctx
            .get_settings()
            .get_sql_dialect()?
            .default_ident_quote();
        let quote_ident = |ident: &str| -> String {
            let escaped = ident.replace(quote, &format!("{quote}{quote}"));
            format!("{quote}{escaped}{quote}")
        };
        let fq_table = format!(
            "{}.{}.{}",
            quote_ident(&self.plan.catalog),
            quote_ident(&self.plan.database),
            quote_ident(&self.plan.table),
        );

        let mut column_ndvs = Vec::with_capacity(columns.len());
        for chunk in columns.chunks(ANALYZE_COLUMNS_PER_BATCH) {
            let exprs: Vec<String> = chunk
                .iter()
                .map(|c| format!("APPROX_COUNT_DISTINCT({})", quote_ident(&c.column_name)))
                .collect();
            let sql = format!("SELECT {} FROM {fq_table}", exprs.join(", "));
            let child_ctx = QueryContext::create_from(self.ctx.as_ref());
            if !child_ctx.get_cluster().is_empty() {
                child_ctx.next_exchange_generation();
            }
            let mut planner = Planner::new(child_ctx.clone());
            let extras = planner.parse_sql(&sql)?;
            let query_plan = planner.plan_stmt(&extras.statement, false).await?;
            let interpreter = InterpreterFactory::get(child_ctx.clone(), &query_plan).await?;
            let stream = interpreter
                .execute_with_hooks(child_ctx, QueryFinishHooks::nested_with_hooks())
                .await?;
            let blocks = stream.try_collect::<Vec<_>>().await?;

            for (col_idx, spec) in chunk.iter().enumerate() {
                let mut ndv = 0u64;
                for block in &blocks {
                    if block.is_empty() || col_idx >= block.num_columns() {
                        continue;
                    }
                    let col = block.columns()[col_idx].to_column();
                    if let Some(scalar) = col.index(0) {
                        ndv = match scalar {
                            ScalarRef::Number(NumberScalar::UInt64(v)) => v,
                            ScalarRef::Number(NumberScalar::Int64(v)) => {
                                u64::try_from(v).unwrap_or(0)
                            }
                            ScalarRef::Number(NumberScalar::UInt32(v)) => u64::from(v),
                            ScalarRef::Number(NumberScalar::Int32(v)) => {
                                u64::try_from(v).unwrap_or(0)
                            }
                            _ => 0,
                        };
                        break;
                    }
                }
                column_ndvs.push((spec.field_id, ndv));
            }
        }

        iceberg_table
            .commit_analyzed_column_ndvs(snapshot_id, column_ndvs)
            .await?;
        let _ = self.ctx.evict_table_from_cache(
            &self.plan.catalog,
            &self.plan.database,
            &self.plan.table,
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl Interpreter for AnalyzeTableInterpreter {
    fn name(&self) -> &str {
        "AnalyzeTableInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let plan = &self.plan;
            let table = self
                .ctx
                .get_table(&plan.catalog, &plan.database, &plan.table)
                .await?;

            // check mutability
            table.check_mutable()?;

            if let Ok(iceberg_table) = IcebergTable::try_from_table(table.as_ref()) {
                self.execute_iceberg_analyze(iceberg_table).await?;
                return Ok(PipelineBuildResult::create());
            }

            // Only fuse table can apply analyze
            let table = match FuseTable::try_from_table(table.as_ref()) {
                Ok(t) => t,
                Err(_) => return Ok(PipelineBuildResult::create()),
            };

            let Some(snapshot) = table
                .read_table_snapshot_with_policy(self.ctx.cache_policy())
                .await?
            else {
                return Ok(PipelineBuildResult::create());
            };

            let mut build_res = PipelineBuildResult::create();
            let table_options = table.get_table_info().options();
            // After profiling, computing histogram is heavy and the bottleneck is window function(90%).
            // It's possible to OOM if the table is too large and spilling isn't enabled.
            //
            // `enable_analyze_histogram` controls the default behavior. An explicit
            // statement-level `WITH HISTOGRAM` clause or a table-level histogram policy
            // opts in for this analyze job regardless of the default setting.
            let histogram_algorithm = AnalyzeHistogramAlgorithm::from_policy(
                &self.ctx.get_settings(),
                plan.histogram_algorithm.as_deref(),
                table_options,
            )?;
            let mut histogram_info = AnalyzeHistogramInfo::None;
            let quote = self
                .ctx
                .get_settings()
                .get_sql_dialect()?
                .default_ident_quote();
            let collect_histogram = plan.histogram_requested
                || has_table_histogram_policy(table_options)
                || self.ctx.get_settings().get_enable_analyze_histogram()?;
            let mut options = AnalyzeOptions::from_table_options(table_options)?;
            if collect_histogram {
                if self.plan.no_scan {
                    return Err(ErrorCode::BadArguments(
                        "ANALYZE TABLE NOSCAN cannot be used with histogram collection because histogram collection must scan table data",
                    ));
                }
                match histogram_algorithm {
                    AnalyzeHistogramAlgorithm::Window => {
                        let mut histogram_info_receivers = HashMap::new();
                        let histogram_sqls = table
                    .schema()
                    .fields()
                    .iter()
                    .filter(|f| RangeIndex::supported_type(&f.data_type().into()))
                    .map(|f| {
                        let col_name = format!("{quote}{}{quote}", f.name);
                        (
                            format!(
                                "SELECT quantile, \
                                    COUNT(DISTINCT {col_name}) AS ndv, \
                                    MAX({col_name}) AS max_value, \
                                    MIN({col_name}) AS min_value, \
                                    COUNT() as count \
                                FROM ( \
                                    SELECT {col_name}, NTILE({}) OVER (ORDER BY {col_name}) AS quantile \
                                    FROM {}.{} WHERE {col_name} IS DISTINCT FROM NULL \
                                ) \
                                GROUP BY quantile ORDER BY quantile",
                                DEFAULT_HISTOGRAM_BUCKETS, plan.database, plan.table,
                            ),
                            f.column_id(),
                        )
                    })
                    .collect::<Vec<_>>();
                        for (sql, col_id) in histogram_sqls.into_iter() {
                            info!("Analyze histogram via sql: {sql}");
                            let (histogram_plan, bind_context) = self.plan_sql(sql, true).await?;
                            let mut histogram_build_res = build_query_pipeline(
                                &QueryContext::create_from(self.ctx.as_ref()),
                                &bind_context.columns,
                                &histogram_plan,
                                false,
                            )
                            .await?;
                            let (tx, rx) = async_channel::unbounded();
                            histogram_build_res.main_pipeline.add_sink(|input_port| {
                                Ok(ProcessorPtr::create(HistogramInfoSink::create(
                                    Some(tx.clone()),
                                    input_port,
                                )))
                            })?;

                            build_res
                                .sources_pipelines
                                .push(histogram_build_res.main_pipeline.finalize(None));
                            build_res
                                .sources_pipelines
                                .extend(histogram_build_res.sources_pipelines);
                            histogram_info_receivers.insert(col_id, rx);
                        }
                        histogram_info = AnalyzeHistogramInfo::Window(histogram_info_receivers);
                    }
                    AnalyzeHistogramAlgorithm::KllFast => {
                        histogram_info = AnalyzeHistogramInfo::KllFast {
                            relative_error: analyze_histogram_kll_relative_error(
                                &self.ctx.get_settings(),
                                plan.histogram_kll_relative_error,
                                table_options,
                            )?,
                        };
                    }
                    AnalyzeHistogramAlgorithm::KllFull => {
                        histogram_info = AnalyzeHistogramInfo::KllFull {
                            relative_error: analyze_histogram_kll_relative_error(
                                &self.ctx.get_settings(),
                                plan.histogram_kll_relative_error,
                                table_options,
                            )?,
                        };
                    }
                }
            }
            if self.plan.no_scan {
                if options.frequency.is_some() {
                    return Err(ErrorCode::BadArguments(
                        "ANALYZE TABLE NOSCAN cannot be used with frequency statistics collection because frequency statistics collection must scan table data",
                    ));
                }
                options = options.no_scan();
            }
            options = options.with_histogram(histogram_info);
            table.do_analyze(
                self.ctx.clone(),
                snapshot,
                &mut build_res.main_pipeline,
                options,
            )?;
            Ok(build_res)
        })
    }
}
