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

use databend_common_ast::ast::ExplainKind;
use databend_common_ast::ast::FormatTreeNode;
use databend_common_base::runtime::profile::ProfileDesc;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_base::runtime::profile::get_statistics_desc;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FromData;
use databend_common_expression::types::StringType;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::PlanProfile;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnSet;
use databend_common_sql::FormatOptions;
use databend_common_sql::MetadataRef;
use databend_common_sql::binder::ExplainConfig;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::optimizer::ir::PlannedQuery;
use databend_common_sql::optimizer::ir::StatContext;
use databend_common_sql::plans::Mutation;
use databend_common_storages_basic::ResultCacheReader;
use databend_common_storages_fuse::FuseLazyPartInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_users::UserApiProvider;
use serde::Serialize;
use serde_json;

use super::InsertMultiTableInterpreter;
use super::InterpreterFactory;
use crate::interpreters::Interpreter;
use crate::interpreters::OptimizeCompactBlockInterpreter;
use crate::interpreters::OptimizeCompactSegmentInterpreter;
use crate::interpreters::QueryFinishHooks;
use crate::interpreters::ReclusterTableInterpreter;
use crate::interpreters::RefreshInterpreter;
use crate::interpreters::common::result_cache_key;
use crate::interpreters::interpreter_mutation::MutationInterpreter;
use crate::interpreters::interpreter_mutation::build_mutation_info;
use crate::interpreters::refresh::RefreshExplainPlan;
use crate::physical_plans::FormatContext;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::pipelines::executor::PipelinePullingExecutor;
use crate::schedulers::Fragmenter;
use crate::schedulers::QueryFragmentsActions;
use crate::schedulers::build_query_pipeline;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextQueryProfile;
use crate::sessions::TableContextRuntimeFilter;
use crate::sessions::TableContextSettings;
use crate::sql::plans::Plan;

pub struct ExplainInterpreter {
    ctx: Arc<QueryContext>,
    config: ExplainConfig,
    kind: ExplainKind,
    partial: bool,
    graphical: bool,
    plan: Plan,
}

#[derive(Serialize)]
pub struct GraphicalProfiles {
    query_id: String,
    profiles: Vec<PlanProfile>,
    statistics_desc: Arc<BTreeMap<ProfileStatisticsName, ProfileDesc>>,
}

#[async_trait::async_trait]
impl Interpreter for ExplainInterpreter {
    fn name(&self) -> &str {
        "ExplainInterpreterV2"
    }

    fn is_ddl(&self) -> bool {
        false
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let options = FormatOptions {
                verbose: self.config.verbose,
            };
            let blocks = match &self.kind {
                ExplainKind::Plan if self.config.logical => self.explain_plan(&self.plan)?,
                ExplainKind::Plan => match &self.plan {
                    Plan::Query {
                        s_expr,
                        metadata,
                        bind_context,
                        formatted_ast,
                        ..
                    } => {
                        self.explain_query(s_expr.planned()?, metadata, bind_context, formatted_ast)
                            .await?
                    }
                    Plan::Insert(insert_plan) => {
                        let stat_context = StatContext::new(
                            self.ctx.get_function_context()?,
                            &self.ctx.get_settings(),
                        );
                        insert_plan.explain(options, &stat_context).await?
                    }
                    Plan::Replace(replace_plan) => {
                        let stat_context = StatContext::new(
                            self.ctx.get_function_context()?,
                            &self.ctx.get_settings(),
                        );
                        replace_plan.explain(options, &stat_context).await?
                    }
                    Plan::CreateTable(plan) => match &plan.as_select {
                        Some(
                            deref!(Plan::Query {
                                s_expr,
                                metadata,
                                bind_context,
                                formatted_ast,
                                ..
                            }),
                        ) => {
                            let mut res =
                                vec![DataBlock::new_from_columns(vec![StringType::from_data(
                                    vec!["CreateTableAsSelect:", ""],
                                )])];
                            res.extend(
                                self.explain_query(
                                    s_expr.planned()?,
                                    metadata,
                                    bind_context,
                                    formatted_ast,
                                )
                                .await?,
                            );
                            vec![DataBlock::concat(&res)?]
                        }
                        _ => self.explain_plan(&self.plan)?,
                    },
                    Plan::InsertMultiTable(plan) => {
                        let physical_plan = InsertMultiTableInterpreter::try_create_static(
                            self.ctx.clone(),
                            *plan.clone(),
                        )?
                        .build_physical_plan(true)
                        .await?;
                        self.explain_physical_plan(&physical_plan, &plan.meta_data, &None)
                            .await?
                    }
                    Plan::DataMutation {
                        s_expr,
                        schema,
                        metadata,
                    } => {
                        let mutation: Mutation = s_expr.mutation()?.clone();
                        let interpreter = MutationInterpreter::try_create(
                            self.ctx.clone(),
                            s_expr.planned()?.clone(),
                            schema.clone(),
                            metadata.clone(),
                        )?;
                        let mut plan = interpreter.build_physical_plan(&mutation, true).await?;
                        self.inject_pruned_partitions_stats(&mut plan, metadata)
                            .await?;
                        self.explain_physical_plan(&plan, metadata, &None).await?
                    }
                    Plan::ReclusterTable(plan) => {
                        let interpreter = ReclusterTableInterpreter::try_create(
                            self.ctx.clone(),
                            (**plan).clone(),
                            false,
                        )?;
                        match interpreter.explain_physical_plan().await? {
                            Some((physical_plan, metadata)) => {
                                self.explain_physical_plan(&physical_plan, &metadata, &None)
                                    .await?
                            }
                            None => vec![DataBlock::new_from_columns(vec![StringType::from_data(
                                vec!["ReclusterNoOp"],
                            )])],
                        }
                    }
                    Plan::OptimizeCompactBlock { s_expr } => {
                        let interpreter = OptimizeCompactBlockInterpreter::try_create(
                            self.ctx.clone(),
                            (**s_expr).clone(),
                            LockTableOption::LockWithRetry,
                        )?;
                        match interpreter.explain_physical_plan().await? {
                            Some((physical_plan, metadata)) => {
                                self.explain_physical_plan(&physical_plan, &metadata, &None)
                                    .await?
                            }
                            None => vec![DataBlock::new_from_columns(vec![StringType::from_data(
                                vec!["CompactBlockNoOp"],
                            )])],
                        }
                    }
                    Plan::OptimizeCompactSegment(plan) => {
                        let interpreter = OptimizeCompactSegmentInterpreter::try_create(
                            self.ctx.clone(),
                            (**plan).clone(),
                        )?;
                        Self::format_tree_to_blocks(&interpreter.explain_tree().await?)?
                    }
                    Plan::Refresh(plan) => {
                        let interpreter =
                            RefreshInterpreter::try_create(self.ctx.clone(), (**plan).clone())?;
                        match interpreter.explain_plan().await? {
                            RefreshExplainPlan::Physical(physical_plan, metadata) => {
                                self.explain_physical_plan(&physical_plan, &metadata, &None)
                                    .await?
                            }
                            RefreshExplainPlan::Tree(tree) => Self::format_tree_to_blocks(&tree)?,
                        }
                    }
                    Plan::Optimize(plan) => {
                        let total = plan.stages.len();
                        let mut stage_nodes = Vec::with_capacity(total);
                        for (index, stage) in plan.stages.iter().enumerate() {
                            let (label, node) = self.explain_optimize_stage(stage).await?;
                            stage_nodes.push(FormatTreeNode::with_children(
                                format!("Stage {}/{total}: {label}", index + 1),
                                vec![node],
                            ));
                        }
                        let root = FormatTreeNode::with_children(
                            format!("OptimizeTable: {}.{}", plan.database, plan.table),
                            stage_nodes,
                        );
                        Self::format_tree_to_blocks(&root)?
                    }
                    _ => self.explain_plan(&self.plan)?,
                },

                ExplainKind::Join => match &self.plan {
                    Plan::Query {
                        s_expr,
                        metadata,
                        bind_context,
                        ..
                    } => {
                        let ctx = self.ctx.clone();
                        let mut builder = PhysicalPlanBuilder::new(metadata.clone(), ctx, true);
                        let plan = builder
                            .build_query(s_expr.planned()?, bind_context.column_set())
                            .await?;

                        let metadata = metadata.read();
                        let mut context = FormatContext {
                            profs: HashMap::new(),
                            metadata: &metadata,
                            scan_id_to_runtime_filters: HashMap::new(),
                            runtime_filter_reports: HashMap::new(),
                        };

                        let formatter = plan.formatter()?;
                        let format_node = formatter.format_join(&mut context)?;
                        let result = format_node.format_pretty()?;
                        let line_split_result: Vec<&str> = result.lines().collect();
                        let formatted_plan = StringType::from_data(line_split_result);
                        vec![DataBlock::new_from_columns(vec![formatted_plan])]
                    }
                    _ => Err(ErrorCode::Unimplemented(
                        "Unsupported EXPLAIN JOIN statement",
                    ))?,
                },

                ExplainKind::AnalyzePlan | ExplainKind::Graphical => match &self.plan {
                    Plan::Query {
                        s_expr,
                        metadata,
                        bind_context,
                        ignore_result,
                        ..
                    } => {
                        self.explain_analyze(
                            s_expr.planned()?.expr(),
                            metadata,
                            bind_context.column_set(),
                            None,
                            *ignore_result,
                        )
                        .await?
                    }
                    Plan::DataMutation { s_expr, .. } => {
                        let plan: Mutation = s_expr.mutation()?.clone();
                        let mutation_build_info =
                            build_mutation_info(self.ctx.clone(), &plan, true, None).await?;
                        self.explain_analyze(
                            s_expr.planned()?.child(0)?,
                            &plan.metadata,
                            *plan.required_columns.clone(),
                            Some(mutation_build_info),
                            true,
                        )
                        .await?
                    }
                    _ => Err(ErrorCode::Unimplemented(
                        "Unsupported EXPLAIN ANALYZE statement",
                    ))?,
                },

                ExplainKind::Pipeline => {
                    // todo:(JackTan25), we need to make all execute2() just do `build pipeline` work,
                    // don't take real actions. for now we fix #13657 like below.
                    let previous_query_lineage = self.ctx.get_query_lineage();
                    let mut pipeline = match &self.plan {
                        Plan::Query { .. } | Plan::DataMutation { .. } => {
                            let result = async {
                                let interpreter =
                                    InterpreterFactory::get(self.ctx.clone(), &self.plan).await?;
                                interpreter.execute2().await
                            }
                            .await;
                            self.ctx.attach_query_lineage(previous_query_lineage);
                            result?
                        }
                        _ => {
                            self.ctx.attach_query_lineage(previous_query_lineage);
                            PipelineBuildResult::create()
                        }
                    };

                    // The explain pipeline does not require executing on_init and on_finished.
                    let _ = pipeline.main_pipeline.take_on_init();
                    let _ = pipeline.main_pipeline.take_on_finished();

                    self.ctx
                        .get_exchange_manager()
                        .on_finished_query(&self.ctx.get_id(), None);

                    for pipeline in &mut pipeline.sources_pipelines {
                        let _ = pipeline.take_on_init();
                        let _ = pipeline.take_on_finished();
                    }

                    Self::format_pipeline(&pipeline)
                }

                ExplainKind::Fragments => match &self.plan {
                    Plan::Query {
                        s_expr,
                        metadata,
                        bind_context,
                        ..
                    } => {
                        self.explain_fragments(
                            s_expr.planned()?.clone(),
                            metadata.clone(),
                            bind_context.column_set(),
                        )
                        .await?
                    }
                    Plan::DataMutation { s_expr, schema, .. } => {
                        self.explain_merge_fragments(s_expr.planned()?.clone(), schema.clone())
                            .await?
                    }
                    Plan::InsertMultiTable(plan) => {
                        let physical_plan = InsertMultiTableInterpreter::try_create_static(
                            self.ctx.clone(),
                            *plan.clone(),
                        )?
                        .build_physical_plan(true)
                        .await?;
                        self.explain_physical_fragments(physical_plan, plan.meta_data.clone())
                            .await?
                    }
                    Plan::ReclusterTable(plan) => {
                        let interpreter = ReclusterTableInterpreter::try_create(
                            self.ctx.clone(),
                            (**plan).clone(),
                            false,
                        )?;
                        match interpreter.explain_physical_plan().await? {
                            Some((physical_plan, metadata)) => {
                                self.explain_physical_fragments(physical_plan, metadata)
                                    .await?
                            }
                            None => vec![DataBlock::new_from_columns(vec![StringType::from_data(
                                vec!["ReclusterNoOp"],
                            )])],
                        }
                    }
                    Plan::OptimizeCompactBlock { s_expr } => {
                        let interpreter = OptimizeCompactBlockInterpreter::try_create(
                            self.ctx.clone(),
                            (**s_expr).clone(),
                            LockTableOption::LockWithRetry,
                        )?;
                        match interpreter.explain_physical_plan().await? {
                            Some((physical_plan, metadata)) => {
                                self.explain_physical_fragments(physical_plan, metadata)
                                    .await?
                            }
                            None => vec![DataBlock::new_from_columns(vec![StringType::from_data(
                                vec!["CompactBlockNoOp"],
                            )])],
                        }
                    }
                    Plan::Refresh(plan) => {
                        let interpreter =
                            RefreshInterpreter::try_create(self.ctx.clone(), (**plan).clone())?;
                        match interpreter.explain_plan().await? {
                            RefreshExplainPlan::Physical(physical_plan, metadata) => {
                                self.explain_physical_fragments(physical_plan, metadata)
                                    .await?
                            }
                            RefreshExplainPlan::Tree(tree) => Self::format_tree_to_blocks(&tree)?,
                        }
                    }
                    _ => {
                        return Err(ErrorCode::Unimplemented("Unsupported EXPLAIN statement"));
                    }
                },

                ExplainKind::Graph => {
                    return Err(ErrorCode::Unimplemented(
                        "ExplainKind graph is unimplemented",
                    ));
                }

                ExplainKind::Ast(display_string)
                | ExplainKind::Syntax(display_string)
                | ExplainKind::Memo(display_string) => {
                    let line_split_result: Vec<&str> = display_string.lines().collect();
                    let column = StringType::from_data(line_split_result);
                    vec![DataBlock::new_from_columns(vec![column])]
                }

                ExplainKind::Raw
                | ExplainKind::Optimized
                | ExplainKind::Decorrelated
                | ExplainKind::Perf { .. } => {
                    unreachable!()
                }
            };

            PipelineBuildResult::from_blocks(blocks)
        })
    }
}

impl ExplainInterpreter {
    pub fn try_create(
        ctx: Arc<QueryContext>,
        plan: Plan,
        kind: ExplainKind,
        config: ExplainConfig,
        partial: bool,
        graphical: bool,
    ) -> Result<Self> {
        Ok(ExplainInterpreter {
            ctx,
            plan,
            kind,
            config,
            partial,
            graphical,
        })
    }

    pub fn explain_plan(&self, plan: &Plan) -> Result<Vec<DataBlock>> {
        let options = FormatOptions {
            verbose: self.config.verbose,
        };
        let stat_context =
            StatContext::new(self.ctx.get_function_context()?, &self.ctx.get_settings());
        let result = plan.format_indent(options, &stat_context)?;
        let line_split_result: Vec<&str> = result.lines().collect();
        let formatted_plan = StringType::from_data(line_split_result);
        Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])])
    }

    pub async fn explain_physical_plan(
        &self,
        plan: &PhysicalPlan,
        metadata: &MetadataRef,
        formatted_ast: &Option<String>,
    ) -> Result<Vec<DataBlock>> {
        if self.ctx.get_settings().get_enable_query_result_cache()?
            && self.ctx.result_cache_state().cacheable()
            && formatted_ast.is_some()
        {
            let key = result_cache_key(self.ctx.as_ref(), formatted_ast.as_ref().unwrap())?;
            let kv_store = UserApiProvider::instance().get_meta_store_client();
            let cache_reader = ResultCacheReader::create(
                self.ctx.clone(),
                &key,
                formatted_ast.as_ref().unwrap(),
                kv_store.clone(),
                self.ctx
                    .get_settings()
                    .get_query_result_cache_allow_inconsistent()?,
            );
            if let Some(v) = cache_reader.check_cache().await? {
                // Construct a format tree for result cache reading
                let children = vec![
                    FormatTreeNode::new(format!("SQL: {}", v.sql)),
                    FormatTreeNode::new(format!("Number of rows: {}", v.num_rows)),
                    FormatTreeNode::new(format!("Result size: {}", v.result_size)),
                ];

                let format_tree =
                    FormatTreeNode::with_children("ReadQueryResultCache".to_string(), children);

                let result = format_tree.format_pretty()?;
                let line_split_result: Vec<&str> = result.lines().collect();
                let formatted_plan = StringType::from_data(line_split_result);
                return Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])]);
            }
        }

        let metadata = metadata.read();
        let result = plan
            .format(&metadata, Default::default())?
            .format_pretty()?;
        let line_split_result: Vec<&str> = result.lines().collect();
        let formatted_plan = StringType::from_data(line_split_result);
        Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])])
    }

    fn format_tree_to_blocks(tree: &FormatTreeNode<String>) -> Result<Vec<DataBlock>> {
        let result = tree.format_pretty()?;
        let line_split_result: Vec<&str> = result.lines().collect();
        let formatted_plan = StringType::from_data(line_split_result);
        Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])])
    }

    fn explain_optimize_stage<'a>(
        &'a self,
        stage: &'a Plan,
    ) -> futures::future::BoxFuture<'a, Result<(&'static str, FormatTreeNode<String>)>> {
        Box::pin(async move {
            match stage {
                Plan::OptimizeCompactBlock { s_expr } => {
                    let interpreter = OptimizeCompactBlockInterpreter::try_create(
                        self.ctx.clone(),
                        (**s_expr).clone(),
                        LockTableOption::LockWithRetry,
                    )?;
                    let node = match interpreter.explain_physical_plan().await? {
                        Some((physical_plan, metadata)) => {
                            let metadata = metadata.read();
                            physical_plan.format(&metadata, Default::default())?
                        }
                        None => FormatTreeNode::new("CompactBlockNoOp".to_string()),
                    };
                    Ok(("COMPACT", node))
                }
                Plan::OptimizeCompactSegment(plan) => {
                    let interpreter = OptimizeCompactSegmentInterpreter::try_create(
                        self.ctx.clone(),
                        (**plan).clone(),
                    )?;
                    Ok(("COMPACT SEGMENT", interpreter.explain_tree().await?))
                }
                Plan::ReclusterTable(plan) => {
                    let interpreter = ReclusterTableInterpreter::try_create(
                        self.ctx.clone(),
                        (**plan).clone(),
                        false,
                    )?;
                    let node = match interpreter.explain_physical_plan().await? {
                        Some((physical_plan, metadata)) => {
                            let metadata = metadata.read();
                            physical_plan.format(&metadata, Default::default())?
                        }
                        None => FormatTreeNode::new("ReclusterNoOp".to_string()),
                    };
                    Ok(("RECLUSTER", node))
                }
                Plan::Refresh(plan) => {
                    let interpreter =
                        RefreshInterpreter::try_create(self.ctx.clone(), (**plan).clone())?;
                    let node = match interpreter.explain_plan().await? {
                        RefreshExplainPlan::Physical(physical_plan, metadata) => {
                            let metadata = metadata.read();
                            physical_plan.format(&metadata, Default::default())?
                        }
                        RefreshExplainPlan::Tree(tree) => tree,
                    };
                    Ok(("REFRESH", node))
                }
                _ => Err(ErrorCode::Internal(format!(
                    "OPTIMIZE has no stage for the plan {stage:?}"
                ))),
            }
        })
    }

    fn format_pipeline(build_res: &PipelineBuildResult) -> Vec<DataBlock> {
        let mut blocks = Vec::with_capacity(1 + build_res.sources_pipelines.len());
        // Format root pipeline
        let line_split_result = format!("{}", build_res.main_pipeline.display_indent())
            .lines()
            .map(|l| l.to_string())
            .collect::<Vec<_>>();
        let column = StringType::from_data(line_split_result);
        blocks.push(DataBlock::new_from_columns(vec![column]));
        // Format child pipelines
        for pipeline in build_res.sources_pipelines.iter() {
            let line_split_result = format!("\n{}", pipeline.display_indent())
                .lines()
                .map(|l| l.to_string())
                .collect::<Vec<_>>();
            let column = StringType::from_data(line_split_result);
            blocks.push(DataBlock::new_from_columns(vec![column]));
        }
        blocks
    }

    #[async_backtrace::framed]
    async fn explain_fragments(
        &self,
        query: PlannedQuery,
        metadata: MetadataRef,
        required: ColumnSet,
    ) -> Result<Vec<DataBlock>> {
        let ctx = self.ctx.clone();
        let plan = PhysicalPlanBuilder::new(metadata.clone(), self.ctx.clone(), true)
            .build_query(&query, required)
            .await?;

        let fragments = Fragmenter::try_create(ctx.clone())?.build_fragment(&plan)?;

        self.format_fragments(ctx, fragments, metadata)
    }

    async fn explain_physical_fragments(
        &self,
        plan: PhysicalPlan,
        metadata: MetadataRef,
    ) -> Result<Vec<DataBlock>> {
        let ctx = self.ctx.clone();
        let fragments = Fragmenter::try_create(ctx.clone())?.build_fragment(&plan)?;

        self.format_fragments(ctx, fragments, metadata)
    }

    fn format_fragments(
        &self,
        ctx: Arc<QueryContext>,
        fragments: Vec<crate::schedulers::PlanFragment>,
        metadata: MetadataRef,
    ) -> Result<Vec<DataBlock>> {
        let mut fragments_actions = QueryFragmentsActions::create(ctx.clone());

        for fragment in fragments {
            fragment.get_actions(ctx.clone(), &mut fragments_actions)?;
        }

        let display_string = fragments_actions.display_indent(&metadata).to_string();
        let line_split_result = display_string.lines().collect::<Vec<_>>();
        let formatted_plan = StringType::from_data(line_split_result);
        Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])])
    }

    fn graphical_profiles_to_datablocks(profiles: GraphicalProfiles) -> Vec<DataBlock> {
        let json_string = serde_json::to_string(&profiles)
            .unwrap_or_else(|_| "Failed to format profiles".to_string());
        let formatted_block = StringType::from_data(vec![json_string]);
        vec![DataBlock::new_from_columns(vec![formatted_block])]
    }

    #[async_backtrace::framed]
    async fn explain_analyze_graphical(
        &self,
        s_expr: &PExpr,
        metadata: &MetadataRef,
        required: ColumnSet,
        ignore_result: bool,
    ) -> Result<GraphicalProfiles> {
        let query_ctx = self.ctx.clone();

        let mut builder = PhysicalPlanBuilder::new(metadata.clone(), self.ctx.clone(), true);
        let plan = builder.build(s_expr, required).await?;
        let build_res = build_query_pipeline(&self.ctx, &[], &plan, ignore_result).await?;

        // Drain the data
        let query_profiles = self.execute_and_get_profiles(build_res).await?;

        Ok(GraphicalProfiles {
            query_id: query_ctx.get_id(),
            profiles: query_profiles.values().cloned().collect(),
            statistics_desc: get_statistics_desc(),
        })
    }
    #[async_backtrace::framed]
    async fn explain_analyze(
        &self,
        s_expr: &PExpr,
        metadata: &MetadataRef,
        required: ColumnSet,
        mutation_build_info: Option<MutationBuildInfo>,
        ignore_result: bool,
    ) -> Result<Vec<DataBlock>> {
        let mut builder = PhysicalPlanBuilder::new(metadata.clone(), self.ctx.clone(), true);
        if let Some(build_info) = mutation_build_info {
            builder.set_mutation_build_info(build_info);
        }
        let mut plan = builder.build(s_expr, required).await?;
        let build_res = build_query_pipeline(&self.ctx, &[], &plan, ignore_result).await?;

        // Drain the data
        let query_profiles = self.execute_and_get_profiles(build_res).await?;

        let mut pruned_partitions_stats = self.ctx.get_pruned_partitions_stats();
        if !pruned_partitions_stats.is_empty() {
            plan.set_pruning_stats(&mut pruned_partitions_stats);
        }

        let runtime_filter_reports = self.ctx.runtime_filter_reports();

        let result = match self.partial {
            true => {
                let metadata = metadata.read();
                let mut context = FormatContext {
                    profs: query_profiles.clone(),
                    metadata: &metadata,
                    scan_id_to_runtime_filters: HashMap::new(),
                    runtime_filter_reports,
                };

                let formatter = plan.formatter()?;
                let format_node = formatter.partial_format(&mut context)?;
                format_node.format_pretty()?
            }
            false => {
                let metadata = metadata.read();
                let mut context = FormatContext {
                    profs: query_profiles.clone(),
                    metadata: &metadata,
                    scan_id_to_runtime_filters: HashMap::new(),
                    runtime_filter_reports,
                };
                let formatter = plan.formatter()?;
                let format_node = formatter.dispatch(&mut context)?;
                format_node.format_pretty()?
            }
        };

        let line_split_result: Vec<&str> = result.lines().collect();
        let formatted_plan = StringType::from_data(line_split_result);
        if self.graphical {
            let profiles = GraphicalProfiles {
                query_id: self.ctx.clone().get_id(),
                profiles: query_profiles.values().cloned().collect(),
                statistics_desc: get_statistics_desc(),
            };
            return Ok(Self::graphical_profiles_to_datablocks(profiles));
        }
        Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])])
    }

    async fn execute_and_get_profiles(
        &self,
        mut build_res: PipelineBuildResult,
    ) -> Result<HashMap<u32, PlanProfile>> {
        let settings = self.ctx.get_settings();
        build_res.set_max_threads(settings.get_max_threads()? as usize);
        let settings = ExecutorSettings::try_create(self.ctx.clone())?;
        let ctx = self.ctx.clone();
        build_res.main_pipeline.set_on_finished(always_callback(
            QueryFinishHooks::nested_with_hooks().into_callback(ctx.clone()),
        ));
        match build_res.main_pipeline.is_complete_pipeline()? {
            true => {
                let mut pipelines = build_res.sources_pipelines;
                pipelines.push(build_res.main_pipeline);

                let executor = PipelineCompleteExecutor::from_pipelines(pipelines, settings)?;
                executor.execute().await?;
            }
            false => {
                let mut executor = PipelinePullingExecutor::from_pipelines(build_res, settings)?;
                executor.start();
                while (executor.pull_data().await?).is_some() {}
            }
        }
        Ok(self
            .ctx
            .get_query_profiles()
            .into_iter()
            .filter(|x| x.id.is_some())
            .map(|x| (x.id.unwrap(), x))
            .collect::<HashMap<_, _>>())
    }

    async fn explain_query(
        &self,
        query: &PlannedQuery,
        metadata: &MetadataRef,
        bind_context: &BindContext,
        formatted_ast: &Option<String>,
    ) -> Result<Vec<DataBlock>> {
        let ctx = self.ctx.clone();
        // If `formatted_ast` is Some, it means we may use query result cache.
        // If we use result cache for this query,
        // we should not use `dry_run` mode to build the physical plan.
        // It's because we need to get the same partitions as the original selecting plan.
        let mut builder = PhysicalPlanBuilder::new(metadata.clone(), ctx, formatted_ast.is_none());
        let mut plan = builder
            .build_query(query, bind_context.column_set())
            .await?;
        self.inject_pruned_partitions_stats(&mut plan, metadata)
            .await?;
        self.explain_physical_plan(&plan, metadata, formatted_ast)
            .await
    }

    async fn explain_merge_fragments(
        &self,
        s_expr: PExpr,
        schema: DataSchemaRef,
    ) -> Result<Vec<DataBlock>> {
        let mutation: Mutation = s_expr.plan().clone().try_into()?;
        let interpreter = MutationInterpreter::try_create(
            self.ctx.clone(),
            s_expr,
            schema,
            mutation.metadata.clone(),
        )?;
        let plan = interpreter.build_physical_plan(&mutation, true).await?;
        let fragments = Fragmenter::try_create(self.ctx.clone())?.build_fragment(&plan)?;

        let mut fragments_actions = QueryFragmentsActions::create(self.ctx.clone());

        for fragment in fragments {
            fragment.get_actions(self.ctx.clone(), &mut fragments_actions)?;
        }

        let display_string = fragments_actions
            .display_indent(&mutation.metadata)
            .to_string();

        let line_split_result = display_string.lines().collect::<Vec<_>>();
        let formatted_plan = StringType::from_data(line_split_result);
        Ok(vec![DataBlock::new_from_columns(vec![formatted_plan])])
    }

    async fn inject_pruned_partitions_stats(
        &self,
        plan: &mut PhysicalPlan,
        metadata: &MetadataRef,
    ) -> Result<()> {
        let mut sources = vec![];
        plan.get_all_data_source(&mut sources);
        let mut pipelines = vec![];
        let max_threads = self.ctx.get_settings().get_max_threads()? as usize;
        for (id, source) in sources {
            if let Some(mut pipeline) = self.build_prune_pipeline(metadata, &source, id)? {
                pipeline.set_max_threads(max_threads);
                pipelines.push(pipeline);
            }
        }
        // if get partitions from the cache, we don't need to build pruning pipelines
        if !pipelines.is_empty() {
            let settings = ExecutorSettings::try_create(self.ctx.clone())?;
            let executor = PipelineCompleteExecutor::from_pipelines(pipelines, settings)?;
            self.ctx.set_executor(executor.get_inner())?;
            executor.execute().await?;
        }
        let mut stat = self.ctx.get_pruned_partitions_stats();
        if stat.is_empty() {
            return Ok(());
        }
        plan.set_pruning_stats(&mut stat);
        Ok(())
    }

    fn build_prune_pipeline(
        &self,
        metadata: &MetadataRef,
        source: &DataSourcePlan,
        plan_id: u32,
    ) -> Result<Option<Pipeline>> {
        let partitions = source.parts.partitions.first();
        if partitions.is_none_or(|part| part.as_any().downcast_ref::<FuseLazyPartInfo>().is_none())
        {
            return Ok(None);
        }
        let meta = metadata.read();
        let table_entry = meta.table(source.table_index);
        if let Some(fuse_table) = table_entry.table().as_any().downcast_ref::<FuseTable>() {
            let mut dummy_pipeline = Pipeline::create();
            let prune_pipeline = fuse_table.do_build_prune_pipeline(
                self.ctx.clone(),
                source,
                &mut dummy_pipeline,
                plan_id,
            )?;
            // For `explain` it doesn't need to receive pruned result,
            // if we drop the receiver, the sender will receive an error instead of
            // block to wait for capacity.
            let _ = fuse_table.pruned_result_receiver.lock().take();
            return Ok(prune_pipeline);
        }
        Ok(None)
    }
}
