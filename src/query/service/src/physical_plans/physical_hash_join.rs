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

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::RemoteExpr;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::ColumnSet;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::optimizer::ir::Distribution;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::optimizer::ir::RelExpr;
use databend_common_sql::plans::Join;
use databend_common_sql::plans::JoinType;
use tokio::sync::Barrier;

use super::PhysicalPlanCast;
use super::runtime_filter::PhysicalRuntimeFilters;
use crate::physical_plans::AttachBroadcastRowId;
use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::HashJoinFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::physical_plans::runtime_filter::build_runtime_filter;
use crate::pipelines::HashJoinStateRef;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::HashJoinBuildState;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::HashJoinState;
use crate::pipelines::processors::transforms::BroadcastRightSyncDesc;
use crate::pipelines::processors::transforms::HashJoinFactory;
use crate::pipelines::processors::transforms::HashJoinProbeState;
use crate::pipelines::processors::transforms::RuntimeFiltersDesc;
use crate::pipelines::processors::transforms::TransformHashJoin;
use crate::pipelines::processors::transforms::TransformHashJoinBuild;
use crate::pipelines::processors::transforms::TransformHashJoinProbe;
use crate::pipelines::processors::transforms::probes_all_pairs;
use crate::sessions::QueryContext;

// Type aliases to simplify complex return types
type JoinConditionsResult = (
    Vec<RemoteExpr>,
    Vec<RemoteExpr>,
    Vec<bool>,
    Vec<((usize, bool), usize)>,
);

type ProjectionsResult = (
    BTreeSet<usize>,
    BTreeSet<usize>,
    Option<(usize, HashMap<Symbol, usize>)>,
);

type MergedFieldsResult = (
    Vec<DataField>,
    Vec<DataField>,
    Vec<DataField>,
    Vec<(usize, (bool, bool))>,
);

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct HashJoin {
    pub meta: PhysicalPlanMeta,
    // After building the probe key and build key, we apply probe_projections to probe_datablock
    // and build_projections to build_datablock, which can help us reduce memory usage and calls
    // of expensive functions (take_compacted_indices and gather), after processing other_conditions,
    // we will use projections for final column elimination.
    pub projections: BTreeSet<usize>,
    pub probe_projections: BTreeSet<usize>,
    pub build_projections: BTreeSet<usize>,

    pub build: PhysicalPlan,
    pub probe: PhysicalPlan,
    pub build_keys: Vec<RemoteExpr>,
    pub probe_keys: Vec<RemoteExpr>,
    pub is_null_equal: Vec<bool>,
    pub non_equi_conditions: Vec<RemoteExpr>,
    pub join_type: JoinType,
    pub marker_index: Option<Symbol>,
    pub from_correlated_subquery: bool,
    // Use the column of probe side to construct build side column.
    // (probe index, (is probe column nullable, is build column nullable))
    pub probe_to_build: Vec<(usize, (bool, bool))>,
    pub output_schema: DataSchemaRef,

    // Only used for explain
    pub stat_info: Option<PlanStatsInfo>,

    // When left/right single join converted to inner join, record the original join type
    // and do some special processing during runtime.
    pub single_to_inner: Option<JoinType>,

    // Hash join build side cache information for ExpressionScan, which includes the cache index and
    // a HashMap for mapping the column indexes to the BlockEntry indexes in DataBlock.
    pub build_side_cache_info: Option<(usize, HashMap<Symbol, usize>)>,

    pub runtime_filter: PhysicalRuntimeFilters,
    pub broadcast_id: Option<u32>,
    #[serde(default)]
    pub broadcast_right_sync_id: Option<u32>,
    #[serde(default)]
    pub broadcast_row_id_offset: Option<usize>,
}

#[typetag::serde]
impl IPhysicalPlan for HashJoin {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    #[recursive::recursive]
    fn output_schema(&self) -> Result<DataSchemaRef> {
        Ok(self.output_schema.clone())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.probe).chain(std::iter::once(&self.build)))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.probe).chain(std::iter::once(&mut self.build)))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(HashJoinFormatter::create(self))
    }

    fn get_desc(&self) -> Result<String> {
        let mut conditions = self
            .build_keys
            .iter()
            .zip(self.probe_keys.iter())
            .map(|(l, r)| {
                format!(
                    "({} = {})",
                    l.as_expr(&BUILTIN_FUNCTIONS).sql_display(),
                    r.as_expr(&BUILTIN_FUNCTIONS).sql_display()
                )
            })
            .collect::<Vec<_>>();

        conditions.extend(
            self.non_equi_conditions
                .iter()
                .map(|x| x.as_expr(&BUILTIN_FUNCTIONS).sql_display()),
        );

        Ok(conditions.join(" AND "))
    }

    fn get_labels(&self) -> Result<HashMap<String, Vec<String>>> {
        let mut labels = HashMap::with_capacity(4);
        labels.insert(String::from("Join Type"), vec![self.join_type.to_string()]);

        if !self.build_keys.is_empty() {
            labels.insert(
                String::from("Join Build Side Keys"),
                self.build_keys
                    .iter()
                    .map(|x| x.as_expr(&BUILTIN_FUNCTIONS).sql_display())
                    .collect(),
            );
        }

        if !self.probe_keys.is_empty() {
            labels.insert(
                String::from("Join Probe Side Keys"),
                self.probe_keys
                    .iter()
                    .map(|x| x.as_expr(&BUILTIN_FUNCTIONS).sql_display())
                    .collect(),
            );
        }

        if !self.non_equi_conditions.is_empty() {
            labels.insert(
                String::from("Join Conditions"),
                self.non_equi_conditions
                    .iter()
                    .map(|x| x.as_expr(&BUILTIN_FUNCTIONS).sql_display())
                    .collect(),
            );
        }

        Ok(labels)
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 2);
        let probe_child = children.remove(0);
        let build_child = children.remove(0);

        PhysicalPlan::new(HashJoin {
            build: build_child,
            probe: probe_child,

            meta: self.meta.clone(),
            projections: self.projections.clone(),
            probe_projections: self.probe_projections.clone(),
            build_projections: self.build_projections.clone(),

            build_keys: self.build_keys.clone(),
            probe_keys: self.probe_keys.clone(),
            is_null_equal: self.is_null_equal.clone(),
            non_equi_conditions: self.non_equi_conditions.clone(),
            join_type: self.join_type,
            marker_index: self.marker_index,
            from_correlated_subquery: self.from_correlated_subquery,
            probe_to_build: self.probe_to_build.clone(),
            output_schema: self.output_schema.clone(),
            stat_info: self.stat_info.clone(),
            single_to_inner: self.single_to_inner,
            build_side_cache_info: self.build_side_cache_info.clone(),
            runtime_filter: self.runtime_filter.clone(),
            broadcast_id: self.broadcast_id,
            broadcast_right_sync_id: self.broadcast_right_sync_id,
            broadcast_row_id_offset: self.broadcast_row_id_offset,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if self.join_type.is_any_join() {
            return Err(ErrorCode::Unimplemented("ANY JOIN is not supported yet"));
        }

        let desc = Arc::new(HashJoinDesc::create(self)?);
        let experimental_new_join = builder.settings.get_enable_experimental_new_join()?;
        let (enable_optimization, _) = builder.merge_into_get_optimization_flag(self);

        // Joins without anything to hash stream all pairs on this executor.
        if desc.single_to_inner.is_none()
            && !desc.probes_all_pairs()
            && matches!(
                self.join_type,
                JoinType::Inner
                    | JoinType::Left
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::Right
                    | JoinType::RightSemi
                    | JoinType::RightAnti
            )
            && experimental_new_join
            && !enable_optimization
        {
            return self.build_new_join_pipeline(builder, desc);
        }

        // Create the join state with optimization flags
        let state = self.build_state(builder)?;

        if let Some((build_cache_index, _)) = &self.build_side_cache_info {
            builder.hash_join_states.insert(
                *build_cache_index,
                HashJoinStateRef::OldHashJoinState(state.clone()),
            );
        }

        // Build both phases of the Hash Join
        self.build_right(builder, state.clone())?;
        self.build_left(builder, state)?;

        // In the case of spilling, we need to share state among multiple threads
        // Quickly fetch all data from this round to quickly start the next round
        builder
            .main_pipeline
            .resize(builder.main_pipeline.output_len(), true)
    }
}

impl HashJoin {
    /// When the probe streams all pairs, a side without required columns
    /// contributes only its row count, which the build side keeps without
    /// retaining or spilling any block. Build it from that side. The
    /// zero-column side occupies no projected positions, so join conditions
    /// and the output keep the same column offsets.
    fn build_zero_column_side(&mut self) {
        // Build-side caches consume the build state of the side the planner chose.
        if !probes_all_pairs(
            self.join_type,
            !self.build_keys.is_empty(),
            self.single_to_inner,
        ) || !self.probe_projections.is_empty()
            || self.build_projections.is_empty()
            || self.build_side_cache_info.is_some()
        {
            return;
        }
        debug_assert!(self.build_keys.is_empty() && self.probe_to_build.is_empty());
        std::mem::swap(&mut self.probe, &mut self.build);
        std::mem::swap(&mut self.probe_projections, &mut self.build_projections);
    }

    fn build_state(&self, builder: &mut PipelineBuilder) -> Result<Arc<HashJoinState>> {
        let (enable_optimization, is_distributed) = builder.merge_into_get_optimization_flag(self);
        HashJoinState::try_create(
            builder.ctx.clone(),
            self.build.output_schema()?,
            &self.build_projections,
            HashJoinDesc::create(self)?,
            &self.probe_to_build,
            is_distributed,
            enable_optimization,
            self.build_side_cache_info.clone(),
        )
    }

    fn build_left(&self, builder: &mut PipelineBuilder, state: Arc<HashJoinState>) -> Result<()> {
        self.probe.build_pipeline(builder)?;

        let max_block_size = builder.settings.get_max_block_size()? as usize;
        let barrier = Barrier::new(builder.main_pipeline.output_len());
        let probe_state = Arc::new(HashJoinProbeState::create(
            builder.ctx.clone(),
            builder.func_ctx.clone(),
            state,
            &self.probe_projections,
            &self.build_projections,
            &self.probe_keys,
            self.probe.output_schema()?,
            &self.join_type,
            builder.main_pipeline.output_len(),
            barrier,
        )?);

        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(TransformHashJoinProbe::create(
                input,
                output,
                self.projections.clone(),
                probe_state.clone(),
                max_block_size,
                builder.func_ctx.clone(),
                &self.join_type,
                !self.non_equi_conditions.is_empty(),
            )?))
        })?;

        Ok(())
    }

    fn build_right(&self, builder: &mut PipelineBuilder, state: Arc<HashJoinState>) -> Result<()> {
        let right_builder = builder.create_sub_pipeline_builder();
        let mut build_res = right_builder.finalize(&self.build)?;

        assert!(build_res.main_pipeline.is_pulling_pipeline()?);
        let output_len = build_res.main_pipeline.output_len();
        let build_state = HashJoinBuildState::try_create(
            builder.ctx.clone(),
            builder.func_ctx.clone(),
            &self.build_keys,
            &self.build_projections,
            state,
            output_len,
            self.broadcast_id,
        )?;
        build_state.add_runtime_filter_ready()?;

        let create_sink_processor = |input| {
            Ok(ProcessorPtr::create(TransformHashJoinBuild::try_create(
                input,
                build_state.clone(),
            )?))
        };

        build_res.main_pipeline.add_sink(create_sink_processor)?;

        builder
            .pipelines
            .push(build_res.main_pipeline.finalize(None));
        builder.pipelines.extend(build_res.sources_pipelines);
        Ok(())
    }

    fn build_new_join_pipeline(
        &self,
        builder: &mut PipelineBuilder,
        desc: Arc<HashJoinDesc>,
    ) -> Result<()> {
        let factory = self.join_factory(builder, desc.clone())?;

        // States shared by all join processors at spill level 0.
        let level_states = factory.create_level_states(0)?;

        // We must build the runtime filter before constructing the child nodes,
        // as we will inject some runtime filter information into the context for the child nodes to use.
        let rf_desc = RuntimeFiltersDesc::create(&builder.ctx, self, desc, level_states.clone())?;

        // After common subexpression elimination is completed, we can delete this type of code.
        if let Some((build_cache_index, column_map)) = &self.build_side_cache_info {
            builder.hash_join_states.insert(
                *build_cache_index,
                HashJoinStateRef::NewHashJoinState(level_states.basic.clone(), column_map.clone()),
            );
        }

        let mut sub_query_ctx = QueryContext::create_from(&builder.ctx);
        std::mem::swap(&mut builder.ctx, &mut sub_query_ctx);
        self.build.build_pipeline(builder)?;
        std::mem::swap(&mut builder.ctx, &mut sub_query_ctx);
        let mut build_sinks = builder.main_pipeline.take_sinks();

        self.probe.build_pipeline(builder)?;

        // Aligning hash join build and probe parallelism
        let output_len = std::cmp::max(build_sinks.len(), builder.main_pipeline.output_len());
        builder.main_pipeline.resize(output_len, false)?;

        let probe_sinks = builder.main_pipeline.take_sinks();

        if output_len != build_sinks.len() {
            builder.main_pipeline.extend_sinks(build_sinks);
            builder.main_pipeline.resize(output_len, false)?;
            build_sinks = builder.main_pipeline.take_sinks();
        }

        debug_assert_eq!(build_sinks.len(), probe_sinks.len());

        let broadcast_right_sync = self.broadcast_right_sync_id.map(|sync_id| {
            (
                BroadcastRightSyncDesc::create(builder.ctx.clone(), sync_id, self.join_type),
                level_states.basic.clone(),
            )
        });

        let barrier = databend_common_base::base::Barrier::new(output_len);
        let stage_sync_barrier = Arc::new(barrier);
        let mut join_sinks = Vec::with_capacity(output_len * 2);
        let mut join_pipe_items = Vec::with_capacity(output_len);
        for (build_sink, probe_sink) in build_sinks.into_iter().zip(probe_sinks) {
            join_sinks.push(build_sink);
            join_sinks.push(probe_sink);

            let build_input = InputPort::create();
            let probe_input = InputPort::create();
            let joined_output = OutputPort::create();

            let hash_join = TransformHashJoin::create(
                build_input.clone(),
                probe_input.clone(),
                joined_output.clone(),
                factory.create_hash_join(self.join_type, level_states.clone())?,
                stage_sync_barrier.clone(),
                self.projections.clone(),
                rf_desc.clone(),
                broadcast_right_sync.clone(),
            )?;

            join_pipe_items.push(PipeItem::create(
                hash_join,
                vec![build_input, probe_input],
                vec![joined_output],
            ))
        }

        builder.main_pipeline.extend_sinks(join_sinks);
        let join_pipe = Pipe::create(output_len * 2, output_len, join_pipe_items);
        builder.main_pipeline.add_pipe(join_pipe);

        // In the case of spilling, we need to share state among multiple threads
        // Quickly fetch all data from this round to quickly start the next round
        builder
            .main_pipeline
            .resize(builder.main_pipeline.output_len(), true)
    }

    fn join_factory(
        &self,
        ctx: &PipelineBuilder,
        desc: Arc<HashJoinDesc>,
    ) -> Result<Arc<HashJoinFactory>> {
        let hash_key_types = self
            .build_keys
            .iter()
            .zip(&desc.is_null_equal)
            .map(|(expr, is_null_equal)| {
                let expr = expr.as_expr(&BUILTIN_FUNCTIONS);
                if *is_null_equal {
                    expr.data_type().clone()
                } else {
                    expr.data_type().remove_nullable()
                }
            })
            .collect::<Vec<_>>();

        Ok(HashJoinFactory::create(
            ctx.ctx.clone(),
            ctx.func_ctx.clone(),
            DataBlock::choose_hash_method_with_types(&hash_key_types)?,
            desc,
        ))
    }
}

impl PhysicalPlanBuilder {
    /// Builds the physical plans for both sides of the join, preserving
    /// left-child then right-child order.
    pub async fn build_join_sides(
        &mut self,
        s_expr: &PExpr,
        left_required: ColumnSet,
        right_required: ColumnSet,
    ) -> Result<(PhysicalPlan, PhysicalPlan)> {
        let left_side = self.build(s_expr.left_child(), left_required).await?;
        let right_side = self.build(s_expr.right_child(), right_required).await?;

        Ok((left_side, right_side))
    }

    /// Prepare column projections with retained columns
    fn prepare_column_projections(
        &self,
        required: &mut ColumnSet,
        others_required: &mut ColumnSet,
    ) -> (Vec<Symbol>, Vec<Symbol>) {
        {
            let metadata = self.metadata.read();
            let retained_columns = metadata.get_retained_column();
            required.extend(retained_columns);
            others_required.extend(retained_columns);
        }

        let column_projections = required.iter().copied().collect();
        let pre_column_projections = others_required.iter().copied().collect();
        (column_projections, pre_column_projections)
    }

    /// Prepares the schema for the build side of the join based on join type
    ///
    /// For LEFT, LEFT_SINGLE, and FULL joins, all columns from the build side
    /// need to be wrapped as nullable types since these join types may produce
    /// unmatched rows that require NULL values for build side columns.
    ///
    /// # Returns
    /// * `Result<DataSchemaRef>` - The prepared schema for the build side
    pub fn prepare_build_schema(
        &self,
        join_type: JoinType,
        build_side: &PhysicalPlan,
    ) -> Result<DataSchemaRef> {
        match join_type {
            JoinType::Left
            | JoinType::LeftAny
            | JoinType::LeftSingle
            | JoinType::LeftAsof
            | JoinType::FullAsof
            | JoinType::Full => {
                let build_schema = build_side.output_schema()?;
                // Wrap nullable type for columns in build side
                let build_schema = DataSchemaRefExt::create(
                    build_schema
                        .fields()
                        .iter()
                        .map(|field| {
                            DataField::new(field.name(), field.data_type().wrap_nullable())
                        })
                        .collect::<Vec<_>>(),
                );
                Ok(build_schema)
            }
            _ => build_side.output_schema(),
        }
    }

    /// Prepares the schema for the probe side of the join based on join type
    ///
    /// For RIGHT, RIGHT_SINGLE, and FULL joins, all columns from the probe side
    /// need to be wrapped as nullable types since these join types may produce
    /// unmatched rows that require NULL values for probe side columns.
    ///
    /// # Arguments
    /// * `join_type` - The type of join operation
    /// * `probe_side` - The physical plan for the probe side
    ///
    /// # Returns
    /// * `Result<DataSchemaRef>` - The prepared schema for the probe side
    pub fn prepare_probe_schema(
        &self,
        join_type: JoinType,
        probe_side: &PhysicalPlan,
    ) -> Result<DataSchemaRef> {
        match join_type {
            JoinType::Right
            | JoinType::RightSingle
            | JoinType::RightAsof
            | JoinType::FullAsof
            | JoinType::Full => {
                let probe_schema = probe_side.output_schema()?;
                // Wrap nullable type for columns in probe side
                let probe_schema = DataSchemaRefExt::create(
                    probe_schema
                        .fields()
                        .iter()
                        .map(|field| {
                            DataField::new(field.name(), field.data_type().wrap_nullable())
                        })
                        .collect::<Vec<_>>(),
                );
                Ok(probe_schema)
            }
            _ => probe_side.output_schema(),
        }
    }

    /// Checks if the build side is a broadcast join and unifies exchange key types
    ///
    /// # Arguments
    /// * `probe_side` - The probe side physical plan
    /// * `build_side` - The build side physical plan
    fn unify_keys(
        &self,
        probe_side: &mut PhysicalPlan,
        build_side: &mut PhysicalPlan,
    ) -> Result<()> {
        // Unify the data types of the left and right exchange keys
        let Some(probe_exchange) = Exchange::from_mut_physical_plan(probe_side) else {
            return Ok(());
        };

        let Some(build_exchange) = Exchange::from_mut_physical_plan(build_side) else {
            return Ok(());
        };

        let cast_rules = BUILTIN_FUNCTIONS.comparison_cast_rules();
        for (probe_key, build_key) in probe_exchange
            .keys
            .iter_mut()
            .zip(build_exchange.keys.iter_mut())
        {
            let probe_expr = probe_key.as_expr(&BUILTIN_FUNCTIONS);
            let build_expr = build_key.as_expr(&BUILTIN_FUNCTIONS);
            let common_ty = common_super_type(
                probe_expr.data_type().clone(),
                build_expr.data_type().clone(),
                cast_rules,
            )
            .ok_or_else(|| {
                ErrorCode::IllegalDataType(format!(
                    "Cannot find common type for probe key {:?} and build key {:?}",
                    probe_expr, build_expr
                ))
            })?;
            *probe_key = check_cast(
                probe_expr.span(),
                false,
                probe_expr,
                &common_ty,
                &BUILTIN_FUNCTIONS,
            )?
            .as_remote_expr();
            *build_key = check_cast(
                build_expr.span(),
                false,
                build_expr,
                &common_ty,
                &BUILTIN_FUNCTIONS,
            )?
            .as_remote_expr();
        }

        Ok(())
    }

    /// Handles inner join column optimization
    ///
    /// # Arguments
    /// * `left_condition` - Left join condition
    /// * `right_condition` - Right join condition
    /// * `probe_schema` - Probe schema
    /// * `build_schema` - Build schema
    /// * `column_projections` - Column projections
    /// * `probe_to_build_index` - Probe to build index mapping
    /// * `pre_column_projections` - Pre-column projections
    ///
    /// # Returns
    /// * `Result<()>` - Success or error
    fn handle_inner_join_column_optimization(
        &self,
        left_condition: &ScalarExpr,
        right_condition: &ScalarExpr,
        probe_schema: &DataSchemaRef,
        build_schema: &DataSchemaRef,
        column_projections: &[Symbol],
        probe_to_build_index: &mut Vec<((usize, bool), usize)>,
        pre_column_projections: &mut Vec<Symbol>,
    ) -> Result<()> {
        if let (ScalarExpr::BoundColumnRef(left), ScalarExpr::BoundColumnRef(right)) =
            (left_condition, right_condition)
        {
            // Equal keys can still expose different timezone offsets in the result.
            if left.column.data_type.contains_timestamp_tz()
                || right.column.data_type.contains_timestamp_tz()
            {
                return Ok(());
            }
            if column_projections.contains(&right.column.index) {
                if let (Ok(probe_index), Ok(build_index)) = (
                    probe_schema.index_of(&left.column.index.to_string()),
                    build_schema.index_of(&right.column.index.to_string()),
                ) {
                    if probe_schema
                        .field(probe_index)
                        .data_type()
                        .remove_nullable()
                        == build_schema
                            .field(build_index)
                            .data_type()
                            .remove_nullable()
                    {
                        probe_to_build_index.push(((probe_index, false), build_index));
                        if !pre_column_projections.contains(&left.column.index) {
                            pre_column_projections.push(left.column.index);
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Processes join equi-conditions
    ///
    /// # Arguments
    /// * `join` - Join operation
    /// * `probe_schema` - Probe schema
    /// * `build_schema` - Build schema
    /// * `column_projections` - Column projections
    /// * `pre_column_projections` - Pre-column projections
    ///
    /// # Returns
    /// * Tuple containing processed join conditions and related data
    fn process_equi_conditions(
        &self,
        join: &Join,
        probe_schema: &DataSchemaRef,
        build_schema: &DataSchemaRef,
        column_projections: &[Symbol],
        pre_column_projections: &mut Vec<Symbol>,
    ) -> Result<JoinConditionsResult> {
        let mut left_join_conditions = Vec::new();
        let mut right_join_conditions = Vec::new();
        let mut is_null_equal = Vec::new();
        let mut probe_to_build_index = Vec::new();

        let cast_rules = BUILTIN_FUNCTIONS.comparison_cast_rules();
        for condition in join.equi_conditions.iter() {
            let original_left_condition = &condition.left;
            let original_right_condition = &condition.right;
            let (left_condition, right_condition) = condition.canonical_keys();

            // Type check expressions
            let right_expr = right_condition.type_check_in(build_schema.as_ref())?;
            let left_expr = left_condition.type_check_in(probe_schema.as_ref())?;

            // Handle inner join column optimization
            if matches!(join.join_type, JoinType::Inner | JoinType::InnerAny) {
                self.handle_inner_join_column_optimization(
                    original_left_condition,
                    original_right_condition,
                    probe_schema,
                    build_schema,
                    column_projections,
                    &mut probe_to_build_index,
                    pre_column_projections,
                )?;
            }

            // Unify the data types of the left and right expressions
            let left_type = left_expr.data_type();
            let right_type = right_expr.data_type();
            let common_ty = common_super_type(left_type.clone(), right_type.clone(), cast_rules)
                .ok_or_else(|| {
                    ErrorCode::IllegalDataType(format!(
                        "Cannot find common type for {:?} and {:?}",
                        left_type, right_type
                    ))
                })?;

            let left_expr = check_cast(
                left_expr.span(),
                false,
                left_expr,
                &common_ty,
                &BUILTIN_FUNCTIONS,
            )?;

            let right_expr = check_cast(
                right_expr.span(),
                false,
                right_expr,
                &common_ty,
                &BUILTIN_FUNCTIONS,
            )?;

            // Fold constants
            let (left_expr, _) =
                ConstantFolder::fold(Cow::Owned(left_expr), &self.func_ctx, &BUILTIN_FUNCTIONS);
            let (right_expr, _) =
                ConstantFolder::fold(Cow::Owned(right_expr), &self.func_ctx, &BUILTIN_FUNCTIONS);

            // Add to result collections
            left_join_conditions.push(left_expr.as_remote_expr());
            right_join_conditions.push(right_expr.as_remote_expr());
            is_null_equal.push(condition.is_null_equal);
        }

        Ok((
            left_join_conditions,
            right_join_conditions,
            is_null_equal,
            probe_to_build_index,
        ))
    }

    /// Prepares cache columns and projections
    ///
    /// # Arguments
    /// * `join` - Join operation
    /// * `probe_schema` - Probe schema
    /// * `build_schema` - Build schema
    /// * `pre_column_projections` - Pre-column projections
    /// * `probe_to_build_index` - Probe to build index mapping
    ///
    /// # Returns
    /// * Tuple containing projections and cache info
    fn prepare_projections_and_cache(
        &self,
        join: &Join,
        probe_schema: &DataSchemaRef,
        build_schema: &DataSchemaRef,
        pre_column_projections: &[Symbol],
        probe_to_build_index: &mut Vec<((usize, bool), usize)>,
    ) -> Result<ProjectionsResult> {
        // Handle cache columns
        let mut cache_column_map = HashMap::new();
        let cached_column = if let Some(cache_info) = &join.build_side_cache_info {
            cache_info.columns.clone().into_iter().collect()
        } else {
            HashSet::new()
        };

        // Prepare projections
        let mut probe_projections = BTreeSet::new();
        let mut build_projections = BTreeSet::new();

        for column in pre_column_projections.iter() {
            if let Some((index, _)) = probe_schema.column_with_name(&column.to_string()) {
                probe_projections.insert(index);
            }
            if let Some((index, _)) = build_schema.column_with_name(&column.to_string()) {
                if cached_column.contains(column) {
                    cache_column_map.insert(*column, index);
                }
                build_projections.insert(index);
            }
        }

        // Prepare cache info
        let build_side_cache_info = if let Some(cache_info) = &join.build_side_cache_info {
            probe_to_build_index.clear();
            Some((cache_info.cache_idx, cache_column_map))
        } else {
            None
        };

        Ok((probe_projections, build_projections, build_side_cache_info))
    }

    /// Creates merged fields and handles field mapping
    ///
    /// # Arguments
    /// * `probe_schema` - Probe schema
    /// * `build_schema` - Build schema
    /// * `probe_projections` - Probe projections
    /// * `build_projections` - Build projections
    /// * `probe_to_build_index` - Probe to build index mapping
    ///
    /// # Returns
    /// * Tuple containing merged fields, probe fields, build fields, and probe to build mapping
    fn create_merged_fields(
        &self,
        probe_schema: &DataSchemaRef,
        build_schema: &DataSchemaRef,
        probe_projections: &BTreeSet<usize>,
        build_projections: &mut BTreeSet<usize>,
        probe_to_build_index: &mut [((usize, bool), usize)],
    ) -> Result<MergedFieldsResult> {
        let mut merged_fields =
            Vec::with_capacity(probe_projections.len() + build_projections.len());
        let mut probe_fields = Vec::with_capacity(probe_projections.len());
        let mut build_fields = Vec::with_capacity(build_projections.len());
        let mut probe_to_build = Vec::new();
        let mut tail_fields = Vec::new();

        // Process probe fields
        for (i, field) in probe_schema.fields().iter().enumerate() {
            if probe_projections.contains(&i) {
                for ((probe_index, updated), _) in probe_to_build_index.iter_mut() {
                    if probe_index == &i && !*updated {
                        *probe_index = probe_fields.len();
                        *updated = true;
                    }
                }
                probe_fields.push(field.clone());
                merged_fields.push(field.clone());
            }
        }

        // Process build fields
        for (i, field) in build_schema.fields().iter().enumerate() {
            if build_projections.contains(&i) {
                let mut is_tail = false;
                for ((probe_index, _), build_index) in probe_to_build_index.iter() {
                    if build_index == &i {
                        tail_fields.push(field.clone());
                        probe_to_build.push((
                            *probe_index,
                            (
                                probe_fields[*probe_index].data_type().is_nullable(),
                                field.data_type().is_nullable(),
                            ),
                        ));
                        build_projections.remove(&i);
                        is_tail = true;
                    }
                }
                if !is_tail {
                    build_fields.push(field.clone());
                    merged_fields.push(field.clone());
                }
            }
        }

        // Add tail fields
        build_fields.extend_from_slice(&tail_fields);
        merged_fields.extend(tail_fields);

        Ok((merged_fields, probe_fields, build_fields, probe_to_build))
    }

    /// Creates output schema based on join type
    ///
    /// # Arguments
    /// * `join` - Join operation
    /// * `probe_fields` - Probe fields
    /// * `build_fields` - Build fields
    /// * `column_projections` - Column projections
    ///
    /// # Returns
    /// * Tuple containing merged fields, output schema, and projections
    fn create_output_schema(
        &self,
        join: &Join,
        mut probe_fields: Vec<DataField>,
        build_fields: Vec<DataField>,
        column_projections: &[Symbol],
    ) -> Result<(Vec<DataField>, DataSchemaRef, BTreeSet<usize>)> {
        // Create merged fields based on join type
        let merged_fields = match join.join_type {
            JoinType::Cross
            | JoinType::Inner
            | JoinType::InnerAny
            | JoinType::Left
            | JoinType::LeftAny
            | JoinType::LeftSingle
            | JoinType::Right
            | JoinType::RightAny
            | JoinType::RightSingle
            | JoinType::Full => {
                probe_fields.extend(build_fields);
                probe_fields
            }
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi | JoinType::RightAnti => {
                let (result_fields, dropped_fields) = if join.join_type == JoinType::LeftSemi
                    || join.join_type == JoinType::LeftAnti
                {
                    (probe_fields, build_fields)
                } else {
                    (build_fields, probe_fields)
                };

                // Check for invalid column access in ANTI or SEMI joins
                for field in dropped_fields.iter() {
                    if result_fields.iter().all(|x| x.name() != field.name())
                        && let Ok(index) = field.name().parse::<Symbol>()
                        && column_projections.contains(&index)
                    {
                        let metadata = self.metadata.read();
                        let unexpected_column = metadata.column(index);
                        let unexpected_column_info =
                            if let Some(table_index) = unexpected_column.table_index() {
                                format!(
                                    "{:?}.{:?}",
                                    metadata.table(table_index).name(),
                                    unexpected_column.name()
                                )
                            } else {
                                unexpected_column.name()
                            };
                        return Err(ErrorCode::SemanticError(format!(
                            "cannot access the {} in ANTI or SEMI join",
                            unexpected_column_info
                        )));
                    }
                }
                result_fields
            }
            JoinType::LeftMark => {
                let name = if let Some(idx) = join.marker_index {
                    idx.to_string()
                } else {
                    "marker".to_string()
                };
                let mut result = build_fields;
                result.push(DataField::new(
                    name.as_str(),
                    DataType::Nullable(Box::new(DataType::Boolean)),
                ));
                result
            }
            JoinType::RightMark => {
                let name = if let Some(idx) = join.marker_index {
                    idx.to_string()
                } else {
                    "marker".to_string()
                };
                let mut result = probe_fields;
                result.push(DataField::new(
                    name.as_str(),
                    DataType::Nullable(Box::new(DataType::Boolean)),
                ));
                result
            }
            JoinType::Asof | JoinType::LeftAsof | JoinType::RightAsof | JoinType::FullAsof => {
                unreachable!(
                    "Invalid join type {} during building physical hash join.",
                    join.join_type
                )
            }
        };

        // Create projections and output schema
        let mut projections = BTreeSet::new();
        let projected_schema = DataSchema::new(merged_fields.clone());

        for column in column_projections.iter() {
            if let Some((index, _)) = projected_schema.column_with_name(&column.to_string()) {
                projections.insert(index);
            }
        }

        let mut output_fields = Vec::with_capacity(column_projections.len());
        for (i, field) in merged_fields.iter().enumerate() {
            if projections.contains(&i) {
                output_fields.push(field.clone());
            }
        }

        let output_schema = DataSchemaRefExt::create(output_fields);

        Ok((merged_fields, output_schema, projections))
    }

    /// Processes non-equi conditions
    ///
    /// # Arguments
    /// * `join` - Join operation
    /// * `merged_schema` - Merged schema
    ///
    /// # Returns
    /// * Tuple containing processed non equi join conditions and related data
    fn process_non_equi_conditions(
        &self,
        join: &Join,
        merged_schema: &DataSchemaRef,
    ) -> Result<Vec<RemoteExpr>> {
        let non_equi_conditions = join
            .non_equi_conditions
            .iter()
            .map(|scalar| {
                let expr = scalar.type_check_in(merged_schema.as_ref())?;
                let (expr, _) =
                    ConstantFolder::fold(Cow::Owned(expr), &self.func_ctx, &BUILTIN_FUNCTIONS);
                Ok(expr.as_remote_expr())
            })
            .collect::<Result<_>>()?;

        Ok(non_equi_conditions)
    }
}

impl PhysicalPlanBuilder {
    pub async fn build_hash_join(
        &mut self,
        join: &Join,
        s_expr: &PExpr,
        mut required: ColumnSet,
        mut others_required: ColumnSet,
        left_required: ColumnSet,
        right_required: ColumnSet,
        stat_info: PlanStatsInfo,
    ) -> Result<PhysicalPlan> {
        // Step 1: Build probe and build sides
        let (mut probe_side, mut build_side) = self
            .build_join_sides(s_expr, left_required, right_required)
            .await?;

        // Step 2: Prepare column projections
        let (column_projections, mut pre_column_projections) =
            self.prepare_column_projections(&mut required, &mut others_required);

        // Step 3: unify exchange keys
        self.unify_keys(&mut probe_side, &mut build_side)?;

        // Step 4: Prepare schemas for both sides
        let build_schema = self.prepare_build_schema(join.join_type, &build_side)?;
        let probe_schema = self.prepare_probe_schema(join.join_type, &probe_side)?;

        // Step 5: Process join conditions
        let (left_join_conditions, right_join_conditions, is_null_equal, mut probe_to_build_index) =
            self.process_equi_conditions(
                join,
                &probe_schema,
                &build_schema,
                &column_projections,
                &mut pre_column_projections,
            )?;

        // Step 6: Prepare projections and cache info
        let (probe_projections, mut build_projections, build_side_cache_info) = self
            .prepare_projections_and_cache(
                join,
                &probe_schema,
                &build_schema,
                &pre_column_projections,
                &mut probe_to_build_index,
            )?;

        // Step 7: Create merged fields
        let (merged_fields, probe_fields, build_fields, probe_to_build) = self
            .create_merged_fields(
                &probe_schema,
                &build_schema,
                &probe_projections,
                &mut build_projections,
                &mut probe_to_build_index,
            )?;

        // Step 8: Create merged schema for non-equi conditions
        let merged_schema = DataSchemaRefExt::create(merged_fields);

        // Step 9: Create output schema
        let (_merged_fields_unused, output_schema, projections) =
            self.create_output_schema(join, probe_fields, build_fields, &column_projections)?;

        // Step 10: Process non-equi conditions
        let non_equi_conditions = self.process_non_equi_conditions(join, &merged_schema)?;

        // Step 11: Build runtime filter
        let runtime_filter = build_runtime_filter(
            self.ctx.clone(),
            &self.metadata,
            join,
            s_expr,
            &right_join_conditions,
        )
        .await?;

        // Step 12: Create and return the HashJoin
        let build_side_data_distribution = s_expr.build_side_child().get_data_distribution()?;
        let broadcast_id = if !self.in_recursive_cte
            && build_side_data_distribution.as_ref().is_some_and(|e| {
                matches!(
                    e,
                    databend_common_sql::plans::Exchange::NodeToNodeHash(_)
                        | databend_common_sql::plans::Exchange::GlobalHash(_)
                )
            }) {
            Some(self.ctx.broadcast_registry().next_broadcast_id())
        } else {
            None
        };

        // If a broadcast RIGHT / RIGHT ANTI / RIGHT SEMI join has a `Serial` probe, downgrade its
        // build exchange to `Merge` immediately so enclosing fragments recognize the merge input.
        // Final `AttachBroadcastRowId` wrapping and `broadcast_right_sync_id` allocation happen in
        // `finalize_broadcast_right_joins` once all fragment boundaries (Root, Merge inputs,
        // Mutation, and recursive CTE exchange stripping) are finalized.
        let mut build_side = build_side;
        let probe_distribution = RelExpr::with_p_expr(s_expr.probe_side_child())
            .derive_physical_prop()?
            .distribution;
        if matches!(
            join.join_type,
            JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
        ) && matches!(
            build_side_data_distribution.as_ref(),
            Some(databend_common_sql::plans::Exchange::Broadcast)
        ) && probe_distribution == Distribution::Serial
            && let Some(build_exchange) = Exchange::from_mut_physical_plan(&mut build_side)
        {
            build_exchange.kind = FragmentKind::Merge;
        }

        let mut hash_join = HashJoin {
            projections,
            build_projections,
            probe_projections,
            build: build_side,
            probe: probe_side,
            join_type: join.join_type,
            build_keys: right_join_conditions,
            probe_keys: left_join_conditions,
            is_null_equal,
            non_equi_conditions,
            marker_index: join.marker_index,
            meta: PhysicalPlanMeta::new("HashJoin"),
            from_correlated_subquery: join.from_correlated_subquery,
            probe_to_build,
            output_schema,
            stat_info: Some(stat_info),
            single_to_inner: join.single_to_inner,
            build_side_cache_info,
            runtime_filter,
            broadcast_id,
            broadcast_right_sync_id: None,
            broadcast_row_id_offset: None,
        };
        hash_join.build_zero_column_side();
        Ok(PhysicalPlan::new(hash_join))
    }
}

pub fn finalize_broadcast_right_joins(
    plan: &PhysicalPlan,
    mut next_sync_id: impl FnMut() -> u32,
) -> Result<PhysicalPlan> {
    let plan_is_distributed = plan.is_distributed_plan();
    finalize_broadcast_right_fragment(plan, false, plan_is_distributed, &mut next_sync_id)
}

#[recursive::recursive]
fn fragment_has_merge_input(plan: &PhysicalPlan) -> bool {
    if let Some(exchange) = Exchange::from_physical_plan(plan) {
        return exchange.kind == FragmentKind::Merge;
    }
    if crate::physical_plans::MaterializedCTE::check_physical_plan(plan) {
        return false;
    }
    if let Some(seq) = crate::physical_plans::Sequence::from_physical_plan(plan) {
        return fragment_has_merge_input(&seq.right);
    }
    plan.children().any(fragment_has_merge_input)
}

#[recursive::recursive]
fn finalize_broadcast_right_fragment(
    plan: &PhysicalPlan,
    runs_on_all_executors: bool,
    plan_is_distributed: bool,
    next_sync_id: &mut dyn FnMut() -> u32,
) -> Result<PhysicalPlan> {
    if let Some(exchange) = Exchange::from_physical_plan(plan) {
        let child_all_executors = plan_is_distributed && !fragment_has_merge_input(&exchange.input);
        let input = finalize_broadcast_right_fragment(
            &exchange.input,
            child_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        return Ok(exchange.derive(vec![input]));
    }
    if let Some(cte) = crate::physical_plans::MaterializedCTE::from_physical_plan(plan) {
        let child_all_executors = plan_is_distributed && !fragment_has_merge_input(&cte.input);
        let input = finalize_broadcast_right_fragment(
            &cte.input,
            child_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        return Ok(cte.derive(vec![input]));
    }
    if let Some(seq) = crate::physical_plans::Sequence::from_physical_plan(plan) {
        let left = finalize_broadcast_right_fragment(
            &seq.left,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        let right = finalize_broadcast_right_fragment(
            &seq.right,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        return Ok(seq.derive(vec![left, right]));
    }
    if let Some(join) = HashJoin::from_physical_plan(plan) {
        let probe = finalize_broadcast_right_fragment(
            &join.probe,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        let mut build = finalize_broadcast_right_fragment(
            &join.build,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        let mut updated = join.clone();
        updated.probe = probe;
        if updated.broadcast_right_sync_id.is_none()
            && matches!(
                updated.join_type,
                JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
            )
            && Exchange::from_physical_plan(&build)
                .is_some_and(|ex| ex.kind == FragmentKind::Expansive)
        {
            let probe_dist = if runs_on_all_executors {
                Distribution::Random
            } else {
                Distribution::Serial
            };
            let (sync_id, row_id_off) = configure_broadcast_right_build(
                updated.join_type,
                &probe_dist,
                Some(&databend_common_sql::plans::Exchange::Broadcast),
                &mut build,
                next_sync_id,
            )?;
            updated.broadcast_right_sync_id = sync_id;
            updated.broadcast_row_id_offset = row_id_off;
        }
        updated.build = build;
        return Ok(PhysicalPlan::new(updated));
    }

    let mut children = Vec::new();
    for child in plan.children() {
        children.push(finalize_broadcast_right_fragment(
            child,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?);
    }
    Ok(plan.derive(children))
}

fn configure_broadcast_right_build(
    join_type: JoinType,
    probe_distribution: &Distribution,
    build_side_data_distribution: Option<&databend_common_sql::plans::Exchange>,
    build_side: &mut PhysicalPlan,
    next_sync_id: impl FnOnce() -> u32,
) -> Result<(Option<u32>, Option<usize>)> {
    if !matches!(
        join_type,
        JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
    ) || !matches!(
        build_side_data_distribution,
        Some(databend_common_sql::plans::Exchange::Broadcast)
    ) {
        return Ok((None, None));
    }

    let Some(build_exchange) = Exchange::from_mut_physical_plan(build_side) else {
        return Err(ErrorCode::Internal(
            "broadcast right join build side must be an Exchange node",
        ));
    };
    if *probe_distribution == Distribution::Serial {
        build_exchange.kind = FragmentKind::Merge;
        return Ok((None, None));
    }

    let orig_num_fields = build_exchange.output_schema()?.num_fields();
    let inner = build_exchange.input.clone();
    build_exchange.input = PhysicalPlan::new(AttachBroadcastRowId {
        meta: PhysicalPlanMeta::new("AttachBroadcastRowId"),
        input: inner,
    });
    Ok((Some(next_sync_id()), Some(orig_num_fields)))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::NumberDataType;
    use databend_common_sql::ColumnBindingBuilder;
    use databend_common_sql::Visibility;
    use databend_common_sql::plans::BoundColumnRef;
    use databend_common_sql::plans::CastExpr;
    use databend_common_sql::plans::JoinEquiCondition;

    use super::*;
    use crate::physical_plans::ConstantTableScan;

    fn int64_type() -> DataType {
        DataType::Number(NumberDataType::Int64)
    }

    fn cross_join(probe_projections: BTreeSet<usize>) -> HashJoin {
        let scan = |name: &str| {
            PhysicalPlan::new(ConstantTableScan {
                meta: PhysicalPlanMeta::new("ConstantTableScan"),
                values: vec![],
                num_rows: 0,
                output_schema: DataSchemaRefExt::create(vec![DataField::new(name, int64_type())]),
            })
        };
        HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: BTreeSet::from([0]),
            probe_projections,
            build_projections: BTreeSet::from([0]),
            build: scan("build"),
            probe: scan("probe"),
            build_keys: vec![],
            probe_keys: vec![],
            is_null_equal: vec![],
            non_equi_conditions: vec![],
            join_type: JoinType::Cross,
            marker_index: None,
            from_correlated_subquery: false,
            probe_to_build: vec![],
            output_schema: DataSchemaRefExt::create(vec![DataField::new("build", int64_type())]),
            stat_info: None,
            single_to_inner: None,
            build_side_cache_info: None,
            runtime_filter: Default::default(),
            broadcast_id: None,
            broadcast_right_sync_id: None,
            broadcast_row_id_offset: None,
        }
    }

    fn build_side(join: &HashJoin) -> Result<String> {
        Ok(join.build.output_schema()?.field(0).name().clone())
    }

    // Inner joins that keep their hash join execution.
    fn hash_table_variants() -> [fn(&mut HashJoin); 3] {
        [
            |join| {
                let key = RemoteExpr::ColumnRef {
                    span: None,
                    id: 0,
                    data_type: int64_type(),
                    display_name: "key".to_string(),
                };
                join.probe_keys = vec![key.clone()];
                join.build_keys = vec![key];
            },
            |join| join.single_to_inner = Some(JoinType::LeftSingle),
            |join| join.build_side_cache_info = Some((0, HashMap::new())),
        ]
    }

    #[test]
    fn zero_column_side_becomes_build() -> Result<()> {
        for join_type in [JoinType::Cross, JoinType::Inner] {
            let mut join = cross_join(BTreeSet::new());
            join.join_type = join_type;
            join.build_zero_column_side();
            assert_eq!(build_side(&join)?, "probe");
            assert_eq!(join.join_type, join_type);
            assert_eq!(join.probe_projections, BTreeSet::from([0]));
            assert!(join.build_projections.is_empty());
        }

        let mut join = cross_join(BTreeSet::from([0]));
        join.build_zero_column_side();
        assert_eq!(build_side(&join)?, "build");

        for variant in hash_table_variants() {
            let mut join = cross_join(BTreeSet::new());
            join.join_type = JoinType::Inner;
            variant(&mut join);
            join.build_zero_column_side();
            assert_eq!(build_side(&join)?, "build");
        }
        Ok(())
    }

    fn typed_column(index: usize, data_type: DataType) -> ScalarExpr {
        let column = ColumnBindingBuilder::new(
            index.to_string(),
            Symbol::from_field_index(index),
            Box::new(data_type),
            Visibility::Visible,
        )
        .build();

        ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column })
    }

    fn cast(expr: ScalarExpr, target_type: DataType, is_try: bool) -> ScalarExpr {
        ScalarExpr::CastExpr(CastExpr {
            span: None,
            is_try,
            argument: Box::new(expr),
            target_type: Box::new(target_type),
        })
    }

    fn cast_to_string(expr: ScalarExpr) -> ScalarExpr {
        cast(expr, DataType::String, false)
    }

    #[test]
    fn removes_safe_integer_string_round_trip_from_join_key() -> Result<()> {
        let integer = typed_column(0, DataType::Number(NumberDataType::Int64));
        let string_source = typed_column(1, DataType::Number(NumberDataType::Int32));
        let string = cast_to_string(string_source.clone());

        let condition = JoinEquiCondition::new(integer.clone(), string, false);
        let (left, right) = condition.canonical_keys();

        assert_eq!(left, &integer);
        assert_eq!(right, &string_source);
        Ok(())
    }

    #[test]
    fn removes_safe_round_trip_when_cast_is_on_left() -> Result<()> {
        let string_source = typed_column(0, DataType::Number(NumberDataType::UInt32));
        let string = cast_to_string(string_source.clone());
        let integer = typed_column(1, DataType::Number(NumberDataType::Int64));

        let condition = JoinEquiCondition::new(string, integer.clone(), false);
        let (left, right) = condition.canonical_keys();

        assert_eq!(left, &string_source);
        assert_eq!(right, &integer);
        Ok(())
    }

    #[test]
    fn removes_nullable_integer_string_round_trip() -> Result<()> {
        let nullable_int64 = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
        let nullable_int32 = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32)));
        let integer = typed_column(0, nullable_int64);
        let string_source = typed_column(1, nullable_int32);
        let string = cast(
            string_source.clone(),
            DataType::Nullable(Box::new(DataType::String)),
            false,
        );

        let condition = JoinEquiCondition::new(integer.clone(), string, false);
        let (left, right) = condition.canonical_keys();

        assert_eq!(left, &integer);
        assert_eq!(right, &string_source);
        Ok(())
    }

    #[test]
    fn keeps_try_cast_and_arbitrary_string_join_keys() -> Result<()> {
        let integer = typed_column(0, DataType::Number(NumberDataType::Int64));
        let source = typed_column(1, DataType::Number(NumberDataType::Int32));
        let try_cast = cast(source, DataType::String, true);

        let condition = JoinEquiCondition::new(integer.clone(), try_cast.clone(), false);
        assert_eq!(condition.canonical_keys(), (&integer, &try_cast));

        let string_column = typed_column(1, DataType::String);
        let condition = JoinEquiCondition::new(integer.clone(), string_column.clone(), false);
        assert_eq!(condition.canonical_keys(), (&integer, &string_column));
        Ok(())
    }

    #[test]
    fn keeps_non_integer_cast_sources_and_operands() -> Result<()> {
        let integer = typed_column(0, DataType::Number(NumberDataType::Int64));
        let source_types = [
            DataType::Number(NumberDataType::Float64),
            DataType::Decimal(DecimalSize::new(10, 2)?),
            DataType::Boolean,
            DataType::Date,
        ];

        for (index, source_type) in source_types.into_iter().enumerate() {
            let string = cast_to_string(typed_column(index + 1, source_type));
            let condition = JoinEquiCondition::new(integer.clone(), string.clone(), false);
            assert_eq!(condition.canonical_keys(), (&integer, &string));
        }

        let float = typed_column(1, DataType::Number(NumberDataType::Float64));
        let string = cast_to_string(typed_column(2, DataType::Number(NumberDataType::Int32)));
        let condition = JoinEquiCondition::new(float.clone(), string.clone(), false);
        assert_eq!(condition.canonical_keys(), (&float, &string));
        Ok(())
    }

    #[test]
    fn keeps_potentially_lossy_mixed_sign_string_join_key() -> Result<()> {
        let integer = typed_column(0, DataType::Number(NumberDataType::Int64));
        let string = cast_to_string(typed_column(1, DataType::Number(NumberDataType::UInt64)));

        let condition = JoinEquiCondition::new(integer.clone(), string.clone(), false);
        assert_eq!(condition.canonical_keys(), (&integer, &string));
        Ok(())
    }

    #[test]
    fn broadcast_right_join_with_serial_probe_downgrades_to_merge() -> Result<()> {
        let mk_build = || {
            let scan = PhysicalPlan::new(ConstantTableScan {
                meta: PhysicalPlanMeta::new("ConstantTableScan"),
                values: vec![],
                num_rows: 0,
                output_schema: DataSchemaRefExt::create(vec![DataField::new("k", int64_type())]),
            });
            PhysicalPlan::new(Exchange {
                input: scan,
                kind: FragmentKind::Expansive,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
                meta: PhysicalPlanMeta::new("Exchange"),
            })
        };

        for jt in [JoinType::Right, JoinType::RightAnti, JoinType::RightSemi] {
            let mut serial_build = mk_build();
            let (sync_id, row_id_off) = configure_broadcast_right_build(
                jt,
                &Distribution::Serial,
                Some(&databend_common_sql::plans::Exchange::Broadcast),
                &mut serial_build,
                || 99,
            )?;
            assert_eq!((sync_id, row_id_off), (None, None));
            let ex = Exchange::from_physical_plan(&serial_build).unwrap();
            assert_eq!(ex.kind, FragmentKind::Merge);
            assert!(!AttachBroadcastRowId::check_physical_plan(&ex.input));

            let mut dist_build = mk_build();
            let (sync_id, row_id_off) = configure_broadcast_right_build(
                jt,
                &Distribution::Random,
                Some(&databend_common_sql::plans::Exchange::Broadcast),
                &mut dist_build,
                || 42,
            )?;
            assert_eq!((sync_id, row_id_off), (Some(42), Some(1)));
            let ex = Exchange::from_physical_plan(&dist_build).unwrap();
            assert_eq!(ex.kind, FragmentKind::Expansive);
            assert!(AttachBroadcastRowId::check_physical_plan(&ex.input));
        }

        // Verify fragment-level finalization:
        // 1) Root fragment (e.g. `SELECT 1 UNION ALL SELECT ... RIGHT JOIN ...`) downgrades to Merge;
        // 2) Non-root fragment with a sibling `Exchange(Merge)` input downgrades all broadcast RIGHT*
        //    joins in that fragment to Merge without allocating any broadcast sync ID;
        // 3) Non-root fragment without `Merge` inputs attaches `AttachBroadcastRowId` and allocates sync ID.
        let mk_right_join = |build_kind: FragmentKind| {
            let probe = cross_join(BTreeSet::from([0])).probe;
            let build_scan = PhysicalPlan::new(ConstantTableScan {
                meta: PhysicalPlanMeta::new("ConstantTableScan"),
                values: vec![],
                num_rows: 0,
                output_schema: DataSchemaRefExt::create(vec![DataField::new("k", int64_type())]),
            });
            let build = PhysicalPlan::new(Exchange {
                input: build_scan,
                kind: build_kind,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
                meta: PhysicalPlanMeta::new("Exchange"),
            });
            let mut j = cross_join(BTreeSet::from([0]));
            j.join_type = JoinType::Right;
            j.probe = probe;
            j.build = build;
            PhysicalPlan::new(j)
        };

        let mut allocated = 0u32;
        let root_join =
            finalize_broadcast_right_joins(&mk_right_join(FragmentKind::Expansive), || {
                let id = allocated;
                allocated += 1;
                id
            })?;
        assert_eq!(allocated, 0);
        let rj = HashJoin::from_physical_plan(&root_join).unwrap();
        assert_eq!(rj.broadcast_right_sync_id, None);
        assert_eq!(
            Exchange::from_physical_plan(&rj.build).unwrap().kind,
            FragmentKind::Merge
        );

        // Dual join in one non-root fragment where left join already downgraded its build to Merge:
        // sibling right join must also downgrade to Merge and allocate 0 sync IDs.
        let mut sibling_outer = cross_join(BTreeSet::from([0]));
        sibling_outer.join_type = JoinType::Inner;
        sibling_outer.probe = mk_right_join(FragmentKind::Merge);
        sibling_outer.build = mk_right_join(FragmentKind::Expansive);
        let wrapped_merge_frag = PhysicalPlan::new(Exchange {
            input: PhysicalPlan::new(sibling_outer),
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
        let finalized_merge_frag = finalize_broadcast_right_joins(&wrapped_merge_frag, || {
            let id = allocated;
            allocated += 1;
            id
        })?;
        assert_eq!(allocated, 0);
        let outer_ex = Exchange::from_physical_plan(&finalized_merge_frag).unwrap();
        let outer_j = HashJoin::from_physical_plan(&outer_ex.input).unwrap();
        let right_sibling = HashJoin::from_physical_plan(&outer_j.build).unwrap();
        assert_eq!(right_sibling.broadcast_right_sync_id, None);
        assert_eq!(
            Exchange::from_physical_plan(&right_sibling.build)
                .unwrap()
                .kind,
            FragmentKind::Merge
        );

        // True distributed non-root fragment without Merge inputs allocates sync ID.
        let dist_plan = PhysicalPlan::new(Exchange {
            input: mk_right_join(FragmentKind::Expansive),
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
        let finalized_dist = finalize_broadcast_right_joins(&dist_plan, || {
            let id = allocated;
            allocated += 1;
            id
        })?;
        assert_eq!(allocated, 1);
        let dist_ex = Exchange::from_physical_plan(&finalized_dist).unwrap();
        let dist_j = HashJoin::from_physical_plan(&dist_ex.input).unwrap();
        assert_eq!(dist_j.broadcast_right_sync_id, Some(0));
        assert_eq!(dist_j.broadcast_row_id_offset, Some(1));
        assert_eq!(
            Exchange::from_physical_plan(&dist_j.build).unwrap().kind,
            FragmentKind::Expansive
        );

        Ok(())
    }
}
