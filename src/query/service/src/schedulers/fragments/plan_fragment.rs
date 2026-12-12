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
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::plan::CacheAffinity;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_settings::ReplaceIntoShuffleStrategy;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::operations::NodeTightBlocks;
use databend_storages_common_table_meta::meta::BlockSlotDescription;
use databend_storages_common_table_meta::meta::Location;

use crate::physical_plans::CompactSource;
use crate::physical_plans::ConstantTableScan;
use crate::physical_plans::DeriveHandle;
use crate::physical_plans::ExchangeSink;
use crate::physical_plans::FusePrune;
use crate::physical_plans::IPhysicalPlan;
use crate::physical_plans::MutationSource;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanCast;
use crate::physical_plans::PhysicalPlanMeta;
use crate::physical_plans::PhysicalPlanVisitor;
use crate::physical_plans::Recluster;
use crate::physical_plans::ReclusterRangeSink;
use crate::physical_plans::ReclusterRangeSource;
use crate::physical_plans::RefreshSource;
use crate::physical_plans::ReplaceDeduplicate;
use crate::physical_plans::ReplaceInto;
use crate::physical_plans::TableScan;
use crate::schedulers::Fragmenter;
use crate::schedulers::QueryFragmentAction;
use crate::schedulers::QueryFragmentActions;
use crate::schedulers::QueryFragmentsActions;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;

/// Type of plan fragment
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FragmentType {
    /// Root fragment of a query plan
    Root,

    /// Intermediate fragment of a query plan,
    /// doesn't contain any `TableScan` operator.
    Intermediate,

    /// Leaf fragment of a query plan, which contains a row-producing scan or a metadata-producing
    /// `FusePrune` source operator.
    Source,
    /// Intermediate fragment of a replace into plan, which contains a `ReplaceInto` operator.
    ReplaceInto,
    Compact,
    Recluster,
    MutationSource,
}

#[derive(Clone)]
pub struct PlanFragment {
    pub plan: PhysicalPlan,
    pub fragment_type: FragmentType,
    pub fragment_id: usize,
    pub exchange: Option<DataExchange>,
    pub query_id: String,
    pub has_merge_input: bool,
}

impl PlanFragment {
    pub fn get_actions(
        &self,
        ctx: Arc<QueryContext>,
        actions: &mut QueryFragmentsActions,
    ) -> Result<()> {
        let mut fragment_actions = QueryFragmentActions::create(self.fragment_id);

        match (&self.fragment_type, self.has_merge_input) {
            (FragmentType::Root, _) => {
                let action = QueryFragmentAction::create(
                    Fragmenter::get_local_executor(ctx),
                    self.plan.clone(),
                );
                fragment_actions.add_action(action);
            }
            (FragmentType::Intermediate, false) => {
                // Otherwise distribute the fragment to all the executors.
                for executor in Fragmenter::get_executors(ctx) {
                    let mut plan = self.plan.clone();
                    prune_recluster_range_sink_for_executor(&mut plan, &executor);
                    let action = QueryFragmentAction::create(executor, plan);
                    fragment_actions.add_action(action);
                }
            }
            (FragmentType::Source, false) => {
                // Redistribute partitions
                self.redistribute_source_fragment(ctx, &mut fragment_actions)?;
            }
            (FragmentType::MutationSource, false) => {
                self.redistribute_mutation_source(ctx, &mut fragment_actions)?;
            }
            (FragmentType::ReplaceInto, false) => {
                // Redistribute partitions
                self.redistribute_replace_into(ctx, &mut fragment_actions)?;
            }
            (FragmentType::Compact, false) => {
                self.redistribute_compact(ctx, &mut fragment_actions)?;
            }
            (FragmentType::Recluster, false) => {
                self.redistribute_recluster(ctx, &mut fragment_actions)?;
            }
            (_, true) => {
                // Only the coordinator can consume the merge input. Other exchange
                // destinations still need this fragment to receive remote data.
                let local_executor = Fragmenter::get_local_executor(ctx);
                fragment_actions.add_action(QueryFragmentAction::create(
                    local_executor.clone(),
                    self.plan.clone(),
                ));

                if let Some(exchange) = &self.exchange {
                    let mut empty_plan = self.plan.clone();
                    let Some(exchange_sink) = ExchangeSink::from_mut_physical_plan(&mut empty_plan)
                    else {
                        return Err(ErrorCode::Internal(
                            "Merge-input fragment exchange plan has no ExchangeSink",
                        ));
                    };
                    exchange_sink.input = PhysicalPlan::new(ConstantTableScan {
                        meta: PhysicalPlanMeta::new("ConstantTableScan"),
                        values: exchange_sink
                            .schema
                            .fields()
                            .iter()
                            .map(|field| ColumnBuilder::with_capacity(field.data_type(), 0).build())
                            .collect(),
                        num_rows: 0,
                        output_schema: exchange_sink.schema.clone(),
                    });

                    for executor in exchange.get_destinations() {
                        if executor != local_executor {
                            fragment_actions.add_action(QueryFragmentAction::create(
                                executor,
                                empty_plan.clone(),
                            ));
                        }
                    }
                }
            }
        }

        if let Some(ref exchange) = self.exchange {
            fragment_actions.set_exchange(exchange.clone());
        }
        actions.add_fragment_actions(fragment_actions)
    }

    /// Redistribute partitions of current source fragment to executors.
    fn redistribute_source_fragment(
        &self,
        ctx: Arc<QueryContext>,
        fragment_actions: &mut QueryFragmentActions,
    ) -> Result<()> {
        if self.fragment_type != FragmentType::Source {
            return Err(ErrorCode::Internal(
                "Cannot redistribute a non-source fragment".to_string(),
            ));
        }

        let data_sources = self.collect_data_sources()?;

        let settings = ctx.get_settings();
        let enable_cache_affinity = settings.get_enable_partition_cache_affinity()?;
        let max_threads = settings.get_max_threads()?;
        let executors = Fragmenter::get_executors_nodes(ctx);

        let mut executor_partitions: HashMap<String, HashMap<u32, DataSource>> = HashMap::new();

        for (plan_id, data_source) in data_sources.iter() {
            match data_source {
                DataSource::Table {
                    plan: data_source_plan,
                    disable_cache_affinity,
                } => {
                    // Redistribute partitions of ReadDataSourcePlan.
                    let partitions = &data_source_plan.parts;
                    let partition_reshuffle = match enable_cache_affinity && !disable_cache_affinity
                    {
                        true => {
                            let (partitions, affinity) =
                                scan_cache_affinity(max_threads, partitions);
                            partitions.reshuffle_with(executors.clone(), Some(affinity))?
                        }
                        false => partitions.reshuffle(executors.clone())?,
                    };
                    for (executor, parts) in partition_reshuffle {
                        let mut source = data_source_plan.clone();
                        source.parts = parts;
                        executor_partitions.entry(executor).or_default().insert(
                            *plan_id,
                            DataSource::Table {
                                plan: source,
                                disable_cache_affinity: *disable_cache_affinity,
                            },
                        );
                    }
                }
                DataSource::ConstTable(values) => {
                    let num_executors = executors.len();
                    let entries = values
                        .columns
                        .iter()
                        .map(|col| col.clone().into())
                        .collect::<Vec<BlockEntry>>();
                    let block = DataBlock::new(entries, values.num_rows);
                    // Scatter the block
                    let mut indices = Vec::with_capacity(values.num_rows);
                    for i in 0..values.num_rows {
                        indices.push((i % num_executors) as u32);
                    }
                    let blocks = block.scatter(&indices, num_executors)?;
                    for (executor, block) in executors.iter().zip(blocks) {
                        let columns = block
                            .columns()
                            .iter()
                            .map(BlockEntry::to_column)
                            .collect::<Vec<Column>>();
                        let source = DataSource::ConstTable(ConstTableColumn {
                            columns,
                            num_rows: block.num_rows(),
                        });
                        executor_partitions
                            .entry(executor.id.clone())
                            .or_default()
                            .insert(*plan_id, source);
                    }
                }
            }
        }

        for (executor, sources) in executor_partitions {
            // Replace `ReadDataSourcePlan` with rewritten one and generate new fragment for it.
            let mut handle = ReadSourceDeriveHandle::create(sources);
            let plan = self.plan.derive_with(&mut handle);

            fragment_actions.add_action(QueryFragmentAction::create(executor, plan));
        }

        Ok(())
    }

    fn redistribute_mutation_source(
        &self,
        ctx: Arc<QueryContext>,
        fragment_actions: &mut QueryFragmentActions,
    ) -> Result<()> {
        let Some(plan) = ExchangeSink::from_physical_plan(&self.plan) else {
            unreachable!("logic error");
        };

        let plan: PhysicalPlan = PhysicalPlan::new(plan.clone());
        let mutation_source = plan
            .try_find_mutation_source()
            .ok_or_else(|| ErrorCode::Internal("No mutation source found in exchange sink plan"))?;

        let partitions: &Partitions = &mutation_source.partitions;
        // Parts rewritten by a mutation go to their homes only within an even share
        // (`parts_per_round: 0`): mutations are heavy, so they are not piled on one node.
        let affinity = ctx
            .get_settings()
            .get_enable_partition_cache_affinity()?
            .then_some(CacheAffinity { parts_per_round: 0 });
        let executors = Fragmenter::get_executors_nodes(ctx);

        let partition_reshuffle = partitions.reshuffle_with(executors, affinity)?;

        for (executor, parts) in partition_reshuffle.into_iter() {
            let mut handle = MutationSourceDeriveHandle::create(parts);
            let plan = self.plan.derive_with(&mut handle);
            fragment_actions.add_action(QueryFragmentAction::create(executor, plan));
        }

        Ok(())
    }

    fn redistribute_replace_into(
        &self,
        ctx: Arc<QueryContext>,
        fragment_actions: &mut QueryFragmentActions,
    ) -> Result<()> {
        struct PartitionsCollector {
            partitions: Vec<(usize, Location)>,
        }

        impl PartitionsCollector {
            pub fn create() -> Box<dyn PhysicalPlanVisitor> {
                Box::new(PartitionsCollector { partitions: vec![] })
            }

            pub fn take(&mut self) -> Vec<(usize, Location)> {
                std::mem::take(&mut self.partitions)
            }
        }

        impl PhysicalPlanVisitor for PartitionsCollector {
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }

            fn visit(&mut self, plan: &PhysicalPlan) -> Result<()> {
                if let Some(v) = ReplaceInto::from_physical_plan(plan) {
                    assert!(self.partitions.is_empty());
                    self.partitions = v.segments.clone();
                }

                Ok(())
            }
        }

        let mut visitor = PartitionsCollector::create();
        self.plan.visit(&mut visitor)?;

        let mut partitions = vec![];

        if let Some(v) = visitor.as_any().downcast_mut::<PartitionsCollector>() {
            partitions = v.take();
        }

        let executors = Fragmenter::get_executors(ctx.clone());
        let local_id = ctx.get_cluster().local_id.clone();
        match ctx.get_settings().get_replace_into_shuffle_strategy()? {
            ReplaceIntoShuffleStrategy::SegmentLevelShuffling => {
                let partition_reshuffle = Self::reshuffle(executors, partitions)?;
                for (executor, parts) in partition_reshuffle.into_iter() {
                    let mut plan = self.plan.clone();
                    let need_insert = executor == local_id;

                    let mut handle = ReplaceDeriveHandle::create(parts, None, need_insert);
                    plan = plan.derive_with(&mut handle);
                    fragment_actions.add_action(QueryFragmentAction::create(executor, plan));
                }
            }
            ReplaceIntoShuffleStrategy::BlockLevelShuffling => {
                let num_slots = executors.len();
                // assign all the segment locations to each one of the executors,
                // but for each segment, one executor only need to take part of the blocks
                for (executor_idx, executor) in executors.into_iter().enumerate() {
                    let need_insert = executor == local_id;
                    let mut handle = ReplaceDeriveHandle::create(
                        partitions.clone(),
                        Some(BlockSlotDescription {
                            num_slots,
                            slot: executor_idx as u32,
                        }),
                        need_insert,
                    );

                    let plan = self.plan.derive_with(&mut handle);

                    fragment_actions.add_action(QueryFragmentAction::create(executor, plan));
                }
            }
        }
        Ok(())
    }

    fn redistribute_compact(
        &self,
        ctx: Arc<QueryContext>,
        fragment_actions: &mut QueryFragmentActions,
    ) -> Result<()> {
        struct SourceCollector {
            partitions: Option<Partitions>,
        }

        impl SourceCollector {
            pub fn create() -> Box<dyn PhysicalPlanVisitor> {
                Box::new(SourceCollector { partitions: None })
            }

            pub fn take(&mut self) -> Result<Partitions> {
                self.partitions.take().ok_or_else(|| {
                    ErrorCode::Internal("No partitions collected from plan fragment")
                })
            }
        }

        impl PhysicalPlanVisitor for SourceCollector {
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }

            fn visit(&mut self, plan: &PhysicalPlan) -> Result<()> {
                if let Some(v) = CompactSource::from_physical_plan(plan) {
                    assert!(self.partitions.is_none());
                    self.partitions = Some(v.parts.clone());
                } else if let Some(v) = RefreshSource::from_physical_plan(plan) {
                    assert!(self.partitions.is_none());
                    self.partitions = Some(v.parts.clone());
                }

                Ok(())
            }
        }

        let mut visitor = SourceCollector::create();
        self.plan.visit(&mut visitor)?;

        let partitions = visitor
            .as_any()
            .downcast_mut::<SourceCollector>()
            .ok_or_else(|| ErrorCode::Internal("Failed to downcast visitor to SourceCollector"))?
            .take()?;
        let executors = Fragmenter::get_executors_nodes(ctx);

        // No cache affinity: compaction reads the blocks it replaces without caching them, and
        // a compact part's hash is its segment index, which changes as segments do.
        let partition_reshuffle = partitions.reshuffle(executors)?;

        for (executor, parts) in partition_reshuffle.into_iter() {
            let mut handle = CompactSourceDeriveHandle::create(parts);
            let plan = self.plan.derive_with(&mut handle);
            fragment_actions.add_action(QueryFragmentAction::create(executor, plan));
        }

        Ok(())
    }

    fn redistribute_recluster(
        &self,
        ctx: Arc<QueryContext>,
        fragment_actions: &mut QueryFragmentActions,
    ) -> Result<()> {
        struct TasksCollector {
            tasks: Vec<ReclusterTask>,
            batches: Option<Vec<Vec<usize>>>,
        }

        impl TasksCollector {
            pub fn create() -> Box<dyn PhysicalPlanVisitor> {
                Box::new(TasksCollector {
                    tasks: Vec::new(),
                    batches: None,
                })
            }

            pub fn take(&mut self) -> (Vec<ReclusterTask>, Option<Vec<Vec<usize>>>) {
                (std::mem::take(&mut self.tasks), self.batches.take())
            }
        }

        impl PhysicalPlanVisitor for TasksCollector {
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }

            fn visit(&mut self, plan: &PhysicalPlan) -> Result<()> {
                if let Some(recluster) = Recluster::from_physical_plan(plan) {
                    if !self.tasks.is_empty() {
                        unreachable!("logic error, expect only one recluster");
                    }

                    self.tasks = recluster.tasks.clone();
                    self.batches = recluster.task_batches.clone();
                }

                Ok(())
            }
        }

        let mut visitor = TasksCollector::create();
        self.plan.visit(&mut visitor)?;

        let (tasks, batches) = visitor
            .as_any()
            .downcast_mut::<TasksCollector>()
            .map(|visitor| visitor.take())
            .unwrap_or_default();

        let mut executors = Fragmenter::get_executors(ctx.clone());
        let batched = batches.is_some();
        let task_reshuffle = if let Some(batches) = batches {
            if batches.len() > executors.len() {
                return Err(ErrorCode::Internal(
                    "Recluster placement exceeds available executors",
                ));
            }
            // Preserve the planning-time placement witness. Round-robin task
            // redistribution could combine full batches and exceed a node's budget.
            executors.sort();
            // Prefer the coordinator without pinning small plans from every
            // coordinator to the same executor prefix. Only rotate whole batches.
            let local_executor = Fragmenter::get_local_executor(ctx);
            if let Some(index) = executors.iter().position(|id| id == &local_executor) {
                executors.rotate_left(index);
            }
            let mut placement = executors
                .iter()
                .map(|id| (id.clone(), Vec::new()))
                .collect::<HashMap<_, _>>();
            let mut seen = vec![false; tasks.len()];
            for (executor, batch) in executors.into_iter().zip(batches) {
                let assigned = placement.get_mut(&executor).unwrap();
                for task_idx in batch {
                    if task_idx >= tasks.len() || std::mem::replace(&mut seen[task_idx], true) {
                        return Err(ErrorCode::Internal("Invalid recluster task placement"));
                    }
                    assigned.push(tasks[task_idx].clone());
                }
            }
            if seen.iter().any(|seen| !seen) {
                return Err(ErrorCode::Internal("Recluster placement omitted a task"));
            }
            placement
        } else {
            if tasks.len() > executors.len() {
                return Err(ErrorCode::Internal(format!(
                    "Cannot recluster {} tasks to {} executors",
                    tasks.len(),
                    executors.len()
                )));
            }
            Self::reshuffle(executors, tasks)?
        };
        for (executor, tasks) in task_reshuffle.into_iter() {
            let mut handle = ReclusterDeriveHandle::create(tasks, batched);
            let plan = self.plan.derive_with(&mut handle);
            fragment_actions.add_action(QueryFragmentAction::create(executor, plan));
        }

        Ok(())
    }

    fn reshuffle<T: Clone>(
        executors: Vec<String>,
        partitions: Vec<T>,
    ) -> Result<HashMap<String, Vec<T>>> {
        let num_parts = partitions.len();
        let num_executors = executors.len();
        let mut executors_sorted = executors;
        executors_sorted.sort();

        let mut parts = partitions
            .into_iter()
            .enumerate()
            .map(|(idx, p)| (idx % num_executors, p))
            .collect::<Vec<_>>();
        parts.sort_by_key(|a| a.0);
        let partitions: Vec<_> = parts.into_iter().map(|x| x.1).collect();

        // parts_per_executor = num_parts / num_executors
        // remain = num_parts % num_executors
        // part distribution:
        //   executor number      | Part number of each executor
        // ------------------------------------------------------
        // num_executors - remain |   parts_per_executor
        //     remain             |   parts_per_executor + 1
        let mut executor_part = HashMap::default();
        for (idx, executor) in executors_sorted.into_iter().enumerate() {
            let begin = num_parts * idx / num_executors;
            let end = num_parts * (idx + 1) / num_executors;
            let parts = if begin == end {
                // reach here only when num_executors > num_parts
                vec![]
            } else {
                partitions[begin..end].to_vec()
            };
            executor_part.insert(executor, parts);
        }

        Ok(executor_part)
    }

    fn collect_data_sources(&self) -> Result<HashMap<u32, DataSource>> {
        if self.fragment_type != FragmentType::Source {
            return Err(ErrorCode::Internal(
                "Cannot get read source from a non-source fragment".to_string(),
            ));
        }

        struct DataSourceVisitor {
            data_sources: HashMap<u32, DataSource>,
        }

        impl DataSourceVisitor {
            pub fn create() -> Box<dyn PhysicalPlanVisitor> {
                Box::new(DataSourceVisitor {
                    data_sources: HashMap::new(),
                })
            }

            pub fn take(&mut self) -> HashMap<u32, DataSource> {
                std::mem::take(&mut self.data_sources)
            }
        }

        impl PhysicalPlanVisitor for DataSourceVisitor {
            fn as_any(&mut self) -> &mut dyn Any {
                self
            }

            fn visit(&mut self, plan: &PhysicalPlan) -> Result<()> {
                if let Some(scan) = TableScan::from_physical_plan(plan) {
                    self.data_sources.insert(plan.get_id(), DataSource::Table {
                        plan: *scan.source.clone(),
                        disable_cache_affinity: false,
                    });
                } else if let Some(range) = ReclusterRangeSource::from_physical_plan(plan) {
                    // Recluster replaces the blocks it reads (no cache reuse), so keep the
                    // planner's byte-balanced `Seq` order instead of hashing parts by home.
                    self.data_sources.insert(plan.get_id(), DataSource::Table {
                        plan: *range.source.clone(),
                        disable_cache_affinity: true,
                    });
                } else if let Some(prune) = FusePrune::from_physical_plan(plan) {
                    self.data_sources.insert(plan.get_id(), DataSource::Table {
                        plan: *prune.source.clone(),
                        disable_cache_affinity: false,
                    });
                } else if let Some(scan) = ConstantTableScan::from_physical_plan(plan) {
                    self.data_sources.insert(
                        plan.get_id(),
                        DataSource::ConstTable(ConstTableColumn {
                            columns: scan.values.clone(),
                            num_rows: scan.num_rows,
                        }),
                    );
                }

                Ok(())
            }
        }

        let mut visitor = DataSourceVisitor::create();
        self.plan.visit(&mut visitor)?;

        let data_sources = visitor
            .as_any()
            .downcast_mut::<DataSourceVisitor>()
            .ok_or_else(|| {
                ErrorCode::Internal("Failed to downcast visitor to DataSourceVisitor")
            })?;
        Ok(data_sources.take())
    }
}

struct ConstTableColumn {
    columns: Vec<Column>,
    num_rows: usize,
}

enum DataSource {
    Table {
        plan: DataSourcePlan,
        disable_cache_affinity: bool,
    },
    // It's possible there is zero column, so we also save row number.
    ConstTable(ConstTableColumn),
}

impl TryFrom<DataSource> for DataSourcePlan {
    type Error = ErrorCode;

    fn try_from(value: DataSource) -> Result<Self> {
        match value {
            DataSource::Table { plan, .. } => Ok(plan),
            DataSource::ConstTable(_) => Err(ErrorCode::Internal(
                "Cannot convert ConstTable to DataSourcePlan".to_string(),
            )),
        }
    }
}

impl TryFrom<DataSource> for ConstTableColumn {
    type Error = ErrorCode;

    fn try_from(value: DataSource) -> Result<Self> {
        match value {
            DataSource::Table { .. } => Err(ErrorCode::Internal(
                "Cannot convert Table to Vec<Column>".to_string(),
            )),
            DataSource::ConstTable(columns) => Ok(columns),
        }
    }
}

struct ReadSourceDeriveHandle {
    sources: HashMap<u32, DataSource>,
}

impl ReadSourceDeriveHandle {
    pub fn create(sources: HashMap<u32, DataSource>) -> Box<dyn DeriveHandle> {
        Box::new(ReadSourceDeriveHandle { sources })
    }
}

impl DeriveHandle for ReadSourceDeriveHandle {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn derive(
        &mut self,
        v: &PhysicalPlan,
        children: Vec<PhysicalPlan>,
    ) -> std::result::Result<PhysicalPlan, Vec<PhysicalPlan>> {
        if let Some(table_scan) = TableScan::from_physical_plan(v) {
            let Some(source) = self.sources.remove(&table_scan.get_id()) else {
                unreachable!(
                    "Cannot find data source for table scan plan {}",
                    table_scan.get_id()
                )
            };

            let Ok(source) = DataSourcePlan::try_from(source) else {
                unreachable!("Cannot create data source plan");
            };

            return Ok(PhysicalPlan::new(TableScan {
                source: Box::new(source),
                ..table_scan.clone()
            }));
        } else if let Some(range_source) = ReclusterRangeSource::from_physical_plan(v) {
            let Some(source) = self.sources.remove(&range_source.get_id()) else {
                unreachable!(
                    "Cannot find data source for recluster range source plan {}",
                    range_source.get_id()
                )
            };

            let Ok(source) = DataSourcePlan::try_from(source) else {
                unreachable!("Cannot create data source plan");
            };

            return Ok(PhysicalPlan::new(ReclusterRangeSource {
                source: Box::new(source),
                ..range_source.clone()
            }));
        } else if let Some(fuse_prune) = FusePrune::from_physical_plan(v) {
            let Some(source) = self.sources.remove(&fuse_prune.get_id()) else {
                unreachable!(
                    "Cannot find data source for Fuse prune plan {}",
                    fuse_prune.get_id()
                )
            };

            let Ok(source) = DataSourcePlan::try_from(source) else {
                unreachable!("Cannot create data source plan");
            };

            return Ok(PhysicalPlan::new(FusePrune {
                source: Box::new(source),
                ..fuse_prune.clone()
            }));
        } else if let Some(table_scan) = ConstantTableScan::from_physical_plan(v) {
            let Some(source) = self.sources.remove(&table_scan.get_id()) else {
                unreachable!(
                    "Cannot find data source for constant table scan plan {}",
                    table_scan.get_id()
                )
            };

            let Ok(const_table_columns) = ConstTableColumn::try_from(source) else {
                unreachable!("Cannot convert Table to Vec<Column>")
            };

            return Ok(PhysicalPlan::new(ConstantTableScan {
                values: const_table_columns.columns,
                num_rows: const_table_columns.num_rows,
                ..table_scan.clone()
            }));
        }

        Err(children)
    }
}

struct ReclusterDeriveHandle {
    tasks: Vec<ReclusterTask>,
    batched: bool,
}

impl ReclusterDeriveHandle {
    pub fn create(tasks: Vec<ReclusterTask>, batched: bool) -> Box<dyn DeriveHandle> {
        Box::new(ReclusterDeriveHandle { tasks, batched })
    }
}

impl DeriveHandle for ReclusterDeriveHandle {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn derive(
        &mut self,
        v: &PhysicalPlan,
        children: Vec<PhysicalPlan>,
    ) -> std::result::Result<PhysicalPlan, Vec<PhysicalPlan>> {
        let Some(recluster) = Recluster::from_physical_plan(v) else {
            return Err(children);
        };

        Ok(PhysicalPlan::new(Recluster {
            tasks: self.tasks.clone(),
            task_batches: self.batched.then(|| vec![(0..self.tasks.len()).collect()]),
            meta: recluster.meta.clone(),
            table_info: recluster.table_info.clone(),
            table_meta_timestamps: recluster.table_meta_timestamps,
        }))
    }
}

struct MutationSourceDeriveHandle {
    partitions: Partitions,
}

impl MutationSourceDeriveHandle {
    pub fn create(partitions: Partitions) -> Box<dyn DeriveHandle> {
        Box::new(MutationSourceDeriveHandle { partitions })
    }
}

impl DeriveHandle for MutationSourceDeriveHandle {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn derive(
        &mut self,
        v: &PhysicalPlan,
        children: Vec<PhysicalPlan>,
    ) -> std::result::Result<PhysicalPlan, Vec<PhysicalPlan>> {
        let Some(mutation_source) = MutationSource::from_physical_plan(v) else {
            return Err(children);
        };

        Ok(PhysicalPlan::new(MutationSource {
            partitions: self.partitions.clone(),
            ..mutation_source.clone()
        }))
    }
}

struct CompactSourceDeriveHandle {
    pub partitions: Partitions,
}

impl CompactSourceDeriveHandle {
    pub fn create(partitions: Partitions) -> Box<dyn DeriveHandle> {
        Box::new(CompactSourceDeriveHandle { partitions })
    }
}

impl DeriveHandle for CompactSourceDeriveHandle {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn derive(
        &mut self,
        v: &PhysicalPlan,
        children: Vec<PhysicalPlan>,
    ) -> std::result::Result<PhysicalPlan, Vec<PhysicalPlan>> {
        if let Some(compact_source) = CompactSource::from_physical_plan(v) {
            return Ok(PhysicalPlan::new(CompactSource {
                parts: self.partitions.clone(),
                ..compact_source.clone()
            }));
        }
        if let Some(refresh_source) = RefreshSource::from_physical_plan(v) {
            return Ok(PhysicalPlan::new(RefreshSource {
                parts: self.partitions.clone(),
                ..refresh_source.clone()
            }));
        }
        Err(children)
    }
}

struct ReplaceDeriveHandle {
    pub partitions: Vec<(usize, Location)>,
    // for standalone mode, slot is None
    pub slot: Option<BlockSlotDescription>,
    pub need_insert: bool,
}

impl ReplaceDeriveHandle {
    pub fn create(
        partitions: Vec<(usize, Location)>,
        slot: Option<BlockSlotDescription>,
        need_insert: bool,
    ) -> Box<dyn DeriveHandle> {
        Box::new(ReplaceDeriveHandle {
            partitions,
            slot,
            need_insert,
        })
    }
}

impl DeriveHandle for ReplaceDeriveHandle {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn derive(
        &mut self,
        v: &PhysicalPlan,
        mut children: Vec<PhysicalPlan>,
    ) -> std::result::Result<PhysicalPlan, Vec<PhysicalPlan>> {
        if let Some(replace_into) = ReplaceInto::from_physical_plan(v) {
            assert_eq!(children.len(), 1);
            return Ok(PhysicalPlan::new(ReplaceInto {
                input: children.remove(0),
                need_insert: self.need_insert,
                segments: self.partitions.clone(),
                block_slots: self.slot.clone(),
                ..replace_into.clone()
            }));
        } else if let Some(replace_deduplicate) = ReplaceDeduplicate::from_physical_plan(v) {
            assert_eq!(children.len(), 1);
            return Ok(PhysicalPlan::new(ReplaceDeduplicate {
                input: children.remove(0),
                need_insert: self.need_insert,
                table_is_empty: self.partitions.is_empty(),
                ..replace_deduplicate.clone()
            }));
        }

        Err(children)
    }
}

/// How the partitions of a table scan are placed with cache affinity, see
/// `Partitions::reshuffle_with`. Up to `max_threads` fuse blocks, the parts an executor reads in
/// one round, are kept on their homes; segments, which are pruned to many blocks, and the parts
/// of other sources are kept to an even share.
///
/// Fuse blocks of a projection are listed in snapshot order (`Seq`) by plan-time pruning, which
/// placement by home serves as well: they are placed as `Mod` unless they carry the sort keys of
/// a top-k read, whose order is kept.
fn scan_cache_affinity(max_threads: u64, partitions: &Partitions) -> (Partitions, CacheAffinity) {
    let mut blocks = partitions
        .partitions
        .iter()
        .filter(|part| !part.is_reshuffle_header())
        .map(|part| FuseBlockPartInfo::from_part(part).ok())
        .collect::<Option<Vec<_>>>()
        .filter(|blocks| !blocks.is_empty());
    let mut partitions = partitions.clone();
    if partitions.kind == PartitionsShuffleKind::Seq {
        match &blocks {
            Some(blocks) if blocks.iter().all(|b| b.sort_min_max.is_none()) => {
                partitions.kind = PartitionsShuffleKind::Mod;
            }
            _ => blocks = None,
        }
    }
    let parts_per_round = match blocks {
        Some(_) => max_threads as usize,
        None => 0,
    };
    (partitions, CacheAffinity { parts_per_round })
}

/// Keep only `executor`'s own `NodeTightBlocks` inside any `ReclusterRangeSink`
/// node of an intermediate fragment before shipping the plan over gRPC.
fn prune_recluster_range_sink_for_executor(plan: &mut PhysicalPlan, executor: &str) {
    if let Some(sink) = ReclusterRangeSink::from_mut_physical_plan(plan) {
        if let Some(node_idx) = sink.node_ids.iter().position(|id| id == executor) {
            for (idx, tight) in sink.tight_blocks_by_node.iter_mut().enumerate() {
                if idx != node_idx {
                    *tight = NodeTightBlocks::default();
                }
            }
        }
        return;
    }
    for child in plan.children_mut() {
        prune_recluster_range_sink_for_executor(child, executor);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_catalog::plan::PartInfoPtr;
    use databend_common_expression::Scalar;
    use databend_common_storages_fuse::FuseLazyPartInfo;
    use databend_storages_common_table_meta::meta::Compression;

    use super::*;

    fn block(location: &str, sort_min_max: Option<(Scalar, Scalar)>) -> PartInfoPtr {
        FuseBlockPartInfo::create(
            location.to_string(),
            None,
            0,
            10,
            HashMap::new(),
            None,
            Compression::Lz4Raw,
            sort_min_max,
            None,
            None,
            vec![],
        )
    }

    #[test]
    fn test_scan_cache_affinity_places_projected_blocks_by_home() {
        // Plan-time pruning lists projected blocks as `Seq`: placed by home, a round of them
        // kept on their homes.
        let parts = Partitions::create(PartitionsShuffleKind::Seq, vec![
            block("b1", None),
            block("b2", None),
        ]);
        let (placed, affinity) = scan_cache_affinity(8, &parts);
        assert_eq!(placed.kind, PartitionsShuffleKind::Mod);
        assert_eq!(affinity.parts_per_round, 8);
    }

    #[test]
    fn test_scan_cache_affinity_keeps_top_k_order() {
        let parts = Partitions::create(PartitionsShuffleKind::Seq, vec![block(
            "b1",
            Some((Scalar::from(1_i64), Scalar::from(2_i64))),
        )]);
        let (placed, affinity) = scan_cache_affinity(8, &parts);
        assert_eq!(placed.kind, PartitionsShuffleKind::Seq);
        assert_eq!(affinity.parts_per_round, 0);
    }

    #[test]
    fn test_scan_cache_affinity_keeps_segments_to_an_even_share() {
        let parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            FuseLazyPartInfo::create(0, ("s0".to_string(), 1)),
            FuseLazyPartInfo::create(1, ("s1".to_string(), 1)),
        ]);
        let (placed, affinity) = scan_cache_affinity(8, &parts);
        assert_eq!(placed.kind, PartitionsShuffleKind::Mod);
        assert_eq!(affinity.parts_per_round, 0);
    }
}
