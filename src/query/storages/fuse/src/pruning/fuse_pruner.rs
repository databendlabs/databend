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

use std::cmp::max;
use std::collections::HashSet;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;

use databend_common_base::base::WatchNotify;
use databend_common_base::runtime::GlobalPruningRuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::PruningStatistics;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReadPartitionsPruningMode;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnId;
use databend_common_expression::SEGMENT_NAME_COL_NAME;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_metrics::storage::metrics_inc_blocks_topn_pruning_after;
use databend_common_metrics::storage::metrics_inc_blocks_topn_pruning_before;
use databend_common_metrics::storage::metrics_inc_bytes_block_topn_pruning_after;
use databend_common_metrics::storage::metrics_inc_bytes_block_topn_pruning_before;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::DefaultExprBinder;
use databend_storages_common_index::NgramArgs;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::InternalColumnPruner;
use databend_storages_common_pruner::Limiter;
use databend_storages_common_pruner::LimiterPrunerCreator;
use databend_storages_common_pruner::ProjectedVirtualPath;
use databend_storages_common_pruner::ProjectedVirtualSegmentSchema;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_pruner::TopNPruner;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use log::info;
use log::warn;
use opendal::Operator;
use parking_lot::Mutex;
use rand::distributions::Bernoulli;
use rand::distributions::Distribution;
use rand::prelude::SliceRandom;
use rand::thread_rng;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use crate::io::BloomIndexRebuilder;
use crate::io::TableFileOwner;
use crate::operations::DeletedSegmentInfo;
use crate::pruning::BlockPruner;
use crate::pruning::BloomPruner;
use crate::pruning::BloomPrunerCreator;
use crate::pruning::FullDeletionMatcher;
use crate::pruning::FusePruningStatistics;
use crate::pruning::InvertedIndexPruner;
use crate::pruning::PartitionPruner;
use crate::pruning::PartitionPruningInfo;
use crate::pruning::PrewhereAllTrue;
use crate::pruning::PruningCostController;
use crate::pruning::PruningCostKind;
use crate::pruning::SegmentLocation;
use crate::pruning::SpatialIndexPruner;
use crate::pruning::VectorIndexPruner;
use crate::pruning::VirtualColumnPruner;
use crate::pruning::segment_pruner::SegmentPruner;
use crate::pruning_pipeline::ExtractSegmentTransform;

const SMALL_DATASET_SAMPLE_THRESHOLD: usize = 100;

use databend_common_catalog::plan::VirtualPredicateRef;
use databend_storages_common_cache::CachePolicy;

/// Where the batch pruning paths (`FusePruner::pruning`, bloom / inverted /
/// vector index block pruning, recluster) of a query run.
enum PruningRuntime {
    /// The process-wide pruning runtime, set up with the global services.
    Global(Arc<Runtime>),
    /// A runtime of `max_threads` threads for this query, where the global
    /// services are not set up or the query may use fewer threads than the
    /// global runtime has. It is created on first use: the pipeline based
    /// pruning without index pruners never touches it.
    Query {
        threads: usize,
        runtime: Mutex<Option<Arc<Runtime>>>,
    },
}

impl PruningRuntime {
    fn create(ctx: &Arc<dyn TableContext>) -> Result<Self> {
        let threads = ctx.get_settings().get_max_threads()? as usize;
        // On the global runtime only the I/O limit (`pruning_semaphore`) bounds the
        // pruning tasks of a query, and they also search indexes on the CPU. A query
        // limited to fewer threads, e.g. by a workload group, keeps its own runtime
        // so that this work stays within `max_threads`.
        if let Some(runtime) = GlobalPruningRuntime::try_instance()
            && threads >= runtime.inner().metrics().num_workers()
        {
            return Ok(PruningRuntime::Global(runtime));
        }
        Ok(PruningRuntime::Query {
            threads,
            runtime: Mutex::new(None),
        })
    }

    fn get(&self) -> Result<Arc<Runtime>> {
        match self {
            PruningRuntime::Global(runtime) => Ok(runtime.clone()),
            PruningRuntime::Query { threads, runtime } => {
                let mut runtime = runtime.lock();
                if let Some(runtime) = runtime.as_ref() {
                    return Ok(runtime.clone());
                }
                let created = Arc::new(Runtime::with_worker_threads(
                    *threads,
                    Some("pruning-worker".to_owned()),
                )?);
                *runtime = Some(created.clone());
                Ok(created)
            }
        }
    }
}

pub struct PruningContext {
    pub ctx: Arc<dyn TableContext>,
    /// The table being pruned, named in the error of a missing segment or block file.
    pub file_owner: Arc<TableFileOwner>,
    pub dal: Operator,
    pruning_runtime: PruningRuntime,
    pub pruning_semaphore: Arc<Semaphore>,

    pub limit_pruner: Arc<dyn Limiter + Send + Sync>,
    pub range_pruner: Arc<dyn RangePruner + Send + Sync>,
    /// Finds the blocks where the prewhere filter is true for every row, if the scan has one.
    pub prewhere_all_true: Option<Arc<PrewhereAllTrue>>,
    pub bloom_pruner: Option<Arc<dyn BloomPruner + Send + Sync>>,
    pub partition_pruner: Option<PartitionPruner>,
    pub internal_column_pruner: Option<Arc<InternalColumnPruner>>,
    pub inverted_index_pruner: Option<Arc<InvertedIndexPruner>>,
    pub virtual_column_pruner: Option<Arc<VirtualColumnPruner>>,
    pub spatial_index_pruner: Option<Arc<SpatialIndexPruner>>,

    /// All virtual paths requested by the query, including precomputed lookup
    /// prefixes. Used to project each segment's virtual schema once before
    /// pruning its blocks.
    pub virtual_column_paths: Option<Arc<[(ColumnId, ProjectedVirtualPath)]>>,

    /// Virtual columns referenced by the pushed-down filter. Used to build
    /// block-local range statistics for virtual column range pruning.
    pub virtual_predicate_refs: Option<Arc<[VirtualPredicateRef]>>,

    pub pruning_stats: Arc<FusePruningStatistics>,
    pub pruning_cost: PruningCostController,
}

impl PruningContext {
    pub fn project_virtual_segment_schema(
        &self,
        schema: Option<&VirtualSegmentSchema>,
    ) -> Option<Arc<ProjectedVirtualSegmentSchema>> {
        let schema = schema?;
        let requested_paths = self.virtual_column_paths.as_deref()?;
        Some(Arc::new(ProjectedVirtualSegmentSchema::project(
            schema,
            requested_paths,
        )))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_create(
        ctx: &Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        dal: Operator,
        table_schema: TableSchemaRef,
        push_down: &Option<PushDownInfo>,
        partition_pruning_info: Option<PartitionPruningInfo>,
        bloom_index_cols: BloomIndexColumns,
        ngram_args: Vec<NgramArgs>,
        spatial_index_columns: HashSet<ColumnId>,
        max_concurrency: usize,
        bloom_index_builder: Option<BloomIndexRebuilder>,
    ) -> Result<Arc<PruningContext>> {
        let func_ctx = ctx.get_function_context()?;
        let collect_pruning_cost =
            matches!(ctx.get_query_kind(), QueryKind::Explain | QueryKind::Query);

        let filter_expr = push_down.as_ref().and_then(|extra| {
            extra
                .effective_filters(&BUILTIN_FUNCTIONS)
                .map(|f| f.filter.as_expr(&BUILTIN_FUNCTIONS))
        });
        let partition_pruner = PartitionPruner::try_create(
            func_ctx.clone(),
            filter_expr.as_ref(),
            partition_pruning_info,
        );

        // Limit pruner.
        // if there are ordering/filter clause, ignore limit, even it has been pushed down
        let limit = push_down
            .as_ref()
            .filter(|p| p.order_by.is_empty() && p.filters.is_none() && p.secure_filters.is_none())
            .and_then(|p| p.limit);

        // prepare the limiter. in case that limit is none, an unlimited limiter will be returned
        let limit_pruner = LimiterPrunerCreator::create(limit);

        let mut default_exprs_binder = DefaultExprBinder::try_new(ctx.clone())?;

        let prewhere = push_down.as_ref().and_then(|extra| extra.prewhere.as_ref());
        let prewhere_expr = prewhere.map(|prewhere| prewhere.filter.as_expr(&BUILTIN_FUNCTIONS));
        let default_stats: StatisticsOfColumns = filter_expr
            .iter()
            .chain(prewhere_expr.iter())
            .flat_map(|f| f.column_refs())
            .filter_map(|(name, _)| {
                let field = table_schema.field_with_name(&name).ok()?;
                // A STORED computed column absent from a legacy block is evaluated from
                // its base columns on read rather than filled with its type default, so
                // substituting default_stats would falsely prune or short-circuit legacy blocks.
                if field.computed_expr().is_some() {
                    return None;
                }
                let default_scalar = default_exprs_binder
                    .get_missing_scalar(&table_schema, field)
                    .ok()?;

                let stats =
                    ColumnStatistics::new(default_scalar.clone(), default_scalar, 0, 0, Some(1));
                Some((field.column_id(), stats))
            })
            .collect();

        // Range filter.
        // if filter_expression is none, an dummy pruner will be returned, which prunes nothing
        let range_pruner = RangePrunerCreator::try_create_with_default_stats(
            func_ctx.clone(),
            &table_schema,
            filter_expr.as_ref(),
            default_stats.clone(),
        )?;
        let prewhere_all_true = PrewhereAllTrue::try_create(
            func_ctx.clone(),
            &table_schema,
            prewhere,
            filter_expr.as_ref(),
            default_stats,
        )?
        .map(Arc::new);

        let pruning_stats = Arc::new(FusePruningStatistics::default());
        let pruning_cost = PruningCostController::new(pruning_stats.clone(), collect_pruning_cost);

        // Bloom pruner.
        // None will be returned, if filter is not applicable (e.g. unsuitable filter expression, index not available, etc.)
        let lightweight_pruning = push_down.as_ref().is_some_and(|push_down| {
            push_down.read_partitions_pruning_mode == ReadPartitionsPruningMode::Lightweight
        });
        let read_settings = ReadSettings::from_ctx(ctx)?;
        let bloom_pruner = if lightweight_pruning {
            None
        } else {
            BloomPrunerCreator::create(
                func_ctx.clone(),
                &table_schema,
                dal.clone(),
                read_settings,
                ctx.cache_policy(),
                filter_expr.as_ref(),
                bloom_index_cols,
                ngram_args,
                bloom_index_builder,
                pruning_cost.clone(),
            )?
        };

        // inverted index pruner, used to search matched rows in block
        let inverted_index_pruner = if lightweight_pruning {
            None
        } else {
            InvertedIndexPruner::try_create(
                dal.clone(),
                read_settings,
                ctx.cache_policy(),
                push_down,
            )?
        };

        // virtual column pruner, used to read virtual column metas and ignore source columns.
        let virtual_column_pruner = if lightweight_pruning {
            None
        } else {
            VirtualColumnPruner::try_create(
                dal.clone(),
                ctx.cache_policy(),
                push_down,
                &table_schema,
            )?
        };

        let virtual_column_paths: Option<Arc<[(ColumnId, ProjectedVirtualPath)]>> = push_down
            .as_ref()
            .and_then(|push_down| push_down.virtual_column.as_ref())
            .map(|virtual_column| {
                let mut seen = HashSet::with_capacity(virtual_column.virtual_column_fields.len());
                let mut paths = Vec::with_capacity(virtual_column.virtual_column_fields.len());
                for field in &virtual_column.virtual_column_fields {
                    if !seen.insert((field.source_column_id, &field.key_paths)) {
                        continue;
                    }
                    paths.push((
                        field.source_column_id,
                        ProjectedVirtualPath::new(&field.key_paths),
                    ));
                }
                paths
            })
            .filter(|paths| !paths.is_empty())
            .map(Arc::from);
        let virtual_predicate_refs = push_down
            .as_ref()
            .map(|push_down| push_down.virtual_predicate_refs(filter_expr.as_ref()))
            .filter(|refs| !refs.is_empty())
            .map(Arc::from);

        let spatial_index_pruner = if lightweight_pruning {
            None
        } else {
            SpatialIndexPruner::create(
                func_ctx.clone(),
                &table_schema,
                filter_expr.as_ref(),
                &spatial_index_columns,
                dal.clone(),
                ReadSettings::from_ctx(ctx)?,
                ctx.cache_policy(),
            )?
        };

        // Internal column pruner, if there are predicates using internal columns,
        // we can use them to prune segments and blocks.
        let internal_column_pruner =
            InternalColumnPruner::try_create(func_ctx, filter_expr.as_ref());

        let pruning_semaphore = Arc::new(Semaphore::new(max_concurrency));
        let pruning_ctx = Arc::new(PruningContext {
            ctx: ctx.clone(),
            file_owner,
            dal,
            pruning_runtime: PruningRuntime::create(ctx)?,
            pruning_semaphore,
            limit_pruner,
            range_pruner,
            prewhere_all_true,
            bloom_pruner,
            partition_pruner,
            internal_column_pruner,
            inverted_index_pruner,
            virtual_column_pruner,
            spatial_index_pruner,
            virtual_column_paths,
            virtual_predicate_refs,
            pruning_stats,
            pruning_cost,
        });
        Ok(pruning_ctx)
    }

    /// The runtime of the batch pruning paths, see [`PruningRuntime`].
    pub fn pruning_runtime(&self) -> Result<Arc<Runtime>> {
        self.pruning_runtime.get()
    }

    /// Fails once the query is aborted. The pruning tasks check it before their
    /// I/O and CPU bound steps: nothing else stops them, and on the runtime
    /// shared by the queries they would keep its threads from the other queries.
    pub fn check_aborting(&self) -> Result<()> {
        self.ctx.check_aborting().with_context(|| "query aborted")?;
        // A query that is stopped while it is planned is only notified.
        if self.ctx.get_abort_notify().has_notified() {
            return Err(ErrorCode::aborting());
        }
        Ok(())
    }

    /// Runs the block pruning `tasks` on the pruning runtime, one permit of
    /// `semaphore` each, and returns their results in order. The query being
    /// aborted fails it at once, and aborts the tasks that are not finished.
    pub async fn run_tasks<F, Fut, T>(
        &self,
        semaphore: Arc<Semaphore>,
        tasks: impl IntoIterator<Item = F>,
    ) -> Result<Vec<T>>
    where
        F: FnOnce(OwnedSemaphorePermit) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let runtime = self.pruning_runtime()?;
        let results = run_tasks(&runtime, semaphore, self.ctx.get_abort_notify(), tasks).await?;
        // An aborted query has not pruned all its blocks.
        self.check_aborting()?;
        Ok(results)
    }
}

/// A query that is stopped while it is planned is only notified: nothing drops
/// the future that joins its tasks. Waiting for the notification does, and the
/// tasks are aborted with it.
async fn run_tasks<F, Fut, T>(
    runtime: &Runtime,
    semaphore: Arc<Semaphore>,
    abort_notify: Arc<WatchNotify>,
    tasks: impl IntoIterator<Item = F>,
) -> Result<Vec<T>>
where
    F: FnOnce(OwnedSemaphorePermit) -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let notified = pin!(abort_notify.notified());
    let join = pin!(async {
        let handles = runtime
            .try_spawn_batch_with_owned_semaphore(semaphore, tasks)
            .await?;
        Runtime::try_join_all(handles)
            .await
            .map_err(|e| ErrorCode::StorageOther(format!("block pruning failure, {e}")))
    });
    match futures::future::select(notified, join).await {
        futures::future::Either::Left(((), _)) => Err(ErrorCode::aborting()),
        futures::future::Either::Right((res, _)) => res?.into_iter().collect(),
    }
}

pub(crate) struct PrunedSegmentBlocks {
    pub location: SegmentLocation,
    pub segment_info: Arc<CompactSegmentInfo>,
    pub all_block_metas: Arc<Vec<Arc<BlockMeta>>>,
    pub surviving_blocks: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
}

pub struct FusePruner {
    max_concurrency: usize,
    pub table_schema: TableSchemaRef,
    pub pruning_ctx: Arc<PruningContext>,
    pub push_down: Option<PushDownInfo>,
    /// Detects the segments and blocks the deletion pruning deletes as a whole.
    pub full_deletion_matcher: FullDeletionMatcher,
    pub deleted_segments: Vec<DeletedSegmentInfo>,
    /// The vector cluster key column and the cluster key id: its vector TopN may use
    /// a centroid budget.
    pub vector_cluster_column: Option<(ColumnId, u32)>,
    pub(crate) block_thresholds: BlockThresholds,
}

impl FusePruner {
    // Create normal fuse pruner.
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        ctx: &Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        dal: Operator,
        table_schema: TableSchemaRef,
        push_down: &Option<PushDownInfo>,
        partition_pruning_info: Option<PartitionPruningInfo>,
        bloom_index_cols: BloomIndexColumns,
        ngram_args: Vec<NgramArgs>,
        spatial_index_columns: HashSet<ColumnId>,
        bloom_index_builder: Option<BloomIndexRebuilder>,
    ) -> Result<Self> {
        Self::create_with_options(
            ctx,
            file_owner,
            dal,
            table_schema,
            push_down,
            partition_pruning_info,
            bloom_index_cols,
            ngram_args,
            spatial_index_columns,
            bloom_index_builder,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn create_with_options(
        ctx: &Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        dal: Operator,
        table_schema: TableSchemaRef,
        push_down: &Option<PushDownInfo>,
        partition_pruning_info: Option<PartitionPruningInfo>,
        bloom_index_cols: BloomIndexColumns,
        ngram_args: Vec<NgramArgs>,
        spatial_index_columns: HashSet<ColumnId>,
        bloom_index_builder: Option<BloomIndexRebuilder>,
    ) -> Result<Self> {
        let max_concurrency = {
            let max_io_requests = ctx.get_settings().get_max_storage_io_requests()? as usize;
            // Prevent us from miss-configured max_storage_io_requests setting, e.g. 0
            let v = std::cmp::max(max_io_requests, 10);
            if v > max_io_requests {
                warn!(
                    "max_io_requests setting too low ({}), automatically increased to {} for optimal performance",
                    max_io_requests, v
                )
            }
            v
        };

        info!(
            "Pruning max concurrency configured to {} threads",
            max_concurrency
        );

        let pruning_ctx = PruningContext::try_create(
            ctx,
            file_owner,
            dal,
            table_schema.clone(),
            push_down,
            partition_pruning_info,
            bloom_index_cols,
            ngram_args,
            spatial_index_columns,
            max_concurrency,
            bloom_index_builder,
        )?;

        Ok(FusePruner {
            max_concurrency,
            table_schema,
            push_down: push_down.clone(),
            pruning_ctx,
            full_deletion_matcher: FullDeletionMatcher::default(),
            deleted_segments: vec![],
            vector_cluster_column: None,
            block_thresholds: BlockThresholds::default(),
        })
    }

    #[async_backtrace::framed]
    pub async fn read_pruning(
        &mut self,
        segment_locs: Vec<SegmentLocation>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        self.pruning(segment_locs, false).await
    }

    #[async_backtrace::framed]
    pub async fn delete_pruning(
        &mut self,
        segment_locs: Vec<SegmentLocation>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        self.pruning(segment_locs, true).await
    }

    /// Single-pass segment + block pruning for `REFRESH ... WHERE <expr>`:
    /// reads each candidate `CompactSegmentInfo` at most once under `policy`, skips
    /// `BlockMeta` decoding on segments rejected by segment-level pruning, and retains
    /// the loaded `(CompactSegmentInfo, all_block_metas)` alongside surviving blocks.
    #[async_backtrace::framed]
    pub(crate) async fn refresh_pruning(
        &mut self,
        mut segment_locs: Vec<SegmentLocation>,
        policy: CachePolicy,
    ) -> Result<Vec<PrunedSegmentBlocks>> {
        if segment_locs.is_empty() {
            return Ok(Vec::new());
        }
        let policy = policy.at_most(self.pruning_ctx.ctx.cache_policy());
        let segment_pruner = SegmentPruner::create(
            self.pruning_ctx.clone(),
            self.table_schema.clone(),
            Default::default(),
        )?;
        let block_pruner = Arc::new(BlockPruner::create(self.pruning_ctx.clone())?);
        let pruning_runtime = self.pruning_ctx.pruning_runtime()?;

        let mut remain = segment_locs.len() % self.max_concurrency;
        let batch_size = segment_locs.len() / self.max_concurrency;
        let mut works = Vec::with_capacity(self.max_concurrency.min(segment_locs.len()));

        while !segment_locs.is_empty() {
            let gap_size = std::cmp::min(1, remain);
            let cur_batch_size = batch_size + gap_size;
            remain -= gap_size;

            let mut batch = segment_locs.drain(0..cur_batch_size).collect::<Vec<_>>();
            works.push(pruning_runtime.spawn({
                let block_pruner = block_pruner.clone();
                let segment_pruner = segment_pruner.clone();
                let pruning_ctx = self.pruning_ctx.clone();
                let pruning_cost = self.pruning_ctx.pruning_cost.clone();

                async move {
                    if let Some(internal_column_pruner) = &pruning_ctx.internal_column_pruner {
                        batch.retain(|segment| {
                            internal_column_pruner
                                .should_keep(SEGMENT_NAME_COL_NAME, &segment.location.0)
                        });
                    }
                    let pruned_segments = segment_pruner.pruning_with_policy(batch, policy).await?;
                    let mut res = Vec::with_capacity(pruned_segments.len());
                    for (location, info) in pruned_segments {
                        pruning_ctx.check_aborting()?;
                        let all_block_metas = ExtractSegmentTransform::extract_block_metas(
                            &location.location.0,
                            &info,
                            policy,
                            &pruning_cost,
                        )?;
                        let projected_virtual_schema = pruning_ctx.project_virtual_segment_schema(
                            info.summary.virtual_segment_schema.as_ref(),
                        );
                        let mut surviving_blocks = block_pruner
                            .pruning(
                                location.clone(),
                                all_block_metas.clone(),
                                projected_virtual_schema,
                            )
                            .await?;
                        if surviving_blocks.is_empty() {
                            continue;
                        }
                        surviving_blocks.sort_unstable_by_key(|(idx, _)| idx.block_idx);
                        res.push(PrunedSegmentBlocks {
                            location,
                            segment_info: info,
                            all_block_metas,
                            surviving_blocks,
                        });
                    }
                    Result::<_>::Ok(res)
                }
            }));
        }

        let workers = Runtime::try_join_all(works).await?;
        let mut segments = Vec::new();
        for worker in workers {
            segments.extend(worker?);
        }

        if self
            .push_down
            .as_ref()
            .is_some_and(|p| p.limit.is_some() || p.vector_index.is_some())
            && !segments.is_empty()
        {
            let metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)> = segments
                .iter()
                .flat_map(|s| s.surviving_blocks.iter().cloned())
                .collect();
            let metas = self.topn_pruning(metas)?;
            let metas = self.vector_pruning(metas).await?;
            let keep: HashSet<(usize, usize)> = metas
                .into_iter()
                .map(|(idx, _)| (idx.segment_idx, idx.block_idx))
                .collect();
            for seg in &mut segments {
                seg.surviving_blocks
                    .retain(|(idx, _)| keep.contains(&(idx.segment_idx, idx.block_idx)));
            }
            segments.retain(|seg| !seg.surviving_blocks.is_empty());
        }

        Ok(segments)
    }

    // Pruning chain:
    // segment pruner -> block pruner -> topn pruner
    #[async_backtrace::framed]
    pub async fn pruning(
        &mut self,
        mut segment_locs: Vec<SegmentLocation>,
        delete_pruning: bool,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        // Segment pruner.
        let segment_pruner = SegmentPruner::create(
            self.pruning_ctx.clone(),
            self.table_schema.clone(),
            Default::default(),
        )?;
        let block_pruner = Arc::new(BlockPruner::create(self.pruning_ctx.clone())?);
        let pruning_runtime = self.pruning_ctx.pruning_runtime()?;

        let mut remain = segment_locs.len() % self.max_concurrency;
        let batch_size = segment_locs.len() / self.max_concurrency;
        let mut works = Vec::with_capacity(self.max_concurrency);

        while !segment_locs.is_empty() {
            let gap_size = std::cmp::min(1, remain);
            let batch_size = batch_size + gap_size;
            remain -= gap_size;

            let mut batch = segment_locs.drain(0..batch_size).collect::<Vec<_>>();
            let full_deletion_matcher = self.full_deletion_matcher.clone();
            works.push(pruning_runtime.spawn({
                let block_pruner = block_pruner.clone();
                let segment_pruner = segment_pruner.clone();
                let pruning_ctx = self.pruning_ctx.clone();
                let push_down = self.push_down.clone();
                let pruning_cost = self.pruning_ctx.pruning_cost.clone();

                async move {
                    // Build pruning tasks.
                    if let Some(internal_column_pruner) = &pruning_ctx.internal_column_pruner {
                        batch = batch
                            .into_iter()
                            .filter(|segment| {
                                internal_column_pruner
                                    .should_keep(SEGMENT_NAME_COL_NAME, &segment.location.0)
                            })
                            .collect::<Vec<_>>();
                    }

                    let mut res = vec![];
                    let mut deleted_segments = vec![];
                    let pruned_segments = segment_pruner.pruning(batch).await?;

                    if delete_pruning {
                        for (segment_location, compact_segment_info) in &pruned_segments {
                            pruning_ctx.check_aborting()?;
                            if full_deletion_matcher.matches_segment(
                                &segment_location.location.0,
                                &compact_segment_info.summary,
                            ) {
                                deleted_segments.push(DeletedSegmentInfo {
                                    index: segment_location.segment_idx,
                                    summary: compact_segment_info.summary.clone(),
                                });
                                continue;
                            }
                            // do not populate the block meta cache for deletion operations,
                            // since block metas touched by deletion are not likely to
                            // be accessed soon.
                            let block_metas = ExtractSegmentTransform::extract_block_metas(
                                &segment_location.location.0,
                                compact_segment_info,
                                CachePolicy::READ_ONLY.at_most(pruning_ctx.ctx.cache_policy()),
                                &pruning_cost,
                            )?;
                            let projected_virtual_schema = pruning_ctx
                                .project_virtual_segment_schema(
                                    compact_segment_info.summary.virtual_segment_schema.as_ref(),
                                );
                            res.extend(
                                block_pruner
                                    .pruning(
                                        segment_location.clone(),
                                        block_metas,
                                        projected_virtual_schema,
                                    )
                                    .await?,
                            );
                        }
                    } else {
                        let sample_probability = table_sample(&push_down)?;
                        for (location, info) in pruned_segments {
                            pruning_ctx.check_aborting()?;
                            let mut block_metas = ExtractSegmentTransform::extract_block_metas(
                                &location.location.0,
                                &info,
                                pruning_ctx.ctx.cache_policy(),
                                &pruning_cost,
                            )?;
                            if let Some(probability) = sample_probability {
                                if block_metas.len() <= SMALL_DATASET_SAMPLE_THRESHOLD {
                                    // Deterministic sampling for small datasets
                                    // Ensure at least one block is sampled for small datasets
                                    let sample_size = max(
                                        1,
                                        (block_metas.len() as f64 * probability).round() as usize,
                                    );
                                    let mut rng = thread_rng();
                                    block_metas = Arc::new(
                                        block_metas
                                            .choose_multiple(&mut rng, sample_size)
                                            .cloned()
                                            .collect(),
                                    );
                                } else {
                                    // Random sampling for larger datasets
                                    let mut sample_block_metas =
                                        Vec::with_capacity(block_metas.len());
                                    let mut rng = thread_rng();
                                    let bernoulli = Bernoulli::new(probability).unwrap();
                                    for block in block_metas.iter() {
                                        if bernoulli.sample(&mut rng) {
                                            sample_block_metas.push(block.clone());
                                        }
                                    }
                                    // Ensure at least one block is sampled for large datasets too
                                    if sample_block_metas.is_empty() && !block_metas.is_empty() {
                                        // Safe to unwrap, because we've checked that block_metas is not empty
                                        sample_block_metas
                                            .push(block_metas.choose(&mut rng).unwrap().clone());
                                    }
                                    block_metas = Arc::new(sample_block_metas);
                                }
                            }
                            let projected_virtual_schema = pruning_ctx
                                .project_virtual_segment_schema(
                                    info.summary.virtual_segment_schema.as_ref(),
                                );
                            res.extend(
                                block_pruner
                                    .pruning(
                                        location.clone(),
                                        block_metas,
                                        projected_virtual_schema,
                                    )
                                    .await?,
                            );
                        }
                    }
                    Result::<_>::Ok((res, deleted_segments))
                }
            }));
        }

        let workers = Runtime::try_join_all(works).await?;

        let mut metas = vec![];
        for worker in workers {
            let mut res = worker?;
            metas.extend(res.0);
            self.deleted_segments.append(&mut res.1);
        }
        if delete_pruning {
            Ok(metas)
        } else {
            // Todo:: for now, all operation (contains other mutation other than delete, like select,update etc.)
            // will get here, we can prevent other mutations like update and so on.
            // TopN pruner.
            let metas = self.topn_pruning(metas)?;
            self.vector_pruning(metas).await
        }
    }

    #[async_backtrace::framed]
    pub async fn stream_pruning(
        &mut self,
        mut block_metas: Vec<Arc<BlockMeta>>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let mut remain = block_metas.len() % self.max_concurrency;
        let batch_size = block_metas.len() / self.max_concurrency;
        let mut works = Vec::with_capacity(self.max_concurrency);
        let block_pruner = Arc::new(BlockPruner::create(self.pruning_ctx.clone())?);
        let pruning_runtime = self.pruning_ctx.pruning_runtime()?;
        let mut segment_idx = 0;

        while !block_metas.is_empty() {
            let gap_size = std::cmp::min(1, remain);
            let batch_size = batch_size + gap_size;
            remain -= gap_size;

            let batch = block_metas.drain(0..batch_size).collect::<Vec<_>>();
            works.push(pruning_runtime.spawn({
                let block_pruner = block_pruner.clone();
                async move {
                    block_pruner.pruning_ctx.check_aborting()?;
                    // Build pruning tasks.
                    let res = block_pruner
                        .pruning(
                            // unused segment location.
                            SegmentLocation {
                                segment_idx,
                                location: ("".to_string(), 0),
                                snapshot_loc: None,
                            },
                            Arc::new(batch),
                            // Change-tracking stream pruning receives detached block metadata
                            // without its segment summary, so no segment projection is available.
                            // Virtual-column pruning remains conservative and uses footer/source
                            // fallback instead of assuming segment-local IDs.
                            None,
                        )
                        .await?;

                    Result::<_>::Ok(res)
                }
            }));
            segment_idx += 1;
        }

        let workers = Runtime::try_join_all(works).await?;

        let mut metas = vec![];
        for worker in workers {
            let res = worker?;
            metas.extend(res);
        }
        let metas = self.topn_pruning(metas)?;
        self.vector_pruning(metas).await
    }

    #[async_backtrace::framed]
    pub async fn refine_pruned_blocks(
        &self,
        block_metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let block_pruner = BlockPruner::create(self.pruning_ctx.clone())?;
        let metas = block_pruner.refine_pruning(block_metas).await?;
        let metas = self.topn_pruning(metas)?;
        self.vector_pruning(metas).await
    }

    // topn pruner:
    // If the filter is fully answered by the inverted index and there is a
    // limit, prune blocks by the exact matched row counts. Value-statistics
    // TopN pruning is left to the runtime TopN filter.
    fn topn_pruning(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let push_down = self.push_down.clone();
        if push_down
            .as_ref()
            .filter(|p| {
                p.limit.is_some() && p.secure_filters.is_none() && p.filter_only_use_index()
            })
            .is_some()
        {
            // Perf.
            {
                let block_size = metas.iter().map(|(_, m)| m.block_size).sum();
                metrics_inc_blocks_topn_pruning_before(metas.len() as u64);
                metrics_inc_bytes_block_topn_pruning_before(block_size);
                self.pruning_ctx
                    .pruning_stats
                    .set_blocks_topn_pruning_before(metas.len() as u64);
            }

            let schema = self.table_schema.clone();
            let push_down = push_down.as_ref().unwrap();
            let limit = push_down.limit.unwrap();
            let sort = push_down.order_by.clone();
            let topn_pruner = TopNPruner::create(schema, sort, limit);
            let pruning_cost = self.pruning_ctx.pruning_cost.clone();
            let pruned_res = pruning_cost.measure(PruningCostKind::BlocksTopN, || {
                topn_pruner.prune(metas.clone())
            });
            let pruned_metas = pruned_res.unwrap_or(metas);

            // Perf.
            {
                let block_size = pruned_metas.iter().map(|(_, m)| m.block_size).sum();
                metrics_inc_blocks_topn_pruning_after(pruned_metas.len() as u64);
                metrics_inc_bytes_block_topn_pruning_after(block_size);
                self.pruning_ctx
                    .pruning_stats
                    .set_blocks_topn_pruning_after(pruned_metas.len() as u64);
            }
            return Ok(pruned_metas);
        }
        Ok(metas)
    }

    async fn vector_pruning(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let push_down = self.push_down.clone();
        if push_down
            .as_ref()
            .filter(|p| p.vector_index.is_some())
            .is_some()
        {
            let schema = self.table_schema.clone();
            let push_down = push_down.as_ref().unwrap();
            let vector_index = push_down.vector_index.clone().unwrap();

            let vector_pruner = VectorIndexPruner::create(
                self.pruning_ctx.clone(),
                schema,
                vector_index,
                push_down,
                self.vector_cluster_column,
                self.block_thresholds,
            )?;

            let pruned_metas = vector_pruner.prune(metas.clone()).await?;
            return Ok(pruned_metas);
        }
        Ok(metas)
    }

    // Pruning stats.
    pub fn pruning_stats(&self) -> PruningStatistics {
        let stats = self.pruning_ctx.pruning_stats.clone();

        let segments_read_cost = stats.get_segments_read_cost();
        let segments_decompress_cost = stats.get_segments_decompress_cost();

        let segments_zone_map_pruning_before =
            stats.get_segments_zone_map_pruning_before() as usize;
        let segments_zone_map_pruning_after = stats.get_segments_zone_map_pruning_after() as usize;
        let segments_zone_map_pruning_cost = stats.get_segments_zone_map_pruning_cost();

        let segments_range_pruning_before = stats.get_segments_range_pruning_before() as usize;
        let segments_range_pruning_after = stats.get_segments_range_pruning_after() as usize;
        let segments_range_pruning_cost = stats.get_segments_range_pruning_cost();

        let blocks_range_pruning_before = stats.get_blocks_range_pruning_before() as usize;
        let blocks_range_pruning_after = stats.get_blocks_range_pruning_after() as usize;
        let blocks_range_pruning_cost = stats.get_blocks_range_pruning_cost();

        let blocks_bloom_pruning_before = stats.get_blocks_bloom_pruning_before() as usize;
        let blocks_bloom_pruning_after = stats.get_blocks_bloom_pruning_after() as usize;
        let blocks_bloom_pruning_cost = stats.get_blocks_bloom_pruning_cost();
        let blocks_bloom_index_read_cost = stats.get_blocks_bloom_index_read_cost();

        let blocks_inverted_index_pruning_before =
            stats.get_blocks_inverted_index_pruning_before() as usize;
        let blocks_inverted_index_pruning_after =
            stats.get_blocks_inverted_index_pruning_after() as usize;
        let blocks_inverted_index_pruning_cost = stats.get_blocks_inverted_index_pruning_cost();

        let blocks_vector_index_pruning_before =
            stats.get_blocks_vector_index_pruning_before() as usize;
        let blocks_vector_index_pruning_after =
            stats.get_blocks_vector_index_pruning_after() as usize;
        let blocks_vector_index_pruning_cost = stats.get_blocks_vector_index_pruning_cost();

        let blocks_spatial_index_pruning_before =
            stats.get_blocks_spatial_index_pruning_before() as usize;
        let blocks_spatial_index_pruning_after =
            stats.get_blocks_spatial_index_pruning_after() as usize;
        let blocks_spatial_index_pruning_cost = stats.get_blocks_spatial_index_pruning_cost();

        let blocks_topn_pruning_before = stats.get_blocks_topn_pruning_before() as usize;
        let blocks_topn_pruning_after = stats.get_blocks_topn_pruning_after() as usize;
        let blocks_topn_pruning_cost = stats.get_blocks_topn_pruning_cost();

        PruningStatistics {
            segments_read_cost,
            segments_decompress_cost,
            segments_zone_map_pruning_before,
            segments_zone_map_pruning_after,
            segments_zone_map_pruning_cost,
            segments_range_pruning_before,
            segments_range_pruning_after,
            segments_range_pruning_cost,
            blocks_range_pruning_before,
            blocks_range_pruning_after,
            blocks_range_pruning_cost,
            blocks_bloom_pruning_before,
            blocks_bloom_pruning_after,
            blocks_bloom_pruning_cost,
            blocks_bloom_index_read_cost,
            blocks_inverted_index_pruning_before,
            blocks_inverted_index_pruning_after,
            blocks_inverted_index_pruning_cost,
            blocks_vector_index_pruning_before,
            blocks_vector_index_pruning_after,
            blocks_vector_index_pruning_cost,
            blocks_spatial_index_pruning_before,
            blocks_spatial_index_pruning_after,
            blocks_spatial_index_pruning_cost,
            blocks_topn_pruning_before,
            blocks_topn_pruning_after,
            blocks_topn_pruning_cost,
        }
    }
}

pub fn table_sample(push_down_info: &Option<PushDownInfo>) -> Result<Option<f64>> {
    let mut sample_probability = None;
    if let Some(sample) = push_down_info
        .as_ref()
        .and_then(|info| info.sample.as_ref())
    {
        if let Some(block_sample_value) = sample.block_level {
            if block_sample_value > 100.0 {
                return Err(ErrorCode::SyntaxException(format!(
                    "Invalid sample value: {} exceeds maximum allowed value of 100",
                    block_sample_value
                )));
            }
            sample_probability = Some(block_sample_value / 100.0)
        }
    }
    Ok(sample_probability)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_run_tasks_caps_concurrency_and_aborts_on_notify() -> Result<()> {
        let runtime = Arc::new(Runtime::with_worker_threads(
            4,
            Some("pruning-test".to_owned()),
        )?);
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let tasks = (0..4).map(|i| {
            let active = active.clone();
            let peak = peak.clone();
            move |permit| async move {
                let _permit = permit;
                let cur = active.fetch_add(1, SeqCst) + 1;
                peak.fetch_max(cur, SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                active.fetch_sub(1, SeqCst);
                Ok(i)
            }
        });
        let res = run_tasks(
            &runtime,
            Arc::new(Semaphore::new(1)),
            Arc::new(WatchNotify::new()),
            tasks,
        )
        .await?;
        assert_eq!(res, vec![0, 1, 2, 3]);
        assert_eq!(peak.load(SeqCst), 1);

        // Stopping an HTTP query in Starting state notifies `abort_notify`
        // without dropping the outer future; in-flight tasks must still abort.
        let abort_notify = Arc::new(WatchNotify::new());
        let task_alive = Arc::new(());
        let held = task_alive.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let tasks = std::iter::once(move |permit| async move {
            let _permit = permit;
            let _held = held;
            let _ = started_tx.send(());
            std::future::pending::<Result<usize>>().await
        });
        let join = runtime.spawn({
            let runtime = runtime.clone();
            let abort_notify = abort_notify.clone();
            let semaphore = Arc::new(Semaphore::new(2));
            async move { run_tasks(&runtime, semaphore, abort_notify, tasks).await }
        });
        started_rx.await.unwrap();
        abort_notify.notify_waiters();
        let err = join.await.unwrap().unwrap_err();
        assert_eq!(err.code(), ErrorCode::ABORTED_QUERY);
        for _ in 0..100 {
            if Arc::strong_count(&task_alive) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(Arc::strong_count(&task_alive), 1);
        Ok(())
    }
}
