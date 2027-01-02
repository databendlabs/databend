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
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::base::Progress;
use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt8Type;
use databend_common_functions::topk_count::buckets::BucketCounter;
use databend_common_functions::topk_count::buckets::BucketFilter;
use databend_common_functions::topk_count::buckets::BucketPlan;
use databend_common_functions::topk_count::buckets::BucketSelection;
use databend_common_functions::topk_count::buckets::SharedBucketCounts;
use databend_common_functions::topk_count::buckets::filter_by_count_threshold;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sources::SyncSource;
use databend_common_pipeline::sources::SyncSourcer;
use databend_common_pipeline_transforms::processors::AccumulatingTransform;
use databend_common_pipeline_transforms::processors::AccumulatingTransformer;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_pipeline_transforms::processors::Transformer;
use databend_common_settings::Settings;
use databend_common_sql::Symbol;
use futures::TryStreamExt;
use parking_lot::Mutex;

use super::AggregateFinal;
use super::AggregatePartial;
use super::physical_plan::IPhysicalPlan;
use super::physical_plan::PhysicalPlan;
use super::physical_plan::PhysicalPlanCast;
use super::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelinePullingExecutor;
use crate::sessions::QueryContext;
use crate::stream::PullingExecutorStream;

/// Local, adaptive two-pass exact `u16` hash-bucket Top-K aggregation.
///
/// Its child is an unchanged exact aggregation (`AggregateFinal(AggregatePartial(input))`).
/// Pass 1 tallies 65536 L2-resident `u16` hash buckets per worker over `input` while caching
/// post-filter `DataBlock`s up to `Settings::get_heavy_hitter_cache_bytes`.
///
/// When Pass 1 completes without overflowing the cache, Pass 2 (and any fallback aggregation)
/// replays directly from the in-memory cached chunks across parallel workers — avoiding a
/// second object-store scan, decompression, and `WHERE` evaluation (`1.0x` storage I/O).
/// When Pass 1 overflows the cache, all cached blocks are freed immediately and Pass 2 rescans
/// `input` from FUSE.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct AdaptiveTopKCount {
    pub meta: PhysicalPlanMeta,
    pub fallback: PhysicalPlan,
    pub limit: usize,
    pub count_column: Symbol,
    pub has_secondary_sort: bool,
    /// Cost hint only; runtime proofs are still required for any output/filter.
    pub likely_candidates: bool,
}

#[typetag::serde]
impl IPhysicalPlan for AdaptiveTopKCount {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }
    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }
    fn children(&self) -> Box<dyn Iterator<Item = &PhysicalPlan> + '_> {
        Box::new(std::iter::once(&self.fallback))
    }
    fn children_mut(&mut self) -> Box<dyn Iterator<Item = &mut PhysicalPlan> + '_> {
        Box::new(std::iter::once(&mut self.fallback))
    }
    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        PhysicalPlan::new(Self {
            meta: self.meta.clone(),
            fallback: children.remove(0),
            limit: self.limit,
            count_column: self.count_column,
            has_secondary_sort: self.has_secondary_sort,
            likely_candidates: self.likely_candidates,
        })
    }
    fn get_desc(&self) -> Result<String> {
        Ok(format!(
            "limit {}, two-pass 65536-bucket exact Top-K or full aggregation",
            self.limit
        ))
    }
    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let aggregate = AggregateFinal::from_physical_plan(&self.fallback)
            .ok_or_else(|| ErrorCode::Internal("Adaptive Top-K requires a final aggregation"))?;
        let partial = AggregatePartial::from_physical_plan(&aggregate.input).ok_or_else(|| {
            ErrorCode::Internal("Adaptive Top-K requires a local partial aggregation")
        })?;
        let partial_schema = partial.input.output_schema()?;
        let keys = aggregate
            .group_by
            .iter()
            .map(|id| partial_schema.index_of(&id.to_string()))
            .collect::<Result<Vec<_>>>()?;
        if keys.is_empty() {
            return Err(ErrorCode::Internal(
                "Adaptive Top-K requires at least one grouping key",
            ));
        }
        let count_col_idx = aggregate
            .output_schema()?
            .index_of(&self.count_column.to_string())?;

        let ctx = builder.ctx.clone();
        let settings = builder.settings.clone();
        let input = partial.input.clone();
        let fallback = self.fallback.clone();
        let limit = self.limit;
        let has_secondary_sort = self.has_secondary_sort;
        let likely_candidates = self.likely_candidates;

        builder.main_pipeline.add_source(
            move |output| {
                Ok(ProcessorPtr::create(Box::new(
                    AdaptiveTopKCountProcessor::new(
                        output,
                        ctx.clone(),
                        settings.clone(),
                        input.clone(),
                        fallback.clone(),
                        keys.clone(),
                        count_col_idx,
                        limit,
                        has_secondary_sort,
                        likely_candidates,
                    ),
                )))
            },
            1,
        )
    }
}

/// Post-filter Pass-1 blocks, whose bytes stay reserved in the query-wide counter until they
/// are dropped.
#[derive(Debug, Default)]
struct CachedBlocks {
    blocks: Vec<DataBlock>,
    bytes: usize,
    query_bytes: Arc<AtomicUsize>,
}

impl Drop for CachedBlocks {
    fn drop(&mut self) {
        self.query_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// Bounded shared cache of post-filter Pass-1 `DataBlock`s.
///
/// All adaptive aggregations of a query reserve from one budget. The first block that does not
/// fit drops the cached blocks at once, so RAM is released before Pass 1 continues.
struct SharedPass1Cache {
    budget: usize,
    query_bytes: Arc<AtomicUsize>,
    /// `None` once a block did not fit.
    cached: Mutex<Option<CachedBlocks>>,
}

impl SharedPass1Cache {
    fn new(budget: usize, query_bytes: Arc<AtomicUsize>) -> Self {
        Self {
            budget,
            cached: Mutex::new(Some(CachedBlocks {
                blocks: vec![],
                bytes: 0,
                query_bytes: query_bytes.clone(),
            })),
            query_bytes,
        }
    }

    fn try_push(&self, block: DataBlock) {
        if block.is_empty() {
            return;
        }
        let bytes = block.memory_size().max(block.num_rows());
        let mut guard = self.cached.lock();
        let Some(cached) = guard.as_mut() else {
            return;
        };
        let reserved = self
            .query_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|used| *used <= self.budget)
            })
            .is_ok();
        if reserved {
            cached.bytes += bytes;
            cached.blocks.push(block);
        } else {
            *guard = None;
        }
    }

    /// Returns all cached blocks if Pass 1 finished without overflowing the budget.
    /// Must only be called after every Pass-1 worker has completed cleanly (never after
    /// early abort).
    fn take_if_complete(&self) -> Option<Arc<CachedBlocks>> {
        self.cached.lock().take().map(Arc::new)
    }
}

/// Pass-1 worker transform (`Event::Sync` on `QueryWorkerPool`): hashes group keys into an
/// L2-resident 128 KiB `u16` bucket table, caches post-filter blocks within budget, and
/// flushes totals into `SharedBucketCounts`.
struct BucketCountTransform {
    keys: Vec<usize>,
    counter: BucketCounter,
    cache: Arc<SharedPass1Cache>,
}

impl AccumulatingTransform for BucketCountTransform {
    const NAME: &'static str = "Pass1BucketCount";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let flat = self.counter.add_block(&block, &self.keys)?;
        // Pass 1 goes on unless enough workers signal, so the cache needs this block too.
        self.cache.try_push(block);
        if flat {
            // Wake coordinator to check if enough workers sampled a flat/unique stream.
            return Ok(vec![DataBlock::new_from_columns(vec![
                UInt8Type::from_data(vec![1]),
            ])]);
        }
        Ok(vec![])
    }

    fn on_finish(&mut self, generate_data: bool) -> Result<Vec<DataBlock>> {
        if generate_data {
            self.counter.flush();
        }
        Ok(vec![])
    }
}

/// Pass-2 worker transform (`Event::Sync` on `QueryWorkerPool`): filters rows against the
/// L1-resident 8 KiB `BucketSelection` bitset before partial aggregation.
struct BucketFilterTransform {
    keys: Vec<usize>,
    selection: Arc<BucketSelection>,
    filter: BucketFilter,
}

impl Transform for BucketFilterTransform {
    const NAME: &'static str = "Pass2BucketFilter";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        self.filter.filter_block(block, &self.keys, &self.selection)
    }
}

/// Pass-2 post-aggregate filter (`Event::Sync` on `QueryWorkerPool`): retains only groups
/// whose exact `COUNT(*)` meets the settling threshold (`outside` or `outside + 1`).
struct CountThresholdFilterTransform {
    count_col_idx: usize,
    threshold: u64,
}

impl Transform for CountThresholdFilterTransform {
    const NAME: &'static str = "Pass2CountThresholdFilter";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        filter_by_count_threshold(block, self.count_col_idx, self.threshold)
    }
}

enum State {
    /// Initial state: start Pass 1 nested executor (`Event::Async`).
    StartPass1,
    /// Awaiting Pass 1 workers (`Event::Async`, pure channel wait).
    RunningPass1 {
        stream: PullingExecutorStream,
        shared: Arc<SharedBucketCounts>,
        cache: Arc<SharedPass1Cache>,
        workers: usize,
        abort_threshold: usize,
    },
    /// Pass 1 completed cleanly: select heavy buckets on `QueryWorkerPool` (`Event::Sync`).
    SelectBuckets {
        shared: Arc<SharedBucketCounts>,
        cache: Arc<SharedPass1Cache>,
        workers: usize,
    },
    /// Start Pass 2 filtered exact aggregation executor (`Event::Async`).
    StartPass2 { selection: BucketSelection },
    /// Awaiting Pass 2 filtered exact aggregation (`Event::Async`, pure channel wait).
    RunningPass2 {
        stream: PullingExecutorStream,
        kept_blocks: VecDeque<DataBlock>,
        kept_rows: usize,
    },
    /// Pass 2 certified exact Top-K: emit buffered winning blocks downstream.
    EmittingPass2 { kept_blocks: VecDeque<DataBlock> },
    /// Start the unchanged full fallback aggregation executor (`Event::Async`).
    StartFallback,
    /// Streaming exact fallback output (`Event::Async`, pure channel wait).
    StreamingFallback { stream: PullingExecutorStream },
    /// Completed or cancelled.
    Finished,
}

/// Coordinator processor that keeps all synchronous CPU work (Pass-1 bucket hashing/tallying,
/// bucket selection, cached-block replay, Pass-2 bitmap filtering, and threshold filtering)
/// strictly on `Event::Sync` (`QueryWorkerPool`), using `Event::Async` only to spawn and
/// await nested `PullingExecutorStream`s.
struct AdaptiveTopKCountProcessor {
    output: Arc<OutputPort>,
    ctx: Arc<QueryContext>,
    settings: Arc<Settings>,
    input: PhysicalPlan,
    fallback: PhysicalPlan,
    keys: Vec<usize>,
    count_col_idx: usize,
    limit: usize,
    has_secondary_sort: bool,
    likely_candidates: bool,
    /// Complete post-filter Pass-1 blocks when they fit inside the Pass-1 cache budget.
    /// Reused by Pass 2 and (if Pass 2 fails to settle) by full fallback for 1.0x storage I/O.
    cached_blocks: Option<Arc<CachedBlocks>>,
    state: State,
    ready_block: Option<DataBlock>,
}

impl AdaptiveTopKCountProcessor {
    #[allow(clippy::too_many_arguments)]
    fn new(
        output: Arc<OutputPort>,
        ctx: Arc<QueryContext>,
        settings: Arc<Settings>,
        input: PhysicalPlan,
        fallback: PhysicalPlan,
        keys: Vec<usize>,
        count_col_idx: usize,
        limit: usize,
        has_secondary_sort: bool,
        likely_candidates: bool,
    ) -> Self {
        Self {
            output,
            ctx,
            settings,
            input,
            fallback,
            keys,
            count_col_idx,
            limit,
            has_secondary_sort,
            likely_candidates,
            cached_blocks: None,
            state: State::StartPass1,
            ready_block: None,
        }
    }

    /// Creates a child `QueryContext` with an independent partition queue over the same
    /// pinned FUSE snapshot while preserving query-level settings from `self.settings`.
    fn child_ctx(&self) -> Arc<QueryContext> {
        let ctx = QueryContext::create_from(&self.ctx);
        if self.settings.is_changed() {
            unsafe {
                ctx.get_settings()
                    .unchecked_apply_changes(self.settings.changes());
            }
        }
        ctx
    }

    fn start_pass1(
        &self,
    ) -> Result<(
        PullingExecutorStream,
        Arc<SharedBucketCounts>,
        Arc<SharedPass1Cache>,
        usize,
    )> {
        // Cancellation of an abandoned first pass may leave scan tasks winding down.
        // Each attempt needs its own partition queue over the same pinned FUSE snapshot.
        let ctx = self.child_ctx();
        let builder = PipelineBuilder::create(
            ctx.get_function_context()?,
            self.settings.clone(),
            ctx.clone(),
        );
        let mut pipelines = builder.finalize(&self.input)?;
        let shared = Arc::new(SharedBucketCounts::new());
        let cache = Arc::new(SharedPass1Cache::new(
            self.settings.get_heavy_hitter_cache_bytes()? as usize,
            self.ctx.heavy_hitter_cached_bytes(),
        ));
        let keys = self.keys.clone();
        let enable_early_abort = !self.likely_candidates;
        let shared_for_workers = shared.clone();
        let cache_for_workers = cache.clone();
        pipelines
            .main_pipeline
            .add_transform(move |input, output| {
                Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                    input,
                    output,
                    BucketCountTransform {
                        keys: keys.clone(),
                        counter: BucketCounter::new(
                            shared_for_workers.clone(),
                            keys.len(),
                            enable_early_abort,
                        ),
                        cache: cache_for_workers.clone(),
                    },
                )))
            })?;
        let workers = pipelines.main_pipeline.output_len();
        pipelines.set_max_threads(self.settings.get_max_threads()? as usize);
        let executor =
            PipelinePullingExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?;
        Ok((
            PullingExecutorStream::create(executor)?,
            shared,
            cache,
            workers,
        ))
    }

    fn start_pass2(&self, selection: BucketSelection) -> Result<PullingExecutorStream> {
        let threshold = selection.settle_threshold(self.has_secondary_sort);
        let final_agg = AggregateFinal::from_physical_plan(&self.fallback)
            .ok_or_else(|| ErrorCode::Internal("Missing adaptive final aggregation"))?;
        let partial = AggregatePartial::from_physical_plan(&final_agg.input)
            .ok_or_else(|| ErrorCode::Internal("Missing adaptive partial aggregation"))?;
        let source_plan = match &self.cached_blocks {
            Some(cached) => PhysicalPlan::new(CachedBlocksInput {
                meta: partial.input.get_meta().clone(),
                schema: partial.input.output_schema()?,
                cached: cached.clone(),
            }),
            None => partial.input.clone(),
        };
        let filtered = PhysicalPlan::new(BucketFilterInput {
            meta: partial.input.get_meta().clone(),
            input: source_plan,
            keys: self.keys.clone(),
            selection,
        });
        let partial_plan = final_agg.input.derive(vec![filtered]);
        let pass2_plan = self.fallback.derive(vec![partial_plan]);

        let ctx = self.child_ctx();
        let builder = PipelineBuilder::create(
            ctx.get_function_context()?,
            self.settings.clone(),
            ctx.clone(),
        );
        let mut pipelines = builder.finalize(&pass2_plan)?;
        let count_col_idx = self.count_col_idx;
        pipelines
            .main_pipeline
            .add_transform(move |input, output| {
                Ok(ProcessorPtr::create(Transformer::create(
                    input,
                    output,
                    CountThresholdFilterTransform {
                        count_col_idx,
                        threshold,
                    },
                )))
            })?;
        pipelines.set_max_threads(self.settings.get_max_threads()? as usize);
        let executor =
            PipelinePullingExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?;
        PullingExecutorStream::create(executor)
    }

    fn start_fallback(&mut self) -> Result<PullingExecutorStream> {
        let fallback_plan = match self.cached_blocks.take() {
            Some(cached) => {
                let final_agg = AggregateFinal::from_physical_plan(&self.fallback)
                    .ok_or_else(|| ErrorCode::Internal("Missing adaptive final aggregation"))?;
                let partial = AggregatePartial::from_physical_plan(&final_agg.input)
                    .ok_or_else(|| ErrorCode::Internal("Missing adaptive partial aggregation"))?;
                let source_plan = PhysicalPlan::new(CachedBlocksInput {
                    meta: partial.input.get_meta().clone(),
                    schema: partial.input.output_schema()?,
                    cached,
                });
                let partial_plan = final_agg.input.derive(vec![source_plan]);
                self.fallback.derive(vec![partial_plan])
            }
            None => self.fallback.clone(),
        };
        let ctx = self.child_ctx();
        let builder = PipelineBuilder::create(
            ctx.get_function_context()?,
            self.settings.clone(),
            ctx.clone(),
        );
        let mut pipelines = builder.finalize(&fallback_plan)?;
        pipelines.set_max_threads(self.settings.get_max_threads()? as usize);
        let executor =
            PipelinePullingExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?;
        PullingExecutorStream::create(executor)
    }
}

#[async_trait::async_trait]
impl Processor for AdaptiveTopKCountProcessor {
    fn name(&self) -> String {
        "AdaptiveTopKCount".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.state = State::Finished;
            self.cached_blocks = None;
            self.ready_block = None;
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(block) = self.ready_block.take() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }

        match &mut self.state {
            State::SelectBuckets { .. } => Ok(Event::Sync),
            State::StartPass1
            | State::RunningPass1 { .. }
            | State::StartPass2 { .. }
            | State::RunningPass2 { .. }
            | State::StartFallback
            | State::StreamingFallback { .. } => Ok(Event::Async),
            State::EmittingPass2 { kept_blocks } => {
                if let Some(block) = kept_blocks.pop_front() {
                    self.output.push_data(Ok(block));
                    Ok(Event::NeedConsume)
                } else {
                    self.state = State::Finished;
                    self.cached_blocks = None;
                    self.output.finish();
                    Ok(Event::Finished)
                }
            }
            State::Finished => {
                self.cached_blocks = None;
                self.output.finish();
                Ok(Event::Finished)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Finished) {
            State::SelectBuckets {
                shared,
                cache,
                workers,
            } => {
                if shared.finished_workers() != workers {
                    return Err(ErrorCode::Internal(
                        "Incomplete adaptive Top-K bucket summary",
                    ));
                }
                match shared.choose_buckets(self.limit, self.has_secondary_sort) {
                    BucketPlan::Empty => {
                        self.cached_blocks = None;
                        self.state = State::Finished;
                    }
                    BucketPlan::Selected(selection) => {
                        self.cached_blocks = cache.take_if_complete();
                        self.state = State::StartPass2 { selection };
                    }
                    BucketPlan::Fallback => {
                        self.cached_blocks = cache.take_if_complete();
                        self.state = State::StartFallback;
                    }
                }
            }
            other => {
                self.state = other;
                return Err(ErrorCode::Internal(
                    "Invalid AdaptiveTopKCount sync state transition",
                ));
            }
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        match &mut self.state {
            State::StartPass1 => {
                let (stream, shared, cache, workers) = self.start_pass1()?;
                let abort_threshold = workers.div_ceil(2).clamp(1, 4);
                self.state = State::RunningPass1 {
                    stream,
                    shared,
                    cache,
                    workers,
                    abort_threshold,
                };
            }
            State::RunningPass1 {
                stream,
                shared,
                abort_threshold,
                ..
            } => match stream.try_next().await? {
                Some(_) => {
                    if !self.likely_candidates && shared.flat_workers() >= *abort_threshold {
                        // Drop Pass-1 stream and partial cache immediately; fall back to full scan.
                        self.cached_blocks = None;
                        self.state = State::StartFallback;
                    }
                }
                None => {
                    let State::RunningPass1 {
                        shared,
                        cache,
                        workers,
                        ..
                    } = std::mem::replace(&mut self.state, State::Finished)
                    else {
                        unreachable!()
                    };
                    self.state = State::SelectBuckets {
                        shared,
                        cache,
                        workers,
                    };
                }
            },
            State::StartPass2 { .. } => {
                let State::StartPass2 { selection } =
                    std::mem::replace(&mut self.state, State::Finished)
                else {
                    unreachable!()
                };
                let stream = self.start_pass2(selection)?;
                self.state = State::RunningPass2 {
                    stream,
                    kept_blocks: VecDeque::new(),
                    kept_rows: 0,
                };
            }
            State::RunningPass2 {
                stream,
                kept_blocks,
                kept_rows,
            } => match stream.try_next().await? {
                Some(block) => {
                    if !block.is_empty() {
                        *kept_rows += block.num_rows();
                        kept_blocks.push_back(block);
                    }
                }
                None => {
                    let State::RunningPass2 {
                        kept_blocks,
                        kept_rows,
                        ..
                    } = std::mem::replace(&mut self.state, State::Finished)
                    else {
                        unreachable!()
                    };
                    if kept_rows >= self.limit {
                        self.cached_blocks = None;
                        self.state = State::EmittingPass2 { kept_blocks };
                    } else {
                        self.state = State::StartFallback;
                    }
                }
            },
            State::StartFallback => {
                let stream = self.start_fallback()?;
                self.state = State::StreamingFallback { stream };
            }
            State::StreamingFallback { stream } => match stream.try_next().await? {
                Some(block) => {
                    if !block.is_empty() {
                        self.ready_block = Some(block);
                    }
                }
                None => {
                    self.state = State::Finished;
                }
            },
            _ => {
                return Err(ErrorCode::Internal(
                    "Invalid AdaptiveTopKCount async state transition",
                ));
            }
        }
        Ok(())
    }
}

/// Lock-free work-stealing replay of cached Pass-1 post-filter `DataBlock`s across worker
/// threads (`Event::Sync` on `QueryWorkerPool`). Does not re-record scan progress.
struct SharedBlockStream {
    cached: Arc<CachedBlocks>,
    next_idx: AtomicUsize,
}

struct CachedBlocksSource {
    stream: Arc<SharedBlockStream>,
}

impl SyncSource for CachedBlocksSource {
    const NAME: &'static str = "Pass1CachedBlocksSource";
    const RECORD_SCAN_PROGRESS: bool = false;

    fn generate(&mut self) -> Result<Option<DataBlock>> {
        let idx = self.stream.next_idx.fetch_add(1, Ordering::Relaxed);
        Ok(self.stream.cached.blocks.get(idx).cloned())
    }
}

/// Execution-only in-memory replay source substituting for `partial.input` when Pass-1
/// post-filter chunks fit within the cache budget. Local-only (never serialized over RPC).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct CachedBlocksInput {
    meta: PhysicalPlanMeta,
    schema: DataSchemaRef,
    #[serde(skip)]
    cached: Arc<CachedBlocks>,
}

#[typetag::serde]
impl IPhysicalPlan for CachedBlocksInput {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }
    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }
    fn output_schema(&self) -> Result<DataSchemaRef> {
        Ok(self.schema.clone())
    }
    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(self.clone())
    }
    fn display_in_profile(&self) -> bool {
        false
    }
    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let threads = (builder.settings.get_max_threads()? as usize)
            .min(self.cached.blocks.len())
            .max(1);
        let stream = Arc::new(SharedBlockStream {
            cached: self.cached.clone(),
            next_idx: AtomicUsize::new(0),
        });
        let progress = Arc::new(Progress::create());
        builder.main_pipeline.add_source(
            move |output| {
                SyncSourcer::create(progress.clone(), output, CachedBlocksSource {
                    stream: stream.clone(),
                })
            },
            threads,
        )
    }
}

/// Execution-only bucket filter injected below the Pass-2 partial aggregation.
/// Adds no profile plan ID: the original scan/aggregation IDs remain stable.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct BucketFilterInput {
    meta: PhysicalPlanMeta,
    input: PhysicalPlan,
    keys: Vec<usize>,
    selection: BucketSelection,
}

#[typetag::serde]
impl IPhysicalPlan for BucketFilterInput {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }
    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }
    fn children(&self) -> Box<dyn Iterator<Item = &PhysicalPlan> + '_> {
        Box::new(std::iter::once(&self.input))
    }
    fn children_mut(&mut self) -> Box<dyn Iterator<Item = &mut PhysicalPlan> + '_> {
        Box::new(std::iter::once(&mut self.input))
    }
    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        PhysicalPlan::new(Self {
            meta: self.meta.clone(),
            input: children.remove(0),
            keys: self.keys.clone(),
            selection: self.selection.clone(),
        })
    }
    fn display_in_profile(&self) -> bool {
        false
    }
    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;
        let keys = self.keys.clone();
        let selection = Arc::new(self.selection.clone());
        builder.main_pipeline.add_transform(move |input, output| {
            Ok(ProcessorPtr::create(Transformer::create(
                input,
                output,
                BucketFilterTransform {
                    keys: keys.clone(),
                    selection: selection.clone(),
                    filter: BucketFilter::new(keys.len()),
                },
            )))
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::Int64Type;

    use super::*;

    fn sample_block(rows: usize) -> DataBlock {
        DataBlock::new_from_columns(vec![Int64Type::from_data(0..rows as i64)])
    }

    #[test]
    fn pass1_cache_keeps_within_budget_and_clears_on_overflow() {
        let block = sample_block(1000);
        let one_size = block.memory_size();
        assert!(one_size >= 8000);
        let query_bytes = Arc::new(AtomicUsize::new(0));

        let cache = SharedPass1Cache::new(one_size * 3, query_bytes.clone());
        for _ in 0..3 {
            cache.try_push(block.clone());
        }
        let taken = cache.take_if_complete().expect("must fit within budget");
        assert_eq!(taken.blocks.len(), 3);
        assert_eq!(query_bytes.load(Ordering::Relaxed), one_size * 3);
        drop(taken);
        assert_eq!(query_bytes.load(Ordering::Relaxed), 0);

        let cache = SharedPass1Cache::new(one_size * 2, query_bytes.clone());
        for _ in 0..3 {
            cache.try_push(block.clone());
        }
        assert_eq!(
            query_bytes.load(Ordering::Relaxed),
            0,
            "overflow must immediately drop all cached blocks"
        );
        cache.try_push(block);
        assert!(cache.take_if_complete().is_none());
    }

    #[test]
    fn pass1_caches_of_one_query_share_the_budget() {
        let block = sample_block(1000);
        let one_size = block.memory_size();
        let query_bytes = Arc::new(AtomicUsize::new(0));
        let first = SharedPass1Cache::new(one_size * 3, query_bytes.clone());
        let second = SharedPass1Cache::new(one_size * 3, query_bytes.clone());

        first.try_push(block.clone());
        first.try_push(block.clone());
        second.try_push(block.clone());
        assert_eq!(query_bytes.load(Ordering::Relaxed), one_size * 3);

        // Only the cache that overflows is dropped, and its bytes are free again.
        second.try_push(block.clone());
        assert!(second.take_if_complete().is_none());
        assert_eq!(query_bytes.load(Ordering::Relaxed), one_size * 2);
        first.try_push(block);
        assert_eq!(first.take_if_complete().unwrap().blocks.len(), 3);
        assert_eq!(query_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pass1_caches_the_block_that_signals_a_flat_sample() -> Result<()> {
        let rows = 100_000;
        let shared = Arc::new(SharedBucketCounts::new());
        let cache = Arc::new(SharedPass1Cache::new(usize::MAX, Default::default()));
        let mut transform = BucketCountTransform {
            keys: vec![0],
            counter: BucketCounter::new(shared, 1, true),
            cache: cache.clone(),
        };
        let signal = transform.transform(sample_block(rows))?;
        assert_eq!(signal.len(), 1, "a unique sample must signal");
        let cached = cache.take_if_complete().unwrap();
        let cached_rows: usize = cached.blocks.iter().map(DataBlock::num_rows).sum();
        assert_eq!(cached_rows, rows);
        Ok(())
    }
}
