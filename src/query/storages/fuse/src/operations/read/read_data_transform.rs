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
use std::future::Future;
use std::sync::Arc;

use databend_common_base::runtime::GlobalPruningRuntime;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::runtime_filter_info::RuntimeScanStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::IndexType;

use super::condition_cache;
use super::condition_cache::CachedCondition;
use super::condition_cache::ConditionKeys;
use super::parquet_data_source::BlockSource;
use super::parquet_data_source::ParquetDataSource;
use super::read_block_context::ReadBlockContext;
use super::two_phase_rf::TwoPhaseRfGate;
use super::two_phase_rf::TwoPhaseRfPlan;
use crate::FuseBlockPartInfo;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::operations::read::block_partition_meta::BlockPartitionMeta;
use crate::operations::read::data_source_with_meta::DataSourceWithMeta;
use crate::pruning::ExprRuntimePruner;
use crate::pruning::RuntimeFilterExpr;

enum TwoPhaseStage {
    Idle,
    /// Phase 1 IO completed; decode + runtime-filter probe runs on `QueryWorkerPool` (`Event::Sync`).
    EvalPhase1 {
        part: PartInfoPtr,
        rf_data: BlockReadResult,
    },
    /// Phase 1 matched at least one row; Phase 2 IO runs on `GlobalIORuntime` (`Event::Async`).
    ReadPhase2 {
        part: PartInfoPtr,
        rf_data: BlockReadResult,
    },
}

/// Turns pruned partitions into block read sources.
///
/// Partitions that only need a subset of their granules are emitted synchronously as granule
/// reads. Every other partition is read one at a time in `async_process` and emitted before the
/// next read starts, so downstream backpressure bounds both the read concurrency and the amount
/// of buffered block data.
pub struct ReadDataTransform {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,

    pending_output: VecDeque<DataBlock>,
    remaining_parts: VecDeque<PartInfoPtr>,
    async_output: Option<DataBlock>,
    phase: TwoPhaseStage,
    expr_runtime_pruner: Option<Arc<ExprRuntimePruner>>,
    two_phase_rf_gate: Arc<TwoPhaseRfGate>,
    two_phase_rf: Option<TwoPhaseRfPlan>,
    two_phase_rf_initialized: bool,

    func_ctx: FunctionContext,
    block_reader: Arc<BlockReader>,
    read_block_context: Arc<ReadBlockContext>,
    table_schema: Arc<TableSchema>,
    scan_id: IndexType,
    index_score: Option<InternalColumnType>,
    context: Arc<dyn TableContext>,
    runtime_scan_filters: RuntimeScanFilters,
    record_partitions: bool,
    /// The key of the prewhere filter in the condition cache, if it is cached.
    condition_keys: Option<ConditionKeys>,
    /// Reads only the output columns, for the blocks where the statistics show the prewhere
    /// filter true for every row (`BlockMetaIndex::prewhere_all_true`). `None` without a
    /// prewhere filter or with virtual columns, read apart from the block.
    all_true_read_block_context: Option<Arc<ReadBlockContext>>,
    /// Whether the scan outputs columns (or virtual columns), besides the internal ones.
    outputs_columns: bool,
}

impl ReadDataTransform {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        scan_id: IndexType,
        index_score: Option<InternalColumnType>,
        ctx: Arc<dyn TableContext>,
        table_schema: Arc<TableSchema>,
        block_reader: Arc<BlockReader>,
        read_block_context: Arc<ReadBlockContext>,
        all_true_read_block_context: Option<Arc<ReadBlockContext>>,
        two_phase_rf_gate: Arc<TwoPhaseRfGate>,
        record_partitions: bool,
        prewhere_info: Option<&PrewhereInfo>,
        condition_cache: bool,
        outputs_columns: bool,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
    ) -> Result<ProcessorPtr> {
        let func_ctx = ctx.get_function_context()?;
        let condition_keys = match prewhere_info {
            Some(prewhere_info) if condition_cache => condition_cache::condition_keys(
                prewhere_info,
                &block_reader.original_schema,
                &func_ctx,
            ),
            _ => None,
        };
        let runtime_scan_filters = ctx.get_runtime_scan_filters(scan_id);
        Ok(ProcessorPtr::create(Box::new(Self {
            input,
            output,
            pending_output: VecDeque::new(),
            remaining_parts: VecDeque::new(),
            async_output: None,
            phase: TwoPhaseStage::Idle,
            expr_runtime_pruner: None,
            two_phase_rf_gate,
            two_phase_rf: None,
            two_phase_rf_initialized: false,
            func_ctx,
            block_reader,
            read_block_context,
            table_schema,
            scan_id,
            index_score,
            context: ctx,
            runtime_scan_filters,
            record_partitions,
            condition_keys,
            all_true_read_block_context,
            outputs_columns,
        })))
    }

    fn ensure_two_phase_rf(&mut self) -> Result<()> {
        if !self.two_phase_rf_initialized && self.context.has_bloom_runtime_filters(self.scan_id) {
            self.two_phase_rf = TwoPhaseRfPlan::try_create(
                &self.context,
                self.scan_id,
                &self.block_reader,
                &self.read_block_context,
            )?;
            self.two_phase_rf_initialized = true;
        }
        Ok(())
    }

    fn create_runtime_pruners(&self) -> Result<Arc<ExprRuntimePruner>> {
        let read_settings = self.read_block_context.read_settings();
        let settings = self.context.get_settings();
        let threshold = settings.get_inlist_runtime_bloom_prune_threshold()? as usize;
        let runtime_filters = self.context.get_runtime_filters(self.scan_id);
        let mut filter_exprs = Vec::new();
        for filter in &runtime_filters {
            filter_exprs.extend(RuntimeFilterExpr::from_entry(filter));
        }

        Ok(Arc::new(ExprRuntimePruner::new(
            self.func_ctx.clone(),
            self.table_schema.clone(),
            self.block_reader.operator(),
            read_settings,
            self.block_reader.policy,
            threshold,
            filter_exprs,
        )))
    }

    /// Runtime scan statistics of a partition, including typed virtual column statistics.
    fn scan_statistics(part_info: &FuseBlockPartInfo) -> RuntimeScanStatistics<'_> {
        let virtual_stats = part_info
            .block_meta_index
            .as_ref()
            .and_then(|index| index.virtual_block_meta.as_ref())
            .map(|meta| &meta.virtual_column_stats);
        RuntimeScanStatistics::new(part_info.columns_stat.as_ref(), virtual_stats)
            .with_row_count(Some(part_info.nums_rows as u64))
    }

    /// Awaits `fut`, or `None` once runtime filters prune the partition meanwhile.
    async fn read_with_recheck<F, T>(
        &self,
        part_info: &FuseBlockPartInfo,
        fut: F,
    ) -> Result<Option<T>>
    where
        F: Future<Output = Result<T>>,
    {
        if self.runtime_scan_filters.is_empty() {
            return Ok(Some(fut.await?));
        }
        let stats = Self::scan_statistics(part_info);
        tokio::pin!(fut);
        loop {
            // Subscribe before checking so a boundary update cannot be missed.
            let rechecks = self.runtime_scan_filters.recheck_notified();
            // `select_all` panics on empty input.
            debug_assert!(!rechecks.is_empty());
            if self.runtime_scan_filters.should_prune(stats) {
                return Ok(None);
            }

            tokio::select! {
                result = &mut fut => return Ok(Some(result?)),
                _ = futures::future::select_all(rechecks) => {}
            }
        }
    }

    async fn prune_by_runtime_filters(&self, part: &PartInfoPtr) -> Result<bool> {
        let pruner = self.expr_runtime_pruner.clone().unwrap();
        if pruner.is_empty() {
            return pruner.prune(part).await;
        }
        let runtime = GlobalPruningRuntime::try_instance()
            .ok_or_else(|| ErrorCode::Internal("the global pruning runtime is not set up"))?;
        let part = part.clone();
        let task = runtime.spawn(async move { pruner.prune(&part).await });
        Runtime::try_join_all([task]).await?.pop().unwrap()
    }

    fn classify_parts(&mut self, parts: Vec<PartInfoPtr>) -> Result<()> {
        if self.record_partitions {
            Profile::record_usize_profile(ProfileStatisticsName::ScanPartitions, parts.len());
        }
        for part in parts {
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            if self
                .runtime_scan_filters
                .should_prune(Self::scan_statistics(part_info))
            {
                continue;
            }

            let Some(groups) = self.read_block_context.granule_groups_if_subset(&part)? else {
                self.remaining_parts.push_back(part);
                continue;
            };

            // A granule read decodes only some rows of the block, so it neither uses nor
            // records the condition entry of the block.
            let block = match self.block_shortcut(&part, part_info, false) {
                BlockShortcut::Skip => continue,
                BlockShortcut::Output(block) => block,
                BlockShortcut::Read(_) => {
                    DataBlock::empty_with_meta(DataSourceWithMeta::create(vec![part], vec![
                        BlockSource::Granule(groups),
                    ]))
                }
            };
            self.pending_output.push_back(block);
        }
        Ok(())
    }

    /// The context that reads only the output columns of `part_info`, if the statistics show
    /// the prewhere filter true for every row of the block.
    fn all_true_read_block_context(
        &self,
        part_info: &FuseBlockPartInfo,
    ) -> Option<&Arc<ReadBlockContext>> {
        self.all_true_read_block_context
            .as_ref()
            .filter(|_| part_info.prewhere_all_true())
    }

    /// How a partition that survived pruning is output without reading it, if it can be.
    ///
    /// `whole_block` tells whether every granule of the block is read. The granules index
    /// pruning dropped are not among the rows `BlockMetaIndex::selected_rows` describes, so a
    /// block read for a part of its granules is never output as every row of the block.
    fn block_shortcut(
        &self,
        part: &PartInfoPtr,
        part_info: &FuseBlockPartInfo,
        whole_block: bool,
    ) -> BlockShortcut {
        // The index matches are every row this zero-column scan outputs, with
        // their scores: no Parquet read. `index_score` excludes prewhere, so this
        // never competes with the condition cache below.
        if let Some(key) = &self.index_score
            && let Some(matches) = part_info.covering_matches(key)
            && !self.context.has_bloom_runtime_filters(self.scan_id)
        {
            let offsets = matches.rows.iter().map(|&row| u64::from(row)).collect();
            return BlockShortcut::Output(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                vec![part.clone()],
                vec![BlockSource::IndexRows(offsets)],
            )));
        }

        // A block where the statistics show the prewhere filter true for every row is not
        // read when the scan outputs no column, and its condition entry is not looked up:
        // the filter is not evaluated on it.
        let all_true = whole_block && self.all_true_read_block_context(part_info).is_some();
        if all_true && !self.outputs_columns {
            return BlockShortcut::Output(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                vec![part.clone()],
                vec![BlockSource::Parquet(ParquetDataSource::skipped(None))],
            )));
        }

        // A block where the prewhere filter selected no row before is not read, nor one
        // where it knows the rows when the scan outputs no column.
        let condition = self
            .condition_keys
            .as_ref()
            .filter(|_| !all_true)
            .and_then(|keys| condition_cache::lookup_condition(keys, part_info));
        if let Some(condition) = &condition {
            if condition.selects_nothing() {
                return BlockShortcut::Skip;
            }
            if !self.outputs_columns && condition.is_exact() {
                return BlockShortcut::Output(DataBlock::empty_with_meta(
                    DataSourceWithMeta::create(vec![part.clone()], vec![BlockSource::Parquet(
                        ParquetDataSource::skipped(Some(condition.clone())),
                    )]),
                ));
            }
        }
        BlockShortcut::Read(condition)
    }

    /// Read the next remaining partition that survives runtime pruning, or `None` once the
    /// current batch is exhausted.
    async fn read_next_remaining_part(&mut self) -> Result<Option<DataBlock>> {
        if self.expr_runtime_pruner.is_none() {
            self.expr_runtime_pruner = Some(self.create_runtime_pruners()?);
        }

        while let Some(part) = self.remaining_parts.pop_front() {
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            let stats = Self::scan_statistics(part_info);
            if self.runtime_scan_filters.should_prune(stats)
                || self.prune_by_runtime_filters(&part).await?
            {
                continue;
            }
            // Runtime filters may arrive after the first partitions.
            self.ensure_two_phase_rf()?;
            let condition = match self.block_shortcut(&part, part_info, true) {
                BlockShortcut::Skip => continue,
                BlockShortcut::Output(block) => return Ok(Some(block)),
                BlockShortcut::Read(condition) => condition,
            };

            // The groups bound the rows decoded at a time. A granule read neither uses nor
            // records the condition entry of the block, and evaluates the filter as on any
            // other block.
            if let Some(groups) = self.read_block_context.granule_groups(&part, None)? {
                return Ok(Some(DataBlock::empty_with_meta(
                    DataSourceWithMeta::create(vec![part], vec![BlockSource::Granule(groups)]),
                )));
            }

            // A block read whole, where the statistics show the prewhere filter true for every
            // row, is read without the columns only the filter reads.
            let all_true_read_block_context = self.all_true_read_block_context(part_info);

            // Phase 1 IO only on `GlobalIORuntime`; CPU decode + RF probe runs in `process()`
            // via `Event::Sync` on `QueryWorkerPool`.
            if all_true_read_block_context.is_none()
                && condition.is_none()
                && let Some(two_phase) = self.two_phase_rf.as_ref()
                && two_phase.is_eligible(part_info)
                && self.two_phase_rf_gate.should_probe()
            {
                let rf_ctx = two_phase.rf_read_ctx().clone();
                if let Some(rf_data) = self
                    .read_with_recheck(part_info, rf_ctx.read_base_only(part_info))
                    .await?
                {
                    self.phase = TwoPhaseStage::EvalPhase1 { part, rf_data };
                    return Ok(None);
                }
                continue;
            }

            let read_block_context = all_true_read_block_context
                .unwrap_or(&self.read_block_context)
                .clone();
            let Some(mut source) = self
                .read_with_recheck(part_info, read_block_context.read_full_data(part.clone()))
                .await?
            else {
                continue;
            };

            source.condition = condition;
            return Ok(Some(DataBlock::empty_with_meta(
                DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(source)]),
            )));
        }

        self.expr_runtime_pruner = None;
        Ok(None)
    }
}

#[async_trait::async_trait]
impl Processor for ReadDataTransform {
    fn name(&self) -> String {
        String::from("AsyncReadDataTransform")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        loop {
            if self.output.is_finished() {
                self.input.finish();
                return Ok(Event::Finished);
            }

            if self.runtime_scan_filters.is_finished() {
                self.remaining_parts.clear();
                self.pending_output.clear();
                self.async_output = None;
                self.phase = TwoPhaseStage::Idle;
                self.input.finish();
                self.output.finish();
                return Ok(Event::Finished);
            }

            if !self.output.can_push() {
                self.input.set_not_need_data();
                return Ok(Event::NeedConsume);
            }

            if let Some(block) = self.pending_output.pop_front() {
                self.output.push_data(Ok(block));
                return Ok(Event::NeedConsume);
            }

            if let Some(block) = self.async_output.take() {
                self.output.push_data(Ok(block));
                return Ok(Event::NeedConsume);
            }

            match &self.phase {
                TwoPhaseStage::EvalPhase1 { .. } => return Ok(Event::Sync),
                TwoPhaseStage::ReadPhase2 { .. } => return Ok(Event::Async),
                TwoPhaseStage::Idle => {}
            }

            if !self.remaining_parts.is_empty() {
                return Ok(Event::Async);
            }

            if self.input.has_data() {
                let mut block = self.input.pull_data().unwrap()?;
                let parts = block
                    .take_meta()
                    .and_then(BlockPartitionMeta::downcast_from)
                    .and_then(|meta| (!meta.part_ptr.is_empty()).then_some(meta.part_ptr))
                    .ok_or_else(|| ErrorCode::Internal("ReadDataTransform got wrong meta data"))?;
                self.classify_parts(parts)?;
                continue;
            }

            if self.input.is_finished() {
                self.output.finish();
                return Ok(Event::Finished);
            }

            self.input.set_need_data();
            return Ok(Event::NeedData);
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.phase, TwoPhaseStage::Idle) {
            TwoPhaseStage::EvalPhase1 { part, rf_data } => {
                let part_info = FuseBlockPartInfo::from_part(&part)?;
                let two_phase = self.two_phase_rf.as_mut().ok_or_else(|| {
                    ErrorCode::Internal("AsyncReadDataTransform missing two_phase_rf plan")
                })?;
                if two_phase.eval_phase1(
                    part_info,
                    &rf_data,
                    &self.func_ctx,
                    &self.two_phase_rf_gate,
                )? {
                    self.phase = TwoPhaseStage::ReadPhase2 { part, rf_data };
                }
                Ok(())
            }
            other => {
                self.phase = other;
                Err(ErrorCode::Internal(
                    "AsyncReadDataTransform invalid sync state",
                ))
            }
        }
    }

    async fn async_process(&mut self) -> Result<()> {
        if let TwoPhaseStage::ReadPhase2 { part, rf_data } =
            std::mem::replace(&mut self.phase, TwoPhaseStage::Idle)
        {
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            let remain_ctx = self
                .two_phase_rf
                .as_ref()
                .ok_or_else(|| {
                    ErrorCode::Internal("AsyncReadDataTransform missing two_phase_rf plan")
                })?
                .remain_read_ctx()
                .clone();
            if let Some(mut source) = self
                .read_with_recheck(part_info, remain_ctx.read_full_data(part.clone()))
                .await?
            {
                source.data = BlockReadResult::merge(vec![rf_data, source.data]);
                self.async_output = Some(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                    vec![part],
                    vec![BlockSource::Parquet(source)],
                )));
            }
            return Ok(());
        }
        self.async_output = self.read_next_remaining_part().await?;
        Ok(())
    }
}

/// See [`ReadDataTransform::block_shortcut`].
enum BlockShortcut {
    /// The block has no row to output.
    Skip,
    /// The output of the block, without reading it.
    Output(DataBlock),
    /// The block is read, with its condition cache entry, if any.
    Read(Option<CachedCondition>),
}
