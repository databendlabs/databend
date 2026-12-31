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
use databend_storages_common_io::TrimmedRead;
use databend_storages_common_pruner::RuntimeFilterExpr;

use super::condition_cache;
use super::condition_cache::ConditionKeys;
use super::parquet_data_source::BlockSource;
use super::parquet_data_source::ParquetDataSource;
use super::read_block_context::ReadBlockContext;
use super::read_state::EarlyBatchesOutput;
use super::two_phase_prewhere::SharedPlan;
use super::two_phase_prewhere::TwoPhasePrewhere;
use super::two_phase_rf::TwoPhaseRfGate;
use super::two_phase_rf::TwoPhaseRfPlan;
use crate::FuseBlockPartInfo;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::operations::read::block_partition_meta::BlockPartitionMeta;
use crate::operations::read::data_source_with_meta::DataSourceWithMeta;
use crate::pruning::ExprRuntimePruner;

enum FirstRead {
    Runtime(BlockReadResult),
    Prewhere(EarlyBatchesOutput, Option<TrimmedRead>),
}

enum TwoPhaseStage {
    Idle,
    /// Phase 1 IO completed; decode + runtime-filter probe runs on `QueryWorkerPool` (`Event::Sync`).
    EvalPhase1 {
        part: PartInfoPtr,
        data: BlockReadResult,
        prewhere: bool,
    },
    /// Phase 1 matched at least one row; Phase 2 IO runs on `GlobalIORuntime` (`Event::Async`).
    ReadPhase2 {
        part: PartInfoPtr,
        ctx: Arc<ReadBlockContext>,
        first: FirstRead,
    },
}

pub struct ReadDataTransform {
    prewhere: Option<TwoPhasePrewhere>,
    shared: Option<Arc<SharedPlan>>,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    input_data: Option<DataBlock>,
    output_data: Option<DataBlock>,
    need_data: bool,
    phase: TwoPhaseStage,

    func_ctx: FunctionContext,
    block_reader: Arc<BlockReader>,
    read_block_context: Arc<ReadBlockContext>,
    table_schema: Arc<TableSchema>,
    scan_id: IndexType,
    index_score: Option<InternalColumnType>,
    context: Arc<dyn TableContext>,
    runtime_scan_filters: RuntimeScanFilters,
    expr_runtime_pruner: Option<Arc<ExprRuntimePruner>>,
    two_phase_rf_gate: Arc<TwoPhaseRfGate>,
    two_phase_rf: Option<TwoPhaseRfPlan>,
    two_phase_rf_initialized: bool,
    record_partitions: bool,
    parts: std::vec::IntoIter<PartInfoPtr>,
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
        shared: Option<Arc<SharedPlan>>,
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
        Ok(ProcessorPtr::create(Box::new(ReadDataTransform {
            input,
            output,
            input_data: None,
            output_data: None,
            need_data: true,
            phase: TwoPhaseStage::Idle,
            prewhere: None,
            shared,
            func_ctx,
            block_reader,
            read_block_context,
            table_schema,
            scan_id,
            index_score,
            context: ctx,
            runtime_scan_filters,
            expr_runtime_pruner: None,
            two_phase_rf_gate,
            two_phase_rf: None,
            two_phase_rf_initialized: false,
            record_partitions,
            parts: Vec::new().into_iter(),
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
        let inlist_bloom_prune_threshold =
            self.context
                .get_settings()
                .get_inlist_runtime_bloom_prune_threshold()? as usize;
        let runtime_filters = self.context.get_runtime_filters(self.scan_id);

        let runtime_filter = ExprRuntimePruner::new(
            self.func_ctx.clone(),
            self.table_schema.clone(),
            self.block_reader.operator(),
            read_settings,
            self.block_reader.policy,
            inlist_bloom_prune_threshold,
            runtime_filters
                .iter()
                .flat_map(RuntimeFilterExpr::from_entry)
                .collect(),
        );

        Ok(Arc::new(runtime_filter))
    }

    fn consume(&mut self, mut data: DataBlock) -> Result<()> {
        let meta = data
            .take_meta()
            .and_then(BlockPartitionMeta::downcast_from)
            .filter(|meta| !meta.part_ptr.is_empty())
            .ok_or_else(|| ErrorCode::Internal("AsyncReadDataTransform got wrong meta data"))?;

        if self.record_partitions {
            Profile::record_usize_profile(
                ProfileStatisticsName::ScanPartitions,
                meta.part_ptr.len(),
            );
        }

        self.expr_runtime_pruner = Some(self.create_runtime_pruners()?);
        self.ensure_two_phase_rf()?;
        if let Some(shared) = &self.shared {
            shared.prepare(&self.block_reader, &meta.part_ptr, self.scan_id)?;
            if let Some(plan) = shared.get() {
                if let Some(plan) = plan {
                    self.prewhere = TwoPhasePrewhere::create(
                        &self.block_reader,
                        plan,
                        &self.read_block_context,
                        &self.func_ctx,
                    )?;
                }
                self.shared = None;
            }
        }
        self.parts = meta.part_ptr.into_iter();
        self.need_data = false;
        Ok(())
    }

    fn runtime_scan_stats(part_info: &FuseBlockPartInfo) -> RuntimeScanStatistics<'_> {
        let virtual_stats = part_info
            .block_meta_index
            .as_ref()
            .and_then(|index| index.virtual_block_meta.as_ref())
            .map(|meta| &meta.virtual_column_stats);
        RuntimeScanStatistics::new(part_info.columns_stat.as_ref(), virtual_stats)
            .with_row_count(Some(part_info.nums_rows as u64))
    }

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
        let stats = Self::runtime_scan_stats(part_info);
        tokio::pin!(fut);
        loop {
            // Subscribe before checking so a boundary update cannot be missed.
            let rechecks = self.runtime_scan_filters.recheck_notified();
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
        let pruner = self
            .expr_runtime_pruner
            .as_ref()
            .ok_or_else(|| ErrorCode::Internal("AsyncReadDataTransform missing runtime pruner"))?;
        if pruner.is_empty() {
            return pruner.prune(part).await;
        }
        let runtime = GlobalPruningRuntime::try_instance()
            .ok_or_else(|| ErrorCode::Internal("the global pruning runtime is not set up"))?;
        let part = part.clone();
        let pruner = pruner.clone();
        let task = runtime.spawn(async move { pruner.prune(&part).await });
        Runtime::try_join_all([task])
            .await?
            .pop()
            .ok_or_else(|| ErrorCode::Internal("AsyncReadDataTransform missing pruning result"))?
    }

    async fn read_next(&mut self) -> Result<()> {
        // Batch only the metadata. Return each block before reading the next one so downstream
        // backpressure bounds both the read concurrency and the buffered block data.
        while let Some(part) = self.parts.next() {
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            let stats = Self::runtime_scan_stats(part_info);
            if self.runtime_scan_filters.should_prune(stats)
                || self.prune_by_runtime_filters(&part).await?
            {
                continue;
            }
            // The index matches are every row this zero-column scan outputs, with
            // their scores: no Parquet read. `index_score` excludes prewhere, so this
            // never competes with the condition cache below.
            if let Some(key) = &self.index_score
                && let Some(matches) = part_info.covering_matches(key)
                && !self.context.has_bloom_runtime_filters(self.scan_id)
            {
                let offsets = matches.rows.iter().map(|&row| u64::from(row)).collect();
                self.output_data = Some(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                    vec![part],
                    vec![BlockSource::IndexRows(offsets)],
                )));
                return Ok(());
            }

            // Ensure adaptive Two-Phase RF plan is initialized before borrowing `self`.
            self.ensure_two_phase_rf()?;

            // A block where the statistics show the prewhere filter true for every row is read
            // without the columns only the filter reads, and not at all when the scan outputs no
            // column.
            let all_true_read_block_context = self
                .all_true_read_block_context
                .as_ref()
                .filter(|_| part_info.prewhere_all_true());
            if all_true_read_block_context.is_some() && !self.outputs_columns {
                self.output_data = Some(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                    vec![part],
                    vec![BlockSource::Parquet(ParquetDataSource::skipped(None))],
                )));
                return Ok(());
            }
            // A block where the prewhere filter selected no row before is not read, nor one
            // where it knows the rows when the scan outputs no column.
            let condition = self
                .condition_keys
                .as_ref()
                .filter(|_| all_true_read_block_context.is_none())
                .and_then(|keys| condition_cache::lookup_condition(keys, part_info));
            if let Some(condition) = &condition {
                if condition.selects_nothing() {
                    continue;
                }
                if !self.outputs_columns && condition.is_exact() {
                    self.output_data = Some(DataBlock::empty_with_meta(
                        DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                            ParquetDataSource::skipped(Some(condition.clone())),
                        )]),
                    ));
                    return Ok(());
                }
            }

            if all_true_read_block_context.is_none() && condition.is_none() {
                let probe = if let Some(rf) = self.two_phase_rf.as_ref()
                    && rf.is_eligible(part_info)
                    && self.two_phase_rf_gate.should_probe()
                {
                    Some((rf.rf_read_ctx(), false))
                } else if let Some(plan) = &self.prewhere
                    && self.runtime_scan_filters.is_empty()
                    && self.context.get_runtime_filters(self.scan_id).is_empty()
                    && plan.eligible(part_info)
                {
                    Some((&plan.first, true))
                } else {
                    None
                };
                if let Some((ctx, prewhere)) = probe {
                    if let Some(data) = self
                        .read_with_recheck(part_info, ctx.read_base_only(part_info))
                        .await?
                    {
                        self.phase = TwoPhaseStage::EvalPhase1 {
                            part,
                            data,
                            prewhere,
                        };
                        return Ok(());
                    }
                    continue;
                }
            }

            let read_block_context =
                all_true_read_block_context.unwrap_or(&self.read_block_context);
            let Some(mut source) = self
                .read_with_recheck(part_info, read_block_context.read_data(part.clone()))
                .await?
            else {
                continue;
            };

            source.condition = condition;
            self.output_data = Some(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                vec![part],
                vec![BlockSource::Parquet(source)],
            )));
            return Ok(());
        }

        self.expr_runtime_pruner = None;
        self.need_data = true;
        Ok(())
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
        if self.output.is_finished() {
            self.input.finish();
            self.phase = TwoPhaseStage::Idle;
            self.input_data = None;
            self.output_data = None;
            self.parts = Vec::new().into_iter();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(output) = self.output_data.take() {
            self.output.push_data(Ok(output));
            return Ok(Event::NeedConsume);
        }

        match &self.phase {
            TwoPhaseStage::EvalPhase1 { .. } => return Ok(Event::Sync),
            TwoPhaseStage::ReadPhase2 { .. } => return Ok(Event::Async),
            TwoPhaseStage::Idle => {}
        }

        if !self.need_data {
            return Ok(Event::Async);
        }

        if self.input.has_data()
            && let Some(data) = self.input.pull_data()
        {
            self.input_data = Some(data?);
            return Ok(if self.shared.is_some() {
                Event::Sync
            } else {
                Event::Async
            });
        }

        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(input) = self.input_data.take() {
            return self.consume(input);
        }
        match std::mem::replace(&mut self.phase, TwoPhaseStage::Idle) {
            TwoPhaseStage::EvalPhase1 {
                part,
                data,
                prewhere,
            } => {
                let part_info = FuseBlockPartInfo::from_part(&part)?;
                if prewhere {
                    let plan = self.prewhere.as_mut().ok_or_else(|| {
                        ErrorCode::Internal("AsyncReadDataTransform missing PREWHERE plan")
                    })?;
                    let mut output = plan.evaluate(part_info, &data)?;
                    if output
                        .selection
                        .as_ref()
                        .is_some_and(|mask| mask.true_count() == 0)
                    {
                        // Deliver the empty selection for condition caching and scan accounting.
                        let mut source = ParquetDataSource::skipped(None);
                        source.io_skipped = false;
                        source.early = Some(output);
                        self.output_data = Some(DataBlock::empty_with_meta(
                            DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                                source,
                            )]),
                        ));
                    } else {
                        let trim = plan.trim(part_info, &mut output);
                        self.phase = TwoPhaseStage::ReadPhase2 {
                            part,
                            ctx: plan.rest.clone(),
                            first: FirstRead::Prewhere(output, trim),
                        };
                    }
                    return Ok(());
                }
                let two_phase = self.two_phase_rf.as_mut().ok_or_else(|| {
                    ErrorCode::Internal("AsyncReadDataTransform missing two_phase_rf plan")
                })?;
                if two_phase.eval_phase1(
                    part_info,
                    &data,
                    &self.func_ctx,
                    &self.two_phase_rf_gate,
                )? {
                    self.phase = TwoPhaseStage::ReadPhase2 {
                        part,
                        ctx: two_phase.remain_read_ctx().clone(),
                        first: FirstRead::Runtime(data),
                    };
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
        if let TwoPhaseStage::ReadPhase2 { part, ctx, first } =
            std::mem::replace(&mut self.phase, TwoPhaseStage::Idle)
        {
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            let read = async {
                match first {
                    FirstRead::Runtime(data) => {
                        let mut source = ctx.read_data(part.clone()).await?;
                        source.data = BlockReadResult::merge(vec![data, source.data]);
                        Ok(source)
                    }
                    FirstRead::Prewhere(early, trim) => {
                        let mut source = match trim {
                            Some(plan) => ctx.read_trimmed(part_info, plan).await?,
                            None => ctx.read_data(part.clone()).await?,
                        };
                        source.early = Some(early);
                        Ok(source)
                    }
                }
            };
            if let Some(source) = self.read_with_recheck(part_info, read).await? {
                self.output_data = Some(DataBlock::empty_with_meta(DataSourceWithMeta::create(
                    vec![part],
                    vec![BlockSource::Parquet(source)],
                )));
                return Ok(());
            }
        }

        if let Some(input) = self.input_data.take() {
            debug_assert!(self.need_data);
            self.consume(input)?;
        }

        self.read_next().await
    }
}
