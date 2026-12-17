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

use std::sync::Arc;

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
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::processors::AsyncBlockingTransform;
use databend_common_pipeline_transforms::processors::AsyncBlockingTransformer;
use databend_common_sql::IndexType;

use super::condition_cache;
use super::condition_cache::ConditionKeys;
use super::parquet_data_source::BlockSource;
use super::parquet_data_source::ParquetDataSource;
use super::read_block_context::ReadBlockContext;
use super::two_phase_rf::TwoPhaseRfGate;
use super::two_phase_rf::TwoPhaseRfOutcome;
use super::two_phase_rf::TwoPhaseRfPlan;
use crate::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::operations::read::block_partition_meta::BlockPartitionMeta;
use crate::operations::read::data_source_with_meta::DataSourceWithMeta;
use crate::pruning::ExprRuntimePruner;
use crate::pruning::RuntimeFilterExpr;

pub struct ReadDataTransform {
    func_ctx: FunctionContext,
    block_reader: Arc<BlockReader>,
    read_block_context: Arc<ReadBlockContext>,
    table_schema: Arc<TableSchema>,
    scan_id: IndexType,
    index_score: Option<InternalColumnType>,
    context: Arc<dyn TableContext>,
    runtime_scan_filters: RuntimeScanFilters,
    expr_runtime_pruner: Option<ExprRuntimePruner>,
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
        Ok(ProcessorPtr::create(AsyncBlockingTransformer::create(
            input,
            output,
            ReadDataTransform {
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
            },
        )))
    }

    fn ensure_two_phase_rf(&mut self) -> Result<()> {
        if !self.two_phase_rf_initialized
            && self.two_phase_rf_gate.is_enabled()
            && self.context.has_bloom_runtime_filters(self.scan_id)
        {
            self.two_phase_rf = TwoPhaseRfPlan::try_create(
                &self.context,
                self.scan_id,
                &self.block_reader,
                &self.read_block_context,
                &self.two_phase_rf_gate,
            )?;
            self.two_phase_rf_initialized = true;
        }
        Ok(())
    }

    fn create_runtime_pruners(&self) -> Result<ExprRuntimePruner> {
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

        Ok(runtime_filter)
    }
}

#[async_trait::async_trait]
impl AsyncBlockingTransform for ReadDataTransform {
    const NAME: &'static str = "AsyncReadDataTransform";

    async fn consume(&mut self, mut data: DataBlock) -> Result<()> {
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
        self.parts = meta.part_ptr.into_iter();
        Ok(())
    }

    async fn transform(&mut self) -> Result<Option<DataBlock>> {
        // Batch only the metadata. Return each block before reading the next one so downstream
        // backpressure bounds both the read concurrency and the buffered block data.
        'parts: while let Some(part) = self.parts.next() {
            let expr_runtime_pruner = self.expr_runtime_pruner.as_ref().unwrap();
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            let virtual_stats = part_info
                .block_meta_index
                .as_ref()
                .and_then(|index| index.virtual_block_meta.as_ref())
                .map(|meta| &meta.virtual_column_stats);
            let stats = RuntimeScanStatistics::new(part_info.columns_stat.as_ref(), virtual_stats)
                .with_row_count(Some(part_info.nums_rows as u64));
            if self.runtime_scan_filters.should_prune(stats)
                || expr_runtime_pruner.prune(&part).await?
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
                return Ok(Some(DataBlock::empty_with_meta(
                    DataSourceWithMeta::create(vec![part], vec![BlockSource::IndexRows(offsets)]),
                )));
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
                return Ok(Some(DataBlock::empty_with_meta(
                    DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                        ParquetDataSource::skipped(None),
                    )]),
                )));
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
                    return Ok(Some(DataBlock::empty_with_meta(
                        DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                            ParquetDataSource::skipped(Some(condition.clone())),
                        )]),
                    )));
                }
            }

            if all_true_read_block_context.is_none()
                && condition.is_none()
                && self.two_phase_rf_gate.is_enabled()
                && let Some(two_phase) = self.two_phase_rf.as_mut()
            {
                match two_phase
                    .try_read_part(
                        &part,
                        part_info,
                        self.read_block_context.has_virtual_reader(),
                        &self.func_ctx,
                        &self.two_phase_rf_gate,
                    )
                    .await?
                {
                    TwoPhaseRfOutcome::Skipped => continue 'parts,
                    TwoPhaseRfOutcome::Read(mut source) => {
                        source.condition = condition;
                        return Ok(Some(DataBlock::empty_with_meta(
                            DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                                source,
                            )]),
                        )));
                    }
                    TwoPhaseRfOutcome::Fallback => {}
                }
            }

            let read_block_context =
                all_true_read_block_context.unwrap_or(&self.read_block_context);
            let mut source = if self.runtime_scan_filters.is_empty() {
                read_block_context.read_data(part.clone()).await?
            } else {
                let read = read_block_context.read_data(part.clone());
                tokio::pin!(read);
                loop {
                    // Subscribe before checking so a boundary update cannot be missed.
                    let rechecks = self.runtime_scan_filters.recheck_notified();
                    debug_assert!(!rechecks.is_empty());
                    if self.runtime_scan_filters.should_prune(stats) {
                        continue 'parts;
                    }

                    tokio::select! {
                        result = &mut read => break result?,
                        _ = futures::future::select_all(rechecks) => {}
                    }
                }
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
