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

//! Hybrid block-metadata + boundary-scan scalar aggregation for FUSE tables.
//!
//! For ungrouped scalar aggregates (`COUNT(*)`, `COUNT(const)`, `COUNT(col)`, `MIN(col)`,
//! `MAX(col)`) directly over a FUSE `TableScan` or distributed `FuseBlockRead` (with an optional
//! pure projection/constant `EvalScalar` in between), surviving blocks whose predicates are proven
//! true for every row (`prewhere_all_true`, or an unfiltered scan) and whose block statistics are
//! exact are folded directly from `FuseBlockPartInfo` metadata with zero Parquet I/O or decoding.
//!
//! Boundary blocks (`KeepSome`) and any block with missing, truncated, or `NaN` column statistics
//! pass untouched to the normal scan -> `PartialSingleStateAggregator` path. Both paths emit
//! standard serialized partial aggregate states that merge identically in `AggregateFinal`.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use async_channel::Receiver;
use async_channel::Sender;
use async_channel::TryRecvError;
use bumpalo::Bump;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileLabel;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::table_context::TableContext;
use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FromData;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::StateAddr;
use databend_common_expression::StatesLayout;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::aggregate::aggregate_function::AggregateStateSet;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::UInt64Type;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PlanScope;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::profile::PlanScopeGuard;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::processors::BlockMetaTransform;
use databend_common_pipeline_transforms::processors::BlockMetaTransformer;
use databend_common_pipeline_transforms::processors::UnknownMode;
use databend_common_sql::Symbol;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::BlockPartitionMeta;
use databend_common_storages_fuse::statistics::STATS_STRING_PREFIX_LEN;
use databend_storages_common_table_meta::meta::supported_stat_type;

use super::AggregatorParams;
use super::PartialSingleStateAggregator;
use super::transform_single_key::serialize_single_state;
use crate::physical_plans::AggregatePartial;
use crate::physical_plans::EvalScalar;
use crate::physical_plans::FuseBlockRead;
use crate::physical_plans::IPhysicalPlan;
use crate::physical_plans::PhysicalPlanCast;
use crate::physical_plans::TableScan;
use crate::physical_plans::build_scan_output_pipeline;
use crate::pipelines::PipelineBuilder;
use crate::servers::flight::v1::exchange::FusePartExchangeInjector;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextTableFactory;

/// Flush buffered block `min`/`max` scalars into the aggregate state in small batches so peak
/// memory per worker stays O(1) even across hundreds of thousands of blocks.
const EXTREME_FLUSH_BATCH_SIZE: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MetadataAggItem {
    /// `COUNT(*)` or `COUNT(non-null constant)`.
    CountRows,
    /// `COUNT(NULL)`.
    CountZero,
    /// `COUNT(col)` on a top-level base table column.
    CountColumn {
        col_id: ColumnId,
        nullable: bool,
        is_computed: bool,
    },
    /// `MIN(col)` on a top-level base table column with exact block statistics.
    MinColumn {
        col_id: ColumnId,
        arg_type: DataType,
        inner_type: DataType,
        truncate_len: usize,
    },
    /// `MAX(col)` on a top-level base table column with exact block statistics.
    MaxColumn {
        col_id: ColumnId,
        arg_type: DataType,
        inner_type: DataType,
        truncate_len: usize,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct MetadataFoldConfig {
    pub(crate) scan_id: usize,
    /// Whether blocks must have `prewhere_all_true` set to be folded. When `false`, the scan has
    /// no filters or prewhere so every surviving block is trivially all-true.
    pub(crate) has_prewhere: bool,
    /// Attached tables do not preserve per-column `STATS_TRUNCATE_LEN`, so string bounds may have
    /// been truncated at any length and must not be folded for `MIN`/`MAX`.
    pub(crate) unknown_string_truncation: bool,
    pub(crate) items: Vec<MetadataAggItem>,
    pub(crate) record_partitions: bool,
}

enum MetadataAggScan {
    TableScan(TableScan),
    FuseBlockRead(FuseBlockRead),
}

impl MetadataAggScan {
    fn source(&self) -> &DataSourcePlan {
        match self {
            Self::TableScan(scan) => &scan.source,
            Self::FuseBlockRead(read) => &read.source,
        }
    }

    fn scan_id(&self) -> usize {
        match self {
            Self::TableScan(scan) => scan.scan_id,
            Self::FuseBlockRead(read) => read.scan_id,
        }
    }

    fn name_mapping(&self) -> &BTreeMap<String, String> {
        match self {
            Self::TableScan(scan) => &scan.name_mapping,
            Self::FuseBlockRead(read) => &read.name_mapping,
        }
    }

    fn has_internal_columns(&self) -> bool {
        match self {
            Self::TableScan(scan) => scan.internal_column.is_some(),
            Self::FuseBlockRead(read) => read.internal_column.is_some(),
        }
    }

    fn record_partitions(&self) -> bool {
        matches!(self, Self::FuseBlockRead(_))
    }
}

enum ResolvedInput {
    ColumnName(String),
    NonNullConstant,
    NullConstant,
}

/// A scalar `AggregatePartial` over a FUSE scan that can fold eligible `AllTrue` blocks from
/// block metadata while streaming only boundary blocks through the Parquet reader.
pub struct MetadataAggPlan {
    scan: MetadataAggScan,
    eval_scalar: Option<EvalScalar>,
    config: Arc<MetadataFoldConfig>,
}

impl MetadataAggPlan {
    /// Matches an ungrouped scalar `AggregatePartial` over a FUSE `TableScan` or `FuseBlockRead`
    /// (with an optional pure pass-through/constant `EvalScalar`) whose every aggregate function
    /// can be answered exactly from block statistics.
    pub fn try_create(partial: &AggregatePartial) -> Option<Self> {
        if !partial.group_by.is_empty()
            || partial.rank_limit.is_some()
            || partial.agg_funcs.is_empty()
        {
            return None;
        }

        let (eval_scalar, scan_plan) = match EvalScalar::from_physical_plan(&partial.input) {
            Some(eval_scalar) => {
                // Reject any EvalScalar with expressions that could throw or transform row values.
                let pure = eval_scalar.exprs.iter().all(|(expr, _)| {
                    matches!(
                        expr,
                        RemoteExpr::ColumnRef { .. } | RemoteExpr::Constant { .. }
                    )
                });
                if !pure {
                    return None;
                }
                (Some(eval_scalar.clone()), &eval_scalar.input)
            }
            None => (None, &partial.input),
        };

        let scan = if let Some(table_scan) = TableScan::from_physical_plan(scan_plan) {
            MetadataAggScan::TableScan(table_scan.clone())
        } else {
            let block_read = FuseBlockRead::from_physical_plan(scan_plan)?;
            MetadataAggScan::FuseBlockRead(block_read.clone())
        };

        if scan.has_internal_columns() {
            return None;
        }

        let source = scan.source();
        let DataSourceInfo::TableSource(table_info) = &source.source_info else {
            return None;
        };
        if table_info.engine() != "FUSE" || source.block_meta_options.update_stream_columns {
            return None;
        }

        let has_prewhere = match &source.push_downs {
            None => false,
            Some(pd) => {
                if !pd.is_deterministic
                    || pd.limit.is_some()
                    || pd.sample.is_some()
                    || pd.change_type.is_some()
                    || pd.inverted_index.is_some()
                    || pd.vector_index.is_some()
                    || pd.virtual_column.is_some()
                {
                    return None;
                }
                if let Some(prewhere) = &pd.prewhere {
                    if prewhere
                        .virtual_column_ids
                        .as_ref()
                        .is_some_and(|ids| !ids.is_empty())
                    {
                        return None;
                    }
                    true
                } else {
                    if pd.filters.is_some() || pd.secure_filters.is_some() {
                        return None;
                    }
                    false
                }
            }
        };

        let scan_schema = match &scan {
            MetadataAggScan::TableScan(s) => s.output_schema().ok()?,
            MetadataAggScan::FuseBlockRead(r) => r.output_schema().ok()?,
        };
        let table_schema = table_info.schema();
        let unknown_string_truncation = FuseTable::is_table_attached(&table_info.meta.options);
        let truncate_lens = &table_info.meta.field_stats_truncate_len;

        let mut items = Vec::with_capacity(partial.agg_funcs.len());
        for desc in &partial.agg_funcs {
            if desc.sig.udaf.is_some()
                || !desc.sig.params.is_empty()
                || !desc.sig.order_by.is_empty()
            {
                return None;
            }
            let name = desc.sig.name.to_ascii_lowercase();
            let item = match name.as_str() {
                "count" => match desc.arg_indices.as_slice() {
                    [] => MetadataAggItem::CountRows,
                    [arg_sym] => {
                        let [arg_type] = desc.sig.args.as_slice() else {
                            return None;
                        };
                        if arg_type.is_null() {
                            MetadataAggItem::CountZero
                        } else {
                            match resolve_symbol(
                                *arg_sym,
                                eval_scalar.as_ref(),
                                &scan_schema,
                                scan.name_mapping(),
                            )? {
                                ResolvedInput::NullConstant => MetadataAggItem::CountZero,
                                ResolvedInput::NonNullConstant => MetadataAggItem::CountRows,
                                ResolvedInput::ColumnName(col_name) => {
                                    let field = table_schema.field_with_name(&col_name).ok()?;
                                    let field_type = DataType::from(field.data_type());
                                    if &field_type != arg_type {
                                        return None;
                                    }
                                    let nullable = field.data_type().is_nullable();
                                    // Nullable COUNT(col) relies on exact row-level null_count
                                    // stored in ColumnStatistics (supported leaf stat types only).
                                    if nullable && !supported_stat_type(arg_type) {
                                        return None;
                                    }
                                    MetadataAggItem::CountColumn {
                                        col_id: field.column_id(),
                                        nullable,
                                        is_computed: field.computed_expr().is_some(),
                                    }
                                }
                            }
                        }
                    }
                    _ => return None,
                },
                "min" | "max" => {
                    let [arg_sym] = desc.arg_indices.as_slice() else {
                        return None;
                    };
                    let [arg_type] = desc.sig.args.as_slice() else {
                        return None;
                    };
                    if !supported_stat_type(arg_type) {
                        return None;
                    }
                    let ResolvedInput::ColumnName(col_name) = resolve_symbol(
                        *arg_sym,
                        eval_scalar.as_ref(),
                        &scan_schema,
                        scan.name_mapping(),
                    )?
                    else {
                        return None;
                    };
                    let field = table_schema.field_with_name(&col_name).ok()?;
                    let field_type = DataType::from(field.data_type());
                    if &field_type != arg_type {
                        return None;
                    }
                    let col_id = field.column_id();
                    let truncate_len = truncate_lens
                        .get(&col_id)
                        .map(|&n| n as usize)
                        .unwrap_or(STATS_STRING_PREFIX_LEN);
                    let inner_type = arg_type.remove_nullable();
                    if name == "min" {
                        MetadataAggItem::MinColumn {
                            col_id,
                            arg_type: arg_type.clone(),
                            inner_type,
                            truncate_len,
                        }
                    } else {
                        MetadataAggItem::MaxColumn {
                            col_id,
                            arg_type: arg_type.clone(),
                            inner_type,
                            truncate_len,
                        }
                    }
                }
                _ => return None,
            };
            items.push(item);
        }

        Some(Self {
            config: Arc::new(MetadataFoldConfig {
                scan_id: scan.scan_id(),
                has_prewhere,
                unknown_string_truncation,
                items,
                record_partitions: scan.record_partitions(),
            }),
            scan,
            eval_scalar,
        })
    }

    /// Builds the hybrid metadata-folding + boundary-scan pipeline. Returns `Ok(false)` without
    /// mutating `builder` if the resolved runtime table is not a `FuseTable`.
    pub fn try_build_pipeline(
        &self,
        builder: &mut PipelineBuilder,
        params: Arc<AggregatorParams>,
    ) -> Result<bool> {
        let table = builder
            .ctx
            .build_table_from_source_plan(self.scan.source())?;
        let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
            return Ok(false);
        };

        let (tx, rx) = async_channel::unbounded::<DataBlock>();
        let config = self.config.clone();

        match &self.scan {
            MetadataAggScan::TableScan(scan) => {
                let _scan_scope = enter_plan_scope(scan)?;
                if !scan.rewritten_stored_columns.is_empty() {
                    databend_common_sql::inc_stored_column_rewrite_scans();
                }
                builder.ctx.set_partitions(scan.source.parts.clone())?;

                if builder.ctx.get_settings().get_enable_prune_pipeline()? {
                    if let Some(prune_pipeline) = table.build_prune_pipeline(
                        builder.ctx.clone(),
                        &scan.source,
                        &mut builder.main_pipeline,
                        scan.get_id(),
                    )? {
                        builder.pipelines.push(prune_pipeline);
                    }
                }

                let ctx = builder.ctx.clone();
                let split_params = params.clone();
                fuse_table.do_read_data_with_part_transform(
                    ctx.clone(),
                    &scan.source,
                    &mut builder.main_pipeline,
                    CachePolicy::DEFAULT,
                    |pipeline| {
                        pipeline.add_transform(|input, output| {
                            MetadataAggPartitionSplitter::create(
                                input,
                                output,
                                ctx.clone(),
                                config.clone(),
                                split_params.clone(),
                                tx.clone(),
                            )
                        })
                    },
                )?;

                build_scan_output_pipeline(
                    builder,
                    &scan.source,
                    &scan.name_mapping,
                    &scan.internal_column,
                )?;
            }
            MetadataAggScan::FuseBlockRead(block_read) => {
                let _scan_scope = enter_plan_scope(block_read)?;
                if !block_read.rewritten_stored_columns.is_empty() {
                    databend_common_sql::inc_stored_column_rewrite_scans();
                }
                let old_injector = builder.exchange_injector.clone();
                builder.exchange_injector = FusePartExchangeInjector::create();
                block_read.input.build_pipeline(builder)?;
                builder.exchange_injector = old_injector;

                let ctx = builder.ctx.clone();
                let split_params = params.clone();
                builder.main_pipeline.add_transform(|input, output| {
                    MetadataAggPartitionSplitter::create(
                        input,
                        output,
                        ctx.clone(),
                        config.clone(),
                        split_params.clone(),
                        tx.clone(),
                    )
                })?;

                fuse_table.do_read_data_from_partitions(
                    ctx,
                    &block_read.source,
                    &mut builder.main_pipeline,
                    CachePolicy::DEFAULT,
                )?;

                build_scan_output_pipeline(
                    builder,
                    &block_read.source,
                    &block_read.name_mapping,
                    &block_read.internal_column,
                )?;
            }
        }
        // Drop the builder's sender handle so `rx` closes as soon as all splitter processors finish.
        drop(tx);

        if let Some(eval_scalar) = &self.eval_scalar
            && !eval_scalar.exprs.is_empty()
        {
            let _eval_scope = enter_plan_scope(eval_scalar)?;
            let input_schema = eval_scalar.input.output_schema()?;
            let exprs = eval_scalar
                .exprs
                .iter()
                .map(|(scalar, _)| scalar.as_expr(&BUILTIN_FUNCTIONS))
                .collect::<Vec<_>>();
            let op = BlockOperator::Map {
                exprs,
                projections: Some(eval_scalar.projections.clone()),
            };
            let num_input_columns = input_schema.num_fields();
            builder.main_pipeline.add_transformer(|| {
                CompoundBlockOperator::new(
                    vec![op.clone()],
                    builder.func_ctx.clone(),
                    num_input_columns,
                )
            });
        }

        builder
            .main_pipeline
            .try_add_accumulating_transformer(|| PartialSingleStateAggregator::try_new(&params))?;

        let boundary_sinks = builder.main_pipeline.take_sinks();
        builder.main_pipeline.add_source(
            |output| MetadataAggStateSource::create(output, rx.clone()),
            1,
        )?;
        builder.main_pipeline.extend_sinks(boundary_sinks);
        Ok(true)
    }
}

fn enter_plan_scope(plan: &dyn IPhysicalPlan) -> Result<Option<PlanScopeGuard>> {
    if !plan.display_in_profile() {
        return Ok(None);
    }
    let desc = plan.get_desc()?;
    let plan_labels = plan.get_labels()?;
    let mut profile_labels = Vec::with_capacity(plan_labels.len());
    for (name, value) in plan_labels {
        profile_labels.push(ProfileLabel::create(name, value));
    }
    let scope = PlanScope::create(
        plan.get_id(),
        plan.get_name(),
        Arc::new(desc),
        Arc::new(profile_labels),
    );
    Ok(Some(scope.enter_scope_guard()))
}

fn resolve_symbol(
    sym: Symbol,
    eval_scalar: Option<&EvalScalar>,
    scan_schema: &DataSchemaRef,
    name_mapping: &BTreeMap<String, String>,
) -> Option<ResolvedInput> {
    let scan_sym = match eval_scalar {
        Some(eval) if !eval.exprs.is_empty() => {
            if let Some((expr, _)) = eval.exprs.iter().find(|(_, out)| *out == sym) {
                match expr {
                    RemoteExpr::Constant { scalar, .. } => {
                        return Some(if scalar.is_null() {
                            ResolvedInput::NullConstant
                        } else {
                            ResolvedInput::NonNullConstant
                        });
                    }
                    RemoteExpr::ColumnRef { id, .. } => {
                        scan_schema.fields().get(*id)?.name().clone()
                    }
                    _ => return None,
                }
            } else {
                sym.to_string()
            }
        }
        _ => sym.to_string(),
    };
    let (col_name, _) = name_mapping
        .iter()
        .find(|(_, mapped)| **mapped == scan_sym)?;
    Some(ResolvedInput::ColumnName(col_name.clone()))
}

fn is_nan_scalar(scalar: &Scalar) -> bool {
    match scalar {
        Scalar::Number(NumberScalar::Float32(v)) => v.is_nan(),
        Scalar::Number(NumberScalar::Float64(v)) => v.is_nan(),
        _ => false,
    }
}

enum PartItemContribution<'a> {
    Count(u64),
    Extreme(Option<&'a Scalar>),
}

/// Evaluates whether `part` can be folded completely from metadata for every item in `config`.
/// Returns `None` if ANY item requires scanning the block (e.g., `KeepSome` boundary block,
/// truncated string bound, float `NaN`, or missing/incompatible stats) so a block is never split
/// between the metadata path and the Parquet scan path.
fn extract_part_contributions<'a>(
    part: &'a FuseBlockPartInfo,
    config: &MetadataFoldConfig,
) -> Option<Vec<PartItemContribution<'a>>> {
    if config.has_prewhere && !part.prewhere_all_true() {
        return None;
    }
    if part.range().is_some() {
        return None;
    }
    if part.block_meta_index().is_some_and(|meta| {
        meta.inverted_index_matches
            .as_ref()
            .is_some_and(|m| m.rows_only)
            || meta
                .vector_index_matches
                .as_ref()
                .is_some_and(|m| m.rows_only)
    }) {
        return None;
    }

    let row_count = part.nums_rows as u64;
    if row_count == 0 {
        return Some(
            config
                .items
                .iter()
                .map(|item| match item {
                    MetadataAggItem::CountRows
                    | MetadataAggItem::CountZero
                    | MetadataAggItem::CountColumn { .. } => PartItemContribution::Count(0),
                    MetadataAggItem::MinColumn { .. } | MetadataAggItem::MaxColumn { .. } => {
                        PartItemContribution::Extreme(None)
                    }
                })
                .collect(),
        );
    }

    let mut contributions = Vec::with_capacity(config.items.len());
    for item in &config.items {
        let contribution = match item {
            MetadataAggItem::CountRows => PartItemContribution::Count(row_count),
            MetadataAggItem::CountZero => PartItemContribution::Count(0),
            MetadataAggItem::CountColumn {
                col_id,
                nullable,
                is_computed,
            } => {
                if !*nullable {
                    if *is_computed && !part.columns_meta.contains_key(col_id) {
                        return None;
                    }
                    PartItemContribution::Count(row_count)
                } else {
                    if !part.columns_meta.contains_key(col_id) {
                        return None;
                    }
                    let stat = part.columns_stat.as_ref()?.get(col_id)?;
                    let non_null = row_count.checked_sub(stat.null_count)?;
                    PartItemContribution::Count(non_null)
                }
            }
            MetadataAggItem::MinColumn {
                col_id,
                inner_type,
                truncate_len,
                ..
            }
            | MetadataAggItem::MaxColumn {
                col_id,
                inner_type,
                truncate_len,
                ..
            } => {
                if !part.columns_meta.contains_key(col_id) {
                    return None;
                }
                let stat = part.columns_stat.as_ref()?.get(col_id)?;
                if stat.null_count > row_count {
                    return None;
                }
                if stat.null_count == row_count {
                    if !stat.is_all_null(row_count) {
                        return None;
                    }
                    PartItemContribution::Extreme(None)
                } else {
                    if is_nan_scalar(&stat.min) || is_nan_scalar(&stat.max) {
                        return None;
                    }
                    let is_min = matches!(item, MetadataAggItem::MinColumn { .. });
                    let bound = if is_min { &stat.min } else { &stat.max };
                    if bound.is_null() {
                        return None;
                    }
                    if let Scalar::String(s) = bound
                        && (config.unknown_string_truncation || s.chars().count() >= *truncate_len)
                    {
                        return None;
                    }
                    if bound.as_ref().infer_data_type() != *inner_type {
                        return None;
                    }
                    PartItemContribution::Extreme(Some(bound))
                }
            }
        };
        contributions.push(contribution);
    }

    Some(contributions)
}

/// Synchronous `BlockPartitionMeta` transform that folds eligible `AllTrue` blocks directly into a
/// local partial aggregate state and forwards only boundary blocks downstream for Parquet reading.
pub(crate) struct MetadataAggPartitionSplitter {
    ctx: Arc<dyn TableContext>,
    scan_progress: Arc<Progress>,
    runtime_scan_filters: RuntimeScanFilters,
    config: Arc<MetadataFoldConfig>,
    tx: Option<Sender<DataBlock>>,

    #[allow(dead_code)]
    arena: Bump,
    addr: StateAddr,
    states_layout: StatesLayout,
    funcs: Vec<AggregateCallRef>,
    states_dropped: bool,

    counts: Vec<u64>,
    pending_extremes: Vec<Vec<Scalar>>,
    folded_blocks: usize,
}

unsafe impl Send for MetadataAggPartitionSplitter {}

impl MetadataAggPartitionSplitter {
    pub(crate) fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        ctx: Arc<dyn TableContext>,
        config: Arc<MetadataFoldConfig>,
        params: Arc<AggregatorParams>,
        tx: Sender<DataBlock>,
    ) -> Result<ProcessorPtr> {
        let splitter = Self::try_new(ctx, config, params, tx)?;
        Ok(ProcessorPtr::create(BlockMetaTransformer::create(
            input, output, splitter,
        )))
    }

    fn try_new(
        ctx: Arc<dyn TableContext>,
        config: Arc<MetadataFoldConfig>,
        params: Arc<AggregatorParams>,
        tx: Sender<DataBlock>,
    ) -> Result<Self> {
        let states_layout = params
            .states_layout
            .as_ref()
            .ok_or_else(|| ErrorCode::LayoutError("[METADATA-AGG] Layout cannot be None"))?
            .clone();
        let arena = Bump::new();
        let addr: StateAddr = arena.alloc_layout(states_layout.layout).into();
        for (func, loc) in params
            .aggregate_functions
            .iter()
            .zip(states_layout.states_loc.iter())
        {
            func.init_state(AggrState::new(addr, loc));
        }

        let num_items = config.items.len();
        let scan_progress = ctx.get_scan_progress();
        let runtime_scan_filters = ctx.get_runtime_scan_filters(config.scan_id);

        Ok(Self {
            ctx,
            scan_progress,
            runtime_scan_filters,
            config,
            tx: Some(tx),
            arena,
            addr,
            states_layout,
            funcs: params.aggregate_functions.clone(),
            states_dropped: false,
            counts: vec![0; num_items],
            pending_extremes: vec![Vec::new(); num_items],
            folded_blocks: 0,
        })
    }

    fn flush_extremes(&mut self, idx: usize) -> Result<()> {
        let values = &mut self.pending_extremes[idx];
        if values.is_empty() {
            return Ok(());
        }
        let arg_type = match &self.config.items[idx] {
            MetadataAggItem::MinColumn { arg_type, .. }
            | MetadataAggItem::MaxColumn { arg_type, .. } => arg_type,
            _ => return Ok(()),
        };
        let mut builder = ColumnBuilder::with_capacity(arg_type, values.len());
        for scalar in values.drain(..) {
            builder.push(scalar.as_ref());
        }
        let col = builder.build();
        let block = DataBlock::new_from_columns(vec![col]);
        let loc = &self.states_layout.states_loc[idx];
        self.funcs[idx].accumulate(
            AggrState::new(self.addr, loc),
            ProjectedBlock::project(&[0], &block),
        )
    }

    fn flush_all(&mut self) -> Result<()> {
        for idx in 0..self.config.items.len() {
            match &self.config.items[idx] {
                MetadataAggItem::CountRows
                | MetadataAggItem::CountZero
                | MetadataAggItem::CountColumn { .. } => {
                    let count = self.counts[idx];
                    if count > 0 {
                        let loc = &self.states_layout.states_loc[idx];
                        let serialized = BlockEntry::Column(Column::Tuple(vec![
                            UInt64Type::from_data(vec![count]),
                        ]));
                        self.funcs[idx].merge_serialized(
                            AggregateStateSet::new(std::slice::from_ref(&self.addr), loc),
                            &serialized,
                        )?;
                        self.counts[idx] = 0;
                    }
                }
                MetadataAggItem::MinColumn { .. } | MetadataAggItem::MaxColumn { .. } => {
                    self.flush_extremes(idx)?;
                }
            }
        }
        Ok(())
    }

    fn drop_states(&mut self) {
        if self.states_dropped {
            return;
        }
        self.states_dropped = true;
        for (loc, func) in self.states_layout.states_loc.iter().zip(self.funcs.iter()) {
            if func.state().need_manual_drop() {
                unsafe { func.drop_state(AggrState::new(self.addr, loc)) }
            }
        }
    }

    fn try_fold_part(&mut self, part: &PartInfoPtr) -> Result<bool> {
        let Ok(part_info) = FuseBlockPartInfo::from_part(part) else {
            return Ok(false);
        };
        let Some(contributions) = extract_part_contributions(part_info, &self.config) else {
            return Ok(false);
        };

        let mut to_flush = Vec::new();
        for (idx, contribution) in contributions.into_iter().enumerate() {
            match contribution {
                PartItemContribution::Count(delta) => {
                    self.counts[idx] = self.counts[idx].checked_add(delta).ok_or_else(|| {
                        ErrorCode::Overflow("Metadata aggregation row count overflow")
                    })?;
                }
                PartItemContribution::Extreme(Some(scalar)) => {
                    self.pending_extremes[idx].push(scalar.clone());
                    if self.pending_extremes[idx].len() >= EXTREME_FLUSH_BATCH_SIZE {
                        to_flush.push(idx);
                    }
                }
                PartItemContribution::Extreme(None) => {}
            }
        }
        for idx in to_flush {
            self.flush_extremes(idx)?;
        }

        self.folded_blocks += 1;
        self.scan_progress.incr(&ProgressValues {
            rows: part_info.nums_rows,
            bytes: 0,
        });
        if self.config.record_partitions {
            Profile::record_usize_profile(ProfileStatisticsName::ScanPartitions, 1);
        }
        Ok(true)
    }
}

impl Drop for MetadataAggPartitionSplitter {
    fn drop(&mut self) {
        self.tx.take();
        self.drop_states();
    }
}

impl BlockMetaTransform<BlockPartitionMeta> for MetadataAggPartitionSplitter {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Error;
    const NAME: &'static str = "MetadataAggPartitionSplitter";

    fn transform(&mut self, meta: BlockPartitionMeta) -> Result<Vec<DataBlock>> {
        if !self.runtime_scan_filters.is_empty()
            || !self.ctx.get_runtime_filters(self.config.scan_id).is_empty()
        {
            return Ok(vec![DataBlock::empty_with_meta(
                BlockPartitionMeta::create(meta.part_ptr),
            )]);
        }

        let mut boundary_parts = Vec::new();
        for part in meta.part_ptr {
            if !self.try_fold_part(&part)? {
                boundary_parts.push(part);
            }
        }

        if boundary_parts.is_empty() {
            Ok(vec![])
        } else {
            Ok(vec![DataBlock::empty_with_meta(
                BlockPartitionMeta::create(boundary_parts),
            )])
        }
    }

    fn on_finish(&mut self) -> Result<()> {
        let Some(tx) = self.tx.take() else {
            return Ok(());
        };
        if self.folded_blocks > 0 {
            self.flush_all()?;
            let block = serialize_single_state(self.addr, &self.states_layout, &self.funcs)?;
            let _ = tx.try_send(block);
        }
        self.drop_states();
        Ok(())
    }
}

/// Emits the serialized partial aggregate state blocks produced by `MetadataAggPartitionSplitter`
/// streams so `AggregateFinal` merges them alongside boundary-scan partial states.
struct MetadataAggStateSource {
    output: Arc<OutputPort>,
    rx: Receiver<DataBlock>,
    next_block: Option<DataBlock>,
    finished: bool,
}

impl MetadataAggStateSource {
    fn create(output: Arc<OutputPort>, rx: Receiver<DataBlock>) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            output,
            rx,
            next_block: None,
            finished: false,
        })))
    }
}

#[async_trait::async_trait]
impl Processor for MetadataAggStateSource {
    fn name(&self) -> String {
        String::from("MetadataAggStateSource")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.rx.close();
            self.next_block = None;
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(block) = self.next_block.take() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }

        if self.finished {
            self.output.finish();
            return Ok(Event::Finished);
        }

        match self.rx.try_recv() {
            Ok(block) => {
                self.output.push_data(Ok(block));
                Ok(Event::NeedConsume)
            }
            Err(TryRecvError::Closed) => {
                self.finished = true;
                self.output.finish();
                Ok(Event::Finished)
            }
            Err(TryRecvError::Empty) => Ok(Event::Async),
        }
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match self.rx.recv().await {
            Ok(block) => self.next_block = Some(block),
            Err(_) => self.finished = true,
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::types::F64;
    use databend_common_expression::types::NumberDataType;
    use databend_storages_common_pruner::BlockMetaIndex;
    use databend_storages_common_pruner::IndexMatches;
    use databend_storages_common_table_meta::meta::ColumnMeta;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;

    use super::*;

    fn make_part(
        rows: u64,
        prewhere_all_true: bool,
        col_stats: HashMap<ColumnId, ColumnStatistics>,
        col_ids: &[ColumnId],
    ) -> FuseBlockPartInfo {
        let columns_meta = col_ids
            .iter()
            .map(|&id| (id, ColumnMeta::Parquet(SingleColumnMeta::new(0, 100, rows))))
            .collect();
        FuseBlockPartInfo {
            location: "block-0".to_string(),
            bloom_filter_index_location: None,
            bloom_filter_index_size: 0,
            create_on: None,
            nums_rows: rows as usize,
            columns_meta,
            columns_stat: Some(col_stats),
            compression: Compression::Lz4Raw,
            sort_min_max: None,
            block_meta_index: Some(BlockMetaIndex {
                prewhere_all_true,
                ..Default::default()
            }),
            column_groups: vec![],
        }
    }

    fn base_config(items: Vec<MetadataAggItem>) -> MetadataFoldConfig {
        MetadataFoldConfig {
            scan_id: 0,
            has_prewhere: true,
            unknown_string_truncation: false,
            items,
            record_partitions: false,
        }
    }

    #[test]
    fn test_extract_requires_prewhere_all_true_when_filtered() {
        let stats = HashMap::from([(
            0,
            ColumnStatistics::new(Scalar::from(10_i32), Scalar::from(20_i32), 0, 40, Some(5)),
        )]);
        let cfg = base_config(vec![MetadataAggItem::CountRows]);

        let boundary = make_part(10, false, stats.clone(), &[0]);
        assert!(extract_part_contributions(&boundary, &cfg).is_none());

        let all_true = make_part(10, true, stats, &[0]);
        let contrib = extract_part_contributions(&all_true, &cfg).unwrap();
        assert!(matches!(contrib.as_slice(), [PartItemContribution::Count(
            10
        )]));
    }

    #[test]
    fn test_extract_rejects_range_and_rows_only_index_matches() {
        let cfg = base_config(vec![MetadataAggItem::CountRows]);
        let mut with_range = make_part(10, true, HashMap::new(), &[]);
        with_range.block_meta_index.as_mut().unwrap().range = Some(0..5);
        assert!(extract_part_contributions(&with_range, &cfg).is_none());

        let mut with_index = make_part(10, true, HashMap::new(), &[]);
        with_index
            .block_meta_index
            .as_mut()
            .unwrap()
            .inverted_index_matches = Some(IndexMatches {
            rows: vec![1, 2],
            scores: None,
            rows_only: true,
        });
        assert!(extract_part_contributions(&with_index, &cfg).is_none());
    }

    #[test]
    fn test_extract_nullable_count_and_all_null_extremes() {
        let int32 = DataType::Number(NumberDataType::Int32);
        let cfg = base_config(vec![
            MetadataAggItem::CountRows,
            MetadataAggItem::CountColumn {
                col_id: 0,
                nullable: true,
                is_computed: false,
            },
            MetadataAggItem::MinColumn {
                col_id: 0,
                arg_type: int32.wrap_nullable(),
                inner_type: int32.clone(),
                truncate_len: STATS_STRING_PREFIX_LEN,
            },
            MetadataAggItem::MaxColumn {
                col_id: 0,
                arg_type: int32.wrap_nullable(),
                inner_type: int32,
                truncate_len: STATS_STRING_PREFIX_LEN,
            },
        ]);

        // Partially null AllTrue block.
        let part = make_part(
            10,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(Scalar::from(3_i32), Scalar::from(9_i32), 4, 24, Some(3)),
            )]),
            &[0],
        );
        let c = extract_part_contributions(&part, &cfg).unwrap();
        assert!(matches!(c[0], PartItemContribution::Count(10)));
        assert!(matches!(c[1], PartItemContribution::Count(6)));
        assert!(
            matches!(c[2], PartItemContribution::Extreme(Some(s)) if *s == Scalar::from(3_i32))
        );
        assert!(
            matches!(c[3], PartItemContribution::Extreme(Some(s)) if *s == Scalar::from(9_i32))
        );

        // All-NULL AllTrue block contributes 0 to COUNT(col) and nothing to MIN/MAX.
        let all_null = make_part(
            5,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(Scalar::Null, Scalar::Null, 5, 0, Some(0)),
            )]),
            &[0],
        );
        let c = extract_part_contributions(&all_null, &cfg).unwrap();
        assert!(matches!(c[0], PartItemContribution::Count(5)));
        assert!(matches!(c[1], PartItemContribution::Count(0)));
        assert!(matches!(c[2], PartItemContribution::Extreme(None)));
        assert!(matches!(c[3], PartItemContribution::Extreme(None)));
    }

    #[test]
    fn test_extract_rejects_truncated_strings_and_attached_tables() {
        let cfg = base_config(vec![
            MetadataAggItem::MinColumn {
                col_id: 0,
                arg_type: DataType::String,
                inner_type: DataType::String,
                truncate_len: STATS_STRING_PREFIX_LEN,
            },
            MetadataAggItem::MaxColumn {
                col_id: 0,
                arg_type: DataType::String,
                inner_type: DataType::String,
                truncate_len: STATS_STRING_PREFIX_LEN,
            },
        ]);

        // Short strings (< 16 chars) are exact.
        let short = make_part(
            4,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(
                    Scalar::String("alpha".to_string()),
                    Scalar::String("omega".to_string()),
                    0,
                    20,
                    Some(2),
                ),
            )]),
            &[0],
        );
        assert!(extract_part_contributions(&short, &cfg).is_some());

        // Attached table has unknown truncation length -> must NOT fold string MIN/MAX.
        let mut attached_cfg = cfg.clone();
        attached_cfg.unknown_string_truncation = true;
        assert!(extract_part_contributions(&short, &attached_cfg).is_none());

        // Max at truncate_len (16 chars) may be truncated -> entire block falls back to scan.
        let truncated_max = make_part(
            4,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(
                    Scalar::String("alpha".to_string()),
                    Scalar::String("z".repeat(STATS_STRING_PREFIX_LEN)),
                    0,
                    80,
                    Some(2),
                ),
            )]),
            &[0],
        );
        assert!(extract_part_contributions(&truncated_max, &cfg).is_none());

        // Unknown max (Scalar::Null with non-null rows) -> must NOT fold MAX.
        let unknown_max = make_part(
            4,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(
                    Scalar::String("alpha".to_string()),
                    Scalar::Null,
                    0,
                    80,
                    Some(2),
                ),
            )]),
            &[0],
        );
        assert!(extract_part_contributions(&unknown_max, &cfg).is_none());
    }

    #[test]
    fn test_extract_rejects_float_nan_for_min_max_but_allows_count() {
        let f64_ty = DataType::Number(NumberDataType::Float64);
        let nan_part = make_part(
            3,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(
                    Scalar::Number(NumberScalar::Float64(F64::from(1.5))),
                    Scalar::Number(NumberScalar::Float64(F64::from(f64::NAN))),
                    0,
                    24,
                    Some(2),
                ),
            )]),
            &[0],
        );

        let min_cfg = base_config(vec![MetadataAggItem::MinColumn {
            col_id: 0,
            arg_type: f64_ty.clone(),
            inner_type: f64_ty.clone(),
            truncate_len: STATS_STRING_PREFIX_LEN,
        }]);
        assert!(extract_part_contributions(&nan_part, &min_cfg).is_none());

        let max_cfg = base_config(vec![MetadataAggItem::MaxColumn {
            col_id: 0,
            arg_type: f64_ty.clone(),
            inner_type: f64_ty,
            truncate_len: STATS_STRING_PREFIX_LEN,
        }]);
        assert!(extract_part_contributions(&nan_part, &max_cfg).is_none());

        // COUNT(col) is still exact for a float column containing NaN (NaN is not NULL).
        let count_cfg = base_config(vec![MetadataAggItem::CountColumn {
            col_id: 0,
            nullable: true,
            is_computed: false,
        }]);
        let contrib = extract_part_contributions(&nan_part, &count_cfg).unwrap();
        assert!(matches!(contrib.as_slice(), [PartItemContribution::Count(
            3
        )]));
    }

    #[test]
    fn test_extract_rejects_type_mismatch_and_missing_column() {
        let int64 = DataType::Number(NumberDataType::Int64);
        let cfg = base_config(vec![MetadataAggItem::MinColumn {
            col_id: 0,
            arg_type: int64.clone(),
            inner_type: int64,
            truncate_len: STATS_STRING_PREFIX_LEN,
        }]);

        // Legacy block wrote Int32 stats before ALTER TABLE MODIFY COLUMN to Int64.
        let wrong_type = make_part(
            5,
            true,
            HashMap::from([(
                0,
                ColumnStatistics::new(Scalar::from(1_i32), Scalar::from(5_i32), 0, 20, Some(5)),
            )]),
            &[0],
        );
        assert!(extract_part_contributions(&wrong_type, &cfg).is_none());

        // Legacy block written before ADD COLUMN lacks column 0 in columns_meta.
        let missing_col = make_part(5, true, HashMap::new(), &[]);
        assert!(extract_part_contributions(&missing_col, &cfg).is_none());
    }

    #[test]
    fn test_splitter_flushes_extremes_across_multiple_batches() -> Result<()> {
        use databend_common_expression::DataField;
        use databend_common_expression::DataSchemaRefExt;
        use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
        use databend_common_functions::aggregates::AGGR_REGISTRY;

        let int32 = DataType::Number(NumberDataType::Int32);
        let nullable_int32 = int32.wrap_nullable();
        let schema = DataSchemaRefExt::create(vec![DataField::new("0", nullable_int32.clone())]);

        let count_star = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count",
            params: &[],
            args_type: &[],
            distinct: false,
            order_by: &[],
        })?;
        let count_col = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "count",
            params: &[],
            args_type: std::slice::from_ref(&nullable_int32),
            distinct: false,
            order_by: &[],
        })?;
        let min_col = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "min",
            params: &[],
            args_type: std::slice::from_ref(&nullable_int32),
            distinct: false,
            order_by: &[],
        })?;
        let max_col = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "max",
            params: &[],
            args_type: std::slice::from_ref(&nullable_int32),
            distinct: false,
            order_by: &[],
        })?;

        let params = AggregatorParams::try_create(
            schema,
            vec![],
            &[],
            &[count_star, count_col, min_col, max_col],
            &[vec![], vec![0], vec![0], vec![0]],
            65536,
            1024 * 1024,
        )?;
        let config = Arc::new(base_config(vec![
            MetadataAggItem::CountRows,
            MetadataAggItem::CountColumn {
                col_id: 0,
                nullable: true,
                is_computed: false,
            },
            MetadataAggItem::MinColumn {
                col_id: 0,
                arg_type: nullable_int32.clone(),
                inner_type: int32.clone(),
                truncate_len: STATS_STRING_PREFIX_LEN,
            },
            MetadataAggItem::MaxColumn {
                col_id: 0,
                arg_type: nullable_int32,
                inner_type: int32,
                truncate_len: STATS_STRING_PREFIX_LEN,
            },
        ]));

        // Feed > EXTREME_FLUSH_BATCH_SIZE blocks (300 AllTrue + 2 KeepSome) through the folding
        // state directly and verify serialized partial states match exact counts and extremes.
        let (tx, rx) = async_channel::unbounded();
        let states_layout = params.states_layout.as_ref().unwrap().clone();
        let arena = Bump::new();
        let addr: StateAddr = arena.alloc_layout(states_layout.layout).into();
        for (func, loc) in params
            .aggregate_functions
            .iter()
            .zip(states_layout.states_loc.iter())
        {
            func.init_state(AggrState::new(addr, loc));
        }

        let mut counts = vec![0u64; config.items.len()];
        let mut pending: Vec<Vec<Scalar>> = vec![Vec::new(); config.items.len()];
        let mut boundary_count = 0usize;

        for i in 0..(EXTREME_FLUSH_BATCH_SIZE + 44) {
            let all_true = i % 150 != 0;
            let val = (i as i32) * 10 - 500;
            let part = make_part(
                4,
                all_true,
                HashMap::from([(
                    0,
                    ColumnStatistics::new(Scalar::from(val), Scalar::from(val + 3), 1, 16, Some(3)),
                )]),
                &[0],
            );
            let Some(contribs) = extract_part_contributions(&part, &config) else {
                boundary_count += 1;
                continue;
            };
            for (idx, contrib) in contribs.into_iter().enumerate() {
                match contrib {
                    PartItemContribution::Count(delta) => counts[idx] += delta,
                    PartItemContribution::Extreme(Some(s)) => {
                        pending[idx].push(s.clone());
                        if pending[idx].len() >= EXTREME_FLUSH_BATCH_SIZE {
                            let arg_type = match &config.items[idx] {
                                MetadataAggItem::MinColumn { arg_type, .. }
                                | MetadataAggItem::MaxColumn { arg_type, .. } => arg_type,
                                _ => unreachable!(),
                            };
                            let mut b = ColumnBuilder::with_capacity(arg_type, pending[idx].len());
                            for sc in pending[idx].drain(..) {
                                b.push(sc.as_ref());
                            }
                            let blk = DataBlock::new_from_columns(vec![b.build()]);
                            params.aggregate_functions[idx].accumulate(
                                AggrState::new(addr, &states_layout.states_loc[idx]),
                                ProjectedBlock::project(&[0], &blk),
                            )?;
                        }
                    }
                    PartItemContribution::Extreme(None) => {}
                }
            }
        }
        assert_eq!(boundary_count, 2);

        for idx in 0..config.items.len() {
            match &config.items[idx] {
                MetadataAggItem::CountRows
                | MetadataAggItem::CountZero
                | MetadataAggItem::CountColumn { .. } => {
                    let serialized = BlockEntry::Column(Column::Tuple(vec![
                        UInt64Type::from_data(vec![counts[idx]]),
                    ]));
                    params.aggregate_functions[idx].merge_serialized(
                        AggregateStateSet::new(
                            std::slice::from_ref(&addr),
                            &states_layout.states_loc[idx],
                        ),
                        &serialized,
                    )?;
                }
                MetadataAggItem::MinColumn { arg_type, .. }
                | MetadataAggItem::MaxColumn { arg_type, .. } => {
                    if !pending[idx].is_empty() {
                        let mut b = ColumnBuilder::with_capacity(arg_type, pending[idx].len());
                        for sc in pending[idx].drain(..) {
                            b.push(sc.as_ref());
                        }
                        let blk = DataBlock::new_from_columns(vec![b.build()]);
                        params.aggregate_functions[idx].accumulate(
                            AggrState::new(addr, &states_layout.states_loc[idx]),
                            ProjectedBlock::project(&[0], &blk),
                        )?;
                    }
                }
            }
        }

        let state_block =
            serialize_single_state(addr, &states_layout, &params.aggregate_functions)?;
        tx.try_send(state_block).unwrap();
        drop(tx);
        let received = rx.try_recv().unwrap();

        // Finalize via the standard merge_serialized + merge_result path.
        let final_addr: StateAddr = arena.alloc_layout(states_layout.layout).into();
        let mut results = Vec::new();
        for (idx, (func, loc)) in params
            .aggregate_functions
            .iter()
            .zip(states_layout.states_loc.iter())
            .enumerate()
        {
            func.init_state(AggrState::new(final_addr, loc));
            func.merge_serialized(
                AggregateStateSet::new(std::slice::from_ref(&final_addr), loc),
                received.get_by_offset(idx),
            )?;
            let mut builder = ColumnBuilder::with_capacity(&func.signature().return_type, 1);
            func.merge_result(AggrState::new(final_addr, loc), &mut builder)?;
            let col = builder.build();
            results.push(col.index(0).unwrap().to_string());
            if func.state().need_manual_drop() {
                unsafe {
                    func.drop_state(AggrState::new(addr, loc));
                    func.drop_state(AggrState::new(final_addr, loc));
                }
            }
        }

        // 298 AllTrue blocks (indices 1..300 excluding 150):
        // count(*) = 298 * 4 = 1192, count(col) = 298 * 3 = 894,
        // min = 1*10 - 500 = -490, max = 299*10 - 500 + 3 = 2493.
        assert_eq!(results, vec!["1192", "894", "-490", "2493"]);
        Ok(())
    }
}
