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
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextLicense;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnRef;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_license::license::Feature::ComputedColumn;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::create_dummy_item;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::MetadataRef;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::binder::stored_computed_fields;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MatchExpr;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::DedupMode;
use databend_common_sql::plans::InPlaceUpdate;
use databend_common_sql::plans::MatchedEvaluator;
use databend_common_sql::plans::Mutation;
use databend_common_sql::plans::SourceLazyTable;
use databend_common_sql::plans::UnmatchedEvaluator;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::BlockIdPartitionExchange;
use databend_common_storages_fuse::operations::InPlaceUpdateSpec;
use databend_common_storages_fuse::operations::MergeIntoNotMatchedProcessor;
use databend_common_storages_fuse::operations::MutationSplitProcessor;
use databend_common_storages_fuse::operations::TransformBlockTaskPacker;
use databend_common_storages_fuse::operations::TransformInPlacePatch;
use databend_common_storages_fuse::operations::TransformInPlacePrefetch;
use databend_common_storages_fuse::operations::TransformMatchedBlockUpload;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::UnMatchedExprs;
use databend_common_storages_fuse::operations::compute_in_place_prefetch_width;
use databend_common_storages_fuse::operations::compute_in_place_upload_width;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;

use super::CommitType;
use super::mutation_guard::build_matched_pre_filter;
use super::physical_mutation::PREDICATE_COLUMN_INDEX;
use super::physical_mutation::build_block_id_shuffle_exchange;
use super::physical_mutation::build_source_row_fetch_all;
use super::physical_mutation::build_source_row_fetch_split;
use super::physical_mutation::generate_update_list;
use crate::physical_plans::CommitSink;
use crate::physical_plans::Exchange;
use crate::physical_plans::Filter;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::MutationSplit;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::format::MutationInPlaceFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::builders::SortPipelineBuilder;

/// The matched and not-matched work of a MERGE INTO or UPDATE ... FROM whose matched rows are
/// updated in place. Replaces `MutationSplit`, `RowFetch`, `MutationManipulate`,
/// `MutationOrganize` and `Mutation`:
///
/// ```text
///            [MixedMatched: MutationSplitProcessor, drops by matched_guard]
///             matched |                 | not matched
///   project to payload                  MergeIntoNotMatchedProcessor
///   BlockIdPartitionExchange            fill columns, compact, cluster sort
///   sort by _row_id (spills)            TransformSerializeBlock
///   TransformBlockTaskPacker                  |
///   TransformInPlacePrefetch                  |
///   TransformInPlacePatch                     |
///   TransformMatchedBlockUpload               |
///             +--------> MutationLogs <-------+
/// ```
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct MutationInPlace {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub target_table_index: usize,
    pub strategy: MutationStrategy,
    /// The position of `_row_id` in the input.
    pub row_id_offset: usize,
    /// The input positions of the payload columns, `_row_id` first.
    pub payload: Vec<usize>,
    /// `MixedMatched` only: drops the matched rows that no matched clause takes. A
    /// `MatchedOnly` input is filtered before the shuffle instead.
    pub matched_guard: Option<RemoteExpr>,
    /// True when `MutationSplit` (and branched source `RowFetch`) already ran upstream,
    /// producing interleaved `[matched_0, unmatched_0, ...]` lanes.
    #[serde(default)]
    pub pre_split: bool,
    /// Schema of the matched lanes (populated when branched source `RowFetch` runs upstream).
    #[serde(default)]
    pub matched_schema: Option<DataSchemaRef>,
    pub spec: InPlaceUpdateSpec,
    pub unmatched: UnMatchedExprs,
    pub unmatched_schema: DataSchemaRef,
    pub segments: Vec<(usize, Location)>,
    pub table_meta_timestamps: TableMetaTimestamps,
}

#[typetag::serde]
impl IPhysicalPlan for MutationInPlace {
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
        Ok(DataSchemaRef::default())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(MutationInPlaceFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let mut plan = self.clone();
        plan.input = children.pop().unwrap();
        PhysicalPlan::new(plan)
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let tbl = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(tbl.as_ref())?;
        if table
            .schema()
            .fields()
            .iter()
            .any(|field| matches!(field.computed_expr(), Some(ComputedExpr::Stored(_))))
        {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(builder.ctx.get_license_key(), ComputedColumn)?;
        }
        // The patched and the not matched blocks are stored blocks, without the virtual computed
        // columns.
        let stored_schema = table.schema_with_stream().remove_virtual_computed_fields();
        let cluster_stats_gen = table.get_cluster_stats_gen(
            builder.ctx.clone(),
            0,
            table.get_block_thresholds(),
            DataSchema::from(&stored_schema).into(),
        )?;

        let mixed = matches!(self.strategy, MutationStrategy::MixedMatched);
        let matched_lanes = if mixed {
            if self.pre_split {
                let width = builder.main_pipeline.output_len();
                if width < 2 || !width.is_multiple_of(2) {
                    return Err(ErrorCode::Internal(format!(
                        "in-place pre-split expects an even number of lanes, got {width}"
                    )));
                }
                let lanes = width / 2;
                let rule = (0..width)
                    .map(|index| index / 2 + (index % 2) * lanes)
                    .collect();
                builder.main_pipeline.reorder_inputs(rule);
                lanes
            } else {
                self.build_split(builder)?
            }
        } else {
            builder.main_pipeline.output_len()
        };
        self.build_matched(builder, table, &cluster_stats_gen, matched_lanes, mixed)?;
        if mixed {
            self.build_not_matched(builder, &tbl, &cluster_stats_gen)?;
        }
        Ok(())
    }
}

impl MutationInPlace {
    /// Splits each lane into its matched and its not matched rows, the matched outputs first,
    /// and drops the matched rows `matched_guard` rejects. Returns the number of matched lanes.
    fn build_split(&self, builder: &mut PipelineBuilder) -> Result<usize> {
        builder
            .main_pipeline
            .try_resize(builder.settings.get_max_threads()? as usize)?;
        let lanes = builder.main_pipeline.output_len();
        let guard = self
            .matched_guard
            .as_ref()
            .map(|guard| guard.as_expr(&BUILTIN_FUNCTIONS));
        let items = (0..lanes)
            .map(|_| {
                let mut split = MutationSplitProcessor::create(self.row_id_offset as u32)?;
                if let Some(guard) = guard.clone() {
                    split = split.with_matched_guard(guard, builder.func_ctx.clone())?;
                }
                Ok(split.into_pipe_item())
            })
            .collect::<Result<Vec<_>>>()?;
        builder
            .main_pipeline
            .add_pipe(Pipe::create(lanes, lanes * 2, items));
        let rule = (0..lanes * 2)
            .map(|index| index / 2 + (index % 2) * lanes)
            .collect();
        builder.main_pipeline.reorder_inputs(rule);
        Ok(lanes)
    }

    /// Sorts the rows of the first `matched_lanes` outputs by `_row_id`, so that the rows of
    /// a target block are together, and patches each block once. With `merge_logs`, the logs
    /// end in one output.
    fn build_matched(
        &self,
        builder: &mut PipelineBuilder,
        table: &FuseTable,
        cluster_stats_gen: &ClusterStatsGenerator,
        matched_lanes: usize,
        merge_logs: bool,
    ) -> Result<()> {
        let settings = builder.settings.clone();
        let max_threads = settings.get_max_threads()? as usize;
        let max_block_size = settings.get_max_block_size()? as usize;
        let max_io = settings.get_max_storage_io_requests()? as usize;
        let ctx = builder.ctx.clone();
        let func_ctx = builder.func_ctx.clone();
        let input_schema = match &self.matched_schema {
            Some(schema) => schema.clone(),
            None => self.input.output_schema()?,
        };
        // `_row_id` is sorted as UInt64: a matched row has one, also out of an outer join.
        let row_id = input_schema.field(self.payload[0]);
        let mut operators = vec![];
        let mut projection = self.payload.clone();
        if row_id.data_type().is_nullable() {
            let expr = check_function(
                None,
                "assume_not_null",
                &[],
                vec![Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: self.payload[0],
                    data_type: row_id.data_type().clone(),
                    display_name: row_id.name().clone(),
                })],
                &BUILTIN_FUNCTIONS,
            )?;
            operators.push(BlockOperator::Map {
                exprs: vec![expr],
                projections: None,
            });
            projection[0] = input_schema.num_fields();
        }
        operators.push(BlockOperator::Project { projection });
        let mut payload_fields = self
            .payload
            .iter()
            .map(|position| input_schema.field(*position).clone())
            .collect::<Vec<_>>();
        payload_fields[0] = DataField::new(row_id.name(), DataType::Number(NumberDataType::UInt64));
        let payload_schema = DataSchemaRefExt::create(payload_fields);
        let shared = table.in_place_patch_shared(
            ctx.clone(),
            cluster_stats_gen.clone(),
            self.segments.clone(),
            self.table_meta_timestamps,
        )?;
        builder
            .main_pipeline
            .build_on_outputs(0..matched_lanes, |pipeline| {
                pipeline.add_transformer(|| {
                    CompoundBlockOperator::new(
                        operators.clone(),
                        func_ctx.clone(),
                        input_schema.num_fields(),
                    )
                });
                // Coalesce micro-blocks (e.g. post-HashJoin / Flight Exchange streaming batches)
                // before scattering across lanes and before `_row_id` sort so `LoserTreeSort`
                // merges compact payload runs instead of hundreds of thousands of tiny slices.
                pipeline.add_accumulating_transformer(|| {
                    CoalesceBlocks::new(max_block_size, COALESCE_PAYLOAD_BLOCK_BYTES)
                });
                // Route all the rows of a target block to one lane.
                if max_threads > 1 {
                    pipeline
                        .exchange(max_threads, Arc::new(BlockIdPartitionExchange::create(0)))?;
                    pipeline.add_accumulating_transformer(|| {
                        CoalesceBlocks::new(max_block_size, COALESCE_PAYLOAD_BLOCK_BYTES)
                    });
                } else {
                    pipeline.try_resize(1)?;
                }
                SortPipelineBuilder::create(
                    ctx.clone(),
                    payload_schema,
                    Arc::from([SortColumnDescription {
                        offset: 0,
                        asc: true,
                        nulls_first: false,
                    }]),
                    None,
                    settings.get_enable_fixed_rows_sort()?,
                )?
                .with_block_size_hit(max_block_size)
                .build_local_full_sort_pipeline(pipeline, false)?;
                pipeline
                    .add_accumulating_transformer(|| TransformBlockTaskPacker::create(&self.spec));

                // Each task goes to the first worker that takes one.
                let is_remote = shared.is_remote_storage();
                let width = compute_in_place_prefetch_width(max_threads, max_io, is_remote);
                pipeline.resize(width, true)?;
                let items = (0..width)
                    .map(|_| TransformInPlacePrefetch::into_pipe_item(shared.clone()))
                    .collect();
                pipeline.add_pipe(Pipe::create(width, width, items));
                pipeline.resize(max_threads, true)?;
                let items = (0..max_threads)
                    .map(|_| {
                        TransformInPlacePatch::try_into_pipe_item(
                            shared.clone(),
                            &self.spec,
                            func_ctx.clone(),
                        )
                    })
                    .collect::<Result<_>>()?;
                pipeline.add_pipe(Pipe::create(max_threads, max_threads, items));
                let width = compute_in_place_upload_width(max_threads, max_io, is_remote);
                pipeline.resize(width, true)?;
                let items = (0..width)
                    .map(|_| TransformMatchedBlockUpload::into_pipe_item())
                    .collect();
                pipeline.add_pipe(Pipe::create(width, width, items));
                if merge_logs {
                    pipeline.try_resize(1)?;
                }
                Ok(())
            })
    }

    /// Inserts the not matched rows as the RowFetch-based path does. Output 0 holds the logs of
    /// the patched blocks and passes through.
    fn build_not_matched(
        &self,
        builder: &mut PipelineBuilder,
        tbl: &Arc<dyn Table>,
        cluster_stats_gen: &ClusterStatsGenerator,
    ) -> Result<()> {
        let table = FuseTable::try_from_table(tbl.as_ref())?;
        let lanes = builder.main_pipeline.output_len() - 1;
        let max_block_size = builder.settings.get_max_block_size()? as usize;
        if lanes > 0 {
            builder
                .main_pipeline
                .build_on_outputs(1..lanes + 1, |pipeline| {
                    pipeline.add_accumulating_transformer(|| {
                        CoalesceBlocks::new(max_block_size, COALESCE_PAYLOAD_BLOCK_BYTES)
                    });
                    Ok(())
                })?;
        }
        let mut items = Vec::with_capacity(lanes + 1);
        items.push(create_dummy_item());
        for _ in 0..lanes {
            items.push(
                MergeIntoNotMatchedProcessor::create(
                    self.unmatched.clone(),
                    self.unmatched_schema.clone(),
                    builder.func_ctx.clone(),
                    builder.ctx.clone(),
                )?
                .into_pipe_item(),
            );
        }
        builder
            .main_pipeline
            .add_pipe(Pipe::create(lanes + 1, lanes + 1, items));
        builder.build_fill_columns_in_merge_into(
            tbl.clone(),
            lanes,
            true,
            self.unmatched.clone(),
        )?;
        builder.build_compact_and_cluster_sort_in_merge_into(
            table,
            true,
            lanes,
            table.get_block_thresholds(),
        )?;
        let mut items = Vec::with_capacity(lanes + 1);
        items.push(create_dummy_item());
        for _ in 0..lanes {
            items.push(
                TransformSerializeBlock::try_create(
                    builder.ctx.clone(),
                    InputPort::create(),
                    OutputPort::create(),
                    table,
                    cluster_stats_gen.clone(),
                    MutationKind::MergeInto,
                    self.table_meta_timestamps,
                )?
                .into_pipe_item(),
            );
        }
        builder
            .main_pipeline
            .add_pipe(Pipe::create(lanes + 1, lanes + 1, items));
        Ok(())
    }
}

/// A stored field of the target table, as the statement binds it.
struct TargetField {
    /// The field of `schema_with_stream()`.
    field_index: FieldIndex,
    data_type: DataType,
    /// The position of the field in a stored block.
    stored_position: usize,
}

/// The target table of an in-place mutation. Three column numberings meet here: fields of
/// `table.schema()`, fields of `schema_with_stream()` (the clauses' `FieldIndex`), and positions
/// in a stored block, the fields of `schema_with_stream().remove_virtual_computed_fields()`.
/// They are mapped by name.
struct InPlaceTarget<'a> {
    table: &'a dyn Table,
    /// The database and the name that qualify the target columns in the statement.
    database: Option<&'a str>,
    name: String,
    schema_with_stream: Arc<TableSchema>,
    stored_schema: TableSchema,
    /// The binding of each stored field, by symbol.
    fields: BTreeMap<Symbol, TargetField>,
}

impl<'a> InPlaceTarget<'a> {
    fn try_create(
        table: &'a dyn Table,
        mutation: &'a Mutation,
        metadata: &MetadataRef,
    ) -> Result<Self> {
        let (database, name) = match &mutation.table_name_alias {
            None => (
                Some(mutation.database_name.as_str()),
                mutation.table_name.clone(),
            ),
            Some(alias) => (None, alias.clone()),
        };
        let schema_with_stream = table.schema_with_stream();
        let stored_schema = schema_with_stream.remove_virtual_computed_fields();
        let meta = metadata.read();
        let mut fields = BTreeMap::new();
        for (field_index, field) in schema_with_stream.fields().iter().enumerate() {
            if matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))) {
                continue;
            }
            let Some(binding) = mutation.bind_context.columns.iter().find(|binding| {
                matches!(
                    meta.column(binding.index),
                    ColumnEntry::BaseTableColumn(col)
                        if col.table_index == mutation.target_table_index
                            && col.path_indices.is_none()
                            && col.virtual_expr.is_none()
                ) && BindContext::match_column_binding(database, Some(&name), field.name(), binding)
            }) else {
                continue;
            };
            fields.insert(binding.index, TargetField {
                field_index,
                data_type: *binding.data_type.clone(),
                stored_position: stored_schema.index_of(field.name())?,
            });
        }
        Ok(Self {
            table,
            database,
            name,
            schema_with_stream,
            stored_schema,
            fields,
        })
    }

    fn stored_position(&self, field_index: FieldIndex) -> Result<usize> {
        self.stored_schema
            .index_of(self.schema_with_stream.field(field_index).name())
    }
}

/// The columns the matched clauses read, without the conditions if `skip_conditions`.
fn matched_used_columns(
    matched_evaluators: &[MatchedEvaluator],
    skip_conditions: bool,
) -> ColumnSet {
    let mut used_columns = ColumnSet::new();
    for evaluator in matched_evaluators {
        if !skip_conditions && let Some(condition) = &evaluator.condition {
            condition.collect_used_columns(&mut used_columns);
        }
        for expr in evaluator.update.iter().flat_map(|update| update.values()) {
            expr.collect_used_columns(&mut used_columns);
        }
    }
    used_columns
}

/// `plan` without the rows `guard` rejects, and with only the `payload_columns`.
fn filter_to_payload(
    plan: PhysicalPlan,
    guard: RemoteExpr,
    payload_columns: &[Symbol],
) -> Result<PhysicalPlan> {
    let input_schema = plan.output_schema()?;
    let projections = payload_columns
        .iter()
        .map(|column| input_schema.index_of(&column.to_string()))
        .collect::<Result<_>>()?;
    Ok(PhysicalPlan::new(Filter {
        meta: PhysicalPlanMeta::new("Filter"),
        projections,
        input: plan,
        predicates: vec![guard],
        stat_info: None,
        is_secure: false,
    }))
}

/// The payload positions that take, per target row, the first non-NULL value among its matched
/// rows.
fn any_columns(dedup: &DedupMode, payload_columns: &[Symbol]) -> Result<Option<Vec<usize>>> {
    let DedupMode::AnyPerColumn { columns } = dedup else {
        return Ok(None);
    };
    columns
        .iter()
        .map(|column| {
            payload_columns
                .iter()
                .position(|payload_column| payload_column == column)
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "in-place update: column {column} is not in the payload"
                    ))
                })
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

impl PhysicalPlanBuilder {
    /// Builds the `MutationInPlace` plan of a MERGE INTO or UPDATE ... FROM over its built
    /// input, then the commit. With `all_matched_guarded`, the rows that no matched clause takes
    /// are dropped before they are sorted, see [`build_matched_pre_filter`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_mutation_in_place(
        &self,
        mut plan: PhysicalPlan,
        mutation: &Mutation,
        in_place: &InPlaceUpdate,
        table: &dyn Table,
        mutation_build_info: MutationBuildInfo,
        all_matched_guarded: bool,
        active_source_lazy_tables: &[SourceLazyTable],
    ) -> Result<PhysicalPlan> {
        let Mutation {
            bind_context,
            matched_evaluators,
            unmatched_evaluators,
            target_table_index,
            strategy,
            distributed,
            row_id_index,
            row_id_shuffle,
            ..
        } = mutation;
        let target = InPlaceTarget::try_create(table, mutation, &self.metadata)?;
        let pre_input_schema = plan.output_schema()?;
        let matched_guard = if all_matched_guarded {
            build_matched_pre_filter(
                &self.ctx.get_function_context()?,
                matched_evaluators,
                pre_input_schema.as_ref(),
            )?
        } else {
            None
        };
        // A single matched clause takes every matched row the guard keeps, so its condition is
        // dropped: a second evaluation would change the rows a volatile condition keeps.
        let pre_filtered = matched_guard.is_some() && matched_evaluators.len() == 1;
        // The payload holds `_row_id` and the other columns the clauses read; the clauses read
        // the target columns from the stored block.
        let used_columns = matched_used_columns(matched_evaluators, pre_filtered);
        let mut payload_columns = vec![*row_id_index];
        payload_columns.extend(
            used_columns
                .iter()
                .filter(|column| **column != *row_id_index && !target.fields.contains_key(column)),
        );
        let mut unmatched_needed_cols = ColumnSet::new();
        for evaluator in unmatched_evaluators {
            if let Some(cond) = &evaluator.condition {
                cond.collect_used_columns(&mut unmatched_needed_cols);
            }
            for val in &evaluator.values {
                val.collect_used_columns(&mut unmatched_needed_cols);
            }
        }

        let mut matched_guard = match strategy {
            // Every row is matched: the rows no clause takes, and the columns only the guard
            // reads, are dropped before the shuffle. When source RowFetch is active, preserve
            // the source `_row_id` columns instead of lazy payload columns not yet fetched.
            MutationStrategy::MatchedOnly => {
                if let Some(guard) = matched_guard {
                    let mut pre_fetch_columns: Vec<Symbol> = payload_columns
                        .iter()
                        .copied()
                        .filter(|col| pre_input_schema.has_field(&col.to_string()))
                        .collect();
                    for src in active_source_lazy_tables {
                        if src.lazy_columns.iter().any(|c| {
                            used_columns.contains(c) && !pre_input_schema.has_field(&c.to_string())
                        }) && !pre_fetch_columns.contains(&src.row_id_index)
                        {
                            pre_fetch_columns.push(src.row_id_index);
                        }
                    }
                    plan = filter_to_payload(plan, guard, &pre_fetch_columns)?;
                }
                None
            }
            // A not matched row is inserted whatever the guard says: the guard runs on the
            // matched rows, after the split.
            _ => matched_guard,
        };
        let input_schema = plan.output_schema()?;
        let row_id_offset = input_schema.index_of(&row_id_index.to_string())?;
        if *distributed && *row_id_shuffle {
            plan = build_block_id_shuffle_exchange(
                plan,
                bind_context,
                input_schema.clone(),
                *row_id_index,
                row_id_offset,
            )?;
        }

        let mut matched_schema = input_schema.clone();
        let mut unmatched_schema = input_schema;
        let mut pre_split = false;
        match strategy {
            MutationStrategy::MatchedOnly => {
                (plan, matched_schema) = build_source_row_fetch_all(
                    plan,
                    &self.metadata,
                    matched_schema,
                    active_source_lazy_tables,
                    &used_columns,
                )?;
                unmatched_schema = matched_schema.clone();
            }
            MutationStrategy::MixedMatched => {
                let needs_source_fetch = active_source_lazy_tables.iter().any(|src| {
                    src.lazy_columns.iter().any(|c| {
                        (used_columns.contains(c) || unmatched_needed_cols.contains(c))
                            && !matched_schema.has_field(&c.to_string())
                    })
                });
                if needs_source_fetch {
                    plan = PhysicalPlan::new(MutationSplit {
                        input: plan,
                        split_index: row_id_offset,
                        has_row_fetch: false,
                        matched_guard: matched_guard.take(),
                        meta: PhysicalPlanMeta::new("MutationSplit"),
                    });
                    (plan, matched_schema, unmatched_schema, _) = build_source_row_fetch_split(
                        plan,
                        &self.metadata,
                        matched_schema,
                        unmatched_schema,
                        row_id_offset,
                        active_source_lazy_tables,
                        &used_columns,
                        &unmatched_needed_cols,
                    )?;
                    pre_split = true;
                }
            }
            _ => {}
        }

        let payload = payload_columns
            .iter()
            .map(|column| matched_schema.index_of(&column.to_string()))
            .collect::<Result<Vec<_>>>()?;
        let payload_fields = payload
            .iter()
            .map(|position| matched_schema.field(*position).clone())
            .collect();
        let spec = self.in_place_update_spec(
            &target,
            mutation,
            in_place,
            pre_filtered,
            &used_columns,
            &payload_columns,
            payload_fields,
        )?;
        let unmatched = self.in_place_unmatched_exprs(unmatched_evaluators, &unmatched_schema)?;
        let segments = mutation_build_info
            .table_snapshot
            .segments()
            .iter()
            .cloned()
            .enumerate()
            .collect();
        let table_info = table.get_table_info().clone();
        plan = PhysicalPlan::new(MutationInPlace {
            meta: PhysicalPlanMeta::new("MutationInPlace"),
            input: plan,
            table_info: table_info.clone(),
            target_table_index: *target_table_index,
            strategy: strategy.clone(),
            row_id_offset,
            payload,
            matched_guard,
            pre_split,
            matched_schema: Some(matched_schema),
            spec,
            unmatched,
            unmatched_schema,
            segments,
            table_meta_timestamps: mutation_build_info.table_meta_timestamps,
        });

        if *distributed {
            plan = PhysicalPlan::new(Exchange {
                input: plan,
                kind: FragmentKind::Merge,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
                meta: PhysicalPlanMeta::new("Exchange"),
            });
        }

        let mut plan = PhysicalPlan::new(CommitSink {
            input: plan,
            snapshot: mutation_build_info.table_snapshot,
            table_info,
            commit_type: CommitType::Mutation {
                kind: MutationKind::Update,
                merge_meta: false,
            },
            update_stream_meta: mutation_build_info.update_stream_meta,
            recluster_info: None,
            meta: PhysicalPlanMeta::new("CommitSink"),
            table_meta_timestamps: mutation_build_info.table_meta_timestamps,
            expected_ttl: mutation.expected_ttl.clone(),
        });
        plan.adjust_plan_id(&mut 0);
        Ok(plan)
    }

    /// How the patch workers evaluate the matched clauses: over the payload, of `eval_fields`,
    /// followed by the target columns the clauses read from the stored block.
    #[allow(clippy::too_many_arguments)]
    fn in_place_update_spec(
        &self,
        target: &InPlaceTarget,
        mutation: &Mutation,
        in_place: &InPlaceUpdate,
        pre_filtered: bool,
        used_columns: &ColumnSet,
        payload_columns: &[Symbol],
        mut eval_fields: Vec<DataField>,
    ) -> Result<InPlaceUpdateSpec> {
        // The payload holds `_row_id` as UInt64, see `MutationInPlace::build_matched`.
        let wrap_row_id = eval_fields[0].data_type().is_nullable()
            && used_columns.contains(&mutation.row_id_index);
        let mut eval_targets = target
            .fields
            .iter()
            .filter(|(column, field)| {
                used_columns.contains(column) || in_place.update_set.contains(&field.field_index)
            })
            .collect::<Vec<_>>();
        eval_targets.sort_by_key(|(_, field)| field.field_index);
        let mut target_columns = Vec::with_capacity(eval_targets.len());
        let mut field_index_of_input_schema = HashMap::with_capacity(eval_targets.len());
        for (column, field) in eval_targets {
            field_index_of_input_schema.insert(field.field_index, eval_fields.len());
            let stored_type = target
                .stored_schema
                .field(field.stored_position)
                .data_type();
            let wrap_nullable =
                field.data_type.is_nullable() && !DataType::from(stored_type).is_nullable();
            target_columns.push((field.stored_position, wrap_nullable));
            eval_fields.push(DataField::new(&column.to_string(), field.data_type.clone()));
        }
        let eval_schema = Arc::new(DataSchema::new(eval_fields));

        Ok(InPlaceUpdateSpec {
            payload_num_columns: payload_columns.len(),
            wrap_row_id,
            target_columns,
            matched: self.in_place_matched_exprs(target, mutation, pre_filtered, &eval_schema)?,
            field_index_of_input_schema,
            update_columns: in_place
                .update_set
                .iter()
                .map(|field_index| Ok((*field_index, target.stored_position(*field_index)?)))
                .collect::<Result<_>>()?,
            computed_columns: self.in_place_computed_columns(target, mutation)?,
            any_columns: any_columns(&in_place.dedup, payload_columns)?,
            cluster_key_positions: in_place
                .cluster_key_writes
                .iter()
                .map(|field_index| target.stored_position(*field_index))
                .collect::<Result<_>>()?,
        })
    }

    /// The matched clauses over `eval_schema`. With `pre_filtered`, the guard has evaluated the
    /// condition of the single clause.
    fn in_place_matched_exprs(
        &self,
        target: &InPlaceTarget,
        mutation: &Mutation,
        pre_filtered: bool,
        eval_schema: &DataSchemaRef,
    ) -> Result<MatchExpr> {
        let column_position = |name: &String| {
            // The predicate column follows the evaluation input.
            if *name == PREDICATE_COLUMN_INDEX.to_string() {
                Ok(eval_schema.num_fields())
            } else {
                eval_schema.index_of(name)
            }
        };
        // A single clause that takes every matched row sets its columns directly, without
        // `if(predicate, value, column)`, as in `build_mutation`.
        let direct = mutation.matched_evaluators.len() == 1
            && (pre_filtered || mutation.matched_evaluators[0].condition.is_none());
        let mut matched = Vec::with_capacity(mutation.matched_evaluators.len());
        for evaluator in &mutation.matched_evaluators {
            let condition = evaluator
                .condition
                .as_ref()
                .filter(|_| !pre_filtered)
                .map(|condition| self.scalar_expr_to_remote_expr(condition, eval_schema.clone()))
                .transpose()?;
            let Some(update_list) = &evaluator.update else {
                matched.push((condition, None));
                continue;
            };
            let col_indices = if direct {
                vec![]
            } else {
                vec![Symbol::DUMMY_COLUMN.as_usize()]
            };
            let update_list = generate_update_list(
                self.ctx.clone(),
                &mutation.bind_context,
                update_list,
                target.schema_with_stream.as_ref().into(),
                col_indices,
                PREDICATE_COLUMN_INDEX,
                target.database,
                &target.name,
            )?
            .into_iter()
            .map(|(field_index, expr)| {
                let expr = expr
                    .as_expr(&BUILTIN_FUNCTIONS)
                    .project_column_ref(column_position)?;
                Ok((field_index, expr.as_remote_expr()))
            })
            .collect::<Result<Vec<_>>>()?;
            matched.push((condition, Some(update_list)));
        }
        Ok(matched)
    }

    /// The stored computed columns of `target` recomputed on updated rows: (stored position,
    /// expression over the stored positions).
    fn in_place_computed_columns(
        &self,
        target: &InPlaceTarget,
        mutation: &Mutation,
    ) -> Result<Vec<(usize, RemoteExpr)>> {
        if !mutation
            .matched_evaluators
            .iter()
            .any(|e| e.update.is_some())
        {
            return Ok(vec![]);
        }
        let table_schema = target.table.schema();
        let stored_position = |index: &FieldIndex| {
            target
                .stored_schema
                .index_of(table_schema.field(*index).name())
        };
        stored_computed_fields(self.ctx.clone(), target.table)?
            .into_iter()
            .map(|(field_index, expr)| {
                let expr = expr.project_column_ref(stored_position)?;
                Ok((stored_position(&field_index)?, expr.as_remote_expr()))
            })
            .collect()
    }

    fn in_place_unmatched_exprs(
        &self,
        unmatched_evaluators: &[UnmatchedEvaluator],
        input_schema: &DataSchemaRef,
    ) -> Result<UnMatchedExprs> {
        let to_remote =
            |expr: &ScalarExpr| self.scalar_expr_to_remote_expr(expr, input_schema.clone());
        unmatched_evaluators
            .iter()
            .map(|evaluator| {
                let condition = evaluator.condition.as_ref().map(to_remote).transpose()?;
                let values = evaluator
                    .values
                    .iter()
                    .map(to_remote)
                    .collect::<Result<Vec<_>>>()?;
                Ok((evaluator.source_schema.clone(), condition, values))
            })
            .collect()
    }
}

const COALESCE_PAYLOAD_BLOCK_BYTES: usize = 8 * 1024 * 1024;

/// Coalesces tiny streaming `DataBlock`s into bounded batches (`max_rows` / `max_bytes`) while
/// passing already-large blocks (`RowFetch` `10 MiB` slices) and metadata blocks straight through.
struct CoalesceBlocks {
    max_rows: usize,
    max_bytes: usize,
    pending: Vec<DataBlock>,
    rows: usize,
    bytes: usize,
}

impl CoalesceBlocks {
    fn new(max_rows: usize, max_bytes: usize) -> Self {
        Self {
            max_rows: max_rows.max(1),
            max_bytes: max_bytes.max(1),
            pending: Vec::new(),
            rows: 0,
            bytes: 0,
        }
    }

    fn flush(&mut self) -> Result<Vec<DataBlock>> {
        self.rows = 0;
        self.bytes = 0;
        match self.pending.len() {
            0 => Ok(vec![]),
            1 => Ok(std::mem::take(&mut self.pending)),
            _ => {
                let blocks = std::mem::take(&mut self.pending);
                Ok(vec![DataBlock::concat(&blocks)?])
            }
        }
    }
}

impl AccumulatingTransform for CoalesceBlocks {
    const NAME: &'static str = "CoalesceBlocks";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        if data.get_meta().is_some() {
            let mut out = self.flush()?;
            out.push(data);
            return Ok(out);
        }
        let num_rows = data.num_rows();
        if num_rows == 0 {
            return Ok(vec![]);
        }
        let num_bytes = data.estimate_block_size(data.num_columns());
        if self.pending.is_empty() && (num_rows >= self.max_rows || num_bytes >= self.max_bytes) {
            return Ok(vec![data]);
        }
        self.rows += num_rows;
        self.bytes += num_bytes;
        self.pending.push(data);
        if self.rows >= self.max_rows || self.bytes >= self.max_bytes {
            self.flush()
        } else {
            Ok(vec![])
        }
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            self.pending.clear();
            self.rows = 0;
            self.bytes = 0;
            return Ok(vec![]);
        }
        self.flush()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;

    use super::*;

    #[test]
    fn test_coalesce_blocks_merges_micro_blocks_and_passes_large_blocks() -> Result<()> {
        let mut c = CoalesceBlocks::new(4, 1 << 20);
        // Large block (>= max_rows) passes straight through without buffering.
        let large = DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![1, 2, 3, 4])]);
        let out = c.transform(large)?;
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 4);

        // Micro-blocks accumulate until max_rows, then flush concatenated, with tail on_finish.
        assert!(
            c.transform(DataBlock::new_from_columns(vec![UInt64Type::from_data(
                vec![10, 11]
            )]))?
            .is_empty()
        );
        let flushed = c.transform(DataBlock::new_from_columns(vec![UInt64Type::from_data(
            vec![12, 13],
        )]))?;
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].num_rows(), 4);

        assert!(
            c.transform(DataBlock::new_from_columns(vec![UInt64Type::from_data(
                vec![20]
            )]))?
            .is_empty()
        );
        let tail = c.on_finish(true)?;
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].num_rows(), 1);
        Ok(())
    }
}
