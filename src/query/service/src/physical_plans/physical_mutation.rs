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
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::NUM_ROW_ID_PREFIX_BITS;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::PREDICATE_COLUMN_NAME;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::expr::*;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::basic::create_resize_item;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::create_dummy_item;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnBindingBuilder;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::MetadataRef;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::Visibility;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::binder::MutationType;
use databend_common_sql::binder::wrap_cast;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::parse_cluster_keys;
use databend_common_sql::parse_computed_field_index_expr;
use databend_common_sql::plans::BoundColumnRef;
use databend_common_sql::plans::ConstantExpr;
use databend_common_sql::plans::FunctionCall;
use databend_common_sql::plans::TruncateMode;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::TransformMatchedBlockMutation;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;
use itertools::Itertools;

use super::ColumnMutation;
use super::CommitType;
use crate::physical_plans::CommitSink;
use crate::physical_plans::Exchange;
use crate::physical_plans::Filter;
use crate::physical_plans::MutationManipulate;
use crate::physical_plans::MutationOrganize;
use crate::physical_plans::MutationSplit;
use crate::physical_plans::PartialUpdateWrite;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::RowFetch;
use crate::physical_plans::format::MutationFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContext;

// The predicate column symbol should not conflict with update expr column bindings.
pub const PREDICATE_COLUMN_INDEX: Symbol = Symbol::DUMMY_COLUMN;

/// A Direct UPDATE that writes only the columns it changes, into a new column group file of
/// each block it changes.
struct PartialUpdate {
    /// The fields of `schema_with_stream()` the UPDATE writes, sorted: the SET columns and the
    /// stream columns.
    fields: Vec<FieldIndex>,
    /// The columns of `fields`.
    written_columns: ColumnSet,
    /// Also writes each changed block whole, so that older binaries can read the table. See
    /// the setting `enable_partial_update_dual_write`.
    dual_write: bool,
}

impl PartialUpdate {
    /// `None` if the UPDATE rewrites whole blocks: the table does not set
    /// `enable_partial_update`, the table uses what a partial UPDATE does not maintain, or the
    /// UPDATE writes every column or a cluster key column.
    ///
    /// A partial UPDATE does not maintain table indexes (Bloom filters excepted), computed
    /// columns, virtual columns, PARTITION BY statistics or column-oriented segments.
    fn try_create(
        ctx: Arc<dyn TableContext>,
        table: &dyn Table,
        bind_context: &BindContext,
        database: Option<&str>,
        table_name: &str,
        update_list: &HashMap<FieldIndex, ScalarExpr>,
    ) -> Result<Option<Self>> {
        let Ok(fuse_table) = FuseTable::try_from_table(table) else {
            return Ok(None);
        };
        if !fuse_table.enable_partial_update() || update_list.is_empty() {
            return Ok(None);
        }
        if !fuse_table.get_table_info().meta.indexes.is_empty()
            || fuse_table
                .schema()
                .fields()
                .iter()
                .any(|field| field.computed_expr().is_some())
            || fuse_table.enable_virtual_column()
            || fuse_table.partition_key_id().is_some()
            || fuse_table.is_column_oriented()
        {
            return Ok(None);
        }
        let schema = fuse_table.schema_with_stream();
        let mut fields = update_list.keys().copied().collect::<BTreeSet<_>>();
        for stream_column in fuse_table.stream_columns() {
            fields.insert(schema.index_of(stream_column.column_name())?);
        }
        if fields.len() >= fuse_table.all_column_indices().len() {
            return Ok(None);
        }
        if let Some(cluster_keys) = fuse_table.resolve_cluster_keys() {
            let cluster_keys =
                parse_cluster_keys(ctx.clone(), Arc::new(fuse_table.clone()), cluster_keys)?
                    .into_keys();
            if cluster_keys
                .iter()
                .any(|key| key.column_refs().keys().any(|index| fields.contains(index)))
            {
                return Ok(None);
            }
        }

        let mut written_columns = ColumnSet::new();
        for index in &fields {
            let name = schema.field(*index).name();
            let Some(binding) = bind_context.columns.iter().find(|binding| {
                BindContext::match_column_binding(database, Some(table_name), name, binding)
            }) else {
                return Ok(None);
            };
            written_columns.insert(binding.index);
        }
        Ok(Some(PartialUpdate {
            fields: fields.into_iter().collect(),
            written_columns,
            dual_write: ctx.get_settings().get_enable_partial_update_dual_write()?,
        }))
    }

    fn into_write(self) -> PartialUpdateWrite {
        let fields = self.fields;
        if self.dual_write {
            PartialUpdateWrite::DualWrite { fields }
        } else {
            PartialUpdateWrite::ColumnGroup { fields }
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Mutation {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    // (DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>,Vec<usize>) => (source_schema, condition, value_exprs)
    pub unmatched: Vec<(DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>)>,
    pub segments: Vec<(usize, Location)>,
    pub strategy: MutationStrategy,
    pub target_table_index: usize,
    pub need_match: bool,
    pub distributed: bool,
    pub target_build_optimization: bool,
    pub table_meta_timestamps: TableMetaTimestamps,
}

#[typetag::serde]
impl IPhysicalPlan for Mutation {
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
        Ok(MutationFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(Mutation {
            meta: self.meta.clone(),
            input,
            table_info: self.table_info.clone(),
            unmatched: self.unmatched.clone(),
            segments: self.segments.clone(),
            strategy: self.strategy.clone(),
            target_table_index: self.target_table_index,
            need_match: self.need_match,
            distributed: self.distributed,
            target_build_optimization: self.target_build_optimization,
            table_meta_timestamps: self.table_meta_timestamps,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let tbl = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;

        let table = FuseTable::try_from_table(tbl.as_ref())?;
        let block_thresholds = table.get_block_thresholds();

        let input_schema = DataSchema::from(table.schema_with_stream()).into();
        let cluster_stats_gen =
            table.get_cluster_stats_gen(builder.ctx.clone(), 0, block_thresholds, input_schema)?;

        let max_threads = builder.settings.get_max_threads()? as usize;

        // For row_id port, create rowid_aggregate_mutator
        // For matched data port and unmatched port, do serialize
        let serialize_len = match self.strategy {
            MutationStrategy::NotMatchedOnly => builder.main_pipeline.output_len(),
            MutationStrategy::MixedMatched | MutationStrategy::MatchedOnly => {
                // remove row id port
                builder.main_pipeline.output_len() - 1
            }
            MutationStrategy::Direct => unreachable!(),
        };

        // 1. Fill default and computed columns
        builder.build_fill_columns_in_merge_into(
            tbl.clone(),
            serialize_len,
            self.need_match,
            self.unmatched.clone(),
        )?;

        // 2. Add cluster‘s blocksort if it's a cluster table
        builder.build_compact_and_cluster_sort_in_merge_into(
            table,
            self.need_match,
            serialize_len,
            block_thresholds,
        )?;

        let mut pipe_items = Vec::with_capacity(builder.main_pipeline.output_len());

        // 3.1 Add rowid_aggregate_mutator for row_id port
        if self.need_match {
            pipe_items.push(table.rowid_aggregate_mutator(
                builder.ctx.clone(),
                cluster_stats_gen.clone(),
                self.segments.clone(),
                false,
                self.table_meta_timestamps,
            )?);
        }

        // 3.2 Add serialize_block_transform for data port
        for _ in 0..serialize_len {
            let serialize_block_transform = TransformSerializeBlock::try_create(
                builder.ctx.clone(),
                InputPort::create(),
                OutputPort::create(),
                table,
                cluster_stats_gen.clone(),
                MutationKind::MergeInto,
                self.table_meta_timestamps,
            )?;
            pipe_items.push(serialize_block_transform.into_pipe_item());
        }

        let output_len = pipe_items.iter().map(|item| item.outputs_port.len()).sum();
        builder.main_pipeline.add_pipe(Pipe::create(
            builder.main_pipeline.output_len(),
            output_len,
            pipe_items,
        ));

        if self.need_match {
            add_matched_mutation_workers(&mut builder.main_pipeline, serialize_len, max_threads);
        }

        Ok(())
    }
}

fn add_matched_mutation_workers(
    pipeline: &mut Pipeline,
    passthrough_width: usize,
    worker_width: usize,
) {
    let mut items = Vec::with_capacity(passthrough_width + 1);
    items.push(create_resize_item(1, worker_width));
    items.extend((0..passthrough_width).map(|_| create_dummy_item()));
    pipeline.add_pipe(Pipe::create(
        passthrough_width + 1,
        passthrough_width + worker_width,
        items,
    ));

    let mut items = Vec::with_capacity(passthrough_width + worker_width);
    items.extend((0..worker_width).map(|_| TransformMatchedBlockMutation::into_pipe_item()));
    items.extend((0..passthrough_width).map(|_| create_dummy_item()));
    pipeline.add_pipe(Pipe::create(
        passthrough_width + worker_width,
        passthrough_width + worker_width,
        items,
    ));
}

impl PhysicalPlanBuilder {
    pub async fn build_mutation(
        &mut self,
        s_expr: &PExpr,
        mutation: &databend_common_sql::plans::Mutation,
        mut required: ColumnSet,
    ) -> Result<PhysicalPlan> {
        let databend_common_sql::plans::Mutation {
            bind_context,
            metadata,
            catalog_name,
            database_name,
            table_name,
            table_name_alias,
            matched_evaluators,
            unmatched_evaluators,
            mutation_type,
            target_table_index,
            field_index_map,
            strategy,
            distributed,
            predicate_column_index,
            row_id_index,
            row_id_shuffle,
            can_try_update_column_only,
            no_effect,
            truncate_table,
            direct_filter,
            ..
        } = mutation;

        let table = self
            .ctx
            .get_table(catalog_name, database_name, table_name)
            .await?;
        let (target_database, target_table_name) = match table_name_alias {
            None => (Some(database_name.as_str()), table_name.clone()),
            Some(table_name_alias) => (None, table_name_alias.to_lowercase()),
        };
        let partial_update = match (strategy, &matched_evaluators[..]) {
            (MutationStrategy::Direct, [evaluator]) => match &evaluator.update {
                Some(update_list) => PartialUpdate::try_create(
                    self.ctx.clone(),
                    table.as_ref(),
                    bind_context,
                    target_database,
                    &target_table_name,
                    update_list,
                )?,
                None => None,
            },
            _ => None,
        };
        // A dual-write UPDATE reads every column, to write whole blocks.
        let reads_only_used_columns = partial_update
            .as_ref()
            .is_some_and(|partial_update| !partial_update.dual_write);
        if let Some(partial_update) = partial_update.as_ref().filter(|_| reads_only_used_columns) {
            // The mutation source reads only the columns the UPDATE reads or writes.
            required = partial_update.written_columns.clone();
            for update_scalar in matched_evaluators[0].update.iter().flat_map(|u| u.values()) {
                update_scalar.collect_used_columns(&mut required);
            }
            for filter_value in direct_filter {
                filter_value.collect_used_columns(&mut required);
            }
        }
        if let Some(mutation_build_info) = self.mutation_build_info.as_mut() {
            mutation_build_info.partial_update = reads_only_used_columns;
        }

        let mut maybe_udfs = BTreeSet::new();
        for matched_evaluator in matched_evaluators {
            if let Some(condition) = &matched_evaluator.condition {
                condition.collect_used_columns(&mut maybe_udfs);
            }
            if let Some(update_list) = &matched_evaluator.update {
                for update_scalar in update_list.values() {
                    update_scalar.collect_used_columns(&mut maybe_udfs);
                }
            }
        }
        // Not-matched expressions are evaluated on the not-matched branch directly.
        // That branch may bypass RowFetch, so these columns must be in the mutation input.
        let mut unmatched_required = BTreeSet::new();
        for unmatched_evaluator in unmatched_evaluators {
            if let Some(condition) = &unmatched_evaluator.condition {
                condition.collect_used_columns(&mut maybe_udfs);
                condition.collect_used_columns(&mut unmatched_required);
            }
            for value in &unmatched_evaluator.values {
                value.collect_used_columns(&mut maybe_udfs);
                value.collect_used_columns(&mut unmatched_required);
            }
        }
        required.extend(unmatched_required);
        for filter_value in direct_filter {
            filter_value.collect_used_columns(&mut maybe_udfs);
        }

        let udf_ids = s_expr.get_udfs_col_ids()?;
        let required_udf_ids: BTreeSet<_> = maybe_udfs.intersection(&udf_ids).collect();
        let udf_col_num = required_udf_ids.len();
        required.extend(required_udf_ids);

        // Guard-Before-RowFetch: when every WHEN MATCHED clause has a guard condition referencing
        // only a small number of target columns (e.g. `S.aud_transaction_id >= P.aud_transaction_id`),
        // scan those narrow target guard columns eagerly so stale matched rows can be dropped
        // before RowFetch fetches wide target blocks.
        const MAX_EAGER_GUARD_TARGET_COLS: usize = 8;
        let all_matched_guarded = matches!(
            strategy,
            MutationStrategy::MatchedOnly | MutationStrategy::MixedMatched
        ) && !matched_evaluators.is_empty()
            && matched_evaluators.iter().all(|e| e.condition.is_some());
        if all_matched_guarded {
            let mut guard_cols = BTreeSet::new();
            for evaluator in matched_evaluators {
                if let Some(cond) = &evaluator.condition {
                    cond.collect_used_columns(&mut guard_cols);
                }
            }
            let (extra_target_cols, all_compact) = {
                let meta_guard = self.metadata.read();
                let mut count = 0usize;
                let mut compact = true;
                for col in &guard_cols {
                    if !required.contains(col)
                        && let ColumnEntry::BaseTableColumn(c) = meta_guard.column(*col)
                        && c.table_index == *target_table_index
                    {
                        count += 1;
                        if !is_compact_guard_type(&DataType::from(&c.data_type)) {
                            compact = false;
                        }
                    }
                }
                (count, compact)
            };
            if all_compact && extra_target_cols <= MAX_EAGER_GUARD_TARGET_COLS {
                required.extend(guard_cols);
            }
        }

        let mut plan = self.build(s_expr.child(0)?, required).await?;
        if *no_effect {
            return Ok(plan);
        }

        let table_info = table.get_table_info();
        let table_name = table_name.clone();

        let mutation_build_info = self.mutation_build_info.clone().unwrap();
        let mutation_input_schema = plan.output_schema()?;

        if *truncate_table {
            // Do truncate.
            plan = PhysicalPlan::new(CommitSink {
                input: plan,
                snapshot: mutation_build_info.table_snapshot,
                table_info: table_info.clone(),
                // let's use update first, we will do some optimizations and select exact strategy
                commit_type: CommitType::Truncate {
                    mode: TruncateMode::Delete,
                },
                update_stream_meta: vec![],
                recluster_info: None,
                meta: PhysicalPlanMeta::new("CommitSink"),
                table_meta_timestamps: mutation_build_info.table_meta_timestamps,
                expected_ttl: mutation.expected_ttl.clone(),
            });
            plan.adjust_plan_id(&mut 0);
            return Ok(plan);
        }

        if *strategy == MutationStrategy::Direct {
            // MutationStrategy::Direct: If the mutation filter is a simple expression,
            // we use MutationSource to execute the mutation directly.
            let mut field_id_to_schema_index = HashMap::new();
            let partial_update = partial_update.map(PartialUpdate::into_write);
            // A table that takes partial updates has no computed columns.
            let takes_partial_update = partial_update.is_some();
            let only_fields = match &partial_update {
                Some(PartialUpdateWrite::ColumnGroup { fields }) => Some(fields.as_slice()),
                _ => None,
            };
            let (mutation_expr, computed_expr, mutation_kind) =
                if let Some(update_list) = &matched_evaluators[0].update {
                    let mutation_expr = mutation_update_expr(
                        self.ctx.clone(),
                        bind_context,
                        update_list,
                        table.schema_with_stream().into(),
                        mutation_input_schema.clone(),
                        *predicate_column_index,
                        target_database,
                        &target_table_name,
                    )?;

                    build_field_id_to_schema_index(
                        target_database,
                        &target_table_name,
                        bind_context,
                        table.schema_with_stream(),
                        mutation_input_schema.clone(),
                        only_fields,
                        &mut field_id_to_schema_index,
                    );

                    let computed_expr = if takes_partial_update {
                        vec![]
                    } else {
                        generate_stored_computed_list(
                            self.ctx.clone(),
                            bind_context,
                            Arc::new(table.schema().into()),
                            mutation_input_schema.clone(),
                            target_database,
                            &target_table_name,
                            update_list,
                        )?
                    };

                    (
                        Some(mutation_expr),
                        Some(computed_expr),
                        MutationKind::Update,
                    )
                } else {
                    (None, None, MutationKind::Delete)
                };

            plan = PhysicalPlan::new(ColumnMutation {
                input: plan,
                meta: PhysicalPlanMeta::new("ColumnMutation"),
                table_info: mutation_build_info.table_info.clone(),
                mutation_expr,
                computed_expr,
                mutation_kind,
                field_id_to_schema_index,
                input_num_columns: mutation_input_schema.fields().len(),
                has_filter_column: predicate_column_index.is_some(),
                table_meta_timestamps: mutation_build_info.table_meta_timestamps,
                udf_col_num,
                partial_update,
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

            plan = PhysicalPlan::new(CommitSink {
                input: plan,
                snapshot: mutation_build_info.table_snapshot,
                table_info: table_info.clone(),
                // let's use update first, we will do some optimizations and select exact strategy
                commit_type: CommitType::Mutation {
                    kind: mutation_kind,
                    merge_meta: false,
                },
                update_stream_meta: vec![],
                meta: PhysicalPlanMeta::new("CommitSink"),
                recluster_info: None,
                table_meta_timestamps: mutation_build_info.table_meta_timestamps,
                expected_ttl: mutation.expected_ttl.clone(),
            });

            plan.adjust_plan_id(&mut 0);
            return Ok(plan);
        }

        let is_not_matched_only = matches!(strategy, MutationStrategy::NotMatchedOnly);
        let row_id_offset = if !is_not_matched_only {
            mutation_input_schema.index_of(&row_id_index.to_string())?
        } else {
            Symbol::DUMMY_COLUMN.as_usize()
        };

        // Try building a combined matched guard predicate on `mutation_input_schema` (before
        // both distributed block_id shuffle for MatchedOnly and RowFetch).
        let pre_row_fetch_guard: Option<RemoteExpr> = if all_matched_guarded {
            build_matched_pre_filter(
                &self.ctx.get_function_context()?,
                matched_evaluators,
                mutation_input_schema.as_ref(),
            )?
        } else {
            None
        };

        // For MatchedOnly (INNER JOIN, every row is matched), drop stale rows BEFORE the
        // distributed block_id shuffle so they never cross the network or enter RowFetch.
        if matches!(strategy, MutationStrategy::MatchedOnly)
            && let Some(guard) = pre_row_fetch_guard.clone()
        {
            plan = PhysicalPlan::new(Filter {
                meta: PhysicalPlanMeta::new("Filter"),
                projections: (0..mutation_input_schema.num_fields()).collect(),
                input: plan,
                predicates: vec![guard],
                stat_info: None,
                is_secure: false,
            });
        }

        // For distributed merge, we shuffle data blocks by block_id (derived from row_id) to avoid
        // different nodes update the same physical block simultaneously, data blocks that are needed
        // to insert just keep in local node.
        if *distributed && *row_id_shuffle && !is_not_matched_only {
            plan = build_block_id_shuffle_exchange(
                plan,
                bind_context,
                mutation_input_schema.clone(),
                database_name,
                &table_name,
            )?;
        }

        let single_matched_pre_filtered = matched_evaluators.len() == 1
            && (matched_evaluators[0].condition.is_none() || pre_row_fetch_guard.is_some());
        let direct_update_without_predicate =
            single_matched_pre_filtered && matched_evaluators[0].update.is_some();

        // Prune lazy target columns to ONLY those actually needed after pre-filtering:
        // - columns in matched conditions (only if not already pre-filtered before RowFetch)
        // - columns referenced by matched UPDATE RHS expressions
        // - preserved target columns in `field_index_map` that are NOT unconditionally overwritten
        // For full-overwrite MERGE UPDATE (e.g. all columns assigned from S) or DELETE-only MERGE,
        // `lazy_columns` shrinks to empty and RowFetch is eliminated completely.
        let raw_lazy_columns = self
            .metadata
            .read()
            .get_table_lazy_columns(target_table_index)
            .filter(|cols| !cols.is_empty());
        let lazy_columns = raw_lazy_columns.and_then(|cols| {
            let needed = collect_needed_lazy_columns(
                matched_evaluators,
                field_index_map,
                pre_row_fetch_guard.is_some(),
                direct_update_without_predicate,
            );
            let filtered: ColumnSet = cols
                .into_iter()
                .filter(|idx| {
                    needed.contains(idx) && !mutation_input_schema.has_field(&idx.to_string())
                })
                .collect();
            (!filtered.is_empty()).then_some(filtered)
        });

        // For MixedMatched, MutationSplit splits matched vs unmatched first and evaluates any
        // pre-RowFetch matched guard ONLY on matched rows (preserving SQL semantics on NULLs
        // and avoiding evaluating matched predicates on unmatched insert rows).
        if matches!(strategy, MutationStrategy::MixedMatched) {
            plan = PhysicalPlan::new(MutationSplit {
                input: plan,
                split_index: row_id_offset,
                has_row_fetch: lazy_columns.is_some(),
                matched_guard: pre_row_fetch_guard.clone(),
                meta: PhysicalPlanMeta::new("MutationSplit"),
            });
        }

        // Construct row fetch plan for remaining needed lazy columns.
        if let Some(lazy_columns) = lazy_columns {
            plan = build_mutation_row_fetch(
                plan,
                metadata.clone(),
                mutation_input_schema.clone(),
                strategy.clone(),
                lazy_columns,
                *target_table_index,
                row_id_offset,
            );
        }

        let output_schema = plan.output_schema()?;

        // transform unmatched for insert
        // reference to func `build_eval_scalar`
        // (DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>,Vec<usize>) => (source_schema, condition, value_exprs)
        let mut unmatched =
            Vec::<(DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>)>::with_capacity(
                unmatched_evaluators.len(),
            );

        for item in unmatched_evaluators {
            // The not-matched branch may bypass RowFetch (see RowFetch on MutationSplit),
            // so expressions must be bound against the original mutation input schema.
            let filter = if let Some(filter_expr) = &item.condition {
                Some(self.scalar_expr_to_remote_expr(filter_expr, mutation_input_schema.clone())?)
            } else {
                None
            };

            let mut values_exprs = Vec::<RemoteExpr>::with_capacity(item.values.len());

            for scalar_expr in &item.values {
                values_exprs.push(
                    self.scalar_expr_to_remote_expr(scalar_expr, mutation_input_schema.clone())?,
                )
            }

            unmatched.push((item.source_schema.clone(), filter, values_exprs))
        }

        // the first option is used for condition
        // the second option is used to distinct update and delete
        let mut matched = Vec::with_capacity(matched_evaluators.len());

        // transform matched for delete/update
        for item in matched_evaluators {
            let condition = if single_matched_pre_filtered {
                None
            } else if let Some(condition) = &item.condition {
                let expr = self
                    .scalar_expr_to_remote_expr(condition, output_schema.clone())?
                    .as_expr(&BUILTIN_FUNCTIONS);
                let (expr, _) = ConstantFolder::fold(
                    Cow::Owned(expr),
                    &self.ctx.get_function_context()?,
                    &BUILTIN_FUNCTIONS,
                );
                Some(expr.as_remote_expr())
            } else {
                None
            };

            if *can_try_update_column_only {
                assert!(condition.is_none());
            }

            // update
            let update_list = if let Some(update_list) = &item.update {
                // When `direct_update_without_predicate` is active, pass empty `col_indices` so
                // `generate_update_list` emits direct `CAST(expr, target_type)` without referencing
                // the overwritten target column in `if(_predicate, expr, target_col)`.
                let col_indices = if direct_update_without_predicate {
                    vec![]
                } else {
                    vec![Symbol::DUMMY_COLUMN.as_usize()]
                };
                let (database, table_name) = match table_name_alias {
                    None => (Some(database_name.as_str()), table_name.clone()),
                    Some(table_name_alias) => (None, table_name_alias.to_lowercase()),
                };
                let update_list = generate_update_list(
                    self.ctx.clone(),
                    bind_context,
                    update_list,
                    table.schema_with_stream().into(),
                    col_indices,
                    PREDICATE_COLUMN_INDEX,
                    database,
                    &table_name,
                )?;
                let update_list = update_list
                    .iter()
                    .map(|(idx, remote_expr)| {
                        (
                            *idx,
                            remote_expr
                                .as_expr(&BUILTIN_FUNCTIONS)
                                .project_column_ref(|name| {
                                    // there will add a predicate col when we process matched clauses.
                                    // so it's not in mutation_input_schema for now. But it's must be added
                                    // to the tail, so let do it like below.
                                    if *name == PREDICATE_COLUMN_INDEX.to_string() {
                                        Ok(output_schema.num_fields())
                                    } else {
                                        output_schema.index_of(name)
                                    }
                                })
                                .unwrap()
                                .as_remote_expr(),
                        )
                    })
                    .collect_vec();
                // update
                Some(update_list)
            } else {
                // delete
                None
            };
            matched.push((condition, update_list))
        }

        let mut field_index_of_input_schema = HashMap::<FieldIndex, usize>::new();
        for (field_index, value) in field_index_map {
            // Safe to set field index, to fix issue #16588.
            if let Ok(value) = output_schema.index_of(value) {
                field_index_of_input_schema.insert(*field_index, value);
            }
        }

        plan = PhysicalPlan::new(MutationManipulate {
            input: plan,
            table_info: table_info.clone(),
            unmatched: unmatched.clone(),
            matched: matched.clone(),
            field_index_of_input_schema: field_index_of_input_schema.clone(),
            strategy: strategy.clone(),
            row_id_idx: row_id_offset,
            can_try_update_column_only: *can_try_update_column_only
                && !direct_update_without_predicate,
            unmatched_schema: mutation_input_schema,
            meta: PhysicalPlanMeta::new("MutationManipulate"),
            target_table_index: *target_table_index,
            direct_update_without_predicate,
        });

        plan = PhysicalPlan::new(MutationOrganize {
            input: plan,
            strategy: strategy.clone(),
            meta: PhysicalPlanMeta::new("MutationOrganize"),
        });

        let segments: Vec<_> = mutation_build_info
            .table_snapshot
            .segments()
            .iter()
            .cloned()
            .enumerate()
            .collect();

        plan = PhysicalPlan::new(Mutation {
            input: plan,
            table_info: table_info.clone(),
            unmatched,
            segments,
            distributed: *distributed,
            strategy: strategy.clone(),
            target_table_index: *target_table_index,
            need_match: !is_not_matched_only,
            target_build_optimization: false,
            meta: PhysicalPlanMeta::new("Mutation"),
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

        let mutation_kind = match mutation_type {
            MutationType::Update | MutationType::Merge => MutationKind::Update,
            MutationType::Delete => MutationKind::Delete,
        };

        // build mutation_aggregate
        let mut physical_plan = PhysicalPlan::new(CommitSink {
            input: plan,
            snapshot: mutation_build_info.table_snapshot,
            table_info: table_info.clone(),
            // let's use update first, we will do some optimizations and select exact strategy
            commit_type: CommitType::Mutation {
                kind: mutation_kind,
                merge_meta: false,
            },
            update_stream_meta: mutation_build_info.update_stream_meta,
            recluster_info: None,
            meta: PhysicalPlanMeta::new("CommitSink"),
            table_meta_timestamps: mutation_build_info.table_meta_timestamps,
            expected_ttl: mutation.expected_ttl.clone(),
        });

        physical_plan.adjust_plan_id(&mut 0);
        Ok(physical_plan)
    }

    fn scalar_expr_to_remote_expr(
        &self,
        scalar_expr: &ScalarExpr,
        schema: DataSchemaRef,
    ) -> Result<RemoteExpr> {
        let scalar_expr = scalar_expr.type_check_in(schema.as_ref())?;
        let (filer, _) = ConstantFolder::fold(
            Cow::Owned(scalar_expr),
            &self.ctx.get_function_context().unwrap(),
            &BUILTIN_FUNCTIONS,
        );
        Ok(filer.as_remote_expr())
    }
}

pub fn build_block_id_shuffle_exchange(
    plan: PhysicalPlan,
    bind_context: &BindContext,
    mutation_input_schema: Arc<DataSchema>,
    database_name: &str,
    table_name: &str,
) -> Result<PhysicalPlan> {
    let mut row_id_column = None;
    for column_binding in bind_context.columns.iter() {
        if BindContext::match_column_binding(
            Some(database_name),
            Some(table_name),
            ROW_ID_COL_NAME,
            column_binding,
        ) {
            row_id_column = Some(ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: column_binding.clone(),
            }));
            break;
        }
    }
    let row_id_column = row_id_column.ok_or_else(|| ErrorCode::Internal("It's a bug"))?;

    let row_id_expr = row_id_column.type_check_in(mutation_input_schema.as_ref())?;

    let block_id_shuffle_key = local_fn!("bit_and").call(vec![
        local_fn!("bit_shift_right").call(vec![
            row_id_expr,
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Number(((64 - NUM_ROW_ID_PREFIX_BITS) as u64).into()),
                data_type: DataType::Number(NumberDataType::UInt64),
            }),
        ])?,
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number((((1 << NUM_BLOCK_ID_BITS) - 1) as u64).into()),
            data_type: DataType::Number(NumberDataType::UInt64),
        }),
    ])?;

    Ok(PhysicalPlan::new(Exchange {
        input: plan,
        kind: FragmentKind::Normal,
        meta: PhysicalPlanMeta::new("Exchange"),
        keys: vec![block_id_shuffle_key.as_remote_expr()],
        allow_adjust_parallelism: true,
        ignore_exchange: false,
    }))
}

fn build_mutation_row_fetch(
    plan: PhysicalPlan,
    metadata: MetadataRef,
    mutation_input_schema: Arc<DataSchema>,
    strategy: MutationStrategy,
    lazy_columns: ColumnSet,
    target_table_index: usize,
    row_id_offset: usize,
) -> PhysicalPlan {
    let metadata = metadata.read();

    let lazy_columns = lazy_columns
        .iter()
        .filter(|index| !mutation_input_schema.has_field(&index.to_string())) // If the column is already in the input schema, we don't need to fetch it.
        .cloned()
        .collect::<Vec<_>>();
    let mut has_inner_column = false;
    let need_wrap_nullable = matches!(strategy, MutationStrategy::MixedMatched);
    let fetched_fields: Vec<DataField> = lazy_columns
        .iter()
        .map(|index| {
            let col = metadata.column(*index);
            if let ColumnEntry::BaseTableColumn(c) = col {
                if c.path_indices.is_some() {
                    has_inner_column = true;
                }
            }
            let mut data_type = col.data_type();
            if need_wrap_nullable {
                data_type = data_type.wrap_nullable();
            }
            DataField::new(&index.to_string(), data_type)
        })
        .collect();

    let source = metadata
        .get_table_source(&target_table_index)
        .unwrap()
        .clone();
    let table_schema = source.source_info.schema();
    let cols_to_fetch = PhysicalPlanBuilder::build_projection(
        &metadata,
        &table_schema,
        lazy_columns.iter(),
        has_inner_column,
        true,
        true,
    );

    PhysicalPlan::new(RowFetch {
        input: plan,
        source: Box::new(source),
        row_id_col_offset: row_id_offset,
        cols_to_fetch,
        fetched_fields,
        need_wrap_nullable,
        // Rows fetched to mutate them are not read again soon.
        cache_policy: CachePolicy::READ_ONLY,
        enable_block_id_repartition: true,
        stat_info: None,
        meta: PhysicalPlanMeta::new("RowFetch"),
    })
}

#[allow(clippy::too_many_arguments)]
pub fn generate_update_list(
    ctx: Arc<dyn TableContext>,
    bind_context: &BindContext,
    update_list: &HashMap<FieldIndex, ScalarExpr>,
    schema: DataSchema,
    col_indices: Vec<usize>,
    use_column_name_index: Symbol,
    database: Option<&str>,
    table: &str,
) -> Result<Vec<(FieldIndex, RemoteExpr<String>)>> {
    let column = ColumnBindingBuilder::new(
        PREDICATE_COLUMN_NAME.to_string(),
        use_column_name_index,
        Box::new(DataType::Boolean),
        Visibility::Visible,
    )
    .build();
    let predicate = ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column });

    update_list.iter().try_fold(
        Vec::with_capacity(update_list.len()),
        |mut acc, (index, scalar)| {
            let field = schema.field(*index);
            let data_type = scalar.data_type();
            let target_type = field.data_type();

            let scalar = if col_indices.is_empty() {
                // The condition is always true.
                // Replace column to the result of the following expression:
                // CAST(expression, type)
                if data_type.as_ref() != target_type {
                    wrap_cast(scalar, target_type)
                } else {
                    scalar.clone()
                }
            } else {
                // Replace column to the result of the following expression:
                // if(condition, CAST(expression, type), column)
                let mut right = None;
                for column_binding in bind_context.columns.iter() {
                    if BindContext::match_column_binding(
                        database,
                        Some(table),
                        field.name(),
                        column_binding,
                    ) {
                        right = Some(ScalarExpr::BoundColumnRef(BoundColumnRef {
                            span: None,
                            column: column_binding.clone(),
                        }));
                        break;
                    }
                }

                let right = right.ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Can not find column {} in table {}",
                        field.name(),
                        table
                    ))
                })?;

                // If right is nullable, left must also be wrapped in nullable to ensure both have the same type.
                let target_type = if right.data_type().is_nullable() {
                    target_type.wrap_nullable()
                } else {
                    target_type.clone()
                };
                let left = if data_type.as_ref() != &target_type {
                    wrap_cast(scalar, &target_type)
                } else {
                    scalar.clone()
                };

                // corner case: for merge into, if target_table's fields are not null, when after bind_join, it will
                // change into nullable, so we need to cast this. but we will do cast after all matched clauses,please
                // see `cast_data_type_for_merge()`.

                ScalarExpr::FunctionCall(FunctionCall::new(None, "if".to_string(), vec![], vec![
                    predicate.clone(),
                    left,
                    right,
                ])?)
            };
            let expr = scalar.as_expr_with(&|col| col.index.to_string())?;
            let (expr, _) = ConstantFolder::fold(
                Cow::Owned(expr),
                &ctx.get_function_context()?,
                &BUILTIN_FUNCTIONS,
            );
            acc.push((*index, expr.as_remote_expr()));
            Ok::<_, ErrorCode>(acc)
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn mutation_update_expr(
    ctx: Arc<dyn TableContext>,
    bind_context: &BindContext,
    update_list: &HashMap<FieldIndex, ScalarExpr>,
    schema: DataSchema,
    input_schema: Arc<DataSchema>,
    predicate_column_index: Option<Symbol>,
    database: Option<&str>,
    table: &str,
) -> Result<Vec<(FieldIndex, RemoteExpr)>> {
    let predicate = if let Some(predicate_column_index) = predicate_column_index {
        let column = ColumnBindingBuilder::new(
            PREDICATE_COLUMN_NAME.to_string(),
            predicate_column_index,
            Box::new(DataType::Boolean),
            Visibility::Visible,
        )
        .build();
        ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column })
    } else {
        ScalarExpr::ConstantExpr(ConstantExpr {
            span: None,
            value: Scalar::Boolean(true),
        })
    };

    update_list.iter().try_fold(
        Vec::with_capacity(update_list.len()),
        |mut acc, (index, scalar)| {
            let field = schema.field(*index);
            let data_type = scalar.data_type();
            let target_type = field.data_type();

            // Replace column to the result of the following expression:
            // if(condition, CAST(expression, type), column)
            let mut right = None;
            for column_binding in bind_context.columns.iter() {
                if BindContext::match_column_binding(
                    database,
                    Some(table),
                    field.name(),
                    column_binding,
                ) {
                    right = Some(ScalarExpr::BoundColumnRef(BoundColumnRef {
                        span: None,
                        column: column_binding.clone(),
                    }));
                    break;
                }
            }
            let right = right.ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Can not find column {} in table {}",
                    field.name(),
                    table
                ))
            })?;

            // If right is nullable, left must also be wrapped in nullable to ensure both have the same type.
            let target_type = if right.data_type().is_nullable() {
                target_type.wrap_nullable()
            } else {
                target_type.clone()
            };
            let left = if data_type.as_ref() != &target_type {
                wrap_cast(scalar, &target_type)
            } else {
                scalar.clone()
            };

            let scalar =
                ScalarExpr::FunctionCall(FunctionCall::new(None, "if".to_string(), vec![], vec![
                    predicate.clone(),
                    left,
                    right,
                ])?);
            let expr = scalar.type_check_in(input_schema.as_ref())?;
            let (expr, _) = ConstantFolder::fold(
                Cow::Owned(expr),
                &ctx.get_function_context()?,
                &BUILTIN_FUNCTIONS,
            );
            acc.push((*index, expr.as_remote_expr()));
            Ok::<_, ErrorCode>(acc)
        },
    )
}

pub fn generate_stored_computed_list(
    ctx: Arc<dyn TableContext>,
    bind_context: &BindContext,
    schema: DataSchemaRef,
    input_schema: Arc<DataSchema>,
    database: Option<&str>,
    table: &str,
    update_list: &HashMap<FieldIndex, ScalarExpr>,
) -> Result<Vec<(FieldIndex, RemoteExpr)>> {
    let mut remote_exprs = Vec::new();
    for (i, f) in schema.fields().iter().enumerate() {
        if let Some(ComputedExpr::Stored(stored_expr)) = f.computed_expr() {
            let expr = parse_computed_field_index_expr(ctx.clone(), schema.clone(), stored_expr)?;
            let expr = check_cast(None, false, expr, f.data_type(), &BUILTIN_FUNCTIONS)?;

            // If related column has updated, the stored computed column need to regenerate.
            let mut need_update = false;
            let field_indices = expr.column_refs();
            for field_index in field_indices.keys() {
                if update_list.contains_key(field_index) {
                    need_update = true;
                    break;
                }
            }
            if need_update {
                let expr = expr.project_column_ref(|field| {
                    let mut column_index = None;
                    for column_binding in bind_context.columns.iter() {
                        if BindContext::match_column_binding(
                            database,
                            Some(table),
                            schema.field(*field).name(),
                            column_binding,
                        ) {
                            column_index = Some(column_binding.index);
                            break;
                        }
                    }
                    input_schema.index_of(&column_index.unwrap().to_string())
                })?;
                let (expr, _) = ConstantFolder::fold(
                    Cow::Owned(expr),
                    &ctx.get_function_context()?,
                    &BUILTIN_FUNCTIONS,
                );
                remote_exprs.push((i, expr.as_remote_expr()));
            }
        }
    }
    Ok(remote_exprs)
}

fn build_field_id_to_schema_index(
    database: Option<&str>,
    table_name: &str,
    bind_context: &BindContext,
    table_schema_with_stream: Arc<TableSchema>,
    mutation_input_schema: Arc<DataSchema>,
    only_fields: Option<&[FieldIndex]>,
    field_id_to_schema_index: &mut HashMap<usize, usize>,
) {
    for (field_id, field) in table_schema_with_stream.fields().iter().enumerate() {
        if matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_)))
            || only_fields.is_some_and(|fields| !fields.contains(&field_id))
        {
            continue;
        }
        for column_binding in bind_context.columns.iter() {
            if BindContext::match_column_binding(
                database,
                Some(table_name),
                field.name(),
                column_binding,
            ) {
                let column_index = column_binding.index;
                let schema_index = mutation_input_schema
                    .index_of(&column_index.to_string())
                    .unwrap();
                field_id_to_schema_index.insert(field_id, schema_index);
                break;
            }
        }
    }
}

#[cfg(test)]
mod mutation_worker_tests {
    use super::*;

    #[test]
    fn test_matched_mutation_worker_width() -> Result<()> {
        for worker_width in [1, 4] {
            let mut pipeline = Pipeline::create();
            pipeline.add_source(databend_common_pipeline::sources::EmptySource::create, 1)?;
            add_matched_mutation_workers(&mut pipeline, 0, worker_width);

            let worker_count = pipeline
                .graph
                .node_weights()
                .filter(|node| unsafe { node.proc.name() == "MatchedBlockMutationWorker" })
                .count();
            assert_eq!(worker_count, worker_width);
            assert_eq!(pipeline.output_len(), worker_width);
        }
        Ok(())
    }
}

fn is_compact_guard_type(data_type: &DataType) -> bool {
    matches!(
        data_type.remove_nullable(),
        DataType::Boolean
            | DataType::Number(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::Decimal(_)
    )
}

fn build_matched_pre_filter(
    func_ctx: &FunctionContext,
    matched_evaluators: &[databend_common_sql::plans::MatchedEvaluator],
    input_schema: &DataSchema,
) -> Result<Option<RemoteExpr>> {
    if matched_evaluators.is_empty() || matched_evaluators.iter().any(|e| e.condition.is_none()) {
        return Ok(None);
    }
    // When multiple WHEN MATCHED clauses exist, the pre-filter evaluates their disjunction
    // before RowFetch and MatchedSplitProcessor evaluates each clause condition again after
    // RowFetch. Require deterministic conditions so repeated evaluation is semantically exact,
    // and combine guards with short-circuiting `or_filters` so later guards never evaluate rows
    // already handled by an earlier WHEN MATCHED clause.
    let multi_clause = matched_evaluators.len() > 1;
    let mut cond_exprs = Vec::with_capacity(matched_evaluators.len());
    for evaluator in matched_evaluators {
        let cond = evaluator.condition.as_ref().unwrap();
        if multi_clause && !cond.is_deterministic() {
            return Ok(None);
        }
        let mut used = BTreeSet::new();
        cond.collect_used_columns(&mut used);
        if used
            .iter()
            .any(|col| !input_schema.has_field(&col.to_string()))
        {
            return Ok(None);
        }
        let expr = cond.type_check_in(input_schema)?;
        cond_exprs.push(cast_expr_to_non_null_boolean(expr)?);
    }
    let combined = match cond_exprs.len() {
        0 => return Ok(None),
        1 => cond_exprs.into_iter().next().unwrap(),
        _ => check_function(None, "or_filters", &[], cond_exprs, &BUILTIN_FUNCTIONS)?,
    };
    let (folded, _) = ConstantFolder::fold(Cow::Owned(combined), func_ctx, &BUILTIN_FUNCTIONS);
    Ok(Some(folded.as_remote_expr()))
}

fn collect_needed_lazy_columns(
    matched_evaluators: &[databend_common_sql::plans::MatchedEvaluator],
    field_index_map: &HashMap<FieldIndex, String>,
    has_pre_row_fetch_guard: bool,
    direct_update_without_predicate: bool,
) -> ColumnSet {
    let mut needed = BTreeSet::new();
    for evaluator in matched_evaluators {
        if !has_pre_row_fetch_guard && let Some(cond) = &evaluator.condition {
            cond.collect_used_columns(&mut needed);
        }
        if let Some(update_list) = &evaluator.update {
            for rhs in update_list.values() {
                rhs.collect_used_columns(&mut needed);
            }
        }
    }
    if matched_evaluators.iter().any(|e| e.update.is_some()) {
        let direct_overwritten = if direct_update_without_predicate {
            matched_evaluators[0].update.as_ref()
        } else {
            None
        };
        for (field_idx, col_name) in field_index_map {
            if direct_overwritten.is_some_and(|updates| updates.contains_key(field_idx)) {
                continue;
            }
            if let Ok(sym_id) = col_name.parse::<usize>() {
                needed.insert(Symbol::new(sym_id));
            }
        }
    }
    needed
}

#[cfg(test)]
mod merge_split_payload_tests {
    use databend_common_sql::plans::MatchedEvaluator;

    use super::*;

    fn col_ref(sym: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{sym}"),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    #[test]
    fn test_collect_needed_lazy_columns_cases() {
        let field_index_map = HashMap::from([
            (0, "10".to_string()),
            (1, "11".to_string()),
            (2, "12".to_string()),
        ]);

        // All target fields unconditionally overwritten -> none needed lazily.
        let full_overwrite = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: Some(HashMap::from([
                (0, col_ref(1, DataType::Number(NumberDataType::Int64))),
                (1, col_ref(2, DataType::String)),
                (2, col_ref(3, DataType::Variant)),
            ])),
        }];
        let needed = collect_needed_lazy_columns(&full_overwrite, &field_index_map, true, true);
        assert!(
            [10, 11, 12]
                .iter()
                .all(|&id| !needed.contains(&Symbol::new(id)))
        );

        // Overwrite 0 from source, self-reference 1, preserve 2 -> keep 11 and 12 only.
        let partial = vec![MatchedEvaluator {
            condition: None,
            update: Some(HashMap::from([
                (0, col_ref(1, DataType::String)),
                (1, col_ref(11, DataType::Number(NumberDataType::Int64))),
            ])),
        }];
        let needed = collect_needed_lazy_columns(&partial, &field_index_map, false, true);
        assert!(!needed.contains(&Symbol::new(10)));
        assert!(needed.contains(&Symbol::new(11)));
        assert!(needed.contains(&Symbol::new(12)));

        // Delete-only prunes everything.
        let delete_only = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: None,
        }];
        assert!(
            collect_needed_lazy_columns(&delete_only, &field_index_map, true, false).is_empty()
        );

        // Multi-clause cannot use direct_update_without_predicate -> keep all target fields.
        let multi = vec![
            MatchedEvaluator {
                condition: Some(col_ref(10, DataType::Boolean)),
                update: None,
            },
            MatchedEvaluator {
                condition: Some(col_ref(10, DataType::Boolean)),
                update: Some(HashMap::from([
                    (0, col_ref(1, DataType::Number(NumberDataType::Int64))),
                    (1, col_ref(2, DataType::String)),
                ])),
            },
        ];
        let needed = collect_needed_lazy_columns(&multi, &field_index_map, true, false);
        assert!(needed.contains(&Symbol::new(10)) && needed.contains(&Symbol::new(11)));
    }

    #[test]
    fn test_build_matched_pre_filter_non_zero_symbol_ids() {
        // Regression test: type_check_in already resolves Symbol names to positional offsets.
        let input_schema = DataSchema::new(vec![
            DataField::new("10", DataType::Boolean),
            DataField::new("20", DataType::Number(NumberDataType::Int64)),
        ]);
        let evaluators = vec![MatchedEvaluator {
            condition: Some(col_ref(10, DataType::Boolean)),
            update: None,
        }];
        let pre = build_matched_pre_filter(&FunctionContext::default(), &evaluators, &input_schema)
            .unwrap();
        assert!(pre.is_some());
    }

    #[test]
    fn test_is_compact_guard_type_accepts_scalars_rejects_wide_types() {
        assert!(is_compact_guard_type(&DataType::Boolean));
        assert!(is_compact_guard_type(&DataType::Number(
            NumberDataType::Int64
        )));
        assert!(is_compact_guard_type(&DataType::Nullable(Box::new(
            DataType::Timestamp
        ))));
        assert!(is_compact_guard_type(&DataType::Date));
        assert!(!is_compact_guard_type(&DataType::Variant));
        assert!(!is_compact_guard_type(&DataType::String));
        assert!(!is_compact_guard_type(&DataType::Nullable(Box::new(
            DataType::Variant
        ))));
    }

    #[test]
    fn test_build_matched_pre_filter_short_circuits_throwing_later_guard() {
        use databend_common_column::bitmap::Bitmap;
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Column;
        use databend_common_expression::DataBlock;
        use databend_common_expression::Evaluator;
        use databend_common_expression::FromData;
        use databend_common_expression::Value;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::NumberScalar;

        let i64_t = DataType::Number(NumberDataType::Int64);
        let input_schema = DataSchema::new(vec![DataField::new("10", i64_t.clone())]);

        let lit_i64 = |v: i64| {
            ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::Int64(v)),
            })
        };
        let fn_call = |name: &str, args: Vec<ScalarExpr>, ret: DataType| {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: name.to_string(),
                params: vec![],
                arguments: args,
                return_type: Box::new(ret),
            })
        };

        // Clause 1: s.x = 0; Clause 2: 10 DIV s.x > 1 (throws division by zero if evaluated on s.x = 0).
        let cond1 = fn_call(
            "eq",
            vec![col_ref(10, i64_t.clone()), lit_i64(0)],
            DataType::Boolean,
        );
        let div_expr = fn_call(
            "div",
            vec![lit_i64(10), col_ref(10, i64_t.clone())],
            i64_t.clone(),
        );
        let cond2 = fn_call("gt", vec![div_expr, lit_i64(1)], DataType::Boolean);

        let evaluators = vec![
            MatchedEvaluator {
                condition: Some(cond1),
                update: None,
            },
            MatchedEvaluator {
                condition: Some(cond2),
                update: None,
            },
        ];

        let fctx = FunctionContext::default();
        let pre = build_matched_pre_filter(&fctx, &evaluators, &input_schema)
            .unwrap()
            .expect("expected combined pre-filter");
        let expr = pre.as_expr(&BUILTIN_FUNCTIONS);

        // Rows: x = 0 (clause 1 matches -> must short-circuit clause 2),
        //       x = 2 (10 DIV 2 = 5 > 1 -> true),
        //       x = 10 (10 DIV 10 = 1 > 1 -> false).
        let block = DataBlock::new(
            vec![BlockEntry::Column(Int64Type::from_data(vec![0, 2, 10]))],
            3,
        );
        let evaluator = Evaluator::new(&block, &fctx, &BUILTIN_FUNCTIONS);
        let val = evaluator.run(&expr).unwrap();
        let Value::Column(Column::Boolean(bm)) = val else {
            panic!("expected Boolean column, got {val:?}");
        };
        assert_eq!(bm, Bitmap::from([true, true, false]));
    }
}
