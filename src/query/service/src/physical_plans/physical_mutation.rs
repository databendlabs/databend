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
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::PREDICATE_COLUMN_NAME;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::expr::*;
use databend_common_expression::type_check::check_cast;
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
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::parse_cluster_keys;
use databend_common_sql::parse_computed_field_index_expr;
use databend_common_sql::plans::BoundColumnRef;
use databend_common_sql::plans::ConstantExpr;
use databend_common_sql::plans::FunctionCall;
use databend_common_sql::plans::JoinType;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_common_sql::plans::SourceLazyTable;
use databend_common_sql::plans::TruncateMode;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::TransformMatchedBlockMutation;
use databend_common_storages_fuse::operations::TransformMatchedBlockPrefetch;
use databend_common_storages_fuse::operations::TransformMatchedBlockUpload;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::compute_matched_prefetch_width;
use databend_common_storages_fuse::operations::compute_matched_upload_width;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;
use itertools::Itertools;

use super::ColumnMutation;
use super::CommitType;
use super::mutation_guard;
use crate::physical_plans::CommitSink;
use crate::physical_plans::Exchange;
use crate::physical_plans::Filter;
use crate::physical_plans::MutationManipulate;
use crate::physical_plans::MutationOrganize;
use crate::physical_plans::MutationSplit;
use crate::physical_plans::PartialUpdateWrite;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::RowFetch;
use crate::physical_plans::RowFetchBranch;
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

        let input_schema =
            DataSchema::from(&table.schema_with_stream().remove_virtual_computed_fields()).into();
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
            let max_io = builder.settings.get_max_storage_io_requests()? as usize;
            add_matched_mutation_workers(
                &mut builder.main_pipeline,
                serialize_len,
                compute_matched_prefetch_width(max_threads, max_io),
                max_threads,
                compute_matched_upload_width(max_threads, max_io),
            );
        }

        Ok(())
    }
}

fn add_matched_mutation_workers(
    pipeline: &mut Pipeline,
    passthrough_width: usize,
    prefetch_width: usize,
    worker_width: usize,
    upload_width: usize,
) {
    let stages: [(usize, fn() -> _); 3] = [
        (
            prefetch_width,
            TransformMatchedBlockPrefetch::into_pipe_item,
        ),
        (worker_width, TransformMatchedBlockMutation::into_pipe_item),
        (upload_width, TransformMatchedBlockUpload::into_pipe_item),
    ];
    let mut prev = 1;
    for (i, (w, make)) in stages.into_iter().enumerate() {
        if i == 0 || prev != w {
            let mut items = Vec::with_capacity(passthrough_width + 1);
            items.push(create_resize_item(prev, w));
            items.extend((0..passthrough_width).map(|_| create_dummy_item()));
            pipeline.add_pipe(Pipe::create(
                passthrough_width + prev,
                passthrough_width + w,
                items,
            ));
        }
        let mut items = Vec::with_capacity(passthrough_width + w);
        items.extend((0..w).map(|_| make()));
        items.extend((0..passthrough_width).map(|_| create_dummy_item()));
        pipeline.add_pipe(Pipe::create(
            passthrough_width + w,
            passthrough_width + w,
            items,
        ));
        prev = w;
    }

    if prev > 1 {
        let mut items = Vec::with_capacity(passthrough_width + 1);
        items.push(create_resize_item(prev, 1));
        items.extend((0..passthrough_width).map(|_| create_dummy_item()));
        pipeline.add_pipe(Pipe::create(
            passthrough_width + prev,
            passthrough_width + 1,
            items,
        ));
    }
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
            source_lazy_tables,
            row_id_shuffle,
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
        // Re-verify candidate source lazy tables against the finalized physical PExpr
        // (e.g. an optimizer pass may fold a source scan to ConstantTableScan or rewrite to an MV).
        let (active_source_lazy_tables, active_source_lazy_cols) =
            verify_pexpr_source_lazy_tables(s_expr.child(0)?, source_lazy_tables);
        for src in source_lazy_tables {
            if !active_source_lazy_tables
                .iter()
                .any(|active| active.table_index == src.table_index)
            {
                required.extend(src.lazy_columns.iter().copied());
            }
        }
        for src in &active_source_lazy_tables {
            required.insert(src.row_id_index);
        }

        // Not-matched expressions are evaluated on the not-matched branch directly.
        // Columns not covered by active source-side RowFetch must be in the mutation input.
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
        required.extend(
            unmatched_required
                .into_iter()
                .filter(|col| !active_source_lazy_cols.contains(col)),
        );
        for filter_value in direct_filter {
            filter_value.collect_used_columns(&mut maybe_udfs);
        }

        let udf_ids = s_expr.get_udfs_col_ids()?;
        let required_udf_ids: BTreeSet<_> = maybe_udfs.intersection(&udf_ids).collect();
        let udf_col_num = required_udf_ids.len();
        required.extend(required_udf_ids);

        let all_matched_guarded =
            mutation_guard::all_matched_clauses_guarded(strategy, matched_evaluators);
        if all_matched_guarded {
            mutation_guard::extend_required_eager_guard_columns(
                &self.metadata,
                *target_table_index,
                matched_evaluators,
                &mut required,
            );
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

        if let Some(in_place) = &mutation.in_place {
            return self.build_mutation_in_place(
                plan,
                mutation,
                in_place,
                table.as_ref(),
                mutation_build_info,
                all_matched_guarded,
                &active_source_lazy_tables,
            );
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
            mutation_guard::build_matched_pre_filter(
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
                *row_id_index,
                row_id_offset,
            )?;
        }

        let single_matched_pre_filtered = matched_evaluators.len() == 1
            && (matched_evaluators[0].condition.is_none() || pre_row_fetch_guard.is_some());
        let direct_update_without_predicate =
            single_matched_pre_filtered && matched_evaluators[0].update.is_some();

        let raw_lazy_columns = self
            .metadata
            .read()
            .get_table_lazy_columns(target_table_index)
            .filter(|cols| !cols.is_empty());
        let computed_fields = mutation_guard::computed_field_indices(&table.schema_with_stream());
        let lazy_columns = mutation_guard::prune_lazy_columns(
            raw_lazy_columns,
            matched_evaluators,
            field_index_map,
            &computed_fields,
            mutation_input_schema.as_ref(),
            pre_row_fetch_guard.is_some(),
            direct_update_without_predicate,
        );

        // For MixedMatched, MutationSplit splits matched vs unmatched first and evaluates any
        // pre-RowFetch matched guard ONLY on matched rows (preserving SQL semantics on NULLs
        // and avoiding evaluating matched predicates on unmatched insert rows).
        if matches!(strategy, MutationStrategy::MixedMatched) {
            plan = PhysicalPlan::new(MutationSplit {
                input: plan,
                split_index: row_id_offset,
                // Skip pre-split target block_id exchange when source RowFetch runs first
                // (source and target RowFetch will each perform their own branched exchange).
                has_row_fetch: lazy_columns.is_some() && active_source_lazy_tables.is_empty(),
                matched_guard: pre_row_fetch_guard.clone(),
                meta: PhysicalPlanMeta::new("MutationSplit"),
            });
        }

        // Collect columns needed by matched vs unmatched clauses after pre-RowFetch guard.
        let mut matched_needed_cols = ColumnSet::new();
        for ev in matched_evaluators {
            if !single_matched_pre_filtered && let Some(cond) = &ev.condition {
                cond.collect_used_columns(&mut matched_needed_cols);
            }
            if let Some(update) = &ev.update {
                for rhs in update.values() {
                    rhs.collect_used_columns(&mut matched_needed_cols);
                }
            }
        }
        let mut unmatched_needed_cols = ColumnSet::new();
        for ev in unmatched_evaluators {
            if let Some(cond) = &ev.condition {
                cond.collect_used_columns(&mut unmatched_needed_cols);
            }
            for val in &ev.values {
                val.collect_used_columns(&mut unmatched_needed_cols);
            }
        }

        let mut matched_schema = mutation_input_schema.clone();
        let mut unmatched_schema = mutation_input_schema.clone();

        // Construct RowFetch plans for source and target lazy columns.
        match strategy {
            MutationStrategy::NotMatchedOnly => {
                (plan, unmatched_schema) = build_source_row_fetch_all(
                    plan,
                    metadata,
                    unmatched_schema,
                    &active_source_lazy_tables,
                    &unmatched_needed_cols,
                )?;
            }
            MutationStrategy::MatchedOnly => {
                if let Some(target_lazy) = lazy_columns {
                    (plan, matched_schema) = build_mutation_row_fetch(
                        plan,
                        metadata.clone(),
                        matched_schema,
                        target_lazy,
                        *target_table_index,
                        row_id_offset,
                        false,
                        RowFetchBranch::All,
                        true,
                        None,
                    )?;
                }
                (plan, matched_schema) = build_source_row_fetch_all(
                    plan,
                    metadata,
                    matched_schema,
                    &active_source_lazy_tables,
                    &matched_needed_cols,
                )?;
            }
            MutationStrategy::MixedMatched => {
                // Source lazy tables first: share a single MatchedAndUnmatched RowFetch when both
                // branches need the same source columns, otherwise split cleanly per branch.
                let had_source_row_fetch;
                (plan, matched_schema, unmatched_schema, had_source_row_fetch) =
                    build_source_row_fetch_split(
                        plan,
                        metadata,
                        matched_schema,
                        unmatched_schema,
                        row_id_offset,
                        &active_source_lazy_tables,
                        &matched_needed_cols,
                        &unmatched_needed_cols,
                    )?;
                if let Some(target_lazy) = lazy_columns {
                    // When source RowFetch ran above, repartition matched lanes back by target
                    // block_id while preserving even/odd parity; otherwise MutationSplit already
                    // partitioned by target block_id.
                    (plan, matched_schema) = build_mutation_row_fetch(
                        plan,
                        metadata.clone(),
                        matched_schema,
                        target_lazy,
                        *target_table_index,
                        row_id_offset,
                        true,
                        RowFetchBranch::MatchedOnly,
                        had_source_row_fetch,
                        had_source_row_fetch.then_some(row_id_offset),
                    )?;
                }
            }
            MutationStrategy::Direct => {}
        }

        let output_schema = matched_schema.clone();

        // transform unmatched for insert
        // reference to func `build_eval_scalar`
        // (DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>,Vec<usize>) => (source_schema, condition, value_exprs)
        let mut unmatched =
            Vec::<(DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>)>::with_capacity(
                unmatched_evaluators.len(),
            );

        for item in unmatched_evaluators {
            let filter = if let Some(filter_expr) = &item.condition {
                Some(self.scalar_expr_to_remote_expr(filter_expr, unmatched_schema.clone())?)
            } else {
                None
            };

            let mut values_exprs = Vec::<RemoteExpr>::with_capacity(item.values.len());

            for scalar_expr in &item.values {
                values_exprs
                    .push(self.scalar_expr_to_remote_expr(scalar_expr, unmatched_schema.clone())?)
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
            unmatched_schema,
            matched_schema: Some(matched_schema),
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

    pub(crate) fn scalar_expr_to_remote_expr(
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

fn count_pexpr_scans(expr: &PExpr, counts: &mut HashMap<usize, usize>) {
    if let PhysicalRelOperator::Scan(scan) = expr.plan() {
        *counts.entry(scan.table_index).or_default() += 1;
    }
    for child in expr.children() {
        count_pexpr_scans(child, counts);
    }
}

fn collect_preserved_pexpr_scans(expr: &PExpr, out: &mut BTreeSet<usize>) {
    match expr.plan() {
        PhysicalRelOperator::Scan(scan) if scan.change_type.is_none() => {
            out.insert(scan.table_index);
        }
        PhysicalRelOperator::Filter(_)
        | PhysicalRelOperator::EvalScalar(_)
        | PhysicalRelOperator::Window(_)
        | PhysicalRelOperator::WindowGroup(_)
        | PhysicalRelOperator::Sort(_)
        | PhysicalRelOperator::Udf(_)
        | PhysicalRelOperator::AsyncFunction(_)
        | PhysicalRelOperator::Exchange(_) => {
            if let Ok(child) = expr.child(0) {
                collect_preserved_pexpr_scans(child, out);
            }
        }
        PhysicalRelOperator::Limit(limit) if limit.lazy_columns.is_empty() => {
            if let Ok(child) = expr.child(0) {
                collect_preserved_pexpr_scans(child, out);
            }
        }
        PhysicalRelOperator::TopN(top_n) if top_n.lazy_columns.is_empty() => {
            if let Ok(child) = expr.child(0) {
                collect_preserved_pexpr_scans(child, out);
            }
        }
        PhysicalRelOperator::Join(join) => match join.join().join_type {
            JoinType::Inner | JoinType::Cross => {
                if let Ok(c) = expr.child(0) {
                    collect_preserved_pexpr_scans(c, out);
                }
                if let Ok(c) = expr.child(1) {
                    collect_preserved_pexpr_scans(c, out);
                }
            }
            JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::RightMark
            | JoinType::LeftSingle => {
                if let Ok(c) = expr.child(0) {
                    collect_preserved_pexpr_scans(c, out);
                }
            }
            JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::LeftMark
            | JoinType::RightSingle => {
                if let Ok(c) = expr.child(1) {
                    collect_preserved_pexpr_scans(c, out);
                }
            }
            _ => {}
        },
        _ => {}
    }
}

fn verify_pexpr_source_lazy_tables(
    input: &PExpr,
    candidates: &[SourceLazyTable],
) -> (Vec<SourceLazyTable>, ColumnSet) {
    if candidates.is_empty() {
        return (vec![], ColumnSet::new());
    }
    let mut scan_counts = HashMap::new();
    count_pexpr_scans(input, &mut scan_counts);
    let mut preserved = BTreeSet::new();
    collect_preserved_pexpr_scans(input, &mut preserved);

    let mut active = Vec::new();
    let mut lazy_cols = ColumnSet::new();
    for src in candidates {
        if preserved.contains(&src.table_index)
            && scan_counts.get(&src.table_index).copied().unwrap_or(0) == 1
        {
            lazy_cols.extend(src.lazy_columns.iter().copied());
            active.push(src.clone());
        }
    }
    (active, lazy_cols)
}

pub fn build_block_id_shuffle_exchange(
    plan: PhysicalPlan,
    bind_context: &BindContext,
    mutation_input_schema: Arc<DataSchema>,
    row_id_index: Symbol,
    row_id_offset: usize,
) -> Result<PhysicalPlan> {
    let row_id_expr = if let Some(column_binding) = bind_context
        .columns
        .iter()
        .find(|c| c.index == row_id_index)
    {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: column_binding.clone(),
        })
        .type_check_in(mutation_input_schema.as_ref())?
    } else {
        let field = mutation_input_schema.field(row_id_offset);
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: row_id_offset,
            data_type: field.data_type().clone(),
            display_name: format!("{ROW_ID_COL_NAME} (#{row_id_index})"),
        })
    };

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

/// Appends source-table `RowFetch` operators over uniform (non-split) lanes for
/// `MatchedOnly` / `NotMatchedOnly` mutations (shared by CoW `Mutation` and `MutationInPlace`).
pub(super) fn build_source_row_fetch_all(
    mut plan: PhysicalPlan,
    metadata: &MetadataRef,
    mut schema: Arc<DataSchema>,
    active_source_lazy_tables: &[SourceLazyTable],
    needed_cols: &ColumnSet,
) -> Result<(PhysicalPlan, Arc<DataSchema>)> {
    for src in active_source_lazy_tables {
        let cols: ColumnSet = src
            .lazy_columns
            .iter()
            .copied()
            .filter(|c| needed_cols.contains(c) && !schema.has_field(&c.to_string()))
            .collect();
        if cols.is_empty() {
            continue;
        }
        let src_row_id_offset = schema.index_of(&src.row_id_index.to_string())?;
        (plan, schema) = build_mutation_row_fetch(
            plan,
            metadata.clone(),
            schema,
            cols,
            src.table_index,
            src_row_id_offset,
            false,
            RowFetchBranch::All,
            true,
            None,
        )?;
    }
    Ok((plan, schema))
}

/// Appends branched source-table `RowFetch` operators over post-`MutationSplit` interleaved
/// matched/unmatched lanes (shared by CoW `Mutation` and `MutationInPlace`).
#[allow(clippy::too_many_arguments)]
pub(super) fn build_source_row_fetch_split(
    mut plan: PhysicalPlan,
    metadata: &MetadataRef,
    mut matched_schema: Arc<DataSchema>,
    mut unmatched_schema: Arc<DataSchema>,
    target_row_id_offset: usize,
    active_source_lazy_tables: &[SourceLazyTable],
    matched_needed_cols: &ColumnSet,
    unmatched_needed_cols: &ColumnSet,
) -> Result<(PhysicalPlan, Arc<DataSchema>, Arc<DataSchema>, bool)> {
    let mut had_source_row_fetch = false;
    for src in active_source_lazy_tables {
        let m_cols: ColumnSet = src
            .lazy_columns
            .iter()
            .copied()
            .filter(|c| {
                matched_needed_cols.contains(c) && !matched_schema.has_field(&c.to_string())
            })
            .collect();
        let u_cols: ColumnSet = src
            .lazy_columns
            .iter()
            .copied()
            .filter(|c| {
                unmatched_needed_cols.contains(c) && !unmatched_schema.has_field(&c.to_string())
            })
            .collect();
        if m_cols.is_empty() && u_cols.is_empty() {
            continue;
        }
        if !m_cols.is_empty() && m_cols == u_cols && matched_schema == unmatched_schema {
            let src_row_id_offset = matched_schema.index_of(&src.row_id_index.to_string())?;
            let (new_plan, new_schema) = build_mutation_row_fetch(
                plan,
                metadata.clone(),
                matched_schema,
                m_cols,
                src.table_index,
                src_row_id_offset,
                false,
                RowFetchBranch::MatchedAndUnmatched,
                true,
                Some(target_row_id_offset),
            )?;
            plan = new_plan;
            matched_schema = new_schema.clone();
            unmatched_schema = new_schema;
            had_source_row_fetch = true;
        } else {
            if !m_cols.is_empty() {
                let src_row_id_offset = matched_schema.index_of(&src.row_id_index.to_string())?;
                (plan, matched_schema) = build_mutation_row_fetch(
                    plan,
                    metadata.clone(),
                    matched_schema,
                    m_cols,
                    src.table_index,
                    src_row_id_offset,
                    false,
                    RowFetchBranch::MatchedOnly,
                    true,
                    Some(target_row_id_offset),
                )?;
                had_source_row_fetch = true;
            }
            if !u_cols.is_empty() {
                let src_row_id_offset = unmatched_schema.index_of(&src.row_id_index.to_string())?;
                (plan, unmatched_schema) = build_mutation_row_fetch(
                    plan,
                    metadata.clone(),
                    unmatched_schema,
                    u_cols,
                    src.table_index,
                    src_row_id_offset,
                    false,
                    RowFetchBranch::UnmatchedOnly,
                    true,
                    Some(target_row_id_offset),
                )?;
                had_source_row_fetch = true;
            }
        }
    }
    Ok((plan, matched_schema, unmatched_schema, had_source_row_fetch))
}

#[allow(clippy::too_many_arguments)]
fn build_mutation_row_fetch(
    plan: PhysicalPlan,
    metadata: MetadataRef,
    branch_input_schema: Arc<DataSchema>,
    lazy_columns: ColumnSet,
    table_index: usize,
    row_id_offset: usize,
    need_wrap_nullable: bool,
    branch: RowFetchBranch,
    enable_block_id_repartition: bool,
    split_row_id_col_offset: Option<usize>,
) -> Result<(PhysicalPlan, Arc<DataSchema>)> {
    let metadata = metadata.read();

    let lazy_columns = lazy_columns
        .iter()
        .filter(|index| !branch_input_schema.has_field(&index.to_string()))
        .cloned()
        .collect::<Vec<_>>();
    let mut has_inner_column = false;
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

    let mut source = metadata
        .get_table_source(&table_index)
        .ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Table source not found for lazy RowFetch table index {}",
                table_index
            ))
        })?
        .clone();
    // RowFetch reads blocks via TableInfo's pinned snapshot and never uses scan partitions.
    source.parts = Partitions::default();
    let table_schema = source.source_info.schema();
    let cols_to_fetch = PhysicalPlanBuilder::build_projection(
        &metadata,
        &table_schema,
        lazy_columns.iter(),
        has_inner_column,
        true,
        true,
    );
    RowFetch::check_fetched_fields(
        &table_schema,
        &cols_to_fetch,
        &fetched_fields,
        need_wrap_nullable,
    )?;

    let mut next_fields = branch_input_schema.fields().clone();
    next_fields.extend_from_slice(&fetched_fields);
    let next_schema = Arc::new(DataSchema::new(next_fields));

    let row_fetch = PhysicalPlan::new(RowFetch {
        input: plan,
        source: Box::new(source),
        row_id_col_offset: row_id_offset,
        cols_to_fetch,
        fetched_fields,
        need_wrap_nullable,
        // Populate caches so repeated flushes and CoW block rewrites avoid cold S3 re-reads.
        cache_policy: CachePolicy::DEFAULT,
        enable_block_id_repartition,
        split_row_id_col_offset,
        branch,
        base_input_schema: Some(branch_input_schema),
        stat_info: None,
        meta: PhysicalPlanMeta::new("RowFetch"),
    });
    Ok((row_fetch, next_schema))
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
        for (passthrough_width, pw, ww, uw) in
            [(0, 2, 1, 1), (0, 2, 1, 4), (0, 8, 4, 16), (4, 4, 4, 4)]
        {
            let mut pipeline = Pipeline::create();
            pipeline.add_source(
                databend_common_pipeline::sources::EmptySource::create,
                1 + passthrough_width,
            )?;
            add_matched_mutation_workers(&mut pipeline, passthrough_width, pw, ww, uw);
            let cnt = |n| {
                pipeline
                    .graph
                    .node_weights()
                    .filter(|w| unsafe { w.proc.name() == n })
                    .count()
            };
            assert_eq!(cnt("MatchedBlockPrefetchWorker"), pw);
            assert_eq!(cnt("MatchedBlockMutationWorker"), ww);
            assert_eq!(cnt("MatchedBlockUploadWorker"), uw);
            assert_eq!(pipeline.output_len(), 1 + passthrough_width);
        }
        Ok(())
    }
}
