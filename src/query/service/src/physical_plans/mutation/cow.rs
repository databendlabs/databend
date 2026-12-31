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
use std::collections::BTreeSet;
use std::collections::HashMap;

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::RemoteExpr;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Pipeline;
use databend_common_sql::ColumnSet;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::binder::verify_pexpr_source_lazy_tables;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::plans::SourceLazyTable;
use databend_common_sql::plans::TruncateMode;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::TransformMatchedBlockMutation;
use databend_common_storages_fuse::operations::TransformMatchedBlockPrefetch;
use databend_common_storages_fuse::operations::TransformMatchedBlockUpload;
use databend_common_storages_fuse::operations::compute_matched_prefetch_width;
use databend_common_storages_fuse::operations::compute_matched_upload_width;
use databend_common_storages_iceberg::IcebergTable;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;

use super::direct::PartialUpdate;
use super::guard;
use super::row_id_pipeline::RowIdMutationPrefix;
use super::row_id_pipeline::build_mutation_row_fetch;
use super::row_id_pipeline::build_source_row_fetch_all;
use super::row_id_pipeline::build_source_row_fetch_split;
use super::row_id_pipeline::mutation_commit_kind;
use super::row_id_pipeline::wrap_mutation_commit;
use crate::physical_plans::CommitType;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::MutationManipulate;
use crate::physical_plans::MutationOrganize;
use crate::physical_plans::MutationSplit;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::RowFetchBranch;
use crate::physical_plans::format::MutationFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Mutation {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    // (source_schema, condition, value_exprs)
    pub unmatched: Vec<(DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>)>,
    pub segments: Vec<(usize, Location)>,
    pub strategy: MutationStrategy,
    pub target_table_index: usize,
    pub need_match: bool,
    pub distributed: bool,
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
            table_meta_timestamps: self.table_meta_timestamps,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let tbl = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(tbl.as_ref())?;

        // The input holds the `_row_id`s of the matched rows on output 0, unless the MERGE has
        // NOT MATCHED clauses only, and the rows to write on the other outputs.
        let data_start = usize::from(self.need_match);
        let output_len = builder.main_pipeline.output_len();
        if data_start < output_len {
            builder.build_mutation_append(
                &tbl,
                data_start..output_len,
                &self.unmatched,
                self.table_meta_timestamps,
            )?;
        }
        if !self.need_match {
            return Ok(());
        }

        // Rewrite the target blocks without the updated and deleted rows.
        let block_thresholds = table.get_block_thresholds();
        let stored_schema =
            DataSchema::from(&table.schema_with_stream().remove_virtual_computed_fields()).into();
        let cluster_stats_gen =
            table.get_cluster_stats_gen(builder.ctx.clone(), 0, block_thresholds, stored_schema)?;
        let aggregator = table.rowid_aggregate_mutator(
            builder.ctx.clone(),
            cluster_stats_gen,
            self.segments.clone(),
            self.table_meta_timestamps,
        )?;
        let max_threads = builder.settings.get_max_threads()? as usize;
        let max_io = builder.settings.get_max_storage_io_requests()? as usize;
        builder.main_pipeline.build_on_outputs(0..1, |pipeline| {
            pipeline.add_pipe(Pipe::create(1, 1, vec![aggregator]));
            add_matched_mutation_workers(
                pipeline,
                compute_matched_prefetch_width(max_threads, max_io),
                max_threads,
                compute_matched_upload_width(max_threads, max_io),
            )
        })
    }
}

/// Prefetches, rewrites and uploads the target blocks of the tasks of `MatchedAggregator`,
/// each stage on its own number of workers, and ends in one output.
fn add_matched_mutation_workers(
    pipeline: &mut Pipeline,
    prefetch_width: usize,
    worker_width: usize,
    upload_width: usize,
) -> Result<()> {
    let stages: [(usize, fn() -> PipeItem); 3] = [
        (
            prefetch_width,
            TransformMatchedBlockPrefetch::into_pipe_item,
        ),
        (worker_width, TransformMatchedBlockMutation::into_pipe_item),
        (upload_width, TransformMatchedBlockUpload::into_pipe_item),
    ];
    for (width, make) in stages {
        pipeline.try_resize(width)?;
        let items = (0..width).map(|_| make()).collect();
        pipeline.add_pipe(Pipe::create(width, width, items));
    }
    pipeline.try_resize(1)
}

impl PhysicalPlanBuilder {
    pub async fn build_mutation(
        &mut self,
        s_expr: &PExpr,
        mutation: &databend_common_sql::plans::Mutation,
        mut required: ColumnSet,
    ) -> Result<PhysicalPlan> {
        let table = self
            .ctx
            .get_table(
                &mutation.catalog_name,
                &mutation.database_name,
                &mutation.table_name,
            )
            .await?;

        let partial_update = match (&mutation.strategy, &mutation.matched_evaluators[..]) {
            (MutationStrategy::Direct, [evaluator]) => match &evaluator.update {
                Some(update_list) => PartialUpdate::try_create(
                    self.ctx.clone(),
                    table.as_ref(),
                    mutation,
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
            required = partial_update.written_columns.clone();
            for update_scalar in mutation.matched_evaluators[0]
                .update
                .iter()
                .flat_map(|u| u.values())
            {
                update_scalar.collect_used_columns(&mut required);
            }
            for filter_value in &mutation.direct_filter {
                filter_value.collect_used_columns(&mut required);
            }
        }
        if let Some(mutation_build_info) = self.mutation_build_info.as_mut() {
            mutation_build_info.partial_update = reads_only_used_columns;
        }

        let mut maybe_udfs = BTreeSet::new();
        for matched_evaluator in &mutation.matched_evaluators {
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
            verify_pexpr_source_lazy_tables(s_expr.child(0)?, &mutation.source_lazy_tables);
        for src in &mutation.source_lazy_tables {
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
        for unmatched_evaluator in &mutation.unmatched_evaluators {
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
        for filter_value in &mutation.direct_filter {
            filter_value.collect_used_columns(&mut maybe_udfs);
        }

        let udf_ids = s_expr.get_udfs_col_ids()?;
        let required_udf_ids: BTreeSet<_> = maybe_udfs.intersection(&udf_ids).collect();
        let udf_col_num = required_udf_ids.len();
        required.extend(required_udf_ids);

        let all_matched_guarded =
            guard::all_matched_clauses_guarded(&mutation.strategy, &mutation.matched_evaluators);
        if all_matched_guarded {
            guard::extend_required_eager_guard_columns(
                &self.metadata,
                mutation.target_table_index,
                &mutation.matched_evaluators,
                &mut required,
            );
        }

        let plan = self.build(s_expr.child(0)?, required).await?;
        if mutation.no_effect {
            return Ok(plan);
        }

        let mutation_build_info = self.mutation_build_info.clone().unwrap();
        if mutation.truncate_table {
            return Ok(wrap_mutation_commit(
                plan,
                false,
                table.get_table_info().clone(),
                mutation_build_info,
                CommitType::Truncate {
                    mode: TruncateMode::Delete,
                },
                false,
                mutation.expected_ttl.clone(),
            ));
        }

        if mutation.strategy == MutationStrategy::Direct {
            return self.build_direct_mutation(
                plan,
                mutation,
                table.as_ref(),
                mutation_build_info,
                partial_update,
                udf_col_num,
            );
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

        if let Ok(iceberg_table) = IcebergTable::try_from_table(table.as_ref()) {
            return self.build_iceberg_mutation(
                plan,
                mutation,
                iceberg_table,
                mutation_build_info,
                all_matched_guarded,
                &active_source_lazy_tables,
            );
        }

        self.build_cow_mutation(
            plan,
            mutation,
            table.as_ref(),
            mutation_build_info,
            all_matched_guarded,
            &active_source_lazy_tables,
        )
    }

    /// Builds the copy-on-write row-ID mutation plan (`MutationSplit`, `RowFetch`,
    /// `MutationManipulate`, `MutationOrganize`, `Mutation`) and wraps it in `CommitSink`.
    fn build_cow_mutation(
        &self,
        plan: PhysicalPlan,
        mutation: &databend_common_sql::plans::Mutation,
        table: &dyn Table,
        mutation_build_info: MutationBuildInfo,
        all_matched_guarded: bool,
        active_source_lazy_tables: &[SourceLazyTable],
    ) -> Result<PhysicalPlan> {
        let RowIdMutationPrefix {
            mut plan,
            input_schema,
            row_id_offset,
            post_split_matched_guard,
            single_matched_pre_filtered,
            matched_needed_cols,
            unmatched_needed_cols,
            ..
        } = self.prepare_row_id_mutation_prefix(
            plan,
            mutation,
            all_matched_guarded,
            active_source_lazy_tables,
            None,
        )?;

        let direct_update_without_predicate =
            single_matched_pre_filtered && mutation.matched_evaluators[0].update.is_some();

        let schema_with_stream = table.schema_with_stream();
        let raw_lazy_columns = self
            .metadata
            .read()
            .get_table_lazy_columns(&mutation.target_table_index)
            .filter(|cols| !cols.is_empty());
        let computed_fields = guard::computed_field_indices(&schema_with_stream);
        let lazy_columns = guard::prune_lazy_columns(
            raw_lazy_columns,
            &mutation.matched_evaluators,
            &mutation.target_field_symbols,
            &computed_fields,
            input_schema.as_ref(),
            post_split_matched_guard.is_some()
                || (matches!(mutation.strategy, MutationStrategy::MatchedOnly)
                    && single_matched_pre_filtered
                    && mutation.matched_evaluators[0].condition.is_some()),
            direct_update_without_predicate,
        );

        if matches!(mutation.strategy, MutationStrategy::MixedMatched) {
            plan = PhysicalPlan::new(MutationSplit {
                input: plan,
                split_index: row_id_offset,
                // Skip pre-split target block_id exchange when source RowFetch runs first
                // (source and target RowFetch will each perform their own branched exchange).
                has_row_fetch: lazy_columns.is_some() && active_source_lazy_tables.is_empty(),
                matched_guard: post_split_matched_guard,
                meta: PhysicalPlanMeta::new("MutationSplit"),
            });
        }

        let mut matched_schema = input_schema.clone();
        let mut unmatched_schema = input_schema;
        match mutation.strategy {
            MutationStrategy::NotMatchedOnly => {
                (plan, unmatched_schema) = build_source_row_fetch_all(
                    plan,
                    &mutation.metadata,
                    unmatched_schema,
                    active_source_lazy_tables,
                    &unmatched_needed_cols,
                )?;
            }
            MutationStrategy::MatchedOnly => {
                if let Some(target_lazy) = lazy_columns {
                    (plan, matched_schema) = build_mutation_row_fetch(
                        plan,
                        mutation.metadata.clone(),
                        matched_schema,
                        target_lazy,
                        mutation.target_table_index,
                        row_id_offset,
                        false,
                        RowFetchBranch::All,
                        true,
                        None,
                    )?;
                }
                (plan, matched_schema) = build_source_row_fetch_all(
                    plan,
                    &mutation.metadata,
                    matched_schema,
                    active_source_lazy_tables,
                    &matched_needed_cols,
                )?;
            }
            MutationStrategy::MixedMatched => {
                let had_source_row_fetch;
                (plan, matched_schema, unmatched_schema, had_source_row_fetch) =
                    build_source_row_fetch_split(
                        plan,
                        &mutation.metadata,
                        matched_schema,
                        unmatched_schema,
                        row_id_offset,
                        active_source_lazy_tables,
                        &matched_needed_cols,
                        &unmatched_needed_cols,
                    )?;
                if let Some(target_lazy) = lazy_columns {
                    (plan, matched_schema) = build_mutation_row_fetch(
                        plan,
                        mutation.metadata.clone(),
                        matched_schema,
                        target_lazy,
                        mutation.target_table_index,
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

        let mut field_index_of_input_schema = HashMap::<FieldIndex, usize>::new();
        if mutation
            .matched_evaluators
            .iter()
            .any(|ev| ev.update.is_some())
        {
            for (&field_index, &symbol) in &mutation.target_field_symbols {
                if let Ok(offset) = matched_schema.index_of(&symbol.to_string()) {
                    field_index_of_input_schema.insert(field_index, offset);
                }
            }
        }

        let unmatched =
            self.compile_unmatched_exprs(&mutation.unmatched_evaluators, &unmatched_schema)?;
        let matched = self.compile_matched_exprs(
            schema_with_stream.as_ref(),
            &mutation.matched_evaluators,
            &field_index_of_input_schema,
            &matched_schema,
            single_matched_pre_filtered,
            direct_update_without_predicate,
        )?;

        let table_info = table.get_table_info().clone();
        plan = PhysicalPlan::new(MutationManipulate {
            input: plan,
            table_info: table_info.clone(),
            unmatched: unmatched.clone(),
            matched,
            field_index_of_input_schema,
            strategy: mutation.strategy.clone(),
            row_id_idx: row_id_offset,
            unmatched_schema,
            meta: PhysicalPlanMeta::new("MutationManipulate"),
            target_table_index: mutation.target_table_index,
            direct_update_without_predicate,
            preserve_iceberg_row_id: false,
        });

        plan = PhysicalPlan::new(MutationOrganize {
            input: plan,
            strategy: mutation.strategy.clone(),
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
            distributed: mutation.distributed,
            strategy: mutation.strategy.clone(),
            target_table_index: mutation.target_table_index,
            need_match: !matches!(mutation.strategy, MutationStrategy::NotMatchedOnly),
            meta: PhysicalPlanMeta::new("Mutation"),
            table_meta_timestamps: mutation_build_info.table_meta_timestamps,
        });

        Ok(wrap_mutation_commit(
            plan,
            mutation.distributed,
            table_info,
            mutation_build_info,
            CommitType::Mutation {
                kind: mutation_commit_kind(&mutation.mutation_type),
                merge_meta: false,
            },
            true,
            mutation.expected_ttl.clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_matched_mutation_worker_width() -> Result<()> {
        for (pw, ww, uw) in [(2, 1, 1), (2, 1, 4), (8, 4, 16), (4, 4, 4)] {
            let mut pipeline = Pipeline::create();
            pipeline.add_source(databend_common_pipeline::sources::EmptySource::create, 1)?;
            add_matched_mutation_workers(&mut pipeline, pw, ww, uw)?;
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
            assert_eq!(pipeline.output_len(), 1);
        }
        Ok(())
    }
}
