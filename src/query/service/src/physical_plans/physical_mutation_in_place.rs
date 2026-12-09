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
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::RemoteExpr;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::create_dummy_item;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnSet;
use databend_common_sql::Symbol;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::binder::affected_stored_computed_fields;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::DedupMode;
use databend_common_sql::plans::InPlaceUpdate;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::BlockIdPartitionExchange;
use databend_common_storages_fuse::operations::InPlaceUpdateSpec;
use databend_common_storages_fuse::operations::MergeIntoNotMatchedProcessor;
use databend_common_storages_fuse::operations::MutationSplitProcessor;
use databend_common_storages_fuse::operations::PartialUpdateMode;
use databend_common_storages_fuse::operations::TransformMatchedGrouper;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;

use super::CommitType;
use super::physical_mutation::PREDICATE_COLUMN_INDEX;
use super::physical_mutation::build_block_id_shuffle_exchange;
use super::physical_mutation::generate_update_list;
use crate::physical_plans::CommitSink;
use crate::physical_plans::Exchange;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::format::MutationInPlaceFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::spillers::MutationGroupSpiller;

/// The matched and not-matched work of a MERGE INTO or UPDATE ... FROM whose matched rows are
/// updated in place. Replaces `MutationSplit`, `RowFetch`, `MutationManipulate`,
/// `MutationOrganize` and `Mutation`:
///
/// ```text
///            [MixedMatched: MutationSplitProcessor]
///             matched |                 | not matched
///   project to payload                  MergeIntoNotMatchedProcessor
///   BlockIdPartitionExchange            fill columns, compact, cluster sort
///   TransformMatchedGrouper (spills)    TransformSerializeBlock
///   Resize: a task per target block           |
///   TransformBlockPatcher                     |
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
    pub spec: InPlaceUpdateSpec,
    pub unmatched: Vec<(DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>)>,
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
        let block_thresholds = table.get_block_thresholds();
        let cluster_stats_gen = table.get_cluster_stats_gen(
            builder.ctx.clone(),
            0,
            block_thresholds,
            DataSchema::from(table.schema_with_stream()).into(),
        )?;
        // The patched blocks are stored blocks, without the virtual computed columns.
        let stored_schema = table.schema_with_stream().remove_virtual_computed_fields();
        let patch_cluster_stats_gen = table.get_cluster_stats_gen(
            builder.ctx.clone(),
            0,
            block_thresholds,
            DataSchema::from(&stored_schema).into(),
        )?;
        let max_threads = builder.settings.get_max_threads()? as usize;
        let max_block_size = builder.settings.get_max_block_size()? as usize;

        // Split each lane into its matched and not matched rows, the matched outputs first.
        let mixed = matches!(self.strategy, MutationStrategy::MixedMatched);
        if mixed {
            builder.main_pipeline.try_resize(max_threads)?;
            let lanes = builder.main_pipeline.output_len();
            let items = (0..lanes)
                .map(|_| {
                    Ok(MutationSplitProcessor::create(self.row_id_offset as u32)?.into_pipe_item())
                })
                .collect::<Result<Vec<_>>>()?;
            builder
                .main_pipeline
                .add_pipe(Pipe::create(lanes, lanes * 2, items));
            let rule = (0..lanes * 2)
                .map(|index| index / 2 + (index % 2) * lanes)
                .collect();
            builder.main_pipeline.reorder_inputs(rule);
        }
        let matched_lanes = if mixed {
            builder.main_pipeline.output_len() / 2
        } else {
            builder.main_pipeline.output_len()
        };

        let func_ctx = builder.func_ctx.clone();
        let num_input_columns = self.input.output_schema()?.num_fields();
        builder
            .main_pipeline
            .build_on_outputs(0..matched_lanes, |pipeline| {
                pipeline.add_transformer(|| {
                    CompoundBlockOperator::new(
                        vec![BlockOperator::Project {
                            projection: self.payload.clone(),
                        }],
                        func_ctx.clone(),
                        num_input_columns,
                    )
                });
                // Route all the rows of a target block to one patcher.
                if max_threads > 1 {
                    pipeline
                        .exchange(max_threads, Arc::new(BlockIdPartitionExchange::create(0)))?;
                } else {
                    pipeline.try_resize(1)?;
                }
                let lanes = pipeline.output_len();
                let spiller = MutationGroupSpiller::create(builder.ctx.clone())?;
                let groupers = (0..lanes)
                    .map(|_| {
                        TransformMatchedGrouper::into_pipe_item(
                            max_block_size,
                            spiller.clone(),
                            spiller.memory_settings().clone(),
                        )
                    })
                    .collect();
                pipeline.add_pipe(Pipe::create(lanes, lanes, groupers));
                // The groupers emit a task per target block; each goes to the first patcher
                // that takes one.
                pipeline.resize(max_threads, true)?;
                let patchers = table.in_place_update_patchers(
                    builder.ctx.clone(),
                    &self.spec,
                    patch_cluster_stats_gen.clone(),
                    self.segments.clone(),
                    self.table_meta_timestamps,
                    max_threads,
                )?;
                pipeline.add_pipe(Pipe::create(max_threads, max_threads, patchers));
                if mixed {
                    pipeline.try_resize(1)?;
                }
                Ok(())
            })?;
        if !mixed {
            return Ok(());
        }

        // The not matched rows are inserted as in the RowFetch-based path. Output 0 holds the
        // logs of the patched blocks and passes through.
        let lanes = builder.main_pipeline.output_len() - 1;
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
            block_thresholds,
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

impl PhysicalPlanBuilder {
    /// Builds the `MutationInPlace` plan of a MERGE INTO or UPDATE ... FROM over its built
    /// input, then the commit.
    ///
    /// Three column numberings meet here: fields of `table.schema()`, fields of
    /// `table.schema_with_stream()` (the clauses' `FieldIndex`), and positions in a stored
    /// block, the fields of `schema_with_stream().remove_virtual_computed_fields()`. They are
    /// mapped by name.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_mutation_in_place(
        &self,
        mut plan: PhysicalPlan,
        mutation: &databend_common_sql::plans::Mutation,
        in_place: &InPlaceUpdate,
        table: &dyn Table,
        mutation_input_schema: DataSchemaRef,
        mutation_build_info: MutationBuildInfo,
        target_database: Option<&str>,
        target_table_name: &str,
    ) -> Result<PhysicalPlan> {
        let databend_common_sql::plans::Mutation {
            bind_context,
            matched_evaluators,
            unmatched_evaluators,
            target_table_index,
            strategy,
            distributed,
            row_id_index,
            row_id_shuffle,
            database_name,
            table_name,
            ..
        } = mutation;
        let row_id_offset = mutation_input_schema.index_of(&row_id_index.to_string())?;
        if *distributed && *row_id_shuffle {
            plan = build_block_id_shuffle_exchange(
                plan,
                bind_context,
                mutation_input_schema.clone(),
                database_name,
                table_name,
            )?;
        }

        let schema_with_stream = table.schema_with_stream();
        let stored_schema = schema_with_stream.remove_virtual_computed_fields();
        // The binding of each stored target field: symbol -> (field, binding type, stored
        // position).
        let mut target_fields = BTreeMap::new();
        for (field_index, field) in schema_with_stream.fields().iter().enumerate() {
            if matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))) {
                continue;
            }
            let Some(binding) = bind_context.columns.iter().find(|binding| {
                BindContext::match_column_binding(
                    target_database,
                    Some(target_table_name),
                    field.name(),
                    binding,
                )
            }) else {
                continue;
            };
            target_fields.insert(
                binding.index,
                (
                    field_index,
                    *binding.data_type.clone(),
                    stored_schema.index_of(field.name())?,
                ),
            );
        }
        let stored_position = |field_index: FieldIndex| {
            stored_schema.index_of(schema_with_stream.field(field_index).name())
        };

        // The payload holds `_row_id` and the other columns the clauses read; the clauses
        // read the target columns from the stored block.
        let mut used_columns = ColumnSet::new();
        for evaluator in matched_evaluators {
            if let Some(condition) = &evaluator.condition {
                condition.collect_used_columns(&mut used_columns);
            }
            for expr in evaluator.update.iter().flat_map(|update| update.values()) {
                expr.collect_used_columns(&mut used_columns);
            }
        }
        let mut payload_columns = vec![*row_id_index];
        payload_columns.extend(
            used_columns
                .iter()
                .filter(|column| **column != *row_id_index && !target_fields.contains_key(column)),
        );
        let mut eval_fields = Vec::new();
        let mut payload = Vec::with_capacity(payload_columns.len());
        for column in &payload_columns {
            let position = mutation_input_schema.index_of(&column.to_string())?;
            payload.push(position);
            eval_fields.push(mutation_input_schema.field(position).clone());
        }
        // With several UPDATE clauses, or one followed by a DELETE, the clauses are evaluated
        // as `if(condition, value, current value)`, which reads every assigned target field.
        let last_update = matched_evaluators
            .iter()
            .filter(|evaluator| evaluator.update.is_some())
            .count()
            == 1
            && matched_evaluators
                .last()
                .is_some_and(|evaluator| evaluator.update.is_some());
        let mut eval_targets = target_fields
            .iter()
            .filter(|(column, (field_index, _, _))| {
                used_columns.contains(column)
                    || (!last_update && in_place.update_set.contains(field_index))
            })
            .collect::<Vec<_>>();
        eval_targets.sort_by_key(|(_, (field_index, _, _))| *field_index);
        let mut target_columns = Vec::with_capacity(eval_targets.len());
        let mut field_index_of_input_schema = HashMap::with_capacity(eval_targets.len());
        for (column, (field_index, data_type, position)) in eval_targets {
            field_index_of_input_schema.insert(*field_index, eval_fields.len());
            let wrap_nullable = data_type.is_nullable()
                && !DataType::from(stored_schema.field(*position).data_type()).is_nullable();
            target_columns.push((*position, wrap_nullable));
            eval_fields.push(DataField::new(&column.to_string(), data_type.clone()));
        }
        let eval_schema = Arc::new(DataSchema::new(eval_fields));

        let mut matched = Vec::with_capacity(matched_evaluators.len());
        for evaluator in matched_evaluators {
            let condition = evaluator
                .condition
                .as_ref()
                .map(|condition| self.scalar_expr_to_remote_expr(condition, eval_schema.clone()))
                .transpose()?;
            let update_list = evaluator
                .update
                .as_ref()
                .map(|update_list| {
                    let update_list = generate_update_list(
                        self.ctx.clone(),
                        bind_context,
                        update_list,
                        schema_with_stream.as_ref().into(),
                        vec![Symbol::DUMMY_COLUMN.as_usize()],
                        PREDICATE_COLUMN_INDEX,
                        target_database,
                        target_table_name,
                    )?;
                    update_list
                        .into_iter()
                        .map(|(field_index, expr)| {
                            // The value branch of `if(predicate, value, current value)`.
                            let expr = match expr {
                                RemoteExpr::FunctionCall { id, mut args, .. }
                                    if last_update && id.name() == "if" && args.len() == 3 =>
                                {
                                    args.swap_remove(1)
                                }
                                expr => expr,
                            };
                            let expr =
                                expr.as_expr(&BUILTIN_FUNCTIONS)
                                    .project_column_ref(|name| {
                                        // The predicate column follows the evaluation input.
                                        if *name == PREDICATE_COLUMN_INDEX.to_string() {
                                            Ok(eval_schema.num_fields())
                                        } else {
                                            eval_schema.index_of(name)
                                        }
                                    })?;
                            Ok((field_index, expr.as_remote_expr()))
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?;
            matched.push((condition, update_list));
        }

        let update_columns = in_place
            .update_set
            .iter()
            .map(|field_index| Ok((*field_index, stored_position(*field_index)?)))
            .collect::<Result<Vec<_>>>()?;
        let table_schema = table.schema();
        let computed_columns =
            affected_stored_computed_fields(self.ctx.clone(), table, &in_place.update_set)?
                .into_iter()
                .map(|(field_index, expr)| {
                    let expr = expr.project_column_ref(|index| {
                        stored_schema.index_of(table_schema.field(*index).name())
                    })?;
                    Ok((
                        stored_schema.index_of(table_schema.field(field_index).name())?,
                        expr.as_remote_expr(),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
        let any_columns = match &in_place.dedup {
            DedupMode::Error => None,
            DedupMode::AnyPerColumn { columns } => Some(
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
                    .collect::<Result<Vec<_>>>()?,
            ),
        };

        let cluster_key_positions = in_place
            .cluster_key_writes
            .iter()
            .map(|field_index| stored_position(*field_index))
            .collect::<Result<Vec<_>>>()?;

        // A table that takes partial updates gets column group files of the changed columns of
        // the blocks that keep their cluster key values and all their rows. A block from which
        // a clause deletes rows is written whole. A dual write, which writes every block whole
        // and reads all its columns anyway, keeps to the statements without a DELETE clause.
        // The patchers maintain computed columns, and the planner keeps cluster keys of a
        // vector index and partition keys unassigned; table indexes, virtual columns and
        // column-oriented segments are not maintained with column groups.
        let fuse_table = FuseTable::try_from_table(table)?;
        let deletes = matched_evaluators
            .iter()
            .any(|evaluator| evaluator.update.is_none());
        let partial_update = match !in_place.update_set.is_empty()
            && fuse_table.enable_partial_update()
            && fuse_table.get_table_info().meta.indexes.is_empty()
            && !fuse_table.enable_virtual_column()
            && !fuse_table.is_column_oriented()
        {
            true if self
                .ctx
                .get_settings()
                .get_enable_partial_update_dual_write()? =>
            {
                (!deletes).then_some(PartialUpdateMode::DualWrite)
            }
            true => Some(PartialUpdateMode::ColumnGroup),
            false => None,
        };

        let unmatched = unmatched_evaluators
            .iter()
            .map(|evaluator| {
                let condition = evaluator
                    .condition
                    .as_ref()
                    .map(|expr| {
                        self.scalar_expr_to_remote_expr(expr, mutation_input_schema.clone())
                    })
                    .transpose()?;
                let values = evaluator
                    .values
                    .iter()
                    .map(|expr| {
                        self.scalar_expr_to_remote_expr(expr, mutation_input_schema.clone())
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok((evaluator.source_schema.clone(), condition, values))
            })
            .collect::<Result<Vec<_>>>()?;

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
            spec: InPlaceUpdateSpec {
                payload_num_columns: payload_columns.len(),
                target_columns,
                matched,
                field_index_of_input_schema,
                last_update,
                update_columns,
                computed_columns,
                any_columns,
                cluster_key_positions,
                partial_update,
            },
            unmatched,
            unmatched_schema: mutation_input_schema,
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
}
