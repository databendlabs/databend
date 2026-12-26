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

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::PREDICATE_COLUMN_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_sql::ColumnBindingBuilder;
use databend_common_sql::ColumnSet;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::Visibility;
use databend_common_sql::binder::stored_computed_fields;
use databend_common_sql::binder::wrap_cast;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::parse_cluster_keys;
use databend_common_sql::plans::BoundColumnRef;
use databend_common_sql::plans::ConstantExpr;
use databend_common_sql::plans::FunctionCall;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::row_id_pipeline::wrap_mutation_commit;
use crate::physical_plans::CommitType;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::format::ColumnMutationFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContext;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ColumnMutation {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub mutation_expr: Option<Vec<(usize, RemoteExpr)>>,
    pub computed_expr: Option<Vec<(usize, RemoteExpr)>>,
    pub mutation_kind: MutationKind,
    pub field_id_to_schema_index: HashMap<usize, usize>,
    pub input_num_columns: usize,
    pub has_filter_column: bool,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub udf_col_num: usize,
    /// How a partial UPDATE writes the blocks it changes. `None` writes whole blocks.
    #[serde(default)]
    pub partial_update: Option<PartialUpdateWrite>,
}

/// How a partial UPDATE writes the blocks it changes. `fields` are the fields of
/// `schema_with_stream()` it writes, sorted.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PartialUpdateWrite {
    /// The input holds only `fields`, written as a column group file of each block.
    ColumnGroup { fields: Vec<FieldIndex> },
    /// The input holds every field. Each block is written whole, which older binaries read,
    /// and its `fields` also as a column group file, which this binary reads.
    DualWrite { fields: Vec<FieldIndex> },
}

#[typetag::serde]
impl IPhysicalPlan for ColumnMutation {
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
        Ok(ColumnMutationFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);

        PhysicalPlan::new(ColumnMutation {
            input: children.remove(0),
            meta: self.meta.clone(),
            table_info: self.table_info.clone(),
            mutation_expr: self.mutation_expr.clone(),
            computed_expr: self.computed_expr.clone(),
            mutation_kind: self.mutation_kind,
            field_id_to_schema_index: self.field_id_to_schema_index.clone(),
            input_num_columns: self.input_num_columns,
            has_filter_column: self.has_filter_column,
            table_meta_timestamps: self.table_meta_timestamps,
            udf_col_num: self.udf_col_num,
            partial_update: self.partial_update.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let mut field_id_to_schema_index = self.field_id_to_schema_index.clone();
        if let Some(mutation_expr) = &self.mutation_expr {
            let mut block_operators = Vec::new();
            let mut next_column_offset = self.input_num_columns;
            let mut schema_offset_to_new_offset = HashMap::new();

            // Build update expression BlockOperator.
            let mut exprs = Vec::with_capacity(mutation_expr.len());
            for (id, remote_expr) in mutation_expr {
                let expr = remote_expr.as_expr(&BUILTIN_FUNCTIONS);
                let schema_index = field_id_to_schema_index.get(id).unwrap();
                schema_offset_to_new_offset.insert(*schema_index, next_column_offset);
                field_id_to_schema_index
                    .entry(*id)
                    .and_modify(|e| *e = next_column_offset);
                next_column_offset += 1;
                exprs.push(expr);
            }
            if !exprs.is_empty() {
                block_operators.push(BlockOperator::Map {
                    exprs,
                    projections: None,
                });
            }

            // Build computed expression BlockOperator.
            if let Some(computed_expr) = &self.computed_expr
                && !computed_expr.is_empty()
            {
                let mut exprs = Vec::with_capacity(computed_expr.len());
                for (id, remote_expr) in computed_expr.iter() {
                    let expr =
                        remote_expr
                            .as_expr(&BUILTIN_FUNCTIONS)
                            .project_column_ref(|index| {
                                schema_offset_to_new_offset
                                    .get(index)
                                    .ok_or_else(|| {
                                        ErrorCode::BadArguments(format!(
                                            "Unable to get field named \"{}\"",
                                            index
                                        ))
                                    })
                                    .copied()
                            })?;
                    let schema_index = field_id_to_schema_index.get(id).unwrap();
                    schema_offset_to_new_offset.insert(*schema_index, next_column_offset);
                    field_id_to_schema_index
                        .entry(*id)
                        .and_modify(|e| *e = next_column_offset);
                    next_column_offset += 1;
                    exprs.push(expr);
                }
                block_operators.push(BlockOperator::Map {
                    exprs,
                    projections: None,
                });
            }

            // Keep only table fields in their schema order. Mutation input may
            // carry derived UDF argument/result columns that must not be
            // serialized back into the table. For a partial UPDATE that writes only column
            // group files, the map holds only the fields it writes.
            let mut projection = field_id_to_schema_index.iter().collect::<Vec<_>>();
            projection.sort_by_key(|(field_id, _)| *field_id);
            let projection = projection
                .into_iter()
                .map(|(_, schema_index)| *schema_index)
                .collect::<Vec<_>>();
            block_operators.push(BlockOperator::Project { projection });

            builder.main_pipeline.add_transformer(|| {
                CompoundBlockOperator::new(
                    block_operators.clone(),
                    builder.func_ctx.clone(),
                    self.input_num_columns,
                )
            });
        }

        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(table.as_ref())?;

        if let Some(PartialUpdateWrite::ColumnGroup { fields }) = &self.partial_update {
            return builder.main_pipeline.add_transform(|input, output| {
                TransformSerializeBlock::try_create_for_column_group(
                    builder.ctx.clone(),
                    input,
                    output,
                    table,
                    fields,
                    self.table_meta_timestamps,
                )?
                .into_processor()
            });
        }

        let block_thresholds = table.get_block_thresholds();
        let cluster_stats_gen = if matches!(self.mutation_kind, MutationKind::Delete) {
            let input_schema =
                DataSchema::from(&table.schema_with_stream().remove_virtual_computed_fields())
                    .into();
            table.get_cluster_stats_gen(builder.ctx.clone(), 0, block_thresholds, input_schema)?
        } else {
            table.cluster_gen_for_update(
                builder.ctx.clone(),
                &mut builder.main_pipeline,
                block_thresholds,
                None,
            )?
        };

        builder.main_pipeline.add_transform(|input, output| {
            let proc = match &self.partial_update {
                Some(PartialUpdateWrite::DualWrite { fields }) => {
                    TransformSerializeBlock::try_create_for_dual_write(
                        builder.ctx.clone(),
                        input,
                        output,
                        table,
                        cluster_stats_gen.clone(),
                        fields,
                        self.table_meta_timestamps,
                    )?
                }
                _ => TransformSerializeBlock::try_create(
                    builder.ctx.clone(),
                    input,
                    output,
                    table,
                    cluster_stats_gen.clone(),
                    self.mutation_kind,
                    self.table_meta_timestamps,
                )?,
            };
            proc.into_processor()
        })
    }
}

/// A Direct UPDATE that writes only the columns it changes, into a new column group file of
/// each block it changes.
pub(super) struct PartialUpdate {
    /// The fields of `schema_with_stream()` the UPDATE writes, sorted: the SET columns and the
    /// stream columns.
    fields: Vec<FieldIndex>,
    /// The columns of `fields`.
    pub written_columns: ColumnSet,
    /// Also writes each changed block whole, so that older binaries can read the table. See
    /// the setting `enable_partial_update_dual_write`.
    pub dual_write: bool,
}

impl PartialUpdate {
    /// `None` if the UPDATE rewrites whole blocks: the table does not set
    /// `enable_partial_update`, the table uses what a partial UPDATE does not maintain, or the
    /// UPDATE writes every column or a cluster key column.
    ///
    /// A partial UPDATE does not maintain block indexes (Bloom filters excepted), computed
    /// columns, virtual columns, PARTITION BY statistics or column-oriented segments.
    pub(super) fn try_create(
        ctx: Arc<dyn TableContext>,
        table: &dyn Table,
        mutation: &databend_common_sql::plans::Mutation,
        update_list: &HashMap<FieldIndex, ScalarExpr>,
    ) -> Result<Option<Self>> {
        let Ok(fuse_table) = FuseTable::try_from_table(table) else {
            return Ok(None);
        };
        if !fuse_table.enable_partial_update() || update_list.is_empty() {
            return Ok(None);
        }
        if fuse_table
            .get_table_info()
            .meta
            .indexes
            .values()
            .any(|index| index.index_type != TableIndexType::Secondary)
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
            let Some(binding) = mutation.target_column_binding(name) else {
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

impl PhysicalPlanBuilder {
    /// Builds the `ColumnMutation` plan and commit wrapper for `MutationStrategy::Direct`.
    pub(super) fn build_direct_mutation(
        &self,
        plan: PhysicalPlan,
        mutation: &databend_common_sql::plans::Mutation,
        table: &dyn Table,
        mutation_build_info: MutationBuildInfo,
        partial_update: Option<PartialUpdate>,
        udf_col_num: usize,
    ) -> Result<PhysicalPlan> {
        let mutation_input_schema = plan.output_schema()?;
        let mut field_id_to_schema_index = HashMap::new();
        let partial_update = partial_update.map(PartialUpdate::into_write);
        // A table that takes partial updates has no computed columns.
        let takes_partial_update = partial_update.is_some();
        let only_fields = match &partial_update {
            Some(PartialUpdateWrite::ColumnGroup { fields }) => Some(fields.as_slice()),
            _ => None,
        };
        let (mutation_expr, computed_expr, mutation_kind) =
            if let Some(update_list) = &mutation.matched_evaluators[0].update {
                let mutation_expr = mutation_update_expr(
                    self.ctx.clone(),
                    mutation,
                    update_list,
                    table.schema_with_stream().into(),
                    mutation_input_schema.clone(),
                    mutation.predicate_column_index,
                )?;

                build_field_id_to_schema_index(
                    mutation,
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
                        table,
                        mutation,
                        mutation_input_schema.as_ref(),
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

        let table_info = table.get_table_info().clone();
        let plan = PhysicalPlan::new(ColumnMutation {
            input: plan,
            meta: PhysicalPlanMeta::new("ColumnMutation"),
            table_info: mutation_build_info.table_info.clone(),
            mutation_expr,
            computed_expr,
            mutation_kind,
            field_id_to_schema_index,
            input_num_columns: mutation_input_schema.fields().len(),
            has_filter_column: mutation.predicate_column_index.is_some(),
            table_meta_timestamps: mutation_build_info.table_meta_timestamps,
            udf_col_num,
            partial_update,
        });

        Ok(wrap_mutation_commit(
            plan,
            mutation.distributed,
            table_info,
            mutation_build_info,
            CommitType::Mutation {
                kind: mutation_kind,
                merge_meta: false,
            },
            false,
            mutation.expected_ttl.clone(),
        ))
    }
}

fn mutation_update_expr(
    ctx: Arc<dyn TableContext>,
    mutation: &databend_common_sql::plans::Mutation,
    update_list: &HashMap<FieldIndex, ScalarExpr>,
    schema: DataSchema,
    input_schema: Arc<DataSchema>,
    predicate_column_index: Option<Symbol>,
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

            let right = mutation
                .target_column_binding(field.name())
                .map(|binding| {
                    ScalarExpr::BoundColumnRef(BoundColumnRef {
                        span: None,
                        column: binding.clone(),
                    })
                })
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Can not find column {} in table {}",
                        field.name(),
                        mutation.table_name
                    ))
                })?;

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

fn generate_stored_computed_list(
    ctx: Arc<dyn TableContext>,
    table: &dyn Table,
    mutation: &databend_common_sql::plans::Mutation,
    input_schema: &DataSchema,
    update_list: &HashMap<FieldIndex, ScalarExpr>,
) -> Result<Vec<(FieldIndex, RemoteExpr)>> {
    let table_schema = table.schema();
    let func_ctx = ctx.get_function_context()?;
    let mut remote_exprs = Vec::new();
    for (field_idx, expr) in stored_computed_fields(ctx, table)? {
        if !expr
            .column_refs()
            .keys()
            .any(|dep| update_list.contains_key(dep))
        {
            continue;
        }
        let expr = expr.project_column_ref(|dep| {
            let col_name = table_schema.field(*dep).name();
            let column_index = mutation
                .target_column_binding(col_name)
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Can not find column {} in table {}",
                        col_name, mutation.table_name
                    ))
                })?
                .index;
            input_schema.index_of(&column_index.to_string())
        })?;
        let (expr, _) = ConstantFolder::fold(Cow::Owned(expr), &func_ctx, &BUILTIN_FUNCTIONS);
        remote_exprs.push((field_idx, expr.as_remote_expr()));
    }
    Ok(remote_exprs)
}

fn build_field_id_to_schema_index(
    mutation: &databend_common_sql::plans::Mutation,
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
        if let Some(binding) = mutation.target_column_binding(field.name()) {
            let schema_index = mutation_input_schema
                .index_of(&binding.index.to_string())
                .unwrap();
            field_id_to_schema_index.insert(field_id, schema_index);
        }
    }
}
