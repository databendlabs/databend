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

use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnRef;
use databend_common_expression::ComputedExpr;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Expr;
use databend_common_expression::ExprVisitor;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::visit_expr;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::sources::OneBlockSource;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_sql::BaseTableColumn;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::IndexType;
use databend_common_sql::ScalarExpr;
use databend_common_sql::StreamContext;
use databend_common_sql::binder::MutationType;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_storages_fuse::FuseLazyPartInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::SegmentLocation;
use databend_common_storages_fuse::operations::CommitMeta;
use databend_common_storages_fuse::operations::ConflictResolveContext;
use databend_common_storages_fuse::operations::MutationAction;
use databend_common_storages_fuse::operations::MutationBlockPruningContext;

use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::format::MutationSourceFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::physical_plans::physical_table_scan::base_table_field_index;
use crate::physical_plans::physical_table_scan::check_base_table_field;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextSettings;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct MutationSource {
    pub meta: PhysicalPlanMeta,
    pub table_index: IndexType,
    pub table_info: TableInfo,
    pub filters: Option<Filters>,
    pub display_filters: Option<Filters>,
    #[serde(default)]
    pub has_hidden_secure_filters: bool,
    pub output_schema: DataSchemaRef,
    pub input_type: MutationType,
    /// The filter that the source evaluates on the columns it reads. `filters` refers to the
    /// fields of tuples by name, as pruning does; this one takes them from the whole columns.
    pub source_filter: Option<RemoteExpr<String>>,
    /// The columns of the filters, as fields of the table.
    pub read_partition_fields: Vec<FieldIndex>,
    /// The fields of `schema_with_stream()` a partial UPDATE reads, sorted. `None` reads every
    /// column.
    #[serde(default)]
    pub read_columns: Option<Vec<FieldIndex>>,
    pub truncate_table: bool,

    pub partitions: Partitions,
    pub statistics: PartStatistics,
}

#[typetag::serde]
impl IPhysicalPlan for MutationSource {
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
        Ok(self.output_schema.clone())
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(MutationSourceFormatter::create(self))
    }

    fn try_find_mutation_source(&self) -> Option<MutationSource> {
        Some(self.clone())
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(MutationSource {
            meta: self.meta.clone(),
            table_index: self.table_index,
            table_info: self.table_info.clone(),
            filters: self.filters.clone(),
            display_filters: self.display_filters.clone(),
            has_hidden_secure_filters: self.has_hidden_secure_filters,
            output_schema: self.output_schema.clone(),
            input_type: self.input_type.clone(),
            source_filter: self.source_filter.clone(),
            read_partition_fields: self.read_partition_fields.clone(),
            read_columns: self.read_columns.clone(),
            truncate_table: self.truncate_table,
            partitions: self.partitions.clone(),
            statistics: self.statistics.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;

        let table = FuseTable::try_from_table(table.as_ref())?.clone();
        let is_delete = self.input_type == MutationType::Delete;
        if self.truncate_table {
            // There is no filter and the mutation type is delete,
            // we can truncate the table directly.
            debug_assert!(self.partitions.is_empty() && is_delete);
            return builder.main_pipeline.add_source(
                |output| {
                    let meta = CommitMeta {
                        conflict_resolve_context: ConflictResolveContext::None,
                        new_segment_locs: vec![],
                        table_id: table.get_id(),
                        logical_updated_rows: 0,
                        logical_deleted_rows: 0,
                        hll: HashMap::new(),
                        top_n: HashMap::new(),
                    };
                    let block = DataBlock::empty_with_meta(Box::new(meta));
                    OneBlockSource::create(output, block)
                },
                1,
            );
        }

        let read_partition_columns = self.read_partition_fields.clone();

        let is_lazy = self.partitions.partitions_type() == PartInfoType::LazyLevel && is_delete;
        let partition_receiver = if is_lazy {
            let mut segment_locations = Vec::with_capacity(self.partitions.partitions.len());
            for part in &self.partitions.partitions {
                // Safe to downcast because we know the partition is lazy
                let part = FuseLazyPartInfo::from_part(part)?;
                segment_locations.push(SegmentLocation {
                    segment_idx: part.segment_index,
                    location: part.segment_location.clone(),
                    snapshot_loc: None,
                });
            }
            let projection = Projection::Columns(read_partition_columns);
            if builder.ctx.get_settings().get_enable_prune_pipeline()? {
                // Prune the segments while the query is running and stream the deletion tasks.
                let (prune_pipeline, partition_receiver) = table.build_mutation_prune_pipeline(
                    builder.ctx.clone(),
                    self.filters.clone(),
                    projection,
                    segment_locations,
                )?;
                builder.pipelines.push(prune_pipeline);
                Some(partition_receiver)
            } else {
                // Preserve the legacy initialization-time pruning when the pipeline is disabled.
                let ctx = builder.ctx.clone();
                let table = table.clone();
                let filters = self.filters.clone();
                let prune_ctx = MutationBlockPruningContext {
                    segment_locations,
                    block_count: None,
                };
                Runtime::with_worker_threads(2, Some("do_mutation_block_pruning".to_string()))?
                    .block_on(async move {
                        let (_, partitions) = table
                            .do_mutation_block_pruning(
                                ctx.clone(),
                                filters,
                                projection,
                                prune_ctx,
                                true,
                            )
                            .await?;
                        ctx.set_partitions(partitions)
                    })?;
                None
            }
        } else {
            builder.ctx.set_partitions(self.partitions.clone())?;
            None
        };

        let filter = self.source_filter.clone();
        let mutation_action = if is_delete {
            MutationAction::Deletion
        } else {
            MutationAction::Update
        };
        let col_indices = self.read_partition_fields.clone();
        let update_mutation_with_filter =
            self.input_type == MutationType::Update && filter.is_some();
        table.add_mutation_source(
            builder.ctx.clone(),
            filter,
            col_indices,
            self.read_columns.clone(),
            &mut builder.main_pipeline,
            mutation_action,
            partition_receiver,
        )?;

        if table.change_tracking_enabled() {
            let func_ctx = builder.ctx.get_function_context()?;
            let table_version = table.get_table_info().ident.seq;
            let stream_ctx = match &self.read_columns {
                Some(read_columns) => StreamContext::try_create_with_input_schema(
                    func_ctx,
                    &table.schema_with_stream()?.project(read_columns),
                    table_version,
                    is_delete,
                    update_mutation_with_filter,
                )?,
                None => StreamContext::try_create(
                    func_ctx,
                    table.schema_with_stream()?,
                    table_version,
                    is_delete,
                    update_mutation_with_filter,
                )?,
            };
            builder
                .main_pipeline
                .add_transformer(|| TransformAddStreamColumns::new(stream_ctx.clone()));
        }

        Ok(())
    }
}

impl PhysicalPlanBuilder {
    pub async fn build_mutation_source(
        &mut self,
        mutation_source: &databend_common_sql::plans::MutationSource,
        required: ColumnSet,
    ) -> Result<PhysicalPlan> {
        let all_predicates: Vec<ScalarExpr> = mutation_source
            .secure_predicates
            .iter()
            .chain(mutation_source.user_predicates.iter())
            .cloned()
            .collect();
        let filters = if !all_predicates.is_empty() {
            Some(create_push_down_filters(
                &self.ctx.get_function_context()?,
                &all_predicates,
            )?)
        } else {
            None
        };
        let display_filters = if !mutation_source.user_predicates.is_empty() {
            Some(create_push_down_filters(
                &self.ctx.get_function_context()?,
                &mutation_source.user_predicates,
            )?)
        } else {
            None
        };
        let mutation_info = self.mutation_build_info.as_ref().unwrap();

        // A partial UPDATE reads only the columns it reads or writes.
        let partial_update = mutation_info.partial_update;
        let metadata = self.metadata.read();
        // The symbols of the columns are not their positions in the table: the fields of a
        // tuple are columns too, and the source reads the tuple they belong to.
        let table_schema = metadata
            .table(mutation_source.table_index)
            .table()
            .schema_with_stream()?;
        let stored_fields = table_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| !matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))))
            .collect::<Vec<_>>();
        let mut read_partition_fields = BTreeSet::new();
        let mut tuple_fields = HashMap::new();
        for symbol in mutation_source.read_partition_columns.iter() {
            let field_index = match metadata.column(*symbol) {
                ColumnEntry::BaseTableColumn(BaseTableColumn {
                    column_name,
                    path_indices: Some(path),
                    ..
                }) => {
                    let (field_index, field) = stored_fields[path[0]];
                    tuple_fields.insert(column_name.clone(), TupleField {
                        column: field.name().clone(),
                        data_type: DataType::from(field.data_type()),
                        path: path[1..].to_vec(),
                    });
                    field_index
                }
                ColumnEntry::BaseTableColumn(column) => {
                    base_table_field_index(&table_schema, column)?
                }
                _ => symbol.as_field_index(),
            };
            read_partition_fields.insert(field_index);
        }
        let source_filter = if all_predicates.is_empty() {
            None
        } else {
            let predicates = all_predicates
                .iter()
                .map(|predicate| {
                    let expr = predicate
                        .as_expr()?
                        .project_column_ref(|col| Ok(col.column_name.clone()))?;
                    let rewritten = visit_expr(&expr, &mut TupleFieldRewriter {
                        fields: &tuple_fields,
                    })?;
                    Ok(rewritten.unwrap_or(expr))
                })
                .collect::<Result<Vec<_>>>()?;
            Some(combine_filters(&self.ctx.get_function_context()?, predicates)?.filter)
        };
        let mut fields = Vec::with_capacity(mutation_source.columns.len());
        let mut column_names = HashMap::with_capacity(mutation_source.columns.len());
        for column_index in mutation_source.columns.iter() {
            let column = metadata.column(*column_index);
            // The columns are resolved by name, so a name must not be taken by two columns, such
            // as a table column and a stream column.
            if let Some(previous) = column_names.insert(column.name(), *column_index) {
                if matches!(metadata.column(previous), ColumnEntry::BaseTableColumn(_))
                    || matches!(column, ColumnEntry::BaseTableColumn(_))
                {
                    return Err(ErrorCode::TableSchemaMismatch(format!(
                        "more than one column named {:?} in the mutation source of table {}",
                        column.name(),
                        metadata.table(mutation_source.table_index).name(),
                    )));
                }
            }
            // Ignore virtual computed columns.
            if let Ok(field_index) = mutation_source.schema.index_of(&column.name()) {
                if let ColumnEntry::BaseTableColumn(base_column) = column {
                    check_base_table_field(&mutation_source.schema, field_index, base_column)?;
                }
                // A partial UPDATE reads the columns it reads or writes, and the columns of the
                // filters, which for a field of a tuple is the whole tuple.
                if partial_update
                    && !required.contains(column_index)
                    && !read_partition_fields.contains(&field_index)
                {
                    continue;
                }
                fields.push((*column_index, field_index));
            }
        }
        fields.sort_by_key(|(_, field_index)| *field_index);
        // `mutation_source.schema` lacks only the virtual computed columns of
        // `schema_with_stream()`, which a table that takes partial updates does not have.
        let read_columns = partial_update.then(|| {
            fields
                .iter()
                .map(|(_, field_index)| *field_index)
                .collect::<Vec<_>>()
        });

        let mut fields = fields
            .into_iter()
            .map(|(index, field_index)| {
                let data_type =
                    DataType::from(mutation_source.schema.field(field_index).data_type());
                DataField::new(&index.to_string(), data_type)
            })
            .collect::<Vec<_>>();

        if let Some(predicate_index) = mutation_source.predicate_column_index {
            fields.push(DataField::new(
                &predicate_index.to_string(),
                DataType::Boolean,
            ));
        }
        let output_schema = DataSchemaRefExt::create(fields);

        let truncate_table =
            mutation_source.mutation_type == MutationType::Delete && filters.is_none();
        Ok(PhysicalPlan::new(MutationSource {
            table_index: mutation_source.table_index,
            output_schema,
            table_info: mutation_info.table_info.clone(),
            filters,
            display_filters,
            has_hidden_secure_filters: !mutation_source.secure_predicates.is_empty(),
            input_type: mutation_source.mutation_type.clone(),
            source_filter,
            read_partition_fields: read_partition_fields.into_iter().collect(),
            read_columns,
            truncate_table,
            meta: PhysicalPlanMeta::new("MutationSource"),
            partitions: mutation_info.partitions.clone(),
            statistics: mutation_info.statistics.clone(),
        }))
    }
}

/// create push down filters
pub fn create_push_down_filters(
    func_ctx: &FunctionContext,
    predicates: &[ScalarExpr],
) -> Result<Filters> {
    let predicates = predicates
        .iter()
        .map(|p| p.as_expr_with(&|col| col.column_name.clone()))
        .collect::<Result<Vec<_>>>()?;
    combine_filters(func_ctx, predicates)
}

/// A field of a tuple column, however deep: the column and the positions that lead to it.
struct TupleField {
    column: String,
    data_type: DataType,
    path: Vec<usize>,
}

/// Replaces the references to fields of tuples by the fields taken from the tuples.
struct TupleFieldRewriter<'a> {
    fields: &'a HashMap<String, TupleField>,
}

impl ExprVisitor<String> for TupleFieldRewriter<'_> {
    type Error = ErrorCode;

    fn enter_column_ref(&mut self, column: &ColumnRef<String>) -> Result<Option<Expr<String>>> {
        let Some(field) = self.fields.get(&column.id) else {
            return Ok(None);
        };
        let mut expr = Expr::ColumnRef(ColumnRef {
            span: column.span,
            id: field.column.clone(),
            data_type: field.data_type.clone(),
            display_name: field.column.clone(),
        });
        for position in &field.path {
            let position = Scalar::Number(NumberScalar::Int64(*position as i64 + 1));
            expr = local_fn!("get").check_with_span(column.span, &[position], vec![expr])?;
        }
        if expr.data_type() != &column.data_type {
            expr = check_cast(
                column.span,
                false,
                expr,
                &column.data_type,
                &BUILTIN_FUNCTIONS,
            )?;
        }
        Ok(Some(expr))
    }
}

fn combine_filters(func_ctx: &FunctionContext, predicates: Vec<Expr<String>>) -> Result<Filters> {
    let expr = predicates
        .into_iter()
        .try_reduce(|lhs, rhs| local_fn!("and_filters").call(vec![lhs, rhs]))?
        .unwrap();
    let expr = cast_expr_to_non_null_boolean(expr)?;
    let (filter, _) = ConstantFolder::fold(Cow::Owned(expr), func_ctx, &BUILTIN_FUNCTIONS);
    let filter = filter.into_owned();
    let remote_filter = filter.as_remote_expr();

    // prepare the inverse filter expression
    let remote_inverted_filter = local_fn!("not").call(vec![filter])?.as_remote_expr();

    Ok(Filters {
        filter: remote_filter,
        inverted_filter: remote_inverted_filter,
    })
}
