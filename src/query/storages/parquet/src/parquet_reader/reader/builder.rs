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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::ParquetReadOptions;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::TopK;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataSchema;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_storage::OperatorRegistry;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::ProjectionMask;
use parquet::schema::types::SchemaDescPtr;

use super::RowGroupReader;
use super::deletes::DeleteCache;
use crate::ParquetPruner;
use crate::ParquetSourceType;
use crate::parquet_reader::NoPretchPolicyBuilder;
use crate::parquet_reader::ParquetWholeFileReader;
use crate::parquet_reader::PredicateAndTopkPolicyBuilder;
use crate::parquet_reader::TopkOnlyPolicyBuilder;
use crate::parquet_reader::policy::POLICY_NO_PREFETCH;
use crate::parquet_reader::policy::POLICY_PREDICATE_AND_TOPK;
use crate::parquet_reader::policy::POLICY_PREDICATE_ONLY;
use crate::parquet_reader::policy::POLICY_TOPK_ONLY;
use crate::parquet_reader::policy::ReadPolicyBuilder;
use crate::parquet_reader::policy::default_policy_builders;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::predicate::build_predicate_with_virtual_columns;
use crate::parquet_reader::topk::BuiltTopK;
use crate::parquet_reader::topk::build_topk;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::compute_output_read_plan_with_virtual_columns;
use crate::read_schema::ParquetReadSchema;
use crate::read_schema::ParquetSchemaResolver;
use crate::read_schema::project_schema;
use crate::variant::shredding::project_variant_virtual_leaves;

pub struct ParquetReaderBuilder<'a> {
    ctx: Arc<dyn TableContext>,
    op_registry: Arc<dyn OperatorRegistry>,
    table_schema: TableSchemaRef,
    schema_desc: SchemaDescPtr,
    schema_desc_from: Option<String>,
    schema_desc_from_arrow_fallback: bool,
    arrow_schema: Option<arrow_schema::Schema>,
    schema_resolver: Option<Arc<dyn ParquetSchemaResolver>>,
    read_schema: Option<Arc<ParquetReadSchema>>,

    push_downs: Option<&'a PushDownInfo>,
    delete_files: Option<Vec<String>>,
    delete_cache: Option<Arc<DeleteCache>>,
    options: ParquetReadOptions,
    // only for full file reader
    pruner: Option<ParquetPruner>,
    topk: Option<&'a TopK>,

    // Can be reused to build multiple readers.
    built_predicate: Option<(Arc<ParquetPredicate>, Vec<usize>)>,
    built_topk: Option<BuiltTopK>,
    #[allow(clippy::type_complexity)]
    built_output: Option<(
        ProjectionMask,             // The output projection mask.
        Vec<usize>,                 // The column leaves of the projection mask.
        TableSchemaRef,             // The output table schema.
        Arc<Option<BatchReadPlan>>, // Cached output conversion.
    )>,
}

impl<'a> ParquetReaderBuilder<'a> {
    fn validate_schema_source(&self, source_type: ParquetSourceType) -> Result<()> {
        if source_type == ParquetSourceType::StageTable && self.schema_desc_from.is_none() {
            return Err(ErrorCode::Internal(
                "Parquet StageTable reader requires the source of its inferred schema",
            ));
        }
        Ok(())
    }

    pub fn create(
        ctx: Arc<dyn TableContext>,
        op_registry: Arc<dyn OperatorRegistry>,
        table_schema: TableSchemaRef,
        arrow_schema: arrow_schema::Schema,
    ) -> Result<ParquetReaderBuilder<'a>> {
        let parquet_schema_desc = ArrowSchemaConverter::new().convert(&arrow_schema)?;
        let schema_desc = Arc::new(parquet_schema_desc);

        Ok(Self::create_with_parquet_schema(
            ctx,
            op_registry,
            table_schema,
            schema_desc,
            Some(arrow_schema),
            None,
            false,
        ))
    }

    pub fn create_with_parquet_schema(
        ctx: Arc<dyn TableContext>,
        op_registry: Arc<dyn OperatorRegistry>,
        table_schema: TableSchemaRef,
        schema_desc: SchemaDescPtr,
        arrow_schema: Option<arrow_schema::Schema>,
        schema_desc_from: Option<String>,
        schema_desc_from_arrow_fallback: bool,
    ) -> ParquetReaderBuilder<'a> {
        ParquetReaderBuilder {
            ctx,
            op_registry,
            table_schema,
            schema_desc,
            arrow_schema,
            schema_resolver: None,
            read_schema: None,
            schema_desc_from,
            schema_desc_from_arrow_fallback,
            push_downs: None,
            delete_files: None,
            delete_cache: None,
            options: Default::default(),
            pruner: None,
            topk: None,
            built_predicate: None,
            built_topk: None,
            built_output: None,
        }
    }

    pub fn with_schema_resolver(mut self, resolver: Arc<dyn ParquetSchemaResolver>) -> Self {
        self.read_schema = Some(resolver.read_schema());
        self.schema_resolver = Some(resolver);
        self
    }

    pub fn with_file_non_null_fill_ids(mut self, ids: &[i32]) -> Self {
        if !ids.is_empty()
            && let Some(read_schema) = self.read_schema.as_ref()
        {
            self.read_schema = Some(read_schema.with_extra_non_null_fill_ids(ids));
        }
        self
    }

    pub fn with_push_downs(mut self, push_downs: Option<&'a PushDownInfo>) -> Self {
        self.push_downs = push_downs;
        self
    }

    pub fn with_delete_files(mut self, delete_files: Option<Vec<String>>) -> Self {
        self.delete_files = delete_files;
        self
    }

    pub(crate) fn with_delete_cache(mut self, delete_cache: Arc<DeleteCache>) -> Self {
        self.delete_cache = Some(delete_cache);
        self
    }

    pub fn with_options(mut self, options: ParquetReadOptions) -> Self {
        self.options = options;
        self
    }

    pub fn with_pruner(mut self, pruner: Option<ParquetPruner>) -> Self {
        self.pruner = pruner;
        self
    }

    pub fn with_topk(mut self, topk: Option<&'a TopK>) -> Self {
        self.topk = topk;
        self
    }

    fn base_output_projection(&self) -> Projection {
        if let Some(prewhere) = self.push_downs.and_then(|p| p.prewhere.as_ref()) {
            return prewhere.output_columns.clone();
        }
        if let Some(out_cols) = self.push_downs.and_then(|p| p.output_columns.as_ref()) {
            return out_cols.clone();
        }
        let proj = PushDownInfo::projection_of_push_downs(&self.table_schema, self.push_downs);
        if let Some(vc) = self.push_downs.and_then(|p| p.virtual_column.as_ref())
            && !vc.ignorable_source_column_ids.is_empty()
        {
            return filter_projection_by_column_ids(
                &proj,
                &self.table_schema,
                &vc.ignorable_source_column_ids,
            );
        }
        proj
    }

    fn split_prewhere_projections(
        &self,
        prewhere: &PrewhereInfo,
    ) -> (
        Projection,
        Vec<VirtualColumnField>,
        Projection,
        Vec<VirtualColumnField>,
    ) {
        let Some(vc_info) = self.push_downs.and_then(|p| p.virtual_column.as_ref()) else {
            return (
                prewhere.prewhere_columns.clone(),
                Vec::new(),
                prewhere.remain_columns.clone(),
                Vec::new(),
            );
        };
        let prewhere_vc_ids: HashSet<u32> = prewhere
            .virtual_column_ids
            .iter()
            .flatten()
            .copied()
            .collect();
        let mut prewhere_vc = Vec::new();
        let mut remain_vc = Vec::new();
        for f in &vc_info.virtual_column_fields {
            if prewhere_vc_ids.contains(&f.query_column_id) {
                prewhere_vc.push(f.clone());
            } else {
                remain_vc.push(f.clone());
            }
        }

        let base_output_schema = prewhere.output_columns.project_schema(&self.table_schema);
        // Strip synthetic `add_virtual_source_column` base columns out of `remain_columns`.
        let base_remain =
            filter_projection_by_pred(&prewhere.remain_columns, &self.table_schema, |f| {
                base_output_schema.has_field(f.name())
                    && !vc_info.ignorable_source_column_ids.contains(&f.column_id())
            });
        let base_remain_schema = base_remain.project_schema(&self.table_schema);

        let filter_refs = prewhere.filter.as_expr(&BUILTIN_FUNCTIONS).column_refs();
        let base_prewhere =
            filter_projection_by_pred(&prewhere.prewhere_columns, &self.table_schema, |f| {
                if !vc_info.source_column_ids.contains(&f.column_id()) {
                    return true;
                }
                filter_refs.contains_key(f.name())
                    || (base_output_schema.has_field(f.name())
                        && !base_remain_schema.has_field(f.name()))
            });

        (base_prewhere, prewhere_vc, base_remain, remain_vc)
    }

    fn build_predicate(&mut self) -> Result<()> {
        if self.built_predicate.is_some() {
            return Ok(());
        }
        let func_ctx = self.ctx.get_function_context()?;
        self.built_predicate = PushDownInfo::prewhere_of_push_downs(self.push_downs)
            .map(|prewhere| {
                let (base_prewhere, prewhere_vc, _, _) = self.split_prewhere_projections(&prewhere);
                build_predicate_with_virtual_columns(
                    func_ctx,
                    &prewhere,
                    &base_prewhere,
                    &prewhere_vc,
                    &self.table_schema,
                    &self.schema_desc,
                    self.arrow_schema.as_ref(),
                    self.read_schema.as_deref(),
                )
            })
            .transpose()?;
        Ok(())
    }

    fn build_topk(&mut self) -> Result<()> {
        if self.built_topk.is_some() {
            return Ok(());
        }
        self.built_topk = self
            .topk
            .map(|topk| {
                build_topk(
                    topk,
                    &self.schema_desc,
                    self.arrow_schema.as_ref(),
                    self.read_schema.as_deref(),
                )
            })
            .transpose()?;
        Ok(())
    }

    pub(crate) fn build_output(&mut self) -> Result<()> {
        if self.built_output.is_some() {
            return Ok(());
        }

        let output_projection = self.base_output_projection();
        let inner_projection = matches!(
            PushDownInfo::projection_of_push_downs(&self.table_schema, self.push_downs),
            Projection::InnerColumns(_)
        );

        let (_, mut output_leaves) = project_schema(
            &output_projection,
            &self.table_schema,
            &self.schema_desc,
            self.read_schema.as_deref(),
        )?;
        let virtual_fields: &[VirtualColumnField] = self
            .push_downs
            .and_then(|p| p.virtual_column.as_ref())
            .map(|vc| vc.virtual_column_fields.as_slice())
            .unwrap_or(&[]);
        if !virtual_fields.is_empty()
            && let Some(rs) = self.read_schema.as_deref()
        {
            output_leaves.extend(project_variant_virtual_leaves(
                rs,
                virtual_fields,
                &self.schema_desc,
            )?);
            output_leaves.sort_unstable();
            output_leaves.dedup();
        }
        let projection = ProjectionMask::leaves(&self.schema_desc, output_leaves.iter().copied());

        let base_output_schema = output_projection.project_schema(&self.table_schema);
        let mut full_output_schema = base_output_schema.clone();
        for vc in virtual_fields {
            full_output_schema.add_internal_field(
                &vc.name,
                *vc.data_type.clone(),
                vc.query_column_id,
            );
        }
        let func_ctx = self.ctx.get_function_context()?;
        let output_read_plan = Arc::new(compute_output_read_plan_with_virtual_columns(
            &self.schema_desc,
            &projection,
            &base_output_schema,
            virtual_fields,
            func_ctx,
            inner_projection,
            self.read_schema.as_deref(),
            self.arrow_schema.as_ref(),
        )?);

        self.built_output = Some((
            projection,
            output_leaves,
            Arc::new(full_output_schema),
            output_read_plan,
        ));

        Ok(())
    }

    pub fn build_full_reader(
        &mut self,
        source_type: ParquetSourceType,
        need_file_row_number: bool,
    ) -> Result<ParquetWholeFileReader> {
        let batch_size = self.ctx.get_settings().get_parquet_max_block_size()? as usize;
        self.build_full_reader_with_batch_size(source_type, need_file_row_number, batch_size)
    }

    pub fn build_full_reader_with_batch_size(
        &mut self,
        source_type: ParquetSourceType,
        need_file_row_number: bool,
        batch_size: usize,
    ) -> Result<ParquetWholeFileReader> {
        self.validate_schema_source(source_type)?;
        if !need_file_row_number {
            self.build_predicate()?;
        }
        self.build_output()?;

        let predicate = self.built_predicate.as_ref().map(|(pred, _)| pred.clone());
        let (projection, read_plan) = self
            .built_output
            .as_ref()
            .map(|(proj, _, _, paths)| (proj.clone(), paths.clone()))
            .unwrap();

        let (_, _, output_schema, _) = self.built_output.as_ref().unwrap();
        Ok(ParquetWholeFileReader {
            op_registry: self.op_registry.clone(),
            expect_file_schema: self.schema_desc_from.as_ref().map(|p| {
                (
                    self.schema_desc.clone(),
                    p.clone(),
                    self.schema_desc_from_arrow_fallback,
                )
            }),
            output_schema: output_schema.clone(),
            predicate,
            projection,
            read_plan,
            pruner: self.pruner.clone(),
            need_page_index: self.options.prune_pages(),
            batch_size,
        })
    }

    pub fn build_row_group_reader(
        &mut self,
        source_type: ParquetSourceType,
        need_file_row_number: bool,
    ) -> Result<RowGroupReader> {
        self.validate_schema_source(source_type)?;
        let batch_size = self.ctx.get_settings().get_max_block_size()? as usize;

        if !need_file_row_number {
            self.build_predicate()?;
            self.build_topk()?;
        }
        self.build_output()?;

        let mut policy_builders = default_policy_builders();
        let default_policy = match (self.built_predicate.as_ref(), self.built_topk.as_ref()) {
            (Some(_), Some(_)) => {
                policy_builders[POLICY_PREDICATE_AND_TOPK as usize] =
                    self.create_predicate_and_topk_policy_builder()?;
                // Predicate may be omitted.
                policy_builders[POLICY_TOPK_ONLY as usize] =
                    self.create_only_topk_policy_builder()?;
                POLICY_PREDICATE_AND_TOPK
            }
            (Some(_), None) => {
                policy_builders[POLICY_PREDICATE_ONLY as usize] =
                    self.create_predicate_and_topk_policy_builder()?;
                // Predicate may be omitted.
                policy_builders[POLICY_NO_PREFETCH as usize] =
                    self.create_no_prefetch_policy_builder()?;
                POLICY_PREDICATE_ONLY
            }
            (None, Some(_)) => {
                policy_builders[POLICY_TOPK_ONLY as usize] =
                    self.create_only_topk_policy_builder()?;
                POLICY_TOPK_ONLY
            }
            (None, None) => {
                policy_builders[POLICY_NO_PREFETCH as usize] =
                    self.create_no_prefetch_policy_builder()?;
                POLICY_NO_PREFETCH
            }
        };

        let (_, output_leaves, _, _) = self.built_output.as_ref().unwrap();
        let mut read_leaves = output_leaves.clone();
        read_leaves.extend(self.built_predicate.iter().flat_map(|(_, leaves)| leaves));
        read_leaves.extend(self.built_topk.iter().filter_map(|topk| topk.leaf_id));
        read_leaves.sort_unstable();
        read_leaves.dedup();
        let all_read_projection =
            ProjectionMask::leaves(&self.schema_desc, read_leaves.iter().copied());

        Ok(RowGroupReader {
            read_leaves,
            all_read_projection,
            filter_rgs_evaluated: std::sync::atomic::AtomicUsize::new(0),
            filter_rgs_skipped: std::sync::atomic::AtomicUsize::new(0),
            ctx: self.ctx.clone(),
            op_registry: self.op_registry.clone(),
            batch_size,
            schema_desc: self.schema_desc.clone(),
            schema_desc_from: self.schema_desc_from.clone(),
            schema_desc_from_arrow_fallback: self.schema_desc_from_arrow_fallback,
            arrow_schema: self.arrow_schema.clone(),
            schema_resolver: self.schema_resolver.clone(),
            policy_builders,
            default_policy,
            table_schema: self.table_schema.clone(),
            delete_cache: self
                .delete_cache
                .clone()
                .unwrap_or_else(|| DeleteCache::global().clone()),
        })
    }

    pub fn create_no_prefetch_policy_builder(&self) -> Result<Box<dyn ReadPolicyBuilder>> {
        let (projection, _, schema, output_read_plan) = self.built_output.as_ref().unwrap();
        let data_schema = DataSchema::from(schema);
        NoPretchPolicyBuilder::create(
            &self.schema_desc,
            self.arrow_schema.as_ref(),
            data_schema,
            projection.clone(),
            output_read_plan.clone(),
        )
    }

    fn create_only_topk_policy_builder(&self) -> Result<Box<dyn ReadPolicyBuilder>> {
        let (_, output_leaves, output_schema, _) = self.built_output.as_ref().unwrap();
        let base_output_schema = self
            .base_output_projection()
            .project_schema(&self.table_schema);
        let virtual_fields: &[VirtualColumnField] = self
            .push_downs
            .and_then(|p| p.virtual_column.as_ref())
            .map(|vc| vc.virtual_column_fields.as_slice())
            .unwrap_or(&[]);
        TopkOnlyPolicyBuilder::create(
            &self.schema_desc,
            self.arrow_schema.as_ref(),
            self.built_topk.as_ref().unwrap(),
            &base_output_schema,
            virtual_fields,
            self.ctx.get_function_context()?,
            output_schema,
            output_leaves,
            matches!(
                PushDownInfo::projection_of_push_downs(&self.table_schema, self.push_downs),
                Projection::InnerColumns(_)
            ),
            self.read_schema.as_deref(),
        )
    }

    fn create_predicate_and_topk_policy_builder(&self) -> Result<Box<dyn ReadPolicyBuilder>> {
        let (_, output_leaves, output_schema, _) = self.built_output.as_ref().unwrap();
        let predicate = self.built_predicate.as_ref().unwrap();
        let topk = self.built_topk.as_ref();
        let prewhere = self
            .push_downs
            .as_ref()
            .and_then(|p| p.prewhere.as_ref())
            .unwrap();
        let (_, _, base_remain_projection, remain_vc) = self.split_prewhere_projections(prewhere);
        let remain_schema = base_remain_projection.project_schema(&self.table_schema);

        let has_virtual_columns = self
            .push_downs
            .and_then(|p| p.virtual_column.as_ref())
            .is_some_and(|vc| !vc.virtual_column_fields.is_empty());
        let explicit_remain_leaves = if has_virtual_columns {
            let base_remain_without_topk = match topk {
                Some(t) => {
                    filter_projection_by_pred(&base_remain_projection, &self.table_schema, |f| {
                        f.name() != t.field.name()
                    })
                }
                None => base_remain_projection,
            };
            let (_, mut leaves) = project_schema(
                &base_remain_without_topk,
                &self.table_schema,
                &self.schema_desc,
                self.read_schema.as_deref(),
            )?;
            if !remain_vc.is_empty()
                && let Some(rs) = self.read_schema.as_deref()
            {
                leaves.extend(project_variant_virtual_leaves(
                    rs,
                    &remain_vc,
                    &self.schema_desc,
                )?);
                leaves.sort_unstable();
                leaves.dedup();
            }
            Some(leaves)
        } else {
            None
        };

        PredicateAndTopkPolicyBuilder::create(
            &self.schema_desc,
            self.arrow_schema.as_ref(),
            predicate,
            topk,
            output_leaves,
            explicit_remain_leaves,
            &remain_schema,
            &remain_vc,
            self.ctx.get_function_context()?,
            output_schema,
            self.read_schema.as_deref(),
        )
    }
}

fn filter_projection_by_column_ids(
    proj: &Projection,
    table_schema: &TableSchema,
    drop_ids: &HashSet<ColumnId>,
) -> Projection {
    filter_projection_by_pred(proj, table_schema, |f| !drop_ids.contains(&f.column_id()))
}

fn filter_projection_by_pred(
    proj: &Projection,
    table_schema: &TableSchema,
    mut keep: impl FnMut(&databend_common_expression::TableField) -> bool,
) -> Projection {
    match proj {
        Projection::Columns(indices) => Projection::Columns(
            indices
                .iter()
                .copied()
                .filter(|&idx| keep(table_schema.field(idx)))
                .collect(),
        ),
        Projection::InnerColumns(path_map) => Projection::InnerColumns(
            path_map
                .iter()
                .filter(|(_, path)| {
                    path.first()
                        .is_some_and(|&idx| keep(table_schema.field(idx)))
                })
                .map(|(k, v)| (*k, v.clone()))
                .collect(),
        ),
    }
}
