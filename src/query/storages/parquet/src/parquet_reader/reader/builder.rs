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

use databend_common_catalog::plan::ParquetReadOptions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::TopK;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::TableSchemaRef;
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
use crate::parquet_reader::predicate::build_predicate;
use crate::parquet_reader::topk::BuiltTopK;
use crate::parquet_reader::topk::build_topk;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::compute_output_read_plan;
use crate::read_schema::ParquetReadSchema;
use crate::read_schema::ParquetSchemaResolver;
use crate::read_schema::project_schema;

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

    fn build_predicate(&mut self) -> Result<()> {
        if self.built_predicate.is_some() {
            return Ok(());
        }
        self.built_predicate = PushDownInfo::prewhere_of_push_downs(self.push_downs)
            .map(|prewhere| {
                build_predicate(
                    self.ctx.get_function_context()?,
                    &prewhere,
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

        let mut output_projection =
            PushDownInfo::projection_of_push_downs(&self.table_schema, self.push_downs);
        let inner_projection = matches!(output_projection, Projection::InnerColumns(_));

        if let Some(prewhere) = self.push_downs.as_ref().and_then(|p| p.prewhere.as_ref()) {
            output_projection = prewhere.output_columns.clone();
            debug_assert_eq!(
                inner_projection,
                matches!(output_projection, Projection::InnerColumns(_))
            );
        }

        // Build the projection and cache a converter for the exact output schema.
        // The number of columns in `output_projection` may be less than the number of actual read columns.
        let (projection, output_leaves) = project_schema(
            &output_projection,
            &self.table_schema,
            &self.schema_desc,
            self.read_schema.as_deref(),
        )?;
        let output_table_schema = output_projection.project_schema(&self.table_schema);
        let output_read_plan = Arc::new(compute_output_read_plan(
            &self.schema_desc,
            &projection,
            &output_table_schema,
            inner_projection,
            self.read_schema.as_deref(),
            self.arrow_schema.as_ref(),
        )?);

        self.built_output = Some((
            projection,
            output_leaves,
            Arc::new(output_table_schema),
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
            delete_cache: self.delete_cache.clone().unwrap_or_default(),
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
        TopkOnlyPolicyBuilder::create(
            &self.schema_desc,
            self.arrow_schema.as_ref(),
            self.built_topk.as_ref().unwrap(),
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
        let remain_projection = self
            .push_downs
            .as_ref()
            .and_then(|p| p.prewhere.as_ref())
            .map(|p| &p.remain_columns)
            .unwrap();

        let remain_schema = remain_projection.project_schema(&self.table_schema);

        PredicateAndTopkPolicyBuilder::create(
            &self.schema_desc,
            self.arrow_schema.as_ref(),
            predicate,
            topk,
            output_leaves,
            &remain_schema,
            output_schema,
            self.read_schema.as_deref(),
        )
    }
}
