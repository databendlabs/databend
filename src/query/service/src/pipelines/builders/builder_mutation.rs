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

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::blocks::CastSchemaBranch;
use databend_common_pipeline_transforms::blocks::TransformBranchedCastSchema;
use databend_common_pipeline_transforms::blocks::build_cast_exprs;
use databend_common_pipeline_transforms::build_compact_block_pipeline;
use databend_common_pipeline_transforms::columns::TransformAddComputedColumns;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_sql::DefaultExprBinder;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::TransformSerializeBlock;
use databend_common_storages_fuse::operations::UnMatchedExprs;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::transforms::AsyncFunctionBranch;
use crate::pipelines::processors::transforms::ReadFileContext;
use crate::pipelines::processors::transforms::TransformAsyncFunction;
use crate::pipelines::processors::transforms::TransformBranchedAsyncFunction;
use crate::pipelines::processors::transforms::TransformResortAddOnWithoutSourceSchema;
use crate::pipelines::processors::transforms::build_expression_transform;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

impl PipelineBuilder {
    /// Writes the rows that a MERGE INTO inserts, and on the copy-on-write path the rows it
    /// updates, from the outputs `outputs` of the main pipeline; the other outputs pass through.
    ///
    /// The rows of a NOT MATCHED clause carry the clause's `SourceSchemaIndex` and get the
    /// default values of the columns the clause does not insert. Then every row gets its stored
    /// computed columns and is written as a plain INSERT writes, over the stored columns.
    pub(crate) fn build_mutation_append(
        &mut self,
        tbl: &Arc<dyn Table>,
        outputs: Range<usize>,
        unmatched: &UnMatchedExprs,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        let ctx = self.ctx.clone();
        let table = FuseTable::try_from_table(tbl.as_ref())?;
        self.main_pipeline.build_on_outputs(outputs, |pipeline| {
            let width = pipeline.output_len();
            fill_mutation_append_columns(ctx.clone(), pipeline, tbl, unmatched)?;

            let stored_schema: DataSchemaRef = Arc::new(DataSchema::from(
                &table.schema_with_stream().remove_virtual_computed_fields(),
            ));
            Self::build_table_write_layout_with_schema(
                ctx.clone(),
                pipeline,
                table,
                stored_schema.as_ref().clone(),
            )?;
            pipeline.try_resize(width)?;
            // Avoid writing many small blocks, which is slow on object storage.
            let block_thresholds = table.get_block_thresholds();
            build_compact_block_pipeline(pipeline, block_thresholds)?;
            let cluster_stats_gen = table.cluster_gen_for_append(
                ctx.clone(),
                pipeline,
                block_thresholds,
                Some(stored_schema),
            )?;
            pipeline.add_transform(|input, output| {
                TransformSerializeBlock::try_create(
                    ctx.clone(),
                    input,
                    output,
                    table,
                    cluster_stats_gen.clone(),
                    MutationKind::MergeInto,
                    table_meta_timestamps,
                )?
                .into_processor()
            })
        })
    }
}

/// Fills the default and stored computed columns of the rows of `pipeline`, see
/// [`TransformResortAddOnWithoutSourceSchema`].
fn fill_mutation_append_columns(
    ctx: Arc<QueryContext>,
    pipeline: &mut Pipeline,
    tbl: &Arc<dyn Table>,
    unmatched: &UnMatchedExprs,
) -> Result<()> {
    let table = FuseTable::try_from_table(tbl.as_ref())?;
    let default_schema: DataSchemaRef =
        Arc::new((&table.schema_with_stream().remove_computed_fields()).into());

    let mut expression_transforms = Vec::with_capacity(unmatched.len());
    let mut data_schemas = HashMap::with_capacity(unmatched.len());
    let mut trigger_non_null_errors = Vec::with_capacity(unmatched.len());
    let mut async_function_branches = HashMap::with_capacity(unmatched.len());
    let mut cast_schema_branches = HashMap::with_capacity(unmatched.len());
    for (idx, (source_schema, _, _)) in unmatched.iter().enumerate() {
        let mut input_schema = source_schema.clone();
        let mut default_expr_binder = DefaultExprBinder::try_new(ctx.clone())?;
        if let Some((async_funcs, new_default_schema, new_default_schema_no_cast)) =
            default_expr_binder
                .split_async_default_exprs(input_schema.clone(), default_schema.clone())?
        {
            let async_func_states = TransformAsyncFunction::create_async_func_states(&async_funcs);
            async_function_branches.insert(idx, AsyncFunctionBranch {
                async_func_descs: async_funcs,
                async_func_states,
            });
            if new_default_schema != new_default_schema_no_cast {
                cast_schema_branches.insert(idx, CastSchemaBranch {
                    to_schema: new_default_schema.clone(),
                    from_schema: new_default_schema_no_cast.clone(),
                    exprs: build_cast_exprs(
                        new_default_schema_no_cast,
                        new_default_schema.clone(),
                    )?,
                });
            }
            // The default values of the async functions are now columns of the input.
            input_schema = new_default_schema;
        }

        data_schemas.insert(idx, input_schema.clone());
        match build_expression_transform(
            input_schema,
            default_schema.clone(),
            tbl.clone(),
            ctx.clone(),
        ) {
            Ok(expression_transform) => {
                expression_transforms.push(Some(expression_transform));
                trigger_non_null_errors.push(None);
            }
            // A missing NOT NULL column without default fails when a row is inserted.
            Err(err) if err.code() == ErrorCode::BAD_ARGUMENTS => {
                expression_transforms.push(None);
                trigger_non_null_errors.push(Some(err));
            }
            Err(err) => return Err(err),
        }
    }

    if !async_function_branches.is_empty() {
        let branches = Arc::new(async_function_branches);
        pipeline.try_add_async_transformer(|| {
            Ok(TransformBranchedAsyncFunction {
                ctx: ctx.clone(),
                branches: branches.clone(),
                read_file_ctx: ReadFileContext::try_new(&ctx)?,
            })
        })?;
    }

    if !cast_schema_branches.is_empty() {
        let branches = Arc::new(cast_schema_branches);
        pipeline.try_add_transformer(|| {
            Ok(TransformBranchedCastSchema {
                func_ctx: ctx.get_function_context()?,
                branches: branches.clone(),
            })
        })?;
    }

    pipeline.try_add_transformer(|| {
        TransformResortAddOnWithoutSourceSchema::try_new(
            default_schema.clone(),
            data_schemas.clone(),
            expression_transforms.clone(),
            trigger_non_null_errors.clone(),
        )
    })?;

    let computed_schema: DataSchemaRef =
        Arc::new((&table.schema_with_stream().remove_virtual_computed_fields()).into());
    if default_schema != computed_schema {
        pipeline.try_add_transformer(|| {
            TransformAddComputedColumns::try_new(
                ctx.clone(),
                default_schema.clone(),
                computed_schema.clone(),
            )
        })?;
    }
    Ok(())
}
