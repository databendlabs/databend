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

use arrow_array::BooleanArray;
use arrow_array::RecordBatch;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::schema::types::SchemaDescriptor;

use super::utils::BatchReadPlan;
use super::utils::bitmap_to_boolean_array;
use super::utils::transform_record_batch;
use crate::parquet_reader::utils::compute_output_read_plan_with_virtual_columns;
use crate::read_schema::ParquetReadSchema;
use crate::read_schema::project_schema;
use crate::variant::shredding::project_variant_virtual_leaves;

#[derive(Debug)]
pub struct ParquetPredicate {
    func_ctx: FunctionContext,

    /// Columns used for eval predicate.
    projection: ProjectionMask,
    field_levels: FieldLevels,

    /// Predicate filter expression.
    filter: Expr,
    read_plan: Option<BatchReadPlan>,

    schema: TableSchema,
    inner_projection: bool,
}

impl ParquetPredicate {
    pub fn projection(&self) -> &ProjectionMask {
        &self.projection
    }

    pub fn field_levels(&self) -> &FieldLevels {
        &self.field_levels
    }

    pub fn read_plan(&self) -> &Option<BatchReadPlan> {
        &self.read_plan
    }

    pub fn is_inner_projection(&self) -> bool {
        self.inner_projection
    }

    pub fn evaluate_block(&self, block: &DataBlock) -> Result<Bitmap> {
        let evaluator = Evaluator::new(block, &self.func_ctx, &BUILTIN_FUNCTIONS);
        let res = evaluator
            .run(&self.filter)?
            .convert_to_full_column(&DataType::Boolean, block.num_rows())
            .as_boolean()
            .cloned()
            .unwrap();
        Ok(res)
    }

    pub fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let data_schema = DataSchema::from(&self.schema);
        let block = transform_record_batch(&data_schema, batch, &self.read_plan)?;
        let res = self.evaluate_block(&block)?;
        Ok(bitmap_to_boolean_array(res))
    }

    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }
}

/// Build [`PrewhereInfo`] into [`ParquetPredicate`] and get the leave columnd ids.
pub fn build_predicate(
    func_ctx: FunctionContext,
    prewhere: &PrewhereInfo,
    table_schema: &TableSchema,
    schema_desc: &SchemaDescriptor,
    arrow_schema: Option<&arrow_schema::Schema>,
    read_schema: Option<&ParquetReadSchema>,
) -> Result<(Arc<ParquetPredicate>, Vec<usize>)> {
    build_predicate_with_virtual_columns(
        func_ctx,
        prewhere,
        &prewhere.prewhere_columns,
        &[],
        table_schema,
        schema_desc,
        arrow_schema,
        read_schema,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_predicate_with_virtual_columns(
    func_ctx: FunctionContext,
    prewhere: &PrewhereInfo,
    base_prewhere_projection: &Projection,
    prewhere_virtual_fields: &[VirtualColumnField],
    table_schema: &TableSchema,
    schema_desc: &SchemaDescriptor,
    arrow_schema: Option<&arrow_schema::Schema>,
    read_schema: Option<&ParquetReadSchema>,
) -> Result<(Arc<ParquetPredicate>, Vec<usize>)> {
    let inner_projection = matches!(prewhere.output_columns, Projection::InnerColumns(_));
    let base_schema = base_prewhere_projection.project_schema(table_schema);
    let mut full_schema = base_schema.clone();
    for vc in prewhere_virtual_fields {
        full_schema.add_internal_field(&vc.name, *vc.data_type.clone(), vc.query_column_id);
    }
    let filter = prewhere
        .filter
        .as_expr(&BUILTIN_FUNCTIONS)
        .project_column_ref(|name| full_schema.index_of(name))?;
    let (_, mut leaves) = project_schema(
        base_prewhere_projection,
        table_schema,
        schema_desc,
        read_schema,
    )?;
    if !prewhere_virtual_fields.is_empty()
        && let Some(rs) = read_schema
    {
        leaves.extend(project_variant_virtual_leaves(
            rs,
            prewhere_virtual_fields,
            schema_desc,
        )?);
        leaves.sort_unstable();
        leaves.dedup();
    }
    let projection = ProjectionMask::leaves(schema_desc, leaves.iter().copied());
    let read_plan = compute_output_read_plan_with_virtual_columns(
        schema_desc,
        &projection,
        &base_schema,
        prewhere_virtual_fields,
        func_ctx.clone(),
        matches!(base_prewhere_projection, Projection::InnerColumns(_)),
        read_schema,
        arrow_schema,
    )?;
    let field_levels = parquet_to_arrow_field_levels(
        schema_desc,
        projection.clone(),
        arrow_schema.map(|s| &s.fields),
    )?;

    Ok((
        Arc::new(ParquetPredicate {
            func_ctx,
            projection,
            filter,
            field_levels,
            read_plan,
            schema: full_schema,
            inner_projection,
        }),
        leaves,
    ))
}
