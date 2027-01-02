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
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_catalog::plan::VirtualColumnField;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_expression::TopKSorter;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::schema::types::SchemaDescriptor;

use super::policy::ReadPolicy;
use super::policy::ReadPolicyBuilder;
use super::policy::ReadPolicyImpl;
use super::utils::check_num_rows;
use super::utils::evaluate_predicate;
use super::utils::evaluate_topk;
use super::utils::narrow_selection;
use super::utils::read_all;
use super::utils::selected_rows;
use super::utils::split_batches;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::parquet_reader::topk::BuiltTopK;
use crate::parquet_reader::topk::ParquetTopK;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::compute_output_read_plan_with_virtual_columns;
use crate::parquet_reader::utils::transform_record_batch;
use crate::read_schema::ParquetReadSchema;

pub struct PredicateAndTopkPolicyBuilder {
    predicate: Arc<ParquetPredicate>,
    topk: Option<Arc<ParquetTopK>>,
    /// The predicate and TopK columns.
    filter_projection: ProjectionMask,

    // Remain columns
    remain_projection: ProjectionMask,
    remain_field_levels: FieldLevels,
    remain_read_plan: Arc<Option<BatchReadPlan>>,

    src_schema: DataSchemaRef,
    dst_schema: DataSchemaRef,
    remain_schema: DataSchemaRef,

    /// Record which prefetched columns are needed to be output.
    /// Other prefetched columns can be released immediately.
    output_prefetched_field_indices: Vec<usize>,
}

impl PredicateAndTopkPolicyBuilder {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        schema_desc: &SchemaDescriptor,
        arrow_schema: Option<&arrow_schema::Schema>,
        predicate: &(Arc<ParquetPredicate>, Vec<usize>),
        topk: Option<&BuiltTopK>,
        output_leaves: &[usize],
        explicit_remain_leaves: Option<Vec<usize>>,
        remain_schema: &TableSchema,
        remain_virtual_fields: &[VirtualColumnField],
        func_ctx: FunctionContext,
        output_schema: &TableSchema,
        read_schema: Option<&ParquetReadSchema>,
    ) -> Result<Box<dyn ReadPolicyBuilder>> {
        let (predicate, predicate_leaves) = predicate;
        let inner_projection = predicate.is_inner_projection();

        // Compute projections to read columns for each stage (prefetch and remain).
        let mut prefetch_leaves = predicate_leaves.iter().cloned().collect::<HashSet<_>>();
        if let Some(leaf_id) = topk.and_then(|t| t.leaf_id) {
            prefetch_leaves.insert(leaf_id);
        }
        // Remove prefetch columns (unless explicit_remain_leaves was precomputed for
        // storage-level virtual columns, where shared Variant metadata leaves in RAM
        // must remain in `remain_projection` for `VariantArray` struct reconstruction).
        let remain_leaves = match explicit_remain_leaves {
            Some(leaves) => leaves,
            None => output_leaves
                .iter()
                .cloned()
                .filter(|i| inner_projection || !prefetch_leaves.contains(i))
                .collect::<Vec<_>>(),
        };
        let remain_projection = ProjectionMask::leaves(schema_desc, remain_leaves);
        let filter_projection = ProjectionMask::leaves(schema_desc, prefetch_leaves);

        // Remain fields will not contain predicate fields.
        // We just need to remove the topk column if it is contained in remain fields.
        let remain_fields = if let Some(topk) = topk {
            remain_schema
                .fields()
                .iter()
                .filter(|&f| f.name() != topk.field.name())
                .cloned()
                .collect::<Vec<_>>()
        } else {
            remain_schema.fields().clone()
        };

        let mut output_prefetched_field = vec![];
        let mut output_prefetched_field_indices = vec![];
        let offset = topk.is_some() as usize;
        if let Some(topk) = topk {
            if output_schema.has_field(&topk.field.name) {
                output_prefetched_field.push(topk.field.clone());
                output_prefetched_field_indices.push(0);
            }
        }
        let topk = topk.map(|t| t.topk.clone());
        for (index, field) in predicate.schema().fields().iter().enumerate() {
            if !output_schema.has_field(&field.name) {
                continue;
            }
            output_prefetched_field.push(field.clone());
            output_prefetched_field_indices.push(offset + index);
        }

        let remain_field_levels = parquet_to_arrow_field_levels(
            schema_desc,
            remain_projection.clone(),
            arrow_schema.map(|s| &s.fields),
        )?;
        let base_remain_schema = TableSchema::new(remain_fields);
        let remain_read_plan = Arc::new(compute_output_read_plan_with_virtual_columns(
            schema_desc,
            &remain_projection,
            &base_remain_schema,
            remain_virtual_fields,
            func_ctx,
            inner_projection,
            read_schema,
            arrow_schema,
        )?);

        let mut remain_full_schema = base_remain_schema;
        for vc in remain_virtual_fields {
            remain_full_schema.add_internal_field(
                &vc.name,
                *vc.data_type.clone(),
                vc.query_column_id,
            );
        }

        let remain_data_schema = Arc::new(DataSchema::from(&remain_full_schema));
        let mut src_schema = remain_full_schema;
        src_schema.fields.extend(output_prefetched_field);

        let src_schema = Arc::new(DataSchema::from(&src_schema));
        let dst_schema = Arc::new(DataSchema::from(output_schema));

        Ok(Box::new(Self {
            predicate: predicate.clone(),
            topk,
            filter_projection,
            remain_projection,
            remain_field_levels,
            remain_read_plan,
            src_schema,
            dst_schema,
            remain_schema: remain_data_schema,
            output_prefetched_field_indices,
        }))
    }
}

impl ReadPolicyBuilder for PredicateAndTopkPolicyBuilder {
    fn filter_projection(&self) -> Option<&ProjectionMask> {
        Some(&self.filter_projection)
    }

    fn filter(
        &self,
        row_group: &InMemoryRowGroup,
        selection: &mut Option<RowSelection>,
        sorter: &mut Option<TopKSorter>,
    ) -> Result<Option<DataBlock>> {
        let num_rows = selected_rows(row_group, selection);
        let mut prefetched = DataBlock::new(vec![], num_rows);

        // Check if this row group can be filtered out by the topk column.
        // Note: we can only check but cannot update the sorter heap because we should evaluate predicate first.
        if let Some((topk, sorter)) = self.topk.as_ref().zip(sorter.as_ref()) {
            let block = read_all(
                topk.data_schema(),
                row_group,
                topk.field_levels(),
                selection.clone(),
                topk.read_plan(),
                num_rows,
            )?;
            debug_assert_eq!(block.num_columns(), 1);
            let topk_col = block.columns()[0].as_column().unwrap();
            if sorter.never_match_any(topk_col) {
                // All rows in current row group are filtered out.
                return Ok(None);
            }
            prefetched.merge_block(block);
        }

        let Some((block, filter)) = evaluate_predicate(row_group, &self.predicate, selection)?
        else {
            return Ok(None);
        };
        prefetched.merge_block(block);
        prefetched = prefetched.filter_with_bitmap(&filter)?;
        narrow_selection(selection, filter);

        if let Some((topk, sorter)) = self.topk.as_ref().zip(sorter.as_mut()) {
            let Some(block) = evaluate_topk(prefetched, topk, selection, sorter)? else {
                return Ok(None);
            };
            prefetched = block;
        }

        // Only retain the columns that are needed to be output. Release other columns.
        let needed_columns = self
            .output_prefetched_field_indices
            .iter()
            .map(|index| prefetched.columns()[*index].clone())
            .collect();
        Ok(Some(DataBlock::new(needed_columns, prefetched.num_rows())))
    }

    fn output_projection(&self) -> &ProjectionMask {
        &self.remain_projection
    }

    fn build(
        &self,
        row_group: &InMemoryRowGroup,
        selection: Option<RowSelection>,
        prefetched: Option<DataBlock>,
        batch_size: usize,
    ) -> Result<ReadPolicyImpl> {
        let prefetched = prefetched
            .ok_or_else(|| ErrorCode::Internal("the predicate read policy requires its columns"))?;
        let reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &self.remain_field_levels,
            row_group,
            batch_size,
            selection,
        )?;
        Ok(Box::new(PredicateAndTopkPolicy {
            prefetched: split_batches(&prefetched, batch_size),
            reader,
            remain_read_plan: self.remain_read_plan.clone(),
            src_schema: self.src_schema.clone(),
            dst_schema: self.dst_schema.clone(),
            remain_schema: self.remain_schema.clone(),
        }))
    }
}

/// This policy is for the case that predicate is [Some] (topk may be [Some]).
/// We will prefetch predicate and topk columns first
/// and then evaluate predicate and topk to get the final row selection.
/// Finally, we use the final row selection to build the remain data reader.
pub struct PredicateAndTopkPolicy {
    prefetched: VecDeque<DataBlock>,
    reader: ParquetRecordBatchReader,
    /// Cached conversion for remaining columns, before merging prefetch output.
    remain_read_plan: Arc<Option<BatchReadPlan>>,
    /// The schema of remain block + prefetched block.
    src_schema: DataSchemaRef,
    /// The final output schema.
    dst_schema: DataSchemaRef,
    remain_schema: DataSchemaRef,
}

impl ReadPolicy for PredicateAndTopkPolicy {
    fn read_block(&mut self) -> Result<Option<DataBlock>> {
        let batch = self.reader.next().transpose()?;
        if let Some(batch) = batch {
            let prefetched = self.prefetched.pop_front().ok_or_else(|| {
                ErrorCode::ParquetFileInvalid(
                    "parquet column chunks decoded to more rows than the prefetched columns",
                )
            })?;
            let mut block = transform_record_batch(
                self.remain_schema.as_ref(),
                &batch,
                &self.remain_read_plan,
            )?;
            check_num_rows(block.num_rows(), prefetched.num_rows())?;
            block.merge_block(prefetched);
            let block = block.resort(&self.src_schema, &self.dst_schema)?;
            Ok(Some(block))
        } else {
            if !self.prefetched.is_empty() {
                return Err(ErrorCode::ParquetFileInvalid(
                    "parquet column chunks decoded to fewer rows than the prefetched columns",
                ));
            }
            Ok(None)
        }
    }
}
