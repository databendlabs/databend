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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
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
use super::utils::evaluate_topk;
use super::utils::read_all;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::parquet_reader::topk::BuiltTopK;
use crate::parquet_reader::topk::ParquetTopK;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::bitmap_to_boolean_array;
use crate::parquet_reader::utils::compute_output_read_plan;
use crate::parquet_reader::utils::transform_record_batch;
use crate::read_schema::ParquetReadSchema;

pub struct PredicateAndTopkPolicyBuilder {
    predicate: Arc<ParquetPredicate>,
    topk: Option<Arc<ParquetTopK>>,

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
        remain_schema: &TableSchema,
        output_schema: &TableSchema,
        read_schema: Option<&ParquetReadSchema>,
    ) -> Result<Box<dyn ReadPolicyBuilder>> {
        let (predicate, predicate_leaves) = predicate;
        let inner_projection = predicate.is_inner_projection();

        // Compute projections to read columns for each stage (prefetch and remain).
        let mut prefetch_leaves = predicate_leaves.iter().cloned().collect::<HashSet<_>>();
        if let Some(topk) = topk {
            prefetch_leaves.insert(topk.leaf_id);
        }
        // Remove prefetch columns
        // TODO(parquet): reuse inner columns of a nested type.
        // It's a bit complicated now. We just keep all output leaves if it's inner projection.
        let remain_leaves = output_leaves
            .iter()
            .cloned()
            .filter(|i| inner_projection || !prefetch_leaves.contains(i))
            .collect::<Vec<_>>();
        let remain_projection = ProjectionMask::leaves(schema_desc, remain_leaves);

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
        let remain_schema = TableSchema::new(remain_fields);
        let remain_read_plan = Arc::new(compute_output_read_plan(
            schema_desc,
            &remain_projection,
            &remain_schema,
            inner_projection,
            read_schema,
            arrow_schema,
        )?);

        let remain_data_schema = Arc::new(DataSchema::from(&remain_schema));
        let mut src_schema = remain_schema;
        src_schema.fields.extend(output_prefetched_field);

        let src_schema = Arc::new(DataSchema::from(&src_schema));
        let dst_schema = Arc::new(DataSchema::from(output_schema));

        Ok(Box::new(Self {
            predicate: predicate.clone(),
            topk,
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

#[async_trait::async_trait]
impl ReadPolicyBuilder for PredicateAndTopkPolicyBuilder {
    async fn fetch_and_build(
        &self,
        mut row_group: InMemoryRowGroup<'_>,
        mut selection: Option<RowSelection>,
        sorter: &mut Option<TopKSorter>,
        batch_size: usize,
        _filter: Option<Arc<ParquetPredicate>>,
    ) -> Result<Option<ReadPolicyImpl>> {
        let mut num_rows = selection
            .as_ref()
            .map(|x| x.row_count())
            .unwrap_or(row_group.row_count());
        let mut prefetched = DataBlock::new(vec![], num_rows);

        // Fetch topk columns and check if this row group can be filtered out.
        // Note: we can only check but cannot update the sorter heap because we should evaluate predicate first.
        if let Some((topk, sorter)) = self.topk.as_ref().zip(sorter.as_ref()) {
            row_group
                .fetch(topk.projection(), selection.as_ref())
                .await?;
            let block = read_all(
                topk.data_schema(),
                &row_group,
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

        // Evaluate predicate
        {
            row_group
                .fetch(self.predicate.projection(), selection.as_ref())
                .await?;
            let block = read_all(
                &DataSchema::from(self.predicate.schema()),
                &row_group,
                self.predicate.field_levels(),
                selection.clone(),
                self.predicate.read_plan(),
                num_rows,
            )?;
            let filter = self.predicate.evaluate_block(&block)?;
            if filter.null_count() == num_rows {
                // All rows in current row group are filtered out.
                return Ok(None);
            }
            prefetched.merge_block(block);
            prefetched = prefetched.filter_with_bitmap(&filter)?;
            let filter = bitmap_to_boolean_array(filter);
            let sel = RowSelection::from_filters(&[filter]);
            match selection.as_mut() {
                Some(selection) => {
                    *selection = selection.and_then(&sel);
                }
                None => {
                    selection = Some(sel);
                }
            }
            num_rows = prefetched.num_rows();
        }

        // Evaluate topk
        if let Some((topk, sorter)) = self.topk.as_ref().zip(sorter.as_mut()) {
            if let Some(block) = evaluate_topk(prefetched, topk, &mut selection, sorter)? {
                prefetched = block;
                num_rows = prefetched.num_rows();
            } else {
                // All rows are filtered out.
                return Ok(None);
            }
        }

        // Only retain the columns that are needed to be output. Release other columns.
        let mut needed_columns = Vec::with_capacity(self.output_prefetched_field_indices.len());
        for index in self.output_prefetched_field_indices.iter() {
            needed_columns.push(prefetched.columns()[*index].clone());
        }
        let prefetched = DataBlock::new(needed_columns, prefetched.num_rows());

        // Slice the prefetched block by `batch_size`.
        let mut prefetched_blocks = VecDeque::with_capacity(num_rows.div_ceil(batch_size));
        if num_rows > batch_size {
            for i in (0..num_rows).step_by(batch_size) {
                let end = std::cmp::min(i + batch_size, num_rows);
                let block = prefetched.slice(i..end);
                prefetched_blocks.push_back(block);
            }
        } else {
            prefetched_blocks.push_back(prefetched);
        }

        // Fetch remain columns.
        row_group
            .fetch(&self.remain_projection, selection.as_ref())
            .await?;
        let reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &self.remain_field_levels,
            &row_group,
            batch_size,
            selection,
        )?;

        Ok(Some(Box::new(PredicateAndTopkPolicy {
            prefetched: prefetched_blocks,
            reader,
            remain_read_plan: self.remain_read_plan.clone(),
            src_schema: self.src_schema.clone(),
            dst_schema: self.dst_schema.clone(),
            remain_schema: self.remain_schema.clone(),
        })))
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

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::TopK;
    use databend_common_exception::Result;
    use databend_common_expression::TableSchema;
    use databend_common_expression::TopKSorter;
    use opendal::Operator;
    use opendal::services::Memory;
    use parquet::arrow::arrow_reader::RowSelection;
    use parquet::arrow::arrow_reader::RowSelector;
    use parquet::file::metadata::RowGroupMetaData;

    use super::PredicateAndTopkPolicyBuilder;
    use crate::parquet_reader::read_policy::test_utils::PATH;
    use crate::parquet_reader::read_policy::test_utils::int64_field;
    use crate::parquet_reader::read_policy::test_utils::int64_values;
    use crate::parquet_reader::read_policy::test_utils::k_value;
    use crate::parquet_reader::read_policy::test_utils::non_negative;
    use crate::parquet_reader::read_policy::test_utils::with_short_column;
    use crate::parquet_reader::read_policy::test_utils::write_file;
    use crate::parquet_reader::row_group::InMemoryRowGroup;
    use crate::parquet_reader::topk::build_topk;
    use crate::read_settings::ReadSettings;

    /// Reads row group `rg` of columns `k`, `p` and `v` with `k` as the TopK column and
    /// `p >= 0` as the predicate. Returns the `(k, v)` pairs read, or `None` if the row
    /// group is skipped.
    async fn read_predicate_and_topk(
        op: &Operator,
        rg: &RowGroupMetaData,
        selection: Option<RowSelection>,
    ) -> Result<Option<Vec<(i64, i64)>>> {
        let output_schema =
            TableSchema::new(vec![int64_field("k"), int64_field("p"), int64_field("v")]);
        let remain_schema = TableSchema::new(vec![int64_field("k"), int64_field("v")]);
        let schema_desc = rg.schema_descr();
        let predicate = non_negative(&output_schema, 1, schema_desc)?;
        let topk = TopK {
            limit: 2,
            field: int64_field("k"),
            asc: true,
            leaf_id: 0,
        };
        let topk = build_topk(&topk, schema_desc, None, None)?;
        let builder = PredicateAndTopkPolicyBuilder::create(
            schema_desc,
            None,
            &predicate,
            Some(&topk),
            &[0, 1, 2],
            &remain_schema,
            &output_schema,
            None,
        )?;
        let row_group = InMemoryRowGroup::new(PATH, op.clone(), rg, None, ReadSettings::default());
        let mut sorter = Some(TopKSorter::new(2, true));
        let Some(mut policy) = builder
            .fetch_and_build(row_group, selection, &mut sorter, 64, None)
            .await?
        else {
            return Ok(None);
        };
        let mut rows = vec![];
        while let Some(block) = policy.read_block()? {
            let (k, v) = (int64_values(&block, 0), int64_values(&block, 2));
            rows.extend(k.into_iter().zip(v));
        }
        Ok(Some(rows))
    }

    #[tokio::test]
    async fn test_topk_drops_rows_of_many_batches() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let meta = write_file(&op, &["k", "p", "v"]).await;
        // All 256 rows pass the predicate, TopK keeps 158 of them, read in batches of 64.
        let rows = read_predicate_and_topk(&op, meta.row_group(0), None)
            .await?
            .unwrap();
        assert_eq!(rows.len(), 158);
        for (k, v) in rows {
            assert_eq!(k, k_value(v));
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_short_column_chunk() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let meta = write_file(&op, &["k", "p", "v"]).await;
        // The chunk of the TopK column `k`, the predicate column `p` or the remaining
        // column `v` holds fewer values than the row group declares.
        for short in [0, 1, 2] {
            let rg = with_short_column(&meta, short);
            let result = read_predicate_and_topk(&op, &rg, None).await;
            assert!(result.is_err(), "short column {short}: {result:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_selection_skips_all_rows() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let meta = write_file(&op, &["k", "p", "v"]).await;
        let selection = RowSelection::from(vec![RowSelector::skip(256)]);
        let rows = read_predicate_and_topk(&op, meta.row_group(0), Some(selection)).await?;
        assert!(rows.is_none());
        Ok(())
    }
}
