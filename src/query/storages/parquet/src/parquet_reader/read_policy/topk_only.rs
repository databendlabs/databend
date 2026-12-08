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

use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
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
use crate::parquet_reader::utils::compute_output_read_plan;
use crate::parquet_reader::utils::transform_record_batch;
use crate::read_schema::ParquetReadSchema;

pub struct TopkOnlyPolicyBuilder {
    topk: Arc<ParquetTopK>,
    /// Output columns - topk column.
    remain_projection: ProjectionMask,
    remain_field_levels: FieldLevels,
    remain_read_plan: Arc<Option<BatchReadPlan>>,

    prefetch_schema: DataSchemaRef,
    remain_schema: DataSchemaRef,
    src_schema: DataSchemaRef,
    dst_schema: DataSchemaRef,

    /// If the topk column is in the output columns.
    topk_in_output: bool,
}

impl TopkOnlyPolicyBuilder {
    pub fn create(
        schema_desc: &SchemaDescriptor,
        arrow_schema: Option<&arrow_schema::Schema>,
        topk: &BuiltTopK,
        output_schema: &TableSchema,
        output_leaves: &[usize],
        inner_projection: bool,
        read_schema: Option<&ParquetReadSchema>,
    ) -> Result<Box<dyn ReadPolicyBuilder>> {
        let BuiltTopK {
            topk,
            field: topk_field,
            leaf_id,
        } = topk;

        // Prefetch the topk column. Compute the remain columns.
        let remain_leaves = output_leaves
            .iter()
            .cloned()
            .filter(|i| i != leaf_id)
            .collect::<Vec<_>>();
        let remain_projection = ProjectionMask::leaves(schema_desc, remain_leaves);

        let mut remain_fields = Vec::with_capacity(output_schema.num_fields());
        let mut topk_in_output = false;
        for f in output_schema.fields() {
            if f.name() != topk_field.name() {
                remain_fields.push(f.clone());
            } else {
                topk_in_output = true;
            }
        }
        let remain_schema = TableSchema::new(remain_fields);
        let remain_field_levels = parquet_to_arrow_field_levels(
            schema_desc,
            remain_projection.clone(),
            arrow_schema.map(|s| &s.fields),
        )?;
        let remain_read_plan = Arc::new(compute_output_read_plan(
            schema_desc,
            &remain_projection,
            &remain_schema,
            inner_projection,
            read_schema,
            arrow_schema,
        )?);

        let mut src_schema = remain_schema.clone();
        if topk_in_output {
            src_schema.fields.push(topk_field.clone());
        }
        let src_schema = Arc::new(DataSchema::from(&src_schema));
        let dst_schema = Arc::new(DataSchema::from(output_schema));
        let prefetch_schema = Arc::new(DataSchema::new(vec![DataField::from(topk_field)]));
        let remain_schema = Arc::new(DataSchema::from(&remain_schema));

        Ok(Box::new(Self {
            topk: topk.clone(),
            remain_projection,
            remain_field_levels,
            remain_read_plan,
            prefetch_schema,
            remain_schema,
            src_schema,
            dst_schema,
            topk_in_output,
        }))
    }
}

#[async_trait::async_trait]
impl ReadPolicyBuilder for TopkOnlyPolicyBuilder {
    async fn fetch_and_build(
        &self,
        mut row_group: InMemoryRowGroup<'_>,
        mut selection: Option<RowSelection>,
        sorter: &mut Option<TopKSorter>,
        batch_size: usize,
        _filter: Option<Arc<ParquetPredicate>>,
    ) -> Result<Option<ReadPolicyImpl>> {
        debug_assert!(sorter.is_some());
        let sorter = sorter.as_mut().unwrap();
        let mut num_rows = selection
            .as_ref()
            .map(|x| x.row_count())
            .unwrap_or(row_group.row_count());

        // Prefetch the topk column.
        row_group
            .fetch(self.topk.projection(), selection.as_ref())
            .await?;
        let block = read_all(
            &self.prefetch_schema,
            &row_group,
            self.topk.field_levels(),
            selection.clone(),
            self.topk.read_plan(),
            num_rows,
        )?;
        let prefetched =
            if let Some(block) = evaluate_topk(block, &self.topk, &mut selection, sorter)? {
                block
            } else {
                // All rows are filtered out.
                return Ok(None);
            };

        // Only store the topk column when we need to output it.
        let prefetched_cols = if self.topk_in_output {
            // Slice the prefetched block by `batch_size`.
            num_rows = prefetched.num_rows();
            let mut prefetched_cols = VecDeque::with_capacity(num_rows.div_ceil(batch_size));
            if num_rows > batch_size {
                for i in (0..num_rows).step_by(batch_size) {
                    let end = std::cmp::min(i + batch_size, num_rows);
                    let block = prefetched.slice(i..end);
                    prefetched_cols.push_back(block.columns()[0].clone());
                }
            } else {
                prefetched_cols.push_back(prefetched.columns()[0].clone());
            }
            Some(prefetched_cols)
        } else {
            None
        };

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
        Ok(Some(Box::new(TopkOnlyPolicy {
            prefetched: prefetched_cols,
            reader,
            remain_read_plan: self.remain_read_plan.clone(),
            remain_schema: self.remain_schema.clone(),
            src_schema: self.src_schema.clone(),
            dst_schema: self.dst_schema.clone(),
        })))
    }
}

/// This policy is for the case that predicate is [None] but topk is [Some].
/// We will prefetch the topk column (must be 1 column) and update the topk heap ([`TopKSorter`]),
/// and then read other columns.
pub struct TopkOnlyPolicy {
    prefetched: Option<VecDeque<BlockEntry>>,
    reader: ParquetRecordBatchReader,
    /// Cached conversion for remaining columns, before merging TopK output.
    remain_read_plan: Arc<Option<BatchReadPlan>>,
    /// The schema of remain columns.
    remain_schema: DataSchemaRef,
    /// The schema of remain columns + topk column (topk column is at the last).
    src_schema: DataSchemaRef,
    /// The final output schema.
    dst_schema: DataSchemaRef,
}

impl ReadPolicy for TopkOnlyPolicy {
    fn read_block(&mut self) -> Result<Option<DataBlock>> {
        let batch = self.reader.next().transpose()?;
        if let Some(batch) = batch {
            let mut block =
                transform_record_batch(&self.remain_schema, &batch, &self.remain_read_plan)?;
            if let Some(q) = self.prefetched.as_mut() {
                let prefetched = q.pop_front().ok_or_else(|| {
                    ErrorCode::ParquetFileInvalid(
                        "parquet column chunks decoded to more rows than the TopK column",
                    )
                })?;
                check_num_rows(block.num_rows(), prefetched.len())?;
                block.add_entry(prefetched);
            }
            let block = block.resort(&self.src_schema, &self.dst_schema)?;
            Ok(Some(block))
        } else {
            if self.prefetched.as_ref().is_some_and(|q| !q.is_empty()) {
                return Err(ErrorCode::ParquetFileInvalid(
                    "parquet column chunks decoded to fewer rows than the TopK column",
                ));
            }
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use bytes::Bytes;
    use databend_common_catalog::plan::TopK;
    use databend_common_exception::Result;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::TopKSorter;
    use databend_common_expression::types::NumberDataType;
    use opendal::Operator;
    use opendal::services::Memory;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::file::properties::WriterProperties;

    use super::TopkOnlyPolicyBuilder;
    use crate::parquet_reader::row_group::InMemoryRowGroup;
    use crate::parquet_reader::topk::build_topk;
    use crate::read_settings::ReadSettings;

    const PATH: &str = "topk_only.parquet";

    /// Writes columns `k` and `v` into row groups of 256 and 150 rows.
    ///
    /// In the first row group, the TopK of `k` (ascending, limit 2) keeps rows 0 and 1,
    /// drops rows 2..100, and keeps rows 100..256.
    async fn write_file(op: &Operator) -> Bytes {
        let k = (0..406).map(|i| match i {
            0 | 1 => 1000 + i,
            2..100 => 5000,
            100..256 => 1000 - i,
            _ => 0,
        });
        let k: ArrayRef = Arc::new(Int64Array::from_iter_values(k));
        let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..406));
        let batch = RecordBatch::try_from_iter([("k", k), ("v", v)]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_size(256)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let data = Bytes::from(buf);
        op.write(PATH, data.clone()).await.unwrap();
        data
    }

    /// Reads row group `rg` with `k` as the TopK column and returns the number of rows read.
    async fn read_topk_only(op: &Operator, rg: &RowGroupMetaData) -> Result<usize> {
        let field =
            |name: &str| TableField::new(name, TableDataType::Number(NumberDataType::Int64));
        let output_schema = TableSchema::new(vec![field("k"), field("v")]);
        let schema_desc = rg.schema_descr();
        let topk = TopK {
            limit: 2,
            field: field("k"),
            asc: true,
            leaf_id: 0,
        };
        let topk = build_topk(&topk, schema_desc, None, None)?;
        let builder = TopkOnlyPolicyBuilder::create(
            schema_desc,
            None,
            &topk,
            &output_schema,
            &[0, 1],
            false,
            None,
        )?;
        let row_group = InMemoryRowGroup::new(PATH, op.clone(), rg, None, ReadSettings::default());
        let mut sorter = Some(TopKSorter::new(2, true));
        let mut policy = builder
            .fetch_and_build(row_group, None, &mut sorter, 64, None)
            .await?
            .expect("TopK keeps rows of the row group");
        let mut num_rows = 0;
        while let Some(block) = policy.read_block()? {
            num_rows += block.num_rows();
        }
        Ok(num_rows)
    }

    #[tokio::test]
    async fn test_short_column_chunk() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let data = write_file(&op).await;
        let meta = ParquetMetaDataReader::new().parse_and_finish(&data)?;
        let (full, short) = (meta.row_group(0), meta.row_group(1));
        assert_eq!(read_topk_only(&op, full).await?, 158);

        // A row group of 256 rows whose chunk of `k` or `v` holds the 150 values of the
        // second row group.
        let (full_k, full_v) = (full.column(0), full.column(1));
        let (short_k, short_v) = (short.column(0), short.column(1));
        for (k, v) in [(full_k, short_v), (short_k, full_v)] {
            let rg = RowGroupMetaData::builder(full.schema_descr_ptr())
                .set_num_rows(full.num_rows())
                .set_column_metadata(vec![k.clone(), v.clone()])
                .build()?;
            let err = read_topk_only(&op, &rg).await.unwrap_err();
            assert!(err.message().contains("decoded to"), "{err}");
        }
        Ok(())
    }
}
