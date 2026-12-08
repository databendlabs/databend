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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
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
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::read_policy::utils::read_all;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::bitmap_to_boolean_array;
use crate::parquet_reader::utils::transform_record_batch;

pub struct NoPretchPolicyBuilder {
    projection: ProjectionMask,
    data_schema: DataSchema,
    field_levels: FieldLevels,
    read_plan: Arc<Option<BatchReadPlan>>,
}

#[async_trait::async_trait]
impl ReadPolicyBuilder for NoPretchPolicyBuilder {
    async fn fetch_and_build(
        &self,
        mut row_group: InMemoryRowGroup<'_>,
        mut row_selection: Option<RowSelection>,
        _sorter: &mut Option<TopKSorter>,
        batch_size: usize,
        filter: Option<Arc<ParquetPredicate>>,
    ) -> Result<Option<ReadPolicyImpl>> {
        if let Some(predicate) = filter {
            row_group
                .fetch(predicate.projection(), row_selection.as_ref())
                .await?;

            let num_rows = row_selection
                .as_ref()
                .map(|x| x.row_count())
                .unwrap_or(row_group.row_count());

            let block = read_all(
                &DataSchema::from(predicate.schema()),
                &row_group,
                predicate.field_levels(),
                row_selection.clone(),
                predicate.read_plan(),
                num_rows,
            )?;
            let filter = predicate.evaluate_block(&block)?;
            if filter.null_count() == num_rows {
                // All rows in current row group are filtered out.
                return Ok(None);
            }
            let filter = bitmap_to_boolean_array(filter);
            let sel = RowSelection::from_filters(&[filter]);
            match row_selection.as_mut() {
                Some(selection) => {
                    *selection = selection.and_then(&sel);
                }
                None => {
                    row_selection = Some(sel);
                }
            }
        }

        row_group.fetch(&self.projection, None).await?;
        let reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &self.field_levels,
            &row_group,
            batch_size,
            row_selection,
        )?;
        Ok(Some(Box::new(NoPrefetchPolicy {
            read_plan: self.read_plan.clone(),
            data_schema: self.data_schema.clone(),
            reader,
        })))
    }
}

impl NoPretchPolicyBuilder {
    pub fn create(
        schema: &SchemaDescriptor,
        arrow_schema: Option<&arrow_schema::Schema>,
        data_schema: DataSchema,
        projection: ProjectionMask,
        read_plan: Arc<Option<BatchReadPlan>>,
    ) -> Result<Box<dyn ReadPolicyBuilder>> {
        let field_levels = parquet_to_arrow_field_levels(
            schema,
            projection.clone(),
            arrow_schema.map(|s| &s.fields),
        )?;
        Ok(Box::new(NoPretchPolicyBuilder {
            field_levels,
            data_schema,
            projection,
            read_plan,
        }))
    }
}

/// This policy is for the case that predicate and topk are both [None].
/// We can only read all the output columns and don't do any evaluation.
pub struct NoPrefetchPolicy {
    /// Cached conversion for this projection, independent of the table engine.
    read_plan: Arc<Option<BatchReadPlan>>,
    data_schema: DataSchema,

    reader: ParquetRecordBatchReader,
}

impl ReadPolicy for NoPrefetchPolicy {
    fn read_block(&mut self) -> Result<Option<DataBlock>> {
        let batch = self.reader.next().transpose()?;
        if let Some(batch) = batch {
            let block = transform_record_batch(&self.data_schema, &batch, &self.read_plan)?;
            Ok(Some(block))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::DataSchema;
    use databend_common_expression::TableSchema;
    use opendal::Operator;
    use opendal::services::Memory;
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::arrow_reader::RowSelection;
    use parquet::arrow::arrow_reader::RowSelector;
    use parquet::file::metadata::RowGroupMetaData;

    use super::NoPretchPolicyBuilder;
    use crate::parquet_reader::read_policy::test_utils::PATH;
    use crate::parquet_reader::read_policy::test_utils::int64_field;
    use crate::parquet_reader::read_policy::test_utils::non_negative;
    use crate::parquet_reader::read_policy::test_utils::with_short_column;
    use crate::parquet_reader::read_policy::test_utils::write_file;
    use crate::parquet_reader::row_group::InMemoryRowGroup;
    use crate::read_settings::ReadSettings;

    /// Reads row group `rg` of columns `p` and `v`, filtered by the predicate `p >= 0` as
    /// row deletes are. Returns the number of rows read, or `None` if the row group is
    /// skipped.
    async fn read_with_filter(
        op: &Operator,
        rg: &RowGroupMetaData,
        selection: Option<RowSelection>,
    ) -> Result<Option<usize>> {
        let schema = TableSchema::new(vec![int64_field("p"), int64_field("v")]);
        let schema_desc = rg.schema_descr();
        let (filter, _) = non_negative(&schema, 0, schema_desc)?;
        let builder = NoPretchPolicyBuilder::create(
            schema_desc,
            None,
            DataSchema::from(&schema),
            ProjectionMask::leaves(schema_desc, [0, 1]),
            Arc::new(None),
        )?;
        let row_group = InMemoryRowGroup::new(PATH, op.clone(), rg, None, ReadSettings::default());
        let Some(mut policy) = builder
            .fetch_and_build(row_group, selection, &mut None, 64, Some(filter))
            .await?
        else {
            return Ok(None);
        };
        let mut num_rows = 0;
        while let Some(block) = policy.read_block()? {
            num_rows += block.num_rows();
        }
        Ok(Some(num_rows))
    }

    #[tokio::test]
    async fn test_filter_on_short_column_chunk() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let meta = write_file(&op, &["p", "v"]).await;
        assert_eq!(
            read_with_filter(&op, meta.row_group(0), None).await?,
            Some(256)
        );

        // The chunk of the filter column `p` holds fewer values than the row group declares.
        let rg = with_short_column(&meta, 0);
        let err = read_with_filter(&op, &rg, None).await.unwrap_err();
        assert!(err.message().contains("decoded to"), "{err}");
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_with_selection_skipping_all_rows() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let meta = write_file(&op, &["p", "v"]).await;
        let selection = RowSelection::from(vec![RowSelector::skip(256)]);
        let rows = read_with_filter(&op, meta.row_group(0), Some(selection)).await?;
        assert_eq!(rows, None);
        Ok(())
    }
}
