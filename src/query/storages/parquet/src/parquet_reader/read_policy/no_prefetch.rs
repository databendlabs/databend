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
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::schema::types::SchemaDescriptor;

use super::policy::ReadPolicy;
use super::policy::ReadPolicyBuilder;
use super::policy::ReadPolicyImpl;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::transform_record_batch;

pub struct NoPretchPolicyBuilder {
    projection: ProjectionMask,
    data_schema: DataSchema,
    field_levels: FieldLevels,
    read_plan: Arc<Option<BatchReadPlan>>,
}

impl ReadPolicyBuilder for NoPretchPolicyBuilder {
    fn output_projection(&self) -> &ProjectionMask {
        &self.projection
    }

    fn build(
        &self,
        row_group: &InMemoryRowGroup,
        selection: Option<RowSelection>,
        _prefetched: Option<DataBlock>,
        batch_size: usize,
    ) -> Result<ReadPolicyImpl> {
        let reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &self.field_levels,
            row_group,
            batch_size,
            selection,
        )?;
        Ok(Box::new(NoPrefetchPolicy {
            read_plan: self.read_plan.clone(),
            data_schema: self.data_schema.clone(),
            reader,
        }))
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
