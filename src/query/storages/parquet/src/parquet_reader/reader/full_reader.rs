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

use std::ops::Range;
use std::sync::Arc;

use arrow_schema::ArrowError;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::arrow::arrow_error_to_code;
use databend_common_metrics::storage::metrics_inc_omit_filter_rowgroups;
use databend_common_metrics::storage::metrics_inc_omit_filter_rows;
use databend_common_storage::OperatorRegistry;
use futures::StreamExt;
use futures::TryFutureExt;
use futures::future::BoxFuture;
use opendal::Reader;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowPredicateFn;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_reader::RowFilter;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::async_reader::ParquetRecordBatchStream;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::schema::types::SchemaDescPtr;

use crate::ParquetPruner;
use crate::meta::check_parquet_schema;
use crate::parquet_reader::DataBlockIterator;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::transform_record_batch;

/// The reader to read a whole parquet file.
pub struct ParquetWholeFileReader {
    pub(super) op_registry: Arc<dyn OperatorRegistry>,
    pub(super) expect_file_schema: Option<(SchemaDescPtr, String, bool)>,
    pub(super) output_schema: TableSchemaRef,
    pub(super) predicate: Option<Arc<ParquetPredicate>>,

    /// Columns to output.
    pub(super) projection: ProjectionMask,
    /// Cached output conversion, including nested extraction when requested.
    pub(super) read_plan: Arc<Option<BatchReadPlan>>,

    pub(super) pruner: Option<ParquetPruner>,

    // Options
    pub(super) need_page_index: bool,
    pub(super) batch_size: usize,
}

impl ParquetWholeFileReader {
    pub async fn prepare_data_stream(
        &self,
        loc: &str,
        size: u64,
    ) -> Result<ParquetRecordBatchStream<ParquetFileReader>> {
        let (op, path) = self.op_registry.get_operator_path(loc)?;
        let reader: Reader = op.reader(path).await?;
        let reader = ParquetFileReader::new(reader, size);
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(
            reader,
            ArrowReaderOptions::new().with_page_index(self.need_page_index),
        )
        .await
        .map_err(ErrorCode::from_std_error)?
        .with_projection(self.projection.clone())
        .with_batch_size(self.batch_size);

        let mut all_pruned = false;

        let file_meta = builder.metadata().clone();

        // Prune row groups.
        if let Some(pruner) = &self.pruner {
            let (selected_row_groups, omits, _) = pruner.prune_row_groups(&file_meta, None)?;
            all_pruned = omits.iter().all(|x| *x);
            builder = builder.with_row_groups(selected_row_groups.clone());

            if !all_pruned {
                let row_selection = pruner.prune_pages(&file_meta, &selected_row_groups)?;

                if let Some(row_selection) = row_selection {
                    builder = builder.with_row_selection(row_selection);
                }
            } else {
                metrics_inc_omit_filter_rowgroups(file_meta.num_row_groups() as u64);
                metrics_inc_omit_filter_rows(file_meta.file_metadata().num_rows() as u64);
            }
        }

        if !all_pruned {
            if let Some(predicate) = self.predicate.as_ref() {
                let projection = predicate.projection().clone();
                let predicate = predicate.clone();
                let predicate_fn = move |batch| {
                    predicate
                        .evaluate(&batch)
                        .map_err(|e| ArrowError::from_external_error(Box::new(e)))
                };
                builder = builder.with_row_filter(RowFilter::new(vec![Box::new(
                    ArrowPredicateFn::new(projection, predicate_fn),
                )]));
            }
        }

        builder.build().map_err(ErrorCode::from_std_error)
    }

    /// Read a [`DataBlock`] from parquet file using native apache arrow-rs stream API.
    pub async fn read_block_from_stream(
        &self,
        stream: &mut ParquetRecordBatchStream<ParquetFileReader>,
    ) -> Result<Option<DataBlock>> {
        let record_batch = stream
            .next()
            .await
            .transpose()
            .map_err(ErrorCode::from_std_error)?;

        if let Some(batch) = record_batch {
            let blocks = transform_record_batch(
                &DataSchema::from(&self.output_schema),
                &batch,
                &self.read_plan,
            )?;
            Ok(Some(blocks))
        } else {
            Ok(None)
        }
    }

    /// Read a [`DataBlock`] from bytes.
    pub fn read_blocks_from_binary(&self, bytes: Bytes, path: &str) -> Result<DataBlockIterator> {
        let mut builder =
            ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, ArrowReaderOptions::new())
                .map_err(|e| format!("Invalid Parquet file '{path}': {e}"))?
                .with_projection(self.projection.clone())
                .with_batch_size(self.batch_size);

        // Prune row groups.
        let file_meta = builder.metadata().clone();
        if let Some((expect_schema, expect_schema_from, from_arrow_fallback)) =
            &self.expect_file_schema
        {
            check_parquet_schema(
                expect_schema,
                file_meta.file_metadata().schema_descr(),
                path,
                expect_schema_from,
                *from_arrow_fallback,
            )?;
        }

        let mut full_match = false;
        if let Some(pruner) = &self.pruner {
            let (selected_row_groups, omits, _) = pruner.prune_row_groups(&file_meta, None)?;

            full_match = omits.iter().all(|x| *x);
            builder = builder.with_row_groups(selected_row_groups.clone());

            if !full_match {
                let row_selection = pruner.prune_pages(&file_meta, &selected_row_groups)?;

                if let Some(row_selection) = row_selection {
                    builder = builder.with_row_selection(row_selection);
                }
            } else {
                metrics_inc_omit_filter_rowgroups(file_meta.num_row_groups() as u64);
                metrics_inc_omit_filter_rows(file_meta.file_metadata().num_rows() as u64);
            }
        }

        if !full_match {
            if let Some(predicate) = self.predicate.as_ref() {
                let projection = predicate.projection().clone();
                let predicate = predicate.clone();
                let predicate_fn = move |batch| {
                    predicate
                        .evaluate(&batch)
                        .map_err(|e| ArrowError::from_external_error(Box::new(e)))
                };
                builder = builder.with_row_filter(RowFilter::new(vec![Box::new(
                    ArrowPredicateFn::new(projection, predicate_fn),
                )]));
            }
        }
        let reader = builder.build().map_err(ErrorCode::from_std_error)?;
        let iter = reader.into_iter().map(|r| r.map_err(arrow_error_to_code));
        let output_data_schema = DataSchema::from(&self.output_schema);
        let output_data_schema = Arc::new(output_data_schema);
        let read_plan = self.read_plan.clone();

        Ok(Box::new(iter.map(move |r| {
            let output_data_schema = output_data_schema.clone();
            let read_plan = read_plan.clone();
            r.and_then(|batch| {
                transform_record_batch(&output_data_schema, &batch, read_plan.as_ref())
            })
        })))
    }
}

/// ParquetFileReader is a wrapper around a Reader that impls parquet AsyncFileReader.
///
/// # TODO
///
/// [ParquetObjectReader](https://docs.rs/parquet/latest/src/parquet/arrow/async_reader/store.rs.html#64) contains the following hints to speed up metadata loading, we can consider adding them to this struct:
///
/// - `metadata_size_hint`: Provide a hint as to the size of the parquet file's footer.
/// - `preload_column_index`: Load the Column Index  as part of [`Self::get_metadata`].
/// - `preload_offset_index`: Load the Offset Index as part of [`Self::get_metadata`].
pub struct ParquetFileReader {
    r: Reader,
    size: u64,
}

impl ParquetFileReader {
    /// Create a new ParquetFileReader
    pub fn new(r: Reader, size: u64) -> Self {
        Self { r, size }
    }
}

impl AsyncFileReader for ParquetFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        Box::pin(
            self.r
                .read(range.start..range.end)
                .map_ok(|v| v.to_bytes())
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err))),
        )
    }

    fn get_metadata(
        &mut self,
        _options: Option<&'_ ArrowReaderOptions>,
    ) -> BoxFuture<'_, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let size = self.size;
            let meta_data = ParquetMetaDataReader::new()
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(meta_data))
        })
    }
}
