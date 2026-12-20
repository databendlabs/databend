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

//! Single-row-group Parquet assembly mixing zero-copy passthrough leaf chunks with newly encoded
//! fields, plus reusable single-leaf page encoding ([`SingleLeafEncoder`]) and precomputed schema
//! descriptors ([`ParquetAssemblePlan`]).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::FieldRef;
use arrow_schema::Schema;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::arrow_writer::ArrowColumnWriter;
use parquet::arrow::arrow_writer::compute_leaves;
#[allow(deprecated)]
use parquet::arrow::arrow_writer::get_column_writers;
use parquet::arrow::encode_arrow_schema;
use parquet::basic::Compression as ParquetCompression;
use parquet::basic::Encoding as ParquetEncoding;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::properties::WriterPropertiesPtr;
use parquet::schema::types::SchemaDescPtr;
use parquet::schema::types::SchemaDescriptor;

use super::SerializedParquet;
use super::block::PARQUET_MAGIC;
use super::block::finish_single_row_group;
use super::block::push_closed_writer;
use crate::MAX_BATCH_MEMORY_SIZE;

/// A single Parquet leaf column chunk already encoded and compressed into Parquet pages
/// (starting at relative offset 0), ready to be spliced zero-copy into a single-row-group
/// Parquet file without re-encoding or re-compressing.
#[derive(Clone, Debug)]
pub struct PreEncodedColumnChunk {
    pub data: Vec<Bytes>,
    pub compression: ParquetCompression,
    pub encodings: Vec<ParquetEncoding>,
    pub compressed_size: i64,
    pub uncompressed_size: i64,
    pub num_values: i64,
    pub data_page_offset: i64,
    pub dictionary_page_offset: Option<i64>,
}

fn write_single_field_to_writers(
    single_schema: &Arc<Schema>,
    writers: &mut [ArrowColumnWriter],
    entry: BlockEntry,
    num_rows: usize,
) -> Result<()> {
    if num_rows == 0 {
        return Ok(());
    }
    let block = DataBlock::new(vec![entry], num_rows);
    let batch = block.to_record_batch_with_arrow_schema(single_schema)?;
    let batch_size = batch.get_array_memory_size();
    let write_slice = |writers: &mut [ArrowColumnWriter], b: &RecordBatch| -> Result<()> {
        let leaves = compute_leaves(&single_schema.fields()[0], b.column(0))?;
        if leaves.len() != writers.len() {
            return Err(ErrorCode::Internal("encoded field leaf count mismatch"));
        }
        for (w, leaf) in writers.iter_mut().zip(leaves.iter()) {
            w.write(leaf)?;
        }
        Ok(())
    };
    if batch_size <= MAX_BATCH_MEMORY_SIZE || num_rows == 1 {
        return write_slice(writers, &batch);
    }
    let rows_per_chunk = (((num_rows as f64) * (MAX_BATCH_MEMORY_SIZE as f64) / batch_size as f64)
        .ceil() as usize)
        .max(1);
    let mut offset = 0;
    while offset < num_rows {
        let length = rows_per_chunk.min(num_rows - offset);
        write_slice(writers, &batch.slice(offset, length))?;
        offset += length;
    }
    Ok(())
}

/// Reusable single-leaf encoder: converts the single-field Arrow/Parquet schema once and encodes
/// page slices into [`PreEncodedColumnChunk`]s without repeating schema conversion per page.
pub struct SingleLeafEncoder {
    arrow_schema: Arc<Schema>,
    parquet_schema: SchemaDescriptor,
    props: WriterPropertiesPtr,
}

impl SingleLeafEncoder {
    pub fn try_new(field: FieldRef, props: WriterPropertiesPtr) -> Result<Self> {
        let arrow_schema = Arc::new(Schema::new(vec![field]));
        let parquet_schema = ArrowSchemaConverter::new()
            .with_coerce_types(props.coerce_types())
            .convert(&arrow_schema)?;
        if parquet_schema.num_columns() != 1 {
            return Err(ErrorCode::Internal(format!(
                "SingleLeafEncoder expected 1 leaf, got {}",
                parquet_schema.num_columns()
            )));
        }
        Ok(Self {
            arrow_schema,
            parquet_schema,
            props,
        })
    }

    pub fn encode(&self, entry: BlockEntry, num_rows: usize) -> Result<PreEncodedColumnChunk> {
        #[allow(deprecated)]
        let mut writers =
            get_column_writers(&self.parquet_schema, &self.props, &self.arrow_schema)?;
        write_single_field_to_writers(&self.arrow_schema, &mut writers, entry, num_rows)?;
        let (data, close) = writers.pop().unwrap().close()?.into_parts();
        let meta = close.metadata;
        Ok(PreEncodedColumnChunk {
            data,
            compression: meta.compression(),
            encodings: meta.encodings().collect(),
            compressed_size: meta.compressed_size(),
            uncompressed_size: meta.uncompressed_size(),
            num_values: meta.num_values(),
            data_page_offset: meta.data_page_offset(),
            dictionary_page_offset: meta.dictionary_page_offset(),
        })
    }
}

/// Precomputed schema descriptors and encoded Arrow IPC metadata for assembling many
/// single-row-group Parquet files of the same `arrow_schema` without per-block schema conversion.
pub struct ParquetAssemblePlan {
    schema_descr: SchemaDescPtr,
    single_fields: Vec<(Arc<Schema>, SchemaDescriptor)>,
    encoded_arrow_schema: String,
    coerce_types: bool,
}

impl ParquetAssemblePlan {
    pub fn try_new(arrow_schema: &Schema) -> Result<Self> {
        Self::try_new_with_coerce(arrow_schema, false)
    }

    pub fn try_new_with_coerce(arrow_schema: &Schema, coerce_types: bool) -> Result<Self> {
        let schema_descr = Arc::new(
            ArrowSchemaConverter::new()
                .with_coerce_types(coerce_types)
                .convert(arrow_schema)?,
        );
        let mut single_fields = Vec::with_capacity(arrow_schema.fields().len());
        for field in arrow_schema.fields() {
            let single_schema = Arc::new(Schema::new(vec![field.clone()]));
            let single_pq_schema = ArrowSchemaConverter::new()
                .with_coerce_types(coerce_types)
                .convert(&single_schema)?;
            single_fields.push((single_schema, single_pq_schema));
        }
        Ok(Self {
            schema_descr,
            single_fields,
            encoded_arrow_schema: encode_arrow_schema(arrow_schema),
            coerce_types,
        })
    }
}

enum AssembleSchemaSource<'a> {
    Planned(&'a ParquetAssemblePlan),
    OnTheFly {
        arrow_schema: &'a Schema,
        coerce_types: bool,
        flat_schema: bool,
    },
}

/// Like [`assemble_parquet_with_passthrough`], reusing a precomputed [`ParquetAssemblePlan`].
pub fn assemble_parquet_with_passthrough_plan(
    plan: &ParquetAssemblePlan,
    arrow_schema: &Schema,
    props: WriterPropertiesPtr,
    num_rows: usize,
    passthrough_leaves: HashMap<usize, PreEncodedColumnChunk>,
    encoded_fields: HashMap<usize, BlockEntry>,
) -> Result<SerializedParquet> {
    if props.coerce_types() != plan.coerce_types {
        return assemble_parquet_with_passthrough(
            arrow_schema,
            props,
            num_rows,
            passthrough_leaves,
            encoded_fields,
        );
    }
    assemble_with_passthrough_core(
        plan.schema_descr.clone(),
        plan.encoded_arrow_schema.clone(),
        AssembleSchemaSource::Planned(plan),
        props,
        num_rows,
        passthrough_leaves,
        encoded_fields,
    )
}

/// Assembles a single-row-group Parquet file where each top-level field in `arrow_schema` either
/// supplies all of its Parquet leaf chunks via `passthrough_leaves` (zero-copy raw bytes) or is
/// encoded on the fly from `encoded_fields` (`field_idx -> BlockEntry`).
pub fn assemble_parquet_with_passthrough(
    arrow_schema: &Schema,
    props: WriterPropertiesPtr,
    num_rows: usize,
    passthrough_leaves: HashMap<usize, PreEncodedColumnChunk>,
    encoded_fields: HashMap<usize, BlockEntry>,
) -> Result<SerializedParquet> {
    let coerce_types = props.coerce_types();
    let schema_descr: SchemaDescPtr = Arc::new(
        ArrowSchemaConverter::new()
            .with_coerce_types(coerce_types)
            .convert(arrow_schema)?,
    );
    let flat_schema = schema_descr.num_columns() == arrow_schema.fields().len();
    assemble_with_passthrough_core(
        schema_descr,
        encode_arrow_schema(arrow_schema),
        AssembleSchemaSource::OnTheFly {
            arrow_schema,
            coerce_types,
            flat_schema,
        },
        props,
        num_rows,
        passthrough_leaves,
        encoded_fields,
    )
}

fn assemble_with_passthrough_core(
    schema_descr: SchemaDescPtr,
    encoded_arrow_schema: String,
    source: AssembleSchemaSource<'_>,
    props: WriterPropertiesPtr,
    num_rows: usize,
    mut passthrough_leaves: HashMap<usize, PreEncodedColumnChunk>,
    mut encoded_fields: HashMap<usize, BlockEntry>,
) -> Result<SerializedParquet> {
    let num_leaves = schema_descr.num_columns();
    let num_fields = match &source {
        AssembleSchemaSource::Planned(plan) => plan.single_fields.len(),
        AssembleSchemaSource::OnTheFly { arrow_schema, .. } => arrow_schema.fields().len(),
    };
    let mut payload: Vec<Bytes> = Vec::with_capacity(num_leaves + 2);
    payload.push(Bytes::from_static(PARQUET_MAGIC));
    let mut file_offset = PARQUET_MAGIC.len() as i64;
    let mut column_chunks = Vec::with_capacity(num_leaves);
    let mut total_uncompressed: i64 = 0;

    let mut leaf_idx = 0usize;
    for field_idx in 0..num_fields {
        let mut owned_single: Option<(Arc<Schema>, SchemaDescriptor)> = None;
        let field_leaf_count = match &source {
            AssembleSchemaSource::Planned(plan) => plan.single_fields[field_idx].1.num_columns(),
            AssembleSchemaSource::OnTheFly {
                arrow_schema,
                coerce_types,
                flat_schema,
            } => {
                if *flat_schema {
                    1
                } else {
                    let single_schema =
                        Arc::new(Schema::new(vec![arrow_schema.fields()[field_idx].clone()]));
                    let single_pq_schema = ArrowSchemaConverter::new()
                        .with_coerce_types(*coerce_types)
                        .convert(&single_schema)?;
                    let count = single_pq_schema.num_columns();
                    owned_single = Some((single_schema, single_pq_schema));
                    count
                }
            }
        };

        if (leaf_idx..leaf_idx + field_leaf_count).all(|i| passthrough_leaves.contains_key(&i)) {
            for i in leaf_idx..leaf_idx + field_leaf_count {
                let pre = passthrough_leaves.remove(&i).unwrap();
                let write_offset = file_offset;
                let mut written_bytes = 0i64;
                for chunk in pre.data {
                    written_bytes += chunk.len() as i64;
                    file_offset += chunk.len() as i64;
                    if !chunk.is_empty() {
                        payload.push(chunk);
                    }
                }
                let compressed_size = if pre.compressed_size > 0 {
                    pre.compressed_size
                } else {
                    written_bytes
                };
                total_uncompressed += pre.uncompressed_size;
                column_chunks.push(
                    ColumnChunkMetaData::builder(schema_descr.column(i))
                        .set_compression(pre.compression)
                        .set_encodings(pre.encodings)
                        .set_total_compressed_size(compressed_size)
                        .set_total_uncompressed_size(pre.uncompressed_size)
                        .set_num_values(pre.num_values)
                        .set_data_page_offset(write_offset + pre.data_page_offset)
                        .set_dictionary_page_offset(
                            pre.dictionary_page_offset.map(|o| write_offset + o),
                        )
                        .build()?,
                );
            }
        } else {
            let (single_schema, single_pq_schema): (&Arc<Schema>, &SchemaDescriptor) = match &source
            {
                AssembleSchemaSource::Planned(plan) => {
                    let (s, p) = &plan.single_fields[field_idx];
                    (s, p)
                }
                AssembleSchemaSource::OnTheFly {
                    arrow_schema,
                    coerce_types,
                    ..
                } => {
                    if owned_single.is_none() {
                        let s =
                            Arc::new(Schema::new(vec![arrow_schema.fields()[field_idx].clone()]));
                        let p = ArrowSchemaConverter::new()
                            .with_coerce_types(*coerce_types)
                            .convert(&s)?;
                        owned_single = Some((s, p));
                    }
                    let (s, p) = owned_single.as_ref().unwrap();
                    (s, p)
                }
            };
            let entry = encoded_fields.remove(&field_idx).ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "missing encoded column entry for field {} (index {field_idx})",
                    single_schema.fields()[0].name()
                ))
            })?;
            #[allow(deprecated)]
            let mut writers = get_column_writers(single_pq_schema, &props, single_schema)?;
            write_single_field_to_writers(single_schema, &mut writers, entry, num_rows)?;
            for (local_i, writer) in writers.into_iter().enumerate() {
                column_chunks.push(push_closed_writer(
                    writer,
                    schema_descr.column(leaf_idx + local_i),
                    &mut payload,
                    &mut file_offset,
                    &mut total_uncompressed,
                )?);
            }
        }
        leaf_idx += field_leaf_count;
    }

    finish_single_row_group(
        encoded_arrow_schema,
        &props,
        schema_descr,
        column_chunks,
        total_uncompressed,
        num_rows,
        payload,
    )
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use super::*;
    use crate::parquet_writer::test_util::props;
    use crate::parquet_writer::test_util::sample_block;
    use crate::parquet_writer::test_util::sample_schema;

    #[test]
    fn test_assemble_parquet_with_passthrough_plan_matches_unplanned() {
        let schema = sample_schema();
        let arrow_schema = Schema::from(&schema);
        let writer_props = props(&schema);
        let block = sample_block();
        let num_rows = block.num_rows();

        let encoder =
            SingleLeafEncoder::try_new(arrow_schema.fields()[1].clone(), writer_props.clone())
                .unwrap();
        let pre_i32 = encoder
            .encode(block.columns()[1].clone(), num_rows)
            .unwrap();

        let mut pt = HashMap::new();
        pt.insert(1, pre_i32);

        let mut enc = HashMap::new();
        enc.insert(0, block.columns()[0].clone());
        enc.insert(2, block.columns()[2].clone());
        enc.insert(3, block.columns()[3].clone());
        enc.insert(4, BlockEntry::Column(Int32Type::from_data(vec![7, 8, 9])));
        // Replace field 4 with matching String entry
        enc.insert(4, block.columns()[4].clone());

        let plan = ParquetAssemblePlan::try_new(&arrow_schema).unwrap();
        let planned = assemble_parquet_with_passthrough_plan(
            &plan,
            &arrow_schema,
            writer_props.clone(),
            num_rows,
            pt.clone(),
            enc.clone(),
        )
        .unwrap();
        let unplanned =
            assemble_parquet_with_passthrough(&arrow_schema, writer_props, num_rows, pt, enc)
                .unwrap();

        assert_eq!(planned.payload.concat(), unplanned.payload.concat());
    }
}
