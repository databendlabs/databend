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

//! Iceberg v2/v3 Parquet `FileWriter` supporting native Apache Parquet `LogicalType::Variant`
//! (`PrimitiveType::Variant`) and per-column Iceberg `DataFileBuilder` statistics.
//!
//! `iceberg::writer::file_writer::ParquetWriter` calls `self.schema.as_ref().try_into()`, which
//! converts `PrimitiveType::Variant` to `DataType::LargeBinary` rather than the Parquet Variant
//! group (`group (VARIANT) { required binary metadata; required binary value; }`). This standalone
//! writer uses [`iceberg_schema_to_parquet_arrow_schema`] so `VARIANT` columns write compliant
//! Parquet `LogicalType::Variant` groups while preserving all Iceberg manifest metrics.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::RecordBatch;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use bytes::Bytes;
use databend_common_storages_parquet::FileVariantShredPlan;
use futures::future::BoxFuture;
use iceberg::Error as IcebergError;
use iceberg::ErrorKind as IcebergErrorKind;
use iceberg::Result as IcebergResult;
use iceberg::io::FileWrite;
use iceberg::io::OutputFile;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFileBuilder;
use iceberg::spec::DataFileFormat;
use iceberg::spec::Datum;
use iceberg::spec::ListType;
use iceberg::spec::MapType;
use iceberg::spec::NestedFieldRef;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::SchemaRef as IcebergSchemaRef;
use iceberg::spec::SchemaVisitor;
use iceberg::spec::Struct;
use iceberg::spec::StructType;
use iceberg::spec::Type as IcebergType;
use iceberg::spec::visit_schema;
use iceberg::writer::CurrentFileStatus;
use iceberg::writer::file_writer::FileWriter;
use iceberg::writer::file_writer::FileWriterBuilder;
use parquet::arrow::AsyncArrowWriter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::async_writer::AsyncFileWriter as ArrowAsyncFileWriter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;

use crate::meta::v3::IcebergLineageWriteMode;
use crate::meta::v3::iceberg_schema_to_parquet_arrow_schema_with_mode;
use crate::read::predicate::decimal_datum;

/// Bound uncompressed Arrow/Parquet page-encoder + Bloom-bitset memory per open Parquet writer
/// by flushing a compressed Row Group once `in_progress_size()` reaches this cap (`128 MiB` max).
/// Flushing updates `AsyncArrowWriter::bytes_written()` with actual compressed Parquet bytes so
/// `RollingFileWriter` rolls on true compressed file size rather than inflated uncompressed buffers.
const MAX_UNCOMPRESSED_ROW_GROUP_BYTES: usize = 128 << 20;
const MIN_UNCOMPRESSED_ROW_GROUP_BYTES: usize = 64 * 1024;

/// Builder for [`IcebergParquetWriter`], implementing `iceberg::writer::file_writer::FileWriterBuilder`.
#[derive(Clone, Debug)]
pub(crate) struct IcebergParquetWriterBuilder {
    props: WriterProperties,
    schema: IcebergSchemaRef,
    arrow_schema: ArrowSchemaRef,
    sort_order_id: Option<i32>,
    row_group_flush_bytes: usize,
}

impl IcebergParquetWriterBuilder {
    #[cfg(test)]
    pub fn try_new(
        props: WriterProperties,
        schema: IcebergSchemaRef,
    ) -> databend_common_exception::Result<Self> {
        Self::try_new_with_mode(
            props,
            schema,
            IcebergLineageWriteMode::None,
            None,
            MAX_UNCOMPRESSED_ROW_GROUP_BYTES,
        )
    }

    pub fn try_new_with_mode(
        props: WriterProperties,
        schema: IcebergSchemaRef,
        lineage_mode: IcebergLineageWriteMode,
        sort_order_id: Option<i32>,
        target_file_size_bytes: usize,
    ) -> databend_common_exception::Result<Self> {
        let arrow_schema = Arc::new(iceberg_schema_to_parquet_arrow_schema_with_mode(
            schema.as_ref(),
            lineage_mode,
        )?);
        let row_group_flush_bytes = target_file_size_bytes.saturating_mul(2).clamp(
            MIN_UNCOMPRESSED_ROW_GROUP_BYTES,
            MAX_UNCOMPRESSED_ROW_GROUP_BYTES,
        );
        Ok(Self {
            props,
            schema,
            arrow_schema,
            sort_order_id,
            row_group_flush_bytes,
        })
    }
}

impl FileWriterBuilder for IcebergParquetWriterBuilder {
    type R = IcebergParquetWriter;

    async fn build(&self, output_file: OutputFile) -> IcebergResult<Self::R> {
        Ok(IcebergParquetWriter {
            schema: self.schema.clone(),
            arrow_schema: self.arrow_schema.clone(),
            sort_order_id: self.sort_order_id,
            row_group_flush_bytes: self.row_group_flush_bytes,
            shred_plan: None,
            output_file,
            inner_writer: None,
            writer_properties: self.props.clone(),
            current_row_num: 0,
            nan_value_counts: HashMap::new(),
        })
    }
}

pub(crate) struct IcebergParquetWriter {
    schema: IcebergSchemaRef,
    arrow_schema: ArrowSchemaRef,
    sort_order_id: Option<i32>,
    row_group_flush_bytes: usize,
    shred_plan: Option<FileVariantShredPlan>,
    output_file: OutputFile,
    inner_writer: Option<AsyncArrowWriter<IcebergAsyncFileWriter>>,
    writer_properties: WriterProperties,
    current_row_num: usize,
    nan_value_counts: HashMap<i32, u64>,
}

struct IcebergAsyncFileWriter(Option<Box<dyn FileWrite>>);

impl ArrowAsyncFileWriter for IcebergAsyncFileWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let writer = self.0.as_mut().ok_or_else(|| {
                parquet::errors::ParquetError::General("Parquet file writer already closed".into())
            })?;
            writer
                .write(bs)
                .await
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err)))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let Some(mut writer) = self.0.take() else {
                return Err(parquet::errors::ParquetError::General(
                    "Parquet file writer already completed".into(),
                ));
            };
            writer
                .close()
                .await
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err)))
        })
    }
}

impl FileWriter for IcebergParquetWriter {
    async fn write(&mut self, batch: &RecordBatch) -> IcebergResult<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.current_row_num += batch.num_rows();
        accumulate_batch_nan_counts(batch, &mut self.nan_value_counts);

        let (writer, batch_to_write) = if let Some(writer) = &mut self.inner_writer {
            let shredded = self
                .shred_plan
                .as_ref()
                .expect("shred_plan initialized alongside inner_writer")
                .apply(batch)
                .map_err(|err| {
                    IcebergError::new(
                        IcebergErrorKind::Unexpected,
                        format!("Failed to shred Variant batch for Iceberg Parquet writer: {err}"),
                    )
                })?;
            (writer, shredded)
        } else {
            let (plan, shredded) =
                FileVariantShredPlan::discover_and_shred_first_batch(&self.arrow_schema, batch)
                    .map_err(|err| {
                        IcebergError::new(
                            IcebergErrorKind::Unexpected,
                            format!(
                                "Failed to discover Variant shredding schema for Iceberg Parquet writer: {err}"
                            ),
                        )
                    })?;
            let inner = self.output_file.writer().await?;
            let async_writer = IcebergAsyncFileWriter(Some(inner));
            let writer = AsyncArrowWriter::try_new(
                async_writer,
                plan.file_arrow_schema().clone(),
                Some(self.writer_properties.clone()),
            )
            .map_err(|err| {
                IcebergError::new(
                    IcebergErrorKind::Unexpected,
                    "Failed to build Iceberg Parquet writer",
                )
                .with_source(err)
            })?;
            self.shred_plan = Some(plan);
            self.inner_writer = Some(writer);
            (
                self.inner_writer.as_mut().expect("initialized above"),
                shredded,
            )
        };

        writer.write(&batch_to_write).await.map_err(|err| {
            IcebergError::new(
                IcebergErrorKind::Unexpected,
                "Failed to write RecordBatch to Iceberg Parquet writer",
            )
            .with_source(err)
        })?;
        if writer.in_progress_size() >= self.row_group_flush_bytes {
            writer.flush().await.map_err(|err| {
                IcebergError::new(
                    IcebergErrorKind::Unexpected,
                    "Failed to flush Iceberg Parquet row group",
                )
                .with_source(err)
            })?;
        }
        Ok(())
    }

    async fn close(mut self) -> IcebergResult<Vec<DataFileBuilder>> {
        let Some(writer) = self.inner_writer.take() else {
            return Ok(Vec::new());
        };
        let written_size = writer.bytes_written();
        // Wait: `writer.finish()` flushes the footer and returns `ParquetMetaData`; grab total
        // written bytes AFTER `in_progress_size` / footer flush via `finish_into_inner` or inspect!
        // Wait: let's check how `AsyncArrowWriter` reports final bytes written!
        // Look at `iceberg-rust`'s `parquet_writer.rs:536`:
        // `let mut writer = ...; let metadata = writer.finish().await?; let written_size = writer.bytes_written();`
        // `AsyncArrowWriter::finish(&mut self)` takes `&mut self`, so `writer.bytes_written()` AFTER `writer.finish().await?` includes the Parquet footer!
        let mut writer = writer;
        let metadata = writer.finish().await.map_err(|err| {
            IcebergError::new(
                IcebergErrorKind::Unexpected,
                "Failed to finish Iceberg Parquet writer",
            )
            .with_source(err)
        })?;
        let final_written_size = writer.bytes_written().max(written_size);

        if self.current_row_num == 0 {
            let _ = self.output_file.delete().await;
            return Ok(Vec::new());
        }

        let mut builder = build_data_file_from_parquet_metadata(
            self.schema,
            Arc::new(metadata),
            final_written_size,
            self.output_file.location().to_string(),
            self.nan_value_counts,
        )?;
        if let Some(order_id) = self.sort_order_id {
            builder.sort_order_id(order_id);
        }
        Ok(vec![builder])
    }
}

impl CurrentFileStatus for IcebergParquetWriter {
    fn current_file_path(&self) -> String {
        self.output_file.location().to_string()
    }

    fn current_row_num(&self) -> usize {
        self.current_row_num
    }

    fn current_written_size(&self) -> usize {
        self.inner_writer.as_ref().map_or(0, |w| w.bytes_written())
    }
}

#[derive(Default)]
struct ParquetPathFieldIndex {
    exact_leaf_to_id: HashMap<String, i32>,
    variant_prefix_to_id: Vec<(String, i32)>,
    path_stack: Vec<String>,
    current_id: i32,
}

impl ParquetPathFieldIndex {
    fn resolve(&self, parquet_dot_path: &str) -> Option<(i32, bool)> {
        if let Some(&id) = self.exact_leaf_to_id.get(parquet_dot_path) {
            return Some((id, false));
        }
        for (prefix, id) in &self.variant_prefix_to_id {
            if parquet_dot_path
                .strip_prefix(prefix.as_str())
                .is_some_and(|rest| rest.starts_with('.'))
            {
                return Some((*id, true));
            }
        }
        None
    }
}

impl SchemaVisitor for ParquetPathFieldIndex {
    type T = ();

    fn before_struct_field(&mut self, field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.push(field.name.clone());
        self.current_id = field.id;
        Ok(())
    }

    fn after_struct_field(&mut self, _field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.pop();
        Ok(())
    }

    fn before_list_element(&mut self, field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.push(format!("list.{}", field.name));
        self.current_id = field.id;
        Ok(())
    }

    fn after_list_element(&mut self, _field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.pop();
        Ok(())
    }

    fn before_map_key(&mut self, field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.push("key_value.key".to_string());
        self.current_id = field.id;
        Ok(())
    }

    fn after_map_key(&mut self, _field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.pop();
        Ok(())
    }

    fn before_map_value(&mut self, field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.push("key_value.value".to_string());
        self.current_id = field.id;
        Ok(())
    }

    fn after_map_value(&mut self, _field: &NestedFieldRef) -> IcebergResult<()> {
        self.path_stack.pop();
        Ok(())
    }

    fn schema(&mut self, _schema: &IcebergSchema, _value: Self::T) -> IcebergResult<Self::T> {
        Ok(())
    }

    fn field(&mut self, _field: &NestedFieldRef, _value: Self::T) -> IcebergResult<Self::T> {
        Ok(())
    }

    fn r#struct(&mut self, _st: &StructType, _results: Vec<Self::T>) -> IcebergResult<Self::T> {
        Ok(())
    }

    fn list(&mut self, _list: &ListType, _value: Self::T) -> IcebergResult<Self::T> {
        Ok(())
    }

    fn map(&mut self, _map: &MapType, _k: Self::T, _v: Self::T) -> IcebergResult<Self::T> {
        Ok(())
    }

    fn primitive(&mut self, prim: &PrimitiveType) -> IcebergResult<Self::T> {
        let full_path = self.path_stack.join(".");
        if matches!(prim, PrimitiveType::Variant) {
            self.variant_prefix_to_id.push((full_path, self.current_id));
        } else {
            self.exact_leaf_to_id.insert(full_path, self.current_id);
        }
        Ok(())
    }
}

fn build_data_file_from_parquet_metadata(
    schema: IcebergSchemaRef,
    metadata: Arc<ParquetMetaData>,
    written_size: usize,
    file_path: String,
    nan_value_counts: HashMap<i32, u64>,
) -> IcebergResult<DataFileBuilder> {
    let mut path_index = ParquetPathFieldIndex::default();
    visit_schema(&schema, &mut path_index)?;

    let mut column_sizes: HashMap<i32, u64> = HashMap::new();
    let mut value_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_value_counts: HashMap<i32, u64> = HashMap::new();
    let mut lower_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut upper_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut invalid_null_counts: HashSet<i32> = HashSet::new();
    let mut invalid_lower_bounds: HashSet<i32> = HashSet::new();
    let mut invalid_upper_bounds: HashSet<i32> = HashSet::new();

    for rg in metadata.row_groups() {
        for col_chunk in rg.columns() {
            let dot_path = col_chunk.column_descr().path().string();
            let Some((field_id, is_variant_subcolumn)) = path_index.resolve(&dot_path) else {
                continue;
            };

            *column_sizes.entry(field_id).or_default() += col_chunk.compressed_size() as u64;
            if is_variant_subcolumn {
                // Per Iceberg v3 spec, Variant does not record single-value min/max bounds or
                // duplicate sub-leaf value_counts in manifest metrics.
                continue;
            }

            let chunk_num_values = col_chunk.num_values().max(0) as u64;
            *value_counts.entry(field_id).or_default() += chunk_num_values;

            let stats = col_chunk.statistics();
            if let Some(nulls) = stats.and_then(|s| s.null_count_opt()) {
                *null_value_counts.entry(field_id).or_default() += nulls;
            } else if col_chunk.column_descr().max_def_level() == 0 || chunk_num_values == 0 {
                null_value_counts.entry(field_id).or_default();
            } else {
                invalid_null_counts.insert(field_id);
            }

            // An empty or proven all-null chunk contributes no non-null min/max values.
            let has_no_non_null_values = chunk_num_values == 0
                || stats.and_then(|s| s.null_count_opt()) == Some(chunk_num_values);
            if has_no_non_null_values {
                continue;
            }

            let Some(IcebergType::Primitive(prim_ty)) =
                schema.field_by_id(field_id).map(|f| f.field_type.as_ref())
            else {
                invalid_lower_bounds.insert(field_id);
                invalid_upper_bounds.insert(field_id);
                continue;
            };

            if let Some(st) = stats
                && st.min_is_exact()
                && let Some(min_datum) = parquet_stat_bound_as_datum(prim_ty, st, true)
            {
                lower_bounds
                    .entry(field_id)
                    .and_modify(|cur| {
                        if min_datum < *cur {
                            *cur = min_datum.clone();
                        }
                    })
                    .or_insert(min_datum);
            } else {
                invalid_lower_bounds.insert(field_id);
            }

            if let Some(st) = stats
                && st.max_is_exact()
                && let Some(max_datum) = parquet_stat_bound_as_datum(prim_ty, st, false)
            {
                upper_bounds
                    .entry(field_id)
                    .and_modify(|cur| {
                        if max_datum > *cur {
                            *cur = max_datum.clone();
                        }
                    })
                    .or_insert(max_datum);
            } else {
                invalid_upper_bounds.insert(field_id);
            }
        }
    }

    for field_id in invalid_null_counts {
        null_value_counts.remove(&field_id);
    }
    for field_id in invalid_lower_bounds {
        lower_bounds.remove(&field_id);
    }
    for field_id in invalid_upper_bounds {
        upper_bounds.remove(&field_id);
    }

    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::Data)
        .file_path(file_path)
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .record_count(metadata.file_metadata().num_rows() as u64)
        .file_size_in_bytes(written_size as u64)
        .column_sizes(column_sizes)
        .value_counts(value_counts)
        .null_value_counts(null_value_counts)
        .nan_value_counts(nan_value_counts)
        .lower_bounds(lower_bounds)
        .upper_bounds(upper_bounds)
        .split_offsets(Some(
            metadata
                .row_groups()
                .iter()
                .filter_map(|g| g.file_offset())
                .collect(),
        ));
    Ok(builder)
}

fn accumulate_batch_nan_counts(batch: &RecordBatch, nan_counts: &mut HashMap<i32, u64>) {
    fn visit(field: &arrow_schema::Field, arr: &dyn Array, out: &mut HashMap<i32, u64>) {
        let field_id = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .and_then(|s| s.parse::<i32>().ok());
        match arr.data_type() {
            ArrowDataType::Float32 => {
                if let (Some(id), Some(fa)) =
                    (field_id, arr.as_any().downcast_ref::<Float32Array>())
                {
                    let nans = (0..fa.len())
                        .filter(|&i| !fa.is_null(i) && fa.value(i).is_nan())
                        .count() as u64;
                    *out.entry(id).or_default() += nans;
                }
            }
            ArrowDataType::Float64 => {
                if let (Some(id), Some(fa)) =
                    (field_id, arr.as_any().downcast_ref::<Float64Array>())
                {
                    let nans = (0..fa.len())
                        .filter(|&i| !fa.is_null(i) && fa.value(i).is_nan())
                        .count() as u64;
                    *out.entry(id).or_default() += nans;
                }
            }
            ArrowDataType::Struct(children) => {
                if let Some(sa) = arr.as_any().downcast_ref::<arrow_array::StructArray>() {
                    for (cf, col) in children.iter().zip(sa.columns()) {
                        visit(cf.as_ref(), col.as_ref(), out);
                    }
                }
            }
            ArrowDataType::List(elem) => {
                if let Some(la) = arr.as_any().downcast_ref::<arrow_array::ListArray>() {
                    visit(elem.as_ref(), la.values().as_ref(), out);
                }
            }
            ArrowDataType::Map(entries, _) => {
                if let Some(ma) = arr.as_any().downcast_ref::<arrow_array::MapArray>() {
                    visit(entries.as_ref(), ma.entries(), out);
                }
            }
            _ => {}
        }
    }

    for (field, col) in batch.schema().fields().iter().zip(batch.columns()) {
        visit(field.as_ref(), col.as_ref(), nan_counts);
    }
}

fn parquet_stat_bound_as_datum(
    prim_ty: &PrimitiveType,
    stats: &Statistics,
    is_min: bool,
) -> Option<Datum> {
    fn be_signed_bytes_to_i128(bytes: &[u8]) -> Option<i128> {
        if bytes.is_empty() || bytes.len() > 16 {
            return None;
        }
        let sign_fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
        let mut buf = [sign_fill; 16];
        buf[16 - bytes.len()..].copy_from_slice(bytes);
        Some(i128::from_be_bytes(buf))
    }

    match (prim_ty, stats) {
        (PrimitiveType::Boolean, Statistics::Boolean(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::bool(*v))
        }
        (PrimitiveType::Int, Statistics::Int32(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::int(*v))
        }
        (PrimitiveType::Date, Statistics::Int32(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::date(*v))
        }
        (PrimitiveType::Long, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::long(*v))
        }
        (PrimitiveType::Time, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Datum::time_micros(*v).ok()
        }
        (PrimitiveType::Timestamp, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::timestamp_micros(*v))
        }
        (PrimitiveType::Timestamptz, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::timestamptz_micros(*v))
        }
        (PrimitiveType::TimestampNs, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::timestamp_nanos(*v))
        }
        (PrimitiveType::TimestamptzNs, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::timestamptz_nanos(*v))
        }
        (PrimitiveType::Float, Statistics::Float(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::float(*v))
        }
        (PrimitiveType::Double, Statistics::Double(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::double(*v))
        }
        (PrimitiveType::String, Statistics::ByteArray(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            Some(Datum::string(v.as_utf8().ok()?))
        }
        (PrimitiveType::Binary, Statistics::ByteArray(s)) => {
            let bytes = if is_min {
                s.min_bytes_opt()?
            } else {
                s.max_bytes_opt()?
            };
            Some(Datum::binary(bytes.to_vec()))
        }
        (PrimitiveType::Fixed(len), Statistics::FixedLenByteArray(s)) => {
            let bytes = if is_min {
                s.min_bytes_opt()?
            } else {
                s.max_bytes_opt()?
            };
            (bytes.len() == *len as usize).then(|| Datum::fixed(bytes.to_vec()))
        }
        (PrimitiveType::Uuid, Statistics::FixedLenByteArray(s)) => {
            let bytes = if is_min {
                s.min_bytes_opt()?
            } else {
                s.max_bytes_opt()?
            };
            let arr: [u8; 16] = bytes.try_into().ok()?;
            Some(Datum::uuid(uuid::Uuid::from_bytes(arr)))
        }
        (PrimitiveType::Decimal { precision, scale }, Statistics::Int32(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            decimal_datum(i128::from(*v), *precision as u8, *scale as u8)
        }
        (PrimitiveType::Decimal { precision, scale }, Statistics::Int64(s)) => {
            let v = if is_min { s.min_opt()? } else { s.max_opt()? };
            decimal_datum(i128::from(*v), *precision as u8, *scale as u8)
        }
        (PrimitiveType::Decimal { precision, scale }, Statistics::FixedLenByteArray(s)) => {
            let bytes = if is_min {
                s.min_bytes_opt()?
            } else {
                s.max_bytes_opt()?
            };
            decimal_datum(
                be_signed_bytes_to_i128(bytes)?,
                *precision as u8,
                *scale as u8,
            )
        }
        (PrimitiveType::Decimal { precision, scale }, Statistics::ByteArray(s)) => {
            let bytes = if is_min {
                s.min_bytes_opt()?
            } else {
                s.max_bytes_opt()?
            };
            decimal_datum(
                be_signed_bytes_to_i128(bytes)?,
                *precision as u8,
                *scale as u8,
            )
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_array::builder::LargeBinaryBuilder;
    use databend_common_storages_parquet::jsonb_array_to_parquet_variant;
    use databend_common_storages_parquet::parquet_variant_array_to_jsonb;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::NestedField;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    #[tokio::test]
    async fn test_iceberg_parquet_writer_writes_logical_variant_and_primitive_bounds() {
        let ice_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::optional(
                        2,
                        "payload",
                        IcebergType::Primitive(PrimitiveType::Variant),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:///wh/db/t/data/v3-variant-test.parquet";
        let output = file_io.new_output(path).unwrap();
        let builder =
            IcebergParquetWriterBuilder::try_new(WriterProperties::builder().build(), ice_schema)
                .unwrap();
        let mut writer = builder.build(output).await.unwrap();

        let mut jb_builder = LargeBinaryBuilder::new();
        jb_builder.append_value(
            jsonb::parse_owned_jsonb(br#"{"event":"purchase","amount":120}"#)
                .unwrap()
                .as_raw()
                .as_ref(),
        );
        jb_builder.append_null();
        let jb_arr = Arc::new(jb_builder.finish());
        let variant_struct = jsonb_array_to_parquet_variant(jb_arr.as_ref()).unwrap();

        let batch = RecordBatch::try_new(builder.arrow_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![10, 50])),
            variant_struct,
        ])
        .unwrap();
        writer.write(&batch).await.unwrap();
        let mut df_builders = writer.close().await.unwrap();
        assert_eq!(df_builders.len(), 1);
        let df = df_builders.pop().unwrap().build().unwrap();

        assert_eq!(df.record_count(), 2);
        assert_eq!(df.lower_bounds().get(&1), Some(&Datum::long(10)));
        assert_eq!(df.upper_bounds().get(&1), Some(&Datum::long(50)));
        // Variant column records compressed byte size across metadata+value without min/max bounds.
        assert!(df.column_sizes().get(&2).copied().unwrap_or(0) > 0);
        assert!(!df.lower_bounds().contains_key(&2));

        let raw_bytes = file_io.new_input(path).unwrap().read().await.unwrap();
        let pq_reader = ParquetRecordBatchReaderBuilder::try_new(raw_bytes)
            .unwrap()
            .build()
            .unwrap();
        let read_batch = pq_reader.into_iter().next().unwrap().unwrap();
        let decoded_jb = parquet_variant_array_to_jsonb(read_batch.column(1).as_ref()).unwrap();
        let large = decoded_jb
            .as_any()
            .downcast_ref::<arrow_array::LargeBinaryArray>()
            .unwrap();
        assert_eq!(
            jsonb::from_slice(large.value(0)).unwrap().to_string(),
            r#"{"amount":120,"event":"purchase"}"#
        );
        assert!(large.is_null(1));
    }

    #[tokio::test]
    async fn test_multi_row_group_mixed_exact_and_truncated_stats_suppress_partial_bounds() {
        use arrow_array::StringArray;

        let ice_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::optional(2, "name", IcebergType::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .build()
                .unwrap(),
        );

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let path = "memory:///wh/db/t/data/v3-truncated-stats.parquet";
        let output = file_io.new_output(path).unwrap();
        // Row group size 1 + statistics truncate length 4:
        // RG0 ("zzz") has exact stats, while RG1 ("aaaa_long_value") has truncated non-exact stats.
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .set_statistics_truncate_length(Some(4))
            .build();
        let builder = IcebergParquetWriterBuilder::try_new(props, ice_schema).unwrap();
        let mut writer = builder.build(output).await.unwrap();

        let batch = RecordBatch::try_new(builder.arrow_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(StringArray::from(vec![
                Some("zzz"),
                Some("aaaa_long_value"),
            ])),
        ])
        .unwrap();
        writer.write(&batch).await.unwrap();
        let mut df_builders = writer.close().await.unwrap();
        let df = df_builders.pop().unwrap().build().unwrap();

        // Exact integer column keeps full [10, 20] bounds, while string column with one truncated
        // row group must suppress file-level bounds rather than publishing partial ["zzz", "zzz"].
        assert_eq!(df.lower_bounds().get(&1), Some(&Datum::long(10)));
        assert_eq!(df.upper_bounds().get(&1), Some(&Datum::long(20)));
        assert!(!df.lower_bounds().contains_key(&2));
        assert!(!df.upper_bounds().contains_key(&2));
    }
}
