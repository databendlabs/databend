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

//! Row-oriented single-row-group Parquet writer with incremental per-leaf page draining and
//! S3 non-contiguous multipart part-number planning.
//!
//! Built on the public low-level `parquet` API (`PageWriter`, `SerializedPageWriter`,
//! `get_column_writer`, `GenericColumnWriter<ByteArrayEncoder>`, `write_leaf_column`,
//! `write_byte_array_column`) so flushed data pages can be drained per leaf as blocks arrive,
//! while dictionary pages are kept separately and placed at the start of each column at finish.
//!
//! [`ColumnMultipartPlanner`] assigns non-contiguous S3 part-number ranges to large candidate
//! columns, keeping a 5 MiB head reserve (for the earliest uploading column) and a 5 MiB tail
//! reserve (for every uploading column) so every non-final S3 part satisfies the 5 MiB minimum.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::arrow_writer::ArrowLeafColumn;
use parquet::arrow::arrow_writer::ByteArrayEncoder;
use parquet::arrow::arrow_writer::compute_leaves;
use parquet::arrow::arrow_writer::write_byte_array_column;
use parquet::arrow::arrow_writer::write_leaf_column;
use parquet::basic::PageType;
use parquet::column::page::CompressedPage;
use parquet::column::page::PageWriteSpec;
use parquet::column::page::PageWriter;
use parquet::column::writer::ColumnCloseResult;
use parquet::column::writer::ColumnWriter;
use parquet::column::writer::GenericColumnWriter;
use parquet::column::writer::get_column_writer;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterPropertiesPtr;
use parquet::file::writer::SerializedPageWriter;
use parquet::file::writer::TrackedWrite;
use parquet::schema::types::SchemaDescPtr;

use super::SerializedParquet;
use super::block::PARQUET_MAGIC;
use super::block::ParquetAssembler;
use super::block::for_each_bounded_slice;
use super::bulk::LeafEncoderKind;
use super::bulk::classify_schema;

/// AWS S3 minimum part size for every non-final multipart upload part (5 MiB).
const S3_MIN_PART_SIZE: usize = 5 * 1024 * 1024;
/// AWS S3 maximum size for any single multipart upload part (5 GiB).
const S3_MAX_PART_SIZE: usize = 5 * 1024 * 1024 * 1024;
/// AWS S3 maximum part number (valid range: 1..=10_000).
const S3_MAX_PART_NUMBER: u16 = 10_000;
/// Default cap on candidate columns receiving reserved part-number ranges.
const DEFAULT_MAX_CANDIDATES: usize = 1_000;

#[derive(Default)]
struct StreamingLeafSink {
    /// Serialized dictionary page(s) (header + compressed data), always emitted before data pages.
    dict_bytes: Vec<Bytes>,
    dict_len: usize,
    /// Flushed data pages (header + compressed data) not yet drained for early upload.
    data_chunks: VecDeque<Bytes>,
    /// Sum of lengths currently sitting in `data_chunks`.
    buffered_data_bytes: usize,
    /// Total data-page bytes written across the lifetime of this leaf (drained + buffered).
    total_data_len: usize,
    /// Total serialized bytes written (`dict_len + total_data_len`), used as synthetic page offset.
    total_written: usize,
}

type SharedLeafSink = Arc<Mutex<StreamingLeafSink>>;

struct StreamingPageWriter {
    sink: SharedLeafSink,
}

impl PageWriter for StreamingPageWriter {
    fn write_page(&mut self, page: CompressedPage) -> parquet::errors::Result<PageWriteSpec> {
        let is_dict = page.page_type() == PageType::DICTIONARY_PAGE;
        let mut raw = TrackedWrite::new(Vec::<u8>::with_capacity(page.compressed_size() + 64));
        let mut spec = SerializedPageWriter::new(&mut raw).write_page(page)?;
        let bytes = Bytes::from(raw.into_inner()?);
        let len = bytes.len();

        let mut sink = self.sink.lock().unwrap();
        spec.offset = sink.total_written as u64;
        sink.total_written += len;
        if is_dict {
            if !bytes.is_empty() {
                sink.dict_bytes.push(bytes);
                sink.dict_len += len;
            }
        } else if !bytes.is_empty() {
            sink.data_chunks.push_back(bytes);
            sink.buffered_data_bytes += len;
            sink.total_data_len += len;
        }
        Ok(spec)
    }

    fn close(&mut self) -> parquet::errors::Result<()> {
        Ok(())
    }
}

enum StreamingLeafWriter {
    ByteArray(GenericColumnWriter<'static, ByteArrayEncoder>),
    Column(ColumnWriter<'static>),
}

impl StreamingLeafWriter {
    fn write(&mut self, leaf: &ArrowLeafColumn) -> Result<()> {
        match self {
            StreamingLeafWriter::ByteArray(writer) => {
                write_byte_array_column(writer, leaf)?;
            }
            StreamingLeafWriter::Column(writer) => {
                write_leaf_column(writer, leaf)?;
            }
        }
        Ok(())
    }

    fn close(self) -> Result<ColumnCloseResult> {
        let close = match self {
            StreamingLeafWriter::ByteArray(writer) => writer.close()?,
            StreamingLeafWriter::Column(writer) => writer.close()?,
        };
        Ok(close)
    }
}

struct StreamingColumnState {
    column_writers: Vec<StreamingLeafWriter>,
    sinks: Vec<SharedLeafSink>,
    parquet_schema: SchemaDescPtr,
}

/// Row-oriented single-row-group Parquet writer that captures each leaf's flushed pages in a
/// drainable buffer so large columns can be uploaded to S3 while the block is still building.
pub struct StreamingParquetWriter {
    arrow_schema: Arc<Schema>,
    props: WriterPropertiesPtr,
    state: Option<StreamingColumnState>,
    num_rows: usize,
}

impl StreamingParquetWriter {
    pub fn new(arrow_schema: Arc<Schema>, props: WriterPropertiesPtr) -> Self {
        Self {
            arrow_schema,
            props,
            state: None,
            num_rows: 0,
        }
    }

    fn ensure_state(&mut self) -> Result<&mut StreamingColumnState> {
        if self.state.is_none() {
            let parquet_schema = ArrowSchemaConverter::new()
                .with_coerce_types(self.props.coerce_types())
                .convert(&self.arrow_schema)?;
            let leaf_kinds = classify_schema(&self.arrow_schema);
            if leaf_kinds.len() != parquet_schema.num_columns() {
                return Err(ErrorCode::Internal(format!(
                    "streaming parquet leaf count mismatch: arrow schema has {} leaves, parquet schema has {}",
                    leaf_kinds.len(),
                    parquet_schema.num_columns()
                )));
            }

            let mut column_writers = Vec::with_capacity(leaf_kinds.len());
            let mut sinks = Vec::with_capacity(leaf_kinds.len());
            for (desc, kind) in parquet_schema.columns().iter().zip(leaf_kinds) {
                let sink = Arc::new(Mutex::new(StreamingLeafSink::default()));
                let page_writer: Box<dyn PageWriter> =
                    Box::new(StreamingPageWriter { sink: sink.clone() });
                let writer = match kind {
                    LeafEncoderKind::ByteArray => StreamingLeafWriter::ByteArray(
                        GenericColumnWriter::<ByteArrayEncoder>::new(
                            desc.clone(),
                            self.props.clone(),
                            page_writer,
                        ),
                    ),
                    LeafEncoderKind::Column => StreamingLeafWriter::Column(get_column_writer(
                        desc.clone(),
                        self.props.clone(),
                        page_writer,
                    )),
                };
                column_writers.push(writer);
                sinks.push(sink);
            }

            self.state = Some(StreamingColumnState {
                column_writers,
                sinks,
                parquet_schema: Arc::new(parquet_schema),
            });
        }
        Ok(self.state.as_mut().unwrap())
    }

    pub fn write_block(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        let num_rows = block.num_rows();
        let arrow_schema = self.arrow_schema.clone();
        let batch = block.to_record_batch_with_arrow_schema(&arrow_schema)?;
        for_each_bounded_slice(&batch, |chunk| {
            self.write_record_batch(&arrow_schema, chunk)
        })?;
        self.num_rows += num_rows;
        Ok(())
    }

    fn write_record_batch(&mut self, arrow_schema: &Schema, batch: &RecordBatch) -> Result<()> {
        let state = self.ensure_state()?;
        let mut writers = state.column_writers.iter_mut();
        for (field, column) in arrow_schema.fields().iter().zip(batch.columns()) {
            for leaf_column in compute_leaves(field, column)? {
                let writer = writers.next().ok_or_else(|| {
                    ErrorCode::Internal("more leaf columns than the schema declares")
                })?;
                writer.write(&leaf_column)?;
            }
        }
        Ok(())
    }

    /// Total compressed bytes flushed across all leaves (both drained/uploaded and still buffered).
    pub fn compressed_size(&self) -> usize {
        self.state.as_ref().map_or(0, |state| {
            state
                .sinks
                .iter()
                .map(|sink| sink.lock().unwrap().total_written)
                .sum()
        })
    }

    /// Returns `(buffered_data_bytes, total_written_bytes)` for each leaf in file order.
    pub fn leaf_sizes(&self) -> Vec<(usize, usize)> {
        self.state.as_ref().map_or_else(Vec::new, |state| {
            state
                .sinks
                .iter()
                .map(|sink| {
                    let guard = sink.lock().unwrap();
                    (guard.buffered_data_bytes, guard.total_written)
                })
                .collect()
        })
    }

    /// Drain exactly `exact_len` bytes from the front of `leaf`'s flushed data-page buffer.
    pub fn take_leaf_data(&mut self, leaf: usize, exact_len: usize) -> Result<Vec<Bytes>> {
        if exact_len == 0 {
            return Ok(Vec::new());
        }
        let state = self.state.as_mut().ok_or_else(|| {
            ErrorCode::Internal("streaming parquet writer has no initialized state")
        })?;
        let mut sink = state.sinks[leaf].lock().unwrap();
        if sink.buffered_data_bytes < exact_len {
            return Err(ErrorCode::Internal(format!(
                "leaf {} has only {} buffered bytes, cannot take {}",
                leaf, sink.buffered_data_bytes, exact_len
            )));
        }

        let mut remaining = exact_len;
        let mut out = Vec::new();
        while remaining > 0 {
            let front = sink
                .data_chunks
                .front_mut()
                .ok_or_else(|| ErrorCode::Internal("streaming leaf data_chunks underflow"))?;
            if front.len() <= remaining {
                let chunk = sink.data_chunks.pop_front().unwrap();
                remaining -= chunk.len();
                if !chunk.is_empty() {
                    out.push(chunk);
                }
            } else {
                let chunk = front.split_to(remaining);
                remaining = 0;
                out.push(chunk);
            }
        }
        sink.buffered_data_bytes -= exact_len;
        Ok(out)
    }

    /// Close all column writers and return the remaining per-leaf bytes + close results.
    pub fn finish(mut self) -> Result<FinishedStreamingParquet> {
        self.ensure_state()?;
        let StreamingParquetWriter {
            arrow_schema,
            props,
            state,
            num_rows,
        } = self;
        let StreamingColumnState {
            column_writers,
            sinks,
            parquet_schema,
        } = state.unwrap();

        let mut leaves = Vec::with_capacity(column_writers.len());
        for (writer, sink_arc) in column_writers.into_iter().zip(sinks) {
            let close = writer.close()?;
            let sink = Arc::try_unwrap(sink_arc)
                .map_err(|_| ErrorCode::Internal("streaming leaf sink still referenced on finish"))?
                .into_inner()
                .unwrap();
            leaves.push(FinishedStreamingLeaf {
                dict_bytes: sink.dict_bytes,
                dict_len: sink.dict_len,
                remaining_data: sink.data_chunks.into_iter().collect(),
                remaining_data_len: sink.buffered_data_bytes,
                total_data_len: sink.total_data_len,
                close,
            });
        }

        Ok(FinishedStreamingParquet {
            leaves,
            arrow_schema,
            parquet_schema,
            props,
            num_rows,
        })
    }
}

pub struct FinishedStreamingLeaf {
    dict_bytes: Vec<Bytes>,
    dict_len: usize,
    remaining_data: Vec<Bytes>,
    remaining_data_len: usize,
    total_data_len: usize,
    close: ColumnCloseResult,
}

/// Closed leaf chunks ready either for single-PUT assembly or multipart gap-run assembly.
pub struct FinishedStreamingParquet {
    leaves: Vec<FinishedStreamingLeaf>,
    arrow_schema: Arc<Schema>,
    parquet_schema: SchemaDescPtr,
    props: WriterPropertiesPtr,
    num_rows: usize,
}

impl FinishedStreamingParquet {
    /// Compute exact absolute column offsets across all leaves and serialize the Parquet footer.
    /// Returns `(footer_bytes, metadata, total_file_size)`.
    pub fn build_footer(&self) -> Result<(Bytes, ParquetMetaData, u64)> {
        let mut assembler = ParquetAssembler::new(self.parquet_schema.clone(), self.leaves.len());
        for leaf in &self.leaves {
            assembler.push_column_metadata(
                &leaf.close.metadata,
                leaf.dict_len,
                leaf.total_data_len,
            )?;
        }
        let data_end_offset = assembler.file_offset();
        let (footer, metadata) =
            assembler.finish(&self.arrow_schema, &self.props, self.num_rows)?;
        let total_file_size = data_end_offset + footer.len() as u64;
        Ok((footer, metadata, total_file_size))
    }

    /// Assemble a complete single-PUT Parquet payload when no bytes were drained early.
    pub fn into_single_put(self) -> Result<SerializedParquet> {
        for (idx, leaf) in self.leaves.iter().enumerate() {
            if leaf.remaining_data_len != leaf.total_data_len {
                return Err(ErrorCode::Internal(format!(
                    "leaf {} already drained {} bytes; cannot assemble single-PUT payload",
                    idx,
                    leaf.total_data_len - leaf.remaining_data_len
                )));
            }
        }
        let (footer, metadata, _) = self.build_footer()?;
        let mut payload = Vec::with_capacity(self.leaves.len() * 2 + 2);
        payload.push(Bytes::from_static(PARQUET_MAGIC));
        for leaf in self.leaves {
            payload.extend(leaf.dict_bytes);
            payload.extend(leaf.remaining_data);
        }
        payload.push(footer);
        Ok(SerializedParquet { payload, metadata })
    }
}

/// Configuration for [`ColumnMultipartPlanner`]. Production callers use [`Default::default`]
/// (AWS S3 limits: 5 MiB min part, 5 GiB max part, 10,000 max part number).
#[derive(Clone, Copy, Debug)]
pub struct ColumnMultipartConfig {
    pub min_part_size: usize,
    pub max_part_size: usize,
    pub max_part_number: u16,
    pub max_candidates: usize,
}

impl Default for ColumnMultipartConfig {
    fn default() -> Self {
        Self {
            min_part_size: S3_MIN_PART_SIZE,
            max_part_size: S3_MAX_PART_SIZE,
            max_part_number: S3_MAX_PART_NUMBER,
            max_candidates: DEFAULT_MAX_CANDIDATES,
        }
    }
}

/// One part scheduled for S3 `UploadPart` at an explicit `part_number`.
#[derive(Debug)]
pub struct PlannedPart {
    pub part_number: u16,
    pub chunks: Vec<Bytes>,
    pub size: usize,
}

struct CandidateColumn {
    leaf_idx: usize,
    /// Part number `s_i` used when releasing `head_reserve` after an earlier column starts uploading.
    head_part: u16,
    /// Next available early-upload part number in `s_i+1 ..= e_i`.
    next_part: u16,
    /// Last early-upload part number `e_i` for this candidate.
    end_part: u16,
    /// Part number `g_i = e_i + 1` for the gap run following this candidate at finish.
    gap_part: u16,
    /// Target size `P_i >= min_part_size` for each early-uploaded part.
    part_size: usize,
    /// Whether this candidate has scheduled at least one early-uploaded part.
    has_uploaded: bool,
    /// Whether `head_part` (`s_i`) was used to release a previous head reserve.
    head_released: bool,
    /// First `min_part_size` bytes held back while this is the earliest uploading column in file order.
    head_reserve: Option<Vec<Bytes>>,
}

impl CandidateColumn {
    /// Lowest part number already emitted for this uploading candidate.
    fn first_uploaded_part(&self) -> u16 {
        if self.head_released {
            self.head_part
        } else {
            self.head_part + 1
        }
    }
}

/// Pure, IO-free S3 non-contiguous part-number planner for [`StreamingParquetWriter`].
pub struct ColumnMultipartPlanner {
    config: ColumnMultipartConfig,
    candidates: Option<Vec<CandidateColumn>>,
    assigned_parts: HashSet<u16>,
    early_uploaded_bytes: u64,
    any_uploaded: bool,
}

impl ColumnMultipartPlanner {
    pub fn new(config: ColumnMultipartConfig) -> Self {
        Self {
            config,
            candidates: None,
            assigned_parts: HashSet::new(),
            early_uploaded_bytes: 0,
            any_uploaded: false,
        }
    }

    pub fn has_uploaded(&self) -> bool {
        self.any_uploaded
    }

    fn alloc_part_number(&mut self, part_number: u16) -> Result<u16> {
        if part_number == 0 || part_number > self.config.max_part_number {
            return Err(ErrorCode::Internal(format!(
                "multipart part number {} out of valid range 1..={}",
                part_number, self.config.max_part_number
            )));
        }
        if !self.assigned_parts.insert(part_number) {
            return Err(ErrorCode::Internal(format!(
                "duplicate multipart part number {} assigned",
                part_number
            )));
        }
        Ok(part_number)
    }

    fn init_candidates(&mut self, leaf_sizes: &[(usize, usize)], est_scale: f64) {
        let min_part = self.config.min_part_size;
        let max_part = self.config.max_part_size;
        let max_part_num = self.config.max_part_number as usize;
        // Reserve part 1 for the file header run; each candidate needs at least (s_i, 1 data part, g_i).
        let max_by_parts = max_part_num.saturating_sub(1) / 3;
        let max_candidates = self.config.max_candidates.min(max_by_parts);
        if max_candidates == 0 || min_part == 0 || max_part < min_part {
            self.candidates = Some(Vec::new());
            return;
        }

        let scale = if est_scale.is_finite() && est_scale > 1.0 {
            est_scale
        } else {
            1.0
        };
        let threshold = min_part.saturating_mul(2);
        let trigger = min_part.saturating_mul(3);

        // Collect (leaf_idx, estimated_final_bytes, current_buffered_bytes).
        let mut selected: Vec<(usize, usize, usize)> = leaf_sizes
            .iter()
            .enumerate()
            .filter_map(|(leaf_idx, &(buffered, total))| {
                let est = ((total as f64) * scale).ceil();
                let est_bytes = if est.is_finite() && est >= 0.0 {
                    (est as u128).min(usize::MAX as u128) as usize
                } else {
                    total
                };
                let est_bytes = est_bytes.max(buffered);
                if est_bytes >= threshold || buffered >= trigger {
                    Some((leaf_idx, est_bytes, buffered))
                } else {
                    None
                }
            })
            .collect();

        if selected.is_empty() {
            self.candidates = Some(Vec::new());
            return;
        }

        if selected.len() > max_candidates {
            // Keep the largest estimated columns; tie-break by buffered desc, then leaf order.
            selected.sort_by(|a, b| {
                b.1.cmp(&a.1)
                    .then_with(|| b.2.cmp(&a.2))
                    .then(a.0.cmp(&b.0))
            });
            selected.truncate(max_candidates);
        }
        // Candidates must stay strictly sorted in Parquet leaf order so part numbers ascend with file order.
        selected.sort_by_key(|&(leaf_idx, _, _)| leaf_idx);

        let k = selected.len();
        let available_data_parts = max_part_num - 1 - 2 * k;
        let extra_parts = available_data_parts - k;

        let total_est: u128 = selected.iter().map(|&(_, est, _)| est.max(1) as u128).sum();
        let mut range_lens = vec![1usize; k];
        let mut assigned_extra = 0usize;
        let mut remainders: Vec<(u128, usize)> = Vec::with_capacity(k);

        for (i, &(_, est, _)) in selected.iter().enumerate() {
            let weight = est.max(1) as u128;
            let num = (extra_parts as u128) * weight;
            let share = (num / total_est) as usize;
            let rem = num % total_est;
            range_lens[i] += share;
            assigned_extra += share;
            remainders.push((rem, i));
        }

        let leftover = extra_parts - assigned_extra;
        if leftover > 0 {
            remainders.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            for &(_, idx) in remainders.iter().take(leftover) {
                range_lens[idx] += 1;
            }
        }

        let mut cursor: u16 = 2;
        let mut candidates = Vec::with_capacity(k);
        for (&(leaf_idx, est_bytes, _), range_len) in selected.iter().zip(range_lens) {
            let head_part = cursor;
            let next_part = head_part + 1;
            let end_part = head_part + (range_len as u16);
            let gap_part = end_part + 1;
            cursor = gap_part.saturating_add(1);

            // Apply 2x headroom so moderate estimate drift does not exhaust the range early.
            let with_headroom = est_bytes.saturating_mul(2).div_ceil(range_len);
            let part_size = with_headroom.max(min_part).min(max_part);

            candidates.push(CandidateColumn {
                leaf_idx,
                head_part,
                next_part,
                end_part,
                gap_part,
                part_size,
                has_uploaded: false,
                head_released: false,
                head_reserve: None,
            });
        }

        self.candidates = Some(candidates);
    }

    /// Inspect flushed per-leaf buffers and cut any parts eligible for early upload.
    ///
    /// Multipart planning is lazy: nothing is allocated or returned until at least one leaf
    /// accumulates enough bytes to hold its head/tail reserve plus one uploadable part.
    pub fn plan_early_parts(
        &mut self,
        writer: &mut StreamingParquetWriter,
        est_scale: f64,
    ) -> Result<Vec<PlannedPart>> {
        let leaf_sizes = writer.leaf_sizes();
        if leaf_sizes.is_empty() {
            return Ok(Vec::new());
        }

        let min_part = self.config.min_part_size;
        if self.candidates.is_none() {
            let trigger = min_part.saturating_mul(3);
            if !leaf_sizes.iter().any(|&(buffered, _)| buffered >= trigger) {
                return Ok(Vec::new());
            }
            self.init_candidates(&leaf_sizes, est_scale);
        }

        let mut planned = Vec::new();
        let num_candidates = self.candidates.as_ref().map_or(0, Vec::len);
        let mut earlier_uploaded = false;

        for idx in 0..num_candidates {
            let (leaf_idx, part_size, has_uploaded, next_part, end_part) = {
                let c = &self.candidates.as_ref().unwrap()[idx];
                (
                    c.leaf_idx,
                    c.part_size,
                    c.has_uploaded,
                    c.next_part,
                    c.end_part,
                )
            };
            let mut buffered = leaf_sizes[leaf_idx].0;

            if !has_uploaded && next_part <= end_part {
                if earlier_uploaded {
                    // An earlier column already uploaded and retains a >= min_part tail reserve,
                    // so the gap run before this column already meets the minimum size.
                    if buffered >= part_size.saturating_add(min_part) {
                        let chunks = writer.take_leaf_data(leaf_idx, part_size)?;
                        let part_number = self.alloc_part_number(next_part)?;
                        let c = &mut self.candidates.as_mut().unwrap()[idx];
                        c.next_part += 1;
                        c.has_uploaded = true;
                        self.any_uploaded = true;
                        self.early_uploaded_bytes += part_size as u64;
                        buffered -= part_size;
                        planned.push(PlannedPart {
                            part_number,
                            chunks,
                            size: part_size,
                        });
                    }
                } else if buffered >= part_size.saturating_add(min_part.saturating_mul(2)) {
                    // Earliest uploading column in file order: hold back `min_part` at its head
                    // so Part 1 (PAR1 + preceding columns + dict + head) is always >= min_part.
                    let head_chunks = writer.take_leaf_data(leaf_idx, min_part)?;
                    let chunks = writer.take_leaf_data(leaf_idx, part_size)?;
                    let part_number = self.alloc_part_number(next_part)?;
                    {
                        let c = &mut self.candidates.as_mut().unwrap()[idx];
                        c.head_reserve = Some(head_chunks);
                        c.next_part += 1;
                        c.has_uploaded = true;
                    }
                    self.any_uploaded = true;
                    self.early_uploaded_bytes += part_size as u64;
                    buffered -= min_part + part_size;
                    planned.push(PlannedPart {
                        part_number,
                        chunks,
                        size: part_size,
                    });

                    // Any later column that previously held a head reserve is no longer the
                    // earliest uploading column; release its head reserve immediately at `s_j`.
                    for later_idx in (idx + 1)..num_candidates {
                        let released = {
                            let later = &mut self.candidates.as_mut().unwrap()[later_idx];
                            later
                                .head_reserve
                                .take()
                                .map(|chunks| (later.head_part, chunks))
                        };
                        if let Some((head_part, chunks)) = released {
                            let part_number = self.alloc_part_number(head_part)?;
                            self.candidates.as_mut().unwrap()[later_idx].head_released = true;
                            self.early_uploaded_bytes += min_part as u64;
                            planned.push(PlannedPart {
                                part_number,
                                chunks,
                                size: min_part,
                            });
                        }
                    }
                }
            }

            // Drain any additional full parts while keeping at least `min_part` tail reserve.
            loop {
                let (is_up, cur_next, cur_end) = {
                    let c = &self.candidates.as_ref().unwrap()[idx];
                    (c.has_uploaded, c.next_part, c.end_part)
                };
                if !is_up || cur_next > cur_end || buffered < part_size.saturating_add(min_part) {
                    break;
                }
                let chunks = writer.take_leaf_data(leaf_idx, part_size)?;
                let part_number = self.alloc_part_number(cur_next)?;
                self.candidates.as_mut().unwrap()[idx].next_part += 1;
                self.early_uploaded_bytes += part_size as u64;
                buffered -= part_size;
                planned.push(PlannedPart {
                    part_number,
                    chunks,
                    size: part_size,
                });
            }

            if self.candidates.as_ref().unwrap()[idx].has_uploaded {
                earlier_uploaded = true;
            }
        }

        debug_assert!(
            self.candidates.as_ref().is_none_or(|cands| {
                cands.iter().filter(|c| c.head_reserve.is_some()).count() <= 1
            }),
            "at most one candidate may hold a head reserve"
        );

        Ok(planned)
    }

    /// Build the final gap-run parts (including `PAR1`, dictionary pages, tails, non-candidate
    /// columns, and the recalculated Parquet footer) once all writers have been closed.
    ///
    /// Must only be called when [`Self::has_uploaded`] is true.
    pub fn finish_parts(
        mut self,
        finished: FinishedStreamingParquet,
    ) -> Result<(Vec<PlannedPart>, ParquetMetaData, u64)> {
        if !self.any_uploaded {
            return Err(ErrorCode::Internal(
                "finish_parts called when no early multipart parts were scheduled",
            ));
        }

        let (footer_bytes, metadata, total_file_size) = finished.build_footer()?;
        let mut leaves: Vec<Option<FinishedStreamingLeaf>> =
            finished.leaves.into_iter().map(Some).collect();

        let mut uploaded: Vec<CandidateColumn> = self
            .candidates
            .take()
            .unwrap_or_default()
            .into_iter()
            .filter(|c| c.has_uploaded)
            .collect();
        if uploaded.is_empty() {
            return Err(ErrorCode::Internal(
                "no uploading candidates recorded during multipart finish",
            ));
        }

        let mut final_parts = Vec::with_capacity(uploaded.len() + 1);
        let mut final_bytes: u64 = 0;

        // Leading run: PAR1 + leaves before uploaded[0] + uploaded[0]'s dict page + uploaded[0]'s head reserve.
        {
            let first_leaf = uploaded[0].leaf_idx;
            let head_reserve = uploaded[0].head_reserve.take().ok_or_else(|| {
                ErrorCode::Internal("earliest uploading candidate is missing its head reserve")
            })?;
            let mut chunks = Vec::new();
            let mut size = PARQUET_MAGIC.len();
            chunks.push(Bytes::from_static(PARQUET_MAGIC));

            for slot in &mut leaves[..first_leaf] {
                let leaf = slot.take().unwrap();
                size += leaf.dict_len + leaf.remaining_data_len;
                chunks.extend(leaf.dict_bytes);
                chunks.extend(leaf.remaining_data);
            }

            let first = leaves[first_leaf].as_mut().unwrap();
            size += first.dict_len;
            chunks.extend(std::mem::take(&mut first.dict_bytes));
            first.dict_len = 0;

            let head_len: usize = head_reserve.iter().map(Bytes::len).sum();
            size += head_len;
            chunks.extend(head_reserve);

            let range_end = uploaded[0].first_uploaded_part() - 1;
            final_bytes +=
                self.emit_run_parts(chunks, size, 1, range_end, 1, false, &mut final_parts)?;
        }

        // Gap runs after each uploading candidate; the last gap run includes the footer.
        for k in 0..uploaded.len() {
            if k > 0 && uploaded[k].head_reserve.is_some() {
                return Err(ErrorCode::Internal(
                    "non-first uploading candidate still holds an unreleased head reserve",
                ));
            }
            let cur_leaf_idx = uploaded[k].leaf_idx;
            let is_last = k + 1 == uploaded.len();
            let next_leaf_end = if is_last {
                leaves.len()
            } else {
                uploaded[k + 1].leaf_idx
            };

            let mut chunks = Vec::new();
            let mut size = 0usize;

            let cur_leaf = leaves[cur_leaf_idx].take().unwrap();
            debug_assert_eq!(cur_leaf.dict_len, 0);
            size += cur_leaf.remaining_data_len;
            chunks.extend(cur_leaf.remaining_data);

            for slot in &mut leaves[(cur_leaf_idx + 1)..next_leaf_end] {
                let leaf = slot.take().unwrap();
                size += leaf.dict_len + leaf.remaining_data_len;
                chunks.extend(leaf.dict_bytes);
                chunks.extend(leaf.remaining_data);
            }

            if !is_last {
                let next_leaf = leaves[next_leaf_end].as_mut().unwrap();
                size += next_leaf.dict_len;
                chunks.extend(std::mem::take(&mut next_leaf.dict_bytes));
                next_leaf.dict_len = 0;
            } else {
                size += footer_bytes.len();
                chunks.push(footer_bytes.clone());
            }

            let range_start = uploaded[k].next_part;
            let range_end = if is_last {
                self.config.max_part_number
            } else {
                uploaded[k + 1].first_uploaded_part() - 1
            };
            let preferred_single = uploaded[k].gap_part;
            final_bytes += self.emit_run_parts(
                chunks,
                size,
                range_start,
                range_end,
                preferred_single,
                is_last,
                &mut final_parts,
            )?;
        }

        if leaves.iter().any(Option::is_some) {
            return Err(ErrorCode::Internal(
                "unconsumed leaf remained after multipart finish assembly",
            ));
        }
        if self.early_uploaded_bytes + final_bytes != total_file_size {
            return Err(ErrorCode::Internal(format!(
                "multipart total bytes {} (early={}, final={}) != expected parquet file size {}",
                self.early_uploaded_bytes + final_bytes,
                self.early_uploaded_bytes,
                final_bytes,
                total_file_size
            )));
        }

        Ok((final_parts, metadata, total_file_size))
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_run_parts(
        &mut self,
        chunks: Vec<Bytes>,
        total_size: usize,
        range_start: u16,
        range_end_inclusive: u16,
        preferred_single_part: u16,
        is_last_run: bool,
        out: &mut Vec<PlannedPart>,
    ) -> Result<u64> {
        let min_part = self.config.min_part_size;
        let max_part = self.config.max_part_size;

        if !is_last_run && total_size < min_part {
            return Err(ErrorCode::Internal(format!(
                "multipart non-final run at part {} is {} bytes, below minimum {}",
                preferred_single_part, total_size, min_part
            )));
        }

        if total_size <= max_part {
            let part_number = self.alloc_part_number(preferred_single_part)?;
            out.push(PlannedPart {
                part_number,
                chunks,
                size: total_size,
            });
            return Ok(total_size as u64);
        }

        // Run exceeds `max_part`: choose the minimum part count `n = ceil(total_size / max_part)`
        // and distribute bytes evenly across those `n` parts (for non-final runs, this finds a
        // valid split whenever one exists, e.g. 9 with min=3, max=4 -> 3+3+3).
        let num_parts = total_size.div_ceil(max_part);
        let cut_sizes: Vec<usize> = if is_last_run {
            let mut cuts = Vec::with_capacity(num_parts);
            let mut remaining = total_size;
            while remaining > max_part {
                cuts.push(max_part);
                remaining -= max_part;
            }
            cuts.push(remaining);
            cuts
        } else {
            let base = total_size / num_parts;
            let rem = total_size % num_parts;
            if base < min_part {
                return Err(ErrorCode::Internal(format!(
                    "cannot split non-final multipart run of {} bytes into {} parts within [{}, {}]",
                    total_size, num_parts, min_part, max_part
                )));
            }
            (0..num_parts)
                .map(|i| base + usize::from(i < rem))
                .collect()
        };

        let available = (range_end_inclusive.saturating_sub(range_start) as usize) + 1;
        if range_start > range_end_inclusive || cut_sizes.len() > available {
            return Err(ErrorCode::Internal(format!(
                "multipart run of {} bytes needs {} parts, but only {} free part numbers ({}..={}) remain",
                total_size,
                cut_sizes.len(),
                if range_start > range_end_inclusive {
                    0
                } else {
                    available
                },
                range_start,
                range_end_inclusive
            )));
        }

        let mut queue: VecDeque<Bytes> = chunks.into();
        for (i, cut_len) in cut_sizes.into_iter().enumerate() {
            let part_number = self.alloc_part_number(range_start + i as u16)?;
            let mut part_chunks = Vec::new();
            let mut need = cut_len;
            while need > 0 {
                let front = queue
                    .front_mut()
                    .ok_or_else(|| ErrorCode::Internal("run chunk queue underflow"))?;
                if front.len() <= need {
                    let c = queue.pop_front().unwrap();
                    need -= c.len();
                    if !c.is_empty() {
                        part_chunks.push(c);
                    }
                } else {
                    part_chunks.push(front.split_to(need));
                    need = 0;
                }
            }
            out.push(PlannedPart {
                part_number,
                chunks: part_chunks,
                size: cut_len,
            });
        }
        Ok(total_size as u64)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use parquet::file::properties::WriterVersion;

    use super::*;
    use crate::parquet_writer::BlockParquetWriter;
    use crate::parquet_writer::test_util::assert_blocks_eq;
    use crate::parquet_writer::test_util::read_back;
    use crate::parquet_writer::test_util::sample_block;
    use crate::parquet_writer::test_util::sample_schema;
    use crate::parquet_writer::test_util::wide_block;
    use crate::parquet_writer::test_util::wide_schema;

    /// In-memory S3 multipart simulator enforcing AWS S3 non-contiguous part invariants:
    /// unique part numbers in 1..=max_part_number, non-final parts >= min_part_size,
    /// every part <= max_part_size, and strictly ascending order on complete.
    struct FakeS3Multipart {
        config: ColumnMultipartConfig,
        parts: BTreeMap<u16, Vec<u8>>,
        aborted: bool,
    }

    impl FakeS3Multipart {
        fn new(config: ColumnMultipartConfig) -> Self {
            Self {
                config,
                parts: BTreeMap::new(),
                aborted: false,
            }
        }

        fn upload_part(&mut self, part: PlannedPart) {
            assert!(
                part.part_number >= 1 && part.part_number <= self.config.max_part_number,
                "invalid part number {}",
                part.part_number
            );
            assert!(
                part.size <= self.config.max_part_size,
                "part {} size {} exceeds max {}",
                part.part_number,
                part.size,
                self.config.max_part_size
            );
            let mut bytes = Vec::with_capacity(part.size);
            for c in part.chunks {
                bytes.extend_from_slice(&c);
            }
            assert_eq!(bytes.len(), part.size);
            let prev = self.parts.insert(part.part_number, bytes);
            assert!(
                prev.is_none(),
                "duplicate upload to part number {}",
                part.part_number
            );
        }

        fn complete(&self) -> Vec<u8> {
            assert!(!self.aborted);
            assert!(!self.parts.is_empty());
            let mut out = Vec::new();
            let count = self.parts.len();
            for (idx, (&part_number, bytes)) in self.parts.iter().enumerate() {
                if idx + 1 < count {
                    assert!(
                        bytes.len() >= self.config.min_part_size,
                        "non-final part {} has size {} < min {}",
                        part_number,
                        bytes.len(),
                        self.config.min_part_size
                    );
                }
                out.extend_from_slice(bytes);
            }
            out
        }
    }

    fn write_reference_bytes(
        arrow_schema: Arc<Schema>,
        props: WriterPropertiesPtr,
        blocks: &[DataBlock],
    ) -> Vec<u8> {
        let mut writer = BlockParquetWriter::new(arrow_schema, props);
        for block in blocks {
            writer.write_block(block.clone()).unwrap();
        }
        writer.finish().unwrap().payload.concat()
    }

    fn run_streaming_with_fake_s3(
        arrow_schema: Arc<Schema>,
        props: WriterPropertiesPtr,
        blocks: &[DataBlock],
        config: ColumnMultipartConfig,
        est_scale: f64,
    ) -> (Vec<u8>, bool, usize) {
        let mut writer = StreamingParquetWriter::new(arrow_schema, props);
        let mut planner = ColumnMultipartPlanner::new(config);
        let mut s3 = FakeS3Multipart::new(config);

        for block in blocks {
            writer.write_block(block.clone()).unwrap();
            let early = planner.plan_early_parts(&mut writer, est_scale).unwrap();
            for part in early {
                s3.upload_part(part);
            }
        }

        let finished = writer.finish().unwrap();
        if planner.has_uploaded() {
            let (final_parts, _meta, total_size) = planner.finish_parts(finished).unwrap();
            for part in final_parts {
                s3.upload_part(part);
            }
            let bytes = s3.complete();
            assert_eq!(bytes.len() as u64, total_size);
            (bytes, true, s3.parts.len())
        } else {
            let serialized = finished.into_single_put().unwrap();
            (serialized.payload.concat(), false, 0)
        }
    }

    fn make_skewed_blocks(
        num_blocks: usize,
        rows_per_block: usize,
        big_col_len: usize,
        seed_offset: u64,
    ) -> (TableSchema, Vec<DataBlock>) {
        let schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("payload_a", TableDataType::String),
            TableField::new("tag", TableDataType::String),
            TableField::new("payload_b", TableDataType::String),
            TableField::new("tail_i32", TableDataType::Number(NumberDataType::Int32)),
        ]);

        let mut blocks = Vec::with_capacity(num_blocks);
        for b in 0..num_blocks {
            let mut ids = Vec::with_capacity(rows_per_block);
            let mut a_vals = Vec::with_capacity(rows_per_block);
            let mut tags = Vec::with_capacity(rows_per_block);
            let mut b_vals = Vec::with_capacity(rows_per_block);
            let mut tails = Vec::with_capacity(rows_per_block);

            for r in 0..rows_per_block {
                let idx = (b * rows_per_block + r) as u64 + seed_offset;
                ids.push(idx as i64);
                // High-entropy pseudo-random ASCII so pages stay incompressible and flush predictably.
                let mut a = Vec::with_capacity(big_col_len);
                let mut state = idx.wrapping_mul(6364136223846793005).wrapping_add(1);
                for _ in 0..big_col_len {
                    state = state
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    a.push(b'a' + ((state >> 33) % 26) as u8);
                }
                a_vals.push(String::from_utf8(a).unwrap());

                tags.push(format!("t{}", idx % 7));

                let mut bv = Vec::with_capacity(big_col_len);
                let mut state_b = idx.wrapping_mul(2862933555777941757).wrapping_add(3);
                for _ in 0..big_col_len {
                    state_b = state_b
                        .wrapping_mul(2862933555777941757)
                        .wrapping_add(3037000493);
                    bv.push(b'A' + ((state_b >> 33) % 26) as u8);
                }
                b_vals.push(String::from_utf8(bv).unwrap());

                tails.push((idx % 1000) as i32);
            }

            let block = DataBlock::new_from_columns(vec![
                Int64Type::from_data(ids),
                StringType::from_data(a_vals),
                StringType::from_data(tags),
                StringType::from_data(b_vals),
                Int32Type::from_data(tails),
            ]);
            blocks.push(block);
        }
        (schema, blocks)
    }

    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;

    #[test]
    fn test_byte_for_byte_match_plain_dict_fallback_nested_and_empty() {
        // 1. Wide nested schemas (primitives, nullable, strings, array, struct, map) with
        //    dictionary disabled, enabled, and tiny dictionary limit forcing fallback.
        for (schema, base_block) in [
            (sample_schema(), sample_block()),
            (wide_schema(), wide_block()),
        ] {
            let arrow_schema = Arc::new(Schema::from(&schema));
            let blocks: Vec<DataBlock> = (0..12).map(|_| base_block.clone()).collect();
            let full = DataBlock::concat(&blocks).unwrap();

            for (dict_enabled, dict_limit) in
                [(false, 1024 * 1024), (true, 1024 * 1024), (true, 64)]
            {
                let props = Arc::new(
                    WriterProperties::builder()
                        .set_writer_version(WriterVersion::PARQUET_2_0)
                        .set_compression(Compression::ZSTD(Default::default()))
                        .set_dictionary_enabled(dict_enabled)
                        .set_dictionary_page_size_limit(dict_limit)
                        .set_data_page_size_limit(256)
                        .set_max_row_group_row_count(Some(usize::MAX))
                        .build(),
                );
                let expected = write_reference_bytes(arrow_schema.clone(), props.clone(), &blocks);
                let cfg = ColumnMultipartConfig {
                    min_part_size: 128,
                    max_part_size: 1024 * 1024,
                    max_part_number: 10_000,
                    max_candidates: 100,
                };
                let (actual, _used_mpu, _parts) = run_streaming_with_fake_s3(
                    arrow_schema.clone(),
                    props.clone(),
                    &blocks,
                    cfg,
                    2.0,
                );
                assert_eq!(
                    actual, expected,
                    "byte mismatch for dict_enabled={dict_enabled} dict_limit={dict_limit}"
                );
                let (read_blocks, num_rg) = read_back(actual);
                assert_eq!(num_rg, 1);
                assert_blocks_eq(&full, &DataBlock::concat(&read_blocks).unwrap());
            }
        }

        // 2. Empty block must also match byte-for-byte (single-PUT path).
        let arrow_schema = Arc::new(Schema::from(&wide_schema()));
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_max_row_group_row_count(Some(usize::MAX))
                .build(),
        );
        let expected_empty = write_reference_bytes(arrow_schema.clone(), props.clone(), &[]);
        let (actual_empty, used_mpu, _) = run_streaming_with_fake_s3(
            arrow_schema,
            props,
            &[],
            ColumnMultipartConfig::default(),
            1.0,
        );
        assert!(!used_mpu);
        assert_eq!(actual_empty, expected_empty);
    }

    #[test]
    fn test_skewed_columns_multipart_byte_exact_and_head_reserve_release() {
        let (schema, blocks) = make_skewed_blocks(12, 64, 200, 42);
        let arrow_schema = Arc::new(Schema::from(&schema));

        // Test both plain and dictionary-fallback (small dict limit forces mid-stream fallback).
        for (dict_enabled, dict_limit) in [(false, 1024), (true, 256)] {
            let props = Arc::new(
                WriterProperties::builder()
                    .set_writer_version(WriterVersion::PARQUET_2_0)
                    .set_compression(Compression::UNCOMPRESSED)
                    .set_dictionary_enabled(dict_enabled)
                    .set_dictionary_page_size_limit(dict_limit)
                    .set_data_page_size_limit(2048)
                    .set_max_row_group_row_count(Some(usize::MAX))
                    .build(),
            );
            let expected = write_reference_bytes(arrow_schema.clone(), props.clone(), &blocks);
            let cfg = ColumnMultipartConfig {
                min_part_size: 4096,
                max_part_size: 1024 * 1024,
                max_part_number: 10_000,
                max_candidates: 100,
            };
            let (actual, used_mpu, num_parts) =
                run_streaming_with_fake_s3(arrow_schema.clone(), props, &blocks, cfg, 4.0);
            assert!(used_mpu, "expected multipart upload to trigger");
            assert!(
                num_parts >= 5,
                "expected multiple early + gap parts, got {num_parts}"
            );
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn test_later_column_uploads_first_then_earlier_releases_head_reserve() {
        // Column 0 grows slowly at first and fast later; column 1 grows fast immediately.
        // Both columns are eligible candidates at init: col_late crosses 3 * min_part first and
        // holds the sole head reserve, then col_early crosses 3 * min_part later and MUST release
        // col_late's exact reserved head part number (`s_1`) in that same planning step.
        let schema = TableSchema::new(vec![
            TableField::new("col_early", TableDataType::String),
            TableField::new("col_late", TableDataType::String),
        ]);
        let arrow_schema = Arc::new(Schema::from(&schema));

        let mut blocks = Vec::new();
        for b in 0..8usize {
            // In batches 0..2, col_early stays at ~5 KiB/batch (eligible via est_scale=4 >= 8 KiB)
            // while col_late reaches >15 KiB first; in batches 2..8 col_early grows rapidly.
            let len_a = if b < 2 { 40 } else { 400 };
            let len_b = if b < 2 { 240 } else { 40 };
            let mut a = Vec::with_capacity(64);
            let mut bv = Vec::with_capacity(64);
            for r in 0..64usize {
                let s = (b * 64 + r) as u8;
                a.push(String::from_utf8(vec![b'a' + (s % 26); len_a]).unwrap());
                bv.push(String::from_utf8(vec![b'A' + (s % 26); len_b]).unwrap());
            }
            blocks.push(DataBlock::new_from_columns(vec![
                StringType::from_data(a),
                StringType::from_data(bv),
            ]));
        }

        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .set_data_page_size_limit(1024)
                .set_max_row_group_row_count(Some(usize::MAX))
                .build(),
        );
        let expected = write_reference_bytes(arrow_schema.clone(), props.clone(), &blocks);
        let cfg = ColumnMultipartConfig {
            min_part_size: 4096,
            max_part_size: 1024 * 1024,
            max_part_number: 10_000,
            max_candidates: 100,
        };

        let mut writer = StreamingParquetWriter::new(arrow_schema.clone(), props.clone());
        let mut planner = ColumnMultipartPlanner::new(cfg);
        let mut s3 = FakeS3Multipart::new(cfg);
        let mut late_head_part = None;
        let mut saw_late_head_release = false;

        for block in &blocks {
            writer.write_block(block.clone()).unwrap();
            let parts = planner.plan_early_parts(&mut writer, 4.0).unwrap();
            if late_head_part.is_none()
                && let Some(cands) = planner.candidates.as_ref()
            {
                assert_eq!(cands.len(), 2, "both columns must be candidates at init");
                assert!(cands[1].has_uploaded, "col_late must upload first");
                assert!(
                    !cands[0].has_uploaded,
                    "col_early must not have uploaded yet"
                );
                assert!(cands[1].head_reserve.is_some());
                late_head_part = Some(cands[1].head_part);
            } else if let Some(expected_head_part) = late_head_part
                && parts.iter().any(|p| p.part_number == expected_head_part)
            {
                saw_late_head_release = true;
                assert!(
                    planner.candidates.as_ref().unwrap()[0]
                        .head_reserve
                        .is_some()
                );
                assert!(
                    planner.candidates.as_ref().unwrap()[1]
                        .head_reserve
                        .is_none()
                );
            }
            for part in parts {
                s3.upload_part(part);
            }
        }
        assert!(
            saw_late_head_release,
            "col_late's reserved head part number must be explicitly released when col_early starts"
        );
        let finished = writer.finish().unwrap();
        let (final_parts, _, _) = planner.finish_parts(finished).unwrap();
        for part in final_parts {
            s3.upload_part(part);
        }
        assert_eq!(s3.complete(), expected);
    }

    #[test]
    fn test_oversized_gap_run_splits_across_free_part_numbers() {
        // Reduced max_part_size forces a late-growing non-candidate column inside a gap run
        // to split across multiple free part numbers instead of failing on max_part_size.
        let schema = TableSchema::new(vec![
            TableField::new("col_big1", TableDataType::String),
            TableField::new("col_late_non_cand", TableDataType::String),
            TableField::new("col_big2", TableDataType::String),
        ]);
        let arrow_schema = Arc::new(Schema::from(&schema));

        let mut blocks = Vec::new();
        for b in 0..8usize {
            let len_big = 260;
            // Non-candidate starts at 4 bytes (below 2*min_part at trigger), then grows huge later.
            let len_mid = if b < 2 { 4 } else { 420 };
            let mut c0 = Vec::with_capacity(64);
            let mut c1 = Vec::with_capacity(64);
            let mut c2 = Vec::with_capacity(64);
            for r in 0..64usize {
                let s = (b * 64 + r) as u8;
                c0.push(String::from_utf8(vec![b'a' + (s % 26); len_big]).unwrap());
                c1.push(String::from_utf8(vec![b'm' + (s % 13); len_mid]).unwrap());
                c2.push(String::from_utf8(vec![b'A' + (s % 26); len_big]).unwrap());
            }
            blocks.push(DataBlock::new_from_columns(vec![
                StringType::from_data(c0),
                StringType::from_data(c1),
                StringType::from_data(c2),
            ]));
        }

        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .set_data_page_size_limit(1024)
                .set_max_row_group_row_count(Some(usize::MAX))
                .build(),
        );
        let expected = write_reference_bytes(arrow_schema.clone(), props.clone(), &blocks);

        // max_part_size = 20 KiB, while col_late_non_cand grows to ~160 KiB (> 8 * max_part_size).
        let cfg = ColumnMultipartConfig {
            min_part_size: 4096,
            max_part_size: 20 * 1024,
            max_part_number: 1000,
            max_candidates: 10,
        };
        let (actual, used_mpu, num_parts) =
            run_streaming_with_fake_s3(arrow_schema, props, &blocks, cfg, 1.0);
        assert!(used_mpu);
        assert!(num_parts > 10);
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_emit_run_parts_even_distribution_tight_bounds() {
        // Non-final run of 9 bytes with min=3, max=4, 3 free part numbers -> 3+3+3 (feasible!).
        let cfg = ColumnMultipartConfig {
            min_part_size: 3,
            max_part_size: 4,
            max_part_number: 100,
            max_candidates: 10,
        };
        let mut planner = ColumnMultipartPlanner::new(cfg);
        let mut out = Vec::new();
        let written = planner
            .emit_run_parts(
                vec![Bytes::from_static(b"123456789")],
                9,
                10,
                12,
                10,
                false,
                &mut out,
            )
            .unwrap();
        assert_eq!(written, 9);
        assert_eq!(
            out.iter()
                .map(|p| (p.part_number, p.size))
                .collect::<Vec<_>>(),
            vec![(10, 3), (11, 3), (12, 3)]
        );
    }

    #[test]
    fn test_candidate_exhausting_part_numbers_and_non_candidate_growing_late() {
        // Tight max_part_number=10 forces candidate ranges to exhaust mid-stream; remaining bytes
        // must spill into g_i and still produce byte-identical Parquet.
        let (schema, blocks) = make_skewed_blocks(16, 64, 250, 99);
        let arrow_schema = Arc::new(Schema::from(&schema));
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .set_data_page_size_limit(2048)
                .set_max_row_group_row_count(Some(usize::MAX))
                .build(),
        );
        let expected = write_reference_bytes(arrow_schema.clone(), props.clone(), &blocks);

        // max_part_number=10, max_candidates=1 -> only 1 candidate gets chosen while the other big
        // column stays non-candidate, AND the chosen candidate exhausts its small part-number range.
        let cfg = ColumnMultipartConfig {
            min_part_size: 4096,
            max_part_size: 10 * 1024 * 1024,
            max_part_number: 10,
            max_candidates: 1,
        };
        let (actual, used_mpu, num_parts) =
            run_streaming_with_fake_s3(arrow_schema, props, &blocks, cfg, 1.0);
        assert!(used_mpu);
        assert!(num_parts <= 10);
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_wide_table_exceeding_10000_columns_planner_allocation() {
        // Simulate 12,000 leaves where 5 columns are large (150 MiB) and 11,995 are tiny (20 KiB).
        // Non-candidates consume zero part numbers, so total reserved numbers stay well under 10,000.
        let mut leaf_sizes = vec![(1024usize, 20 * 1024usize); 12_000];
        for &big in &[10usize, 2_500, 6_000, 9_999, 11_500] {
            leaf_sizes[big] = (20 * 1024 * 1024, 150 * 1024 * 1024);
        }
        let mut planner = ColumnMultipartPlanner::new(ColumnMultipartConfig::default());
        planner.init_candidates(&leaf_sizes, 1.0);

        let cands = planner.candidates.as_ref().unwrap();
        assert_eq!(cands.len(), 5);
        assert_eq!(cands.iter().map(|c| c.leaf_idx).collect::<Vec<_>>(), vec![
            10, 2_500, 6_000, 9_999, 11_500
        ]);
        let mut prev_gap = 1u16;
        for c in cands {
            assert!(c.head_part > prev_gap);
            assert_eq!(c.next_part, c.head_part + 1);
            assert!(c.end_part >= c.next_part);
            assert_eq!(c.gap_part, c.end_part + 1);
            assert!(c.gap_part <= S3_MAX_PART_NUMBER);
            assert!(c.part_size >= S3_MIN_PART_SIZE);
            prev_gap = c.gap_part;
        }
    }

    #[test]
    fn test_small_blocks_never_trigger_multipart() {
        let (schema, blocks) = make_skewed_blocks(2, 16, 100, 1);
        let arrow_schema = Arc::new(Schema::from(&schema));
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_max_row_group_row_count(Some(usize::MAX))
                .build(),
        );
        let expected = write_reference_bytes(arrow_schema.clone(), props.clone(), &blocks);
        let (actual, used_mpu, num_parts) = run_streaming_with_fake_s3(
            arrow_schema,
            props,
            &blocks,
            ColumnMultipartConfig::default(),
            1.0,
        );
        assert!(!used_mpu);
        assert_eq!(num_parts, 0);
        assert_eq!(actual, expected);
    }
}
