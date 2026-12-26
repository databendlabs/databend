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

//! Parquet layout of the two block directory files.
//!
//! - `segments`: one non-null `FIXED_LEN_BYTE_ARRAY(16)` field `segment_id`, the UUIDs of the
//!   covered segments, strictly ascending by bytes. A segment's `segment_idx` is its row
//!   number, counted from 0 across row groups.
//! - `blocks`: non-null `block_id` (`FIXED_LEN_BYTE_ARRAY(16)`) and `segment_idx` (`UInt32`),
//!   one row per covered block, strictly ascending by `block_id`.
//!
//! Both are written in row groups of at most [`ROW_GROUP_ROWS`] rows, streamed to storage one
//! row group at a time. `blocks` is read one row group at a time too, from the footer its
//! snapshot points to; `segments` is small and read whole. Both files are written once, under
//! new locations: readers keep the footer and the decoded rows they read in the
//! [`SecondaryIndexCache`] they are given.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::RecordBatch;
use arrow_array::UInt32Array;
use arrow_buffer::Buffer;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use bytes::Buf;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_storages_common_cache::CacheRef;
use databend_storages_common_cache::kinds::secondary_index::DirectoryFooter;
use databend_storages_common_cache::kinds::secondary_index::DirectoryRowsValue;
use databend_storages_common_table_meta::meta::BlockDirectoryMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::table::TableCompression;
use futures::StreamExt;
use futures::TryStreamExt;
use opendal::Operator;
use parquet::arrow::ArrowWriter;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;
use uuid::Uuid;

use crate::io::SecondaryIndexCache;

/// Decoded rows of a directory file: from the cache, or read.
pub type DirectoryRows = CacheRef<DirectoryRowsValue>;

/// Rows per row group: bounds what a refresh holds of either file.
pub const ROW_GROUP_ROWS: usize = 64 * 1024;

const UUID_BYTES: i32 = 16;
const SEGMENT_ID: &str = "segment_id";
const BLOCK_ID: &str = "block_id";
const SEGMENT_IDX: &str = "segment_idx";
/// Parquet footer: 4-byte little-endian metadata length followed by `PAR1`.
const PARQUET_FOOTER_TAIL: usize = 8;

fn segments_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        SEGMENT_ID,
        DataType::FixedSizeBinary(UUID_BYTES),
        false,
    )]))
}

fn blocks_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(BLOCK_ID, DataType::FixedSizeBinary(UUID_BYTES), false),
        Field::new(SEGMENT_IDX, DataType::UInt32, false),
    ]))
}

fn invalid(path: &str, what: impl std::fmt::Display) -> ErrorCode {
    ErrorCode::StorageOther(format!("invalid block directory file {path}: {what}"))
}

fn uuid_array(ids: &[Uuid]) -> ArrayRef {
    let bytes = ids.iter().flat_map(|id| *id.as_bytes()).collect::<Vec<_>>();
    Arc::new(FixedSizeBinaryArray::new(
        UUID_BYTES,
        Buffer::from_vec(bytes),
        None,
    ))
}

/// Footer metadata length from the 8 trailing bytes of a parquet file.
fn parse_footer_tail(tail: &[u8]) -> Option<usize> {
    if tail.len() != PARQUET_FOOTER_TAIL || &tail[4..] != b"PAR1" {
        return None;
    }
    Some(u32::from_le_bytes(tail[..4].try_into().unwrap()) as usize)
}

/// Streams row groups of one directory file to storage.
struct FileWriter {
    schema: SchemaRef,
    parquet: ArrowWriter<Vec<u8>>,
    output: opendal::Writer,
    location: Location,
    written_bytes: u64,
}

impl FileWriter {
    async fn create(operator: &Operator, location: Location, schema: SchemaRef) -> Result<Self> {
        let props = WriterProperties::builder()
            .set_compression(TableCompression::Zstd.into())
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_dictionary_enabled(false)
            .set_bloom_filter_enabled(false)
            .build();
        let parquet = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props))?;
        let output = operator.writer(&location.0).await?;
        Ok(Self {
            schema,
            parquet,
            output,
            location,
            written_bytes: 0,
        })
    }

    /// Encodes `columns` as one row group and sends it.
    async fn write_row_group(&mut self, columns: Vec<ArrayRef>) -> Result<()> {
        let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        self.parquet.write(&batch)?;
        self.parquet.flush()?;
        self.send().await
    }

    async fn send(&mut self) -> Result<()> {
        let bytes = std::mem::take(self.parquet.inner_mut());
        self.written_bytes += bytes.len() as u64;
        Ok(self.output.write(bytes).await?)
    }

    /// Aborts an incomplete upload so no orphaned multipart upload remains.
    async fn abort(mut self) {
        if let Err(abort) = self.output.abort().await {
            log::warn!(
                "failed to abort block directory file {}: {abort}",
                self.location.0
            );
        }
    }

    /// Writes the footer and returns the offset it starts at.
    async fn finish(mut self) -> Result<(Location, u64)> {
        match self.finish_inner().await {
            Ok(footer_offset) => Ok((self.location, footer_offset)),
            Err(e) => {
                self.abort().await;
                Err(e)
            }
        }
    }

    async fn finish_inner(&mut self) -> Result<u64> {
        self.parquet.finish()?;
        // The buffer now holds what was not sent yet: the footer and its 8-byte tail,
        // after the leading magic for a file without row groups.
        let tail = self.parquet.inner();
        let footer_end = tail.len().saturating_sub(PARQUET_FOOTER_TAIL);
        let Some(len) = parse_footer_tail(&tail[footer_end..]) else {
            return Err(ErrorCode::Internal(
                "serialized block directory file is not parquet",
            ));
        };
        if len > footer_end {
            return Err(ErrorCode::Internal(
                "serialized block directory footer is longer than the file",
            ));
        }
        let footer_offset = self.written_bytes + (footer_end - len) as u64;
        self.send().await?;
        self.output.close().await?;
        Ok(footer_offset)
    }
}

/// Writes the `segments` file of `ids`, which must be strictly ascending.
pub async fn write_segments(operator: &Operator, location: Location, ids: &[Uuid]) -> Result<()> {
    if !ids.is_sorted_by(|a, b| a < b) {
        return Err(ErrorCode::Internal(
            "block directory segments must be strictly ascending",
        ));
    }
    let mut writer = FileWriter::create(operator, location, segments_schema()).await?;
    for chunk in ids.chunks(ROW_GROUP_ROWS) {
        if let Err(e) = writer.write_row_group(vec![uuid_array(chunk)]).await {
            writer.abort().await;
            return Err(e);
        }
    }
    writer.finish().await?;
    Ok(())
}

/// Reads the whole `segments` file at `location`, its IDs in [`DirectoryRowsValue::ids`].
pub async fn read_segments(
    operator: &Operator,
    location: &Location,
    cache: Option<&SecondaryIndexCache>,
) -> Result<DirectoryRows> {
    let path = &location.0;
    if location.1 != BlockDirectoryMeta::VERSION {
        return Err(invalid(path, format!("unsupported version {}", location.1)));
    }
    if let Some(hit) = cache.and_then(|cache| cache.directory_rows.lookup(path)) {
        return Ok(hit);
    }
    let bytes = operator.read(path).await?.to_bytes();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    if reader.schema().fields() != segments_schema().fields() {
        return Err(invalid(path, "unexpected schema"));
    }
    let mut ids = Vec::new();
    for batch in reader.build()? {
        let batch = batch?;
        read_uuids(path, batch.column(0), &mut ids)?;
    }
    if !ids.is_sorted_by(|a, b| a < b) {
        return Err(invalid(path, "segments are not strictly ascending"));
    }
    let rows = DirectoryRowsValue {
        ids: ids.into(),
        segment_idx: Box::default(),
    };
    Ok(match cache {
        Some(cache) => cache.directory_rows.fill(path, rows),
        None => CacheRef::new(rows),
    })
}

fn read_uuids(path: &str, column: &ArrayRef, out: &mut Vec<Uuid>) -> Result<()> {
    let array = column
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| invalid(path, "a UUID field is not FIXED_LEN_BYTE_ARRAY"))?;
    if array.null_count() > 0 {
        return Err(invalid(path, "a UUID field has nulls"));
    }
    out.reserve(array.len());
    for value in array.iter().flatten() {
        out.push(Uuid::from_slice(value).map_err(|e| invalid(path, e))?);
    }
    Ok(())
}

/// Writes the `blocks` file. Rows must be pushed in strictly ascending `block_id` order.
pub struct BlocksWriter {
    file: FileWriter,
    ids: Vec<Uuid>,
    segment_idx: Vec<u32>,
    last: Option<Uuid>,
    row_group_rows: usize,
    num_rows: usize,
}

impl BlocksWriter {
    pub async fn create(operator: &Operator, location: Location) -> Result<Self> {
        Ok(Self {
            file: FileWriter::create(operator, location, blocks_schema()).await?,
            ids: Vec::new(),
            segment_idx: Vec::new(),
            last: None,
            row_group_rows: ROW_GROUP_ROWS,
            num_rows: 0,
        })
    }

    /// Smaller row groups, so tests cover several of them cheaply.
    #[cfg(test)]
    pub fn with_row_group_rows(mut self, rows: usize) -> Self {
        self.row_group_rows = rows;
        self
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    pub async fn push(&mut self, rows: &[(Uuid, u32)]) -> Result<()> {
        for (id, segment_idx) in rows {
            if self.last.is_some_and(|last| last >= *id) {
                return Err(ErrorCode::Internal(format!(
                    "block directory blocks must be strictly ascending, {id} follows {:?}",
                    self.last
                )));
            }
            self.last = Some(*id);
            self.ids.push(*id);
            self.segment_idx.push(*segment_idx);
            self.num_rows += 1;
            if self.ids.len() == self.row_group_rows {
                self.flush_row_group().await?;
            }
        }
        Ok(())
    }

    async fn flush_row_group(&mut self) -> Result<()> {
        if self.ids.is_empty() {
            return Ok(());
        }
        let ids = uuid_array(&std::mem::take(&mut self.ids));
        let segment_idx = Arc::new(UInt32Array::from(std::mem::take(&mut self.segment_idx)));
        self.file.write_row_group(vec![ids, segment_idx]).await
    }

    /// Aborts the open upload if writing failed before [`BlocksWriter::finish`].
    pub async fn abort(self) {
        self.file.abort().await;
    }

    /// Returns the location and the footer offset of the file.
    pub async fn finish(mut self) -> Result<(Location, u64)> {
        if let Err(e) = self.flush_row_group().await {
            self.file.abort().await;
            return Err(e);
        }
        self.file.finish().await
    }
}

/// A `blocks` file opened from its footer, read one row group at a time.
pub struct BlocksReader {
    operator: Operator,
    path: String,
    metadata: ArrowReaderMetadata,
    file_len: u64,
    cache: Option<SecondaryIndexCache>,
}

impl BlocksReader {
    /// One read from `footer_offset` to the end of the file, unless `cache` holds the footer.
    pub async fn open(
        operator: &Operator,
        location: &Location,
        footer_offset: u64,
        cache: Option<SecondaryIndexCache>,
    ) -> Result<Self> {
        let path = location.0.clone();
        if location.1 != BlockDirectoryMeta::VERSION {
            return Err(invalid(
                &path,
                format!("unsupported version {}", location.1),
            ));
        }
        let footer = match cache
            .as_ref()
            .and_then(|cache| cache.directory_meta.lookup(&path))
        {
            Some(hit) => hit,
            None => {
                let footer = Self::read_footer(operator, &path, footer_offset).await?;
                match &cache {
                    Some(cache) => cache.directory_meta.fill(&path, footer),
                    None => CacheRef::new(footer),
                }
            }
        };
        let metadata =
            ArrowReaderMetadata::try_new(footer.metadata.clone(), ArrowReaderOptions::new())?;
        if metadata.schema().fields() != blocks_schema().fields() {
            return Err(invalid(&path, "unexpected schema"));
        }
        Ok(Self {
            operator: operator.clone(),
            path,
            metadata,
            file_len: footer.file_len,
            cache,
        })
    }

    async fn read_footer(
        operator: &Operator,
        path: &str,
        footer_offset: u64,
    ) -> Result<DirectoryFooter> {
        let tail = operator.read_with(path).range(footer_offset..).await?;
        let tail = tail.to_bytes();
        let footer_len = tail.len().saturating_sub(PARQUET_FOOTER_TAIL);
        if parse_footer_tail(&tail[footer_len..]) != Some(footer_len) {
            return Err(invalid(path, "footer offset does not match the file"));
        }
        let parquet = ParquetMetaDataReader::decode_metadata(&tail[..footer_len])
            .map_err(|e| invalid(path, format!("footer: {e}")))?;
        Ok(DirectoryFooter {
            metadata: Arc::new(parquet),
            file_len: footer_offset + tail.len() as u64,
        })
    }

    fn parquet(&self) -> &ParquetMetaData {
        self.metadata.metadata()
    }

    pub fn num_row_groups(&self) -> usize {
        self.parquet().num_row_groups()
    }

    /// The number of blocks the file holds, from its footer.
    pub fn num_blocks(&self) -> usize {
        usize::try_from(self.parquet().file_metadata().num_rows()).unwrap_or(usize::MAX)
    }

    /// Every `block_id` of the file, strictly ascending, reading `ROW_GROUP_READS` row groups
    /// at a time.
    pub async fn read_block_ids(&self) -> Result<Vec<Uuid>> {
        let mut ids = Vec::with_capacity(self.num_blocks());
        let mut reads = futures::stream::iter(0..self.num_row_groups())
            .map(|group| self.read_row_group(group))
            .buffered(ROW_GROUP_READS);
        while let Some(rows) = reads.try_next().await? {
            if ids
                .last()
                .is_some_and(|last| rows.ids.first() <= Some(last))
                || !rows.ids.is_sorted_by(|a, b| a < b)
            {
                return Err(invalid(&self.path, "blocks are not strictly ascending"));
            }
            ids.extend_from_slice(&rows.ids);
        }
        Ok(ids)
    }

    /// The `block_id` and `segment_idx` columns of row group `group`: from the cache, or in
    /// one range read.
    pub async fn read_row_group(&self, group: usize) -> Result<DirectoryRows> {
        let key = format!("{}#{group}", self.path);
        if let Some(hit) = self
            .cache
            .as_ref()
            .and_then(|cache| cache.directory_rows.lookup(&key))
        {
            return Ok(hit);
        }
        let (ids, segment_idx) = self.read_columns(group).await?;
        let rows = DirectoryRowsValue {
            ids: ids.into(),
            segment_idx: segment_idx.into(),
        };
        Ok(match &self.cache {
            Some(cache) => cache.directory_rows.fill(&key, rows),
            None => CacheRef::new(rows),
        })
    }

    /// The `block_id` and `segment_idx` columns of row group `group`, in one range read of the
    /// column chunks.
    async fn read_columns(&self, group: usize) -> Result<(Vec<Uuid>, Vec<u32>)> {
        let row_group = self.parquet().row_group(group);
        let columns = 2;
        let ranges = row_group.columns()[..columns]
            .iter()
            .map(|c| c.byte_range());
        let start = ranges.clone().map(|(offset, _)| offset).min().unwrap_or(0);
        let end = ranges.map(|(offset, len)| offset + len).max().unwrap_or(0);
        let data = self
            .operator
            .read_with(&self.path)
            .range(start..end)
            .await?
            .to_bytes();
        let chunk = RowGroupBytes {
            offset: start,
            data,
            file_len: self.file_len,
        };
        let rows = usize::try_from(row_group.num_rows())?;
        let projection =
            ProjectionMask::roots(self.parquet().file_metadata().schema_descr(), 0..columns);
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(chunk, self.metadata.clone())
                .with_row_groups(vec![group])
                .with_projection(projection)
                .with_batch_size(rows.max(1))
                .build()?;
        let mut ids = Vec::with_capacity(rows);
        let mut segment_idx = Vec::with_capacity(rows);
        for batch in reader {
            let batch = batch?;
            read_uuids(&self.path, batch.column(0), &mut ids)?;
            let column = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| invalid(&self.path, "segment_idx is not UInt32"))?;
            segment_idx.extend(column.values().iter().copied());
        }
        if ids.len() != rows || segment_idx.len() != rows {
            return Err(invalid(
                &self.path,
                format!("row group {group} is truncated"),
            ));
        }
        Ok((ids, segment_idx))
    }

    /// The `block_id` range of row group `group` from its statistics, if they hold one.
    fn block_id_range(&self, group: usize) -> Option<(Uuid, Uuid)> {
        let statistics = self.parquet().row_group(group).column(0).statistics()?;
        if !statistics.min_is_exact() || !statistics.max_is_exact() {
            return None;
        }
        let min = Uuid::from_slice(statistics.min_bytes_opt()?).ok()?;
        let max = Uuid::from_slice(statistics.max_bytes_opt()?).ok()?;
        (min <= max).then_some((min, max))
    }

    /// Looks up `ids`, strictly ascending, and returns the `segment_idx` of each one the file
    /// holds, `None` for the others.
    pub async fn find_segments(&self, ids: &[Uuid]) -> Result<Vec<Option<u32>>> {
        self.lookup(ids).await
    }

    /// Looks up `ids`, strictly ascending, and returns whether the file holds each one.
    pub async fn contains(&self, ids: &[Uuid]) -> Result<Vec<bool>> {
        let found = self.lookup(ids).await?;
        Ok(found.into_iter().map(|found| found.is_some()).collect())
    }

    /// Reads, at most once each, the row groups whose `block_id` range may hold some of `ids`,
    /// and matches the IDs against them exactly. An ID is missing only once every such row
    /// group was searched.
    async fn lookup(&self, ids: &[Uuid]) -> Result<Vec<Option<u32>>> {
        if !ids.is_sorted_by(|a, b| a < b) {
            return Err(ErrorCode::Internal(
                "block directory lookups must be strictly ascending",
            ));
        }
        let mut found = vec![None; ids.len()];
        let groups = (0..self.num_row_groups()).filter_map(|group| {
            let range = match self.block_id_range(group) {
                Some((min, max)) => {
                    ids.partition_point(|id| *id < min)..ids.partition_point(|id| *id <= max)
                }
                None => 0..ids.len(),
            };
            (!range.is_empty()).then_some((group, range))
        });
        let mut reads = futures::stream::iter(groups)
            .map(|(group, range)| async move {
                let rows = self.read_row_group(group).await?;
                Ok::<_, ErrorCode>((range, rows))
            })
            .buffer_unordered(ROW_GROUP_READS);
        while let Some((range, rows)) = reads.try_next().await? {
            if !rows.ids.is_sorted_by(|a, b| a < b) {
                return Err(invalid(&self.path, "blocks are not strictly ascending"));
            }
            for (offset, row) in match_sorted(&ids[range.clone()], &rows.ids) {
                found[range.start + offset] = Some(rows.segment_idx[row]);
            }
        }
        Ok(found)
    }
}

/// Row groups of `blocks` read concurrently by one lookup.
const ROW_GROUP_READS: usize = 16;

/// `(position in ids, row in column)` of each of `ids` found in `column`; both strictly
/// ascending. A few IDs are searched for one by one, many are merged with the column.
fn match_sorted(ids: &[Uuid], column: &[Uuid]) -> Vec<(usize, usize)> {
    let mut matches = Vec::new();
    let search_cost = ids.len() * (usize::BITS - column.len().leading_zeros()) as usize;
    if search_cost < column.len() {
        let mut from = 0;
        for (offset, id) in ids.iter().enumerate() {
            match column[from..].binary_search(id) {
                Ok(row) => {
                    matches.push((offset, from + row));
                    from += row + 1;
                }
                Err(row) => from += row,
            }
        }
        return matches;
    }
    let (mut offset, mut row) = (0, 0);
    while offset < ids.len() && row < column.len() {
        match ids[offset].cmp(&column[row]) {
            Ordering::Less => offset += 1,
            Ordering::Greater => row += 1,
            Ordering::Equal => {
                matches.push((offset, row));
                offset += 1;
                row += 1;
            }
        }
    }
    matches
}

/// The bytes of one row group, at their offset in a file of `file_len` bytes.
struct RowGroupBytes {
    offset: u64,
    data: Bytes,
    file_len: u64,
}

impl RowGroupBytes {
    fn slice(&self, start: u64, len: Option<usize>) -> parquet::errors::Result<Bytes> {
        let begin = start
            .checked_sub(self.offset)
            .and_then(|begin| usize::try_from(begin).ok())
            .filter(|begin| *begin <= self.data.len());
        let end = begin.and_then(|begin| match len {
            Some(len) => begin.checked_add(len).filter(|end| *end <= self.data.len()),
            None => Some(self.data.len()),
        });
        match (begin, end) {
            (Some(begin), Some(end)) => Ok(self.data.slice(begin..end)),
            _ => Err(ParquetError::General(format!(
                "block directory read of {len:?} bytes at {start} is outside the row group"
            ))),
        }
    }
}

impl Length for RowGroupBytes {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for RowGroupBytes {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.slice(start, None)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.slice(start, Some(length))
    }
}

#[cfg(test)]
mod tests {
    use databend_storages_common_cache::CacheKind;
    use databend_storages_common_cache::CacheManager;
    use databend_storages_common_cache::kinds::secondary_index;
    use databend_storages_common_cache::legacy::LegacyCapacity;
    use databend_storages_common_cache::legacy::LegacyStore;
    use opendal::services::Memory;

    use super::*;
    use crate::io::FuseCaches;

    fn location(name: &str) -> Location {
        (format!("t/_bd/{name}"), BlockDirectoryMeta::VERSION)
    }

    fn ids(n: u128) -> Vec<Uuid> {
        (0..n).map(|i| Uuid::from_u128(i * 7 + 1)).collect()
    }

    async fn read_blocks(op: &Operator, loc: &Location, footer: u64) -> Result<Vec<(Uuid, u32)>> {
        let reader = BlocksReader::open(op, loc, footer, None).await?;
        let mut rows = Vec::new();
        for group in 0..reader.num_row_groups() {
            let group = reader.read_row_group(group).await?;
            rows.extend(
                group
                    .ids
                    .iter()
                    .copied()
                    .zip(group.segment_idx.iter().copied()),
            );
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn test_directory_files_round_trip() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();

        let segments = ids(5);
        write_segments(&op, location("s"), &segments).await?;
        assert_eq!(
            *read_segments(&op, &location("s"), None).await?.ids,
            segments
        );

        let rows = ids(10)
            .into_iter()
            .enumerate()
            .map(|(i, id)| (id, i as u32 % 3))
            .collect::<Vec<_>>();
        let mut writer = BlocksWriter::create(&op, location("b"))
            .await?
            .with_row_group_rows(4);
        writer.push(&rows[..3]).await?;
        writer.push(&rows[3..]).await?;
        let (loc, footer) = writer.finish().await?;
        let reader = BlocksReader::open(&op, &loc, footer, None).await?;
        assert_eq!(reader.num_row_groups(), 3);
        assert_eq!(read_blocks(&op, &loc, footer).await?, rows);

        // A wrong footer offset is detected before anything is decoded.
        assert!(
            BlocksReader::open(&op, &loc, footer + 1, None)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_directory_files() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        write_segments(&op, location("s"), &[]).await?;
        assert!(
            read_segments(&op, &location("s"), None)
                .await?
                .ids
                .is_empty()
        );

        let (loc, footer) = BlocksWriter::create(&op, location("b"))
            .await?
            .finish()
            .await?;
        assert!(read_blocks(&op, &loc, footer).await?.is_empty());
        Ok(())
    }

    /// Lookups across row groups find each ID present, whether searched for one by one or
    /// merged with the column.
    #[tokio::test]
    async fn test_blocks_lookup_across_row_groups() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let rows = ids(10)
            .into_iter()
            .enumerate()
            .map(|(i, id)| (id, i as u32))
            .collect::<Vec<_>>();
        let mut writer = BlocksWriter::create(&op, location("b"))
            .await?
            .with_row_group_rows(4);
        writer.push(&rows).await?;
        let (loc, footer) = writer.finish().await?;
        let reader = BlocksReader::open(&op, &loc, footer, None).await?;
        assert_eq!(reader.num_row_groups(), 3);
        assert_eq!(reader.block_id_range(0), Some((rows[0].0, rows[3].0)));
        assert_eq!(reader.block_id_range(2), Some((rows[8].0, rows[9].0)));

        let missing = |n: u128| Uuid::from_u128(n * 7 + 2);
        // Few IDs: one present in the first and one in the last row group, and missing ones
        // before, between and after the rows.
        let few = [
            Uuid::from_u128(0),
            rows[1].0,
            missing(5),
            rows[9].0,
            missing(20),
        ];
        assert_eq!(reader.find_segments(&few).await?, vec![
            None,
            Some(1),
            None,
            Some(9),
            None
        ]);
        assert_eq!(reader.contains(&few).await?, vec![
            false, true, false, true, false
        ]);

        // As many IDs as rows: merged.
        let mut many = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        many.extend((0..10).map(missing));
        many.sort();
        let found = reader.find_segments(&many).await?;
        for (id, found) in many.iter().zip(found) {
            let expected = rows.iter().find(|(row, _)| row == id).map(|(_, idx)| *idx);
            assert_eq!(found, expected);
        }
        assert!(reader.contains(&[missing(1), missing(0)]).await.is_err());
        Ok(())
    }

    fn caches() -> SecondaryIndexCache {
        let store = Arc::new(LegacyStore::new([
            (
                CacheKind::of::<secondary_index::DirectoryMeta>(),
                LegacyCapacity::Items(10),
            ),
            (
                CacheKind::of::<secondary_index::DirectoryRows>(),
                LegacyCapacity::Bytes(1 << 20),
            ),
        ]));
        FuseCaches::new(&CacheManager::new(store, None))
            .secondary_index
            .clone()
    }

    /// Once read through the cache, both files are looked up without storage: a warm query
    /// reads nothing of the directory.
    #[tokio::test]
    async fn test_directory_reads_are_cached() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let cache = caches();
        let segments = ids(3);
        write_segments(&op, location("s"), &segments).await?;
        let rows = ids(10)
            .into_iter()
            .enumerate()
            .map(|(i, id)| (id, i as u32))
            .collect::<Vec<_>>();
        let mut writer = BlocksWriter::create(&op, location("b"))
            .await?
            .with_row_group_rows(4);
        writer.push(&rows).await?;
        let (loc, footer) = writer.finish().await?;
        let all = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let expected = rows.iter().map(|(_, idx)| Some(*idx)).collect::<Vec<_>>();

        let read = read_segments(&op, &location("s"), Some(&cache)).await?;
        assert_eq!(*read.ids, segments);
        let reader = BlocksReader::open(&op, &loc, footer, Some(cache.clone())).await?;
        assert_eq!(reader.find_segments(&all).await?, expected);

        op.delete(&location("s").0).await?;
        op.delete(&loc.0).await?;
        let read = read_segments(&op, &location("s"), Some(&cache)).await?;
        assert_eq!(*read.ids, segments);
        let reader = BlocksReader::open(&op, &loc, footer, Some(cache)).await?;
        assert_eq!(reader.find_segments(&all).await?, expected);
        // Without the cache, the files are gone.
        assert!(read_segments(&op, &location("s"), None).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_directory_files_reject_unsorted_rows() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let mut segments = ids(2);
        segments.reverse();
        assert!(write_segments(&op, location("s"), &segments).await.is_err());

        let mut writer = BlocksWriter::create(&op, location("b")).await?;
        let id = Uuid::from_u128(1);
        writer.push(&[(id, 0)]).await?;
        assert!(writer.push(&[(id, 0)]).await.is_err());
        Ok(())
    }
}
