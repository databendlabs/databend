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

//! Page-level Parquet splicing, raw column chunk passthrough, and incremental Bloom filter
//! splicing for in-place `MERGE INTO` / `UPDATE` block patching.
//!
//! When a block has only a small fraction of rows updated and no rows deleted:
//! - Unchanged columns are copied verbatim at the compressed Parquet chunk level (zero
//!   decompression, zero re-compression, zero statistics/HLL/Bloom recomputation).
//! - Changed non-dictionary columns (including all `VARIANT` and high-cardinality `VARCHAR`
//!   columns) decode, patch, and re-encode only the touched Parquet data pages, splicing
//!   untouched pages zero-copy.
//! - The `.bf` Bloom filter file copies unchanged column filters zero-copy and rebuilds filters
//!   only for changed Bloom-indexed columns.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::FieldRef;
use arrow_schema::Schema;
use bytes::Bytes;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::compare_columns;
use databend_common_expression::converts::arrow::table_schema_arrow_leaf_paths;
use databend_common_expression::types::DataType;
use databend_common_hashtable::RowPtr;
use databend_common_sql::evaluator::BlockOperator;
use databend_storages_common_blocks::PreEncodedColumnChunk;
use databend_storages_common_blocks::assemble_parquet_with_passthrough;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_blocks::encode_single_leaf_column;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexBuilder;
use databend_storages_common_index::BloomIndexType;
use databend_storages_common_index::filters::BlockFilter;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::PartitionStatistics;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::TableCompression;
use opendal::Buffer;
use parquet::arrow::FieldLevels;
use parquet::basic::Compression as ParquetCompression;
use parquet::basic::Encoding as ParquetEncoding;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::properties::WriterPropertiesPtr;
use parquet::file::properties::WriterVersion;
use parquet::schema::types::ColumnPath;

use super::block_patch::patch_column;
use super::block_patch::same_value;
use crate::io::BlockReader;
use crate::io::WriteSettings;
use crate::io::block_index::PendingBloomIndex;
use crate::io::block_index::PendingIndexFile;
use crate::io::read::DATA_PAGE;
use crate::io::read::DATA_PAGE_V2;
use crate::io::read::DICTIONARY_PAGE;
use crate::io::read::PageHeader;
use crate::io::read::chunk_parts;
use crate::io::read::pages;
use crate::statistics::ClusterStatsGenerator;

#[allow(deprecated)]
fn parquet_encoding_from_i32(code: i32) -> Option<ParquetEncoding> {
    match code {
        0 => Some(ParquetEncoding::PLAIN),
        2 => Some(ParquetEncoding::PLAIN_DICTIONARY),
        3 => Some(ParquetEncoding::RLE),
        4 => Some(ParquetEncoding::BIT_PACKED),
        5 => Some(ParquetEncoding::DELTA_BINARY_PACKED),
        6 => Some(ParquetEncoding::DELTA_LENGTH_BYTE_ARRAY),
        7 => Some(ParquetEncoding::DELTA_BYTE_ARRAY),
        8 => Some(ParquetEncoding::RLE_DICTIONARY),
        9 => Some(ParquetEncoding::BYTE_STREAM_SPLIT),
        _ => None,
    }
}

fn push_unique_encoding(out: &mut Vec<ParquetEncoding>, enc: ParquetEncoding) {
    if !out.contains(&enc) {
        out.push(enc);
    }
}

fn collect_page_encodings(header: &PageHeader, out: &mut Vec<ParquetEncoding>) {
    if let Some(code) = header.encoding
        && let Some(enc) = parquet_encoding_from_i32(code)
    {
        push_unique_encoding(out, enc);
    }
    if header.page_type == DATA_PAGE {
        if let Some(code) = header.def_level_encoding
            && let Some(enc) = parquet_encoding_from_i32(code)
        {
            push_unique_encoding(out, enc);
        }
        if let Some(code) = header.rep_level_encoding
            && let Some(enc) = parquet_encoding_from_i32(code)
        {
            push_unique_encoding(out, enc);
        }
    } else if header.page_type == DATA_PAGE_V2
        && (header.def_levels_len.unwrap_or(0) > 0 || header.rep_levels_len.unwrap_or(0) > 0)
    {
        push_unique_encoding(out, ParquetEncoding::RLE);
    }
}

/// Builds non-dictionary `WriterProperties` matching Databend's standard page encoding settings
/// for a single top-level column (`DELTA_LENGTH_BYTE_ARRAY` for `String`, `PLAIN` otherwise).
pub(super) fn build_non_dict_page_props(
    write_settings: &WriteSettings,
    field: &TableField,
) -> WriterPropertiesPtr {
    let single_schema = TableSchema::new(vec![field.clone()]);
    let mut builder = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(write_settings.table_compression.into())
        .set_max_row_group_row_count(Some(usize::MAX))
        .set_encoding(ParquetEncoding::PLAIN)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(false);
    if let Some(rows) = write_settings.data_page_rows {
        builder = builder.set_data_page_row_count_limit(rows);
    }
    if let Some(bytes) = write_settings.data_page_bytes {
        builder = builder.set_data_page_size_limit(bytes);
    }
    if field.data_type().remove_nullable() == TableDataType::String {
        for (_, components) in table_schema_arrow_leaf_paths(&single_schema) {
            builder = builder.set_column_encoding(
                ColumnPath::from(components),
                ParquetEncoding::DELTA_LENGTH_BYTE_ARRAY,
            );
        }
    }
    Arc::new(builder.build())
}

/// Wraps an untouched Parquet column chunk (`raw`) into a [`PreEncodedColumnChunk`] without
/// decompressing any page payloads, by scanning only its Thrift page headers.
pub(super) fn passthrough_chunk_from_raw(
    raw: &Buffer,
    compression: ParquetCompression,
    num_values: i64,
) -> Option<PreEncodedColumnChunk> {
    let parts = chunk_parts(raw);
    let parsed_pages = pages(&parts)?;
    if parsed_pages.is_empty() {
        return None;
    }

    let mut header_start = 0usize;
    let mut total_compressed = 0usize;
    let mut total_uncompressed = 0usize;
    let mut dictionary_page_offset: Option<i64> = None;
    let mut data_page_offset: Option<i64> = None;
    let mut encodings = Vec::with_capacity(4);

    for (idx, page) in parsed_pages.iter().enumerate() {
        let header_len = page.data.start.checked_sub(header_start)?;
        let page_end = page.data.end;
        total_compressed = total_compressed.checked_add(page_end - header_start)?;
        total_uncompressed = total_uncompressed
            .checked_add(header_len.checked_add(page.header.uncompressed_size)?)?;
        collect_page_encodings(&page.header, &mut encodings);

        if idx == 0 && page.header.page_type == DICTIONARY_PAGE {
            dictionary_page_offset = Some(0);
        } else if matches!(page.header.page_type, DATA_PAGE | DATA_PAGE_V2) {
            if data_page_offset.is_none() {
                data_page_offset = Some(header_start as i64);
            }
        } else {
            return None;
        }
        header_start = page_end;
    }

    let data_page_offset = data_page_offset?;
    if total_compressed != raw.len() {
        return None;
    }

    Some(PreEncodedColumnChunk {
        data: parts,
        compression,
        encodings,
        compressed_size: total_compressed as i64,
        uncompressed_size: total_uncompressed as i64,
        num_values,
        data_page_offset,
        dictionary_page_offset,
    })
}

/// Byte and row span of one Parquet data page inside a non-repeated column chunk.
pub(super) struct PageSpan {
    /// Header start to compressed payload end (inclusive of header).
    pub(super) byte_range: Range<usize>,
    pub(super) header_len: usize,
    pub(super) row_start: u32,
    pub(super) row_end: u32,
    pub(super) header: PageHeader,
}

/// Parsed page layout of a single non-repeated Parquet leaf column chunk.
pub(super) struct ColumnPageLayout {
    pub(super) dict_byte_range: Option<Range<usize>>,
    pub(super) has_dictionary: bool,
    pub(super) data_pages: Vec<PageSpan>,
}

/// Scans page headers of a non-repeated Parquet leaf chunk (`raw`) and verifies that its data
/// pages partition `0..origin_num_rows` cleanly.
pub(super) fn parse_non_repeated_pages(
    raw: &Buffer,
    origin_num_rows: usize,
) -> Option<ColumnPageLayout> {
    let parts = chunk_parts(raw);
    let parsed_pages = pages(&parts)?;
    if parsed_pages.is_empty() {
        return None;
    }

    let mut dict_byte_range = None;
    let mut has_dictionary = false;
    let mut data_pages = Vec::with_capacity(parsed_pages.len());
    let mut header_start = 0usize;
    let mut row_start = 0u32;

    for (idx, page) in parsed_pages.into_iter().enumerate() {
        let header_len = page.data.start.checked_sub(header_start)?;
        let page_end = page.data.end;

        if idx == 0 && page.header.page_type == DICTIONARY_PAGE {
            dict_byte_range = Some(header_start..page_end);
            has_dictionary = true;
        } else if matches!(page.header.page_type, DATA_PAGE | DATA_PAGE_V2) {
            if page.header.is_dictionary_encoded() {
                has_dictionary = true;
            }
            let page_rows = match page.header.page_type {
                DATA_PAGE_V2 => {
                    let nr = page.header.num_rows?;
                    if let Some(nv) = page.header.num_values
                        && nv != nr
                    {
                        return None;
                    }
                    nr
                }
                DATA_PAGE => page.header.num_values?,
                _ => unreachable!(),
            };
            let page_rows_u32 = u32::try_from(page_rows).ok()?;
            let row_end = row_start.checked_add(page_rows_u32)?;
            data_pages.push(PageSpan {
                byte_range: header_start..page_end,
                header_len,
                row_start,
                row_end,
                header: page.header,
            });
            row_start = row_end;
        } else {
            return None;
        }
        header_start = page_end;
    }

    if header_start != raw.len() || row_start as usize != origin_num_rows {
        return None;
    }

    Some(ColumnPageLayout {
        dict_byte_range,
        has_dictionary,
        data_pages,
    })
}

/// One touched data page decoded into `TouchedPagesDecoded::mini_col`.
pub(super) struct TouchedPageSlice {
    pub(super) page_idx: usize,
    pub(super) row_start: u32,
    pub(super) row_end: u32,
    /// Start index of this page's rows inside `mini_col`.
    pub(super) mini_start: usize,
}

/// Result of decoding only the data pages containing `sorted_offsets` from a non-repeated leaf.
pub(super) struct TouchedPagesDecoded {
    pub(super) layout: ColumnPageLayout,
    pub(super) touched_pages: Vec<TouchedPageSlice>,
    pub(super) mini_col: Column,
    /// Aligned 1-to-1 with `sorted_offsets`: index of each requested row inside `mini_col`.
    pub(super) matched_mini_indices: Vec<u32>,
}

/// Decodes ONLY the data pages (plus dictionary page, if present) covering `sorted_offsets`
/// (which must be sorted and deduplicated in `0..origin_num_rows`).
#[allow(clippy::too_many_arguments)]
pub(super) fn decode_touched_pages(
    block_reader: &BlockReader,
    field_idx: usize,
    field_levels: &FieldLevels,
    column_id: ColumnId,
    raw: &Buffer,
    compression: Compression,
    sorted_offsets: &[u32],
    origin_num_rows: usize,
) -> Result<Option<TouchedPagesDecoded>> {
    let Some(layout) = parse_non_repeated_pages(raw, origin_num_rows) else {
        return Ok(None);
    };
    if sorted_offsets.is_empty() {
        return Ok(None);
    }

    let mut touched_pages = Vec::new();
    let mut matched_mini_indices = Vec::with_capacity(sorted_offsets.len());
    let mut mini_total_rows = 0usize;
    let mut off_i = 0usize;

    for (page_idx, span) in layout.data_pages.iter().enumerate() {
        if off_i >= sorted_offsets.len() {
            break;
        }
        if sorted_offsets[off_i] >= span.row_end {
            continue;
        }
        if sorted_offsets[off_i] < span.row_start {
            return Ok(None);
        }
        let mini_start = mini_total_rows;
        let page_len = (span.row_end - span.row_start) as usize;
        while off_i < sorted_offsets.len() && sorted_offsets[off_i] < span.row_end {
            let local_in_page = (sorted_offsets[off_i] - span.row_start) as usize;
            matched_mini_indices.push((mini_start + local_in_page) as u32);
            off_i += 1;
        }
        touched_pages.push(TouchedPageSlice {
            page_idx,
            row_start: span.row_start,
            row_end: span.row_end,
            mini_start,
        });
        mini_total_rows += page_len;
    }

    if off_i != sorted_offsets.len() || touched_pages.is_empty() {
        return Ok(None);
    }

    let mut slices: Vec<Bytes> = Vec::with_capacity(touched_pages.len() + 1);
    if let Some(ref dict_range) = layout.dict_byte_range {
        slices.extend(chunk_parts(&raw.slice(dict_range.clone())));
    }
    for tp in &touched_pages {
        slices.extend(chunk_parts(
            &raw.slice(layout.data_pages[tp.page_idx].byte_range.clone()),
        ));
    }
    let mini_buf = Buffer::from(slices);
    let mini_col = block_reader.decode_field_pages_with_levels(
        field_idx,
        field_levels,
        mini_total_rows,
        &[(column_id, mini_buf, compression)],
    )?;
    if mini_col.len() != mini_total_rows {
        return Ok(None);
    }

    Ok(Some(TouchedPagesDecoded {
        layout,
        touched_pages,
        mini_col,
        matched_mini_indices,
    }))
}

/// Patches and re-encodes ONLY the touched pages of a non-dictionary changed column, splicing
/// all untouched pages verbatim without decompressing or re-compressing them.
///
/// Returns `Ok(Some((chunk, mem_size_delta)))` on success, or `Ok(None)` if the column is
/// dictionary-encoded or has no untouched pages (caller should encode the full column).
///
/// `updated_rows` MUST be sorted ascending by `row_offset` (`(row_offset, chunk_idx, row_idx)`),
/// where `chunk_idx` indexes `updates` (`0..updates.len()`) and `row_idx` indexes the row inside
/// `updates[chunk_idx]`.
#[allow(clippy::too_many_arguments)]
pub(super) fn splice_changed_column(
    raw: &Buffer,
    decoded: &TouchedPagesDecoded,
    updated_rows: &[(u32, usize, usize)],
    updates: &[DataBlock],
    update_col_offset: usize,
    data_type: &DataType,
    arrow_field: &FieldRef,
    compression: ParquetCompression,
    non_dict_props: &WriterPropertiesPtr,
) -> Result<Option<(PreEncodedColumnChunk, i64)>> {
    if decoded.layout.has_dictionary
        || decoded.layout.data_pages.len() <= 1
        || decoded.touched_pages.len() >= decoded.layout.data_pages.len()
    {
        return Ok(None);
    }

    let mut reencoded_pages: HashMap<usize, PreEncodedColumnChunk> =
        HashMap::with_capacity(decoded.touched_pages.len());
    let mut mem_size_delta = 0i64;
    let mut upd_i = 0usize;

    for tp in &decoded.touched_pages {
        while upd_i < updated_rows.len() && updated_rows[upd_i].0 < tp.row_start {
            upd_i += 1;
        }
        let start_upd = upd_i;
        while upd_i < updated_rows.len() && updated_rows[upd_i].0 < tp.row_end {
            upd_i += 1;
        }
        if start_upd == upd_i {
            // Matched rows in this page did not actually take an UPDATE clause; keep raw bytes.
            continue;
        }

        let page_len = (tp.row_end - tp.row_start) as usize;
        let old_page_col = decoded
            .mini_col
            .slice(tp.mini_start..(tp.mini_start + page_len));
        let old_mem = old_page_col.memory_size(false) as i64;

        let mut src: Vec<RowPtr> = (0..page_len as u32)
            .map(|row_index| RowPtr {
                chunk_index: 0,
                row_index,
            })
            .collect();
        for &(row_offset, chunk_idx, row_idx) in &updated_rows[start_upd..upd_i] {
            let local_row = (row_offset - tp.row_start) as usize;
            src[local_row] = RowPtr {
                chunk_index: chunk_idx as u32 + 1,
                row_index: row_idx as u32,
            };
        }
        let patches = updates
            .iter()
            .map(|u| u.get_by_offset(update_col_offset).to_column());
        let patched_page_col = patch_column(old_page_col, patches, data_type, &src);
        let new_mem = patched_page_col.memory_size(false) as i64;
        mem_size_delta += new_mem - old_mem;

        let encoded = encode_single_leaf_column(
            arrow_field.clone(),
            BlockEntry::Column(patched_page_col),
            page_len,
            non_dict_props.clone(),
        )?;
        if encoded.dictionary_page_offset.is_some() || encoded.num_values != page_len as i64 {
            return Ok(None);
        }
        reencoded_pages.insert(tp.page_idx, encoded);
    }

    if reencoded_pages.len() >= decoded.layout.data_pages.len() {
        return Ok(None);
    }

    let mut out_data = Vec::with_capacity(decoded.layout.data_pages.len() + reencoded_pages.len());
    let mut out_encodings = Vec::with_capacity(4);
    let mut total_compressed = 0i64;
    let mut total_uncompressed = 0i64;
    let mut total_num_values = 0i64;

    for (page_idx, span) in decoded.layout.data_pages.iter().enumerate() {
        if let Some(encoded) = reencoded_pages.remove(&page_idx) {
            for piece in encoded.data {
                if !piece.is_empty() {
                    out_data.push(piece);
                }
            }
            for enc in encoded.encodings {
                push_unique_encoding(&mut out_encodings, enc);
            }
            total_compressed += encoded.compressed_size;
            total_uncompressed += encoded.uncompressed_size;
            total_num_values += encoded.num_values;
        } else {
            for piece in chunk_parts(&raw.slice(span.byte_range.clone())) {
                if !piece.is_empty() {
                    out_data.push(piece);
                }
            }
            collect_page_encodings(&span.header, &mut out_encodings);
            total_compressed += span.byte_range.len() as i64;
            total_uncompressed += (span.header_len + span.header.uncompressed_size) as i64;
            total_num_values += (span.row_end - span.row_start) as i64;
        }
    }

    Ok(Some((
        PreEncodedColumnChunk {
            data: out_data,
            compression,
            encodings: out_encodings,
            compressed_size: total_compressed,
            uncompressed_size: total_uncompressed,
            num_values: total_num_values,
            data_page_offset: 0,
            dictionary_page_offset: None,
        },
        mem_size_delta,
    )))
}

/// Output of [`splice_bloom_index`]: the assembled `.bf` file (if any column retains a Bloom
/// filter) and the distinct counts measured for rebuilt Bloom columns.
pub(super) struct SplicedBloom {
    pub(super) pending: Option<PendingBloomIndex>,
    pub(super) column_distinct_count: HashMap<ColumnId, usize>,
}

/// Incrementally builds the replacement `.bf` Bloom filter file:
/// - Copies unchanged column filters zero-copy from `old_bloom_bytes`.
/// - Runs `BloomIndexBuilder` ONLY on `bloom_columns_map ∩ rebuild_columns`.
///
/// Returns `Ok(None)` if splicing is impossible (e.g., an existing `.bf` could not be loaded or
/// parsed), signalling the caller to fall back to the full-block builder.
#[allow(clippy::too_many_arguments)]
pub(super) fn splice_bloom_index(
    old_bloom_bytes: Option<Buffer>,
    old_bloom_existed: bool,
    bloom_columns_map: &BTreeMap<FieldIndex, TableField>,
    rebuild_columns: &BTreeSet<usize>,
    rebuilt_entries: &HashMap<FieldIndex, BlockEntry>,
    num_rows: usize,
    func_ctx: FunctionContext,
    bloom_index_type: BloomIndexType,
    new_location: Location,
) -> Result<Option<SplicedBloom>> {
    if bloom_columns_map.is_empty() {
        return Ok(Some(SplicedBloom {
            pending: None,
            column_distinct_count: HashMap::new(),
        }));
    }

    let changed_bloom_cols: Vec<(FieldIndex, TableField)> = bloom_columns_map
        .iter()
        .filter(|(idx, _)| rebuild_columns.contains(idx))
        .map(|(idx, f)| (*idx, f.clone()))
        .collect();

    // Fast path: no Bloom-indexed column changed at all — reuse old `.bf` verbatim!
    if changed_bloom_cols.is_empty() {
        if !old_bloom_existed {
            return Ok(Some(SplicedBloom {
                pending: None,
                column_distinct_count: HashMap::new(),
            }));
        }
        let Some(old_buf) = old_bloom_bytes else {
            return Ok(None);
        };
        if old_buf.is_empty() {
            return Ok(None);
        }
        return Ok(Some(SplicedBloom {
            pending: Some(PendingBloomIndex {
                file: PendingIndexFile {
                    location: new_location,
                    data: old_buf,
                },
                ngram_size: None,
                column_distinct_count: HashMap::new(),
            }),
            column_distinct_count: HashMap::new(),
        }));
    }

    // 1. Parse raw column chunks from old `.bf` (if it existed).
    let mut old_chunks: HashMap<String, PreEncodedColumnChunk> = HashMap::new();
    if old_bloom_existed {
        let Some(old_buf) = old_bloom_bytes else {
            return Ok(None);
        };
        let bytes = old_buf.to_bytes();
        let Ok(parquet_meta) = ParquetMetaDataReader::new().parse_and_finish(&bytes) else {
            return Ok(None);
        };
        if parquet_meta.num_row_groups() != 1 {
            return Ok(None);
        }
        let rg = parquet_meta.row_group(0);
        if rg.num_rows() != 1 {
            return Ok(None);
        }
        old_chunks.reserve(rg.num_columns());
        for col_meta in rg.columns() {
            let (offset, len) = col_meta.byte_range();
            let start = offset as usize;
            let end = start.saturating_add(len as usize);
            if end > bytes.len() {
                return Ok(None);
            }
            let chunk = PreEncodedColumnChunk {
                data: vec![bytes.slice(start..end)],
                compression: col_meta.compression(),
                encodings: col_meta.encodings().collect(),
                compressed_size: col_meta.compressed_size(),
                uncompressed_size: col_meta.uncompressed_size(),
                num_values: col_meta.num_values(),
                data_page_offset: col_meta.data_page_offset() - offset as i64,
                dictionary_page_offset: col_meta
                    .dictionary_page_offset()
                    .map(|d| d - offset as i64),
            };
            old_chunks.insert(col_meta.column_descr().name().to_string(), chunk);
        }
    }

    // 2. Build fresh Bloom filters ONLY for the changed Bloom-indexed columns.
    let mut sub_bloom_map = BTreeMap::new();
    let mut sub_entries = Vec::with_capacity(changed_bloom_cols.len());
    for (local_idx, (field_idx, field)) in changed_bloom_cols.iter().enumerate() {
        let Some(entry) = rebuilt_entries.get(field_idx) else {
            return Ok(None);
        };
        sub_bloom_map.insert(local_idx, field.clone());
        sub_entries.push(entry.clone());
    }
    let sub_block = DataBlock::new(sub_entries, num_rows);
    let mut builder = BloomIndexBuilder::create(func_ctx, bloom_index_type, sub_bloom_map, &[])?;
    builder.add_block(&sub_block)?;
    let maybe_new_bloom = builder.finalize()?;

    let mut column_distinct_count = HashMap::new();
    let mut new_filters: HashMap<String, BlockEntry> = HashMap::new();
    if let Some(new_bloom) = maybe_new_bloom {
        column_distinct_count = new_bloom.column_distinct_count.clone();
        let index_block = new_bloom.serialize_to_data_block()?;
        for (field, entry) in new_bloom
            .filter_schema
            .fields()
            .iter()
            .zip(index_block.take_columns())
        {
            new_filters.insert(field.name().to_string(), entry);
        }
    }

    // 3. Stitch unchanged filters zero-copy + newly built filters in deterministic schema order.
    let mut out_fields = Vec::with_capacity(bloom_columns_map.len());
    let mut passthrough_leaves = HashMap::new();
    let mut encoded_fields = HashMap::new();

    for (&field_idx, field) in bloom_columns_map {
        let filter_name = BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, field)?;
        if rebuild_columns.contains(&field_idx) {
            if let Some(entry) = new_filters.remove(&filter_name) {
                let out_idx = out_fields.len();
                out_fields.push(TableField::new(&filter_name, TableDataType::Binary));
                encoded_fields.insert(out_idx, entry);
            }
        } else if let Some(pre) = old_chunks.remove(&filter_name) {
            let out_idx = out_fields.len();
            out_fields.push(TableField::new(&filter_name, TableDataType::Binary));
            passthrough_leaves.insert(out_idx, pre);
        }
    }

    if out_fields.is_empty() {
        return Ok(Some(SplicedBloom {
            pending: None,
            column_distinct_count,
        }));
    }

    let out_schema = TableSchema::new(out_fields);
    let arrow_schema = Schema::from(&out_schema);
    let props = Arc::new(build_parquet_writer_properties(
        TableCompression::None,
        false,
        None::<&databend_storages_common_table_meta::meta::StatisticsOfColumns>,
        None,
        1,
        &out_schema,
        None,
        None,
        None,
    ));
    let serialized = assemble_parquet_with_passthrough(
        &arrow_schema,
        props,
        1,
        passthrough_leaves,
        encoded_fields,
    )?;

    Ok(Some(SplicedBloom {
        pending: Some(PendingBloomIndex {
            file: PendingIndexFile {
                location: new_location,
                data: Buffer::from(serialized.payload),
            },
            ngram_size: None,
            column_distinct_count: column_distinct_count.clone(),
        }),
        column_distinct_count,
    }))
}

/// Evaluates expression `CLUSTER BY` keys over ONLY the updated rows (`slice_len`) using
/// already-sliced before/after column entries (`col_idx -> (before_entry, after_entry)`).
///
/// Mirrors `evaluated_cluster_keys_changed` in `block_patch.rs`, without requiring full-block
/// column arrays to be materialized.
pub(super) fn evaluated_cluster_keys_changed_from_slices(
    generator: &ClusterStatsGenerator,
    changed_cluster_positions: &[usize],
    base_cols: usize,
    slice_len: usize,
    mut load_before_after: impl FnMut(usize) -> Result<Option<(BlockEntry, BlockEntry)>>,
) -> Result<bool> {
    if generator.eval_operators.is_empty() || generator.vector_operator().is_some() {
        return Ok(true);
    }
    if generator.stats_keys().iter().any(|key| {
        key.source_column_id.is_some() && changed_cluster_positions.contains(&key.offset)
    }) {
        return Ok(true);
    }
    let expected_base = generator
        .out_fields
        .len()
        .saturating_sub(generator.extra_key_num);
    if expected_base > base_cols {
        return Ok(true);
    }

    let mut referenced = BTreeSet::new();
    for op in &generator.eval_operators {
        match op {
            BlockOperator::Map {
                exprs,
                projections: None,
            } => {
                for expr in exprs {
                    for &col_id in expr.column_refs().keys() {
                        if col_id < expected_base {
                            referenced.insert(col_id);
                        }
                    }
                }
            }
            _ => return Ok(true),
        }
    }

    if slice_len == 0 {
        return Ok(false);
    }

    let dummy = BlockEntry::new_const_column(DataType::Null, Scalar::Null, slice_len);
    let mut before_cols = Vec::with_capacity(expected_base);
    let mut after_cols = Vec::with_capacity(expected_base);
    for col_idx in 0..expected_base {
        if referenced.contains(&col_idx) {
            let Some((before, after)) = load_before_after(col_idx)? else {
                return Ok(true);
            };
            before_cols.push(before);
            after_cols.push(after);
        } else {
            before_cols.push(dummy.clone());
            after_cols.push(dummy.clone());
        }
    }

    let before_eval = generator
        .eval_operators
        .iter()
        .try_fold(DataBlock::new(before_cols, slice_len), |block, op| {
            op.execute(&generator.func_ctx, block)
        })?;
    let after_eval = generator
        .eval_operators
        .iter()
        .try_fold(DataBlock::new(after_cols, slice_len), |block, op| {
            op.execute(&generator.func_ctx, block)
        })?;

    for key in generator.stats_keys() {
        if key.source_column_id.is_some() {
            continue;
        }
        if key.offset >= before_eval.num_columns() || key.offset >= after_eval.num_columns() {
            return Ok(true);
        }
        let b_col = before_eval.get_by_offset(key.offset);
        let a_col = after_eval.get_by_offset(key.offset);
        for row in 0..slice_len {
            let same = match (b_col.index(row), a_col.index(row)) {
                (Some(l), Some(r)) => same_value(l, r),
                _ => false,
            };
            if !same {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Evaluates `PARTITION BY` keys over ONLY the updated rows (`slice_len`) after the update and
/// checks whether every updated row keeps the exact same partition key values as
/// `origin_partition_stats` (for example, same-day timestamp updates under
/// `PARTITION BY (DATE_TRUNC(DAY, ts))`).
pub(super) fn partition_keys_preserved_from_slices(
    generator: &ClusterStatsGenerator,
    origin_partition_stats: &PartitionStatistics,
    base_cols: usize,
    slice_len: usize,
    mut load_after: impl FnMut(usize) -> Result<Option<BlockEntry>>,
) -> Result<bool> {
    if generator.partition_key_index.len() != origin_partition_stats.values.len() {
        return Ok(false);
    }
    if slice_len == 0 {
        return Ok(true);
    }
    let needs_eval = generator
        .partition_key_index
        .iter()
        .any(|&idx| idx >= base_cols);
    let expected_base = if needs_eval {
        let eb = generator
            .out_fields
            .len()
            .saturating_sub(generator.extra_key_num);
        if eb > base_cols {
            return Ok(false);
        }
        eb
    } else {
        base_cols
    };

    let mut referenced = BTreeSet::new();
    for &idx in &generator.partition_key_index {
        if idx < expected_base {
            referenced.insert(idx);
        }
    }
    if needs_eval {
        for op in &generator.eval_operators {
            match op {
                BlockOperator::Map {
                    exprs,
                    projections: None,
                } => {
                    for expr in exprs {
                        for &col_id in expr.column_refs().keys() {
                            if col_id < expected_base {
                                referenced.insert(col_id);
                            }
                        }
                    }
                }
                _ => return Ok(false),
            }
        }
    }

    let dummy = BlockEntry::new_const_column(DataType::Null, Scalar::Null, slice_len);
    let mut after_cols = Vec::with_capacity(expected_base);
    for col_idx in 0..expected_base {
        if referenced.contains(&col_idx) {
            let Some(after) = load_after(col_idx)? else {
                return Ok(false);
            };
            after_cols.push(after);
        } else {
            after_cols.push(dummy.clone());
        }
    }

    let evaluated = if needs_eval {
        generator
            .eval_operators
            .iter()
            .try_fold(DataBlock::new(after_cols, slice_len), |block, op| {
                op.execute(&generator.func_ctx, block)
            })?
    } else {
        DataBlock::new(after_cols, slice_len)
    };

    for (&part_idx, expected_val) in generator
        .partition_key_index
        .iter()
        .zip(&origin_partition_stats.values)
    {
        if part_idx >= evaluated.num_columns() {
            return Ok(false);
        }
        let col = evaluated.get_by_offset(part_idx);
        for row in 0..slice_len {
            let Some(actual) = col.index(row) else {
                return Ok(false);
            };
            if !same_value(actual, expected_val.as_ref()) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Verifies whether a linear-clustered block remains strictly sorted in identical row order after
/// updating `updated_offsets`, by checking ONLY the neighborhood
/// `{0, origin_num_rows - 1} ∪ {r - 1, r, r + 1 | r ∈ updated_offsets}` under the exact
/// `compare_columns` ordering used by `DataBlock::sort`.
///
/// For example, under `CLUSTER BY (ite_item_id, sit_site_id, ite_item_status, aud_upd_dt)`,
/// updating `ite_item_status` or `aud_upd_dt` on rows whose `(ite_item_id, sit_site_id)` strictly
/// separates them from their neighbors never changes row order.
///
/// Returns `Ok(Some(cluster_stats))` when order is preserved (reusing `origin_stats` verbatim
/// when the endpoints `[min, max]` are unchanged, else updating `[min, max]` at level `0`), or
/// `Ok(None)` when the block must be re-sorted via the full fallback path.
pub(super) fn verify_linear_cluster_order_and_stats(
    generator: &ClusterStatsGenerator,
    origin_stats: &ClusterStatistics,
    base_cols: usize,
    origin_num_rows: usize,
    updated_offsets: &[u32],
    mut load_after_at_offsets: impl FnMut(usize, &[u32]) -> Result<Option<BlockEntry>>,
) -> Result<Option<ClusterStatistics>> {
    if !generator.is_linear()
        || generator.vector_operator().is_some()
        || generator.stats_keys().is_empty()
        || !generator.matches_origin_cluster_key(Some(origin_stats))
        || origin_num_rows == 0
    {
        return Ok(None);
    }

    let needs_eval = !generator.eval_operators.is_empty()
        && generator.stats_keys().iter().any(|k| k.offset >= base_cols);
    let expected_base = if needs_eval {
        let eb = generator
            .out_fields
            .len()
            .saturating_sub(generator.extra_key_num);
        if eb > base_cols {
            return Ok(None);
        }
        eb
    } else {
        base_cols
    };

    let mut referenced = BTreeSet::new();
    for key in generator.stats_keys() {
        if key.offset < expected_base {
            referenced.insert(key.offset);
        }
    }
    if needs_eval {
        for op in &generator.eval_operators {
            match op {
                BlockOperator::Map {
                    exprs,
                    projections: None,
                } => {
                    for expr in exprs {
                        for &col_id in expr.column_refs().keys() {
                            if col_id < expected_base {
                                referenced.insert(col_id);
                            }
                        }
                    }
                }
                _ => return Ok(None),
            }
        }
    }

    let last_row = (origin_num_rows - 1) as u32;
    let mut check_offsets = Vec::with_capacity(updated_offsets.len() * 3 + 2);
    check_offsets.push(0);
    check_offsets.push(last_row);
    for &r in updated_offsets {
        if r > 0 {
            check_offsets.push(r - 1);
        }
        check_offsets.push(r);
        if r < last_row {
            check_offsets.push(r + 1);
        }
    }
    check_offsets.sort_unstable();
    check_offsets.dedup();
    let check_len = check_offsets.len();

    let dummy = BlockEntry::new_const_column(DataType::Null, Scalar::Null, check_len);
    let mut cols = Vec::with_capacity(expected_base);
    for col_idx in 0..expected_base {
        if referenced.contains(&col_idx) {
            let Some(entry) = load_after_at_offsets(col_idx, &check_offsets)? else {
                return Ok(None);
            };
            cols.push(entry);
        } else {
            cols.push(dummy.clone());
        }
    }

    let evaluated = if needs_eval {
        generator
            .eval_operators
            .iter()
            .try_fold(DataBlock::new(cols, check_len), |block, op| {
                op.execute(&generator.func_ctx, block)
            })?
    } else {
        DataBlock::new(cols, check_len)
    };

    let mut sort_cols = Vec::with_capacity(generator.stats_keys().len());
    for key in generator.stats_keys() {
        if key.offset >= evaluated.num_columns() {
            return Ok(None);
        }
        sort_cols.push(evaluated.get_by_offset(key.offset).to_column());
    }

    if check_len > 1 {
        let perm = compare_columns(sort_cols, check_len)?;
        if perm.len() != check_len || !perm.iter().enumerate().all(|(i, &p)| p as usize == i) {
            return Ok(None);
        }
    }

    // Order is strictly preserved! Recompute `[min, max]` from rows `0` and `origin_num_rows - 1`
    // (which sit at `check_offsets[0]` and `check_offsets[check_len - 1]`).
    let mut new_min = Vec::with_capacity(generator.stats_keys().len());
    let mut new_max = Vec::with_capacity(generator.stats_keys().len());
    for key in generator.stats_keys() {
        let entry = evaluated.get_by_offset(key.offset);
        let Some(first) = entry.index(0) else {
            return Ok(None);
        };
        let Some(last) = entry.index(check_len - 1) else {
            return Ok(None);
        };
        new_min.push(first.to_owned());
        new_max.push(last.to_owned());
    }

    if new_min == origin_stats.min && new_max == origin_stats.max {
        Ok(Some(origin_stats.clone()))
    } else {
        Ok(Some(ClusterStatistics::new(
            origin_stats.cluster_key_id,
            new_min,
            new_max,
            0,
        )))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::types::decimal::Decimal128Type;
    use databend_common_expression::types::decimal::DecimalDataType;
    use databend_common_expression::types::decimal::DecimalSize;
    use databend_storages_common_blocks::blocks_to_parquet_with_stats;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::io::BloomIndexState;

    fn read_parquet_blocks(bytes: Bytes) -> Vec<DataBlock> {
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .with_batch_size(usize::MAX)
            .build()
            .unwrap();
        let mut out = Vec::new();
        for batch in reader.by_ref() {
            let batch = batch.unwrap();
            let table_schema: TableSchema = batch.schema().as_ref().try_into().unwrap();
            let data_schema = DataSchema::from(&table_schema);
            out.push(DataBlock::from_record_batch(&data_schema, &batch).unwrap());
        }
        out
    }

    #[test]
    fn test_passthrough_and_multi_page_splice_roundtrip() {
        let dec_size = DecimalSize::new(20, 4).unwrap();
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new(
                "title",
                TableDataType::Nullable(Box::new(TableDataType::String)),
            ),
            TableField::new(
                "attrs",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            TableField::new(
                "price",
                TableDataType::Decimal(DecimalDataType::Decimal128(dec_size)),
            ),
            TableField::new("status", TableDataType::String),
        ]));

        let n = 4096usize;
        let ids: Vec<i64> = (0..n as i64).collect();
        let titles: Vec<Option<String>> = (0..n)
            .map(|i| (i % 13 != 0).then(|| format!("item_title_unique_{i:06}")))
            .collect();
        let attrs: Vec<Option<Vec<u8>>> = (0..n)
            .map(|i| {
                (i % 11 != 0).then(|| {
                    format!(r#"{{"sku":"SKU-{i}","qty":{}}}"#, i % 100)
                        .parse::<jsonb::OwnedJsonb>()
                        .unwrap()
                        .to_vec()
                })
            })
            .collect();
        let prices: Vec<i128> = (0..n as i128).map(|i| i * 10000 + 500).collect();
        let statuses: Vec<&str> = (0..n)
            .map(|i| if i % 2 == 0 { "active" } else { "paused" })
            .collect();

        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(ids.clone()),
            StringType::from_opt_data(titles.iter().map(|s| s.as_deref())),
            VariantType::from_opt_data(attrs.clone()),
            Decimal128Type::from_data_with_size(prices.clone(), Some(dec_size)),
            StringType::from_data(statuses.clone()),
        ]);

        // Write with enable_dictionary = true and 500 rows/page -> multi-page chunk where
        // `status` uses dictionary encoding (tests dict passthrough) while `attrs` (VARIANT)
        // disables dictionary encoding (tests multi-page non-dict splicing).
        let serialized = blocks_to_parquet_with_stats(
            &schema,
            vec![block.clone()],
            TableCompression::Zstd,
            true,
            None,
            None,
            Some(500),
            None,
            None,
        )
        .unwrap();
        let raw_file = Bytes::from(serialized.payload.concat());
        let rg = serialized.metadata.row_group(0);

        let col_raw = |idx: usize| -> Buffer {
            let (off, len) = rg.column(idx).byte_range();
            Buffer::from(raw_file.slice(off as usize..(off + len) as usize))
        };

        // Verify `status` (col 4) is dictionary-encoded and passes through cleanly.
        let status_layout = parse_non_repeated_pages(&col_raw(4), n).expect("status layout");
        assert!(status_layout.has_dictionary);

        // Pass through id (0), price (3), status (4) verbatim.
        let mut passthrough = HashMap::new();
        for &idx in &[0usize, 3, 4] {
            let chunk = passthrough_chunk_from_raw(
                &col_raw(idx),
                ParquetCompression::ZSTD(Default::default()),
                n as i64,
            )
            .expect("passthrough chunk");
            passthrough.insert(idx, chunk);
        }

        // Splice attrs (col 2): update rows 12 (page 0) and 355 (page 7) only!
        let attrs_raw = col_raw(2);
        let layout = parse_non_repeated_pages(&attrs_raw, n).expect("layout");
        assert!(!layout.has_dictionary);
        assert!(layout.data_pages.len() >= 4);

        // Decode pages 0 and last via standard Parquet layout check by building mini_col directly
        // from original column slices to test splice_changed_column independently.
        let first_span = &layout.data_pages[0];
        let last_idx = layout.data_pages.len() - 1;
        let last_span = &layout.data_pages[last_idx];
        let full_attrs = block.get_by_offset(2).to_column();
        let p0_len = (first_span.row_end - first_span.row_start) as usize;
        let plast_len = (last_span.row_end - last_span.row_start) as usize;
        let p0_col = full_attrs.slice(first_span.row_start as usize..first_span.row_end as usize);
        let plast_col = full_attrs.slice(last_span.row_start as usize..last_span.row_end as usize);
        let mini_col = Column::concat_columns(vec![p0_col, plast_col]).unwrap();

        let target_row_a = first_span.row_start + 12;
        let target_row_b = last_span.row_start + 5;
        let decoded = TouchedPagesDecoded {
            touched_pages: vec![
                TouchedPageSlice {
                    page_idx: 0,
                    row_start: first_span.row_start,
                    row_end: first_span.row_end,
                    mini_start: 0,
                },
                TouchedPageSlice {
                    page_idx: last_idx,
                    row_start: last_span.row_start,
                    row_end: last_span.row_end,
                    mini_start: p0_len,
                },
            ],
            layout,
            mini_col,
            matched_mini_indices: vec![12, (p0_len + 5) as u32],
        };
        let new_json_a =
            r#"{"sku":"UPDATED-A","qty":999}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let updates = vec![DataBlock::new_from_columns(vec![
            VariantType::from_opt_data(vec![Some(new_json_a.clone()), None]),
        ])];
        let updated_rows = vec![
            (target_row_a, 0usize, 0usize),
            (target_row_b, 0usize, 1usize),
        ];
        let write_settings = WriteSettings {
            table_compression: TableCompression::Zstd,
            data_page_rows: Some(500),
            ..Default::default()
        };
        let arrow_schema = Schema::from(schema.as_ref());
        let non_dict_props = build_non_dict_page_props(&write_settings, &schema.fields[2]);
        let (spliced_attrs, _delta) = splice_changed_column(
            &attrs_raw,
            &decoded,
            &updated_rows,
            &updates,
            0,
            &DataType::from(schema.fields[2].data_type()),
            &arrow_schema.fields()[2],
            ParquetCompression::ZSTD(Default::default()),
            &non_dict_props,
        )
        .unwrap()
        .expect("spliced chunk");
        assert_eq!(spliced_attrs.num_values, n as i64);
        assert!(plast_len > 5);
        passthrough.insert(2, spliced_attrs);

        // Re-encode title (col 1) via encoded_fields to exercise mixed passthrough + encoded.
        let mut new_titles = titles.clone();
        new_titles[target_row_a as usize] = Some("UPDATED_TITLE".to_string());
        let encoded_fields = HashMap::from([(
            1usize,
            BlockEntry::Column(StringType::from_opt_data(
                new_titles.iter().map(|s| s.as_deref()),
            )),
        )]);

        let out_props = Arc::new(build_parquet_writer_properties(
            TableCompression::Zstd,
            true,
            None::<&databend_storages_common_table_meta::meta::StatisticsOfColumns>,
            None,
            n,
            &schema,
            Some(500),
            None,
            None,
        ));
        let assembled = assemble_parquet_with_passthrough(
            &arrow_schema,
            out_props,
            n,
            passthrough,
            encoded_fields,
        )
        .unwrap();

        let roundtrip_blocks = read_parquet_blocks(Bytes::from(assembled.payload.concat()));
        assert_eq!(roundtrip_blocks.len(), 1);
        let rt = &roundtrip_blocks[0];
        assert_eq!(rt.num_rows(), n);
        assert_eq!(
            rt.get_by_offset(0).to_column(),
            block.get_by_offset(0).to_column()
        );
        assert_eq!(
            rt.get_by_offset(1).to_column(),
            StringType::from_opt_data(new_titles.iter().map(|s| s.as_deref()))
        );
        let mut expected_attrs = attrs;
        expected_attrs[target_row_a as usize] = Some(new_json_a);
        expected_attrs[target_row_b as usize] = None;
        assert_eq!(
            rt.get_by_offset(2).to_column(),
            VariantType::from_opt_data(expected_attrs)
        );
        assert_eq!(
            rt.get_by_offset(3).to_column(),
            block.get_by_offset(3).to_column()
        );
        assert_eq!(
            rt.get_by_offset(4).to_column(),
            block.get_by_offset(4).to_column()
        );
    }

    #[test]
    fn test_splice_bloom_index_preserves_unchanged_and_rebuilds_changed() {
        let mut f0 = TableField::new("a", TableDataType::Number(NumberDataType::Int64));
        f0.column_id = 10;
        let mut f1 = TableField::new("b", TableDataType::String);
        f1.column_id = 11;
        let mut f2 = TableField::new("c", TableDataType::Number(NumberDataType::Int64));
        f2.column_id = 12;
        let mut f3 = TableField::new("d", TableDataType::String);
        f3.column_id = 13;

        let bloom_map = BTreeMap::from([
            (0usize, f0.clone()),
            (1usize, f1.clone()),
            (2usize, f2.clone()),
            (3usize, f3.clone()),
        ]);

        let old_block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1i64, 2, 3, 4]), // a: 4 distinct -> kept
            StringType::from_data(vec!["x", "y", "z", "w"]), // b: 4 distinct -> changed
            Int64Type::from_data(vec![10i64, 20, 30, 40]), // c: 4 distinct -> changed to const
            StringType::from_data(vec!["k", "k", "k", "k"]), // d: 1 distinct -> omitted
        ]);
        let mut orig_builder = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::Xor8,
            bloom_map.clone(),
            &[],
        )
        .unwrap();
        orig_builder.add_block(&old_block).unwrap();
        let orig_index = orig_builder.finalize().unwrap().unwrap();
        let orig_state =
            BloomIndexState::from_bloom_index(&orig_index, ("old.bf".into(), BlockFilter::VERSION))
                .unwrap();

        let rebuild_cols = BTreeSet::from([1usize, 2usize]);
        let rebuilt_entries = HashMap::from([
            (
                1usize,
                BlockEntry::Column(StringType::from_data(vec!["m", "n", "p", "q"])),
            ),
            (
                2usize,
                BlockEntry::Column(Int64Type::from_data(vec![7i64, 7, 7, 7])),
            ),
        ]);

        let SplicedBloom {
            pending: pending_opt,
            column_distinct_count: ndvs,
        } = splice_bloom_index(
            Some(orig_state.data()),
            true,
            &bloom_map,
            &rebuild_cols,
            &rebuilt_entries,
            4,
            FunctionContext::default(),
            BloomIndexType::Xor8,
            ("new.bf".into(), BlockFilter::VERSION),
        )
        .unwrap()
        .expect("splice succeeded");

        let pending = pending_opt.expect("new bloom file");
        assert_eq!(ndvs.get(&11), Some(&4));
        assert_eq!(ndvs.get(&12), Some(&1));

        let new_bytes = pending.file.data.to_bytes();
        let new_meta = ParquetMetaDataReader::new()
            .parse_and_finish(&new_bytes)
            .unwrap();
        let col_names: Vec<&str> = new_meta
            .row_group(0)
            .columns()
            .iter()
            .map(|c| c.column_descr().name())
            .collect();
        let expected_a = BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, &f0).unwrap();
        let expected_b = BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, &f1).unwrap();
        // `c` dropped to 1 distinct -> omitted; `d` stayed omitted.
        assert_eq!(col_names, vec![expected_a.as_str(), expected_b.as_str()]);
    }
}
