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

//! Pure Parquet chunk passthrough and page-level splicing for in-place block patching.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::converts::arrow::table_schema_arrow_leaf_paths;
use databend_common_expression::types::DataType;
use databend_common_hashtable::RowPtr;
use databend_storages_common_blocks::PreEncodedColumnChunk;
use databend_storages_common_blocks::SingleLeafEncoder;
use databend_storages_common_io::BufferReader;
use databend_storages_common_table_meta::meta::Compression;
use opendal::Buffer;
use parquet::arrow::FieldLevels;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::basic::Compression as ParquetCompression;
use parquet::basic::Encoding as ParquetEncoding;
use parquet::column::page::PageReader;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::properties::WriterPropertiesPtr;
use parquet::file::properties::WriterVersion;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::ColumnPath;

use super::block_patch::patch_column;
use super::block_patch::same_value;
use crate::io::WriteSettings;
use crate::io::read::DATA_PAGE;
use crate::io::read::DATA_PAGE_V2;
use crate::io::read::DICTIONARY_PAGE;
use crate::io::read::PageHeader;
use crate::io::read::ParquetReadSchema;
use crate::io::read::chunk_parts;
use crate::io::read::pages;

#[allow(deprecated)]
fn enc_from_i32(code: i32) -> Option<ParquetEncoding> {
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

fn push_unique(out: &mut Vec<ParquetEncoding>, enc: ParquetEncoding) {
    if !out.contains(&enc) {
        out.push(enc);
    }
}

fn collect_encodings(h: &PageHeader, out: &mut Vec<ParquetEncoding>) {
    for code in [h.encoding, h.def_level_encoding, h.rep_level_encoding]
        .into_iter()
        .flatten()
    {
        if let Some(e) = enc_from_i32(code) {
            push_unique(out, e);
        }
    }
    if h.page_type == DATA_PAGE_V2
        && (h.def_levels_len.unwrap_or(0) > 0 || h.rep_levels_len.unwrap_or(0) > 0)
    {
        push_unique(out, ParquetEncoding::RLE);
    }
}

/// Non-dictionary `WriterProperties` matching Databend's single-column encoding settings.
pub(super) fn build_non_dict_page_props(
    ws: &WriteSettings,
    field: &TableField,
) -> WriterPropertiesPtr {
    let mut b = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(ws.table_compression.into())
        .set_max_row_group_row_count(Some(usize::MAX))
        .set_encoding(ParquetEncoding::PLAIN)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(false);
    if let Some(rows) = ws.data_page_rows {
        b = b.set_data_page_row_count_limit(rows);
    }
    if let Some(bytes) = ws.data_page_bytes {
        b = b.set_data_page_size_limit(bytes);
    }
    if field.data_type().remove_nullable() == TableDataType::String {
        let s = TableSchema::new(vec![field.clone()]);
        for (_, path) in table_schema_arrow_leaf_paths(&s) {
            b = b.set_column_encoding(
                ColumnPath::from(path),
                ParquetEncoding::DELTA_LENGTH_BYTE_ARRAY,
            );
        }
    }
    Arc::new(b.build())
}

/// Wraps an untouched Parquet column chunk (`raw`) into a [`PreEncodedColumnChunk`] without
/// decompressing payloads, scanning only its Thrift page headers.
pub(super) fn passthrough_chunk_from_raw(
    raw: &Buffer,
    compression: ParquetCompression,
    num_values: i64,
) -> Option<PreEncodedColumnChunk> {
    let parts = chunk_parts(raw);
    let parsed = pages(&parts)?;
    if parsed.is_empty() {
        return None;
    }
    let (mut start, mut comp, mut uncomp) = (0usize, 0usize, 0usize);
    let (mut dict_off, mut data_off) = (None, None);
    let mut encodings = Vec::with_capacity(4);
    for (idx, p) in parsed.iter().enumerate() {
        let hlen = p.data.start.checked_sub(start)?;
        comp = comp.checked_add(p.data.end - start)?;
        uncomp = uncomp.checked_add(hlen.checked_add(p.header.uncompressed_size)?)?;
        collect_encodings(&p.header, &mut encodings);
        if idx == 0 && p.header.page_type == DICTIONARY_PAGE {
            dict_off = Some(0);
        } else if matches!(p.header.page_type, DATA_PAGE | DATA_PAGE_V2) {
            data_off.get_or_insert(start as i64);
        } else {
            return None;
        }
        start = p.data.end;
    }
    (comp == raw.len()).then_some(PreEncodedColumnChunk {
        data: parts,
        compression,
        encodings,
        compressed_size: comp as i64,
        uncompressed_size: uncomp as i64,
        num_values,
        data_page_offset: data_off?,
        dictionary_page_offset: dict_off,
    })
}

struct PageSpan {
    byte_range: Range<usize>,
    header_len: usize,
    row_start: u32,
    row_end: u32,
    header: PageHeader,
}

/// Parses a non-dictionary, non-repeated leaf chunk (`1` or more data pages) into its raw parts
/// and [`PageSpan`]s.
fn parse_non_dict_data_pages(
    raw: &Buffer,
    origin_num_rows: usize,
) -> Option<(Vec<Bytes>, Vec<PageSpan>)> {
    let parts = chunk_parts(raw);
    let parsed = pages(&parts)?;
    if parsed.is_empty() {
        return None;
    }
    let mut data_pages = Vec::with_capacity(parsed.len());
    let (mut start, mut row_start) = (0usize, 0u32);
    for p in parsed {
        if p.header.page_type == DICTIONARY_PAGE
            || p.header.is_dictionary_encoded()
            || !matches!(p.header.page_type, DATA_PAGE | DATA_PAGE_V2)
        {
            return None;
        }
        let header_len = p.data.start.checked_sub(start)?;
        let rows = match p.header.page_type {
            DATA_PAGE_V2 => {
                let nr = p.header.num_rows?;
                if p.header.num_values.is_some_and(|nv| nv != nr) {
                    return None;
                }
                nr
            }
            DATA_PAGE => p.header.num_values?,
            _ => unreachable!(),
        };
        let row_end = row_start.checked_add(u32::try_from(rows).ok()?)?;
        data_pages.push(PageSpan {
            byte_range: start..p.data.end,
            header_len,
            row_start,
            row_end,
            header: p.header,
        });
        row_start = row_end;
        start = p.data.end;
    }
    (start == raw.len() && row_start as usize == origin_num_rows).then_some((parts, data_pages))
}

fn find_touched_pages(
    data_pages: &[PageSpan],
    sorted_offsets: &[u32],
) -> Vec<(usize, Range<usize>)> {
    let mut touched = Vec::new();
    let mut u = 0usize;
    for (idx, span) in data_pages.iter().enumerate() {
        while u < sorted_offsets.len() && sorted_offsets[u] < span.row_start {
            u += 1;
        }
        let s = u;
        while u < sorted_offsets.len() && sorted_offsets[u] < span.row_end {
            u += 1;
        }
        if s < u {
            touched.push((idx, s..u));
        }
        if u >= sorted_offsets.len() {
            break;
        }
    }
    touched
}

fn passthrough_from_parsed_pages(
    parts: Vec<Bytes>,
    data_pages: &[PageSpan],
    compression: ParquetCompression,
) -> PreEncodedColumnChunk {
    let mut encodings = Vec::with_capacity(4);
    let (mut comp, mut uncomp, mut num_values) = (0i64, 0i64, 0i64);
    for span in data_pages {
        collect_encodings(&span.header, &mut encodings);
        comp += span.byte_range.len() as i64;
        uncomp += (span.header_len + span.header.uncompressed_size) as i64;
        num_values += (span.row_end - span.row_start) as i64;
    }
    PreEncodedColumnChunk {
        data: parts,
        compression,
        encodings,
        compressed_size: comp,
        uncompressed_size: uncomp,
        num_values,
        data_page_offset: 0,
        dictionary_page_offset: None,
    }
}

fn stitch_pages(
    raw: &Buffer,
    data_pages: &[PageSpan],
    mut reencoded: HashMap<usize, PreEncodedColumnChunk>,
    compression: ParquetCompression,
) -> PreEncodedColumnChunk {
    let mut out_data = Vec::with_capacity(data_pages.len() + reencoded.len());
    let mut encodings = Vec::with_capacity(4);
    let (mut comp, mut uncomp, mut num_values) = (0i64, 0i64, 0i64);
    for (idx, span) in data_pages.iter().enumerate() {
        if let Some(enc) = reencoded.remove(&idx) {
            out_data.extend(enc.data.into_iter().filter(|b| !b.is_empty()));
            enc.encodings
                .into_iter()
                .for_each(|e| push_unique(&mut encodings, e));
            comp += enc.compressed_size;
            uncomp += enc.uncompressed_size;
            num_values += enc.num_values;
        } else {
            out_data.extend(
                chunk_parts(&raw.slice(span.byte_range.clone()))
                    .into_iter()
                    .filter(|b| !b.is_empty()),
            );
            collect_encodings(&span.header, &mut encodings);
            comp += span.byte_range.len() as i64;
            uncomp += (span.header_len + span.header.uncompressed_size) as i64;
            num_values += (span.row_end - span.row_start) as i64;
        }
    }
    PreEncodedColumnChunk {
        data: out_data,
        compression,
        encodings,
        compressed_size: comp,
        uncompressed_size: uncomp,
        num_values,
        data_page_offset: 0,
        dictionary_page_offset: None,
    }
}

pub(super) struct SplicedLeafResult {
    pub(super) chunk: PreEncodedColumnChunk,
    pub(super) mem_size_delta: i64,
    pub(super) null_count_delta: i64,
}

pub(super) enum NonDictInspectOutcome {
    Unsupported,
    Unchanged(PreEncodedColumnChunk),
    Changed(SplicedLeafResult),
}

pub(super) fn col_nulls(col: &Column) -> i64 {
    match col.validity() {
        (_, Some(b)) => b.null_count() as i64,
        (true, None) => col.len() as i64,
        (false, None) => 0,
    }
}

/// Single-pass touched-page inspection and dirty-page splicing for non-dictionary single-leaf
/// columns (e.g. `VARIANT`, `BINARY`).
///
/// Each page containing at least one offset in `updated_offsets` is decompressed AT MOST ONCE:
/// 1. Only the `updated_offsets` falling inside that page are probed from the decompressed page in
///    memory and compared with `new_values` via [`same_value`].
/// 2. Clean pages (all matched rows equal) are NOT decoded in full or re-compressed; their raw
///    compressed bytes are stitched zero-copy.
/// 3. Dirty pages are decoded from the already-decompressed in-memory page (zero second
///    decompression), patched on only their dirty rows, and re-encoded via `encoder` — working
///    even when `data_pages.len() == 1` or all pages contain a matched row.
#[allow(clippy::too_many_arguments)]
pub(super) fn inspect_and_splice_non_dict_column(
    read_schema: &ParquetReadSchema,
    field_name: &str,
    field_levels: &FieldLevels,
    column_id: ColumnId,
    raw: &Buffer,
    block_compression: Compression,
    origin_num_rows: usize,
    updated_offsets: &[u32],
    new_values: &Column,
    data_type: &DataType,
    encoder: &SingleLeafEncoder,
) -> Result<NonDictInspectOutcome> {
    let pq_comp = ParquetCompression::from(block_compression);
    let Some((parts, data_pages)) = parse_non_dict_data_pages(raw, origin_num_rows) else {
        return Ok(NonDictInspectOutcome::Unsupported);
    };
    let touched = find_touched_pages(&data_pages, updated_offsets);
    if touched.is_empty() {
        return Ok(NonDictInspectOutcome::Unchanged(
            passthrough_from_parsed_pages(parts, &data_pages, pq_comp),
        ));
    }
    let Some(col_descr) = read_schema.leaf_column_descriptor(column_id) else {
        return Ok(NonDictInspectOutcome::Unsupported);
    };

    let mut reencoded = HashMap::new();
    let (mut mem_size_delta, mut null_count_delta) = (0i64, 0i64);
    for (idx, upd_range) in touched {
        let sp = &data_pages[idx];
        let page_len = (sp.row_end - sp.row_start) as usize;
        if page_len == 0 {
            return Ok(NonDictInspectOutcome::Unsupported);
        }
        let page_buf = raw.slice(sp.byte_range.clone());
        let chunk_meta = ColumnChunkMetaData::builder(col_descr.clone())
            .set_compression(pq_comp)
            .set_data_page_offset(0)
            .set_total_compressed_size(page_buf.len() as i64)
            .build()?;
        let mut page_reader = SerializedPageReader::new(
            Arc::new(BufferReader(page_buf)),
            &chunk_meta,
            page_len,
            None,
        )?;
        let Some(decompressed_page) = page_reader.get_next_page()? else {
            return Ok(NonDictInspectOutcome::Unsupported);
        };
        if page_reader.get_next_page()?.is_some() {
            return Ok(NonDictInspectOutcome::Unsupported);
        }

        let probe_len = upd_range.len();
        let probed = if probe_len == page_len {
            read_schema.decode_in_memory_single_leaf_page(
                field_name,
                data_type,
                field_levels,
                column_id,
                page_len,
                decompressed_page.clone(),
                None,
            )?
        } else {
            let sel = RowSelection::from_consecutive_ranges(
                upd_range.clone().map(|u| {
                    let rel = (updated_offsets[u] - sp.row_start) as usize;
                    rel..rel + 1
                }),
                page_len,
            );
            read_schema.decode_in_memory_single_leaf_page(
                field_name,
                data_type,
                field_levels,
                column_id,
                page_len,
                decompressed_page.clone(),
                Some(sel),
            )?
        };
        if probed.len() != probe_len {
            return Ok(NonDictInspectOutcome::Unsupported);
        }

        let mut dirty_in_page: Vec<(u32, u32)> = Vec::new();
        for (j, u) in upd_range.clone().enumerate() {
            let same = match (probed.index(j), new_values.index(u)) {
                (Some(old), Some(new)) => same_value(old, new),
                _ => false,
            };
            if !same {
                dirty_in_page.push((updated_offsets[u] - sp.row_start, u as u32));
            }
        }
        if dirty_in_page.is_empty() {
            continue;
        }

        let old_page = if probe_len == page_len {
            probed
        } else {
            let full = read_schema.decode_in_memory_single_leaf_page(
                field_name,
                data_type,
                field_levels,
                column_id,
                page_len,
                decompressed_page,
                None,
            )?;
            if full.len() != page_len {
                return Ok(NonDictInspectOutcome::Unsupported);
            }
            full
        };

        let mut src: Vec<RowPtr> = (0..page_len as u32)
            .map(|row_index| RowPtr {
                chunk_index: 0,
                row_index,
            })
            .collect();
        for (rel_row, new_idx) in dirty_in_page {
            src[rel_row as usize] = RowPtr {
                chunk_index: 1,
                row_index: new_idx,
            };
        }
        let (old_mem, old_nulls) = (old_page.memory_size(false) as i64, col_nulls(&old_page));
        let patched = patch_column(
            old_page,
            std::iter::once(new_values.clone()),
            data_type,
            &src,
        );
        mem_size_delta += patched.memory_size(false) as i64 - old_mem;
        null_count_delta += col_nulls(&patched) - old_nulls;
        let enc = encoder.encode(BlockEntry::Column(patched), page_len)?;
        if enc.dictionary_page_offset.is_some() || enc.num_values != page_len as i64 {
            return Ok(NonDictInspectOutcome::Unsupported);
        }
        reencoded.insert(idx, enc);
    }

    if reencoded.is_empty() {
        Ok(NonDictInspectOutcome::Unchanged(
            passthrough_from_parsed_pages(parts, &data_pages, pq_comp),
        ))
    } else {
        Ok(NonDictInspectOutcome::Changed(SplicedLeafResult {
            chunk: stitch_pages(raw, &data_pages, reencoded, pq_comp),
            mem_size_delta,
            null_count_delta,
        }))
    }
}

/// Re-encodes ONLY the pages containing at least one changed row (where `old_entry` differs from
/// `new_vals` at `updated_offsets`) from an already-patched full column (e.g., high-cardinality
/// non-dictionary `VARCHAR`), stitching untouched compressed pages zero-copy without allocating
/// per-column dirty-row offset vectors.
pub(super) fn splice_from_patched_column(
    raw: &Buffer,
    old_entry: &BlockEntry,
    patched_col: &Column,
    updated_offsets: &[u32],
    new_vals: &Column,
    parquet_compression: ParquetCompression,
    encoder: &SingleLeafEncoder,
) -> Result<Option<PreEncodedColumnChunk>> {
    let Some((_, data_pages)) = parse_non_dict_data_pages(raw, patched_col.len()) else {
        return Ok(None);
    };
    if data_pages.len() <= 1 {
        return Ok(None);
    }
    let touched = find_touched_pages(&data_pages, updated_offsets);
    if touched.is_empty() {
        return Ok(None);
    }
    let mut dirty_pages = Vec::new();
    for (idx, upd_range) in touched {
        let page_dirty = upd_range.into_iter().any(|u| {
            let off = updated_offsets[u] as usize;
            match (old_entry.index(off), new_vals.index(u)) {
                (Some(old), Some(new)) => !same_value(old, new),
                _ => true,
            }
        });
        if page_dirty {
            dirty_pages.push(idx);
        }
    }
    if dirty_pages.is_empty() || dirty_pages.len() >= data_pages.len() {
        return Ok(None);
    }
    let mut reencoded = HashMap::with_capacity(dirty_pages.len());
    for idx in dirty_pages {
        let sp = &data_pages[idx];
        let page_len = (sp.row_end - sp.row_start) as usize;
        let enc = encoder.encode(
            BlockEntry::Column(patched_col.slice(sp.row_start as usize..sp.row_end as usize)),
            page_len,
        )?;
        if enc.dictionary_page_offset.is_some() || enc.num_values != page_len as i64 {
            return Ok(None);
        }
        reencoded.insert(idx, enc);
    }
    Ok(Some(stitch_pages(
        raw,
        &data_pages,
        reencoded,
        parquet_compression,
    )))
}

#[cfg(test)]
mod tests {
    use arrow_schema::Schema;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_storages_common_blocks::assemble_parquet_with_passthrough;
    use databend_storages_common_blocks::blocks_to_parquet_with_stats;
    use databend_storages_common_blocks::build_parquet_writer_properties;
    use databend_storages_common_table_meta::table::TableCompression;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    #[test]
    fn test_passthrough_and_splice_roundtrip() {
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new(
                "attrs",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            TableField::new("status", TableDataType::String),
        ]));
        let n = 4096usize;
        let attrs: Vec<Option<Vec<u8>>> = (0..n)
            .map(|i| {
                (i % 11 != 0).then(|| {
                    format!(r#"{{"sku":"SKU-{i}"}}"#)
                        .parse::<jsonb::OwnedJsonb>()
                        .unwrap()
                        .to_vec()
                })
            })
            .collect();
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data((0..n as i64).collect::<Vec<_>>()),
            VariantType::from_opt_data(attrs.clone()),
            StringType::from_data(
                (0..n)
                    .map(|i| if i % 2 == 0 { "a" } else { "b" })
                    .collect::<Vec<_>>(),
            ),
        ]);
        let ser = blocks_to_parquet_with_stats(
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
        let raw = Bytes::from(ser.payload.concat());
        let rg = ser.metadata.row_group(0);
        let col_raw = |i: usize| {
            let (o, l) = rg.column(i).byte_range();
            Buffer::from(raw.slice(o as usize..(o + l) as usize))
        };
        let mut pt = HashMap::new();
        for i in [0usize, 2] {
            pt.insert(
                i,
                passthrough_chunk_from_raw(
                    &col_raw(i),
                    ParquetCompression::ZSTD(Default::default()),
                    n as i64,
                )
                .unwrap(),
            );
        }
        let unchanged_1500 = attrs[1500].clone();
        let new_12 = Some(r#"{"sku":"NEW"}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec());
        let mut exp = attrs;
        exp[12] = new_12.clone();
        exp[3900] = None;
        let patched = VariantType::from_opt_data(exp);
        let new_vals = VariantType::from_opt_data(vec![new_12, unchanged_1500, None]);
        let arrow_schema = Schema::from(schema.as_ref());
        let ws = WriteSettings {
            table_compression: TableCompression::Zstd,
            data_page_rows: Some(500),
            ..Default::default()
        };
        let props = build_non_dict_page_props(&ws, &schema.fields[1]);
        let encoder = SingleLeafEncoder::try_new(arrow_schema.fields()[1].clone(), props).unwrap();
        pt.insert(
            1,
            splice_from_patched_column(
                &col_raw(1),
                block.get_by_offset(1),
                &patched,
                &[12, 1500, 3900],
                &new_vals,
                ParquetCompression::ZSTD(Default::default()),
                &encoder,
            )
            .unwrap()
            .unwrap(),
        );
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
        let asm =
            assemble_parquet_with_passthrough(&arrow_schema, out_props, n, pt, HashMap::new())
                .unwrap();
        let batch = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(asm.payload.concat()))
            .unwrap()
            .with_batch_size(usize::MAX)
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let ts: TableSchema = batch.schema().as_ref().try_into().unwrap();
        let rt = DataBlock::from_record_batch(&DataSchema::from(&ts), &batch).unwrap();
        assert_eq!(
            rt.get_by_offset(0).to_column(),
            block.get_by_offset(0).to_column()
        );
        assert_eq!(rt.get_by_offset(1).to_column(), patched);
        assert_eq!(
            rt.get_by_offset(2).to_column(),
            block.get_by_offset(2).to_column()
        );
    }

    #[test]
    fn test_inspect_and_splice_all_pages_touched_and_single_page() {
        let f0 = TableField::new("id", TableDataType::Number(NumberDataType::Int64));
        let f1 = TableField::new(
            "attrs",
            TableDataType::Nullable(Box::new(TableDataType::Variant)),
        );
        let schema = Arc::new(TableSchema::new(vec![f0, f1]));
        let attrs_col_id = schema.fields[1].column_id();
        let arrow_schema = Schema::from(schema.as_ref());
        let read_schema = ParquetReadSchema::try_new(&schema, None, None).unwrap();
        let levels = read_schema.single_field_levels(&schema.fields[1]).unwrap();

        for (n, page_rows) in [(4096usize, Some(500usize)), (300usize, None)] {
            let attrs: Vec<Option<Vec<u8>>> = (0..n)
                .map(|i| {
                    (i % 7 != 0).then(|| {
                        format!(r#"{{"k":{i},"v":"item-{i}"}}"#)
                            .parse::<jsonb::OwnedJsonb>()
                            .unwrap()
                            .to_vec()
                    })
                })
                .collect();
            let block = DataBlock::new_from_columns(vec![
                Int64Type::from_data((0..n as i64).collect::<Vec<_>>()),
                VariantType::from_opt_data(attrs.clone()),
            ]);
            let ser = blocks_to_parquet_with_stats(
                &schema,
                vec![block.clone()],
                TableCompression::Zstd,
                true,
                None,
                None,
                page_rows,
                None,
                None,
            )
            .unwrap();
            let raw = Bytes::from(ser.payload.concat());
            let rg = ser.metadata.row_group(0);
            let (o0, l0) = rg.column(0).byte_range();
            let (o1, l1) = rg.column(1).byte_range();
            let raw_id = Buffer::from(raw.slice(o0 as usize..(o0 + l0) as usize));
            let raw_var = Buffer::from(raw.slice(o1 as usize..(o1 + l1) as usize));

            let ws = WriteSettings {
                table_compression: TableCompression::Zstd,
                data_page_rows: page_rows,
                ..Default::default()
            };
            let props = build_non_dict_page_props(&ws, &schema.fields[1]);
            let encoder =
                SingleLeafEncoder::try_new(arrow_schema.fields()[1].clone(), props).unwrap();
            let dt = DataType::from(schema.fields[1].data_type());

            // Touch EVERY page (`[10, 1200, 2200, 3500]` for 4 pages, or `[10, 200]` for 1 page).
            let offsets: Vec<u32> = if n == 4096 {
                vec![10, 1200, 2200, 3500]
            } else {
                vec![10, 200]
            };
            let (_, orig_pages) = parse_non_dict_data_pages(&raw_var, n).unwrap();
            if n == 4096 {
                assert!(orig_pages.len() >= 4);
            } else {
                assert_eq!(orig_pages.len(), 1);
            }
            assert_eq!(
                find_touched_pages(&orig_pages, &offsets).len(),
                orig_pages.len()
            );

            // 1. All matched values equal stored values -> Unchanged zero-copy passthrough.
            let same_vals = VariantType::from_opt_data(
                offsets
                    .iter()
                    .map(|&idx| attrs[idx as usize].clone())
                    .collect::<Vec<_>>(),
            );
            match inspect_and_splice_non_dict_column(
                &read_schema,
                "attrs",
                &levels,
                attrs_col_id,
                &raw_var,
                Compression::Zstd,
                n,
                &offsets,
                &same_vals,
                &dt,
                &encoder,
            )
            .unwrap()
            {
                NonDictInspectOutcome::Unchanged(pre) => {
                    assert_eq!(Bytes::from(pre.data.concat()), raw_var.to_bytes());
                }
                _ => panic!("expected Unchanged for identical values (n={n})"),
            }

            // 2. Only ONE row changes while every page contains a matched row -> Changed, and for
            //    the 4-page case clean pages remain byte-identical!
            let mut changed_slice: Vec<Option<Vec<u8>>> = offsets
                .iter()
                .map(|&idx| attrs[idx as usize].clone())
                .collect();
            let dirty_slot = if n == 4096 { 2 } else { 1 };
            let dirty_row = offsets[dirty_slot] as usize;
            let new_blob =
                r#"{"k":999999,"v":"patched"}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
            changed_slice[dirty_slot] = Some(new_blob.clone());
            let new_vals = VariantType::from_opt_data(changed_slice);

            let sp = match inspect_and_splice_non_dict_column(
                &read_schema,
                "attrs",
                &levels,
                attrs_col_id,
                &raw_var,
                Compression::Zstd,
                n,
                &offsets,
                &new_vals,
                &dt,
                &encoder,
            )
            .unwrap()
            {
                NonDictInspectOutcome::Changed(sp) => sp,
                _ => panic!("expected Changed (n={n})"),
            };

            if n == 4096 {
                // Page 0 (first page) was clean, so its exact compressed bytes remain at offset 0!
                let p0_len = orig_pages[0].byte_range.len();
                let spliced_bytes = Bytes::from(sp.chunk.data.clone().concat());
                assert_eq!(&spliced_bytes[..p0_len], &raw_var.to_bytes()[..p0_len]);
            }

            let mut pt = HashMap::new();
            pt.insert(
                0,
                passthrough_chunk_from_raw(
                    &raw_id,
                    ParquetCompression::ZSTD(Default::default()),
                    n as i64,
                )
                .unwrap(),
            );
            pt.insert(1, sp.chunk);
            let out_props = Arc::new(build_parquet_writer_properties(
                TableCompression::Zstd,
                true,
                None::<&databend_storages_common_table_meta::meta::StatisticsOfColumns>,
                None,
                n,
                &schema,
                page_rows,
                None,
                None,
            ));
            let asm =
                assemble_parquet_with_passthrough(&arrow_schema, out_props, n, pt, HashMap::new())
                    .unwrap();
            let batch = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(asm.payload.concat()))
                .unwrap()
                .with_batch_size(usize::MAX)
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let ts: TableSchema = batch.schema().as_ref().try_into().unwrap();
            let rt = DataBlock::from_record_batch(&DataSchema::from(&ts), &batch).unwrap();
            let mut expected = attrs;
            let expected_null_delta = if expected[dirty_row].is_none() { -1 } else { 0 };
            expected[dirty_row] = Some(new_blob);
            assert_eq!(sp.null_count_delta, expected_null_delta);
            assert_eq!(
                rt.get_by_offset(1).to_column(),
                VariantType::from_opt_data(expected)
            );
        }
    }
}
