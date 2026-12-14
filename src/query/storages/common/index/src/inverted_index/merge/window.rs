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

//! Merging one term window: decode postings of every source once and pack per-output postings
//! in output row order as compact LEB128 varints.

use std::io;
use std::ops::Range;
use std::sync::Arc;

use tantivy::directory::OwnedBytes;
use tantivy::index::InvertedIndexReader;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;
use tantivy::schema::FieldType;
use tantivy::schema::IndexRecordOption;

use super::fast_postings::DirectPostingsDecoder;
use super::invalid;
use super::plan::TermWindow;
use super::source::MergeSourceReader;
use super::source::json_term_record_option;
use super::sstable::CompactTermInfo;
use super::sstable::FastTermSstableReader;
use super::sstable::KeyLoserTree;
use crate::RowMapping;

#[derive(Debug, Clone, Copy)]
struct SliceDoc {
    dest_row: u32,
    term_freq: u32,
    pos_start: u32,
    pos_end: u32,
}

/// Sorts `pending` by `dest_row` using 8-bit LSD radix sort for large postings lists (zero
/// comparisons, reused scratch buffer) and `sort_unstable_by_key` for small lists.
fn sort_slice_docs(pending: &mut Vec<SliceDoc>, scratch: &mut Vec<SliceDoc>, max_row: u32) {
    let n = pending.len();
    if n < 128 {
        pending.sort_unstable_by_key(|doc| doc.dest_row);
        return;
    }
    let passes = if max_row <= 0xFFFF {
        2
    } else if max_row <= 0xFF_FFFF {
        3
    } else {
        4
    };
    scratch.resize(n, SliceDoc {
        dest_row: 0,
        term_freq: 0,
        pos_start: 0,
        pos_end: 0,
    });
    for pass in 0..passes {
        let shift = pass * 8;
        let mut counts = [0u32; 256];
        for doc in pending.iter() {
            counts[((doc.dest_row >> shift) & 0xFF) as usize] += 1;
        }
        let mut sum = 0u32;
        for c in &mut counts {
            let cnt = *c;
            *c = sum;
            sum += cnt;
        }
        for &doc in pending.iter() {
            let b = ((doc.dest_row >> shift) & 0xFF) as usize;
            let dst = counts[b] as usize;
            counts[b] = (dst + 1) as u32;
            scratch[dst] = doc;
        }
        std::mem::swap(pending, scratch);
    }
}

#[derive(Debug, Clone)]
pub(super) struct SliceTerm {
    pub key: Range<usize>,
    pub data: Range<usize>,
    pub doc_freq: u32,
    pub record_freq: bool,
    pub has_positions: bool,
}

/// Compact varint-encoded postings one output receives from one window.
#[derive(Debug, Clone)]
pub(super) struct OutputSlice {
    pub field: Field,
    pub term_bytes: Vec<u8>,
    pub terms: Vec<SliceTerm>,
    pub postings_data: Vec<u8>,
}

impl OutputSlice {
    #[inline]
    pub fn term_key(&self, term: &SliceTerm) -> &[u8] {
        &self.term_bytes[term.key.start..term.key.end]
    }

    #[inline]
    pub fn term_postings_data(&self, term: &SliceTerm) -> &[u8] {
        &self.postings_data[term.data.start..term.data.end]
    }
}

#[inline]
pub(super) fn put_varint(out: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub(super) fn get_varint(input: &mut &[u8]) -> io::Result<u32> {
    let Some(&first) = input.first() else {
        return Err(invalid("unexpected EOF decoding slice varint"));
    };
    if first < 0x80 {
        *input = &input[1..];
        return Ok(u32::from(first));
    }
    let (mut result, mut shift, mut idx) = (u32::from(first & 0x7f), 7u32, 1usize);
    while idx < input.len() {
        let byte = input[idx];
        idx += 1;
        if shift >= 32 {
            return Err(invalid("varint overflow in output slice"));
        }
        result |= u32::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            *input = &input[idx..];
            return Ok(result);
        }
        shift += 7;
    }
    Err(invalid("truncated varint in output slice"))
}

struct Bucket {
    slice: OutputSlice,
    pending: Vec<SliceDoc>,
    pending_positions: Vec<u32>,
    last_row: u32,
    max_row: u32,
    sorted: bool,
}

struct SourceWindowBytes {
    postings: OwnedBytes,
    postings_base: usize,
    positions: Option<(OwnedBytes, usize)>,
}

impl SourceWindowBytes {
    #[inline]
    fn slices_for(&self, info: CompactTermInfo, need_pos: bool) -> Option<(&[u8], &[u8])> {
        let ps = info.postings_start.checked_sub(self.postings_base)?;
        let pe = info.postings_end.checked_sub(self.postings_base)?;
        let postings = self.postings.as_slice().get(ps..pe)?;
        if !need_pos {
            return Some((postings, &[]));
        }
        let (pos_bytes, pos_base) = self.positions.as_ref()?;
        let s = info.positions_start.checked_sub(*pos_base)?;
        let e = info.positions_end.checked_sub(*pos_base)?;
        Some((postings, pos_bytes.as_slice().get(s..e)?))
    }
}

fn read_window_bytes(
    source: &MergeSourceReader,
    field: Field,
    span: &TermInfo,
    field_option: IndexRecordOption,
) -> io::Result<SourceWindowBytes> {
    let (postings_file, positions_file) = source.field_slices(field);
    let postings = if span.postings_range.is_empty() {
        OwnedBytes::empty()
    } else {
        postings_file
            .ok_or_else(|| invalid("missing postings slice"))?
            .slice(span.postings_range.clone())
            .read_bytes()?
    };
    let positions = if field_option.has_positions() && !span.positions_range.is_empty() {
        let bytes = positions_file
            .ok_or_else(|| invalid("missing positions slice"))?
            .slice(span.positions_range.clone())
            .read_bytes()?;
        Some((bytes, span.positions_range.start))
    } else {
        None
    };
    Ok(SourceWindowBytes {
        postings,
        postings_base: span.postings_range.start,
        positions,
    })
}

fn window_lcp(window: &TermWindow) -> usize {
    match (&window.lower, &window.upper) {
        (Some(l), Some(u)) => l.iter().zip(u.iter()).take_while(|(a, b)| a == b).count(),
        _ => 0,
    }
}

/// Decodes postings of `window` from active sources and distributes them to `output_range`.
#[allow(clippy::too_many_arguments)]
pub(super) fn merge_window(
    sources: &[MergeSourceReader],
    inv_readers: &[Arc<InvertedIndexReader>],
    mapping: &RowMapping,
    window: &TermWindow,
    spans: &[Option<TermInfo>],
    output_range: Range<usize>,
    decomp: &mut zstd::bulk::Decompressor<'_>,
    check_interrupt: &dyn Fn() -> io::Result<()>,
) -> tantivy::Result<Vec<OutputSlice>> {
    let field = window.field;
    let first = sources
        .first()
        .ok_or_else(|| invalid("a merge needs at least one source"))?;
    let field_type = first
        .reader
        .schema()
        .get_field_entry(field)
        .field_type()
        .clone();
    let field_option = field_type
        .get_index_record_option()
        .unwrap_or(IndexRecordOption::Basic);
    let json = matches!(field_type, FieldType::JsonObject(_));

    let num_sources = sources.len();
    let out_start = output_range.start as u32;
    let out_len = output_range.len();
    let full_batch = output_range.start == 0 && output_range.end == mapping.num_outputs();

    // Stagger source read order so concurrent workers avoid lockstep streaming chunk edges.
    let stagger = if num_sources > 1 {
        (window.id as usize).wrapping_mul(17) % num_sources
    } else {
        0
    };
    let mut source_bytes: Vec<Option<SourceWindowBytes>> = (0..num_sources).map(|_| None).collect();
    for step in 0..num_sources {
        check_interrupt()?;
        let src = (step + stagger) % num_sources;
        if !full_batch && !output_range.clone().any(|o| mapping.rows_in(src, o) > 0) {
            continue;
        }
        if let Some(span) = &spans[src] {
            source_bytes[src] = Some(read_window_bytes(&sources[src], field, span, field_option)?);
        }
    }

    let mut streams = Vec::with_capacity(num_sources);
    for (src, inv) in inv_readers.iter().enumerate() {
        if source_bytes[src].is_none() {
            continue;
        }
        streams.push(FastTermSstableReader::open_range(
            src,
            inv.terms(),
            window.lower.as_deref(),
            window.upper.as_deref(),
        )?);
    }

    let mut merger = KeyLoserTree::new(streams, window_lcp(window), decomp)?;
    let mut buckets: Vec<Bucket> = (0..out_len)
        .map(|_| Bucket {
            slice: OutputSlice {
                field,
                term_bytes: Vec::new(),
                terms: Vec::new(),
                postings_data: Vec::new(),
            },
            pending: Vec::new(),
            pending_positions: Vec::new(),
            last_row: 0,
            max_row: 0,
            sorted: true,
        })
        .collect();
    let mut touched: Vec<u32> = Vec::with_capacity(out_len.min(16));
    let mut sort_scratch: Vec<SliceDoc> = Vec::new();
    let mut skip_positions: Vec<u32> = Vec::new();
    let mut decoder = DirectPostingsDecoder::new();
    let mut visited = 0usize;

    while merger.advance(decomp)? {
        check_interrupt()?;
        let key = merger.key();
        let option = if json {
            json_term_record_option(field_option, key)
        } else {
            field_option
        };
        let (has_freq, has_positions) = (option.has_freq(), option.has_positions());

        for &(src, term_info) in merger.matches() {
            let bytes = source_bytes[src]
                .as_ref()
                .ok_or_else(|| invalid("missing window bytes"))?;
            let (postings_slice, positions_slice) = bytes
                .slices_for(term_info, has_positions && term_info.positions_len() > 0)
                .ok_or_else(|| invalid("term postings outside window span"))?;
            decoder.decode_each(
                postings_slice,
                positions_slice,
                term_info.doc_freq,
                field_option,
                has_freq,
                has_positions,
                |doc, term_freq, pos_dec| {
                    visited += 1;
                    if visited & 4095 == 0 {
                        check_interrupt()?;
                    }
                    let (dest_ord, dest_row) = mapping.destination(src, doc);
                    let Some(local_ord) = dest_ord
                        .checked_sub(out_start)
                        .filter(|&d| (d as usize) < out_len)
                    else {
                        if has_positions {
                            skip_positions.clear();
                            pos_dec.append_next(term_freq as usize, &mut skip_positions)?;
                        }
                        return Ok(());
                    };
                    let bucket = &mut buckets[local_ord as usize];
                    if bucket.pending.is_empty() {
                        touched.push(local_ord);
                        bucket.sorted = true;
                        bucket.max_row = dest_row;
                    } else {
                        if dest_row < bucket.last_row {
                            bucket.sorted = false;
                        }
                        if dest_row > bucket.max_row {
                            bucket.max_row = dest_row;
                        }
                    }
                    bucket.last_row = dest_row;
                    let start = bucket.pending_positions.len() as u32;
                    if has_positions {
                        pos_dec.append_next(term_freq as usize, &mut bucket.pending_positions)?;
                    }
                    let end = bucket.pending_positions.len() as u32;
                    bucket.pending.push(SliceDoc {
                        dest_row,
                        term_freq,
                        pos_start: start,
                        pos_end: end,
                    });
                    Ok(())
                },
            )?;
        }

        for &local_ord in &touched {
            let bucket = &mut buckets[local_ord as usize];
            if !bucket.sorted {
                sort_slice_docs(&mut bucket.pending, &mut sort_scratch, bucket.max_row);
            }
            let slice = &mut bucket.slice;
            let key_start = slice.term_bytes.len();
            slice.term_bytes.extend_from_slice(key);
            let data_start = slice.postings_data.len();
            let mut prev_row = 0u32;
            for doc in &bucket.pending {
                put_varint(&mut slice.postings_data, doc.dest_row - prev_row);
                prev_row = doc.dest_row;
                if has_freq {
                    put_varint(&mut slice.postings_data, doc.term_freq);
                }
                if has_positions {
                    let pos =
                        &bucket.pending_positions[doc.pos_start as usize..doc.pos_end as usize];
                    put_varint(&mut slice.postings_data, pos.len() as u32);
                    for &delta in pos {
                        put_varint(&mut slice.postings_data, delta);
                    }
                }
            }
            slice.terms.push(SliceTerm {
                key: key_start..slice.term_bytes.len(),
                data: data_start..slice.postings_data.len(),
                doc_freq: bucket.pending.len() as u32,
                record_freq: has_freq,
                has_positions,
            });
            bucket.pending.clear();
            bucket.pending_positions.clear();
        }
        touched.clear();
    }

    Ok(buckets.into_iter().map(|b| b.slice).collect())
}

#[cfg(test)]
mod tests {
    use tantivy::Index;
    use tantivy::IndexSettings;
    use tantivy::SingleSegmentIndexWriter;
    use tantivy::directory::RamDirectory;
    use tantivy::index::InvertedIndexReader;
    use tantivy::schema::Schema;
    use tantivy::schema::TantivyDocument;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::schema::TextOptions;
    use tantivy::termdict::TermMerger;

    use super::*;
    use crate::inverted_index::merge::plan::plan_field_windows;
    use crate::inverted_index::merge::plan::scan_field_costs;
    use crate::inverted_index::merge::plan::scan_source_field_spans;

    fn build_text_segment(docs: &[&str]) -> (Index, Field) {
        let indexing = TextFieldIndexing::default()
            .set_tokenizer("default")
            .set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let mut sb = Schema::builder();
        let field = sb.add_text_field(
            "body",
            TextOptions::default().set_indexing_options(indexing),
        );
        let settings = IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        };
        let index = Index::create(RamDirectory::default(), sb.build(), settings).unwrap();
        let mut writer = SingleSegmentIndexWriter::new(index, 16 * 1024 * 1024).unwrap();
        for text in docs {
            let mut doc = TantivyDocument::new();
            doc.add_text(field, *text);
            writer.add_document(doc).unwrap();
        }
        (writer.finalize().unwrap(), field)
    }

    fn window_span_ref(reader: &InvertedIndexReader, window: &TermWindow) -> Option<TermInfo> {
        let terms = reader.terms();
        let mut b = terms.range();
        if let Some(l) = &window.lower {
            b = b.gt(l.as_slice());
        }
        let mut first = b.into_stream().unwrap();
        if !first.advance() || window.upper.as_deref().is_some_and(|u| first.key() > u) {
            return None;
        }
        let start = first.value().clone();
        let next = window.upper.as_deref().and_then(|u| {
            let mut s = terms.range().gt(u).into_stream().unwrap();
            s.advance().then(|| s.value().clone())
        });
        let (pe, pose) = match next {
            Some(n) => (n.postings_range.start, n.positions_range.start),
            None => {
                let mut key = Vec::new();
                terms
                    .ord_to_term(terms.num_terms() as u64 - 1, &mut key)
                    .unwrap();
                let info = terms.get(&key).unwrap().unwrap();
                (info.postings_range.end, info.positions_range.end)
            }
        };
        Some(TermInfo {
            doc_freq: 0,
            postings_range: start.postings_range.start..pe,
            positions_range: start.positions_range.start..pose,
        })
    }

    #[test]
    fn test_varint_loser_tree_and_spans() {
        // Varint roundtrip.
        let values = [0u32, 1, 127, 128, 16383, 16384, 1 << 21, u32::MAX];
        let mut buf = Vec::new();
        for &v in &values {
            put_varint(&mut buf, v);
        }
        let mut s = buf.as_slice();
        for &v in &values {
            assert_eq!(get_varint(&mut s).unwrap(), v);
        }
        assert!(s.is_empty());

        // KeyLoserTree vs Tantivy TermMerger across fan-ins (including empty segments).
        for num_sources in [1usize, 2, 3, 7, 16, 33] {
            let mut indexes = Vec::new();
            let mut field = Field::from_field_id(0);
            for src in 0..num_sources {
                let ta = format!(
                    "shared_common shared_s{src} shared_m{} z_{}",
                    src % 3,
                    src % 5
                );
                let tb = format!("shared_i{:03} alpha beta", src * 2);
                let (idx, f) = if src == 2 && num_sources > 3 {
                    build_text_segment(&[])
                } else {
                    build_text_segment(&[&ta, &tb])
                };
                field = f;
                indexes.push(idx);
            }
            let readers: Vec<_> = indexes
                .iter()
                .map(|i| {
                    i.reader()
                        .unwrap()
                        .searcher()
                        .segment_reader(0)
                        .inverted_index(field)
                        .unwrap()
                })
                .collect();
            let mut ref_m = TermMerger::new(
                readers
                    .iter()
                    .map(|r| r.terms().range().into_stream().unwrap())
                    .collect(),
            );
            let mut expected = Vec::new();
            while ref_m.advance() {
                expected.push((
                    ref_m.key().to_vec(),
                    ref_m
                        .current_segment_ords_and_term_infos()
                        .collect::<Vec<_>>(),
                ));
            }
            let mut decomp = zstd::bulk::Decompressor::new().unwrap();
            let streams = readers
                .iter()
                .enumerate()
                .map(|(i, r)| FastTermSstableReader::open_range(i, r.terms(), None, None).unwrap())
                .collect();
            let mut fast = KeyLoserTree::new(streams, 0, &mut decomp).unwrap();
            let mut actual = Vec::new();
            while fast.advance(&mut decomp).unwrap() {
                actual.push((
                    fast.key().to_vec(),
                    fast.matches()
                        .iter()
                        .map(|&(s, ci)| {
                            (s, TermInfo {
                                doc_freq: ci.doc_freq,
                                postings_range: ci.postings_start..ci.postings_end,
                                positions_range: ci.positions_start..ci.positions_end,
                            })
                        })
                        .collect::<Vec<_>>(),
                ));
            }
            assert_eq!(actual, expected, "fan-in {num_sources}");
        }

        // scan_source_field_spans vs FST range-seek reference.
        let (a, field) = build_text_segment(&["apple banana cherry date fig", "apple cherry kiwi"]);
        let (b, _) = build_text_segment(&["apricot blueberry melon plum zebra"]);
        let (empty, _) = build_text_segment(&[]);
        let readers: Vec<_> = [&a, &b, &empty]
            .into_iter()
            .map(|i| {
                i.reader()
                    .unwrap()
                    .searcher()
                    .segment_reader(0)
                    .inverted_index(field)
                    .unwrap()
            })
            .collect();
        let tables: Vec<_> = readers
            .iter()
            .map(|r| scan_field_costs(r, 1).unwrap())
            .collect();
        let windows = plan_field_windows(&tables, 8, field, 0);
        assert!(windows.len() > 3);
        for reader in &readers {
            let pre = scan_source_field_spans(reader, &windows).unwrap();
            for (wi, w) in windows.iter().enumerate() {
                assert_eq!(pre.span(wi), window_span_ref(reader, w));
            }
        }
    }
}
