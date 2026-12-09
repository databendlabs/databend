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

//! Merging one term window: decode the postings of every source once and hand each output the
//! docs it receives, already in output row order and delta-encoded for the serializer.

use std::io;
use std::ops::Range;
use std::time::Duration;
use std::time::Instant;

use tantivy::DocSet;
use tantivy::TERMINATED;
use tantivy::index::InvertedIndexReader;
use tantivy::postings::Postings;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;
use tantivy::schema::FieldType;
use tantivy::schema::IndexRecordOption;
use tantivy::termdict::TermMerger;

use super::invalid;
use super::plan::TermWindow;
use super::source::MergeSourceReader;
use super::source::json_term_record_option;
use super::window_pins::WindowPinCounts;
use super::window_pins::WindowPinsGuard;
use crate::RowMapping;

/// One doc of a term in an output: its row there, its frequency and its delta-encoded
/// positions in [`OutputSlice::positions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceDoc {
    pub dest_row: u32,
    pub term_freq: u32,
    pub positions: Range<u32>,
}

/// One term of an output: its key bytes in [`OutputSlice::term_bytes`] and its docs in
/// [`OutputSlice::docs`], ascending by row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceTerm {
    pub key: Range<u32>,
    pub docs: Range<u32>,
    /// Whether the term records frequencies; JSON number, bool and date terms do not.
    pub record_freq: bool,
}

/// Everything one output receives from one window, ready to serialize.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSlice {
    pub window: u32,
    pub index: u16,
    pub field: Field,
    pub output: u32,
    pub term_bytes: Vec<u8>,
    pub terms: Vec<SliceTerm>,
    pub docs: Vec<SliceDoc>,
    pub positions: Vec<u32>,
}

impl OutputSlice {
    pub fn is_empty(&self) -> bool {
        self.terms.is_empty()
    }

    pub fn term_key(&self, term: &SliceTerm) -> &[u8] {
        &self.term_bytes[term.key.start as usize..term.key.end as usize]
    }

    pub fn term_docs(&self, term: &SliceTerm) -> &[SliceDoc] {
        &self.docs[term.docs.start as usize..term.docs.end as usize]
    }

    pub fn doc_positions(&self, doc: &SliceDoc) -> &[u32] {
        &self.positions[doc.positions.start as usize..doc.positions.end as usize]
    }

    /// Bytes held by the slice.
    pub fn memory_size(&self) -> usize {
        self.term_bytes.len()
            + self.terms.len() * size_of::<SliceTerm>()
            + self.docs.len() * size_of::<SliceDoc>()
            + self.positions.len() * size_of::<u32>()
    }
}

/// Where the time of merging one window went.
#[derive(Debug, Default, Clone, Copy)]
pub struct WindowMergeStats {
    /// Opening the field and the term range of every source.
    pub setup: Duration,
    /// Reading and decoding the postings of the terms, and assigning their docs to outputs.
    /// Covers `postings_open` and `positions`; the rest walks the docs, decoding their ids
    /// and frequencies, and maps each to its output row.
    pub postings: Duration,
    /// Opening the posting list of a term in a source, which reads its bytes: a source read
    /// as a stream may wait here for them to arrive.
    pub postings_open: Duration,
    /// Decoding the positions of the docs and delta-encoding them into the slices.
    pub positions: Duration,
    /// Advancing the merge of the term streams of the sources to the next term.
    pub term_merge: Duration,
    /// Ordering the docs of every term in every output and appending them to the slices.
    pub distribute: Duration,
    /// The whole window; what the stages above leave is the merge of the term streams.
    pub total: Duration,
    pub terms: u64,
    pub docs: u64,
    /// Posting lists opened: one per term and source that has it.
    pub posting_lists: u64,
    /// Bytes of the doc and frequency lists, and of the positions, of those posting lists.
    pub postings_bytes: u64,
    pub positions_bytes: u64,
    /// Positions copied into the slices.
    pub positions_count: u64,
    /// Sources holding a term of the window. Every source's term stream is opened and merged
    /// whether it holds one or not.
    pub sources_active: u64,
    /// Fetching, when the window starts, the postings and positions of the window in every
    /// source; then what the reads of the window found in them.
    pub pin: Duration,
    pub pins: WindowPinCounts,
}

/// Decodes the postings of `window` from every source and distributes them to the outputs.
///
/// `sources[s]` is source `s`. The result has one slice per output, in output order, including
/// empty ones: every output replays every window to keep its term order complete.
pub fn merge_window(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    window: &TermWindow,
    check_interrupt: &dyn Fn() -> io::Result<()>,
) -> tantivy::Result<Vec<OutputSlice>> {
    let (slices, _) = merge_window_with_stats(sources, mapping, window, check_interrupt)?;
    Ok(slices)
}

/// [`merge_window`], with where its time went.
pub fn merge_window_with_stats(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    window: &TermWindow,
    check_interrupt: &dyn Fn() -> io::Result<()>,
) -> tantivy::Result<(Vec<OutputSlice>, WindowMergeStats)> {
    let started = Instant::now();
    let mut stats = WindowMergeStats::default();
    let field = window.field;
    let Some(first) = sources.first() else {
        return Err(invalid("a merge needs at least one source").into());
    };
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

    let mut inverted = Vec::with_capacity(sources.len());
    for source in sources {
        inverted.push(source.reader.inverted_index(field)?);
    }

    // The posting lists of the window are read from its pins on this thread; see
    // `window_pins`. Dropped when the window ends, on errors as well.
    let pins = WindowPinsGuard::install();
    let pin_start = Instant::now();
    for reader in &inverted {
        check_interrupt()?;
        pin_window(&pins, reader, window, field_option)?;
    }
    stats.pin = pin_start.elapsed();

    let mut streams = Vec::with_capacity(inverted.len());
    for reader in &inverted {
        let mut builder = reader.terms().range();
        if let Some(lower) = &window.lower {
            builder = builder.gt(lower.as_slice());
        }
        if let Some(upper) = &window.upper {
            builder = builder.le(upper.as_slice());
        }
        streams.push(builder.into_stream()?);
    }

    let mut buckets = (0..mapping.num_outputs())
        .map(|output| Bucket {
            slice: OutputSlice {
                window: window.id,
                index: window.index,
                field,
                output: output as u32,
                term_bytes: Vec::new(),
                terms: Vec::new(),
                docs: Vec::new(),
                positions: Vec::new(),
            },
            pending: Vec::new(),
        })
        .collect::<Vec<_>>();
    let mut merger = TermMerger::new(streams);
    let mut positions = Vec::new();
    let mut active = vec![false; sources.len()];
    let mut visited = 0usize;
    stats.setup = started.elapsed();
    loop {
        let merge_start = Instant::now();
        let advanced = merger.advance();
        stats.term_merge += merge_start.elapsed();
        if !advanced {
            break;
        }
        check_interrupt()?;
        let term_start = Instant::now();
        let key = merger.key();
        let option = match json {
            true => json_term_record_option(field_option, key),
            false => field_option,
        };
        for (source, term_info) in merger.current_segment_ords_and_term_infos() {
            stats.posting_lists += 1;
            active[source] = true;
            stats.postings_bytes += term_info.postings_range.len() as u64;
            stats.positions_bytes += term_info.positions_range.len() as u64;
            // The field option drives decoding: Tantivy recognizes JSON terms stored without
            // frequencies by their layout, like the index writer and the readers do.
            let open_start = Instant::now();
            let mut cursor =
                inverted[source].read_postings_from_terminfo(&term_info, field_option)?;
            stats.postings_open += open_start.elapsed();
            let mut doc = cursor.doc();
            while doc != TERMINATED {
                visited += 1;
                if visited % 4096 == 0 {
                    check_interrupt()?;
                }
                let (dest_ord, dest_row) = mapping.destination(source, doc);
                let bucket = &mut buckets[dest_ord as usize];
                let term_freq = if option.has_freq() {
                    cursor.term_freq()
                } else {
                    0
                };
                let start = bucket.slice.positions.len() as u32;
                if option.has_positions() {
                    let positions_start = Instant::now();
                    positions.clear();
                    cursor.positions(&mut positions);
                    let mut last = 0;
                    for position in &positions {
                        bucket.slice.positions.push(position - last);
                        last = *position;
                    }
                    stats.positions_count += positions.len() as u64;
                    stats.positions += positions_start.elapsed();
                }
                let end = bucket.slice.positions.len() as u32;
                bucket.pending.push(SliceDoc {
                    dest_row,
                    term_freq,
                    positions: start..end,
                });
                doc = cursor.advance();
            }
        }
        let distribute_start = Instant::now();
        stats.postings += distribute_start - term_start;
        stats.terms += 1;
        for bucket in &mut buckets {
            if bucket.pending.is_empty() {
                continue;
            }
            // Each source contributes its docs ascending by row; the runs of several sources
            // interleave, so order them. Arbitrary mappings are handled the same way.
            bucket.pending.sort_unstable_by_key(|doc| doc.dest_row);
            let slice = &mut bucket.slice;
            let key_start = slice.term_bytes.len() as u32;
            slice.term_bytes.extend_from_slice(key);
            let docs_start = slice.docs.len() as u32;
            slice.docs.append(&mut bucket.pending);
            slice.terms.push(SliceTerm {
                key: key_start..slice.term_bytes.len() as u32,
                docs: docs_start..slice.docs.len() as u32,
                record_freq: option.has_freq(),
            });
        }
        stats.distribute += distribute_start.elapsed();
    }
    stats.docs = visited as u64;
    stats.sources_active = active.iter().filter(|active| **active).count() as u64;
    stats.pins = pins.counts();
    stats.total = started.elapsed();
    Ok((
        buckets.into_iter().map(|bucket| bucket.slice).collect(),
        stats,
    ))
}

struct Bucket {
    slice: OutputSlice,
    pending: Vec<SliceDoc>,
}

/// Reads the postings and positions of the terms of `window` in `reader`, one range each, with
/// the reads pinned for the window.
///
/// Tantivy reads a posting list through the file of the field: reading one whose ranges span
/// the window makes the file handles see the window's ranges in their own offsets, which the
/// pins need. Its doc count is zero, so nothing of it is decoded beyond the position header.
fn pin_window(
    pins: &WindowPinsGuard,
    reader: &InvertedIndexReader,
    window: &TermWindow,
    field_option: IndexRecordOption,
) -> tantivy::Result<()> {
    let Some(span) = window_span(reader, window)? else {
        return Ok(());
    };
    // Positions are read, and their header parsed, only when the window has some.
    let option = if field_option.has_positions() && !span.positions_range.is_empty() {
        IndexRecordOption::WithFreqsAndPositions
    } else {
        IndexRecordOption::Basic
    };
    pins.capture(|| reader.read_postings_from_terminfo(&span, option))?;
    Ok(())
}

/// The postings and positions of the terms of `window` in `reader`, as one term spanning them;
/// `None` when the window holds none of its terms.
///
/// The ranges run from the first term of the window to the first term after it, or to the
/// end of the last term of the field.
fn window_span(reader: &InvertedIndexReader, window: &TermWindow) -> io::Result<Option<TermInfo>> {
    let terms = reader.terms();
    let mut builder = terms.range();
    if let Some(lower) = &window.lower {
        builder = builder.gt(lower.as_slice());
    }
    let mut first = builder.into_stream()?;
    if !first.advance() {
        return Ok(None);
    }
    if window
        .upper
        .as_ref()
        .is_some_and(|upper| first.key() > upper.as_slice())
    {
        return Ok(None);
    }
    let start = first.value().clone();
    let next = match &window.upper {
        Some(upper) => {
            let mut next = terms.range().gt(upper.as_slice()).into_stream()?;
            next.advance().then(|| next.value().clone())
        }
        None => None,
    };
    let (postings_end, positions_end) = match next {
        Some(next) => (next.postings_range.start, next.positions_range.start),
        None => {
            let mut key = Vec::new();
            let last = terms.num_terms().saturating_sub(1) as u64;
            if !terms.ord_to_term(last, &mut key)? {
                return Err(invalid("a field with terms has no last term"));
            }
            let info = terms
                .get(&key)?
                .ok_or_else(|| invalid("the last term of a field has no term info"))?;
            (info.postings_range.end, info.positions_range.end)
        }
    };
    if postings_end < start.postings_range.start || positions_end < start.positions_range.start {
        return Err(invalid("the terms of a window are out of order"));
    }
    Ok(Some(TermInfo {
        doc_freq: 0,
        postings_range: start.postings_range.start..postings_end,
        positions_range: start.positions_range.start..positions_end,
    }))
}
