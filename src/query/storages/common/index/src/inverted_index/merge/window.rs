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
//! docs it receives, already in output row order and varint-encoded for the serializer.

use std::cmp::Ordering;
use std::io;
use std::ops::Range;
use std::time::Duration;
use std::time::Instant;

use tantivy::DocSet;
use tantivy::TERMINATED;
use tantivy::directory::OwnedBytes;
use tantivy::index::InvertedIndexReader;
use tantivy::postings::Postings;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;
use tantivy::schema::FieldType;
use tantivy::schema::IndexRecordOption;

use super::fast_postings::DirectPostingsDecoder;
use super::fast_postings::FastTermSSTableReader;
use super::invalid;
use super::plan::TermWindow;
use super::source::MergeSourceReader;
use super::source::json_term_record_option;
use super::window_pins::WindowPinCounts;
use super::window_pins::WindowPinsGuard;
use crate::RowMapping;

/// Pending doc accumulated for the current term before sorting and varint-encoding into the
/// output slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceDoc {
    pub dest_row: u32,
    pub term_freq: u32,
    pub positions: Range<u32>,
}

/// One term of an output: its key bytes in [`OutputSlice::term_bytes`] and its compact
/// varint-encoded sorted postings in [`OutputSlice::postings_data`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceTerm {
    pub key: Range<usize>,
    pub data: Range<usize>,
    pub doc_freq: u32,
    /// Whether the term records frequencies; JSON number, bool and date terms do not.
    pub record_freq: bool,
    /// Whether the term records delta-encoded positions.
    pub has_positions: bool,
}

/// Everything one output receives from one window, ready to serialize.
///
/// Postings and delta-encoded positions are packed as LEB128 varints in `postings_data` rather
/// than uncompressed `Vec<SliceDoc>` + `Vec<u32>`, cutting in-flight slice memory ~4x.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSlice {
    pub window: u32,
    pub index: u16,
    pub field: Field,
    pub output: u32,
    pub term_bytes: Vec<u8>,
    pub terms: Vec<SliceTerm>,
    pub postings_data: Vec<u8>,
}

impl OutputSlice {
    pub fn is_empty(&self) -> bool {
        self.terms.is_empty()
    }

    #[inline]
    pub fn term_key(&self, term: &SliceTerm) -> &[u8] {
        &self.term_bytes[term.key.start..term.key.end]
    }

    #[inline]
    pub fn term_postings_data(&self, term: &SliceTerm) -> &[u8] {
        &self.postings_data[term.data.start..term.data.end]
    }

    /// Bytes held by the slice.
    pub fn memory_size(&self) -> usize {
        self.term_bytes.len() + self.terms.len() * size_of::<SliceTerm>() + self.postings_data.len()
    }
}

#[inline]
pub(super) fn put_varint(out: &mut Vec<u8>, mut v: u32) {
    if v < 0x80 {
        out.push(v as u8);
        return;
    }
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
    let mut result = u32::from(first & 0x7f);
    let mut shift = 7u32;
    let mut idx = 1usize;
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

/// Where the time of merging one window went.
#[derive(Debug, Default, Clone, Copy)]
pub struct WindowMergeStats {
    /// Opening the field, pinning its window bytes, and opening active term streams.
    pub setup: Duration,
    /// The whole window (setup + term merge + postings decode + slice encoding).
    pub total: Duration,
    pub terms: u64,
    pub docs: u64,
    /// Posting lists opened: one per term and source that has it.
    pub posting_lists: u64,
    /// Bytes of the doc and frequency lists, and of the positions, of those posting lists.
    pub postings_bytes: u64,
    pub positions_bytes: u64,
    /// Positions encoded into the slices.
    pub positions_count: u64,
    /// Sources holding a term of the window.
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
    let (slices, _) =
        merge_window_with_spans_and_stats(sources, mapping, window, None, check_interrupt)?;
    Ok(slices)
}

/// [`merge_window`], with where its time went.
pub fn merge_window_with_stats(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    window: &TermWindow,
    check_interrupt: &dyn Fn() -> io::Result<()>,
) -> tantivy::Result<(Vec<OutputSlice>, WindowMergeStats)> {
    merge_window_with_spans_and_stats(sources, mapping, window, None, check_interrupt)
}

/// [`merge_window_with_stats`], optionally reusing precomputed per-source byte spans so window
/// pinning does not issue two cold FST range seeks per `(source, window)`.
pub fn merge_window_with_spans_and_stats(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    window: &TermWindow,
    precomputed_spans: Option<&[Option<TermInfo>]>,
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

    let num_sources = sources.len();
    let mut inverted = Vec::with_capacity(num_sources);
    for source in sources {
        inverted.push(source.reader.inverted_index(field)?);
    }

    // The posting lists of the window are read from its pins on this thread; see
    // `window_pins`. Dropped when the window ends, on errors as well.
    let pins = WindowPinsGuard::install_with_capacity(num_sources * 2);
    let pin_start = Instant::now();
    // Stagger source visitation order per window so concurrent workers do not stampede
    // `StreamingFileHandle` chunk boundaries in lockstep.
    let stagger = if num_sources > 1 {
        (window.id as usize).wrapping_mul(17) % num_sources
    } else {
        0
    };
    let mut active_sources = vec![false; num_sources];
    let mut source_pins: Vec<Option<SourceWindowBytes>> = vec![None; num_sources];
    for step in 0..num_sources {
        check_interrupt()?;
        let source = (step + stagger) % num_sources;
        let span = match precomputed_spans {
            Some(spans) => spans[source].clone(),
            None => window_span(&inverted[source], window)?,
        };
        if let Some(span) = span {
            active_sources[source] = true;
            source_pins[source] = pin_span(&pins, &inverted[source], &span, field_option)?;
        }
    }
    stats.pin = pin_start.elapsed();

    let mut decompressor = zstd::bulk::Decompressor::new()?;
    let mut streams = Vec::with_capacity(num_sources);
    for (source, reader) in inverted.iter().enumerate() {
        if !active_sources[source] {
            continue;
        }
        streams.push((
            source,
            FastTermSSTableReader::open_range(
                reader.terms(),
                window.lower.as_deref(),
                window.upper.as_deref(),
            )?,
        ));
    }
    stats.sources_active = streams.len() as u64;

    let lcp = window_lcp(window);
    let mut merger = FastTermMerger::new(streams, lcp, &mut decompressor)?;

    let mut buckets = (0..mapping.num_outputs())
        .map(|output| Bucket {
            slice: OutputSlice {
                window: window.id,
                index: window.index,
                field,
                output: output as u32,
                term_bytes: Vec::new(),
                terms: Vec::new(),
                postings_data: Vec::new(),
            },
            pending: Vec::new(),
            pending_positions: Vec::new(),
            last_row: 0,
            sorted: true,
        })
        .collect::<Vec<_>>();
    let mut touched: Vec<u32> = Vec::with_capacity(mapping.num_outputs().min(16));
    let mut positions = Vec::new();
    let mut direct_decoder = DirectPostingsDecoder::new();
    let mut direct_pin_hits = 0u64;
    let mut visited = 0usize;
    stats.setup = started.elapsed();

    while merger.advance(&mut decompressor)? {
        check_interrupt()?;
        let key = merger.key();
        let option = match json {
            true => json_term_record_option(field_option, key),
            false => field_option,
        };
        let has_freq = option.has_freq();
        let has_positions = option.has_positions();

        for (source, term_info) in merger.matches() {
            stats.posting_lists += 1;
            stats.postings_bytes += term_info.postings_range.len() as u64;
            stats.positions_bytes += term_info.positions_range.len() as u64;
            let src = *source;
            if let Some((postings_slice, positions_slice, pin_hits)) =
                source_pins[src].as_ref().and_then(|pin| {
                    pin.slices_for(
                        term_info,
                        has_positions && !term_info.positions_range.is_empty(),
                    )
                })
            {
                direct_pin_hits += pin_hits;
                direct_decoder.decode_each(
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
                        let bucket = &mut buckets[dest_ord as usize];
                        if bucket.pending.is_empty() {
                            touched.push(u32::from(dest_ord));
                            bucket.sorted = true;
                            bucket.last_row = dest_row;
                        } else {
                            if dest_row < bucket.last_row {
                                bucket.sorted = false;
                            }
                            bucket.last_row = dest_row;
                        }
                        let start = bucket.pending_positions.len() as u32;
                        if has_positions {
                            pos_dec
                                .append_next(term_freq as usize, &mut bucket.pending_positions)?;
                            let added = bucket.pending_positions.len() as u32 - start;
                            stats.positions_count += u64::from(added);
                        }
                        let end = bucket.pending_positions.len() as u32;
                        bucket.pending.push(SliceDoc {
                            dest_row,
                            term_freq,
                            positions: start..end,
                        });
                        Ok(())
                    },
                )?;
            } else {
                // Fallback for inline (non-streamed) sources: delegate to Tantivy's cursor.
                let mut cursor =
                    inverted[src].read_postings_from_terminfo(term_info, field_option)?;
                let mut doc = cursor.doc();
                while doc != TERMINATED {
                    visited += 1;
                    if visited & 4095 == 0 {
                        check_interrupt()?;
                    }
                    let (dest_ord, dest_row) = mapping.destination(src, doc);
                    let bucket = &mut buckets[dest_ord as usize];
                    if bucket.pending.is_empty() {
                        touched.push(u32::from(dest_ord));
                        bucket.sorted = true;
                        bucket.last_row = dest_row;
                    } else {
                        if dest_row < bucket.last_row {
                            bucket.sorted = false;
                        }
                        bucket.last_row = dest_row;
                    }
                    let term_freq = if has_freq { cursor.term_freq() } else { 0 };
                    let start = bucket.pending_positions.len() as u32;
                    if has_positions {
                        positions.clear();
                        cursor.positions(&mut positions);
                        let mut last = 0u32;
                        for &position in &positions {
                            bucket.pending_positions.push(position - last);
                            last = position;
                        }
                        stats.positions_count += positions.len() as u64;
                    }
                    let end = bucket.pending_positions.len() as u32;
                    bucket.pending.push(SliceDoc {
                        dest_row,
                        term_freq,
                        positions: start..end,
                    });
                    doc = cursor.advance();
                }
            }
        }

        stats.terms += 1;
        for &dest_ord in &touched {
            let bucket = &mut buckets[dest_ord as usize];
            if !bucket.sorted {
                bucket.pending.sort_unstable_by_key(|doc| doc.dest_row);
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
                    let pos = &bucket.pending_positions
                        [doc.positions.start as usize..doc.positions.end as usize];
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

    if direct_pin_hits > 0 {
        pins.add_hits(direct_pin_hits);
    }
    stats.docs = visited as u64;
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
    pending_positions: Vec<u32>,
    last_row: u32,
    sorted: bool,
}

/// Longest common byte prefix shared by every key in `(window.lower, window.upper]`.
fn window_lcp(window: &TermWindow) -> usize {
    match (&window.lower, &window.upper) {
        (Some(lower), Some(upper)) => lower
            .iter()
            .zip(upper.iter())
            .take_while(|(a, b)| a == b)
            .count(),
        _ => 0,
    }
}

#[inline]
fn key_prefix(key: &[u8], lcp: usize) -> u64 {
    let tail = &key[lcp..];
    if tail.len() >= 8 {
        u64::from_be_bytes(tail[..8].try_into().unwrap())
    } else {
        let mut buf = [0u8; 8];
        buf[..tail.len()].copy_from_slice(tail);
        u64::from_be_bytes(buf)
    }
}

/// Contiguous pinned postings/positions bytes of one source for the current window, held directly
/// on the stack so the hot loop slices `&[u8]` without TLS lookups or `Arc::clone`.
#[derive(Clone)]
struct SourceWindowBytes {
    postings: OwnedBytes,
    postings_base: usize,
    positions: Option<(OwnedBytes, usize)>,
}

impl SourceWindowBytes {
    #[inline]
    fn slices_for(
        &self,
        term_info: &TermInfo,
        need_positions: bool,
    ) -> Option<(&[u8], &[u8], u64)> {
        let p_start = term_info
            .postings_range
            .start
            .checked_sub(self.postings_base)?;
        let p_end = term_info
            .postings_range
            .end
            .checked_sub(self.postings_base)?;
        let postings = self.postings.as_slice().get(p_start..p_end)?;
        if !need_positions {
            return Some((postings, &[], 1));
        }
        let (pos_bytes, pos_base) = self.positions.as_ref()?;
        let pos_start = term_info.positions_range.start.checked_sub(*pos_base)?;
        let pos_end = term_info.positions_range.end.checked_sub(*pos_base)?;
        let positions = pos_bytes.as_slice().get(pos_start..pos_end)?;
        Some((postings, positions, 2))
    }
}

struct StreamSlot {
    source: usize,
    streamer: FastTermSSTableReader,
    prefix: u64,
    active: bool,
}

const LOSER_SENTINEL: u32 = u32::MAX;

/// K-way term merger backed by an L1-resident loser tree over fixed `FastTermSSTableReader` slots
/// sharing one `zstd::bulk::Decompressor`.
struct FastTermMerger {
    slots: Vec<StreamSlot>,
    /// `tree[0]` holds the current winning slot index; `tree[1..size]` hold internal losers.
    tree: Vec<u32>,
    size: usize,
    lcp: usize,
    key: Vec<u8>,
    matches: Vec<(usize, TermInfo)>,
}

impl FastTermMerger {
    fn new(
        streams: Vec<(usize, FastTermSSTableReader)>,
        lcp: usize,
        decompressor: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<Self> {
        let mut slots = Vec::with_capacity(streams.len());
        for (source, mut streamer) in streams {
            if streamer.advance(decompressor)? {
                let prefix = key_prefix(streamer.key(), lcp);
                slots.push(StreamSlot {
                    source,
                    streamer,
                    prefix,
                    active: true,
                });
            }
        }
        let n = slots.len();
        let (size, tree) = if n <= 1 {
            (0, Vec::new())
        } else {
            let size = n.next_power_of_two();
            let mut tree = vec![LOSER_SENTINEL; size];
            let mut winners = vec![LOSER_SENTINEL; size * 2];
            for (i, slot) in winners[size..size + n].iter_mut().enumerate() {
                *slot = i as u32;
            }
            for node in (1..size).rev() {
                let left = winners[node * 2];
                let right = winners[node * 2 + 1];
                let (win, lose) = match (left == LOSER_SENTINEL, right == LOSER_SENTINEL) {
                    (true, _) => (right, left),
                    (_, true) => (left, right),
                    (false, false) => {
                        if Self::slot_less(&slots, lcp, left as usize, right as usize) {
                            (left, right)
                        } else {
                            (right, left)
                        }
                    }
                };
                winners[node] = win;
                tree[node] = lose;
            }
            tree[0] = winners[1];
            (size, tree)
        };
        Ok(Self {
            slots,
            tree,
            size,
            lcp,
            key: Vec::new(),
            matches: Vec::new(),
        })
    }

    #[inline]
    fn slot_less(slots: &[StreamSlot], lcp: usize, a: usize, b: usize) -> bool {
        let sa = &slots[a];
        let sb = &slots[b];
        match (sa.active, sb.active) {
            (true, false) => true,
            (false, true) => false,
            (false, false) => a < b,
            (true, true) => {
                if sa.prefix != sb.prefix {
                    return sa.prefix < sb.prefix;
                }
                match sa.streamer.key()[lcp..].cmp(&sb.streamer.key()[lcp..]) {
                    Ordering::Less => true,
                    Ordering::Greater => false,
                    Ordering::Equal => sa.source < sb.source,
                }
            }
        }
    }

    #[inline]
    fn advance_slot(
        &mut self,
        idx: usize,
        decompressor: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<()> {
        let slot = &mut self.slots[idx];
        if slot.streamer.advance(decompressor)? {
            slot.prefix = key_prefix(slot.streamer.key(), self.lcp);
        } else {
            slot.active = false;
        }
        Ok(())
    }

    #[inline]
    fn replay(&mut self, leaf: usize) {
        let mut winner = leaf as u32;
        let mut node = (self.size + leaf) >> 1;
        while node > 0 {
            let challenger = self.tree[node];
            if challenger != LOSER_SENTINEL
                && Self::slot_less(&self.slots, self.lcp, challenger as usize, winner as usize)
            {
                self.tree[node] = winner;
                winner = challenger;
            }
            node >>= 1;
        }
        self.tree[0] = winner;
    }

    fn advance(&mut self, decompressor: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        self.matches.clear();
        let n = self.slots.len();
        if n == 0 {
            return Ok(false);
        }
        if n == 1 {
            if !self.slots[0].active {
                return Ok(false);
            }
            self.key.clear();
            self.key.extend_from_slice(self.slots[0].streamer.key());
            self.matches
                .push((self.slots[0].source, self.slots[0].streamer.value().clone()));
            self.advance_slot(0, decompressor)?;
            return Ok(true);
        }
        let first = self.tree[0];
        if first == LOSER_SENTINEL || !self.slots[first as usize].active {
            return Ok(false);
        }
        let first_idx = first as usize;
        let win_prefix = self.slots[first_idx].prefix;
        self.key.clear();
        self.key
            .extend_from_slice(self.slots[first_idx].streamer.key());
        let lcp = self.lcp;
        loop {
            let w = self.tree[0];
            if w == LOSER_SENTINEL {
                break;
            }
            let wi = w as usize;
            let slot = &self.slots[wi];
            if !slot.active
                || slot.prefix != win_prefix
                || slot.streamer.key()[lcp..] != self.key[lcp..]
            {
                break;
            }
            self.matches
                .push((slot.source, slot.streamer.value().clone()));
            self.advance_slot(wi, decompressor)?;
            self.replay(wi);
        }
        Ok(true)
    }

    #[inline]
    fn key(&self) -> &[u8] {
        &self.key
    }

    #[inline]
    fn matches(&self) -> &[(usize, TermInfo)] {
        &self.matches
    }
}

/// Reads the postings and positions of `span` in `reader`, one range each, with the reads
/// pinned for the window, returning the captured buffers for zero-Arc direct decoding when the
/// source is backed by streamed handles.
fn pin_span(
    pins: &WindowPinsGuard,
    reader: &InvertedIndexReader,
    span: &TermInfo,
    field_option: IndexRecordOption,
) -> tantivy::Result<Option<SourceWindowBytes>> {
    // Positions are read, and their header parsed, only when the window has some.
    let want_positions = field_option.has_positions() && !span.positions_range.is_empty();
    let option = if want_positions {
        IndexRecordOption::WithFreqsAndPositions
    } else {
        IndexRecordOption::Basic
    };
    let (res, mut captured) =
        pins.capture_pinned(|| reader.read_postings_from_terminfo(span, option));
    res?;
    if span.postings_range.is_empty() {
        return Ok(None);
    }
    if want_positions {
        if captured.len() == 2
            && captured[0].len() == span.postings_range.len()
            && captured[1].len() == span.positions_range.len()
        {
            let positions = captured.pop().unwrap();
            let postings = captured.pop().unwrap();
            return Ok(Some(SourceWindowBytes {
                postings,
                postings_base: span.postings_range.start,
                positions: Some((positions, span.positions_range.start)),
            }));
        }
    } else if captured.len() == 1 && captured[0].len() == span.postings_range.len() {
        let postings = captured.pop().unwrap();
        return Ok(Some(SourceWindowBytes {
            postings,
            postings_base: span.postings_range.start,
            positions: None,
        }));
    }
    Ok(None)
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

#[cfg(test)]
mod tests {
    use tantivy::Index;
    use tantivy::IndexSettings;
    use tantivy::SingleSegmentIndexWriter;
    use tantivy::directory::RamDirectory;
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
        let mut builder = Schema::builder();
        let field = builder.add_text_field(
            "body",
            TextOptions::default().set_indexing_options(indexing),
        );
        let schema = builder.build();
        let settings = IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        };
        let index = Index::create(RamDirectory::default(), schema, settings).unwrap();
        let mut writer = SingleSegmentIndexWriter::new(index, 16 * 1024 * 1024).unwrap();
        for text in docs {
            let mut doc = TantivyDocument::new();
            doc.add_text(field, *text);
            writer.add_document(doc).unwrap();
        }
        (writer.finalize().unwrap(), field)
    }

    #[test]
    fn test_varint_roundtrip() {
        let values = [
            0u32,
            1,
            127,
            128,
            255,
            16383,
            16384,
            1 << 21,
            u32::MAX - 1,
            u32::MAX,
        ];
        let mut buf = Vec::new();
        for &v in &values {
            put_varint(&mut buf, v);
        }
        let mut slice = buf.as_slice();
        for &expected in &values {
            assert_eq!(get_varint(&mut slice).unwrap(), expected);
        }
        assert!(slice.is_empty());
    }

    #[test]
    fn test_fast_term_merger_matches_tantivy_across_fanins() {
        for num_sources in [1usize, 2, 3, 7, 16, 33] {
            let mut indexes = Vec::new();
            let mut field = Field::from_field_id(0);
            for s in 0..num_sources {
                let text_a = format!(
                    "shared_prefix_common shared_prefix_s{s} shared_prefix_mod{} z_tail_{}",
                    s % 3,
                    s % 5
                );
                let text_b = format!("shared_prefix_item{:03} alpha beta", s * 2);
                let (idx, f) = if s == 2 && num_sources > 3 {
                    // Empty segment to exercise skipped sources.
                    build_text_segment(&[])
                } else {
                    build_text_segment(&[&text_a, &text_b])
                };
                field = f;
                indexes.push(idx);
            }
            let readers = indexes
                .iter()
                .map(|idx| {
                    idx.reader()
                        .unwrap()
                        .searcher()
                        .segment_reader(0)
                        .inverted_index(field)
                        .unwrap()
                })
                .collect::<Vec<_>>();

            let ref_streams = readers
                .iter()
                .map(|r| r.terms().range().into_stream().unwrap())
                .collect::<Vec<_>>();
            let mut ref_merger = TermMerger::new(ref_streams);
            let mut expected = Vec::new();
            while ref_merger.advance() {
                let key = ref_merger.key().to_vec();
                let matches = ref_merger
                    .current_segment_ords_and_term_infos()
                    .collect::<Vec<_>>();
                expected.push((key, matches));
            }

            let mut decomp = zstd::bulk::Decompressor::new().unwrap();
            let fast_streams = readers
                .iter()
                .enumerate()
                .map(|(s, r)| (s, FastTermSSTableReader::open_all(r.terms()).unwrap()))
                .collect::<Vec<_>>();
            let mut fast_merger = FastTermMerger::new(fast_streams, 0, &mut decomp).unwrap();
            let mut actual = Vec::new();
            while fast_merger.advance(&mut decomp).unwrap() {
                actual.push((fast_merger.key().to_vec(), fast_merger.matches().to_vec()));
            }
            assert_eq!(actual, expected, "fan-in {num_sources}");
        }
    }

    #[test]
    fn test_scan_source_field_spans_matches_window_span() {
        let (idx_a, field) = build_text_segment(&[
            "apple banana cherry date fig grape",
            "apple cherry kiwi lemon mango",
        ]);
        let (idx_b, _) = build_text_segment(&["apricot blueberry melon plum zebra"]);
        let (idx_empty, _) = build_text_segment(&[]);
        let readers = [&idx_a, &idx_b, &idx_empty]
            .into_iter()
            .map(|idx| {
                idx.reader()
                    .unwrap()
                    .searcher()
                    .segment_reader(0)
                    .inverted_index(field)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let tables = readers
            .iter()
            .map(|r| scan_field_costs(r, 1).unwrap())
            .collect::<Vec<_>>();
        let windows = plan_field_windows(&tables, 8, 0, field, 0);
        assert!(windows.len() > 3);
        for reader in &readers {
            let precomputed = scan_source_field_spans(reader, &windows).unwrap();
            for (w_idx, window) in windows.iter().enumerate() {
                let expected = window_span(reader, window).unwrap();
                let actual = precomputed.span(w_idx);
                assert_eq!(actual, expected, "window {w_idx}: {window:?}");
            }
        }
    }
}
