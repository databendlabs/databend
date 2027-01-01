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

//! Reused-Zstd streaming SSTable reader/writer (`.term` & `.fast` `VoidSSTable`) and shared
//! L1-resident loser tree (`KeyLoserTree`) with 8-byte prefix caching.

use std::cmp::Ordering;
use std::io;
use std::ops::Bound;
use std::ops::Range;

use tantivy::HasLen;
use tantivy::columnar::BytesColumn;
use tantivy::directory::OwnedBytes;
use tantivy::termdict::TermDictionary;
use tantivy_common::VInt;
use tantivy_sstable::SSTableIndexBuilder;

pub(super) const SSTABLE_BLOCK_LEN: usize = 4_000;
const SSTABLE_ZSTD_THRESHOLD: usize = 2_048;
const SSTABLE_FOUR_BIT_LIMITS: usize = 1 << 4;
const SSTABLE_VINT_MODE: u8 = 1u8;
const SSTABLE_VERSION: u32 = 3;
const LOSER_SENTINEL: u32 = u32::MAX;

#[inline]
fn eof(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, msg)
}

#[inline(always)]
fn key_prefix_u64(key: &[u8], offset: usize) -> u64 {
    let tail = key.get(offset..).unwrap_or(&[]);
    if tail.len() >= 8 {
        u64::from_be_bytes(tail[..8].try_into().unwrap())
    } else {
        let mut buf = [0u8; 8];
        buf[..tail.len()].copy_from_slice(tail);
        u64::from_be_bytes(buf)
    }
}

#[inline(always)]
fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
    let (mut i, len) = (0, left.len().min(right.len()));
    while i + 8 <= len {
        let diff = u64::from_ne_bytes(left[i..i + 8].try_into().unwrap())
            ^ u64::from_ne_bytes(right[i..i + 8].try_into().unwrap());
        if diff != 0 {
            #[cfg(target_endian = "little")]
            let tz = (diff.trailing_zeros() / 8) as usize;
            #[cfg(target_endian = "big")]
            let tz = (diff.leading_zeros() / 8) as usize;
            return i + tz;
        }
        i += 8;
    }
    while i < len && left[i] == right[i] {
        i += 1;
    }
    i
}

fn find_shorter_str_in_between(left: &mut Vec<u8>, right: &[u8]) {
    let common_len = common_prefix_len(left, right);
    for pos in (common_len + 1)..left.len() {
        if left[pos] != u8::MAX {
            left[pos] += 1;
            left.truncate(pos + 1);
            return;
        }
    }
}

#[inline(always)]
fn write_sstable_vint(mut val: u64, out: &mut Vec<u8>) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        if val == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

#[inline(always)]
fn read_sstable_vint(buf: &[u8], offset: &mut usize) -> io::Result<u64> {
    let (mut result, mut shift) = (0u64, 0u32);
    while *offset < buf.len() {
        let b = buf[*offset];
        *offset += 1;
        result |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "sstable vint overflow",
            ));
        }
    }
    Err(eof("truncated sstable vint"))
}

struct SstableBlockCursor {
    raw: OwnedBytes,
    raw_pos: usize,
    block_buf: Vec<u8>,
    buf_is_raw: bool,
    buf_start: usize,
    buf_end: usize,
    buf_offset: usize,
    key: Vec<u8>,
    exhausted: bool,
}

impl SstableBlockCursor {
    fn new(raw: OwnedBytes, exhausted: bool) -> Self {
        Self {
            raw,
            raw_pos: 0,
            block_buf: Vec::new(),
            buf_is_raw: true,
            buf_start: 0,
            buf_end: 0,
            buf_offset: 0,
            key: Vec::with_capacity(64),
            exhausted,
        }
    }

    #[inline(always)]
    fn active_buf(&self) -> &[u8] {
        if self.buf_is_raw {
            &self.raw.as_slice()[self.buf_start..self.buf_end]
        } else {
            &self.block_buf[self.buf_start..self.buf_end]
        }
    }

    #[inline(always)]
    fn block_has_more(&self) -> bool {
        self.buf_offset < self.buf_end - self.buf_start
    }

    fn load_next_block(&mut self, decomp: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        let raw = self.raw.as_slice();
        let rem = raw.len().saturating_sub(self.raw_pos);
        if rem == 0 {
            return Ok(false);
        }
        if rem < 4 {
            return Err(eof("truncated sstable block_len"));
        }
        let block_len =
            u32::from_le_bytes(raw[self.raw_pos..self.raw_pos + 4].try_into().unwrap()) as usize;
        self.raw_pos += 4;
        if block_len <= 1 {
            return Ok(false);
        }
        let payload_len = block_len - 1;
        if raw.len().saturating_sub(self.raw_pos) < 1 + payload_len {
            return Err(eof("truncated sstable block payload"));
        }
        let compress = raw[self.raw_pos];
        self.raw_pos += 1;
        let payload_start = self.raw_pos;
        self.raw_pos += payload_len;
        if compress == 1 {
            let compressed = &raw[payload_start..payload_start + payload_len];
            let cap = zstd::bulk::Decompressor::upper_bound(compressed).unwrap_or(1024 * 1024);
            self.block_buf.clear();
            self.block_buf.reserve(cap);
            decomp.decompress_to_buffer(compressed, &mut self.block_buf)?;
            self.buf_is_raw = false;
            self.buf_start = 0;
            self.buf_end = self.block_buf.len();
        } else {
            self.buf_is_raw = true;
            self.buf_start = payload_start;
            self.buf_end = payload_start + payload_len;
        }
        self.buf_offset = 0;
        Ok(true)
    }

    #[inline]
    fn decode_next_key(&mut self) -> io::Result<()> {
        let (keep, suffix_start, suffix_end) = {
            let buf = self.active_buf();
            let mut off = self.buf_offset;
            let b = buf[off];
            off += 1;
            let (keep, add) = if b == SSTABLE_VINT_MODE {
                (
                    read_sstable_vint(buf, &mut off)? as usize,
                    read_sstable_vint(buf, &mut off)? as usize,
                )
            } else {
                ((b & 0x0f) as usize, (b >> 4) as usize)
            };
            let end = off + add;
            if end > buf.len() {
                return Err(eof("truncated sstable delta key"));
            }
            (keep, off, end)
        };
        self.key.truncate(keep);
        let src = if self.buf_is_raw {
            &self.raw.as_slice()[self.buf_start + suffix_start..self.buf_start + suffix_end]
        } else {
            &self.block_buf[self.buf_start + suffix_start..self.buf_start + suffix_end]
        };
        self.key.extend_from_slice(src);
        self.buf_offset = suffix_end;
        Ok(())
    }
}

/// Ordered key stream merged by [`KeyLoserTree`].
pub(super) trait KeyStream {
    type Value;
    fn source_ord(&self) -> usize;
    fn key(&self) -> &[u8];
    fn value(&self) -> Self::Value;
    fn advance(&mut self, decomp: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool>;
}

/// Streaming reader for `VoidSSTable` (fast-field string/bytes dictionaries).
pub(super) struct FastVoidSstableReader {
    source_ord: usize,
    cursor: SstableBlockCursor,
    next_ord: u64,
}

impl FastVoidSstableReader {
    pub(super) fn open(source_ord: usize, col: &BytesColumn) -> io::Result<Self> {
        let empty = col.num_terms() == 0;
        let raw = if empty {
            OwnedBytes::empty()
        } else {
            col.dictionary().sstable_slice.read_bytes()?
        };
        Ok(Self {
            source_ord,
            cursor: SstableBlockCursor::new(raw, empty),
            next_ord: 0,
        })
    }
}

impl KeyStream for FastVoidSstableReader {
    type Value = u32;
    #[inline(always)]
    fn source_ord(&self) -> usize {
        self.source_ord
    }
    #[inline(always)]
    fn key(&self) -> &[u8] {
        &self.cursor.key
    }
    #[inline(always)]
    fn value(&self) -> u32 {
        (self.next_ord - 1) as u32
    }
    #[inline]
    fn advance(&mut self, decomp: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        if self.cursor.exhausted {
            return Ok(false);
        }
        while !self.cursor.block_has_more() {
            if !self.cursor.load_next_block(decomp)? {
                self.cursor.exhausted = true;
                return Ok(false);
            }
        }
        self.cursor.decode_next_key()?;
        self.next_ord += 1;
        Ok(true)
    }
}

/// `Copy` equivalent of `TermInfo` cached inline on `FastTermSstableReader` to avoid per-match
/// `Range::clone` and random heap chasing during high-fan-in loser-tree merges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct CompactTermInfo {
    pub doc_freq: u32,
    pub postings_start: usize,
    pub postings_end: usize,
    pub positions_start: usize,
    pub positions_end: usize,
}

impl CompactTermInfo {
    #[inline(always)]
    pub(super) fn postings_len(self) -> usize {
        self.postings_end - self.postings_start
    }

    #[inline(always)]
    pub(super) fn positions_len(self) -> usize {
        self.positions_end - self.positions_start
    }
}

/// Streaming reader for `.term` (`Dictionary<TermSSTable>`) supporting `(lower, upper]` ranges.
pub(super) struct FastTermSstableReader<'a> {
    source_ord: usize,
    cursor: SstableBlockCursor,
    term_infos: Vec<CompactTermInfo>,
    val_idx: usize,
    current_info: CompactTermInfo,
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
    past_lower: bool,
}

impl<'a> FastTermSstableReader<'a> {
    pub(super) fn open_all(terms: &TermDictionary) -> io::Result<Self> {
        Self::open_range(0, terms, None, None)
    }

    pub(super) fn open_range(
        source_ord: usize,
        terms: &TermDictionary,
        lower: Option<&'a [u8]>,
        upper: Option<&'a [u8]>,
    ) -> io::Result<Self> {
        let raw = if terms.num_terms() == 0 {
            OwnedBytes::empty()
        } else {
            let start = lower.map_or(Bound::Unbounded, Bound::Excluded);
            let end = upper.map_or(Bound::Unbounded, Bound::Included);
            let slice = terms.file_slice_for_range((start, end), None);
            if slice.is_empty() {
                OwnedBytes::empty()
            } else {
                slice.read_bytes()?
            }
        };
        let empty = raw.is_empty();
        Ok(Self {
            source_ord,
            cursor: SstableBlockCursor::new(raw, empty),
            term_infos: Vec::new(),
            val_idx: 0,
            current_info: CompactTermInfo::default(),
            lower,
            upper,
            past_lower: lower.is_none(),
        })
    }

    fn load_term_block(&mut self, decomp: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        if !self.cursor.load_next_block(decomp)? {
            return Ok(false);
        }
        let mut data = self.cursor.active_buf();
        let before = data.len();
        self.term_infos.clear();
        let num_els = VInt::deserialize_u64(&mut data)?;
        if num_els > 0 {
            self.term_infos.reserve(num_els as usize);
            let mut p_start = VInt::deserialize_u64(&mut data)? as usize;
            let mut pos_start = VInt::deserialize_u64(&mut data)? as usize;
            for _ in 0..num_els {
                let doc_freq = VInt::deserialize_u64(&mut data)? as u32;
                let p_len = VInt::deserialize_u64(&mut data)? as usize;
                let pos_len = VInt::deserialize_u64(&mut data)? as usize;
                self.term_infos.push(CompactTermInfo {
                    doc_freq,
                    postings_start: p_start,
                    postings_end: p_start + p_len,
                    positions_start: pos_start,
                    positions_end: pos_start + pos_len,
                });
                p_start += p_len;
                pos_start += pos_len;
            }
        }
        self.cursor.buf_offset = before - data.len();
        self.val_idx = 0;
        Ok(true)
    }

    #[inline(always)]
    pub(super) fn term_info(&self) -> CompactTermInfo {
        self.current_info
    }
}

impl KeyStream for FastTermSstableReader<'_> {
    type Value = CompactTermInfo;
    #[inline(always)]
    fn source_ord(&self) -> usize {
        self.source_ord
    }
    #[inline(always)]
    fn key(&self) -> &[u8] {
        &self.cursor.key
    }
    #[inline(always)]
    fn value(&self) -> CompactTermInfo {
        self.current_info
    }
    #[inline]
    fn advance(&mut self, decomp: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        if self.cursor.exhausted {
            return Ok(false);
        }
        loop {
            while !self.cursor.block_has_more() {
                if !self.load_term_block(decomp)? {
                    self.cursor.exhausted = true;
                    return Ok(false);
                }
            }
            self.cursor.decode_next_key()?;
            let idx = self.val_idx;
            self.val_idx = idx + 1;
            if !self.past_lower {
                if self.lower.is_some_and(|l| self.cursor.key.as_slice() <= l) {
                    continue;
                }
                self.past_lower = true;
            }
            if self.upper.is_some_and(|u| self.cursor.key.as_slice() > u) {
                self.cursor.exhausted = true;
                return Ok(false);
            }
            self.current_info = self.term_infos[idx];
            return Ok(true);
        }
    }
}

/// K-way merger backed by an L1-resident SoA loser tree (`prefixes`/`active` kept hot in L1
/// cache separately from cold `streams` so high-fan-in replays avoid cache misses).
pub(super) struct KeyLoserTree<S: KeyStream> {
    streams: Vec<S>,
    prefixes: Vec<u64>,
    active: Vec<bool>,
    tree: Vec<u32>,
    size: usize,
    lcp: usize,
    key: Vec<u8>,
    matches: Vec<(usize, S::Value)>,
}

impl<S: KeyStream> KeyLoserTree<S> {
    pub(super) fn new(
        streams_in: Vec<S>,
        lcp: usize,
        decomp: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<Self> {
        let cap = streams_in.len();
        let (mut streams, mut prefixes, mut active) = (
            Vec::with_capacity(cap),
            Vec::with_capacity(cap),
            Vec::with_capacity(cap),
        );
        for mut stream in streams_in {
            if stream.advance(decomp)? {
                prefixes.push(key_prefix_u64(stream.key(), lcp));
                active.push(true);
                streams.push(stream);
            }
        }
        let n = streams.len();
        let (size, tree) = if n == 0 {
            (0, Vec::new())
        } else {
            let size = n.next_power_of_two();
            let mut tree = vec![LOSER_SENTINEL; size];
            let mut winners = vec![LOSER_SENTINEL; size * 2];
            for (i, slot) in winners[size..size + n].iter_mut().enumerate() {
                *slot = i as u32;
            }
            for node in (1..size).rev() {
                let (l, r) = (winners[node * 2], winners[node * 2 + 1]);
                let (win, lose) = match (l == LOSER_SENTINEL, r == LOSER_SENTINEL) {
                    (true, _) => (r, l),
                    (_, true) => (l, r),
                    (false, false)
                        if Self::slot_less(
                            &streams, &prefixes, &active, lcp, l as usize, r as usize,
                        ) =>
                    {
                        (l, r)
                    }
                    (false, false) => (r, l),
                };
                winners[node] = win;
                tree[node] = lose;
            }
            tree[0] = winners[1];
            (size, tree)
        };
        Ok(Self {
            streams,
            prefixes,
            active,
            tree,
            size,
            lcp,
            key: Vec::with_capacity(128),
            matches: Vec::with_capacity(64),
        })
    }

    #[inline]
    fn slot_less(
        streams: &[S],
        prefixes: &[u64],
        active: &[bool],
        lcp: usize,
        a: usize,
        b: usize,
    ) -> bool {
        let (aa, ab) = (active[a], active[b]);
        if aa != ab {
            return aa;
        }
        if !aa {
            return a < b;
        }
        let (pa, pb) = (prefixes[a], prefixes[b]);
        if pa != pb {
            return pa < pb;
        }
        match streams[a].key()[lcp..].cmp(&streams[b].key()[lcp..]) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => streams[a].source_ord() < streams[b].source_ord(),
        }
    }

    #[inline]
    fn advance_slot(
        &mut self,
        idx: usize,
        decomp: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<()> {
        if self.streams[idx].advance(decomp)? {
            self.prefixes[idx] = key_prefix_u64(self.streams[idx].key(), self.lcp);
        } else {
            self.active[idx] = false;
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
                && Self::slot_less(
                    &self.streams,
                    &self.prefixes,
                    &self.active,
                    self.lcp,
                    challenger as usize,
                    winner as usize,
                )
            {
                self.tree[node] = winner;
                winner = challenger;
            }
            node >>= 1;
        }
        self.tree[0] = winner;
    }

    pub(super) fn advance(
        &mut self,
        decomp: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<bool> {
        self.matches.clear();
        let Some(&first) = self.tree.first() else {
            return Ok(false);
        };
        if first == LOSER_SENTINEL || !self.active[first as usize] {
            return Ok(false);
        }
        let fi = first as usize;
        let win_prefix = self.prefixes[fi];
        self.key.clear();
        self.key.extend_from_slice(self.streams[fi].key());
        let lcp = self.lcp;
        loop {
            let w = self.tree[0];
            if w == LOSER_SENTINEL {
                break;
            }
            let wi = w as usize;
            if !self.active[wi]
                || self.prefixes[wi] != win_prefix
                || self.streams[wi].key()[lcp..] != self.key[lcp..]
            {
                break;
            }
            self.matches
                .push((self.streams[wi].source_ord(), self.streams[wi].value()));
            self.advance_slot(wi, decomp)?;
            self.replay(wi);
        }
        Ok(true)
    }

    #[inline(always)]
    pub(super) fn key(&self) -> &[u8] {
        &self.key
    }

    #[inline(always)]
    pub(super) fn matches(&self) -> &[(usize, S::Value)] {
        &self.matches
    }
}

/// Byte-identical `VoidSSTable` writer reusing a caller-supplied `zstd::bulk::Compressor`.
pub(super) struct FastVoidSstableWriter {
    out: Vec<u8>,
    block: Vec<u8>,
    previous_key: Vec<u8>,
    num_terms: u64,
    first_ordinal_of_the_block: u64,
    pending_block: Option<(Vec<u8>, Range<usize>, u64)>,
    index_builder: SSTableIndexBuilder,
}

impl FastVoidSstableWriter {
    pub(super) fn new() -> Self {
        Self {
            out: Vec::new(),
            block: Vec::with_capacity(SSTABLE_BLOCK_LEN + 256),
            previous_key: Vec::with_capacity(64),
            num_terms: 0,
            first_ordinal_of_the_block: 0,
            pending_block: None,
            index_builder: SSTableIndexBuilder::default(),
        }
    }

    #[inline(always)]
    pub(super) fn num_terms(&self) -> u32 {
        self.num_terms as u32
    }

    fn flush_block(
        &mut self,
        compressor: &mut zstd::bulk::Compressor<'_>,
        compressed_buf: &mut Vec<u8>,
    ) -> io::Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let start = self.out.len();
        let raw_len = self.block.len();
        let use_zstd = if raw_len > SSTABLE_ZSTD_THRESHOLD {
            compressed_buf.clear();
            compressed_buf.reserve(zstd::zstd_safe::compress_bound(raw_len));
            compressor.compress_to_buffer(&self.block, compressed_buf)?;
            compressed_buf.len() < raw_len
        } else {
            false
        };
        if use_zstd {
            self.out
                .extend_from_slice(&(compressed_buf.len() as u32 + 1).to_le_bytes());
            self.out.push(1u8);
            self.out.extend_from_slice(compressed_buf);
        } else {
            self.out
                .extend_from_slice(&(raw_len as u32 + 1).to_le_bytes());
            self.out.push(0u8);
            self.out.extend_from_slice(&self.block);
        }
        let end = self.out.len();
        self.block.clear();
        if let Some((prev_key, prev_range, prev_ord)) = self.pending_block.replace((
            self.previous_key.clone(),
            start..end,
            self.first_ordinal_of_the_block,
        )) {
            self.index_builder
                .add_block(&prev_key, prev_range, prev_ord);
        }
        self.first_ordinal_of_the_block = self.num_terms;
        self.previous_key.clear();
        Ok(())
    }

    #[inline]
    pub(super) fn insert(
        &mut self,
        key: &[u8],
        compressor: &mut zstd::bulk::Compressor<'_>,
        compressed_buf: &mut Vec<u8>,
    ) -> io::Result<()> {
        if self.first_ordinal_of_the_block == self.num_terms
            && let Some((mut prev_key, prev_range, prev_ord)) = self.pending_block.take()
        {
            find_shorter_str_in_between(&mut prev_key, key);
            self.index_builder
                .add_block(&prev_key, prev_range, prev_ord);
        }
        let keep = common_prefix_len(&self.previous_key, key);
        let add = key.len() - keep;
        if keep < SSTABLE_FOUR_BIT_LIMITS && add < SSTABLE_FOUR_BIT_LIMITS {
            self.block.push((keep | (add << 4)) as u8);
        } else {
            self.block.push(SSTABLE_VINT_MODE);
            write_sstable_vint(keep as u64, &mut self.block);
            write_sstable_vint(add as u64, &mut self.block);
        }
        self.block.extend_from_slice(&key[keep..]);
        self.previous_key.truncate(keep);
        self.previous_key.extend_from_slice(&key[keep..]);
        self.num_terms += 1;
        if self.block.len() > SSTABLE_BLOCK_LEN {
            self.flush_block(compressor, compressed_buf)?;
        }
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        compressor: &mut zstd::bulk::Compressor<'_>,
        compressed_buf: &mut Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        self.flush_block(compressor, compressed_buf)?;
        if let Some((last_key, last_range, last_ord)) = self.pending_block.take() {
            self.index_builder
                .add_block(&last_key, last_range, last_ord);
        }
        self.out.extend_from_slice(&0u32.to_le_bytes());
        let offset = self.out.len() as u64;
        let fst_len = self.index_builder.serialize(&mut self.out)?;
        self.out.extend_from_slice(&fst_len.to_le_bytes());
        self.out.extend_from_slice(&offset.to_le_bytes());
        self.out.extend_from_slice(&self.num_terms.to_le_bytes());
        self.out.extend_from_slice(&SSTABLE_VERSION.to_le_bytes());
        Ok(self.out)
    }
}

#[cfg(test)]
mod tests {
    use tantivy::Index;
    use tantivy::TantivyDocument;
    use tantivy::directory::RamDirectory;
    use tantivy::postings::TermInfo;
    use tantivy::schema::IndexRecordOption;
    use tantivy::schema::Schema;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::schema::TextOptions;

    use super::*;

    #[test]
    fn test_fast_term_sstable_reader_matches_tantivy_ranges() {
        let indexing = TextFieldIndexing::default()
            .set_tokenizer("default")
            .set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let mut sb = Schema::builder();
        let field = sb.add_text_field(
            "body",
            TextOptions::default().set_indexing_options(indexing),
        );
        let index = Index::create(RamDirectory::default(), sb.build(), Default::default()).unwrap();
        let mut writer = tantivy::SingleSegmentIndexWriter::new(index, 16 * 1024 * 1024).unwrap();
        for i in 0..800u32 {
            let mut doc = TantivyDocument::new();
            doc.add_text(field, format!("k_{i:04} shared_{} extra_{}", i % 17, i % 3));
            writer.add_document(doc).unwrap();
        }
        let index = writer.finalize().unwrap();
        let inv = index
            .reader()
            .unwrap()
            .searcher()
            .segment_reader(0)
            .inverted_index(field)
            .unwrap();
        let terms = inv.terms();
        let mut decomp = zstd::bulk::Decompressor::new().unwrap();
        for (lower, upper) in [
            (None, None),
            (None, Some(b"k_0200".as_slice())),
            (Some(b"k_0200".as_slice()), Some(b"k_0600".as_slice())),
            (Some(b"k_0600".as_slice()), None),
            (Some(b"zzz".as_slice()), None),
        ] {
            let mut b = terms.range();
            if let Some(l) = lower {
                b = b.gt(l);
            }
            if let Some(u) = upper {
                b = b.le(u);
            }
            let mut rs = b.into_stream().unwrap();
            let mut expected = Vec::new();
            while rs.advance() {
                expected.push((rs.key().to_vec(), rs.value().clone()));
            }
            let mut fs = FastTermSstableReader::open_range(0, terms, lower, upper).unwrap();
            let mut actual = Vec::new();
            while fs.advance(&mut decomp).unwrap() {
                let ci = fs.term_info();
                actual.push((fs.key().to_vec(), TermInfo {
                    doc_freq: ci.doc_freq,
                    postings_range: ci.postings_start..ci.postings_end,
                    positions_range: ci.positions_start..ci.positions_end,
                }));
            }
            assert_eq!(actual, expected);
        }
    }
}
