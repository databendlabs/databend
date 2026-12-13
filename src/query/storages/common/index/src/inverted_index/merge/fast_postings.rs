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

//! Zero-Arc sequential postings/positions decoder and reused-zstd `TermSSTable` reader.
//!
//! Tantivy's `InvertedIndexReader::read_postings_from_terminfo` is designed for random-access
//! search queries: every posting list clones `FileSlice`/`OwnedBytes` `Arc`s across shared source
//! handles, allocates a ~2.6 KB `SegmentPostings` cursor, and `positions()` sums
//! `freqs[..cur]` on every document (`O(128^2)` per block) and prefix-sums deltas that the merge
//! immediately un-sums. Likewise `tantivy_sstable`'s `Streamer` allocates a fresh zstd `DCtx`
//! (calling `ZSTD_cpuid`) on every 4 KB `.term` block.
//!
//! During a merge we already hold each active source's pinned window `&[u8]` slices on the stack
//! and visit every document and position strictly sequentially. This module decodes postings,
//! position deltas, and `.term` blocks directly from borrowed slices with zero `Arc` traffic,
//! zero per-term allocations, and a single reused `zstd::bulk::Decompressor` per thread.

use std::io;
use std::num::NonZeroU32;
use std::ops::Bound;

use bitpacking::BitPacker;
use bitpacking::BitPacker4x;
use tantivy::HasLen;
use tantivy::directory::OwnedBytes;
use tantivy::postings::TermInfo;
use tantivy::schema::IndexRecordOption;
use tantivy::termdict::TermDictionary;
use tantivy_common::VInt;

const COMPRESSION_BLOCK_SIZE: usize = BitPacker4x::BLOCK_LEN;
const SSTABLE_VINT_MODE: u8 = 1u8;

/// Decodes Tantivy's stop-bit VInt (`0x80` marks the LAST byte) for `num_els` delta-encoded docs.
#[inline]
fn uncompress_vint_sorted(data: &[u8], out: &mut [u32], mut acc: u32) -> io::Result<usize> {
    let mut pos = 0usize;
    let len = data.len();
    for slot in out.iter_mut() {
        let mut shift = 0u32;
        loop {
            if pos >= len {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated postings vint",
                ));
            }
            let b = data[pos];
            pos += 1;
            acc += u32::from(b & 0x7f) << shift;
            if b & 0x80 != 0 {
                break;
            }
            shift += 7;
        }
        *slot = acc;
    }
    Ok(pos)
}

/// Decodes Tantivy's stop-bit VInt (`0x80` marks the LAST byte) for `num_els` unsorted `u32`s.
#[inline]
fn uncompress_vint_unsorted(data: &[u8], out: &mut [u32]) -> io::Result<usize> {
    let mut pos = 0usize;
    let len = data.len();
    for slot in out.iter_mut() {
        let mut val = 0u32;
        let mut shift = 0u32;
        loop {
            if pos >= len {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated freqs vint",
                ));
            }
            let b = data[pos];
            pos += 1;
            val += u32::from(b & 0x7f) << shift;
            if b & 0x80 != 0 {
                break;
            }
            shift += 7;
        }
        *slot = val;
    }
    Ok(pos)
}

/// Decodes remaining stop-bit VInts until `data` is exhausted (up to `out.len()` elements).
#[inline]
fn uncompress_vint_unsorted_until_end(data: &[u8], out: &mut [u32]) -> io::Result<usize> {
    let mut pos = 0usize;
    let len = data.len();
    for (written, slot) in out.iter_mut().enumerate() {
        if pos == len {
            return Ok(written);
        }
        let mut val = 0u32;
        let mut shift = 0u32;
        loop {
            if pos >= len {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated positions tail vint",
                ));
            }
            let b = data[pos];
            pos += 1;
            val += u32::from(b & 0x7f) << shift;
            if b & 0x80 != 0 {
                break;
            }
            shift += 7;
        }
        *slot = val;
    }
    Ok(out.len())
}

/// Sequential position-delta reader over a borrowed `.pos` slice for one term.
///
/// Advances monotonically through bitpacked 128-element blocks and the final VInt tail,
/// emitting raw position deltas directly with zero `freqs[..cur]` summation and zero prefix-sum
/// round-trips.
pub(super) struct SeqPositionDecoder<'a> {
    bitpacker: &'a BitPacker4x,
    bit_widths: &'a [u8],
    pos_data: &'a [u8],
    block_idx: usize,
    buf: &'a mut [u32; COMPRESSION_BLOCK_SIZE],
    buf_pos: usize,
    buf_len: usize,
}

impl<'a> SeqPositionDecoder<'a> {
    fn open(
        bitpacker: &'a BitPacker4x,
        positions_slice: &'a [u8],
        buf: &'a mut [u32; COMPRESSION_BLOCK_SIZE],
    ) -> io::Result<Self> {
        if positions_slice.is_empty() {
            return Ok(Self {
                bitpacker,
                bit_widths: &[],
                pos_data: &[],
                block_idx: 0,
                buf,
                buf_pos: 0,
                buf_len: 0,
            });
        }
        let mut cur = positions_slice;
        let num_blocks = VInt::deserialize_u64(&mut cur)? as usize;
        if cur.len() < num_blocks {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated positions bit_widths",
            ));
        }
        let (bit_widths, pos_data) = cur.split_at(num_blocks);
        Ok(Self {
            bitpacker,
            bit_widths,
            pos_data,
            block_idx: 0,
            buf,
            buf_pos: 0,
            buf_len: 0,
        })
    }

    #[inline(always)]
    pub(super) fn is_empty(&self) -> bool {
        self.bit_widths.is_empty() && self.pos_data.is_empty() && self.buf_pos == self.buf_len
    }

    /// Appends the next `count` raw position deltas directly into `out`.
    #[inline]
    pub(super) fn append_next(&mut self, count: usize, out: &mut Vec<u32>) -> io::Result<()> {
        if count == 0 || self.is_empty() {
            return Ok(());
        }
        out.reserve(count);
        let mut rem = count;
        while rem > 0 {
            if self.buf_pos == self.buf_len {
                if self.block_idx < self.bit_widths.len() {
                    let bw = self.bit_widths[self.block_idx];
                    let byte_len = (bw as usize) * (COMPRESSION_BLOCK_SIZE / 8);
                    if self.pos_data.len() < byte_len {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "truncated bitpacked positions block",
                        ));
                    }
                    self.bitpacker.decompress(self.pos_data, self.buf, bw);
                    self.pos_data = &self.pos_data[byte_len..];
                    self.block_idx += 1;
                    self.buf_pos = 0;
                    self.buf_len = COMPRESSION_BLOCK_SIZE;
                } else {
                    let n = uncompress_vint_unsorted_until_end(self.pos_data, self.buf)?;
                    self.pos_data = &[];
                    self.buf_pos = 0;
                    self.buf_len = n;
                    if n == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "positions ended before expected term_freq",
                        ));
                    }
                }
            }
            let take = rem.min(self.buf_len - self.buf_pos);
            out.extend_from_slice(&self.buf[self.buf_pos..self.buf_pos + take]);
            self.buf_pos += take;
            rem -= take;
        }
        Ok(())
    }
}

/// Stack-reusable zero-Arc decoder for Tantivy's `.idx` + `.pos` slices.
pub(super) struct DirectPostingsDecoder {
    bitpacker: BitPacker4x,
    docs: [u32; COMPRESSION_BLOCK_SIZE],
    freqs: [u32; COMPRESSION_BLOCK_SIZE],
    pos_buf: [u32; COMPRESSION_BLOCK_SIZE],
}

impl DirectPostingsDecoder {
    pub(super) fn new() -> Self {
        Self {
            bitpacker: BitPacker4x::new(),
            docs: [0u32; COMPRESSION_BLOCK_SIZE],
            freqs: [1u32; COMPRESSION_BLOCK_SIZE],
            pos_buf: [0u32; COMPRESSION_BLOCK_SIZE],
        }
    }

    /// Decodes every `(doc_id, term_freq)` of a posting list directly from borrowed pinned slices
    /// and passes `(doc_id, term_freq, &mut SeqPositionDecoder)` to `visit`.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn decode_each<F>(
        &mut self,
        postings_slice: &[u8],
        positions_slice: &[u8],
        doc_freq: u32,
        field_option: IndexRecordOption,
        want_freq: bool,
        want_positions: bool,
        mut visit: F,
    ) -> io::Result<()>
    where
        F: FnMut(u32, u32, &mut SeqPositionDecoder<'_>) -> io::Result<()>,
    {
        if doc_freq == 0 {
            return Ok(());
        }
        let pos_slice = if want_positions { positions_slice } else { &[] };
        let mut pos_dec = SeqPositionDecoder::open(&self.bitpacker, pos_slice, &mut self.pos_buf)?;

        // Fast path (~90-95% of terms): single VInt block, no skip list, no SIMD bitpacking.
        if (doc_freq as usize) < COMPRESSION_BLOCK_SIZE {
            let n = doc_freq as usize;
            let consumed = uncompress_vint_sorted(postings_slice, &mut self.docs[..n], 0)?;
            if want_freq {
                if field_option != IndexRecordOption::Basic && postings_slice.len() > consumed {
                    uncompress_vint_unsorted(&postings_slice[consumed..], &mut self.freqs[..n])?;
                } else {
                    self.freqs[..n].fill(1);
                }
            }
            for i in 0..n {
                let tf = if want_freq { self.freqs[i] } else { 0 };
                visit(self.docs[i], tf, &mut pos_dec)?;
            }
            return Ok(());
        }

        // Full path (`doc_freq >= 128`): skip list + bitpacked 128-doc blocks + VInt tail.
        let mut cur = postings_slice;
        let skip_len = VInt::deserialize_u64(&mut cur)? as usize;
        if cur.len() < skip_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated postings skip table",
            ));
        }
        let (skip_data, mut body) = cur.split_at(skip_len);
        let full_blocks = (doc_freq as usize) / COMPRESSION_BLOCK_SIZE;
        let tail_docs = (doc_freq as usize) % COMPRESSION_BLOCK_SIZE;

        // Matches `BlockSegmentPostings::open`: JSON numerical/bool terms store no frequencies
        // even when the JSON field itself is configured with freqs/positions.
        let stored_option =
            if field_option != IndexRecordOption::Basic && skip_data.len() < 8 * full_blocks {
                IndexRecordOption::Basic
            } else {
                field_option
            };
        let skip_stride = match stored_option {
            IndexRecordOption::Basic => 5usize,
            IndexRecordOption::WithFreqs => 8usize,
            IndexRecordOption::WithFreqsAndPositions => 12usize,
        };
        if skip_data.len() < skip_stride * full_blocks {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated postings skip entries",
            ));
        }

        let mut prev_last_doc = 0u32;
        for blk in 0..full_blocks {
            let entry = &skip_data[blk * skip_stride..(blk + 1) * skip_stride];
            let last_doc = u32::from_le_bytes(entry[0..4].try_into().unwrap());
            let raw_bw = entry[4];
            let doc_num_bits = raw_bw & 0x1f;
            let strict_delta = ((raw_bw >> 6) & 1) != 0;
            let doc_bytes = (doc_num_bits as usize) * (COMPRESSION_BLOCK_SIZE / 8);
            if body.len() < doc_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated bitpacked docs block",
                ));
            }
            if strict_delta {
                let offset = NonZeroU32::new(prev_last_doc).map(NonZeroU32::get);
                self.bitpacker.decompress_strictly_sorted(
                    offset,
                    body,
                    &mut self.docs,
                    doc_num_bits,
                );
            } else {
                self.bitpacker
                    .decompress_sorted(prev_last_doc, body, &mut self.docs, doc_num_bits);
            }
            body = &body[doc_bytes..];

            if stored_option != IndexRecordOption::Basic {
                let tf_num_bits = entry[5];
                let tf_bytes = (tf_num_bits as usize) * (COMPRESSION_BLOCK_SIZE / 8);
                if body.len() < tf_bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated bitpacked freqs block",
                    ));
                }
                if want_freq {
                    self.bitpacker
                        .decompress(body, &mut self.freqs, tf_num_bits);
                    if strict_delta {
                        for f in &mut self.freqs {
                            *f += 1;
                        }
                    }
                }
                body = &body[tf_bytes..];
            } else if want_freq {
                self.freqs.fill(1);
            }

            for i in 0..COMPRESSION_BLOCK_SIZE {
                let tf = if want_freq { self.freqs[i] } else { 0 };
                visit(self.docs[i], tf, &mut pos_dec)?;
            }
            prev_last_doc = last_doc;
        }

        if tail_docs > 0 {
            let consumed =
                uncompress_vint_sorted(body, &mut self.docs[..tail_docs], prev_last_doc)?;
            if want_freq {
                if stored_option != IndexRecordOption::Basic && body.len() > consumed {
                    uncompress_vint_unsorted(&body[consumed..], &mut self.freqs[..tail_docs])?;
                } else {
                    self.freqs[..tail_docs].fill(1);
                }
            }
            for i in 0..tail_docs {
                let tf = if want_freq { self.freqs[i] } else { 0 };
                visit(self.docs[i], tf, &mut pos_dec)?;
            }
        }
        Ok(())
    }
}

/// Reads an sstable-style continue-bit VInt (`0x80` marks CONTINUE, matching `tantivy_sstable::vint`).
#[inline(always)]
fn read_sstable_vint(buf: &[u8], offset: &mut usize) -> io::Result<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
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
    Err(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "truncated sstable vint",
    ))
}

/// Streaming reader for Tantivy's `.term` (`Dictionary<TermSSTable>`) that reuses a caller-supplied
/// `zstd::bulk::Decompressor` across all 4 KB blocks instead of allocating `ZSTD_DCtx` per block.
pub(super) struct FastTermSSTableReader {
    raw: OwnedBytes,
    raw_pos: usize,
    block_buf: Vec<u8>,
    buf_is_raw: bool,
    buf_start: usize,
    buf_end: usize,
    buf_offset: usize,
    term_infos: Vec<TermInfo>,
    val_idx: usize,
    key: Vec<u8>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    past_lower: bool,
    exhausted: bool,
}

impl FastTermSSTableReader {
    pub(super) fn open_all(terms: &TermDictionary) -> io::Result<Self> {
        let raw = if terms.num_terms() == 0 {
            OwnedBytes::empty()
        } else {
            let slice = terms.file_slice_for_range((Bound::Unbounded, Bound::Unbounded), None);
            if slice.is_empty() {
                OwnedBytes::empty()
            } else {
                slice.read_bytes()?
            }
        };
        Ok(Self {
            raw,
            raw_pos: 0,
            block_buf: Vec::new(),
            buf_is_raw: true,
            buf_start: 0,
            buf_end: 0,
            buf_offset: 0,
            term_infos: Vec::new(),
            val_idx: 0,
            key: Vec::with_capacity(64),
            lower: None,
            upper: None,
            past_lower: true,
            exhausted: terms.num_terms() == 0,
        })
    }

    /// Streams terms in `(lower, upper]` (matching `TermWindow` bounds).
    pub(super) fn open_range(
        terms: &TermDictionary,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> io::Result<Self> {
        if terms.num_terms() == 0 {
            return Self::open_all(terms);
        }
        let start = match lower {
            Some(l) => Bound::Excluded(l),
            None => Bound::Unbounded,
        };
        let end = match upper {
            Some(u) => Bound::Included(u),
            None => Bound::Unbounded,
        };
        let slice = terms.file_slice_for_range((start, end), None);
        let raw = if slice.is_empty() {
            OwnedBytes::empty()
        } else {
            slice.read_bytes()?
        };
        let empty = raw.is_empty();
        Ok(Self {
            raw,
            raw_pos: 0,
            block_buf: Vec::new(),
            buf_is_raw: true,
            buf_start: 0,
            buf_end: 0,
            buf_offset: 0,
            term_infos: Vec::new(),
            val_idx: 0,
            key: Vec::with_capacity(64),
            lower: lower.map(|b| b.to_vec()),
            upper: upper.map(|b| b.to_vec()),
            past_lower: lower.is_none(),
            exhausted: empty,
        })
    }

    #[inline(always)]
    fn active_buf(&self) -> &[u8] {
        if self.buf_is_raw {
            &self.raw.as_slice()[self.buf_start..self.buf_end]
        } else {
            &self.block_buf[self.buf_start..self.buf_end]
        }
    }

    fn read_next_block(
        &mut self,
        decompressor: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<bool> {
        let raw = self.raw.as_slice();
        let rem = raw.len().saturating_sub(self.raw_pos);
        if rem == 0 {
            return Ok(false);
        }
        if rem < 4 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to read term sstable block_len",
            ));
        }
        let block_len =
            u32::from_le_bytes(raw[self.raw_pos..self.raw_pos + 4].try_into().unwrap()) as usize;
        self.raw_pos += 4;
        if block_len <= 1 {
            return Ok(false);
        }
        if self.raw_pos >= raw.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to read term sstable compress flag",
            ));
        }
        let compress = raw[self.raw_pos];
        self.raw_pos += 1;
        let payload_len = block_len - 1;
        if raw.len() - self.raw_pos < payload_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to read term sstable block content",
            ));
        }
        if compress == 1 {
            let compressed = &raw[self.raw_pos..self.raw_pos + payload_len];
            self.raw_pos += payload_len;
            let required = zstd::bulk::Decompressor::upper_bound(compressed).unwrap_or(1024 * 1024);
            self.block_buf.clear();
            self.block_buf.reserve(required);
            decompressor.decompress_to_buffer(compressed, &mut self.block_buf)?;
            self.buf_is_raw = false;
            self.buf_start = 0;
            self.buf_end = self.block_buf.len();
        } else {
            self.buf_is_raw = true;
            self.buf_start = self.raw_pos;
            self.buf_end = self.raw_pos + payload_len;
            self.raw_pos += payload_len;
        }

        // Decode `TermInfoValueReader` header at start of block.
        let consumed = {
            let mut data = if self.buf_is_raw {
                &self.raw.as_slice()[self.buf_start..self.buf_end]
            } else {
                &self.block_buf[self.buf_start..self.buf_end]
            };
            let len_before = data.len();
            self.term_infos.clear();
            let num_els = VInt::deserialize_u64(&mut data)?;
            if num_els > 0 {
                self.term_infos.reserve(num_els as usize);
                let mut postings_start = VInt::deserialize_u64(&mut data)? as usize;
                let mut positions_start = VInt::deserialize_u64(&mut data)? as usize;
                for _ in 0..num_els {
                    let doc_freq = VInt::deserialize_u64(&mut data)? as u32;
                    let postings_len = VInt::deserialize_u64(&mut data)? as usize;
                    let positions_len = VInt::deserialize_u64(&mut data)? as usize;
                    let postings_end = postings_start + postings_len;
                    let positions_end = positions_start + positions_len;
                    self.term_infos.push(TermInfo {
                        doc_freq,
                        postings_range: postings_start..postings_end,
                        positions_range: positions_start..positions_end,
                    });
                    postings_start = postings_end;
                    positions_start = positions_end;
                }
            }
            len_before - data.len()
        };
        self.buf_offset = consumed;
        self.val_idx = 0;
        Ok(true)
    }

    #[inline]
    fn advance_raw(&mut self, decompressor: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        if self.exhausted {
            return Ok(false);
        }
        loop {
            if self.buf_offset >= self.buf_end - self.buf_start {
                if !self.read_next_block(decompressor)? {
                    self.exhausted = true;
                    return Ok(false);
                }
                if self.buf_offset >= self.buf_end - self.buf_start {
                    continue;
                }
            }
            let (keep, add, suffix_start, suffix_end) = {
                let buf = self.active_buf();
                let mut off = self.buf_offset;
                let b = buf[off];
                off += 1;
                let (keep, add) = if b == SSTABLE_VINT_MODE {
                    let keep = read_sstable_vint(buf, &mut off)? as usize;
                    let add = read_sstable_vint(buf, &mut off)? as usize;
                    (keep, add)
                } else {
                    ((b & 0x0f) as usize, (b >> 4) as usize)
                };
                let suffix_end = off + add;
                if suffix_end > buf.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated term sstable delta key",
                    ));
                }
                (keep, add, off, suffix_end)
            };
            self.key.truncate(keep);
            if self.buf_is_raw {
                self.key.extend_from_slice(
                    &self.raw.as_slice()
                        [self.buf_start + suffix_start..self.buf_start + suffix_end],
                );
            } else {
                self.key.extend_from_slice(
                    &self.block_buf[self.buf_start + suffix_start..self.buf_start + suffix_end],
                );
            }
            debug_assert_eq!(self.key.len(), keep + add);
            self.buf_offset = suffix_end;
            self.val_idx += 1;
            return Ok(true);
        }
    }

    #[inline]
    pub(super) fn advance(
        &mut self,
        decompressor: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<bool> {
        while self.advance_raw(decompressor)? {
            if !self.past_lower {
                if let Some(lower) = &self.lower
                    && self.key.as_slice() <= lower.as_slice()
                {
                    continue;
                }
                self.past_lower = true;
            }
            if let Some(upper) = &self.upper
                && self.key.as_slice() > upper.as_slice()
            {
                self.exhausted = true;
                return Ok(false);
            }
            return Ok(true);
        }
        Ok(false)
    }

    #[inline(always)]
    pub(super) fn key(&self) -> &[u8] {
        &self.key
    }

    #[inline(always)]
    pub(super) fn value(&self) -> &TermInfo {
        &self.term_infos[self.val_idx - 1]
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tantivy::Directory;
    use tantivy::DocSet;
    use tantivy::Index;
    use tantivy::TERMINATED;
    use tantivy::directory::RamDirectory;
    use tantivy::postings::Postings;
    use tantivy::schema::IndexRecordOption;
    use tantivy::schema::JsonObjectOptions;
    use tantivy::schema::OwnedValue;
    use tantivy::schema::Schema;
    use tantivy::schema::TantivyDocument;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::schema::TextOptions;

    use super::*;
    use crate::inverted_index::merge::source::json_term_record_option;

    #[test]
    fn test_fast_term_sstable_reader_matches_tantivy_full_and_ranges() {
        let mut builder = Schema::builder();
        let text_opts = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqsAndPositions),
        );
        let body = builder.add_text_field("body", text_opts);
        let schema = builder.build();
        let index = Index::create(RamDirectory::default(), schema, Default::default()).unwrap();
        let mut writer = index.writer_with_num_threads(1, 32 * 1024 * 1024).unwrap();
        for doc_id in 0..400u32 {
            let mut doc = TantivyDocument::default();
            doc.add_text(
                body,
                format!("common sharedword tok{doc_id:04} prefixlongtokenforzstdblock{doc_id:04}"),
            );
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let inv = searcher.segment_reader(0).inverted_index(body).unwrap();
        let terms = inv.terms();

        // Full scan parity
        let mut expected = Vec::new();
        let mut s = terms.stream().unwrap();
        while s.advance() {
            expected.push((s.key().to_vec(), s.value().clone()));
        }
        assert!(expected.len() > 600);

        let mut decomp = zstd::bulk::Decompressor::new().unwrap();
        let mut fast = FastTermSSTableReader::open_all(terms).unwrap();
        let mut actual = Vec::new();
        while fast.advance(&mut decomp).unwrap() {
            actual.push((fast.key().to_vec(), fast.value().clone()));
        }
        assert_eq!(actual, expected);

        // Range scan parity across multiple sub-ranges
        for (lo, hi) in [
            (None, Some(b"prefixlongtokenforzstdblock0150".as_slice())),
            (
                Some(b"prefixlongtokenforzstdblock0150".as_slice()),
                Some(b"tok0250".as_slice()),
            ),
            (Some(b"tok0250".as_slice()), None),
            (Some(b"zzzz".as_slice()), None),
        ] {
            let mut rb = terms.range();
            if let Some(l) = lo {
                rb = rb.gt(l);
            }
            if let Some(u) = hi {
                rb = rb.le(u);
            }
            let mut ts = rb.into_stream().unwrap();
            let mut exp_r = Vec::new();
            while ts.advance() {
                exp_r.push((ts.key().to_vec(), ts.value().clone()));
            }
            let mut fr = FastTermSSTableReader::open_range(terms, lo, hi).unwrap();
            let mut act_r = Vec::new();
            while fr.advance(&mut decomp).unwrap() {
                act_r.push((fr.key().to_vec(), fr.value().clone()));
            }
            assert_eq!(act_r, exp_r);
        }
    }

    #[test]
    fn test_direct_postings_decoder_matches_tantivy_across_all_df_and_json_types() {
        let mut builder = Schema::builder();
        let text_opts = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqsAndPositions),
        );
        let json_opts = JsonObjectOptions::default()
            .set_indexing_options(text_opts.get_indexing_options().unwrap().clone());
        let attrs = builder.add_json_field("attrs", json_opts);
        let schema = builder.build();
        let index = Index::create(RamDirectory::default(), schema, Default::default()).unwrap();
        let mut writer = index.writer_with_num_threads(1, 32 * 1024 * 1024).unwrap();
        // 350 docs -> exercises doc_freq = 1, 50, 128, 350 (multi-block bitpacked + VInt tail),
        // multi-block bitpacked positions (> 128 positions), and JSON numeric/bool terms without
        // freqs or positions.
        for i in 0..350u32 {
            let mut doc = TantivyDocument::default();
            let json_val: BTreeMap<String, OwnedValue> = serde_json::from_str(&format!(
                r#"{{"unique":"u{i}","common":"alpha beta alpha gamma alpha","half":"{}","num":{},"flag":{}}}"#,
                if i % 2 == 0 { "even_tok even_tok" } else { "odd_tok" },
                i % 3,
                i % 2 == 0
            ))
            .unwrap();
            doc.add_object(attrs, json_val);
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let seg = searcher.segment_reader(0);
        let inv = seg.inverted_index(attrs).unwrap();

        // Read the raw `.idx` (skipping the 8-byte `total_num_tokens` prefix) and `.pos` files.
        let meta = index.searchable_segment_metas().unwrap().remove(0);
        let idx_file = index
            .directory()
            .open_read(&meta.relative_path(tantivy::index::SegmentComponent::Postings))
            .unwrap();
        let pos_file = index
            .directory()
            .open_read(&meta.relative_path(tantivy::index::SegmentComponent::Positions))
            .unwrap();
        let idx_comp = tantivy::directory::CompositeFile::open(&idx_file).unwrap();
        let pos_comp = tantivy::directory::CompositeFile::open(&pos_file).unwrap();
        let field_idx_all = idx_comp.open_read(attrs).unwrap().read_bytes().unwrap();
        let field_idx = &field_idx_all.as_slice()[8..];
        let field_pos_all = pos_comp.open_read(attrs).unwrap().read_bytes().unwrap();
        let field_pos = field_pos_all.as_slice();

        let field_option = IndexRecordOption::WithFreqsAndPositions;
        let mut decoder = DirectPostingsDecoder::new();
        let mut stream = inv.terms().stream().unwrap();
        let mut checked = 0usize;
        while stream.advance() {
            let key = stream.key();
            let ti = stream.value().clone();
            let opt = json_term_record_option(field_option, key);
            let want_freq = opt.has_freq();
            let want_pos = opt.has_positions();

            // Reference decode via Tantivy's `read_postings_from_terminfo`
            let mut ref_docs = Vec::new();
            let mut cursor = inv.read_postings_from_terminfo(&ti, field_option).unwrap();
            let mut pos_tmp = Vec::new();
            while cursor.doc() != TERMINATED {
                let tf = if want_freq { cursor.term_freq() } else { 0 };
                let mut deltas = Vec::new();
                if want_pos {
                    pos_tmp.clear();
                    cursor.positions(&mut pos_tmp);
                    let mut last = 0u32;
                    for &p in &pos_tmp {
                        deltas.push(p - last);
                        last = p;
                    }
                }
                ref_docs.push((cursor.doc(), tf, deltas));
                cursor.advance();
            }

            // Direct zero-Arc decode
            let mut got_docs = Vec::new();
            decoder
                .decode_each(
                    &field_idx[ti.postings_range.clone()],
                    &field_pos[ti.positions_range.clone()],
                    ti.doc_freq,
                    field_option,
                    want_freq,
                    want_pos,
                    |doc_id, tf, pos_dec| {
                        let mut deltas = Vec::new();
                        if want_pos {
                            pos_dec.append_next(tf as usize, &mut deltas)?;
                        }
                        got_docs.push((doc_id, tf, deltas));
                        Ok(())
                    },
                )
                .unwrap();

            assert_eq!(
                got_docs,
                ref_docs,
                "mismatch on term {:?}",
                String::from_utf8_lossy(key)
            );
            checked += 1;
        }
        assert!(checked > 350);
    }
}
