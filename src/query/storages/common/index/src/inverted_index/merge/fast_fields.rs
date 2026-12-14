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

//! Single-pass, multi-output, column-parallel fast-field merge.
//!
//! Tantivy's built-in `merge_columnar` merges one output at a time: for `O` outputs and `S`
//! sources, every string/bytes column's zstd-compressed `VoidSSTable` dictionary is decompressed
//! and k-way merged `O` times (discarding `(O-1)/O` of the terms each time), and `tantivy-sstable`
//! allocates a fresh zstd `DCtx`/`CCtx` (including `ZSTD_cpuid`) on every 4 KB block.
//!
//! This module fixes both architectural bottlenecks while producing byte-identical `.fast` files:
//! 1. Each column across all `S` sources is merged **once** for all `O` outputs simultaneously,
//!    parallelized at column granularity across worker threads.
//! 2. Source `VoidSSTable` dictionaries are read with a single reused `zstd::bulk::Decompressor`
//!    per thread, merged with a Loser Tree + 8-byte prefix cache, and output `VoidSSTable`
//!    dictionaries are written with a single reused `zstd::bulk::Compressor` per thread.

use std::collections::BTreeMap;
use std::io;
use std::net::Ipv6Addr;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::MemorySnapshot;
use tantivy::Directory;
use tantivy::HasLen;
use tantivy::columnar::BytesColumn;
use tantivy::columnar::Column;
use tantivy::columnar::ColumnIndex;
use tantivy::columnar::ColumnType;
use tantivy::columnar::ColumnarReader;
use tantivy::columnar::ColumnarWriter;
use tantivy::columnar::DynamicColumn;
use tantivy::columnar::DynamicColumnHandle;
use tantivy::columnar::NumericalType;
use tantivy::columnar::NumericalValue;
use tantivy::columnar::RowAddr;
use tantivy::columnar::column_index::SerializableColumnIndex;
use tantivy::columnar::column_index::SerializableOptionalIndex;
use tantivy::columnar::column_index::serialize_column_index;
use tantivy::columnar::column_values::CodecType;
use tantivy::columnar::column_values::serialize_column_values_u128;
use tantivy::columnar::column_values::serialize_u64_based_column_values;
use tantivy::directory::OwnedBytes;
use tantivy::index::SegmentComponent;
use tantivy_sstable::Dictionary;
use tantivy_sstable::RangeSSTable;
use tantivy_sstable::SSTableIndexBuilder;

use super::invalid;
use super::output::MergedFastFields;
use super::source::MergeSourceReader;
use crate::RowMapping;

/// Must match `tantivy_sstable::delta::BLOCK_LEN`.
const SSTABLE_BLOCK_LEN: usize = 4_000;
/// Must match `tantivy_sstable::delta::VINT_MODE`.
const SSTABLE_VINT_MODE: u8 = 1u8;
/// Must match `tantivy_sstable::delta::FOUR_BIT_LIMITS`.
const SSTABLE_FOUR_BIT_LIMITS: usize = 1 << 4;
/// Must match `tantivy_sstable::SSTABLE_VERSION`.
const SSTABLE_VERSION: u32 = 3;
/// Must match `tantivy_sstable` zstd compression threshold.
const SSTABLE_ZSTD_THRESHOLD: usize = 2048;
/// Must match `tantivy_columnar::format_version::{CURRENT_VERSION, MAGIC_BYTES}`.
const COLUMNAR_FOOTER: [u8; 8] = [2, 0, 0, 0, 2, 113, 119, 66];

/// Column type categories matching `tantivy_columnar::columnar::merge::ColumnTypeCategory`.
/// Variant order must match `ColumnType::to_code()` ordering so `BTreeMap` iteration yields
/// columns in exact `RangeSSTable` key order.
#[derive(Copy, Clone, Eq, PartialOrd, Ord, PartialEq, Hash, Debug)]
enum ColumnTypeCategory {
    Numerical,
    Bytes,
    Str,
    Bool,
    IpAddr,
    DateTime,
}

impl From<ColumnType> for ColumnTypeCategory {
    fn from(column_type: ColumnType) -> Self {
        match column_type {
            ColumnType::I64 | ColumnType::U64 | ColumnType::F64 => Self::Numerical,
            ColumnType::Bytes => Self::Bytes,
            ColumnType::Str => Self::Str,
            ColumnType::Bool => Self::Bool,
            ColumnType::IpAddr => Self::IpAddr,
            ColumnType::DateTime => Self::DateTime,
        }
    }
}

/// Fast-path `u64` big-endian prefix of a byte slice for 1-instruction key comparison.
#[inline(always)]
fn key_prefix_u64(key: &[u8]) -> u64 {
    if key.len() >= 8 {
        u64::from_be_bytes(key[..8].try_into().unwrap())
    } else {
        let mut buf = [0u8; 8];
        buf[..key.len()].copy_from_slice(key);
        u64::from_be_bytes(buf)
    }
}

#[inline(always)]
fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
    let mut i = 0;
    let len = left.len().min(right.len());
    while i + 8 <= len {
        let a = u64::from_ne_bytes(left[i..i + 8].try_into().unwrap());
        let b = u64::from_ne_bytes(right[i..i + 8].try_into().unwrap());
        let diff = a ^ b;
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

/// Exact equivalent of `tantivy_sstable::sstable_index_v3::find_shorter_str_in_between`.
fn find_shorter_str_in_between(left: &mut Vec<u8>, right: &[u8]) {
    debug_assert!(&left[..] < right);
    let common_len = common_prefix_len(left, right);
    if left.len() == common_len {
        return;
    }
    for pos in (common_len + 1)..left.len() {
        if left[pos] != u8::MAX {
            left[pos] += 1;
            left.truncate(pos + 1);
            return;
        }
    }
}

#[inline(always)]
fn write_vint(mut val: u64, out: &mut Vec<u8>) {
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
fn read_vint(buf: &[u8], offset: &mut usize) -> io::Result<u64> {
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

/// Streaming reader for `tantivy_sstable::VoidSSTable` that reuses a caller-supplied
/// `zstd::bulk::Decompressor` instead of allocating a fresh `ZSTD_DCtx` per 4 KB block.
struct FastVoidSSTableReader {
    source_ord: usize,
    raw: OwnedBytes,
    raw_pos: usize,
    /// Decompressed block buffer (used when `buf_is_raw == false`).
    block_buf: Vec<u8>,
    buf_is_raw: bool,
    buf_start: usize,
    buf_end: usize,
    buf_offset: usize,
    key: Vec<u8>,
    prefix: u64,
    next_ord: u64,
    exhausted: bool,
}

impl FastVoidSSTableReader {
    fn open(source_ord: usize, col: &BytesColumn) -> io::Result<Self> {
        let raw = if col.num_terms() == 0 {
            OwnedBytes::empty()
        } else {
            col.dictionary().sstable_slice.read_bytes()?
        };
        Ok(Self {
            source_ord,
            raw,
            raw_pos: 0,
            block_buf: Vec::new(),
            buf_is_raw: true,
            buf_start: 0,
            buf_end: 0,
            buf_offset: 0,
            key: Vec::with_capacity(64),
            prefix: 0,
            next_ord: 0,
            exhausted: col.num_terms() == 0,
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
                "failed to read sstable block_len",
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
                "failed to read sstable compress flag",
            ));
        }
        let compress = raw[self.raw_pos];
        self.raw_pos += 1;
        let payload_len = block_len - 1;
        if raw.len() - self.raw_pos < payload_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to read sstable block content",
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
            self.buf_offset = 0;
        } else {
            self.buf_is_raw = true;
            self.buf_start = self.raw_pos;
            self.buf_end = self.raw_pos + payload_len;
            self.buf_offset = 0;
            self.raw_pos += payload_len;
        }
        Ok(true)
    }

    #[inline]
    fn advance(&mut self, decompressor: &mut zstd::bulk::Decompressor<'_>) -> io::Result<bool> {
        if self.exhausted {
            return Ok(false);
        }
        if self.buf_offset >= self.buf_end - self.buf_start {
            if !self.read_next_block(decompressor)? {
                self.exhausted = true;
                return Ok(false);
            }
        }
        let (keep, add, suffix_start, suffix_end) = {
            let buf = self.active_buf();
            let mut off = self.buf_offset;
            if off >= buf.len() {
                self.exhausted = true;
                return Ok(false);
            }
            let b = buf[off];
            off += 1;
            let (keep, add) = if b == SSTABLE_VINT_MODE {
                let keep = read_vint(buf, &mut off)? as usize;
                let add = read_vint(buf, &mut off)? as usize;
                (keep, add)
            } else {
                ((b & 0x0f) as usize, (b >> 4) as usize)
            };
            let suffix_end = off + add;
            if suffix_end > buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated sstable delta key",
                ));
            }
            (keep, add, off, suffix_end)
        };
        let new_len = keep + add;
        self.key.truncate(keep);
        if self.buf_is_raw {
            self.key.extend_from_slice(
                &self.raw.as_slice()[self.buf_start + suffix_start..self.buf_start + suffix_end],
            );
        } else {
            self.key.extend_from_slice(
                &self.block_buf[self.buf_start + suffix_start..self.buf_start + suffix_end],
            );
        }
        debug_assert_eq!(self.key.len(), new_len);
        self.buf_offset = suffix_end;
        self.prefix = key_prefix_u64(&self.key);
        self.next_ord += 1;
        Ok(true)
    }

    #[inline(always)]
    fn key(&self) -> &[u8] {
        &self.key
    }

    #[inline(always)]
    fn term_ord(&self) -> u64 {
        self.next_ord - 1
    }
}

/// Byte-identical writer for `tantivy_sstable::VoidSSTable` that reuses a caller-supplied
/// `zstd::bulk::Compressor` instead of allocating a fresh `ZSTD_CCtx` per 4 KB block.
struct FastVoidSSTableWriter {
    out: Vec<u8>,
    block: Vec<u8>,
    previous_key: Vec<u8>,
    num_terms: u64,
    first_ordinal_of_the_block: u64,
    pending_block: Option<(Vec<u8>, Range<usize>, u64)>,
    index_builder: SSTableIndexBuilder,
}

impl FastVoidSSTableWriter {
    fn new() -> Self {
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
    fn num_terms(&self) -> u32 {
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
        let start_offset = self.out.len();
        let raw_len = self.block.len();
        if raw_len > SSTABLE_ZSTD_THRESHOLD {
            let max_len = zstd::zstd_safe::compress_bound(raw_len);
            compressed_buf.clear();
            compressed_buf.reserve(max_len);
            compressor.compress_to_buffer(&self.block, compressed_buf)?;
            if compressed_buf.len() < raw_len {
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
        } else {
            self.out
                .extend_from_slice(&(raw_len as u32 + 1).to_le_bytes());
            self.out.push(0u8);
            self.out.extend_from_slice(&self.block);
        }
        let end_offset = self.out.len();
        self.block.clear();
        if let Some((prev_key, prev_range, prev_ord)) = self.pending_block.replace((
            self.previous_key.clone(),
            start_offset..end_offset,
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
    fn insert(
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
        let keep_len = common_prefix_len(&self.previous_key, key);
        let add_len = key.len() - keep_len;
        if keep_len < SSTABLE_FOUR_BIT_LIMITS && add_len < SSTABLE_FOUR_BIT_LIMITS {
            self.block.push((keep_len | (add_len << 4)) as u8);
        } else {
            self.block.push(SSTABLE_VINT_MODE);
            write_vint(keep_len as u64, &mut self.block);
            write_vint(add_len as u64, &mut self.block);
        }
        self.block.extend_from_slice(&key[keep_len..]);
        self.previous_key.truncate(keep_len);
        self.previous_key.extend_from_slice(&key[keep_len..]);
        self.num_terms += 1;
        if self.block.len() > SSTABLE_BLOCK_LEN {
            self.flush_block(compressor, compressed_buf)?;
        }
        Ok(())
    }

    fn finish(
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

/// Loser tree merging active `FastVoidSSTableReader`s in strictly increasing `(key, source_ord)`
/// order, with an 8-byte inline prefix cache.
struct DictLoserTree {
    readers: Vec<FastVoidSSTableReader>,
    /// Power-of-two padded leaf count.
    k: usize,
    /// `tree[0]` holds the overall winner leaf index; `tree[1..k]` hold internal losers.
    tree: Vec<usize>,
}

const SENTINEL_LEAF: usize = usize::MAX;

impl DictLoserTree {
    fn build(
        mut readers: Vec<FastVoidSSTableReader>,
        decompressor: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<Self> {
        let mut active = Vec::with_capacity(readers.len());
        for mut r in readers.drain(..) {
            if r.advance(decompressor)? {
                active.push(r);
            }
        }
        let n = active.len();
        let k = n.max(1).next_power_of_two();
        let mut lt = Self {
            readers: active,
            k,
            tree: vec![SENTINEL_LEAF; k],
        };
        if n == 0 {
            return Ok(lt);
        }
        if n == 1 {
            lt.tree[0] = 0;
            return Ok(lt);
        }
        // Build bottom-up tournament from `k` leaves.
        let mut winners = vec![SENTINEL_LEAF; 2 * k];
        for (i, w) in winners[k..k + n].iter_mut().enumerate() {
            *w = i;
        }
        for node in (1..k).rev() {
            let left = winners[2 * node];
            let right = winners[2 * node + 1];
            let (win, lose) = lt.compete(left, right);
            winners[node] = win;
            lt.tree[node] = lose;
        }
        lt.tree[0] = winners[1];
        Ok(lt)
    }

    #[inline(always)]
    fn less(&self, a: usize, b: usize) -> bool {
        if a == SENTINEL_LEAF {
            return false;
        }
        if b == SENTINEL_LEAF {
            return true;
        }
        let ra = &self.readers[a];
        let rb = &self.readers[b];
        if ra.exhausted {
            return false;
        }
        if rb.exhausted {
            return true;
        }
        match ra.prefix.cmp(&rb.prefix) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Greater => false,
            std::cmp::Ordering::Equal => match ra.key.cmp(&rb.key) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => ra.source_ord < rb.source_ord,
            },
        }
    }

    #[inline(always)]
    fn compete(&self, a: usize, b: usize) -> (usize, usize) {
        if self.less(a, b) { (a, b) } else { (b, a) }
    }

    #[inline]
    fn replay(&mut self, leaf: usize) {
        if self.k == 1 {
            if self.readers.get(leaf).is_none_or(|r| r.exhausted) {
                self.tree[0] = SENTINEL_LEAF;
            }
            return;
        }
        let mut winner = if self.readers[leaf].exhausted {
            SENTINEL_LEAF
        } else {
            leaf
        };
        let mut node = (self.k + leaf) >> 1;
        while node > 0 {
            let challenger = self.tree[node];
            if !self.less(winner, challenger) {
                self.tree[node] = winner;
                winner = challenger;
            }
            node >>= 1;
        }
        self.tree[0] = winner;
    }

    /// Advances to the next distinct key across all sources, filling `current_key` and
    /// `matching` with `(source_ord, old_term_ord)` for every source containing that key.
    fn next_term(
        &mut self,
        current_key: &mut Vec<u8>,
        matching: &mut Vec<(usize, u32)>,
        decompressor: &mut zstd::bulk::Decompressor<'_>,
    ) -> io::Result<bool> {
        let first = self.tree[0];
        if first == SENTINEL_LEAF {
            return Ok(false);
        }
        matching.clear();
        let r0 = &mut self.readers[first];
        let cur_prefix = r0.prefix;
        current_key.clear();
        current_key.extend_from_slice(r0.key());
        matching.push((r0.source_ord, r0.term_ord() as u32));
        r0.advance(decompressor)?;
        self.replay(first);

        while self.tree[0] != SENTINEL_LEAF {
            let next = self.tree[0];
            let rn = &mut self.readers[next];
            if rn.prefix != cur_prefix || rn.key() != current_key.as_slice() {
                break;
            }
            matching.push((rn.source_ord, rn.term_ord() as u32));
            rn.advance(decompressor)?;
            self.replay(next);
        }
        Ok(true)
    }
}

/// Per-source routing table tracking which outputs reference each `old_term_ord`, paired with a
/// zero-HashMap CSR remap table `(old_term_ord, output) -> new_term_ord`.
///
/// - For `num_outputs <= 64` (`SingleWord`), each term uses one `u64` mask (8 bytes/term): terms
///   used by 1 output store `new_term_ord` inline in `single_or_offset[t]`, and multi-output terms
///   index `multi_ords` in 2 cycles via `(mask & ((1u64 << output) - 1)).count_ones()`.
/// - For `num_outputs > 64` (`Sparse`), stores a strictly sparse CSR `(offsets, outputs, new_ords)`
///   (or a single `full_output` slot when the whole source lands in one output) so memory stays
///   `O(num_terms + distinct_pairs)` instead of `O(num_terms * num_outputs)`.
enum SourceTermRouting {
    SingleWord {
        bits: Vec<u64>,
        single_or_offset: Vec<u32>,
        multi_ords: Vec<u32>,
    },
    Sparse {
        num_terms: usize,
        full_output: Option<u32>,
        pending_pairs: Vec<(u32, u32)>,
        offsets: Vec<u32>,
        outputs: Vec<u32>,
        new_ords: Vec<u32>,
    },
}

impl SourceTermRouting {
    fn new(num_terms: usize, num_outputs: usize) -> Self {
        if num_outputs <= 64 {
            Self::SingleWord {
                bits: vec![0u64; num_terms],
                single_or_offset: vec![0u32; num_terms],
                multi_ords: Vec::new(),
            }
        } else {
            Self::Sparse {
                num_terms,
                full_output: None,
                pending_pairs: Vec::new(),
                offsets: Vec::new(),
                outputs: Vec::new(),
                new_ords: Vec::new(),
            }
        }
    }

    #[inline(always)]
    fn mark(&mut self, term_ord: usize, output: usize) {
        match self {
            Self::SingleWord { bits, .. } => {
                bits[term_ord] |= 1u64 << output;
            }
            Self::Sparse { pending_pairs, .. } => {
                if pending_pairs.len() == pending_pairs.capacity() && pending_pairs.len() >= 131_072
                {
                    pending_pairs.sort_unstable();
                    pending_pairs.dedup();
                }
                pending_pairs.push((term_ord as u32, output as u32));
            }
        }
    }

    fn mark_all_terms(&mut self, num_terms: usize, output: usize) {
        match self {
            Self::SingleWord { bits, .. } => {
                let bit = 1u64 << output;
                for m in &mut bits[..num_terms] {
                    *m |= bit;
                }
            }
            Self::Sparse { full_output, .. } => {
                *full_output = Some(output as u32);
            }
        }
    }

    #[inline(always)]
    fn single_word_mask(&self, term_ord: usize) -> u64 {
        match self {
            Self::SingleWord { bits, .. } => bits[term_ord],
            Self::Sparse { .. } => {
                unreachable!("single_word_mask only used when num_outputs <= 64")
            }
        }
    }

    #[inline(always)]
    fn push_outputs(&self, term_ord: usize, out: &mut Vec<u32>) {
        match self {
            Self::SingleWord { .. } => {
                unreachable!("push_outputs only used when num_outputs > 64")
            }
            Self::Sparse {
                full_output,
                offsets,
                outputs,
                ..
            } => {
                if let Some(full) = *full_output {
                    out.push(full);
                } else {
                    let start = offsets[term_ord] as usize;
                    let end = offsets[term_ord + 1] as usize;
                    out.extend_from_slice(&outputs[start..end]);
                }
            }
        }
    }

    fn finalize_layout(&mut self) {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let num_terms = single_or_offset.len();
                let mut multi_total = 0usize;
                for t in 0..num_terms {
                    let m = bits[t];
                    if m & m.wrapping_sub(1) != 0 {
                        single_or_offset[t] = multi_total as u32;
                        multi_total += m.count_ones() as usize;
                    }
                }
                *multi_ords = vec![0u32; multi_total];
            }
            Self::Sparse {
                num_terms,
                full_output,
                pending_pairs,
                offsets,
                outputs,
                new_ords,
            } => {
                if full_output.is_some() {
                    *new_ords = vec![0u32; *num_terms];
                    return;
                }
                let mut pairs = std::mem::take(pending_pairs);
                pairs.sort_unstable();
                pairs.dedup();
                *offsets = vec![0u32; *num_terms + 1];
                for &(t, _) in &pairs {
                    offsets[t as usize + 1] += 1;
                }
                for t in 0..*num_terms {
                    offsets[t + 1] += offsets[t];
                }
                *outputs = pairs.into_iter().map(|(_, o)| o).collect();
                *new_ords = vec![0u32; outputs.len()];
            }
        }
    }

    #[inline(always)]
    fn try_set_new_ord(&mut self, term_ord: usize, output: usize, new_ord: u32) {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let m = bits[term_ord];
                if (m & (1u64 << output)) == 0 {
                    return;
                }
                if m & (m - 1) == 0 {
                    single_or_offset[term_ord] = new_ord;
                } else {
                    let off = single_or_offset[term_ord] as usize;
                    let rank = (m & ((1u64 << output) - 1)).count_ones() as usize;
                    multi_ords[off + rank] = new_ord;
                }
            }
            Self::Sparse {
                full_output,
                offsets,
                outputs,
                new_ords,
                ..
            } => {
                let out_u32 = output as u32;
                if let Some(full) = *full_output {
                    if full == out_u32 {
                        new_ords[term_ord] = new_ord;
                    }
                    return;
                }
                let start = offsets[term_ord] as usize;
                let end = offsets[term_ord + 1] as usize;
                let slice = &outputs[start..end];
                if slice.len() == 1 {
                    if slice[0] == out_u32 {
                        new_ords[start] = new_ord;
                    }
                } else if let Ok(pos) = slice.binary_search(&out_u32) {
                    new_ords[start + pos] = new_ord;
                }
            }
        }
    }

    #[inline(always)]
    fn get_new_ord(&self, term_ord: usize, output: usize) -> u64 {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let m = bits[term_ord];
                if m & (m - 1) == 0 {
                    u64::from(single_or_offset[term_ord])
                } else {
                    let off = single_or_offset[term_ord] as usize;
                    let rank = (m & ((1u64 << output) - 1)).count_ones() as usize;
                    u64::from(multi_ords[off + rank])
                }
            }
            Self::Sparse {
                full_output,
                offsets,
                outputs,
                new_ords,
                ..
            } => {
                if full_output.is_some() {
                    return u64::from(new_ords[term_ord]);
                }
                let start = offsets[term_ord] as usize;
                let end = offsets[term_ord + 1] as usize;
                let slice = &outputs[start..end];
                if slice.len() == 1 {
                    debug_assert_eq!(slice[0], output as u32);
                    u64::from(new_ords[start])
                } else {
                    let pos = slice
                        .binary_search(&(output as u32))
                        .expect("routed output present in sparse CSR");
                    u64::from(new_ords[start + pos])
                }
            }
        }
    }
}

/// Serializes a column index + u64-mappable values + 4-byte index length suffix, byte-identical
/// to `tantivy_columnar::column::serialize_column_mappable_to_u64`.
fn serialize_u64_column(
    num_rows: u32,
    non_null_rows: &[u32],
    start_offsets: &[u32],
    is_multivalued: bool,
    values: &[u64],
    out: &mut Vec<u8>,
) -> io::Result<()> {
    let idx_start = out.len();
    if is_multivalued {
        // Cardinality::Multivalued = 2u8, followed by optional_index, start_offsets, optional_len.
        out.push(2u8);
        let mut opt_buf = Vec::new();
        serialize_column_index(
            SerializableColumnIndex::Optional(SerializableOptionalIndex {
                non_null_row_ids: Box::new(non_null_rows),
                num_rows,
            }),
            &mut opt_buf,
        )?;
        // `serialize_column_index(Optional)` prefixes `1u8`; strip it for MultivaluedIndexV2.
        let opt_payload = &opt_buf[1..];
        let opt_len = opt_payload.len() as u32;
        out.extend_from_slice(opt_payload);
        serialize_u64_based_column_values(
            &start_offsets,
            &[CodecType::Bitpacked, CodecType::Linear],
            out,
        )?;
        out.extend_from_slice(&opt_len.to_le_bytes());
    } else if non_null_rows.len() == num_rows as usize {
        // Cardinality::Full = 0u8.
        out.push(0u8);
    } else {
        serialize_column_index(
            SerializableColumnIndex::Optional(SerializableOptionalIndex {
                non_null_row_ids: Box::new(non_null_rows),
                num_rows,
            }),
            out,
        )?;
    }
    let column_index_num_bytes = (out.len() - idx_start) as u32;
    serialize_u64_based_column_values(
        &values,
        &[CodecType::Bitpacked, CodecType::BlockwiseLinear],
        out,
    )?;
    out.extend_from_slice(&column_index_num_bytes.to_le_bytes());
    Ok(())
}

/// Serializes a column index + u128-mappable `Ipv6Addr` values + 4-byte index length suffix,
/// byte-identical to `tantivy_columnar::column::serialize_column_mappable_to_u128`.
fn serialize_ip_column(
    num_rows: u32,
    non_null_rows: &[u32],
    start_offsets: &[u32],
    is_multivalued: bool,
    values: &[Ipv6Addr],
    out: &mut Vec<u8>,
) -> io::Result<()> {
    let idx_start = out.len();
    if is_multivalued {
        out.push(2u8);
        let mut opt_buf = Vec::new();
        serialize_column_index(
            SerializableColumnIndex::Optional(SerializableOptionalIndex {
                non_null_row_ids: Box::new(non_null_rows),
                num_rows,
            }),
            &mut opt_buf,
        )?;
        let opt_payload = &opt_buf[1..];
        let opt_len = opt_payload.len() as u32;
        out.extend_from_slice(opt_payload);
        serialize_u64_based_column_values(
            &start_offsets,
            &[CodecType::Bitpacked, CodecType::Linear],
            out,
        )?;
        out.extend_from_slice(&opt_len.to_le_bytes());
    } else if non_null_rows.len() == num_rows as usize {
        out.push(0u8);
    } else {
        serialize_column_index(
            SerializableColumnIndex::Optional(SerializableOptionalIndex {
                non_null_row_ids: Box::new(non_null_rows),
                num_rows,
            }),
            out,
        )?;
    }
    let column_index_num_bytes = (out.len() - idx_start) as u32;
    serialize_column_values_u128(&values, out)?;
    out.extend_from_slice(&column_index_num_bytes.to_le_bytes());
    Ok(())
}

/// Exact replica of `tantivy_columnar::columnar::writer::CompatibleNumericalTypes`.
#[derive(Clone, Copy)]
struct CompatibleNumericalTypes {
    all_within_i64: bool,
    all_within_u64: bool,
}

impl Default for CompatibleNumericalTypes {
    fn default() -> Self {
        Self {
            all_within_i64: true,
            all_within_u64: true,
        }
    }
}

impl CompatibleNumericalTypes {
    fn accept(&mut self, value: NumericalValue) {
        match value {
            NumericalValue::I64(v) => {
                self.all_within_u64 &= v >= 0;
            }
            NumericalValue::U64(v) => {
                self.all_within_i64 &= v < i64::MAX as u64;
            }
            NumericalValue::F64(_) => {
                self.all_within_i64 = false;
                self.all_within_u64 = false;
            }
        }
    }

    fn to_numerical_type(self) -> NumericalType {
        if self.all_within_i64 {
            NumericalType::I64
        } else if self.all_within_u64 {
            NumericalType::U64
        } else {
            NumericalType::F64
        }
    }
}

fn min_max_numerical(col: &DynamicColumn) -> Option<(NumericalValue, NumericalValue)> {
    match col {
        DynamicColumn::I64(c) => Some((c.min_value().into(), c.max_value().into())),
        DynamicColumn::U64(c) => Some((c.min_value().into(), c.max_value().into())),
        DynamicColumn::F64(c) => Some((c.min_value().into(), c.max_value().into())),
        _ => None,
    }
}

fn dynamic_to_u64_monotonic(col: DynamicColumn) -> Option<Column<u64>> {
    match col {
        DynamicColumn::Bool(c) => Some(c.to_u64_monotonic()),
        DynamicColumn::I64(c) => Some(c.to_u64_monotonic()),
        DynamicColumn::U64(c) => Some(c.to_u64_monotonic()),
        DynamicColumn::F64(c) => Some(c.to_u64_monotonic()),
        DynamicColumn::DateTime(c) => Some(c.to_u64_monotonic()),
        DynamicColumn::IpAddr(_) | DynamicColumn::Bytes(_) | DynamicColumn::Str(_) => None,
    }
}

/// Reusable thread-local scratch buffers and zstd contexts for merging columns on one worker.
struct WorkerScratch {
    decompressor: zstd::bulk::Decompressor<'static>,
    compressor: zstd::bulk::Compressor<'static>,
    compressed_buf: Vec<u8>,
    current_key: Vec<u8>,
    matching: Vec<(usize, u32)>,
    u64_vals: Vec<u64>,
    ip_vals: Vec<Ipv6Addr>,
    non_null_rows: Vec<u32>,
    start_offsets: Vec<u32>,
}

impl WorkerScratch {
    fn new() -> io::Result<Self> {
        Ok(Self {
            decompressor: zstd::bulk::Decompressor::new()?,
            compressor: zstd::bulk::Compressor::new(3)?,
            compressed_buf: Vec::with_capacity(SSTABLE_BLOCK_LEN * 2),
            current_key: Vec::with_capacity(128),
            matching: Vec::with_capacity(64),
            u64_vals: Vec::new(),
            ip_vals: Vec::new(),
            non_null_rows: Vec::new(),
            start_offsets: Vec::new(),
        })
    }
}

struct ColumnGroup {
    name: String,
    category: ColumnTypeCategory,
    handles: Vec<Option<DynamicColumnHandle>>,
}

type EncodedColumn = (ColumnType, Vec<u8>);
type ColumnCell = Mutex<Option<EncodedColumn>>;

/// Merges one `Str` or `Bytes` column across ALL `O` outputs in a single pass over the source
/// dictionaries.
fn merge_dict_column_all_outputs(
    column_type: ColumnType,
    handles: &[Option<DynamicColumnHandle>],
    mapping: &RowMapping,
    origins: &[Vec<RowAddr>],
    scratch: &mut WorkerScratch,
) -> io::Result<Vec<Option<EncodedColumn>>> {
    let num_sources = handles.len();
    let num_outputs = origins.len();
    let mut results: Vec<Option<EncodedColumn>> = vec![None; num_outputs];

    // Open source BytesColumns (zero-copy FileSlice + header parse, no decompression).
    let mut cols: Vec<Option<BytesColumn>> = Vec::with_capacity(num_sources);
    for handle_opt in handles {
        let Some(handle) = handle_opt else {
            cols.push(None);
            continue;
        };
        let col = match handle.open()? {
            DynamicColumn::Str(s) => BytesColumn::from(s),
            DynamicColumn::Bytes(b) => b,
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("expected Str/Bytes column, got {:?}", other.column_type()),
                ));
            }
        };
        if col.ords().values.num_vals() == 0 {
            cols.push(None);
        } else {
            cols.push(Some(col));
        }
    }

    // Pass 1: route each source's live rows to determine (a) which outputs receive >= 1 value,
    // and (b) which outputs reference each `(source, old_term_ord)`.
    let mut output_active = vec![false; num_outputs];
    let mut routing: Vec<Option<SourceTermRouting>> = Vec::with_capacity(num_sources);
    let mut readers: Vec<FastVoidSSTableReader> = Vec::new();

    for (s, col_opt) in cols.iter().enumerate() {
        let Some(col) = col_opt else {
            routing.push(None);
            continue;
        };
        let num_terms = col.num_terms();
        let src_rows = mapping.source_rows(s);
        let mut route = SourceTermRouting::new(num_terms, num_outputs);
        let mut any_routed = false;

        // Fast path: if every row of source `s` lands in one single output `o`, keep every term
        // in `s`'s dictionary (matches `merge_columnar` with `alive_bitset = None`).
        let mut single_full_output = None;
        if src_rows > 0 {
            for o in 0..num_outputs {
                if mapping.fully_in(s, o) {
                    single_full_output = Some(o);
                    break;
                }
            }
        }
        if let Some(o) = single_full_output {
            route.mark_all_terms(num_terms, o);
            output_active[o] = true;
            any_routed = true;
        } else {
            let ords = col.ords();
            match &ords.index {
                ColumnIndex::Empty { .. } => {}
                ColumnIndex::Full => {
                    for row in 0..src_rows {
                        let out = mapping.destination(s, row).0 as usize;
                        let term_ord = ords.values.get_val(row) as usize;
                        route.mark(term_ord, out);
                        output_active[out] = true;
                        any_routed = true;
                    }
                }
                ColumnIndex::Optional(opt) => {
                    for (val_idx, row) in opt.iter_non_null_docs().enumerate() {
                        let out = mapping.destination(s, row).0 as usize;
                        let term_ord = ords.values.get_val(val_idx as u32) as usize;
                        route.mark(term_ord, out);
                        output_active[out] = true;
                        any_routed = true;
                    }
                }
                ColumnIndex::Multivalued(_) => {
                    for row in 0..src_rows {
                        let range = ords.index.value_row_ids(row);
                        if range.is_empty() {
                            continue;
                        }
                        let out = mapping.destination(s, row).0 as usize;
                        output_active[out] = true;
                        any_routed = true;
                        for val_idx in range {
                            let term_ord = ords.values.get_val(val_idx) as usize;
                            route.mark(term_ord, out);
                        }
                    }
                }
            }
        }

        if any_routed {
            route.finalize_layout();
            readers.push(FastVoidSSTableReader::open(s, col)?);
            routing.push(Some(route));
        } else {
            routing.push(None);
        }
    }

    if !output_active.iter().any(|&a| a) {
        return Ok(results);
    }

    // Pass 2: single-pass Loser-Tree dictionary merge across all active sources, writing each
    // active output's `VoidSSTable` with the shared reused zstd Compressor.
    let mut writers: Vec<Option<FastVoidSSTableWriter>> = output_active
        .iter()
        .map(|&active| active.then(FastVoidSSTableWriter::new))
        .collect();
    let mut active_outputs: Vec<u32> = Vec::new();

    let mut tree = DictLoserTree::build(readers, &mut scratch.decompressor)?;
    while tree.next_term(
        &mut scratch.current_key,
        &mut scratch.matching,
        &mut scratch.decompressor,
    )? {
        let key = scratch.current_key.as_slice();
        if num_outputs <= 64 {
            let mut combined_mask = 0u64;
            for &(s, old_ord) in &scratch.matching {
                if let Some(route) = routing[s].as_ref() {
                    combined_mask |= route.single_word_mask(old_ord as usize);
                }
            }
            while combined_mask != 0 {
                let out = combined_mask.trailing_zeros() as usize;
                combined_mask &= combined_mask - 1;
                let writer = writers[out].as_mut().expect("active output writer");
                let new_ord = writer.num_terms();
                writer.insert(key, &mut scratch.compressor, &mut scratch.compressed_buf)?;
                for &(s, old_ord) in &scratch.matching {
                    if let Some(route) = routing[s].as_mut() {
                        route.try_set_new_ord(old_ord as usize, out, new_ord);
                    }
                }
            }
        } else {
            active_outputs.clear();
            for &(s, old_ord) in &scratch.matching {
                if let Some(route) = routing[s].as_ref() {
                    route.push_outputs(old_ord as usize, &mut active_outputs);
                }
            }
            active_outputs.sort_unstable();
            active_outputs.dedup();
            for &out_u32 in &active_outputs {
                let out = out_u32 as usize;
                let writer = writers[out].as_mut().expect("active output writer");
                let new_ord = writer.num_terms();
                writer.insert(key, &mut scratch.compressor, &mut scratch.compressed_buf)?;
                for &(s, old_ord) in &scratch.matching {
                    if let Some(route) = routing[s].as_mut() {
                        route.try_set_new_ord(old_ord as usize, out, new_ord);
                    }
                }
            }
        }
    }

    // Pass 3: for each active output, finish its dictionary and serialize its remapped
    // `term_ord` column in one linear scan over `origins[o]`.
    for (o, writer_opt) in writers.into_iter().enumerate() {
        let Some(writer) = writer_opt else {
            continue;
        };
        let mut col_bytes = writer.finish(&mut scratch.compressor, &mut scratch.compressed_buf)?;
        let dictionary_num_bytes = col_bytes.len() as u32;

        let out_origins = &origins[o];
        let num_rows = out_origins.len() as u32;
        scratch.u64_vals.clear();
        scratch.non_null_rows.clear();
        scratch.start_offsets.clear();
        let mut is_multivalued = false;

        for (dest_row, addr) in out_origins.iter().enumerate() {
            let s = addr.segment_ord as usize;
            let Some(col) = cols[s].as_ref() else {
                continue;
            };
            let route = routing[s].as_ref().expect("active source routing");
            let val_range = col.ords().index.value_row_ids(addr.row_id);
            let count = val_range.len();
            if count == 0 {
                continue;
            }
            if count > 1 {
                if !is_multivalued {
                    // Backfill `start_offsets` for previous single-valued non-null rows.
                    scratch.start_offsets.clear();
                    scratch
                        .start_offsets
                        .reserve(scratch.non_null_rows.len() + 2);
                    for i in 0..scratch.non_null_rows.len() {
                        scratch.start_offsets.push(i as u32);
                    }
                    is_multivalued = true;
                }
                scratch.start_offsets.push(scratch.u64_vals.len() as u32);
            } else if is_multivalued {
                scratch.start_offsets.push(scratch.u64_vals.len() as u32);
            }
            scratch.non_null_rows.push(dest_row as u32);
            let values = &col.ords().values;
            for val_idx in val_range {
                let old_ord = values.get_val(val_idx) as usize;
                scratch.u64_vals.push(route.get_new_ord(old_ord, o));
            }
        }
        if is_multivalued {
            scratch.start_offsets.push(scratch.u64_vals.len() as u32);
        }

        debug_assert!(!scratch.u64_vals.is_empty());
        serialize_u64_column(
            num_rows,
            &scratch.non_null_rows,
            &scratch.start_offsets,
            is_multivalued,
            &scratch.u64_vals,
            &mut col_bytes,
        )?;
        col_bytes.extend_from_slice(&dictionary_num_bytes.to_le_bytes());
        results[o] = Some((column_type, col_bytes));
    }

    Ok(results)
}

/// Merges one non-dictionary (`Numerical`, `Bool`, `DateTime`, `IpAddr`) column across ALL `O`
/// outputs in a single pass.
fn merge_primitive_column_all_outputs(
    category: ColumnTypeCategory,
    handles: &[Option<DynamicColumnHandle>],
    origins: &[Vec<RowAddr>],
    scratch: &mut WorkerScratch,
) -> io::Result<Vec<Option<EncodedColumn>>> {
    let num_sources = handles.len();
    let num_outputs = origins.len();
    let mut results: Vec<Option<EncodedColumn>> = vec![None; num_outputs];

    let mut raw_cols: Vec<Option<DynamicColumn>> = Vec::with_capacity(num_sources);
    let mut first_type: Option<ColumnType> = None;
    let mut all_same_type = true;

    for handle_opt in handles {
        let Some(handle) = handle_opt else {
            raw_cols.push(None);
            continue;
        };
        let col = handle.open()?;
        if col.num_values() == 0 {
            raw_cols.push(None);
            continue;
        }
        let ct = col.column_type();
        match first_type {
            None => first_type = Some(ct),
            Some(ft) if ft != ct => all_same_type = false,
            _ => {}
        }
        raw_cols.push(Some(col));
    }

    let Some(common_type) = first_type else {
        return Ok(results);
    };

    if category == ColumnTypeCategory::IpAddr {
        let ip_cols: Vec<Option<Column<Ipv6Addr>>> = raw_cols
            .into_iter()
            .map(|c| match c {
                Some(DynamicColumn::IpAddr(col)) => Some(col),
                _ => None,
            })
            .collect();
        for (o, out_origins) in origins.iter().enumerate() {
            scratch.ip_vals.clear();
            scratch.non_null_rows.clear();
            scratch.start_offsets.clear();
            let mut is_multivalued = false;
            for (dest_row, addr) in out_origins.iter().enumerate() {
                let Some(col) = ip_cols[addr.segment_ord as usize].as_ref() else {
                    continue;
                };
                let val_range = col.index.value_row_ids(addr.row_id);
                let count = val_range.len();
                if count == 0 {
                    continue;
                }
                if count > 1 {
                    if !is_multivalued {
                        scratch.start_offsets.clear();
                        for i in 0..scratch.non_null_rows.len() {
                            scratch.start_offsets.push(i as u32);
                        }
                        is_multivalued = true;
                    }
                    scratch.start_offsets.push(scratch.ip_vals.len() as u32);
                } else if is_multivalued {
                    scratch.start_offsets.push(scratch.ip_vals.len() as u32);
                }
                scratch.non_null_rows.push(dest_row as u32);
                for val_idx in val_range {
                    scratch.ip_vals.push(col.values.get_val(val_idx));
                }
            }
            if scratch.ip_vals.is_empty() {
                continue;
            }
            if is_multivalued {
                scratch.start_offsets.push(scratch.ip_vals.len() as u32);
            }
            let mut col_bytes = Vec::new();
            serialize_ip_column(
                out_origins.len() as u32,
                &scratch.non_null_rows,
                &scratch.start_offsets,
                is_multivalued,
                &scratch.ip_vals,
                &mut col_bytes,
            )?;
            results[o] = Some((ColumnType::IpAddr, col_bytes));
        }
        return Ok(results);
    }

    // Fast path (99.99%): all sources share the exact same `ColumnType` (no numerical coercion).
    if all_same_type {
        let u64_cols: Vec<Option<Column<u64>>> = raw_cols
            .into_iter()
            .map(|c| c.and_then(dynamic_to_u64_monotonic))
            .collect();
        for (o, out_origins) in origins.iter().enumerate() {
            if let Some(col_bytes) =
                gather_and_serialize_u64_column(&u64_cols, out_origins, scratch)?
            {
                results[o] = Some((common_type, col_bytes));
            }
        }
        return Ok(results);
    }

    // Mixed numerical types (`I64` / `U64` / `F64` across sources): determine each output's
    // merged numerical type from the sources that contribute >= 1 non-null value to that output,
    // matching `tantivy_columnar::merge_columnar`.
    debug_assert_eq!(category, ColumnTypeCategory::Numerical);
    let mut source_used = vec![false; num_sources];
    for (o, out_origins) in origins.iter().enumerate() {
        source_used.fill(false);
        let mut any_used = false;
        for addr in out_origins {
            let s = addr.segment_ord as usize;
            if source_used[s] {
                continue;
            }
            if let Some(col) = raw_cols[s].as_ref()
                && !col.column_index().value_row_ids(addr.row_id).is_empty()
            {
                source_used[s] = true;
                any_used = true;
            }
        }
        if !any_used {
            continue;
        }
        let mut first_out_type = None;
        let mut out_same_type = true;
        let mut compat = CompatibleNumericalTypes::default();
        for (s, &used) in source_used.iter().enumerate() {
            if !used {
                continue;
            }
            let col = raw_cols[s].as_ref().unwrap();
            let ct = col.column_type();
            match first_out_type {
                None => first_out_type = Some(ct),
                Some(ft) if ft != ct => out_same_type = false,
                _ => {}
            }
            if let Some((min_v, max_v)) = min_max_numerical(col) {
                compat.accept(min_v);
                compat.accept(max_v);
            }
        }
        let target_type = if out_same_type {
            first_out_type.unwrap()
        } else {
            ColumnType::from(compat.to_numerical_type())
        };
        let target_num = target_type.numerical_type().unwrap();

        let mut coerced: Vec<Option<Column<u64>>> = vec![None; num_sources];
        for (s, &used) in source_used.iter().enumerate() {
            if !used {
                continue;
            }
            let col = raw_cols[s]
                .as_ref()
                .unwrap()
                .clone()
                .coerce_numerical(target_num)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("cannot coerce fast-field column to {target_type:?}"),
                    )
                })?;
            coerced[s] = dynamic_to_u64_monotonic(col);
        }
        if let Some(col_bytes) = gather_and_serialize_u64_column(&coerced, out_origins, scratch)? {
            results[o] = Some((target_type, col_bytes));
        }
    }

    Ok(results)
}

fn gather_and_serialize_u64_column(
    cols: &[Option<Column<u64>>],
    out_origins: &[RowAddr],
    scratch: &mut WorkerScratch,
) -> io::Result<Option<Vec<u8>>> {
    scratch.u64_vals.clear();
    scratch.non_null_rows.clear();
    scratch.start_offsets.clear();
    let mut is_multivalued = false;

    for (dest_row, addr) in out_origins.iter().enumerate() {
        let Some(col) = cols[addr.segment_ord as usize].as_ref() else {
            continue;
        };
        let val_range = col.index.value_row_ids(addr.row_id);
        let count = val_range.len();
        if count == 0 {
            continue;
        }
        if count > 1 {
            if !is_multivalued {
                scratch.start_offsets.clear();
                for i in 0..scratch.non_null_rows.len() {
                    scratch.start_offsets.push(i as u32);
                }
                is_multivalued = true;
            }
            scratch.start_offsets.push(scratch.u64_vals.len() as u32);
        } else if is_multivalued {
            scratch.start_offsets.push(scratch.u64_vals.len() as u32);
        }
        scratch.non_null_rows.push(dest_row as u32);
        for val_idx in val_range {
            scratch.u64_vals.push(col.values.get_val(val_idx));
        }
    }
    if scratch.u64_vals.is_empty() {
        return Ok(None);
    }
    if is_multivalued {
        scratch.start_offsets.push(scratch.u64_vals.len() as u32);
    }
    let mut col_bytes = Vec::new();
    serialize_u64_column(
        out_origins.len() as u32,
        &scratch.non_null_rows,
        &scratch.start_offsets,
        is_multivalued,
        &scratch.u64_vals,
        &mut col_bytes,
    )?;
    Ok(Some(col_bytes))
}

fn open_source_columnars(sources: &[MergeSourceReader]) -> tantivy::Result<Vec<ColumnarReader>> {
    let mut columnars = Vec::with_capacity(sources.len());
    for reader in sources {
        let meta = reader.index.searchable_segment_metas()?.remove(0);
        let path = meta.relative_path(SegmentComponent::FastFields);
        let file = reader.index.directory().open_read(&path)?;
        columnars.push(ColumnarReader::open(file)?);
    }
    Ok(columnars)
}

fn group_columns(columnars: &[ColumnarReader]) -> io::Result<Vec<ColumnGroup>> {
    let num_sources = columnars.len();
    let mut map: BTreeMap<(String, ColumnTypeCategory), Vec<Option<DynamicColumnHandle>>> =
        BTreeMap::new();
    for (s, reader) in columnars.iter().enumerate() {
        for (name, handle) in reader.iter_columns()? {
            let cat = ColumnTypeCategory::from(handle.column_type());
            map.entry((name, cat))
                .or_insert_with(|| vec![None; num_sources])[s] = Some(handle);
        }
    }
    Ok(map
        .into_iter()
        .map(|((name, category), handles)| ColumnGroup {
            name,
            category,
            handles,
        })
        .collect())
}

fn build_all_origins(mapping: &RowMapping) -> Vec<Vec<RowAddr>> {
    let num_outputs = mapping.num_outputs();
    let mut origins = Vec::with_capacity(num_outputs);
    for o in 0..num_outputs {
        let mut out = Vec::with_capacity(mapping.output_rows(o) as usize);
        for lineage in mapping.output_lineage(o) {
            for row in lineage.rows.clone() {
                out.push(RowAddr {
                    segment_ord: lineage.source,
                    row_id: row,
                });
            }
        }
        origins.push(out);
    }
    origins
}

fn assemble_output_columnar(
    output: usize,
    num_rows: u32,
    groups: &[ColumnGroup],
    per_col: &[ColumnCell],
    started: Instant,
) -> io::Result<MergedFastFields> {
    let mut total_payload = 0usize;
    let mut taken: Vec<(usize, ColumnType, Vec<u8>)> = Vec::new();
    for (col_idx, cell) in per_col.iter().enumerate() {
        if let Some((ct, bytes)) = cell.lock().unwrap().take() {
            total_payload += bytes.len();
            taken.push((col_idx, ct, bytes));
        }
    }
    if taken.is_empty() {
        let mut bytes = Vec::new();
        ColumnarWriter::default().serialize(num_rows, &mut bytes)?;
        return Ok(MergedFastFields {
            bytes: OwnedBytes::new(bytes),
            columns: 0,
            elapsed: started.elapsed(),
        });
    }

    let columns = taken.len();
    let mut out = Vec::with_capacity(total_payload + columns * 64 + 64);
    let mut range_sstable =
        Dictionary::<RangeSSTable>::builder(Vec::with_capacity((columns * 48).max(256)))?;
    let mut key_buf = Vec::with_capacity(128);
    for (col_idx, col_type, col_bytes) in taken {
        let start = out.len() as u64;
        out.extend_from_slice(&col_bytes);
        drop(col_bytes);
        let end = out.len() as u64;
        key_buf.clear();
        key_buf.extend_from_slice(groups[col_idx].name.as_bytes());
        key_buf.push(0u8);
        key_buf.push(col_type.to_code());
        range_sstable.insert(&key_buf, &(start..end))?;
    }
    let sstable_bytes = range_sstable.finish()?;
    let sstable_len = sstable_bytes.len() as u64;
    out.extend_from_slice(&sstable_bytes);
    out.extend_from_slice(&sstable_len.to_le_bytes());
    out.extend_from_slice(&num_rows.to_le_bytes());
    out.extend_from_slice(&COLUMNAR_FOOTER);

    let elapsed = started.elapsed();
    let bytes = OwnedBytes::new(out);
    log::debug!(
        "inverted index merge output {output} assembled fast fields: rows={num_rows}, \
         columns={columns}, bytes={}, elapsed={elapsed:?}",
        bytes.len()
    );
    Ok(MergedFastFields {
        bytes,
        columns,
        elapsed,
    })
}

/// Shared cooperative state for a single-pass, column-parallel fast-field merge across all outputs.
struct FastFieldMergeSession {
    started: Instant,
    num_sources: usize,
    num_outputs: usize,
    output_rows: Vec<u32>,
    groups: Vec<ColumnGroup>,
    /// Column indices sorted descending by total source byte size (LPT scheduling) so heavy
    /// high-cardinality string columns start immediately instead of straggling at the tail.
    work_order: Vec<usize>,
    /// Shared row origins (`origins[output]`), dropped once all columns finish merging.
    origins: Mutex<Option<Arc<Vec<Vec<RowAddr>>>>>,
    /// `per_output_cols[output][col_idx]` holds the serialized bytes of column `col_idx` for
    /// `output` until `output` is assembled and takes ownership of them.
    per_output_cols: Vec<Vec<ColumnCell>>,
    next_col: AtomicUsize,
    next_output: AtomicUsize,
    progress: Mutex<MergeProgress>,
    cols_cv: Condvar,
}

struct MergeProgress {
    cols_done: usize,
    outputs_done: usize,
    failed: Option<String>,
}

impl FastFieldMergeSession {
    fn open(sources: &[MergeSourceReader], mapping: &RowMapping) -> tantivy::Result<Self> {
        let started = Instant::now();
        let columnars = open_source_columnars(sources)?;
        let groups = group_columns(&columnars)?;
        let num_outputs = mapping.num_outputs();
        let num_cols = groups.len();
        let mut work_order: Vec<usize> = (0..num_cols).collect();
        let col_sizes: Vec<usize> = groups
            .iter()
            .map(|g| {
                g.handles
                    .iter()
                    .flatten()
                    .map(|h| h.file_slice().len())
                    .sum()
            })
            .collect();
        work_order.sort_unstable_by(|&a, &b| col_sizes[b].cmp(&col_sizes[a]));
        let output_rows: Vec<u32> = (0..num_outputs).map(|o| mapping.output_rows(o)).collect();
        let origins = if num_cols > 0 {
            Some(Arc::new(build_all_origins(mapping)))
        } else {
            None
        };
        let mut per_output_cols = Vec::with_capacity(num_outputs);
        for _ in 0..num_outputs {
            let mut cols = Vec::with_capacity(num_cols);
            cols.resize_with(num_cols, || Mutex::new(None));
            per_output_cols.push(cols);
        }
        Ok(Self {
            started,
            num_sources: sources.len(),
            num_outputs,
            output_rows,
            groups,
            work_order,
            origins: Mutex::new(origins),
            per_output_cols,
            next_col: AtomicUsize::new(0),
            next_output: AtomicUsize::new(0),
            progress: Mutex::new(MergeProgress {
                cols_done: 0,
                outputs_done: 0,
                failed: None,
            }),
            cols_cv: Condvar::new(),
        })
    }

    fn record_failure(&self, err: &str, slots: &[Mutex<FastFieldsSlot>], slots_cv: &Condvar) {
        let mut prog = self.progress.lock().unwrap();
        if prog.failed.is_none() {
            prog.failed = Some(err.to_owned());
        }
        drop(prog);
        for slot_lock in slots {
            let mut slot = slot_lock.lock().unwrap();
            if matches!(*slot, FastFieldsSlot::Pending) {
                *slot = FastFieldsSlot::Failed(err.to_owned());
            }
        }
        self.cols_cv.notify_all();
        slots_cv.notify_all();
    }

    /// Runs the cooperative column-merge loop and then output-assembly loop on the calling thread.
    fn drive(
        &self,
        mapping: &RowMapping,
        slots: &[Mutex<FastFieldsSlot>],
        slots_cv: &Condvar,
    ) -> tantivy::Result<()> {
        let num_cols = self.groups.len();
        if num_cols > 0 {
            let origins = self.origins.lock().unwrap().clone();
            if let Some(origins) = origins {
                let mut scratch = WorkerScratch::new()?;
                loop {
                    let work_idx = self.next_col.fetch_add(1, Ordering::Relaxed);
                    if work_idx >= num_cols {
                        break;
                    }
                    if self.progress.lock().unwrap().failed.is_some() {
                        break;
                    }
                    let col_idx = self.work_order[work_idx];
                    let group = &self.groups[col_idx];
                    let merged = match group.category {
                        ColumnTypeCategory::Str => merge_dict_column_all_outputs(
                            ColumnType::Str,
                            &group.handles,
                            mapping,
                            &origins,
                            &mut scratch,
                        ),
                        ColumnTypeCategory::Bytes => merge_dict_column_all_outputs(
                            ColumnType::Bytes,
                            &group.handles,
                            mapping,
                            &origins,
                            &mut scratch,
                        ),
                        cat => merge_primitive_column_all_outputs(
                            cat,
                            &group.handles,
                            &origins,
                            &mut scratch,
                        ),
                    };
                    match merged {
                        Ok(per_out) => {
                            for (o, cell) in per_out.into_iter().enumerate() {
                                if cell.is_some() {
                                    *self.per_output_cols[o][col_idx].lock().unwrap() = cell;
                                }
                            }
                            let mut prog = self.progress.lock().unwrap();
                            prog.cols_done += 1;
                            if prog.cols_done == num_cols {
                                // Free shared `origins` once all columns finished merging.
                                *self.origins.lock().unwrap() = None;
                                self.cols_cv.notify_all();
                            }
                        }
                        Err(err) => {
                            self.record_failure(&err.to_string(), slots, slots_cv);
                            return Err(err.into());
                        }
                    }
                }
            }

            // Wait until every column has finished before assembling outputs.
            let mut prog = self.progress.lock().unwrap();
            while prog.cols_done < num_cols && prog.failed.is_none() {
                prog = self.cols_cv.wait(prog).unwrap();
            }
            if let Some(msg) = &prog.failed {
                return Err(io::Error::other(msg.clone()).into());
            }
        }

        // Phase 2: assemble finished outputs in parallel.
        loop {
            let o = self.next_output.fetch_add(1, Ordering::Relaxed);
            if o >= self.num_outputs {
                break;
            }
            if self.progress.lock().unwrap().failed.is_some() {
                break;
            }
            let asm_start = Instant::now();
            match assemble_output_columnar(
                o,
                self.output_rows[o],
                &self.groups,
                &self.per_output_cols[o],
                asm_start,
            ) {
                Ok(merged) => {
                    {
                        let mut slot = slots[o].lock().unwrap();
                        if matches!(*slot, FastFieldsSlot::Pending) {
                            *slot = FastFieldsSlot::Ready(merged);
                        }
                    }
                    slots_cv.notify_all();
                    let mut prog = self.progress.lock().unwrap();
                    prog.outputs_done += 1;
                    if prog.outputs_done == self.num_outputs {
                        log::info!(
                            "inverted index merge fast fields finished (single-pass column-parallel): \
                             sources={}, outputs={}, columns={}, wall={:?}, memory_mib=[{}]",
                            self.num_sources,
                            self.num_outputs,
                            num_cols,
                            self.started.elapsed(),
                            MemorySnapshot::current()
                        );
                    }
                }
                Err(err) => {
                    self.record_failure(&err.to_string(), slots, slots_cv);
                    return Err(err.into());
                }
            }
        }

        if let Some(msg) = &self.progress.lock().unwrap().failed {
            return Err(io::Error::other(msg.clone()).into());
        }
        Ok(())
    }
}

enum FastFieldsSlot {
    Pending,
    Ready(MergedFastFields),
    Failed(String),
    Taken,
}

/// The fast fields of the outputs of a merge, merged in a single pass across all outputs with
/// column-level parallelism across participating worker threads.
pub struct OutputFastFields {
    slots: Vec<Mutex<FastFieldsSlot>>,
    prepared_requested: Vec<AtomicBool>,
    slots_cv: Condvar,
    session: OnceLock<Arc<FastFieldMergeSession>>,
    init_lock: Mutex<()>,
}

impl OutputFastFields {
    pub fn new(outputs: usize) -> Self {
        let mut slots = Vec::with_capacity(outputs);
        slots.resize_with(outputs, || Mutex::new(FastFieldsSlot::Pending));
        let mut prepared_requested = Vec::with_capacity(outputs);
        prepared_requested.resize_with(outputs, || AtomicBool::new(false));
        Self {
            slots,
            prepared_requested,
            slots_cv: Condvar::new(),
            session: OnceLock::new(),
            init_lock: Mutex::new(()),
        }
    }

    fn session(
        &self,
        sources: &[MergeSourceReader],
        mapping: &RowMapping,
    ) -> tantivy::Result<Arc<FastFieldMergeSession>> {
        if let Some(session) = self.session.get() {
            return Ok(session.clone());
        }
        let _guard = self.init_lock.lock().unwrap();
        if let Some(session) = self.session.get() {
            return Ok(session.clone());
        }
        let session = Arc::new(FastFieldMergeSession::open(sources, mapping)?);
        let _ = self.session.set(session.clone());
        Ok(session)
    }

    fn slot(&self, output: usize) -> tantivy::Result<&Mutex<FastFieldsSlot>> {
        self.slots
            .get(output)
            .ok_or_else(|| invalid(format!("no fast fields slot for output {output}")).into())
    }

    /// Cooperatively merges the fast fields across all outputs ahead of the writers.
    pub fn prepare(
        &self,
        sources: &[MergeSourceReader],
        mapping: &RowMapping,
        output: usize,
    ) -> tantivy::Result<()> {
        let slot = self.slot(output)?;
        if !matches!(*slot.lock().unwrap(), FastFieldsSlot::Pending) {
            return Ok(());
        }
        self.prepared_requested[output].store(true, Ordering::Release);
        let session = self.session(sources, mapping)?;
        session.drive(mapping, &self.slots, &self.slots_cv)
    }

    /// Returns the merged fast fields of `output` and whether `prepare` was requested ahead for it.
    pub(super) fn take(
        &self,
        sources: &[MergeSourceReader],
        mapping: &RowMapping,
        output: usize,
    ) -> tantivy::Result<(MergedFastFields, bool)> {
        let slot_lock = self.slot(output)?;
        // Fast check for double-take or already-ready output.
        {
            let mut slot = slot_lock.lock().unwrap();
            match &*slot {
                FastFieldsSlot::Taken => {
                    return Err(
                        invalid(format!("fast fields of output {output} taken twice")).into(),
                    );
                }
                FastFieldsSlot::Ready(_) => {
                    let FastFieldsSlot::Ready(merged) =
                        std::mem::replace(&mut *slot, FastFieldsSlot::Taken)
                    else {
                        unreachable!()
                    };
                    let ahead = self.prepared_requested[output].load(Ordering::Acquire);
                    return Ok((merged, ahead));
                }
                FastFieldsSlot::Failed(msg) => {
                    return Err(io::Error::other(msg.clone()).into());
                }
                FastFieldsSlot::Pending => {}
            }
        }

        // Pitch in on the cooperative merge until our output is ready.
        let session = self.session(sources, mapping)?;
        session.drive(mapping, &self.slots, &self.slots_cv)?;

        let mut slot = slot_lock.lock().unwrap();
        while matches!(*slot, FastFieldsSlot::Pending) {
            slot = self.slots_cv.wait(slot).unwrap();
        }
        match std::mem::replace(&mut *slot, FastFieldsSlot::Taken) {
            FastFieldsSlot::Ready(merged) => {
                let ahead = self.prepared_requested[output].load(Ordering::Acquire);
                Ok((merged, ahead))
            }
            FastFieldsSlot::Failed(msg) => {
                *slot = FastFieldsSlot::Failed(msg.clone());
                Err(io::Error::other(msg).into())
            }
            FastFieldsSlot::Taken => {
                Err(invalid(format!("fast fields of output {output} taken twice")).into())
            }
            FastFieldsSlot::Pending => unreachable!(),
        }
    }
}

/// Merges the fast fields of a single `output` using the reused-zstd fast path.
pub fn merge_fast_fields(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    output: usize,
) -> tantivy::Result<MergedFastFields> {
    let started = Instant::now();
    let columnars = open_source_columnars(sources)?;
    let num_rows = mapping.output_rows(output);
    let groups = group_columns(&columnars)?;
    if groups.is_empty() {
        let mut bytes = Vec::new();
        ColumnarWriter::default().serialize(num_rows, &mut bytes)?;
        return Ok(MergedFastFields {
            bytes: OwnedBytes::new(bytes),
            columns: 0,
            elapsed: started.elapsed(),
        });
    }

    // Build a 1-output origins slice and reuse the exact same per-column merge helpers.
    let mut single_origins = Vec::with_capacity(num_rows as usize);
    for lineage in mapping.output_lineage(output) {
        for row in lineage.rows.clone() {
            single_origins.push(RowAddr {
                segment_ord: lineage.source,
                row_id: row,
            });
        }
    }
    let all_origins = build_all_origins(mapping);
    let mut scratch = WorkerScratch::new()?;
    let mut col_cells = Vec::with_capacity(groups.len());
    for group in &groups {
        let per_out = match group.category {
            ColumnTypeCategory::Str => merge_dict_column_all_outputs(
                ColumnType::Str,
                &group.handles,
                mapping,
                &all_origins,
                &mut scratch,
            )?,
            ColumnTypeCategory::Bytes => merge_dict_column_all_outputs(
                ColumnType::Bytes,
                &group.handles,
                mapping,
                &all_origins,
                &mut scratch,
            )?,
            cat => merge_primitive_column_all_outputs(
                cat,
                &group.handles,
                std::slice::from_ref(&single_origins),
                &mut scratch,
            )?,
        };
        let cell = match group.category {
            ColumnTypeCategory::Str | ColumnTypeCategory::Bytes => per_out[output].clone(),
            _ => per_out[0].clone(),
        };
        col_cells.push(Mutex::new(cell));
    }
    Ok(assemble_output_columnar(
        output, num_rows, &groups, &col_cells, started,
    )?)
}

/// Reference helper for tests: merges `columnars` into `output` using `tantivy::columnar`.
#[cfg(test)]
fn reference_merge_columnar(
    columnars: &[ColumnarReader],
    mapping: &RowMapping,
    output: usize,
) -> Vec<u8> {
    use tantivy::columnar::MergeRowOrder;
    use tantivy::columnar::ShuffleMergeOrder;
    use tantivy::columnar::merge_columnar;
    use tantivy_common::BitSet;
    use tantivy_common::ReadOnlyBitSet;

    let output_rows = mapping.output_rows(output);
    let mut active_readers = Vec::new();
    let mut source_to_active = vec![u32::MAX; columnars.len()];
    let mut alive_bitsets = Vec::new();
    for (s, c) in columnars.iter().enumerate() {
        if mapping.rows_in(s, output) == 0 {
            continue;
        }
        source_to_active[s] = active_readers.len() as u32;
        active_readers.push(c);
        alive_bitsets.push(match mapping.fully_in(s, output) {
            true => None,
            false => Some(BitSet::with_max_value(mapping.source_rows(s))),
        });
    }
    let mut origins = Vec::with_capacity(output_rows as usize);
    for lineage in mapping.output_lineage(output) {
        let active_ord = source_to_active[lineage.source as usize];
        for row in lineage.rows.clone() {
            if let Some(alive) = alive_bitsets[active_ord as usize].as_mut() {
                alive.insert(row);
            }
            origins.push(RowAddr {
                segment_ord: active_ord,
                row_id: row,
            });
        }
    }
    let alive_bitsets = alive_bitsets
        .iter()
        .map(|b| b.as_ref().map(ReadOnlyBitSet::from))
        .collect();
    let order = MergeRowOrder::Shuffled(ShuffleMergeOrder {
        new_row_id_to_old_row_id: origins,
        alive_bitsets,
    });
    let mut bytes = Vec::new();
    merge_columnar(&active_readers, &[], order, &mut bytes).unwrap();
    bytes
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use tantivy::DateTime;
    use tantivy::columnar::ColumnType;
    use tantivy::columnar::ColumnarReader;
    use tantivy::columnar::ColumnarWriter;

    use super::*;
    use crate::SourceRows;

    fn build_columnar(build_fn: impl FnOnce(&mut ColumnarWriter), num_docs: u32) -> ColumnarReader {
        let mut writer = ColumnarWriter::default();
        build_fn(&mut writer);
        let mut buf = Vec::new();
        writer.serialize(num_docs, &mut buf).unwrap();
        ColumnarReader::open(buf).unwrap()
    }

    fn run_multi_output_merge(
        columnars: &[ColumnarReader],
        mapping: &RowMapping,
    ) -> Vec<MergedFastFields> {
        let groups = group_columns(columnars).unwrap();
        let origins = build_all_origins(mapping);
        let num_outputs = mapping.num_outputs();
        let num_cols = groups.len();
        let per_output_cols: Vec<Vec<ColumnCell>> = (0..num_outputs)
            .map(|_| (0..num_cols).map(|_| Mutex::new(None)).collect())
            .collect();
        let mut scratch = WorkerScratch::new().unwrap();
        for (col_idx, group) in groups.iter().enumerate() {
            let per_out = match group.category {
                ColumnTypeCategory::Str => merge_dict_column_all_outputs(
                    ColumnType::Str,
                    &group.handles,
                    mapping,
                    &origins,
                    &mut scratch,
                )
                .unwrap(),
                ColumnTypeCategory::Bytes => merge_dict_column_all_outputs(
                    ColumnType::Bytes,
                    &group.handles,
                    mapping,
                    &origins,
                    &mut scratch,
                )
                .unwrap(),
                cat => {
                    merge_primitive_column_all_outputs(cat, &group.handles, &origins, &mut scratch)
                        .unwrap()
                }
            };
            for (o, cell) in per_out.into_iter().enumerate() {
                if cell.is_some() {
                    *per_output_cols[o][col_idx].lock().unwrap() = cell;
                }
            }
        }
        (0..num_outputs)
            .map(|o| {
                assemble_output_columnar(
                    o,
                    mapping.output_rows(o),
                    &groups,
                    &per_output_cols[o],
                    Instant::now(),
                )
                .unwrap()
            })
            .collect()
    }

    #[test]
    fn test_fast_fields_byte_identical_across_types_cardinalities_and_zstd_blocks() {
        // Source 0: > 4 KB zstd-compressed string dict, empty string "", optional, multivalued,
        // i64 (including negative), u64, f64, bool, datetime, ip, bytes, and a source-only column.
        let c0 = build_columnar(
            |w| {
                for r in 0..400u32 {
                    w.record_str(
                        r,
                        "high_card",
                        &format!("s0-req-{r:04}-payload-with-shared-prefix-for-zstd"),
                    );
                    if r == 0 {
                        w.record_str(r, "with_empty", "");
                    } else if r % 2 == 0 {
                        w.record_str(r, "with_empty", &format!("v{}", r % 11));
                    }
                    w.record_str(r, "multi_str", &format!("tag-{}", r % 7));
                    if r % 3 == 0 {
                        w.record_str(r, "multi_str", &format!("extra-{}", r % 5));
                    }
                    w.record_bytes(r, "raw_bytes", &[r as u8, (r >> 8) as u8, 0xff]);
                    w.record_numerical(r, "mixed_num", -(r as i64));
                    w.record_numerical(r, "pure_u64", u64::from(r) * 100);
                    w.record_bool(r, "flag", r % 2 == 0);
                    w.record_datetime(
                        r,
                        "ts",
                        DateTime::from_timestamp_secs(1_700_000_000 + i64::from(r)),
                    );
                    w.record_ip_addr(r, "ip", Ipv6Addr::from(u128::from(r) + 1));
                    if r < 100 {
                        w.record_str(r, "early_only", &format!("e-{r}"));
                    }
                }
            },
            400,
        );
        // Source 1: overlapping terms + positive u64 / f64 coercion + multivalued numbers.
        let c1 = build_columnar(
            |w| {
                for r in 0..300u32 {
                    w.record_str(
                        r,
                        "high_card",
                        &format!("s1-req-{r:04}-payload-with-shared-prefix-for-zstd"),
                    );
                    if r % 4 == 0 {
                        w.record_str(r, "with_empty", &format!("v{}", r % 11));
                    }
                    w.record_str(r, "multi_str", &format!("tag-{}", r % 7));
                    w.record_numerical(r, "mixed_num", (r as f64) + 0.5);
                    w.record_numerical(r, "pure_u64", u64::from(r) * 100 + 1);
                    if r % 5 == 0 {
                        w.record_numerical(r, "pure_u64", u64::from(r) * 100 + 2);
                    }
                    w.record_bool(r, "flag", r % 3 == 0);
                    w.record_ip_addr(r, "ip", Ipv6Addr::from(u128::from(r) + 1000));
                }
            },
            300,
        );

        let mapping = RowMapping::build(&[400, 300], vec![
            vec![
                SourceRows {
                    source: 0,
                    rows: 0..100,
                },
                SourceRows {
                    source: 1,
                    rows: 0..50,
                },
            ],
            vec![
                SourceRows {
                    source: 0,
                    rows: 100..250,
                },
                SourceRows {
                    source: 1,
                    rows: 50..200,
                },
            ],
            vec![
                SourceRows {
                    source: 0,
                    rows: 250..400,
                },
                SourceRows {
                    source: 1,
                    rows: 200..300,
                },
            ],
        ])
        .unwrap();

        let columnars = [c0, c1];
        let merged = run_multi_output_merge(&columnars, &mapping);
        for (o, actual) in merged.iter().enumerate() {
            let expected = reference_merge_columnar(&columnars, &mapping, o);
            assert_eq!(
                actual.bytes.as_slice(),
                expected.as_slice(),
                "output {o} fast-field bytes differed from tantivy::columnar::merge_columnar"
            );
        }
    }

    #[test]
    fn test_fast_fields_more_than_64_outputs_sparse_csr_path() {
        // 131 outputs exercises the sparse CSR (> 64 outputs) `SourceTermRouting` path across both
        // a split multi-output source (c0, with shared, unique, optional, and multivalued terms)
        // and a full single-output source (c1, exercising `full_output`).
        let c0 = build_columnar(
            |w| {
                for r in 0..260u32 {
                    w.record_str(r, "shared", &format!("k{}", r % 5));
                    w.record_str(r, "unique", &format!("u{r:04}"));
                    if r % 3 != 0 {
                        w.record_str(r, "opt", &format!("o{}", r % 7));
                    }
                    w.record_str(r, "mv", &format!("m{}", r % 4));
                    if r % 2 == 0 {
                        w.record_str(r, "mv", &format!("m_extra_{}", r % 3));
                    }
                    w.record_numerical(r, "n", i64::from(r));
                }
            },
            260,
        );
        let c1 = build_columnar(
            |w| {
                for r in 0..20u32 {
                    w.record_str(r, "shared", &format!("k{}", r % 5));
                    w.record_str(r, "unique", &format!("full_{r:04}"));
                    w.record_numerical(r, "n", i64::from(1000 + r));
                }
            },
            20,
        );
        let mut outputs: Vec<Vec<SourceRows>> = (0..130u32)
            .map(|o| {
                vec![SourceRows {
                    source: 0,
                    rows: (o * 2)..(o * 2 + 2),
                }]
            })
            .collect();
        outputs.push(vec![SourceRows {
            source: 1,
            rows: 0..20,
        }]);
        let mapping = RowMapping::build(&[260, 20], outputs).unwrap();
        let columnars = [c0, c1];
        let merged = run_multi_output_merge(&columnars, &mapping);
        for (o, actual) in merged.iter().enumerate() {
            let expected = reference_merge_columnar(&columnars, &mapping, o);
            assert_eq!(
                actual.bytes.as_slice(),
                expected.as_slice(),
                "output {o} (131-output sparse CSR path) differed from merge_columnar"
            );
        }

        // Verify sparse routing uses O(num_terms + distinct_pairs) rather than dense O(terms*outputs).
        let mut sparse = SourceTermRouting::new(1000, 4096);
        for t in 0..1000 {
            sparse.mark(t, (t * 7) % 4096);
            sparse.mark(t, (t * 7) % 4096); // duplicate
        }
        sparse.finalize_layout();
        match &sparse {
            SourceTermRouting::Sparse {
                offsets,
                outputs,
                new_ords,
                ..
            } => {
                assert_eq!(offsets.len(), 1001);
                assert_eq!(outputs.len(), 1000);
                assert_eq!(new_ords.len(), 1000);
            }
            SourceTermRouting::SingleWord { .. } => panic!("expected Sparse variant"),
        }
    }
}
