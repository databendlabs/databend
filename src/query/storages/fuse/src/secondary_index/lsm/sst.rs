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

//! Sorted posting files. All offsets needed by a probe are in the manifest
//! and one index region. Only sequential maintenance reads need the footer.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::ops::Range;

use bytes::Bytes;
use databend_common_base::runtime::RayonContext;
use databend_common_exception::Result;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::MemCache;
use databend_storages_common_cache::kinds::secondary_index::LsmBytes;
use databend_storages_common_table_meta::meta::Location;
use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use rayon::prelude::*;
use roaring::RoaringTreemap;
use serde::Deserialize;
use serde::Serialize;
use twox_hash::XxHash3_64;

use super::checked;
use super::codec::Key;
use super::codec::MAX_KEY;
use super::codec::Posting;
use super::codec::posting;
use super::codec::put_posting;
use super::codec::take;
use super::deserialize;
use super::filter::Partition;
use super::invalid;
use super::manifest::SstMeta;
use super::query::Plan;
use super::query::Query;
use super::serialize;
use super::verify;
use crate::io::SecondaryIndexCache;

pub const SST_BYTES: usize = 64 << 20;
const BLOCK_BYTES: usize = 48 << 10;
const RESTART: usize = 16;
const FILTER_BLOCKS: usize = 8;
const PAGE_BLOCKS: usize = 128;
const SAMPLE: usize = 64;
const FOOTER: usize = 64;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Handle {
    offset: u64,
    len: u32,
}

impl Handle {
    fn append(bytes: &mut Vec<u8>, region: &[u8]) -> Result<Self> {
        let handle = Self {
            offset: bytes.len() as u64,
            len: region.len().try_into()?,
        };
        bytes.extend(region);
        Ok(handle)
    }

    fn fits(self, size: u64) -> bool {
        self.len != 0
            && self
                .offset
                .checked_add(u64::from(self.len))
                .is_some_and(|end| end <= size)
    }

    fn range(self) -> Range<u64> {
        self.offset..self.offset + u64::from(self.len)
    }
}

#[derive(Serialize, Deserialize)]
struct Fence {
    last: Key,
    // Relative end of this block's overflow span. Distributed merges can
    // read just the postings referenced by their own data blocks.
    overflow_end: u64,
    handle: Handle,
}

#[derive(Default, Serialize, Deserialize)]
struct Index {
    // One top fence per page, followed by contiguous leaf pages and
    // a filter offset table. Both levels fit in a single range read.
    pages: Vec<Key>,
    blocks: Vec<Fence>,
    filters: Vec<Handle>,
}

impl Index {
    fn page_keys(&self) -> impl Iterator<Item = &Key> {
        let blocks = if self.blocks.len() > PAGE_BLOCKS {
            self.blocks.as_slice()
        } else {
            &[]
        };
        blocks
            .chunks(PAGE_BLOCKS)
            .map(|page| &page.last().unwrap().last)
    }

    // All probe and merge paths rely on a nonempty fence index and one
    // filter per group of data blocks, including the final partial group.
    fn decode(bytes: &[u8], meta: &SstMeta) -> Result<Self> {
        let index: Self = deserialize(bytes)?;
        let blocks = &index.blocks;
        if blocks.last().is_none_or(|f| f.last != meta.max_key)
            || index.filters.len() != blocks.len().div_ceil(FILTER_BLOCKS)
        {
            return Err(invalid("inconsistent SST fence or filter count"));
        }
        if !index.pages.iter().eq(index.page_keys()) {
            return Err(invalid("inconsistent SST page index"));
        }
        let overflow_len = meta
            .filter_offset
            .checked_sub(meta.overflow_offset)
            .ok_or_else(|| invalid("overflow region"))?;
        if meta.filter_offset.checked_add(meta.filter_len) != Some(meta.index_offset)
            || index.filters.iter().any(|f| !f.fits(meta.filter_len))
            || blocks
                .iter()
                .any(|f| !f.handle.fits(meta.overflow_offset) || f.overflow_end > overflow_len)
            || blocks.windows(2).any(|pair| {
                pair[0].handle.offset >= pair[1].handle.offset
                    || pair[0].overflow_end > pair[1].overflow_end
                    || pair[0].last >= pair[1].last
            })
        {
            return Err(invalid("invalid SST block layout"));
        }
        Ok(index)
    }

    fn lower_bound(&self, key: &[u8]) -> usize {
        let page = self.pages.partition_point(|last| last.as_slice() < key);
        let start = (page * PAGE_BLOCKS).min(self.blocks.len());
        let end = (start + PAGE_BLOCKS).min(self.blocks.len());
        start + self.blocks[start..end].partition_point(|f| f.last.as_slice() < key)
    }
}

fn decompress(bytes: &[u8], zstd: bool) -> Result<Vec<u8>> {
    let bytes = verify(bytes)?;
    if zstd {
        Ok(zstd::stream::decode_all(bytes)?)
    } else {
        // Earlier level-0 and level-1 SSTs used size-prefixed LZ4.
        lz4_flex::decompress_size_prepended(bytes).map_err(invalid)
    }
}

fn footer(meta: &SstMeta) -> Vec<u8> {
    let mut out = Vec::with_capacity(FOOTER);
    out.extend(b"SI_LSM01");
    out.extend(1u16.to_le_bytes());
    out.extend(u16::from(meta.zstd).to_le_bytes());
    for n in [
        meta.index_offset,
        meta.index_len,
        meta.filter_offset,
        meta.filter_len,
        meta.overflow_offset,
        meta.base_block_seq,
    ] {
        out.extend(n.to_le_bytes());
    }
    checked(out)
}

#[derive(Default)]
struct DataBlock {
    bytes: Vec<u8>,
    restarts: Vec<u32>,
    count: usize,
    last: Key,
}

impl DataBlock {
    fn key(&mut self, key: &[u8], approximate: bool) {
        let common = if self.count.is_multiple_of(RESTART) {
            self.restarts.push(self.bytes.len() as u32);
            0
        } else {
            key.iter()
                .zip(&self.last)
                .take_while(|(a, b)| a == b)
                .count()
        };
        // Preserve provenance if a saturated posting stops being saturated
        // after a merge. Only six bits are needed for prefix lengths.
        self.bytes.push(common as u8 | ((approximate as u8) << 7));
        self.bytes.push((key.len() - common) as u8);
        self.bytes.extend(&key[common..]);
        self.last.clear();
        self.last.extend(key);
        self.count += 1;
    }

    fn into_raw(mut self) -> (Vec<u8>, Key) {
        for offset in &self.restarts {
            self.bytes.extend(offset.to_le_bytes());
        }
        self.bytes
            .extend((self.restarts.len() as u32).to_le_bytes());
        (self.bytes, self.last)
    }
}

const DENSE_SEQ_WINDOW: u64 = 1 << 20;

/// Exact distinct block-sequence tracker with an L1-friendly dense bitset for the
/// typical monotonic sequence window and a `RoaringTreemap` fallback for wide gaps.
#[derive(Default)]
struct SeqSet {
    min: u64,
    max: u64,
    window_start: u64,
    bits: Vec<u64>,
    overflow: RoaringTreemap,
    distinct: u64,
}

impl SeqSet {
    fn insert_slice(&mut self, seqs: &[u64]) {
        for &seq in seqs {
            if self.distinct == 0 {
                self.min = seq;
                self.max = seq;
                self.window_start = seq.saturating_sub(1 << 16);
            } else {
                self.min = self.min.min(seq);
                self.max = self.max.max(seq);
            }
            if let Some(delta) = seq.checked_sub(self.window_start)
                && delta < DENSE_SEQ_WINDOW
            {
                let idx = delta as usize;
                let word = idx >> 6;
                if word >= self.bits.len() {
                    self.bits.resize(word + 1, 0);
                }
                let mask = 1u64 << (idx & 63);
                if self.bits[word] & mask == 0 {
                    self.bits[word] |= mask;
                    self.distinct += 1;
                }
            } else if self.overflow.insert(seq) {
                self.distinct += 1;
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.distinct == 0
    }

    fn merge_from(&mut self, other: &Self) {
        if other.is_empty() {
            return;
        }
        for (word_idx, &word) in other.bits.iter().enumerate() {
            let mut w = word;
            while w != 0 {
                let tz = w.trailing_zeros() as u64;
                let seq = other.window_start + ((word_idx as u64) << 6) + tz;
                self.insert_slice(&[seq]);
                w &= w - 1;
            }
        }
        for seq in &other.overflow {
            self.insert_slice(&[seq]);
        }
    }
}

/// Columnar staging keeps millions of singletons free of per-key allocations.
/// Gather the exact associated block count before choosing saturated postings.
#[derive(Default)]
pub struct Builder {
    keys: Vec<u8>,
    postings: Vec<u64>,
    ends: Vec<(u32, u32, bool)>,
    associated: SeqSet,
}

impl Builder {
    pub fn push(&mut self, key: &[u8], seqs: &[u64], approximate: bool) {
        self.postings.extend(seqs);
        self.associated.insert_slice(seqs);
        self.end_key(key, approximate);
    }

    // Stage incoming fragments directly in the SST arena. Even a key present
    // in every block needs only one copy of its uncompressed posting.
    pub(super) fn push_seq(&mut self, seq: u64) {
        self.postings.push(seq);
    }

    pub(super) fn finish_posting(&mut self, key: &[u8]) -> Result<()> {
        let start = self.ends.last().map_or(0, |e| e.1 as usize);
        u32::try_from(self.postings.len())?;
        let seqs = &mut self.postings[start..];
        seqs.sort_unstable();
        if seqs.is_empty() || seqs.windows(2).any(|w| w[0] == w[1]) {
            return Err(invalid("empty or duplicate posting in bulk load"));
        }
        self.associated.insert_slice(seqs);
        self.end_key(key, false);
        Ok(())
    }

    fn end_key(&mut self, key: &[u8], approximate: bool) {
        self.keys.extend(key);
        self.ends.push((
            self.keys.len() as u32,
            self.postings.len() as u32,
            approximate,
        ));
    }

    pub fn full(&self) -> bool {
        self.keys.len() + self.postings.len() * 2 >= 2 * SST_BYTES
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Check only between complete keys. A posting cannot straddle two files.
    pub(super) fn needs_flush(&self, budget: usize) -> bool {
        let allocated = self.keys.capacity()
            + self.postings.capacity() * size_of::<u64>()
            + self.ends.capacity() * size_of::<(u32, u32, bool)>()
            + self.associated.bits.capacity() * size_of::<u64>();
        self.estimated_bytes() >= SST_BYTES || allocated >= budget
    }

    pub fn estimated_bytes(&self) -> usize {
        self.keys.len() + self.postings.len() * 2
    }

    /// Append a strictly greater, key-disjoint `Builder` into `self`.
    pub fn append_sorted(&mut self, other: Self) {
        if other.is_empty() {
            return;
        }
        let key_base = self.keys.len() as u32;
        let post_base = self.postings.len() as u32;
        self.keys.extend_from_slice(&other.keys);
        self.postings.extend_from_slice(&other.postings);
        self.ends.reserve(other.ends.len());
        for (ke, pe, approx) in other.ends {
            self.ends.push((ke + key_base, pe + post_base, approx));
        }
        self.associated.merge_from(&other.associated);
    }

    pub fn finish(
        self,
        location: Location,
        check: impl Fn() -> Result<()> + Sync,
    ) -> Result<(SstMeta, Vec<u8>)> {
        if self.associated.is_empty() {
            return Err(invalid("empty SST"));
        }
        let base = self.associated.min;
        let mut meta = SstMeta {
            location,
            base_block_seq: base,
            min_block_seq: base,
            max_block_seq: self.associated.max,
            num_keys: self.ends.len() as u64,
            num_postings: self.postings.len() as u64,
            zstd: true,
            ..Default::default()
        };
        let n = self.postings.len();
        if n <= SAMPLE {
            meta.block_sample.extend_from_slice(&self.postings);
        } else {
            // Floyd's algorithm draws an exact uniform sample without replacement in O(SAMPLE).
            let mut rng = SmallRng::from_entropy();
            let mut chosen = Vec::with_capacity(SAMPLE);
            for j in (n - SAMPLE)..n {
                let t = rng.gen_range(0..=j);
                let pick = if chosen.contains(&t) { j } else { t };
                chosen.push(pick);
            }
            meta.block_sample
                .extend(chosen.into_iter().map(|i| self.postings[i]));
        }

        let stride = self.ends.len().div_ceil(16);
        for i in (stride..self.ends.len()).step_by(stride) {
            meta.split_keys
                .push(self.keys[self.ends[i - 1].0 as usize..self.ends[i].0 as usize].to_vec());
        }

        // Only allow Posting::Saturated when the SST's associated block sequence
        // range is strictly contiguous (zero gaps between min_block_seq and
        // max_block_seq), preventing sparse long-lived SSTs from expanding into
        // unrelated live blocks during decode or merge.
        let seq_span = self
            .associated
            .max
            .saturating_sub(self.associated.min)
            .saturating_add(1);
        let saturate_associated = if seq_span == self.associated.distinct {
            self.associated.distinct
        } else {
            0
        };

        let mut overflow = Vec::new();
        let mut overflow_comp = None;
        // Block payload, fence key and end of its overflow region.
        type BlockParts = (Vec<u8>, Key, u64);
        let mut raw_blocks: Vec<BlockParts> = Vec::new();
        let mut filter_hashes: Vec<Vec<u64>> = Vec::new();
        let mut block = DataBlock::default();
        let mut hashes = Vec::new();
        let (mut k, mut p) = (0, 0);
        for (end, count, approximate) in self.ends {
            let (end, count) = (end as usize, count as usize);
            let key = &self.keys[k..end];
            if k == 0 {
                meta.min_key = key.to_vec();
            }
            if end == self.keys.len() {
                meta.max_key = key.to_vec();
            }
            hashes.push(XxHash3_64::oneshot(key));
            block.key(key, approximate);
            put_posting(
                &mut block.bytes,
                &self.postings[p..count],
                base,
                saturate_associated,
                |body| {
                    let compressor = match &mut overflow_comp {
                        Some(c) => c,
                        None => overflow_comp.insert(zstd::bulk::Compressor::new(1)?),
                    };
                    let compressed = checked(compressor.compress(&body)?);
                    let handle = Handle::append(&mut overflow, &compressed)?;
                    Ok((handle.offset, handle.len))
                },
            )?;
            (k, p) = (end, count);
            let last = end == self.keys.len();
            if block.bytes.len() >= BLOCK_BYTES || last {
                check()?;
                let (raw, last_key) = std::mem::take(&mut block).into_raw();
                raw_blocks.push((raw, last_key, overflow.len() as u64));
                if raw_blocks.len().is_multiple_of(FILTER_BLOCKS) || last {
                    filter_hashes.push(std::mem::take(&mut hashes));
                }
            }
        }

        let compress = |chunk: &mut [BlockParts]| -> Result<()> {
            let mut compressor = zstd::bulk::Compressor::new(1)?;
            for (data, _, _) in chunk {
                check()?;
                *data = checked(compressor.compress(data)?);
            }
            Ok(())
        };
        let encode_filter = |hashes| {
            check()?;
            Partition::build(hashes, true).encode()
        };
        let encoded_filters = if raw_blocks.len() >= 16 {
            let chunk_size = raw_blocks
                .len()
                .div_ceil(rayon::current_num_threads().max(1))
                .max(4);
            let worker = RayonContext::capture();
            let (blocks, filters) = rayon::join(
                || {
                    raw_blocks
                        .par_chunks_mut(chunk_size)
                        .try_for_each(|chunk| worker.run(|| compress(chunk)))
                },
                || {
                    filter_hashes
                        .into_par_iter()
                        .map(|hashes| worker.run(|| encode_filter(hashes)))
                        .collect::<Result<Vec<_>>>()
                },
            );
            blocks?;
            filters?
        } else {
            compress(&mut raw_blocks)?;
            filter_hashes
                .into_iter()
                .map(encode_filter)
                .collect::<Result<Vec<_>>>()?
        };

        let mut index = Index::default();
        let mut data = Vec::new();
        for (compressed, last_key, overflow_end) in raw_blocks {
            let handle = Handle::append(&mut data, &compressed)?;
            index.blocks.push(Fence {
                last: last_key,
                overflow_end,
                handle,
            });
        }
        let mut filters = Vec::new();
        for encoded in encoded_filters {
            index.filters.push(Handle::append(&mut filters, &encoded)?);
        }
        index.pages = index.page_keys().cloned().collect();
        meta.overflow_offset = data.len() as u64;
        data.extend(overflow);
        meta.filter_offset = data.len() as u64;
        meta.filter_len = filters.len() as u64;
        data.extend(filters);
        meta.index_offset = data.len() as u64;
        let encoded = serialize(&index)?;
        meta.index_len = encoded.len() as u64;
        data.extend(encoded);
        data.extend(footer(&meta));
        meta.file_size = data.len() as u64;
        Ok((meta, data))
    }
}

struct Value {
    posting: Posting,
    approximate: bool,
}

fn read_block(bytes: &[u8], meta: &SstMeta, points: &[&Key]) -> Result<Vec<(Key, Value)>> {
    let raw = decompress(bytes, meta.zstd)?;
    let (body, count) = raw.split_at(raw.len().saturating_sub(4));
    let count = u32::from_le_bytes(count.try_into().map_err(invalid)?) as usize;
    let split = body
        .len()
        .checked_sub(count * 4)
        .ok_or_else(|| invalid("restart table"))?;
    let (body, restarts) = body.split_at(split);
    let mut spans = Vec::new();
    if points.is_empty() {
        spans.push(0..body.len());
    } else {
        let mut starts = Vec::with_capacity(count);
        for chunk in restarts.as_chunks::<4>().0 {
            let pos = u32::from_le_bytes(*chunk) as usize;
            let len = *body.get(pos + 1).ok_or_else(|| invalid("restart"))? as usize;
            let key = body
                .get(pos + 2..pos + 2 + len)
                .ok_or_else(|| invalid("restart key"))?;
            starts.push((pos, key));
        }
        let mut previous = None;
        for key in points {
            let end = starts.partition_point(|(_, k)| *k <= key.as_slice());
            if end > 0 && previous != Some(end) {
                spans.push(starts[end - 1].0..starts.get(end).map_or(body.len(), |s| s.0));
            }
            previous = Some(end);
        }
    }
    let mut result = Vec::new();
    for span in spans {
        let mut input = body.get(span).ok_or_else(|| invalid("restart span"))?;
        let mut last = Key::new();
        while !input.is_empty() {
            let header = take(&mut input, 2)?;
            let common = (header[0] & 127) as usize;
            if common > last.len() {
                return Err(invalid("prefix length"));
            }
            last.truncate(common);
            last.extend(take(&mut input, header[1] as usize)?);
            let posting = posting(&mut input, meta.base_block_seq)?;
            let approximate = header[0] & 128 != 0
                || last.len() == MAX_KEY
                || matches!(posting, Posting::Saturated);
            result.push((last.clone(), Value {
                posting,
                approximate,
            }));
        }
    }
    Ok(result)
}

fn read_overflow(bytes: &[u8], count: u32, zstd: bool) -> Result<Vec<u64>> {
    let data = decompress(bytes, zstd)?;
    let bitmap = RoaringTreemap::deserialize_from(data.as_slice())?;
    if bitmap.len() != count as u64 {
        return Err(invalid("overflow cardinality"));
    }
    Ok(bitmap.into_iter().collect())
}

fn saturated(meta: &SstMeta, live: &RoaringTreemap) -> Vec<u64> {
    let lo_hi = (meta.min_block_seq >> 32) as u32;
    let hi_hi = (meta.max_block_seq >> 32) as u32;
    let mut out = Vec::new();
    for (hi, bitmap) in live.bitmaps() {
        if hi < lo_hi {
            continue;
        }
        if hi > hi_hi {
            break;
        }
        let start = if hi == lo_hi {
            meta.min_block_seq as u32
        } else {
            0
        };
        let end = if hi == hi_hi {
            meta.max_block_seq as u32
        } else {
            u32::MAX
        };
        let prefix = u64::from(hi) << 32;
        out.extend(bitmap.range(start..=end).map(|lo| prefix | u64::from(lo)));
    }
    out
}

#[derive(Default)]
pub struct Hits {
    /// True only when *every* witness for this block is exact.
    pub blocks: HashMap<u64, bool>,
    pub data_blocks_read: usize,
    pub overflow_blocks_read: usize,
    pub index_read_bytes: u64,
    pub ssts_pruned_by_filter: usize,
}

impl Hits {
    pub fn insert(&mut self, seq: u64, exact: bool) {
        *self.blocks.entry(seq).or_insert(true) &= exact;
    }

    pub fn merge(&mut self, other: Self) {
        for (seq, exact) in other.blocks {
            self.insert(seq, exact);
        }
        self.data_blocks_read += other.data_blocks_read;
        self.overflow_blocks_read += other.overflow_blocks_read;
        self.index_read_bytes += other.index_read_bytes;
        self.ssts_pruned_by_filter += other.ssts_pruned_by_filter;
    }
}

pub struct Probe<'a> {
    pub storage: DiskCachedStorage,
    pub cache: &'a SecondaryIndexCache,
    pub query: &'a Query,
    pub live: &'a RoaringTreemap,
}

fn filter_points<'a>(
    bytes: Option<&[u8]>,
    points: Vec<(usize, &'a Key)>,
    targets: &mut BTreeMap<usize, Vec<&'a Key>>,
) -> Result<()> {
    let filter = bytes.map(Partition::decode).transpose()?;
    for (block, key) in points {
        if filter
            .as_ref()
            .is_none_or(|f| f.contains(XxHash3_64::oneshot(key)))
        {
            targets.entry(block).or_default().push(key);
        }
    }
    Ok(())
}

impl Probe<'_> {
    async fn region(
        &self,
        cache: &MemCache<LsmBytes>,
        path: &str,
        range: Range<u64>,
        bypass: bool,
        hits: &mut Hits,
    ) -> Result<Option<Bytes>> {
        // A packed filter tail and its first partition share their start.
        let key = format!("{path}#{}-{}", range.start, range.end);
        if let Some(hit) = cache.lookup(&key) {
            return Ok(Some(hit.0.clone()));
        }
        if bypass {
            return Ok(None);
        }
        let bytes = self
            .storage
            .read(cache.kind(), path, Some(range), cache.policy().disk)
            .await?;
        hits.index_read_bytes += bytes.len() as u64;
        cache.fill(&key, LsmBytes(bytes.clone()));
        Ok(Some(bytes))
    }

    pub async fn scan(&self, meta: &SstMeta) -> Result<Hits> {
        let path = &meta.location.0;
        let mut hits = Hits::default();
        // For large IN lists, fetch all adjacent filters together with the
        // fence index. Bound speculative reads by both key count and file.
        let count = match &self.query.plan {
            Plan::Points(keys) => keys
                .partition_point(|k| k <= &meta.max_key)
                .saturating_sub(keys.partition_point(|k| k < &meta.min_key)),
            _ => 0,
        };
        let packed = count >= 16 && meta.filter_len <= (4 << 20).min((count as u64) << 16);
        let start = if packed {
            meta.filter_offset
        } else {
            meta.index_offset
        };
        let end = meta
            .index_offset
            .checked_add(meta.index_len)
            .filter(|end| start < *end && end.checked_add(FOOTER as u64) == Some(meta.file_size))
            .ok_or_else(|| invalid("invalid SST index bounds"))?;
        let bytes = self
            .region(
                if packed {
                    &self.cache.lsm
                } else {
                    &self.cache.lsm_meta
                },
                path,
                start..end,
                false,
                &mut hits,
            )
            .await?
            .unwrap();
        let off = meta
            .index_offset
            .checked_sub(start)
            .ok_or_else(|| invalid("invalid index offset"))? as usize;
        let (filters, encoded) = bytes
            .split_at_checked(off)
            .ok_or_else(|| invalid("short index tail"))?;
        let index = Index::decode(encoded, meta)?;
        let mut targets: BTreeMap<usize, Vec<&Key>> = BTreeMap::new();
        match &self.query.plan {
            Plan::Points(keys) => {
                let index = &index;
                let first = keys.partition_point(|k| k < &meta.min_key);
                let mut groups = BTreeMap::<usize, Vec<(usize, &Key)>>::new();
                for key in keys[first..].iter().take_while(|k| *k <= &meta.max_key) {
                    let block = index.lower_bound(key);
                    if block >= index.blocks.len() {
                        return Err(invalid("missing fence"));
                    }
                    groups
                        .entry(block / FILTER_BLOCKS)
                        .or_default()
                        .push((block, key));
                }
                if packed {
                    for (chunk, points) in groups {
                        let h = index.filters[chunk];
                        let b = filters
                            .get(h.offset as usize..h.range().end as usize)
                            .ok_or_else(|| invalid("short filter"))?;
                        filter_points(Some(b), points, &mut targets)?;
                    }
                    // Group by file position after filtering. Adjacent data
                    // blocks may straddle different filter partitions.
                    let mut reads = FuturesUnordered::new();
                    let mut it = targets.into_iter().peekable();
                    while let Some(&(first, _)) = it.peek() {
                        let limit = index.blocks[first].handle.offset.saturating_add(4 << 20);
                        let mut part = BTreeMap::new();
                        while let Some((i, keys)) =
                            it.next_if(|(i, _)| index.blocks[*i].handle.offset < limit)
                        {
                            part.insert(i, keys);
                        }
                        reads.push(async move {
                            let mut partial = Hits::default();
                            self.read_targets(meta, index, part, 256 << 10, &mut partial)
                                .await?;
                            Result::Ok(partial)
                        });
                        if reads.len() == 8
                            && let Some(partial) = reads.try_next().await?
                        {
                            hits.merge(partial);
                        }
                    }
                    while let Some(partial) = reads.try_next().await? {
                        hits.merge(partial);
                    }
                    if hits.data_blocks_read == 0 {
                        hits.ssts_pruned_by_filter += 1;
                    }
                    return Ok(hits);
                }
                // Independent filter partitions need not pay S3 latency in
                // series for a sparse IN list. The outer scan allows 16 files.
                let mut probes = FuturesUnordered::new();
                for (chunk, points) in groups {
                    probes.push(async move {
                        let mut partial = Hits::default();
                        let mut h = index.filters[chunk];
                        h.offset += meta.filter_offset;
                        let bypass =
                            keys.len() == 1 && h.len >= index.blocks[points[0].0].handle.len;
                        let bytes = self
                            .region(&self.cache.lsm, path, h.range(), bypass, &mut partial)
                            .await?;
                        let mut targets = BTreeMap::new();
                        filter_points(bytes.as_deref(), points, &mut targets)?;
                        self.read_targets(meta, index, targets, 0, &mut partial)
                            .await?;
                        Result::Ok(partial)
                    });
                    if probes.len() == 4
                        && let Some(partial) = probes.try_next().await?
                    {
                        hits.merge(partial);
                    }
                }
                while let Some(partial) = probes.try_next().await? {
                    hits.merge(partial);
                }
                if hits.data_blocks_read == 0 {
                    hits.ssts_pruned_by_filter += 1;
                }
                return Ok(hits);
            }
            Plan::Range(lo, hi) => {
                for i in index.lower_bound(lo)..=(index.lower_bound(hi).min(index.blocks.len() - 1))
                {
                    targets.insert(i, Vec::new());
                }
            }
            Plan::Residual => {
                for i in 0..index.blocks.len() {
                    targets.insert(i, Vec::new());
                }
            }
        }
        self.read_targets(meta, &index, targets, 0, &mut hits)
            .await?;
        Ok(hits)
    }

    async fn read_targets(
        &self,
        meta: &SstMeta,
        index: &Index,
        targets: BTreeMap<usize, Vec<&Key>>,
        max_gap: u64,
        hits: &mut Hits,
    ) -> Result<()> {
        let path = &meta.location.0;
        // Coalesce consecutive misses for ranges and large IN lists. Cache
        // individual blocks so a subsequent point read uses the same entry.
        let mut pending = targets.into_iter().peekable();
        while let Some((i, keys)) = pending.next() {
            let handle = index.blocks[i].handle;
            let key = format!("{path}#{}", handle.offset);
            if let Some(block) = self.cache.lsm.lookup(&key) {
                self.visit(path, meta, &block.0, &keys, hits).await?;
                continue;
            }
            let mut range = handle.range();
            let mut group = vec![(handle, keys)];
            while let Some(&(next, _)) = pending.peek() {
                let handle = index.blocks[next].handle;
                if handle.offset < range.end
                    || handle.offset - range.end > max_gap
                    || handle.range().end - range.start > 4 << 20
                    || self
                        .cache
                        .lsm
                        .lookup(&format!("{path}#{}", handle.offset))
                        .is_some()
                {
                    break;
                }
                range.end = handle.range().end;
                group.push((handle, pending.next().unwrap().1));
            }
            let start = range.start;
            let bytes = self
                .storage
                .read(
                    self.cache.lsm.kind(),
                    path,
                    Some(range),
                    self.cache.lsm.policy().disk,
                )
                .await?;
            hits.index_read_bytes += bytes.len() as u64;
            for (handle, keys) in group {
                let offset = (handle.offset - start) as usize;
                let slice = bytes
                    .get(offset..offset + handle.len as usize)
                    .ok_or_else(|| invalid("short data block"))?;
                // Do not pin a multi-MiB allocation in a single cache entry.
                let block = Bytes::copy_from_slice(slice);
                let key = format!("{path}#{}", handle.offset);
                self.cache.lsm.fill(&key, LsmBytes(block.clone()));
                self.visit(path, meta, &block, &keys, hits).await?;
            }
        }
        Ok(())
    }

    async fn visit(
        &self,
        path: &str,
        meta: &SstMeta,
        bytes: &[u8],
        keys: &[&Key],
        hits: &mut Hits,
    ) -> Result<()> {
        hits.data_blocks_read += 1;
        for (_, value) in self.query.select(read_block(bytes, meta, keys)?)? {
            let seqs = match value.posting {
                Posting::Inline(seqs) => seqs,
                Posting::Saturated => saturated(meta, self.live),
                Posting::Overflow { offset, len, count } => {
                    let handle = Handle { offset, len };
                    if !handle.fits(meta.filter_offset - meta.overflow_offset) {
                        return Err(invalid("overflow bounds"));
                    }
                    let start = meta.overflow_offset + offset;
                    let bytes = self
                        .region(
                            &self.cache.lsm,
                            path,
                            start..start + u64::from(len),
                            false,
                            hits,
                        )
                        .await?
                        .unwrap();
                    hits.overflow_blocks_read += 1;
                    read_overflow(&bytes, count, meta.zstd)?
                }
            };
            for seq in seqs {
                if self.live.contains(seq) {
                    hits.insert(seq, !value.approximate);
                }
            }
        }
        Ok(())
    }
}

/// A merge holds compressed input bytes and one decoded block per cursor.
pub struct Cursor {
    meta: SstMeta,
    bytes: Bytes,
    overflow: Bytes,
    overflow_start: u64,
    fences: std::vec::IntoIter<Fence>,
    rows: std::vec::IntoIter<(Key, Value)>,
}

pub struct Entry {
    pub key: Key,
    pub seqs: Vec<u64>,
    pub approximate: bool,
}

impl Cursor {
    pub fn new(meta: SstMeta, bytes: Bytes) -> Result<Self> {
        if bytes.len() as u64 != meta.file_size || !bytes.ends_with(&footer(&meta)) {
            return Err(invalid("SST footer"));
        }
        let index = Index::decode(
            bytes
                .get(meta.index_offset as usize..bytes.len() - FOOTER)
                .ok_or_else(|| invalid("SST index"))?,
            &meta,
        )?;
        Ok(Self {
            overflow: bytes.slice(meta.overflow_offset as usize..meta.filter_offset as usize),
            overflow_start: 0,
            meta,
            bytes,
            fences: index.blocks.into_iter(),
            rows: Vec::new().into_iter(),
        })
    }

    /// A distributed merge reads only the contiguous block span of its
    /// partition. A boundary block may be shared, never its output keys.
    pub async fn open(
        op: &opendal::Operator,
        meta: SstMeta,
        lo: &[u8],
        hi: &[u8],
    ) -> Result<(Self, u64)> {
        let path = &meta.location.0;
        if lo <= meta.min_key.as_slice() && meta.max_key.as_slice() < hi {
            let data = op.read(path).await?.to_bytes();
            let size = data.len() as u64;
            return Ok((Self::new(meta, data)?, size));
        }
        let bytes = op
            .read_with(path)
            .range(meta.index_offset..meta.file_size)
            .await?
            .to_bytes();
        if !bytes.ends_with(&footer(&meta)) {
            return Err(invalid("SST footer"));
        }
        let mut index = Index::decode(&bytes[..bytes.len() - FOOTER], &meta)?;
        let first = index.lower_bound(lo);
        let end = (index.lower_bound(hi) + 1).min(index.blocks.len());
        let overflow_start = first
            .checked_sub(1)
            .map_or(0, |i| index.blocks[i].overflow_end);
        let mut fences = index.blocks.drain(first..end).collect::<Vec<_>>();
        let start = fences
            .first()
            .ok_or_else(|| invalid("empty merge span"))?
            .handle
            .offset;
        let last = fences.last().unwrap();
        let data = op
            .read_with(path)
            .range(start..last.handle.range().end)
            .await?
            .to_bytes();
        let overflow = if overflow_start == last.overflow_end {
            Bytes::new()
        } else {
            let span =
                meta.overflow_offset + overflow_start..meta.overflow_offset + last.overflow_end;
            op.read_with(path).range(span).await?.to_bytes()
        };
        for f in &mut fences {
            f.handle.offset -= start;
        }
        let size = (data.len() + bytes.len() + overflow.len()) as u64;
        Ok((
            Self {
                meta,
                bytes: data,
                overflow,
                overflow_start,
                fences: fences.into_iter(),
                rows: Vec::new().into_iter(),
            },
            size,
        ))
    }

    pub fn next(&mut self, live: &RoaringTreemap) -> Result<Option<Entry>> {
        loop {
            if let Some((key, value)) = self.rows.next() {
                let seqs = match value.posting {
                    Posting::Inline(seqs) => seqs,
                    Posting::Saturated => saturated(&self.meta, live),
                    Posting::Overflow { offset, len, count } => {
                        let start = offset
                            .checked_sub(self.overflow_start)
                            .ok_or_else(|| invalid("overflow offset"))?
                            as usize;
                        let bytes = self
                            .overflow
                            .get(start..start.saturating_add(len as usize))
                            .ok_or_else(|| invalid("overflow bounds"))?;
                        read_overflow(bytes, count, self.meta.zstd)?
                    }
                };
                return Ok(Some(Entry {
                    key,
                    seqs,
                    approximate: value.approximate,
                }));
            }
            let Some(fence) = self.fences.next() else {
                return Ok(None);
            };
            let range = fence.handle.range();
            let bytes = self
                .bytes
                .get(range.start as usize..range.end as usize)
                .ok_or_else(|| invalid("data bounds"))?;
            self.rows = read_block(bytes, &self.meta, &[])?.into_iter();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_base::runtime::MemStat;
    use databend_common_base::runtime::ThreadTracker;
    use databend_common_exception::ErrorCode;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::Expr;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_functions::local_fn;
    use databend_storages_common_cache::CacheKind;
    use databend_storages_common_cache::CacheManager;
    use databend_storages_common_cache::kinds::secondary_index::Lsm;
    use databend_storages_common_cache::kinds::secondary_index::LsmMeta;
    use databend_storages_common_cache::legacy::LegacyCapacity;
    use databend_storages_common_cache::legacy::LegacyStore;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;
    use crate::io::FuseCaches;
    use crate::secondary_index::lsm::codec::encode;

    fn cache() -> SecondaryIndexCache {
        let store = Arc::new(LegacyStore::new([
            (CacheKind::of::<LsmMeta>(), LegacyCapacity::Bytes(2 << 20)),
            (CacheKind::of::<Lsm>(), LegacyCapacity::Bytes(14 << 20)),
        ]));
        FuseCaches::new(&CacheManager::new(store, None))
            .secondary_index
            .clone()
    }

    fn query(s: &str, range: bool) -> Result<Query> {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "k".into(),
            display_name: "k".into(),
            data_type: DataType::String,
        });
        let value = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::String(s.into()),
            data_type: DataType::String,
        });
        let expr = if range {
            local_fn!("gte").call(vec![column, value])?
        } else {
            local_fn!("eq").call(vec![column, value])?
        };
        Query::new(&expr, DataType::String, FunctionContext::default())
    }

    fn key(s: &str) -> Key {
        encode(Scalar::String(s.into()).as_ref()).unwrap()
    }

    #[test]
    fn reject_incomplete_fence_and_filter_indexes() -> Result<()> {
        let mut builder = Builder::default();
        builder.push(&key("k"), &[1], false);
        let (meta, data) = builder.finish(("bad".into(), 1), || Ok(()))?;
        let mut index = Index::decode(
            &data[meta.index_offset as usize..data.len() - FOOTER],
            &meta,
        )?;
        // The malformed payloads still have valid checksums.
        index.filters[0].offset = u64::MAX;
        assert!(Index::decode(&serialize(&index)?, &meta).is_err());
        index.filters.clear();
        assert!(Index::decode(&serialize(&index)?, &meta).is_err());
        index.blocks.clear();
        assert!(Index::decode(&serialize(&index)?, &meta).is_err());
        Ok(())
    }

    #[test]
    fn reject_inconsistent_page_fences() -> Result<()> {
        let count = PAGE_BLOCKS + 1;
        let mut index = Index {
            blocks: (0..count)
                .map(|i| Fence {
                    last: (i as u32).to_be_bytes().to_vec(),
                    overflow_end: 0,
                    handle: Handle {
                        offset: i as u64,
                        len: 1,
                    },
                })
                .collect(),
            filters: (0..count.div_ceil(FILTER_BLOCKS))
                .map(|i| Handle {
                    offset: i as u64,
                    len: 1,
                })
                .collect(),
            ..Default::default()
        };
        index.pages = index.page_keys().cloned().collect();
        let meta = SstMeta {
            max_key: index.blocks.last().unwrap().last.clone(),
            overflow_offset: count as u64,
            filter_offset: count as u64,
            filter_len: index.filters.len() as u64,
            index_offset: (count + index.filters.len()) as u64,
            ..Default::default()
        };
        Index::decode(&serialize(&index)?, &meta)?;
        index.pages.swap(0, 1);
        assert!(Index::decode(&serialize(&index)?, &meta).is_err());
        Ok(())
    }

    #[test]
    fn parallel_encode_checks_cancellation_under_the_query_tracker() {
        let mut builder = Builder::default();
        for i in 0..24_000u32 {
            let mut key = [i as u8; MAX_KEY];
            key[..4].copy_from_slice(&i.to_be_bytes());
            builder.push(&key, &[1], false);
        }
        let stat = MemStat::create("encode".into());
        let mut payload = ThreadTracker::new_tracking_payload();
        payload.mem_stat = Some(stat.clone());
        let _guard = ThreadTracker::tracking(payload);
        let err = builder
            .finish(("parallel".into(), 1), || {
                if rayon::current_thread_index().is_some() {
                    assert!(Arc::ptr_eq(ThreadTracker::mem_stat().unwrap(), &stat));
                    return Err(ErrorCode::aborting());
                }
                Ok(())
            })
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::ABORTED_QUERY);
    }

    #[tokio::test]
    async fn cold_bypass_and_warm_data() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let mut builder = Builder::default();
        for i in 0..15 {
            builder.push(&key(&format!("{i:02}")), &[i], false);
        }
        let (meta, bytes) = builder.finish(("tiny".into(), 1), || Ok(()))?;
        assert!(meta.filter_len >= meta.overflow_offset);
        op.write("tiny", bytes).await?;
        let probe = Probe {
            storage: DiskCachedStorage::new(op.clone()),
            cache: &cache(),
            query: &query("07", false)?,
            live: &(0..15).collect(),
        };
        let first = probe.scan(&meta).await?;
        assert_eq!(first.blocks, HashMap::from([(7, true)]));
        assert_eq!(
            first.index_read_bytes,
            meta.index_len + meta.overflow_offset
        );
        op.delete("tiny").await?;
        assert_eq!(probe.scan(&meta).await?.index_read_bytes, 0);
        Ok(())
    }

    #[tokio::test]
    async fn restart_seek_overflow_range_and_saturation() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let cache = cache();
        let mut builder = Builder::default();
        for i in 0..21_000 {
            builder.push(&key(&format!("{i:05}")), &[i % 1000], false);
        }
        builder.push(&key("a"), &(0..1000).step_by(2).collect::<Vec<_>>(), false);
        builder.push(&key("b"), &(0..900).collect::<Vec<_>>(), false);
        let long = "z".repeat(33);
        builder.push(&key(&long), &[7], false);
        let (meta, mut bytes) = builder.finish(("base".into(), 1), || Ok(()))?;
        assert_eq!(meta.block_sample.len(), SAMPLE);
        assert!(meta.filter_offset > meta.overflow_offset);
        assert_eq!(footer(&meta).len(), FOOTER);
        op.write("base", bytes.clone()).await?;
        *bytes.last_mut().unwrap() ^= 1;
        assert!(Cursor::new(meta.clone(), bytes.into()).is_err());
        let live = (1..1000).collect::<RoaringTreemap>();
        let point = query("17408", false)?;
        let overflow = query("a", false)?;
        let range = query("b", true)?;
        let truncated = query(&long, false)?;
        let probe = |query| Probe {
            storage: DiskCachedStorage::new(op.clone()),
            cache: &cache,
            query,
            live: &live,
        };
        let hits = probe(&point).scan(&meta).await?;
        assert_eq!(hits.blocks, HashMap::from([(408, true)]));
        assert_eq!(hits.data_blocks_read, 1);
        let hits = probe(&overflow).scan(&meta).await?;
        assert_eq!((hits.overflow_blocks_read, hits.blocks.len()), (1, 499));
        assert!(hits.blocks.values().all(|v| *v));
        let hits = probe(&range).scan(&meta).await?;
        assert_eq!(hits.blocks.len(), 999);
        assert!(hits.blocks.values().all(|v| !*v));
        assert_eq!(hits.overflow_blocks_read, 0);
        assert_eq!(
            probe(&truncated).scan(&meta).await?.blocks,
            HashMap::from([(7, false)])
        );
        let all = query("00000", true)?;
        let hits = probe(&all).scan(&meta).await?;
        assert!(hits.data_blocks_read > 1);
        assert_eq!(hits.blocks.len(), 999);
        assert_eq!(probe(&all).scan(&meta).await?.index_read_bytes, 0);
        let (early, _) = Cursor::open(&op, meta.clone(), &[0], &key("01000")).await?;
        assert!(early.overflow.is_empty());
        let (mut cursor, _) = Cursor::open(&op, meta, &key("20000"), &[2]).await?;
        let mut last = None;
        while let Some(entry) = cursor.next(&live)? {
            last = Some(entry);
        }
        assert!(last.unwrap().approximate);
        Ok(())
    }

    #[tokio::test]
    async fn sparse_sst_does_not_saturate_into_unrelated_live_blocks() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let cache = cache();
        let mut builder = Builder::default();
        // 40 distinct sequences spread across a wide 10,000-block gap.
        let sparse_seqs: Vec<u64> = (0..40).map(|i| i * 250).collect();
        builder.push(&key("hot"), &sparse_seqs, false);
        for (i, &seq) in sparse_seqs.iter().enumerate() {
            builder.push(&key(&format!("k{i:03}")), &[seq], false);
        }
        let (meta, bytes) = builder.finish(("sparse".into(), 1), || Ok(()))?;
        op.write("sparse", bytes).await?;
        let live: RoaringTreemap = (0..=10_000).collect();
        let probe = Probe {
            storage: DiskCachedStorage::new(op),
            cache: &cache,
            query: &query("hot", false)?,
            live: &live,
        };
        let hits = probe.scan(&meta).await?;
        // Must return ONLY the 40 actual blocks, never all 10,001 live blocks!
        assert_eq!(hits.blocks.len(), 40);
        assert!(hits.blocks.values().all(|&exact| exact));
        for &seq in &sparse_seqs {
            assert!(hits.blocks.contains_key(&seq));
        }
        Ok(())
    }

    #[test]
    fn append_sorted_preserves_order_and_associated_counts() -> Result<()> {
        let mut left = Builder::default();
        left.push(&key("a"), &[1, 3], false);
        left.push(&key("b"), &[2], false);
        let mut right = Builder::default();
        right.push_seq(4);
        right.push_seq(2);
        right.finish_posting(&key("c"))?;
        right.push(&key("d"), &[5], false);
        left.append_sorted(right);
        let (meta, bytes) = left.finish(("combined".into(), 1), || Ok(()))?;
        assert_eq!(meta.num_keys, 4);
        assert_eq!(meta.num_postings, 6);
        assert_eq!(meta.min_block_seq, 1);
        assert_eq!(meta.max_block_seq, 5);
        assert_eq!(meta.min_key, key("a"));
        assert_eq!(meta.max_key, key("d"));
        let mut cur = Cursor::new(meta, bytes.into())?;
        let live: RoaringTreemap = (1..=5).collect();
        let mut got = Vec::new();
        while let Some(e) = cur.next(&live)? {
            got.push((e.key, e.seqs));
        }
        assert_eq!(got, vec![
            (key("a"), vec![1, 3]),
            (key("b"), vec![2]),
            (key("c"), vec![2, 4]),
            (key("d"), vec![5]),
        ]);
        Ok(())
    }
}
