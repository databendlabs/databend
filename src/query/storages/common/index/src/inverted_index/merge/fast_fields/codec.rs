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

//! Low-level columnar serialization, reusable worker scratch buffers, and `O(non_null_docs)`
//! source-to-output sparse scatter avoiding per-row `OptionalIndex::rank_if_exists` binary searches.

use std::io;
use std::ops::Range;
use std::sync::Mutex;

use tantivy::columnar::ColumnIndex;
use tantivy::columnar::ColumnType;
use tantivy::columnar::column_index::SerializableColumnIndex;
use tantivy::columnar::column_index::SerializableOptionalIndex;
use tantivy::columnar::column_index::serialize_column_index;
use tantivy::columnar::column_values::CodecType;
use tantivy::columnar::column_values::serialize_u64_based_column_values;

use super::super::sstable::SSTABLE_BLOCK_LEN;
use crate::RowMapping;

/// Matches `tantivy_columnar::format_version::{CURRENT_VERSION, MAGIC_BYTES}`.
pub(super) const COLUMNAR_FOOTER: [u8; 8] = [2, 0, 0, 0, 2, 113, 119, 66];

pub(super) type EncodedColumn = (ColumnType, Vec<u8>);
pub(super) type ColumnCell = Mutex<Option<EncodedColumn>>;

/// Maximum retained capacity per scratch vector between columns so outlier dense columns do not
/// permanently bloat per-thread worker memory.
const SCRATCH_VEC_RETAIN_CAP: usize = 256 * 1024;

pub(super) struct WorkerScratch {
    pub(super) decomp: zstd::bulk::Decompressor<'static>,
    pub(super) comp: zstd::bulk::Compressor<'static>,
    pub(super) comp_buf: Vec<u8>,
    pub(super) u64_vals: Vec<u64>,
    pub(super) non_null_rows: Vec<u32>,
    pub(super) start_offsets: Vec<u32>,
    pub(super) scatter_buckets: Vec<Vec<(u32, u64)>>,
    pub(super) radix_tmp: Vec<(u32, u64)>,
}

impl WorkerScratch {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self {
            decomp: zstd::bulk::Decompressor::new()?,
            comp: zstd::bulk::Compressor::new(3)?,
            comp_buf: Vec::with_capacity(SSTABLE_BLOCK_LEN * 2),
            u64_vals: Vec::new(),
            non_null_rows: Vec::new(),
            start_offsets: Vec::new(),
            scatter_buckets: Vec::new(),
            radix_tmp: Vec::new(),
        })
    }

    pub(super) fn prepare_scatter_buckets(&mut self, batch_len: usize) {
        if self.scatter_buckets.len() < batch_len {
            self.scatter_buckets.resize_with(batch_len, Vec::new);
        }
        for b in &mut self.scatter_buckets[..batch_len] {
            b.clear();
            if b.capacity() > SCRATCH_VEC_RETAIN_CAP {
                b.shrink_to(SCRATCH_VEC_RETAIN_CAP);
            }
        }
        if self.radix_tmp.capacity() > SCRATCH_VEC_RETAIN_CAP {
            self.radix_tmp.clear();
            self.radix_tmp.shrink_to(SCRATCH_VEC_RETAIN_CAP);
        }
    }
}

pub(super) fn serialize_u64_column(
    num_rows: u32,
    non_null_rows: &[u32],
    start_offsets: &[u32],
    is_multivalued: bool,
    values: &[u64],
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
        out.extend_from_slice(opt_payload);
        serialize_u64_based_column_values(
            &start_offsets,
            &[CodecType::Bitpacked, CodecType::Linear],
            out,
        )?;
        out.extend_from_slice(&(opt_payload.len() as u32).to_le_bytes());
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
    let idx_len = (out.len() - idx_start) as u32;
    serialize_u64_based_column_values(
        &values,
        &[CodecType::Bitpacked, CodecType::BlockwiseLinear],
        out,
    )?;
    out.extend_from_slice(&idx_len.to_le_bytes());
    Ok(())
}

#[inline]
pub(super) fn is_single_valued_index(index: &ColumnIndex) -> bool {
    matches!(
        index,
        ColumnIndex::Empty { .. } | ColumnIndex::Full | ColumnIndex::Optional(_)
    )
}

/// Scatters non-null values of one single-valued (`Empty` / `Full` / `Optional`) source column
/// directly into `buckets[0..batch_len]` in `O(non_null_docs)` sequential time without calling
/// `OptionalIndex::rank_if_exists`.
#[inline]
pub(super) fn scatter_single_valued_source(
    source: usize,
    index: &ColumnIndex,
    mapping: &RowMapping,
    output_range: &Range<usize>,
    buckets: &mut [Vec<(u32, u64)>],
    mut value_at: impl FnMut(usize, u32) -> u64,
) {
    let (batch_start, batch_len) = (output_range.start, output_range.len());
    if let Some(single_out) = mapping.single_output(source) {
        let Some(local) = single_out
            .checked_sub(batch_start)
            .filter(|&l| l < batch_len)
        else {
            return;
        };
        let bucket = &mut buckets[local];
        match index {
            ColumnIndex::Empty { .. } => {}
            ColumnIndex::Full => {
                let src_rows = mapping.source_rows(source);
                bucket.reserve(src_rows as usize);
                for row in 0..src_rows {
                    let (_, dest_row) = mapping.destination(source, row);
                    bucket.push((dest_row, value_at(local, row)));
                }
            }
            ColumnIndex::Optional(opt) => {
                bucket.reserve(opt.num_non_nulls() as usize);
                for (vi, row) in opt.iter_non_null_docs().enumerate() {
                    let (_, dest_row) = mapping.destination(source, row);
                    bucket.push((dest_row, value_at(local, vi as u32)));
                }
            }
            ColumnIndex::Multivalued(_) => {
                unreachable!("multivalued columns take the origins path")
            }
        }
        return;
    }

    match index {
        ColumnIndex::Empty { .. } => {}
        ColumnIndex::Full => {
            for row in 0..mapping.source_rows(source) {
                let (out_ord, dest_row) = mapping.destination(source, row);
                if let Some(local) = (out_ord as usize)
                    .checked_sub(batch_start)
                    .filter(|&l| l < batch_len)
                {
                    buckets[local].push((dest_row, value_at(local, row)));
                }
            }
        }
        ColumnIndex::Optional(opt) => {
            for (vi, row) in opt.iter_non_null_docs().enumerate() {
                let (out_ord, dest_row) = mapping.destination(source, row);
                if let Some(local) = (out_ord as usize)
                    .checked_sub(batch_start)
                    .filter(|&l| l < batch_len)
                {
                    buckets[local].push((dest_row, value_at(local, vi as u32)));
                }
            }
        }
        ColumnIndex::Multivalued(_) => unreachable!("multivalued columns take the origins path"),
    }
}

/// Sorts `(dest_row, val)` pairs by unique `dest_row` in ascending order, skipping work when
/// already ordered and using 8-bit LSD radix sort for larger slices.
pub(super) fn sort_dest_pairs(
    pairs: &mut Vec<(u32, u64)>,
    radix_tmp: &mut Vec<(u32, u64)>,
    max_row: u32,
) {
    let n = pairs.len();
    if n <= 1 || pairs.is_sorted_by_key(|&(r, _)| r) {
        return;
    }
    if n < 256 {
        pairs.sort_unstable_by_key(|&(r, _)| r);
        return;
    }
    let passes = if max_row <= 0xFFFF {
        2
    } else if max_row <= 0xFF_FFFF {
        3
    } else {
        4
    };
    radix_tmp.resize(n, (0, 0));
    for pass in 0..passes {
        let shift = pass * 8;
        let mut counts = [0u32; 256];
        for &(row, _) in pairs.iter() {
            counts[((row >> shift) & 0xFF) as usize] += 1;
        }
        let mut sum = 0u32;
        for c in &mut counts {
            let cnt = *c;
            *c = sum;
            sum += cnt;
        }
        for &item in pairs.iter() {
            let b = ((item.0 >> shift) & 0xFF) as usize;
            let dst = counts[b] as usize;
            counts[b] = (dst + 1) as u32;
            radix_tmp[dst] = item;
        }
        std::mem::swap(pairs, radix_tmp);
    }
}

pub(super) fn unpack_sorted_pairs(
    pairs: &[(u32, u64)],
    non_null_rows: &mut Vec<u32>,
    u64_vals: &mut Vec<u64>,
) {
    non_null_rows.clear();
    u64_vals.clear();
    non_null_rows.reserve(pairs.len());
    u64_vals.reserve(pairs.len());
    for &(row, val) in pairs {
        non_null_rows.push(row);
        u64_vals.push(val);
    }
}
