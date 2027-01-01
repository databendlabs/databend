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

/// Maximum `(dest_row, u64)` pairs buffered in `WorkerScratch` per column (`256K * 16 B = 4 MiB`
/// in `scatter_buckets` plus at most `4 MiB` in `radix_tmp`). Columns exceeding this cap fall back
/// to the row-ordered per-output path so `threads` concurrent workers stay bounded (`<= 8 MiB/worker`).
pub(super) const MAX_SCATTER_PAIRS_PER_WORKER: usize = 256 * 1024;
const SCRATCH_VEC_RETAIN_CAP: usize = MAX_SCATTER_PAIRS_PER_WORKER;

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
        self.scatter_buckets.resize_with(batch_len, Vec::new);
        let per_bucket_cap = (SCRATCH_VEC_RETAIN_CAP / batch_len.max(1)).max(64);
        for b in &mut self.scatter_buckets {
            b.clear();
            if b.capacity() > per_bucket_cap {
                b.shrink_to(per_bucket_cap);
            }
        }
        if self.radix_tmp.capacity() > SCRATCH_VEC_RETAIN_CAP {
            self.radix_tmp.clear();
            self.radix_tmp.shrink_to(SCRATCH_VEC_RETAIN_CAP);
        }
    }

    /// Sorts `self.scatter_buckets[bucket_idx]` by `dest_row`, appends the serialized
    /// single-valued u64 column to `out`, and trims excess bucket capacity immediately.
    /// Returns `false` if the bucket had no values.
    pub(super) fn serialize_scattered_bucket(
        &mut self,
        bucket_idx: usize,
        out_rows: u32,
        out: &mut Vec<u8>,
    ) -> io::Result<bool> {
        if self.scatter_buckets[bucket_idx].is_empty() {
            return Ok(false);
        }
        sort_dest_pairs(
            &mut self.scatter_buckets[bucket_idx],
            &mut self.radix_tmp,
            out_rows,
        );
        unpack_sorted_pairs(
            &self.scatter_buckets[bucket_idx],
            &mut self.non_null_rows,
            &mut self.u64_vals,
        );
        let per_bucket_cap = (SCRATCH_VEC_RETAIN_CAP / self.scatter_buckets.len().max(1)).max(64);
        let bucket = &mut self.scatter_buckets[bucket_idx];
        bucket.clear();
        if bucket.capacity() > per_bucket_cap {
            bucket.shrink_to(per_bucket_cap);
        }
        serialize_u64_column(
            out_rows,
            &self.non_null_rows,
            &[],
            false,
            &self.u64_vals,
            out,
        )?;
        Ok(true)
    }

    /// Collects row-ordered (potentially multivalued) u64 values across `out_origins` and
    /// appends the serialized u64 column to `out` when `write_if_empty` or non-empty.
    pub(super) fn serialize_origins_u64(
        &mut self,
        out_origins: &[tantivy::columnar::RowAddr],
        write_if_empty: bool,
        out: &mut Vec<u8>,
        mut push_row_vals: impl FnMut(tantivy::columnar::RowAddr, &mut Vec<u64>),
    ) -> io::Result<bool> {
        self.u64_vals.clear();
        self.non_null_rows.clear();
        self.start_offsets.clear();
        let mut mv = false;
        for (dest_row, &addr) in out_origins.iter().enumerate() {
            let before = self.u64_vals.len();
            push_row_vals(addr, &mut self.u64_vals);
            let count = self.u64_vals.len() - before;
            if count == 0 {
                continue;
            }
            if count > 1 && !mv {
                self.start_offsets
                    .extend(0..self.non_null_rows.len() as u32);
                mv = true;
            }
            if mv {
                self.start_offsets.push(before as u32);
            }
            self.non_null_rows.push(dest_row as u32);
        }
        if self.u64_vals.is_empty() && !write_if_empty {
            return Ok(false);
        }
        if mv {
            self.start_offsets.push(self.u64_vals.len() as u32);
        }
        serialize_u64_column(
            out_origins.len() as u32,
            &self.non_null_rows,
            &self.start_offsets,
            mv,
            &self.u64_vals,
            out,
        )?;
        Ok(true)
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

/// Upper bound on non-null values `source` can contribute to `output_range` when `index` is
/// single-valued, or `None` when `index` is multivalued.
#[inline]
pub(super) fn batch_single_valued_non_nulls(
    source: usize,
    index: &ColumnIndex,
    mapping: &RowMapping,
    output_range: &Range<usize>,
) -> Option<usize> {
    if !mapping.has_rows_in_range(source, output_range.clone()) {
        return is_single_valued_index(index).then_some(0);
    }
    match index {
        ColumnIndex::Empty { .. } => Some(0),
        ColumnIndex::Full => Some(mapping.source_rows(source) as usize),
        ColumnIndex::Optional(opt) => Some(opt.num_non_nulls() as usize),
        ColumnIndex::Multivalued(_) => None,
    }
}

/// Visits `(local_output, dest_row, val_idx)` for every non-null value of `index` landing in
/// `output_range`, traversing `ColumnIndex::Optional` sequentially via `iter_non_null_docs()`.
#[inline]
pub(super) fn visit_non_null_destinations(
    source: usize,
    index: &ColumnIndex,
    mapping: &RowMapping,
    output_range: &Range<usize>,
    mut on_value: impl FnMut(usize, u32, u32),
) {
    if !mapping.has_rows_in_range(source, output_range.clone()) {
        return;
    }
    let (batch_start, batch_len) = (output_range.start, output_range.len());
    let mut emit = |row: u32, vi: u32| {
        let (out_ord, dest_row) = mapping.destination(source, row);
        if out_ord != u32::MAX
            && let Some(local) = (out_ord as usize)
                .checked_sub(batch_start)
                .filter(|&l| l < batch_len)
        {
            on_value(local, dest_row, vi);
        }
    };
    match index {
        ColumnIndex::Empty { .. } => {}
        ColumnIndex::Full => {
            for row in 0..mapping.source_rows(source) {
                emit(row, row);
            }
        }
        ColumnIndex::Optional(opt) => {
            for (vi, row) in opt.iter_non_null_docs().enumerate() {
                emit(row, vi as u32);
            }
        }
        ColumnIndex::Multivalued(_) => {
            for row in 0..mapping.source_rows(source) {
                let range = index.value_row_ids(row);
                if !range.is_empty() {
                    let (out_ord, dest_row) = mapping.destination(source, row);
                    if let Some(local) = (out_ord as usize)
                        .checked_sub(batch_start)
                        .filter(|&l| l < batch_len)
                    {
                        for vi in range {
                            on_value(local, dest_row, vi);
                        }
                    }
                }
            }
        }
    }
}

/// Scatters non-null values of one single-valued (`Empty` / `Full` / `Optional`) source column
/// directly into `buckets[0..batch_len]` in `O(non_null_docs)` sequential time.
#[inline]
pub(super) fn scatter_single_valued_source(
    source: usize,
    index: &ColumnIndex,
    mapping: &RowMapping,
    output_range: &Range<usize>,
    buckets: &mut [Vec<(u32, u64)>],
    mut value_at: impl FnMut(usize, u32) -> u64,
) {
    debug_assert!(is_single_valued_index(index));
    if let Some(single_out) = mapping.single_output(source)
        && let Some(local) = single_out
            .checked_sub(output_range.start)
            .filter(|&l| l < output_range.len())
    {
        let reserve = match index {
            ColumnIndex::Empty { .. } => 0,
            ColumnIndex::Full => mapping.source_rows(source) as usize,
            ColumnIndex::Optional(opt) => opt.num_non_nulls() as usize,
            ColumnIndex::Multivalued(_) => 0,
        };
        buckets[local].reserve(reserve);
    }
    visit_non_null_destinations(
        source,
        index,
        mapping,
        output_range,
        |local, dest_row, vi| {
            buckets[local].push((dest_row, value_at(local, vi)));
        },
    );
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
