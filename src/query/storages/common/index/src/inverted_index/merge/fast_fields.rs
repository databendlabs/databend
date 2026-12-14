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

//! Single-pass, multi-output, column-parallel fast-field merge (byte-identical `.fast` output).
//!
//! String/bytes dictionary columns use a single loser-tree pass across all outputs with reused
//! Zstd SSTable contexts (`sstable.rs`) and zero-HashMap routing (`SingleWord` bitset for
//! `O <= 64`, sparse CSR for `O > 64`). Primitive columns delegate per-output encoding directly
//! to Tantivy's `ColumnarWriter`.

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::Mutex;

use tantivy::Directory;
use tantivy::HasLen;
use tantivy::columnar::BytesColumn;
use tantivy::columnar::ColumnIndex;
use tantivy::columnar::ColumnType;
use tantivy::columnar::ColumnarReader;
use tantivy::columnar::ColumnarWriter;
use tantivy::columnar::DynamicColumn;
use tantivy::columnar::DynamicColumnHandle;
use tantivy::columnar::MonotonicallyMappableToU64;
use tantivy::columnar::NumericalValue;
use tantivy::columnar::RowAddr;
use tantivy::columnar::column_index::SerializableColumnIndex;
use tantivy::columnar::column_index::SerializableOptionalIndex;
use tantivy::columnar::column_index::serialize_column_index;
use tantivy::columnar::column_values::CodecType;
use tantivy::columnar::column_values::serialize_u64_based_column_values;
use tantivy::directory::OwnedBytes;
use tantivy::index::SegmentComponent;
use tantivy_sstable::Dictionary;
use tantivy_sstable::RangeSSTable;

use super::MergeInterruptCheck;
use super::engine::parallel_map;
use super::source::MergeSourceReader;
use super::sstable::FastVoidSstableReader;
use super::sstable::FastVoidSstableWriter;
use super::sstable::KeyLoserTree;
use super::sstable::SSTABLE_BLOCK_LEN;
use crate::RowMapping;

/// Matches `tantivy_columnar::format_version::{CURRENT_VERSION, MAGIC_BYTES}`.
const COLUMNAR_FOOTER: [u8; 8] = [2, 0, 0, 0, 2, 113, 119, 66];

/// Variant order matches `ColumnType::to_code()` so `BTreeMap` yields exact `RangeSSTable` order.
#[derive(Copy, Clone, Eq, PartialOrd, Ord, PartialEq, Debug)]
enum ColumnTypeCategory {
    Numerical,
    Bytes,
    Str,
    Bool,
    IpAddr,
    DateTime,
}

impl From<ColumnType> for ColumnTypeCategory {
    fn from(ct: ColumnType) -> Self {
        match ct {
            ColumnType::I64 | ColumnType::U64 | ColumnType::F64 => Self::Numerical,
            ColumnType::Bytes => Self::Bytes,
            ColumnType::Str => Self::Str,
            ColumnType::Bool => Self::Bool,
            ColumnType::IpAddr => Self::IpAddr,
            ColumnType::DateTime => Self::DateTime,
        }
    }
}

/// Per-source routing `(old_term_ord, output) -> new_term_ord`.
/// `SingleWord` packs a `u64` bitmask per term for `O <= 64`; `Sparse` uses CSR for `O > 64`.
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
            Self::SingleWord { bits, .. } => bits[term_ord] |= 1u64 << output,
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
                bits[..num_terms].iter_mut().for_each(|m| *m |= bit);
            }
            Self::Sparse { full_output, .. } => *full_output = Some(output as u32),
        }
    }

    fn finalize_layout(&mut self) {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let mut total = 0usize;
                for (t, &m) in bits.iter().enumerate() {
                    if m & m.wrapping_sub(1) != 0 {
                        single_or_offset[t] = total as u32;
                        total += m.count_ones() as usize;
                    }
                }
                *multi_ords = vec![0u32; total];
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
                    let rank = (m & ((1u64 << output) - 1)).count_ones() as usize;
                    multi_ords[single_or_offset[term_ord] as usize + rank] = new_ord;
                }
            }
            Self::Sparse {
                full_output,
                offsets,
                outputs,
                new_ords,
                ..
            } => {
                let o32 = output as u32;
                if let Some(full) = *full_output {
                    if full == o32 {
                        new_ords[term_ord] = new_ord;
                    }
                    return;
                }
                let start = offsets[term_ord] as usize;
                let slice = &outputs[start..offsets[term_ord + 1] as usize];
                if slice.len() == 1 {
                    if slice[0] == o32 {
                        new_ords[start] = new_ord;
                    }
                } else if let Ok(pos) = slice.binary_search(&o32) {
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
                    let rank = (m & ((1u64 << output) - 1)).count_ones() as usize;
                    u64::from(multi_ords[single_or_offset[term_ord] as usize + rank])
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
                let slice = &outputs[start..offsets[term_ord + 1] as usize];
                let pos = if slice.len() == 1 {
                    0
                } else {
                    slice.binary_search(&(output as u32)).unwrap()
                };
                u64::from(new_ords[start + pos])
            }
        }
    }
}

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

struct WorkerScratch {
    decomp: zstd::bulk::Decompressor<'static>,
    comp: zstd::bulk::Compressor<'static>,
    comp_buf: Vec<u8>,
    u64_vals: Vec<u64>,
    non_null_rows: Vec<u32>,
    start_offsets: Vec<u32>,
}

impl WorkerScratch {
    fn new() -> io::Result<Self> {
        Ok(Self {
            decomp: zstd::bulk::Decompressor::new()?,
            comp: zstd::bulk::Compressor::new(3)?,
            comp_buf: Vec::with_capacity(SSTABLE_BLOCK_LEN * 2),
            u64_vals: Vec::new(),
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

fn merge_dict_column_all_outputs(
    column_type: ColumnType,
    handles: &[Option<DynamicColumnHandle>],
    mapping: &RowMapping,
    output_range: Range<usize>,
    origins: &[Vec<RowAddr>],
    scratch: &mut WorkerScratch,
) -> io::Result<Vec<Option<EncodedColumn>>> {
    let (num_sources, batch_start, batch_len) =
        (handles.len(), output_range.start, output_range.len());
    let mut results: Vec<Option<EncodedColumn>> = vec![None; batch_len];
    let mut cols: Vec<Option<BytesColumn>> = Vec::with_capacity(num_sources);
    for h in handles {
        let Some(h) = h else {
            cols.push(None);
            continue;
        };
        let col = match h.open()? {
            DynamicColumn::Str(s) => BytesColumn::from(s),
            DynamicColumn::Bytes(b) => b,
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("expected Str/Bytes, got {:?}", other.column_type()),
                ));
            }
        };
        cols.push((col.ords().values.num_vals() > 0).then_some(col));
    }

    // Pass 1: record which batch-local outputs reference each `(source, old_term_ord)`.
    let mut output_active = vec![false; batch_len];
    let mut routing: Vec<Option<SourceTermRouting>> = Vec::with_capacity(num_sources);
    let mut readers = Vec::new();
    for (s, col_opt) in cols.iter().enumerate() {
        let Some(col) = col_opt else {
            routing.push(None);
            continue;
        };
        let (num_terms, src_rows) = (col.num_terms(), mapping.source_rows(s));
        if src_rows == 0 {
            routing.push(None);
            continue;
        }
        let mut route = SourceTermRouting::new(num_terms, batch_len);
        let mut any = false;
        if let Some(o) = mapping.single_output(s) {
            if let Some(local) = o.checked_sub(batch_start).filter(|&l| l < batch_len) {
                route.mark_all_terms(num_terms, local);
                output_active[local] = true;
                any = true;
            }
        } else {
            let ords = col.ords();
            match &ords.index {
                ColumnIndex::Empty { .. } => {}
                ColumnIndex::Full => {
                    for row in 0..src_rows {
                        let out = mapping.destination(s, row).0 as usize;
                        if let Some(local) = out.checked_sub(batch_start).filter(|&l| l < batch_len)
                        {
                            route.mark(ords.values.get_val(row) as usize, local);
                            output_active[local] = true;
                            any = true;
                        }
                    }
                }
                ColumnIndex::Optional(opt) => {
                    for (vi, row) in opt.iter_non_null_docs().enumerate() {
                        let out = mapping.destination(s, row).0 as usize;
                        if let Some(local) = out.checked_sub(batch_start).filter(|&l| l < batch_len)
                        {
                            route.mark(ords.values.get_val(vi as u32) as usize, local);
                            output_active[local] = true;
                            any = true;
                        }
                    }
                }
                _ => {
                    for row in 0..src_rows {
                        let range = ords.index.value_row_ids(row);
                        if !range.is_empty() {
                            let out = mapping.destination(s, row).0 as usize;
                            if let Some(local) =
                                out.checked_sub(batch_start).filter(|&l| l < batch_len)
                            {
                                output_active[local] = true;
                                any = true;
                                for vi in range {
                                    route.mark(ords.values.get_val(vi) as usize, local);
                                }
                            }
                        }
                    }
                }
            }
        }
        if any {
            route.finalize_layout();
            readers.push(FastVoidSstableReader::open(s, col)?);
            routing.push(Some(route));
        } else {
            routing.push(None);
        }
    }
    if !output_active.iter().any(|&a| a) {
        return Ok(results);
    }

    // Pass 2: single-pass loser-tree dictionary merge across active batch outputs.
    let mut writers: Vec<Option<FastVoidSstableWriter>> = output_active
        .iter()
        .map(|&a| a.then(FastVoidSstableWriter::new))
        .collect();
    let mut active_outputs = Vec::new();
    let mut tree = KeyLoserTree::new(readers, 0, &mut scratch.decomp)?;
    while tree.advance(&mut scratch.decomp)? {
        let (key, matches) = (tree.key(), tree.matches());
        active_outputs.clear();
        if batch_len <= 64 {
            let mut mask = 0u64;
            for &(s, old_ord) in matches {
                if let Some(SourceTermRouting::SingleWord { bits, .. }) = routing[s].as_ref() {
                    mask |= bits[old_ord as usize];
                }
            }
            while mask != 0 {
                active_outputs.push(mask.trailing_zeros());
                mask &= mask - 1;
            }
        } else {
            for &(s, old_ord) in matches {
                if let Some(SourceTermRouting::Sparse {
                    full_output,
                    offsets,
                    outputs,
                    ..
                }) = routing[s].as_ref()
                {
                    if let Some(full) = *full_output {
                        active_outputs.push(full);
                    } else {
                        let o = old_ord as usize;
                        active_outputs.extend_from_slice(
                            &outputs[offsets[o] as usize..offsets[o + 1] as usize],
                        );
                    }
                }
            }
            active_outputs.sort_unstable();
            active_outputs.dedup();
        }
        for &out_u32 in &active_outputs {
            let out = out_u32 as usize;
            let writer = writers[out].as_mut().unwrap();
            let new_ord = writer.num_terms();
            writer.insert(key, &mut scratch.comp, &mut scratch.comp_buf)?;
            for &(s, old_ord) in matches {
                if let Some(route) = routing[s].as_mut() {
                    route.try_set_new_ord(old_ord as usize, out, new_ord);
                }
            }
        }
    }

    // Pass 3: finish dictionaries and serialize remapped `term_ord` columns per output.
    for (o, writer_opt) in writers.into_iter().enumerate() {
        let Some(writer) = writer_opt else {
            continue;
        };
        let mut col_bytes = writer.finish(&mut scratch.comp, &mut scratch.comp_buf)?;
        let dict_len = col_bytes.len() as u32;
        let out_origins = &origins[o];
        scratch.u64_vals.clear();
        scratch.non_null_rows.clear();
        scratch.start_offsets.clear();
        let mut mv = false;
        for (dest_row, &addr) in out_origins.iter().enumerate() {
            let before = scratch.u64_vals.len();
            let s = addr.segment_ord as usize;
            if let (Some(col), Some(route)) = (cols[s].as_ref(), routing[s].as_ref()) {
                let values = &col.ords().values;
                for vi in col.ords().index.value_row_ids(addr.row_id) {
                    scratch
                        .u64_vals
                        .push(route.get_new_ord(values.get_val(vi) as usize, o));
                }
            }
            let count = scratch.u64_vals.len() - before;
            if count == 0 {
                continue;
            }
            if count > 1 && !mv {
                scratch
                    .start_offsets
                    .extend(0..scratch.non_null_rows.len() as u32);
                mv = true;
            }
            if mv {
                scratch.start_offsets.push(before as u32);
            }
            scratch.non_null_rows.push(dest_row as u32);
        }
        if mv {
            scratch.start_offsets.push(scratch.u64_vals.len() as u32);
        }
        serialize_u64_column(
            out_origins.len() as u32,
            &scratch.non_null_rows,
            &scratch.start_offsets,
            mv,
            &scratch.u64_vals,
            &mut col_bytes,
        )?;
        col_bytes.extend_from_slice(&dict_len.to_le_bytes());
        results[o] = Some((column_type, col_bytes));
    }
    Ok(results)
}

/// Merges a primitive column (`I64`/`U64`/`F64`/`Bool`/`DateTime`/`IpAddr`) across `origins`.
/// Homogeneous u64-mappable columns serialize directly via [`serialize_u64_column`] (zero
/// `ColumnarWriter` / `ColumnarReader` round-trip); mixed numerical types and `IpAddr` delegate to
/// Tantivy's `ColumnarWriter` for exact numerical coercion and u128 codec parity.
fn merge_primitive_column_all_outputs(
    handles: &[Option<DynamicColumnHandle>],
    origins: &[Vec<RowAddr>],
    scratch: &mut WorkerScratch,
) -> io::Result<Vec<Option<EncodedColumn>>> {
    let raw_cols: Vec<Option<DynamicColumn>> = handles
        .iter()
        .map(|h| {
            let Some(h) = h else { return Ok(None) };
            let col = h.open()?;
            Ok((col.num_values() > 0).then_some(col))
        })
        .collect::<io::Result<_>>()?;
    let mut results: Vec<Option<EncodedColumn>> = vec![None; origins.len()];
    let mut uniform_type: Option<ColumnType> = None;
    let mut mixed = false;
    for col in raw_cols.iter().flatten() {
        let ct = col.column_type();
        match uniform_type {
            None => uniform_type = Some(ct),
            Some(prev) if prev != ct => {
                mixed = true;
                break;
            }
            Some(_) => {}
        }
    }
    let Some(first_type) = uniform_type else {
        return Ok(results);
    };

    if !mixed
        && matches!(
            first_type,
            ColumnType::I64
                | ColumnType::U64
                | ColumnType::F64
                | ColumnType::Bool
                | ColumnType::DateTime
        )
    {
        for (o, out_origins) in origins.iter().enumerate() {
            scratch.u64_vals.clear();
            scratch.non_null_rows.clear();
            scratch.start_offsets.clear();
            let mut mv = false;
            for (dest_row, &addr) in out_origins.iter().enumerate() {
                let Some(col) = raw_cols[addr.segment_ord as usize].as_ref() else {
                    continue;
                };
                let range = col.column_index().value_row_ids(addr.row_id);
                if range.is_empty() {
                    continue;
                }
                let before = scratch.u64_vals.len();
                match col {
                    DynamicColumn::I64(c) => {
                        range.for_each(|vi| scratch.u64_vals.push(c.values.get_val(vi).to_u64()))
                    }
                    DynamicColumn::U64(c) => {
                        range.for_each(|vi| scratch.u64_vals.push(c.values.get_val(vi).to_u64()))
                    }
                    DynamicColumn::F64(c) => {
                        range.for_each(|vi| scratch.u64_vals.push(c.values.get_val(vi).to_u64()))
                    }
                    DynamicColumn::Bool(c) => {
                        range.for_each(|vi| scratch.u64_vals.push(c.values.get_val(vi).to_u64()))
                    }
                    DynamicColumn::DateTime(c) => {
                        range.for_each(|vi| scratch.u64_vals.push(c.values.get_val(vi).to_u64()))
                    }
                    _ => unreachable!(),
                }
                let count = scratch.u64_vals.len() - before;
                if count > 1 && !mv {
                    scratch
                        .start_offsets
                        .extend(0..scratch.non_null_rows.len() as u32);
                    mv = true;
                }
                if mv {
                    scratch.start_offsets.push(before as u32);
                }
                scratch.non_null_rows.push(dest_row as u32);
            }
            if scratch.u64_vals.is_empty() {
                continue;
            }
            if mv {
                scratch.start_offsets.push(scratch.u64_vals.len() as u32);
            }
            let mut col_bytes = Vec::new();
            serialize_u64_column(
                out_origins.len() as u32,
                &scratch.non_null_rows,
                &scratch.start_offsets,
                mv,
                &scratch.u64_vals,
                &mut col_bytes,
            )?;
            results[o] = Some((first_type, col_bytes));
        }
        return Ok(results);
    }

    let mut buf = Vec::new();
    for (o, out_origins) in origins.iter().enumerate() {
        let mut writer = ColumnarWriter::default();
        let mut any = false;
        for (dest_row, &addr) in out_origins.iter().enumerate() {
            let Some(col) = raw_cols[addr.segment_ord as usize].as_ref() else {
                continue;
            };
            let range = col.column_index().value_row_ids(addr.row_id);
            if range.is_empty() {
                continue;
            }
            any = true;
            let row = dest_row as u32;
            match col {
                DynamicColumn::I64(c) => range.for_each(|vi| {
                    writer.record_numerical(row, "c", NumericalValue::I64(c.values.get_val(vi)))
                }),
                DynamicColumn::U64(c) => range.for_each(|vi| {
                    writer.record_numerical(row, "c", NumericalValue::U64(c.values.get_val(vi)))
                }),
                DynamicColumn::F64(c) => range.for_each(|vi| {
                    writer.record_numerical(row, "c", NumericalValue::F64(c.values.get_val(vi)))
                }),
                DynamicColumn::Bool(c) => {
                    range.for_each(|vi| writer.record_bool(row, "c", c.values.get_val(vi)))
                }
                DynamicColumn::DateTime(c) => {
                    range.for_each(|vi| writer.record_datetime(row, "c", c.values.get_val(vi)))
                }
                DynamicColumn::IpAddr(c) => {
                    range.for_each(|vi| writer.record_ip_addr(row, "c", c.values.get_val(vi)))
                }
                _ => {}
            }
        }
        if !any {
            continue;
        }
        buf.clear();
        writer.serialize(out_origins.len() as u32, &mut buf)?;
        let reader = ColumnarReader::open(buf.clone())?;
        if let Some((_, handle)) = reader.iter_columns()?.next() {
            let bytes = handle.file_slice().read_bytes()?.as_slice().to_vec();
            results[o] = Some((handle.column_type(), bytes));
        }
    }
    Ok(results)
}

/// Groups the columns of the sources by name and type category, keeping source ordinals;
/// a `None` source has no column.
fn group_columns(columnars: &[Option<ColumnarReader>]) -> io::Result<Vec<ColumnGroup>> {
    let mut map: BTreeMap<(String, ColumnTypeCategory), Vec<Option<DynamicColumnHandle>>> =
        BTreeMap::new();
    for (s, reader) in columnars.iter().enumerate() {
        let Some(reader) = reader else {
            continue;
        };
        for (name, handle) in reader.iter_columns()? {
            let cat = ColumnTypeCategory::from(handle.column_type());
            map.entry((name, cat))
                .or_insert_with(|| vec![None; columnars.len()])[s] = Some(handle);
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

fn build_origins_for_range(mapping: &RowMapping, output_range: Range<usize>) -> Vec<Vec<RowAddr>> {
    output_range
        .map(|o| {
            let mut origins = Vec::with_capacity(mapping.output_rows(o) as usize);
            for l in mapping.output_lineage(o) {
                for row in l.rows.clone() {
                    origins.push(RowAddr {
                        segment_ord: l.source,
                        row_id: row,
                    });
                }
            }
            origins
        })
        .collect()
}

fn assemble_output_columnar(
    num_rows: u32,
    groups: &[ColumnGroup],
    per_col: &[ColumnCell],
) -> io::Result<OwnedBytes> {
    let mut total_payload = 0usize;
    let mut taken: Vec<(usize, ColumnType, Vec<u8>)> = Vec::new();
    for (ci, cell) in per_col.iter().enumerate() {
        if let Some((ct, bytes)) = cell.lock().unwrap().take() {
            total_payload += bytes.len();
            taken.push((ci, ct, bytes));
        }
    }
    if taken.is_empty() {
        let mut bytes = Vec::new();
        ColumnarWriter::default().serialize(num_rows, &mut bytes)?;
        return Ok(OwnedBytes::new(bytes));
    }
    let mut out = Vec::with_capacity(total_payload + taken.len() * 64 + 64);
    let mut sstable =
        Dictionary::<RangeSSTable>::builder(Vec::with_capacity((taken.len() * 48).max(256)))?;
    let mut key_buf = Vec::with_capacity(128);
    for (ci, ct, col_bytes) in taken {
        let start = out.len() as u64;
        out.extend_from_slice(&col_bytes);
        let end = out.len() as u64;
        key_buf.clear();
        key_buf.extend_from_slice(groups[ci].name.as_bytes());
        key_buf.push(0u8);
        key_buf.push(ct.to_code());
        sstable.insert(&key_buf, &(start..end))?;
    }
    let sstable_bytes = sstable.finish()?;
    out.extend_from_slice(&sstable_bytes);
    out.extend_from_slice(&(sstable_bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(&num_rows.to_le_bytes());
    out.extend_from_slice(&COLUMNAR_FOOTER);
    Ok(OwnedBytes::new(out))
}

/// Merges fast fields for `output_range` in one LPT column-parallel pass across up to `threads`.
pub(super) fn merge_all_fast_fields(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    output_range: Range<usize>,
    threads: usize,
    check_interrupt: &MergeInterruptCheck,
) -> tantivy::Result<Vec<OwnedBytes>> {
    let batch_start = output_range.start;
    let batch_len = output_range.len();
    let mut columnars = Vec::with_capacity(sources.len());
    for (s, reader) in sources.iter().enumerate() {
        // A source whose rows were all removed, as by a TTL, has no value to merge.
        if mapping.kept_rows(s) == 0 {
            columnars.push(None);
            continue;
        }
        let meta = reader.index.searchable_segment_metas()?.remove(0);
        let file = reader
            .index
            .directory()
            .open_read(&meta.relative_path(SegmentComponent::FastFields))?;
        columnars.push(Some(ColumnarReader::open(file)?));
    }
    let groups = group_columns(&columnars)?;
    let num_cols = groups.len();
    if num_cols == 0 {
        return output_range
            .map(|o| {
                let mut bytes = Vec::new();
                ColumnarWriter::default().serialize(mapping.output_rows(o), &mut bytes)?;
                Ok(OwnedBytes::new(bytes))
            })
            .collect();
    }

    // LPT work queue: split giant dictionary columns (>= 4 MiB) across output subranges so one
    // high-cardinality JSON string column cannot stall 15 cores during Pass 1–3 / Zstd encode.
    const DICT_SHARD_MIN_BYTES: usize = 4 << 20;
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
    let mut work_items: Vec<(usize, Range<usize>, usize)> = Vec::with_capacity(num_cols);
    for (col_idx, &sz) in col_sizes.iter().enumerate() {
        let is_dict = matches!(
            groups[col_idx].category,
            ColumnTypeCategory::Str | ColumnTypeCategory::Bytes
        );
        if is_dict && threads > 1 && batch_len >= 4 && sz >= DICT_SHARD_MIN_BYTES {
            let shards = (sz / DICT_SHARD_MIN_BYTES)
                .clamp(2, threads.min(batch_len / 2))
                .min(batch_len);
            let step = batch_len.div_ceil(shards);
            for local_start in (0..batch_len).step_by(step) {
                let local_end = (local_start + step).min(batch_len);
                work_items.push((col_idx, local_start..local_end, sz / shards));
            }
        } else {
            work_items.push((col_idx, 0..batch_len, sz));
        }
    }
    work_items.sort_unstable_by_key(|a| std::cmp::Reverse(a.2));

    let origins = build_origins_for_range(mapping, output_range.clone());
    let per_output_cols: Vec<Vec<ColumnCell>> = (0..batch_len)
        .map(|_| (0..num_cols).map(|_| Mutex::new(None)).collect())
        .collect();
    let scratch_pool: Mutex<Vec<WorkerScratch>> = Mutex::new(Vec::new());

    parallel_map(work_items.len(), threads, check_interrupt, |idx| {
        let (col_idx, ref local_range, _) = work_items[idx];
        let group = &groups[col_idx];
        let sub_global = (batch_start + local_range.start)..(batch_start + local_range.end);
        let sub_origins = &origins[local_range.clone()];
        let mut scratch = match scratch_pool.lock().unwrap().pop() {
            Some(s) => s,
            None => WorkerScratch::new()?,
        };
        let merged = match group.category {
            ColumnTypeCategory::Str | ColumnTypeCategory::Bytes => {
                let ct = if group.category == ColumnTypeCategory::Str {
                    ColumnType::Str
                } else {
                    ColumnType::Bytes
                };
                merge_dict_column_all_outputs(
                    ct,
                    &group.handles,
                    mapping,
                    sub_global,
                    sub_origins,
                    &mut scratch,
                )
            }
            _ => merge_primitive_column_all_outputs(&group.handles, sub_origins, &mut scratch),
        };
        scratch_pool.lock().unwrap().push(scratch);
        for (sub_local, cell) in merged?.into_iter().enumerate() {
            if cell.is_some() {
                *per_output_cols[local_range.start + sub_local][col_idx]
                    .lock()
                    .unwrap() = cell;
            }
        }
        Ok(())
    })?;
    drop(origins);

    parallel_map(batch_len, threads, check_interrupt, |local| {
        Ok(assemble_output_columnar(
            mapping.output_rows(batch_start + local),
            &groups,
            &per_output_cols[local],
        )?)
    })
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use tantivy::DateTime;
    use tantivy::columnar::MergeRowOrder;
    use tantivy::columnar::ShuffleMergeOrder;
    use tantivy::columnar::merge_columnar;
    use tantivy_common::BitSet;
    use tantivy_common::ReadOnlyBitSet;

    use super::*;
    use crate::SourceRows;

    fn build_columnar(f: impl FnOnce(&mut ColumnarWriter), num_docs: u32) -> ColumnarReader {
        let mut w = ColumnarWriter::default();
        f(&mut w);
        let mut buf = Vec::new();
        w.serialize(num_docs, &mut buf).unwrap();
        ColumnarReader::open(buf).unwrap()
    }

    fn reference_merge(
        columnars: &[ColumnarReader],
        mapping: &RowMapping,
        output: usize,
    ) -> Vec<u8> {
        let (mut active, mut map, mut alive) =
            (Vec::new(), vec![u32::MAX; columnars.len()], Vec::new());
        for (s, c) in columnars.iter().enumerate() {
            if mapping.rows_in(s, output) > 0 {
                map[s] = active.len() as u32;
                active.push(c);
                alive.push(
                    (!mapping.fully_in(s, output))
                        .then(|| BitSet::with_max_value(mapping.source_rows(s))),
                );
            }
        }
        let mut origins = Vec::with_capacity(mapping.output_rows(output) as usize);
        for l in mapping.output_lineage(output) {
            let ao = map[l.source as usize];
            for row in l.rows.clone() {
                if let Some(b) = alive[ao as usize].as_mut() {
                    b.insert(row);
                }
                origins.push(RowAddr {
                    segment_ord: ao,
                    row_id: row,
                });
            }
        }
        let order = MergeRowOrder::Shuffled(ShuffleMergeOrder {
            new_row_id_to_old_row_id: origins,
            alive_bitsets: alive
                .iter()
                .map(|b| b.as_ref().map(ReadOnlyBitSet::from))
                .collect(),
        });
        let mut bytes = Vec::new();
        merge_columnar(&active, &[], order, &mut bytes).unwrap();
        bytes
    }

    fn run_merge_range(
        columnars: &[ColumnarReader],
        mapping: &RowMapping,
        output_range: Range<usize>,
    ) -> Vec<OwnedBytes> {
        // As `merge_all_fast_fields` does, leave out the sources without kept rows.
        let readers: Vec<Option<ColumnarReader>> = columnars
            .iter()
            .enumerate()
            .map(|(s, c)| (mapping.kept_rows(s) > 0).then(|| c.clone()))
            .collect();
        let groups = group_columns(&readers).unwrap();
        let origins = build_origins_for_range(mapping, output_range.clone());
        let batch_len = output_range.len();
        let per_out: Vec<Vec<ColumnCell>> = (0..batch_len)
            .map(|_| (0..groups.len()).map(|_| Mutex::new(None)).collect())
            .collect();
        let mut scratch = WorkerScratch::new().unwrap();
        for (ci, g) in groups.iter().enumerate() {
            let cols = match g.category {
                ColumnTypeCategory::Str => merge_dict_column_all_outputs(
                    ColumnType::Str,
                    &g.handles,
                    mapping,
                    output_range.clone(),
                    &origins,
                    &mut scratch,
                )
                .unwrap(),
                ColumnTypeCategory::Bytes => merge_dict_column_all_outputs(
                    ColumnType::Bytes,
                    &g.handles,
                    mapping,
                    output_range.clone(),
                    &origins,
                    &mut scratch,
                )
                .unwrap(),
                _ => {
                    merge_primitive_column_all_outputs(&g.handles, &origins, &mut scratch).unwrap()
                }
            };
            for (local, c) in cols.into_iter().enumerate() {
                if c.is_some() {
                    *per_out[local][ci].lock().unwrap() = c;
                }
            }
        }
        (0..batch_len)
            .map(|local| {
                assemble_output_columnar(
                    mapping.output_rows(output_range.start + local),
                    &groups,
                    &per_out[local],
                )
                .unwrap()
            })
            .collect()
    }

    fn run_merge(columnars: &[ColumnarReader], mapping: &RowMapping) -> Vec<OwnedBytes> {
        run_merge_range(columnars, mapping, 0..mapping.num_outputs())
    }

    #[test]
    fn test_fast_fields_byte_identical_all_types_and_sparse_csr() {
        let c0 = build_columnar(
            |w| {
                for r in 0..400u32 {
                    w.record_str(r, "high_card", &format!("s0-req-{r:04}-payload-for-zstd"));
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
                    w.record_numerical(r, "pure_i64", -(r as i64) * 7);
                    w.record_numerical(r, "pure_f64", (r as f64) * 1.25);
                    w.record_numerical(
                        r,
                        "wide_u64",
                        if r < 100 {
                            u64::MAX - u64::from(r)
                        } else {
                            u64::from(r)
                        },
                    );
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
        let c1 = build_columnar(
            |w| {
                for r in 0..300u32 {
                    w.record_str(r, "high_card", &format!("s1-req-{r:04}-payload-for-zstd"));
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
        let cols = [c0, c1];
        for (o, actual) in run_merge(&cols, &mapping).iter().enumerate() {
            assert_eq!(
                actual.as_slice(),
                reference_merge(&cols, &mapping, o).as_slice()
            );
        }
        // Verify subrange batching produces identical `.fast` bytes for each output slice.
        for o in 0..mapping.num_outputs() {
            let single = run_merge_range(&cols, &mapping, o..o + 1);
            assert_eq!(
                single[0].as_slice(),
                reference_merge(&cols, &mapping, o).as_slice()
            );
        }

        // Rows that no output keeps leave the outputs, and so do the dictionary terms only they
        // use: source 0 loses every `early_only` row and a middle range, source 1 its tail.
        let removed = RowMapping::build_with_removed(
            &[400, 300],
            vec![
                vec![
                    SourceRows {
                        source: 0,
                        rows: 100..250,
                    },
                    SourceRows {
                        source: 1,
                        rows: 0..50,
                    },
                ],
                vec![
                    SourceRows {
                        source: 1,
                        rows: 50..250,
                    },
                    SourceRows {
                        source: 0,
                        rows: 300..400,
                    },
                ],
            ],
            200,
        )
        .unwrap();
        for (o, actual) in run_merge(&cols, &removed).iter().enumerate() {
            assert_eq!(
                actual.as_slice(),
                reference_merge(&cols, &removed, o).as_slice()
            );
            let single = run_merge_range(&cols, &removed, o..o + 1);
            assert_eq!(single[0].as_slice(), actual.as_slice());
        }
        // A source that loses every row is left out, columns included.
        let gone = RowMapping::build_with_removed(
            &[400, 300],
            vec![vec![SourceRows {
                source: 0,
                rows: 0..400,
            }]],
            300,
        )
        .unwrap();
        assert_eq!(
            run_merge(&cols, &gone)[0].as_slice(),
            reference_merge(&cols, &gone, 0).as_slice()
        );

        // >64 outputs (131 outputs) exercises Sparse CSR routing + full-output shortcut.
        let s0 = build_columnar(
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
        let s1 = build_columnar(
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
        let mapping2 = RowMapping::build(&[260, 20], outputs).unwrap();
        let cols2 = [s0, s1];
        for (o, actual) in run_merge(&cols2, &mapping2).iter().enumerate() {
            assert_eq!(
                actual.as_slice(),
                reference_merge(&cols2, &mapping2, o).as_slice()
            );
        }
    }

    #[test]
    fn test_fast_fields_subrange_skips_source_without_values_in_batch() {
        // Source 0 has a value only on row 0 (routed to output 0) and is missing on row 1
        // (routed to output 1), while source 1 populates output 1. Merging subrange `1..2`
        // leaves `routing[0] == None` and must skip source 0's value-less row without panicking.
        let s0 = build_columnar(|w| w.record_str(0, "k", "a"), 2);
        let s1 = build_columnar(|w| w.record_str(0, "k", "b"), 1);
        let mapping = RowMapping::build(&[2, 1], vec![
            vec![SourceRows {
                source: 0,
                rows: 0..1,
            }],
            vec![
                SourceRows {
                    source: 0,
                    rows: 1..2,
                },
                SourceRows {
                    source: 1,
                    rows: 0..1,
                },
            ],
        ])
        .unwrap();
        let cols = [s0, s1];
        for o in 0..mapping.num_outputs() {
            let sub = run_merge_range(&cols, &mapping, o..o + 1);
            assert_eq!(
                sub[0].as_slice(),
                reference_merge(&cols, &mapping, o).as_slice()
            );
        }
    }
}
