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

//! Single-pass loser-tree dictionary merge for `Str` and `Bytes` fast-field columns.

use std::io;
use std::ops::Range;

use tantivy::columnar::BytesColumn;
use tantivy::columnar::ColumnIndex;
use tantivy::columnar::ColumnType;
use tantivy::columnar::DynamicColumn;
use tantivy::columnar::DynamicColumnHandle;
use tantivy::columnar::RowAddr;

use super::super::sstable::FastVoidSstableReader;
use super::super::sstable::FastVoidSstableWriter;
use super::super::sstable::KeyLoserTree;
use super::codec::EncodedColumn;
use super::codec::WorkerScratch;
use super::codec::is_single_valued_index;
use super::codec::scatter_single_valued_source;
use super::codec::serialize_u64_column;
use super::codec::sort_dest_pairs;
use super::codec::unpack_sorted_pairs;
use super::routing::SourceTermRouting;
use crate::RowMapping;

pub(super) fn merge_dict_column_all_outputs<'a>(
    column_type: ColumnType,
    handles: &[Option<DynamicColumnHandle>],
    mapping: &RowMapping,
    output_range: Range<usize>,
    origins_fn: impl FnOnce() -> &'a [Vec<RowAddr>],
    scratch: &mut WorkerScratch,
) -> io::Result<Vec<Option<EncodedColumn>>> {
    let (num_sources, batch_start, batch_len) =
        (handles.len(), output_range.start, output_range.len());
    let mut results: Vec<Option<EncodedColumn>> = vec![None; batch_len];
    let mut cols: Vec<Option<BytesColumn>> = Vec::with_capacity(num_sources);
    let mut all_single_valued = true;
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
        if col.ords().values.num_vals() > 0 {
            all_single_valued &= is_single_valued_index(&col.ords().index);
            cols.push(Some(col));
        } else {
            cols.push(None);
        }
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
    if all_single_valued {
        scratch.prepare_scatter_buckets(batch_len);
        for s in 0..num_sources {
            let (Some(col), Some(route)) = (cols[s].as_ref(), routing[s].as_ref()) else {
                continue;
            };
            let ords = col.ords();
            scatter_single_valued_source(
                s,
                &ords.index,
                mapping,
                &output_range,
                &mut scratch.scatter_buckets[..batch_len],
                |local, val_idx| route.get_new_ord(ords.values.get_val(val_idx) as usize, local),
            );
        }
        for (o, writer_opt) in writers.into_iter().enumerate() {
            let Some(writer) = writer_opt else {
                continue;
            };
            let mut col_bytes = writer.finish(&mut scratch.comp, &mut scratch.comp_buf)?;
            let dict_len = col_bytes.len() as u32;
            let out_rows = mapping.output_rows(batch_start + o);
            let pairs = &mut scratch.scatter_buckets[o];
            sort_dest_pairs(pairs, &mut scratch.radix_tmp, out_rows);
            unpack_sorted_pairs(pairs, &mut scratch.non_null_rows, &mut scratch.u64_vals);
            serialize_u64_column(
                out_rows,
                &scratch.non_null_rows,
                &[],
                false,
                &scratch.u64_vals,
                &mut col_bytes,
            )?;
            col_bytes.extend_from_slice(&dict_len.to_le_bytes());
            results[o] = Some((column_type, col_bytes));
        }
        return Ok(results);
    }

    let origins = origins_fn();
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
