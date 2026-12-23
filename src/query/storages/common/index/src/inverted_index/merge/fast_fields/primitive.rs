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

//! Primitive (`I64` / `U64` / `F64` / `Bool` / `DateTime` / `IpAddr`) fast-field merge.

use std::io;
use std::ops::Range;

use tantivy::columnar::ColumnType;
use tantivy::columnar::ColumnarReader;
use tantivy::columnar::ColumnarWriter;
use tantivy::columnar::DynamicColumn;
use tantivy::columnar::DynamicColumnHandle;
use tantivy::columnar::MonotonicallyMappableToU64;
use tantivy::columnar::NumericalValue;
use tantivy::columnar::RowAddr;

use super::codec::EncodedColumn;
use super::codec::WorkerScratch;
use super::codec::is_single_valued_index;
use super::codec::scatter_single_valued_source;
use super::codec::serialize_u64_column;
use super::codec::sort_dest_pairs;
use super::codec::unpack_sorted_pairs;
use crate::RowMapping;

/// Merges a primitive column across `output_range`.
/// Homogeneous u64-mappable columns serialize directly via [`serialize_u64_column`] (zero
/// `ColumnarWriter` / `ColumnarReader` round-trip) and take the `O(non_null_docs)` sparse scatter
/// path when single-valued; mixed numerical types and `IpAddr` delegate to Tantivy's
/// `ColumnarWriter` for exact numerical coercion and u128 codec parity.
pub(super) fn merge_primitive_column_all_outputs<'a>(
    handles: &[Option<DynamicColumnHandle>],
    mapping: &RowMapping,
    output_range: Range<usize>,
    origins_fn: impl FnOnce() -> &'a [Vec<RowAddr>],
    scratch: &mut WorkerScratch,
) -> io::Result<Vec<Option<EncodedColumn>>> {
    let (batch_start, batch_len) = (output_range.start, output_range.len());
    let raw_cols: Vec<Option<DynamicColumn>> = handles
        .iter()
        .map(|h| {
            let Some(h) = h else { return Ok(None) };
            let col = h.open()?;
            Ok((col.num_values() > 0).then_some(col))
        })
        .collect::<io::Result<_>>()?;
    let mut results: Vec<Option<EncodedColumn>> = vec![None; batch_len];
    let mut uniform_type: Option<ColumnType> = None;
    let mut mixed = false;
    let mut all_single_valued = true;
    for col in raw_cols.iter().flatten() {
        all_single_valued &= is_single_valued_index(col.column_index());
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

    let u64_direct = !mixed
        && matches!(
            first_type,
            ColumnType::I64
                | ColumnType::U64
                | ColumnType::F64
                | ColumnType::Bool
                | ColumnType::DateTime
        );

    if u64_direct && all_single_valued {
        scratch.prepare_scatter_buckets(batch_len);
        for (s, col_opt) in raw_cols.iter().enumerate() {
            let Some(col) = col_opt.as_ref() else {
                continue;
            };
            let idx = col.column_index();
            let buckets = &mut scratch.scatter_buckets[..batch_len];
            match col {
                DynamicColumn::I64(c) => scatter_single_valued_source(
                    s,
                    idx,
                    mapping,
                    &output_range,
                    buckets,
                    |_, vi| c.values.get_val(vi).to_u64(),
                ),
                DynamicColumn::U64(c) => scatter_single_valued_source(
                    s,
                    idx,
                    mapping,
                    &output_range,
                    buckets,
                    |_, vi| c.values.get_val(vi).to_u64(),
                ),
                DynamicColumn::F64(c) => scatter_single_valued_source(
                    s,
                    idx,
                    mapping,
                    &output_range,
                    buckets,
                    |_, vi| c.values.get_val(vi).to_u64(),
                ),
                DynamicColumn::Bool(c) => scatter_single_valued_source(
                    s,
                    idx,
                    mapping,
                    &output_range,
                    buckets,
                    |_, vi| c.values.get_val(vi).to_u64(),
                ),
                DynamicColumn::DateTime(c) => scatter_single_valued_source(
                    s,
                    idx,
                    mapping,
                    &output_range,
                    buckets,
                    |_, vi| c.values.get_val(vi).to_u64(),
                ),
                _ => unreachable!(),
            }
        }
        for (o, slot) in results.iter_mut().enumerate() {
            let pairs = &mut scratch.scatter_buckets[o];
            if pairs.is_empty() {
                continue;
            }
            let out_rows = mapping.output_rows(batch_start + o);
            sort_dest_pairs(pairs, &mut scratch.radix_tmp, out_rows);
            unpack_sorted_pairs(pairs, &mut scratch.non_null_rows, &mut scratch.u64_vals);
            let mut col_bytes = Vec::new();
            serialize_u64_column(
                out_rows,
                &scratch.non_null_rows,
                &[],
                false,
                &scratch.u64_vals,
                &mut col_bytes,
            )?;
            *slot = Some((first_type, col_bytes));
        }
        return Ok(results);
    }

    let origins = origins_fn();
    if u64_direct {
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
