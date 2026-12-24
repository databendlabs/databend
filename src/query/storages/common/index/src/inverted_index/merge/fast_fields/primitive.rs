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
use super::codec::MAX_SCATTER_PAIRS_PER_WORKER;
use super::codec::WorkerScratch;
use super::codec::batch_single_valued_non_nulls;
use super::codec::scatter_single_valued_source;
use crate::RowMapping;

macro_rules! with_u64_col {
    ($col:expr, |$c:ident| $body:expr) => {
        match $col {
            DynamicColumn::I64($c) => $body,
            DynamicColumn::U64($c) => $body,
            DynamicColumn::F64($c) => $body,
            DynamicColumn::Bool($c) => $body,
            DynamicColumn::DateTime($c) => $body,
            _ => unreachable!("expected u64-mappable primitive column"),
        }
    };
}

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
    let mut scatter_non_nulls: Option<usize> = Some(0);
    for (s, col_opt) in raw_cols.iter().enumerate() {
        let Some(col) = col_opt.as_ref() else {
            continue;
        };
        scatter_non_nulls = scatter_non_nulls.and_then(|acc| {
            let n = batch_single_valued_non_nulls(s, col.column_index(), mapping, &output_range)?;
            let sum = acc.saturating_add(n);
            (sum <= MAX_SCATTER_PAIRS_PER_WORKER).then_some(sum)
        });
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

    if u64_direct && scatter_non_nulls.is_some() {
        scratch.prepare_scatter_buckets(batch_len);
        for (s, col_opt) in raw_cols.iter().enumerate() {
            let Some(col) = col_opt.as_ref() else {
                continue;
            };
            let idx = col.column_index();
            let buckets = &mut scratch.scatter_buckets[..batch_len];
            with_u64_col!(col, |c| scatter_single_valued_source(
                s,
                idx,
                mapping,
                &output_range,
                buckets,
                |_, vi| c.values.get_val(vi).to_u64(),
            ));
        }
        for (o, slot) in results.iter_mut().enumerate() {
            let mut col_bytes = Vec::new();
            if scratch.serialize_scattered_bucket(
                o,
                mapping.output_rows(batch_start + o),
                &mut col_bytes,
            )? {
                *slot = Some((first_type, col_bytes));
            }
        }
        return Ok(results);
    }

    let origins = origins_fn();
    if u64_direct {
        for (o, out_origins) in origins.iter().enumerate() {
            let mut col_bytes = Vec::new();
            if scratch.serialize_origins_u64(out_origins, false, &mut col_bytes, |addr, vals| {
                if let Some(col) = raw_cols[addr.segment_ord as usize].as_ref() {
                    let range = col.column_index().value_row_ids(addr.row_id);
                    with_u64_col!(col, |c| range
                        .for_each(|vi| vals.push(c.values.get_val(vi).to_u64())));
                }
            })? {
                results[o] = Some((first_type, col_bytes));
            }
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
