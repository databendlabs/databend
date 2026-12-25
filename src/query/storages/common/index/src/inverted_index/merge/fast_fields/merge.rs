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

//! LPT column-parallel fast-field merge orchestrator and `RangeSSTable` columnar footer assembly.

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::OnceLock;

use tantivy::Directory;
use tantivy::HasLen;
use tantivy::columnar::ColumnType;
use tantivy::columnar::ColumnarReader;
use tantivy::columnar::ColumnarWriter;
use tantivy::columnar::DynamicColumnHandle;
use tantivy::columnar::RowAddr;
use tantivy::directory::OwnedBytes;
use tantivy::index::SegmentComponent;
use tantivy_sstable::Dictionary;
use tantivy_sstable::RangeSSTable;

use super::super::MergeInterruptCheck;
use super::super::engine::parallel_map;
use super::super::source::MergeSourceReader;
use super::codec::COLUMNAR_FOOTER;
use super::codec::ColumnCell;
use super::codec::WorkerScratch;
use super::dictionary::merge_dict_column_all_outputs;
use super::primitive::merge_primitive_column_all_outputs;
use super::routing::ColumnTypeCategory;
use crate::RowMapping;

pub(super) struct ColumnGroup {
    pub(super) name: String,
    pub(super) category: ColumnTypeCategory,
    pub(super) handles: Vec<Option<DynamicColumnHandle>>,
}

/// Groups the columns of the sources by name and type category, keeping source ordinals;
/// a `None` source has no column.
pub(super) fn group_columns(columnars: &[Option<ColumnarReader>]) -> io::Result<Vec<ColumnGroup>> {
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

pub(super) fn build_origins_for_range(
    mapping: &RowMapping,
    output_range: Range<usize>,
) -> Vec<Vec<RowAddr>> {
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

pub(super) fn assemble_output_columnar(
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
pub(in super::super) fn merge_all_fast_fields(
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

    // Allocated lazily only when at least one column requires `Multivalued` / heterogeneous /
    // `IpAddr` row-ordered fallback; single-valued columns scatter directly from `RowMapping`.
    let lazy_origins: OnceLock<Vec<Vec<RowAddr>>> = OnceLock::new();
    let per_output_cols: Vec<Vec<ColumnCell>> = (0..batch_len)
        .map(|_| (0..num_cols).map(|_| Mutex::new(None)).collect())
        .collect();
    let scratch_pool: Mutex<Vec<WorkerScratch>> = Mutex::new(Vec::new());

    parallel_map(work_items.len(), threads, check_interrupt, |idx| {
        let (col_idx, ref local_range, _) = work_items[idx];
        let group = &groups[col_idx];
        let sub_global = (batch_start + local_range.start)..(batch_start + local_range.end);
        let get_sub_origins = || {
            let all =
                lazy_origins.get_or_init(|| build_origins_for_range(mapping, output_range.clone()));
            &all[local_range.clone()]
        };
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
                    get_sub_origins,
                    &mut scratch,
                )
            }
            _ => merge_primitive_column_all_outputs(
                &group.handles,
                mapping,
                sub_global,
                get_sub_origins,
                &mut scratch,
            ),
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
    drop(lazy_origins);

    parallel_map(batch_len, threads, check_interrupt, |local| {
        Ok(assemble_output_columnar(
            mapping.output_rows(batch_start + local),
            &groups,
            &per_output_cols[local],
        )?)
    })
}
