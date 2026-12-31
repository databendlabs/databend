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

use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;

use databend_common_expression::ColumnId;
use databend_common_expression::types::Bitmap;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_io::MergeIOReader;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_io::TrimmedRead;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::PageDirectory;
use databend_storages_common_table_meta::meta::PageMeta;
use opendal::Buffer;

use super::BlockReader;
use super::read::non_repeated_page_locations;
use crate::fuse_part::FuseBlockPartInfo;

const MIN_CHUNK: u64 = 256 * 1024;

pub(crate) fn attach(columns: &mut HashMap<ColumnId, ColumnMeta>, data: &Buffer, rows: usize) {
    for meta in columns.values_mut() {
        let (start, len) = meta.offset_length();
        if len < MIN_CHUNK || meta.total_rows() != rows {
            continue;
        }
        let chunk = data.slice(start as usize..(start + len) as usize);
        if let Some(directory) = page_directory(&chunk, rows) {
            meta.set_page_directory(directory);
        }
    }
}

fn page_directory(chunk: &Buffer, rows: usize) -> Option<PageDirectory> {
    let locations = non_repeated_page_locations(chunk, rows)?;
    if locations.len() < 2 {
        return None;
    }
    let dictionary_size = u64::try_from(locations[0].offset).ok()?;
    let mut pages = Vec::with_capacity(locations.len());
    for (i, page) in locations.iter().enumerate() {
        let end = locations
            .get(i + 1)
            .map_or(rows, |next| next.first_row_index as usize);
        let num_rows = end.checked_sub(page.first_row_index as usize)?;
        pages.push(PageMeta {
            compressed_size: u32::try_from(page.compressed_page_size).ok()?,
            num_rows: u32::try_from(num_rows).ok()?,
        });
    }
    Some(PageDirectory {
        dictionary_size,
        pages,
    })
}

pub(crate) type RowWindows = HashMap<ColumnId, Range<usize>>;

/// Phase one has already produced a non-empty selection. Only trim reads
/// that would otherwise fetch all deferred leaves from this one file.
pub(crate) fn plan(
    reader: &BlockReader,
    settings: &ReadSettings,
    part: &FuseBlockPartInfo,
    deferred: &HashSet<ColumnId>,
    mask: &Bitmap,
) -> Option<(TrimmedRead, RowWindows)> {
    if mask.len() != part.nums_rows
        || mask.null_count() == 0
        || mask.true_count() == 0
        || !deferred.iter().any(|id| {
            part.columns_meta
                .get(id)
                .is_some_and(|m| m.page_directory().is_some())
        })
        || !reader.can_parquet_batches()
        || !reader.length_only_columns().is_empty()
        || reader.policy.memory.reads()
            && crate::io::FuseCaches::instance().column_arrays.is_enabled()
        || DiskCachedStorage::new(reader.operator())
            .uses_disk(CacheKind::of::<column::Data>(), reader.policy.disk)
    {
        return None;
    }
    for (i, field) in reader.schema().fields.iter().enumerate() {
        if !matches!(reader.field_leaves(i).as_slice(), [(id,false)] if *id == field.column_id() && deferred.contains(id))
        {
            return None;
        }
    }
    let mut trims = HashMap::new();
    let mut windows = RowWindows::new();
    for &id in deferred {
        let meta = part.columns_meta.get(&id)?;
        let Some(layout) = meta.page_directory() else {
            continue;
        };
        if meta.total_rows() == mask.len()
            && let Some(window) = trim_pages(layout, meta.offset_length().1, mask)
        {
            trims.insert(id, window.bytes);
            windows.insert(id, window.rows);
        }
    }
    if trims.is_empty() {
        return None;
    }
    let full = deferred
        .iter()
        .map(|&id| {
            let (offset, len) = part.columns_meta[&id].offset_length();
            (id, offset..offset + len)
        })
        .collect::<Vec<_>>();
    let read = MergeIOReader::plan_trimmed(settings, &full, &trims)?;
    Some((read, windows))
}

#[derive(Debug, PartialEq, Eq)]
struct PageWindow {
    /// Byte offsets relative to the start of the column chunk.
    bytes: Range<u64>,
    /// Row offsets in the original block selection.
    rows: Range<usize>,
}

/// Stop at the first live page from either end. A dictionary pins the start:
/// dropping the pages after it would require a second range or reassembly.
fn trim_pages(layout: &PageDirectory, len: u64, mask: &Bitmap) -> Option<PageWindow> {
    let mut remaining_bytes = len.checked_sub(layout.dictionary_size)?;
    let mut remaining_rows = mask.len();
    for page in &layout.pages {
        if page.compressed_size == 0 || page.num_rows == 0 {
            return None;
        }
        remaining_bytes = remaining_bytes.checked_sub(u64::from(page.compressed_size))?;
        remaining_rows = remaining_rows.checked_sub(page.num_rows as usize)?;
    }
    if layout.pages.len() < 2 || remaining_bytes != 0 || remaining_rows != 0 {
        return None;
    }
    let mut bytes = 0..len;
    let mut rows = 0..mask.len();
    if layout.dictionary_size == 0 {
        for page in &layout.pages {
            let size = u64::from(page.compressed_size);
            let n = page.num_rows as usize;
            if mask.null_count_range(rows.start, n) != n {
                break;
            }
            bytes.start += size;
            rows.start += n;
        }
    }
    for page in layout.pages.iter().rev() {
        let size = u64::from(page.compressed_size);
        let n = page.num_rows as usize;
        if mask.null_count_range(rows.end - n, n) != n {
            break;
        }
        bytes.end -= size;
        rows.end -= n;
    }
    (rows.len() < mask.len() && !rows.is_empty()).then_some(PageWindow { bytes, rows })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_trim_outside_live_pages() {
        let mut layout = PageDirectory {
            dictionary_size: 0,
            pages: vec![
                PageMeta {
                    compressed_size: 11,
                    num_rows: 2,
                },
                PageMeta {
                    compressed_size: 30,
                    num_rows: 3,
                },
                PageMeta {
                    compressed_size: 7,
                    num_rows: 1,
                },
                PageMeta {
                    compressed_size: 14,
                    num_rows: 2,
                },
                PageMeta {
                    compressed_size: 8,
                    num_rows: 1,
                },
            ],
        };
        let mask = Bitmap::from_iter([false, false, true, false, false, false, false, true, false]);
        assert_eq!(
            trim_pages(&layout, 70, &mask),
            Some(PageWindow {
                bytes: 11..62,
                rows: 2..8
            })
        );
        layout.dictionary_size = 12;
        assert_eq!(
            trim_pages(&layout, 82, &mask),
            Some(PageWindow {
                bytes: 0..74,
                rows: 0..8
            })
        );
        let last =
            Bitmap::from_iter([false, false, false, false, false, false, false, false, true]);
        assert_eq!(trim_pages(&layout, 82, &last), None);
        layout.dictionary_size = 0;
        let edges =
            Bitmap::from_iter([true, false, false, false, false, false, false, false, true]);
        assert_eq!(trim_pages(&layout, 70, &edges), None);
        assert_eq!(trim_pages(&layout, 69, &mask), None);
        layout.pages[0].num_rows = u32::MAX;
        assert_eq!(trim_pages(&layout, 70, &mask), None);
    }
}
