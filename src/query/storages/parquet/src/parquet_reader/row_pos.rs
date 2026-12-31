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

//! Streaming 0-based file-global row-offset tracker for Parquet `_row_id` generation.
//!
//! Tracks exact row offsets across row groups, Merge-on-Read position/equality delete selections,
//! and
//! Prewhere predicate selections in `O(selected_runs)` time via `RoaringTreemap::insert_range`.

use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::RowSelector;
use roaring::RoaringTreemap;

pub(crate) struct RowPositionCursor {
    next_row: u64,
    selectors: Option<std::vec::IntoIter<RowSelector>>,
    current_select_remaining: usize,
}

impl RowPositionCursor {
    pub fn new(start_row: u64, selection: Option<RowSelection>) -> Self {
        let selectors = selection.map(|sel| {
            let vec: Vec<RowSelector> = sel.into();
            vec.into_iter()
        });
        Self {
            next_row: start_row,
            selectors,
            current_select_remaining: 0,
        }
    }

    pub fn next_batch(&mut self, mut batch_rows: usize) -> RoaringTreemap {
        let mut offsets = RoaringTreemap::new();
        let Some(selectors) = &mut self.selectors else {
            if batch_rows > 0 {
                let end = self.next_row + batch_rows as u64;
                offsets.insert_range(self.next_row..end);
                self.next_row = end;
            }
            return offsets;
        };

        while batch_rows > 0 {
            if self.current_select_remaining > 0 {
                let take = batch_rows.min(self.current_select_remaining);
                let end = self.next_row + take as u64;
                offsets.insert_range(self.next_row..end);
                self.next_row = end;
                self.current_select_remaining -= take;
                batch_rows -= take;
                continue;
            }
            let Some(sel) = selectors.next() else {
                let end = self.next_row + batch_rows as u64;
                offsets.insert_range(self.next_row..end);
                self.next_row = end;
                break;
            };
            if sel.skip {
                self.next_row += sel.row_count as u64;
            } else {
                self.current_select_remaining = sel.row_count;
            }
        }
        offsets
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_row_position_cursor_unfiltered_batches() {
        let mut cursor = RowPositionCursor::new(100, None);
        assert_eq!(cursor.next_batch(3).iter().collect::<Vec<_>>(), vec![
            100, 101, 102
        ]);
        assert!(cursor.next_batch(0).is_empty());
        assert_eq!(cursor.next_batch(2).iter().collect::<Vec<_>>(), vec![
            103, 104
        ]);
    }

    #[test]
    fn test_row_position_cursor_splits_across_selected_and_skipped_runs() {
        let selection = RowSelection::from(vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(4),
            RowSelector::select(2),
            RowSelector::skip(1),
            RowSelector::select(1),
        ]);
        let mut cursor = RowPositionCursor::new(50, Some(selection));
        // Surviving rows in [50..63): 52, 53, 54, 59, 60, 62.
        assert_eq!(cursor.next_batch(2).iter().collect::<Vec<_>>(), vec![
            52, 53
        ]);
        assert_eq!(cursor.next_batch(3).iter().collect::<Vec<_>>(), vec![
            54, 59, 60
        ]);
        assert_eq!(cursor.next_batch(1).iter().collect::<Vec<_>>(), vec![62]);
        assert!(cursor.next_batch(0).is_empty());
    }
}
