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

use databend_common_column::bitmap::utils::SlicesIterator;
use databend_common_expression::types::Bitmap;
use parquet::arrow::arrow_reader::RowSelector;

/// A wrapper around parquet's `RowSelection` that also tracks the number of selected rows (bits set to 1 in the bitmap).
#[derive(Clone)]
pub struct RowSelection {
    pub selection: parquet::arrow::arrow_reader::RowSelection,
    /// Number of selected rows (bits set to 1 in the bitmap).
    pub selected_rows: usize,
    /// Original bitmap that drives the selection.
    pub bitmap: Bitmap,
}

impl RowSelection {
    pub fn new(
        selection: parquet::arrow::arrow_reader::RowSelection,
        selected_rows: usize,
        bitmap: Bitmap,
    ) -> Self {
        Self {
            selection,
            selected_rows,
            bitmap,
        }
    }
}

impl From<&Bitmap> for RowSelection {
    fn from(bitmap: &Bitmap) -> Self {
        let selected_rows = bitmap.len() - bitmap.null_count();
        // Very sparse masks and their complements have few runs. The slice
        // iterator skips uniform words more cheaply than scanning transitions.
        if selected_rows.min(bitmap.null_count()) <= bitmap.len() / 256 {
            let mut selectors = Vec::new();
            let mut end = 0;
            for (start, len) in SlicesIterator::new(bitmap) {
                if start > end {
                    selectors.push(RowSelector::skip(start - end));
                }
                selectors.push(RowSelector::select(len));
                end = start + len;
            }
            if end < bitmap.len() {
                selectors.push(RowSelector::skip(bitmap.len() - end));
            }
            return Self::new(selectors.into(), selected_rows, bitmap.clone());
        }
        let mut selectors = Vec::new();
        let mut start = 0;
        let mut selected = false;
        let mut finish = |end: usize| {
            if end > start {
                selectors.push(if selected {
                    RowSelector::select(end - start)
                } else {
                    RowSelector::skip(end - start)
                });
            }
            start = end;
            selected = !selected;
        };
        // XOR adjacent bits, carrying the previous word's last bit across the
        // boundary. Each set bit ends one run, regardless of its length.
        let mut carry = 0;
        let mut scan = |base: usize, word: u64| {
            let mut changes = word ^ ((word << 1) | carry);
            carry = word >> 63;
            while changes != 0 {
                finish(base + changes.trailing_zeros() as usize);
                changes &= changes - 1;
            }
        };
        let mut words = bitmap.chunks::<u64>();
        for (i, word) in words.by_ref().enumerate() {
            scan(i * 64, word);
        }
        let tail = words.remainder_len();
        if tail != 0 {
            let word = words.remainder();
            // Extend the final bit to avoid transitions in padding.
            scan(
                bitmap.len() - tail,
                (((word << (64 - tail)) as i64) >> (64 - tail)) as u64,
            );
        }
        finish(bitmap.len());
        Self {
            selection: parquet::arrow::arrow_reader::RowSelection::from(selectors),
            selected_rows,
            bitmap: bitmap.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::MutableBitmap;

    use super::*;

    #[test]
    fn sliced_bitmap_runs() {
        for offset in 0..8 {
            for len in 0..195 {
                let bits: Bitmap = (0..220)
                    .map(|i| i % 7 < 2 || (42..145).contains(&i))
                    .collect();
                let bits = bits.sliced(offset, len);
                let rows = RowSelection::from(&bits);
                assert_eq!(rows.selected_rows, bits.iter().filter(|b| *b).count());
                let selectors: Vec<RowSelector> = rows.selection.into();
                assert!(
                    selectors
                        .into_iter()
                        .flat_map(|s| std::iter::repeat_n(!s.skip, s.row_count))
                        .eq(bits.iter())
                );
            }
        }
    }

    #[test]
    fn test_row_selection_from_bitmap() {
        let mut bitmap = MutableBitmap::from_len_zeroed(10);
        bitmap.set(0, true);
        bitmap.set(1, true);
        bitmap.set(2, false);
        bitmap.set(3, false);
        bitmap.set(4, true);
        bitmap.set(5, false);
        bitmap.set(6, true);
        bitmap.set(7, true);
        bitmap.set(8, true);
        bitmap.set(9, false);

        let bitmap: Bitmap = bitmap.into();
        let row_selection = RowSelection::from(&bitmap);
        let selectors: Vec<_> = row_selection.selection.iter().collect();

        // 6 bits are set to 1: indices 0, 1, 4, 6, 7, 8
        assert_eq!(row_selection.selected_rows, 6);
        assert_eq!(row_selection.bitmap.len(), bitmap.len());
        // Expected: select(2), skip(2), select(1), skip(1), select(3), skip(1)
        assert_eq!(selectors.len(), 6);
        assert_eq!(selectors[0].row_count, 2);
        assert!(!selectors[0].skip);
        assert_eq!(selectors[1].row_count, 2);
        assert!(selectors[1].skip);
        assert_eq!(selectors[2].row_count, 1);
        assert!(!selectors[2].skip);
        assert_eq!(selectors[3].row_count, 1);
        assert!(selectors[3].skip);
        assert_eq!(selectors[4].row_count, 3);
        assert!(!selectors[4].skip);
        assert_eq!(selectors[5].row_count, 1);
        assert!(selectors[5].skip);
    }

    #[test]
    fn test_row_selection_all_selected() {
        let bitmap: Bitmap = MutableBitmap::from_len_set(5).into();
        let row_selection = RowSelection::from(&bitmap);
        let selectors: Vec<_> = row_selection.selection.iter().collect();

        // All 5 bits are set to 1
        assert_eq!(row_selection.selected_rows, 5);
        assert_eq!(row_selection.bitmap.len(), bitmap.len());
        assert_eq!(selectors.len(), 1);
        assert_eq!(selectors[0].row_count, 5);
        assert!(!selectors[0].skip);
    }

    #[test]
    fn test_row_selection_none_selected() {
        let bitmap: Bitmap = MutableBitmap::from_len_zeroed(5).into();
        let row_selection = RowSelection::from(&bitmap);
        let selectors: Vec<_> = row_selection.selection.iter().collect();

        // No bits are set to 1
        assert_eq!(row_selection.selected_rows, 0);
        assert_eq!(row_selection.bitmap.len(), bitmap.len());
        assert_eq!(selectors.len(), 1);
        assert_eq!(selectors[0].row_count, 5);
        assert!(selectors[0].skip);
    }
}
