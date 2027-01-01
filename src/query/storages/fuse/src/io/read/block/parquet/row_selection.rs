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

use arrow_buffer::NullBuffer;
use databend_common_expression::types::Bitmap;

/// The rows of a block to read with the parquet reader.
#[derive(Clone)]
pub struct RowSelection {
    /// Number of selected rows (bits set to 1 in the bitmap).
    pub selected_rows: usize,
    pub bitmap: Bitmap,
}

/// The threshold of parquet's default `RowSelectionPolicy::Auto`.
const MASK_RUN_ROWS: usize = 32;

const MASK_MIN_SPAN_PERCENT: usize = 90;

impl RowSelection {
    /// Whether parquet would read the selection as a mask spanning almost every row.
    pub fn decodes_all_rows(bitmap: &Bitmap) -> bool {
        let len = bitmap.len();
        match runs_and_span(bitmap) {
            (runs, Some((first, last))) => {
                len < runs * MASK_RUN_ROWS
                    && (last - first + 1) * 100 >= len * MASK_MIN_SPAN_PERCENT
            }
            _ => false,
        }
    }

    pub fn to_parquet(&self) -> parquet::arrow::arrow_reader::RowSelection {
        let mask = NullBuffer::from(self.bitmap.clone()).into_inner();
        parquet::arrow::arrow_reader::RowSelection::from_boolean_buffer(mask)
    }
}

impl From<&Bitmap> for RowSelection {
    fn from(bitmap: &Bitmap) -> Self {
        Self {
            selected_rows: bitmap.len() - bitmap.null_count(),
            bitmap: bitmap.clone(),
        }
    }
}

fn runs_and_span(bitmap: &Bitmap) -> (usize, Option<(usize, usize)>) {
    if bitmap.is_empty() {
        return (0, None);
    }
    let mut runs = 1;
    let mut first = None;
    let mut last = 0;
    let mut carry = bitmap.get_bit(0) as u64;
    let mut scan = |base: usize, word: u64, selected: u64| {
        runs += (word ^ ((word << 1) | carry)).count_ones() as usize;
        carry = word >> 63;
        if selected != 0 {
            first.get_or_insert(base + selected.trailing_zeros() as usize);
            last = base + 63 - selected.leading_zeros() as usize;
        }
    };
    let mut words = bitmap.chunks::<u64>();
    let mut base = 0;
    for word in words.by_ref() {
        scan(base, word, word);
        base += 64;
    }
    let tail = words.remainder_len();
    if tail != 0 {
        let shift = 64 - tail;
        let word = words.remainder() << shift;
        scan(base, ((word as i64) >> shift) as u64, word >> shift);
    }
    (runs, first.map(|first| (first, last)))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::MutableBitmap;
    use parquet::arrow::arrow_reader::RowSelector;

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
                let selectors: Vec<RowSelector> = rows.to_parquet().into();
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
    fn decodes_all_rows_matches_selectors() {
        let patterns: [fn(usize) -> bool; 8] = [
            |i| i % 2 == 0,
            |i| (i / 16) % 2 == 0,
            |i| (i / 31) % 2 == 0,
            |i| (i / 32) % 2 == 0,
            |i| (i / 33) % 2 == 0,
            |i| (100..900).contains(&i) || i % 97 == 0,
            |i| i % 3 == 0 && (300..700).contains(&i),
            |i| i % 3 == 0 && (40..).contains(&i),
        ];
        for pattern in patterns {
            for offset in [0, 3, 64] {
                for len in [0, 1, 31, 32, 63, 64, 65, 200, 1000] {
                    let bits: Bitmap = (0..offset + len).map(pattern).collect();
                    let bits = bits.sliced(offset, len);
                    let runs = RowSelection::from(&bits).to_parquet().iter().count();
                    let selected: Vec<_> = (0..len).filter(|i| bits.get_bit(*i)).collect();
                    let expected = match (selected.first(), selected.last()) {
                        (Some(first), Some(last)) => {
                            len < runs * MASK_RUN_ROWS
                                && (last - first + 1) * 100 >= len * MASK_MIN_SPAN_PERCENT
                        }
                        _ => false,
                    };
                    assert_eq!(
                        RowSelection::decodes_all_rows(&bits),
                        expected,
                        "offset {offset} len {len} runs {runs}"
                    );
                }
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
        let selection = row_selection.to_parquet();
        let selectors: Vec<_> = selection.iter().collect();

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
        let selection = row_selection.to_parquet();
        let selectors: Vec<_> = selection.iter().collect();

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
        let selection = row_selection.to_parquet();
        let selectors: Vec<_> = selection.iter().collect();

        // No bits are set to 1
        assert_eq!(row_selection.selected_rows, 0);
        assert_eq!(row_selection.bitmap.len(), bitmap.len());
        assert_eq!(selectors.len(), 1);
        assert_eq!(selectors[0].row_count, 5);
        assert!(selectors[0].skip);
    }
}
