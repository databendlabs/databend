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

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::compress;
use databend_common_column::bitmap::expand;
use proptest::prelude::*;

use crate::bitmap::bitmap_strategy;

fn naive_expand(outer: &Bitmap, inner: &Bitmap) -> Bitmap {
    let mut inner = inner.iter();
    outer
        .iter()
        .map(|set| set && inner.next().unwrap())
        .collect()
}

fn naive_compress(outer: &Bitmap, bitmap: &Bitmap) -> Bitmap {
    outer
        .iter()
        .zip(bitmap.iter())
        .filter_map(|(set, bit)| set.then_some(bit))
        .collect()
}

/// Appending to `bitmap` after `make_mut` keeps its bits and the appended ones.
fn assert_appends(bitmap: &Bitmap) {
    let expected: Vec<bool> = bitmap.iter().chain(std::iter::repeat_n(true, 21)).collect();
    let mut appended = bitmap.clone().make_mut();
    appended.push(true);
    appended.extend_constant(20, true);
    assert_eq!(Bitmap::from(appended).iter().collect::<Vec<_>>(), expected);
}

/// A sliced `outer` and a sliced bitmap of `outer.true_count()` bits.
fn outer_and_inner() -> impl Strategy<Value = (Bitmap, Bitmap)> {
    bitmap_strategy().prop_flat_map(|outer| {
        let n = outer.true_count();
        (
            Just(outer),
            prop::collection::vec(any::<bool>(), n..=n),
            0..8usize,
        )
            .prop_map(|(outer, bits, offset)| {
                let padded: Bitmap = std::iter::repeat_n(true, offset).chain(bits).collect();
                let len = padded.len() - offset;
                (outer, padded.sliced(offset, len))
            })
    })
}

proptest! {
    #[test]
    #[cfg_attr(miri, ignore)] // miri and proptest do not work well :(
    fn expand_matches_naive((outer, inner) in outer_and_inner()) {
        let expanded = expand(&outer, &inner);
        prop_assert_eq!(&expanded, &naive_expand(&outer, &inner));
        prop_assert_eq!(expanded.null_count(), naive_expand(&outer, &inner).null_count());
        prop_assert_eq!(compress(&outer, &expanded), inner);
        assert_appends(&expanded);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // miri and proptest do not work well :(
    fn compress_matches_naive((outer, bitmap) in bitmap_strategy().prop_flat_map(|outer| {
        let len = outer.len();
        (Just(outer), prop::collection::vec(any::<bool>(), len..=len))
    })) {
        let bitmap: Bitmap = bitmap.into_iter().collect();
        let compressed = compress(&outer, &bitmap);
        prop_assert_eq!(&compressed, &naive_compress(&outer, &bitmap));
        prop_assert_eq!(compressed.null_count(), naive_compress(&outer, &bitmap).null_count());
        assert_appends(&compressed);
    }
}

#[test]
fn test_expand_and_compress() {
    let outer: Bitmap = [false, true, true, false, true].into_iter().collect();
    let inner: Bitmap = [true, false, true].into_iter().collect();

    let expanded = expand(&outer, &inner);
    assert_eq!(expanded.iter().collect::<Vec<_>>(), vec![
        false, true, false, false, true
    ]);
    assert_eq!(compress(&outer, &expanded), inner);
}

#[test]
fn test_append_after_make_mut() {
    // Ends on a word boundary: no row of a further word may stay in the buffer.
    let outer: Bitmap = (0..64).map(|i| i % 2 == 0).collect();
    let inner: Bitmap = (0..32).map(|i| i % 3 != 0).collect();
    let expanded = expand(&outer, &inner);
    let mut appended = expanded.make_mut();
    appended.push(true);
    assert!(appended.get(64));

    // Keeps 10 of 100 rows: the result must not keep the rest of its last word.
    let outer: Bitmap = (0..100).map(|i| i % 10 == 0).collect();
    let bitmap: Bitmap = (0..100).map(|i| i % 20 == 0).collect();
    let compressed = compress(&outer, &bitmap);
    assert_eq!(compressed.len(), 10);
    let mut appended = compressed.make_mut();
    appended.extend_constant(20, true);
    assert!((10..30).all(|i| appended.get(i)));
}

#[test]
fn test_dense_and_sparse_words() {
    // Long enough for full 64-bit words, with words that are all set, all unset and mixed.
    let outer: Bitmap = (0..1000)
        .map(|i| i < 200 || (i >= 400 && i % 3 == 0))
        .collect();
    let inner: Bitmap = (0..outer.true_count()).map(|i| i % 5 != 0).collect();
    assert_eq!(expand(&outer, &inner), naive_expand(&outer, &inner));
    let bitmap: Bitmap = (0..1000).map(|i| i % 7 != 0).collect();
    assert_eq!(compress(&outer, &bitmap), naive_compress(&outer, &bitmap));
}
