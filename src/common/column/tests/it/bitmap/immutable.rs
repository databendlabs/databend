// Copyright 2020-2022 Jorge C. Leitão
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

#[test]
fn as_slice() {
    let b = Bitmap::from([true, true, true, true, true, true, true, true, true]);

    let (slice, offset, length) = b.as_slice();
    assert_eq!(slice, &[0b11111111, 0b1]);
    assert_eq!(offset, 0);
    assert_eq!(length, 9);
}

#[test]
fn as_slice_offset() {
    let b = Bitmap::from([true, true, true, true, true, true, true, true, true]);
    let b = b.sliced(8, 1);

    let (slice, offset, length) = b.as_slice();
    assert_eq!(slice, &[0b1]);
    assert_eq!(offset, 0);
    assert_eq!(length, 1);
}

#[test]
fn as_slice_offset_middle() {
    let b = Bitmap::from_u8_slice([0, 0, 0, 0b00010101], 27);
    let b = b.sliced(22, 5);

    let (slice, offset, length) = b.as_slice();
    assert_eq!(slice, &[0, 0b00010101]);
    assert_eq!(offset, 6);
    assert_eq!(length, 5);
}

#[test]
fn new_constant() {
    let b = Bitmap::new_constant(true, 9);
    let (slice, offset, length) = b.as_slice();
    assert_eq!(slice[0], 0b11111111);
    assert!((slice[1] & 0b00000001) > 0);
    assert_eq!(offset, 0);
    assert_eq!(length, 9);
    assert_eq!(b.null_count(), 0);

    let b = Bitmap::new_constant(false, 9);
    let (slice, offset, length) = b.as_slice();
    assert_eq!(slice[0], 0b00000000);
    assert!((slice[1] & 0b00000001) == 0);
    assert_eq!(offset, 0);
    assert_eq!(length, 9);
    assert_eq!(b.null_count(), 9);
}

#[test]
fn debug() {
    let b = Bitmap::from([true, true, false, true, true, true, true, true, true]);
    let b = b.sliced(2, 7);

    assert_eq!(format!("{b:?}"), "[0b111110__, 0b_______1]");
}

#[test]
fn from_arrow() {
    use arrow_buffer::buffer::BooleanBuffer;
    use arrow_buffer::buffer::NullBuffer;
    let buffer = arrow_buffer::Buffer::from_iter(vec![true, true, true, false, false, false, true]);
    let bools = BooleanBuffer::new(buffer, 0, 7);
    let nulls = NullBuffer::new(bools);
    assert_eq!(nulls.null_count(), 3);

    let bitmap = Bitmap::from_null_buffer(nulls.clone());
    assert_eq!(nulls.null_count(), bitmap.null_count());
    assert_eq!(nulls.len(), bitmap.len());
    let back = NullBuffer::from(bitmap);
    assert_eq!(nulls, back);

    let nulls = nulls.slice(1, 3);
    assert_eq!(nulls.null_count(), 1);
    assert_eq!(nulls.len(), 3);

    let bitmap = Bitmap::from_null_buffer(nulls.clone());
    assert_eq!(nulls.null_count(), bitmap.null_count());
    assert_eq!(nulls.len(), bitmap.len());
    let back = NullBuffer::from(bitmap);
    assert_eq!(nulls, back);
}

#[test]
fn append_after_into_mut_and_make_mut_of_prefix() {
    // A prefix of a longer bitmap keeps the whole buffer; appends must land right after it.
    let prefix = || Bitmap::new_zeroed(64).sliced(0, 10);

    let mut owned = prefix().into_mut().right().unwrap();
    owned.push(true);
    owned.extend_constant(20, true);
    assert_eq!(owned.len(), 31);
    assert!((10..31).all(|i| owned.get(i)));

    let shared = prefix();
    let mut copied = shared.clone().make_mut();
    copied.push(true);
    assert!(copied.get(10));
    assert_eq!(shared.len(), 10);
}
