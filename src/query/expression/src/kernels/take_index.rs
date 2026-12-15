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

use std::iter::Map;
use std::iter::RepeatN;
use std::iter::TrustedLen;
use std::ops::Range;
use std::slice::Iter;

use databend_common_base::vec_ext::VecExt;

pub trait TakeIndex {
    type Iter<'a>: TrustedLen<Item = usize>
    where Self: 'a;

    fn iter(&self) -> Self::Iter<'_>;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn take_primitive_types<T: Copy>(&self, slice: &[T], builder: &mut Vec<T>) {
        builder.extend(
            self.iter()
                .map(|index| unsafe { *slice.get_unchecked(index) }),
        );
    }
}

#[derive(Clone)]
pub struct SliceIndexIter<'a, T>(Iter<'a, T>);

impl<T: Copy + Into<u64>> Iterator for SliceIndexIter<'_, T> {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<usize> {
        self.0.next().map(|index| (*index).into() as usize)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<T: Copy + Into<u64>> ExactSizeIterator for SliceIndexIter<'_, T> {}

// SAFETY: the iterator yields one item per item of the slice iterator, which
// is `TrustedLen`.
unsafe impl<T: Copy + Into<u64>> TrustedLen for SliceIndexIter<'_, T> {}

impl TakeIndex for [u32] {
    type Iter<'a> = SliceIndexIter<'a, u32>;

    fn iter(&self) -> Self::Iter<'_> {
        SliceIndexIter(<[u32]>::iter(self))
    }

    fn len(&self) -> usize {
        self.len()
    }
}

impl TakeIndex for [u8] {
    type Iter<'a> = SliceIndexIter<'a, u8>;

    fn iter(&self) -> Self::Iter<'_> {
        SliceIndexIter(<[u8]>::iter(self))
    }

    fn len(&self) -> usize {
        self.len()
    }
}

impl TakeIndex for [u16] {
    type Iter<'a> = SliceIndexIter<'a, u16>;

    fn iter(&self) -> Self::Iter<'_> {
        SliceIndexIter(<[u16]>::iter(self))
    }

    fn len(&self) -> usize {
        self.len()
    }
}

impl TakeIndex for [u64] {
    type Iter<'a> = SliceIndexIter<'a, u64>;

    fn iter(&self) -> Self::Iter<'_> {
        SliceIndexIter(<[u64]>::iter(self))
    }

    fn len(&self) -> usize {
        self.len()
    }
}

impl TakeIndex for Range<u32> {
    type Iter<'a> = Map<Range<u32>, fn(u32) -> usize>;

    fn iter(&self) -> Self::Iter<'_> {
        self.clone().map(|index| index as usize)
    }

    fn len(&self) -> usize {
        std::iter::ExactSizeIterator::len(self)
    }

    #[inline]
    fn take_primitive_types<T: Copy>(&self, slice: &[T], builder: &mut Vec<T>) {
        unsafe {
            builder.extend_from_slice_unchecked(&slice[self.start as usize..self.end as usize])
        };
    }
}

pub struct RepeatIndex {
    pub row: u32,
    pub count: u32,
}

impl TakeIndex for RepeatIndex {
    type Iter<'a> = RepeatN<usize>;

    fn iter(&self) -> Self::Iter<'_> {
        std::iter::repeat_n(self.row as usize, self.count as usize)
    }

    fn len(&self) -> usize {
        self.count as _
    }

    fn take_primitive_types<T: Copy>(&self, slice: &[T], builder: &mut Vec<T>) {
        if self.count == 1 {
            unsafe {
                builder.push_unchecked(slice[self.row as usize]);
            }
            return;
        }

        // Using the doubling method to copy the max segment memory.
        // [___________] => [x__________] => [xx_________] => [xxxx_______] => [xxxxxxxx___]
        // Since cnt > 0, then 31 - cnt.leading_zeros() >= 0.
        let max_segment = 1 << (31 - self.count.leading_zeros());
        let base_pos = builder.len();
        unsafe {
            builder.push_unchecked(slice[self.row as usize]);
        }

        let mut cur_segment = 1;
        while cur_segment < max_segment {
            builder.extend_from_within(base_pos..base_pos + cur_segment);
            cur_segment <<= 1;
        }

        // Copy the remaining memory directly.
        // [xxxxxxxxxx____] => [xxxxxxxxxxxxxx]
        //  ^^^^ ---> ^^^^
        let remain = self.count as usize - max_segment;
        if remain > 0 {
            builder.extend_from_within(base_pos..base_pos + remain)
        }
    }
}
