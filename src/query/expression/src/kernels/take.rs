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
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::Result;

use super::TakeIndex;
use super::row_selection::RowSelection;
use super::row_selection::SelectionVisitor;
use crate::BlockEntry;
use crate::Column;
use crate::DataBlock;
use crate::SELECTIVITY_THRESHOLD;
use crate::types::string::StringColumn;

pub const BIT_MASK: [u8; 8] = [1, 2, 4, 8, 16, 32, 64, 128];

impl DataBlock {
    pub fn take<I>(&self, indices: &I) -> Result<Self>
    where I: TakeIndex + ?Sized {
        if indices.is_empty() {
            return Ok(self.slice(0..0));
        }
        IndexSelection::visitor(indices, false).select_block(self)
    }

    pub fn take_with_optimize_size<I>(&self, indices: &I) -> Result<Self>
    where I: TakeIndex + ?Sized {
        if indices.is_empty() {
            return Ok(self.slice(0..0));
        }
        IndexSelection::visitor(indices, true).select_block(self)
    }
}

/// The rows at `indices`, in their order.
pub(super) struct IndexSelection<'a, I: ?Sized> {
    indices: &'a I,
    /// Copies `String` values instead of sharing the data buffers.
    optimize_size: bool,
}

impl<'a, I> IndexSelection<'a, I>
where I: TakeIndex + ?Sized
{
    pub(super) fn visitor(indices: &'a I, optimize_size: bool) -> SelectionVisitor<Self> {
        SelectionVisitor::from_selection(Self {
            indices,
            optimize_size,
        })
    }
}

impl<I> RowSelection for IndexSelection<'_, I>
where I: TakeIndex + ?Sized
{
    fn num_rows(&self) -> usize {
        self.indices.len()
    }

    fn rows(&self) -> impl Iterator<Item = usize> + '_ {
        self.indices.iter()
    }

    fn copies_strings(&self, column: &StringColumn) -> bool {
        self.optimize_size
            || column.len() as f64 * SELECTIVITY_THRESHOLD > self.indices.len() as f64
    }

    fn select_values<T: Copy>(&self, values: &[T]) -> Vec<T> {
        let mut out = Vec::with_capacity(self.indices.len());
        self.indices.take_primitive_types(values, &mut out);
        out
    }

    /// Packs the selected bits 64 at a time, with no branch on their values.
    fn select_bits(&self, bitmap: &Bitmap) -> Bitmap {
        // SAFETY: the indices are rows of the visited column.
        let bits = self
            .indices
            .iter()
            .map(|row| unsafe { bitmap.get_bit_unchecked(row) });
        MutableBitmap::from_trusted_len_iter(bits).into()
    }
}

impl Column {
    pub fn maybe_gc(self) -> Self {
        match self {
            Column::String(c) => Column::String(c.maybe_gc()),
            // Few rows are left: do not keep the whole dictionary for them.
            Column::Encoded(c)
                if c.as_dict()
                    .is_some_and(|dict| dict.values.len() > dict.len()) =>
            {
                c.decode().maybe_gc()
            }
            Column::Nullable(n) => {
                let (column, validity) = n.destructure();
                column.maybe_gc().wrap_nullable(Some(validity))
            }
            other => other,
        }
    }
}

impl BlockEntry {
    pub fn take<I>(&self, indices: &I) -> Result<Self>
    where I: TakeIndex + ?Sized {
        if indices.is_empty() {
            return Ok(self.slice(0..0));
        }
        IndexSelection::visitor(indices, false).select_entry(self)
    }

    pub fn take_with_optimize_size<I>(&self, indices: &I) -> Result<Self>
    where I: TakeIndex + ?Sized {
        if indices.is_empty() {
            return Ok(self.slice(0..0));
        }
        IndexSelection::visitor(indices, true).select_entry(self)
    }
}
