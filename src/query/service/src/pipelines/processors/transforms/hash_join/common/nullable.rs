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
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;

pub fn wrap_true_validity(
    entry: &BlockEntry,
    num_rows: usize,
    true_validity: &Bitmap,
) -> BlockEntry {
    if entry.data_type().is_nullable_or_null() {
        return entry.clone();
    }
    if let BlockEntry::Const(scalar, data_type, _) = entry
        && true_validity.null_count() == 0
    {
        return BlockEntry::new_const_column(data_type.wrap_nullable(), scalar.clone(), num_rows);
    }
    let mut validity = true_validity.clone();
    validity.slice(0, num_rows);
    entry.to_column().wrap_nullable(Some(validity)).into()
}

pub fn wrap_nullable_block(input: &DataBlock) -> DataBlock {
    let input_num_rows = input.num_rows();
    let true_validity = Bitmap::new_constant(true, input_num_rows);
    let nullable_columns = input
        .columns()
        .iter()
        .map(|c| wrap_true_validity(c, input_num_rows, &true_validity))
        .collect::<Vec<_>>();
    DataBlock::new(nullable_columns, input_num_rows)
}
