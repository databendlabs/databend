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

use std::cmp::Ordering;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::group_hash_entries;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::StringColumn;
use databend_common_expression::types::encoded::NarrowBuffer;
use databend_common_expression::with_number_type;

const EMPTY_SLOT: u32 = u32::MAX;

/// Fibonacci hash mixer used before power-of-two bucket indexing.
///
/// `WindowPartitionExchange` routes rows with `hash % num_partitions`, so when
/// `num_partitions` is a power of two (e.g. 8, 16, 32), every row received by a
/// partition shares the same low bits of `hash`. Mixing spreads all bits before
/// masking to a bucket index.
#[inline(always)]
pub(crate) fn mix_hash(hash: u64) -> u64 {
    let mixed = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    mixed ^ (mixed >> 32)
}

/// Whether `group_hash_entries` is canonical for `ty`: equal values always
/// produce equal hashes.
///
/// Non-canonical types such as `Variant` (where `1` and `1.0` compare equal
/// with different hashes) must keep the sort-based partition collect path so
/// that equal keys landing in the same partition are still grouped adjacently.
pub(crate) fn has_canonical_partition_hash(ty: &DataType) -> bool {
    match ty {
        DataType::Null
        | DataType::Boolean
        | DataType::Number(_)
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::String
        | DataType::Binary
        | DataType::Decimal(_) => true,
        DataType::Nullable(inner) => has_canonical_partition_hash(inner),
        _ => false,
    }
}

/// Drop order-by columns that are already part of `partition_indices`: within
/// one partition those columns are guaranteed equal.
pub(crate) fn filter_non_partition_order_by(
    partition_indices: &[usize],
    order_by: &[SortColumnDescription],
) -> Vec<SortColumnDescription> {
    order_by
        .iter()
        .filter(|desc| !partition_indices.contains(&desc.offset))
        .cloned()
        .collect()
}

#[inline(always)]
fn narrow_get(buf: &NarrowBuffer, idx: usize) -> usize {
    match buf {
        NarrowBuffer::U8(b) => b[idx] as usize,
        NarrowBuffer::U16(b) => b[idx] as usize,
        NarrowBuffer::U32(b) => b[idx] as usize,
        NarrowBuffer::U64(b) => b[idx] as usize,
    }
}

/// Compare two rows across `partition_indices` for window partition equality
/// (`NULL == NULL`, `NaN == NaN`), matching `SortCompare` and `TransformWindow`.
#[inline]
pub(crate) fn partition_keys_equal(
    block_a: &DataBlock,
    row_a: usize,
    block_b: &DataBlock,
    row_b: usize,
    partition_indices: &[usize],
) -> bool {
    for &offset in partition_indices {
        if !entry_eq(
            block_a.get_by_offset(offset),
            row_a,
            block_b.get_by_offset(offset),
            row_b,
        ) {
            return false;
        }
    }
    true
}

/// Compare two rows across `order_by` descriptions respecting each column's
/// `asc` and `nulls_first`, matching `SortCompare`.
#[inline]
pub(crate) fn order_keys_cmp(
    block_a: &DataBlock,
    row_a: usize,
    block_b: &DataBlock,
    row_b: usize,
    order_by: &[SortColumnDescription],
) -> Ordering {
    for desc in order_by {
        let ord = entry_cmp(
            block_a.get_by_offset(desc.offset),
            row_a,
            block_b.get_by_offset(desc.offset),
            row_b,
            desc.asc,
            desc.nulls_first,
        );
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

#[inline]
fn entry_eq(entry_a: &BlockEntry, row_a: usize, entry_b: &BlockEntry, row_b: usize) -> bool {
    match (entry_a, entry_b) {
        (BlockEntry::Column(col_a), BlockEntry::Column(col_b)) => {
            column_eq(col_a, row_a, col_b, row_b)
        }
        _ => scalar_eq_opt(entry_a.index(row_a), entry_b.index(row_b)),
    }
}

#[inline]
fn entry_cmp(
    entry_a: &BlockEntry,
    row_a: usize,
    entry_b: &BlockEntry,
    row_b: usize,
    asc: bool,
    nulls_first: bool,
) -> Ordering {
    match (entry_a, entry_b) {
        (BlockEntry::Column(col_a), BlockEntry::Column(col_b)) => {
            column_cmp(col_a, row_a, col_b, row_b, asc, nulls_first)
        }
        _ => scalar_cmp_opt(entry_a.index(row_a), entry_b.index(row_b), asc, nulls_first),
    }
}

#[inline]
fn scalar_eq_opt(a: Option<ScalarRef<'_>>, b: Option<ScalarRef<'_>>) -> bool {
    match (a, b) {
        (Some(ScalarRef::Null), Some(ScalarRef::Null)) | (None, None) => true,
        (Some(ScalarRef::Null), _) | (_, Some(ScalarRef::Null)) | (None, _) | (_, None) => false,
        (Some(a), Some(b)) => a == b,
    }
}

#[inline]
fn scalar_cmp_opt(
    a: Option<ScalarRef<'_>>,
    b: Option<ScalarRef<'_>>,
    asc: bool,
    nulls_first: bool,
) -> Ordering {
    match (a, b) {
        (Some(ScalarRef::Null), Some(ScalarRef::Null)) | (None, None) => Ordering::Equal,
        (Some(ScalarRef::Null), _) | (None, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, Some(ScalarRef::Null)) | (_, None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(a), Some(b)) => {
            if asc {
                a.cmp(&b)
            } else {
                b.cmp(&a)
            }
        }
    }
}

fn column_eq(col_a: &Column, row_a: usize, col_b: &Column, row_b: usize) -> bool {
    match (col_a, col_b) {
        (Column::Null { .. }, Column::Null { .. })
        | (Column::EmptyArray { .. }, Column::EmptyArray { .. })
        | (Column::EmptyMap { .. }, Column::EmptyMap { .. }) => true,
        (Column::Boolean(a), Column::Boolean(b)) => a.get_bit(row_a) == b.get_bit(row_b),
        (Column::Date(a), Column::Date(b)) => a[row_a] == b[row_b],
        (Column::Timestamp(a), Column::Timestamp(b))
        | (Column::TimestampNtz(a), Column::TimestampNtz(b)) => a[row_a] == b[row_b],
        (Column::String(a), Column::String(b)) => StringColumn::equal(a, row_a, b, row_b),
        (Column::Binary(a), Column::Binary(b)) => a.index(row_a) == b.index(row_b),
        (Column::Number(a), Column::Number(b)) => {
            with_number_type!(|NUM_TYPE| match (a, b) {
                (NumberColumn::NUM_TYPE(a), NumberColumn::NUM_TYPE(b)) => a[row_a] == b[row_b],
                _ => scalar_eq_opt(col_a.index(row_a), col_b.index(row_b)),
            })
        }
        (Column::Decimal(a), Column::Decimal(b)) => match (a, b) {
            (DecimalColumn::Decimal64(a, _), DecimalColumn::Decimal64(b, _)) => {
                a[row_a] == b[row_b]
            }
            (DecimalColumn::Decimal128(a, _), DecimalColumn::Decimal128(b, _)) => {
                a[row_a] == b[row_b]
            }
            (DecimalColumn::Decimal256(a, _), DecimalColumn::Decimal256(b, _)) => {
                a[row_a] == b[row_b]
            }
            _ => scalar_eq_opt(col_a.index(row_a), col_b.index(row_b)),
        },
        (Column::Nullable(a), Column::Nullable(b)) => {
            let va = a.validity().get_bit(row_a);
            let vb = b.validity().get_bit(row_b);
            if va != vb {
                return false;
            }
            if !va {
                return true;
            }
            column_eq(a.column(), row_a, b.column(), row_b)
        }
        (Column::Encoded(a), Column::Encoded(b)) => {
            if let (Some(da), Some(db)) = (a.as_dict(), b.as_dict()) {
                let ka = narrow_get(&da.keys, row_a);
                let kb = narrow_get(&db.keys, row_b);
                column_eq(&da.values, ka, &db.values, kb)
            } else {
                scalar_eq_opt(col_a.index(row_a), col_b.index(row_b))
            }
        }
        (Column::Encoded(a), col_b) => {
            if let Some(da) = a.as_dict() {
                let ka = narrow_get(&da.keys, row_a);
                column_eq(&da.values, ka, col_b, row_b)
            } else {
                scalar_eq_opt(col_a.index(row_a), col_b.index(row_b))
            }
        }
        (col_a, Column::Encoded(b)) => {
            if let Some(db) = b.as_dict() {
                let kb = narrow_get(&db.keys, row_b);
                column_eq(col_a, row_a, &db.values, kb)
            } else {
                scalar_eq_opt(col_a.index(row_a), col_b.index(row_b))
            }
        }
        _ => scalar_eq_opt(col_a.index(row_a), col_b.index(row_b)),
    }
}

#[inline]
fn apply_asc(ord: Ordering, asc: bool) -> Ordering {
    if asc { ord } else { ord.reverse() }
}

fn column_cmp(
    col_a: &Column,
    row_a: usize,
    col_b: &Column,
    row_b: usize,
    asc: bool,
    nulls_first: bool,
) -> Ordering {
    match (col_a, col_b) {
        (Column::Null { .. }, Column::Null { .. })
        | (Column::EmptyArray { .. }, Column::EmptyArray { .. })
        | (Column::EmptyMap { .. }, Column::EmptyMap { .. }) => Ordering::Equal,
        (Column::Boolean(a), Column::Boolean(b)) => {
            apply_asc(a.get_bit(row_a).cmp(&b.get_bit(row_b)), asc)
        }
        (Column::Date(a), Column::Date(b)) => apply_asc(a[row_a].cmp(&b[row_b]), asc),
        (Column::Timestamp(a), Column::Timestamp(b))
        | (Column::TimestampNtz(a), Column::TimestampNtz(b)) => {
            apply_asc(a[row_a].cmp(&b[row_b]), asc)
        }
        (Column::String(a), Column::String(b)) => {
            apply_asc(StringColumn::compare(a, row_a, b, row_b), asc)
        }
        (Column::Binary(a), Column::Binary(b)) => {
            apply_asc(a.index(row_a).cmp(&b.index(row_b)), asc)
        }
        (Column::Number(a), Column::Number(b)) => {
            with_number_type!(|NUM_TYPE| match (a, b) {
                (NumberColumn::NUM_TYPE(a), NumberColumn::NUM_TYPE(b)) => {
                    apply_asc(a[row_a].cmp(&b[row_b]), asc)
                }
                _ => scalar_cmp_opt(col_a.index(row_a), col_b.index(row_b), asc, nulls_first),
            })
        }
        (Column::Decimal(a), Column::Decimal(b)) => match (a, b) {
            (DecimalColumn::Decimal64(a, _), DecimalColumn::Decimal64(b, _)) => {
                apply_asc(a[row_a].cmp(&b[row_b]), asc)
            }
            (DecimalColumn::Decimal128(a, _), DecimalColumn::Decimal128(b, _)) => {
                apply_asc(a[row_a].cmp(&b[row_b]), asc)
            }
            (DecimalColumn::Decimal256(a, _), DecimalColumn::Decimal256(b, _)) => {
                apply_asc(a[row_a].cmp(&b[row_b]), asc)
            }
            _ => scalar_cmp_opt(col_a.index(row_a), col_b.index(row_b), asc, nulls_first),
        },
        (Column::Nullable(a), Column::Nullable(b)) => {
            match (a.validity().get_bit(row_a), b.validity().get_bit(row_b)) {
                (true, true) => column_cmp(a.column(), row_a, b.column(), row_b, asc, nulls_first),
                (true, false) => {
                    if nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (false, true) => {
                    if nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (false, false) => Ordering::Equal,
            }
        }
        (Column::Encoded(a), Column::Encoded(b)) => {
            if let (Some(da), Some(db)) = (a.as_dict(), b.as_dict()) {
                let ka = narrow_get(&da.keys, row_a);
                let kb = narrow_get(&db.keys, row_b);
                column_cmp(&da.values, ka, &db.values, kb, asc, nulls_first)
            } else {
                scalar_cmp_opt(col_a.index(row_a), col_b.index(row_b), asc, nulls_first)
            }
        }
        (Column::Encoded(a), col_b) => {
            if let Some(da) = a.as_dict() {
                let ka = narrow_get(&da.keys, row_a);
                column_cmp(&da.values, ka, col_b, row_b, asc, nulls_first)
            } else {
                scalar_cmp_opt(col_a.index(row_a), col_b.index(row_b), asc, nulls_first)
            }
        }
        (col_a, Column::Encoded(b)) => {
            if let Some(db) = b.as_dict() {
                let kb = narrow_get(&db.keys, row_b);
                column_cmp(col_a, row_a, &db.values, kb, asc, nulls_first)
            } else {
                scalar_cmp_opt(col_a.index(row_a), col_b.index(row_b), asc, nulls_first)
            }
        }
        _ => scalar_cmp_opt(col_a.index(row_a), col_b.index(row_b), asc, nulls_first),
    }
}

/// O(N) hash-based top-1 selection within a single `DataBlock` for
/// `ROW_NUMBER() = 1`.
///
/// Returns `None` when every row in `block` belongs to a distinct
/// `(hash, partition_keys)` group (so the caller can keep `block` zero-copy),
/// or `Some(kept)` with the winning row indices in ascending original row order
/// (giving sequential memory access during `DataBlock::take`).
fn hash_top1_kept_indices(
    block: &DataBlock,
    partition_indices: &[usize],
    order_by: &[SortColumnDescription],
) -> Option<Vec<u32>> {
    let rows = block.num_rows();
    if rows <= 1 {
        return None;
    }

    let mut hashes = vec![0u64; rows];
    group_hash_entries(
        ProjectedBlock::project(partition_indices, block),
        &mut hashes,
    );

    // Filter out constant partition columns within this single block: every row
    // in the same block has an identical constant value.
    let non_const_partition: Vec<usize> = partition_indices
        .iter()
        .copied()
        .filter(|&offset| !matches!(block.get_by_offset(offset), BlockEntry::Const(..)))
        .collect();
    let non_const_order: Vec<SortColumnDescription> = order_by
        .iter()
        .filter(|desc| !matches!(block.get_by_offset(desc.offset), BlockEntry::Const(..)))
        .cloned()
        .collect();

    let capacity = (rows * 2).next_power_of_two().max(16);
    let mask = capacity - 1;
    let mut slots = vec![EMPTY_SLOT; capacity];
    let mut is_winner = vec![0u8; rows];
    let mut unique_count = 0usize;

    for (row, &hash) in hashes.iter().enumerate() {
        let mut slot = (mix_hash(hash) as usize) & mask;
        loop {
            let existing = slots[slot];
            if existing == EMPTY_SLOT {
                slots[slot] = row as u32;
                is_winner[row] = 1;
                unique_count += 1;
                break;
            }
            let existing_idx = existing as usize;
            if hashes[existing_idx] == hash
                && partition_keys_equal(block, existing_idx, block, row, &non_const_partition)
            {
                if !non_const_order.is_empty()
                    && order_keys_cmp(block, row, block, existing_idx, &non_const_order)
                        == Ordering::Less
                {
                    slots[slot] = row as u32;
                    is_winner[existing_idx] = 0;
                    is_winner[row] = 1;
                }
                break;
            }
            slot = (slot + 1) & mask;
        }
    }

    if unique_count == rows {
        return None;
    }

    let mut kept = Vec::with_capacity(unique_count);
    for (row, &flag) in is_winner.iter().enumerate() {
        if flag != 0 {
            kept.push(row as u32);
        }
    }
    Some(kept)
}

/// Returns the winning row indices of `block` for `ROW_NUMBER() = 1` in
/// ascending original row order.
pub(crate) fn hash_top1_rows(
    block: &DataBlock,
    partition_indices: &[usize],
    order_by: &[SortColumnDescription],
) -> Vec<u32> {
    match hash_top1_kept_indices(block, partition_indices, order_by) {
        Some(kept) => kept,
        None => (0..block.num_rows() as u32).collect(),
    }
}

/// Drops rows in `block` that cannot win `ROW_NUMBER() = 1` within their
/// `(hash, partition_keys)` group, returning `block` zero-copy when every row
/// survives.
pub(crate) fn hash_top1_truncate(
    block: DataBlock,
    partition_indices: &[usize],
    order_by: &[SortColumnDescription],
) -> Result<DataBlock> {
    match hash_top1_kept_indices(&block, partition_indices, order_by) {
        Some(kept) => block.take(kept.as_slice()),
        None => Ok(block),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::SortCompare;
    use databend_common_expression::Value;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::types::encoded::DictColumn;
    use databend_common_expression::types::encoded::EncodedColumn;
    use databend_common_expression::types::encoded::NarrowBuffer;
    use databend_common_expression::visitor::ValueVisitor;

    use super::*;

    /// Reference implementation matching legacy `SortCompare` top-1 selection.
    fn reference_sort_top1_keys(
        block: &DataBlock,
        partition_indices: &[usize],
        order_by: &[SortColumnDescription],
    ) -> Vec<(Vec<String>, Vec<String>)> {
        let rows = block.num_rows();
        if rows == 0 {
            return vec![];
        }
        let sort_desc: Vec<SortColumnDescription> = std::iter::once(0)
            .chain(partition_indices.iter().copied())
            .map(|offset| SortColumnDescription {
                offset,
                asc: true,
                nulls_first: false,
            })
            .chain(order_by.iter().cloned())
            .collect();

        let mut sort_compare = SortCompare::with_force_equality(sort_desc.clone(), rows);
        let mut hashes = vec![0u64; rows];
        group_hash_entries(
            ProjectedBlock::project(partition_indices, block),
            &mut hashes,
        );
        sort_compare
            .visit_value(Value::Column(UInt64Type::from_data(hashes)))
            .unwrap();
        sort_compare.increment_column_index();
        for &offset in partition_indices {
            sort_compare
                .visit_value(block.get_by_offset(offset).value())
                .unwrap();
            sort_compare.increment_column_index();
        }
        let partition_equality = sort_compare.equality_index().to_vec();
        for desc in sort_desc.iter().skip(1 + partition_indices.len()) {
            sort_compare
                .visit_value(block.get_by_offset(desc.offset).value())
                .unwrap();
            sort_compare.increment_column_index();
        }
        let perm = sort_compare.take_permutation();

        let mut kept = Vec::new();
        let mut start = 0;
        let mut cur = 0;
        while cur < rows {
            kept.push(perm[start]);
            cur = start + 1;
            while cur < rows {
                if partition_equality[cur] == 0 {
                    start = cur;
                    break;
                }
                cur += 1;
            }
        }
        extract_key_signatures(block, &kept, partition_indices, order_by)
    }

    fn extract_key_signatures(
        block: &DataBlock,
        rows: &[u32],
        partition_indices: &[usize],
        order_by: &[SortColumnDescription],
    ) -> Vec<(Vec<String>, Vec<String>)> {
        let mut sigs: Vec<(Vec<String>, Vec<String>)> = rows
            .iter()
            .map(|&r| {
                let p = partition_indices
                    .iter()
                    .map(|&off| format!("{:?}", block.get_by_offset(off).index(r as usize)))
                    .collect();
                let o = order_by
                    .iter()
                    .map(|d| format!("{:?}", block.get_by_offset(d.offset).index(r as usize)))
                    .collect();
                (p, o)
            })
            .collect();
        sigs.sort();
        sigs
    }

    #[test]
    fn test_hash_top1_asc_desc_nulls_first_last() -> Result<()> {
        let block = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["k1", "k1", "k1", "k1", "k2", "k2", "k2"]),
            Int32Type::from_opt_data(vec![
                Some(20),
                None,
                Some(10),
                Some(30),
                Some(5),
                None,
                Some(1),
            ]),
        ]);

        let cases = [
            // (asc, nulls_first, expected winning rows)
            (true, false, vec![2, 6]),  // k1: 10 (row 2), k2: 1 (row 6)
            (true, true, vec![1, 5]),   // k1: NULL (row 1), k2: NULL (row 5)
            (false, false, vec![3, 4]), // k1: 30 (row 3), k2: 5 (row 4)
            (false, true, vec![1, 5]),  // k1: NULL (row 1), k2: NULL (row 5)
        ];

        for (asc, nulls_first, expected) in cases {
            let order_by = vec![SortColumnDescription {
                offset: 1,
                asc,
                nulls_first,
            }];
            let rows = hash_top1_rows(&block, &[0], &order_by);
            assert_eq!(rows, expected, "asc={asc}, nulls_first={nulls_first}");
            assert_eq!(
                extract_key_signatures(&block, &rows, &[0], &order_by),
                reference_sort_top1_keys(&block, &[0], &order_by),
            );
        }
        Ok(())
    }

    #[test]
    fn test_hash_top1_multi_col_partition_and_order_with_nulls() -> Result<()> {
        let block = DataBlock::new(
            vec![
                StringType::from_opt_data(vec![
                    Some("a"),
                    Some("a"),
                    Some("a"),
                    None,
                    None,
                    None,
                    Some("a"),
                ])
                .into(),
                Int32Type::from_opt_data(vec![
                    Some(1),
                    Some(1),
                    None,
                    None,
                    None,
                    Some(1),
                    Some(1),
                ])
                .into(),
                BlockEntry::new_const_column_arg::<StringType>("site".to_string(), 7),
                Int64Type::from_opt_data(vec![
                    Some(100),
                    Some(200),
                    Some(50),
                    Some(10),
                    Some(10),
                    Some(99),
                    Some(200),
                ])
                .into(),
                Int32Type::from_data(vec![5, 3, 1, 9, 2, 0, 8]).into(),
            ],
            7,
        );

        // ORDER BY col3 DESC NULLS LAST, col4 ASC NULLS LAST
        let order_by = vec![
            SortColumnDescription {
                offset: 3,
                asc: false,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 4,
                asc: true,
                nulls_first: false,
            },
        ];
        // Partitions:
        // ("a", 1, "site"): rows [0 (100,5), 1 (200,3), 6 (200,8)] -> winner 1 (200,3)
        // ("a", NULL, "site"): row [2] -> winner 2
        // (NULL, NULL, "site"): rows [3 (10,9), 4 (10,2)] -> winner 4 (10,2)
        // (NULL, 1, "site"): row [5] -> winner 5
        let rows = hash_top1_rows(&block, &[0, 1, 2], &order_by);
        assert_eq!(rows, vec![1, 2, 4, 5]);
        assert_eq!(
            extract_key_signatures(&block, &rows, &[0, 1, 2], &order_by),
            reference_sort_top1_keys(&block, &[0, 1, 2], &order_by),
        );
        Ok(())
    }

    #[test]
    fn test_hash_top1_ties_empty_order_and_zero_copy() -> Result<()> {
        // Duplicate order keys: deterministically keeps one row per partition.
        let tied = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 2, 2]),
            Int32Type::from_data(vec![10, 10, 20, 20]),
            StringType::from_data(vec!["p0", "p1", "p2", "p3"]),
        ]);
        let order_by = vec![SortColumnDescription {
            offset: 1,
            asc: false,
            nulls_first: false,
        }];
        let rows = hash_top1_rows(&tied, &[0], &order_by);
        assert_eq!(rows, vec![0, 2]);

        // Empty ORDER BY: keeps first row of each partition.
        let rows_no_order = hash_top1_rows(&tied, &[0], &[]);
        assert_eq!(rows_no_order, vec![0, 2]);

        // Single-row and all-unique blocks return zero-copy.
        let unique_col = Int32Type::from_data(vec![10, 20, 30, 40]);
        let buf = Int32Type::try_downcast_column(&unique_col)?;
        let unique = DataBlock::new_from_columns(vec![unique_col]);
        assert_eq!(buf.shared_count_strong(), 2);
        let out = hash_top1_truncate(unique, &[0], &[])?;
        assert_eq!(out.num_rows(), 4);
        assert_eq!(buf.shared_count_strong(), 2);
        Ok(())
    }

    #[test]
    fn test_hash_top1_dict_encoded_columns() -> Result<()> {
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn {
            keys: NarrowBuffer::U8(vec![0, 1, 0, 1, 2].into()),
            values: StringType::from_data(vec!["item-a", "item-b", "item-c"]),
        })));
        let block = DataBlock::new_from_columns(vec![
            dict_col,
            Int64Type::from_data(vec![10, 50, 30, 20, 5]),
        ]);
        let order_by = vec![SortColumnDescription {
            offset: 1,
            asc: false,
            nulls_first: false,
        }];
        let rows = hash_top1_rows(&block, &[0], &order_by);
        // item-a: max(10,30)=row 2; item-b: max(50,20)=row 1; item-c: row 4
        assert_eq!(rows, vec![1, 2, 4]);
        assert_eq!(
            extract_key_signatures(&block, &rows, &[0], &order_by),
            reference_sort_top1_keys(&block, &[0], &order_by),
        );
        Ok(())
    }

    #[test]
    fn test_canonical_partition_hash_classification() {
        assert!(has_canonical_partition_hash(&DataType::String));
        assert!(has_canonical_partition_hash(&DataType::Nullable(Box::new(
            DataType::String
        ))));
        assert!(has_canonical_partition_hash(&DataType::Timestamp));
        assert!(!has_canonical_partition_hash(&DataType::Variant));
        assert!(!has_canonical_partition_hash(&DataType::Nullable(
            Box::new(DataType::Variant)
        )));
        assert!(!has_canonical_partition_hash(&DataType::Array(Box::new(
            DataType::Variant
        ))));
    }

    #[test]
    fn test_variant_different_hashes_kept_separate_in_batch() -> Result<()> {
        let key = |text: &str| {
            jsonb::parse_value(text.as_bytes())
                .unwrap()
                .to_vec()
                .unwrap()
        };
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![10, 20]),
            VariantType::from_data(vec![key("1"), key("1.0")]),
        ]);
        let order_by = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        let rows = hash_top1_rows(&block, &[1], &order_by);
        assert_eq!(rows, vec![0, 1]);
        Ok(())
    }
}
