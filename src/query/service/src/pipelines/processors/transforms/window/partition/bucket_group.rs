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

//! Puts the rows of a bucket in window order by grouping, not by sorting the whole
//! bucket.
//!
//! A window needs the rows of each partition next to each other and sorted by its
//! ORDER BY, but not the partitions themselves in any order. So the rows are grouped
//! by partition with a hash of their partition key, laid out partition by partition
//! with a counting sort, and only the rows of each partition are sorted, by the order
//! columns alone. The columns are read through typed views, so the comparisons need
//! no dynamic dispatch.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::BuildHasherDefault;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types::BinaryColumn;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::F64;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::StringColumn;
use databend_common_expression::with_integer_mapped_type;

use super::IdentityHasher;
use crate::physical_plans::WindowPartitionTopNFunc;

/// The values of one key column, in a form that compares without dispatch.
enum Values {
    /// Integers, dates, timestamps, booleans and decimals of up to 128 bits.
    Int(Vec<i128>),
    Float(Vec<F64>),
    String(StringColumn),
    Binary(BinaryColumn),
}

/// One key column: its values and, when it has NULLs, which rows are valid.
pub struct KeyColumn {
    values: Values,
    validity: Option<Bitmap>,
}

impl KeyColumn {
    /// A typed view of `entry`, or `None` for a type without one.
    pub fn create(entry: &BlockEntry) -> Option<Self> {
        let column = entry.to_column();
        let (column, validity) = match column {
            Column::Nullable(nullable) => {
                let validity = nullable.validity().clone();
                let validity = (validity.null_count() > 0).then_some(validity);
                (nullable.column().clone(), validity)
            }
            column => (column, None),
        };
        let values = match column {
            Column::Number(NumberColumn::Float32(values)) => {
                Values::Float(values.iter().map(|v| F64::from(v.0 as f64)).collect())
            }
            Column::Number(NumberColumn::Float64(values)) => {
                Values::Float(values.iter().copied().collect())
            }
            Column::Number(number) => {
                Values::Int(with_integer_mapped_type!(|NUM_TYPE| match number {
                    NumberColumn::NUM_TYPE(values) => integers(&values),
                    _ => unreachable!("floats are handled above"),
                }))
            }
            Column::Date(values) => Values::Int(integers(&values)),
            Column::Timestamp(values) => Values::Int(integers(&values)),
            Column::TimestampNtz(values) => Values::Int(integers(&values)),
            Column::Boolean(values) => Values::Int(values.iter().map(i128::from).collect()),
            Column::Decimal(DecimalColumn::Decimal64(values, _)) => Values::Int(integers(&values)),
            Column::Decimal(DecimalColumn::Decimal128(values, _)) => Values::Int(integers(&values)),
            Column::String(values) => Values::String(values),
            Column::Binary(values) => Values::Binary(values),
            _ => return None,
        };
        Some(Self { values, validity })
    }

    fn valid(&self, row: usize) -> bool {
        self.validity.as_ref().is_none_or(|v| v.get_bit(row))
    }

    /// Whether two rows are equal, as `ScalarRef` compares them: NULL equals NULL.
    fn eq(&self, a: usize, b: usize) -> bool {
        match (self.valid(a), self.valid(b)) {
            (true, true) => match &self.values {
                Values::Int(values) => values[a] == values[b],
                Values::Float(values) => values[a] == values[b],
                Values::String(values) => unsafe {
                    values.index_unchecked(a) == values.index_unchecked(b)
                },
                Values::Binary(values) => unsafe {
                    values.index_unchecked(a) == values.index_unchecked(b)
                },
            },
            (false, false) => true,
            _ => false,
        }
    }

    /// The order of two valid rows' values.
    fn cmp_values(&self, a: usize, b: usize) -> Ordering {
        match &self.values {
            Values::Int(values) => values[a].cmp(&values[b]),
            Values::Float(values) => values[a].cmp(&values[b]),
            Values::String(values) => unsafe {
                values.index_unchecked(a).cmp(values.index_unchecked(b))
            },
            Values::Binary(values) => unsafe {
                values.index_unchecked(a).cmp(values.index_unchecked(b))
            },
        }
    }

    /// The order of two rows by `desc`, as the sort orders them.
    fn cmp(&self, a: usize, b: usize, desc: &SortColumnDescription) -> Ordering {
        let order = match (self.valid(a), self.valid(b)) {
            (true, true) => {
                let order = self.cmp_values(a, b);
                return if desc.asc { order } else { order.reverse() };
            }
            (false, false) => Ordering::Equal,
            (false, true) => Ordering::Less,
            (true, false) => Ordering::Greater,
        };
        if desc.nulls_first {
            order
        } else {
            order.reverse()
        }
    }

    /// Mixes the value of `row` into `hash`. Equal values, as [`Self::eq`] sees them,
    /// mix alike: `-0.0` as `0.0`, and every NaN as one.
    fn hash(&self, row: usize, hash: u64) -> u64 {
        let value = if !self.valid(row) {
            0x5bd1_e995
        } else {
            match &self.values {
                Values::Int(values) => {
                    let v = values[row] as u128;
                    (v as u64) ^ ((v >> 64) as u64).rotate_left(17)
                }
                Values::Float(values) => {
                    let v = values[row].0;
                    if v.is_nan() {
                        0x7ff8_0000_0000_0000
                    } else if v == 0.0 {
                        0
                    } else {
                        v.to_bits()
                    }
                }
                Values::String(values) => {
                    bytes_hash(unsafe { values.index_unchecked(row) }.as_bytes())
                }
                Values::Binary(values) => bytes_hash(unsafe { values.index_unchecked(row) }),
            }
        };
        (hash.rotate_left(23) ^ value).wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }
}

fn integers<T: Copy + Into<i128>>(values: &Buffer<T>) -> Vec<i128> {
    values.iter().map(|&v| v.into()).collect()
}

fn bytes_hash(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64 ^ bytes.len() as u64;
    let (words, rest) = bytes.as_chunks::<8>();
    for &word in words {
        let word = u64::from_le_bytes(word);
        hash = (hash.rotate_left(29) ^ word).wrapping_mul(0x100_0000_01b3);
    }
    for &byte in rest {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
    }
    hash
}

/// The rows of a bucket in window order, with the rank of each row when asked.
pub struct GroupedOrder {
    /// The rows, partition by partition, each partition sorted by the order columns.
    pub order: Vec<u32>,
    /// The zero-based rank of each row of `order`.
    pub ranks: Option<Vec<u64>>,
}

/// Puts the `rows` rows of a bucket in window order: grouped by the partition columns
/// `partition`, each partition sorted by the order columns `order_by`. With `func`, the
/// rows are ranked; with `top`, the rows ranked beyond it are left out.
pub fn group_order(
    rows: usize,
    partition: &[KeyColumn],
    order_by: &[(KeyColumn, SortColumnDescription)],
    func: Option<WindowPartitionTopNFunc>,
    top: Option<usize>,
) -> GroupedOrder {
    let cmp = |a: &u32, b: &u32| {
        for (column, desc) in order_by {
            let order = column.cmp(*a as usize, *b as usize, desc);
            if order != Ordering::Equal {
                return order;
            }
        }
        Ordering::Equal
    };
    // Only the first row of each partition is kept: keep the least row of each
    // partition as the rows are grouped, in one pass.
    let first_only = matches!(func, Some(WindowPartitionTopNFunc::RowNumber)) && top == Some(1);

    // The partition of each row, by a hash of its key and an exact comparison.
    let mut groups = vec![0u32; if first_only { 0 } else { rows }];
    let mut heads: HashMap<u64, u32, BuildHasherDefault<IdentityHasher>> = HashMap::default();
    let mut firsts: Vec<u32> = Vec::new();
    let mut next: Vec<u32> = Vec::new();
    for row in 0..rows {
        let hash = partition
            .iter()
            .fold(0, |hash, column| column.hash(row, hash));
        let head = heads.get(&hash).copied().unwrap_or(u32::MAX);
        let mut group = head;
        while group != u32::MAX {
            let first = firsts[group as usize] as usize;
            if partition.iter().all(|column| column.eq(first, row)) {
                break;
            }
            group = next[group as usize];
        }
        if group == u32::MAX {
            group = firsts.len() as u32;
            firsts.push(row as u32);
            next.push(head);
            heads.insert(hash, group);
        } else if first_only && cmp(&(row as u32), &firsts[group as usize]) == Ordering::Less {
            firsts[group as usize] = row as u32;
        }
        // Rows are not given groups when only the first of each is kept.
        if let Some(group_of_row) = groups.get_mut(row) {
            *group_of_row = group;
        }
    }
    if first_only {
        // `firsts` now holds the least row of each partition, of rank zero.
        let ranks = vec![0; firsts.len()];
        return GroupedOrder {
            order: firsts,
            ranks: Some(ranks),
        };
    }

    // Lay the rows out partition by partition.
    let mut offsets = vec![0u32; firsts.len() + 1];
    for &group in &groups {
        offsets[group as usize + 1] += 1;
    }
    for i in 1..offsets.len() {
        offsets[i] += offsets[i - 1];
    }
    let mut cursor = offsets.clone();
    let mut laid_out = vec![0u32; rows];
    for (row, &group) in groups.iter().enumerate() {
        laid_out[cursor[group as usize] as usize] = row as u32;
        cursor[group as usize] += 1;
    }
    drop(groups);

    let peers = |a: usize, b: usize| order_by.iter().all(|(column, _)| column.eq(a, b));

    let mut order = Vec::with_capacity(rows);
    let mut ranks = func.map(|_| Vec::with_capacity(rows));
    for window in offsets.windows(2) {
        let slice = &mut laid_out[window[0] as usize..window[1] as usize];
        if !order_by.is_empty() {
            match (func, top) {
                // Only the first `top` rows of the partition are kept: find them first.
                (Some(WindowPartitionTopNFunc::RowNumber), Some(top)) if top < slice.len() => {
                    slice.select_nth_unstable_by(top - 1, cmp);
                    slice[..top].sort_unstable_by(cmp);
                }
                _ => slice.sort_unstable_by(cmp),
            }
        }
        let Some(func) = func else {
            order.extend_from_slice(slice);
            continue;
        };
        let ranks = ranks.as_mut().unwrap();
        let mut rank = 0u64;
        for (position, &row) in slice.iter().enumerate() {
            if position > 0 {
                let new_peer = || !peers(slice[position - 1] as usize, row as usize);
                match func {
                    WindowPartitionTopNFunc::RowNumber => rank = position as u64,
                    WindowPartitionTopNFunc::Rank if new_peer() => rank = position as u64,
                    WindowPartitionTopNFunc::DenseRank if new_peer() => rank += 1,
                    _ => {}
                }
            }
            if top.is_some_and(|top| rank >= top as u64) {
                // Every later row of the partition ranks at least as far.
                break;
            }
            order.push(row);
            ranks.push(rank);
        }
    }
    GroupedOrder { order, ranks }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::FromData;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::StringType;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;

    fn desc(asc: bool, nulls_first: bool) -> SortColumnDescription {
        SortColumnDescription {
            offset: 0,
            asc,
            nulls_first,
        }
    }

    /// Partitions come out whole and sorted by the order columns, ranked as the window
    /// ranks them, and a top cut keeps exactly the rows ranked within it.
    #[test]
    fn test_group_order() {
        let mut rng = StdRng::seed_from_u64(11);
        let floats = [-0.0, 0.0, f64::NAN, -f64::NAN, 1.5, -2.0];
        for round in 0..60 {
            let rows = rng.gen_range(1..3000);
            let p1 = (0..rows)
                .map(|_| (!rng.gen_bool(0.1)).then(|| rng.gen_range(0..20)))
                .collect::<Vec<Option<i32>>>();
            let p2 = (0..rows)
                .map(|_| ["a", "bb", "", "ccc"][rng.gen_range(0..4)])
                .collect::<Vec<_>>();
            let o = (0..rows)
                .map(|_| (!rng.gen_bool(0.1)).then(|| F64::from(floats[rng.gen_range(0..6)])))
                .collect::<Vec<_>>();
            let entry = |column: Column| -> BlockEntry { column.into() };
            let partition = vec![
                KeyColumn::create(&entry(Int32Type::from_opt_data(p1.clone()))).unwrap(),
                KeyColumn::create(&entry(StringType::from_data(p2.clone()))).unwrap(),
            ];
            let order_desc = desc(round % 2 == 0, round % 3 == 0);
            let order_by = vec![(
                KeyColumn::create(&entry(Float64Type::from_opt_data(o.clone()))).unwrap(),
                order_desc.clone(),
            )];
            let func = [
                WindowPartitionTopNFunc::RowNumber,
                WindowPartitionTopNFunc::Rank,
                WindowPartitionTopNFunc::DenseRank,
            ][round % 3];
            // Every fifth round keeps the first row of each partition only.
            let top = (round % 4 != 0).then(|| match round % 5 {
                0 => 1,
                _ => rng.gen_range(1..6),
            });

            let grouped = group_order(rows, &partition, &order_by, Some(func), top);
            let ranks = grouped.ranks.unwrap();
            assert_eq!(ranks.len(), grouped.order.len());

            // Each partition is one run, sorted, ranked from zero.
            let key = |row: u32| (p1[row as usize], p2[row as usize]);
            let mut seen = HashMap::new();
            let mut kept_per_partition: HashMap<_, usize> = HashMap::new();
            for (i, &row) in grouped.order.iter().enumerate() {
                let new_run = i == 0 || key(grouped.order[i - 1]) != key(row);
                if new_run {
                    assert!(seen.insert(key(row), i).is_none(), "partition split");
                    assert_eq!(ranks[i], 0);
                } else {
                    let before = grouped.order[i - 1] as usize;
                    let order = order_by[0].0.cmp(before, row as usize, &order_desc);
                    assert_ne!(order, Ordering::Greater, "partition unsorted");
                    let peers = order_by[0].0.eq(before, row as usize);
                    let expected = match func {
                        WindowPartitionTopNFunc::RowNumber => ranks[i - 1] + 1,
                        WindowPartitionTopNFunc::Rank if peers => ranks[i - 1],
                        WindowPartitionTopNFunc::Rank => (i - seen[&key(row)]) as u64,
                        WindowPartitionTopNFunc::DenseRank if peers => ranks[i - 1],
                        WindowPartitionTopNFunc::DenseRank => ranks[i - 1] + 1,
                    };
                    assert_eq!(ranks[i], expected);
                }
                *kept_per_partition.entry(key(row)).or_default() += 1;
            }

            // The rows of each partition, and how many of them rank within `top`.
            let mut partitions: HashMap<_, Vec<usize>> = HashMap::new();
            for row in 0..rows {
                partitions.entry(key(row as u32)).or_default().push(row);
            }
            for (k, mut members) in partitions {
                members.sort_by(|&a, &b| order_by[0].0.cmp(a, b, &order_desc));
                let mut count = 0;
                let mut rank = 0;
                for (position, &row) in members.iter().enumerate() {
                    if position > 0 && !order_by[0].0.eq(members[position - 1], row) {
                        rank = match func {
                            WindowPartitionTopNFunc::DenseRank => rank + 1,
                            _ => position,
                        };
                    } else if position > 0 && matches!(func, WindowPartitionTopNFunc::RowNumber) {
                        rank = position;
                    }
                    if top.is_none_or(|top| rank < top) {
                        count += 1;
                    }
                }
                assert_eq!(kept_per_partition.get(&k).copied().unwrap_or(0), count);
                // The first kept row of the partition ranks first.
                let first = grouped.order[seen[&k]] as usize;
                assert_eq!(
                    order_by[0].0.cmp(first, members[0], &order_desc),
                    Ordering::Equal
                );
            }
        }
    }
}
