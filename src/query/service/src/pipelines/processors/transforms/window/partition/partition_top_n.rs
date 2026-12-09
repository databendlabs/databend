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

use databend_common_column::bitmap::MutableBitmap;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::with_number_mapped_type;

use crate::physical_plans::WindowPartitionTopNFunc;

/// Finds the rows that rank beyond `top` of their window partition, for a window whose
/// result is filtered by `row_number`, `rank` or `dense_rank`.
///
/// The rows must be the input of the window: sorted by the partition columns and then
/// the order columns, with the rows of each partition one after another, across blocks
/// too. It ranks the rows as the window does, carrying the last row of a block over to
/// the next, so it finds exactly the rows the filter after the window would drop, before
/// the window computes them.
///
/// Rows are in one partition, and in one peer group, when their columns compare equal
/// as `ScalarRef`, as `TransformWindow` compares them.
pub struct PartitionTopN {
    partition_by: Box<[usize]>,
    order_by: Box<[usize]>,
    top: usize,
    func: WindowPartitionTopNFunc,
    last: Option<LastRow>,
}

/// The last row of the previous block, and its zero-based place in its partition.
struct LastRow {
    partition: Vec<Scalar>,
    order: Vec<Scalar>,
    row_in_partition: usize,
    rank: usize,
}

impl PartitionTopN {
    pub fn new(
        partition_by: Vec<usize>,
        order_by: Vec<usize>,
        top: usize,
        func: WindowPartitionTopNFunc,
    ) -> Self {
        assert!(top > 0);
        PartitionTopN {
            partition_by: partition_by.into(),
            order_by: order_by.into(),
            top,
            func,
            last: None,
        }
    }

    fn equal_to(columns: &[usize], values: &[Scalar], block: &DataBlock, row: usize) -> bool {
        columns.iter().zip(values).all(|(&offset, value)| {
            block.get_by_offset(offset).index(row).unwrap() == value.as_ref()
        })
    }

    fn values(columns: &[usize], block: &DataBlock, row: usize) -> Vec<Scalar> {
        columns
            .iter()
            .map(|&offset| block.get_by_offset(offset).index(row).unwrap().to_owned())
            .collect()
    }

    /// The zero-based rank of each row of `block`, as the window ranks it: its row
    /// number, the row number of its first peer, or the number of peer groups before its
    /// own, in its partition.
    pub fn ranks(&mut self, block: &DataBlock) -> Vec<u64> {
        let rows = block.num_rows();
        if rows == 0 {
            return vec![];
        }
        // Whether each row starts a partition, and a peer group, as the row before it
        // ends one; the first row is compared with the last row of the last block.
        let mut new_partition = vec![false; rows];
        mark_changes(block, &self.partition_by, &mut new_partition);
        let mut new_peers = None;
        if !matches!(self.func, WindowPartitionTopNFunc::RowNumber) {
            let mut changes = new_partition.clone();
            mark_changes(block, &self.order_by, &mut changes);
            new_peers = Some(changes);
        }
        let (mut row_in_partition, mut rank) = (0, 0);
        match &self.last {
            Some(last) if Self::equal_to(&self.partition_by, &last.partition, block, 0) => {
                new_partition[0] = false;
                row_in_partition = last.row_in_partition;
                rank = last.rank;
                if let Some(new_peers) = &mut new_peers {
                    new_peers[0] = !Self::equal_to(&self.order_by, &last.order, block, 0);
                }
            }
            _ => {
                new_partition[0] = true;
                if let Some(new_peers) = &mut new_peers {
                    new_peers[0] = true;
                }
            }
        }

        let mut ranks = Vec::with_capacity(rows);
        for row in 0..rows {
            if new_partition[row] {
                row_in_partition = 0;
                rank = 0;
            } else {
                row_in_partition += 1;
                match (self.func, &new_peers) {
                    (WindowPartitionTopNFunc::Rank, Some(new_peers)) if new_peers[row] => {
                        rank = row_in_partition;
                    }
                    (WindowPartitionTopNFunc::DenseRank, Some(new_peers)) if new_peers[row] => {
                        rank += 1;
                    }
                    (WindowPartitionTopNFunc::RowNumber, _) => rank = row_in_partition,
                    _ => {}
                }
            }
            ranks.push(rank as u64);
        }
        self.last = Some(LastRow {
            partition: Self::values(&self.partition_by, block, rows - 1),
            order: Self::values(&self.order_by, block, rows - 1),
            row_in_partition,
            rank,
        });
        ranks
    }

    /// The rows to keep, or `None` to keep them all.
    pub fn keep_rows(&mut self, block: &DataBlock) -> Option<MutableBitmap> {
        let ranks = self.ranks(block);
        let top = self.top as u64;
        if ranks.iter().all(|&rank| rank < top) {
            return None;
        }
        Some(ranks.iter().map(|&rank| rank < top).collect())
    }
}

/// Marks each row of `block` whose `columns` differ from the row before, comparing
/// values as `ScalarRef` does. The first row is not compared.
pub fn mark_changes(block: &DataBlock, columns: &[usize], changes: &mut [bool]) {
    for &offset in columns {
        let entry = block.get_by_offset(offset);
        if entry.as_scalar().is_some() {
            continue;
        }
        mark_column_changes(&entry.to_column(), changes);
    }
}

fn mark_slice_changes<T: PartialEq>(values: &[T], changes: &mut [bool]) {
    for (change, pair) in changes[1..].iter_mut().zip(values.windows(2)) {
        *change |= pair[0] != pair[1];
    }
}

fn mark_column_changes(column: &Column, changes: &mut [bool]) {
    match column {
        Column::Number(number) => with_number_mapped_type!(|NUM_TYPE| match number {
            NumberColumn::NUM_TYPE(values) => mark_slice_changes(values.as_slice(), changes),
        }),
        Column::Date(values) => mark_slice_changes(values.as_slice(), changes),
        Column::Timestamp(values) => mark_slice_changes(values.as_slice(), changes),
        Column::TimestampNtz(values) => mark_slice_changes(values.as_slice(), changes),
        Column::String(values) => {
            for (row, change) in changes.iter_mut().enumerate().skip(1) {
                *change |=
                    unsafe { values.index_unchecked(row - 1) != values.index_unchecked(row) };
            }
        }
        Column::Nullable(nullable) => {
            // A NULL equals a NULL and differs from any value.
            let validity = nullable.validity();
            let mut inner = vec![false; changes.len()];
            mark_column_changes(nullable.column(), &mut inner);
            for row in 1..changes.len() {
                let (before, now) = (validity.get_bit(row - 1), validity.get_bit(row));
                changes[row] |= before != now || (now && inner[row]);
            }
        }
        column => {
            for (row, change) in changes.iter_mut().enumerate().skip(1) {
                *change |= column.index(row - 1).unwrap() != column.index(row).unwrap();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;

    use super::*;

    /// Rows kept of `block`, which must be sorted by `(partition_by, order_by)`.
    fn kept(
        partition_by: Vec<usize>,
        order_by: Vec<usize>,
        top: usize,
        func: WindowPartitionTopNFunc,
        block: DataBlock,
    ) -> DataBlock {
        let mut top_n = PartitionTopN::new(partition_by, order_by, top, func);
        filter(&mut top_n, block)
    }

    fn filter(top_n: &mut PartitionTopN, block: DataBlock) -> DataBlock {
        match top_n.keep_rows(&block) {
            Some(keep) => block.filter_with_bitmap(&keep.into()).unwrap(),
            None => block,
        }
    }

    fn int_column(block: &DataBlock, offset: usize) -> Vec<i32> {
        block
            .get_by_offset(offset)
            .to_column()
            .as_number()
            .unwrap()
            .as_int32()
            .unwrap()
            .to_vec()
    }

    #[test]
    fn test_row_number() {
        // Partitions (p, q): (1, a): 4 rows, (1, b): 1 row, (2, a): 3 rows.
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 1, 1, 1, 2, 2, 2]),
            StringType::from_data(vec!["a", "a", "a", "a", "b", "a", "a", "a"]),
            Int32Type::from_data(vec![1, 2, 2, 3, 1, 5, 6, 7]),
        ]);
        let out = kept(
            vec![0, 1],
            vec![2],
            2,
            WindowPartitionTopNFunc::RowNumber,
            block,
        );
        assert_eq!(int_column(&out, 2), vec![1, 2, 1, 5, 6]);
    }

    #[test]
    fn test_rank() {
        // Partition 1 has ranks 1, 1, 1, 4, 5: the three tied rows are kept with top 2.
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 1, 1, 1, 2, 2]),
            Int32Type::from_data(vec![7, 7, 7, 8, 9, 1, 2]),
        ]);
        let out = kept(vec![0], vec![1], 2, WindowPartitionTopNFunc::Rank, block);
        assert_eq!(int_column(&out, 1), vec![7, 7, 7, 1, 2]);

        // With top 4 the rank 4 row is kept too.
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 1, 1, 1]),
            Int32Type::from_data(vec![7, 7, 7, 8, 9]),
        ]);
        let out = kept(vec![0], vec![1], 4, WindowPartitionTopNFunc::Rank, block);
        assert_eq!(int_column(&out, 1), vec![7, 7, 7, 8]);
    }

    #[test]
    fn test_dense_rank() {
        // Dense ranks 1, 1, 2, 2, 3, 4: top 3 keeps the first five rows.
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 1, 1, 1, 1]),
            Int32Type::from_data(vec![7, 7, 8, 8, 9, 10]),
        ]);
        let out = kept(
            vec![0],
            vec![1],
            3,
            WindowPartitionTopNFunc::DenseRank,
            block,
        );
        assert_eq!(int_column(&out, 1), vec![7, 7, 8, 8, 9]);
    }

    #[test]
    fn test_nulls_are_one_partition() {
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(1), Some(1), None, None, None]),
            Int32Type::from_data(vec![1, 2, 3, 4, 5]),
        ]);
        let out = kept(
            vec![0],
            vec![1],
            1,
            WindowPartitionTopNFunc::RowNumber,
            block,
        );
        assert_eq!(int_column(&out, 1), vec![1, 3]);
    }

    #[test]
    fn test_equal_variants_are_one_partition() {
        // The variants `1` and `1.0` compare equal, as the window compares them.
        let key = |text: &str| {
            jsonb::parse_value(text.as_bytes())
                .unwrap()
                .to_vec()
                .unwrap()
        };
        let block = DataBlock::new_from_columns(vec![
            VariantType::from_data(vec![key("1"), key("1.0"), key("2")]),
            Int32Type::from_data(vec![1, 2, 3]),
        ]);
        let out = kept(
            vec![0],
            vec![1],
            1,
            WindowPartitionTopNFunc::RowNumber,
            block,
        );
        assert_eq!(int_column(&out, 1), vec![1, 3]);
    }

    #[test]
    fn test_keeps_block_when_nothing_dropped() {
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 2, 3]),
            Int32Type::from_data(vec![1, 2, 3]),
        ]);
        let mut top_n = PartitionTopN::new(vec![0], vec![1], 1, WindowPartitionTopNFunc::Rank);
        assert!(top_n.keep_rows(&block).is_none());
    }

    #[test]
    fn test_ranks_across_blocks() {
        // Partition 1 spans three blocks: its rank carries over.
        let blocks = [
            (vec![1, 1], vec![5, 5]),
            (vec![1], vec![5]),
            (vec![1, 1, 2], vec![6, 7, 1]),
        ];
        let run = |func, top| {
            let mut top_n = PartitionTopN::new(vec![0], vec![1], top, func);
            blocks
                .iter()
                .map(|(p, o)| {
                    let block = DataBlock::new_from_columns(vec![
                        Int32Type::from_data(p.clone()),
                        Int32Type::from_data(o.clone()),
                    ]);
                    int_column(&filter(&mut top_n, block), 1)
                })
                .collect::<Vec<_>>()
        };
        // Row numbers 1..5 then 1.
        assert_eq!(run(WindowPartitionTopNFunc::RowNumber, 2), vec![
            vec![5, 5],
            vec![],
            vec![1]
        ]);
        // Ranks 1, 1, 1, 4, 5 then 1.
        assert_eq!(run(WindowPartitionTopNFunc::Rank, 3), vec![
            vec![5, 5],
            vec![5],
            vec![1]
        ]);
        assert_eq!(run(WindowPartitionTopNFunc::Rank, 4), vec![
            vec![5, 5],
            vec![5],
            vec![6, 1]
        ]);
        // Dense ranks 1, 1, 1, 2, 3 then 1.
        assert_eq!(run(WindowPartitionTopNFunc::DenseRank, 2), vec![
            vec![5, 5],
            vec![5],
            vec![6, 1]
        ]);
    }
}
