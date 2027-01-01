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

use std::collections::BTreeMap;
use std::collections::HashMap;

use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::Value;
use databend_common_expression::types::DataType;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::add_sum_statistics;

use crate::io::write::stream::ColumnNDVEstimator;
use crate::io::write::stream::ColumnNDVEstimatorOps;
use crate::io::write::stream::ColumnStatisticsBuilder;
use crate::io::write::stream::ColumnStatsOps;
use crate::io::write::stream::create_column_ndv_estimator;
use crate::io::write::stream::create_column_stats_builder;
use crate::statistics::column_sums;
use crate::statistics::traverse_values_dfs;

pub struct ColumnStatisticsState {
    col_stats: HashMap<ColumnId, ColumnStatisticsBuilder>,
    distinct_columns: HashMap<ColumnId, ColumnNDVEstimator>,
    /// The sums of the top-level integer and Decimal columns, `None` once one
    /// overflows.
    sums: HashMap<ColumnId, Option<Scalar>>,
}

impl ColumnStatisticsState {
    pub fn new(
        stats_columns: &[(ColumnId, DataType)],
        distinct_columns: &[(ColumnId, DataType)],
        col_stats_truncate_lens: &BTreeMap<ColumnId, usize>,
    ) -> Self {
        let col_stats = stats_columns
            .iter()
            .map(|(col_id, data_type)| {
                let string_len = col_stats_truncate_lens.get(col_id).copied();
                (*col_id, create_column_stats_builder(data_type, string_len))
            })
            .collect();

        let distinct_columns = distinct_columns
            .iter()
            .map(|(col_id, data_type)| (*col_id, create_column_ndv_estimator(data_type)))
            .collect();

        Self {
            col_stats,
            distinct_columns,
            sums: HashMap::new(),
        }
    }

    pub fn add_block(&mut self, schema: &TableSchemaRef, data_block: &DataBlock) -> Result<()> {
        let rows = data_block.num_rows();
        let leaves = traverse_values_dfs(data_block.columns(), schema.fields())?;
        for (column_id, col, data_type) in leaves {
            match col {
                Value::Scalar(s) => {
                    self.col_stats.get_mut(&column_id).unwrap().update_scalar(
                        &s.as_ref(),
                        rows,
                        &data_type,
                    );
                    if let Some(estimator) = self.distinct_columns.get_mut(&column_id) {
                        estimator.update_scalar(&s.as_ref(), rows as u64);
                    }
                }
                Value::Column(col) => {
                    self.col_stats
                        .get_mut(&column_id)
                        .unwrap()
                        .update_column(&col);
                    // use distinct count calculated by the xor hash function to avoid repetitive operation.
                    if let Some(estimator) = self.distinct_columns.get_mut(&column_id) {
                        estimator.update_column(&col);
                    }
                }
            }
        }
        for (column_id, sum) in column_sums(data_block, schema) {
            self.sums
                .entry(column_id)
                .and_modify(|acc| {
                    *acc = acc
                        .take()
                        .zip(sum.as_ref())
                        .and_then(|(acc, sum)| add_sum_statistics(&acc, sum));
                })
                .or_insert(sum);
        }
        Ok(())
    }

    pub fn peek_cols_ndv(&self) -> HashMap<ColumnId, usize> {
        self.distinct_columns
            .iter()
            .map(|(column_id, ndv_estimator)| (*column_id, ndv_estimator.peek()))
            .collect()
    }

    pub fn finalize(
        self,
        mut column_distinct_count: HashMap<ColumnId, usize>,
    ) -> StatisticsOfColumns {
        for (column_id, estimator) in &self.distinct_columns {
            column_distinct_count.insert(*column_id, estimator.finalize());
        }

        let mut statistics = StatisticsOfColumns::with_capacity(self.col_stats.len());
        for (id, stats) in self.col_stats {
            let mut col_stats = stats.finalize();
            if let Some(count) = column_distinct_count.get(&id) {
                col_stats.distinct_of_values = Some(*count as u64);
            } else if col_stats.min == col_stats.max {
                // Bloom index will skip the large string column, it also no need to calc distinct values.
                if col_stats.min.is_null() {
                    col_stats.distinct_of_values = Some(0);
                } else {
                    col_stats.distinct_of_values = Some(1);
                }
            }
            col_stats.sum = self.sums.get(&id).cloned().flatten();
            statistics.insert(id, col_stats);
        }
        statistics
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt64Type;
    use databend_storages_common_index::Index;
    use databend_storages_common_index::RangeIndex;

    use super::*;
    use crate::statistics::gen_columns_statistics;

    #[test]
    fn test_column_stats_state() -> Result<()> {
        let field1 = TableField::new(
            "a",
            TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
        );
        let field2 = TableField::new("b", TableDataType::String);
        let field3 = TableField::new("c", TableDataType::Tuple {
            fields_name: vec!["d".to_string(), "e".to_string()],
            fields_type: vec![
                TableDataType::Number(NumberDataType::UInt64),
                TableDataType::Binary,
            ],
        });
        let schema = Arc::new(TableSchema::new(vec![field1, field2, field3]));
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(vec![Some(1), Some(2), None, Some(4), Some(5)]),
            StringType::from_data(vec!["a", "b", "c", "d", "e"]),
            Column::Tuple(vec![
                UInt64Type::from_data(vec![11, 12, 13, 14, 15]),
                BinaryType::from_data(vec![
                    "hello".as_bytes().to_vec(),
                    "world".as_bytes().to_vec(),
                    "".as_bytes().to_vec(),
                    "foo".as_bytes().to_vec(),
                    "bar".as_bytes().to_vec(),
                ]),
            ]),
        ]);

        let stats_0 =
            gen_columns_statistics(&block, None, &schema, &BTreeMap::new(), HashMap::new())?;

        let mut stats_columns = vec![];
        let leaf_fields = schema.leaf_fields();
        for field in leaf_fields.iter() {
            let column_id = field.column_id();
            let data_type = DataType::from(field.data_type());
            if RangeIndex::supported_type(&data_type) {
                stats_columns.push((column_id, data_type.clone()));
            }
        }
        let mut column_stats_state =
            ColumnStatisticsState::new(&stats_columns, &stats_columns, &BTreeMap::new());
        column_stats_state.add_block(&schema, &block)?;
        let stats_1 = column_stats_state.finalize(HashMap::new());

        assert_eq!(stats_0, stats_1);
        Ok(())
    }

    #[test]
    fn test_column_stats_state_string_successor() -> Result<()> {
        let data_type = DataType::Nullable(Box::new(DataType::String));
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "a",
            TableDataType::Nullable(Box::new(TableDataType::String)),
        )]));
        let truncate_lens = BTreeMap::from([(0, 4)]);
        let stats_columns = vec![(0, data_type.clone())];
        let input = "ab\u{10FFFF}\u{10FFFF}-suffix";
        let blocks = [
            DataBlock::new_from_columns(vec![StringType::from_opt_data(vec![None, Some(input)])]),
            DataBlock::new(
                vec![BlockEntry::new_const_column(
                    data_type,
                    Scalar::String(input.to_string()),
                    2,
                )],
                2,
            ),
        ];

        for block in blocks {
            let expected =
                gen_columns_statistics(&block, None, &schema, &truncate_lens, HashMap::new())?;
            let mut state =
                ColumnStatisticsState::new(&stats_columns, &stats_columns, &truncate_lens);
            state.add_block(&schema, &block)?;
            let actual = state.finalize(HashMap::new());

            assert_eq!(actual, expected);
            assert_eq!(actual[&0].max(), &Scalar::String("ac\0\0".to_string()));
            assert_eq!(actual[&0].max().as_string().unwrap().chars().count(), 4);
        }
        Ok(())
    }

    #[test]
    fn test_column_stats_state_string_max_without_truncated_bound() -> Result<()> {
        let data_type = DataType::Nullable(Box::new(DataType::String));
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "a",
            TableDataType::Nullable(Box::new(TableDataType::String)),
        )]));
        let truncate_lens = BTreeMap::from([(0, 4)]);
        let stats_columns = vec![(0, data_type.clone())];
        // No string of at most four scalars is an upper bound of this value (#21130),
        // so its upper bound is unknown: both writers store a null max and keep the min.
        let prefix = "\u{10FFFF}".repeat(4);
        let input = format!("{prefix}z-suffix");
        let blocks = [
            DataBlock::new_from_columns(vec![StringType::from_opt_data(vec![
                Some("abc"),
                None,
                Some(input.as_str()),
            ])]),
            DataBlock::new(
                vec![BlockEntry::new_const_column(
                    data_type,
                    Scalar::String(input.clone()),
                    2,
                )],
                2,
            ),
        ];

        for (block, min) in blocks.into_iter().zip(["abc", prefix.as_str()]) {
            let expected =
                gen_columns_statistics(&block, None, &schema, &truncate_lens, HashMap::new())?;
            let mut state =
                ColumnStatisticsState::new(&stats_columns, &stats_columns, &truncate_lens);
            state.add_block(&schema, &block)?;
            let actual = state.finalize(HashMap::new());

            assert_eq!(actual, expected);
            assert_eq!(actual[&0].min(), &Scalar::String(min.to_string()));
            assert_eq!(actual[&0].max(), &Scalar::Null);
        }
        Ok(())
    }

    #[test]
    fn test_column_stats_state_string_successor_multiple_chunks() -> Result<()> {
        let data_type = DataType::Nullable(Box::new(DataType::String));
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "a",
            TableDataType::Nullable(Box::new(TableDataType::String)),
        )]));
        let truncate_lens = BTreeMap::from([(0, 4)]);
        let stats_columns = vec![(0, data_type.clone())];
        let scalar_block = |scalar, rows| {
            DataBlock::new(
                vec![BlockEntry::new_const_column(
                    data_type.clone(),
                    scalar,
                    rows,
                )],
                rows,
            )
        };
        let blocks = [
            // NULLs before the first value must not establish string extrema.
            DataBlock::new_from_columns(vec![StringType::from_opt_data(vec![None::<&str>; 2])]),
            DataBlock::new_from_columns(vec![StringType::from_opt_data(vec![
                Some("abca-min-suffix"),
                Some("abcd-initial-suffix"),
                None,
            ])]),
            // A scalar chunk advances max across the surrogate boundary.
            scalar_block(Scalar::String("ab\u{D7FF}\u{10FFFF}-suffix".to_string()), 2),
            // An all-NULL scalar chunk must preserve earlier extrema.
            scalar_block(Scalar::Null, 2),
            // A later column chunk advances max again, now carrying into 'b'.
            DataBlock::new_from_columns(vec![StringType::from_opt_data(vec![
                Some("ab\u{10FFFF}\u{10FFFF}-suffix"),
                None,
            ])]),
            // Smaller values and trailing NULLs must not overwrite the max.
            scalar_block(Scalar::String("abcb-lower-suffix".to_string()), 2),
            DataBlock::new_from_columns(vec![StringType::from_opt_data(vec![None::<&str>])]),
        ];
        let expected_maxes = [
            None,
            Some("abce"),
            Some("ab\u{E000}\0"),
            Some("ab\u{E000}\0"),
            Some("ac\0\0"),
            Some("ac\0\0"),
            Some("ac\0\0"),
        ];
        let mut expected_memory_size = 0;

        // Check every chunk boundary, not just the final result, so NULL and
        // smaller-value chunks cannot silently reset previously seen extrema.
        for end in 1..=blocks.len() {
            let chunk_stats = gen_columns_statistics(
                &blocks[end - 1],
                None,
                &schema,
                &truncate_lens,
                HashMap::new(),
            )?;
            expected_memory_size += chunk_stats[&0].in_memory_size;
            let prefix = &blocks[..end];
            let mut state =
                ColumnStatisticsState::new(&stats_columns, &stats_columns, &truncate_lens);
            for block in prefix {
                state.add_block(&schema, block)?;
            }
            let actual = state.finalize(HashMap::new());
            let combined = DataBlock::concat(prefix)?;
            let mut expected =
                gen_columns_statistics(&combined, None, &schema, &truncate_lens, HashMap::new())?;
            // Memory is accounted per input chunk (including each bitmap),
            // unlike min/max, null count and NDV, which match concatenated data.
            expected.get_mut(&0).unwrap().in_memory_size = expected_memory_size;
            assert_eq!(actual, expected, "after {end} chunks");

            let expected_max = expected_maxes[end - 1]
                .map(|s| Scalar::String(s.to_string()))
                .unwrap_or(Scalar::Null);
            assert_eq!(actual[&0].max(), &expected_max, "after {end} chunks");
            if let Some(max) = actual[&0].max().as_string() {
                assert_eq!(max.chars().count(), 4);
                assert!(max.len() >= 4);
            }
        }
        Ok(())
    }

    #[test]
    fn test_column_stats_state_adaptive_string_prefix() -> Result<()> {
        let field = TableField::new("a", TableDataType::String);
        let schema = Arc::new(TableSchema::new(vec![field]));
        let prefix = "abcdefghijklmnop";
        let min = format!("{prefix}a-min-suffix");
        let max = format!("{prefix}z-max-suffix");
        let blocks = [
            DataBlock::new_from_columns(vec![StringType::from_data(vec![min.as_str()])]),
            DataBlock::new_from_columns(vec![StringType::from_data(vec![max.as_str()])]),
        ];
        let stats_columns = vec![(0, DataType::String)];

        let mut state = ColumnStatisticsState::new(&stats_columns, &[], &BTreeMap::new());
        // Infer the adaptive length from the extrema across all chunks, not
        // from an individual chunk's constant value.
        for block in &blocks {
            state.add_block(&schema, block)?;
        }
        let stats = state.finalize(HashMap::new());
        let col_stats = stats.get(&0).unwrap();

        assert_eq!(
            col_stats.min(),
            &databend_common_expression::Scalar::String(format!("{prefix}a"))
        );
        assert_eq!(
            col_stats.max(),
            &databend_common_expression::Scalar::String(format!("{prefix}{{"))
        );
        Ok(())
    }
}
