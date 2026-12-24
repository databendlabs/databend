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

use std::sync::Arc;

use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnVec;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::types::decimal::DecimalColumnVec;
use databend_common_expression::types::encoded::EncodedColumn;
use databend_common_expression::types::number::NumberColumnVec;
use databend_common_expression::types::opaque::OpaqueColumnVec;
use databend_common_expression::types::vector::VectorColumnVec;
use databend_common_expression::with_number_mapped_type;
use databend_common_expression::with_opaque_mapped_type;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::ProbeHashStatistics;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;

fn unshared_column_bytes(col: &Column) -> usize {
    match col {
        Column::Encoded(enc) => match enc.as_ref() {
            // `take` and `take_column_vec` keep dictionary columns encoded and share `c.values`
            // across output blocks, allocating only `c.keys` per batch. Excluding `c.values`
            // prevents dividing a fixed shared dictionary by a shrinking batch size.
            EncodedColumn::Dict(c) => c.keys.memory_size(),
            EncodedColumn::For(c) => c.deltas().memory_size(),
        },
        Column::Nullable(c) => c.validity().as_slice().0.len() + unshared_column_bytes(c.column()),
        Column::Tuple(fields) => fields.iter().map(unshared_column_bytes).sum(),
        other => other.memory_size(true),
    }
}

/// Row-proportional bytes of `cv` when materialized via `DataBlock::take_column_vec`.
/// Measures the already-constructed `ColumnVec` directly (no re-decoding) while excluding
/// shared `ColumnVec::Dict` dictionary storage.
pub(crate) fn column_vec_unshared_bytes(cv: &ColumnVec) -> usize {
    match cv {
        ColumnVec::Null | ColumnVec::EmptyArray | ColumnVec::EmptyMap => 0,
        ColumnVec::Dict { keys, .. } => keys.iter().map(|k| k.memory_size()).sum(),
        ColumnVec::Nullable(n) => {
            column_vec_unshared_bytes(&n.column) + column_vec_unshared_bytes(&n.validity)
        }
        ColumnVec::Tuple(fields) => fields.iter().map(column_vec_unshared_bytes).sum(),
        ColumnVec::Number(v) => with_number_mapped_type!(|T| match v {
            NumberColumnVec::T(cols) => {
                cols.iter()
                    .map(|c| c.len() * std::mem::size_of::<T>())
                    .sum()
            }
        }),
        ColumnVec::Decimal(v) => match v {
            DecimalColumnVec::Decimal64(cols, _) => cols.iter().map(|c| c.len() * 8).sum(),
            DecimalColumnVec::Decimal128(cols, _) => cols.iter().map(|c| c.len() * 16).sum(),
            DecimalColumnVec::Decimal256(cols, _) => cols.iter().map(|c| c.len() * 32).sum(),
        },
        ColumnVec::Boolean(cols) => cols.iter().map(|c| c.as_slice().0.len()).sum(),
        ColumnVec::Binary(cols)
        | ColumnVec::Bitmap(cols)
        | ColumnVec::Variant(cols)
        | ColumnVec::Geometry(cols) => cols.iter().map(|c| c.memory_size()).sum(),
        ColumnVec::String(cols) => cols.iter().map(|c| c.memory_size(true)).sum(),
        ColumnVec::Timestamp(cols) | ColumnVec::TimestampNtz(cols) => {
            cols.iter().map(|c| c.len() * 8).sum()
        }
        ColumnVec::TimestampTz(cols) => cols.iter().map(|c| c.len() * 16).sum(),
        ColumnVec::Interval(cols) => cols.iter().map(|c| c.len() * 16).sum(),
        ColumnVec::Date(cols) => cols.iter().map(|c| c.len() * 4).sum(),
        ColumnVec::Array(cols) => cols.iter().map(|c| c.memory_size(true)).sum(),
        ColumnVec::Map(cols) => cols.iter().map(|c| c.memory_size(true)).sum(),
        ColumnVec::Geography(cols) => cols.iter().map(|c| c.memory_size()).sum(),
        ColumnVec::Vector(v) => match v {
            VectorColumnVec::Int8((cols, _)) => cols.iter().map(|c| c.len()).sum(),
            VectorColumnVec::Float32((cols, _)) => cols.iter().map(|c| c.len() * 4).sum(),
        },
        ColumnVec::Opaque(v) => with_opaque_mapped_type!(|T| match v {
            OpaqueColumnVec::T(cols) => cols.iter().map(|c| c.len() * (T as usize * 8)).sum(),
        }),
    }
}

#[inline]
pub fn avg_block_row_bytes(block: &DataBlock) -> usize {
    let rows = block.num_rows();
    if rows == 0 || block.num_columns() == 0 {
        return 0;
    }
    let bytes: usize = block
        .columns()
        .iter()
        .map(|entry| match entry {
            BlockEntry::Const(..) => 0,
            BlockEntry::Column(col) => unshared_column_bytes(col),
        })
        .sum();
    bytes.div_ceil(rows)
}

/// Bounds join output and predicate-evaluation batches by both `max_block_size` (rows)
/// and `max_block_bytes` (bytes), preventing wide rows (e.g. many columns or large
/// `VARIANT`/`STRING` values) from producing multi-hundred-MB blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchRowLimit {
    rows_cap: usize,
    max_bytes: usize,
    initial_rows: usize,
    max_rows: usize,
}

impl BatchRowLimit {
    pub fn new(rows_cap: usize, max_bytes: usize, est_row_bytes: usize) -> Self {
        let rows_cap = rows_cap.max(1);
        let max_rows = Self::compute_rows(rows_cap, max_bytes, est_row_bytes);
        Self {
            rows_cap,
            max_bytes,
            initial_rows: max_rows,
            max_rows,
        }
    }

    #[inline]
    fn compute_rows(rows_cap: usize, max_bytes: usize, row_bytes: usize) -> usize {
        if max_bytes == 0 || row_bytes == 0 {
            rows_cap
        } else {
            (max_bytes / row_bytes).clamp(1, rows_cap)
        }
    }

    #[inline]
    pub fn max_rows(&self) -> usize {
        self.max_rows
    }

    /// Adjust the row cap from the per-row width of a materialized block: shrink at once when
    /// rows are wider than expected, and grow back by doubling (never above the initial
    /// estimate) when they are narrower, so one wide run does not shrink the rest of a scan.
    #[inline]
    pub fn observe(&mut self, block: &DataBlock) {
        let row_bytes = avg_block_row_bytes(block);
        if row_bytes == 0 {
            return;
        }
        let target = Self::compute_rows(self.rows_cap, self.max_bytes, row_bytes);
        self.max_rows = if target < self.max_rows {
            target
        } else {
            (self.max_rows * 2).min(target).min(self.initial_rows)
        };
    }
}

pub struct PerformanceContext {
    pub max_block_size: usize,
    pub max_block_bytes: usize,
    pub probe_result: ProbedRows,
    pub filter_executor: Option<FilterExecutor>,
    pub probe_hash_statistics: ProbeHashStatistics,
}

impl PerformanceContext {
    pub fn create(
        max_block_size: usize,
        max_block_bytes: usize,
        desc: Arc<HashJoinDesc>,
        function_context: FunctionContext,
    ) -> Self {
        let max_block_size = max_block_size.max(1);
        // Mark joins evaluate their condition to three values themselves.
        let predicate = match desc.join_type.is_mark_join() {
            true => None,
            false => desc.other_predicate.as_ref(),
        };
        let filter_executor = predicate.map(|predicate| {
            FilterExecutor::new(
                predicate.clone(),
                function_context,
                max_block_size,
                None,
                &BUILTIN_FUNCTIONS,
                false,
            )
        });

        PerformanceContext {
            max_block_size,
            max_block_bytes,
            filter_executor,
            probe_result: ProbedRows::new(
                Vec::with_capacity(max_block_size),
                Vec::with_capacity(max_block_size),
                Vec::with_capacity(max_block_size),
            ),
            probe_hash_statistics: ProbeHashStatistics::new(max_block_size),
        }
    }

    #[inline]
    pub fn batch_limit(&self, est_row_bytes: usize) -> BatchRowLimit {
        BatchRowLimit::new(self.max_block_size, self.max_block_bytes, est_row_bytes)
    }

    #[inline]
    pub fn full_batch_limit(&self) -> BatchRowLimit {
        BatchRowLimit::new(self.max_block_size, 0, 0)
    }

    pub fn clear(&mut self) {
        self.probe_result.clear();
        self.probe_hash_statistics.clear(0);
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::encoded::DictColumn;
    use databend_common_expression::types::encoded::ForColumn;
    use databend_common_expression::types::encoded::NarrowBuffer;

    use super::*;

    #[test]
    fn test_batch_row_limit_scales_by_bytes_and_observes_skew() {
        let narrow = BatchRowLimit::new(65_536, 50 * 1024 * 1024, 64);
        assert_eq!(narrow.max_rows(), 65_536);

        let wide = BatchRowLimit::new(65_536, 50 * 1024 * 1024, 16 * 1024);
        assert_eq!(wide.max_rows(), 3_200);

        let huge = BatchRowLimit::new(65_536, 1024, 64 * 1024);
        assert_eq!(huge.max_rows(), 1);

        let uncapped = BatchRowLimit::new(65_536, 0, 64 * 1024);
        assert_eq!(uncapped.max_rows(), 65_536);

        let mut adaptive = BatchRowLimit::new(65_536, 64 * 1024, 64);
        assert_eq!(adaptive.max_rows(), 1_024);
        let big_str = "x".repeat(8 * 1024);
        let skewed_block = DataBlock::new_from_columns(vec![StringType::from_data(vec![
            big_str.as_str(),
            big_str.as_str(),
        ])]);
        adaptive.observe(&skewed_block);
        assert!(adaptive.max_rows() <= 8, "got {}", adaptive.max_rows());

        // Narrow blocks after a wide run grow the cap back to, but not above, the estimate.
        let narrow_block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![1i64; 8])]);
        for _ in 0..16 {
            adaptive.observe(&narrow_block);
        }
        assert_eq!(adaptive.max_rows(), 1_024);
    }

    #[test]
    fn test_shared_dictionary_and_for_column_vec_sizing() {
        let dict_vals: Vec<String> = (0..128)
            .map(|i| format!("{i:04}{}", "D".repeat(16 * 1024 - 4)))
            .collect();
        let values_col =
            StringType::from_data(dict_vals.iter().map(String::as_str).collect::<Vec<_>>());
        let keys = NarrowBuffer::pack((0..512usize).map(|i| (i % 128) as u64), 127);
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            keys, values_col,
        ))));
        let nullable_dict = dict_col
            .clone()
            .wrap_nullable(Some(Bitmap::new_constant(true, 512)));

        let block = DataBlock::new_from_columns(vec![dict_col.clone(), nullable_dict.clone()]);
        assert!(block.memory_size() > 4 * 1024 * 1024);
        assert!(
            avg_block_row_bytes(&block) <= 4,
            "expected only key + validity bytes per row, got {}",
            avg_block_row_bytes(&block)
        );

        let cv = Column::take_downcast_column_vec(std::slice::from_ref(&nullable_dict));
        assert!(column_vec_unshared_bytes(&cv) <= 1024);

        // Decoded FOR column in ColumnVec is measured directly from its retained Int64 buffer.
        let raw_i64 = Int64Type::from_data((10_000..10_100i64).collect::<Vec<_>>());
        let for_col = Column::Encoded(Box::new(EncodedColumn::For(
            ForColumn::try_encode(&raw_i64).expect("FOR encodes narrow Int64 range"),
        )));
        let for_cv = Column::take_downcast_column_vec(&[for_col]);
        assert_eq!(
            column_vec_unshared_bytes(&for_cv),
            100 * std::mem::size_of::<i64>()
        );

        let mut limit = BatchRowLimit::new(65_536, 1024 * 1024, avg_block_row_bytes(&block));
        assert_eq!(limit.max_rows(), 65_536);
        for _ in 0..10 {
            limit.observe(&block);
            assert_eq!(limit.max_rows(), 65_536);
        }
    }
}
