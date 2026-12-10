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

use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::ProbeHashStatistics;
use crate::pipelines::processors::transforms::new_hash_join::hashtable::basic::ProbedRows;

#[inline]
pub fn avg_block_row_bytes(block: &DataBlock) -> usize {
    let rows = block.num_rows();
    if rows == 0 || block.num_columns() == 0 {
        0
    } else {
        block.memory_size().div_ceil(rows)
    }
}

/// Bounds join output and predicate-evaluation batches by both `max_block_size` (rows)
/// and `max_block_bytes` (bytes), preventing wide rows (e.g. many columns or large
/// `VARIANT`/`STRING` values) from producing multi-hundred-MB blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchRowLimit {
    rows_cap: usize,
    max_bytes: usize,
    max_rows: usize,
}

impl BatchRowLimit {
    pub fn new(rows_cap: usize, max_bytes: usize, est_row_bytes: usize) -> Self {
        let rows_cap = rows_cap.max(1);
        let max_rows = Self::compute_rows(rows_cap, max_bytes, est_row_bytes);
        Self {
            rows_cap,
            max_bytes,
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

    /// Tighten the row cap when a materialized block is wider per row than initially estimated.
    #[inline]
    pub fn observe(&mut self, block: &DataBlock) {
        let row_bytes = avg_block_row_bytes(block);
        if row_bytes > 0 {
            let observed = Self::compute_rows(self.rows_cap, self.max_bytes, row_bytes);
            if observed < self.max_rows {
                self.max_rows = observed;
            }
        }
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
        let filter_executor = desc.other_predicate.as_ref().map(|predicate| {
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
    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_batch_row_limit_scales_by_bytes_and_observes_skew() {
        // Narrow rows keep max_block_size.
        let narrow = BatchRowLimit::new(65_536, 50 * 1024 * 1024, 64);
        assert_eq!(narrow.max_rows(), 65_536);

        // Wide rows (e.g. ~16 KiB/row) cap max_rows by max_block_bytes.
        let wide = BatchRowLimit::new(65_536, 50 * 1024 * 1024, 16 * 1024);
        assert_eq!(wide.max_rows(), 3_200);

        // Single row exceeding max_block_bytes still makes forward progress with 1 row.
        let huge = BatchRowLimit::new(65_536, 1024, 64 * 1024);
        assert_eq!(huge.max_rows(), 1);

        // Zero max_block_bytes disables byte capping.
        let uncapped = BatchRowLimit::new(65_536, 0, 64 * 1024);
        assert_eq!(uncapped.max_rows(), 65_536);

        // Skewed materialized block tightens subsequent batches.
        let mut adaptive = BatchRowLimit::new(65_536, 64 * 1024, 64);
        assert_eq!(adaptive.max_rows(), 1_024);
        let big_str = "x".repeat(8 * 1024);
        let skewed_block = DataBlock::new_from_columns(vec![StringType::from_data(vec![
            big_str.as_str(),
            big_str.as_str(),
        ])]);
        adaptive.observe(&skewed_block);
        assert!(adaptive.max_rows() <= 8, "got {}", adaptive.max_rows());
    }
}
