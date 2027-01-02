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

use std::ops::Range;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;

/// Upper bound (`1 MiB`) for bounded fast-span single-GET coalescing on block/sidecar files so
/// multi-column sub-projections collapse into 1 HTTP Range GET without ever triggering unbounded
/// whole-block reads when `parquet_fast_read_bytes` is configured to tens of MiB or `u64::MAX`.
pub const BOUNDED_FAST_SPAN_MAX_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadSettings {
    pub max_gap_size: u64,
    pub max_range_size: u64,
    pub parquet_fast_read_bytes: u64,
}

impl Default for ReadSettings {
    fn default() -> Self {
        Self {
            max_gap_size: 256 * 1024,
            max_range_size: 8 * 1024 * 1024,
            parquet_fast_read_bytes: 0,
        }
    }
}

impl ReadSettings {
    pub fn from_ctx(ctx: &Arc<dyn TableContext>) -> Result<ReadSettings> {
        Ok(ReadSettings {
            max_gap_size: ctx.get_settings().get_storage_io_min_bytes_for_seek()?,
            max_range_size: ctx
                .get_settings()
                .get_storage_io_max_page_bytes_for_read()?,
            parquet_fast_read_bytes: ctx.get_settings().get_parquet_fast_read_bytes()?,
        })
    }

    /// Widens `max_gap_size` and `max_range_size` to `span` when `span <= parquet_fast_read_bytes`
    /// so external Parquet row-group reads collapse into a single storage Range GET.
    #[inline]
    pub fn with_fast_span(&self, span: u64) -> Self {
        if span > 0 && span <= self.parquet_fast_read_bytes {
            Self {
                max_gap_size: self.max_gap_size.max(span),
                max_range_size: self.max_range_size.max(span),
                parquet_fast_read_bytes: self.parquet_fast_read_bytes,
            }
        } else {
            *self
        }
    }

    /// Bounded fast-span coalescing for block and virtual-column sidecar reads:
    /// collapses 2+ non-empty ranges into a single Range GET when their total byte span fits
    /// `min(parquet_fast_read_bytes, BOUNDED_FAST_SPAN_MAX_BYTES, max_range_size)` and has
    /// bounded read amplification (`<= max(8 * requested_bytes, non_empty * max_gap_size)`).
    pub fn with_bounded_fast_span(&self, units: &[(ColumnId, Range<u64>)]) -> Self {
        if self.max_gap_size == 0 || self.parquet_fast_read_bytes == 0 || units.len() < 2 {
            return *self;
        }
        let fast_cap = self
            .parquet_fast_read_bytes
            .min(BOUNDED_FAST_SPAN_MAX_BYTES)
            .min(self.max_range_size);
        if fast_cap <= self.max_gap_size {
            return *self;
        }

        let mut min_start = u64::MAX;
        let mut max_end = 0u64;
        let mut requested_bytes = 0u64;
        let mut non_empty = 0usize;
        for (_, range) in units {
            if !range.is_empty() {
                min_start = min_start.min(range.start);
                max_end = max_end.max(range.end);
                requested_bytes = requested_bytes.saturating_add(range.end - range.start);
                non_empty += 1;
            }
        }
        if non_empty < 2 || max_end <= min_start {
            return *self;
        }
        let span = max_end - min_start;
        let max_amplified = requested_bytes
            .saturating_mul(8)
            .max(self.max_gap_size.saturating_mul(non_empty as u64));
        if span <= fast_cap && span <= max_amplified {
            Self {
                max_gap_size: self.max_gap_size.max(span),
                max_range_size: self.max_range_size.max(span),
                parquet_fast_read_bytes: self.parquet_fast_read_bytes,
            }
        } else {
            *self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bounded_fast_span_coalesces_nearby_sub_megabyte_columns() {
        let settings = ReadSettings {
            max_gap_size: 256 * 1024,
            max_range_size: 8 * 1024 * 1024,
            parquet_fast_read_bytes: 1024 * 1024,
        };
        // 3 projected columns spanning 860 KiB with 320 KiB and 330 KiB gaps (> 256 KiB):
        // bounded fast-span widens `max_gap_size` to `810 KiB` so MergeIO issues 1 GET.
        let units = [
            (1, 50 * 1024..100 * 1024),
            (2, 420 * 1024..470 * 1024),
            (3, 800 * 1024..860 * 1024),
        ];
        let widened = settings.with_bounded_fast_span(&units);
        assert_eq!(widened.max_gap_size, 810 * 1024);

        // Two tiny 64-byte ranges 16 MiB apart (or 900 KiB apart with 7000x amplification)
        // must NOT widen even if `parquet_fast_read_bytes` is `u64::MAX`.
        let huge_fast = ReadSettings {
            max_gap_size: 256 * 1024,
            max_range_size: 8 * 1024 * 1024,
            parquet_fast_read_bytes: u64::MAX,
        };
        assert_eq!(
            huge_fast.with_bounded_fast_span(&[(0, 0..64), (1, 16 << 20..(16 << 20) + 64)]),
            huge_fast
        );
        assert_eq!(
            huge_fast.with_bounded_fast_span(&[(0, 0..64), (1, 900 * 1024..900 * 1024 + 64)]),
            huge_fast
        );
    }
}
