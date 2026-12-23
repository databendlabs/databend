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

//! Memory budget and serializer concurrency sizing shared by Linear and Range lineage gather.

/// Computes the per-task live memory budget for a key-first streaming lineage-gather wave.
///
/// Uses `ratio`% (`1..=100`, defaulting to `60` when `0`) of remaining process memory capped by
/// `query_mem` (when non-zero), divided evenly across `concurrent_tasks` running simultaneously on
/// the same node. Falls back to `4 GiB` split across `concurrent_tasks` only when neither process
/// nor query memory limit is configured.
pub fn compute_lineage_memory_budget(
    max_mem: usize,
    used_mem: usize,
    query_mem: usize,
    ratio: usize,
    concurrent_tasks: usize,
) -> usize {
    let r = if ratio > 0 { ratio.min(100) } else { 60 };
    let global_lim =
        (max_mem > 0).then(|| max_mem.saturating_sub(used_mem).saturating_mul(r) / 100);
    let query_lim = (query_mem > 0).then_some(query_mem);
    let node_budget = match (global_lim, query_lim) {
        (None, None) => 4usize << 30,
        (Some(g), None) => g,
        (None, Some(q)) => q,
        (Some(g), Some(q)) => g.min(q),
    };
    (node_budget / concurrent_tasks.max(1)).max(64 << 20)
}

/// Bounds concurrent `TransformSerializeBlock` instances downstream of a lineage-gather source.
///
/// Each active serializer holds one gathered output `DataBlock` plus compressed Parquet pages
/// (`1.25x` block size), column-by-column virtual-column tape/sidecar overhead (`0.375x` block
/// size when `has_virtual_columns`), and Tantivy writer overhead (`0.5x` block size only when
/// rebuilding inverted indexes instead of streaming-merging them). Unlike legacy sizing, this
/// never forces a `.max(4)` floor when `budget < 4 * per_ser`, scaling down to `1..=3` serializers
/// for multi-GiB blocks on memory-constrained nodes instead of OOMing.
pub fn recommended_lineage_serializers(
    budget: usize,
    bytes_per_block: usize,
    max_threads: usize,
    has_virtual_columns: bool,
    rebuilds_inverted_index: bool,
) -> usize {
    let blk = bytes_per_block.max(32 << 20);
    let mut per_ser = blk.saturating_add(blk / 4);
    if has_virtual_columns {
        per_ser = per_ser.saturating_add((blk * 3) / 8);
    }
    if rebuilds_inverted_index {
        per_ser = per_ser.saturating_add(blk / 2);
    }
    (budget / per_ser.max(64 << 20)).clamp(1, max_threads.max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_lineage_memory_budget_caps_and_task_splits() {
        // Unlimited process + query defaults to 4 GiB split across concurrent tasks.
        assert_eq!(compute_lineage_memory_budget(0, 0, 0, 50, 1), 4 << 30);
        assert_eq!(compute_lineage_memory_budget(0, 0, 0, 50, 2), 2 << 30);

        // 50% of (32 GiB - 4 GiB) = 14 GiB; capped by query_mem when smaller.
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 0, 50, 1),
            14 << 30
        );
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 8 << 30, 50, 1),
            8 << 30
        );
        assert_eq!(
            compute_lineage_memory_budget(32 << 30, 4 << 30, 8 << 30, 50, 4),
            2 << 30
        );
    }

    #[test]
    fn test_recommended_lineage_serializers_scales_down_giant_blocks_without_unsafe_floor() {
        // 4.2 GiB blocks with virtual columns on a 32 GiB node (14 GiB lineage budget):
        // must scale down to <= 3 serializers instead of forcing 4 and exceeding node RAM.
        let giant_tight = recommended_lineage_serializers(14 << 30, 4300 << 20, 16, true, false);
        assert!((1..=3).contains(&giant_tight), "got {giant_tight}");

        // Under an ultra-tight 4 GiB budget, 4.2 GiB blocks drop cleanly to 1 serializer.
        assert_eq!(
            recommended_lineage_serializers(4 << 30, 4300 << 20, 16, true, true),
            1
        );

        // Normal 200 MiB blocks on a 96 GiB node (45 GiB budget) use full thread parallelism.
        assert_eq!(
            recommended_lineage_serializers(45 << 30, 200 << 20, 32, true, false),
            32
        );
    }
}
