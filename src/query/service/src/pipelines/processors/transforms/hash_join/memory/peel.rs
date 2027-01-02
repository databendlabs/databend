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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;

use super::basic::final_result_block;
use super::basic_state::BasicHashJoinState;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

const MAX_PEEL_ROUNDS: usize = 2;

/// How a semi, anti or mark join records the pairs whose condition was evaluated.
pub(super) trait PairMarks {
    /// Identifies the row that a pair decides: the probe row or the build row.
    type Key: Copy + PartialEq;

    fn key(probe_idx: u64, row_ptr: RowPtr) -> Self::Key;

    /// Whether no further pair can change the outcome of the row that this pair decides.
    fn is_decided(&self, probe_idx: u64, row_ptr: RowPtr) -> bool;

    /// Evaluates the condition over `pairs`, the materialized `rows`, and records the outcome.
    /// Returns the number of pairs whose condition is true.
    fn mark(&mut self, rows: &ProbedRows, pairs: &DataBlock) -> Result<usize>;
}

/// Evaluates matched pairs in rounds so that a row decided by one pair skips its other pairs.
///
/// Runs of pairs deciding the same row are adjacent for joins that decide probe rows. For joins
/// that decide build rows they are adjacent when the build key is unique and the probe side is
/// clustered by the key; otherwise only the rows decided by earlier batches are skipped.
#[derive(Default)]
pub(super) struct PairPeeler {
    deferred_probe: Vec<u64>,
    deferred_build: Vec<RowPtr>,
}

impl PairPeeler {
    pub fn eval_pairs<M: PairMarks>(
        &mut self,
        desc: &HashJoinDesc,
        state: &BasicHashJoinState,
        probe_block: &DataBlock,
        probed_rows: &mut ProbedRows,
        batch_limit: &mut BatchRowLimit,
        marks: &mut M,
    ) -> Result<()> {
        filter_and_peel_initial(
            probed_rows,
            &mut self.deferred_probe,
            &mut self.deferred_build,
            M::key,
            |probe_idx, row_ptr| marks.is_decided(probe_idx, row_ptr),
        );

        let mut peel_round = 0usize;
        loop {
            let active_len = probed_rows.matched_build.len();
            if active_len == 0 {
                return Ok(());
            }

            let probe_pairs = match probe_block.num_columns() {
                0 => None,
                _ => Some(DataBlock::take(
                    probe_block,
                    probed_rows.matched_probe.as_slice(),
                )?),
            };
            let build_pairs = state.take_build_block(probed_rows.matched_build.as_slice());
            let pairs = final_result_block(desc, probe_pairs, build_pairs, active_len);
            batch_limit.observe(&pairs);

            let true_count = marks.mark(probed_rows, &pairs)?;
            if self.deferred_build.is_empty() {
                return Ok(());
            }

            // Only keep peeling consecutive duplicates when the last round eliminated a
            // meaningful share of candidates (>= 25%) and within the round cap; otherwise
            // evaluate every remaining undecided pair in one vectorized batch.
            peel_round += 1;
            let allow_peel = peel_round < MAX_PEEL_ROUNDS && true_count * 4 >= active_len;
            filter_and_peel_deferred(
                probed_rows,
                &mut self.deferred_probe,
                &mut self.deferred_build,
                allow_peel,
                M::key,
                |probe_idx, row_ptr| marks.is_decided(probe_idx, row_ptr),
            );
        }
    }
}

/// Compact `probed_rows` in place, dropping pairs for which `is_decided(probe, build)` is true,
/// and deferring consecutive duplicates sharing the same `key_fn(probe, build)` into `deferred_*`.
#[inline]
fn filter_and_peel_initial<K: Copy + PartialEq>(
    probed_rows: &mut ProbedRows,
    deferred_probe: &mut Vec<u64>,
    deferred_build: &mut Vec<RowPtr>,
    mut key_fn: impl FnMut(u64, RowPtr) -> K,
    mut is_decided: impl FnMut(u64, RowPtr) -> bool,
) {
    deferred_probe.clear();
    deferred_build.clear();
    let mut keep = 0usize;
    let mut last_kept: Option<K> = None;
    let total = probed_rows.matched_build.len();
    for i in 0..total {
        let probe_idx = probed_rows.matched_probe[i];
        let row_ptr = probed_rows.matched_build[i];
        if is_decided(probe_idx, row_ptr) {
            continue;
        }
        let key = key_fn(probe_idx, row_ptr);
        if last_kept == Some(key) {
            deferred_probe.push(probe_idx);
            deferred_build.push(row_ptr);
        } else {
            probed_rows.matched_probe[keep] = probe_idx;
            probed_rows.matched_build[keep] = row_ptr;
            keep += 1;
            last_kept = Some(key);
        }
    }
    probed_rows.matched_probe.truncate(keep);
    probed_rows.matched_build.truncate(keep);
}

/// Partition `deferred_*` into `probed_rows` (next active round) and remaining `deferred_*`
/// in place, dropping pairs that became decided in the previous round.
#[inline]
fn filter_and_peel_deferred<K: Copy + PartialEq>(
    probed_rows: &mut ProbedRows,
    deferred_probe: &mut Vec<u64>,
    deferred_build: &mut Vec<RowPtr>,
    allow_peel: bool,
    mut key_fn: impl FnMut(u64, RowPtr) -> K,
    mut is_decided: impl FnMut(u64, RowPtr) -> bool,
) {
    probed_rows.matched_probe.clear();
    probed_rows.matched_build.clear();
    let mut next_deferred = 0usize;
    let mut last_kept: Option<K> = None;
    for i in 0..deferred_build.len() {
        let probe_idx = deferred_probe[i];
        let row_ptr = deferred_build[i];
        if is_decided(probe_idx, row_ptr) {
            continue;
        }
        let key = key_fn(probe_idx, row_ptr);
        if allow_peel && last_kept == Some(key) {
            deferred_probe[next_deferred] = probe_idx;
            deferred_build[next_deferred] = row_ptr;
            next_deferred += 1;
        } else {
            probed_rows.matched_probe.push(probe_idx);
            probed_rows.matched_build.push(row_ptr);
            last_kept = Some(key);
        }
    }
    deferred_probe.truncate(next_deferred);
    deferred_build.truncate(next_deferred);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_filter_and_peel_skips_decided_and_peels_consecutive_runs() {
        let mut probed = ProbedRows::new(
            Vec::with_capacity(16),
            vec![0, 0, 0, 1, 1, 2, 2, 2],
            (0..8)
                .map(|r| RowPtr {
                    chunk_index: 0,
                    row_index: r,
                })
                .collect(),
        );
        let mut def_p = Vec::new();
        let mut def_b = Vec::new();
        let mut decided = [false, true, false];

        // Row 1 is already decided -> skipped completely; rows 0 & 2 keep 1st item and defer rest.
        filter_and_peel_initial(
            &mut probed,
            &mut def_p,
            &mut def_b,
            |p, _| p,
            |p, _| decided[p as usize],
        );
        assert_eq!(probed.matched_probe, vec![0, 2]);
        assert_eq!(def_p, vec![0, 0, 2, 2]);

        // Suppose row 0 becomes decided in round 0, row 2 stays undecided.
        decided[0] = true;
        filter_and_peel_deferred(
            &mut probed,
            &mut def_p,
            &mut def_b,
            true,
            |p, _| p,
            |p, _| decided[p as usize],
        );
        assert_eq!(probed.matched_probe, vec![2]);
        assert_eq!(def_p, vec![2]);

        // Non-peeling fallback flushes all remaining undecided pairs in one batch.
        filter_and_peel_deferred(
            &mut probed,
            &mut def_p,
            &mut def_b,
            false,
            |p, _| p,
            |p, _| decided[p as usize],
        );
        assert_eq!(probed.matched_probe, vec![2]);
        assert!(def_p.is_empty());
        // Original ProbedRows capacity must be preserved for unsafe `assume` checks in ProbeStream.
        assert!(probed.matched_probe.capacity() >= 8);
    }
}
