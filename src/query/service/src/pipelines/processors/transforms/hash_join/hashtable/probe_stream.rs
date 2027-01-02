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

use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join_table::EntryLink;
use crate::pipelines::processors::transforms::hash_join_table::PREFETCH_DISTANCE;
use crate::pipelines::processors::transforms::hash_join_table::prefetch_entry;
use crate::pipelines::processors::transforms::hash_join_table::prefetch_entry_non_null;

/// The keys of the probe rows and how they compare with the build entries.
pub(super) trait ProbeKeys: Send + Sync {
    type Entry: EntryLink;
    type Key<'k>
    where Self: 'k;

    fn len(&self) -> usize;

    /// # Safety
    /// `row` must be `< self.len()`.
    unsafe fn key_unchecked(&self, row: usize) -> Self::Key<'_>;

    /// # Safety
    /// `entry` must be a build entry whose key bytes are still alive.
    unsafe fn matches(key: &Self::Key<'_>, entry: &Self::Entry) -> bool;
}

/// The probe rows a stream visits, in order.
trait ProbeRows: Send + Sync {
    fn len(&self) -> usize;

    /// # Safety
    /// `idx` must be `< self.len()`.
    unsafe fn row_unchecked(&self, idx: usize) -> usize;

    fn prefetch(entry_ptr: u64);
}

/// Every row of the block. A row without a candidate entry has a zero pointer.
struct AllRows(usize);

impl ProbeRows for AllRows {
    #[inline(always)]
    fn len(&self) -> usize {
        self.0
    }

    #[inline(always)]
    unsafe fn row_unchecked(&self, idx: usize) -> usize {
        idx
    }

    #[inline(always)]
    fn prefetch(entry_ptr: u64) {
        prefetch_entry(entry_ptr);
    }
}

/// The rows that passed early filtering, so their pointers are never zero.
struct SelectedRows<'a>(&'a [u32]);

impl ProbeRows for SelectedRows<'_> {
    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    unsafe fn row_unchecked(&self, idx: usize) -> usize {
        unsafe { *self.0.get_unchecked(idx) as usize }
    }

    #[inline(always)]
    fn prefetch(entry_ptr: u64) {
        prefetch_entry_non_null(entry_ptr);
    }
}

/// Walks the bucket chain of each probe row. `pointers` holds the chain head of every row, and
/// `selections` the rows that passed and failed early filtering, if it ran.
pub(super) fn create_probe_stream<'a, K, const MATCHED: bool, const MATCH_FIRST: bool>(
    pointers: &'a [u64],
    keys: K,
    prefetch: bool,
    selections: Option<(&'a [u32], &'a [u32])>,
) -> Box<dyn ProbeStream + 'a>
where
    K: ProbeKeys + 'a,
{
    debug_assert_eq!(keys.len(), pointers.len());
    match selections {
        None => Box::new(ChainProbeStream::<_, _, MATCHED, MATCH_FIRST> {
            rows: AllRows(pointers.len()),
            keys,
            pointers,
            prefetch,
            idx: 0,
            paused_entry_ptr: 0,
            filtered_out: &[],
        }),
        Some((selected, filtered_out)) => {
            Box::new(ChainProbeStream::<_, _, MATCHED, MATCH_FIRST> {
                rows: SelectedRows(selected),
                keys,
                pointers,
                prefetch,
                idx: 0,
                paused_entry_ptr: 0,
                filtered_out,
            })
        }
    }
}

struct ChainProbeStream<'a, K, R, const MATCHED: bool, const MATCH_FIRST: bool> {
    keys: K,
    rows: R,
    pointers: &'a [u64],
    prefetch: bool,
    idx: usize,
    /// The next entry of the row at `idx` when its chain filled the output, otherwise zero.
    paused_entry_ptr: u64,
    /// Rows rejected by early filtering that are not reported as unmatched yet.
    filtered_out: &'a [u32],
}

impl<K: ProbeKeys, R: ProbeRows, const MATCHED: bool, const MATCH_FIRST: bool>
    ChainProbeStream<'_, K, R, MATCHED, MATCH_FIRST>
{
    /// Continues the chain `advance_rows` paused in. It pauses only after a match, so this row
    /// is never unmatched.
    fn resume_chain(&mut self, res: &mut ProbedRows, max_rows: usize) {
        // SAFETY: a paused row is still within `rows`, and its chain links to live entries in
        // `BasicHashJoinState::arenas`.
        unsafe {
            let row = self.rows.row_unchecked(self.idx);
            let key = self.keys.key_unchecked(row);
            while self.paused_entry_ptr != 0 && res.matched_probe.len() < max_rows {
                let entry = &*(self.paused_entry_ptr as *const K::Entry);
                self.paused_entry_ptr = entry.next();
                if K::matches(&key, entry) {
                    res.matched_probe.push(row as u64);
                    res.matched_build.push(entry.row_ptr());
                }
            }
        }
        if self.paused_entry_ptr == 0 {
            self.idx += 1;
        }
    }

    fn advance_rows<const PREFETCH: bool>(&mut self, res: &mut ProbedRows, max_rows: usize) {
        let num_rows = self.rows.len();
        let pointers = self.pointers;
        let mut idx = self.idx;
        let mut matched_len = res.matched_probe.len();
        let mut unmatched_len = res.unmatched.len();

        if idx >= num_rows || matched_len >= max_rows || (!MATCHED && unmatched_len >= max_rows) {
            return;
        }

        if PREFETCH {
            for ahead in idx..(idx + PREFETCH_DISTANCE).min(num_rows) {
                // SAFETY: `ahead < num_rows`, and every row is `< pointers.len()`.
                unsafe { R::prefetch(*pointers.get_unchecked(self.rows.row_unchecked(ahead))) };
            }
        }

        let matched_probe_ptr = res.matched_probe.as_mut_ptr();
        let matched_build_ptr = res.matched_build.as_mut_ptr();
        let unmatched_ptr = res.unmatched.as_mut_ptr();

        'rows: while idx < num_rows
            && matched_len < max_rows
            && (MATCHED || unmatched_len < max_rows)
        {
            if PREFETCH && idx + PREFETCH_DISTANCE < num_rows {
                // SAFETY: `idx + PREFETCH_DISTANCE < num_rows`, and every row is `< pointers.len()`.
                unsafe {
                    let ahead = self.rows.row_unchecked(idx + PREFETCH_DISTANCE);
                    R::prefetch(*pointers.get_unchecked(ahead));
                }
            }

            // SAFETY: `idx < num_rows`, and every row is `< pointers.len() == keys.len()`.
            let row = unsafe { self.rows.row_unchecked(idx) };
            let mut entry_ptr = unsafe { *pointers.get_unchecked(row) };
            let mut row_matched = false;

            if entry_ptr != 0 {
                let key = unsafe { self.keys.key_unchecked(row) };
                while entry_ptr != 0 {
                    // SAFETY: non-zero pointers refer to live entries in
                    // `BasicHashJoinState::arenas`.
                    let entry = unsafe { &*(entry_ptr as *const K::Entry) };
                    entry_ptr = entry.next();

                    if unsafe { K::matches(&key, entry) } {
                        // SAFETY: `matched_len < max_rows <= capacity` for both output vectors.
                        unsafe {
                            *matched_probe_ptr.add(matched_len) = row as u64;
                            *matched_build_ptr.add(matched_len) = entry.row_ptr();
                        }
                        matched_len += 1;
                        row_matched = true;

                        if MATCH_FIRST {
                            break;
                        }

                        if matched_len == max_rows && entry_ptr != 0 {
                            self.paused_entry_ptr = entry_ptr;
                            break 'rows;
                        }
                    }
                }
            }

            if !MATCHED && !row_matched {
                // SAFETY: `unmatched_len < max_rows <= res.unmatched.capacity()`.
                unsafe { *unmatched_ptr.add(unmatched_len) = row as u64 };
                unmatched_len += 1;
            }

            idx += 1;
        }

        self.idx = idx;
        // SAFETY: lengths reflect initialized elements within reserved capacity.
        unsafe {
            res.matched_probe.set_len(matched_len);
            res.matched_build.set_len(matched_len);
            if !MATCHED {
                res.unmatched.set_len(unmatched_len);
            }
        }
    }
}

impl<K: ProbeKeys, R: ProbeRows, const MATCHED: bool, const MATCH_FIRST: bool> ProbeStream
    for ChainProbeStream<'_, K, R, MATCHED, MATCH_FIRST>
{
    fn advance(&mut self, res: &mut ProbedRows, max_rows: usize) -> Result<()> {
        if !MATCHED {
            let filtered_out = std::mem::take(&mut self.filtered_out);
            res.unmatched
                .extend(filtered_out.iter().map(|row| *row as u64));
        }

        if max_rows == 0 {
            return Ok(());
        }

        res.matched_probe
            .reserve(max_rows.saturating_sub(res.matched_probe.len()));
        res.matched_build
            .reserve(max_rows.saturating_sub(res.matched_build.len()));
        if !MATCHED {
            res.unmatched
                .reserve(max_rows.saturating_sub(res.unmatched.len()));
        }

        if self.paused_entry_ptr != 0 {
            self.resume_chain(res, max_rows);
            if self.paused_entry_ptr != 0 {
                return Ok(());
            }
        }

        match self.prefetch {
            true => self.advance_rows::<true>(res, max_rows),
            false => self.advance_rows::<false>(res, max_rows),
        }

        Ok(())
    }
}
