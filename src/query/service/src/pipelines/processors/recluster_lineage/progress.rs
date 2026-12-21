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

//! Counters for the progress and per-field logs of the lineage gather.

use std::fmt::Write;
use std::time::Duration;
use std::time::Instant;

/// How often a running lineage stream logs its progress.
pub(super) const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// Fields named in one log line, at most.
const FIELDS_LOGGED: usize = 8;

/// Tells when the next progress log is due.
pub(super) struct ProgressTimer(Instant);

impl ProgressTimer {
    pub(super) fn new() -> Self {
        Self(Instant::now())
    }

    pub(super) fn due(&mut self) -> bool {
        if self.0.elapsed() < PROGRESS_INTERVAL {
            return false;
        }
        self.0 = Instant::now();
        true
    }
}

/// The reads of the data phase of a lineage stream.
#[derive(Default)]
pub(super) struct ReadCounters {
    pub(super) reads: u64,
    pub(super) read_bytes: u64,
    /// Reads held back because the bytes waiting for decoding exceeded the budget.
    pub(super) budget_holds: u64,
    pub(super) peak_in_flight: usize,
}

#[derive(Clone, Copy, Default)]
struct FieldDecode {
    works: u64,
    bytes: u64,
    rows: u64,
    nanos: u64,
}

/// The page decodes of every field of a lineage stream.
pub(super) struct FieldStats(Vec<FieldDecode>);

impl FieldStats {
    pub(super) fn new(num_fields: usize) -> Self {
        Self(vec![FieldDecode::default(); num_fields])
    }

    pub(super) fn record(&mut self, field: usize, bytes: usize, rows: usize, elapsed: Duration) {
        if let Some(stats) = self.0.get_mut(field) {
            stats.works += 1;
            stats.bytes += bytes as u64;
            stats.rows += rows as u64;
            stats.nanos += elapsed.as_nanos() as u64;
        }
    }

    /// The fields that took longest to decode, as `name:works/bytes/rows/ms`.
    pub(super) fn slowest<'a>(&self, name: impl Fn(usize) -> &'a str) -> String {
        let mut order: Vec<usize> = (0..self.0.len()).filter(|&f| self.0[f].works > 0).collect();
        order.sort_unstable_by_key(|&f| std::cmp::Reverse(self.0[f].nanos));
        let mut out = String::new();
        for &f in order.iter().take(FIELDS_LOGGED) {
            let s = &self.0[f];
            if !out.is_empty() {
                out.push(' ');
            }
            let _ = write!(
                out,
                "{}:{}/{}/{}/{}",
                name(f),
                s.works,
                s.bytes,
                s.rows,
                s.nanos / 1_000_000
            );
        }
        out
    }
}

/// The first fields of `lagging`, `(run, field)` pairs, as `name@run`.
pub(super) fn lagging_summary<'a>(
    lagging: &[(usize, usize)],
    name: impl Fn(usize) -> &'a str,
) -> String {
    let mut out = String::new();
    for &(run, field) in lagging.iter().take(FIELDS_LOGGED) {
        if !out.is_empty() {
            out.push(' ');
        }
        let _ = write!(out, "{}@{run}", name(field));
    }
    out
}
