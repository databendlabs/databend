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

//! Where the postings reads of an index merge go, for the merge logs.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use super::source::MergeSourceReader;

/// A window slower than this is logged on its own, with the sources it read.
pub(super) const SLOW_WINDOW: Duration = Duration::from_secs(10);

/// Counters shared by the window mergers of one merge.
#[derive(Default)]
pub(super) struct WindowReadStats {
    /// Windows merged, one per output batch.
    pub windows: AtomicU64,
    /// Windows whose postings and positions were read in one range per source.
    pub bulk_windows: AtomicU64,
    /// Sources holding terms of a window, summed over the windows.
    pub active_sources: AtomicU64,
    /// Ranges read for whole windows, their bytes and the time spent reading them.
    pub bulk_reads: AtomicU64,
    pub bulk_bytes: AtomicU64,
    pub bulk_nanos: AtomicU64,
    /// Posting lists read one at a time, by windows too large for one range per source.
    pub term_reads: AtomicU64,
    pub term_bytes: AtomicU64,
    pub term_nanos: AtomicU64,
    /// Terms merged and the posting lists they merged.
    pub terms: AtomicU64,
    pub posting_lists: AtomicU64,
    /// Terms too large to decode in the window, merged by the output writers instead.
    pub direct_terms: AtomicU64,
    pub slow_windows: AtomicU64,
}

impl WindowReadStats {
    #[inline]
    pub(super) fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    #[inline]
    pub(super) fn add_since(counter: &AtomicU64, since: Instant) {
        Self::add(counter, since.elapsed().as_nanos() as u64);
    }

    fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    fn millis(counter: &AtomicU64) -> u64 {
        Self::get(counter) / 1_000_000
    }

    /// One line of `key=value` pairs for the merge log, with the stream reads of `sources`.
    pub(super) fn summary(&self, sources: &[MergeSourceReader]) -> String {
        let (mut fetches, mut fetch_bytes, mut behind_reads, mut behind_bytes) = (0, 0, 0, 0);
        for source in sources {
            let counts = source.directory.stream_read_counts();
            fetches += counts.fetches;
            fetch_bytes += counts.fetch_bytes;
            behind_reads += counts.behind_reads;
            behind_bytes += counts.behind_bytes;
        }
        format!(
            "windows={}, bulk_windows={}, active_sources={}, bulk_reads={}, bulk_bytes={}, bulk_ms={}, term_reads={}, term_bytes={}, term_ms={}, terms={}, posting_lists={}, direct_terms={}, slow_windows={}, stream_fetches={fetches}, stream_fetch_bytes={fetch_bytes}, behind_reads={behind_reads}, behind_bytes={behind_bytes}",
            Self::get(&self.windows),
            Self::get(&self.bulk_windows),
            Self::get(&self.active_sources),
            Self::get(&self.bulk_reads),
            Self::get(&self.bulk_bytes),
            Self::millis(&self.bulk_nanos),
            Self::get(&self.term_reads),
            Self::get(&self.term_bytes),
            Self::millis(&self.term_nanos),
            Self::get(&self.terms),
            Self::get(&self.posting_lists),
            Self::get(&self.direct_terms),
            Self::get(&self.slow_windows),
        )
    }
}

/// Reads of the shared streams of one source file, or of all the files of a source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct StreamReadCounts {
    /// Chunks fetched ahead by the stream and their bytes.
    pub fetches: u64,
    pub fetch_bytes: u64,
    /// Ranges read behind the kept chunks, one request each, and their bytes.
    pub behind_reads: u64,
    pub behind_bytes: u64,
}

impl std::ops::AddAssign for StreamReadCounts {
    fn add_assign(&mut self, other: Self) {
        self.fetches += other.fetches;
        self.fetch_bytes += other.fetch_bytes;
        self.behind_reads += other.behind_reads;
        self.behind_bytes += other.behind_bytes;
    }
}
