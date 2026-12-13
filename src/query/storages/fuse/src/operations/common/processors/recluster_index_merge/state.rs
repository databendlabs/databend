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
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::runtime::MemorySnapshot;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_storages_common_index::RowMapping;
use tokio::sync::SetOnce;

use super::ReclusterIndexMergeInputs;
use super::ReclusterIndexRowRange;
use crate::io::block_index::BlockIndexMergeContext;

/// What the data branch and the index branch of one task share: what the task merges, and the
/// row mapping, which whoever knows where the output rows come from publishes once for the
/// index branch to await. Everything else travels through the ports of the index branch.
pub struct ReclusterIndexMergeState {
    pub inputs: ReclusterIndexMergeInputs,
    pub context: BlockIndexMergeContext,
    /// Source openers, partition readers and output writers.
    pub threads: usize,
    pub stats: ReclusterIndexMergeStats,
    mapping: SetOnce<Arc<RowMapping>>,
    /// The next source the openers take, over every index.
    next_open: AtomicUsize,
}

/// Counters of one merge, for the log of the task and for tests.
pub struct ReclusterIndexMergeStats {
    pub started: Instant,
    pub sources_opened: AtomicU64,
    pub prefetches: AtomicU64,
    pub prefetch_nanos: AtomicU64,
    pub prefetched_bytes: AtomicU64,
    pub open_nanos: AtomicU64,
    /// When the mergers were created, and when the row mapping arrived, since `started`.
    pub planned_nanos: AtomicU64,
    pub mapping_nanos: AtomicU64,
    pub partitions_total: OnceLock<u32>,
    pub partitions_read: AtomicU64,
    pub partition_nanos: AtomicU64,
    pub partition_max_nanos: AtomicU64,
    pub slice_bytes: AtomicU64,
    /// Slices read and not yet written, now and at their peak.
    pub slice_bytes_in_flight: AtomicU64,
    pub slice_bytes_peak: AtomicU64,
    pub write_nanos: AtomicU64,
    pub finish_nanos: AtomicU64,
    /// Preparing the outputs ahead of their writers.
    pub prepare_nanos: AtomicU64,
}

impl ReclusterIndexMergeStats {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            sources_opened: AtomicU64::new(0),
            prefetches: AtomicU64::new(0),
            prefetch_nanos: AtomicU64::new(0),
            prefetched_bytes: AtomicU64::new(0),
            open_nanos: AtomicU64::new(0),
            planned_nanos: AtomicU64::new(0),
            mapping_nanos: AtomicU64::new(0),
            partitions_total: OnceLock::new(),
            partitions_read: AtomicU64::new(0),
            partition_nanos: AtomicU64::new(0),
            partition_max_nanos: AtomicU64::new(0),
            slice_bytes: AtomicU64::new(0),
            slice_bytes_in_flight: AtomicU64::new(0),
            slice_bytes_peak: AtomicU64::new(0),
            write_nanos: AtomicU64::new(0),
            finish_nanos: AtomicU64::new(0),
            prepare_nanos: AtomicU64::new(0),
        }
    }

    pub fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    pub fn add_elapsed(counter: &AtomicU64, start: Instant) {
        Self::add(counter, start.elapsed().as_nanos() as u64);
    }

    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    pub fn duration(counter: &AtomicU64) -> Duration {
        Duration::from_nanos(Self::get(counter))
    }

    /// Stores the time since the merge started.
    pub fn mark(&self, counter: &AtomicU64) {
        counter.store(self.started.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    pub fn slices_read(&self, bytes: u64) {
        Self::add(&self.slice_bytes, bytes);
        let in_flight = self
            .slice_bytes_in_flight
            .fetch_add(bytes, Ordering::Relaxed)
            + bytes;
        self.slice_bytes_peak
            .fetch_max(in_flight, Ordering::Relaxed);
    }

    pub fn slice_written(&self, bytes: u64) {
        self.slice_bytes_in_flight
            .fetch_sub(bytes, Ordering::Relaxed);
    }
}

impl ReclusterIndexMergeState {
    pub fn new(
        inputs: ReclusterIndexMergeInputs,
        context: BlockIndexMergeContext,
        threads: usize,
    ) -> Self {
        Self {
            inputs,
            context,
            threads: threads.max(1),
            stats: ReclusterIndexMergeStats::new(),
            mapping: SetOnce::new(),
            next_open: AtomicUsize::new(0),
        }
    }

    /// Partitions over every index, once they are cut.
    pub fn partitions_total(&self) -> Option<u32> {
        self.stats.partitions_total.get().copied()
    }

    /// The next `(index, source)` to open, until every source of every index was taken.
    pub fn next_source(&self) -> Option<(usize, usize)> {
        let sources = self.inputs.source_rows().len();
        let total = sources * self.inputs.specs().len();
        let next = self.next_open.fetch_add(1, Ordering::Relaxed);
        if next >= total {
            return None;
        }
        Some((next / sources, next % sources))
    }

    /// Publishes where the rows of every output come from, in output order, as soon as it is
    /// known; the index branch starts reading partitions with it. `outputs` must cover every
    /// source row exactly once.
    pub fn set_lineage(
        &self,
        outputs: Vec<Vec<ReclusterIndexRowRange>>,
    ) -> Result<Arc<RowMapping>> {
        self.context.abort_checker.try_check_aborting()?;
        let sources = self.inputs.source_rows().len();
        let outputs_len = outputs.len();
        let mapping = RowMapping::build(self.inputs.source_rows(), outputs)
            .map_err(|error| ErrorCode::Internal(error.to_string()))?;
        let mapping = Arc::new(mapping);
        if self.mapping.set(mapping.clone()).is_err() {
            return Err(ErrorCode::Internal("recluster index lineage set twice"));
        }
        self.stats.mark(&self.stats.mapping_nanos);
        log::info!(
            "recluster index merge lineage ready after {:?}: sources={sources}, outputs={outputs_len}, indexes={}, memory_mib=[{}]",
            self.stats.started.elapsed(),
            self.inputs.specs().len(),
            MemorySnapshot::current()
        );
        Ok(mapping)
    }

    /// Resolves once the lineage is set. If the branch that sets it fails instead, the
    /// executor cancels this wait along with everything else.
    pub async fn wait_mapping(&self) -> Arc<RowMapping> {
        self.mapping.wait().await.clone()
    }

    pub fn mapping(&self) -> Option<Arc<RowMapping>> {
        self.mapping.get().cloned()
    }

    pub fn expect_mapping(&self) -> Result<Arc<RowMapping>> {
        match self.mapping() {
            Some(mapping) => Ok(mapping),
            None => Err(ErrorCode::Internal("recluster index lineage is not ready")),
        }
    }
}
