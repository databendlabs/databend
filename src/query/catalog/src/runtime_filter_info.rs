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

use std::borrow::Borrow;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_expression::ColumnId;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use parking_lot::Mutex;
use parking_lot::RwLock;
use tokio::sync::watch;
use tokio::sync::watch::Receiver;
use tokio::sync::watch::Sender;

use crate::sbbf::Sbbf;

pub type RuntimeBloomFilter = Arc<Sbbf>;
pub type RuntimeScanFilterFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

#[derive(Clone, Copy)]
pub struct RuntimeScanStatistics<'a> {
    pub column_stats: Option<&'a HashMap<ColumnId, ColumnStatistics>>,
    pub virtual_column_stats: Option<&'a HashMap<ColumnId, ColumnStatistics>>,
    /// The number of rows the statistics cover, when known. It takes a known
    /// row count to tell that a column is entirely NULL.
    pub row_count: Option<u64>,
}

impl<'a> RuntimeScanStatistics<'a> {
    pub fn new(
        column_stats: Option<&'a HashMap<ColumnId, ColumnStatistics>>,
        virtual_column_stats: Option<&'a HashMap<ColumnId, ColumnStatistics>>,
    ) -> Self {
        Self {
            column_stats,
            virtual_column_stats,
            row_count: None,
        }
    }

    pub fn with_row_count(mut self, row_count: Option<u64>) -> Self {
        self.row_count = row_count;
        self
    }

    pub fn from_columns(column_stats: Option<&'a HashMap<ColumnId, ColumnStatistics>>) -> Self {
        Self::new(column_stats, None)
    }

    pub fn get(&self, column_id: ColumnId) -> Option<&'a ColumnStatistics> {
        self.column_stats
            .and_then(|stats| stats.get(&column_id))
            .or_else(|| {
                self.virtual_column_stats
                    .and_then(|stats| stats.get(&column_id))
            })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeScanOrder {
    pub column_id: ColumnId,
    pub asc: bool,
    pub nulls_first: bool,
}

impl RuntimeScanOrder {
    /// Rank column statistics for scheduling: parts more likely to hold top
    /// rows under this order rank first.
    pub fn rank<'a>(&self, stats: RuntimeScanStatistics<'a>) -> RuntimeTopNRank<&'a Scalar> {
        let Some(stat) = stats.get(self.column_id) else {
            return RuntimeTopNRank::Unknown;
        };
        // Under NULLS FIRST null rows sort before every value: parts holding
        // nulls are the most promising ones (and are never prunable).
        if self.nulls_first && stat.null_count > 0 {
            return RuntimeTopNRank::Best;
        }
        let key = if self.asc { stat.min() } else { stat.max() };
        if matches!(key, Scalar::Null) {
            return RuntimeTopNRank::Unknown;
        }
        RuntimeTopNRank::Value(key)
    }

    /// Compare two scheduling ranks under this order: better-ranked parts
    /// (more likely to hold top rows) first.
    pub fn compare_ranks<S: Borrow<Scalar>>(
        &self,
        a: &RuntimeTopNRank<S>,
        b: &RuntimeTopNRank<S>,
    ) -> CmpOrdering {
        match (a, b) {
            (RuntimeTopNRank::Best, RuntimeTopNRank::Best) => CmpOrdering::Equal,
            (RuntimeTopNRank::Best, _) => CmpOrdering::Less,
            (_, RuntimeTopNRank::Best) => CmpOrdering::Greater,
            (RuntimeTopNRank::Value(a), RuntimeTopNRank::Value(b)) => {
                if self.asc {
                    a.borrow().cmp(b.borrow())
                } else {
                    b.borrow().cmp(a.borrow())
                }
            }
            (RuntimeTopNRank::Value(_), RuntimeTopNRank::Unknown) => CmpOrdering::Less,
            (RuntimeTopNRank::Unknown, RuntimeTopNRank::Value(_)) => CmpOrdering::Greater,
            (RuntimeTopNRank::Unknown, RuntimeTopNRank::Unknown) => CmpOrdering::Equal,
        }
    }
}

/// The scheduling rank of a block or segment for runtime TopN reads: `Best`
/// holds rows sorting before every value (nulls under NULLS FIRST — never
/// prunable, read first), `Value` ranks by the best possible sort value (min
/// for ASC, max for DESC), `Unknown` (no usable statistics) schedules last.
pub enum RuntimeTopNRank<S> {
    Best,
    Value(S),
    Unknown,
}

impl RuntimeTopNRank<&Scalar> {
    pub fn cloned(self) -> RuntimeTopNRank<Scalar> {
        match self {
            RuntimeTopNRank::Best => RuntimeTopNRank::Best,
            RuntimeTopNRank::Value(value) => RuntimeTopNRank::Value(value.clone()),
            RuntimeTopNRank::Unknown => RuntimeTopNRank::Unknown,
        }
    }
}

pub trait RuntimeScanFilter: Send + Sync {
    fn finished(&self) -> bool {
        false
    }

    fn should_prune(&self, stats: RuntimeScanStatistics) -> bool;

    fn recheck_notified(&self) -> RuntimeScanFilterFuture;

    fn preferred_order(&self) -> Option<RuntimeScanOrder> {
        None
    }

    /// Row budget (`limit + offset`) of a runtime `LIMIT` filter, if any.
    fn row_limit(&self) -> Option<usize> {
        None
    }
}

#[derive(Clone, Default)]
pub struct RuntimeScanFilters {
    filters: Vec<Arc<dyn RuntimeScanFilter>>,
}

impl RuntimeScanFilters {
    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    pub fn push(&mut self, filter: Arc<dyn RuntimeScanFilter>) {
        self.filters.push(filter);
    }

    pub fn should_prune(&self, stats: RuntimeScanStatistics) -> bool {
        for filter in &self.filters {
            if filter.should_prune(stats) {
                return true;
            }
        }
        false
    }

    pub fn is_finished(&self) -> bool {
        for filter in &self.filters {
            if filter.finished() {
                return true;
            }
        }
        false
    }

    pub fn recheck_notified(&self) -> Vec<RuntimeScanFilterFuture> {
        let mut notifications = Vec::with_capacity(self.filters.len());
        for filter in &self.filters {
            notifications.push(filter.recheck_notified());
        }
        notifications
    }

    /// Runs `future` to completion, or returns `None` once a filter finishes the scan.
    pub async fn run_until_finished<F: Future>(&self, future: F) -> Option<F::Output> {
        if self.is_empty() {
            return Some(future.await);
        }
        tokio::pin!(future);
        loop {
            // Subscribe before checking so a finish cannot be missed.
            let rechecks = self.recheck_notified();
            if self.is_finished() {
                return None;
            }
            tokio::select! {
                output = &mut future => return Some(output),
                _ = futures::future::select_all(rechecks) => {}
            }
        }
    }

    pub fn preferred_filter(&self) -> Option<(Arc<dyn RuntimeScanFilter>, RuntimeScanOrder)> {
        for filter in &self.filters {
            if let Some(order) = filter.preferred_order() {
                return Some((filter.clone(), order));
            }
        }
        None
    }

    pub fn row_limit(&self) -> Option<usize> {
        self.filters
            .iter()
            .filter_map(|filter| filter.row_limit())
            .min()
    }
}

struct RuntimeFilterNotify {
    tx: watch::Sender<u64>,
}

impl RuntimeFilterNotify {
    fn new() -> Self {
        let (tx, _) = watch::channel(0);
        Self { tx }
    }

    fn notify(&self) {
        self.tx.send_modify(|generation| *generation += 1);
    }

    fn notified(&self) -> RuntimeScanFilterFuture {
        // Subscribe synchronously so a change between arming and polling the
        // returned future is observed.
        let mut rx = self.tx.subscribe();
        Box::pin(async move {
            let _ = rx.changed().await;
        })
    }
}

/// A monotonic TopN boundary shared by all local PartialTopN processors of one
/// TopN and by the scans feeding it (one scan, or every branch scan of a
/// `UNION ALL`). The boundary is absent until a partial candidate set is full.
///
/// A plain `RwLock` is sufficient here: readers touch the boundary once per
/// pruned block/partition, and publishers call [`Self::update`] only when
/// their local boundary tightens, so contention is negligible.
pub struct RuntimeTopNBoundary {
    asc: bool,
    nulls_first: bool,
    boundary: RwLock<Option<Scalar>>,
    recheck: RuntimeFilterNotify,
}

impl RuntimeTopNBoundary {
    pub fn new(asc: bool, nulls_first: bool) -> Self {
        Self {
            asc,
            nulls_first,
            boundary: RwLock::new(None),
            recheck: RuntimeFilterNotify::new(),
        }
    }

    pub fn boundary(&self) -> Option<Scalar> {
        self.boundary.read().clone()
    }

    /// Whether `candidate` is strictly tighter than `current`.
    fn tighter(&self, candidate: &Scalar, current: Option<&Scalar>) -> bool {
        match current {
            None => true,
            Some(old) => match candidate.partial_cmp(old) {
                Some(CmpOrdering::Less) => self.asc,
                Some(CmpOrdering::Greater) => !self.asc,
                _ => false,
            },
        }
    }

    /// Publish a per-stream boundary. ASC boundaries can only decrease and DESC
    /// boundaries can only increase, so readers never observe a weaker filter.
    pub fn update(&self, boundary: &Scalar) {
        if matches!(boundary, Scalar::Null) {
            return;
        }

        // Fast path: skip the write lock when another stream has already
        // published an equal or tighter boundary.
        if !self.tighter(boundary, self.boundary.read().as_ref()) {
            return;
        }

        let mut current = self.boundary.write();
        // Re-check under the write lock: a concurrent update may have won.
        if self.tighter(boundary, current.as_ref()) {
            *current = Some(boundary.clone());
            drop(current);
            self.recheck.notify();
        }
    }

    /// Return true only when every row in a block is strictly worse than the
    /// current boundary. Equal values are retained for tie safety.
    ///
    /// The boundary is the published TopN value held in `self.boundary`: the
    /// worst sort value a row may have and still make the TopN. It is never
    /// null ([`Self::update`] ignores a null), so the null rows of a block
    /// rank by `nulls_first` alone.
    ///
    /// `stat` holds the statistics of the sort column over the `row_count`
    /// rows of a block or a segment. A null bound is an unknown bound, which
    /// excludes nothing. Whether the rows are all NULL is decided by
    /// [`ColumnStatistics::is_all_null`], which takes a known `row_count`,
    /// never by null bounds alone: a segment summary may not cover the blocks
    /// that have no statistics for the column.
    pub fn boundary_excludes(&self, stat: &ColumnStatistics, row_count: Option<u64>) -> bool {
        let boundary = self.boundary.read();
        let Some(boundary) = boundary.as_ref() else {
            return false;
        };

        // Under NULLS FIRST null rows sort before the boundary and stay
        // candidates forever.
        if self.nulls_first && stat.null_count > 0 {
            return false;
        }

        // Null rows get here only under NULLS LAST, where they sort after the
        // boundary, which is never null.
        if row_count.is_some_and(|row_count| stat.is_all_null(row_count)) {
            return true;
        }

        // `partial_cmp` does not order a null bound against the boundary.
        if self.asc {
            stat.min().partial_cmp(boundary) == Some(CmpOrdering::Greater)
        } else {
            stat.max().partial_cmp(boundary) == Some(CmpOrdering::Less)
        }
    }
}

/// The scan side of a [`RuntimeTopNBoundary`]: it checks the shared boundary
/// against the statistics of the scan's own sort column. Each scan feeding a
/// TopN gets its own filter, because the sort column has a different column id
/// in every table.
pub struct RuntimeTopNFilter {
    column_id: u32,
    boundary: Arc<RuntimeTopNBoundary>,
}

impl RuntimeTopNFilter {
    pub fn new(column_id: u32, boundary: Arc<RuntimeTopNBoundary>) -> Self {
        Self {
            column_id,
            boundary,
        }
    }
}

impl RuntimeScanFilter for RuntimeTopNFilter {
    fn should_prune(&self, stats: RuntimeScanStatistics) -> bool {
        let Some(stat) = stats.get(self.column_id) else {
            return false;
        };

        self.boundary.boundary_excludes(stat, stats.row_count)
    }

    fn recheck_notified(&self) -> RuntimeScanFilterFuture {
        self.boundary.recheck.notified()
    }

    fn preferred_order(&self) -> Option<RuntimeScanOrder> {
        Some(RuntimeScanOrder {
            column_id: self.column_id,
            asc: self.boundary.asc,
            nulls_first: self.boundary.nulls_first,
        })
    }
}

pub struct RuntimeLimitFilter {
    finished: AtomicBool,
    recheck: RuntimeFilterNotify,
    limit: Option<usize>,
}

impl RuntimeLimitFilter {
    pub fn new() -> Self {
        Self {
            finished: AtomicBool::new(false),
            recheck: RuntimeFilterNotify::new(),
            limit: None,
        }
    }

    pub fn with_limit(limit: usize) -> Self {
        Self {
            limit: Some(limit),
            ..Self::new()
        }
    }

    pub fn finish(&self) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            self.recheck.notify();
        }
    }
}

impl Default for RuntimeLimitFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeScanFilter for RuntimeLimitFilter {
    fn finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    fn should_prune(&self, _stats: RuntimeScanStatistics) -> bool {
        self.finished()
    }

    fn recheck_notified(&self) -> RuntimeScanFilterFuture {
        self.recheck.notified()
    }

    fn row_limit(&self) -> Option<usize> {
        self.limit
    }
}

#[derive(Clone, Default)]
pub struct RuntimeFilterInfo {
    pub filters: Vec<RuntimeFilterEntry>,
}

impl Debug for RuntimeFilterInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RuntimeFilterInfo {{ filters: [{}] }}",
            self.filters
                .iter()
                .map(|entry| format!("#{}(probe:{})", entry.id, entry.probe_expr.sql_display()))
                .collect::<Vec<String>>()
                .join(",")
        )
    }
}

impl RuntimeFilterInfo {
    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    pub fn is_blooms_empty(&self) -> bool {
        self.filters.iter().all(|entry| entry.bloom.is_none())
    }
}

#[derive(Clone)]
pub struct RuntimeFilterEntry {
    pub id: usize,
    pub probe_expr: Expr<String>,
    pub bloom: Option<RuntimeFilterBloom>,
    pub inlist: Option<Expr<String>>,
    pub inlist_value_count: usize,
    pub min_max: Option<Expr<String>>,
    pub stats: Arc<RuntimeFilterStats>,
    pub build_rows: usize,
    pub build_table_rows: Option<u64>,
    pub enabled: bool,
}

#[derive(Clone)]
pub struct RuntimeFilterBloom {
    pub filter: RuntimeBloomFilter,
}

#[derive(Default)]
pub struct RuntimeFilterStats {
    bloom_time_ns: AtomicU64,
    // Shared only by workers consuming the same target entry. Keep the two
    // counters together: independent atomics cannot provide a paired snapshot.
    bloom_rows: Mutex<BloomRows>,
    bloom_disabled: AtomicBool,
    inlist_min_max_time_ns: AtomicU64,
    min_max_rows_filtered: AtomicU64,
    min_max_partitions_pruned: AtomicU64,
}

#[derive(Default)]
struct BloomRows {
    checked: u64,
    filtered: u64,
}

impl RuntimeFilterStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn bloom_sample_rows(build_rows: usize) -> u64 {
        build_rows.saturating_mul(2).clamp(1_000_000, 8_000_000) as u64
    }

    pub fn bloom_disabled(&self) -> bool {
        self.bloom_disabled.load(Ordering::Acquire)
    }

    /// Record a completed apply, including one already in flight when another
    /// worker disabled Bloom. The caller must still use this batch's bitmap.
    pub fn record_bloom(
        &self,
        time_ns: u64,
        rows_filtered: u64,
        rows_checked: u64,
        sample_rows: u64,
    ) {
        self.bloom_time_ns.fetch_add(time_ns, Ordering::Relaxed);
        if rows_checked == 0 {
            return;
        }
        debug_assert!(rows_filtered <= rows_checked);
        let mut rows = self.bloom_rows.lock();
        rows.checked = rows.checked.saturating_add(rows_checked);
        rows.filtered = rows.filtered.saturating_add(rows_filtered);
        if rows.checked >= sample_rows && (rows.filtered as u128) * 100 < (rows.checked as u128) * 5
        {
            self.bloom_disabled.store(true, Ordering::Release);
        }
    }

    pub fn record_inlist_min_max(&self, time_ns: u64, rows_filtered: u64, partitions_pruned: u64) {
        self.inlist_min_max_time_ns
            .fetch_add(time_ns, Ordering::Relaxed);
        self.min_max_rows_filtered
            .fetch_add(rows_filtered, Ordering::Relaxed);
        self.min_max_partitions_pruned
            .fetch_add(partitions_pruned, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> RuntimeFilterStatsSnapshot {
        let rows = self.bloom_rows.lock();
        RuntimeFilterStatsSnapshot {
            bloom_time_ns: self.bloom_time_ns.load(Ordering::Relaxed),
            bloom_rows_filtered: rows.filtered,
            bloom_rows_checked: rows.checked,
            inlist_min_max_time_ns: self.inlist_min_max_time_ns.load(Ordering::Relaxed),
            min_max_rows_filtered: self.min_max_rows_filtered.load(Ordering::Relaxed),
            min_max_partitions_pruned: self.min_max_partitions_pruned.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default, Clone, Debug)]
pub struct RuntimeFilterStatsSnapshot {
    pub bloom_time_ns: u64,
    pub bloom_rows_filtered: u64,
    pub bloom_rows_checked: u64,
    pub inlist_min_max_time_ns: u64,
    pub min_max_rows_filtered: u64,
    pub min_max_partitions_pruned: u64,
}

#[derive(Clone, Debug)]
pub struct RuntimeFilterReport {
    pub filter_id: usize,
    pub has_bloom: bool,
    pub has_inlist: bool,
    pub has_min_max: bool,
    pub stats: RuntimeFilterStatsSnapshot,
}

pub struct RuntimeFilterReady {
    pub runtime_filter_watcher: Sender<Option<()>>,
    /// A dummy receiver to make runtime_filter_watcher channel open.
    pub _runtime_filter_dummy_receiver: Receiver<Option<()>>,
    statistics_column_names: Vec<String>,
}

impl RuntimeFilterReady {
    pub fn with_statistics_column_names(
        column_names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        let (watcher, dummy_receiver) = watch::channel(None);
        let statistics_column_names = column_names
            .into_iter()
            .map(Into::into)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        Self {
            runtime_filter_watcher: watcher,
            _runtime_filter_dummy_receiver: dummy_receiver,
            statistics_column_names,
        }
    }

    pub fn for_statistics_probe_exprs<'a>(
        enable_statistics_pruning: bool,
        probe_exprs: impl IntoIterator<Item = &'a Expr<String>>,
    ) -> Self {
        if !enable_statistics_pruning {
            return Self::default();
        }

        let statistics_column_names = probe_exprs
            .into_iter()
            .flat_map(|expr| expr.column_refs().into_keys())
            .collect::<BTreeSet<_>>();
        Self::with_statistics_column_names(statistics_column_names)
    }

    pub fn has_statistics_pruning(&self) -> bool {
        !self.statistics_column_names.is_empty()
    }

    pub fn statistics_column_names(&self) -> &[String] {
        &self.statistics_column_names
    }
}

impl Default for RuntimeFilterReady {
    fn default() -> Self {
        Self::with_statistics_column_names(Vec::<String>::new())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use tokio::time::Duration;
    use tokio::time::timeout;

    use super::*;

    fn int64(value: i64) -> Scalar {
        Scalar::Number(NumberScalar::Int64(value))
    }

    fn bounds(min: Scalar, max: Scalar, null_count: u64) -> ColumnStatistics {
        ColumnStatistics::new(min, max, null_count, 0, None)
    }

    fn top_n_filter(
        column_id: u32,
        asc: bool,
        nulls_first: bool,
    ) -> (Arc<RuntimeTopNBoundary>, Arc<RuntimeTopNFilter>) {
        let boundary = Arc::new(RuntimeTopNBoundary::new(asc, nulls_first));
        let filter = Arc::new(RuntimeTopNFilter::new(column_id, boundary.clone()));
        (boundary, filter)
    }

    #[test]
    fn runtime_top_n_boundary_is_monotonic_and_tie_safe() {
        let asc = RuntimeTopNBoundary::new(true, false);
        assert!(!asc.boundary_excludes(&bounds(int64(11), int64(20), 0), None));

        asc.update(&int64(10));
        assert_eq!(asc.boundary(), Some(int64(10)));
        assert!(asc.boundary_excludes(&bounds(int64(11), int64(20), 0), None));
        assert!(!asc.boundary_excludes(&bounds(int64(10), int64(20), 0), None));

        // A weaker local boundary must not loosen the shared filter.
        asc.update(&int64(12));
        assert_eq!(asc.boundary(), Some(int64(10)));
        asc.update(&int64(8));
        assert_eq!(asc.boundary(), Some(int64(8)));

        let desc = RuntimeTopNBoundary::new(false, false);
        desc.update(&int64(10));
        assert!(desc.boundary_excludes(&bounds(int64(1), int64(9), 0), None));
        assert!(!desc.boundary_excludes(&bounds(int64(1), int64(10), 0), None));
        desc.update(&int64(8));
        assert_eq!(desc.boundary(), Some(int64(10)));
        desc.update(&int64(12));
        assert_eq!(desc.boundary(), Some(int64(12)));

        desc.update(&Scalar::Null);
        assert_eq!(desc.boundary(), Some(int64(12)));
    }

    #[test]
    fn runtime_top_n_boundary_ranks_nulls_by_ordering() {
        let nulls_last = RuntimeTopNBoundary::new(true, false);
        nulls_last.update(&int64(10));
        // Nulls sort after the boundary, so null rows are prunable too.
        assert!(nulls_last.boundary_excludes(&bounds(int64(11), int64(20), 5), None));
        // All-null blocks sort entirely after the boundary.
        let all_null = bounds(Scalar::Null, Scalar::Null, 7);
        assert!(nulls_last.boundary_excludes(&all_null, Some(7)));
        // Null bounds alone do not show that the rows are all NULL: the row
        // count may be unknown, or the statistics may not cover every row.
        assert!(!nulls_last.boundary_excludes(&all_null, None));
        assert!(!nulls_last.boundary_excludes(&all_null, Some(8)));
        assert!(!nulls_last.boundary_excludes(&bounds(int64(9), int64(20), 5), None));

        let nulls_first = RuntimeTopNBoundary::new(true, true);
        nulls_first.update(&int64(10));
        // Null rows are always candidates under NULLS FIRST.
        assert!(!nulls_first.boundary_excludes(&bounds(int64(11), int64(20), 1), None));
        assert!(nulls_first.boundary_excludes(&bounds(int64(11), int64(20), 0), None));
        assert!(!nulls_first.boundary_excludes(&all_null, Some(7)));
    }

    #[test]
    fn runtime_top_n_boundary_keeps_blocks_with_an_unknown_bound() {
        // A bound that is null on its own is unknown, not the mark of a block
        // without values.
        let asc = RuntimeTopNBoundary::new(true, false);
        asc.update(&int64(10));
        assert!(asc.boundary_excludes(&bounds(int64(11), Scalar::Null, 5), None));
        assert!(!asc.boundary_excludes(&bounds(int64(9), Scalar::Null, 5), None));
        assert!(!asc.boundary_excludes(&bounds(Scalar::Null, int64(20), 5), None));

        let desc = RuntimeTopNBoundary::new(false, false);
        desc.update(&int64(10));
        assert!(!desc.boundary_excludes(&bounds(int64(1), Scalar::Null, 5), None));
        assert!(desc.boundary_excludes(&bounds(Scalar::Null, int64(9), 5), None));
        assert!(!desc.boundary_excludes(&bounds(Scalar::Null, int64(10), 5), None));
    }

    #[test]
    fn runtime_top_n_boundary_concurrent_updates_keep_tightest() {
        let filter = Arc::new(RuntimeTopNBoundary::new(true, false));
        let threads: Vec<_> = (0..4)
            .map(|t| {
                let filter = filter.clone();
                databend_common_base::runtime::Thread::spawn(move || {
                    // Race tightening publishes against reads.
                    for v in (0..500).rev() {
                        filter.update(&int64(v * 4 + t));
                        let _ = filter.boundary_excludes(&bounds(int64(1), int64(2), 0), None);
                        let _ = filter.boundary();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }

        // The global minimum wins regardless of interleaving.
        assert_eq!(filter.boundary(), Some(int64(0)));
        assert!(filter.boundary_excludes(&bounds(int64(1), int64(5), 0), None));
        assert!(!filter.boundary_excludes(&bounds(int64(0), int64(5), 0), None));
    }

    #[tokio::test]
    async fn runtime_scan_filter_notifications_are_repeatable() {
        let (boundary, filter) = top_n_filter(1, true, false);

        let first = filter.recheck_notified();
        boundary.update(&int64(10));
        timeout(Duration::from_secs(1), first).await.unwrap();

        let unchanged = filter.recheck_notified();
        boundary.update(&int64(12));
        assert!(timeout(Duration::from_millis(10), unchanged).await.is_err());

        let second = filter.recheck_notified();
        boundary.update(&int64(8));
        timeout(Duration::from_secs(1), second).await.unwrap();
    }

    #[tokio::test]
    async fn runtime_limit_filter_finishes_and_notifies_once() {
        let filter = RuntimeLimitFilter::new();
        assert!(!filter.finished());

        let notified = filter.recheck_notified();
        filter.finish();
        timeout(Duration::from_secs(1), notified).await.unwrap();
        assert!(filter.finished());
        assert!(filter.should_prune(RuntimeScanStatistics::from_columns(None)));

        let unchanged = filter.recheck_notified();
        filter.finish();
        assert!(timeout(Duration::from_millis(10), unchanged).await.is_err());

        let mut filters = RuntimeScanFilters::default();
        assert_eq!(filters.row_limit(), None);
        filters.push(Arc::new(RuntimeLimitFilter::new()));
        assert_eq!(filters.row_limit(), None);
        filters.push(Arc::new(RuntimeLimitFilter::with_limit(50)));
        assert_eq!(filters.row_limit(), Some(50));
        filters.push(Arc::new(RuntimeLimitFilter::with_limit(10)));
        assert_eq!(filters.row_limit(), Some(10));
    }

    #[test]
    fn runtime_scan_filters_combine_filters() {
        let (boundary, top_n) = top_n_filter(1, true, false);
        boundary.update(&int64(10));
        let limit = Arc::new(RuntimeLimitFilter::new());

        let mut filters = RuntimeScanFilters::default();
        filters.push(top_n.clone());
        filters.push(limit.clone());

        let order = filters.preferred_filter().unwrap().1;
        assert_eq!(order.column_id, 1);
        assert_eq!(filters.recheck_notified().len(), 2);
        assert!(!filters.is_finished());

        let kept = HashMap::from([(1, ColumnStatistics::new(int64(9), int64(20), 0, 0, None))]);
        let pruned = HashMap::from([(1, ColumnStatistics::new(int64(11), int64(20), 0, 0, None))]);
        assert!(!filters.should_prune(RuntimeScanStatistics::from_columns(Some(&kept))));
        assert!(filters.should_prune(RuntimeScanStatistics::from_columns(Some(&pruned))));

        limit.finish();
        assert!(filters.is_finished());
        assert!(filters.should_prune(RuntimeScanStatistics::from_columns(None)));
    }

    fn column_stats(min: i64, max: i64, null_count: u64) -> ColumnStatistics {
        ColumnStatistics::new(int64(min), int64(max), null_count, 0, None)
    }

    #[test]
    fn runtime_scan_filters_prune_by_column_stats() {
        let (boundary, asc_filter) = top_n_filter(3, true, false);
        boundary.update(&int64(10));
        let mut asc = RuntimeScanFilters::default();
        asc.push(asc_filter);

        let mut columns = HashMap::from([(3, column_stats(11, 20, 0))]);
        assert!(asc.should_prune(RuntimeScanStatistics::from_columns(Some(&columns))));

        // Boundary ties must be retained.
        columns.insert(3, column_stats(10, 20, 0));
        assert!(!asc.should_prune(RuntimeScanStatistics::from_columns(Some(&columns))));
        // Under NULLS LAST the null rows of a strictly worse block are worse too.
        columns.insert(3, column_stats(11, 20, 1));
        assert!(asc.should_prune(RuntimeScanStatistics::from_columns(Some(&columns))));
        assert!(!asc.should_prune(RuntimeScanStatistics::from_columns(None)));

        // Under NULLS FIRST null rows are always candidates.
        let (boundary, nulls_first_filter) = top_n_filter(3, true, true);
        boundary.update(&int64(10));
        let mut nulls_first = RuntimeScanFilters::default();
        nulls_first.push(nulls_first_filter);
        assert!(!nulls_first.should_prune(RuntimeScanStatistics::from_columns(Some(&columns))));

        let (boundary, desc_filter) = top_n_filter(3, false, false);
        boundary.update(&int64(10));
        let mut desc = RuntimeScanFilters::default();
        desc.push(desc_filter);
        columns.insert(3, column_stats(1, 9, 0));
        assert!(desc.should_prune(RuntimeScanStatistics::from_columns(Some(&columns))));
    }

    #[tokio::test]
    async fn runtime_top_n_filters_share_one_boundary_across_scans() {
        // A TopN over `UNION ALL` drives one filter per branch scan; the sort
        // column has a different column id in each table.
        let boundary = Arc::new(RuntimeTopNBoundary::new(true, false));
        let left = RuntimeTopNFilter::new(1, boundary.clone());
        let right = RuntimeTopNFilter::new(5, boundary.clone());
        assert_eq!(left.preferred_order().unwrap().column_id, 1);
        assert_eq!(right.preferred_order().unwrap().column_id, 5);

        let left_notified = left.recheck_notified();
        let right_notified = right.recheck_notified();
        boundary.update(&int64(10));
        timeout(Duration::from_secs(1), left_notified)
            .await
            .unwrap();
        timeout(Duration::from_secs(1), right_notified)
            .await
            .unwrap();

        let left_stats = HashMap::from([(1, column_stats(11, 20, 0))]);
        let right_stats = HashMap::from([(5, column_stats(11, 20, 0))]);
        assert!(left.should_prune(RuntimeScanStatistics::from_columns(Some(&left_stats))));
        assert!(right.should_prune(RuntimeScanStatistics::from_columns(Some(&right_stats))));
        // Each filter only reads the statistics of its own column.
        assert!(!left.should_prune(RuntimeScanStatistics::from_columns(Some(&right_stats))));
        assert!(!right.should_prune(RuntimeScanStatistics::from_columns(Some(&left_stats))));
    }

    #[test]
    fn runtime_topn_uses_separate_virtual_column_statistics() {
        let query_column_id = 3_000_000_000;
        let (boundary, filter) = top_n_filter(query_column_id, true, false);
        boundary.update(&int64(10));

        let base_stats = HashMap::from([(1, column_stats(1, 100, 0))]);
        let virtual_stats = HashMap::from([(query_column_id, column_stats(11, 20, 0))]);
        assert!(filter.should_prune(RuntimeScanStatistics::new(
            Some(&base_stats),
            Some(&virtual_stats),
        )));

        // Query-time virtual IDs are not resolved from ordinary column stats.
        assert!(!filter.should_prune(RuntimeScanStatistics::from_columns(Some(&base_stats))));

        let order = filter.preferred_order().unwrap();
        let rank = order.rank(RuntimeScanStatistics::new(None, Some(&virtual_stats)));
        assert!(matches!(rank, RuntimeTopNRank::Value(value) if value == &int64(11)));
    }

    // Decide only after enough completed rows, and keep the 5% boundary.
    #[test]
    fn adaptive_bloom_sample_and_boundaries() {
        assert_eq!(RuntimeFilterStats::bloom_sample_rows(0), 1_000_000);
        assert_eq!(RuntimeFilterStats::bloom_sample_rows(600_000), 1_200_000);
        assert_eq!(RuntimeFilterStats::bloom_sample_rows(4_000_000), 8_000_000);
        assert_eq!(RuntimeFilterStats::bloom_sample_rows(usize::MAX), 8_000_000);

        let stats = RuntimeFilterStats::new();
        stats.record_bloom(0, 0, 0, 1000);
        assert_eq!(stats.snapshot().bloom_rows_checked, 0);
        assert!(!stats.bloom_disabled());
        stats.record_bloom(0, 49, 999, 1000);
        assert!(!stats.bloom_disabled());
        stats.record_bloom(0, 0, 1, 1000);
        assert!(stats.bloom_disabled());
        stats.record_bloom(0, 1000, 1000, 1000);
        assert!(stats.bloom_disabled()); // Never re-enable.

        let boundary = RuntimeFilterStats::new();
        boundary.record_bloom(0, 50, 1000, 1000);
        assert!(!boundary.bloom_disabled());
        boundary.record_bloom(0, 0, 1, 1000);
        assert!(boundary.bloom_disabled()); // Reconsider as cumulative yield falls.
    }

    #[test]
    fn adaptive_bloom_saturates_without_ratio_overflow() {
        let stats = RuntimeFilterStats::new();
        stats.record_bloom(0, u64::MAX, u64::MAX, 1);
        stats.record_bloom(0, 1, 1, 1);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.bloom_rows_checked, u64::MAX);
        assert_eq!(snapshot.bloom_rows_filtered, u64::MAX);
        assert!(!stats.bloom_disabled());

        let low_yield = RuntimeFilterStats::new();
        low_yield.record_bloom(0, u64::MAX / 100, u64::MAX, 1);
        assert!(low_yield.bloom_disabled());
    }

    #[test]
    fn adaptive_bloom_workers_share_only_their_entry() {
        let shared = Arc::new(RuntimeFilterStats::new());
        let other = RuntimeFilterStats::new();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let shared = shared.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    shared.record_bloom(0, 0, 500, 1000);
                });
            }
            barrier.wait();
        });
        assert_eq!(shared.snapshot().bloom_rows_checked, 1000);
        assert!(shared.bloom_disabled());
        assert_eq!(other.snapshot().bloom_rows_checked, 0);
        assert!(!other.bloom_disabled());

        // Concurrent snapshots must never observe half of a recorded pair.
        let paired = Arc::new(RuntimeFilterStats::new());
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let paired = paired.clone();
                scope.spawn(move || {
                    for _ in 0..1000 {
                        paired.record_bloom(0, 1, 1, 1000);
                        let snapshot = paired.snapshot();
                        assert_eq!(snapshot.bloom_rows_checked, snapshot.bloom_rows_filtered);
                    }
                });
            }
        });
        assert_eq!(paired.snapshot().bloom_rows_checked, 2000);
        assert!(!paired.bloom_disabled());
    }

    #[test]
    fn runtime_filter_ready_tracks_statistics_probe_columns() {
        let probe_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "probe_col".to_string(),
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: "probe_col".to_string(),
        });

        let ready =
            RuntimeFilterReady::for_statistics_probe_exprs(true, [&probe_expr, &probe_expr]);
        assert_eq!(ready.statistics_column_names(), ["probe_col"]);
        assert!(ready.has_statistics_pruning());

        let ready = RuntimeFilterReady::for_statistics_probe_exprs(false, [&probe_expr]);
        assert!(ready.statistics_column_names().is_empty());
        assert!(!ready.has_statistics_pruning());
    }
}
