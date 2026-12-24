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

//! Per-attempt write tracking and VACUUM-safe cleanup for `REFRESH INDEX`.
//!
//! Each refresh attempt wraps the hidden table's `Operator` with [`WriteTracker::layer`].
//! Every object opened for writing (`_bd/`, `_b/`, `_i_b_v2/`, `_sg/`, `_hs/`, `_ss/`) is
//! recorded and tracked while its writer is active. On a confirmed non-commit, cleanup first
//! seals the tracker (blocking late writes and aborting open writers before `close()`), waits
//! for in-flight writes to finish, and deletes companion files strictly before their parents:
//! - `_hs/` segment statistics before `_sg/` segments
//! - `_i_b_v2/` bloom indexes before `_b/` blocks
//!
//! If deleting a companion file fails, if its `close()` was cancelled, errored, or absorbed an
//! internal storage retry, or if its in-flight write times out, the companion's parent (`_sg/`
//! or `_b/`) is retained so VACUUM can still derive and collect both.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_exception::Result;
use databend_common_storage::RetryStats;
use databend_common_storage::total_opendal_retries;
use log::warn;
use opendal::Buffer;
use opendal::Metadata;
use opendal::raw::Access;
use opendal::raw::Layer;
use opendal::raw::LayeredAccess;
use opendal::raw::OpList;
use opendal::raw::OpRead;
use opendal::raw::OpWrite;
use opendal::raw::RpDelete;
use opendal::raw::RpList;
use opendal::raw::RpRead;
use opendal::raw::RpWrite;
use opendal::raw::oio;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::FUSE_TBL_SEGMENT_STATISTICS_PREFIX;
use crate::FUSE_TBL_XOR_BLOOM_INDEX_PREFIX;
use crate::constants::FUSE_TBL_BLOCK_PREFIX;
use crate::constants::FUSE_TBL_SEGMENT_PREFIX;
use crate::io::TableMetaLocationGenerator;

/// Maximum time cleanup waits for in-flight storage writes of an aborted attempt to finish
/// before proceeding conservatively.
pub(crate) const CLEANUP_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
struct TrackerState {
    closed: bool,
    active: usize,
    in_flight: HashMap<String, usize>,
    /// Paths whose `close()` was entered but did not complete cleanly (cancelled or errored),
    /// so a remote PUT / CompleteMultipartUpload may still land after cleanup runs.
    uncertain_paths: BTreeSet<String>,
    written_paths: BTreeSet<String>,
}

/// Snapshot of tracked writes produced after sealing the tracker for cleanup.
#[derive(Debug, Default)]
pub(crate) struct SealedWrites {
    paths: BTreeSet<String>,
    /// Paths that are still in flight on timeout or whose `close()` was interrupted/errored.
    uncertain: BTreeSet<String>,
}

/// Tracks every object path opened for writing by a single `REFRESH INDEX` attempt.
#[derive(Debug, Default)]
pub(crate) struct WriteTracker {
    state: Mutex<TrackerState>,
    idle: Notify,
    retry_stats: Option<Arc<RetryStats>>,
}

impl WriteTracker {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    #[cfg(test)]
    fn with_retry_stats(stats: Arc<RetryStats>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(TrackerState::default()),
            idle: Notify::new(),
            retry_stats: Some(stats),
        })
    }

    fn retry_count(&self) -> u64 {
        match &self.retry_stats {
            Some(stats) => stats.retried(),
            None => total_opendal_retries(),
        }
    }

    pub(crate) fn layer(self: &Arc<Self>) -> WriteTrackerLayer {
        WriteTrackerLayer {
            tracker: self.clone(),
        }
    }

    fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    fn try_start_write(self: &Arc<Self>, path: &str) -> opendal::Result<InFlightGuard> {
        let normalized = path.trim_start_matches('/').to_string();
        let mut state = self.state.lock();
        if state.closed {
            return Err(aborted_write_error());
        }
        if !normalized.is_empty() {
            state.written_paths.insert(normalized.clone());
            *state.in_flight.entry(normalized.clone()).or_default() += 1;
        }
        state.active += 1;
        Ok(InFlightGuard {
            tracker: self.clone(),
            path: normalized,
            closing: false,
        })
    }

    fn finish_write(&self, path: &str, uncertain: bool) {
        let notify = {
            let mut state = self.state.lock();
            state.active = state.active.saturating_sub(1);
            if !path.is_empty() {
                if uncertain {
                    state.uncertain_paths.insert(path.to_string());
                }
                if let Some(count) = state.in_flight.get_mut(path) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        state.in_flight.remove(path);
                    }
                }
            }
            state.active == 0
        };
        if notify {
            self.idle.notify_waiters();
        }
    }

    /// Seals this attempt against further writes and waits up to `timeout` for any in-flight
    /// writers to exit or drop before returning the tracked paths.
    async fn seal_and_drain(&self, timeout: Duration) -> SealedWrites {
        let deadline = Instant::now() + timeout;
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                state.closed = true;
                if state.active == 0 {
                    return SealedWrites {
                        paths: std::mem::take(&mut state.written_paths),
                        uncertain: std::mem::take(&mut state.uncertain_paths),
                    };
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let mut state = self.state.lock();
                let mut uncertain = std::mem::take(&mut state.uncertain_paths);
                let in_flight_count = state.in_flight.len();
                uncertain.extend(state.in_flight.keys().cloned());
                if in_flight_count > 0 {
                    warn!(
                        "timed out waiting for {in_flight_count} in-flight secondary index write(s) to drain before cleanup"
                    );
                }
                return SealedWrites {
                    paths: std::mem::take(&mut state.written_paths),
                    uncertain,
                };
            }
        }
    }

    /// Seals the tracker, drains in-flight writes, and deletes unpublished objects in
    /// VACUUM-safe order using `delete_batch`.
    pub(crate) async fn cleanup_with<F, Fut>(&self, timeout: Duration, delete_batch: F)
    where
        F: FnMut(Vec<String>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let sealed = self.seal_and_drain(timeout).await;
        cleanup_sealed_with(sealed, delete_batch).await;
    }
}

fn aborted_write_error() -> opendal::Error {
    opendal::Error::new(
        opendal::ErrorKind::Unexpected,
        "secondary index refresh attempt already aborted",
    )
}

struct InFlightGuard {
    tracker: Arc<WriteTracker>,
    path: String,
    /// True once `inner.close()` has been entered and has not returned `Ok`.
    closing: bool,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.tracker.finish_write(&self.path, self.closing);
    }
}

#[derive(Clone, Debug)]
pub(crate) struct WriteTrackerLayer {
    tracker: Arc<WriteTracker>,
}

impl<A: Access> Layer<A> for WriteTrackerLayer {
    type LayeredAccess = WriteTrackerAccessor<A>;

    fn layer(&self, inner: A) -> Self::LayeredAccess {
        WriteTrackerAccessor {
            inner,
            tracker: self.tracker.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct WriteTrackerAccessor<A: Access> {
    inner: A,
    tracker: Arc<WriteTracker>,
}

pub(crate) struct TrackedWriter<W> {
    inner: W,
    guard: InFlightGuard,
}

impl<W: oio::Write> oio::Write for TrackedWriter<W> {
    async fn write(&mut self, bs: Buffer) -> opendal::Result<()> {
        if self.guard.tracker.is_closed() {
            let _ = self.inner.abort().await;
            return Err(aborted_write_error());
        }
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> opendal::Result<Metadata> {
        if self.guard.tracker.is_closed() {
            let _ = self.inner.abort().await;
            return Err(aborted_write_error());
        }
        // Mark uncertain before awaiting the remote PUT / CompleteMultipartUpload: if this
        // future is cancelled, errors, or absorbs an internal storage retry (e.g. a timed-out
        // first PUT whose retry succeeded), an earlier PUT may still land on storage later.
        let retries_before = self.guard.tracker.retry_count();
        self.guard.closing = true;
        let res = self.inner.close().await;
        if res.is_ok() && self.guard.tracker.retry_count() == retries_before {
            self.guard.closing = false;
        }
        res
    }

    async fn abort(&mut self) -> opendal::Result<()> {
        self.inner.abort().await
    }
}

impl<A: Access> LayeredAccess for WriteTrackerAccessor<A> {
    type Inner = A;
    type Reader = A::Reader;
    type Writer = TrackedWriter<A::Writer>;
    type Lister = A::Lister;
    type Deleter = A::Deleter;

    fn inner(&self) -> &Self::Inner {
        &self.inner
    }

    async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
        self.inner.read(path, args).await
    }

    async fn write(&self, path: &str, args: OpWrite) -> opendal::Result<(RpWrite, Self::Writer)> {
        let guard = self.tracker.try_start_write(path)?;
        let (rp, writer) = self.inner.write(path, args).await?;
        Ok((rp, TrackedWriter {
            inner: writer,
            guard,
        }))
    }

    async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
        self.inner.list(path, args).await
    }

    async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
        self.inner.delete().await
    }
}

/// Removes sealed paths in VACUUM-safe order:
/// 1. `_hs/` segment statistics strictly before companion `_sg/` segments.
/// 2. `_i_b_v2/` bloom indexes strictly before companion `_b/` blocks.
/// 3. Remaining unpublished objects (`_bd/`, `_ss/`, parents whose companions were deleted or
///    absent).
///
/// Any path still in flight after drain timeout or whose `close()` was cancelled/errored is
/// skipped, and any parent whose companion failed to delete or has an uncertain outcome is
/// retained so VACUUM can still discover and collect both.
async fn cleanup_sealed_with<F, Fut>(sealed: SealedWrites, mut delete_batch: F)
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    if sealed.paths.is_empty() {
        return;
    }
    let uncertain = &sealed.uncertain;

    let mut stats_paths = Vec::new();
    let mut stats_set = HashSet::new();
    let mut bloom_paths = Vec::new();
    let mut bloom_set = HashSet::new();
    let mut segment_paths = Vec::new();
    let mut block_paths = Vec::new();
    let mut other_paths = Vec::new();

    for path in sealed.paths {
        let normalized = path.trim_start_matches('/').to_string();
        if normalized.is_empty() || uncertain.contains(&normalized) {
            continue;
        }
        match normalized.rsplit('/').nth(1) {
            Some(FUSE_TBL_SEGMENT_STATISTICS_PREFIX) => {
                stats_set.insert(normalized.clone());
                stats_paths.push(normalized);
            }
            Some(FUSE_TBL_XOR_BLOOM_INDEX_PREFIX) => {
                bloom_set.insert(normalized.clone());
                bloom_paths.push(normalized);
            }
            Some(FUSE_TBL_SEGMENT_PREFIX) => {
                segment_paths.push(normalized);
            }
            Some(FUSE_TBL_BLOCK_PREFIX) => {
                block_paths.push(normalized);
            }
            _ => {
                other_paths.push(normalized);
            }
        }
    }

    let mut segments_with_stats = Vec::new();
    for seg in segment_paths {
        let derived =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(&seg);
        let derived = derived.trim_start_matches('/');
        if uncertain.contains(derived) {
            continue;
        }
        if stats_set.contains(derived) {
            segments_with_stats.push(seg);
        } else {
            other_paths.push(seg);
        }
    }

    let mut blocks_with_bloom = Vec::new();
    for block in block_paths {
        let derived =
            TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(&block);
        let derived = derived.trim_start_matches('/');
        if uncertain.contains(derived) {
            continue;
        }
        if bloom_set.contains(derived) {
            blocks_with_bloom.push(block);
        } else {
            other_paths.push(block);
        }
    }

    if !stats_paths.is_empty() {
        match delete_batch(stats_paths).await {
            Ok(()) => other_paths.extend(segments_with_stats),
            Err(err) => {
                warn!(
                    "failed to clean up unpublished secondary index segment stats; keeping {} companion segment(s) for VACUUM: {err}",
                    segments_with_stats.len()
                );
            }
        }
    } else {
        other_paths.extend(segments_with_stats);
    }

    if !bloom_paths.is_empty() {
        match delete_batch(bloom_paths).await {
            Ok(()) => other_paths.extend(blocks_with_bloom),
            Err(err) => {
                warn!(
                    "failed to clean up unpublished secondary index bloom indexes; keeping {} companion block(s) for VACUUM: {err}",
                    blocks_with_bloom.len()
                );
            }
        }
    } else {
        other_paths.extend(blocks_with_bloom);
    }

    if !other_paths.is_empty()
        && let Err(err) = delete_batch(other_paths).await
    {
        warn!("failed to clean up unpublished secondary index objects: {err}");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_base::runtime::spawn;
    use databend_common_exception::ErrorCode;
    use databend_common_storage::DatabendRetryInterceptor;
    use opendal::Operator;
    use opendal::layers::RetryLayer;
    use opendal::layers::TimeoutLayer;
    use tokio::sync::Notify;

    use super::*;

    fn isolated_tracker() -> Arc<WriteTracker> {
        WriteTracker::with_retry_stats(Arc::new(RetryStats::default()))
    }

    /// Holds `write` or `close` for a matching path until released.
    #[derive(Clone, Debug)]
    struct GateWriteLayer {
        target: String,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl<A: Access> Layer<A> for GateWriteLayer {
        type LayeredAccess = GateWriteAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            GateWriteAccessor {
                inner,
                target: self.target.clone(),
                entered: self.entered.clone(),
                release: self.release.clone(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct GateWriteAccessor<A: Access> {
        inner: A,
        target: String,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    struct GateWriter<W> {
        inner: W,
        gate: Option<(Arc<Notify>, Arc<Notify>)>,
    }

    impl<W: oio::Write> oio::Write for GateWriter<W> {
        async fn write(&mut self, bs: Buffer) -> opendal::Result<()> {
            self.inner.write(bs).await
        }

        async fn close(&mut self) -> opendal::Result<Metadata> {
            if let Some((entered, release)) = self.gate.take() {
                entered.notify_one();
                release.notified().await;
            }
            self.inner.close().await
        }

        async fn abort(&mut self) -> opendal::Result<()> {
            self.inner.abort().await
        }
    }

    impl<A: Access> LayeredAccess for GateWriteAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = GateWriter<A::Writer>;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.inner.read(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            let (rp, writer) = self.inner.write(path, args).await?;
            let gate = (path.trim_start_matches('/') == self.target)
                .then(|| (self.entered.clone(), self.release.clone()));
            Ok((rp, GateWriter {
                inner: writer,
                gate,
            }))
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    #[tokio::test]
    async fn test_cleanup_deletes_stats_and_bloom_before_parents() {
        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let tracker = isolated_tracker();
        let tracked = base_op.clone().layer(tracker.layer());

        let seg_with_stats = "1/2/_sg/00000000000000000000000000000001_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(
                seg_with_stats,
            );
        let seg_without_stats = "1/2/_sg/00000000000000000000000000000002_v4.json";
        let block_with_bloom = "1/2/_b/00000000000000000000000000000003_v4.parquet";
        let bloom_path = TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(
            block_with_bloom,
        );
        let block_without_bloom = "1/2/_b/00000000000000000000000000000006_v4.parquet";
        let dir_path = "1/2/_bd/00000000000000000000000000000004_v1.parquet";
        let snap_path = "1/2/_ss/00000000000000000000000000000005_v5.json";
        let other_attempt = "1/2/_b/concurrent_attempt_v4.parquet";

        // Another concurrent attempt's object must never be touched.
        base_op.write(other_attempt, "keep").await.unwrap();
        for path in [
            seg_with_stats,
            &stats_path,
            seg_without_stats,
            block_with_bloom,
            &bloom_path,
            block_without_bloom,
            dir_path,
            snap_path,
        ] {
            tracked.write(path, "data").await.unwrap();
        }

        let mut deleted_batches = Vec::new();
        tracker
            .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                let op = base_op.clone();
                deleted_batches.push(batch.clone());
                async move {
                    op.delete_iter(batch).await?;
                    Ok(())
                }
            })
            .await;

        // Batch 0: `_hs/` stats; Batch 1: `_i_b_v2/` bloom; Batch 2: parents + remaining objects.
        assert_eq!(deleted_batches.len(), 3);
        assert_eq!(deleted_batches[0], vec![stats_path.clone()]);
        assert_eq!(deleted_batches[1], vec![bloom_path.clone()]);
        for expected in [
            seg_with_stats,
            seg_without_stats,
            block_with_bloom,
            block_without_bloom,
            dir_path,
            snap_path,
        ] {
            assert!(
                deleted_batches[2].contains(&expected.to_string()),
                "missing {expected} from final delete batch"
            );
        }

        for path in [
            seg_with_stats,
            &stats_path,
            seg_without_stats,
            block_with_bloom,
            &bloom_path,
            block_without_bloom,
            dir_path,
            snap_path,
        ] {
            assert!(
                !base_op.exists(path).await.unwrap(),
                "{path} should be gone"
            );
        }
        assert!(base_op.exists(other_attempt).await.unwrap());
    }

    #[tokio::test]
    async fn test_cleanup_keeps_companion_parent_when_stats_or_bloom_delete_fails() {
        // Case 1: `_hs/` stats delete fails -> companion `_sg/` is retained, while `_i_b_v2/` and
        // `_b/` still clean up normally.
        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let tracker = isolated_tracker();
        let tracked = base_op.clone().layer(tracker.layer());

        let seg_with_stats = "1/2/_sg/00000000000000000000000000000010_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(
                seg_with_stats,
            );
        let seg_without_stats = "1/2/_sg/00000000000000000000000000000011_v4.json";
        let block_with_bloom = "1/2/_b/00000000000000000000000000000012_v4.parquet";
        let bloom_path = TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(
            block_with_bloom,
        );

        for path in [
            seg_with_stats,
            &stats_path,
            seg_without_stats,
            block_with_bloom,
            &bloom_path,
        ] {
            tracked.write(path, "data").await.unwrap();
        }

        let mut call = 0;
        tracker
            .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                call += 1;
                let op = base_op.clone();
                async move {
                    if call == 1 {
                        return Err(ErrorCode::StorageOther("injected stats delete error"));
                    }
                    op.delete_iter(batch).await?;
                    Ok(())
                }
            })
            .await;

        assert!(base_op.exists(&stats_path).await.unwrap());
        assert!(base_op.exists(seg_with_stats).await.unwrap());
        assert!(!base_op.exists(seg_without_stats).await.unwrap());
        assert!(!base_op.exists(&bloom_path).await.unwrap());
        assert!(!base_op.exists(block_with_bloom).await.unwrap());

        // Case 2: `_i_b_v2/` bloom delete fails -> companion `_b/` is retained, while `_hs/` and
        // `_sg/` and blocks without bloom still clean up normally.
        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let tracker = isolated_tracker();
        let tracked = base_op.clone().layer(tracker.layer());
        let block_without_bloom = "1/2/_b/00000000000000000000000000000013_v4.parquet";

        for path in [
            seg_with_stats,
            &stats_path,
            block_with_bloom,
            &bloom_path,
            block_without_bloom,
        ] {
            tracked.write(path, "data").await.unwrap();
        }

        let mut call = 0;
        tracker
            .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                call += 1;
                let op = base_op.clone();
                async move {
                    if call == 2 {
                        return Err(ErrorCode::StorageOther("injected bloom delete error"));
                    }
                    op.delete_iter(batch).await?;
                    Ok(())
                }
            })
            .await;

        assert!(!base_op.exists(&stats_path).await.unwrap());
        assert!(!base_op.exists(seg_with_stats).await.unwrap());
        assert!(base_op.exists(&bloom_path).await.unwrap());
        assert!(base_op.exists(block_with_bloom).await.unwrap());
        assert!(!base_op.exists(block_without_bloom).await.unwrap());
    }

    #[tokio::test]
    async fn test_seal_waits_for_in_flight_put_and_blocks_late_writes() {
        let seg_path = "1/2/_sg/00000000000000000000000000000020_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(seg_path);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let gated_op = base_op.clone().layer(GateWriteLayer {
            target: stats_path.clone(),
            entered: entered.clone(),
            release: release.clone(),
        });
        let tracker = isolated_tracker();
        let tracked = gated_op.layer(tracker.layer());

        tracked.write(seg_path, "seg").await.unwrap();

        // Start an in-flight `_hs/` PUT that blocks inside `close()`.
        let tracked_bg = tracked.clone();
        let stats_bg = stats_path.clone();
        let put_task = spawn(async move { tracked_bg.write(&stats_bg, "stats").await });
        entered.notified().await;

        // Start cleanup while `_hs/` PUT is still in flight.
        let cleanup_tracker = tracker.clone();
        let cleanup_op = base_op.clone();
        let cleanup_task = spawn(async move {
            cleanup_tracker
                .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                    let op = cleanup_op.clone();
                    async move {
                        op.delete_iter(batch).await?;
                        Ok(())
                    }
                })
                .await;
        });

        // Give cleanup a chance to seal the tracker; late writes must be rejected immediately and
        // `_sg/` must not be deleted before the in-flight `_hs/` PUT exits.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            tracked
                .write("1/2/_b/00000000000000000000000000000021_v4.parquet", "late")
                .await
                .is_err()
        );
        assert!(base_op.exists(seg_path).await.unwrap());

        // Release the delayed `_hs/` PUT; cleanup drains it and then deletes both `_hs/` and `_sg/`.
        release.notify_one();
        put_task.await.unwrap().unwrap();
        cleanup_task.await.unwrap();

        assert!(!base_op.exists(&stats_path).await.unwrap());
        assert!(!base_op.exists(seg_path).await.unwrap());
    }

    #[tokio::test]
    async fn test_seal_timeout_retains_parent_of_in_flight_companion() {
        let seg_path = "1/2/_sg/00000000000000000000000000000030_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(seg_path);
        let dir_path = "1/2/_bd/00000000000000000000000000000031_v1.parquet";
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let gated_op = base_op.clone().layer(GateWriteLayer {
            target: stats_path.clone(),
            entered: entered.clone(),
            release: release.clone(),
        });
        let tracker = isolated_tracker();
        let tracked = gated_op.layer(tracker.layer());

        tracked.write(seg_path, "seg").await.unwrap();
        tracked.write(dir_path, "dir").await.unwrap();

        let tracked_bg = tracked.clone();
        let stats_bg = stats_path.clone();
        let put_task = spawn(async move { tracked_bg.write(&stats_bg, "stats").await });
        entered.notified().await;

        // Short drain timeout expires while `_hs/` PUT is still stuck: cleanup must retain `_sg/`
        // (and skip `_hs/`) so VACUUM can still find both, while deleting unrelated `_bd/`.
        tracker
            .cleanup_with(Duration::from_millis(30), |batch| {
                let op = base_op.clone();
                async move {
                    op.delete_iter(batch).await?;
                    Ok(())
                }
            })
            .await;

        assert!(base_op.exists(seg_path).await.unwrap());
        assert!(!base_op.exists(dir_path).await.unwrap());

        release.notify_one();
        put_task.await.unwrap().unwrap();
        assert!(base_op.exists(&stats_path).await.unwrap());
        assert!(base_op.exists(seg_path).await.unwrap());
    }

    /// Simulates a remote PUT already on the wire: `close()` spawns a detached backend write
    /// that completes only after `release`, even if the caller's `close()` future is cancelled.
    #[derive(Clone, Debug)]
    struct DetachedPutLayer {
        target: String,
        backing: Operator,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        landed: Arc<Notify>,
        remaining_hangs: Arc<AtomicUsize>,
    }

    impl<A: Access> Layer<A> for DetachedPutLayer {
        type LayeredAccess = DetachedPutAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            DetachedPutAccessor {
                inner,
                target: self.target.clone(),
                backing: self.backing.clone(),
                entered: self.entered.clone(),
                release: self.release.clone(),
                landed: self.landed.clone(),
                remaining_hangs: self.remaining_hangs.clone(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct DetachedPutAccessor<A: Access> {
        inner: A,
        target: String,
        backing: Operator,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        landed: Arc<Notify>,
        remaining_hangs: Arc<AtomicUsize>,
    }

    struct DetachedPut {
        path: String,
        backing: Operator,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        landed: Arc<Notify>,
    }

    struct DetachedPutWriter<W> {
        inner: W,
        detached: Option<DetachedPut>,
    }

    impl<W: oio::Write> oio::Write for DetachedPutWriter<W> {
        async fn write(&mut self, bs: Buffer) -> opendal::Result<()> {
            self.inner.write(bs).await
        }

        async fn close(&mut self) -> opendal::Result<Metadata> {
            if let Some(put) = self.detached.take() {
                spawn(async move {
                    put.release.notified().await;
                    let _ = put.backing.write(&put.path, "late-put").await;
                    put.landed.notify_one();
                });
                put.entered.notify_one();
                // Wait indefinitely until cancelled by the caller or timeout layer.
                std::future::pending::<()>().await;
            }
            self.inner.close().await
        }

        async fn abort(&mut self) -> opendal::Result<()> {
            self.inner.abort().await
        }
    }

    impl<A: Access> LayeredAccess for DetachedPutAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = DetachedPutWriter<A::Writer>;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.inner.read(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            let (rp, writer) = self.inner.write(path, args).await?;
            let normalized = path.trim_start_matches('/');
            let should_hang = normalized == self.target
                && self
                    .remaining_hangs
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                    .is_ok();
            let detached = should_hang.then(|| DetachedPut {
                path: normalized.to_string(),
                backing: self.backing.clone(),
                entered: self.entered.clone(),
                release: self.release.clone(),
                landed: self.landed.clone(),
            });
            Ok((rp, DetachedPutWriter {
                inner: writer,
                detached,
            }))
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    #[tokio::test]
    async fn test_cancelled_close_retains_parent_when_late_put_lands() {
        let seg_path = "1/2/_sg/00000000000000000000000000000040_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(seg_path);
        let block_path = "1/2/_b/00000000000000000000000000000041_v4.parquet";
        let bloom_path =
            TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(block_path);
        let dir_path = "1/2/_bd/00000000000000000000000000000042_v1.parquet";

        let stats_entered = Arc::new(Notify::new());
        let stats_release = Arc::new(Notify::new());
        let stats_landed = Arc::new(Notify::new());
        let bloom_entered = Arc::new(Notify::new());
        let bloom_release = Arc::new(Notify::new());
        let bloom_landed = Arc::new(Notify::new());

        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let layered = base_op
            .clone()
            .layer(DetachedPutLayer {
                target: stats_path.clone(),
                backing: base_op.clone(),
                entered: stats_entered.clone(),
                release: stats_release.clone(),
                landed: stats_landed.clone(),
                remaining_hangs: Arc::new(AtomicUsize::new(1)),
            })
            .layer(DetachedPutLayer {
                target: bloom_path.clone(),
                backing: base_op.clone(),
                entered: bloom_entered.clone(),
                release: bloom_release.clone(),
                landed: bloom_landed.clone(),
                remaining_hangs: Arc::new(AtomicUsize::new(1)),
            });
        let tracker = isolated_tracker();
        let tracked = layered.layer(tracker.layer());

        tracked.write(seg_path, "seg").await.unwrap();
        tracked.write(block_path, "blk").await.unwrap();
        tracked.write(dir_path, "dir").await.unwrap();

        // Enter `close()` for both `_hs/` and `_i_b_v2/`, then cancel both futures just as
        // `processor_async_task` drops cancelled async tasks while S3 PUTs remain on the wire.
        let tracked_stats = tracked.clone();
        let stats_bg = stats_path.clone();
        let stats_task = spawn(async move { tracked_stats.write(&stats_bg, "stats").await });
        stats_entered.notified().await;
        stats_task.abort();
        let _ = stats_task.await;

        let tracked_bloom = tracked.clone();
        let bloom_bg = bloom_path.clone();
        let bloom_task = spawn(async move { tracked_bloom.write(&bloom_bg, "bloom").await });
        bloom_entered.notified().await;
        bloom_task.abort();
        let _ = bloom_task.await;

        // Cleanup runs after both cancelled writers dropped (`active == 0`).
        tracker
            .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                let op = base_op.clone();
                async move {
                    op.delete_iter(batch).await?;
                    Ok(())
                }
            })
            .await;

        // Unrelated `_bd/` is cleaned up, while parents `_sg/` and `_b/` stay for VACUUM.
        assert!(!base_op.exists(dir_path).await.unwrap());
        assert!(base_op.exists(seg_path).await.unwrap());
        assert!(base_op.exists(block_path).await.unwrap());

        // Remote PUTs land AFTER cleanup completed: both companions still have their parents.
        stats_release.notify_one();
        stats_landed.notified().await;
        bloom_release.notify_one();
        bloom_landed.notified().await;

        assert!(base_op.exists(&stats_path).await.unwrap());
        assert!(base_op.exists(seg_path).await.unwrap());
        assert!(base_op.exists(&bloom_path).await.unwrap());
        assert!(base_op.exists(block_path).await.unwrap());
    }

    #[tokio::test]
    async fn test_open_writer_aborted_when_sealed_before_close() {
        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let tracker = isolated_tracker();
        let tracked = base_op.clone().layer(tracker.layer());
        let path = "1/2/_bd/00000000000000000000000000000050_v1.parquet";

        let mut writer = tracked.writer(path).await.unwrap();
        writer.write("buffered").await.unwrap();

        // Seal concurrently while the writer is open before `close()`.
        let cleanup_tracker = tracker.clone();
        let cleanup_op = base_op.clone();
        let cleanup_task = spawn(async move {
            cleanup_tracker
                .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                    let op = cleanup_op.clone();
                    async move {
                        op.delete_iter(batch).await?;
                        Ok(())
                    }
                })
                .await;
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(writer.close().await.is_err());
        drop(writer);
        cleanup_task.await.unwrap();

        assert!(!base_op.exists(path).await.unwrap());
    }

    #[tokio::test]
    async fn test_retried_close_retains_parent_when_first_put_lands_late() {
        let seg_path = "1/2/_sg/00000000000000000000000000000060_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(seg_path);
        let block_path = "1/2/_b/00000000000000000000000000000061_v4.parquet";
        let bloom_path =
            TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(block_path);
        let dir_path = "1/2/_bd/00000000000000000000000000000062_v1.parquet";

        let stats_entered = Arc::new(Notify::new());
        let stats_release = Arc::new(Notify::new());
        let stats_landed = Arc::new(Notify::new());
        let bloom_entered = Arc::new(Notify::new());
        let bloom_release = Arc::new(Notify::new());
        let bloom_landed = Arc::new(Notify::new());

        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let retry_stats = Arc::new(RetryStats::default());
        let global_before = total_opendal_retries();
        let tracker = WriteTracker::with_retry_stats(retry_stats.clone());

        // Mirror production layer order: WriteTracker -> RetryLayer -> TimeoutLayer -> backend.
        let tracked = base_op
            .clone()
            .layer(DetachedPutLayer {
                target: stats_path.clone(),
                backing: base_op.clone(),
                entered: stats_entered.clone(),
                release: stats_release.clone(),
                landed: stats_landed.clone(),
                remaining_hangs: Arc::new(AtomicUsize::new(1)),
            })
            .layer(DetachedPutLayer {
                target: bloom_path.clone(),
                backing: base_op.clone(),
                entered: bloom_entered.clone(),
                release: bloom_release.clone(),
                landed: bloom_landed.clone(),
                remaining_hangs: Arc::new(AtomicUsize::new(1)),
            })
            .layer(
                TimeoutLayer::new()
                    .with_timeout(Duration::from_millis(30))
                    .with_io_timeout(Duration::from_millis(30)),
            )
            .layer(
                RetryLayer::new()
                    .with_min_delay(Duration::from_millis(1))
                    .with_notify(DatabendRetryInterceptor::new(Some(retry_stats.clone()))),
            )
            .layer(tracker.layer());

        tracked.write(seg_path, "seg").await.unwrap();
        tracked.write(block_path, "blk").await.unwrap();
        tracked.write(dir_path, "dir").await.unwrap();

        // First `close()` times out and detaches a slow PUT; RetryLayer retries and succeeds.
        tracked.write(&stats_path, "stats-retry").await.unwrap();
        tracked.write(&bloom_path, "bloom-retry").await.unwrap();
        assert!(retry_stats.retried() >= 2);
        assert!(total_opendal_retries() > global_before);

        // Even though the outer writes returned Ok, cleanup must retain both parent files while
        // deleting unrelated `_bd/`.
        tracker
            .cleanup_with(CLEANUP_DRAIN_TIMEOUT, |batch| {
                let op = base_op.clone();
                async move {
                    op.delete_iter(batch).await?;
                    Ok(())
                }
            })
            .await;

        assert!(!base_op.exists(dir_path).await.unwrap());
        assert!(base_op.exists(seg_path).await.unwrap());
        assert!(base_op.exists(block_path).await.unwrap());

        // First PUTs now land after cleanup completed; their parents remain for VACUUM.
        stats_release.notify_one();
        stats_landed.notified().await;
        bloom_release.notify_one();
        bloom_landed.notified().await;

        assert!(base_op.exists(&stats_path).await.unwrap());
        assert!(base_op.exists(seg_path).await.unwrap());
        assert!(base_op.exists(&bloom_path).await.unwrap());
        assert!(base_op.exists(block_path).await.unwrap());
    }
}
