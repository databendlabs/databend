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

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Instant;

use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::spawn as runtime_spawn;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_metrics::storage::metrics_inc_block_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_write_nums;
use databend_common_storage::CompletedMultipartPart;
use databend_common_storage::MultipartUploader;
use databend_common_storage::StorageMetrics;
use databend_storages_common_blocks::PlannedPart;
use tokio::task::JoinHandle;

const DEFAULT_MAX_UPLOAD_CONCURRENCY: usize = 4;

type PartTaskOutput = Result<(CompletedMultipartPart, usize)>;

/// Spawn an IO future directly onto `GlobalIORuntime` when available (avoiding
/// double-spawning inside `S3MultipartClient::send_once`), falling back to the
/// current runtime in unit tests.
fn spawn_io<F>(fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    if let Some(io_rt) = GlobalInstance::try_get::<Arc<Runtime>>() {
        io_rt.spawn(fut)
    } else {
        runtime_spawn(fut)
    }
}

/// Manages a single S3 multipart upload lifecycle for a streaming block write.
///
/// Owns the handles for `CreateMultipartUpload`, in-flight `UploadPart`, and
/// `CompleteMultipartUpload` in-place so that both explicit error handling and
/// cancellation (`Drop`) wait for every in-flight IO operation to settle before
/// deciding whether to call `AbortMultipartUpload` (per AWS S3 multipart abort
/// semantics).
pub(crate) struct MultipartUploadSession {
    uploader: Arc<dyn MultipartUploader>,
    data_metrics: Arc<StorageMetrics>,
    path: String,
    upload_id: Option<String>,
    creating: Option<JoinHandle<Result<String>>>,
    completing: Option<JoinHandle<Result<()>>>,
    completed_parts: Vec<CompletedMultipartPart>,
    in_flight: Vec<JoinHandle<PartTaskOutput>>,
    max_concurrency: usize,
    started_at: Option<Instant>,
    uploaded_bytes: usize,
}

impl MultipartUploadSession {
    pub(crate) fn new(
        uploader: Arc<dyn MultipartUploader>,
        data_metrics: Arc<StorageMetrics>,
        path: String,
    ) -> Self {
        Self::with_concurrency(uploader, data_metrics, path, DEFAULT_MAX_UPLOAD_CONCURRENCY)
    }

    fn with_concurrency(
        uploader: Arc<dyn MultipartUploader>,
        data_metrics: Arc<StorageMetrics>,
        path: String,
        max_concurrency: usize,
    ) -> Self {
        Self {
            uploader,
            data_metrics,
            path,
            upload_id: None,
            creating: None,
            completing: None,
            completed_parts: Vec::new(),
            in_flight: Vec::new(),
            max_concurrency: max_concurrency.max(1),
            started_at: None,
            uploaded_bytes: 0,
        }
    }

    async fn ensure_upload_id(&mut self) -> Result<String> {
        if let Some(id) = &self.upload_id {
            return Ok(id.clone());
        }
        if self.creating.is_none() {
            let uploader = self.uploader.clone();
            let path = self.path.clone();
            self.creating = Some(spawn_io(async move {
                uploader.create_multipart_upload(&path).await
            }));
        }
        // Await in place so cancellation preserves `self.creating` for Drop cleanup.
        let res = self.creating.as_mut().unwrap().await;
        self.creating = None;
        let id = match res {
            Ok(Ok(id)) => id,
            Ok(Err(err)) => return Err(err),
            Err(join_err) => {
                return Err(ErrorCode::Internal(format!(
                    "s3 multipart create task failed: {join_err}"
                )));
            }
        };
        self.upload_id = Some(id.clone());
        Ok(id)
    }

    /// Lazily initiates the multipart upload and uploads all `parts` with bounded
    /// concurrency, draining every in-flight upload before returning.
    ///
    /// On any error, waits for all remaining in-flight part uploads, issues a
    /// best-effort `AbortMultipartUpload`, and returns the first error.
    pub(crate) async fn upload_parts(&mut self, parts: Vec<PlannedPart>) -> Result<()> {
        if parts.is_empty() {
            return Ok(());
        }

        self.started_at.get_or_insert_with(Instant::now);
        let upload_id = self.ensure_upload_id().await?;
        let mut first_err: Option<ErrorCode> = None;

        for part in parts {
            while self.in_flight.len() >= self.max_concurrency {
                if let Err(err) = self.drain_any_in_flight().await {
                    first_err = Some(err);
                    break;
                }
            }
            if first_err.is_some() {
                break;
            }

            let part_len = part.size;
            let uploader = self.uploader.clone();
            let data_metrics = self.data_metrics.clone();
            let io_stats = ThreadTracker::io_stats().cloned();
            let path = self.path.clone();
            let uid = upload_id.clone();
            let part_number = part.part_number;
            let chunks = part.chunks;
            let handle = spawn_io(async move {
                let start = Instant::now();
                let completed = uploader
                    .upload_part(&path, &uid, part_number, chunks)
                    .await?;
                let elapsed = start.elapsed();
                // Record completed IO inside the part task so even parts that finish during
                // cancellation cleanup are accounted for exactly once.
                data_metrics.inc_write_bytes(part_len);
                data_metrics.inc_write_bytes_cost(elapsed.as_millis() as u64);
                if let Some(stats) = io_stats {
                    stats.record_operation_bytes("write", part_len as u64);
                    stats.record_operation_duration("write", elapsed);
                }
                Ok((completed, part_len))
            });
            self.in_flight.push(handle);
        }

        while !self.in_flight.is_empty() {
            if let Err(err) = self.drain_any_in_flight().await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }

        if let Some(err) = first_err {
            self.abort_best_effort().await;
            return Err(err);
        }

        Ok(())
    }

    /// Uploads any remaining final parts, validates byte-count and part-number
    /// invariants, and completes the multipart upload.
    pub(crate) async fn finish_and_complete(
        mut self,
        final_parts: Vec<PlannedPart>,
        expected_total_bytes: usize,
    ) -> Result<()> {
        self.upload_parts(final_parts).await?;

        if self.uploaded_bytes != expected_total_bytes {
            self.abort_best_effort().await;
            return Err(ErrorCode::Internal(format!(
                "s3 multipart uploaded byte count {} does not match expected file size {}",
                self.uploaded_bytes, expected_total_bytes
            )));
        }

        self.completed_parts.sort_by_key(|p| p.part_number);
        if self.completed_parts.is_empty()
            || self
                .completed_parts
                .windows(2)
                .any(|w| w[0].part_number >= w[1].part_number)
        {
            self.abort_best_effort().await;
            return Err(ErrorCode::Internal(
                "s3 multipart completed parts are empty or contain duplicate part numbers",
            ));
        }

        let Some(upload_id) = self.upload_id.clone() else {
            return Err(ErrorCode::Internal(
                "s3 multipart finish_and_complete called without active upload_id",
            ));
        };

        let uploader = self.uploader.clone();
        let path = self.path.clone();
        let completed_parts = self.completed_parts.clone();
        self.completing = Some(spawn_io(async move {
            uploader
                .complete_multipart_upload(&path, &upload_id, &completed_parts)
                .await
        }));
        // Await in place so cancellation keeps `self.completing` owned by Drop.
        let res = self.completing.as_mut().unwrap().await;
        self.completing = None;

        match res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                self.abort_best_effort().await;
                return Err(err);
            }
            Err(join_err) => {
                self.abort_best_effort().await;
                return Err(ErrorCode::Internal(format!(
                    "s3 multipart complete task failed: {join_err}"
                )));
            }
        }

        // Clear upload_id only after CompleteMultipartUpload succeeds so Drop is a no-op.
        self.upload_id = None;

        let elapsed_ms = self
            .started_at
            .map_or(0, |s| s.elapsed().as_millis() as u64);
        metrics_inc_block_write_nums(1);
        metrics_inc_block_write_bytes(self.uploaded_bytes as u64);
        metrics_inc_block_write_milliseconds(elapsed_ms);

        Ok(())
    }

    /// Cancel-safe poll of any finished handle in `self.in_flight`.
    /// Leaves every unfinished handle inside `self.in_flight` if cancelled mid-await.
    async fn drain_any_in_flight(&mut self) -> Result<()> {
        let (idx, res) = std::future::poll_fn(|cx| {
            for (i, handle) in self.in_flight.iter_mut().enumerate() {
                if let Poll::Ready(res) = Pin::new(handle).poll(cx) {
                    return Poll::Ready((i, res));
                }
            }
            Poll::Pending
        })
        .await;
        self.in_flight.swap_remove(idx);

        match res {
            Ok(Ok((completed, part_len))) => {
                self.uploaded_bytes += part_len;
                self.completed_parts.push(completed);
                Ok(())
            }
            Ok(Err(err)) => Err(err),
            Err(join_err) => Err(ErrorCode::Internal(format!(
                "s3 multipart upload part task failed: {join_err}"
            ))),
        }
    }

    async fn abort_best_effort(&mut self) {
        let Some(upload_id) = self.upload_id.clone() else {
            return;
        };
        if let Err(err) = self
            .uploader
            .abort_multipart_upload(&self.path, &upload_id)
            .await
        {
            log::warn!(
                "failed to abort s3 multipart upload path={} upload_id={}: {}",
                self.path,
                upload_id,
                err
            );
        }
        // Clear only after abort finishes so cancellation mid-abort still triggers Drop cleanup.
        self.upload_id = None;
    }
}

impl Drop for MultipartUploadSession {
    fn drop(&mut self) {
        let upload_id = self.upload_id.take();
        let creating = self.creating.take();
        let completing = self.completing.take();
        let in_flight = std::mem::take(&mut self.in_flight);
        if upload_id.is_none() && creating.is_none() && completing.is_none() && in_flight.is_empty()
        {
            return;
        }
        let uploader = self.uploader.clone();
        let path = self.path.clone();

        if let Some(io_rt) = GlobalInstance::try_get::<Arc<Runtime>>() {
            io_rt.spawn(cleanup_abandoned_upload(
                uploader, path, upload_id, creating, completing, in_flight,
            ));
        } else if tokio::runtime::Handle::try_current().is_ok() {
            runtime_spawn(cleanup_abandoned_upload(
                uploader, path, upload_id, creating, completing, in_flight,
            ));
        } else {
            log::warn!(
                "cannot spawn cleanup for abandoned s3 multipart upload path={} upload_id={:?}: no runtime",
                path,
                upload_id
            );
        }
    }
}

async fn cleanup_abandoned_upload(
    uploader: Arc<dyn MultipartUploader>,
    path: String,
    mut upload_id: Option<String>,
    creating: Option<JoinHandle<Result<String>>>,
    completing: Option<JoinHandle<Result<()>>>,
    in_flight: Vec<JoinHandle<PartTaskOutput>>,
) {
    if let Some(handle) = creating
        && let Ok(Ok(id)) = handle.await
    {
        upload_id = Some(id);
    }
    for handle in in_flight {
        let _ = handle.await;
    }
    if let Some(handle) = completing {
        // Wait for the in-flight CompleteMultipartUpload to settle; if it succeeded,
        // the object is committed and must not be raced with Abort.
        if matches!(handle.await, Ok(Ok(()))) {
            return;
        }
    }
    if let Some(upload_id) = upload_id
        && let Err(err) = uploader.abort_multipart_upload(&path, &upload_id).await
    {
        log::warn!(
            "failed to abort abandoned s3 multipart upload path={} upload_id={}: {}",
            path,
            upload_id,
            err
        );
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use parking_lot::Mutex;
    use tokio::sync::Notify;

    use super::*;

    struct MockUploader {
        parts: Mutex<BTreeMap<u16, Vec<u8>>>,
        completed_object: Mutex<Option<Vec<u8>>>,
        completed_part_numbers: Mutex<Vec<u16>>,
        aborted: AtomicUsize,
        active_uploads: AtomicUsize,
        abort_saw_active_upload: AtomicBool,
        fail_part: Option<u16>,
        fail_complete: bool,
        slow_create: Option<(Arc<Notify>, Arc<Notify>)>,
        slow_part: Option<(u16, Arc<Notify>, Arc<Notify>)>,
        slow_complete: Option<(Arc<Notify>, Arc<Notify>)>,
        abort_notify: Arc<Notify>,
    }

    impl MockUploader {
        fn new() -> Self {
            Self {
                parts: Mutex::new(BTreeMap::new()),
                completed_object: Mutex::new(None),
                completed_part_numbers: Mutex::new(Vec::new()),
                aborted: AtomicUsize::new(0),
                active_uploads: AtomicUsize::new(0),
                abort_saw_active_upload: AtomicBool::new(false),
                fail_part: None,
                fail_complete: false,
                slow_create: None,
                slow_part: None,
                slow_complete: None,
                abort_notify: Arc::new(Notify::new()),
            }
        }
    }

    #[async_trait]
    impl MultipartUploader for MockUploader {
        async fn create_multipart_upload(&self, _path: &str) -> Result<String> {
            if let Some((started, release)) = &self.slow_create {
                started.notify_one();
                release.notified().await;
            }
            Ok("mock-upload-1".to_string())
        }

        async fn upload_part(
            &self,
            _path: &str,
            _upload_id: &str,
            part_number: u16,
            body: Vec<Bytes>,
        ) -> Result<CompletedMultipartPart> {
            self.active_uploads.fetch_add(1, Ordering::SeqCst);
            if let Some((slow_part_num, started, release)) = &self.slow_part
                && *slow_part_num == part_number
            {
                started.notify_one();
                release.notified().await;
            }
            let result = if self.fail_part == Some(part_number) {
                Err(ErrorCode::StorageOther(format!(
                    "injected upload error on part {part_number}"
                )))
            } else {
                let mut flat = Vec::new();
                for chunk in body {
                    flat.extend_from_slice(&chunk);
                }
                self.parts.lock().insert(part_number, flat);
                Ok(CompletedMultipartPart {
                    part_number,
                    etag: format!("\"etag-{part_number}\""),
                })
            };
            self.active_uploads.fetch_sub(1, Ordering::SeqCst);
            result
        }

        async fn complete_multipart_upload(
            &self,
            _path: &str,
            _upload_id: &str,
            parts: &[CompletedMultipartPart],
        ) -> Result<()> {
            if let Some((started, release)) = &self.slow_complete {
                started.notify_one();
                release.notified().await;
            }
            if self.fail_complete {
                return Err(ErrorCode::StorageOther("injected complete error"));
            }
            let stored = self.parts.lock();
            let mut assembled = Vec::new();
            let mut pns = Vec::new();
            for p in parts {
                pns.push(p.part_number);
                assembled.extend_from_slice(stored.get(&p.part_number).unwrap());
            }
            *self.completed_part_numbers.lock() = pns;
            *self.completed_object.lock() = Some(assembled);
            Ok(())
        }

        async fn abort_multipart_upload(&self, _path: &str, _upload_id: &str) -> Result<()> {
            if self.active_uploads.load(Ordering::SeqCst) > 0 {
                self.abort_saw_active_upload.store(true, Ordering::SeqCst);
            }
            self.aborted.fetch_add(1, Ordering::SeqCst);
            self.abort_notify.notify_waiters();
            Ok(())
        }
    }

    fn planned_part(part_number: u16, data: &'static [u8]) -> PlannedPart {
        PlannedPart {
            part_number,
            chunks: vec![Bytes::from_static(data)],
            size: data.len(),
        }
    }

    #[tokio::test]
    async fn test_multipart_session_non_contiguous_complete() {
        let mock = Arc::new(MockUploader::new());
        let metrics = Arc::new(StorageMetrics::default());
        let mut session =
            MultipartUploadSession::new(mock.clone(), metrics.clone(), "b/1.parquet".to_string());

        // Early upload out of order: part 10 then part 5.
        session
            .upload_parts(vec![
                planned_part(10, b"-col1-"),
                planned_part(5, b"-col0-"),
            ])
            .await
            .unwrap();

        // Final parts: part 1 (header) and part 14 (footer).
        session
            .finish_and_complete(
                vec![planned_part(1, b"PAR1"), planned_part(14, b"PAR1")],
                20,
            )
            .await
            .unwrap();

        assert_eq!(*mock.completed_part_numbers.lock(), vec![1, 5, 10, 14]);
        assert_eq!(
            mock.completed_object.lock().as_deref(),
            Some(&b"PAR1-col0--col1-PAR1"[..])
        );
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 0);
        assert_eq!(metrics.get_write_bytes(), 20);
    }

    #[tokio::test]
    async fn test_multipart_session_error_waits_in_flight_before_abort() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut mock = MockUploader::new();
        mock.fail_part = Some(5);
        mock.slow_part = Some((10, started.clone(), release.clone()));
        let mock = Arc::new(mock);

        let mut session = MultipartUploadSession::with_concurrency(
            mock.clone(),
            Arc::new(StorageMetrics::default()),
            "b/2.parquet".to_string(),
            4,
        );

        let release_bg = release.clone();
        runtime_spawn(async move {
            started.notified().await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            release_bg.notify_one();
        });

        let err = session
            .upload_parts(vec![planned_part(10, b"slow"), planned_part(5, b"fail")])
            .await
            .unwrap_err();
        assert!(err.message().contains("injected upload error"));
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 1);
        assert!(
            !mock.abort_saw_active_upload.load(Ordering::SeqCst),
            "abort must wait for all in-flight UploadPart requests first"
        );
    }

    #[tokio::test]
    async fn test_multipart_session_complete_error_triggers_abort() {
        let mut mock = MockUploader::new();
        mock.fail_complete = true;
        let mock = Arc::new(mock);

        let session = MultipartUploadSession::new(
            mock.clone(),
            Arc::new(StorageMetrics::default()),
            "b/3.parquet".to_string(),
        );
        let err = session
            .finish_and_complete(vec![planned_part(1, b"PAR1PAR1")], 8)
            .await
            .unwrap_err();
        assert!(err.message().contains("injected complete error"));
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_session_cancel_drop_waits_in_flight_then_aborts() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut mock = MockUploader::new();
        mock.slow_part = Some((5, started.clone(), release.clone()));
        let mock = Arc::new(mock);
        let metrics = Arc::new(StorageMetrics::default());

        let mut session =
            MultipartUploadSession::new(mock.clone(), metrics.clone(), "b/4.parquet".to_string());

        // Cancel upload_parts mid-await while part 5 is in flight.
        {
            let upload_fut = session.upload_parts(vec![planned_part(5, b"in-flight")]);
            tokio::pin!(upload_fut);
            tokio::select! {
                _ = &mut upload_fut => panic!("upload should stay blocked until released"),
                _ = started.notified() => {}
            }
        }

        // Drop session while part 5 is still active; Drop must wait for part 5 then abort.
        drop(session);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            mock.aborted.load(Ordering::SeqCst),
            0,
            "abort must not run while in-flight part is still active"
        );

        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), mock.abort_notify.notified())
            .await
            .expect("drop cleanup should invoke abort");
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 1);
        assert!(!mock.abort_saw_active_upload.load(Ordering::SeqCst));
        assert_eq!(
            metrics.get_write_bytes(),
            9,
            "part that finished during cancellation cleanup must still be counted once"
        );
    }

    #[tokio::test]
    async fn test_multipart_session_cancel_during_create_aborts_returned_upload_id() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut mock = MockUploader::new();
        mock.slow_create = Some((started.clone(), release.clone()));
        let mock = Arc::new(mock);

        let mut session = MultipartUploadSession::new(
            mock.clone(),
            Arc::new(StorageMetrics::default()),
            "b/5.parquet".to_string(),
        );

        {
            let upload_fut = session.upload_parts(vec![planned_part(5, b"hello")]);
            tokio::pin!(upload_fut);
            tokio::select! {
                _ = &mut upload_fut => panic!("create should stay blocked until released"),
                _ = started.notified() => {}
            }
        }

        drop(session);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 0);

        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), mock.abort_notify.notified())
            .await
            .expect("drop cleanup should abort upload_id returned by delayed create");
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_multipart_session_cancel_during_complete_waits_and_respects_outcome() {
        // Case A: delayed Complete fails -> Drop awaits Complete then aborts.
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut mock = MockUploader::new();
        mock.fail_complete = true;
        mock.slow_complete = Some((started.clone(), release.clone()));
        let mock = Arc::new(mock);

        let session = MultipartUploadSession::new(
            mock.clone(),
            Arc::new(StorageMetrics::default()),
            "b/6.parquet".to_string(),
        );
        {
            let finish_fut = session.finish_and_complete(vec![planned_part(1, b"PAR1PAR1")], 8);
            tokio::pin!(finish_fut);
            tokio::select! {
                _ = &mut finish_fut => panic!("complete should stay blocked"),
                _ = started.notified() => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 0);
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), mock.abort_notify.notified())
            .await
            .expect("failed delayed complete should trigger abort");
        assert_eq!(mock.aborted.load(Ordering::SeqCst), 1);

        // Case B: delayed Complete succeeds -> Drop awaits Complete and does NOT abort.
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut mock_ok = MockUploader::new();
        mock_ok.slow_complete = Some((started.clone(), release.clone()));
        let mock_ok = Arc::new(mock_ok);

        let session = MultipartUploadSession::new(
            mock_ok.clone(),
            Arc::new(StorageMetrics::default()),
            "b/7.parquet".to_string(),
        );
        {
            let finish_fut = session.finish_and_complete(vec![planned_part(1, b"PAR1PAR1")], 8);
            tokio::pin!(finish_fut);
            tokio::select! {
                _ = &mut finish_fut => panic!("complete should stay blocked"),
                _ = started.notified() => {}
            }
        }
        release.notify_one();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(mock_ok.aborted.load(Ordering::SeqCst), 0);
        assert_eq!(
            mock_ok.completed_object.lock().as_deref(),
            Some(&b"PAR1PAR1"[..])
        );
    }
}
