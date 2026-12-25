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

use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use opendal::Buffer;
use opendal::Error;
use opendal::ErrorKind;
use opendal::Metadata;
use opendal::Result;
use opendal::raw::Access;
use opendal::raw::Layer;
use opendal::raw::LayeredAccess;
use opendal::raw::OpCreateDir;
use opendal::raw::OpDelete;
use opendal::raw::OpList;
use opendal::raw::OpPresign;
use opendal::raw::OpRead;
use opendal::raw::OpStat;
use opendal::raw::OpWrite;
use opendal::raw::RpCreateDir;
use opendal::raw::RpDelete;
use opendal::raw::RpList;
use opendal::raw::RpPresign;
use opendal::raw::RpRead;
use opendal::raw::RpStat;
use opendal::raw::RpWrite;
use opendal::raw::oio;

/// # TODO
///
/// DalRuntime is used to make sure all IO task are running in the same runtime.
/// So that we will not bothered by `dispatch dropped` panic.
///
/// However, the new processor framework will make sure that all async task running
/// in the same, global, separate, IO only async runtime, so we can remove `RuntimeLayer`
/// after new processor framework finished.
#[derive(Clone)]
pub struct RuntimeLayer {
    runtime: Arc<Runtime>,
    presign_runtime: Option<Arc<Runtime>>,
}

impl Debug for RuntimeLayer {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{:?}", self.runtime.inner())
    }
}

impl RuntimeLayer {
    pub fn new(runtime: Arc<Runtime>) -> Self {
        RuntimeLayer {
            runtime,
            presign_runtime: None,
        }
    }

    /// Route `presign` operations onto a dedicated non-IO runtime (such as
    /// `GlobalQueryRuntime`) so cryptographic URL signing stays off `GlobalIORuntime`.
    pub fn with_presign_runtime(mut self, presign_runtime: Option<Arc<Runtime>>) -> Self {
        self.presign_runtime = presign_runtime;
        self
    }
}

impl<A: Access> Layer<A> for RuntimeLayer {
    type LayeredAccess = RuntimeAccessor<A>;

    fn layer(&self, inner: A) -> Self::LayeredAccess {
        RuntimeAccessor {
            inner: Arc::new(inner),
            runtime: self.runtime.clone(),
            presign_runtime: self.presign_runtime.clone(),
        }
    }
}

#[derive(Clone)]
pub struct RuntimeAccessor<A> {
    inner: Arc<A>,
    runtime: Arc<Runtime>,
    presign_runtime: Option<Arc<Runtime>>,
}

impl<A> Debug for RuntimeAccessor<A> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{:?}", self.runtime.inner())
    }
}

impl<A: Access> LayeredAccess for RuntimeAccessor<A> {
    type Inner = A;
    type Reader = RuntimeIO<A::Reader>;
    type Writer = RuntimeIO<A::Writer>;
    type Lister = RuntimeIO<A::Lister>;
    type Deleter = RuntimeIO<A::Deleter>;

    fn inner(&self) -> &Self::Inner {
        &self.inner
    }

    async fn create_dir(&self, path: &str, args: OpCreateDir) -> Result<RpCreateDir> {
        if self.runtime.is_current() {
            return self.inner.create_dir(path, args).await;
        }

        let op = self.inner.clone();
        let path = path.to_string();
        self.runtime
            .spawn(async move { op.create_dir(&path, args).await })
            .await
            .expect("join must success")
    }

    async fn read(&self, path: &str, args: OpRead) -> Result<(RpRead, Self::Reader)> {
        let result = if self.runtime.is_current() {
            self.inner.read(path, args).await
        } else {
            let op = self.inner.clone();
            let path = path.to_string();
            self.runtime
                .spawn(async move { op.read(&path, args).await })
                .await
                .expect("join must success")
        };

        result.map(|(rp, r)| {
            let r = RuntimeIO::new(r, self.runtime.clone());
            (rp, r)
        })
    }

    async fn write(&self, path: &str, args: OpWrite) -> Result<(RpWrite, Self::Writer)> {
        let result = if self.runtime.is_current() {
            self.inner.write(path, args).await
        } else {
            let op = self.inner.clone();
            let path = path.to_string();
            self.runtime
                .spawn(async move { op.write(&path, args).await })
                .await
                .expect("join must success")
        };

        result.map(|(rp, r)| {
            let r = RuntimeIO::new(r, self.runtime.clone());
            (rp, r)
        })
    }

    async fn stat(&self, path: &str, args: OpStat) -> Result<RpStat> {
        if self.runtime.is_current() {
            return self.inner.stat(path, args).await;
        }

        let op = self.inner.clone();
        let path = path.to_string();
        self.runtime
            .spawn(async move { op.stat(&path, args).await })
            .await
            .expect("join must success")
    }

    async fn delete(&self) -> Result<(RpDelete, Self::Deleter)> {
        let result = if self.runtime.is_current() {
            self.inner.delete().await
        } else {
            let op = self.inner.clone();
            self.runtime
                .spawn(async move { op.delete().await })
                .await
                .expect("join must success")
        };

        result.map(|(rp, r)| {
            let r = RuntimeIO::new(r, self.runtime.clone());
            (rp, r)
        })
    }

    async fn list(&self, path: &str, args: OpList) -> Result<(RpList, Self::Lister)> {
        let result = if self.runtime.is_current() {
            self.inner.list(path, args).await
        } else {
            let op = self.inner.clone();
            let path = path.to_string();
            self.runtime
                .spawn(async move { op.list(&path, args).await })
                .await
                .expect("join must success")
        };

        result.map(|(rp, r)| {
            let r = RuntimeIO::new(r, self.runtime.clone());
            (rp, r)
        })
    }

    async fn presign(&self, path: &str, args: OpPresign) -> Result<RpPresign> {
        let target = self.presign_runtime.as_ref().unwrap_or(&self.runtime);
        if target.is_current() {
            return self.inner.presign(path, args).await;
        }

        let op = self.inner.clone();
        let path = path.to_string();
        target
            .spawn(async move { op.presign(&path, args).await })
            .await
            .expect("join must success")
    }
}

pub struct RuntimeIO<R: 'static> {
    inner: Option<R>,
    runtime: Arc<Runtime>,
    spawn_task_name: String,
    queued: usize,
}

impl<R> RuntimeIO<R> {
    fn new(inner: R, runtime: Arc<Runtime>) -> Self {
        // pre-assemble spawn task name, to avoid calling format! in heavy read loop
        let query_id = ThreadTracker::query_id();
        let spawn_task_name = if let Some(id) = query_id {
            format!("Running query {} IO task", id)
        } else {
            String::from("Running IO task")
        };

        Self {
            inner: Some(inner),
            runtime,
            spawn_task_name,
            queued: 0,
        }
    }
}

impl<R: oio::Read> oio::Read for RuntimeIO<R> {
    async fn read(&mut self) -> Result<Buffer> {
        if self.runtime.is_current() {
            return self
                .inner
                .as_mut()
                .expect("reader must be valid")
                .read()
                .await;
        }

        let mut r = self.inner.take().expect("reader must be valid");
        let runtime = self.runtime.clone();

        let (r, res) = runtime
            .spawn_named(
                async move {
                    let res = r.read().await;
                    (r, res)
                },
                self.spawn_task_name.clone(),
            )
            .await
            .expect("join must success");
        self.inner = Some(r);
        res
    }
}

impl<R: oio::Write> oio::Write for RuntimeIO<R> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        if self.runtime.is_current() {
            return self
                .inner
                .as_mut()
                .expect("writer must be valid")
                .write(bs)
                .await;
        }

        let mut r = self.inner.take().expect("writer must be valid");
        let runtime = self.runtime.clone();

        let (r, res) = runtime
            .spawn_named(
                async move {
                    let res = r.write(bs).await;
                    (r, res)
                },
                self.spawn_task_name.clone(),
            )
            .await
            .expect("join must success");
        self.inner = Some(r);
        res
    }

    async fn close(&mut self) -> Result<Metadata> {
        if self.runtime.is_current() {
            return self
                .inner
                .as_mut()
                .expect("writer must be valid")
                .close()
                .await;
        }

        let mut r = self.inner.take().expect("writer must be valid");
        let runtime = self.runtime.clone();

        let (r, res) = runtime
            .spawn_named(
                async move {
                    let res = r.close().await;
                    (r, res)
                },
                self.spawn_task_name.clone(),
            )
            .await
            .expect("join must success");
        self.inner = Some(r);
        res
    }

    async fn abort(&mut self) -> Result<()> {
        if self.runtime.is_current() {
            return self
                .inner
                .as_mut()
                .expect("writer must be valid")
                .abort()
                .await;
        }

        let mut r = self.inner.take().expect("writer must be valid");
        let runtime = self.runtime.clone();

        let (r, res) = runtime
            .spawn_named(
                async move {
                    let res = r.abort().await;
                    (r, res)
                },
                self.spawn_task_name.clone(),
            )
            .await
            .expect("join must success");
        self.inner = Some(r);
        res
    }
}

impl<R: oio::List> oio::List for RuntimeIO<R> {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if self.runtime.is_current() {
            return self
                .inner
                .as_mut()
                .expect("lister must be valid")
                .next()
                .await;
        }

        let mut r = self.inner.take().expect("lister must be valid");
        let runtime = self.runtime.clone();

        let (r, res) = runtime
            .spawn_named(
                async move {
                    let res = r.next().await;
                    (r, res)
                },
                self.spawn_task_name.clone(),
            )
            .await
            .expect("join must success");
        self.inner = Some(r);
        res
    }
}

impl<R: oio::Delete> oio::Delete for RuntimeIO<R> {
    fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        self.inner
            .as_mut()
            .expect("deleter must be valid")
            .delete(path, args)?;
        self.queued += 1;
        Ok(())
    }

    async fn flush(&mut self) -> Result<usize> {
        let res = if self.runtime.is_current() {
            self.inner
                .as_mut()
                .expect("deleter must be valid")
                .flush()
                .await
        } else {
            let mut r = self.inner.take().expect("deleter must be valid");
            let runtime = self.runtime.clone();

            let (r, res) = runtime
                .spawn_named(
                    async move {
                        let res = r.flush().await;
                        (r, res)
                    },
                    self.spawn_task_name.clone(),
                )
                .await
                .expect("join must success");
            self.inner = Some(r);
            res
        };

        // Guard OpenDAL 0.55's Deleter::close() against looping forever or underflowing
        // cur_size when the inner deleter deduplicates paths or reports zero progress.
        let deleted = res?;
        if deleted > self.queued {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "deleter flush reported {} deleted paths exceeding {} queued",
                    deleted, self.queued
                ),
            ));
        }
        if deleted == 0 && self.queued > 0 {
            // Mark temporary so an outer RetryLayer retries recoverable all-temporary
            // batch delete responses with backoff, while permanently stuck or duplicate
            // batches terminate once retries are exhausted instead of looping forever.
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "deleter flush made no progress with {} queued path(s) remaining",
                    self.queued
                ),
            )
            .set_temporary());
        }
        self.queued -= deleted;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use opendal::raw::AccessorInfo;

    use super::*;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct ExecutionContext {
        runtime_id: tokio::runtime::Id,
        task_id: tokio::task::Id,
    }

    impl ExecutionContext {
        fn current() -> Self {
            Self {
                runtime_id: tokio::runtime::Handle::current().id(),
                task_id: tokio::task::id(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct ProbeAccess {
        contexts: Arc<Mutex<Vec<ExecutionContext>>>,
    }

    impl Access for ProbeAccess {
        type Reader = ProbeReader;
        type Writer = ();
        type Lister = ();
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            Arc::new(AccessorInfo::default())
        }

        async fn read(&self, _path: &str, _args: OpRead) -> Result<(RpRead, Self::Reader)> {
            self.contexts
                .lock()
                .expect("contexts lock must be valid")
                .push(ExecutionContext::current());

            Ok((RpRead::new(), ProbeReader {
                contexts: self.contexts.clone(),
            }))
        }

        async fn presign(&self, _path: &str, _args: OpPresign) -> Result<RpPresign> {
            self.contexts
                .lock()
                .expect("contexts lock must be valid")
                .push(ExecutionContext::current());

            Ok(RpPresign::new(opendal::raw::PresignedRequest::new(
                http::Method::GET,
                http::Uri::from_static("https://example.com/file"),
                http::HeaderMap::new(),
            )))
        }
    }

    #[derive(Debug)]
    struct ProbeReader {
        contexts: Arc<Mutex<Vec<ExecutionContext>>>,
    }

    impl oio::Read for ProbeReader {
        async fn read(&mut self) -> Result<Buffer> {
            self.contexts
                .lock()
                .expect("contexts lock must be valid")
                .push(ExecutionContext::current());
            Ok(Buffer::new())
        }
    }

    fn probe_accessor(
        runtime: Arc<Runtime>,
        contexts: Arc<Mutex<Vec<ExecutionContext>>>,
    ) -> RuntimeAccessor<ProbeAccess> {
        RuntimeLayer::new(runtime).layer(ProbeAccess { contexts })
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_bypass_spawn_in_target_runtime() -> anyhow::Result<()> {
        let runtime = Arc::new(Runtime::with_worker_threads(
            1,
            Some("runtime-layer-target".to_string()),
        )?);
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let accessor = probe_accessor(runtime.clone(), contexts.clone());

        let caller_context = runtime
            .spawn(async move {
                assert!(accessor.runtime.is_current());
                let caller_context = ExecutionContext::current();
                let (_, mut reader) = Access::read(&accessor, "file", OpRead::new()).await?;
                oio::Read::read(&mut reader).await?;
                Ok::<_, opendal::Error>(caller_context)
            })
            .await??;

        let contexts = contexts.lock().expect("contexts lock must be valid");
        assert_eq!(contexts.as_slice(), &[caller_context, caller_context]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spawn_into_target_runtime_from_other_runtime() -> anyhow::Result<()> {
        let runtime = Arc::new(Runtime::with_worker_threads(
            1,
            Some("runtime-layer-target".to_string()),
        )?);
        let target_runtime_id = runtime.inner().id();
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let accessor = probe_accessor(runtime.clone(), contexts.clone());

        assert!(!runtime.is_current());
        let caller_context = databend_common_base::runtime::spawn(async move {
            let caller_context = ExecutionContext::current();
            let (_, mut reader) = Access::read(&accessor, "file", OpRead::new()).await?;
            oio::Read::read(&mut reader).await?;
            Ok::<_, opendal::Error>(caller_context)
        })
        .await??;

        let contexts = contexts.lock().expect("contexts lock must be valid");
        assert_eq!(contexts.len(), 2);
        assert!(
            contexts
                .iter()
                .all(|context| context.runtime_id == target_runtime_id)
        );
        assert!(
            contexts
                .iter()
                .all(|context| context.task_id != caller_context.task_id)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_presign_routes_to_presign_runtime() -> anyhow::Result<()> {
        let io_rt = Arc::new(Runtime::with_worker_threads(
            1,
            Some("runtime-layer-io".to_string()),
        )?);
        let query_rt = Arc::new(Runtime::with_worker_threads(
            1,
            Some("runtime-layer-query".to_string()),
        )?);
        let io_rt_id = io_rt.inner().id();
        let query_rt_id = query_rt.inner().id();
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let accessor = RuntimeLayer::new(io_rt.clone())
            .with_presign_runtime(Some(query_rt.clone()))
            .layer(ProbeAccess {
                contexts: contexts.clone(),
            });

        // 1. Calling presign from query_rt runs inline on query_rt (no bounce to io_rt).
        let accessor_q = accessor.clone();
        let query_caller = query_rt
            .spawn(async move {
                let caller = ExecutionContext::current();
                Access::presign(
                    &accessor_q,
                    "file",
                    OpPresign::new(OpRead::new(), std::time::Duration::from_secs(60)),
                )
                .await?;
                Ok::<_, opendal::Error>(caller)
            })
            .await??;

        // 2. Calling presign from io_rt offloads to query_rt.
        let accessor_io = accessor.clone();
        let io_caller = io_rt
            .spawn(async move {
                let caller = ExecutionContext::current();
                Access::presign(
                    &accessor_io,
                    "file",
                    OpPresign::new(OpRead::new(), std::time::Duration::from_secs(60)),
                )
                .await?;
                Ok::<_, opendal::Error>(caller)
            })
            .await??;

        // 3. Regular read on the same accessor still routes to io_rt.
        let accessor_read = accessor.clone();
        query_rt
            .spawn(async move {
                let (_, mut reader) = Access::read(&accessor_read, "file", OpRead::new()).await?;
                oio::Read::read(&mut reader).await?;
                Ok::<_, opendal::Error>(())
            })
            .await??;

        {
            let recorded = contexts.lock().expect("contexts lock must be valid");
            assert_eq!(recorded.len(), 4);
            assert_eq!(recorded[0], query_caller);
            assert_eq!(recorded[1].runtime_id, query_rt_id);
            assert_ne!(recorded[1].task_id, io_caller.task_id);
            assert_eq!(recorded[2].runtime_id, io_rt_id);
            assert_eq!(recorded[3].runtime_id, io_rt_id);
        }

        // 4. Without a presign_runtime, presign falls back to io_rt.
        let fallback_contexts = Arc::new(Mutex::new(Vec::new()));
        let fallback_accessor = probe_accessor(io_rt.clone(), fallback_contexts.clone());
        query_rt
            .spawn(async move {
                Access::presign(
                    &fallback_accessor,
                    "file",
                    OpPresign::new(OpRead::new(), std::time::Duration::from_secs(60)),
                )
                .await
            })
            .await??;
        let fallback_recorded = fallback_contexts
            .lock()
            .expect("contexts lock must be valid");
        assert_eq!(fallback_recorded.len(), 1);
        assert_eq!(fallback_recorded[0].runtime_id, io_rt_id);
        Ok(())
    }

    #[derive(Debug)]
    struct MockBatchDeleteAccess;

    #[derive(Clone, Debug)]
    struct MockBatchDelete;

    impl oio::BatchDelete for MockBatchDelete {
        async fn delete_once(&self, _path: String, _args: OpDelete) -> Result<()> {
            Ok(())
        }

        async fn delete_batch(
            &self,
            batch: Vec<(String, OpDelete)>,
        ) -> Result<oio::BatchDeleteResult> {
            Ok(oio::BatchDeleteResult {
                succeeded: batch,
                failed: Vec::new(),
            })
        }
    }

    impl Access for MockBatchDeleteAccess {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = oio::BatchDeleter<MockBatchDelete>;

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_native_capability(opendal::Capability {
                delete: true,
                delete_max_size: Some(100),
                ..Default::default()
            });
            Arc::new(info)
        }

        async fn delete(&self) -> Result<(RpDelete, Self::Deleter)> {
            Ok((RpDelete::default(), oio::BatchDeleter::new(MockBatchDelete)))
        }
    }

    #[derive(Debug)]
    struct ScriptedDeleteAccess {
        outcomes: Arc<Mutex<std::collections::VecDeque<Result<usize>>>>,
        flushes: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct ScriptedDeleter {
        outcomes: Arc<Mutex<std::collections::VecDeque<Result<usize>>>>,
        flushes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl oio::Delete for ScriptedDeleter {
        fn delete(&mut self, _path: &str, _args: OpDelete) -> Result<()> {
            Ok(())
        }

        async fn flush(&mut self) -> Result<usize> {
            self.flushes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.outcomes
                .lock()
                .expect("outcomes lock must be valid")
                .pop_front()
                .unwrap_or(Ok(0))
        }
    }

    impl Access for ScriptedDeleteAccess {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = ScriptedDeleter;

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_native_capability(opendal::Capability {
                delete: true,
                delete_max_size: Some(100),
                ..Default::default()
            });
            Arc::new(info)
        }

        async fn delete(&self) -> Result<(RpDelete, Self::Deleter)> {
            Ok((RpDelete::default(), ScriptedDeleter {
                outcomes: self.outcomes.clone(),
                flushes: self.flushes.clone(),
            }))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_deleter_flush_guards_duplicate_and_zero_progress() -> anyhow::Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use opendal::layers::RetryLayer;

        let runtime = Arc::new(Runtime::with_worker_threads(
            1,
            Some("runtime-layer-delete-guard".to_string()),
        )?);
        let fast_retry = || {
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(1))
                .with_max_delay(Duration::from_millis(2))
                .with_max_times(2)
        };

        // 1. Duplicate paths through OpenDAL 0.55 BatchDeleter terminate with persistent
        //    Unexpected after bounded retries instead of looping forever.
        let op = opendal::OperatorBuilder::new(MockBatchDeleteAccess)
            .layer(RuntimeLayer::new(runtime.clone()))
            .layer(fast_retry())
            .finish();
        let mut deleter = op.deleter().await?;
        deleter.delete("dup/file").await?;
        deleter.delete("dup/file").await?;
        let err = tokio::time::timeout(Duration::from_secs(2), deleter.close())
            .await
            .expect("deleter.close() must not hang on duplicate paths")
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());

        // 2. Empty deleter close succeeds cleanly.
        let mut empty = op.deleter().await?;
        empty.close().await?;

        // 3. Recoverable all-temporary zero-progress batch (e.g. S3 HTTP 200 SlowDown in
        //    release builds) is retried by RetryLayer and succeeds.
        let flushes = Arc::new(AtomicUsize::new(0));
        let op_retry_recover = opendal::OperatorBuilder::new(ScriptedDeleteAccess {
            outcomes: Arc::new(Mutex::new(std::collections::VecDeque::from([Ok(0), Ok(2)]))),
            flushes: flushes.clone(),
        })
        .layer(RuntimeLayer::new(runtime.clone()))
        .layer(fast_retry())
        .finish();
        let mut deleter = op_retry_recover.deleter().await?;
        deleter.delete("a").await?;
        deleter.delete("b").await?;
        deleter.close().await?;
        assert_eq!(flushes.load(Ordering::SeqCst), 2);

        // 4. Permanently zero-progress batch exhausts bounded retries and fails cleanly.
        let flushes = Arc::new(AtomicUsize::new(0));
        let op_retry_stuck = opendal::OperatorBuilder::new(ScriptedDeleteAccess {
            outcomes: Arc::new(Mutex::new(std::collections::VecDeque::from([
                Ok(0),
                Ok(0),
                Ok(0),
            ]))),
            flushes: flushes.clone(),
        })
        .layer(RuntimeLayer::new(runtime.clone()))
        .layer(fast_retry())
        .finish();
        let mut deleter = op_retry_stuck.deleter().await?;
        deleter.delete("a").await?;
        deleter.delete("b").await?;
        let err = tokio::time::timeout(Duration::from_secs(2), deleter.close())
            .await
            .expect("deleter.close() must not hang on persistent zero-progress flush")
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert_eq!(flushes.load(Ordering::SeqCst), 3);

        // 5. Without RetryLayer, zero progress fails immediately with temporary Unexpected.
        let flushes = Arc::new(AtomicUsize::new(0));
        let op_zero = opendal::OperatorBuilder::new(ScriptedDeleteAccess {
            outcomes: Arc::new(Mutex::new(std::collections::VecDeque::from([Ok(0)]))),
            flushes: flushes.clone(),
        })
        .layer(RuntimeLayer::new(runtime.clone()))
        .finish();
        let mut deleter = op_zero.deleter().await?;
        deleter.delete("a").await?;
        let err = deleter.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert_eq!(flushes.load(Ordering::SeqCst), 1);

        // 6. Reporting more deleted paths than queued is permanent (not retried) and
        //    prevents cur_size underflow.
        let flushes = Arc::new(AtomicUsize::new(0));
        let op_over = opendal::OperatorBuilder::new(ScriptedDeleteAccess {
            outcomes: Arc::new(Mutex::new(std::collections::VecDeque::from([Ok(3)]))),
            flushes: flushes.clone(),
        })
        .layer(RuntimeLayer::new(runtime.clone()))
        .layer(fast_retry())
        .finish();
        let mut deleter = op_over.deleter().await?;
        deleter.delete("a").await?;
        let err = deleter.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert_eq!(flushes.load(Ordering::SeqCst), 1);

        // 7. Partial progress interleaved with a transient zero-progress flush succeeds.
        let flushes = Arc::new(AtomicUsize::new(0));
        let op_partial = opendal::OperatorBuilder::new(ScriptedDeleteAccess {
            outcomes: Arc::new(Mutex::new(std::collections::VecDeque::from([
                Ok(1),
                Ok(0),
                Ok(1),
            ]))),
            flushes: flushes.clone(),
        })
        .layer(RuntimeLayer::new(runtime))
        .layer(fast_retry())
        .finish();
        let mut deleter = op_partial.deleter().await?;
        deleter.delete("a").await?;
        deleter.delete("b").await?;
        deleter.close().await?;
        assert_eq!(flushes.load(Ordering::SeqCst), 3);

        Ok(())
    }
}
