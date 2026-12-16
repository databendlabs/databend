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

use std::collections::HashSet;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_metrics::storage::*;
use databend_common_sql::StreamContext;
use databend_common_storage::ConcurrentLimitLayer;
use databend_storages_common_table_meta::meta::BlockMeta;
use opendal::Operator;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use super::matched_mutator::AggregationContext;
use crate::io::BlockReadResult;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;

fn matched_io_width(max_threads: usize, max_io: usize, mul: usize, cap: usize) -> usize {
    let w = max_threads.max(1);
    let io_cap = max_io.max(1).min(cap);
    w.saturating_mul(mul).min(io_cap).max(1)
}

pub(super) fn limit_matched_io_operator(op: Operator, max_io_requests: usize) -> Operator {
    op.layer(ConcurrentLimitLayer::new(max_io_requests.max(1)))
}

pub fn is_remote_object_storage(op: &Operator) -> bool {
    !matches!(op.info().scheme(), "fs" | "memory" | "moka")
}

pub fn compute_matched_prefetch_width(max_threads: usize, max_io_requests: usize) -> usize {
    matched_io_width(max_threads, max_io_requests, 2, 32)
}

pub fn compute_matched_upload_width(max_threads: usize, max_io_requests: usize) -> usize {
    matched_io_width(max_threads, max_io_requests, 4, 64)
}

/// Prefetch pipeline width for in-place block patching. On remote object storage with
/// large warehouses (`max_threads >= 8 && max_io_requests >= 64`), scales up to 64 (or 96
/// when `max_threads >= 16`) concurrent block prefetches so network bandwidth stays saturated
/// alongside uploads.
pub fn compute_in_place_prefetch_width(
    max_threads: usize,
    max_io_requests: usize,
    is_remote: bool,
) -> usize {
    if is_remote && max_threads >= 16 && max_io_requests >= 64 {
        matched_io_width(max_threads, max_io_requests.saturating_mul(2), 6, 96)
    } else if is_remote && max_threads >= 8 && max_io_requests >= 64 {
        matched_io_width(max_threads, max_io_requests.saturating_mul(2), 4, 64)
    } else {
        compute_matched_prefetch_width(max_threads, max_io_requests)
    }
}

/// Upload pipeline width for in-place block patching. On remote object storage with
/// large warehouses (`max_threads >= 8 && max_io_requests >= 64`), scales up to 96 (or 128
/// when `max_threads >= 16`) concurrent block uploads (with separate GET/PUT limiters).
pub fn compute_in_place_upload_width(
    max_threads: usize,
    max_io_requests: usize,
    is_remote: bool,
) -> usize {
    if is_remote && max_threads >= 16 && max_io_requests >= 64 {
        matched_io_width(max_threads, max_io_requests.saturating_mul(2), 8, 128)
    } else if is_remote && max_threads >= 8 && max_io_requests >= 64 {
        matched_io_width(max_threads, max_io_requests.saturating_mul(2), 6, 96)
    } else {
        compute_matched_upload_width(max_threads, max_io_requests)
    }
}

#[derive(Clone)]
pub(crate) struct ByteBudget(pub(crate) Arc<Semaphore>, u32);
pub(crate) type ByteBudgetPermit = OwnedSemaphorePermit;

impl ByteBudget {
    pub(crate) fn new(bytes: u64) -> Self {
        let cap = bytes.div_ceil(1024).clamp(1, u32::MAX as u64) as u32;
        Self(Arc::new(Semaphore::new(cap as usize)), cap)
    }

    fn units(&self, bytes: u64) -> u32 {
        bytes.div_ceil(1024).clamp(1, self.1 as u64) as u32
    }

    pub(crate) fn try_acquire(&self, bytes: u64) -> Option<ByteBudgetPermit> {
        self.0
            .clone()
            .try_acquire_many_owned(self.units(bytes))
            .ok()
    }

    pub(crate) async fn acquire(&self, bytes: u64) -> Result<ByteBudgetPermit> {
        let u = self.units(bytes);
        self.0
            .clone()
            .acquire_many_owned(u)
            .await
            .map_err(|e| ErrorCode::Internal(e.to_string()))
    }
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) struct MatchedMutationBatch {
    pub(crate) remaining: AtomicUsize,
    started: Instant,
}

impl MatchedMutationBatch {
    pub(crate) fn new(tasks: usize, started: Instant) -> Arc<Self> {
        Arc::new(Self {
            remaining: AtomicUsize::new(tasks),
            started,
        })
    }

    pub(crate) fn complete(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            metrics_inc_merge_into_apply_milliseconds(self.started.elapsed().as_millis() as u64);
        }
    }
}

pub(super) enum MatchedBlockMutationKind {
    Apply {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        modified_offsets: HashSet<usize>,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
    Log {
        entry: MutationLogEntry,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    },
}

pub(crate) struct MatchedBlockMutationTask {
    pub(super) context: Arc<AggregationContext>,
    pub(super) kind: MatchedBlockMutationKind,
    pub(super) batch: Arc<MatchedMutationBatch>,
}

impl Debug for MatchedBlockMutationTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatchedBlockMutationTask").finish()
    }
}

local_block_meta_serde!(MatchedBlockMutationTask);

#[typetag::serde(name = "matched_block_mutation_task")]
impl BlockMetaInfo for MatchedBlockMutationTask {}

macro_rules! impl_stage_meta {
    ($ty:ty, $tag:literal) => {
        impl Debug for $ty {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($ty)).finish()
            }
        }
        local_block_meta_serde!($ty);
        #[typetag::serde(name = $tag)]
        impl BlockMetaInfo for $ty {}
        impl $ty {
            pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
                let meta = data
                    .get_owned_meta()
                    .ok_or_else(|| ErrorCode::Internal($tag))?;
                Self::downcast_from(meta).ok_or_else(|| ErrorCode::Internal($tag))
            }
        }
    };
}
pub(super) use impl_stage_meta;

pub(crate) enum MatchedBlockPrefetchedTask {
    Log(MutationLogs, BatchCompletion),
    Apply(MatchedBlockMutationTask, BlockReadResult, ByteBudgetPermit),
}
impl_stage_meta!(MatchedBlockPrefetchedTask, "matched_block_prefetched_task");

pub(crate) type UploadPayload = (
    Operator,
    BlockMetaIndex,
    BlockSerialization,
    usize,
    (u64, u64),
    Option<ByteBudgetPermit>,
    bool,
    Option<Arc<Progress>>,
    bool,
);

pub(crate) enum MatchedBlockUploadTask {
    Log(MutationLogs, BatchCompletion),
    Upload(Box<UploadPayload>, BatchCompletion),
}
impl_stage_meta!(MatchedBlockUploadTask, "matched_block_upload_task");

fn is_full_block_deleted(
    stream_ctx: &Option<StreamContext>,
    meta: &BlockMeta,
    modified: &HashSet<usize>,
) -> bool {
    stream_ctx.is_none()
        && meta.row_count > 0
        && modified.len() as u64 == meta.row_count
        && modified.iter().all(|&r| (r as u64) < meta.row_count)
}

impl MatchedBlockMutationTask {
    pub(crate) fn try_from(data: DataBlock) -> Result<Self> {
        let meta = data
            .get_owned_meta()
            .ok_or_else(|| ErrorCode::Internal("matched block mutation task has no metadata"))?;
        Self::downcast_from(meta).ok_or_else(|| {
            ErrorCode::Internal("matched block mutation task metadata has unexpected type")
        })
    }

    pub(crate) fn try_take_without_io(
        self,
    ) -> std::result::Result<MatchedBlockPrefetchedTask, Self> {
        let (entry, upd, del) = match self.kind {
            MatchedBlockMutationKind::Log {
                entry,
                logical_updated_rows: u,
                logical_deleted_rows: d,
            } => (entry, u, d),
            MatchedBlockMutationKind::Apply {
                index,
                block_meta,
                modified_offsets,
                logical_updated_rows: u,
                logical_deleted_rows: d,
            } if is_full_block_deleted(
                &self.context.stream_ctx,
                &block_meta,
                &modified_offsets,
            ) =>
            {
                metrics_inc_merge_into_deleted_blocks_counter(1);
                metrics_inc_merge_into_deleted_blocks_rows_counter(block_meta.row_count as u32);
                (MutationLogEntry::DeletedBlock { index }, u, d)
            }
            kind => {
                return Err(Self {
                    context: self.context,
                    kind,
                    batch: self.batch,
                });
            }
        };
        let logs = MutationLogs {
            entries: vec![entry],
            logical_updated_rows: upd,
            logical_deleted_rows: del,
        };
        Ok(MatchedBlockPrefetchedTask::Log(
            logs,
            BatchCompletion(Some(self.batch)),
        ))
    }

    #[async_backtrace::framed]
    pub(crate) async fn prefetch(self) -> Result<MatchedBlockPrefetchedTask> {
        let task = match self.try_take_without_io() {
            Ok(ready) => return Ok(ready),
            Err(task) => task,
        };
        let MatchedBlockMutationKind::Apply { ref block_meta, .. } = task.kind else {
            unreachable!()
        };
        let ctx = &task.context;
        let permit = ctx.prefetch_budget.acquire(block_meta.file_size).await?;
        let read = ctx
            .block_reader
            .read_files_by_merge_io(&ctx.read_settings, &block_meta.data_files(), &None)
            .await?;
        Ok(MatchedBlockPrefetchedTask::Apply(task, read, permit))
    }
}

pub(crate) struct BatchCompletion(pub(crate) Option<Arc<MatchedMutationBatch>>);

impl BatchCompletion {
    pub(crate) fn complete(mut self) {
        if let Some(batch) = self.0.take() {
            batch.complete();
        }
    }
}

impl MatchedBlockPrefetchedTask {
    pub(crate) fn upload_budget_req(&self) -> Option<(ByteBudget, u64)> {
        if let Self::Apply(t, ..) = self
            && let MatchedBlockMutationKind::Apply { block_meta: m, .. } = &t.kind
        {
            return Some((
                t.context.upload_budget.clone(),
                m.file_size.saturating_add(m.bloom_filter_index_size),
            ));
        }
        None
    }

    pub(crate) fn build_upload_task(
        self,
        upload_permit: Option<ByteBudgetPermit>,
    ) -> Result<MatchedBlockUploadTask> {
        match self {
            Self::Log(logs, c) => Ok(MatchedBlockUploadTask::Log(logs, c)),
            Self::Apply(t, read, p_permit) => t.context.apply_update_and_deletion_to_data_block(
                t.kind,
                read,
                p_permit,
                upload_permit,
                BatchCompletion(Some(t.batch)),
            ),
        }
    }
}

impl MatchedBlockUploadTask {
    #[async_backtrace::framed]
    pub(crate) async fn write_down(self) -> Result<(MutationLogs, BatchCompletion)> {
        match self {
            Self::Log(logs, c) => Ok((logs, c)),
            Self::Upload(u, completion) => {
                let (
                    dal,
                    index,
                    serialized,
                    origin_num_rows,
                    (upd, del),
                    permit,
                    concurrent,
                    write_progress,
                    partial_hll,
                ) = *u;
                let meta = if concurrent {
                    BlockWriter::write_down_serialized_block_concurrent(&dal, serialized).await?
                } else {
                    BlockWriter::write_down(&dal, serialized).await?
                };
                drop(permit);
                if let Some(write_progress) = write_progress
                    && upd > 0
                {
                    let bytes =
                        if let Some(draft_virtual_block_meta) = &meta.draft_virtual_block_meta {
                            (meta.block_meta.block_size
                                + draft_virtual_block_meta
                                    .virtual_columns
                                    .as_ref()
                                    .map(|vc| vc.virtual_column_size)
                                    .unwrap_or_default()) as usize
                        } else {
                            meta.block_meta.block_size as usize
                        };
                    write_progress.incr(&ProgressValues {
                        rows: upd as usize,
                        bytes,
                    });
                }
                metrics_inc_merge_into_replace_blocks_counter(1);
                metrics_inc_merge_into_replace_blocks_rows_counter(origin_num_rows as u32);
                let entry = if partial_hll {
                    MutationLogEntry::ReplacedBlockPartialHll {
                        index,
                        block_meta: Arc::new(meta),
                    }
                } else {
                    MutationLogEntry::ReplacedBlock {
                        index,
                        block_meta: Arc::new(meta),
                    }
                };
                let entries = vec![entry];
                Ok((
                    MutationLogs {
                        entries,
                        logical_updated_rows: upd,
                        logical_deleted_rows: del,
                    },
                    completion,
                ))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn new_test_upload(
        dal: Operator,
        bp: &str,
        fp: &str,
        permit: Option<ByteBudgetPermit>,
        batch: Arc<MatchedMutationBatch>,
    ) -> Self {
        let idx = BlockMetaIndex {
            segment_idx: 2,
            block_idx: 5,
        };
        let ser = tests::make_test_serialized(bp, b"pq", fp, b"bf");
        Self::Upload(
            Box::new((dal, idx, ser, 8, (3, 1), permit, true, None, false)),
            BatchCompletion(Some(batch)),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    pub(super) fn make_test_serialized(
        bp: &str,
        bb: &[u8],
        fp: &str,
        fb: &[u8],
    ) -> BlockSerialization {
        use crate::io::block_index::*;
        let block_meta = BlockMeta::new(
            8,
            128,
            bb.len() as u64,
            HashMap::new(),
            HashMap::new(),
            None,
            (bp.into(), 1),
            Some((fp.into(), 1)),
            fb.len() as u64,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            databend_storages_common_table_meta::meta::Compression::Zstd,
            None,
        );
        BlockSerialization {
            block_raw_data: opendal::Buffer::from(bb.to_vec()),
            block_meta,
            block_indexes: PendingBlockIndexOutput {
                bloom: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: (fp.into(), 1),
                        data: opendal::Buffer::from(fb.to_vec()),
                    },
                    ngram_size: None,
                    column_distinct_count: HashMap::new(),
                }),
                ..Default::default()
            },
            virtual_column_state: None,
            path_statistics: None,
            column_hlls: None,
            column_top_n: None,
        }
    }

    #[tokio::test]
    async fn test_cow_pipeline_invariants() {
        assert_eq!(compute_matched_prefetch_width(16, 64), 32);
        assert_eq!(compute_matched_upload_width(16, 64), 64);
        assert_eq!(compute_matched_prefetch_width(4, 4), 4);
        assert_eq!(compute_matched_upload_width(0, 64), 4);
        assert_eq!(compute_matched_prefetch_width(16, 1), 1);
        assert_eq!(compute_matched_upload_width(16, 1), 1);
        assert_eq!(compute_matched_prefetch_width(1, 1), 1);
        assert_eq!(compute_matched_upload_width(1, 1), 1);
        assert_eq!(compute_matched_prefetch_width(16, 4), 4);
        assert_eq!(compute_matched_upload_width(16, 4), 4);

        let meta = make_test_serialized("b.pq", b"x", "b.bf", b"y").block_meta;
        assert!(is_full_block_deleted(&None, &meta, &(0..8).collect()));
        assert!(!is_full_block_deleted(&None, &meta, &(0..7).collect()));

        let b = ByteBudget::new(4 * 1024);
        let p1 = b.try_acquire(3 * 1024).unwrap();
        assert!(b.try_acquire(2 * 1024).is_none());
        let b2 = b.clone();
        let w = databend_common_base::runtime::spawn(async move { b2.acquire(2 * 1024).await });
        tokio::task::yield_now().await;
        drop(p1);
        drop(w.await.unwrap().unwrap());
        let big = b.acquire(16 * 1024).await.unwrap();
        assert_eq!(b.0.available_permits(), 0);
        drop(big);
        assert_eq!(b.0.available_permits(), 4);

        let op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let s = make_test_serialized("b.pq", b"pq", "b.bf", b"bf");
        BlockWriter::write_down_serialized_block_concurrent(&op, s)
            .await
            .unwrap();
        assert_eq!(op.read("b.pq").await.unwrap().to_vec(), b"pq");
        assert_eq!(op.read("b.bf").await.unwrap().to_vec(), b"bf");
        let e1 = make_test_serialized("ok.pq", b"a", "d/", b"b");
        let e2 = make_test_serialized("d/", b"a", "ok.bf", b"b");
        assert!(
            BlockWriter::write_down_serialized_block_concurrent(&op, e1)
                .await
                .is_err()
        );
        assert!(
            BlockWriter::write_down_serialized_block_concurrent(&op, e2)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_matched_io_budget_enforced_across_prefetch_and_upload() {
        use std::time::Duration;

        use opendal::Buffer;
        use opendal::Metadata;
        use opendal::Result as OdalResult;
        use opendal::raw::Access;
        use opendal::raw::Layer;
        use opendal::raw::LayeredAccess;
        use opendal::raw::OpRead;
        use opendal::raw::OpWrite;
        use opendal::raw::RpRead;
        use opendal::raw::RpWrite;
        use opendal::raw::oio;

        #[derive(Clone, Default)]
        struct Counter {
            in_flight: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
            delay: Duration,
        }

        impl Counter {
            fn enter(&self) -> Guard {
                let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(cur, Ordering::SeqCst);
                Guard(self.in_flight.clone())
            }
        }

        struct Guard(Arc<AtomicUsize>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        #[derive(Clone)]
        struct DelayLayer(Counter);

        impl<A: Access> Layer<A> for DelayLayer {
            type LayeredAccess = DelayAccess<A>;
            fn layer(&self, inner: A) -> Self::LayeredAccess {
                DelayAccess {
                    inner,
                    ctr: self.0.clone(),
                }
            }
        }

        #[derive(Debug, Clone)]
        struct DelayAccess<A: Access> {
            inner: A,
            ctr: Counter,
        }

        impl Debug for Counter {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("Counter").finish()
            }
        }

        struct DelayWrapper<R> {
            inner: R,
            ctr: Counter,
        }

        impl<R: oio::Read> oio::Read for DelayWrapper<R> {
            async fn read(&mut self) -> OdalResult<Buffer> {
                let _g = self.ctr.enter();
                tokio::time::sleep(self.ctr.delay).await;
                self.inner.read().await
            }
        }

        impl<R: oio::Write> oio::Write for DelayWrapper<R> {
            async fn write(&mut self, bs: Buffer) -> OdalResult<()> {
                let _g = self.ctr.enter();
                tokio::time::sleep(self.ctr.delay).await;
                self.inner.write(bs).await
            }

            async fn close(&mut self) -> OdalResult<Metadata> {
                let _g = self.ctr.enter();
                tokio::time::sleep(self.ctr.delay).await;
                self.inner.close().await
            }

            async fn abort(&mut self) -> OdalResult<()> {
                self.inner.abort().await
            }
        }

        impl<A: Access> LayeredAccess for DelayAccess<A> {
            type Inner = A;
            type Reader = DelayWrapper<A::Reader>;
            type Writer = DelayWrapper<A::Writer>;
            type Lister = A::Lister;
            type Deleter = A::Deleter;

            fn inner(&self) -> &Self::Inner {
                &self.inner
            }

            async fn read(&self, path: &str, args: OpRead) -> OdalResult<(RpRead, Self::Reader)> {
                let _g = self.ctr.enter();
                tokio::time::sleep(self.ctr.delay).await;
                self.inner.read(path, args).await.map(|(rp, r)| {
                    (rp, DelayWrapper {
                        inner: r,
                        ctr: self.ctr.clone(),
                    })
                })
            }

            async fn write(
                &self,
                path: &str,
                args: OpWrite,
            ) -> OdalResult<(RpWrite, Self::Writer)> {
                let _g = self.ctr.enter();
                tokio::time::sleep(self.ctr.delay).await;
                self.inner.write(path, args).await.map(|(rp, w)| {
                    (rp, DelayWrapper {
                        inner: w,
                        ctr: self.ctr.clone(),
                    })
                })
            }

            async fn list(
                &self,
                path: &str,
                args: opendal::raw::OpList,
            ) -> OdalResult<(opendal::raw::RpList, Self::Lister)> {
                self.inner.list(path, args).await
            }

            async fn delete(&self) -> OdalResult<(opendal::raw::RpDelete, Self::Deleter)> {
                self.inner.delete().await
            }
        }

        for (max_threads, max_io, min_peak) in [(1usize, 1usize, 1usize), (16, 1, 1), (16, 4, 2)] {
            assert_eq!(compute_matched_prefetch_width(max_threads, max_io), max_io);
            assert_eq!(compute_matched_upload_width(max_threads, max_io), max_io);
            let ctr = Counter {
                in_flight: Arc::new(AtomicUsize::new(0)),
                peak: Arc::new(AtomicUsize::new(0)),
                delay: Duration::from_millis(15),
            };
            let base = Operator::new(opendal::services::Memory::default())
                .unwrap()
                .layer(DelayLayer(ctr.clone()))
                .finish();
            for i in 0..4 {
                base.write(&format!("src_{i}.pq"), b"orig".to_vec())
                    .await
                    .unwrap();
            }
            ctr.peak.store(0, Ordering::SeqCst);

            let op = limit_matched_io_operator(base.clone(), max_io);
            let batch = MatchedMutationBatch::new(4, Instant::now());
            let mut handles = Vec::new();
            for i in 0..4 {
                let rop = op.clone();
                handles.push(databend_common_base::runtime::spawn(async move {
                    let bytes = rop.read(&format!("src_{i}.pq")).await.unwrap();
                    assert_eq!(bytes.to_vec(), b"orig");
                }));
                let uop = op.clone();
                let b = batch.clone();
                handles.push(databend_common_base::runtime::spawn(async move {
                    let idx = BlockMetaIndex {
                        segment_idx: 0,
                        block_idx: i,
                    };
                    let ser = make_test_serialized(
                        &format!("dst_{i}.pq"),
                        b"pq",
                        &format!("dst_{i}.bf"),
                        b"bf",
                    );
                    let task = MatchedBlockUploadTask::Upload(
                        Box::new((uop, idx, ser, 8, (1, 0), None, max_io > 1, None, false)),
                        BatchCompletion(Some(b)),
                    );
                    let (_, c) = task.write_down().await.unwrap();
                    c.complete();
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
            let peak = ctr.peak.load(Ordering::SeqCst);
            assert!(
                peak >= min_peak && peak <= max_io,
                "max_threads={max_threads}, max_io={max_io}: expected peak in [{min_peak}, {max_io}], got {peak}"
            );
            assert_eq!(batch.remaining.load(Ordering::Acquire), 0);
            for i in 0..4 {
                assert_eq!(
                    base.read(&format!("dst_{i}.pq")).await.unwrap().to_vec(),
                    b"pq"
                );
                assert_eq!(
                    base.read(&format!("dst_{i}.bf")).await.unwrap().to_vec(),
                    b"bf"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_upload_task_reports_write_progress_for_in_place_updates() {
        let op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let progress = Arc::new(Progress::create());
        let idx = BlockMetaIndex {
            segment_idx: 0,
            block_idx: 0,
        };
        let mut ser = make_test_serialized("p.pq", b"pq", "p.bf", b"bf");
        ser.block_meta.block_size = 512;
        let task = MatchedBlockUploadTask::Upload(
            Box::new((
                op.clone(),
                idx.clone(),
                ser,
                10,
                (2, 1),
                None,
                false,
                Some(progress.clone()),
                false,
            )),
            BatchCompletion(None),
        );
        task.write_down().await.unwrap();
        let vals = progress.get_values();
        assert_eq!(vals.rows, 2);
        assert_eq!(vals.bytes, 512);

        // Pure delete (upd == 0) does not increment write_progress.
        let mut ser_del = make_test_serialized("d.pq", b"pq", "d.bf", b"bf");
        ser_del.block_meta.block_size = 256;
        let del_task = MatchedBlockUploadTask::Upload(
            Box::new((
                op,
                idx,
                ser_del,
                10,
                (0, 3),
                None,
                false,
                Some(progress.clone()),
                false,
            )),
            BatchCompletion(None),
        );
        del_task.write_down().await.unwrap();
        let vals = progress.get_values();
        assert_eq!(vals.rows, 2);
        assert_eq!(vals.bytes, 512);
    }
}
