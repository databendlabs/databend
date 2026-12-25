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
use std::sync::atomic::AtomicU64;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AutoIncrementExpr;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::UInt64Type;
use databend_common_meta_app::principal::AutoIncrementKey;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::schema::GetSequenceNextValueReq;
use databend_common_meta_app::schema::GetSequenceReply;
use databend_common_meta_app::schema::GetSequenceReq;
use databend_common_meta_app::schema::SequenceIdent;
use databend_common_pipeline_transforms::processors::AsyncTransform;
use databend_common_sql::binder::AsyncFunctionDesc;
use databend_common_users::GrantObjectVisibilityChecker;
use tokio::sync::Mutex;
use tokio::sync::OnceCell;

use crate::pipelines::processors::transforms::StageFileAsyncContext;
use crate::sessions::QueryContext;
use crate::sessions::TableContextAuthorization;
use crate::sessions::TableContextTableAccess;
use crate::sql::plans::AsyncFunctionArgument;

// Structure to manage sequence numbers in batches
pub struct SequenceCounter {
    // Current sequence number
    current: AtomicU64,
    // Maximum sequence number in the current batch
    max: AtomicU64,
    // Version counter for seqlock-style reads of (current, max).
    // Even = stable snapshot; odd = writer in progress.
    version: AtomicU64,
    // Serialize slow-path meta fetch / refill.
    refill_lock: Mutex<()>,
    /// Test-only: force the next N `try_reserve()` to return `None` then go to slow path.
    #[cfg(test)]
    fail_next_reserve: AtomicUsize,
}

impl SequenceCounter {
    fn new() -> Self {
        Self {
            current: AtomicU64::new(0),
            max: AtomicU64::new(0),
            version: AtomicU64::new(0),
            refill_lock: Mutex::new(()),
            #[cfg(test)]
            fail_next_reserve: AtomicUsize::new(0),
        }
    }

    fn load_bounds(&self) -> (u64, u64) {
        loop {
            let v1 = self.version.load(Ordering::Acquire);
            if v1 & 1 == 1 {
                std::hint::spin_loop();
                continue;
            }

            let current = self.current.load(Ordering::Relaxed);
            let max = self.max.load(Ordering::Relaxed);

            // Ensure `current/max` are read before the second `version` check.
            std::sync::atomic::fence(Ordering::AcqRel);

            let v2 = self.version.load(Ordering::Acquire);
            if v1 == v2 {
                return (current, max);
            }
        }
    }

    #[cfg(test)]
    fn fail_next_reserve(&self, times: usize) {
        self.fail_next_reserve.store(times, Ordering::SeqCst);
    }

    // Try to reserve a range of sequence numbers
    fn try_reserve(&self, count: u64) -> Option<(u64, u64)> {
        #[cfg(test)]
        if self
            .fail_next_reserve
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                if v > 0 { Some(v - 1) } else { None }
            })
            .is_ok()
        {
            return None;
        }

        let (current, max) = self.load_bounds();

        if current == 0 {
            return None;
        }

        // Check if we have enough sequence numbers in the current batch
        let new_current = current.checked_add(count)?;
        if new_current <= max {
            if self
                .current
                .compare_exchange(current, new_current, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                // Successfully reserved the range
                return Some((current, new_current));
            }
        }

        // Failed to reserve
        None
    }

    // Update the counter with a new batch of sequence numbers
    fn update_batch(&self, current: u64, max: u64) {
        // Seqlock write: version odd => update => version even.
        self.version.fetch_add(1, Ordering::AcqRel);
        self.current.store(current, Ordering::Relaxed);
        self.max.store(max, Ordering::Relaxed);
        self.version.fetch_add(1, Ordering::Release);
    }

    fn claim_up_to(&self, count: u64) -> (u64, u64) {
        loop {
            let (current, max) = self.load_bounds();

            if current == 0 || current >= max {
                return (current, 0);
            }

            let remaining = max.saturating_sub(current);
            let take = remaining.min(count);
            let next = current + take;

            if self
                .current
                .compare_exchange(current, next, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                return (current, take);
            }
        }
    }
}

/// Pipeline-level state of one async function, created once per pipeline and
/// shared by every transform instance of that pipeline.
#[derive(Clone)]
pub enum AsyncFunctionState {
    Sequence(Arc<SequenceCounter>),
    /// `sleep` waits only once per pipeline, no matter how many blocks or
    /// parallel transforms observe it.
    Sleep(Arc<OnceCell<()>>),
    Stateless,
}

pub type AsyncFunctionStates = Vec<AsyncFunctionState>;

pub struct TransformAsyncFunction {
    ctx: Arc<QueryContext>,
    async_func_descs: Vec<AsyncFunctionDesc>,
    // Pipeline-level state aligned with async_func_descs.
    pub(crate) async_func_states: AsyncFunctionStates,
    pub(crate) stage_file_ctx: Option<StageFileAsyncContext>,
}

impl TransformAsyncFunction {
    // New constructor that accepts a shared sequence counters map
    pub(crate) fn new(
        ctx: Arc<QueryContext>,
        async_func_descs: Vec<AsyncFunctionDesc>,
        async_func_states: AsyncFunctionStates,
    ) -> Result<Self> {
        if async_func_descs
            .iter()
            .any(|desc| matches!(desc.func_arg, AsyncFunctionArgument::GetPresignedUrl(_)))
        {
            StageFileAsyncContext::ensure_presign_download_enabled()?;
        }
        let stage_file_ctx = if async_func_descs.iter().any(|desc| {
            matches!(
                desc.func_arg,
                AsyncFunctionArgument::ReadFile(_) | AsyncFunctionArgument::GetPresignedUrl(_)
            )
        }) {
            Some(StageFileAsyncContext::try_new(&ctx)?)
        } else {
            None
        };
        Ok(Self {
            ctx,
            async_func_descs,
            async_func_states,
            stage_file_ctx,
        })
    }

    pub(crate) fn create_async_func_states(
        async_func_descs: &[AsyncFunctionDesc],
    ) -> AsyncFunctionStates {
        async_func_descs
            .iter()
            .map(|desc| match desc.func_arg {
                AsyncFunctionArgument::SequenceFunction(_)
                | AsyncFunctionArgument::AutoIncrement { .. } => {
                    AsyncFunctionState::Sequence(Arc::new(SequenceCounter::new()))
                }
                AsyncFunctionArgument::Sleep => {
                    AsyncFunctionState::Sleep(Arc::new(OnceCell::new()))
                }
                AsyncFunctionArgument::ReadFile(_) | AsyncFunctionArgument::GetPresignedUrl(_) => {
                    AsyncFunctionState::Stateless
                }
            })
            .collect()
    }

    #[async_backtrace::framed]
    pub(crate) async fn eval_async_functions(
        ctx: &Arc<QueryContext>,
        data_block: &mut DataBlock,
        async_func_descs: &[AsyncFunctionDesc],
        async_func_states: &[AsyncFunctionState],
        mut stage_file_ctx: Option<&mut StageFileAsyncContext>,
    ) -> Result<()> {
        for (i, async_func_desc) in async_func_descs.iter().enumerate() {
            match &async_func_desc.func_arg {
                AsyncFunctionArgument::SequenceFunction(sequence_name) => {
                    let AsyncFunctionState::Sequence(counter) = &async_func_states[i] else {
                        return Err(ErrorCode::Internal(
                            "sequence function state is not initialized",
                        ));
                    };
                    Self::transform(
                        ctx.clone(),
                        data_block,
                        counter.clone(),
                        SequenceNextValFetcher {
                            sequence_ident: SequenceIdent::new(ctx.get_tenant(), sequence_name),
                        },
                    )
                    .await?;
                }
                AsyncFunctionArgument::AutoIncrement { key, expr } => {
                    let AsyncFunctionState::Sequence(counter) = &async_func_states[i] else {
                        return Err(ErrorCode::Internal(
                            "auto increment function state is not initialized",
                        ));
                    };
                    Self::transform(
                        ctx.clone(),
                        data_block,
                        counter.clone(),
                        AutoIncrementNextValFetcher {
                            key: key.clone(),
                            expr: expr.clone(),
                        },
                    )
                    .await?;
                }
                AsyncFunctionArgument::Sleep => {
                    let AsyncFunctionState::Sleep(sleep_state) = &async_func_states[i] else {
                        return Err(ErrorCode::Internal(
                            "sleep function state is not initialized",
                        ));
                    };
                    Self::transform_sleep(data_block, async_func_desc.arg_indices[0], sleep_state)
                        .await?;
                }
                AsyncFunctionArgument::ReadFile(stage_arg) => {
                    let stage_file_ctx = stage_file_ctx.as_deref_mut().ok_or_else(|| {
                        ErrorCode::Internal("stage file context is not initialized".to_string())
                    })?;
                    stage_file_ctx
                        .transform_read_file(
                            ctx.clone(),
                            data_block,
                            &async_func_desc.arg_indices,
                            &async_func_desc.data_type,
                            stage_arg,
                        )
                        .await?;
                }
                AsyncFunctionArgument::GetPresignedUrl(stage_arg) => {
                    let stage_file_ctx = stage_file_ctx.as_deref_mut().ok_or_else(|| {
                        ErrorCode::Internal("stage file context is not initialized".to_string())
                    })?;
                    stage_file_ctx
                        .transform_get_presigned_url(
                            ctx.clone(),
                            data_block,
                            &async_func_desc.arg_indices,
                            &async_func_desc.data_type,
                            stage_arg,
                        )
                        .await?;
                }
            }
        }
        Ok(())
    }

    pub async fn transform_sleep(
        data_block: &mut DataBlock,
        arg_index: usize,
        sleep_state: &OnceCell<()>,
    ) -> Result<()> {
        let Some(Scalar::Number(NumberScalar::Float64(seconds))) =
            data_block.get_by_offset(arg_index).as_scalar()
        else {
            return Err(ErrorCode::BadArguments("Must be constant value"));
        };
        let duration = Duration::try_from_secs_f64((*seconds).into())
            .map_err(|err| ErrorCode::BadArguments(err.to_string()))?;
        sleep_state
            .get_or_init(|| async { tokio::time::sleep(duration).await })
            .await;
        data_block.add_entry(BlockEntry::Const(
            Scalar::Number(NumberScalar::UInt8(0)),
            DataType::Number(NumberDataType::UInt8),
            data_block.num_rows(),
        ));
        Ok(())
    }

    // transform add sequence nextval column.
    pub async fn transform<T: NextValFetcher>(
        ctx: Arc<QueryContext>,
        data_block: &mut DataBlock,
        counter: Arc<SequenceCounter>,
        fetcher: T,
    ) -> Result<()> {
        let count = data_block.num_rows() as u64;
        let column = if count == 0 {
            UInt64Type::from_data(vec![])
        } else {
            let fn_range_collect = |start: u64, end: u64, step: i64| {
                (0..end - start)
                    .map(|num| start + num * step as u64)
                    .collect::<Vec<_>>()
            };

            let catalog = ctx.get_default_catalog()?;

            // Try to reserve sequence numbers from the counter
            if let Some((start, _end)) = counter.try_reserve(count) {
                let step = fetcher.step(&ctx, &catalog).await?;
                UInt64Type::from_data(fn_range_collect(start, start + count, step))
            } else {
                // Slow path: serialize refill, but do not hold a RW lock while awaiting.
                let _guard = counter.refill_lock.lock().await;

                // try reserve again
                if let Some((start, _end)) = counter.try_reserve(count) {
                    drop(_guard);
                    let step = fetcher.step(&ctx, &catalog).await?;
                    UInt64Type::from_data(fn_range_collect(start, start + count, step))
                } else {
                    // Claim the remaining numbers in the current batch (if any).
                    let (remaining_start, remaining_to_use) = counter.claim_up_to(count);
                    let to_fetch = count.saturating_sub(remaining_to_use);

                    if to_fetch == 0 {
                        drop(_guard);
                        let step = fetcher.step(&ctx, &catalog).await?;
                        UInt64Type::from_data(fn_range_collect(
                            remaining_start,
                            remaining_start + count,
                            step,
                        ))
                    } else {
                        let NextValFetchResult {
                            start,
                            batch_size,
                            step,
                        } = fetcher.fetch(&ctx, &catalog, to_fetch).await?;

                        if remaining_to_use > 0 {
                            let mut numbers = Vec::with_capacity(count as usize);
                            numbers.extend(fn_range_collect(
                                remaining_start,
                                remaining_start + remaining_to_use,
                                step,
                            ));

                            if remaining_to_use < count {
                                let new_needed = count - remaining_to_use;
                                numbers.extend(fn_range_collect(start, start + new_needed, step));

                                // Reserve the consumed part before publishing the new max.
                                counter.update_batch(start + new_needed, start + batch_size);
                            } else {
                                // Unreachable due to the slow-path condition, keep it safe.
                                counter.update_batch(start, start + batch_size);
                            }

                            UInt64Type::from_data(numbers)
                        } else {
                            let numbers = fn_range_collect(start, start + count, step);
                            counter.update_batch(start + count, start + batch_size);
                            UInt64Type::from_data(numbers)
                        }
                    }
                }
            }
        };

        data_block.add_column(column);
        Ok(())
    }
}

pub trait NextValFetcher {
    async fn fetch(
        self,
        ctx: &QueryContext,
        catalog: &Arc<dyn Catalog>,
        to_fetch: u64,
    ) -> Result<NextValFetchResult>;

    async fn step(&self, ctx: &QueryContext, catalog: &Arc<dyn Catalog>) -> Result<i64>;
}

pub struct NextValFetchResult {
    start: u64,
    batch_size: u64,
    step: i64,
}

pub struct SequenceNextValFetcher {
    pub(crate) sequence_ident: SequenceIdent,
}

impl NextValFetcher for SequenceNextValFetcher {
    async fn fetch(
        self,
        ctx: &QueryContext,
        catalog: &Arc<dyn Catalog>,
        to_fetch: u64,
    ) -> Result<NextValFetchResult> {
        let (resp, visibility_checker) = self.get_sequence(ctx, catalog).await?;
        let step_size = resp.meta.step as u64;

        // Calculate batch size - take the larger of count or step_size
        let batch_size = to_fetch.max(step_size);

        // Calculate batch size - take the larger of count or step_size
        let req = GetSequenceNextValueReq {
            ident: self.sequence_ident.clone(),
            count: batch_size,
        };

        let resp = catalog
            .get_sequence_next_value(req, &visibility_checker)
            .await?;
        ctx.record_sequence_access(self.sequence_ident.name());
        Ok(NextValFetchResult {
            start: resp.start,
            batch_size,
            step: resp.step,
        })
    }

    async fn step(&self, ctx: &QueryContext, catalog: &Arc<dyn Catalog>) -> Result<i64> {
        self.get_sequence(ctx, catalog)
            .await
            .map(|(resp, _)| resp.meta.step)
    }
}

impl SequenceNextValFetcher {
    async fn get_sequence(
        &self,
        ctx: &QueryContext,
        catalog: &Arc<dyn Catalog>,
    ) -> Result<(GetSequenceReply, Option<Arc<GrantObjectVisibilityChecker>>)> {
        let visibility_checker = ctx.sequence_usage_checker().await?;

        let req = GetSequenceReq {
            ident: self.sequence_ident.clone(),
        };
        catalog
            .get_sequence(req, &visibility_checker)
            .await
            .map(|reply| (reply, visibility_checker))
    }
}

pub struct AutoIncrementNextValFetcher {
    pub(crate) key: AutoIncrementKey,
    pub(crate) expr: AutoIncrementExpr,
}

impl NextValFetcher for AutoIncrementNextValFetcher {
    async fn fetch(
        self,
        ctx: &QueryContext,
        catalog: &Arc<dyn Catalog>,
        to_fetch: u64,
    ) -> Result<NextValFetchResult> {
        let step_size = self.expr.step as u64;

        // Calculate batch size - take the larger of count or step_size
        let batch_size = to_fetch.max(step_size);
        let step = self.expr.step;

        // Calculate batch size - take the larger of count or step_size
        let req = GetAutoIncrementNextValueReq {
            tenant: ctx.get_tenant(),
            key: self.key,
            expr: self.expr,
            count: batch_size,
        };

        let resp = catalog.get_autoincrement_next_value(req).await?;
        Ok(NextValFetchResult {
            start: resp.start,
            batch_size,
            step,
        })
    }

    async fn step(&self, _ctx: &QueryContext, _catalog: &Arc<dyn Catalog>) -> Result<i64> {
        Ok(self.expr.step)
    }
}

#[async_trait::async_trait]
impl AsyncTransform for TransformAsyncFunction {
    const NAME: &'static str = "AsyncFunction";

    #[async_backtrace::framed]
    async fn transform(&mut self, mut data_block: DataBlock) -> Result<DataBlock> {
        Self::eval_async_functions(
            &self.ctx,
            &mut data_block,
            &self.async_func_descs,
            &self.async_func_states,
            self.stage_file_ctx.as_mut(),
        )
        .await?;
        Ok(data_block)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::UInt64Type;
    use tokio::sync::Barrier;
    use tokio::sync::OnceCell;
    use tokio::sync::oneshot;
    use tokio::time::Duration;
    use tokio::time::sleep;
    use tokio::time::timeout;

    use super::SequenceCounter;
    use super::TransformAsyncFunction;

    #[tokio::test]
    async fn test_sleep_yields_and_can_be_cancelled() {
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Scalar;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::NumberScalar;

        let mut block = DataBlock::new(
            vec![BlockEntry::Const(
                Scalar::Number(NumberScalar::Float64(4.0.into())),
                DataType::Number(NumberDataType::Float64),
                1,
            )],
            1,
        );
        // A duration above the former three-second limit is accepted.
        // Poll once on the current-thread runtime: blocking sleep would complete
        // here instead of yielding Pending, and could not be cancelled.
        {
            let sleep_state = OnceCell::new();
            let future = TransformAsyncFunction::transform_sleep(&mut block, 0, &sleep_state);
            tokio::pin!(future);
            assert!(futures::poll!(&mut future).is_pending());
        }
        assert_eq!(block.num_columns(), 1);
    }

    #[tokio::test]
    async fn test_sleep_validation_and_result() {
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Scalar;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::NumberScalar;

        for seconds in [-1.0, f64::NAN, f64::INFINITY, 0.0] {
            let mut block = DataBlock::new(
                vec![BlockEntry::Const(
                    Scalar::Number(NumberScalar::Float64(seconds.into())),
                    DataType::Number(NumberDataType::Float64),
                    3,
                )],
                3,
            );
            let sleep_state = OnceCell::new();
            let result = TransformAsyncFunction::transform_sleep(&mut block, 0, &sleep_state).await;
            if seconds == 0.0 {
                result.unwrap();
                assert_eq!(block.num_rows(), 3);
                assert_eq!(
                    block.get_by_offset(1).as_scalar(),
                    Some(&Scalar::Number(NumberScalar::UInt8(0)))
                );
            } else {
                assert!(result.is_err());
                assert_eq!(block.num_columns(), 1);
            }
        }
    }

    #[tokio::test]
    async fn test_sleep_runs_once_across_blocks() {
        use std::task::Poll;

        use databend_common_expression::BlockEntry;
        use databend_common_expression::Scalar;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::NumberScalar;

        fn block(seconds: f64) -> DataBlock {
            DataBlock::new(
                vec![BlockEntry::Const(
                    Scalar::Number(NumberScalar::Float64(seconds.into())),
                    DataType::Number(NumberDataType::Float64),
                    3,
                )],
                3,
            )
        }

        let sleep_state = Arc::new(OnceCell::new());
        let mut first = block(0.0);
        TransformAsyncFunction::transform_sleep(&mut first, 0, &sleep_state)
            .await
            .unwrap();

        // A different transform instance receives a clone of the same pipeline-level state.
        let sleep_state_from_other_transform = sleep_state.clone();
        let mut second = block(4.0);
        {
            let second_sleep = TransformAsyncFunction::transform_sleep(
                &mut second,
                0,
                &sleep_state_from_other_transform,
            );
            tokio::pin!(second_sleep);
            // The wait already happened for this pipeline, so even a long
            // duration completes on the first poll without yielding.
            match futures::poll!(&mut second_sleep) {
                Poll::Ready(result) => result.unwrap(),
                Poll::Pending => panic!("sleep should not wait a second time"),
            }
        }
        assert_eq!(
            second.get_by_offset(1).as_scalar(),
            Some(&Scalar::Number(NumberScalar::UInt8(0)))
        );
    }

    #[tokio::test]
    async fn test_no_stall_when_refill_lock_waiting() {
        let counter = Arc::new(SequenceCounter::new());
        counter.update_batch(1, 1000);

        let holder = {
            let counter = counter.clone();
            databend_common_base::runtime::spawn(async move {
                let _guard = counter.refill_lock.lock().await;
                sleep(Duration::from_millis(200)).await;
            })
        };

        // Ensure the lock is held.
        sleep(Duration::from_millis(20)).await;

        let waiter = {
            let counter = counter.clone();
            databend_common_base::runtime::spawn(async move {
                let _guard = counter.refill_lock.lock().await;
            })
        };

        // While a slow-path refill is holding the lock and another task is
        // waiting for it, the fast-path reservation should still make progress.
        timeout(Duration::from_millis(50), async {
            for _ in 0..10 {
                assert!(counter.try_reserve(1).is_some());
            }
        })
        .await
        .expect("fast-path reservation should not be stalled");

        holder.await.unwrap();
        waiter.await.unwrap();
    }

    /// Regression test for issue #19392 ("Test 3: High Concurrency Stress Test").
    ///
    /// The old `Arc<tokio::RwLock<SequenceCounter>>` design could stall under load:
    /// a slow-path refill would enqueue a writer, and tokio's fairness would then
    /// block new readers even if they only need the fast path.
    ///
    /// With the current design, the fast path (`try_reserve`) must keep making
    /// progress even when the slow-path refill lock is held and a large number
    /// of tasks are queued up waiting for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_high_concurrency_fast_path_progress_during_refill_contention() {
        let counter = Arc::new(SequenceCounter::new());
        counter.update_batch(1, 1_000_000);

        // Hold the slow-path refill lock long enough so a regression (fast-path
        // blocked behind refill waiters) becomes visible.
        let (held_tx, held_rx) = oneshot::channel();
        let holder = {
            let counter = counter.clone();
            databend_common_base::runtime::spawn(async move {
                let _guard = counter.refill_lock.lock().await;
                let _ = held_tx.send(());
                sleep(Duration::from_millis(800)).await;
            })
        };
        held_rx.await.unwrap();

        // Create a queue of slow-path waiters to emulate contention.
        // In the old RwLock-based implementation, having a writer waiting is what
        // triggered the fairness behavior that blocked unrelated readers.
        let mut waiters = Vec::new();
        for _ in 0..64 {
            let counter = counter.clone();
            waiters.push(databend_common_base::runtime::spawn(async move {
                let _guard = counter.refill_lock.lock().await;
            }));
        }

        // High-concurrency fast path: should complete well before the holder
        // releases `refill_lock`.
        let tasks = 200;
        let barrier = Arc::new(Barrier::new(tasks + 1));
        let mut handles = Vec::with_capacity(tasks);
        for _ in 0..tasks {
            let counter = counter.clone();
            let barrier = barrier.clone();
            handles.push(databend_common_base::runtime::spawn(async move {
                barrier.wait().await;
                for _ in 0..5 {
                    while counter.try_reserve(1).is_none() {
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }

        barrier.wait().await;

        // If fast-path progress is blocked by slow-path contention, this will
        // time out. The deadline is intentionally much shorter than the time
        // the holder keeps `refill_lock`.
        timeout(Duration::from_millis(500), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("fast-path should not be blocked by refill contention");

        holder.await.unwrap();
        for w in waiters {
            w.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_load_bounds_waits_for_stable_snapshot() {
        let counter = Arc::new(SequenceCounter::new());
        counter.update_batch(1, 1000);

        // Simulate a partial publish where `max` becomes visible before `current`.
        counter.version.fetch_add(1, Ordering::AcqRel);
        counter.max.store(20, Ordering::Relaxed);

        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let counter_for_read = counter.clone();
        databend_common_base::runtime::spawn_blocking(move || {
            let _ = tx.send(counter_for_read.load_bounds());
        });

        // Verify we are in a mixed state: new max + old current.
        assert_eq!(counter.current.load(Ordering::Relaxed), 1);
        assert_eq!(counter.max.load(Ordering::Relaxed), 20);

        assert!(timeout(Duration::from_millis(20), &mut rx).await.is_err());

        counter.current.store(10, Ordering::Relaxed);
        counter.version.fetch_add(1, Ordering::Release);

        let (current, max) = timeout(Duration::from_secs(1), rx)
            .await
            .expect("load_bounds should complete after publish")
            .unwrap();

        assert_eq!((current, max), (10, 20));
    }

    struct TestFetcher {
        step: i64,
        fetch_called: Arc<AtomicBool>,
        fetch_to_fetch: Arc<AtomicU64>,
    }

    impl super::NextValFetcher for TestFetcher {
        async fn fetch(
            self,
            _ctx: &crate::sessions::QueryContext,
            _catalog: &Arc<dyn databend_common_catalog::catalog::Catalog>,
            to_fetch: u64,
        ) -> Result<super::NextValFetchResult> {
            self.fetch_called.store(true, Ordering::SeqCst);
            self.fetch_to_fetch.store(to_fetch, Ordering::SeqCst);
            Ok(super::NextValFetchResult {
                start: 1000,
                batch_size: to_fetch.max(1),
                step: self.step,
            })
        }

        async fn step(
            &self,
            _ctx: &crate::sessions::QueryContext,
            _catalog: &Arc<dyn databend_common_catalog::catalog::Catalog>,
        ) -> Result<i64> {
            Ok(self.step)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_skip_fetch_when_to_fetch_is_zero() -> Result<()> {
        let fixture = crate::test_kits::TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let counter = Arc::new(SequenceCounter::new());

        // Provide enough cached values.
        counter.update_batch(10, 10 + 64);

        // Force the slow path to bypass both try_reserve() checks.
        // This makes `claim_up_to()` take the whole range, leading to `to_fetch == 0`.
        counter.fail_next_reserve(2);

        let fetch_called = Arc::new(AtomicBool::new(false));
        let fetch_to_fetch = Arc::new(AtomicU64::new(0));

        let mut block = DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![0u64; 16])]);
        TransformAsyncFunction::transform(ctx, &mut block, counter, TestFetcher {
            step: 1,
            fetch_called: fetch_called.clone(),
            fetch_to_fetch: fetch_to_fetch.clone(),
        })
        .await?;

        let seq_col = block.get_by_offset(1).as_column().unwrap();
        let values = UInt64Type::try_downcast_column(seq_col).unwrap();
        assert_eq!(values.as_ref(), (10..26).collect::<Vec<_>>().as_slice());

        assert!(!fetch_called.load(Ordering::SeqCst));
        assert_eq!(fetch_to_fetch.load(Ordering::SeqCst), 0);
        Ok(())
    }
}
