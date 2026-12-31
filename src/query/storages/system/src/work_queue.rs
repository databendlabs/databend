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

//! Bounded two-level (`Db` + `Chunk`) work-stealing queue shared across parallel system-table
//! source processors (`system.columns`, `system.tables`, `system.views`, and `*_with_history`).

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_pipeline::core::check_interrupt;
use futures::FutureExt;
use parking_lot::Mutex;
use tokio::sync::watch;

pub(crate) enum CatalogWorkItem<Db, Chunk, Meta> {
    Db(Db, ActiveListerGuard<Db, Chunk, Meta>),
    Chunk(Chunk),
}

enum InitState {
    Uninitialized,
    Initializing,
    Ready,
    Failed(ErrorCode),
}

struct QueueState<Db, Chunk, Meta> {
    init: InitState,
    runtime: Option<Arc<Meta>>,
    pending_dbs: VecDeque<Db>,
    pending_chunks: VecDeque<Chunk>,
    active_db_listers: usize,
    claimed_rows: usize,
    generation: u64,
}

pub(crate) struct CatalogWorkQueue<Db, Chunk, Meta> {
    safe_limit: Option<usize>,
    state: Mutex<QueueState<Db, Chunk, Meta>>,
    watch_tx: watch::Sender<u64>,
    watch_rx: watch::Receiver<u64>,
}

pub(crate) struct ActiveListerGuard<Db, Chunk, Meta> {
    queue: Arc<CatalogWorkQueue<Db, Chunk, Meta>>,
}

impl<Db, Chunk, Meta> Drop for ActiveListerGuard<Db, Chunk, Meta> {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock();
        state.active_db_listers = state.active_db_listers.saturating_sub(1);
        state.generation = state.generation.wrapping_add(1);
        let _ = self.queue.watch_tx.send(state.generation);
    }
}

impl<Db, Chunk, Meta> CatalogWorkQueue<Db, Chunk, Meta> {
    pub fn new(safe_limit: Option<usize>) -> Arc<Self> {
        let (watch_tx, watch_rx) = watch::channel(0u64);
        Arc::new(Self {
            safe_limit,
            state: Mutex::new(QueueState {
                init: InitState::Uninitialized,
                runtime: None,
                pending_dbs: VecDeque::new(),
                pending_chunks: VecDeque::new(),
                active_db_listers: 0,
                claimed_rows: 0,
                generation: 0,
            }),
            watch_tx,
            watch_rx,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.watch_rx.clone()
    }

    fn limit_reached(state: &QueueState<Db, Chunk, Meta>, safe_limit: Option<usize>) -> bool {
        safe_limit.is_some_and(|limit| state.claimed_rows >= limit)
    }

    /// Atomically claims up to `available` rows against `safe_limit`. When `safe_limit` is
    /// reached, clears all remaining queued DBs and chunks and wakes idle workers so they finish.
    pub fn claim_rows(&self, available: usize) -> usize {
        let Some(limit) = self.safe_limit else {
            return available;
        };
        let mut state = self.state.lock();
        let remaining = limit.saturating_sub(state.claimed_rows);
        let claimed = available.min(remaining);
        state.claimed_rows += claimed;
        if state.claimed_rows >= limit {
            state.pending_dbs.clear();
            state.pending_chunks.clear();
            state.generation = state.generation.wrapping_add(1);
            let _ = self.watch_tx.send(state.generation);
        }
        claimed
    }

    pub fn enqueue_chunks(&self, chunks: impl IntoIterator<Item = Chunk>) {
        let mut state = self.state.lock();
        if Self::limit_reached(&state, self.safe_limit) {
            return;
        }
        let mut added = false;
        for chunk in chunks {
            state.pending_chunks.push_back(chunk);
            added = true;
        }
        if added {
            state.generation = state.generation.wrapping_add(1);
            let _ = self.watch_tx.send(state.generation);
        }
    }

    pub async fn next_work<F, Fut>(
        self: &Arc<Self>,
        watch_rx: &mut watch::Receiver<u64>,
        mut init_fn: F,
    ) -> Result<Option<(CatalogWorkItem<Db, Chunk, Meta>, Arc<Meta>)>>
    where
        Db: Send + 'static,
        Chunk: Send + 'static,
        Meta: Send + Sync + 'static,
        F: FnMut() -> Fut + Send,
        Fut: Future<Output = Result<(Meta, VecDeque<Db>, VecDeque<Chunk>)>> + Send,
    {
        loop {
            check_interrupt()?;
            let mut should_init = false;
            let mut should_wait = false;

            {
                let mut state = self.state.lock();
                if Self::limit_reached(&state, self.safe_limit) {
                    return Ok(None);
                }

                match &state.init {
                    InitState::Failed(err) => return Err(err.clone()),
                    InitState::Uninitialized => {
                        state.init = InitState::Initializing;
                        should_init = true;
                    }
                    InitState::Initializing => {
                        watch_rx.borrow_and_update();
                        should_wait = true;
                    }
                    InitState::Ready => {
                        let runtime = state
                            .runtime
                            .as_ref()
                            .expect("runtime initialized when Ready")
                            .clone();
                        if let Some(chunk) = state.pending_chunks.pop_front() {
                            return Ok(Some((CatalogWorkItem::Chunk(chunk), runtime)));
                        }
                        if let Some(db) = state.pending_dbs.pop_front() {
                            state.active_db_listers += 1;
                            let guard = ActiveListerGuard {
                                queue: self.clone(),
                            };
                            return Ok(Some((CatalogWorkItem::Db(db, guard), runtime)));
                        }
                        if state.active_db_listers == 0 {
                            return Ok(None);
                        }
                        watch_rx.borrow_and_update();
                        should_wait = true;
                    }
                }
            }

            if should_init {
                // Boxed to avoid rust-lang/rust#100013 lifetime-bound errors in async_trait callers.
                match init_fn().boxed().await {
                    Ok((runtime, dbs, chunks)) => {
                        let mut state = self.state.lock();
                        state.runtime = Some(Arc::new(runtime));
                        state.pending_dbs = dbs;
                        state.pending_chunks = chunks;
                        state.init = InitState::Ready;
                        state.generation = state.generation.wrapping_add(1);
                        let _ = self.watch_tx.send(state.generation);
                    }
                    Err(err) => {
                        let mut state = self.state.lock();
                        state.init = InitState::Failed(err.clone());
                        state.generation = state.generation.wrapping_add(1);
                        let _ = self.watch_tx.send(state.generation);
                        return Err(err);
                    }
                }
                continue;
            }

            if should_wait {
                let _ = watch_rx.changed().await;
            }
        }
    }
}

pub(crate) fn clamp_catalog_workers(ctx: &Arc<dyn TableContext>) -> Result<usize> {
    let settings = ctx.get_settings();
    let max_threads = (settings.get_max_threads()? as usize).max(1);
    let db_concurrency = (settings.get_system_tables_count_db_concurrency()? as usize).max(1);
    Ok(max_threads.min(db_concurrency).clamp(1, 16))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    #[tokio::test]
    async fn test_work_queue_single_init_lister_guard_and_limit_early_stop() -> Result<()> {
        let queue = CatalogWorkQueue::<&'static str, usize, u32>::new(Some(5));
        let init_calls = Arc::new(AtomicUsize::new(0));

        let mut rx1 = queue.subscribe();
        let mut rx2 = queue.subscribe();

        let calls = init_calls.clone();
        let (item1, meta) = queue
            .next_work(&mut rx1, || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok((7u32, VecDeque::from(["db1", "db2", "db3"]), VecDeque::new()))
                }
            })
            .await?
            .expect("expected db1");
        assert_eq!(*meta, 7);
        assert_eq!(init_calls.load(Ordering::SeqCst), 1);

        let CatalogWorkItem::Db(db1, guard1) = item1 else {
            panic!("expected Db item");
        };
        assert_eq!(db1, "db1");

        // Enqueue chunks from db1; chunks take priority over remaining DBs.
        queue.enqueue_chunks([10usize, 20usize]);
        drop(guard1);

        let (item2, _) = queue
            .next_work(&mut rx2, || async {
                unreachable!("already initialized");
            })
            .await?
            .expect("expected chunk 10");
        assert!(matches!(item2, CatalogWorkItem::Chunk(10)));

        // Claiming 3 + 4 rows against safe_limit = 5 grants 3 then 2, and clears remaining work.
        assert_eq!(queue.claim_rows(3), 3);
        assert_eq!(queue.claim_rows(4), 2);
        assert_eq!(queue.claim_rows(1), 0);

        let after_limit = queue
            .next_work(&mut rx1, || async { unreachable!() })
            .await?;
        assert!(after_limit.is_none());
        Ok(())
    }
}
