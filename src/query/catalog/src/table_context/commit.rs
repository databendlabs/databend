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
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_base::base::WatchNotify;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaResult;
use databend_common_meta_app::tenant::Tenant;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::TableContext;
use crate::catalog::Catalog;

/// Orders cancellation against the start of a metadata commit. The query owns one
/// tracker (for cancellation outside the pipeline), and each executor owns another
/// (for pipeline errors/timeouts, without cancelling later pipelines in the same query).
#[derive(Default)]
pub struct CommitTracker {
    state: Mutex<State>,
    drained: Condvar,
    drained_async: WatchNotify,
}

impl std::fmt::Debug for CommitTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitTracker").finish_non_exhaustive()
    }
}

#[derive(Default, Debug)]
struct State {
    active: usize,
    stopped: Option<ErrorCode>,
    outcome: Outcome,
}

#[derive(Clone, Debug, Default)]
enum Outcome {
    #[default]
    NotCommitted,
    IntermediateCommit,
    FinalCommit,
    Unknown(Option<ErrorCode>),
}

impl CommitTracker {
    /// Stop admitting commits. Does not wait: finish can be called from a Tokio worker.
    pub fn stop(&self, cause: ErrorCode) {
        let mut state = self.state.lock();
        if state
            .stopped
            .as_ref()
            .is_none_or(|old| old.is_abort_propagation() && !cause.is_abort_propagation())
        {
            state.stopped = Some(cause);
        }
        if state.active == 0 {
            self.drained_async.notify_waiters();
        }
    }

    fn begin(&self) -> Result<CommitPermit<'_>> {
        let mut state = self.state.lock();
        if let Some(cause) = &state.stopped {
            return Err(cause.clone());
        }
        state.active += 1;
        Ok(CommitPermit {
            tracker: self,
            outcome: Outcome::NotCommitted,
        })
    }

    pub fn wait_for_commits(&self) {
        let mut state = self.state.lock();
        while state.active != 0 {
            self.drained.wait(&mut state);
        }
    }

    pub async fn resolve_after_stop_async(&self, cause: ErrorCode) -> Result<()> {
        self.drained_async.notified().await;
        self.resolve(cause)
    }

    pub fn interruption(&self) -> Option<Result<()>> {
        let state = self.state.lock();
        state
            .stopped
            .clone()
            .map(|cause| Self::resolve_outcome(&state.outcome, cause))
    }

    pub fn resolve(&self, cause: ErrorCode) -> Result<()> {
        Self::resolve_outcome(&self.state.lock().outcome, cause)
    }

    fn resolve_outcome(outcome: &Outcome, cause: ErrorCode) -> Result<()> {
        let interrupted = cause.is_abort() || cause.code() == ErrorCode::CLOSED_QUERY;
        match outcome {
            Outcome::Unknown(error) => Err(error.clone().unwrap_or_else(|| {
                ErrorCode::CommitOutcomeUnknown(
                    "Metadata commit was interrupted before its outcome could be determined. Do not retry blindly.",
                )
            })),
            Outcome::FinalCommit if interrupted => Ok(()),
            Outcome::IntermediateCommit if interrupted => Err(cause.add_message_back(
                "A metadata update already committed before the statement stopped. Do not retry blindly.",
            )),
            _ => Err(cause),
        }
    }
}

struct CommitPermit<'a> {
    tracker: &'a CommitTracker,
    outcome: Outcome,
}

impl Drop for CommitPermit<'_> {
    fn drop(&mut self) {
        let mut state = self.tracker.state.lock();
        match (&state.outcome, &self.outcome) {
            (Outcome::Unknown(_), _)
            | (Outcome::FinalCommit, Outcome::IntermediateCommit)
            | (_, Outcome::NotCommitted) => {}
            _ => state.outcome = std::mem::take(&mut self.outcome),
        }
        state.active -= 1;
        if state.active == 0 {
            self.tracker.drained.notify_all();
            if state.stopped.is_some() {
                self.tracker.drained_async.notify_waiters();
            }
        }
    }
}

tokio::task_local! {
    static COMMIT_TASK: CommitTask;
}

/// Only the async processor that owns an active permit is shielded from pipeline stop.
#[derive(Clone)]
pub struct CommitTask {
    tracker: Arc<CommitTracker>,
    committing: Arc<AtomicBool>,
    is_final_pipeline: bool,
}

impl CommitTask {
    pub fn new(tracker: Arc<CommitTracker>, is_final_pipeline: bool) -> Self {
        Self {
            tracker,
            committing: Arc::new(AtomicBool::new(false)),
            is_final_pipeline,
        }
    }

    pub fn is_committing(&self) -> bool {
        self.committing.load(Ordering::Relaxed)
    }

    pub fn scope<F: Future>(self, future: F) -> impl Future<Output = F::Output> {
        COMMIT_TASK.scope(self, future)
    }
}

struct Shield<'a>(&'a AtomicBool);

impl Drop for Shield<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy)]
pub enum Publication {
    /// A durable step, but not proof that the statement completed.
    Intermediate,
    /// The sole publication of a pipeline opted in by the top-level interpreter.
    PipelineCommit,
    /// The final publication of the statement, outside a processor task.
    Final,
}

pub async fn publish_table_meta(
    ctx: &dyn TableContext,
    catalog: &dyn Catalog,
    tenant: &Tenant,
    req: UpdateMultiTableMetaReq,
    publication: Publication,
) -> Result<UpdateMultiTableMetaResult> {
    publish_table_meta_with(ctx, catalog, tenant, req, publication, || {}).await
}

/// Shield catalog publication and synchronous success bookkeeping. Snapshot preparation,
/// OCC backoff, and post-commit maintenance remain interruptible. Requests buffered in an
/// explicit SQL transaction are not publications; its COMMIT is tracked separately.
///
/// In a mixed write, the session catalog applies temporary-table updates only after it
/// sees persistent success. A lost Meta reply can leave the persistent changes committed
/// and the temporary tables unchanged; the shield does not make the two updates atomic.
pub async fn publish_table_meta_with(
    ctx: &dyn TableContext,
    catalog: &dyn Catalog,
    tenant: &Tenant,
    req: UpdateMultiTableMetaReq,
    publication: Publication,
    on_success: impl FnOnce() + Send,
) -> Result<UpdateMultiTableMetaResult> {
    ctx.check_aborting()
        .with_context(|| "before publishing table metadata")?;
    let publish = !req.is_empty() && !ctx.txn_mgr().lock().is_active();
    let commit = catalog.retryable_update_multi_table_meta(tenant, req);
    if !publish {
        let result = commit.await?;
        if result.is_ok() {
            on_success();
        }
        return Ok(result);
    }

    track_commit(ctx.commit_tracker(), commit, publication, on_success).await
}

async fn track_commit(
    query: Option<Arc<CommitTracker>>,
    commit: impl Future<Output = Result<UpdateMultiTableMetaResult>>,
    publication: Publication,
    on_success: impl FnOnce(),
) -> Result<UpdateMultiTableMetaResult> {
    let task = COMMIT_TASK.try_with(Clone::clone).ok();
    let is_final = match publication {
        Publication::Final => true,
        Publication::Intermediate => false,
        Publication::PipelineCommit => task.as_ref().is_some_and(|task| task.is_final_pipeline),
    };
    let mut executor_permit = task.as_ref().map(|task| task.tracker.begin()).transpose()?;
    let mut query_permit = query.as_deref().map(CommitTracker::begin).transpose()?;
    let shield = task.as_ref().map(|task| {
        task.committing.store(true, Ordering::Relaxed);
        Shield(&task.committing)
    });

    // A panic or other unexpected drop after admission cannot certify non-commit.
    for permit in [&mut query_permit, &mut executor_permit]
        .into_iter()
        .flatten()
    {
        permit.outcome = Outcome::Unknown(None);
    }
    let result = commit.await.map_err(|error| {
        // MetaServiceError covers both preflight reads and the transaction RPC.
        // At this boundary we cannot use it as proof that nothing committed.
        if error.code() == ErrorCode::META_SERVICE_ERROR {
            ErrorCode::CommitOutcomeUnknown(format!(
                "Metadata commit outcome is unknown. Do not retry blindly: {}",
                error.message()
            ))
        } else {
            error
        }
    });
    let outcome = match &result {
        Ok(Ok(_)) => {
            for permit in [&mut query_permit, &mut executor_permit]
                .into_iter()
                .flatten()
            {
                permit.outcome = Outcome::IntermediateCommit;
            }
            on_success();
            if is_final {
                Outcome::FinalCommit
            } else {
                Outcome::IntermediateCommit
            }
        }
        Err(error) if error.code() == ErrorCode::COMMIT_OUTCOME_UNKNOWN => {
            Outcome::Unknown(Some(error.clone()))
        }
        _ => Outcome::NotCommitted,
    };
    for permit in [&mut query_permit, &mut executor_permit]
        .into_iter()
        .flatten()
    {
        permit.outcome = outcome.clone();
    }
    drop(shield);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_stop_before_publication_never_polls_commit() {
        let tracker = Arc::new(CommitTracker::default());
        tracker.stop(ErrorCode::QueryKilled("test KILL"));
        let error = track_commit(
            Some(tracker),
            async { panic!("stop must prevent the metadata update") },
            Publication::Final,
            || panic!("no successful metadata update"),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), ErrorCode::QUERY_KILLED);
    }

    #[tokio::test]
    async fn test_unknown_commit_without_query_interruption() {
        let tracker = Arc::new(CommitTracker::default());
        let error = track_commit(
            Some(tracker.clone()),
            async { Err(ErrorCode::MetaServiceError("metadata reply lost")) },
            Publication::Final,
            || panic!("no confirmed metadata update"),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), ErrorCode::COMMIT_OUTCOME_UNKNOWN);
        assert!(!error.is_abort());
        assert!(tracker.interruption().is_none());
    }

    #[tokio::test]
    async fn test_successful_final_commit_only_overrides_interruption() -> Result<()> {
        let tracker = Arc::new(CommitTracker::default());
        track_commit(
            Some(tracker.clone()),
            async {
                tracker.stop(ErrorCode::QueryKilled("test KILL"));
                Ok(Ok(Default::default()))
            },
            Publication::Final,
            || {},
        )
        .await?
        .expect("metadata update succeeded");
        assert!(tracker.interruption().unwrap().is_ok());
        let error = tracker
            .resolve(ErrorCode::Internal("real failure"))
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::INTERNAL);
        Ok(())
    }
}
