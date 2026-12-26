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

use std::future::pending;
use std::time::Duration;

use databend_common_exception::ErrorCode;

use super::*;
use crate::test_kits::TestFixture;

fn target(table: &str, table_id: u64) -> TableHookTarget {
    TableHookTarget {
        catalog: "default".into(),
        database: "default".into(),
        table: table.into(),
        table_id,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_coalesced_refresh_unions_segments_without_retaining_writer() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let request = async |segment: &str| {
        let segments = HashSet::from([(segment.to_string(), 4)]);
        let mut tasks = MaintenanceTask::from_write(&ctx, target("t", 1), None, segments).await?;
        Ok::<_, ErrorCode>(tasks.remove(0))
    };
    let mut refresh = request("first").await?;
    let later = request("later").await?;
    let duplicate = request("first").await?;
    let writer = Arc::downgrade(&ctx);
    drop(ctx);
    assert!(writer.upgrade().is_none());

    refresh
        .runtime
        .apply_outcome(Err(ErrorCode::Internal("index build failed")));
    let retry_at = refresh.ready_at();
    refresh.merge(later);
    refresh.merge(duplicate);
    assert_eq!(refresh.ready_at(), retry_at);
    assert_eq!(refresh.refresh_segments(), 2);
    let TaskData::Refresh(segments) = &refresh.data else {
        unreachable!()
    };
    assert_eq!(
        segments,
        &HashSet::from([("first".to_string(), 4), ("later".to_string(), 4)])
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_refresh_keeps_large_writes_and_overlapping_notifications() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let hints = |range: std::ops::Range<usize>| range.map(|i| (i.to_string(), 4)).collect();
    let mut tasks = MaintenanceTask::from_write(&ctx, target("t", 1), None, hints(0..2048)).await?;
    assert_eq!(tasks.len(), 1);
    let mut task = tasks.remove(0);
    assert_eq!(task.refresh_segments(), 2048);
    let mut later =
        MaintenanceTask::from_write(&ctx, target("t", 1), None, hints(1024..3072)).await?;
    task.merge(later.remove(0));
    let TaskData::Refresh(segments) = task.data else {
        unreachable!()
    };
    assert_eq!(segments, hints(0..3072));
    Ok(())
}

#[tokio::test]
async fn test_warehouse_idle_probe_does_not_share_timeout_after_waiting() {
    let probes = WarehouseIdleProbes::default();
    let cancellation = CancellationToken::new();
    let expires = Instant::now() + MAX_TASK_BLOCKED;
    let slot = Arc::new(WarehouseProbe::default());
    let guard = slot.lock().await;
    probes.0.lock().insert("a".into(), slot.clone());

    // The previous probe leaves no sample. The waiter takes over with less time.
    let (timed_out, ()) = tokio::join!(
        biased;
        probes.check_with("a", expires, &cancellation, pending()),
        async { drop(guard) },
    );
    assert_eq!(timed_out, None);
    assert!(
        probes
            .check_with("a", expires, &cancellation, async { true })
            .await
            .is_some()
    );
}

#[test]
fn test_only_real_progress_resets_the_attempt_budget() {
    let mut runtime = TaskRuntime::new(Instant::now());
    runtime.failures = MAX_TASK_FAILURES - 1;
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::ScanProgress)),
        TaskDecision::Continue
    );
    assert_eq!(
        runtime.apply_outcome(Err(ErrorCode::Internal("unrepairable range"))),
        TaskDecision::Exhausted("retry_exhausted")
    );
    runtime.blocked_since = Some(Instant::now() - MAX_TASK_BLOCKED);
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::ScanProgress)),
        TaskDecision::Exhausted("no_progress")
    );
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::Progress(Duration::ZERO))),
        TaskDecision::Continue
    );
    assert_eq!(runtime.failures, 0);
    assert!(runtime.blocked_since.is_none());
    assert_eq!(
        runtime.apply_outcome(resource_outcome(Err(ErrorCode::NoResourcesAvailable(
            "peer busy"
        )))),
        TaskDecision::Continue
    );
    assert_eq!(runtime.failures, 0);
    // A full node wakes the task on release; the retry time is only a fallback.
    let before = Instant::now();
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::LocalBusy)),
        TaskDecision::Continue
    );
    assert!(runtime.ready_at >= before + LOCAL_CAPACITY_RECHECK);
    assert_eq!(runtime.failures, 0);
}
