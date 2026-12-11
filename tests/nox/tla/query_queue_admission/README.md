# QueryQueueAdmission

A query waiting for admission in `QueueManager::acquire`: the optional workload group stages (local semaphore, mutex, meta semaphore), the warehouse local semaphore and the optional global statement queue (mutex, meta semaphore), with a clock, a concurrent `KILL`, and the abort-notify `select` around the stages. It asks whether the statement timeout bounds the whole queued wait without panicking, whether a `KILL` that removed the queued entry can be lost, and whether the queue map only lists queries that are actually queued.

| | |
|---|---|
| Bound source | databend `4ea1dc0a4a6fbd6d90877baa4828cc3b3414fcc0` (`main`) plus the fix in `src/query/service/src/sessions/queue_mgr.rs` on branch `fix/http-start-kill-queue-timeout` |
| Consistency review | 2026-12-04: model written against `017e552fc2`; 2026-12-11: rebased to `4ea1dc0a4a`, whose changes to `queue_mgr.rs` only map abort error codes, and whose KILL CONNECTION order is noted in `scope`; `DeadlineBudget=false` and `BoundedMutex=false` reproduce the code before the fix |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-11: 32/32 checks (repository runner, TLC 1.7.4); normal cases 15,732 distinct states in total |

## Modeled logic
- Stages and timeout budget: `src/query/service/src/sessions/queue_mgr.rs::QueueManager::acquire_inner`, `acquire_workload_queue`, `acquire_warehouse_queue`
- Queue entry registration: `AcquireQueueFuture::poll`, its `PinnedDrop`, `QueueManager::add_entity`, `remove_entity`, `remove`
- Abort: `QueueManager::acquire`; KILL: `interpreter_kill.rs`, `session_ctx.rs::force_kill_query_if_id`

## Safety properties
- `NoPanic`: queue bookkeeping never panics on Duration underflow.
- `WaitWithinTimeout`: a query never still waits for admission after `statement_queued_timeout_in_seconds`.
- `KillNotLost`: a session `KILL` that removed the queued entry (and so does not kill the context) is never followed by admission.
- `EntryOnlyWhileQueued`: the queue map holds the query only while it is suspended in a registered stage.
- `NoPermitAfterFailure`: a failed acquisition holds no permit.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the counterexamples found on the code before the fix in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/query_queue_admission
```
