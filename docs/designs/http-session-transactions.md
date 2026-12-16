# RFC: Session-scoped HTTP transactions

## Problem

On `/v1/query`, an active transaction is handed to the next statement through
`session.internal.last_query_ids[0]`. Restoring the transaction removes that
entry. The next successful statement saves the transaction under its own query
ID once session state has been generated. A client that has only the previous
response can no longer resume the transaction through that ID, even if the
transaction is still alive.

There is also a submission race: checking whether `X-DATABEND-QUERY-ID` exists
before session restore, but registering it after starting the worker, allows
overlapping POSTs to pass the same check. Reserve the query ID before session
restore and release or publish the reservation before waking retries. This is
independent of the transaction protocol; it does not extend replay beyond the
lifetime of a query record.

## Proposed protocol

- `X-DATABEND-CLIENT-CAPS: ...;session_txn_v1` opts in. `/v1/session/login`
  advertises support to an opting-in client. The client must confirm support
  and establish a stable session cookie or `X-DATABEND-SESSION` before `BEGIN`.
  A cookie or session header alone does not opt in. Worksheet sessions do not
  switch automatically.
- Keep transaction state on the coordinator, keyed by authenticated tenant,
  username and client session ID. Reuse the existing transaction ID as a
  generation marker, returned in the opaque session `internal` payload. The
  marker distinguishes successive transactions on the same connection; it is not
  an authentication credential and does not identify a statement.
- Keep `txn_state`, `need_sticky`, `last_node_id`, and existing sticky routing.
  The client must send the previous session envelope along with the capability.
  The server uses the generation marker to validate which transaction the request
  intends to use and its own state to decide whether that transaction can run.
  Missing or mismatched state must fail before SQL is executed. Never fall back
  to `last_query_ids` for an opted-in transaction. `last_query_ids` remains in
  the envelope for `LAST_QUERY_ID()`, `RESULT_SCAN`, and legacy clients.
- Legacy and session-based transactions run side by side. Do not migrate an
  open transaction between modes or write its manager into both stores. A
  capability acknowledgement from one node does not prove that another node
  supports the mode. Pin `BEGIN` to a coordinator that acknowledged support, or
  enable opt-in only after the serving pool is upgraded. If `BEGIN` returns
  `Active` without a generation marker, stop that connection rather than
  guessing which protocol to use. Verify old servers reject a new-path `Active`
  envelope instead of executing it as autocommit.

## Execution and retries

| Event | Expected behavior |
| --- | --- |
| Start a statement | Reuse a registered query for the same authenticated session and `query_id`; otherwise acquire an exclusive statement slot before SQL starts. |
| Another query ID arrives for the same busy session | Reject it without changing the running transaction or its timeout. |
| Statement finishes | Publish the state produced by that statement and release the slot when its worker has stopped touching the transaction. A request rejected before it acquires the slot cannot fail the current transaction. |
| Planning or execution fails, or execution is canceled | Keep the failed generation sticky long enough for `ROLLBACK`. Cancellation cannot release the slot while the worker can still mutate the transaction or publish a commit. |
| Pagination, `/final`, or a POST retry | May read that query's response but cannot publish the live transaction, advance its generation, or return another query's state. Completed query replay needs a query-local session snapshot, including after a lost first response. |
| `COMMIT` or `ROLLBACK` finishes | End the matching generation. A delayed request carrying its marker cannot affect a later transaction. |
| Transaction idles out, session logs out, or coordinator is lost | A later request for the old generation fails before SQL runs. Cleanup cannot revive a transaction or evict a newer generation. The idle deadline is driven by statement completion, not result polling or the temporary-table keepalive. |

The client must preserve both `X-DATABEND-QUERY-ID` and the original coordinator
when retrying a submitted statement. If there is no definitive `COMMIT` outcome,
report it as unknown rather than submitting another `COMMIT`.

Before enabling this mode, define how a retry is distinguished from a new
submission after the query result has been evicted. In particular, an `INSERT`
retried while its transaction is still active must not execute a second time.
One option is to keep accepted IDs for that transaction until it ends, with a
bounded memory budget that rejects additional statements before execution rather
than evicting their deduplication entries. A missing or older generation must
never authorize a new `COMMIT`. There is no durable statement deduplication,
commit recovery across node restarts, or new session settings protocol in scope.

## Rollout and verification

1. Reserve IDs before session restore and worker start. Cover a retry arriving
   while the first request owns the reservation and a reservation canceled
   before publication. Leave legacy transaction handoff unchanged.
2. Implement the opt-in transaction lifecycle for `/v1/query`. Explicitly reject
   `/v1/streaming_load` within an opted-in transaction until that endpoint can
   participate. Measure the cost of serializing submissions in an opted-in
   session and verify that no transaction timers accumulate after completion.
3. Test `BEGIN`, a write carrying empty or stale `last_query_ids`, and `COMMIT`;
   verify the persisted row count. Replay the write with the same query ID and
   check that it ran once. Cover old generation tokens, overlapping POSTs,
   canceled workers, late `/final`, logout, idle timeout, and wrong-node routing.
   Run existing legacy HTTP transaction tests and a mixed-version driver test.
4. Enable one client behind explicit opt-in. Log `session_id`, `txn_id`,
   `query_id`, node and transition for continuation failures and retry outcomes.
   Keep legacy clients unchanged until each driver has verified stable sessions,
   sticky routing and retry behavior with its released versions.
