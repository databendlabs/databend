# HTTP query attempts

`X-DATABEND-QUERY-ATTEMPT` is an optional, single unsigned 32-bit decimal
integer. `0` is the first send, `1` the first retry, and so on. For
`POST /v1/query`, this header requires a stable, non-empty `X-DATABEND-QUERY-ID`:

- No attempt header: legacy behavior. A local hit may be recovered; a miss
  starts the query.
- `0`: start the query, or recover the existing submission on a local hit.
- `> 0`: recover the existing submission. On a miss, start the query only if it
  is replay safe (see below); otherwise do not run it.

The receiving Query process reserves the ID before restoring session state or
starting SQL, so concurrent sends of one ID start it at most once on that
process. A send that arrives while the first one is still being prepared gets
`1136` (below). Once the query is started, a send waits until the first
handler has read page zero, then recovers it. A marked recovery requires the
original authenticated tenant, user and client session. It returns page zero
with the session state, even if the lost response was the one that first
carried it.

If the submission is still being prepared or is no longer recoverable, or a
retry finds no submission and may not run it again, the server returns HTTP
`409`, `QuerySubmissionOutcomeUnknown` (`1136`, SQLSTATE `08007`). This does not mean SQL was not
executed. A client may back off and retry with a larger attempt: a submission
that was still being prepared is then recovered, and a refused one keeps
returning `1136` without running anything. Do not reset the attempt to `0` or
use a new ID to automatically execute SQL again. Reuse attempt `0` only when
every earlier send is known not to have dispatched.

## Replay safety

A retry that finds no retained submission cannot tell whether the original ran
on another node, before a restart, or not at all. It runs the statement again
only if running it twice is harmless. The check is made after planning and
answers no when in doubt. A statement is replay safe only if all of these hold:

- It is a query (`SELECT`, including `WITH` and set operations). `EXPLAIN`,
  DML, DDL, `COPY`, `CALL` and scripts are not.
- The session has no active transaction. A retry in an active transaction is
  refused before the stored transaction is touched, so the session can still
  continue it.
- It calls no UDF of any kind, and no async function such as `nextval` or
  `dict_get`.
- Its only table functions are row generators: `numbers`, `numbers_mt`,
  `numbers_local`, `generate_series` and `range`. Other table functions, such
  as `fuse_vacuum2` or `send_notification`, may have side effects and are
  refused even when a particular one is read only.

Tables, views, stages and system tables may be read. A replayed query may see
newer data than the original would have.

A refused retry is registered under its query ID like any other submission, so
later retries of the same ID return `1136` again without planning.

## Result requests

For query-state and result-page GETs the header is telemetry only. Missing or
invalid values do not change the response. A new poll or page request starts
its own count. Follow `next_uri` unchanged; callers may omit the header.

## Scope

Recovery is local to the Query process that receives the request. It neither
searches other nodes nor fences old attempts across nodes. It does not cover
management statements handled by Gateway itself. Enable automatic submission
retries only when the path preserves the header and all eligible backends
support this contract: an older backend may ignore the header and start SQL.
