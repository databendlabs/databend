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
carried it; so does the first handler, so either response lets the client
continue the session. A recovered response is encoded with the Arrow
negotiation of the original submission, even if it failed to start; a JSON
submission cannot be recovered as Arrow.

If the submission is still being prepared or is no longer recoverable, or a
retry finds no submission and may not run it again, the server returns HTTP
`409`, `QuerySubmissionOutcomeUnknown` (`1136`, SQLSTATE `08007`). This does not mean SQL was not
executed. A client may back off and retry with a larger attempt: a submission
that was still being prepared is then recovered, and a refused one is checked
again, so it still runs only if it is replay safe. Do not reset the attempt to `0` or
use a new ID to automatically execute SQL again. Reuse attempt `0` only when
every earlier send is known not to have dispatched.

## Replay safety

A retry that finds no retained submission cannot tell whether the original ran
on another node, before a restart, or not at all. It runs the statement again
only if running it twice is harmless. The handler decides before it starts the
query and answers no when in doubt, so a refused retry gets `1136` as the
response to its POST, whatever its `wait_time_secs`. A failure to restore the
session or to resolve a name it reads is answered with `1136` too: it says
nothing about the original. A retry whose sticky node has left the cluster
also gets `1136`, where a first send gets `SessionNodeLost`. The server first
validates the attempt and query ID as it would on a live node.

If a retry fails to parse, the normal start path reports the parse error
rather than hiding an actionable syntax error behind `1136`. This assumes
that the parser version and effective parsing settings (`sql_dialect`,
`max_set_operator_count`) are unchanged between attempts. During a rolling
upgrade or after a change to global or user settings, the retry may report
a parse error even though the original statement ran.

Refusing must leave the session as it was. A retry in an active transaction is
refused before the stored transaction is touched, and a worksheet retry whose
session carries no internal state is refused before restoring it would drop
the session's temporary tables.

The response names the reason only if it is in the statement the client sent.
A reason found in the catalog or in a stored view definition is only logged,
since privileges are not checked yet, and a log never quotes SQL text.

The decision is made from the syntax, not the bound plan, because binding can
run SQL: a subquery in a table function argument or a time travel point, the
values of `PIVOT`, and a materialized CTE are evaluated while binding. A
statement is replay safe only if all of these hold:

- It is a query (`SELECT`, including `WITH` and set operations). `EXPLAIN`,
  DML, DDL, `COPY`, `CALL` and scripts are not.
- The session has no active transaction.
- It has no hints: `SET_VAR` can change how names resolve when the planner
  applies it before binding.
- It has no table function (a UDTF may take the name of a row generator such
  as `numbers`), no stage or URI source, no time travel or `CHANGES` clause, no
  table `WITH` options (`consume` advances a stream), no `PIVOT` or `UNPIVOT`,
  and no materialized CTE.
- Every function it calls is built in, which a UDF cannot shadow, and none is
  an async function such as `nextval`, `dict_get`, `read_file` or `sleep`.
- Every name it reads is a CTE, or a table of the default catalog that is a
  Fuse table, a system table, or a view whose definition is replay safe by
  these rules, checked in the view's own namespace. Streams, materialized
  views, tables with a masking or row access policy, and other engines are
  refused. A name that may denote both a CTE and a table is refused; as in the
  binder, a qualified name in ordinary SQL denotes a table.

The handler resolves these names through the query's context, which keeps the
table object it returns for the rest of the query. Binding then reads the same
objects even if a name is redefined meanwhile. Two checks guard against a
mismatch between this resolution and the binder's: planning a replayed
statement may not run SQL of its own, and its bound plan is checked to read
only such tables and call no UDF or async function. Either refuses with `1136`
from the running query.

A replayed query may see newer data than the original would have.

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
