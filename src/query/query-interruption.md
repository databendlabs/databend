# Query interruption and table write errors

Databend reserves `1150–1169` for reasons that stop a query from outside its execution logic. Internal execution and transport failures do not have codes allocated in this range. `AbortedSession` (1042) retains its number. `AbortedQuery` (1043) remains a legacy fallback for interrupted work without a specific cause.

## Client compatibility

The HTTP error object keeps its existing shape: `error.code`, `error.message`, and optional `error.detail`. These are individual error codes; clients should not infer retryability from the range.

| Databend error | Code |
| --- | ---: |
| `AbortedSession` | 1042 |
| `AbortedQuery` (fallback) | 1043 |
| `QueryKilled` (`KILL QUERY`) | 1150 |
| `QueryCanceledByClient` (HTTP `/kill`) | 1151 |
| `QueryTimeout` (pipeline execution deadline) | 1152 |
| `QueryResultTimeout` (HTTP result deadline) | 1153 |
| `QueryKilledForMemory` | 1154 |
| `ServerShutdown` | 1155 |

The specific stop reasons, including memory contention and shutdown, are logged as aborts in `query_log`. Exceeding the query's own memory limit is an execution error, not an external stop. HTTP `/kill` still returns an acknowledgement, not a query error object.

MySQL uses `1317/70100` for `KILL QUERY`, `1152/08S01` for `AbortedSession`, and `1053/08S01` for `ServerShutdown`. Other interruption errors use `1105/HY000`, with the Databend error code in the message. In particular, the pinned `opensrv-mysql` does not expose `3024` for the execution time limit. A query-only stop does not require reconnecting.

Flight receiver EOF and transport-error classification are tracked separately in [#21297](https://github.com/databendlabs/databend/pull/21297).

## Table write and commit code migration

Clients that match numerical codes should use the mapping for the server version: `4022` previously meant `SnapshotTimestampConflict` and now means `CommitTableMetaError`. This changes the error codes, not the Meta API or write behavior.

| Group | Databend error | Previous code | Current code |
| --- | --- | ---: | ---: |
| Metadata publication | `CommitTableMetaError` | 2322 | 4022 |
| Write conflict | `OCCRetryFailure` | 2011 | 4024 |
| Write conflict | `TableVersionMismatched` | 2009 | 4025 |
| Write conflict | `StreamVersionMismatched` | 2734 | 4026 |
| Write conflict | `UnresolvableConflict` | 4001 | 4027 |
| Write conflict | `SnapshotTimestampConflict` | 4022 | 4028 |
