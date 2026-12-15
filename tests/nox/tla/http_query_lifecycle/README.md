# HttpQueryLifecycle

One HTTP query from `POST /v1/query` to `/final`: the worker that plans and runs it, page handlers (including a retried request whose original handler is still running), the client, and the close paths (`/final`, `/kill`, server timeout). It asks two questions:

- When the client reaches the reply that points to `/final`, does its session (in particular `txn_state`) match the server's, and is a transaction saved for the next statement exactly when the client was told `Active`?
- Can a query closed while it is still `Starting` take effect afterwards?

| | |
|---|---|
| Bound source | databend `6762e095340b25e0a961f15670d86581ff10fea2`; client: bendsql `b81f5c4d9ef7532b4ed9830e871a35a76f147606` `core/src/client.rs` |
| Consistency review | 2026-12-15: only replayable replies advance `replied`; `v4` reproduces the empty-poll regression in `f559ec2b68`;  `SessionPolicy=dedupe` and `BailIfStopped=false` reproduce the code before the fix, `stopped`, `v2` and `v3` the earlier versions of the fix |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-15: 20/20 checks (repository runner, TLC 1.7.4) |

## Modeled logic
- Worker: `execute_state.rs::ExecuteState::try_start_query`, `pull_and_send`, `Executor::stop`, `Executor::start_to_running`
- Reply: `http_query.rs::HttpQuery::get_response_page`, `get_response_session`, `execute_state.rs::SentSession::reply`, `Executor::save_active_txn`, `page_manager.rs::PageManager::get_a_page`
- Close: `http_query_manager.rs::HttpQueryManager::close_query`, `http_query.rs::HttpQuery::kill`
- Client retry and session handling: bendsql `APIClient::handle_page`, `handle_session`, `query_request_helper_with_replay`

## Safety properties
- `SessionHandoff`: after the reply that points to `/final`, the client's txn state equals the server's.
- `TxnHandoff`: after that reply, a transaction is saved for the next statement iff the client holds `Active`.
- `NoExecAfterStartingKill`: a query closed while `Starting` never takes effect.
- `NoStateUri`: a page reply never points to the `/state` URI (code fact).
- `NoUnchangedResend`: between two changes of the session, at most two replies the client reads carry an unchanged session it already holds, unless the request is a retry; after the first reply, none until another session is sent or a retry is answered. With no losses, a non-retry following a replayable reply must never resend an unchanged session. Resending on every poll or page, or repeating the POST's session on its first poll, would overwrite the session of a query the client ran meanwhile (#18162).

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the counterexamples found on the code before the fix in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/http_query_lifecycle
```
