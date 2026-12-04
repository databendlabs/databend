# HttpQueryLifecycle

One HTTP query from `POST /v1/query` to `/final`: the worker that plans and runs it, page handlers (including a retried request whose original handler is still running), the client, and the close paths (`/final`, `/kill`, server timeout). It asks two questions:

- When the client reaches the reply that points to `/final`, does its session (in particular `txn_state`) match the server's, and is a transaction saved for the next statement exactly when the client was told `Active`?
- Can a query closed while it is still `Starting` take effect afterwards?

| | |
|---|---|
| Bound source | databend `017e552fc2ff3879349ac953cb12c517f85d4bce` (`main`) plus the fix in `execute_state.rs` and `http_query.rs` on branch `fix/http-query-lifecycle-queue-timeout`; client: bendsql `b81f5c4d9ef7532b4ed9830e871a35a76f147606` `core/src/client.rs` |
| Consistency review | 2026-12-04: model written against the bound source; `ForceSessionWhenStopped=false` and `BailIfStopped=false` reproduce the code before the fix |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-04: 11/11 checks; normal cases 2,962,740 distinct states in total |

## Modeled logic
- Worker: `execute_state.rs::ExecuteState::try_start_query`, `pull_and_send`, `Executor::stop`, `Executor::start_to_running`
- Reply: `http_query.rs::HttpQuery::get_response_page`, `get_response_session`, `execute_state.rs::Executor::save_active_txn`, `page_manager.rs::PageManager::get_a_page`
- Close: `http_query_manager.rs::HttpQueryManager::close_query`, `http_query.rs::HttpQuery::kill`
- Client retry and session handling: bendsql `APIClient::handle_page`, `handle_session`, `query_request_helper_with_replay`

## Safety properties
- `SessionHandoff`: after the reply that points to `/final`, the client's txn state equals the server's.
- `TxnHandoff`: after that reply, a transaction is saved for the next statement iff the client holds `Active`.
- `NoExecAfterStartingKill`: a query closed while `Starting` never takes effect.
- `NoStateUri`: a page reply never points to the `/state` URI (code fact).

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the counterexamples found on the code before the fix in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/http_query_lifecycle
```
