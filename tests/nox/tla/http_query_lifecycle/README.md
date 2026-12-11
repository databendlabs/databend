# HttpQueryLifecycle

One HTTP query from `POST /v1/query` to `/final`: the worker that plans and runs it, page handlers (including a retried request whose original handler is still running), the client, and the close paths (`/final`, `/kill`, server timeout). It asks whether a query closed while it is still `Starting` can take effect afterwards.

It also records a known issue: when the reply that announces a session change (for example `BEGIN`) is lost, the retried request gets no session, so the client's `txn_state` can differ from the server's at `/final` (`known_issue_retried_reply_session`). That fix is separate.

| | |
|---|---|
| Bound source | databend `4ea1dc0a4a6fbd6d90877baa4828cc3b3414fcc0` (`main`) plus the fix in `execute_state.rs` on branch `fix/http-start-kill-queue-timeout`; client: bendsql `b81f5c4d9ef7532b4ed9830e871a35a76f147606` `core/src/client.rs` |
| Consistency review | 2026-12-11: reduced from the model on #21317 to the code on `main`; `BailIfStopped=false` reproduces the code before the fix |
| Generated with | evot `tla-model` skill; checked with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-11: 8/8 checks (repository runner, TLC 1.7.4); normal cases 2,794,050 distinct states in total |

## Modeled logic
- Worker: `execute_state.rs::ExecuteState::try_start_query`, `pull_and_send`, `Executor::stop`, `Executor::start_to_running`
- Reply: `http_query.rs::HttpQuery::get_response_page`, `get_response_session`, `page_manager.rs::PageManager::get_a_page`
- Close: `http_query_manager.rs::HttpQueryManager::close_query`, `http_query.rs::HttpQuery::kill`
- Client retry and session handling: bendsql `APIClient::handle_page`, `handle_session`, `query_request_helper_with_replay`

## Safety properties
- `NoExecAfterStartingKill`: a query closed while `Starting` never takes effect.
- `NoStateUri`: a page reply never points to the `/state` URI (code fact).
- `SessionHandoff` (checked only by `known_issue_retried_reply_session`, which expects a violation): after the reply that points to `/final`, the client's txn state equals the server's.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the counterexamples found on the code before the fix in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/http_query_lifecycle
```
