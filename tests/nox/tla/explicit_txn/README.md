# ExplicitTxn

One session running `BEGIN`, writes, `COMMIT`, `ROLLBACK` and DDL against one table while another session commits to it. `TxnManager` moves between `AutoCommit`, `Active` and `Fail`; writes in a transaction are buffered and published by `COMMIT` through `commit_with_backoff`. It asks:

- Does a transaction publish all of its writes or none, and only at `COMMIT`?
- Does `COMMIT` always return the session to `AutoCommit`, and does its result match Meta?

| | |
|---|---|
| Bound source | databend `017e552fc2ff3879349ac953cb12c517f85d4bce` (`main`), branch `fix/tla-lock-commit-vacuum-txn` (no code change for transactions) |
| Consistency review | 2026-12-04: model written against the bound source |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-04: 8/8 checks |

## Modeled logic
- `transaction.rs::TxnManager` (`begin`, `set_fail`, `set_auto_commit`, `clear`)
- `interpreter.rs::auto_commit_if_not_allowed_in_transaction`; `interpreter_txn_commit.rs::commit_transaction`; `interpreter_txn_begin.rs`, `interpreter_txn_abort.rs`
- `retry/commit.rs::commit_with_backoff`, `try_rebuild_req`; `retry/diff.rs::SegmentsDiff::apply`

## Safety properties
- `Atomic`: a transaction's rows are all in the table or none are.
- `NoPublishWhileOpen`: an open transaction's buffer is not published.
- `CommitClears`: after `COMMIT` the session is in `AutoCommit` with an empty buffer.
- `ErrorMeansNotCommitted`: a `COMMIT` that reports an error was not applied.

## Findings
- With `LostReply`, `COMMIT` can report an error after Meta applied it, the same cause as in `tla/fuse_commit` (`audit` et-02). Not fixed in this PR.
- A DDL in a failed transaction ends the transaction and runs (`observation_ddl_ends_failed_txn`). This follows Databend's rule that DDL ends the current transaction, so it is recorded, not changed.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the findings in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/explicit_txn
```
