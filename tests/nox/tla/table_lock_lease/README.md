# TableLockLease

Table lock v2 for one table: queries queue by `PutSequential` revision, the smallest live revision owns the lock, a waiter watches its predecessor and lists again when it is deleted, and a `LeaseKeeper` renews each revision until its holder is dropped. Meta TTL expiry is the environment. It asks two questions:

- Can two queries hold the lock on live rows at the same time?
- After a holder's lease renewal fails, is the holder stopped, as `LeaseKeeper` promises?

| | |
|---|---|
| Bound source | databend `017e552fc2ff3879349ac953cb12c517f85d4bce` (`main`) plus the fix in `locks/coordination_manager.rs`, `locks/lock_holder.rs` and `sessions/query_ctx.rs` on branch `fix/tla-lock-commit-vacuum-txn` |
| Consistency review | 2026-12-04: model written against the bound source; `KillOwner=false` reproduces the code before the fix |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-04: 9/9 checks; N=4 explores 3,336,369 distinct states |

## Modeled logic
- Acquire: `lock_holder.rs::LockHolder::start`, `LockHolder::acquire`; `lock_api2.rs::create_lock_revision_v2`, `list_lock_revisions_v2`, `extend_lock_revision_v2`
- Keeper: `lease_keeper.rs::LeaseKeeper::run`, `try_extend`, `finish_renew_failure`, `shutdown`, `try_delete`
- Release and kill: `coordination_manager.rs::CoordinationManager::try_table_lock`, `Drop for LockHolder`

## Safety properties
- `AtMostOneLiveHolder`: at most one query holds the lock on a live row.
- `NoCommitAfterLeaseLoss`: a holder never commits after its renewal failed and `on_renew_failed` ran.
- `NoOrphanKeeper`: a finished, failed or cancelled holder never leaves its keeper renewing.
- `ReleaseDeletes`: a released keeper has deleted its row.

A holder whose lease expired can still commit until its next renewal fails, while another query holds the lock (`witness_stale_holder_overlaps_new_holder`). TTL leases without a fencing token cannot rule this out; the commit is still checked by table-version OCC.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the counterexamples in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/table_lock_lease
```
