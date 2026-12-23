# VacuumCommit

VACUUM (vacuum2) of one Fuse table against concurrent statement commits and explicit transactions. Writers stamp new objects with `segment_block_timestamp = snapshot_timestamp + Delta`; vacuum selects a GC root and deletes the segments older than the root that the root does not reference. It asks:

- Can the latest snapshot ever reference a segment that vacuum deleted?

| | |
|---|---|
| Bound source | databend `017e552fc2ff3879349ac953cb12c517f85d4bce` (`main`), branch `fix/tla-lock-commit-vacuum-txn` (no code change for vacuum) |
| Consistency review | 2026-12-04: model written against the bound source |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-04: 16/16 checks; normal cases 31,456,614 distinct states in total |

## Modeled logic
- Timestamps: `query_ctx/table.rs::get_table_meta_timestamps_impl`, `TableMetaTimestamps`, `TableSnapshot::try_new` (`SnapshotTimestampConflict`)
- Commits: `sink_commit.rs::CommitSink`; `retry/commit.rs::commit_with_backoff`, `try_rebuild_req` (`txn_begin_timestamp` check)
- Vacuum: `vacuum.rs::prepare_snapshot_gc_selection`, `retention_cutoff`, `select_gc_root`; `vacuum_table_v2.rs::do_vacuum2`

## Safety properties
- `LatestIntact`: every segment of the latest snapshot still exists.
- `MonotonicSnapshots`: snapshot timestamps strictly increase along the history.

The three mutation cases remove one check each (the statement timestamp check, the transaction timestamp check, and deleting only objects older than the GC root rather than the LVT); each one breaks `LatestIntact`.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the findings in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/vacuum_commit
```
