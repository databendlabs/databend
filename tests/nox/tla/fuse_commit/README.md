# FuseCommit

`CommitSink` of one Fuse table under concurrent writers. Each writer reads a base snapshot, prepares an append, a compaction or a DELETE, and commits with a table-version CAS. On `TABLE_VERSION_MISMATCHED` it refreshes the table and regenerates its snapshot on the latest one: appends go in front of the latest segments, and a mutation applies only if the segments it removed or replaced are still in the latest snapshot. It asks:

- Is every committed change in the table exactly once, and nothing else?
- Does the statement's result (ok or error) match what Meta holds?

| | |
|---|---|
| Bound source | databend `017e552fc2ff3879349ac953cb12c517f85d4bce` (`main`), branch `fix/tla-lock-commit-vacuum-txn` (no code change for commits) |
| Consistency review | 2026-12-04: model written against the bound source |
| Generated with | evot `tla-model` skill; TLC SHA-256 `e20447644bfabd29d6bd0fc2c0eb1473fb301c1a0e4dfe1961938ce5a191edbf` (build `master__309e489`); also passes with the repository's pinned TLC 1.7.4 |
| Last TLC run | 2026-12-04: 9/9 checks; N=3 explores 13,145 distinct states |

## Modeled logic
- `sink_commit.rs::CommitSink`: `TryCommit`, `RefreshTable`, `GenerateSnapshot`, `is_error_recoverable`, `no_side_effects_in_meta_store`
- `append_generator.rs`, `mutation_generator.rs`, `conflict_resolve_context.rs::is_modified_segments_exists_in_latest`
- `commit.rs::FuseTable::update_table_meta`; `TableSnapshot::ensure_segments_unique`

## Safety properties
- `RowsMatchCommits`: the table's rows are the initial rows plus committed appends minus committed deletes.
- `NoDuplicateRows`: no row is in two segments of the latest snapshot.
- `ErrorMeansNotCommitted` and `OkMeansCommitted`: the reported result matches Meta.

## Open finding
With `LostReply` (Meta applies the commit, the reply is lost, and the meta client's retry of the same request fails the version check), the statement reports an error although its change is committed (`finding_lost_reply_reports_error_after_commit`). `candidate_fix_detect_own_commit` shows that looking for the own snapshot in the history after each mismatch closes it. This PR does not change the code; see `audit` fc-02 and fc-03.

Bounds and abstractions are in `model.json` `scope`, the action-to-code map in `source_map`, and the findings in `audit`.

## Run
```bash
cd tests/nox
nox -s tla -- tla/fuse_commit
```
