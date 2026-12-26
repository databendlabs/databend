# Fuse table compatibility test

Tests write-then-read compatibility of fuse-table format across databend-query versions.

- **Backward compat**: old writer → current reader
- **Forward compat**: current writer → old reader

## Test matrix

All test cases are defined in `test_cases.yaml`. Each entry specifies:

| Field      | Description                                                        |
|------------|--------------------------------------------------------------------|
| `writer`   | Query version that writes data (`"current"` = latest build)       |
| `reader`   | Query version that reads data (`"current"` = latest build)        |
| `meta`     | Meta-service versions to run in order (upgrades on-disk meta data) |
| `suite`    | sqllogictest sub-directory under `compat-logictest/`               |

To add a test case, append an entry to `test_cases.yaml`.

## View CTE compatibility

The `view_cte` suite uses a 1.2.833 writer because its `ViewRewriter` stored CTE
references as `db.cte_name`, without namespace options. The current reader must
preserve those views' results (including same-named real tables, nested/scalar
queries, recursion and repeated references) while ordinary SQL and newly created
views resolve qualified names strictly as tables. The suite also checks that
recreating a view adopts the new rules. To retain CTE semantics, recreate from the
original unqualified SQL; historical `SHOW CREATE` text may already have had a
database added by the system.

## Segment zone map compatibility

`TableSnapshot` gained a `segment_zone_map` pointer (an optional field; the snapshot
is MessagePack-encoded by field name, so older readers skip it). Three suites
cover it:

- `segment_zone_map_backward` (old writer → current reader): the old writer's
  snapshot has no pointer and reads as such; zone maps are on by default, so the
  current reader's first recluster round builds one over a table the old writer
  created (every type with min/max statistics, NULLs), then prunes with it.
- `segment_zone_map_forward` / `segment_zone_map_rewrite` (shared-data group): the
  current query reclusters and builds a zone map; an older query reads and
  writes the table, skipping the unknown field, so its commits drop the pointer;
  the current query then reads without a zone map and rebuilds it with a
  recluster over segments written by both versions. The old-reader test must
  not use the new settings or the new `fuse_snapshot` column.

Recluster is the only statement that builds a zone map, so the writer and
reader steps that need one run `OPTIMIZE TABLE ... RECLUSTER` after two inserts
with overlapping cluster key ranges.

## TTL over a segment summary written before #21267

Before #21267, a segment that merged blocks from before and after `ADD COLUMN` took
the added column's statistics from the newer blocks only (#21244), and such summaries
are not repaired (#21305). In `ttl_legacy_summary_backward`, a 1.2.954 writer leaves
such a segment; under `TTL expires`, the current reader's COMPACT and RECLUSTER FINAL
must keep the row of the block the summary leaves out.

## Partial UPDATE dual-write compatibility

With `enable_partial_update_dual_write`, a partial UPDATE writes each changed
block whole under `_b/`, which a query that predates column groups reads, and
also writes the columns it set as a column group file under `_cg/`, which the
current query reads. `BlockMeta::column_groups` is a field the older query
skips. The shared-data group checks a rollback and a roll forward:

- `partial_update_dual_write_forward`: the current query writes dual-write
  blocks into two tables; the older query reads the values and pruning results
  of the partial UPDATE statements from the whole blocks.
- `partial_update_dual_write_rewrite`: the older query rewrites one block of one
  table, which drops `column_groups` from every block of its segment, and
  vacuums both tables, which leaves `_cg/` alone. The current query then reads
  the untouched table from its column group files, reads the rewritten table as
  legacy blocks, and runs another partial UPDATE.

VACUUM needs the enterprise license in `QUERY_DATABEND_ENTERPRISE_LICENSE`.

Without dual-write, a partial UPDATE leaves blocks whose legacy fields do not
describe their data, and their segment is written as segment version 5, which
the older query does not know. The shared-data group
`partial_update_split_blocks_forward` → `partial_update_split_blocks_rewrite`
checks that the older query fails to read, update, delete or vacuum such a
table, and that the current query then reads it intact.

## Usage

Run all cases (CI mode):

```shell
python3 tests/compat_fuse/test_compat_fuse.py --run-all
```

Dry run (print cases without executing):

```shell
python3 tests/compat_fuse/test_compat_fuse.py --run-all --dry-run
```

Run a single case with a pinned Meta upgrade chain (local debugging):

```shell
python3 tests/compat_fuse/test_compat_fuse.py \
    --writer-version 1.2.46 \
    --reader-version current \
    --meta-versions 1.2.527 1.2.677 1.2.890 \
    --logictest-path base
```

`1.2.890` is the first bundle whose Meta meets the current reader's protocol
floor. The CI matrix uses `current` for the last Meta step to test the upgrade
to the Meta binary built by the PR.

## Prerequisites

Current version binaries must reside in `./bins/current/bin/`:

- `databend-query`
- `databend-meta`
- `databend-sqllogictests`

This is handled by the CI setup action. Old version binaries are downloaded automatically.

## Test flow

For each case, the script runs three phases:

1. **Write** — start meta (first version) + query (writer version), run `fuse_compat_write.test`
2. **Meta upgrade** — cycle through all meta versions to upgrade on-disk data
3. **Read** — start meta (last version) + query (reader version), run `fuse_compat_read.test`

## Testing data

Each suite under `compat-logictest/` contains two sqllogictest files:

- `fuse_compat_write.test` — creates tables and writes data
- `fuse_compat_read.test` — reads and verifies the data
