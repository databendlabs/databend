# Same-tenant Meta DDL benchmark protocol

Measure how existing catalog size and write contention affect `CREATE DATABASE`
and `CREATE TABLE`. Use isolated clusters. A Meta API run isolates the metadata
path; a SQL run includes Query, authorization, and ownership metadata. Report
those results separately.

## Seed datasets

| Dataset | Databases | Active tables per database | Total active tables |
| --- | ---: | ---: | ---: |
| `smoke` | 1,000 | 25 | 25,000 |
| `pilot` | 4,000 | 25 | 100,000 |
| `business` | 100,000 | 20–30 (mean 25) | 2,500,000 |
| `capacity` | 100,000 | 50 | 5,000,000 |

Each dataset uses one tenant and empty synthetic FUSE tables. The 2.5M and 5M
seeds vary tables per database while holding the database count fixed. Count
visible active tables, not Raft logs, snapshot keys, or historical objects.
Use normal Meta create APIs to seed a writable cluster. The raw KV
`batch_create_tables` workload uses a separate ID allocation scheme that may
collide with subsequent ordinary creates.

Follow the [benchmark README](README.md#same-tenant-database-and-table-creation)
to fill, verify, snapshot, and export the seed. Start each measured point and
repeat from a fresh restore. Before starting writes, verify the object counts,
three-voter membership, a stable leader, and follower apply progress. Record
the binary revision, host and disk specs, network topology, and Raft config.

Three voters on one host share CPU, memory, and disk. Use three independent
Meta hosts plus a separate load generator for production-representative results.
Measure with the target deployment's snapshot and purge settings; label a run
with an elevated snapshot threshold as diagnostic. For SQL, configure Query
with real S3 and a dedicated test root. Do not use local filesystem storage.

## Workloads

| Mode | Workload | Report |
| --- | --- | --- |
| `database` | Create uniquely named empty databases in the seed tenant | Database creates/s and latency |
| `table` | Create uniquely named tables across disjoint shards of existing seed databases | Table creates/s and latency |
| `mixed` | Create a new database, then create 20–30 tables in it | Rates and latency by operation, plus complete groups and unissued table requests |
| `hot1`, `hot10` | Direct the same table creates to one or ten seed databases | Compare with `table` at the same concurrency to measure contention |

Run the first three modes on both large datasets and the hotspot comparison
on the 5M dataset. Do not drop objects within the write window. Count only
newly created objects as successes, and compare successful acknowledgments
with the exact visible growth after the run. Report differences separately
from errors; a timed-out write may still be visible.

## Sweep and sustained runs

1. Sweep concurrency (for example 1, 4, 16, 64, 128, and 256 workers) with a
   fixed client pool policy and a consistent warm-up. Record the actual pool
   size and load-host utilization. Repeat comparable points around the knee
   at least three times; report the median and spread.
2. Keep short-run growth bounded with both an operation cap and a time cap.
   `ddl-round.py` defaults to at most 5% attempted growth in either object
   count. Report the actual elapsed time and start/end counts, and label a
   run that reaches the operation cap early as a short-window result.
3. For sustained throughput, run longer at selected points (for example
   15–30 minutes) with a separately budgeted growth limit. Measure throughput
   and tail latency against the changing catalog size across snapshot and
   purge cycles. A fixed offered-rate test additionally requires a driver
   that records scheduled, issued, completed, and queued requests; the
   supplied runners are closed-loop.
4. Replay selected database, table and mixed points through Query and use
   exact before/after counts. Do not compare SQL and Meta rates without
   accounting for differences in setup, client routing, and privileges.

Keep the per-operation counts, errors, latency histograms, and aligned voter
status and metrics. Track snapshot and purge activity, follower lag, WAL and
disk utilization, and load-host saturation. Stop on loss of quorum, persistent
errors, rapidly growing lag, or a breach of the free disk reserve. Without a
latency or error budget, report the throughput curve and its knee rather than
a production pass/fail threshold.

See the [5M measurement report](reports/meta-ddl-5m-report.md) for completed
measurements and their limitations.
