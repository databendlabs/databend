# Meta DDL benchmark at 5 million active tables

This report records short, closed-loop measurements of `CREATE DATABASE` and
`CREATE TABLE` through the Meta APIs. The three Meta voters shared one host;
these results do not measure the capacity of three independent Meta hosts or
of SQL through Databend Query.

## Setup

- Databend release build `1.2.976`, base revision
  `5d82d23142db5966863ffa94fc251f789f5c2a10`, with the `ddl` workload in
  `databend-metabench` and the runners described in the benchmark README.
- Three voting Meta processes on one Linux VM (8 vCPUs, 16 GiB RAM). A
  separate Linux VM ran `databend-metabench` over private gRPC with 64 workers
  and a pool of 16 client handles.
- One tenant with 100,000 databases and 50 active tables per database. The
  synthetic tables were empty FUSE tables with `id UInt64` and `payload String`.
  No Query or object storage was involved.
- Every measured run started from an independent restore and verified the
  exact database and active table counts before and after the write window.
  The measured runs used `snapshot_logs_since_last = 1024`, except for the
  diagnostic explicitly marked below.

## Results with the default snapshot threshold

| Workload | Restore | Write window | Successful creates | Creates/s | P50 | P95 | P99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Dispersed table creation (T64) | Text import | 90.16 s | 28,425 tables | 315.3 | 166 ms | 483 ms | 750 ms |
| Dispersed table creation (T64) | Offline Raft copy | 90.03 s | 57,224 tables | 635.6 | 66 ms | 252 ms | 547 ms |
| Mixed (M64), databases | Offline Raft copy | 90.05 s | 2,373 databases | 26.4 | 54 ms | 239 ms | 569 ms |
| Mixed (M64), tables | Same M64 run | 90.05 s | 57,904 tables | 643.0 | 55 ms | 269 ms | 595 ms |
| Database creation only (D64) | Offline Raft copy | 2.67 s | 4,992 databases | 1,870.9 | 33 ms | 46 ms | 60 ms |

All runs had zero request errors and visible growth matched the number of
successful acknowledgments. Latency percentiles are histogram estimates for
successful requests. The two T64 rows have different starting Raft states due
to the restore method; they are not a range from repeated runs under identical
conditions.

M64 created one database followed by 20–30 tables per group. It averaged
669.4 successful DDL operations/s across both operations. It completed 2,309
groups; at the cutoff, 64 groups were incomplete and 839 planned table creates
had not been issued. Unissued requests are not request errors.

D64 reached the roughly 5% database growth cap after 2.67 seconds. Its rate is
a short-window observation, not a steady-state figure.

## Snapshot diagnostic

A fresh offline copy of the same seed ran the same dispersed T64 workload with
`snapshot_logs_since_last = 1000000`. It created 201,914 tables in 90.02 seconds
(2,243.0 tables/s, P99 47.3 ms) with zero errors and matching visible growth.
None of the three voters advanced its snapshot log index during this window.
In the offline-copy run at `1024`, the three voters reported an in-progress
snapshot at 18, 17, and 17 of 18 samples, respectively. These historical
samples were aligned using the client launch time, before the client finished
loading the targets, so the sample counts are approximate for the write window.

Throughput was 3.5× higher in the window without a new snapshot. This comparison
indicates a substantial snapshot cost in this setup. It does not establish
sustained throughput at the higher threshold or justify changing the production
threshold. A separate attempt was excluded because the test harness stopped the
cluster at the configured disk reserve before the post-run count could complete.

## Reproduction and remaining coverage

Follow the [benchmark README](../README.md#same-tenant-database-and-table-creation)
for seed creation, restoration, and invocation. The 5M seed was created through
normal Meta APIs. Its text export was about 6.7 GiB (SHA-256
`09a920aa6a6a1ee5dd761b12f2e8883a2bc111ab887fbffcde29b312e8497ca6`). The
runner writes `summary.json` with the exact counts, latency buckets and elapsed
time, plus the raw client logs. The serving script samples status and metrics
for each voter.

The 25K-table smoke test verified seed creation, export, restore, and visible
object counts. The 2.5M-table distribution, concurrency sweep, sustained runs,
hotspot behavior at scale, and SQL throughput were not measured for this report.
See the [test protocol](../meta-ddl-5m-test-plan.md) for those follow-up tests.
