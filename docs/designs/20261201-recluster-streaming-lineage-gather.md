# RFC: Streaming Lineage Gather for Recluster MergeBlocks

## Summary

A recluster `MergeBlocks` task merges hundreds or thousands of overlapping, individually ordered
blocks into a few ordered output blocks. The regular path reads and decodes every input, sorts all
rows, then writes the outputs; the lineage stream overlaps these phases.

It merges only the cluster keys into a row lineage and cuts it into outputs first. Then a
partitioner reads the other columns in windows, by the output that needs them first, and cuts the
bytes into whole pages. Worker processors decode the pages into a component shared by `Arc`,
gather each output once all its rows are decoded, and push it to their serializers. Reading,
decoding, gathering and serializing overlap, and the rows decoded are bounded by a window of
outputs in flight.

## Background

Measured on `otel_traces.itai_spans_full` (4.66M blocks, ~11.3 KB per row, mostly one `VARIANT`
column), two nodes, ~34.6 GiB per task:

| Phase of one round | Time |
|---|---|
| Read and decode all inputs until the first output block | 60–80 s |
| Serialize ~17–21 output blocks (virtual columns, inverted index, zstd) | ~50 s |
| Commit | ~10 s |

Inputs are 440–1540 blocks of 22–80 MiB, and every input overlaps every other one.

## Goals and non-goals

- Overlap IO, decode, gather and serialize inside one task, with the same global order (depth 1).
- Bound decoded rows by a window of outputs, not by the task size.
- Run CPU work on executor threads; never block one on IO. Any worker takes any work.
- Not in scope: inverted index merge and virtual column reuse (each output builds its own),
  parallel encoding inside one output block, task selection, spill.

## Pipeline

```text
 LineagePartitioner (source) ─┐
 LineageWorker 0 (source) ────┤
 ...                          ├─ resize(N) ─▶ TransformSerializeBlock 0..N-1 ─▶ aggregator ─▶ commit
 LineageWorker N-1 (source) ──┘
          │  ▲          │  ▲
          ▼  │          ▼  │
     Arc<LineageStream>: work queues, decoded slots, readiness, window, fetched bytes, wakeups
```

The shared component is created when the pipeline is built and handed to every processor; no data
passes between them through ports. The partitioner never pushes a block, it only finishes its
port at the end. Every processor starts only once the pipeline pulls it, so a node batch that runs
its tasks in turn does not start the later ones early.

| Component | Responsibility |
|---|---|
| `LineagePartitioner` | All IO: the key chunks, then the windows of the other columns. Cuts the bytes that arrived into whole pages and hands them to decodes. |
| `LineageStream` | Work queues, decoded slots per `(run, field)`, readiness counters per output, the window `[lo, hi)`, the fetched bytes, wakeups. Its methods do the bookkeeping after a decode or a gather, under one lock held briefly. |
| `LineageWorker` | Takes any work: decode the keys of a run, decode pages of a field, or gather an output and push it to its port. The worker that commits the last keys merges them and plans the outputs. |

## Collaboration flow

```text
 Partitioner                      LineageStream                        Workers
 ───────────                      ─────────────                        ───────
 read key chunks of every run
 push KeyWork ──────────────────▶ key queue ───────────────────────▶ decode keys, eval key exprs
                                  commit_key ◀──────────────────────  (last run: merge keys,
                                  plan: lineage, outputs, bounds ◀───   cut outputs, open window)
 woken: planned ◀───────────────
 read windows (by output, below
   read_pos, within budget)
 cut whole pages, push decodes ──▶ decode heap (by output) ────────▶ decode pages (no lock)
                                  commit_decoded ◀──────────────────
                                    order by seq, advance rows
                                    ready_rows[run] = min over fields
                                    outputs covered: pending -= 1
                                    pending == 0 → gather queue
 woken: bytes freed ◀───────────    release fetched bytes
                                  gather queue (first) ─────────────▶ gather output j (no lock)
                                  commit_gathered ◀─────────────────  then push j to own port
                                    lo past done outputs
                                    free slots below bounds[lo]
                                    hi = lo + W, read_pos rises
 woken: read_pos raised ◀───────
```

## Key phase

1. The key fields are the table fields the cluster key expressions read. The partitioner reads
   their chunks in every input block, adjacent chunks of one file in one request.
2. A worker decodes the key fields of a run whole, builds a block of the table fields with the
   other fields constant, and evaluates the key expressions on it. The decoded key fields stay as
   the slots of the run, so they are not read again.
3. The worker that commits the last run merges the keys with `LineageMerge`, which also checks
   that every run is ordered, and cuts the lineage with `plan_output_ranges`. Row bytes come from
   the stored bytes of the run times the task's ratio of bytes in memory to bytes stored.
4. `bounds[run][j]` is the first row of the run in output `j`; output `j` takes rows
   `bounds[run][j]..bounds[run][j + 1]` of every run. The readiness counter of an output starts
   at the number of runs it takes rows of.

## IO

- **Units.** Chunks of at most 1 MiB that are adjacent in one file form one unit of at most
  8 MiB, read in one request. A larger chunk is its own unit, read in windows.
- **Windows.** A window starts at the bytes read so far and ends at the estimated end of the
  output it serves first, clamped to 1–8 MiB. So the first outputs need few bytes of every run
  before they are ready, and later windows are as large as the rows of an output allow. Several
  windows of a chunk are in flight at once.
- **Estimates.** The rows before a byte of a chunk are those of the pages cut, while their headers
  tell them, plus the rest in proportion to the bytes; without cut pages, all in proportion.
- **Order and bounds.** Windows are read by the output they serve first, then by run. A window
  waits while it starts past `read_pos[run] = bounds[run][hi]`. Reads in flight stay within
  `max_io_requests`. No window is read while the bytes of the decodes queued or running exceed
  `max(256 MiB, max_io_requests × 8 MiB)`. Bytes that cannot be decoded yet, of a page that has
  not all arrived or of pages kept for a larger decode, do not count: more reads free them.
- **Idle.** When nothing is read, queued or decoding while outputs wait, the estimates fell short:
  the partitioner hands the lagging fields the pages they hold back, or reads their next window
  past the estimate. If neither is possible it fails the task as stalled.

## Pages and decodes

- The partitioner walks page headers over the bytes of a chunk that arrived without a gap,
  cutting a page once all of it arrived (`cut_page` in `page_header.rs`). A header or a page split
  by a window waits for the next one; windows may arrive in any order.
- A decode holds whole pages of one field of one run, from a row boundary on, with the dictionary
  page of each leaf if it has one. It decodes on its own with the regular Parquet reader, and is
  committed by its sequence number: no decode needs the row offset of another.
- A decode holds at least 4 MiB of decoded pages, and at least 4 times the dictionary it decodes
  again, which bounds the cost of decoding a dictionary in every decode.

| Field | Decodes split |
|---|---|
| One leaf: scalars, strings, `VARIANT`, `ARRAY` of a scalar | At any page. |
| Several leaves whose page headers tell their rows (no array or map inside, or V2 pages) | At rows where a page starts in every leaf. |
| Several leaves with pages that do not tell their rows (`MAP` with V1 pages) | Not: one decode once every leaf is read. |

## Page alignment

A decode starting at a page is correct only if the page starts at a row. Writers of fuse blocks in
the repository history:

| Period | Writer | Pages |
|---|---|---|
| Until 2024-04-07 (optional from 2024-01-30) | arrow2 / parquet2, in-repo since 2023-11-08 (#13624) | V2; `array_to_pages` cuts by top-level rows |
| From 2024-01-30 (#14268), only one from 2024-04-07 (#15158) | parquet-rs (47.0.0 then, fork `221c744` now) | V1, V2 with dictionaries; records never split since arrow-rs #4327 (2023-06) |

The arrow2 fork used before 2023-11 is not verified, and blocks may come from elsewhere, so the
writers are not relied on:

- A decode whose page headers tell the rows checks it decoded exactly those rows.
- A decode of an array or a map that starts inside a row fails in the Parquet reader itself:
  `ListArrayReader` rejects a batch whose first repetition level is not 0. Every field also checks
  that its decodes add up to the rows of the run.
- A violation fails the task with an error naming the block, before anything is committed.

## Shared component

| State | Updated by |
|---|---|
| Key queue, decode heap ordered by `(output, run, field, seq)`, gather queue | partitioner (push), `next_work` (pop) |
| Slots per `(run, field)`: decoded columns with their first row, decodes waiting for an earlier sequence number, the rows decoded without a gap | `commit_key`, `commit_decoded`, `commit_gathered` (frees) |
| `ready_rows[run]`: the rows decoded in every field; readiness counter per output | `commit_decoded` |
| Window `[lo, hi)`, output states | `build_plan`, `commit_gathered` |
| Bytes read and not decoded | partitioner (add), `commit_decoded` (release) |

- `next_work` pops a gather first, so that outputs finish and free their rows sooner, then keys,
  then the decode of the earliest output. A decode's output is the one its first row goes to, so
  a lagging field of a run is decoded before a leading one and the fields of a run advance
  together.
- `commit_decoded` orders the decode by sequence number, advances the rows of the field, and when
  `ready_rows[run]` rises from `a` to `b`, counts down every output `j` with
  `a < bounds[run][j + 1] <= b`. An output in the window with no run left is queued for a gather.
- A field the block does not store holds one slot with its default value; a field that every run
  of an output defaults is a constant column of the output.

## Gather and window

- A gather copies the rows of output `j` in lineage order with `take_column_indices`, field by
  field, from the slots of its runs: rows of a run come in order, so a cursor per run walks its
  slots. Every row is copied once. Then the key expressions add the extra key columns, which the
  serializer reads and removes.
- The gathered block owns its rows, so `commit_gathered` runs before the block is pushed: `lo`
  moves past the outputs done, slots ending before `bounds[run][lo]` are freed, and
  `hi = lo + W` lets the partitioner read further. Outputs finish in any order; a slot is freed
  only once every output before `lo` is done.
- `W` is the number of workers plus one, so the serializers stay busy while an output gathers.

## Workers and backpressure

```text
Async  next_work()                       (waits without a thread, wakes on new work)
Sync   Key → commit_key (last: plan) | Decode → commit_decoded | Gather → commit_gathered
event  push the gathered block; take new work only while the port can take a block
```

```text
serializers slow
  → a worker holding a block it cannot push takes no work; the others go on
  → once every worker holds one, nothing is gathered or decoded; lo stops, the window fills
  → read_pos stops rising, and the bytes read reach the budget; the partitioner reads nothing
  → the task waits at bounded memory until the serializers drain
```

## Index merge

Rebuilding an inverted index tokenizes every row of an output block on the thread that
serializes it. A task whose source blocks all carry the index merges it instead
(`enable_recluster_inverted_index_merge`), in a branch next to the one that writes the blocks:

```text
data:  stream ─► SerializeBlock(N) ─────────────────────────────────────────────────┐
          └─ lineage, when the keys are merged ─┐                                    ├─► Join
index: SourceOpen(W) ─► Partitioner ─┬► Slice(W) ───┬► SliceScatter ─► Writer(W) ───┘
                                     └► Prepare(W) ─┘
```

- **SourceOpen** opens the sources of every index side by side from the start of the task: the
  tail of each bundle is fetched asynchronously, then parsed and its term costs scanned on an
  executor thread.
- **Partitioner** collects the opened sources, cuts the term space into partitions, and waits
  for the lineage. The stream publishes it when the key merge ends, before the first output is
  read, so the merge runs while the outputs are read and written.
- **Prepare** merges, next to the partition readers, what an output needs from the sources and
  the lineage alone: the fast fields, which are stored by row. Each source is given the rows
  that stay alive in the output, so dictionary terms and columns no row of the output uses are
  dropped and the result equals indexing the output's rows. It has ports of its own: the work
  is long and unordered, and a partition queued behind it would hold back the partitions after.
- **Slice**, **SliceScatter** and **Writer** read the partitions in parallel and replay them in
  order into one writer per output. A writer finishes its index without the block's metadata.
- **Join** takes the written blocks and the merged indexes, checks that the blocks are the
  outputs of the lineage, and records the indexes in the block metadata.

The branches share the row mapping only. Sources are numbered by the parts of the task, which
also count blocks without rows, so a run carries its part. The serializers skip the merged
indexes: the stream attaches the merged names and the rows of the output to every block. A task
with a source that lacks the index rebuilds that index as before.

## Memory

| Data | Bound |
|---|---|
| Bytes waiting for a decode | The budget, plus the reads in flight |
| Bytes of pages not all arrived, or kept for a larger decode | Per chunk, a window and a decode; a field decoded whole, its chunks |
| Decoded slots | Rows from `bounds[run][lo]` to about `bounds[run][hi]` of every field, plus a window and a decode of overshoot per chunk; key fields, and fields decoded whole, for the whole run |
| Gathered blocks | One per worker waiting on its port |

The node-side admission check keeps comparing the task bytes with 30% of free memory, which is
conservative for this path.

## Errors and abort

- A waiting processor checks the abort checker every 100 ms.
- The first error stops the stream: every processor waiting or asking for work returns an error
  too, so outputs gathered so far never pass for the whole task, and the query fails before any
  commit. Reads in flight are aborted when the partitioner is dropped.
- Before the task ends, the partitioner checks that the outputs gathered hold exactly the rows of
  the inputs.

## Configuration and selection

- `enable_recluster_lineage_gather = 1` selects this path, default 0.
- It applies to `MergeBlocks` tasks with linear keys of a Parquet table without multiway merge,
  vector or Hilbert clustering, materialized views, change tracking, `AggregateState` columns or
  virtual computed columns, whose key expressions only add columns.

## Observability

| Event | When | What it tells |
|---|---|---|
| `recluster.lineage_planned` | After the key merge | Runs, rows, outputs, window, key phase time. |
| `recluster.lineage_stream_started` | Before the first window | Key fields, read units and how many are windowed, bytes to read, the read limit and the decode budget. |
| `recluster.lineage_stream_progress` | Every 10 s | Outputs by state; the earliest output not ready, the runs it waits for and, for the fields they lag on, how the field is split, the bytes read and the pages held; reads done, in flight, parked, held by the budget; bytes that arrived and are not cut, pages held, decodes queued, running and out of order; workers waiting and workers holding a block; times so far. |
| `recluster.lineage_output_gathered` | Per output | Rows, bytes, when it was ready, when it was gathered, the gather time. |
| `recluster.lineage_stream_finished` | Per task | Totals of the above, and the fields with the most decode time. |

Reading the progress event: workers waiting with few reads in flight points at the partitioner
(`budget_holds`, `reads_parked`, `idle_rounds`); many reads in flight and no decode queued points
at storage; `pages_held` growing on a blocked field points at decodes that cannot split;
`workers_holding_block` points at the serializers.

The index merge logs `recluster.index_merge_finished` per task: when the sources were opened
and when the lineage arrived, the prefetch and open time, the partitions and their read time,
the slice bytes in flight at their peak, and the write and finish time of the outputs. Every
output logs the time of its fieldnorms, postings, fast fields, stores and bundle, whether its
fast fields were merged ahead, and their columns and bytes. Every merger logs where the partition
reads spent their time (opening the term ranges, reading postings, ordering the docs, merging the
term streams) and the fetches and resident bytes of its source streams.

## Tests

- `page_header.rs`: `cut_page` on every prefix of V1 and V2 chunks in pieces.
- `partitioner.rs`: cutting a chunk whose windows arrive last first, with and without a
  dictionary, V1 and V2; rows unknown for a repeated V1 leaf; a truncated chunk; aligned splits.
- `worker.rs`: gathering across slots and defaults, rows outside the slots of a run.
- `plan.rs`: the key merge, the output cut, and the output bounds.
- sqllogictest `09_0056`: fully overlapping inputs of wide rows in 97-row pages with `VARIANT`,
  `ARRAY`, `MAP`, `TUPLE`, `NULL`s and dictionary encoded strings, two workers for four outputs;
  schema evolution defaults, a computed cluster key, change tracking falling back. A text and a JSON
  inverted index merged from interleaved sources, and a source without the index.

## Limitations

- Key fields, and fields of several leaves whose pages do not tell their rows, stay decoded for
  the whole run.
- Every decode decodes its dictionary again; a cache of decoded dictionaries can replace it if the
  logged bytes show it matters.
- A table with a page that does not start at a row fails the task; decoding such a chunk in order
  can replace the error.
