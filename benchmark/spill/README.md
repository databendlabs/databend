# Spill benchmark

Measures how one blocking operator behaves while its input grows from fitting in memory to several
times the query memory. The memory limit stays fixed (16 GiB by default) and the input size changes, as in
[Robust External Hash Aggregation](https://hannes.muehleisen.org/publications/icde2024-out-of-core-kuiper-boncz-muehleisen.pdf)
and [Saving Private Hash Join](https://www.vldb.org/pvldb/vol18/p2748-kuiper.pdf).

It needs a running `databend-query` and Python 3, nothing else.

## Run

```bash
# Once: creates the tables, or adds the rows still missing. Not part of the measured time.
python3 benchmark/spill/spill_bench.py prepare

# Fast: one scenario per operator, input of 0.5, 1 and 2 times the query memory.
python3 benchmark/spill/spill_bench.py run

# Full: every scenario of one operator. Needs `prepare` with the same options.
python3 benchmark/spill/spill_bench.py run --suite full --operator join

# One scenario, own sizes, with a setting changed.
python3 benchmark/spill/spill_bench.py run --suite full --operator sort --scenario narrow \
    --levels 1,2 --set enable_sort_spill_prefetch=0
```

`list` prints all scenarios. `--output results.jsonl --label <name>` keeps the results.
Use a release build and object storage: with another storage or a debug build the numbers say little about spilling.

`--memory` must leave room below the server's memory limit; half of that limit is the server's own default for a
query. A node with 48 GiB takes the default of 16. A node with 24 GiB needs `--memory 8`: the fast suite then takes
about 7 minutes on 8 cores and S3.

## Scenarios

| Operator | Fast | Only in full |
|---|---|---|
| `agg` | `unique`: every row its own group | narrow rows; 4 rows per group, scattered or clustered; `count(DISTINCT)` |
| `join` | `uniform`: wide build side, narrow probe side | large probe side; skewed build or probe keys; 5 matches per key; two or three joins in one pipeline |
| `sort` | `random`: random integer key | narrow rows; presorted input; string key |
| `window` | `partitions`: 100 rows per partition | narrow rows; 26 partitions; skewed partitions; running sum |
| `cte` | `wide`: kept once, read twice | narrow rows |

Wide rows take 320 bytes in memory, narrow rows 106. `list` shows the input sizes of each scenario.

## Read the output

- `input/memory`: size of the operator's input in memory divided by the query memory limit; for joins, of the build
  side only. Below 1 the operator should not spill. A good operator slows down gradually past 1, without a jump.
- `seconds`: time on the server.
- `peak GiB`: the most memory charged to the query on a node, sampled twice a second.
- `spilled GiB`, `files`: what the operators wrote.
- `result`: hash of the query result. It must be the same for the same scenario and size, whatever the settings.
