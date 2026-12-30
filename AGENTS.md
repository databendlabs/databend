# Repository Guidelines

- **Precedence**: Maintainer explicit guidance overrides docs and repository practice.
- **Build & Layout**: Full builds take ~20 min; iterate with `cargo check -p <crate>`, `cargo test -p <crate>`, and `make lint-fast` (avoid full `make lint`). Core `databend-meta` server code lives in the `databend-meta` repo (`src/meta/` holds types, protos, compat, and tooling).
- **Architecture**:
  - Unify duplicate paths and delete redundant work or dead code instead of adding workarounds, glue layers, or settings/flags for tests, fallbacks, or A/B toggles.
  - Extract sizable or separable logic into standalone modules/files rather than tangling it into existing code; refactor poor legacy file/directory layouts when touching them.
  - Repo-internal APIs, error text, and golden files may change for cleaner design (regenerate golden files; ask if keeping an existing behavior forces extra complexity).
- **Compatibility**:
  - Treat backward compatibility as a high priority. Make every reasonable effort to preserve SQL syntax, user-visible semantics, and compatibility with persisted formats (Parquet blocks, segments, snapshots, indexes, Meta KV/metadata).
  - Cluster-internal `databend-query` Flight RPC upgrades atomically per query cluster (no mixed-version query nodes): evolve Flight messages directly without compatibility shims.
- **Runtime**: Keep synchronous CPU work (Parquet decode/encode, virtual-column/Bloom/expression eval) off `GlobalIORuntime` (`Event::Async`, `Async*`, `IO-worker`); run it in `Processor::process` (`Event::Sync` on `QueryWorkerPool`) or a dedicated CPU runtime.
- **Testing**:
  - `sqllogictests` (`tests/sqllogictests/suites/`): cover all SQL-reachable behavior (results/errors only, never `EXPLAIN`). Put topology-dependent checks in `tests/sqllogictests/suites/mode/standalone/` or `tests/sqllogictests/suites/mode/cluster/` (`tests/sqllogictests/suites/base/` runs on both), `UNSET` session settings before a file ends, and refactor brittle tests instead of working around them.
  - Planner golden tests (e.g. `src/query/sql/tests/it/optimizer/`): assert plan shape (joins, exchanges, rewrites).
  - Unit tests: single-unit isolation or states SQL cannot produce (e.g. corrupted metadata)—never create tables, commit snapshots, or run full SQL.
- **Storage & Sandbox Verification**: Run `databend-query` verification, reproductions, and A/B benchmarks in a sandbox against real S3 (`[storage] type = "s3"`, using preconfigured `~/.aws/config` bucket/root/region without static keys; ask if unavailable), and clean up temporary S3 data afterward. State the storage backend and related-path non-regression results in PRs.
- **PRs**: Follow [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) and [`AI_POLICY.md`](AI_POLICY.md); fetch the current PR body before editing, preserve untouched sections/checkboxes, and clear placeholders before marking ready.
  - `## Summary` uses up to three compact blocks: (1) **What & Why** (1–2 sentence lead-in or 2–4 single-line bullets); (2) optional **`Execution Paths (main vs this PR)` ASCII diagram** when runtime plan/dataflow changes (`<= 12` lines, `<= 88` cols: start with a 1–2 line synthetic SQL scenario + scale, keep one abstraction level, and align `main` vs `this PR` stage-for-stage with data/count changes and short `[delta]` tags—no internal helper names, `Step N:` labels, or sentences; for SQL-surface-only changes, show a minimal synthetic SQL snippet instead); (3) compact **`main` vs `This PR` table** (behavior diff or S3 latency/IO + non-regression).
  - Hard bans in `## Summary`: NO walls of prose (outside or inside diagrams), NO `Key Changes` / `Subsystems` / file-by-file diff lists, NO `Validation` / `Test Plan` command dumps, and NEVER include customer/org names or non-synthetic identifiers.
