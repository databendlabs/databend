# Repository Guidelines

- Maintainer explicit guidance overrides docs and repository practice.
- A clean full workspace build takes ~20 minutes; run targeted `cargo check -p <crate>` / `cargo test -p <crate>` and `make lint-fast` first (avoid full workspace `make lint` during iteration).
- Cover behavior that SQL can reach with sqllogictests (`tests/sqllogictests/suites/`), not unit tests. Do not add unit tests that create tables, commit snapshots, or run whole SQL statements to check what a logic test can check. Write a unit test only when it checks one unit in isolation, such as a function, a decoder, or a state that SQL cannot produce (for example corrupted metadata).
- When code is slow because it does redundant work, remove that work instead of adding a mechanism that hides its cost. Error message text, golden test files and APIs used only inside this repository may change for that; regenerate the affected golden files and state the change in the PR. If keeping an existing behavior is what forces the extra code, ask instead of assuming it must stay.
- When you start databend-query yourself on a dev host or sandbox, choose the storage backend by what the run has to show:
  - Performance numbers (benchmarks, A/B comparisons, latency or IO investigations) and behavior that depends on the storage layer (object-storage semantics, caches, retries, listing) need real object storage: `[storage] type = "s3"`. Local FS hides object-storage latency, so its numbers do not count as performance validation. If the host provides an S3 bucket (e.g. sandbox storage preconfigured in `~/.aws/config`), set `bucket` / `root` / `region` and leave keys unset; if none is available, ask the user instead of falling back to local FS.
  - Correctness checks of code that does not touch storage, such as binder, planner or expression changes run through sqllogictests, may use local FS (`type = "fs"`, the default in `scripts/ci/deploy/config/*.toml`), as CI does.
  - State the storage backend in PR benchmark results.
- Core `databend-meta` server code lives in the separate `databend-meta` repository (`src/meta/` holds types, protos, compat conversions, and tooling).
- PRs follow [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) and [`AI_POLICY.md`](AI_POLICY.md); fetch existing PR bodies before editing and preserve untouched sections.
