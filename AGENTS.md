# Repository Guidelines

- Maintainer explicit guidance overrides docs and repository practice.
- A clean full workspace build takes ~20 minutes; run targeted `cargo check -p <crate>` / `cargo test -p <crate>` and `make lint-fast` first (avoid full workspace `make lint` during iteration).
- Whenever you start databend-query yourself on a dev host or sandbox (performance verification, A/B benchmarks, manual checks, reproductions), use real object storage: `[storage] type = "s3"`. Never use local FS (`type = "fs"`, the default in `scripts/ci/deploy/config/*.toml`); local-FS numbers hide object-storage latency and do not count as validation. If the host provides an S3 bucket (e.g. sandbox storage preconfigured in `~/.aws/config`), set `bucket` / `root` / `region` and leave keys unset; if no object storage is available, ask the user instead of falling back to local FS. State the storage backend in PR benchmark results.
- Core `databend-meta` server code lives in the separate `databend-meta` repository (`src/meta/` holds types, protos, compat conversions, and tooling).
- PRs follow [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) and [`AI_POLICY.md`](AI_POLICY.md); fetch existing PR bodies before editing and preserve untouched sections.
