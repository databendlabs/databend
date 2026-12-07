# Repository Guidelines

- Maintainer explicit guidance overrides docs and repository practice.
- A clean full workspace build takes ~20 minutes; run targeted `cargo check -p <crate>` / `cargo test -p <crate>` and `make lint-fast` first (avoid full workspace `make lint` during iteration).
- Core `databend-meta` server code lives in the separate `databend-meta` repository (`src/meta/` holds types, protos, compat conversions, and tooling).
- PRs follow [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) and [`AI_POLICY.md`](AI_POLICY.md); fetch existing PR bodies before editing and preserve untouched sections.
