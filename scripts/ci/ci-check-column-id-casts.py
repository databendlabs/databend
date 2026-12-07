#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Prevents bridging positional indices (`usize`, field positions, ordinals) to
# stable `ColumnId` values with raw casts (`as ColumnId`) in production code.
#
# Legacy occurrences are recorded in LEGACY_ALLOWLIST with exact counts so the
# lint ratchets strictly downward and blocks every new `as ColumnId` cast.

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

AS_COLUMN_ID_RE = re.compile(r"\bas\s+ColumnId\b")

# Ratchet-only baseline: file -> existing occurrence count in production code.
LEGACY_ALLOWLIST: dict[str, int] = {
    "src/query/sql/src/planner/binder/bind_table_reference/bind_table.rs": 1,
    "src/query/sql/src/planner/expression/expression_parser.rs": 1,
    "src/query/sql/src/planner/lineage.rs": 5,
    "src/query/storages/fuse/src/segment_zone_map/format.rs": 3,
}


def find_as_column_id_casts(source: str) -> list[int]:
    """Return 1-based line numbers containing `as ColumnId` outside line comments."""
    hits: list[int] = []
    for lineno, line in enumerate(source.splitlines(), 1):
        code = line.split("//", 1)[0]
        if AS_COLUMN_ID_RE.search(code):
            hits.append(lineno)
    return hits


def is_production_rust_file(rel_path: str) -> bool:
    if not rel_path.startswith("src/") or not rel_path.endswith(".rs"):
        return False
    if "/tests/" in rel_path or rel_path.startswith("src/tests/"):
        return False
    return True


def main(repo_root: Path | None = None) -> int:
    root = repo_root or Path(__file__).resolve().parents[2]
    proc = subprocess.run(
        ["git", "ls-files", "src/*.rs"],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    )
    files = [f for f in proc.stdout.splitlines() if is_production_rust_file(f)]

    violations: list[str] = []
    stale: list[str] = []
    seen_files: set[str] = set()

    for rel in files:
        path = root / rel
        if not path.is_file():
            continue
        hits = find_as_column_id_casts(path.read_text(encoding="utf-8", errors="ignore"))
        allowed = LEGACY_ALLOWLIST.get(rel, 0)
        if hits:
            seen_files.add(rel)
        if len(hits) > allowed:
            lines_str = ", ".join(f"L{ln}" for ln in hits)
            violations.append(
                f"  {rel}: found {len(hits)} `as ColumnId` cast(s) ({lines_str}), "
                f"allowed={allowed}; use stable ColumnId or a local ordinal newtype instead"
            )
        elif len(hits) < allowed:
            stale.append(
                f"  {rel}: count decreased from {allowed} to {len(hits)}; update LEGACY_ALLOWLIST"
            )

    for rel in sorted(set(LEGACY_ALLOWLIST) - seen_files):
        if rel not in files:
            stale.append(f"  {rel}: file no longer exists; remove from LEGACY_ALLOWLIST")

    if violations or stale:
        if violations:
            print("FAILED: Forbidden `as ColumnId` casts detected:", file=sys.stderr)
            for v in violations:
                print(v, file=sys.stderr)
        if stale:
            print(
                "FAILED: Update LEGACY_ALLOWLIST in scripts/ci/ci-check-column-id-casts.py:",
                file=sys.stderr,
            )
            for s in stale:
                print(s, file=sys.stderr)
        return 1

    print(
        f"OK: {len(files)} Rust files checked "
        f"({sum(LEGACY_ALLOWLIST.values())} legacy casts baselined, 0 new)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
