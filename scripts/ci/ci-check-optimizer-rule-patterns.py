#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Guards against recurring optimizer rule anti-patterns discovered during
# ablation evaluation:
#   - `state.add_result(s_expr.clone())`: emitting an unmodified self-transform
#     re-triggers recursive passes needlessly; return `Ok(())` instead.
#
# Pre-existing occurrences are baselined in LEGACY_SELF_TRANSFORM_ALLOWLIST so
# the count ratchets strictly downward and blocks all new occurrences.

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

SELF_TRANSFORM_RE = re.compile(r"\bstate\.add_result\s*\(\s*s_expr\.clone\s*\(\s*\)\s*\)")

RULES_PREFIX = "src/query/sql/src/planner/optimizer/optimizers/rule/"

# Ratchet-only baseline: file -> existing occurrence count.
LEGACY_SELF_TRANSFORM_ALLOWLIST: dict[str, int] = {
    "src/query/sql/src/planner/optimizer/optimizers/rule/filter_rules/rule_filter_nulls.rs": 2,
    "src/query/sql/src/planner/optimizer/optimizers/rule/filter_rules/rule_push_down_filter_union.rs": 1,
}


def find_self_transforms(source: str) -> list[int]:
    """Return 1-based line numbers containing `state.add_result(s_expr.clone())`."""
    hits: list[int] = []
    for lineno, line in enumerate(source.splitlines(), 1):
        code = line.split("//", 1)[0]
        if SELF_TRANSFORM_RE.search(code):
            hits.append(lineno)
    return hits


def main(repo_root: Path | None = None) -> int:
    root = repo_root or Path(__file__).resolve().parents[2]
    proc = subprocess.run(
        ["git", "ls-files", f"{RULES_PREFIX}*.rs"],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    )
    files = proc.stdout.splitlines()

    violations: list[str] = []
    stale: list[str] = []
    seen: set[str] = set()

    for rel in files:
        path = root / rel
        if not path.is_file():
            continue
        hits = find_self_transforms(path.read_text(encoding="utf-8", errors="ignore"))
        allowed = LEGACY_SELF_TRANSFORM_ALLOWLIST.get(rel, 0)
        if hits:
            seen.add(rel)
        if len(hits) > allowed:
            lines_str = ", ".join(f"L{ln}" for ln in hits)
            violations.append(
                f"  {rel}: found {len(hits)} no-op `state.add_result(s_expr.clone())` "
                f"call(s) ({lines_str}), allowed={allowed}; return `Ok(())` instead"
            )
        elif len(hits) < allowed:
            stale.append(
                f"  {rel}: count decreased from {allowed} to {len(hits)}; "
                "update LEGACY_SELF_TRANSFORM_ALLOWLIST"
            )

    for rel in sorted(set(LEGACY_SELF_TRANSFORM_ALLOWLIST) - seen):
        if rel not in files:
            stale.append(f"  {rel}: file removed; remove from LEGACY_SELF_TRANSFORM_ALLOWLIST")

    if violations or stale:
        if violations:
            print("FAILED: Optimizer rule anti-patterns detected:", file=sys.stderr)
            for v in violations:
                print(v, file=sys.stderr)
        if stale:
            print(
                "FAILED: Update LEGACY_SELF_TRANSFORM_ALLOWLIST in "
                "scripts/ci/ci-check-optimizer-rule-patterns.py:",
                file=sys.stderr,
            )
            for s in stale:
                print(s, file=sys.stderr)
        return 1

    print(
        f"OK: {len(files)} optimizer rule files checked "
        f"({sum(LEGACY_SELF_TRANSFORM_ALLOWLIST.values())} legacy self-transforms baselined, 0 new)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
