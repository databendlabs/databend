#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Enforces Rust inline unit-test layout in production source files under `src/`:
#   1. At most one top-level inline `#[cfg(test)] mod ... { ... }` block per file.
#   2. Inline `#[cfg(test)] mod` blocks must be named `tests`.
#   3. The `#[cfg(test)] mod tests { ... }` block must appear at the very end of
#      the file, after all production code (no interleaved test modules).
#   4. No top-level `#[test]` / `#[tokio::test]` functions outside `mod tests`.
#
# Legacy files violating these rules are recorded in LEGACY_ALLOWLIST so the rule
# is strictly enforced on all new/modified code while the allowlist ratchets down.

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

# Ratchet-only allowlist of pre-existing violations. Removing violations from a
# file requires removing it here too, so the list strictly shrinks over time.
LEGACY_ALLOWLIST: frozenset[str] = frozenset(
    {
        "src/common/base/src/base/ordered_float.rs",
        "src/common/column/src/bitmap/bitmask.rs",
        "src/common/column/src/types/native.rs",
        "src/common/hashtable/src/utils.rs",
        "src/meta/app/src/id_generator.rs",
        "src/query/config/src/config.rs",
        "src/query/expression/src/filter/like.rs",
        "src/query/formats/src/field_decoder/fast_values.rs",
        "src/query/formats/src/field_encoder/helpers/escape.rs",
        "src/query/formats/src/output_format/mod.rs",
        "src/query/formats/src/output_format/ndjson.rs",
        "src/query/formats/src/output_format/tsv.rs",
        "src/query/functions/src/scalars/string_multi_args.rs",
        "src/query/pipeline/transforms/src/processors/transforms/sorts/core/loser_tree.rs",
        "src/query/service/src/physical_plans/physical_mutation.rs",
        "src/query/sql/src/planner/binder/bind_query/bind_select.rs",
        "src/query/sql/src/planner/optimizer/optimizers/operator/filter/normalize_disjunctive_filter.rs",
        "src/query/sql/src/planner/semantic/type_check.rs",
        "src/query/storages/common/blocks/src/parquet_writer.rs",
        "src/query/storages/common/index/src/inverted_index/bundle_builder.rs",
        "src/query/storages/common/index/src/inverted_index/merge/mod.rs",
        "src/query/storages/common/index/src/inverted_index/merge/source.rs",
        "src/query/storages/common/io/src/blocking_write.rs",
        "src/query/storages/common/io/src/range_read/mod.rs",
        "src/query/storages/fuse/src/io/write/inverted_index_writer.rs",
        "src/query/storages/fuse/src/io/write/virtual_column_builder.rs",
        "src/query/storages/fuse/src/lib.rs",
        "src/query/storages/paimon/src/predicate.rs",
        "src/query/storages/parquet/src/parquet_reader/row_group.rs",
        "src/query/storages/stage/src/read/avro/decoder.rs",
        "src/query/storages/stage/src/read/row_based/formats/ndjson/block_builder.rs",
    }
)

MOD_INLINE_RE = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*\{")
MOD_INLINE_SAME_LINE_RE = re.compile(r"\bmod\s+(\w+)\s*\{")
TEST_ATTR_RE = re.compile(r"^#\[(?:[\w:]+::)?test(?:\b|\s*\()")


def strip_rust_comments_and_strings(source: str) -> list[str]:
    """Return source lines with comments, strings, raw strings, and char literals blanked."""
    out: list[str] = []
    i = 0
    n = len(source)
    block_comment_depth = 0

    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""

        if block_comment_depth > 0:
            if ch == "/" and nxt == "*":
                block_comment_depth += 1
                i += 2
            elif ch == "*" and nxt == "/":
                block_comment_depth -= 1
                i += 2
            elif ch == "\n":
                out.append("\n")
                i += 1
            else:
                i += 1
            continue

        # Line comment
        if ch == "/" and nxt == "/":
            while i < n and source[i] != "\n":
                i += 1
            continue

        # Block comment
        if ch == "/" and nxt == "*":
            block_comment_depth = 1
            i += 2
            continue

        # Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        if ch in ("r", "b", "c"):
            j = i
            if ch in ("b", "c") and j + 1 < n and source[j + 1] == "r":
                j += 1
            if source[j] == "r" and (i == 0 or not (source[i - 1].isalnum() or source[i - 1] == "_")):
                k = j + 1
                while k < n and source[k] == "#":
                    k += 1
                if k < n and source[k] == '"':
                    hashes = k - (j + 1)
                    k += 1
                    end_delim = '"' + ("#" * hashes)
                    end_pos = source.find(end_delim, k)
                    if end_pos == -1:
                        newlines = source[k:].count("\n")
                        out.append("\n" * newlines)
                        break
                    newlines = source[k:end_pos].count("\n")
                    out.append(" " + ("\n" * newlines))
                    i = end_pos + len(end_delim)
                    continue

        # Regular or byte string literal
        if ch == '"':
            i += 1
            out.append(" ")
            while i < n:
                if source[i] == "\\":
                    i += 2
                elif source[i] == '"':
                    i += 1
                    break
                else:
                    if source[i] == "\n":
                        out.append("\n")
                    i += 1
            continue

        # Char literal (distinguish from lifetimes like `'a` or `'static`)
        if ch == "'":
            if i + 2 < n and source[i + 1] == "\\":
                # Escaped char literal like '\'' or '\x7f' or '\u{7FFF}'
                end_q = source.find("'", i + 2)
                if end_q != -1 and end_q - i <= 12 and "\n" not in source[i:end_q]:
                    out.append(" ")
                    i = end_q + 1
                    continue
            elif i + 2 < n and source[i + 2] == "'" and source[i + 1] != "\n":
                out.append(" ")
                i += 3
                continue

        out.append(ch)
        i += 1

    return "".join(out).splitlines()


def check_rust_source(source: str) -> list[str]:
    """Return a list of layout violation descriptions for a Rust source string."""
    cleaned_lines = strip_rust_comments_and_strings(source)
    depth = 0
    cfg_test_pending = False
    inline_mods: list[list[int | str | None]] = []
    stray_top_level_tests: list[int] = []

    for idx, cleaned in enumerate(cleaned_lines):
        s = cleaned.strip()
        if depth == 0:
            if TEST_ATTR_RE.match(s):
                stray_top_level_tests.append(idx + 1)
            if s.startswith("#[cfg(test)]"):
                m_same = MOD_INLINE_SAME_LINE_RE.search(s)
                if m_same:
                    inline_mods.append([idx, m_same.group(1), None])
                    cfg_test_pending = False
                else:
                    cfg_test_pending = True
            elif cfg_test_pending:
                if s == "" or s.startswith("#["):
                    pass
                else:
                    m = MOD_INLINE_RE.match(s)
                    if m:
                        inline_mods.append([idx, m.group(1), None])
                    cfg_test_pending = False

        prev_depth = depth
        for ch in cleaned:
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1

        if inline_mods and inline_mods[-1][2] is None:
            if prev_depth > 0 and depth == 0:
                inline_mods[-1][2] = idx
            elif prev_depth == 0 and depth == 0 and "{" in cleaned and "}" in cleaned:
                inline_mods[-1][2] = idx

    violations: list[str] = []
    if stray_top_level_tests:
        lines_str = ", ".join(f"L{ln}" for ln in stray_top_level_tests)
        violations.append(
            f"top-level #[test] outside `#[cfg(test)] mod tests` at {lines_str}"
        )

    if len(inline_mods) > 1:
        names = [str(m[1]) for m in inline_mods]
        violations.append(
            f"multiple inline `#[cfg(test)] mod` blocks ({names}); merge into one trailing `mod tests`"
        )

    for start, name, end in inline_mods:
        assert isinstance(start, int) and isinstance(name, str)
        if name != "tests":
            violations.append(
                f"inline `#[cfg(test)] mod {name}` at L{start + 1} must be named `tests`"
            )
        if isinstance(end, int):
            has_trailing_code = any(line.strip() for line in cleaned_lines[end + 1 :])
            if has_trailing_code:
                violations.append(
                    f"`#[cfg(test)] mod {name}` (L{start + 1}..L{end + 1}) is not at the end of the file"
                )

    return violations


def is_production_rust_file(rel_path: str) -> bool:
    if not rel_path.startswith("src/") or not rel_path.endswith(".rs"):
        return False
    if "/tests/" in rel_path or rel_path.startswith("src/tests/"):
        return False
    if rel_path.endswith(("/tests.rs", "/test.rs", "_test.rs", "_tests.rs")):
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

    new_violations: dict[str, list[str]] = {}
    seen_allowlisted: set[str] = set()

    for rel in files:
        path = root / rel
        if not path.is_file():
            continue
        issues = check_rust_source(path.read_text(encoding="utf-8", errors="ignore"))
        if issues:
            if rel in LEGACY_ALLOWLIST:
                seen_allowlisted.add(rel)
            else:
                new_violations[rel] = issues

    stale_allowlist = sorted(LEGACY_ALLOWLIST - seen_allowlisted)
    failed = False

    if new_violations:
        failed = True
        print("FAILED: Rust unit test module layout violations:", file=sys.stderr)
        for rel, issues in sorted(new_violations.items()):
            for issue in issues:
                print(f"  {rel}: {issue}", file=sys.stderr)

    if stale_allowlist:
        failed = True
        print(
            "FAILED: Remove fixed/deleted files from LEGACY_ALLOWLIST in "
            "scripts/ci/ci-check-test-module-layout.py:",
            file=sys.stderr,
        )
        for rel in stale_allowlist:
            print(f"  {rel}", file=sys.stderr)

    if failed:
        return 1

    print(
        f"OK: {len(files)} Rust files checked "
        f"({len(seen_allowlisted)} legacy allowlisted, 0 new violations)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
