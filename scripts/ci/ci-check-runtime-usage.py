#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Guards `spawn_blocking` / `try_spawn_blocking` usage across production Rust code:
#   `spawn_blocking` / `try_spawn_blocking` run on the current Tokio runtime's
#   blocking pool (typically `GlobalIORuntime`) and are restricted to an explicit
#   allowlist of blocking OS syscalls, FFI/IPC, meta-runtime bridges, and
#   permit-bounded metadata compaction. CPU-intensive query work must run in
#   Pipeline `Processor::process` (`Event::Sync` on `QueryWorkerPool`).
#
#   CPU-intensive work on `GlobalIORuntime` async worker threads (`IO-worker`) is
#   guarded at runtime in debug/CI builds by `GlobalIORuntime::debug_assert_not_on_io_runtime`.

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

CFG_TEST_RE = re.compile(r"^\s*#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")
MOD_OPEN_RE = re.compile(r"^\s*(?:pub\s+)?mod\s+\w+\s*\{")
SPAWN_BLOCKING_RE = re.compile(r"\b(?:try_)?spawn_blocking\s*\(")
FN_DEF_RE = re.compile(r"\bfn\s+(?:try_)?spawn_blocking\b")
COMMENT_OR_STR_RE = re.compile(
    r"//[^\n]*"
    r"|/\*[\s\S]*?\*/"
    r"|r(#*)\"[\s\S]*?\"\1"
    r"|'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^'\\\n])'"
    r"|\"(?:\\[\s\S]|[^\"\\])*\""
)
NON_NEWLINE_RE = re.compile(r"[^\n]")

# Strict allowlist for blocking OS syscalls, FFI/IPC, meta runtime bridges,
# and permit-bounded non-pipeline metadata compaction.
ALLOWED_SPAWN_BLOCKING: dict[str, int] = {
    "src/common/base/src/base/dma.rs": 1,
    "src/meta/runtime/src/client_bridge.rs": 1,
    "src/meta/runtime/src/lib.rs": 1,
    "src/query/script_udf_support/src/python_worker.rs": 1,
    "src/query/service/src/servers/admin/v1/perf.rs": 1,
    "src/query/service/src/servers/flight/v1/actions/perf.rs": 2,
    "src/query/service/src/servers/flight/v1/exchange/exchange_manager.rs": 1,
    "src/query/storages/common/cache/src/disk/disk_cache.rs": 1,
    "src/query/storages/common/cache/src/disk/disk_cached_storage.rs": 1,
    # Metadata-only `OPTIMIZE TABLE COMPACT SEGMENT`, bounded by `decode_permits` (max_threads).
    "src/query/storages/fuse/src/operations/mutation/mutator/segment_compact_mutator.rs": 2,
}
SKIP_FILES: set[str] = {"src/common/base/src/runtime/runtime.rs"}


def strip_test_module(source: str) -> str:
    lines = source.splitlines(keepends=True)
    for idx, line in enumerate(lines):
        if CFG_TEST_RE.match(line) and any(
            MOD_OPEN_RE.match(look) for look in lines[idx + 1 : idx + 6]
        ):
            return "".join(lines[:idx])
    return source


def strip_comments_and_strings(source: str) -> str:
    return COMMENT_OR_STR_RE.sub(lambda m: NON_NEWLINE_RE.sub(" ", m.group(0)), source)


def find_spawn_blocking_calls(source: str) -> list[int]:
    cleaned = strip_comments_and_strings(strip_test_module(source))
    return [
        lineno
        for lineno, line in enumerate(cleaned.splitlines(), 1)
        if not FN_DEF_RE.search(line)
        for _ in SPAWN_BLOCKING_RE.finditer(line)
    ]


def main(repo_root: Path | None = None) -> int:
    root = repo_root or Path(__file__).resolve().parents[2]
    proc = subprocess.run(
        ["git", "ls-files", "src/*.rs", "src/**/*.rs"],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    )
    files = sorted(set(proc.stdout.splitlines()))
    violations, stale, seen_allowlist = [], [], set()

    for rel in files:
        if rel in SKIP_FILES or any(p in ("tests", "benches", "examples") for p in Path(rel).parts):
            continue
        path = root / rel
        if not path.is_file():
            continue
        source = path.read_text(encoding="utf-8", errors="ignore")
        sb_hits = find_spawn_blocking_calls(source)
        allowed = ALLOWED_SPAWN_BLOCKING.get(rel, 0)
        if sb_hits:
            seen_allowlist.add(rel)
        if len(sb_hits) > allowed:
            lines_str = ", ".join(f"L{ln}" for ln in sb_hits)
            violations.append(
                f"  {rel}: found {len(sb_hits)} `spawn_blocking` call(s) ({lines_str}), "
                f"allowed={allowed}. Separate IO (`Event::Async`) and CPU (`Event::Sync`)."
            )
        elif len(sb_hits) < allowed:
            stale.append(f"  {rel}: `spawn_blocking` count decreased {allowed} -> {len(sb_hits)}")

    for rel in sorted(set(ALLOWED_SPAWN_BLOCKING) - seen_allowlist):
        if rel not in files:
            stale.append(f"  {rel}: file removed; update ALLOWED_SPAWN_BLOCKING")

    if violations or stale:
        for msg in violations + stale:
            print(msg, file=sys.stderr)
        return 1
    print(
        f"OK: {len(files)} Rust files checked "
        f"({sum(ALLOWED_SPAWN_BLOCKING.values())} allowlisted OS/IPC spawn_blocking calls)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
