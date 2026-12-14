#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Guards IO/CPU runtime boundaries across production Rust code:
#   1. `spawn_blocking` / `try_spawn_blocking` run on the current Tokio runtime's
#      blocking pool (typically `GlobalIORuntime`) and are restricted to an explicit
#      allowlist of blocking OS syscalls, FFI/IPC, and meta-runtime bridges.
#      CPU-intensive work must use `Event::Sync` (`QueryWorkerPool`) inside pipelines,
#      or `databend_common_base::runtime::{spawn_cpu, run_cpu}` (`GlobalCpuRuntime`)
#      from non-pipeline async contexts.
#   2. Tasks spawned onto `GlobalIORuntime` must not directly execute synchronous
#      Parquet decode/serialize or segment decompression calls without offloading them
#      via `run_cpu` / `spawn_cpu`.

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

CFG_TEST_RE = re.compile(r"^\s*#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")
SPAWN_BLOCKING_RE = re.compile(r"\b(?:try_)?spawn_blocking\s*\(")
FN_DEF_RE = re.compile(r"\bfn\s+(?:try_)?spawn_blocking\b")

# `GlobalIORuntime::instance().spawn(...)` or `let rt = GlobalIORuntime::instance(); ... rt.spawn(...)`
DIRECT_IO_SPAWN_RE = re.compile(
    r"GlobalIORuntime\s*::\s*instance\s*\(\s*\)\s*\.\s*spawn(?:_named)?\s*\("
)
IO_RT_BIND_RE = re.compile(
    r"\blet\s+(?:mut\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?::[^=]+)?=\s*GlobalIORuntime\s*::\s*instance\s*\(\s*\)\s*;"
)

# Synchronous CPU-heavy calls that must never run directly inside a `GlobalIORuntime` task.
FORBIDDEN_IO_CPU_CALL_RE = re.compile(
    r"\.\s*(?:deserialize_files|deserialize_chunks|deserialize_chunks_with_meta|"
    r"deserialize_chunks_with_part_info|deserialize_parquet_files|read_by_meta|"
    r"block_metas)\s*\(|\bserialize_block\s*\("
)
CPU_OFFLOAD_RE = re.compile(r"\b(?:run_cpu|spawn_cpu)\s*\(")

# Strict allowlist for blocking OS syscalls, FFI/IPC, and meta runtime bridges.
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
}

# Implementation file defining `spawn_blocking` itself.
SKIP_FILES: set[str] = {
    "src/common/base/src/runtime/runtime.rs",
}


def strip_test_module(source: str) -> str:
    """Truncate a Rust file at its trailing `#[cfg(test)]` module, if any."""
    lines = source.splitlines(keepends=True)
    for idx, line in enumerate(lines):
        if CFG_TEST_RE.match(line):
            # Look ahead past attributes/comments for `mod tests`.
            for look in lines[idx + 1 : idx + 6]:
                if re.match(r"^\s*(?:pub\s+)?mod\s+\w+\s*\{", look):
                    return "".join(lines[:idx])
    return source


def strip_comments_and_strings(source: str) -> str:
    """Replace comments and string literals with spaces while preserving line numbers."""
    out: list[str] = []
    i = 0
    n = len(source)
    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""
        # Line comment
        if ch == "/" and nxt == "/":
            while i < n and source[i] != "\n":
                out.append(" ")
                i += 1
            continue
        # Block comment (supports nesting in Rust)
        if ch == "/" and nxt == "*":
            depth = 1
            out.append("  ")
            i += 2
            while i < n and depth > 0:
                if source[i] == "/" and i + 1 < n and source[i + 1] == "*":
                    depth += 1
                    out.append("  ")
                    i += 2
                elif source[i] == "*" and i + 1 < n and source[i + 1] == "/":
                    depth -= 1
                    out.append("  ")
                    i += 2
                else:
                    out.append("\n" if source[i] == "\n" else " ")
                    i += 1
            continue
        # Raw string literal r"...", r#"..."#
        if ch == "r" and (nxt == '"' or nxt == "#"):
            j = i + 1
            hashes = 0
            while j < n and source[j] == "#":
                hashes += 1
                j += 1
            if j < n and source[j] == '"':
                out.append(" " * (j - i + 1))
                i = j + 1
                end_seq = '"' + "#" * hashes
                while i < n:
                    if source.startswith(end_seq, i):
                        out.append(" " * len(end_seq))
                        i += len(end_seq)
                        break
                    out.append("\n" if source[i] == "\n" else " ")
                    i += 1
                continue
        # Regular string literal "..."
        if ch == '"':
            out.append(" ")
            i += 1
            while i < n:
                if source[i] == "\\" and i + 1 < n:
                    out.append(" " if source[i + 1] != "\n" else " \n")
                    i += 2
                elif source[i] == '"':
                    out.append(" ")
                    i += 1
                    break
                else:
                    out.append("\n" if source[i] == "\n" else " ")
                    i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def find_balanced_paren_end(text: str, open_idx: int) -> int:
    """Given index of `(`, return index just past matching `)` or len(text)."""
    depth = 0
    for idx in range(open_idx, len(text)):
        c = text[idx]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return idx + 1
    return len(text)


def mask_cpu_offload_calls(span: str) -> str:
    """Replace contents of `run_cpu(...)` and `spawn_cpu(...)` calls with spaces."""
    chars = list(span)
    pos = 0
    while True:
        m = CPU_OFFLOAD_RE.search(span, pos)
        if not m:
            break
        open_idx = m.end() - 1
        end_idx = find_balanced_paren_end(span, open_idx)
        for i in range(open_idx, end_idx):
            if chars[i] != "\n":
                chars[i] = " "
        pos = end_idx
    return "".join(chars)


def find_spawn_blocking_calls(source: str) -> list[int]:
    """Return 1-based line numbers of `spawn_blocking` / `try_spawn_blocking` calls."""
    cleaned = strip_comments_and_strings(strip_test_module(source))
    hits: list[int] = []
    for lineno, line in enumerate(cleaned.splitlines(), 1):
        if FN_DEF_RE.search(line):
            continue
        for _ in SPAWN_BLOCKING_RE.finditer(line):
            hits.append(lineno)
    return hits


def find_cpu_work_in_io_spawns(source: str) -> list[tuple[int, str]]:
    """Return `(lineno, matched_call)` for CPU-heavy calls directly inside GlobalIORuntime spawns."""
    cleaned = strip_comments_and_strings(strip_test_module(source))
    spawn_matches: list[int] = []
    for m in DIRECT_IO_SPAWN_RE.finditer(cleaned):
        spawn_matches.append(m.end() - 1)

    for bind in IO_RT_BIND_RE.finditer(cleaned):
        var = re.escape(bind.group(1))
        var_spawn_re = re.compile(rf"\b{var}\s*\.\s*spawn(?:_named)?\s*\(")
        for m in var_spawn_re.finditer(cleaned, bind.end()):
            spawn_matches.append(m.end() - 1)

    findings: list[tuple[int, str]] = []
    seen: set[tuple[int, str]] = set()
    for open_idx in sorted(set(spawn_matches)):
        end_idx = find_balanced_paren_end(cleaned, open_idx)
        body = mask_cpu_offload_calls(cleaned[open_idx:end_idx])
        base_line = cleaned.count("\n", 0, open_idx) + 1
        for hit in FORBIDDEN_IO_CPU_CALL_RE.finditer(body):
            lineno = base_line + body.count("\n", 0, hit.start())
            call = hit.group(0).strip()
            key = (lineno, call)
            if key not in seen:
                seen.add(key)
                findings.append(key)
    return findings


def is_test_path(rel: str) -> bool:
    parts = Path(rel).parts
    return "tests" in parts or "benches" in parts or "examples" in parts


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

    violations: list[str] = []
    stale: list[str] = []
    seen_allowlist: set[str] = set()

    for rel in files:
        if rel in SKIP_FILES or is_test_path(rel):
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
                f"allowed={allowed}. Do not dispatch CPU work via `spawn_blocking` "
                "(it uses GlobalIORuntime's blocking pool); use `Event::Sync` in pipeline "
                "processors or `databend_common_base::runtime::{{spawn_cpu, run_cpu}}` "
                "in non-pipeline async code."
            )
        elif len(sb_hits) < allowed:
            stale.append(
                f"  {rel}: `spawn_blocking` count decreased from {allowed} to {len(sb_hits)}; "
                "update ALLOWED_SPAWN_BLOCKING"
            )

        for lineno, call in find_cpu_work_in_io_spawns(source):
            violations.append(
                f"  {rel}:L{lineno}: synchronous CPU call `{call}` directly inside "
                "`GlobalIORuntime` spawn. Offload CPU work via `Event::Sync` (in pipelines) "
                "or `databend_common_base::runtime::{spawn_cpu, run_cpu}`."
            )

    for rel in sorted(set(ALLOWED_SPAWN_BLOCKING) - seen_allowlist):
        if rel not in files:
            stale.append(f"  {rel}: file removed; remove from ALLOWED_SPAWN_BLOCKING")

    if violations or stale:
        if violations:
            print("FAILED: IO/CPU runtime boundary violations detected:", file=sys.stderr)
            for v in violations:
                print(v, file=sys.stderr)
        if stale:
            print(
                "FAILED: Update ALLOWED_SPAWN_BLOCKING in scripts/ci/ci-check-runtime-usage.py:",
                file=sys.stderr,
            )
            for s in stale:
                print(s, file=sys.stderr)
        return 1

    print(
        f"OK: {len(files)} Rust files checked "
        f"({sum(ALLOWED_SPAWN_BLOCKING.values())} allowlisted OS/IPC spawn_blocking calls, "
        "0 CPU-on-IO-runtime violations)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
