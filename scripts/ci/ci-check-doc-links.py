#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Checks local repository integrity of Markdown documentation:
#   1. Every relative Markdown link `[...](path)` in tracked `.md` files resolves
#      to an existing file or directory in the repository.
#   2. Every Elastic-2.0 path listed in `LICENSING.md`'s fenced code block exists.
#   3. Every backticked repo-relative path in `AGENTS.md` / `agents/*.md` resolves
#      to an existing path (prevents doc drift like stale `tests/README.md`).

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

MD_LINK_RE = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
BACKTICK_RE = re.compile(r"`([^`\n]+)`")

# Prefixes that unambiguously denote repository-relative paths when backticked.
REPO_PATH_PREFIXES = (
    "src/",
    "tests/",
    "scripts/",
    "agents/",
    "docs/",
    "benchmark/",
    "docker/",
    ".github/",
    ".config/",
)


def strip_fenced_blocks(text: str) -> list[tuple[int, str]]:
    """Return (1-based lineno, line) pairs outside fenced ``` code blocks."""
    out: list[tuple[int, str]] = []
    in_fence = False
    for lineno, line in enumerate(text.splitlines(), 1):
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append((lineno, line))
    return out


def check_relative_links(repo_root: Path, md_rel: str) -> list[str]:
    md_path = repo_root / md_rel
    text = md_path.read_text(encoding="utf-8", errors="ignore")
    problems: list[str] = []

    for lineno, line in strip_fenced_blocks(text):
        for match in MD_LINK_RE.finditer(line):
            target = match.group(1).strip().split()[0]
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            path_part = target.split("#", 1)[0]
            if not path_part:
                continue
            resolved = (md_path.parent / path_part).resolve()
            if not resolved.exists():
                problems.append(f"{md_rel}:{lineno}: broken relative link `{target}`")
    return problems


def check_licensing_paths(repo_root: Path) -> list[str]:
    licensing = repo_root / "LICENSING.md"
    if not licensing.is_file():
        return []
    problems: list[str] = []
    in_fence = False
    for lineno, line in enumerate(licensing.read_text(encoding="utf-8").splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence and stripped:
            if not (repo_root / stripped).exists():
                problems.append(
                    f"LICENSING.md:{lineno}: listed Elastic-2.0 path `{stripped}` does not exist"
                )
    return problems


# Crate-relative convention paths that are not repo-root paths.
CRATE_RELATIVE_PATHS = frozenset({"tests/it", "tests/it/"})


def check_backticked_repo_paths(repo_root: Path, md_rel: str) -> list[str]:
    md_path = repo_root / md_rel
    text = md_path.read_text(encoding="utf-8", errors="ignore")
    problems: list[str] = []

    for lineno, line in strip_fenced_blocks(text):
        for match in BACKTICK_RE.finditer(line):
            token = match.group(1).strip()
            if token in CRATE_RELATIVE_PATHS:
                continue
            if not token.startswith(REPO_PATH_PREFIXES):
                continue
            # Skip shell commands, globs, placeholders, and flag strings.
            if any(ch in token for ch in (" ", "*", "<", ">", "{", "}", "$")):
                continue
            path_part = token.split("#", 1)[0].split(":", 1)[0]
            if not (repo_root / path_part).exists():
                problems.append(
                    f"{md_rel}:{lineno}: referenced path `{token}` does not exist"
                )
    return problems


def main(repo_root: Path | None = None) -> int:
    root = repo_root or Path(__file__).resolve().parents[2]
    proc = subprocess.run(
        ["git", "ls-files", "*.md"],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
    )
    md_files = proc.stdout.splitlines()

    problems: list[str] = []
    for rel in md_files:
        if not (root / rel).is_file():
            continue
        problems.extend(check_relative_links(root, rel))
        if (
            rel in ("AGENTS.md", "AI_POLICY.md")
            or rel.endswith("/AGENTS.md")
            or rel.startswith("agents/")
        ):
            problems.extend(check_backticked_repo_paths(root, rel))

    problems.extend(check_licensing_paths(root))

    if problems:
        print("FAILED: Documentation link/path integrity violations:", file=sys.stderr)
        for p in problems:
            print(f"  {p}", file=sys.stderr)
        return 1

    print(f"OK: {len(md_files)} markdown files checked, all local links and guarded paths valid.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
