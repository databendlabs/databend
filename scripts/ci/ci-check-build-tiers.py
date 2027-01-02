#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Checks that every entry of the crate lists of scripts/build/databend_rustc_wrapper.rs, which
# decide how each crate of a release build is optimized, matches a crate of the dependency graph,
# so that a renamed or removed crate does not leave the lists behind.

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

WRAPPER = "scripts/build/databend_rustc_wrapper.rs"
LISTS = ("CORE_EXACT_OR_PREFIX", "HOT_NATIVE_EXACT_OR_PREFIX")


def parse_list(source: str, name: str) -> list[str]:
    match = re.search(rf"const {name}: &\[&str\] = &\[(.*?)\];", source, re.S)
    if match is None:
        raise SystemExit(f"{WRAPPER}: list {name} not found")
    return re.findall(r'"([^"]+)"', match[1])


def lib_name(package: dict) -> str | None:
    """The crate name of the library, `None` for binaries and procedural macros."""
    for target in package["targets"]:
        if {"lib", "rlib", "cdylib", "dylib"} & set(target["kind"]):
            return target["name"].replace("-", "_")
    return None


def check(source: str, metadata: dict) -> list[str]:
    libs = {lib_name(package) for package in metadata["packages"]} - {None}
    # As in the wrapper, an entry is the name of a crate or a prefix of it.
    return [
        f"{WRAPPER}: `{entry}` in {name} matches no crate, remove or rename it"
        for name in LISTS
        for entry in parse_list(source, name)
        if not any(lib.startswith(entry) for lib in libs)
    ]


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    metadata = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"],
        cwd=root,
        check=True,
        stdout=subprocess.PIPE,
    ).stdout
    errors = check((root / WRAPPER).read_text(), json.loads(metadata))
    for error in errors:
        print(error, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
