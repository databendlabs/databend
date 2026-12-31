#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Checks the crate lists of scripts/build/databend_rustc_wrapper.rs, which decide how each crate of
# a release build is optimized, against the dependency graph:
#
# - every entry matches a crate, so that a renamed or removed crate does not leave the list behind;
# - every third-party crate that a per-row execution crate depends on directly is either in a list
#   or in COMPILED_FOR_SIZE below, so that a new kernel is not compiled for size unnoticed.

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

WRAPPER = "scripts/build/databend_rustc_wrapper.rs"
CORE, HOT, CONTROL_PLANE = (
    "CORE_EXACT_OR_PREFIX",
    "HOT_NATIVE_EXACT_OR_PREFIX",
    "CONTROL_PLANE",
)

# The service crates depend on the whole control plane.
NOT_PER_ROW = "databend_query"

# Third-party dependencies of the per-row crates that are compiled for size: no per-row work, or
# only generic and inlined code, which is optimized with the crate that uses it.
COMPILED_FOR_SIZE: set[str] = {
    "anyerror",
    "async_backtrace",
    "async_channel",
    "bincode",
    "bytemuck",
    "comfy_table",
    "concurrent_queue",
    "either",
    "enquote",
    "enumflags2",
    "fastrace",
    "futures",
    "hickory_resolver",
    "hyper_util",
    "inferno",
    "inventory",
    "itertools",
    "libc",
    "log",
    "micromarshal",
    "num_cpus",
    "num_traits",
    "opendal",
    "parking_lot",
    "perf_event",
    "petgraph",
    "pin_project_lite",
    "pprof",
    "procfs",
    "prometheus_client",
    "prometheus_parse",
    "recursive",
    "reqwest",
    "reqwest_hickory_resolver",
    "rustix",
    "rustls",
    "self_cell",
    "semver",
    "serde",
    "state",
    "terminal_size",
    "thiserror",
    "tikv_jemalloc_ctl",
    "tokio",
    "tonic",
    "typetag",
    "unicode_segmentation",
    "zerocopy",
}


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


def is_control_plane(entry: str, lib: str) -> bool:
    """As `is_control_plane_crate` of the wrapper: only some entries are prefixes."""
    is_prefix = entry.endswith("_") or entry == "databend_meta"
    return lib == entry or (is_prefix and lib.startswith(entry))


def check(source: str, metadata: dict, compiled_for_size: set[str]) -> list[str]:
    core = parse_list(source, CORE)
    optimized = core + parse_list(source, HOT)
    names = {package["id"]: lib_name(package) for package in metadata["packages"]}
    libs = {name for name in names.values() if name}

    stale = [e for e in optimized if not any(lib.startswith(e) for lib in libs)]
    stale += [
        entry
        for entry in parse_list(source, CONTROL_PLANE)
        if not any(is_control_plane(entry, lib) for lib in libs)
    ]
    errors = [
        f"{WRAPPER}: `{entry}` matches no crate, remove or rename it"
        for entry in stale
    ]

    members = set(metadata["workspace_members"])
    users: dict[str, str] = {}
    for node in metadata["resolve"]["nodes"]:
        user = names[node["id"]]
        if node["id"] not in members or user is None or user.startswith(NOT_PER_ROW):
            continue
        if not user.startswith(tuple(core)):
            continue
        for dep in node["deps"]:
            name = names[dep["pkg"]]
            is_normal = any(kind["kind"] is None for kind in dep["dep_kinds"])
            if name and is_normal and not name.startswith("databend_"):
                users.setdefault(name, user)

    size = {name for name in users if not name.startswith(tuple(optimized))}
    errors += [
        f"`{name}`, a dependency of `{users[name]}`, is compiled for size: add it to {HOT} in "
        f"{WRAPPER} if it processes rows, else to COMPILED_FOR_SIZE in {Path(__file__).name}"
        for name in sorted(size - compiled_for_size)
    ]
    errors += [
        f"{Path(__file__).name}: remove `{name}` from COMPILED_FOR_SIZE, it no longer applies"
        for name in sorted(compiled_for_size - size)
    ]
    return errors


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    metadata = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked"],
        cwd=root,
        check=True,
        stdout=subprocess.PIPE,
    ).stdout
    source = (root / WRAPPER).read_text()
    errors = check(source, json.loads(metadata), COMPILED_FOR_SIZE)
    for error in errors:
        print(error, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
