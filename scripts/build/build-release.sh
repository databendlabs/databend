#!/bin/bash
# Copyright 2020-2021 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.

set -e

SCRIPT_PATH="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"
cd "$SCRIPT_PATH/../.." || exit

echo "Build(RELEASE) start..."
BINS=(databend-query databend-meta databend-metactl databend-metabench)
DEST_ROOT="${CARGO_TARGET_DIR:-target}"
BIN_OUT_DIR="${DEST_ROOT}/release"
TARGET_ARGS=()

if [[ "$(uname -s)" == "Linux" && -f "scripts/build/databend_rustc_wrapper.rs" ]]; then
	if [[ "${DATABEND_DISABLE_SELECTIVE_LTO:-}" == "1" ]]; then
		export CARGO_TARGET_DIR="${DEST_ROOT}/full-lto"
	fi
	TARGET_ROOT="${CARGO_TARGET_DIR:-${DEST_ROOT}}"
	WRAPPER_DIR="${TARGET_ROOT}/databend-tools"
	WRAPPER_BIN="${WRAPPER_DIR}/databend-rustc-wrapper"
	mkdir -p "${WRAPPER_DIR}" "${TARGET_ROOT}/thinlto-cache"
	if [[ ! -x "${WRAPPER_BIN}" || "scripts/build/databend_rustc_wrapper.rs" -nt "${WRAPPER_BIN}" ]]; then
		rustc --edition=2021 -O scripts/build/databend_rustc_wrapper.rs -o "${WRAPPER_BIN}.$$"
		mv -f "${WRAPPER_BIN}.$$" "${WRAPPER_BIN}"
	fi
	if [[ "${RUSTC_WRAPPER:-}" != *"databend-rustc-wrapper"* ]]; then
		if [[ -n "${RUSTC_WRAPPER:-}" && -z "${DATABEND_INNER_SCCACHE:-}" ]]; then
			export DATABEND_INNER_SCCACHE="${RUSTC_WRAPPER}"
		fi
		export RUSTC_WRAPPER="${WRAPPER_BIN}"
	fi
	export DATABEND_THINLTO_CACHE_DIR="${DATABEND_THINLTO_CACHE_DIR:-${TARGET_ROOT}/thinlto-cache}"
	HOST_TRIPLE="$(rustc -vV | sed -n 's/^host: //p')"
	if [[ -n "${HOST_TRIPLE}" ]]; then
		TARGET_ARGS=(--target "${HOST_TRIPLE}")
		BIN_OUT_DIR="${TARGET_ROOT}/${HOST_TRIPLE}/release"
	else
		BIN_OUT_DIR="${TARGET_ROOT}/release"
	fi
fi

cargo build "${TARGET_ARGS[@]}" --bin=databend-query --bin=databend-meta --bin=databend-metactl --bin=databend-metabench --release

DEST_RELEASE_DIR="${DEST_ROOT}/release"
if [[ "${BIN_OUT_DIR}" != "${DEST_RELEASE_DIR}" ]]; then
	mkdir -p "${DEST_RELEASE_DIR}"
	for bin in "${BINS[@]}"; do
		src="${BIN_OUT_DIR}/${bin}"
		dst="${DEST_RELEASE_DIR}/${bin}"
		rm -f "${dst}"
		ln "${src}" "${dst}" 2>/dev/null || cp -f "${src}" "${dst}"
	done
fi
echo "All done..."
