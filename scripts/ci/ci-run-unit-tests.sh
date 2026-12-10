#!/bin/bash
# Copyright 2020-2021 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.

set -e

SCRIPT_PATH="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"
cd "$SCRIPT_PATH/../../" || exit

echo "Starting unit tests"
# Same test thread stack as CI (.github/actions/test_unit): deeply nested SQL in debug builds
# exceeds the default 2MB and fails with "expression nesting exceeds the available stack space".
env "MACOSX_DEPLOYMENT_TARGET=10.13" "RUST_TEST_THREADS=2" "RUST_MIN_STACK=33554432" cargo nextest run --workspace --no-fail-fast
