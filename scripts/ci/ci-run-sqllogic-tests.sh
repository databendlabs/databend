#!/bin/bash
# Copyright 2020-2021 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.

set -e

source ./scripts/ci/ci-run-sqllogic-common.sh

export STORAGE_ALLOW_INSECURE=true
query_args=()

if [ "${1:-}" = "query" ]; then
	export SPILL_SPILL_LOCAL_DISK_PATH=''
	cat <<EOF >>./scripts/ci/deploy/config/databend-query-node-1.toml
[spill.storage]
type = "s3"

[spill.storage.s3]
bucket = "spillbucket"
root = "admin"
endpoint_url = "http://127.0.0.1:9900"
access_key_id = "minioadmin"
secret_access_key = "minioadmin"
allow_insecure = true
EOF
elif [ "${1:-}" = "external_storage_policy" ]; then
	query_args=("${@:2}" --storage-allowed-external-schemes s3 --storage-inline-location-roles inline_location_user)
elif [ "${1:-}" = "tpch" ]; then
	# Spill to a local directory, the only local storage left. The tpch suite has the
	# spill tests that do not pin whether spill is local or remote.
	export SPILL_SPILL_LOCAL_DISK_PATH=''
	cat <<EOF >>./scripts/ci/deploy/config/databend-query-node-1.toml
[spill.storage]
type = "fs"

[spill.storage.fs]
data_path = "./.databend/spill_data"
EOF
fi

echo "Starting standalone DatabendQuery and DatabendMeta"
./scripts/ci/deploy/databend-query-standalone.sh "${query_args[@]}"

TEST_HANDLERS=${TEST_HANDLERS:-"mysql,http"}
TEST_PARALLEL=${TEST_PARALLEL:-8}
BUILD_PROFILE=${BUILD_PROFILE:-debug}

echo "Starting databend-sqllogic tests"
if [ -n "${1:-}" ]; then
	sqllogic_filter "$1"
else
	sqllogic_filter temp-table
	target/${BUILD_PROFILE}/databend-sqllogictests "${SQLLOGIC_FILTER[@]}" --enable_sandbox --parallel ${TEST_PARALLEL} ${TEST_EXT_ARGS}
	sqllogic_filter standalone-all
fi
target/${BUILD_PROFILE}/databend-sqllogictests "${SQLLOGIC_FILTER[@]}" --handlers ${TEST_HANDLERS} --enable_sandbox --parallel ${TEST_PARALLEL} ${TEST_EXT_ARGS}

echo "Checking query logs for duplicate query_id entries"
python3 scripts/ci/ci-check-query-log-duplicates.py .databend/logs_1/query-details
