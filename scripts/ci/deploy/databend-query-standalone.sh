#!/bin/bash
# Copyright 2022 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.

set -e

SCRIPT_PATH="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"
cd "$SCRIPT_PATH/../../.." || exit
BUILD_PROFILE=${BUILD_PROFILE:-debug}

killall databend-query || true
killall databend-meta || true
sleep 1

for bin in databend-query databend-meta; do
	if test -n "$(pgrep $bin)"; then
		echo "The $bin is not killed. force killing."
		killall -9 $bin || true
	fi
done

# Wait for killed process to cleanup resources
sleep 1

echo 'Start databend-meta...'
nohup target/${BUILD_PROFILE}/databend-meta -c scripts/ci/deploy/config/databend-meta-node-1.toml &
echo "Waiting on databend-meta 10 seconds..."
python3 scripts/ci/wait_tcp.py --timeout 30 --port 9191

echo 'Start databend-query...'
query_args=(-c scripts/ci/deploy/config/databend-query-node-1.toml)
if [[ ${ENABLE_SANDBOX_TENANT:-1} == 1 ]]; then
	query_args+=(--internal-enable-sandbox-tenant)
fi
if [[ ${ENABLE_USER_STAGE_INSTANCE_ID:-0} == 1 ]]; then
	query_args+=(--enable-user-stage-instance-id)
fi
nohup target/"${BUILD_PROFILE}"/databend-query "${query_args[@]}" &

echo "Waiting on databend-query 10 seconds..."
python3 scripts/ci/wait_tcp.py --timeout 30 --port 8000
