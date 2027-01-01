#!/bin/bash
# Copyright 2022 The Databend Authors.
# SPDX-License-Identifier: Apache-2.0.
#
# Shared SQL polling helpers for private task integration tests. Polling at
# sub-second intervals eliminates multi-minute static sleeps while reporting
# the last observed query result if a condition times out.

check_response_error() {
    local response="$1"
    local error_msg
    error_msg=$(echo "$response" | jq -r 'if .state == "Failed" then .error.message else empty end')

    if [ -n "$error_msg" ]; then
        echo "[Test Error] $error_msg" >&2
        exit 1
    fi
}

query_sql_with_auth() {
    local auth="$1"
    local sql="$2"
    local extra_header="${3:-}"

    if [ -n "$extra_header" ]; then
        curl -s -u "$auth" -XPOST "http://localhost:8000/v1/query" \
            -H "$extra_header" \
            -H 'Content-Type: application/json' \
            -d "$(jq -nc --arg sql "$sql" '{sql: $sql}')"
    else
        curl -s -u "$auth" -XPOST "http://localhost:8000/v1/query" \
            -H 'Content-Type: application/json' \
            -d "$(jq -nc --arg sql "$sql" '{sql: $sql}')"
    fi
}

# Poll `sql` every 0.25s up to `timeout_sec` until `.data` (compact JSON) matches `expected_json`.
wait_sql_data() {
    local auth="$1"
    local sql="$2"
    local expected="$3"
    local timeout_sec="${4:-25}"
    local extra_header="${5:-}"
    local max_attempts=$((timeout_sec * 4))
    local response=""
    local actual=""

    for ((attempt = 1; attempt <= max_attempts; attempt++)); do
        response=$(query_sql_with_auth "$auth" "$sql" "$extra_header")
        check_response_error "$response"
        actual=$(echo "$response" | jq -c '.data')
        if [ "$actual" = "$expected" ]; then
            return 0
        fi
        sleep 0.25
    done

    echo "❌ Timed out after ${timeout_sec}s waiting for SQL result" >&2
    echo "SQL     : $sql" >&2
    echo "Expected: $expected" >&2
    echo "Actual  : $actual" >&2
    exit 1
}

# Poll `sql` every 0.25s up to `timeout_sec` until `.data[0][0]` (integer) >= `min_value`.
wait_sql_scalar_ge() {
    local auth="$1"
    local sql="$2"
    local min_value="$3"
    local timeout_sec="${4:-25}"
    local extra_header="${5:-}"
    local max_attempts=$((timeout_sec * 4))
    local response=""
    local actual="0"

    for ((attempt = 1; attempt <= max_attempts; attempt++)); do
        response=$(query_sql_with_auth "$auth" "$sql" "$extra_header")
        check_response_error "$response"
        actual=$(echo "$response" | jq -r '.data[0][0] // "0"')
        if [[ "$actual" =~ ^-?[0-9]+$ ]] && [ "$actual" -ge "$min_value" ]; then
            return 0
        fi
        sleep 0.25
    done

    echo "❌ Timed out after ${timeout_sec}s waiting for scalar >= ${min_value}" >&2
    echo "SQL   : $sql" >&2
    echo "Actual: $actual" >&2
    exit 1
}

# Wait until all runs matching `task_filter_sql` have finished recording `completed_at` and the
# wall-clock second has advanced past `max(completed_at)`, because `system_task.task_run` stores
# `completed_at` at whole-second granularity when ordering parent/child `AFTER` runs.
wait_past_task_completion_second() {
    local auth="$1"
    local task_filter_sql="$2"
    local timeout_sec="${3:-10}"
    wait_sql_scalar_ge "$auth" \
        "SELECT if(count_if(state IN ('SCHEDULED', 'EXECUTING')) = 0 AND (max(completed_at) IS NULL OR max(completed_at) < date_trunc('second', now())), 1, 0) FROM system_task.task_run WHERE ${task_filter_sql}" \
        1 "$timeout_sec"
}
