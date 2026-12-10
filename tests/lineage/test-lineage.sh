#!/bin/bash

set -e

export STORAGE_TYPE=s3
export STORAGE_S3_BUCKET=testbucket
export STORAGE_S3_ROOT=admin
export STORAGE_S3_ENDPOINT_URL=http://127.0.0.1:9900
export STORAGE_S3_ACCESS_KEY_ID=minioadmin
export STORAGE_S3_SECRET_ACCESS_KEY=minioadmin
export STORAGE_ALLOW_INSECURE=true

BUILD_PROFILE="${BUILD_PROFILE:-debug}"
SCRIPT_PATH="$(cd "$(dirname "$0")" >/dev/null 2>&1 && pwd)"
REPO_ROOT="$(cd "$SCRIPT_PATH/../.." && pwd)"
ICEBERG_COMPOSE_FILE="$REPO_ROOT/tests/sqllogictests/scripts/docker-compose-iceberg-tpch.yml"
iceberg_services_started=false

source "$SCRIPT_PATH/lineage_sqllogic.sh"

cleanup() {
    killall -9 databend-query || true
    killall -9 databend-meta || true
    if [ "$iceberg_services_started" = true ]; then
        docker compose -f "$ICEBERG_COMPOSE_FILE" down || true
    fi
}

start_iceberg_services() {
    echo "Starting Iceberg REST test services"
    iceberg_services_started=true
    docker compose -f "$ICEBERG_COMPOSE_FILE" up -d rustfs mc rest

    for _ in {1..60}; do
        if curl -fsS http://127.0.0.1:9002/health/ready >/dev/null \
            && curl -fsS http://127.0.0.1:8181/v1/config >/dev/null \
            && docker compose -f "$ICEBERG_COMPOSE_FILE" exec -T mc \
                /usr/bin/mc stat rustfs/iceberg-tpch >/dev/null 2>&1; then
            echo "Iceberg REST test services are ready"
            return 0
        fi
        sleep 1
    done

    echo "Iceberg REST test services did not become ready"
    docker compose -f "$ICEBERG_COMPOSE_FILE" logs rustfs mc rest || true
    return 1
}

execute_query() {
    local port="$1"
    local sql="$2"

    curl -fsS -u root: -XPOST "http://localhost:${port}/v1/query" \
        -H 'Content-Type: application/json' \
        -d "$(jq -nc --arg sql "$sql" '{sql: $sql, pagination: {wait_time_secs: 10}}')"
}

wait_for_lineage() {
    local sql="$1"
    local description="$2"
    local response=""

    for _ in {1..60}; do
        response=$(execute_query 8000 "$sql")
        if [ "$(echo "$response" | jq -r '.state')" = "Succeeded" ] \
            && [ "$(echo "$response" | jq -r '.data[0][0] // 0')" -eq 1 ] 2>/dev/null; then
            return 0
        fi
        sleep 1
    done

    echo "$description was not transformed within 60 seconds"
    echo "$response"
    return 1
}

trap cleanup EXIT
cd "$REPO_ROOT"

echo "Cleaning up previous lineage test runs"
cleanup
rm -rf ./.databend
mkdir -p ./.databend/config
start_iceberg_services

for node in 1 2 3; do
    cp "./scripts/ci/deploy/config/databend-meta-node-${node}.toml" \
        "./.databend/config/databend-meta-node-${node}.toml"
    cat ./tests/lineage/config/history_log_storage.toml \
        >> "./.databend/config/databend-meta-node-${node}.toml"
done

cp ./scripts/ci/deploy/config/databend-query-node-1.toml \
    ./.databend/config/databend-query-node-1.toml
cat ./tests/lineage/config/lineage.toml \
    >> ./.databend/config/databend-query-node-1.toml
# Private tasks run only on node 1, so task bodies execute with lineage enabled. They need no
# cloud control service.
sed -i '/^cloud_control_grpc_server_address/d' ./.databend/config/databend-query-node-1.toml
printf '\n' >>./.databend/config/databend-query-node-1.toml
cat ./tests/task/private_task.toml >>./.databend/config/databend-query-node-1.toml

# Node 2 intentionally has no lineage configuration. Views created through its HTTP port
# model objects that predate lineage capture while both nodes continue to share the same Meta.
cp ./scripts/ci/deploy/config/databend-query-node-2.toml \
    ./.databend/config/databend-query-node-2.toml

echo "Starting Meta HA cluster"
nohup ./target/${BUILD_PROFILE}/databend-meta \
    -c ./.databend/config/databend-meta-node-1.toml >./.databend/meta-1.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 30 --port 9191
sleep 1
nohup ./target/${BUILD_PROFILE}/databend-meta \
    -c ./.databend/config/databend-meta-node-2.toml >./.databend/meta-2.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 30 --port 28202
sleep 1
nohup ./target/${BUILD_PROFILE}/databend-meta \
    -c ./.databend/config/databend-meta-node-3.toml >./.databend/meta-3.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 30 --port 28302
sleep 1

echo "Starting lineage-enabled query node on port 8000"
nohup env RUST_BACKTRACE=1 ./target/${BUILD_PROFILE}/databend-query \
    -c ./.databend/config/databend-query-node-1.toml \
    --internal-enable-sandbox-tenant >./.databend/query-1.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 50 --port 8000

echo "Starting lineage-disabled query node on port 8002"
nohup env RUST_BACKTRACE=1 ./target/${BUILD_PROFILE}/databend-query \
    -c ./.databend/config/databend-query-node-2.toml \
    --internal-enable-sandbox-tenant >./.databend/query-2.out 2>&1 &
python3 scripts/ci/wait_tcp.py --timeout 50 --port 8002

run_lineage_suite legacy 8002
run_lineage_suite setup 8000

# setup/11 starts private tasks. Wait for one executed run and one run skipped by its WHEN
# condition before the readiness sentinel, so their lineage, if any, is ingested before it.
wait_for_lineage \
    "SELECT (count(*) > 0)::UInt8 FROM system_task.task_run WHERE task_name = 'lineage_history_task_insert' AND state = 'SUCCEEDED'" \
    "Private task run"
wait_for_lineage \
    "SELECT (count(*) > 0)::UInt8 FROM system_task.task_run WHERE task_name = 'lineage_history_task_when_false' AND state = 'SKIPPED'" \
    "Skipped private task run"
suspend_response=$(execute_query 8000 "ALTER TASK lineage_history_task_when_false SUSPEND")
if [ "$(echo "$suspend_response" | jq -r '.state')" != "Succeeded" ]; then
    echo "Failed to suspend the skipped private task"
    echo "$suspend_response"
    exit 1
fi

# A nested statement names the top-level query that query_history records. Capture the id of an
# outer EXECUTE IMMEDIATE, which the sqllogic runner cannot, and wait for its nested edge.
parent_response=$(execute_query 8000 \
    "EXECUTE IMMEDIATE \$\$ BEGIN INSERT INTO lineage_history_nested.parent_dst SELECT a FROM lineage_history_nested.src; RETURN 1; END; \$\$")
if [ "$(echo "$parent_response" | jq -r '.state')" != "Succeeded" ]; then
    echo "Failed to run the parent query of a nested statement"
    echo "$parent_response"
    exit 1
fi
parent_query_id=$(echo "$parent_response" | jq -r '.id')
wait_for_lineage \
    "SELECT count(*) FROM system_history.lineage_history WHERE target_database = 'lineage_history_nested' AND target_name = 'parent_dst' AND query_info['parent_query_id']::STRING = '$parent_query_id' AND query_info['query_id']::STRING <> '$parent_query_id'" \
    "Nested statement parent query id"

sentinel_response=$(execute_query 8000 \
    "INSERT INTO lineage_history_readiness.dst SELECT a FROM lineage_history_readiness.src")
if [ "$(echo "$sentinel_response" | jq -r '.state')" != "Succeeded" ]; then
    echo "Failed to write lineage readiness sentinel"
    echo "$sentinel_response"
    exit 1
fi
sentinel_query_id=$(echo "$sentinel_response" | jq -r '.id')
wait_for_lineage \
    "SELECT count(*) FROM system_history.lineage_history WHERE source_database = 'lineage_history_readiness' AND source_name = 'src' AND target_database = 'lineage_history_readiness' AND target_name = 'dst' AND lineage_kind = 'DML' AND query_info['query_id']::STRING = '$sentinel_query_id'" \
    "Lineage readiness sentinel"

run_lineage_suite refresh 8000
wait_for_lineage \
    "SELECT count(*) FROM system_history.lineage_history WHERE target_database = 'lineage_history_legacy' AND target_name = 'legacy_view' AND lineage_kind = 'CREATE_VIEW' AND query_info['backfilled_at'] IS NOT NULL" \
    "Refreshed legacy View lineage"
wait_for_lineage \
    "SELECT count(*) FROM system_history.lineage_history WHERE target_database = 'lineage_history_legacy' AND target_name = 'legacy_mv' AND lineage_kind = 'CREATE_MATERIALIZED_VIEW' AND query_info['backfilled_at'] IS NOT NULL" \
    "Refreshed legacy materialized view lineage"
wait_for_lineage \
    "SELECT count(*) FROM system_history.lineage_history WHERE target_database = 'lineage_history_legacy' AND target_name = 'legacy_dt' AND lineage_kind = 'CREATE_DYNAMIC_TABLE' AND query_info['backfilled_at'] IS NOT NULL" \
    "Refreshed legacy dynamic table lineage"

# Lineage keeps log_history as its source table, but system history is off, so user queries
# must not read it. Lineage itself kept transforming above, so internal jobs still can.
expect_failed_query() {
    local sql="$1"
    local expected="$2"
    local settings="${3:-}"
    local response

    [ -n "$settings" ] || settings='{}'
    response=$(curl -fsS -u root: -XPOST "http://localhost:8000/v1/query" \
        -H 'Content-Type: application/json' \
        -d "$(jq -nc --arg sql "$sql" --argjson settings "$settings" \
            '{sql: $sql, session: {settings: $settings}, pagination: {wait_time_secs: 10}}')")
    if [ "$(echo "$response" | jq -r '.state')" != "Failed" ] \
        || ! echo "$response" | jq -r '.error.message' | grep -q "$expected"; then
        echo "Expected '$sql' to fail with '$expected'"
        echo "$response"
        exit 1
    fi
}
expect_failed_query "SELECT count(*) FROM system_history.log_history" "is invisible"
expect_failed_query "CREATE TABLE lineage_history_readiness.log_clone CLONE system_history.log_history" \
    "is invisible" '{"enable_experimental_clone_table": "1"}'
# REPORT ISSUE captures logs while planning, which must not count as an internal history job.
expect_failed_query "REPORT ISSUE SELECT count(*) FROM system_history.log_history" \
    "Plan statement Export Not Supported"

bash ./tests/lineage/test_external_catalog_fields.sh
run_lineage_suite check 8000

echo "All lineage tests completed successfully"
