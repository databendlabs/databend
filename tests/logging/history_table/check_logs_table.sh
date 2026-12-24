#!/bin/bash

set -e

# Source query IDs from setup script
if [ -z "$QUERY_ID" ]; then
    echo "Error: Query IDs not set. Run setup_test_data.sh first."
    echo "Usage: source setup_test_data.sh && ./check_logs_table.sh"
    exit 1
fi

execute_query() {
  local sql="$1"
  curl -s -u root: -XPOST "http://localhost:8000/v1/query" -H 'Content-Type: application/json' -d "{\"sql\": \"$sql\", \"pagination\": {\"wait_time_secs\": 10}}"
}

check_query_log() {
  local test_name=$1
  local query_id=$2
  local check_query=$3
  local expected_result=$4

  local full_sql_query="$check_query"

  if [ -n "$query_id" ] && [ "$query_id" != "null" ]; then
    full_sql_query+=" query_id = '$query_id'"
  fi

  echo "$full_sql_query"
  response=$(execute_query "$full_sql_query")

  result=$(echo "$response" | jq -r '.data[0][0]' | tr -d '"')
  if [ "$result" != "$expected_result" ]; then
    echo "Log table test #$test_name failed, Result: $result, Expected: $expected_result"
    exit 1
  else
    echo "Log table test #$test_name passed, Result: $result, Expected: $expected_result"
  fi
}

check_log_history_integrity() {
  local known_query_ids="'$QUERY_ID', '$CREATE_QUERY_ID', '$CREATE_VIEW_QUERY_ID', '$INSERT_QUERY_ID', '$SELECT_QUERY_ID'"

  local duplicate_query="SELECT count(*) FROM (SELECT query_id, target, message FROM system_history.log_history WHERE query_id IN ($known_query_ids) AND target IN ('databend::log::query', 'databend::log::profile', 'databend::log::access') GROUP BY query_id, target, message HAVING count(*) > 1)"
  check_query_log "integrity-duplicates" null "$duplicate_query" "0"

  local missing_query="SELECT count(*) FROM (SELECT '$QUERY_ID' AS query_id, 'databend::log::query' AS target, 2 AS expected_count UNION ALL SELECT '$CREATE_QUERY_ID', 'databend::log::query', 2 UNION ALL SELECT '$CREATE_VIEW_QUERY_ID', 'databend::log::query', 2 UNION ALL SELECT '$INSERT_QUERY_ID', 'databend::log::query', 2 UNION ALL SELECT '$SELECT_QUERY_ID', 'databend::log::query', 2 UNION ALL SELECT '$QUERY_ID', 'databend::log::profile', 1 UNION ALL SELECT '$SELECT_QUERY_ID', 'databend::log::profile', 1 UNION ALL SELECT '$CREATE_QUERY_ID', 'databend::log::access', 1 UNION ALL SELECT '$INSERT_QUERY_ID', 'databend::log::access', 1 UNION ALL SELECT '$SELECT_QUERY_ID', 'databend::log::access', 1) AS expected LEFT JOIN (SELECT query_id, target, count(*) AS actual_count FROM system_history.log_history WHERE query_id IN ($known_query_ids) AND target IN ('databend::log::query', 'databend::log::profile', 'databend::log::access') GROUP BY query_id, target) AS actual ON expected.query_id = actual.query_id AND expected.target = actual.target WHERE coalesce(actual.actual_count, 0) != expected.expected_count"
  check_query_log "integrity-missing" null "$missing_query" "0"
}


# Basic log table tests
check_query_log "basic-1" "$QUERY_ID" "SELECT count(*) FROM system_history.log_history WHERE target = 'databend::log::profile' and" "1"

check_query_log "basic-2" "$QUERY_ID" "SELECT count(*) FROM system_history.profile_history WHERE" "1"

check_query_log "basic-3" "$QUERY_ID" "SELECT count(*) FROM system_history.log_history WHERE target = 'databend::log::query' and" "2"

check_query_log "basic-4" "$QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE" "1"

check_query_log "basic-6" "$SELECT_QUERY_ID" "SELECT count(*) FROM system_history.access_history WHERE" "1"

# Access history tests
check_query_log "basic-7" "$CREATE_QUERY_ID" "SELECT object_modified_by_ddl[0]['object_name'] FROM system_history.access_history WHERE" "default.default.t"

check_query_log "basic-8" "$INSERT_QUERY_ID" "SELECT objects_modified[0]['object_name'] FROM system_history.access_history WHERE" "default.default.t"

check_query_log "basic-9" "$SELECT_QUERY_ID" "SELECT base_objects_accessed[0]['object_name'] FROM system_history.access_history WHERE" "default.default.t"

check_query_log "basic-10" "$CREATE_VIEW_QUERY_ID" "select query_text from system_history.query_history where" "CREATE VIEW v AS SELECT a FROM t"

check_query_log "basic-11" null "SELECT count(*) FROM system_history.login_history WHERE session_id = '$SELECT_SESSION_ID' " "1"

check_query_log "resource-1" "$SELECT_QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE resource_usage IS NOT NULL AND resource_usage['read_count']::UInt64 > 0 AND resource_usage['read_bytes']::UInt64 > 0 AND resource_usage['read_duration_ms'] IS NOT NULL AND resource_usage['cpu_time_ms'] IS NOT NULL AND resource_usage['wait_time_ms'] IS NOT NULL AND" "1"

check_query_log "resource-2" "$INSERT_QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE resource_usage IS NOT NULL AND resource_usage['write_count']::UInt64 > 0 AND resource_usage['write_bytes']::UInt64 > 0 AND resource_usage['write_duration_ms'] IS NOT NULL AND resource_usage['cpu_time_ms'] IS NOT NULL AND resource_usage['wait_time_ms'] IS NOT NULL AND" "1"

# scan_io_bytes / written_io_bytes are the per-query IoStats read through the
# HTTP handler path; they must see the block IO of the select / insert above.
check_query_log "io-bytes-1" "$SELECT_QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE scan_io_bytes > 0 AND" "1"

check_query_log "io-bytes-2" "$INSERT_QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE written_io_bytes > 0 AND" "1"

check_query_log "resource-3" null "SELECT count(*) FROM (SELECT parse_json(message) AS m FROM system_history.log_history WHERE target = 'databend::log::query' AND query_id = '$SELECT_QUERY_ID') WHERE m['log_type'] = 1 AND m['resource_usage'] IS NOT NULL AND m['resource_usage']['list_count'] IS NOT NULL AND m['resource_usage']['cpu_time_ms'] IS NOT NULL AND m['resource_usage']['wait_time_ms'] IS NOT NULL" "1"

check_query_log "udf-1" "$UDF_QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE resource_usage['external_server_request_count']::UInt64 > 0 AND resource_usage['external_server_retry_count']::UInt64 = 0 AND" "1"

check_query_log "udf-2" "$UDF_RETRY_QUERY_ID" "SELECT concat(resource_usage['external_server_request_count']::String, '/', resource_usage['external_server_retry_count']::String) FROM system_history.query_history WHERE" "2/1"

check_query_log "udf-3" "$SELECT_QUERY_ID" "SELECT count(*) FROM system_history.query_history WHERE resource_usage['external_server_request_count']::UInt64 = 0 AND resource_usage['external_server_retry_count']::UInt64 = 0 AND" "1"

check_query_log "udf-4" "$UDF_CONNECT_FAILURE_QUERY_ID" "SELECT concat(resource_usage['external_server_request_count']::String, '/', resource_usage['external_server_retry_count']::String) FROM system_history.query_history WHERE" "2/1"

check_log_history_integrity

# Timezone tests - regression test for https://github.com/databendlabs/databend/pull/18059
check_query_log "timezone-1" "$SELECT_QUERY_ID" "settings (timezone='Asia/Shanghai') SELECT DATE_DIFF(hour, timestamp, now()) FROM system_history.log_history WHERE target = 'databend::log::profile' and" "0"

check_query_log "timezone-2" "$SELECT_QUERY_ID" "settings (timezone='Asia/Shanghai') SELECT DATE_DIFF(hour, event_time, now()) FROM system_history.query_history WHERE" "0"

check_query_log "timezone-3" "$SELECT_QUERY_ID" "settings (timezone='Asia/Shanghai') SELECT DATE_DIFF(hour, timestamp, now()) FROM system_history.profile_history WHERE" "0"

check_query_log "timezone-4" null "settings (timezone='Asia/Shanghai') SELECT sum(DATE_DIFF(hour, event_time, now())) FROM system_history.login_history" "0"

check_query_log "timezone-5" "$SELECT_QUERY_ID" "settings (timezone='Asia/Shanghai') SELECT DATE_DIFF(hour, query_start, now()) FROM system_history.access_history WHERE" "0"

# Login history tests
check_query_log "login-1" null "SELECT CASE WHEN count(*) >= 1 THEN 1 ELSE 0 END FROM system_history.login_history WHERE user_name = 'root'" "1"

check_query_log "login-2" null "SELECT CASE WHEN count(*) >= 1 THEN 1 ELSE 0 END FROM system_history.login_history WHERE error_message LIKE 'AuthenticateFailure.%' AND user_name = 'wrong_pass_user'" "1"


echo "All log table tests passed successfully!"
