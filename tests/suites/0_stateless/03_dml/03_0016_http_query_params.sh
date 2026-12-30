#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

echo "=== positional ? params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT ?, ?, ?", "params": [42, "hello", true], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== exact numeric params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT ?, ?, ?, typeof(?) = typeof(1.50)", "params": [12345678901234567.89, 18446744073709551617, -9223372036854775809, 1.50], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

# Fractional parameters bind as decimals like SQL literals, so division keeps
# the decimal scale; clients that need floating-point arithmetic cast to DOUBLE.
echo "=== decimal division params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT ? / ?", "params": [1.0, 3.0], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== DOUBLE cast params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT CAST(? AS DOUBLE) / CAST(? AS DOUBLE)", "params": [1.0, 3.0], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== positional params in CASE follow SQL order ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT CASE WHEN ? = 1 THEN ? WHEN ? = 2 THEN ? ELSE 0 END", "params": [1, 10, 2, 20], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== binding precedes AVG rewrite ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT CAST(AVG(?) AS INT) FROM numbers(3)", "params": [10], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== named :name params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT :age, :name", "params": {"age": 30, "name": "Alice"}, "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== null and bool params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT ?, ?", "params": [null, false], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== insert with params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "CREATE TABLE IF NOT EXISTS t_params_test(a INT, b VARCHAR, c BOOLEAN) ENGINE=Memory"}' > /dev/null

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "INSERT INTO t_params_test VALUES (?, ?, ?)", "params": [1, "row1", true], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "INSERT INTO t_params_test VALUES (?, ?, ?)", "params": [2, "row2", false], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM t_params_test ORDER BY a", "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== where clause with params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM t_params_test WHERE a = ? AND b = ?", "params": [1, "row1"], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

# Issue #20775: drivers often send numeric bounds as strings. Their SQL
# comparison semantics must not be replaced by lexicographic range checks.
echo "=== numeric column ranges with string params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "CREATE OR REPLACE TABLE t_range_params_test(id INT, n INT, f DOUBLE)", "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "INSERT INTO t_range_params_test VALUES (1, 9, 9.5), (2, 10, 10), (3, 50, 50)", "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT id FROM t_range_params_test WHERE n >= ? AND n <= ? ORDER BY id", "params": ["9", "10"], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== numeric column ranges with numeric params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT id FROM t_range_params_test WHERE n >= ? AND n <= ? ORDER BY id", "params": [9, 10], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== double column ranges with string params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT id FROM t_range_params_test WHERE f >= ? AND f <= ? ORDER BY id", "params": ["9.5", "10"], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "DROP TABLE t_range_params_test", "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error'

echo "=== sql injection prevention ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT ?", "params": ["Robert'"'"'); DROP TABLE t_params_test;--"], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT COUNT(*) FROM t_params_test", "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

echo "=== backward compatibility (no params) ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT 1", "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.data, .error'

curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "DROP TABLE IF EXISTS t_params_test"}' > /dev/null

echo "=== error: not enough params ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT ?, ?", "params": [42], "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error.code'

echo "=== error: missing named param ==="
curl -s -u root: -XPOST "http://localhost:8000/v1/query" \
  --header 'Content-Type: application/json' \
  -d '{"sql": "SELECT :name", "params": {"age": 30}, "pagination": {"wait_time_secs": 6}}' \
  | jq -r '.error.code'
