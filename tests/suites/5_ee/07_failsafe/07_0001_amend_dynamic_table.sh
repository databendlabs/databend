#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

# A dynamic table in a database with default external storage is stored there,
# not on the internal storage of its source, and can be recovered by fail-safe.

echo "DROP DATABASE IF EXISTS test_failsafe_dt" | bendsql_connect_root
echo "DROP DATABASE IF EXISTS test_failsafe_dt_src" | bendsql_connect_root

echo "CREATE OR REPLACE CONNECTION test_amend_dt_conn STORAGE_TYPE = 's3' access_key_id = 'minioadmin' secret_access_key = 'minioadmin' endpoint_url = 'http://127.0.0.1:9900'" | bendsql_connect_root

echo "CREATE OR REPLACE STAGE test_amend_dt_stage URL = 's3://testbucket/test_amend_dt/' CONNECTION = (connection_name = 'test_amend_dt_conn')" | bendsql_connect_root

echo "CREATE DATABASE test_failsafe_dt_src" | bendsql_connect_root
echo "CREATE TABLE test_failsafe_dt_src.src(a INT)" | bendsql_connect_root
echo "INSERT INTO test_failsafe_dt_src.src SELECT * FROM numbers(11)" | bendsql_connect_root_null

echo "CREATE DATABASE test_failsafe_dt OPTIONS (DEFAULT_STORAGE_CONNECTION = 'test_amend_dt_conn', DEFAULT_STORAGE_PATH = 's3://testbucket/test_amend_dt/')" | bendsql_connect_root

echo "CREATE DYNAMIC TABLE test_failsafe_dt.dt AS SELECT a FROM test_failsafe_dt_src.src" | bendsql_connect_root

echo "INSERT INTO test_failsafe_dt_src.src SELECT * FROM numbers(11)" | bendsql_connect_root_null
echo "REFRESH DYNAMIC TABLE test_failsafe_dt.dt" | bendsql_connect_root

echo "dynamic table is stored externally, source is not"
echo "SELECT name, storage_param LIKE 's3 | bucket=testbucket,root=/test_amend_dt/%' FROM system.tables WHERE database IN ('test_failsafe_dt', 'test_failsafe_dt_src') ORDER BY name" | bendsql_connect_root

echo "remove @test_amend_dt_stage" | bendsql_connect_root

echo "check dynamic table is corrupted"
echo "SELECT * FROM test_failsafe_dt.dt" | bendsql_connect_root 2>&1 | grep "NotFound" | wc -l

echo "call system\$fuse_amend('test_failsafe_dt', 'dt')" | bendsql_connect_root

echo "verify that dynamic table restored"
echo "SELECT sum(a) FROM test_failsafe_dt.dt" | bendsql_connect_root

echo "DROP DATABASE IF EXISTS test_failsafe_dt" | bendsql_connect_root
echo "DROP DATABASE IF EXISTS test_failsafe_dt_src" | bendsql_connect_root
echo "DROP STAGE IF EXISTS test_amend_dt_stage" | bendsql_connect_root
echo "DROP CONNECTION IF EXISTS test_amend_dt_conn" | bendsql_connect_root
