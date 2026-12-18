#!/usr/bin/env bash
# The sources and subqueries of a DML statement are read like a query: they need SELECT.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

run_user() {
	printf '%s\n' "$1" | bendsql_connect_user dml_source_user password -A --output tsv --quote-style=never
}

# Prints the result, or "error: <code>".
check() {
	local output
	if output=$(run_user "$1" 2>&1); then
		printf '%s\n' "$output"
	else
		echo "error: $(sed -n 's/.*QueryFailed: \[\([0-9]*\)\].*/\1/p' <<<"$output" | head -1)"
	fi
}

cleanup() {
	bendsql_connect_root_null --query="
DROP DATABASE IF EXISTS dml_source_db;
DROP USER IF EXISTS dml_source_user;
DROP STAGE IF EXISTS dml_source_stage;
"
}

cleanup
trap cleanup EXIT
bendsql_connect_root_null --query="
CREATE DATABASE dml_source_db;
CREATE TABLE dml_source_db.secret(a INT, v STRING);
INSERT INTO dml_source_db.secret VALUES (1, 'top');
CREATE TABLE dml_source_db.target(a INT, v STRING);
INSERT INTO dml_source_db.target VALUES (1, 'old');
CREATE STAGE dml_source_stage;
CREATE USER dml_source_user IDENTIFIED BY 'password';
GRANT INSERT, UPDATE, DELETE ON dml_source_db.target TO dml_source_user;
"
bendsql_connect_root_null --query="COPY INTO @dml_source_stage FROM (SELECT 1 AS a, 'staged' AS v) FILE_FORMAT = (TYPE = PARQUET)"

echo "== without SELECT on the sources"
check "MERGE INTO dml_source_db.target t USING dml_source_db.secret s ON t.a = s.a WHEN MATCHED THEN UPDATE SET t.v = s.v"
check "MERGE INTO dml_source_db.target t USING (SELECT * FROM dml_source_db.secret) s ON t.a = s.a WHEN NOT MATCHED THEN INSERT (a, v) VALUES (s.a, s.v)"
check "UPDATE dml_source_db.target SET v = s.v FROM dml_source_db.secret s WHERE target.a = s.a"
check "UPDATE dml_source_db.target SET v = 'x' WHERE a IN (SELECT a FROM dml_source_db.secret)"
check "DELETE FROM dml_source_db.target WHERE a IN (SELECT a FROM dml_source_db.secret)"
check "MERGE INTO dml_source_db.target t USING (SELECT a, v FROM @dml_source_stage (FILE_FORMAT => 'PARQUET')) s ON t.a = s.a WHEN MATCHED THEN UPDATE SET t.v = s.v"
# Reading the target itself in a source needs SELECT on it too.
check "MERGE INTO dml_source_db.target t USING dml_source_db.target s ON t.a = s.a WHEN MATCHED THEN UPDATE SET t.v = s.v"

echo "== the target alone needs no SELECT"
check "UPDATE dml_source_db.target SET v = 'new' WHERE a = 1"
check "DELETE FROM dml_source_db.target WHERE v = 'none'"

echo "== with SELECT on the sources"
bendsql_connect_root_null --query="
GRANT SELECT ON dml_source_db.secret TO dml_source_user;
GRANT SELECT ON dml_source_db.target TO dml_source_user;
GRANT READ ON STAGE dml_source_stage TO dml_source_user;
"
check "MERGE INTO dml_source_db.target t USING dml_source_db.secret s ON t.a = s.a WHEN MATCHED THEN UPDATE SET t.v = s.v"
check "UPDATE dml_source_db.target SET v = s.v FROM dml_source_db.secret s WHERE target.a = s.a"
check "DELETE FROM dml_source_db.target WHERE a IN (SELECT a FROM dml_source_db.secret)"
check "MERGE INTO dml_source_db.target t USING (SELECT a, v FROM @dml_source_stage (FILE_FORMAT => 'PARQUET')) s ON t.a = s.a WHEN NOT MATCHED THEN INSERT (a, v) VALUES (s.a, s.v)"
check "SELECT a, v FROM dml_source_db.target ORDER BY a"
