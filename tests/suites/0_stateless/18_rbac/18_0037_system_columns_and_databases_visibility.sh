#!/usr/bin/env bash
# Validate non-admin RBAC visibility & multi-chunk streaming (> 256 tables and > 16 views)
# across system.columns, information_schema.columns, system.tables, system.databases, and
# system.databases_with_history, including ID-based grant deduplication on `system`.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

run_user() {
	local user="$1"
	local sql="$2"
	printf '%s\n' "$sql" | bendsql_connect_user "$user" password -A --output tsv --quote-style=never
}

cleanup() {
	bendsql_connect_root_null --query="
DROP DATABASE IF EXISTS rbac_0037_big_db;
DROP DATABASE IF EXISTS rbac_0037_owned_db;
DROP DATABASE IF EXISTS rbac_0037_dropped_owned_db;
DROP DATABASE IF EXISTS rbac_0037_hidden_db;
DROP DATABASE IF EXISTS rbac_0037_dropped_hidden_db;
DROP USER IF EXISTS rbac_0037_etl_user;
DROP USER IF EXISTS rbac_0037_analyst_user;
DROP ROLE IF EXISTS rbac_0037_etl_role;
DROP ROLE IF EXISTS rbac_0037_analyst_role;
DROP ROLE IF EXISTS rbac_0037_orphan_role;
"
}

cleanup
trap cleanup EXIT

# Build 265 base tables (> TABLE_CHUNK_SIZE = 256) + 18 views (> VIEW_CHUNK_SIZE = 16)
{
	cat <<'SQL'
CREATE ROLE rbac_0037_etl_role;
CREATE ROLE rbac_0037_analyst_role;
CREATE ROLE rbac_0037_orphan_role;
CREATE USER rbac_0037_etl_user IDENTIFIED BY 'password' WITH DEFAULT_ROLE = 'rbac_0037_etl_role';
CREATE USER rbac_0037_analyst_user IDENTIFIED BY 'password' WITH DEFAULT_ROLE = 'rbac_0037_analyst_role';
GRANT ROLE rbac_0037_etl_role TO USER rbac_0037_etl_user;
GRANT ROLE rbac_0037_analyst_role TO USER rbac_0037_analyst_user;

CREATE DATABASE rbac_0037_big_db;
GRANT OWNERSHIP ON rbac_0037_big_db.* TO ROLE rbac_0037_etl_role;
GRANT ALL ON rbac_0037_big_db.* TO ROLE rbac_0037_etl_role;

CREATE DATABASE rbac_0037_owned_db;
GRANT OWNERSHIP ON rbac_0037_owned_db.* TO ROLE rbac_0037_analyst_role;
GRANT ALL ON rbac_0037_owned_db.* TO ROLE rbac_0037_analyst_role;
CREATE TABLE rbac_0037_owned_db.own_t1 (id BIGINT, name VARCHAR);

CREATE DATABASE rbac_0037_dropped_owned_db;
GRANT OWNERSHIP ON rbac_0037_dropped_owned_db.* TO ROLE rbac_0037_analyst_role;
GRANT ALL ON rbac_0037_dropped_owned_db.* TO ROLE rbac_0037_analyst_role;

CREATE DATABASE rbac_0037_hidden_db;
GRANT OWNERSHIP ON rbac_0037_hidden_db.* TO ROLE rbac_0037_orphan_role;
CREATE TABLE rbac_0037_hidden_db.secret_t (secret_col VARCHAR);

CREATE DATABASE rbac_0037_dropped_hidden_db;
GRANT OWNERSHIP ON rbac_0037_dropped_hidden_db.* TO ROLE rbac_0037_etl_role;
SQL

	for i in $(seq -w 1 265); do
		echo "CREATE TABLE rbac_0037_big_db.t_${i} (id INT, val VARCHAR);"
	done
	for i in $(seq -w 1 18); do
		echo "CREATE VIEW rbac_0037_big_db.v_${i} AS SELECT id, upper(val) AS u_val FROM rbac_0037_big_db.t_001;"
	done

	cat <<'SQL'
-- Grant analyst SELECT on 1 base table (t_001), 1 view (v_01), table-level OWNERSHIP on t_260
-- (in chunk 2 > 256), AND an ID-based grant on `system.one` (db_id = 0) to verify `system` is
-- never scanned twice when `get_visibility_database()` yields both name- and ID-based entries.
GRANT SELECT ON rbac_0037_big_db.t_001 TO ROLE rbac_0037_analyst_role;
GRANT SELECT ON rbac_0037_big_db.v_01 TO ROLE rbac_0037_analyst_role;
GRANT OWNERSHIP ON rbac_0037_big_db.t_260 TO ROLE rbac_0037_analyst_role;
GRANT SELECT ON system.one TO ROLE rbac_0037_analyst_role;

DROP DATABASE rbac_0037_dropped_owned_db;
DROP DATABASE rbac_0037_dropped_hidden_db;
DROP ROLE rbac_0037_orphan_role;
SQL
} | bendsql_connect_root_null

echo "=== 1. DB owner non-admin across >256 tables + >16 views (283 objects * 2 cols = 566 cols) ==="
run_user rbac_0037_etl_user "SELECT count(*) FROM system.columns WHERE database = 'rbac_0037_big_db';"
run_user rbac_0037_etl_user "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'rbac_0037_big_db' AND table_name LIKE 't_26%';"
run_user rbac_0037_etl_user "SELECT count(*) FROM (SELECT name FROM system.columns WHERE database = 'rbac_0037_big_db' LIMIT 5);"

echo "=== 2. Partial-grant non-admin in unowned >256-table DB (Optimized mode + chunk-2 table ownership) ==="
run_user rbac_0037_analyst_user "SELECT table, name FROM system.columns WHERE database = 'rbac_0037_big_db' ORDER BY table, name;"
run_user rbac_0037_analyst_user "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'rbac_0037_big_db';"

echo "=== 3. Partial-grant non-admin unbounded scan (Preloaded mode parity across visible DBs, 0 rows from hidden DB) ==="
run_user rbac_0037_analyst_user "SELECT database, table, count(*) FROM system.columns WHERE database LIKE 'rbac_0037_%' GROUP BY 1, 2 ORDER BY 1, 2;"
run_user rbac_0037_analyst_user "SELECT table_schema, count(*) FROM information_schema.columns WHERE table_schema LIKE 'rbac_0037_%' GROUP BY 1 ORDER BY 1;"

echo "=== 4. Non-admin system.databases & system.databases_with_history visibility and owner resolution ==="
run_user rbac_0037_analyst_user "SHOW DATABASES LIKE 'rbac_0037_%';"
run_user rbac_0037_analyst_user "SHOW FULL DATABASES LIKE 'rbac_0037_%';"
run_user rbac_0037_analyst_user "SELECT name, owner, dropped_on IS NOT NULL FROM system.databases_with_history WHERE name LIKE 'rbac_0037_%' ORDER BY name;"

echo "=== 5. Non-admin ID-based grant on system.one (db_id = 0) deduplicates system DB in unfiltered/LIKE Preloaded scans ==="
run_user rbac_0037_analyst_user "SELECT count(*) FROM system.columns WHERE database LIKE 'sys%' AND table = 'one';"
run_user rbac_0037_analyst_user "SELECT count(*) FROM system.tables WHERE database LIKE 'sys%' AND name = 'one';"
run_user rbac_0037_analyst_user "SELECT count(*) FROM information_schema.columns WHERE table_schema LIKE 'sys%' AND table_name = 'one';"
