#!/usr/bin/env bash
# Validate non-admin STREAM + source-table visibility coupling in system.columns and
# information_schema.columns across both Optimized (bounded DB filter) and Preloaded (LIKE scan) paths.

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
DROP DATABASE IF EXISTS ee_st_col_vis_db;
DROP USER IF EXISTS ee_st_col_analyst;
DROP ROLE IF EXISTS ee_st_col_analyst_role;
DROP ROLE IF EXISTS ee_st_col_owner_role;
"
}

cleanup
trap cleanup EXIT

bendsql_connect_root_null <<'SQL'
CREATE ROLE ee_st_col_owner_role;
CREATE ROLE ee_st_col_analyst_role;
CREATE USER ee_st_col_analyst IDENTIFIED BY 'password' WITH DEFAULT_ROLE = 'ee_st_col_analyst_role';
GRANT ROLE ee_st_col_analyst_role TO USER ee_st_col_analyst;

CREATE DATABASE ee_st_col_vis_db;
GRANT OWNERSHIP ON ee_st_col_vis_db.* TO ROLE ee_st_col_owner_role;

CREATE TABLE ee_st_col_vis_db.t_vis (id INT, val VARCHAR);
CREATE TABLE ee_st_col_vis_db.t_hidden (secret_id INT, secret_payload VARCHAR);
CREATE STREAM ee_st_col_vis_db.st_vis ON TABLE ee_st_col_vis_db.t_vis;
CREATE STREAM ee_st_col_vis_db.st_hidden_src ON TABLE ee_st_col_vis_db.t_hidden;

-- Grant analyst SELECT on st_vis + its source table t_vis, AND on st_hidden_src WITHOUT t_hidden.
-- st_hidden_src's source columns must NOT be exposed in either Optimized or Preloaded mode.
GRANT SELECT ON ee_st_col_vis_db.t_vis TO ROLE ee_st_col_analyst_role;
GRANT SELECT ON ee_st_col_vis_db.st_vis TO ROLE ee_st_col_analyst_role;
GRANT SELECT ON ee_st_col_vis_db.st_hidden_src TO ROLE ee_st_col_analyst_role;
SQL

echo "=== 1. Optimized bounded-DB scan ==="
run_user ee_st_col_analyst "SELECT table, name FROM system.columns WHERE database = 'ee_st_col_vis_db' ORDER BY table, name;"
run_user ee_st_col_analyst "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'ee_st_col_vis_db';"

echo "=== 2. Preloaded unbounded LIKE scan ==="
run_user ee_st_col_analyst "SELECT database, table, count(*) FROM system.columns WHERE database LIKE 'ee_st_col_%' GROUP BY 1, 2 ORDER BY 1, 2;"
