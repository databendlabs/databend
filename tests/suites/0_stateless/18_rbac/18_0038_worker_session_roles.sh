#!/usr/bin/env bash
# Distributed workers honor SET ROLE and SET SECONDARY ROLES from the coordinator session
# for execution-time privilege checks (read_file, nextval), and revalidate a revoked
# current_role under SECONDARY ROLES ALL inside a reused EXECUTE IMMEDIATE session.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

run_user() {
	local user="$1"
	local sql="$2"
	printf '%s\n' "$sql" | bendsql_connect_user "$user" password -A --output tsv --quote-style=never
}

check() {
	local user="$1"
	local sql="$2"
	local output
	if output=$(run_user "$user" "$sql" 2>&1); then
		printf '%s\n' "$output"
	else
		echo "error: $(sed -n 's/.*QueryFailed: \[\([0-9]*\)\].*/\1/p' <<<"$output" | head -1)"
	fi
}

cleanup() {
	bendsql_connect_root_null --query="
UNSET GLOBAL enable_experimental_sequence_privilege_check;
DROP DATABASE IF EXISTS worker_roles_db;
DROP USER IF EXISTS worker_roles_user;
DROP USER IF EXISTS worker_roles_script_user;
DROP ROLE IF EXISTS worker_roles_wide;
DROP ROLE IF EXISTS worker_roles_narrow;
DROP ROLE IF EXISTS worker_roles_parent;
DROP ROLE IF EXISTS worker_roles_child;
DROP STAGE IF EXISTS worker_roles_wide_stage;
DROP STAGE IF EXISTS worker_roles_narrow_stage;
DROP SEQUENCE IF EXISTS worker_roles_wide_seq;
DROP SEQUENCE IF EXISTS worker_roles_narrow_seq;
"
}

cleanup
trap cleanup EXIT

bendsql_connect_root_null --query="
SET GLOBAL enable_experimental_sequence_privilege_check = 1;
CREATE DATABASE worker_roles_db;
CREATE TABLE worker_roles_db.t_dist(id INT, narrow_path STRING, wide_path STRING);
CREATE STAGE worker_roles_narrow_stage;
CREATE STAGE worker_roles_wide_stage;
CREATE SEQUENCE worker_roles_narrow_seq;
CREATE SEQUENCE worker_roles_wide_seq;
CREATE ROLE worker_roles_wide;
CREATE ROLE worker_roles_narrow;
CREATE ROLE worker_roles_parent;
CREATE ROLE worker_roles_child;
GRANT SELECT ON worker_roles_db.t_dist TO ROLE worker_roles_narrow;
GRANT READ ON STAGE worker_roles_narrow_stage TO ROLE worker_roles_narrow;
GRANT OWNERSHIP ON SEQUENCE worker_roles_narrow_seq TO ROLE worker_roles_narrow;
GRANT READ ON STAGE worker_roles_wide_stage TO ROLE worker_roles_wide;
GRANT OWNERSHIP ON SEQUENCE worker_roles_wide_seq TO ROLE worker_roles_wide;
CREATE USER worker_roles_user IDENTIFIED BY 'password' WITH DEFAULT_ROLE = 'worker_roles_wide';
GRANT ROLE worker_roles_wide TO worker_roles_user;
GRANT ROLE worker_roles_narrow TO worker_roles_user;
GRANT SELECT ON worker_roles_db.t_dist TO ROLE worker_roles_parent;
GRANT SUPER, GRANT ON *.* TO ROLE worker_roles_child;
GRANT ROLE worker_roles_child TO ROLE worker_roles_parent;
CREATE USER worker_roles_script_user IDENTIFIED BY 'password';
GRANT ROLE worker_roles_parent TO worker_roles_script_user;
"

bendsql_connect_root_null --query="
COPY INTO @worker_roles_narrow_stage/a.csv FROM (SELECT 'narrow-ok') FILE_FORMAT = (TYPE = CSV) SINGLE = true;
COPY INTO @worker_roles_wide_stage/b.csv FROM (SELECT 'wide-ok') FILE_FORMAT = (TYPE = CSV) SINGLE = true;
"

narrow_file=$(bendsql_connect_root --output tsv --query="LIST @worker_roles_narrow_stage" | awk -F '\t' 'NR==1 {print $1}')
wide_file=$(bendsql_connect_root --output tsv --query="LIST @worker_roles_wide_stage" | awk -F '\t' 'NR==1 {print $1}')

# Multiple inserts produce multiple segments so cluster mode distributes scan fragments.
for i in 1 2 3 4 5 6 7 8; do
	bendsql_connect_root_null --query="INSERT INTO worker_roles_db.t_dist VALUES ($i, '@worker_roles_narrow_stage/${narrow_file}', '@worker_roles_wide_stage/${wide_file}')"
done

echo "== SET ROLE narrow + SECONDARY ROLES NONE"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES NONE; SELECT count(), sum(length(read_file(narrow_path))) > 0 FROM worker_roles_db.t_dist;"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES NONE; SELECT count(nextval(worker_roles_narrow_seq)) FROM worker_roles_db.t_dist;"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES NONE; SELECT read_file(wide_path) FROM worker_roles_db.t_dist;"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES NONE; SELECT nextval(worker_roles_wide_seq) FROM worker_roles_db.t_dist;"

echo "== SET ROLE narrow + SECONDARY ROLES wide"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES worker_roles_wide; SELECT count(), sum(length(read_file(wide_path))) > 0 FROM worker_roles_db.t_dist;"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES worker_roles_wide; SELECT count(nextval(worker_roles_wide_seq)) FROM worker_roles_db.t_dist;"

echo "== SET ROLE narrow + SECONDARY ROLES ALL"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES ALL; SELECT count(), sum(length(read_file(wide_path))) > 0 FROM worker_roles_db.t_dist;"
check worker_roles_user "SET ROLE worker_roles_narrow; SET SECONDARY ROLES ALL; SELECT count(nextval(worker_roles_wide_seq)) FROM worker_roles_db.t_dist;"

echo "== EXECUTE IMMEDIATE revoking current child role under SECONDARY ROLES ALL"
check worker_roles_script_user "
EXECUTE IMMEDIATE \$\$
BEGIN
    SET ROLE worker_roles_child;
    REVOKE ROLE worker_roles_child FROM ROLE worker_roles_parent;
    LET res RESULTSET := (SELECT count() FROM worker_roles_db.t_dist);
    RETURN TABLE(res);
END;
\$\$;
"
