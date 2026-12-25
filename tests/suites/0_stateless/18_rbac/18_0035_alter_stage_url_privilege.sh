#!/usr/bin/env bash
# Moving a stage to another location needs ownership of the stage or SUPER:
# READ and WRITE only grant the current location.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

user=alter_stage_user_0035
role=alter_stage_role_0035
stage=alter_stage_0035
# The checks run before any request is sent, so the location is never contacted.
connection="CONNECTION = (ENDPOINT_URL = 'http://127.0.0.1:9900' ACCESS_KEY_ID = 'k' SECRET_ACCESS_KEY = 'k' REGION = 'us-east-1')"

# Prints ok, or the error code of the statement.
check() {
	local output
	if output=$(printf '%s\n' "$1" | bendsql_connect_user "$user" password --output null 2>&1); then
		echo "ok"
	else
		echo "error $(sed -n 's/.*QueryFailed: \[\([0-9]*\)\].*/\1/p' <<<"$output" | head -1)"
	fi
}

cleanup() {
	bendsql_connect_root_null --query="
DROP STAGE IF EXISTS $stage;
DROP USER IF EXISTS $user;
DROP ROLE IF EXISTS $role;
"
}

cleanup
trap cleanup EXIT
bendsql_connect_root_null --query="
CREATE USER $user IDENTIFIED BY 'password';
CREATE ROLE $role;
GRANT ROLE $role TO USER $user;
CREATE STAGE $stage URL = 's3://testbucket/18_0035/a/' $connection;
GRANT READ, WRITE ON STAGE $stage TO ROLE $role;
"

echo "== READ and WRITE"
check "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/b/' $connection"
check "ALTER STAGE $stage SET COMMENT = 'moved'"

echo "== SUPER"
bendsql_connect_root_null --query="ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/b/' $connection"
echo "ok"

echo "== OWNERSHIP"
bendsql_connect_root_null --query="GRANT OWNERSHIP ON STAGE $stage TO ROLE $role"
check "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/c/' $connection"
