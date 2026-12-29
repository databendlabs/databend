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

as_user() {
	bendsql_connect_user "$user" password --output null --query="$1"
}

expect_error() {
	local code=$1 sql=$2 output
	if output=$(as_user "$sql" 2>&1); then
		echo "Expected error $code, but succeeded: $sql" >&2
		return 1
	fi
	if [[ $output != *"QueryFailed: [$code]"* ]]; then
		printf 'Expected error %s for %s, got:\n%s\n' "$code" "$sql" "$output" >&2
		return 1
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

# READ + WRITE permit metadata edits, but not a new URL.
expect_error 1063 "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/b/' $connection"
as_user "ALTER STAGE $stage SET COMMENT = 'moved'"

# SUPER and OWNERSHIP each permit a new URL.
bendsql_connect_root_null --query="ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/b/' $connection"
bendsql_connect_root_null --query="GRANT OWNERSHIP ON STAGE $stage TO ROLE $role"
as_user "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/c/' $connection"

echo "ok"
