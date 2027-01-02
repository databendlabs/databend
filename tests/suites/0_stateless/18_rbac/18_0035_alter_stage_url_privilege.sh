#!/usr/bin/env bash
# A stage owner can change the URL. A non-owner needs READ, WRITE and SUPER.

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

# The role still does not own the stage. SUPER now permits the same change.
bendsql_connect_root_null --query="GRANT SUPER ON *.* TO ROLE $role"
as_user "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/b/' $connection"

# SUPER alone does not replace the stage's READ and WRITE checks.
bendsql_connect_root_null --query="REVOKE READ, WRITE ON STAGE $stage FROM ROLE $role"
expect_error 1063 "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/c/' $connection"

# Ownership alone suffices, without SUPER or explicit stage grants.
bendsql_connect_root_null --query="
REVOKE SUPER ON *.* FROM ROLE $role;
GRANT OWNERSHIP ON STAGE $stage TO ROLE $role;
"
as_user "ALTER STAGE $stage SET URL = 's3://testbucket/18_0035/c/' $connection"

echo "ok"
