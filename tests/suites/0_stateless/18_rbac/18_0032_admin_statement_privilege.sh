#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export TEST_USER_PASSWORD="password"
export DENIED_USER_CONNECT="bendsql_connect_user admin_stmt_denied password -A"
export ALTER_USER_CONNECT="bendsql_connect_user admin_stmt_alter password -A"

run_denied() {
	echo "$1" | $DENIED_USER_CONNECT 2>&1
}

run_root_sql "
drop user if exists admin_stmt_denied;
drop user if exists admin_stmt_alter;
drop user if exists admin_stmt_target;
drop password policy if exists admin_stmt_policy;

create password policy admin_stmt_policy password_history = 1;
create user admin_stmt_denied identified by '$TEST_USER_PASSWORD';
create user admin_stmt_alter identified by '$TEST_USER_PASSWORD';
create user admin_stmt_target identified by 'Target123' with set password policy = 'admin_stmt_policy';
grant alter on *.* to admin_stmt_alter;
"

echo "=== workload group statements need SUPER ==="
run_denied "create workload group admin_stmt_wg with memory_quota = '4GB'"
run_denied "alter workload group admin_stmt_wg set memory_quota = '8GB'"
run_denied "alter workload group admin_stmt_wg unset memory_quota"
run_denied "rename workload group admin_stmt_wg to admin_stmt_wg2"
run_denied "drop workload group admin_stmt_wg"

echo "=== altering another user needs ALTER before the user is read ==="
run_denied "alter user admin_stmt_target identified by 'Target123'"
run_denied "alter user admin_stmt_target identified by 'Wrong123'"
run_denied "alter user admin_stmt_missing identified by 'Wrong123'"

echo "=== altering oneself and ALTER holders are unchanged ==="
echo "alter user admin_stmt_denied identified by '$TEST_USER_PASSWORD'" | $DENIED_USER_CONNECT 2>&1
echo "self alter ok"
echo "alter user admin_stmt_target identified by 'Target123'" | $ALTER_USER_CONNECT 2>&1 | grep -c '\[2215\]'

run_root_sql "
drop user if exists admin_stmt_denied;
drop user if exists admin_stmt_alter;
drop user if exists admin_stmt_target;
drop password policy if exists admin_stmt_policy;
"
