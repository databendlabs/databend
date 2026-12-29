#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export TEST_USER_PASSWORD="password"
export TEST_USER_CONNECT="bendsql_connect_user grantees_0035_visible password -A"

run_root_sql "
drop user if exists grantees_0035_visible;
drop user if exists grantees_0035_hidden;
drop role if exists grantees_0035_shared;
drop role if exists grantees_0035_visible_role;
drop role if exists grantees_0035_hidden_role;
create role grantees_0035_shared;
create role grantees_0035_visible_role;
create role grantees_0035_hidden_role;
grant role grantees_0035_shared to role grantees_0035_visible_role;
grant role grantees_0035_shared to role grantees_0035_hidden_role;
create user grantees_0035_visible identified by '$TEST_USER_PASSWORD';
create user grantees_0035_hidden identified by '$TEST_USER_PASSWORD';
grant role grantees_0035_shared to grantees_0035_visible;
grant role grantees_0035_visible_role to grantees_0035_visible;
grant role grantees_0035_shared to grantees_0035_hidden;
grant role grantees_0035_hidden_role to grantees_0035_hidden;
"

echo "=== without global GRANT: only the current user and its available roles ==="
echo "show grants of role grantees_0035_shared" | $TEST_USER_CONNECT | sort

echo "=== without global GRANT: a role the user does not hold has no visible grantee ==="
echo "show grants of role grantees_0035_hidden_role" | $TEST_USER_CONNECT

echo "=== with global GRANT: every grantee ==="
run_root_sql "grant grant on *.* to user grantees_0035_visible"
echo "show grants of role grantees_0035_shared" | $TEST_USER_CONNECT | sort

run_root_sql "
drop user if exists grantees_0035_visible;
drop user if exists grantees_0035_hidden;
drop role if exists grantees_0035_shared;
drop role if exists grantees_0035_visible_role;
drop role if exists grantees_0035_hidden_role;
"
