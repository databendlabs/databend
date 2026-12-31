#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export TEST_USER_PASSWORD="password"
USERS_API="http://${QUERY_MYSQL_HANDLER_HOST}:${QUERY_HTTP_HANDLER_PORT}/v1/users"
PLAIN="users_api_0036_plain:${TEST_USER_PASSWORD}"
TEMP_ADMIN="users_api_0036_temp_admin:${TEST_USER_PASSWORD}"
NEW_USER='{"name": "users_api_0036_created", "auth_type": "double_sha1_password", "auth_string": "password"}'

cleanup() {
	run_root_sql "
drop user if exists users_api_0036_plain;
drop user if exists users_api_0036_temp_admin;
drop user if exists users_api_0036_created;
"
}

# Users of other tests may exist in the tenant: only list the ones of this test.
list_users() {
	curl -s -u "$1" "$USERS_API" |
		jq -r '[.users[].name | select(startswith("users_api_0036_"))] | sort | join(",")'
}

get_status() {
	curl -s -o /dev/null -w "%{http_code}\n" -u "$1" "$USERS_API"
}

post_status() {
	curl -s -o /dev/null -w "%{http_code}\n" -u "$1" -XPOST "$USERS_API" \
		-H 'Content-Type: application/json' -d "$NEW_USER"
}

cleanup
run_root_sql "
create user users_api_0036_plain identified by '$TEST_USER_PASSWORD';
create user users_api_0036_temp_admin identified by '$TEST_USER_PASSWORD' with must_change_password = true;
grant role account_admin to users_api_0036_temp_admin;
"

echo "=== GET without global GRANT: only the caller ==="
list_users "$PLAIN"

echo "=== GET with global GRANT: every user ==="
list_users "root:"

echo "=== POST without account_admin is forbidden ==="
post_status "$PLAIN"

echo "=== MUST_CHANGE_PASSWORD: GET and POST are forbidden ==="
get_status "$TEMP_ADMIN"
post_status "$TEMP_ADMIN"

echo "=== POST as account_admin ==="
post_status "root:"
list_users "root:"

cleanup
