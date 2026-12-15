#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

echo "create user if not exists vacuum_index_user identified by 'test'" | bendsql_connect_root
echo "create or replace database vacuum_index_privilege_check" | bendsql_connect_root
echo "create table vacuum_index_privilege_check.t(v int)" | bendsql_connect_root

# Vacuuming dropped index data requires SUPER, like VACUUM DROP TABLE.
for func in fuse_vacuum_drop_inverted_index fuse_vacuum_drop_aggregating_index; do
	echo "=== ${func} ==="
	echo "select count(*) from ${func}()" | bendsql_connect_user vacuum_index_user test -A
	echo "select count(*) from ${func}('vacuum_index_privilege_check', 't')" | bendsql_connect_user vacuum_index_user test -A
	echo "select count(*) from ${func}('vacuum_index_privilege_check', 't')" | bendsql_connect_root
done

echo "drop database vacuum_index_privilege_check" | bendsql_connect_root
echo "drop user vacuum_index_user" | bendsql_connect_root

exit 0
