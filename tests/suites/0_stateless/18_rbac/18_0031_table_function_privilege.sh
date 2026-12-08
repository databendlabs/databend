#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export TEST_USER_PASSWORD="password"
export DENIED_USER_CONNECT="bendsql_connect_user tf_denied password -A"
export TABLE_OWNER_CONNECT="bendsql_connect_user tf_table_owner password -A"
export DB_OWNER_CONNECT="bendsql_connect_user tf_db_owner password -A"
export SUPER_USER_CONNECT="bendsql_connect_user tf_super password -A"

run_denied() {
	echo "$1" | $DENIED_USER_CONNECT 2>&1
}

run_root_sql "
drop user if exists tf_denied;
drop user if exists tf_table_owner;
drop user if exists tf_db_owner;
drop user if exists tf_super;
drop role if exists tf_table_owner_role;
drop role if exists tf_db_owner_role;
drop database if exists tf_priv;

create user tf_denied identified by '$TEST_USER_PASSWORD';
create user tf_table_owner identified by '$TEST_USER_PASSWORD';
create user tf_db_owner identified by '$TEST_USER_PASSWORD';
create user tf_super identified by '$TEST_USER_PASSWORD';
create role tf_table_owner_role;
create role tf_db_owner_role;

create database tf_priv;
create table tf_priv.t(id int);
create table tf_priv.t_owned(id int);

grant ownership on tf_priv.t_owned to role tf_table_owner_role;
grant role tf_table_owner_role to tf_table_owner;
alter user tf_table_owner with default_role = 'tf_table_owner_role';
grant ownership on tf_priv.* to role tf_db_owner_role;
grant role tf_db_owner_role to tf_db_owner;
alter user tf_db_owner with default_role = 'tf_db_owner_role';
grant super on *.* to tf_super;
"

echo "=== system table named after a table function ==="
run_denied "select count(*) from system.task_history"
run_denied "desc system.task_history"
run_denied "select count(*) from numbers(3)"

echo "=== vacuum table functions without privilege ==="
run_denied "select * from fuse_vacuum2('tf_priv', 't')"
run_denied "select * from fuse_vacuum2()"
run_denied "call system\$fuse_vacuum2('tf_priv', 't')"
run_denied "select * from fuse_vacuum_temporary_table()"
run_denied "select * from fuse_vacuum_drop_aggregating_index('tf_priv', 't')"
run_denied "select * from fuse_vacuum_drop_aggregating_index()"
run_denied "select * from fuse_vacuum_drop_inverted_index('tf_priv', 't')"
run_denied "select * from fuse_vacuum_drop_inverted_index()"
run_denied "set variable n = (select count(*) from fuse_vacuum_drop_inverted_index('tf_priv', 't'))"

echo "=== table owner ==="
echo "select count(*) from fuse_vacuum_drop_aggregating_index('tf_priv', 't_owned')" | $TABLE_OWNER_CONNECT
echo "select * from fuse_vacuum_drop_inverted_index('tf_priv', 't')" | $TABLE_OWNER_CONNECT 2>&1

echo "=== db owner ==="
echo "select count(*) from fuse_vacuum_drop_aggregating_index('tf_priv', 't')" | $DB_OWNER_CONNECT

echo "=== super ==="
echo "select count(*) from fuse_vacuum_drop_aggregating_index('tf_priv', 't')" | $SUPER_USER_CONNECT
echo "select count(*) from fuse_vacuum_temporary_table()" | $SUPER_USER_CONNECT

run_root_sql "
drop user if exists tf_denied;
drop user if exists tf_table_owner;
drop user if exists tf_db_owner;
drop user if exists tf_super;
drop role if exists tf_table_owner_role;
drop role if exists tf_db_owner_role;
drop database if exists tf_priv;
"
