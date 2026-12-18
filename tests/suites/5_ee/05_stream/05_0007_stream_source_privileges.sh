#!/usr/bin/env bash

# Creating or reading a stream requires SELECT on its base table. Creating a stream that turns
# change tracking on also requires ALTER on the base table.
set -euo pipefail
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

user_sql() {
	printf '%s\n' "$1" | bendsql_connect_user stream_priv_user 123 --quote-style=never "${@:2}"
}

# Expects a permission error for privilege `$2` on the base table.
expect_denied() {
	local output
	if output=$(user_sql "$1" --output null 2>&1); then
		echo "Unexpected success: $1"
		exit 1
	fi
	if ! grep -q "\[1063\].*privilege \[$2\] is required on 'default'.'stream_priv_src'.'t'" <<<"$output"; then
		echo "Unexpected error for $1: $output"
		exit 1
	fi
}

# The base table lives in another database, so grants on the stream database do not make it
# visible.
bendsql_connect_root_null <<SQL
drop database if exists stream_priv;
drop database if exists stream_priv_src;
drop user if exists stream_priv_user;
drop role if exists stream_priv_role;
create database stream_priv;
create database stream_priv_src;
create table stream_priv_src.t(a int);
create table stream_priv.sink(a int);
create role stream_priv_role;
create user stream_priv_user identified by '123' with default_role = 'stream_priv_role';
grant role stream_priv_role to stream_priv_user;
grant create on stream_priv.* to role stream_priv_role;
grant select on system.statistics to role stream_priv_role;
grant insert, update, delete on stream_priv.sink to role stream_priv_role;
SQL

expect_denied "create stream stream_priv.s on table stream_priv_src.t" Select
echo "create stream requires source SELECT"

# A temporary table, which its session reads without grants, is rejected as temporary.
if output=$(user_sql "create temp table stream_priv.tmp(a int); create stream stream_priv.tmp_s on table stream_priv.tmp" --output null 2>&1); then
	echo "Unexpected success: create stream on a temporary table"
	exit 1
fi
if ! grep -q '\[2733\].*is temporary' <<<"$output"; then
	echo "Unexpected error for create stream on a temporary table: $output"
	exit 1
fi
echo "create stream on a temporary table is rejected as temporary"

bendsql_connect_root_null <<SQL
grant select on stream_priv_src.t to role stream_priv_role;
SQL
expect_denied "create stream stream_priv.s on table stream_priv_src.t" Alter
echo "turning change tracking on requires source ALTER"

bendsql_connect_root_null <<SQL
grant alter on stream_priv_src.t to role stream_priv_role;
SQL
user_sql "create stream stream_priv.s on table stream_priv_src.t" --output null
echo "create stream with source SELECT and ALTER"

bendsql_connect_root_null <<SQL
revoke alter on stream_priv_src.t from role stream_priv_role;
SQL
user_sql "create stream stream_priv.s2 on table stream_priv_src.t" --output null
echo "create stream with source SELECT once change tracking is on"
# The role that creates a stream owns it, as for a table.
echo "show grants on table stream_priv.s" | bendsql_connect_root | cut -f1,5

bendsql_connect_root_null <<SQL
insert into stream_priv_src.t values (1);
revoke select on stream_priv_src.t from role stream_priv_role;
SQL
# Owning a stream is not enough: every read of it reads the base table.
expect_denied "select a from stream_priv.s" Select
expect_denied "select a from stream_priv.s with consume" Select
expect_denied "insert into stream_priv.sink select a from stream_priv.s" Select
expect_denied "merge into stream_priv.sink t using (select a from stream_priv.s) x on t.a = x.a when not matched then insert (a) values (x.a)" Select
expect_denied "desc stream_priv.s" Select
echo "stream reads require source SELECT"
user_sql "select table, column_name from system.statistics where database = 'stream_priv' order by table, column_name"
user_sql "select count(*) from system.columns where database = 'stream_priv' and table = 's'"

bendsql_connect_root_null <<SQL
grant select on stream_priv_src.t to role stream_priv_role;
SQL
user_sql "select a from stream_priv.s"
user_sql "desc stream_priv.s" | cut -f1,2
user_sql "select count(*) from system.statistics where database = 'stream_priv' and table = 's'"
user_sql "select count(*) from system.columns where database = 'stream_priv' and table = 's'"
user_sql "insert into stream_priv.sink select a from stream_priv.s" --output null
user_sql "select count(*) from stream_priv.s"

# s and s2 share a source in stream_priv_src. s3's source, the sink, is visible only
# through its ownership once the database grant is revoked.
bendsql_connect_root_null <<SQL
revoke insert, update, delete on stream_priv.sink from role stream_priv_role;
grant ownership on stream_priv.sink to role stream_priv_role;
SQL
user_sql "create stream stream_priv.s3 on table stream_priv.sink" --output null
bendsql_connect_root_null <<SQL
revoke create on stream_priv.* from role stream_priv_role;
SQL
check_columns() {
	user_sql "select table, name from system.columns where database = 'stream_priv' order by table, name"
	# lower() is not pushed down, so this query loads all ownerships.
	user_sql "select table, name from system.columns where lower(database) = 'stream_priv' order by table, name"
}
check_columns
bendsql_connect_root_null <<SQL
grant ownership on stream_priv.sink to role account_admin;
SQL
check_columns
user_sql "drop stream stream_priv.s3" --output null

# Renaming the base table keeps the grant, which follows its ID.
bendsql_connect_root_null <<SQL
alter table stream_priv_src.t rename to t2;
SQL
user_sql "select count(*) from stream_priv.s2"

# A grant on the database of the base table is enough too.
bendsql_connect_root_null <<SQL
revoke select on stream_priv_src.t2 from role stream_priv_role;
grant select on stream_priv_src.* to role stream_priv_role;
SQL
user_sql "select count(*) from stream_priv.s2"

# The owner can drop its streams without DROP on the database, even after the base table is dropped.
bendsql_connect_root_null <<SQL
drop table stream_priv_src.t2;
SQL
user_sql "drop stream stream_priv.s" --output null
user_sql "drop stream stream_priv.s2" --output null
echo "the owner drops its streams"
echo "select count(*) from system.streams where database = 'stream_priv'" | bendsql_connect_root

bendsql_connect_root_null <<SQL
drop database stream_priv;
drop database stream_priv_src;
drop user stream_priv_user;
drop role stream_priv_role;
SQL
