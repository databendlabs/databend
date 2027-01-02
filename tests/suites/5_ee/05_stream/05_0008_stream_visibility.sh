#!/usr/bin/env bash

# Stream visibility through database grants, stream grants and ownership, with and without
# name filters. SHOW STREAMS and DESC STREAM share this listing code.
set -euo pipefail
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

cleanup() {
	bendsql_connect_root_null <<SQL
drop database if exists ssv_db;
drop database if exists ssv_src;
drop user if exists ssv_user;
drop role if exists ssv_r_db;
drop role if exists ssv_r_tbl;
drop role if exists ssv_r_own;
drop role if exists ssv_r_usage;
SQL
}

cleanup
trap cleanup EXIT
bendsql_connect_root_null <<SQL
create database ssv_src;
create table ssv_src.t1(a int) change_tracking = true;
create database ssv_db;
create stream ssv_db.s1 on table ssv_src.t1;
create stream ssv_db.s2 on table ssv_src.t1;
create stream ssv_src.s on table ssv_src.t1;
insert into ssv_src.t1 values (1);
create role ssv_r_db;
create role ssv_r_tbl;
create role ssv_r_own;
create role ssv_r_usage;
create user ssv_user identified by '123';
grant role ssv_r_db to ssv_user;
grant role ssv_r_tbl to ssv_user;
grant role ssv_r_own to ssv_user;
grant role ssv_r_usage to ssv_user;
grant select on ssv_db.* to role ssv_r_db;
grant select on ssv_db.s1 to role ssv_r_tbl;
grant ownership on ssv_db.s2 to role ssv_r_tbl;
grant ownership on ssv_src.* to role ssv_r_own;
grant usage on ssv_db.* to role ssv_r_usage;
SQL

for role in ssv_r_db ssv_r_tbl ssv_r_own; do
	echo "-- $role"
	bendsql_connect_user ssv_user 123 --quote-style=never <<SQL
set role $role;
set secondary roles none;
select 'all', database, name, owner, has_data from system.streams where database like 'ssv%' order by database, name;
select 'db', database, name from system.streams where database in ('ssv_db', 'ssv_src') order by database, name;
select 'by_name', name, owner from system.streams where database = 'ssv_db' and name = 's2';
select 'owned_db', name from system.streams where database = 'ssv_src' and name = 's';
SQL
done

echo "-- show streams secondary roles"
if output=$(bendsql_connect_user ssv_user 123 --quote-style=never 2>&1 <<SQL
set role ssv_r_own;
set secondary roles none;
show streams from ssv_db;
SQL
); then
	echo "Unexpected success: show streams from ssv_db"
	exit 1
fi
echo "$output" | grep -o '\[1063\].*'
bendsql_connect_user ssv_user 123 --quote-style=never <<SQL
set role ssv_r_usage;
set secondary roles none;
show streams from ssv_db;
select 'usage_ok';
set role ssv_r_own;
set secondary roles all;
show streams from ssv_db;
SQL
