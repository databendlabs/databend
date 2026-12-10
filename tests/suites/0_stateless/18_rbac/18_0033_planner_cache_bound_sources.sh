#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export TEST_USER_PASSWORD="password"
export USER_A_CONNECT="bendsql_connect_user pc_user_a password -A --quote-style=never"
export USER_B_CONNECT="bendsql_connect_user pc_user_b password -A --quote-style=never"

run_root_sql "
drop user if exists pc_user_a;
drop user if exists pc_user_b;
drop database if exists pc_db;

create database pc_db;
create table pc_db.t(a int);
insert into pc_db.t values (1);
create user pc_user_a identified by '$TEST_USER_PASSWORD';
create user pc_user_b identified by '$TEST_USER_PASSWORD';
grant select on pc_db.t to pc_user_a;
grant select on pc_db.t to pc_user_b;
"

echo "copy into @~/pc_0032/ from (select 'stage of a') file_format = (type = csv)" | $USER_A_CONNECT >/dev/null

echo "=== @~ is the stage of the user who runs the statement ==="
for connect in "$USER_A_CONNECT" "$USER_B_CONNECT"; do
	echo "select s.\$1, t.a from @~/pc_0032/ (file_format => 'csv') s, pc_db.t t" | $connect
	echo "--"
done

echo "remove @~/pc_0032/" | $USER_A_CONNECT >/dev/null

echo "=== a SQL table function is bound from its current definition ==="
for v in v1 v2; do
	run_root_sql "
create or replace function pc_udtf() returns table (v string) as \$\$ select '$v' \$\$;
select * from pc_udtf(), pc_db.t;
"
done

run_root_sql "
drop user if exists pc_user_a;
drop user if exists pc_user_b;
drop database if exists pc_db;
drop function if exists pc_udtf;
"
