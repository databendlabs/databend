#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

run() {
	echo "$1" | bendsql_connect_root 2>&1 | grep -o '\[[0-9]*\][^.]*'
}

run_root_sql "
drop user if exists 'kseq@corp';
drop role if exists kseq_role;
create role kseq_role;
create user 'kseq@corp' identified by 'password';
"

echo "=== names with %40 or %27 cannot be created ==="
run "create user 'kseq%40corp' identified by 'password'"
run "create user if not exists 'kseq%40corp' identified by 'password'"
run "create or replace user 'kseq%40corp' identified by 'password'"
run "create user 'kseq%27o' identified by 'password'"

echo "=== statements on such a name do not reach another user ==="
run "grant role kseq_role to 'kseq%40corp'"
run "alter user 'kseq%40corp' identified by 'password2'"
run "desc user 'kseq%40corp'"
run "drop user 'kseq%40corp'"
run "drop user if exists 'kseq%40corp'"
echo "select name, roles from system.users where name like 'kseq%' order by name" | bendsql_connect_root

run_root_sql "
drop user if exists 'kseq@corp';
drop role if exists kseq_role;
"
