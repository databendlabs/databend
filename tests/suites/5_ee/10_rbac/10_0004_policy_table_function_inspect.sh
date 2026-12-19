#!/usr/bin/env bash
# Table functions that read a table's storage metadata (block and column statistics, row
# counts, encodings, index and virtual column metadata) need SELECT on the table, ownership
# of the table or its database, or SUPER. On a table with a masking or row access policy the
# metadata describes the values the policies hide, so SELECT is not enough there.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

root_sql() {
	printf '%s\n' "$1" | bendsql_connect_root -A -o null
}

as_user() {
	local user="$1" sql="$2"
	printf '%s\n' "$sql" | bendsql_connect_user "$user" tfp-pass -A -o tsv --quote-style=never
}

expect_denied() {
	local user="$1" sql="$2" reason="${3:-masking or row access policy}" actual
	if actual=$(as_user "$user" "$sql" 2>&1); then
		printf '%s: %s unexpectedly succeeded: <%s>\n' "$user" "$sql" "$actual" >&2
		exit 1
	fi
	if [[ "$actual" != *"[1063]"* || "$actual" != *"$reason"* ]]; then
		printf '%s: %s: expected denial <%s>, got <%s>\n' "$user" "$sql" "$reason" "$actual" >&2
		exit 1
	fi
	echo "$user denied: $sql"
}

expect_allowed() {
	local user="$1" sql="$2" actual
	if ! actual=$(as_user "$user" "$sql" 2>&1); then
		printf '%s: %s failed: <%s>\n' "$user" "$sql" "$actual" >&2
		exit 1
	fi
	echo "$user allowed: $sql"
}

expect_rows() {
	local user="$1" sql="$2" expected="$3" actual
	actual=$(as_user "$user" "$sql")
	if [[ "$actual" != "$expected" ]]; then
		printf '%s: %s: expected <%s>, got <%s>\n' "$user" "$sql" "$expected" "$actual" >&2
		exit 1
	fi
	echo "$user rows: $sql -> $(printf '%s' "$actual" | tr '\n' ' ')"
}

cleanup() {
	# Unbind the policies first: a dropped table still holds its policy bindings.
	for stmt in \
		"alter table tfp_db.masked modify column amount unset masking policy" \
		"alter table tfp_db.restricted drop all row access policies" \
		"drop database if exists tfp_db" \
		"drop masking policy if exists tfp_mask" \
		"drop row access policy if exists tfp_rap" \
		"drop user if exists 'tfp-reader'" \
		"drop user if exists 'tfp-table-owner'" \
		"drop user if exists 'tfp-db-owner'" \
		"drop user if exists 'tfp-nogrant'" \
		"drop role if exists tfp_reader" \
		"drop role if exists tfp_table_owner" \
		"drop role if exists tfp_db_owner" \
		"drop role if exists tfp_nogrant"; do
		printf '%s;\n' "$stmt" | bendsql_connect_root -A -o null >/dev/null 2>&1 || true
	done
}

root_sql "set global enable_experimental_row_access_policy = 1;"
cleanup
root_sql "
create database tfp_db;
create table tfp_db.masked(id int, team string, amount int) cluster by (id);
create table tfp_db.restricted(id int, team string, amount int) cluster by (id);
create table tfp_db.plain(id int, team string, amount int) cluster by (id);
insert into tfp_db.masked values (1, 't0', 100), (2, 't1', 200);
insert into tfp_db.restricted values (1, 't0', 100), (2, 't1', 200);
insert into tfp_db.plain values (1, 't0', 100), (2, 't1', 200);
create masking policy tfp_mask as (val int) returns int -> case when current_role() = 'account_admin' then val else -1 end;
alter table tfp_db.masked modify column amount set masking policy tfp_mask;
create row access policy tfp_rap as (team string) returns boolean -> team = 't0';
alter table tfp_db.restricted add row access policy tfp_rap on (team);
create role tfp_reader;
create role tfp_table_owner;
create role tfp_db_owner;
create role tfp_nogrant;
grant select on tfp_db.* to role tfp_reader;
grant select on tfp_db.* to role tfp_table_owner;
grant ownership on tfp_db.masked to role tfp_table_owner;
grant ownership on tfp_db.restricted to role tfp_table_owner;
grant ownership on tfp_db.* to role tfp_db_owner;
create user 'tfp-reader' identified by 'tfp-pass' with default_role = 'tfp_reader';
create user 'tfp-table-owner' identified by 'tfp-pass' with default_role = 'tfp_table_owner';
create user 'tfp-db-owner' identified by 'tfp-pass' with default_role = 'tfp_db_owner';
grant role tfp_reader to 'tfp-reader';
grant role tfp_table_owner to 'tfp-table-owner';
grant role tfp_db_owner to 'tfp-db-owner';
create user 'tfp-nogrant' identified by 'tfp-pass' with default_role = 'tfp_nogrant';
grant role tfp_nogrant to 'tfp-nogrant';
"

FUNCS=(
	"fuse_block_statistics('tfp_db', 'TBL')"
	"fuse_statistic('tfp_db', 'TBL')"
	"fuse_column('tfp_db', 'TBL')"
	"fuse_block('tfp_db', 'TBL')"
	"fuse_segment('tfp_db', 'TBL')"
	"fuse_snapshot('tfp_db', 'TBL')"
	"fuse_page('tfp_db', 'TBL')"
	"fuse_encoding('tfp_db', 'TBL')"
	"fuse_dump_snapshots('tfp_db', 'TBL')"
	"fuse_tag('tfp_db', 'TBL')"
	"fuse_inverted_index('tfp_db', 'TBL')"
	"fuse_time_travel_size('tfp_db', 'TBL')"
	"fuse_virtual_column_block_meta('tfp_db', 'TBL')"
	"fuse_virtual_column_parquet_meta('tfp_db', 'TBL')"
	"fuse_virtual_column_segment_schema('tfp_db', 'TBL')"
	"fuse_virtual_column_build('tfp_db', 'TBL', 'no/such/block.parquet')"
	"clustering_information('tfp_db', 'TBL')"
	"clustering_statistics('tfp_db', 'TBL')"
	"table_statistics('tfp_db', 'TBL')"
)

echo "== a reader with SELECT only is refused on tables with a policy"
for f in "${FUNCS[@]}"; do
	prefix=""
	# fuse_tag checks its experimental switch before reading the table.
	[[ "$f" == fuse_tag* ]] && prefix="settings (enable_experimental_table_ref = 1) "
	for t in masked restricted; do
		expect_denied tfp-reader "${prefix}select count(*) from ${f//TBL/$t}"
	done
done

echo "== a user without SELECT is refused on every table"
for f in "${FUNCS[@]}"; do
	prefix=""
	[[ "$f" == fuse_tag* ]] && prefix="settings (enable_experimental_table_ref = 1) "
	for t in plain masked; do
		expect_denied tfp-nogrant "${prefix}select count(*) from ${f//TBL/$t}" "Permission denied"
	done
done
expect_denied tfp-nogrant "select count(*) from fuse_block_statistics('tfp_db', 'plain')" "SELECT privilege is required"
expect_rows tfp-nogrant "select count(*) from fuse_encoding('tfp_db')" "0"
expect_rows tfp-nogrant "select count(*) from table_statistics('tfp_db')" "0"
expect_rows tfp-nogrant "select count(*) from fuse_time_travel_size('tfp_db')" "0"

echo "== a table-level SELECT grant is enough on a table without a policy"
root_sql "grant select on tfp_db.plain to role tfp_nogrant;"
expect_allowed tfp-nogrant "select count(*) from fuse_block_statistics('tfp_db', 'plain')"
expect_rows tfp-nogrant "select distinct table_name from fuse_encoding('tfp_db') order by table_name" "plain"

echo "== tables without a policy keep working for the reader"
expect_allowed tfp-reader "select count(*) from fuse_block_statistics('tfp_db', 'plain')"
expect_allowed tfp-reader "select count(*) from fuse_statistic('tfp_db', 'plain')"
expect_allowed tfp-reader "select count(*) from fuse_snapshot('tfp_db', 'plain')"
expect_allowed tfp-reader "select count(*) from clustering_information('tfp_db', 'plain')"
expect_allowed tfp-reader "select count(*) from table_statistics('tfp_db', 'plain')"

echo "== listing forms skip the tables the reader may not inspect"
expect_rows tfp-reader "select distinct table_name from fuse_encoding('tfp_db') order by table_name" "plain"
expect_rows tfp-reader "select distinct \`table\` from table_statistics('tfp_db') order by 1" "plain"
expect_rows tfp-reader "select table_name from fuse_time_travel_size('tfp_db') order by table_name" "plain"

echo "== owners of the table or its database, and SUPER, may inspect"
for t in masked restricted; do
	expect_allowed tfp-table-owner "select count(*) from fuse_block_statistics('tfp_db', '$t')"
	expect_allowed tfp-db-owner "select count(*) from fuse_block_statistics('tfp_db', '$t')"
done
expect_rows tfp-db-owner "select distinct table_name from fuse_encoding('tfp_db') order by table_name" "masked
plain
restricted"
root_sql "select * from fuse_block_statistics('tfp_db', 'masked');"
echo "root allowed: fuse_block_statistics on masked"

cleanup
