#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export RAP_READER_CONNECT="bendsql_connect_user rap_reader 123 -A --quote-style=never"

run_reader() {
	echo "$1" | $RAP_READER_CONNECT 2>&1
}

comment "prepare row access policy filter order environment"
stmt "SET GLOBAL enable_experimental_row_access_policy = 1"
stmt "DROP TABLE IF EXISTS rap_filter_order"
stmt "DROP ROW ACCESS POLICY IF EXISTS rap_filter_order_policy"
stmt "DROP USER IF EXISTS rap_reader"
stmt "CREATE ROW ACCESS POLICY rap_filter_order_policy AS (i INT) RETURNS BOOLEAN -> i < 10"
stmt "CREATE TABLE rap_filter_order(id INT NOT NULL, secret STRING NOT NULL)"
stmt "INSERT INTO rap_filter_order VALUES (1, '12'), (2, '34'), (50, 'not a number')"
stmt "ALTER TABLE rap_filter_order ADD ROW ACCESS POLICY rap_filter_order_policy ON (id)"
stmt "CREATE USER rap_reader IDENTIFIED BY '123'"
stmt "GRANT SELECT ON default.rap_filter_order TO rap_reader"

comment "user predicates only see the rows the policy lets through"
run_reader "SELECT id FROM rap_filter_order WHERE CAST(secret AS INT) > 0 ORDER BY id"
run_reader "SELECT id FROM rap_filter_order WHERE CAST(CASE WHEN id = 50 THEN CONCAT('#', secret) ELSE '0' END AS INT) = 1"
run_reader "SELECT count(*) FROM rap_filter_order WHERE id > 0 AND CAST(secret AS INT) > 0"
run_reader "SELECT id FROM rap_filter_order WHERE CAST(secret AS INT) > 0 ORDER BY id LIMIT 1"
run_reader "SELECT a.id FROM rap_filter_order a JOIN rap_filter_order b ON a.id = b.id AND CAST(a.secret AS INT) > 0 ORDER BY a.id"

comment "cleanup row access policy filter order environment"
stmt "DROP TABLE IF EXISTS rap_filter_order"
stmt "DROP ROW ACCESS POLICY IF EXISTS rap_filter_order_policy"
stmt "DROP USER IF EXISTS rap_reader"
