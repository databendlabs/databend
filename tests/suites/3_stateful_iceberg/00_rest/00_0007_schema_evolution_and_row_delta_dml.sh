#!/usr/bin/env bash
# Validate REST-catalog dynamic snapshot-ID time-travel isolation (`AT (SNAPSHOT => ...)`) across
# Iceberg v2 Merge-on-Read RowDelta (`DELETE`, cross-partition `UPDATE`, cross-catalog `MERGE INTO`)
# and empty-table `MERGE ... INSERT *` / `UPDATE *`.
# (General schema evolution, INSERT OVERWRITE, and TRUNCATE TABLE are covered declaratively in
# `tests/sqllogictests/suites/tpch_iceberg/write_and_stats.test`.)

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

rest="${ICEBERG_REST_ADDR:-http://localhost:8181}"
warehouse="${ICEBERG_WAREHOUSE:-s3://warehouse/demo/}"
s3_extra="${ICEBERG_S3_CONN_OPTS:-\"s3.endpoint\" = 'http://localhost:9000' \"s3.access-key-id\" = 'admin' \"s3.secret-access-key\" = 'password' \"s3.region\" = 'us-east-1'}"
db="iceberg_dml_time_travel"

run() {
	printf 'USE CATALOG iceberg_rest;\n%s\n' "$1" | bendsql_connect_root
}

cleanup() {
	printf 'CREATE CATALOG IF NOT EXISTS iceberg_rest TYPE = ICEBERG CONNECTION = (TYPE = '\''rest'\'' ADDRESS = '\''%s'\'' warehouse = '\''%s'\'' %s);\nDROP TABLE IF EXISTS default.default.fuse_merge_src_0007;\nUSE CATALOG iceberg_rest;\nDROP TABLE IF EXISTS %s.t_dml;\nDROP DATABASE IF EXISTS %s;\n' \
		"$rest" "$warehouse" "$s3_extra" "$db" "$db" | bendsql_connect_root >/dev/null 2>&1 || true
}

cleanup
trap cleanup EXIT

cat <<EOF | bendsql_connect_root
CREATE CATALOG IF NOT EXISTS iceberg_rest TYPE = ICEBERG CONNECTION = (
    TYPE = 'rest' ADDRESS = '${rest}' warehouse = '${warehouse}' ${s3_extra}
);
USE CATALOG iceberg_rest;
CREATE DATABASE ${db};
CREATE TABLE ${db}.t_dml (
    id BIGINT,
    region VARCHAR,
    qty BIGINT,
    note VARCHAR
) PARTITION BY (region);
INSERT INTO ${db}.t_dml VALUES
    (1, 'BR', 10, 'r1'),
    (2, 'BR', 20, 'r2'),
    (3, 'AR', 30, 'r3'),
    (4, 'AR', 40, 'r4');
EOF

snap_seed=$(run "SELECT snapshot_id FROM iceberg_snapshot('${db}', 't_dml') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;" | tr -d '[:space:]')

run "DELETE FROM ${db}.t_dml WHERE id = 1;"
run "UPDATE ${db}.t_dml SET region = 'MX', qty = qty + 5 WHERE id = 2;"

cat <<EOF | bendsql_connect_root
DROP TABLE IF EXISTS default.default.fuse_merge_src_0007;
CREATE TABLE default.default.fuse_merge_src_0007 (id BIGINT, region VARCHAR, qty BIGINT, op VARCHAR);
INSERT INTO default.default.fuse_merge_src_0007 VALUES
    (3, 'AR', 0, 'DEL'),
    (4, 'CL', 400, 'UPD'),
    (5, 'BR', 500, 'INS');
EOF

run "MERGE INTO ${db}.t_dml t
USING default.default.fuse_merge_src_0007 s
ON t.id = s.id
WHEN MATCHED AND s.op = 'DEL' THEN DELETE
WHEN MATCHED THEN UPDATE SET region = s.region, qty = s.qty, note = 'merged'
WHEN NOT MATCHED THEN INSERT (id, region, qty) VALUES (s.id, s.region, s.qty);"

run "SELECT id, region, qty, note FROM ${db}.t_dml ORDER BY id;"
run "SELECT count(*), sum(qty) FROM ${db}.t_dml AT (SNAPSHOT => '${snap_seed}');"

run "TRUNCATE TABLE ${db}.t_dml;"
run "MERGE INTO ${db}.t_dml t
USING (SELECT 1::BIGINT AS id, 'BR'::VARCHAR AS region, 42::BIGINT AS qty, 'seed'::VARCHAR AS note UNION ALL SELECT 2::BIGINT, 'AR'::VARCHAR, 84::BIGINT, 'seed2'::VARCHAR) s
ON t.id = s.id
WHEN NOT MATCHED THEN INSERT *;"
run "MERGE INTO ${db}.t_dml t
USING (SELECT 1::BIGINT AS id, 'BR'::VARCHAR AS region, 99::BIGINT AS qty, 'star_upd'::VARCHAR AS note UNION ALL SELECT 2::BIGINT, 'AR'::VARCHAR, 0::BIGINT, 'del'::VARCHAR) s
ON t.id = s.id
WHEN MATCHED AND s.qty = 0 THEN DELETE
WHEN MATCHED THEN UPDATE *;"
run "SELECT id, region, qty, note FROM ${db}.t_dml ORDER BY id;"
