#!/usr/bin/env bash
# Validate Apache Iceberg schema evolution (ALTER TABLE ADD / RENAME / DROP COLUMN),
# full-table atomic replacement (INSERT OVERWRITE, TRUNCATE TABLE), and v2 Merge-on-Read
# RowDelta mutations (DELETE, UPDATE, MERGE INTO) including chained Merge-on-Read position deletes,
# cross-catalog FUSE -> Iceberg MERGE, and historical snapshot time-travel isolation.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

rest="${ICEBERG_REST_ADDR:-http://localhost:8181}"
warehouse="${ICEBERG_WAREHOUSE:-s3://warehouse/demo/}"
s3_extra="${ICEBERG_S3_CONN_OPTS:-\"s3.endpoint\" = 'http://localhost:9000' \"s3.access-key-id\" = 'admin' \"s3.secret-access-key\" = 'password' \"s3.region\" = 'us-east-1'}"
db="iceberg_dml_ddl"

run() {
	printf 'USE CATALOG iceberg_rest;\n%s\n' "$1" | bendsql_connect_root
}

cleanup() {
	printf 'CREATE CATALOG IF NOT EXISTS iceberg_rest TYPE = ICEBERG CONNECTION = (TYPE = '\''rest'\'' ADDRESS = '\''%s'\'' warehouse = '\''%s'\'' %s);\nDROP TABLE IF EXISTS default.default.fuse_merge_src_0007;\nUSE CATALOG iceberg_rest;\nDROP TABLE IF EXISTS %s.t_evolve;\nDROP TABLE IF EXISTS %s.t_dml;\nDROP TABLE IF EXISTS %s.t_ice_src;\nDROP DATABASE IF EXISTS %s;\n' \
		"$rest" "$warehouse" "$s3_extra" "$db" "$db" "$db" "$db" | bendsql_connect_root >/dev/null 2>&1 || true
}

cleanup
trap cleanup EXIT

cat <<EOF | bendsql_connect_root
CREATE CATALOG IF NOT EXISTS iceberg_rest TYPE = ICEBERG CONNECTION = (
    TYPE = 'rest' ADDRESS = '${rest}' warehouse = '${warehouse}' ${s3_extra}
);
USE CATALOG iceberg_rest;
CREATE DATABASE ${db};
EOF

echo "=== 1. Schema Evolution: ADD / RENAME / DROP COLUMN across existing and new Parquet files ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
CREATE TABLE ${db}.t_evolve (
    id BIGINT,
    name VARCHAR,
    legacy INT
);
INSERT INTO ${db}.t_evolve VALUES (1, 'alpha', 10), (2, 'beta', 20);
ALTER TABLE ${db}.t_evolve ADD COLUMN note VARCHAR AFTER name;
ALTER TABLE ${db}.t_evolve ADD COLUMN IF NOT EXISTS note VARCHAR;
ALTER TABLE ${db}.t_evolve RENAME COLUMN name TO title;
ALTER TABLE ${db}.t_evolve DROP COLUMN legacy;
INSERT INTO ${db}.t_evolve VALUES (3, 'gamma', 'fresh');
EOF

run "DESC ${db}.t_evolve;"
run "SELECT id, title, note FROM ${db}.t_evolve ORDER BY id;"
run "SELECT id, title FROM ${db}.t_evolve WHERE title >= 'beta' AND note IS NULL ORDER BY id;"

echo "=== 2. INSERT OVERWRITE (replacement & 0-row empty overwrite) and TRUNCATE TABLE ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
INSERT OVERWRITE INTO ${db}.t_evolve VALUES (10, 'ten', 'ow1'), (20, 'twenty', 'ow2');
EOF
run "SELECT id, title, note FROM ${db}.t_evolve ORDER BY id;"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
INSERT OVERWRITE INTO ${db}.t_evolve SELECT 99, 'skip', 'skip' WHERE 1 = 0;
EOF
run "SELECT count(*) FROM ${db}.t_evolve;"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
INSERT INTO ${db}.t_evolve VALUES (30, 'thirty', 'pre_trunc');
TRUNCATE TABLE ${db}.t_evolve;
TRUNCATE TABLE ${db}.t_evolve;
EOF
run "SELECT count(*) FROM ${db}.t_evolve;"

echo "=== 3. Partitioned v2 RowDelta: chained DELETE, UPDATE (incl. partition move & FROM), MERGE INTO ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
CREATE TABLE ${db}.t_dml (
    id BIGINT,
    region VARCHAR,
    qty BIGINT,
    note VARCHAR
) PARTITION BY (region);

-- Seed 10 rows in BR (single file with positions 0..9) and 4 rows in AR
INSERT INTO ${db}.t_dml
SELECT
    number::BIGINT,
    'BR',
    (number * 10)::BIGINT,
    concat('r', to_string(number))
FROM numbers(10);

INSERT INTO ${db}.t_dml VALUES
    (100, 'AR', 50, 'ar0'),
    (101, 'AR', 60, 'ar1'),
    (102, 'AR', 70, 'ar2'),
    (103, 'AR', 80, 'ar3');
EOF

snap_before_dml=$(printf "USE CATALOG iceberg_rest;\nSELECT snapshot_id FROM iceberg_snapshot('%s', 't_dml') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;\n" "$db" | bendsql_connect_root)

# Chained DELETEs on the SAME Parquet file verify physical 0-based file position tracking
# across pre-existing Merge-on-Read DeleteFilter selections + Prewhere pushdown.
run "DELETE FROM ${db}.t_dml WHERE region = 'BR' AND id IN (1, 4);"
run "DELETE FROM ${db}.t_dml WHERE region = 'BR' AND id = 7;"
run "DELETE FROM ${db}.t_dml WHERE id = 999999;"
run "SELECT id, qty FROM ${db}.t_dml WHERE region = 'BR' ORDER BY id;"

# UPDATE moving row id=2 across partitions ('BR' -> 'MX') and updating in-partition rows
run "UPDATE ${db}.t_dml SET region = if(id = 2, 'MX', region), qty = qty + 5 WHERE id IN (2, 5, 101);"
run "SELECT id, region, qty, note FROM ${db}.t_dml WHERE id IN (2, 5, 101) ORDER BY id;"

# UPDATE ... FROM join against another Iceberg table
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
CREATE TABLE ${db}.t_ice_src (id BIGINT, delta BIGINT);
INSERT INTO ${db}.t_ice_src VALUES (0, 1000), (102, 2000);
EOF
run "UPDATE ${db}.t_dml t SET qty = t.qty + s.delta FROM ${db}.t_ice_src s WHERE t.id = s.id;"
run "SELECT id, region, qty FROM ${db}.t_dml WHERE id IN (0, 102) ORDER BY id;"

# Cross-catalog MERGE INTO (default FUSE source -> Iceberg target) with DELETE + UPDATE + partial INSERT
cat <<EOF | bendsql_connect_root
DROP TABLE IF EXISTS default.default.fuse_merge_src_0007;
CREATE TABLE default.default.fuse_merge_src_0007 (
    id BIGINT,
    region VARCHAR,
    qty BIGINT,
    op VARCHAR
);
INSERT INTO default.default.fuse_merge_src_0007 VALUES
    (3,   'BR', 0,   'DEL'),
    (100, 'AR', 0,   'DEL'),
    (6,   'BR', 666, 'UPD'),
    (103, 'CL', 888, 'UPD'),
    (200, 'BR', 900, 'INS'),
    (201, 'MX', 910, 'INS');
EOF

run "MERGE INTO ${db}.t_dml t
USING default.default.fuse_merge_src_0007 s
ON t.id = s.id
WHEN MATCHED AND s.op = 'DEL' THEN DELETE
WHEN MATCHED THEN UPDATE SET region = s.region, qty = s.qty, note = 'merged'
WHEN NOT MATCHED THEN INSERT (id, region, qty) VALUES (s.id, s.region, s.qty);"

run "SELECT id, region, qty, note FROM ${db}.t_dml ORDER BY id;"

echo "=== 4. Time-travel AT (SNAPSHOT => ...) still reads pre-DML snapshot ==="
run "SELECT count(*), sum(qty) FROM ${db}.t_dml AT (SNAPSHOT => '${snap_before_dml}');"

echo "=== 5. MERGE INTO empty Iceberg table (INSERT *) + MatchedOnly (UPDATE *) + TRUNCATE ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
TRUNCATE TABLE ${db}.t_dml;
EOF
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

