#!/usr/bin/env bash
# Validate AWS Glue Catalog (`TYPE = 'glue'`) Iceberg Format Version 3 integration & dynamic
# snapshot-ID time travel (`AT (SNAPSHOT => ...)`):
# - Glue v3 `CREATE TABLE` with `VARIANT` + `DEFAULT` + SBBF Bloom filter properties
# - Glue CAS metadata commits across v2->v3 `SET OPTIONS ("format-version" = '3')`, Puffin DV
#   `DELETE` / `UPDATE` / cross-catalog `MERGE INTO`, `ANALYZE TABLE`, and `OPTIMIZE TABLE`
# (Full declarative v3 SQL coverage lives in `tests/sqllogictests/suites/tpch_iceberg/v3_variant_dv_optimize.test`.)

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

glue_addr="${ICEBERG_GLUE_ADDR:-http://localhost:5000}"
glue_warehouse="${ICEBERG_GLUE_WAREHOUSE:-s3a://warehouse/glue_v3/}"
glue_aws_opts="${ICEBERG_GLUE_AWS_OPTS:-\"aws_access_key_id\" = 'my_access_id' \"aws_secret_access_key\" = 'my_secret_key' \"aws_session_token\" = 'glue_token' \"region_name\" = 'us-east-1'}"
s3_extra="${ICEBERG_S3_CONN_OPTS:-\"s3.endpoint\" = 'http://localhost:9000' \"s3.access-key-id\" = 'admin' \"s3.secret-access-key\" = 'password' \"s3.region\" = 'us-east-1'}"
db="iceberg_glue_v3_smoke"

run() {
	printf 'USE CATALOG iceberg_glue_v3;\n%s\n' "$1" | bendsql_connect_root
}

cleanup() {
	printf 'CREATE CATALOG IF NOT EXISTS iceberg_glue_v3 TYPE = ICEBERG CONNECTION = (TYPE = '\''glue'\'' ADDRESS = '\''%s'\'' warehouse = '\''%s'\'' %s %s);\nDROP TABLE IF EXISTS default.default.fuse_glue_v3_src;\nUSE CATALOG iceberg_glue_v3;\nDROP TABLE IF EXISTS %s.t_glue_v3;\nDROP DATABASE IF EXISTS %s;\nDROP CATALOG IF EXISTS iceberg_glue_v3;\n' \
		"$glue_addr" "$glue_warehouse" "$glue_aws_opts" "$s3_extra" "$db" "$db" | bendsql_connect_root >/dev/null 2>&1 || true
}

cleanup
trap cleanup EXIT

cat <<EOF | bendsql_connect_root
CREATE CATALOG iceberg_glue_v3 TYPE = ICEBERG CONNECTION = (
    TYPE = 'glue' ADDRESS = '${glue_addr}' warehouse = '${glue_warehouse}' ${glue_aws_opts} ${s3_extra}
);
USE CATALOG iceberg_glue_v3;
CREATE DATABASE ${db};
CREATE TABLE ${db}.t_glue_v3 (
    id BIGINT,
    region VARCHAR DEFAULT 'US',
    price DECIMAL(18, 2),
    doc VARIANT
) PARTITION BY (region) PROPERTIES (
    "format-version" = '3',
    "write.parquet.bloom-filter-enabled.column.id" = 'true'
);
INSERT INTO ${db}.t_glue_v3 VALUES
    (10, 'US', 19.50, parse_json('{"item":{"id":"SKU10","title":"Phone A"}}')),
    (25, 'US', 45.25, parse_json('{"item":{"id":"SKU25","title":"Tablet B"}}')),
    (40, 'EU', 89.00, parse_json('{"item":{"id":"SKU40","title":"Monitor C"}}'));
INSERT INTO ${db}.t_glue_v3 (id, price, doc) VALUES
    (60, 120.00, parse_json('{"item":{"id":"SKU60","title":"Laptop D"}}'));
EOF

snap_initial=$(run "SELECT snapshot_id FROM iceberg_snapshot('${db}', 't_glue_v3') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;" | tr -d '[:space:]')

# Chained Puffin DV DELETE + UPDATE + cross-catalog MERGE INTO on AWS Glue CAS backend
run "DELETE FROM ${db}.t_glue_v3 WHERE id = 10;"
run "UPDATE ${db}.t_glue_v3 SET price = 55.75 WHERE id = 25;"

cat <<EOF | bendsql_connect_root
DROP TABLE IF EXISTS default.default.fuse_glue_v3_src;
CREATE TABLE default.default.fuse_glue_v3_src (id BIGINT, region VARCHAR, price DECIMAL(18, 2), doc VARIANT);
INSERT INTO default.default.fuse_glue_v3_src VALUES
    (60, 'US', 135.00, parse_json('{"item":{"id":"SKU60","title":"Laptop D Pro"}}')),
    (80, 'EU', 210.00, parse_json('{"item":{"id":"SKU80","title":"Workstation E"}}'));
EOF

run "MERGE INTO ${db}.t_glue_v3 t
USING default.default.fuse_glue_v3_src s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET price = s.price, doc = s.doc
WHEN NOT MATCHED THEN INSERT (id, region, price, doc) VALUES (s.id, s.region, s.price, s.doc);"

pre_compact_snap=$(run "SELECT snapshot_id FROM iceberg_snapshot('${db}', 't_glue_v3') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;" | tr -d '[:space:]')
lineage_before=$(run "SELECT id, _iceberg_row_id, _last_updated_sequence_number FROM ${db}.t_glue_v3 ORDER BY id;")

run "ANALYZE TABLE ${db}.t_glue_v3;"
run "ALTER TABLE ${db}.t_glue_v3 SET OPTIONS (\"write.sort-order\" = 'id ASC NULLS LAST');"
run "OPTIMIZE TABLE ${db}.t_glue_v3;"

lineage_after=$(run "SELECT id, _iceberg_row_id, _last_updated_sequence_number FROM ${db}.t_glue_v3 ORDER BY id;")
[ "$lineage_before" = "$lineage_after" ] && echo "glue_v3_lineage_preserved:true"

snaps_before=$(run "SELECT count(*) FROM iceberg_snapshot('${db}', 't_glue_v3');" | tr -d '[:space:]')
run "OPTIMIZE TABLE ${db}.t_glue_v3 COMPACT;"
snaps_after=$(run "SELECT count(*) FROM iceberg_snapshot('${db}', 't_glue_v3');" | tr -d '[:space:]')
[ "$snaps_before" = "$snaps_after" ] && echo "glue_v3_compact_idempotent:true"

run "SELECT id, region, price, doc['item']['title']::STRING FROM ${db}.t_glue_v3 ORDER BY id;"
run "SELECT operation, summary['total-delete-files'] FROM iceberg_snapshot('${db}', 't_glue_v3') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;"
run "SELECT count(*), sum(price) FROM ${db}.t_glue_v3 AT (SNAPSHOT => '${snap_initial}');"
run "SELECT count(*), sum(price) FROM ${db}.t_glue_v3 AT (SNAPSHOT => '${pre_compact_snap}');"

# Schema evolution on Glue refreshes Glue StorageDescriptor.Columns alongside Iceberg metadata
run "ALTER TABLE ${db}.t_glue_v3 ADD COLUMN status VARCHAR DEFAULT 'active';"
run "ALTER TABLE ${db}.t_glue_v3 RENAME COLUMN status TO item_status;"
run "SELECT id, item_status FROM ${db}.t_glue_v3 ORDER BY id LIMIT 1;"
