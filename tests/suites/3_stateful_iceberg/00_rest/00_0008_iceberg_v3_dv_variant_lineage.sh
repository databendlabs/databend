#!/usr/bin/env bash
# Validate Apache Iceberg Format Version 3 (v3) end-to-end:
# 1. Explicit `PROPERTIES = ('format-version' = '3')`, auto-promotion to v3 on `VARIANT` / column
#    `DEFAULT`, and fail-closed rejection when `format-version = '2'` is paired with v3 features.
# 2. Native Parquet `LogicalType::Variant` read/write, JSON path queries, `write-default` on partial
#    `INSERT`, virtual row-lineage columns (`_iceberg_row_id`, `_last_updated_sequence_number`),
#    and `iceberg_row_lineage('db', 'tbl')`.
# 3. v3 Schema Evolution: `ALTER TABLE ... ADD COLUMN ... DEFAULT <const>` (`initial-default` on
#    historical Parquet files + `write-default` on subsequent inserts, including filter pushdown
#    safety) and `RENAME COLUMN` on a `VARIANT` column.
# 4. v3 Puffin Binary Deletion Vectors (`deletion-vector-v1`) across chained `DELETE`, `UPDATE`,
#    and cross-catalog `MERGE INTO`, verifying existing-DV union & manifest replacement
#    (at most 1 active `.puffin` DV per data file) and `AT (SNAPSHOT => ...)` time travel.
# 5. `ALTER TABLE ... SET OPTIONS ('format-version' = '3', ...)` / `UNSET OPTIONS` upgrading an
#    existing v2 table (already carrying a v2 Parquet position-delete file) to v3 and executing
#    subsequent v3 Puffin DV `DELETE` / `UPDATE` + `ADD COLUMN ... VARIANT / DEFAULT`.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

glue_addr="${ICEBERG_GLUE_ADDR:-http://localhost:5000}"
glue_warehouse="${ICEBERG_GLUE_WAREHOUSE:-s3a://warehouse/glue_v3/}"
glue_aws_opts="${ICEBERG_GLUE_AWS_OPTS:-\"aws_access_key_id\" = 'my_access_id' \"aws_secret_access_key\" = 'my_secret_key' \"aws_session_token\" = 'glue_token' \"region_name\" = 'us-east-1'}"
s3_extra="${ICEBERG_S3_CONN_OPTS:-\"s3.endpoint\" = 'http://localhost:9000' \"s3.access-key-id\" = 'admin' \"s3.secret-access-key\" = 'password' \"s3.region\" = 'us-east-1'}"
db="iceberg_v3_suite"

run() {
	printf 'USE CATALOG iceberg_glue_v3;\n%s\n' "$1" | bendsql_connect_root
}

error_of() {
	echo ">>>> $1"
	(printf 'USE CATALOG iceberg_glue_v3;\n%s\n' "$1" | bendsql_connect_root 2>&1 || true) | sed 's/^Error: APIError: /Error: /'
	echo "<<<<"
}

cleanup() {
	printf 'CREATE CATALOG IF NOT EXISTS iceberg_glue_v3 TYPE = ICEBERG CONNECTION = (TYPE = '\''glue'\'' ADDRESS = '\''%s'\'' warehouse = '\''%s'\'' %s %s);\nDROP VIEW IF EXISTS default.default.v_ice_shred_0008;\nDROP TABLE IF EXISTS default.default.fuse_v3_merge_src_0008;\nUSE CATALOG iceberg_glue_v3;\nDROP TABLE IF EXISTS %s.t_v3_events;\nDROP TABLE IF EXISTS %s.t_v3_auto;\nDROP TABLE IF EXISTS %s.t_bad_v2;\nDROP TABLE IF EXISTS %s.t_upgrade;\nDROP TABLE IF EXISTS %s.t_v3_shred_bloom;\nDROP TABLE IF EXISTS %s.t_v3_upd_src;\nDROP DATABASE IF EXISTS %s;\nDROP CATALOG IF EXISTS iceberg_glue_v3;\n' \
		"$glue_addr" "$glue_warehouse" "$glue_aws_opts" "$s3_extra" "$db" "$db" "$db" "$db" "$db" "$db" "$db" | bendsql_connect_root >/dev/null 2>&1 || true
}

cleanup
trap cleanup EXIT

cat <<EOF | bendsql_connect_root
CREATE CATALOG iceberg_glue_v3 TYPE = ICEBERG CONNECTION = (
    TYPE = 'glue' ADDRESS = '${glue_addr}' warehouse = '${glue_warehouse}' ${glue_aws_opts} ${s3_extra}
);
USE CATALOG iceberg_glue_v3;
CREATE DATABASE ${db};
EOF

echo "=== 1. Explicit & Auto-Promoted Format Version 3 Creation + v2 Guard ==="
error_of "CREATE TABLE ${db}.t_bad_v2 (id INT, payload VARIANT) PROPERTIES (\"format-version\" = '2');"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
CREATE TABLE ${db}.t_v3_auto (
    k INT,
    v VARIANT,
    tags ARRAY(VARIANT),
    tag VARCHAR DEFAULT 'auto_tag'
);
INSERT INTO ${db}.t_v3_auto (k, v, tags) VALUES (
    1,
    parse_json('{"auto":true,"n":7}'),
    [parse_json('{"item":10}'), parse_json('"v3_nested"')]
);
EOF
run "SELECT format_version, table_next_row_id, record_count, first_row_id, data_sequence_number, deleted_rows FROM iceberg_row_lineage('${db}', 't_v3_auto');"
run "SELECT k, v['auto'], v['n'], tags[1]['item'], tags[2], tag, _iceberg_row_id, _last_updated_sequence_number FROM ${db}.t_v3_auto;"

echo "=== 2. Partitioned v3 Table with VARIANT, write-default, and Row Lineage ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
CREATE TABLE ${db}.t_v3_events (
    id BIGINT,
    region VARCHAR DEFAULT 'US',
    payload VARIANT
) PARTITION BY (region) PROPERTIES ("format-version" = '3');

INSERT INTO ${db}.t_v3_events VALUES
    (1, 'US', parse_json('{"user":"alice","items":[10,20],"ok":true}')),
    (2, 'US', parse_json('{"user":"bob","score":99}')),
    (3, 'EU', parse_json('{"user":"carol","tier":"pro"}')),
    (4, 'US', NULL);

-- Partial column list exercises Iceberg v3 write-default (region -> 'US')
INSERT INTO ${db}.t_v3_events (id, payload) VALUES
    (5, parse_json('{"user":"dave","nested":{"k":"v5"}}'));
EOF

snap_initial=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT snapshot_id FROM iceberg_snapshot('%s', 't_v3_events') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;\n" "$db" | bendsql_connect_root)

run "SELECT id, region, payload['user'], payload['items'][0], payload['nested']['k'], _iceberg_row_id IS NOT NULL, _last_updated_sequence_number FROM ${db}.t_v3_events ORDER BY id;"
run "SELECT count(*), min(format_version), max(table_next_row_id), count(DISTINCT _iceberg_row_id) FROM (SELECT e._iceberg_row_id, l.format_version, l.table_next_row_id FROM ${db}.t_v3_events e CROSS JOIN (SELECT max(format_version) AS format_version, max(table_next_row_id) AS table_next_row_id FROM iceberg_row_lineage('${db}', 't_v3_events')) l);"

echo "=== 3. v3 Schema Evolution: ADD COLUMN DEFAULT (initial-default & write-default) + RENAME VARIANT ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
ALTER TABLE ${db}.t_v3_events ADD COLUMN priority INT NOT NULL DEFAULT 10;
ALTER TABLE ${db}.t_v3_events ADD COLUMN status VARCHAR DEFAULT 'open';
ALTER TABLE ${db}.t_v3_events RENAME COLUMN payload TO event_doc;
INSERT INTO ${db}.t_v3_events (id, region, event_doc) VALUES
    (6, 'EU', parse_json('{"user":"frank"}'));
INSERT INTO ${db}.t_v3_events VALUES
    (7, 'EU', parse_json('{"user":"grace"}'), 99, 'closed');
EOF

run "SELECT id, region, event_doc['user'], priority, status FROM ${db}.t_v3_events ORDER BY id;"
run "SELECT id, priority, status FROM ${db}.t_v3_events WHERE status = 'open' AND priority = 10 ORDER BY id;"
run "SELECT id, priority, status FROM ${db}.t_v3_events WHERE priority = 99 ORDER BY id;"

echo "=== 4. v3 Puffin Binary Deletion Vectors (DELETE, UPDATE, MERGE INTO, 1-DV-per-file invariant, Time Travel) ==="
# Capture pre-mutation row IDs and sequence numbers for id=1 (UPDATE) and id=5 (MERGE UPDATE)
orig_rid_1=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT _iceberg_row_id FROM %s.t_v3_events WHERE id = 1;\n" "$db" | bendsql_connect_root)
orig_seq_1=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT _last_updated_sequence_number FROM %s.t_v3_events WHERE id = 1;\n" "$db" | bendsql_connect_root)
orig_rid_5=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT _iceberg_row_id FROM %s.t_v3_events WHERE id = 5;\n" "$db" | bendsql_connect_root)
orig_seq_5=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT _last_updated_sequence_number FROM %s.t_v3_events WHERE id = 5;\n" "$db" | bendsql_connect_root)
orig_max_rid=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT max(_iceberg_row_id) FROM %s.t_v3_events;\n" "$db" | bendsql_connect_root)

# First DELETE on the US data file (1, 2, 4): deletes id=2 -> creates 1st Puffin DV
run "DELETE FROM ${db}.t_v3_events WHERE id = 2;"
snap_after_del1=$(printf "USE CATALOG iceberg_glue_v3;\nSELECT snapshot_id FROM iceberg_snapshot('%s', 't_v3_events') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;\n" "$db" | bendsql_connect_root)

# Second DELETE on the SAME US data file: deletes id=4 -> must union with existing DV and replace it!
run "DELETE FROM ${db}.t_v3_events WHERE id = 4;"
run "SELECT count(*), count(deletion_vector_path), sum(if(deletion_vector_path LIKE '%.puffin' AND deletion_vector_offset >= 4 AND deletion_vector_size > 0, 1, 0)), sum(deleted_rows) FROM iceberg_row_lineage('${db}', 't_v3_events');"

# UPDATE id=1 on that SAME US data file -> unions id=1 into the single DV (deleted_rows=3) and preserves _iceberg_row_id!
run "UPDATE ${db}.t_v3_events SET event_doc = parse_json('{\"user\":\"alice_v2\",\"updated\":true}'), priority = 50 WHERE id = 1;"
run "SELECT count(deletion_vector_path), max(deleted_rows), sum(deleted_rows) FROM iceberg_row_lineage('${db}', 't_v3_events');"
run "SELECT _iceberg_row_id = ${orig_rid_1}, _last_updated_sequence_number > ${orig_seq_1} FROM ${db}.t_v3_events WHERE id = 1;"

# Cross-catalog FUSE -> Iceberg v3 MERGE INTO (DELETE + UPDATE Variant + INSERT Variant)
cat <<EOF | bendsql_connect_root
DROP TABLE IF EXISTS default.default.fuse_v3_merge_src_0008;
CREATE TABLE default.default.fuse_v3_merge_src_0008 (
    id BIGINT,
    region VARCHAR,
    doc VARIANT,
    prio INT,
    op VARCHAR
);
INSERT INTO default.default.fuse_v3_merge_src_0008 VALUES
    (3, 'EU', parse_json('null'), 0, 'DEL'),
    (5, 'US', parse_json('{"user":"dave_merged","merged":1}'), 77, 'UPD'),
    (8, 'US', parse_json('{"user":"heidi","fresh":true}'), 33, 'INS');
EOF

run "MERGE INTO ${db}.t_v3_events t
USING default.default.fuse_v3_merge_src_0008 s
ON t.id = s.id
WHEN MATCHED AND s.op = 'DEL' THEN DELETE
WHEN MATCHED THEN UPDATE SET event_doc = s.doc, priority = s.prio, status = 'merged'
WHEN NOT MATCHED THEN INSERT (id, region, event_doc, priority, status) VALUES (s.id, s.region, s.doc, s.prio, 'inserted');"

run "SELECT id, region, event_doc['user'], event_doc['updated'], event_doc['merged'], priority, status FROM ${db}.t_v3_events ORDER BY id;"
# Verify MERGE WHEN MATCHED THEN UPDATE preserved id=5's _iceberg_row_id while advancing sequence number,
# MERGE WHEN NOT MATCHED THEN INSERT allocated a fresh _iceberg_row_id for id=8, and all surviving row IDs are unique!
run "SELECT
    max(if(id = 1, _iceberg_row_id = ${orig_rid_1}, false)),
    max(if(id = 5, _iceberg_row_id = ${orig_rid_5}, false)),
    max(if(id = 5, _last_updated_sequence_number > ${orig_seq_5}, false)),
    max(if(id = 8, _iceberg_row_id > ${orig_max_rid}, false)),
    count(*) = count(DISTINCT _iceberg_row_id)
FROM ${db}.t_v3_events;"
run "SELECT sum(if(deletion_vector_path IS NOT NULL AND deletion_vector_path NOT LIKE '%.puffin', 1, 0)), sum(deleted_rows) FROM iceberg_row_lineage('${db}', 't_v3_events');"

# Time travel reads historical pre-mutation and intermediate-DV snapshots accurately
run "SELECT count(*) FROM ${db}.t_v3_events AT (SNAPSHOT => '${snap_initial}');"
run "SELECT id FROM ${db}.t_v3_events AT (SNAPSHOT => '${snap_after_del1}') ORDER BY id;"

echo "=== 5. Upgrade v2 -> v3 via ALTER TABLE SET/UNSET OPTIONS with Mixed v2 Pos-Delete + v3 Puffin DV ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
CREATE TABLE ${db}.t_upgrade (
    id BIGINT,
    val VARCHAR
);
INSERT INTO ${db}.t_upgrade VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five');
-- Commit an Iceberg v2 Parquet position-delete file before upgrading to v3
DELETE FROM ${db}.t_upgrade WHERE id = 2;
EOF

run "SELECT format_version, deleted_rows FROM iceberg_row_lineage('${db}', 't_upgrade');"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
ALTER TABLE ${db}.t_upgrade SET OPTIONS ("format-version" = '3', "write.parquet.compression-codec" = 'snappy');
ALTER TABLE ${db}.t_upgrade UNSET OPTIONS ("write.parquet.compression-codec");
EOF

error_of "ALTER TABLE ${db}.t_upgrade SET OPTIONS (\"format-version\" = '2');"
error_of "ALTER TABLE ${db}.t_upgrade UNSET OPTIONS (\"format-version\");"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
ALTER TABLE ${db}.t_upgrade ADD COLUMN tag VARCHAR DEFAULT 'v3_up';
ALTER TABLE ${db}.t_upgrade ADD COLUMN meta VARIANT;
DELETE FROM ${db}.t_upgrade WHERE id = 4;
-- Schema evolution MUST succeed when the snapshot already carries a live .puffin Deletion Vector
ALTER TABLE ${db}.t_upgrade RENAME COLUMN tag TO v3_tag;
UPDATE ${db}.t_upgrade SET val = 'three_v3', meta = parse_json('{"up":3}') WHERE id = 3;
EOF

run "SELECT id, _iceberg_row_id IS NOT NULL, val, v3_tag, meta['up'] FROM ${db}.t_upgrade ORDER BY id;"
run "SELECT min(format_version), sum(if(deletion_vector_path LIKE '%.puffin', 1, 0)), sum(deleted_rows) FROM iceberg_row_lineage('${db}', 't_upgrade');"
run "SELECT summary['total-delete-files'] FROM iceberg_snapshot('${db}', 't_upgrade') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;"

echo "=== 6. Shredded Variant Subcolumn Pushdown, Parquet SBBF Bloom Pruning, and Multi-File RowFetch ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
CREATE TABLE ${db}.t_v3_shred_bloom (
    id BIGINT,
    price DECIMAL(18,2),
    doc VARIANT
) PROPERTIES (
    "format-version" = '3',
    "write.parquet.bloom-filter-enabled.column.id" = 'true',
    "write.parquet.bloom-filter-fpp.column.id" = '0.01'
);
INSERT INTO ${db}.t_v3_shred_bloom VALUES
    (10, 19.50, parse_json('{"is_test":false,"item":{"id":"SKU10","site":"US","seller_id":1001,"title":"Phone A"}}')),
    (40, 89.00, parse_json('{"is_test":true,"item":{"id":"SKU40","site":"EU","seller_id":1002,"title":"Test Phone"}}'));
INSERT INTO ${db}.t_v3_shred_bloom VALUES
    (25, 45.25, parse_json('{"is_test":false,"item":{"id":"SKU25","site":"US","seller_id":1003,"title":"Tablet B"}}')),
    (60, 120.00, parse_json('{"is_test":false,"item":{"id":"SKU60","site":"AP","seller_id":"hetero_seller","title":"Laptop C"}}'));

CREATE TABLE ${db}.t_v3_upd_src (id BIGINT, new_price DECIMAL(18,2)) PROPERTIES ("format-version" = '3');
INSERT INTO ${db}.t_v3_upd_src VALUES (25, 55.75), (60, 135.00);
EOF

# Bloom filter `=` and `IN (...)` + shredded Variant VirtualColumn Prewhere pushdown
run "SELECT id, price, doc['item']['id']::STRING, doc['item']['seller_id']::STRING FROM ${db}.t_v3_shred_bloom WHERE id IN (25, 60, 999) AND TRY_CAST(doc['is_test'] AS BOOLEAN) = FALSE ORDER BY id;"
# Top-N RowFetch late materialization across multiple files
run "SELECT id, doc['item']['title']::STRING FROM ${db}.t_v3_shred_bloom ORDER BY id DESC LIMIT 2;"
# Partial UPDATE ... FROM fetching untouched `doc` lazily via IcebergRowsFetcher across multiple files
run "UPDATE ${db}.t_v3_shred_bloom AS t SET price = s.new_price FROM ${db}.t_v3_upd_src AS s WHERE t.id = s.id;"
run "SELECT id, price, doc['item']['id']::STRING, doc['item']['title']::STRING FROM ${db}.t_v3_shred_bloom ORDER BY id;"
# Cross-catalog VIEW in default catalog over external Iceberg v3 table with shredded Variant subcolumn pushdown
cat <<EOF | bendsql_connect_root
CREATE OR REPLACE VIEW default.default.v_ice_shred_0008 AS
SELECT id, price, doc['item']['id']::STRING AS item_code, doc['item']['title']::STRING AS item_title
FROM iceberg_glue_v3.${db}.t_v3_shred_bloom;
SELECT id, price, item_code, item_title FROM default.default.v_ice_shred_0008 WHERE id >= 25 ORDER BY id;
DROP VIEW default.default.v_ice_shred_0008;
EOF

echo "=== 7. Iceberg ANALYZE TABLE Puffin Statistics, Sort-Order Clustering, and OPTIMIZE TABLE Compaction ==="
# Capture pre-compaction snapshot and exact v3 row-lineage pairs (_iceberg_row_id, _last_updated_sequence_number)
pre_compact_snap=$(run "SELECT snapshot_id FROM iceberg_snapshot('${db}', 't_v3_shred_bloom') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;" | tr -d '[:space:]')
lineage_before=$(run "SELECT id, _iceberg_row_id, _last_updated_sequence_number FROM ${db}.t_v3_shred_bloom ORDER BY id;")

# Before compaction: 3 data files (2 base + 1 update delta) and 1 Puffin DV deleting 2 updated base rows
run "SELECT count(*), sum(if(deletion_vector_path LIKE '%.puffin', 1, 0)), sum(deleted_rows) FROM iceberg_row_lineage('${db}', 't_v3_shred_bloom');"

# ANALYZE TABLE writes a standard Puffin v1 StatisticsFile and commits SetStatistics;
# SET OPTIONS ('write.sort-order' = ...) persists a native Iceberg SortOrder;
# OPTIMIZE TABLE compacts all 3 files into 1 sorted file and physically eliminates the Puffin DV.
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_glue_v3;
ANALYZE TABLE ${db}.t_v3_shred_bloom;
ALTER TABLE ${db}.t_v3_shred_bloom SET OPTIONS ("write.sort-order" = 'id ASC NULLS LAST');
OPTIMIZE TABLE ${db}.t_v3_shred_bloom;
EOF

# After compaction: 1 data file, 0 Puffin DVs, 0 deleted_rows, summary['total-delete-files'] = '0'
run "SELECT count(*), sum(if(deletion_vector_path LIKE '%.puffin', 1, 0)), sum(deleted_rows) FROM iceberg_row_lineage('${db}', 't_v3_shred_bloom');"
run "SELECT operation, summary['total-data-files'], summary['total-delete-files'] FROM iceberg_snapshot('${db}', 't_v3_shred_bloom') ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1;"
run "SELECT id, price, doc['item']['id']::STRING, doc['item']['title']::STRING FROM ${db}.t_v3_shred_bloom ORDER BY id;"

# Every surviving row MUST preserve its exact pre-compaction _iceberg_row_id and _last_updated_sequence_number
lineage_after=$(run "SELECT id, _iceberg_row_id, _last_updated_sequence_number FROM ${db}.t_v3_shred_bloom ORDER BY id;")
if [ "$lineage_before" = "$lineage_after" ]; then
	echo "v3_compaction_lineage_preserved:true"
else
	echo "v3_compaction_lineage_mismatch: before=[$lineage_before] after=[$lineage_after]"
	exit 1
fi

# Re-running OPTIMIZE TABLE on an already-compacted delete-free table MUST be an idempotent no-op
snaps_before_rerun=$(run "SELECT count(*) FROM iceberg_snapshot('${db}', 't_v3_shred_bloom');" | tr -d '[:space:]')
run "OPTIMIZE TABLE ${db}.t_v3_shred_bloom COMPACT;"
snaps_after_rerun=$(run "SELECT count(*) FROM iceberg_snapshot('${db}', 't_v3_shred_bloom');" | tr -d '[:space:]')
if [ "$snaps_before_rerun" = "$snaps_after_rerun" ]; then
	echo "v3_compaction_idempotent_noop:true"
else
	echo "v3_compaction_not_idempotent: $snaps_before_rerun vs $snaps_after_rerun"
	exit 1
fi

# Time travel to pre-compaction snapshot continues reading historical files + Puffin DV cleanly
run "SELECT count(*), sum(price) FROM ${db}.t_v3_shred_bloom AT (SNAPSHOT => '${pre_compact_snap}');"
