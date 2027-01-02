#!/usr/bin/env bash
# Validate Iceberg >8-partition bounded writer fanout, aborted/empty write atomicity,
# 1-based positive schema field IDs + 1000+ partition field IDs on nested types,
# and multi-manifest concurrent snapshot statistics + time-travel reads.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

rest="${ICEBERG_REST_ADDR:-http://localhost:8181}"
warehouse="${ICEBERG_WAREHOUSE:-s3://warehouse/demo/}"
s3_extra="${ICEBERG_S3_CONN_OPTS:-\"s3.endpoint\" = 'http://localhost:9000' \"s3.access-key-id\" = 'admin' \"s3.secret-access-key\" = 'password' \"s3.region\" = 'us-east-1'}"
db="iceberg_scale_and_stats"

run() {
	printf 'USE CATALOG iceberg_rest;\n%s\n' "$1" | bendsql_connect_root
}

cleanup() {
	printf 'CREATE CATALOG IF NOT EXISTS iceberg_rest TYPE = ICEBERG CONNECTION = (TYPE = '\''rest'\'' ADDRESS = '\''%s'\'' warehouse = '\''%s'\'' %s);\nUSE CATALOG iceberg_rest;\nDROP TABLE IF EXISTS %s.t_fanout;\nDROP TABLE IF EXISTS %s.t_nested;\nDROP TABLE IF EXISTS %s.t_manifests;\nDROP DATABASE IF EXISTS %s;\n' \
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

CREATE TABLE ${db}.t_fanout (
    id BIGINT,
    bucket_id INT,
    tag VARCHAR
) PARTITION BY (bucket_id);

-- Empty write produces 0 snapshots
INSERT INTO ${db}.t_fanout SELECT 1, 1, 'none' WHERE 1 = 0;

-- Single-block 24-partition fanout (> MAX_CONCURRENT_PARTITION_WRITERS = 8) incl. NULL key
INSERT INTO ${db}.t_fanout
SELECT
    number::BIGINT,
    if(number % 24 = 23, NULL, (number % 24)::INT),
    concat('k_', to_string(number))
FROM numbers(48);
EOF

echo "=== 1. 24-partition fanout + NULL partition + aborted write atomicity ==="
run "SELECT count(*) FROM iceberg_snapshot('${db}', 't_fanout');"
run "SELECT sum(added_data_files_count) FROM iceberg_manifest('${db}', 't_fanout');"
run "SELECT count(*), sum(id) FROM ${db}.t_fanout;"
run "SELECT id, tag FROM ${db}.t_fanout WHERE bucket_id = 17 ORDER BY id;"
run "SELECT id, tag FROM ${db}.t_fanout WHERE bucket_id IS NULL ORDER BY id;"

# Aborted write must not publish partial files
if printf 'USE CATALOG iceberg_rest;\nINSERT INTO %s.t_fanout SELECT number::BIGINT, to_int32(if(number = 10, '\''bad'\'', '\''1'\'')), '\''x'\'' FROM numbers(16);\n' "$db" | bendsql_connect_root >/dev/null 2>&1; then
	echo "UNEXPECTED_SUCCESS"
else
	echo "aborted_insert_rejected"
fi
run "SELECT count(*) FROM iceberg_snapshot('${db}', 't_fanout');"
run "SELECT count(*) FROM ${db}.t_fanout;"

echo "=== 2. Nested Tuple/Array/Map/Decimal schema field IDs (>= 1) & partition field IDs (>= 1000) ==="
cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
CREATE TABLE ${db}.t_nested (
    id BIGINT,
    region VARCHAR,
    amt DECIMAL(18, 2),
    buyer Tuple(uid BIGINT, tags Array(VARCHAR), meta Tuple(tier INT, vip BOOLEAN)),
    attrs Map(VARCHAR, INT)
) PARTITION BY (region);

INSERT INTO ${db}.t_nested VALUES
    (1, 'BR', 105.25, (1001, ['fast', 'app'], (3, true)), {'clicks': 7}),
    (2, 'AR', 88.50,  (1002, ['web'], (1, false)), {'clicks': 2}),
    (3, 'BR', 210.75, (1003, ['vip'], (5, true)), {'clicks': 15});
EOF

curl -sf "${rest}/v1/namespaces/${db}/tables/t_nested" | python3 -c '
import json, sys
doc = json.load(sys.stdin)["metadata"]
schema = next(s for s in doc["schemas"] if s["schema-id"] == doc["current-schema-id"])
ids = []
def walk(obj):
    if isinstance(obj, dict):
        for k in ("id", "element-id", "key-id", "value-id"):
            if k in obj and isinstance(obj[k], int):
                ids.append(obj[k])
        for v in obj.values():
            walk(v)
    elif isinstance(obj, list):
        for item in obj:
            walk(item)
walk(schema["fields"])
top_ids = [f["id"] for f in schema["fields"]]
spec = next(p for p in doc["partition-specs"] if p["spec-id"] == doc["default-spec-id"])
part_ids = [ (f["field-id"], f["source-id"]) for f in spec["fields"] ]
assert len(top_ids) == 5 and top_ids == sorted(top_ids) and top_ids[0] == 1, f"bad top_ids: {top_ids}"
assert len(ids) == len(set(ids)) and min(ids) == 1, f"bad field ids: {ids}"
assert all(fid >= 1000 and sid == 2 for fid, sid in part_ids), f"bad part_ids: {part_ids}"
print(f"schema_ids_valid: top_count={len(top_ids)} total_unique={len(ids)} min={min(ids)} part_source={part_ids[0][1]} part_id_ge_1000={part_ids[0][0] >= 1000}")
'

run "SELECT id, buyer['uid'], buyer['meta']['tier'], attrs['clicks'], amt FROM ${db}.t_nested WHERE region = 'BR' ORDER BY id;"

echo "=== 3. Multi-manifest concurrent snapshot statistics & time-travel snapshot stats ==="
run "CREATE TABLE ${db}.t_manifests (id BIGINT, part INT, v BIGINT) PARTITION BY (part);"
for b in $(seq 0 9); do
	base=$((b * 10))
	run "INSERT INTO ${db}.t_manifests SELECT (number + ${base})::BIGINT, (number % 2)::INT, ((number + ${base}) * 10)::BIGINT FROM numbers(10);" >/dev/null
	if [ "$b" -eq 2 ]; then
		snap3=$(run "SELECT snapshot_id FROM iceberg_snapshot('${db}', 't_manifests') WHERE snapshot_id NOT IN (SELECT parent_id FROM iceberg_snapshot('${db}', 't_manifests') WHERE parent_id IS NOT NULL);")
	fi
done

run "SELECT num_rows, number_of_blocks, number_of_segments FROM system.tables WHERE database = '${db}' AND name = 't_manifests';"
run "SELECT count(*), sum(v) FROM ${db}.t_manifests WHERE id >= 70;"
run "SELECT count(*) FROM ${db}.t_manifests WHERE id > 99999;"
run "SELECT count(*), max(id) FROM ${db}.t_manifests AT (SNAPSHOT => '${snap3}');"

echo "=== 4. Iceberg adaptive multi-bucket CSE, time-travel snapshot isolation & nullable grouped IN ==="
run "SELECT b1.c1, b2.c2, b3.c3, b4.s4 FROM (SELECT count(*) AS c1 FROM ${db}.t_manifests WHERE id < 20) b1, (SELECT count(*) AS c2 FROM ${db}.t_manifests WHERE id >= 20 AND id < 50) b2, (SELECT count(*) AS c3 FROM ${db}.t_manifests WHERE id >= 50 AND id < 80) b3, (SELECT sum(v) AS s4 FROM ${db}.t_manifests WHERE id >= 80) b4;"
run "SELECT (SELECT count(*) FROM ${db}.t_manifests), (SELECT count(*) FROM ${db}.t_manifests AT (SNAPSHOT => '${snap3}'));"
run "SELECT count(*), sum(v) FROM ${db}.t_manifests WHERE id IN (SELECT id FROM ${db}.t_manifests GROUP BY id HAVING sum(v) >= 900);"
