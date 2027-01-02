#!/usr/bin/env bash
# COPY INTO Paimon tables on a cluster: append-only tables and fixed-bucket primary-key
# tables (routed across nodes by bucket via TableWriteRoute) load through distributed COPY.

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

sql() {
	bendsql_connect_root -n --query="$1"
}

# Print the error a statement is expected to return.
error_of() {
	echo ">>>> $1"
	if bendsql_connect_root -n --query="$1" 2>&1; then
		echo "FAIL: expected an error"
		exit 1
	fi
	echo "<<<<"
}

snapshots() {
	sql "SELECT count(snapshot_id) FROM paimon_fs.regression.\"$1\$snapshots\";" | tail -n 1 | tr -d '[:space:]'
}

prepare_log=$(mktemp)
if ! "${CURDIR}"/../../../sqllogictests/scripts/prepare_paimon_fs_data.sh >"${prepare_log}" 2>&1; then
	echo "FAIL: paimon warehouse prepare failed"
	cat "${prepare_log}"
	exit 1
fi

sql "DROP CATALOG IF EXISTS paimon_fs" >/dev/null
sql "CREATE CATALOG paimon_fs TYPE = PAIMON CONNECTION = (${PAIMON_CATALOG_CONNECTION})" >/dev/null

url="s3://testbucket/paimon_cluster_copy/"
aws_s3 rm --recursive "${url}"
# Several files so that every node of the cluster has some to load.
for i in 0 1 2 3 4 5 6 7; do
	seq $((i * 1000)) $((i * 1000 + 999)) | awk '{print $1 ",v" $1}' | aws_s3 cp - "${url}f${i}.csv"
done
# A COPY transform can not take a connection, so it reads through a stage.
sql "CREATE OR REPLACE STAGE paimon_cluster_copy URL = '${url}' ${S3_CONNECTION}" >/dev/null

echo "===== COPY without FORCE is rejected ====="
error_of "COPY INTO paimon_fs.regression.write_append FROM '${url}' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV)"

echo "===== COPY into an append-only table ====="
before=$(snapshots write_append)
sql "COPY INTO paimon_fs.regression.write_append FROM '${url}' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV) FORCE = TRUE" | wc -l | sed 's/ //g'
after=$(snapshots write_append)
echo "snapshot_delta=$((after - before))"
sql "SELECT count(*), sum(id), count(DISTINCT value) FROM paimon_fs.regression.write_append"

echo "===== COPY into a fixed-bucket primary-key table ====="
before=$(snapshots write_pk_part_b2)
sql "COPY INTO paimon_fs.regression.write_pk_part_b2 FROM (SELECT \$1, \$2, \$1 % 5 FROM @paimon_cluster_copy) FILE_FORMAT = (TYPE = CSV) FORCE = TRUE" | wc -l | sed 's/ //g'
after=$(snapshots write_pk_part_b2)
echo "snapshot_delta=$((after - before))"
sql "SELECT total_record_count FROM paimon_fs.regression.\"write_pk_part_b2\$snapshots\";"
sql "SELECT \`partition\`, record_count FROM paimon_fs.regression.\"write_pk_part_b2\$partitions\" ORDER BY \`partition\`;"

echo "===== COPY into a fixed-bucket primary-key table (enable_distributed_copy_into = 0) ====="
before=$(snapshots write_pk_part_b8)
sql "SET enable_distributed_copy_into = 0; COPY INTO paimon_fs.regression.write_pk_part_b8 FROM (SELECT \$1, \$2, \$1 % 5 FROM @paimon_cluster_copy) FILE_FORMAT = (TYPE = CSV) FORCE = TRUE" | wc -l | sed 's/ //g'
after=$(snapshots write_pk_part_b8)
echo "snapshot_delta=$((after - before))"
sql "SELECT total_record_count FROM paimon_fs.regression.\"write_pk_part_b8\$snapshots\";"
sql "SELECT \`partition\`, record_count FROM paimon_fs.regression.\"write_pk_part_b8\$partitions\" ORDER BY \`partition\`;"

sql "DROP STAGE paimon_cluster_copy" >/dev/null
aws_s3 rm --recursive "${url}"
