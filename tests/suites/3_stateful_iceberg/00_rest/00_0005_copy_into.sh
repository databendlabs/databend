#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

db="iceberg_copy_into"
dir="/tmp/${db}"

# The files are prepared locally, then uploaded to the test S3 server.
url="s3://testbucket/${db}"
rm -rf "${dir}"
aws_s3 rm --recursive "${url}/"
mkdir -p "${dir}/csv" "${dir}/bad" "${dir}/parquet" "${dir}/purge" "${dir}/abort"
printf '1,a\n2,b\n' >"${dir}/csv/f1.csv"
printf '3,c\n' >"${dir}/csv/f2.csv"
printf '4,d\nx,e\n5,f\n' >"${dir}/bad/f3.csv"
printf '6,g\n' >"${dir}/purge/f4.csv"
# A small valid file finishes and reaches the commit sink before the bad last row of the
# large file aborts the load.
printf '7,h\n' >"${dir}/abort/f5.csv"
{
	seq 100 100099 | awk '{print $1 ",v" $1}'
	echo 'x,bad'
} >"${dir}/abort/f6.csv"
aws_s3 sync "${dir}" "${url}/"

# Run one statement in the iceberg catalog and print the error it is expected to return.
error_of() {
	echo ">>>> $1"
	printf 'USE CATALOG iceberg_rest;\n%s\n' "$1" | bendsql_connect_root 2>&1
	echo "<<<<"
}

run() {
	printf 'USE CATALOG iceberg_rest;\n%s\n' "$1" | bendsql_connect_root
}

snapshots() {
	run "SELECT count(*) FROM iceberg_snapshot('${db}', '$1');"
}

cat <<EOF | bendsql_connect_root
CREATE CATALOG IF NOT EXISTS iceberg_rest TYPE = ICEBERG CONNECTION = (
    TYPE = 'rest' ADDRESS = 'http://localhost:8181' warehouse = 's3://warehouse/demo/' "s3.endpoint" = 'http://localhost:9000' "s3.access-key-id" = 'admin' "s3.secret-access-key" = 'password' "s3.region" = 'us-east-1'
);
USE CATALOG iceberg_rest;
DROP TABLE IF EXISTS ${db}.t;
DROP TABLE IF EXISTS ${db}.t2;
DROP DATABASE IF EXISTS ${db};
CREATE DATABASE ${db};
CREATE TABLE ${db}.t (a bigint, b string);
CREATE TABLE ${db}.t2 (b string, a bigint);
EOF

# A COPY transform can not take a connection, so it reads through a stage.
echo "CREATE OR REPLACE STAGE ${db}_csv URL = '${url}/csv/' ${S3_CONNECTION};" | bendsql_connect_root

# Default COPY INTO (FORCE = FALSE) atomically records snapshot-linked load history:
# the first load commits both files in one snapshot, and a repeat load skips duplicates.
before=$(snapshots t)
run "COPY INTO ${db}.t FROM '${url}/csv/' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV);"
after=$(snapshots t)
echo "new snapshots: $((after - before))"
run "SELECT * FROM ${db}.t ORDER BY a;"

before=$(snapshots t)
run "COPY INTO ${db}.t FROM '${url}/csv/' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV);"
after=$(snapshots t)
echo "new snapshots on idempotent retry: $((after - before))"
run "SELECT * FROM ${db}.t ORDER BY a;"

# A transform query loads the same way.
run "COPY INTO ${db}.t FROM (SELECT \$1 + 10, upper(\$2) FROM @${db}_csv) FILE_FORMAT = (TYPE = CSV) FORCE = TRUE;"
run "SELECT * FROM ${db}.t ORDER BY a;"

# ON_ERROR = CONTINUE skips the bad row and reports it per file.
run "COPY INTO ${db}.t FROM '${url}/bad/' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV) FORCE = TRUE ON_ERROR = CONTINUE;"
run "SELECT * FROM ${db}.t WHERE a BETWEEN 4 AND 5 ORDER BY a;"

# A failed COPY commits nothing, not even the files finished before the error.
before=$(snapshots t)
error_of "COPY INTO ${db}.t FROM '${url}/abort/' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV) FORCE = TRUE"
# The aborted sink used to commit in a background task, so give it time before checking.
sleep 2
after=$(snapshots t)
echo "new snapshots after a failed COPY: $((after - before))"
run "SELECT count(*) FROM ${db}.t;"

# PURGE removes the loaded files after the commit.
run "COPY INTO ${db}.t FROM '${url}/purge/' ${S3_CONNECTION} FILE_FORMAT = (TYPE = CSV) FORCE = TRUE PURGE = TRUE;"
echo "files left after purge: $(aws_s3 ls "${url}/purge/" | wc -l | sed 's/ //g')"
run "SELECT count(*) FROM ${db}.t;"

# Unload from Iceberg and load the Parquet files back by column name into a reordered table.
run "COPY INTO '${url}/parquet/' ${S3_CONNECTION} FROM ${db}.t FILE_FORMAT = (TYPE = PARQUET);" >/dev/null
run "COPY INTO ${db}.t2 FROM '${url}/parquet/' ${S3_CONNECTION} FILE_FORMAT = (TYPE = PARQUET) FORCE = TRUE;" >/dev/null
run "SELECT b, a FROM ${db}.t2 ORDER BY a;"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
DROP TABLE ${db}.t;
DROP TABLE ${db}.t2;
DROP DATABASE ${db};
EOF
echo "DROP STAGE ${db}_csv;" | bendsql_connect_root

rm -rf "${dir}"
aws_s3 rm --recursive "${url}/"
