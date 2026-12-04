#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

db="iceberg_copy_into"
dir="/tmp/${db}"

rm -rf "${dir}"
mkdir -p "${dir}/csv" "${dir}/bad" "${dir}/parquet" "${dir}/purge"
printf '1,a\n2,b\n' >"${dir}/csv/f1.csv"
printf '3,c\n' >"${dir}/csv/f2.csv"
printf '4,d\nx,e\n5,f\n' >"${dir}/bad/f3.csv"
printf '6,g\n' >"${dir}/purge/f4.csv"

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

# Iceberg keeps no COPY load history, so FORCE is required to state that files may load twice.
error_of "COPY INTO ${db}.t FROM 'fs://${dir}/csv/' FILE_FORMAT = (TYPE = CSV)"
error_of "COPY INTO ${db}.t FROM 'fs://${dir}/csv/' FILE_FORMAT = (TYPE = CSV) PURGE = TRUE"

# Both files are committed as one snapshot.
before=$(snapshots t)
run "COPY INTO ${db}.t FROM 'fs://${dir}/csv/' FILE_FORMAT = (TYPE = CSV) FORCE = TRUE;"
after=$(snapshots t)
echo "new snapshots: $((after - before))"
run "SELECT * FROM ${db}.t ORDER BY a;"

# A transform query loads the same way.
run "COPY INTO ${db}.t FROM (SELECT \$1 + 10, upper(\$2) FROM 'fs://${dir}/csv/') FILE_FORMAT = (TYPE = CSV) FORCE = TRUE;"
run "SELECT * FROM ${db}.t ORDER BY a;"

# ON_ERROR = CONTINUE skips the bad row and reports it per file.
run "COPY INTO ${db}.t FROM 'fs://${dir}/bad/' FILE_FORMAT = (TYPE = CSV) FORCE = TRUE ON_ERROR = CONTINUE;"
run "SELECT * FROM ${db}.t WHERE a BETWEEN 4 AND 5 ORDER BY a;"

# PURGE removes the loaded files after the commit.
run "COPY INTO ${db}.t FROM 'fs://${dir}/purge/' FILE_FORMAT = (TYPE = CSV) FORCE = TRUE PURGE = TRUE;"
echo "files left after purge: $(ls "${dir}/purge" | wc -l | sed 's/ //g')"
run "SELECT count(*) FROM ${db}.t;"

# Unload from Iceberg and load the Parquet files back by column name into a reordered table.
run "COPY INTO 'fs://${dir}/parquet/' FROM ${db}.t FILE_FORMAT = (TYPE = PARQUET);" >/dev/null
run "COPY INTO ${db}.t2 FROM 'fs://${dir}/parquet/' FILE_FORMAT = (TYPE = PARQUET) FORCE = TRUE;" >/dev/null
run "SELECT b, a FROM ${db}.t2 ORDER BY a;"

cat <<EOF | bendsql_connect_root
USE CATALOG iceberg_rest;
DROP TABLE ${db}.t;
DROP TABLE ${db}.t2;
DROP DATABASE ${db};
EOF

rm -rf "${dir}"
