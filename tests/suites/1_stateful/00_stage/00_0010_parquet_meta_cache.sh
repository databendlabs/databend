#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh
stmt "DROP STAGE IF EXISTS s1;"
prefix=s3://testbucket/00_0010_parquet_meta_cache/
echo "CREATE STAGE s1 URL = '$prefix' ${S3_CONNECTION};" | bendsql_connect_root || exit 1
trap 'aws_s3 rm "$prefix" --recursive' EXIT

aws_s3 cp s3://testbucket/data/parquet/tuple.parquet "${prefix}parquet_cache.parquet" || exit 1
query "select /*+ set_var(parquet_fast_read_bytes=0) */ * from @s1/parquet_cache.parquet"

aws_s3 cp s3://testbucket/data/parquet/variant.parquet "${prefix}parquet_cache.parquet" || exit 1
query "select /*+ set_var(parquet_fast_read_bytes=0) */ * from @s1/parquet_cache.parquet"

stmt "DROP STAGE IF EXISTS s1;"
