#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

echo "drop table if exists sample_table" | bendsql_connect_root
echo "drop stage if exists s1" | bendsql_connect_root

## Create table
cat <<EOF | bendsql_connect_root
CREATE TABLE sample_table
(
    Id      INT NOT NULL,
    City    VARCHAR NOT NULL,
    Score   INT NOT NULL,
    Country VARCHAR NOT NULL DEFAULT 'China'
);
EOF

## Copy from internal stage
echo "CREATE STAGE s1 FILE_FORMAT = (TYPE = CSV)" | bendsql_connect_root
prefix=$(stage_s3_prefix @s1 -uroot) || exit 1
aws_s3 cp s3://testbucket/data/csv/sample.csv "${prefix}sample.csv" || exit 1
echo "list @s1" | bendsql_connect_root | awk '{print $1}'

## Insert with stage use http API
curl -s -u root: -XPOST "http://localhost:${QUERY_HTTP_HANDLER_PORT}/v1/query" --header 'Content-Type: application/json' -d '{"sql": "replace into sample_table (Id, City, Score) ON(Id) VALUES", "stage_attachment": {"location": "@s1/sample.csv", "copy_options": {"purge": "true"}}, "pagination": { "wait_time_secs": 3}}' | jq -r '.stats.scan_progress.bytes,.error'

# LIST may be cached, so check the actual objects in S3.
[[ $(count_s3_objects "${prefix}sample.csv") == 0 ]] || exit 1

echo "select * from sample_table order by id" | bendsql_connect_root


# use placeholder (?, ?, ?)
aws_s3 cp s3://testbucket/data/csv/sample.csv "${prefix}sample1.csv" || exit 1
curl -s -u root: -XPOST "http://localhost:${QUERY_HTTP_HANDLER_PORT}/v1/query" --header 'Content-Type: application/json' -d '{"sql": "replace into sample_table (Id, City, Score) ON(Id) values (?,?,?)", "stage_attachment": {"location": "@s1/sample1.csv", "copy_options": {"purge": "true"}}, "pagination": { "wait_time_secs": 3}}' | jq -r '.stats.scan_progress.bytes, .error'
echo "select * from sample_table order by id" | bendsql_connect_root

# use placeholder (?, ?, 1+1)
aws_s3 cp s3://testbucket/data/csv/sample_2_columns.csv "${prefix}sample2.csv" || exit 1

curl -s -u root: -XPOST "http://localhost:${QUERY_HTTP_HANDLER_PORT}/v1/query" --header 'Content-Type: application/json' -d '{"sql": "replace into sample_table (Id, City, Score) ON(Id) values (?,?,1+1)", "stage_attachment": {"location": "@s1/sample2.csv", "copy_options": {"purge": "true"}}, "pagination": { "wait_time_secs": 3}}' | jq -r '.stats.scan_progress.bytes, .error'
echo "select * from sample_table order by id" | bendsql_connect_root

aws_s3 cp s3://testbucket/data/csv/sample_3_replace.csv "${prefix}sample3.csv" || exit 1
curl -s -u root: -XPOST "http://localhost:${QUERY_HTTP_HANDLER_PORT}/v1/query" --header 'Content-Type: application/json' -d '{"sql": "replace into sample_table (Id, City, Score) ON(Id) values (?,?,?)", "stage_attachment": {"location": "@s1/sample3.csv", "copy_options": {"purge": "true"}}, "pagination": { "wait_time_secs": 3}}' | jq -r '.stats.scan_progress.bytes, .error'
echo "select * from sample_table order by id" | bendsql_connect_root

# duplicate value would show error and would not take effect
aws_s3 cp s3://testbucket/data/csv/sample_3_duplicate.csv "${prefix}sample4.csv" || exit 1
curl -s -u root: -XPOST "http://localhost:${QUERY_HTTP_HANDLER_PORT}/v1/query" --header 'Content-Type: application/json' -d '{"sql": "replace into sample_table (Id, City, Score) ON(Id) values (?,?,?)", "stage_attachment": {"location": "@s1/sample4.csv", "copy_options": {"purge": "true"}}, "pagination": { "wait_time_secs": 3}}' | jq -r '.error'
echo "select * from sample_table order by id" | bendsql_connect_root

### Drop table.
echo "drop table sample_table" | bendsql_connect_root
echo "drop stage if exists s1" | bendsql_connect_root
