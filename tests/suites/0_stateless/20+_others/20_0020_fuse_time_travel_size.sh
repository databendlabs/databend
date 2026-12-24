#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

stmt "create or replace database test_fuse_time_travel_size" 

aws_s3 rm --recursive s3://testbucket/test_fuse_time_travel_size/

stmt "create table test_fuse_time_travel_size.t(c int) 's3://testbucket/test_fuse_time_travel_size/' ${S3_CONNECTION}"

stmt "insert into test_fuse_time_travel_size.t values (1),(2)" 

result_size=$(echo "select time_travel_size from fuse_time_travel_size('test_fuse_time_travel_size')" | bendsql_connect_root)

expected_size=$(aws_s3 ls --recursive s3://testbucket/test_fuse_time_travel_size/ | awk '{sum += $3} END {print sum}')

if [ $((result_size - expected_size)) -lt 10 ] && [ $((expected_size - result_size)) -lt 10 ]; then
    echo "Size difference is less than 10 bytes"
else
    echo "Size difference is too large: result_size=$result_size, expected_size=$expected_size"
    exit 1
fi
    
stmt "alter table test_fuse_time_travel_size.t SET OPTIONS (data_retention_period_in_hours = 240);"

stmt "drop table test_fuse_time_travel_size.t"

query "select is_dropped from fuse_time_travel_size('test_fuse_time_travel_size')"

query "select is_dropped from fuse_time_travel_size('test_fuse_time_travel_size', 't')"

query "select data_retention_period_in_hours from fuse_time_travel_size('test_fuse_time_travel_size')"


