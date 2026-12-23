#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh


echo "drop stage if exists s1" | bendsql_connect_root

## Copy from internal stage
echo "CREATE STAGE s1;" | bendsql_connect_root

prefix=$(stage_s3_prefix @s1 -uroot) || exit 1
for file in ontime_200.csv ontime_200.csv.gz ontime_200.csv.zst; do
	aws_s3 cp "s3://testbucket/data/$file" "$prefix$file" || exit 1
	aws_s3 cp "s3://testbucket/data/$file" "${prefix}dir/$file" || exit 1
done

## List files in internal stage
echo "=== List files in internal stage ==="
echo "list @s1" | bendsql_connect_root | awk '{print $1}' | sort

## Remove internal stage file
echo "=== Test remove internal stage file ==="
echo "remove @s1/ontime_200.csv.gz" | bendsql_connect_root
echo "remove @s1/dir/ontime_200.csv.gz" | bendsql_connect_root
echo "list @s1/dir/" | bendsql_connect_root | awk '{print $1}'| sort
echo "list @s1" | bendsql_connect_root | awk '{print $1}' | sort

## Remove internal stage file with pattern
echo "=== Test remove internal stage file with pattern ==="
echo "remove @s1/dir/ PATTERN = '.*zst'" | bendsql_connect_root
echo "list @s1" | bendsql_connect_root | awk '{print $1}' | sort
echo "remove @s1 PATTERN = 'ontime.*'" | bendsql_connect_root
echo "list @s1" | bendsql_connect_root | awk '{print $1}' | sort

echo "drop stage s1" | bendsql_connect_root
