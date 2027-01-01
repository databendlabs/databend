#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

echo "drop stage if exists presign_stage" | bendsql_connect_root

echo "CREATE STAGE presign_stage;" | bendsql_connect_root
prefix=$(stage_s3_prefix @presign_stage -uroot) || exit 1
aws_s3 cp s3://testbucket/data/ontime_200.csv "${prefix}ontime_200.csv" || exit 1

# Here is the a magic of curl.
# -s: make curl silent to avoid pollute our result.
# -w "%{http_code}": only print http code so that we can use this for test.
# -o /dev/null: redirect content to /dev/null to avoid pollute our result.
# cut -f 3: get the third value of output - the url.
curl -s -w "%{http_code}\n" -o /dev/null "`echo "PRESIGN @presign_stage/ontime_200.csv" | bendsql_connect_root | cut -f 3`"

## Drop table.
echo "drop stage if exists presign_stage" | bendsql_connect_root
