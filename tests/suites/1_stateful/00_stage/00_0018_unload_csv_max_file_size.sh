#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

name="unload_csv_max_file_size"

path="s3://testbucket/$name/"
aws_s3 rm --recursive "$path"

stmt "drop stage if exists ${name};"
stmt "create stage ${name} url='$path' ${S3_CONNECTION}"
stmt "copy into @${name} from (select * from numbers(100000000)) max_file_size=100000 file_format=(type=csv)"

echo "select count(\$1) from @${name} (file_format => 'csv')" | bendsql_connect_root

file_sizes=($(aws_s3 ls --recursive "$path" | awk '{print $3}' | sort -n -r))
max_size=${file_sizes[1]}

if [ "$max_size" -gt 120000 ]; then
    echo "max_size is $max_size"
fi
stmt "drop stage if exists ${name};"
