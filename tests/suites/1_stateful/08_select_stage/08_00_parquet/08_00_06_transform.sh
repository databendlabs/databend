#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../../shell_env.sh

echo "drop table if exists t1;" | bendsql_connect_root
echo "CREATE TABLE t1 (id INT, age INT);" | bendsql_connect_root
echo "insert into t1 (id, age) values(1,3), (4, 6);" | bendsql_connect_root

DATADIR="s3://testbucket/08_00_06/"
aws_s3 rm --recursive "${DATADIR}"
echo "copy into '${DATADIR}' ${S3_CONNECTION} from t1 FILE_FORMAT = (type = PARQUET);" | bendsql_connect_root | cut -d$'\t' -f1,2
printf '' | aws_s3 cp - "${DATADIR}transform.csv"
# A COPY transform can not take a connection, so it reads through a stage.
echo "create or replace stage s_08_00_06 url = '${DATADIR}' ${S3_CONNECTION};" | bendsql_connect_root


echo '--- copy from stage with transform'
echo "drop table if exists t2;" | bendsql_connect_root
echo "CREATE TABLE t2 (a INT32);" | bendsql_connect_root

echo "copy into t2 from (select (t.id+1) from @s_08_00_06 t)  PATTERN='.*parquet';" | bendsql_connect_root > /dev/null
echo "select * from t2 order by a;" | bendsql_connect_root

echo "drop stage s_08_00_06;" | bendsql_connect_root
aws_s3 rm --recursive "${DATADIR}"
