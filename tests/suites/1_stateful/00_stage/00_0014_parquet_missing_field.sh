#!/usr/bin/env bash
# most features are tested in sqllogic tests with diff type of external stages
# this test is mainly to test internal stage and user stage (and paths) is parsed and used correctly, the file content is not important

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

stmt "DROP TABLE IF EXISTS ontime"
stmt "DROP STAGE IF EXISTS data"

comment "create table ontime ..."
cat $TESTS_DATA_DIR/ddl/ontime.sql |  bendsql_connect_root
stmt "ALTER TABLE ontime ADD COLUMN new_col int NOT NULL DEFAULT 3;"

comment "create stage data..."
aws_s3 cp "$TESTS_DATA_DIR"/ontime_200.parquet s3://testbucket/00_0014/ontime_200.parquet
echo "create stage data url='s3://testbucket/00_0014/' ${S3_CONNECTION};" |  bendsql_connect_root

query "copy into ontime from @data/ontime_200.parquet FILE_FORMAT = (type = parquet  missing_field_as = field_default);"
query " select tail_number, new_col from ontime where dayofmonth=1 order by new_col"

query "copy into ontime from @data/ontime_200.parquet FILE_FORMAT = (type = parquet  missing_field_as = 'field_default') force=true;"

stmt "DROP TABLE IF EXISTS ontime"
stmt "DROP STAGE IF EXISTS data"