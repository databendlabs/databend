#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

run_bendsql() {
  bendsql_connect_root <<SQL
$1
SQL
}

# Should be <root>/tests/data/

for transform in 'false'  'true'
do
	for force in 'false'  'true'
	do
		for purge in 'false'  'true'
		do
			table="test_max_files_force_${force}_purge_${purge}_transform_${transform}"
			run_bendsql "
DROP TABLE IF EXISTS ${table};
CREATE TABLE ${table} (
				id INT,
				c1 INT
			) ENGINE=FUSE;
"
		done
	done
done

# A COPY transform can not take a connection, so it reads through a stage.
stmt "create or replace stage s_00_0004 url='s3://testbucket/00_0004/' ${S3_CONNECTION}"

gen_files() {
cat << EOF | aws_s3 cp - s3://testbucket/00_0004/f1.csv
1,1
2,2
EOF

cat << EOF | aws_s3 cp - s3://testbucket/00_0004/f2.csv
3,3
4,4
EOF

cat << EOF | aws_s3 cp - s3://testbucket/00_0004/f3.csv
5,5
6,6
EOF
}

for transform in 'false'  'true'
do
	for force in 'false'  'true'
	do
		for purge in 'false'  'true'
		do
			gen_files
			echo "--- force = ${force}, purge = ${purge}, transform = ${transform}"
			for i in {1..3}
			do
				table="test_max_files_force_${force}_purge_${purge}_transform_${transform}"
				if [ "$transform" = true ]; then
					copied=$(echo "copy into ${table} from @s_00_0004 FILE_FORMAT = (type = CSV) max_files=2 force=${force} purge=${purge}" | bendsql_connect_root | wc -l |  sed 's/ //g')
        else
					copied=$(echo "copy into ${table} from (select \$1, \$2 from @s_00_0004) FILE_FORMAT = (type = CSV) max_files=2 force=${force} purge=${purge}" | bendsql_connect_root | wc -l |  sed 's/ //g')
        fi
				copied_rows=$(echo "select count(*) from ${table}" | bendsql_connect_root)
				remain=$(aws_s3 ls s3://testbucket/00_0004/ | wc -l |  sed 's/ //g')
				echo "copied ${copied} files with ${copied_rows} rows, remain ${remain} files"
			done
		done
	done
done

for transform in 'false'  'true'
do
	for force in 'false'  'true'
	do
		for purge in 'false'  'true'
		do
			table="test_max_files_force_${force}_purge_${purge}_transform_${transform}"
			run_bendsql "
DROP TABLE IF EXISTS ${table};
"
		done
	done
done


DIR=/tmp/00_0004_2
TABLE=test_max_files_limit
stmt "drop table if exists ${TABLE}"
stmt "create table ${TABLE} (a int, b int)"

rm -rf ${DIR}
mkdir ${DIR}
for i in {1..15001}
do
	echo "${i},1" > ${DIR}/f${i}.csv
done
aws_s3 rm --recursive s3://testbucket/00_0004_2/
aws_s3 sync ${DIR} s3://testbucket/00_0004_2/

stmt "copy into ${TABLE} from 's3://testbucket/00_0004_2/' ${S3_CONNECTION} FILE_FORMAT = (type = CSV)"
stmt "copy into ${TABLE} from 's3://testbucket/00_0004_2/' ${S3_CONNECTION} FILE_FORMAT = (type = CSV) force=true"
query "copy into ${TABLE} from 's3://testbucket/00_0004_2/' ${S3_CONNECTION} FILE_FORMAT = (type = CSV) force=true purge=true return_failed_only=true"
query "drop table ${TABLE}"
