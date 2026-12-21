#!/usr/bin/env bash

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

user=drop_user_stage_0000
neighbor=${user}_neighbor
password=stage_test_password
new_password=new_stage_test_password

cleanup() {
	bendsql_connect_root_null --query="DROP USER IF EXISTS $user; DROP USER IF EXISTS $neighbor;"
}

write_stage_file() {
	bendsql_connect_user "$1" "$2" --output null --query="
REMOVE @~;
COPY INTO @~/nested/ FROM (SELECT 1) FILE_FORMAT = (TYPE = CSV) SINGLE = TRUE;
"
}

count_stage_files() {
	bendsql_connect_user "$1" "$2" --output tsv \
		--query="SELECT count(*) FROM list_stage(location => '@~')"
}

count_s3_objects() {
	aws --endpoint-url "$STORAGE_S3_ENDPOINT_URL" s3api list-objects-v2 \
		--bucket "$STORAGE_S3_BUCKET" --prefix "${STORAGE_S3_ROOT%/}/stage/user/$user/" \
		--query 'length(Contents || `[]`)' --output json
}

cleanup
trap cleanup EXIT
bendsql_connect_root_null --query="
CREATE USER $user IDENTIFIED BY '$password';
CREATE USER $neighbor IDENTIFIED BY '$password';
"
write_stage_file "$user" "$password"
write_stage_file "$neighbor" "$password"

printf 'Stage files before drop: '
count_stage_files "$user" "$password"
printf 'S3 objects before drop: '
count_s3_objects

bendsql_connect_root_null --query="DROP USER $user; DROP USER IF EXISTS $user;"

printf 'S3 objects after drop: '
count_s3_objects

bendsql_connect_root_null --query="CREATE USER $user IDENTIFIED BY '$new_password';"

printf 'After recreating the user: '
count_stage_files "$user" "$new_password"
printf 'Neighbor stage: '
count_stage_files "$neighbor" "$password"

for attempt in 1 2 3; do
	bendsql_connect_root_null --query="CREATE USER IF NOT EXISTS $user IDENTIFIED BY '$new_password';"
	write_stage_file "$user" "$new_password"
	printf 'S3 objects before concurrent drop %s: ' "$attempt"
	count_s3_objects

	bendsql_connect_root_null --query="DROP USER IF EXISTS $user;" &
	first_drop=$!
	bendsql_connect_root_null --query="DROP USER IF EXISTS $user;" &
	second_drop=$!
	status=0
	wait "$first_drop" || status=$?
	wait "$second_drop" || status=$?
	if ((status != 0)); then
		printf 'Concurrent DROP USER IF EXISTS failed on attempt %s\n' "$attempt" >&2
		exit "$status"
	fi

	printf 'S3 objects after concurrent drop %s: ' "$attempt"
	count_s3_objects
done
