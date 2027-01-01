#!/usr/bin/env bash

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

user=drop_user_stage_0000
neighbor=${user}_neighbor
legacy=${user}_legacy
legacy_replaced=${user}_legacy_replaced
password=stage_test_password
new_password=new_stage_test_password
legacy_base="s3://$STORAGE_S3_BUCKET/${STORAGE_S3_ROOT%/}/stage/user"
legacy_prefix="$legacy_base/$legacy/"
legacy_replaced_prefix="$legacy_base/$legacy_replaced/"

cleanup() {
	bendsql_connect_root_null --query="
DROP USER IF EXISTS $user;
DROP USER IF EXISTS $neighbor;
DROP USER IF EXISTS $legacy;
DROP USER IF EXISTS $legacy_replaced;
UNSET GLOBAL enable_stage_instance_id;
"
	# DROP leaves legacy files untouched, so remove only this test's prefixes.
	aws_s3 rm "$legacy_prefix" --recursive
	aws_s3 rm "$legacy_replaced_prefix" --recursive
}

write_stage_file() {
	bendsql_connect_user "$1" "$2" --output null --query="
REMOVE @~;
COPY INTO @~/nested/ FROM (SELECT 1) FILE_FORMAT = (TYPE = CSV) SINGLE = TRUE;
"
}

post_user() {
	curl -fsS -u root: "http://${QUERY_MYSQL_HANDLER_HOST}:${QUERY_HTTP_HANDLER_PORT}/v1/users" \
		-H 'Content-Type: application/json' \
		-d "{\"name\":\"$1\",\"auth_type\":\"double_sha1_password\",\"auth_string\":\"$2\"}" \
		-o /dev/null
}

count_stage_files() {
	bendsql_connect_user "$1" "$2" --output tsv \
		--query="SELECT count(*) FROM list_stage(location => '@~')"
}

stage_prefix() {
	local prefix
	prefix=$(stage_s3_prefix @~ --user "$1" --password "$2") || return
	# This regression intentionally checks the physical layout and instance ID.
	[[ $prefix =~ /stage_v2/user/[0-9]+/$ ]] || return 1
	printf '%s\n' "$prefix"
}

cleanup
trap cleanup EXIT
bendsql_connect_root_null --query="
CREATE USER $legacy IDENTIFIED BY '$password';
CREATE USER $legacy_replaced IDENTIFIED BY '$password';
"
write_stage_file "$legacy" "$password"
write_stage_file "$legacy_replaced" "$password"
bendsql_connect_root_null --query="CREATE OR REPLACE USER $legacy IDENTIFIED BY '$new_password';"
printf 'Legacy stage after replacement with rollout off: '
count_stage_files "$legacy" "$new_password"
bendsql_connect_root_null --query="DROP USER $legacy;"
printf 'Legacy S3 objects after drop with rollout off: '
count_s3_objects "$legacy_prefix"

bendsql_connect_root_null --query="CREATE USER $legacy IDENTIFIED BY '$password';"
printf 'Recreated legacy stage with rollout off: '
count_stage_files "$legacy" "$password"

bendsql_connect_root_null --query="SET GLOBAL enable_stage_instance_id = 1;"
printf 'Legacy stage after activation: '
count_stage_files "$legacy" "$password"
post_user "$legacy" "$new_password"
[[ $(stage_s3_prefix @~ --user "$legacy" --password "$new_password") == "$legacy_prefix" ]]
printf 'Legacy stage after HTTP password update: '
count_stage_files "$legacy" "$new_password"
bendsql_connect_root_null --query="DROP USER $legacy;"
printf 'Legacy S3 objects after drop with rollout on: '
count_s3_objects "$legacy_prefix"

printf 'Legacy S3 objects before replacement: '
count_s3_objects "$legacy_replaced_prefix"
bendsql_connect_root_null --query="CREATE OR REPLACE USER $legacy_replaced IDENTIFIED BY '$new_password';"
replacement_prefix=$(stage_prefix "$legacy_replaced" "$new_password")
[[ $replacement_prefix != "$legacy_replaced_prefix" ]]
printf 'Replacement stage after leaving the legacy root: '
count_stage_files "$legacy_replaced" "$new_password"
printf 'Legacy S3 objects after replacement: '
count_s3_objects "$legacy_replaced_prefix"

bendsql_connect_root_null --query="CREATE USER $user IDENTIFIED BY '$password';"
post_user "$neighbor" "$password"
write_stage_file "$user" "$password"
write_stage_file "$neighbor" "$password"
old_prefix=$(stage_prefix "$user" "$password")
neighbor_prefix=$(stage_prefix "$neighbor" "$password")
# Both users allocate from the same increasing sequence, not per-name counters.
old_id=${old_prefix%/}
neighbor_id=${neighbor_prefix%/}
old_id=${old_id##*/}
neighbor_id=${neighbor_id##*/}
(( old_id < neighbor_id ))

# Resolve the physical IDs as admin, then check the same lookup respects row visibility.
lookup="SELECT name FROM system.users WHERE stage_id IN ($old_id, $neighbor_id) ORDER BY stage_id"
[[ $(bendsql_connect_root --output tsv --query="$lookup") == "$user"$'\n'"$neighbor" ]]
[[ $(bendsql_connect_user "$user" "$password" --output tsv --quote-style=never --query="$lookup") == "$user" ]]

printf 'Stage files before drop: '
count_stage_files "$user" "$password"
printf 'S3 objects before drop: '
count_s3_objects "$old_prefix"

bendsql_connect_root_null --query="DROP USER $user; DROP USER IF EXISTS $user;"

printf 'S3 objects after drop: '
count_s3_objects "$old_prefix"

bendsql_connect_root_null --query="CREATE USER $user IDENTIFIED BY '$new_password';"

printf 'After recreating the user: '
count_stage_files "$user" "$new_password"
printf 'Neighbor stage: '
count_stage_files "$neighbor" "$password"
new_prefix=$(stage_prefix "$user" "$new_password")
[[ $new_prefix != "$old_prefix" ]]
[[ $(bendsql_connect_root --output tsv --query="SELECT count(*) FROM system.users WHERE stage_id = $old_id") == 0 ]]
[[ $new_prefix != "$neighbor_prefix" ]]

# ALTER preserves the stage ID, while replacement creates a fresh instance.
write_stage_file "$user" "$new_password"
bendsql_connect_root_null --query="ALTER USER $user IDENTIFIED BY '$password';"
[[ $(stage_prefix "$user" "$password") == "$new_prefix" ]]
printf 'After altering the user: '
count_stage_files "$user" "$password"
bendsql_connect_root_null --query="CREATE OR REPLACE USER $user IDENTIFIED BY '$new_password';"
replacement_prefix=$(stage_prefix "$user" "$new_password")
[[ $replacement_prefix != "$new_prefix" ]]
printf 'After replacing the user: '
count_stage_files "$user" "$new_password"
printf 'Retired S3 objects after replacement: '
count_s3_objects "$new_prefix"
write_stage_file "$user" "$new_password"
printf 'Replacement stage after writing a file: '
count_stage_files "$user" "$new_password"

post_user "$neighbor" "$new_password"
[[ $(stage_prefix "$neighbor" "$new_password") == "$neighbor_prefix" ]]
printf 'Stage files after HTTP password update: '
count_stage_files "$neighbor" "$new_password"
printf 'S3 objects after HTTP password update: '
count_s3_objects "$neighbor_prefix"
printf 'Other user stage after HTTP password update: '
count_stage_files "$user" "$new_password"

for attempt in 1 2 3; do
	bendsql_connect_root_null --query="CREATE USER IF NOT EXISTS $user IDENTIFIED BY '$new_password';"
	write_stage_file "$user" "$new_password"
	prefix=$(stage_prefix "$user" "$new_password")
	printf 'S3 objects before concurrent drop %s: ' "$attempt"
	count_s3_objects "$prefix"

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
	count_s3_objects "$prefix"
done
