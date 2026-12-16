#!/usr/bin/env bash

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

user=drop_user_stage_0031
neighbor=${user}_neighbor
password=stage_test_password
new_password=new_stage_test_password

cleanup() {
	bendsql_connect_root_null --query="DROP USER IF EXISTS $user; DROP USER IF EXISTS $neighbor;"
}

write_stage_file() {
	bendsql_connect_user "$1" "$password" --output null --query="
REMOVE @~;
COPY INTO @~/nested/ FROM (SELECT 1) FILE_FORMAT = (TYPE = CSV) SINGLE = TRUE;
"
}

count_stage_files() {
	bendsql_connect_user "$1" "$2" --output tsv \
		--query="SELECT count(*) FROM list_stage(location => '@~')"
}

cleanup
trap cleanup EXIT
bendsql_connect_root_null --query="
CREATE USER $user IDENTIFIED BY '$password';
CREATE USER $neighbor IDENTIFIED BY '$password';
"
write_stage_file "$user"
write_stage_file "$neighbor"

printf 'Before drop: '
count_stage_files "$user" "$password"

bendsql_connect_root_null --query="
DROP USER $user;
DROP USER IF EXISTS $user;
CREATE USER $user IDENTIFIED BY '$new_password';
"

printf 'After recreating the user: '
count_stage_files "$user" "$new_password"
printf 'Neighbor stage: '
count_stage_files "$neighbor" "$password"
