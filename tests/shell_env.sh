#!/usr/bin/env bash

export TESTS_DATA_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/data

export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_EC2_METADATA_DISABLED=true

# The S3 server of the test deployments, see scripts/ci/ci-setup-minio.sh.
# The query server has no local filesystem storage: tests that prepare files
# locally upload them with `aws_s3` and read them through `S3_CONNECTION`.
export STORAGE_S3_ENDPOINT_URL=${STORAGE_S3_ENDPOINT_URL:="http://127.0.0.1:9900"}
export S3_CONNECTION_OPTIONS="(access_key_id='minioadmin' secret_access_key='minioadmin' endpoint_url='${STORAGE_S3_ENDPOINT_URL}')"
# For `CREATE STAGE`, `COPY INTO` and tables; a table function takes `connection => ${S3_CONNECTION_OPTIONS}`.
export S3_CONNECTION="connection=${S3_CONNECTION_OPTIONS}"

aws_s3() {
	case "$1" in
	cp | mv | rm | sync)
		aws --endpoint-url "${STORAGE_S3_ENDPOINT_URL}" s3 "$@" --only-show-errors
		;;
	*)
		aws --endpoint-url "${STORAGE_S3_ENDPOINT_URL}" s3 "$@"
		;;
	esac
}

# The Paimon warehouse of the stateful tests, see
# tests/sqllogictests/scripts/prepare_paimon_fs_data.sh.
export PAIMON_WAREHOUSE_PATH=${PAIMON_WAREHOUSE_PATH:="s3://testbucket/paimon_warehouse"}
export PAIMON_CATALOG_CONNECTION="METASTORE = 'filesystem', WAREHOUSE = '${PAIMON_WAREHOUSE_PATH}', \"s3.endpoint\" = '${STORAGE_S3_ENDPOINT_URL}', \"s3.access-key\" = 'minioadmin', \"s3.secret-key\" = 'minioadmin', \"s3.region\" = 'us-east-1', \"s3.path-style-access\" = 'true'"

export QUERY_DATABASE=${QUERY_DATABASE:="default"}
export QUERY_MYSQL_HANDLER_HOST=${QUERY_MYSQL_HANDLER_HOST:="127.0.0.1"}
export QUERY_MYSQL_HANDLER_PORT=${QUERY_MYSQL_HANDLER_PORT:="3307"}
export QUERY_HTTP_HANDLER_PORT=${QUERY_HTTP_HANDLER_PORT:="8000"}

export BENDSQL_ERROR_NO_VERSION=1

bendsql_connect() {
	bendsql \
		--host "${QUERY_MYSQL_HANDLER_HOST}" \
		--port "${QUERY_HTTP_HANDLER_PORT}" \
		"$@"
}

bendsql_connect_user() {
	local user="$1"
	local password="$2"
	shift 2

	bendsql_connect \
		--user "${user}" \
		--password "${password}" \
		"$@"
}

bendsql_connect_root() {
	bendsql_connect -uroot --quote-style=never "$@"
}

bendsql_connect_root_null() {
	bendsql_connect_root --output null "$@"
}

# Resolve the physical S3 prefix of an existing stage using the test deployment's
# path-style presigned URL. PRESIGN does not create the probe object.
# Pass the stage location, followed by any bendsql connection arguments.
stage_s3_prefix() {
	local stage="$1"
	shift
	local result
	result=$(bendsql_connect "$@" --output tsv --quote-style=never --query="PRESIGN UPLOAD ${stage}/__stage_prefix_probe__.csv") || return
	python3 -c '
import sys
from urllib.parse import unquote, urlsplit

fields = sys.stdin.read().strip().split("\t")
if len(fields) != 3:
    sys.exit("Expected one PRESIGN result row")
url = urlsplit(fields[2])
path = unquote(url.path).lstrip("/")
suffix = "/__stage_prefix_probe__.csv"
if url.scheme not in ("http", "https") or not path.endswith(suffix) or not path[:-len(suffix)]:
    sys.exit("Expected a path-style S3 presigned URL for the stage probe")
print("s3://" + path[: -len(suffix)] + "/")
' <<< "$result"
}

# Unlike `aws s3 ls`, this distinguishes an empty prefix from a listing error.
count_s3_objects() {
	local uri="${1#s3://}"
	aws --endpoint-url "$STORAGE_S3_ENDPOINT_URL" s3api list-objects-v2 \
		--bucket "${uri%%/*}" --prefix "${uri#*/}" \
		--query 'length(Contents || `[]`)' --output json
}

# share client
export QUERY_MYSQL_HANDLER_SHARE_PROVIDER_PORT="18000"
export QUERY_MYSQL_HANDLER_SHARE_CONSUMER_PORT="28000"

bendsql_connect_share_provider() {
	bendsql \
		-uroot \
		--host "${QUERY_MYSQL_HANDLER_HOST}" \
		--port "${QUERY_MYSQL_HANDLER_SHARE_PROVIDER_PORT}" \
		--quote-style=never \
		"$@"
}

bendsql_connect_share_consumer() {
	bendsql \
		-uroot \
		--host "${QUERY_MYSQL_HANDLER_HOST}" \
		--port "${QUERY_MYSQL_HANDLER_SHARE_CONSUMER_PORT}" \
		--quote-style=never \
		"$@"
}


query() {
	echo ">>>> $1"
	echo "$1" | bendsql_connect_root
	echo "<<<<"
}

stmt() {
	echo ">>>> $1"
	echo "$1" | bendsql_connect_root
	if [ $? -ne 0 ]; then
		echo "<<<<"
	fi
	return 0
}

stmt_fail() {
	echo ">>>> $1"
	echo "$1" | bendsql_connect_root > /dev/null 2>&1
	if [ $? -eq 0 ]; then
		return 1
	fi
    echo "<<<< expected failure happened"
	return 0
}

comment() {
	echo "#### $1"
}

# Execute SQL as root user, useful for setup/teardown blocks
run_root_sql() {
	cat <<SQL | bendsql_connect_root
$1
SQL
}
