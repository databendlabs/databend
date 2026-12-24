#!/usr/bin/env bash
set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../shell_env.sh

# The warehouse is on the test S3 server, see tests/shell_env.sh.
WAREHOUSE="${PAIMON_WAREHOUSE_PATH}"
export PAIMON_WAREHOUSE="${WAREHOUSE}"
export PAIMON_S3_ENDPOINT="${STORAGE_S3_ENDPOINT_URL}"
export PAIMON_S3_ACCESS_KEY=minioadmin
export PAIMON_S3_SECRET_KEY=minioadmin
# Start from an empty warehouse: the markers put below would turn table
# directories into objects for the next run. MinIO does not list below such an
# object, so each recursive delete removes one level of them.
for _ in 1 2 3 4 5; do
	[[ -z "$(aws_s3 ls --recursive "${WAREHOUSE}/")" ]] && break
	aws_s3 rm --recursive "${WAREHOUSE}/"
done

# Spark 3.5 / Paimon need Java 17+. Prefer a known JDK when JAVA_HOME is unset.
if [[ -z "${JAVA_HOME:-}" ]]; then
	for candidate in \
		"${HOME}/Library/Java/JavaVirtualMachines/corretto-17.0.14/Contents/Home" \
		"${HOME}/Library/Java/JavaVirtualMachines/corretto-21.0.6/Contents/Home" \
		"/usr/lib/jvm/java-17" \
		"/usr/lib/jvm/java-21"; do
		if [[ -x "${candidate}/bin/java" ]]; then
			export JAVA_HOME="${candidate}"
			break
		fi
	done
	if [[ -z "${JAVA_HOME:-}" ]] && command -v /usr/libexec/java_home >/dev/null 2>&1; then
		export JAVA_HOME="$(/usr/libexec/java_home -v 17 2>/dev/null || /usr/libexec/java_home -v 21 2>/dev/null || true)"
	fi
fi
if [[ -n "${JAVA_HOME:-}" ]]; then
	export PATH="${JAVA_HOME}/bin:${PATH}"
	if [[ -d "${JAVA_HOME}/lib/server" ]]; then
		export LD_LIBRARY_PATH="${JAVA_HOME}/lib/server${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
	fi
fi

# Spark / Maven package download can flake on CI. Retry a few times and keep
# the last error so callers can surface it instead of an empty failure.
max_attempts="${PAIMON_PREPARE_ATTEMPTS:-3}"
attempt=1
while true; do
	if uv run --script "${CURDIR}/prepare_paimon_fs_data.py"; then
		break
	fi
	if ((attempt >= max_attempts)); then
		echo "FAIL: prepare_paimon_fs_data.py failed after ${max_attempts} attempts" >&2
		exit 1
	fi
	echo "WARN: prepare_paimon_fs_data.py failed (attempt ${attempt}/${max_attempts}), retrying..." >&2
	attempt=$((attempt + 1))
	sleep $((attempt * 2))
done

# paimon-rust checks a directory for existence as an object at its exact key,
# which object storage does not create for a directory. MinIO stops listing
# below such an object, so the tables are listed before any marker is put.
bucket_and_root="${WAREHOUSE#s3://}"
WAREHOUSE_BUCKET="${bucket_and_root%%/*}"
WAREHOUSE_ROOT="${bucket_and_root#*/}"
put_marker() {
	aws --endpoint-url "${STORAGE_S3_ENDPOINT_URL}" s3api put-object \
		--bucket "${WAREHOUSE_BUCKET}" --key "${WAREHOUSE_ROOT}/$1" >/dev/null
}
tables=$(aws_s3 ls "${WAREHOUSE}/regression.db/" | awk '$1 == "PRE" {print $2}' | tr -d /)
if [[ -z "${tables}" ]]; then
	echo "FAIL: no paimon table found under ${WAREHOUSE}/regression.db/" >&2
	exit 1
fi
for table in ${tables}; do
	put_marker "regression.db/${table}"
done
put_marker regression.db
