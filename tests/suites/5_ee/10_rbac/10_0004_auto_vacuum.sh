#!/usr/bin/env bash

set -euo pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

cleanup() {
	bendsql_connect_root_null --query="
		DROP DATABASE IF EXISTS auto_vacuum_rbac;
		DROP DATABASE IF EXISTS \`auto_vacuum.rbac\`;
		DROP USER IF EXISTS av_writer;
		DROP ROLE IF EXISTS av_insert;"
}

cleanup
trap cleanup EXIT

bendsql_connect_root_null --query="
	CREATE DATABASE auto_vacuum_rbac;
	CREATE ROLE av_insert;
	CREATE USER av_writer IDENTIFIED BY 'av-writer-test' WITH DEFAULT_ROLE = 'av_insert';
	GRANT ROLE av_insert TO av_writer;
	CREATE TABLE auto_vacuum_rbac.manual (i INT) data_retention_num_snapshots_to_keep = 1;
	CREATE TABLE auto_vacuum_rbac.managed (i INT) enable_auto_vacuum = 1;
	CREATE TABLE auto_vacuum_rbac.fixed (i INT) enable_auto_vacuum = 1 data_retention_num_snapshots_to_keep = 1;
	INSERT INTO auto_vacuum_rbac.manual VALUES (1);
	INSERT INTO auto_vacuum_rbac.managed VALUES (1);
	INSERT INTO auto_vacuum_rbac.fixed VALUES (1);
	GRANT INSERT ON auto_vacuum_rbac.* TO ROLE av_insert;"

# A separate user is essential: switching roles does not revoke root's direct grants.
bendsql_connect_user av_writer av-writer-test -o null --query="
	SET enable_auto_vacuum = 1;
	INSERT INTO auto_vacuum_rbac.manual VALUES (2);
	SET data_retention_num_snapshots_to_keep = 1;
	INSERT INTO auto_vacuum_rbac.managed VALUES (2);
	UNSET data_retention_num_snapshots_to_keep;
	SET data_retention_time_in_days = 0;
	BEGIN;
	INSERT INTO auto_vacuum_rbac.managed VALUES (3);
	COMMIT;
	UNSET (enable_auto_vacuum, data_retention_time_in_days);
	INSERT INTO auto_vacuum_rbac.fixed VALUES (2);"

# Check both successful commits and the history retained by the administrator's policy.
for tbl in manual managed fixed; do
	bendsql_connect_root -o tsv --query="
		SELECT '$tbl', (SELECT sum(i) FROM auto_vacuum_rbac.$tbl),
		       (SELECT count(*) FROM fuse_snapshot('auto_vacuum_rbac', '$tbl'));"
done

# A dot in the database name must not prevent either owner from setting a policy.
bendsql_connect_root_null --query="ALTER DATABASE auto_vacuum_rbac RENAME TO \`auto_vacuum.rbac\`;"
for object in manual '*'; do
	bendsql_connect_root_null --query="GRANT OWNERSHIP ON \`auto_vacuum.rbac\`.$object TO ROLE av_insert;"
	tbl=manual
	if [[ "$object" == '*' ]]; then tbl=managed; fi
	bendsql_connect_user av_writer av-writer-test -o null --query="
		SET enable_auto_vacuum = 1;
		SET data_retention_num_snapshots_to_keep = 1;
		INSERT INTO \`auto_vacuum.rbac\`.$tbl VALUES (4);
		UNSET (enable_auto_vacuum, data_retention_num_snapshots_to_keep);"
	bendsql_connect_root -o tsv --query="SELECT '$tbl', count(*) FROM fuse_snapshot('auto_vacuum.rbac', '$tbl');"
done
