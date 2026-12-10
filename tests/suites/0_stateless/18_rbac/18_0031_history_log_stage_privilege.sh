#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

export TEST_USER_PASSWORD="password"
export SUPER_USER_CONNECT="bendsql_connect_user history_stage_super password -A"

# The default of log.history.stage_name.
HISTORY_STAGE=log_1f93b76af0bd4b1d8e018667865fbc65

run_root_sql "
drop user if exists history_stage_super;
drop stage if exists history_stage_other;
create user history_stage_super identified by '$TEST_USER_PASSWORD';
grant super on *.* to history_stage_super;
"

echo "=== history log stage needs account_admin ==="
for create in "create stage" "create or replace stage"; do
	echo "$create $HISTORY_STAGE" |
		$SUPER_USER_CONNECT 2>&1 |
		grep -c "on stage $HISTORY_STAGE is not allowed"
done

echo "=== other stages need super ==="
echo "create stage history_stage_other" | $SUPER_USER_CONNECT
echo "other stage ok"

run_root_sql "
drop stage if exists history_stage_other;
drop user if exists history_stage_super;
"
