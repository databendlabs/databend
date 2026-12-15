#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

comment "prepare masking policy rbac environment"
stmt "DROP TABLE IF EXISTS mp_rbac"
stmt "DROP MASKING POLICY IF EXISTS mask_phone"
stmt "DROP MASKING POLICY IF EXISTS mask_email"
stmt "DROP USER IF EXISTS mask_create"
stmt "DROP USER IF EXISTS mask_apply"
stmt "DROP USER IF EXISTS mask_desc"
stmt "DROP ROLE IF EXISTS role_mask_apply"
stmt "DROP ROLE IF EXISTS role_mask_create"

stmt "CREATE TABLE mp_rbac(id INT, phone STRING, email STRING)"
stmt "CREATE ROLE role_mask_apply"
stmt "CREATE ROLE role_mask_create"
stmt "CREATE USER mask_create IDENTIFIED BY '123' with default_role='role_mask_create'"
stmt "CREATE USER mask_apply IDENTIFIED BY '123' with default_role='role_mask_apply'"
stmt "GRANT ROLE role_mask_apply TO mask_apply"
stmt "GRANT ROLE role_mask_create TO mask_create"
stmt "CREATE USER mask_desc IDENTIFIED BY '123'"

export USER_MASK_DESC="bendsql_connect_user mask_desc 123 -A --quote-style=never"

export USER_MASK_CREATE="bendsql_connect_user mask_create 123 -A --quote-style=never"
export USER_MASK_APPLY="bendsql_connect_user mask_apply 123 -A --quote-style=never"

comment "create privilege requires CREATE MASKING POLICY"
echo "CREATE MASKING POLICY mask_phone AS (val STRING) RETURNS STRING -> concat('***', right(val, 2));" | $USER_MASK_CREATE
stmt "GRANT CREATE MASKING POLICY ON *.* TO role role_mask_create"
echo "CREATE MASKING POLICY mask_phone AS (val STRING) RETURNS STRING -> concat('***', right(val, 2));" | $USER_MASK_CREATE
stmt "CREATE MASKING POLICY mask_email AS (val STRING) RETURNS STRING -> 'EMAIL'"
#expect failure for user without privileges
echo "DESC MASKING POLICY mask_phone; " | $USER_MASK_APPLY
echo "DESC MASKING POLICY mask_phone;" | $USER_MASK_CREATE | grep mask_phone | wc -l

comment "apply privilege requires APPLY on masking policy"
stmt "GRANT ALTER ON default.mp_rbac TO ROLE role_mask_apply"
stmt "ALTER TABLE mp_rbac MODIFY COLUMN phone SET MASKING POLICY mask_phone"
# expect failure
echo "ALTER TABLE mp_rbac MODIFY COLUMN phone UNSET MASKING POLICY; " | $USER_MASK_APPLY 2>&1 | grep 1063 |wc -l
stmt "GRANT APPLY ON MASKING POLICY mask_phone TO ROLE role_mask_apply"
echo "ALTER TABLE mp_rbac MODIFY COLUMN phone UNSET MASKING POLICY;" | $USER_MASK_APPLY
echo "ALTER TABLE mp_rbac MODIFY COLUMN phone SET MASKING POLICY mask_phone;" | $USER_MASK_APPLY
echo "DESC MASKING POLICY mask_phone;" | $USER_MASK_APPLY  | grep mask_phone | wc -l
stmt "GRANT OWNERSHIP ON MASKING POLICY mask_phone TO ROLE role_mask_apply"
stmt "SHOW GRANTS ON MASKING POLICY mask_phone" | grep role_mask_apply |wc -l

## expect failure
echo "ALTER TABLE mp_rbac MODIFY COLUMN email SET MASKING POLICY mask_email" | $USER_MASK_APPLY
stmt "GRANT APPLY MASKING POLICY ON *.* TO ROLE role_mask_apply"
echo "ALTER TABLE mp_rbac MODIFY COLUMN email SET MASKING POLICY mask_email;" | $USER_MASK_APPLY
stmt "SHOW GRANTS ON MASKING POLICY mask_email" | grep mask_email|wc -l
echo "DESC MASKING POLICY mask_email;" | $USER_MASK_APPLY | grep mask_email|wc -l

comment "policy_references only reports tables visible to the current user"
echo "SELECT * FROM policy_references(policy_name => 'mask_phone');" | $USER_MASK_APPLY | grep mp_rbac | wc -l
echo "SELECT * FROM policy_references(ref_entity_name => 'default.mp_rbac', ref_entity_domain => 'TABLE');" | $USER_MASK_APPLY | grep mp_rbac | wc -l
# mask_desc has no privilege on mp_rbac: no row by policy, expect failure by table
echo "SELECT * FROM policy_references(policy_name => 'mask_phone');" | $USER_MASK_DESC | grep mp_rbac | wc -l
echo "SELECT * FROM policy_references(ref_entity_name => 'default.mp_rbac', ref_entity_domain => 'TABLE');" | $USER_MASK_DESC 2>&1 | grep 1063 | wc -l

comment "cleanup masking policy rbac environment"
stmt "DROP TABLE IF EXISTS mp_rbac"
stmt "DROP MASKING POLICY IF EXISTS mask_phone"
stmt "DROP MASKING POLICY IF EXISTS mask_email"
stmt "DROP USER IF EXISTS mask_create"
stmt "DROP USER IF EXISTS mask_apply"
stmt "DROP USER IF EXISTS mask_desc"
stmt "DROP ROLE IF EXISTS role_mask_apply"
