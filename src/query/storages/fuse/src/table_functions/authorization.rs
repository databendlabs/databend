// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::TableMeta;

/// Table function arguments are not query table sources, so their shared tables
/// need the same SELECT and ownership checks as a direct table read.
pub async fn check_shared_table_select(
    ctx: &dyn TableContext,
    catalog_name: &str,
    database_name: &str,
    table: &dyn Table,
) -> Result<()> {
    if !table.get_table_info().is_shared() {
        return Ok(());
    }

    LicenseManagerSwitch::instance()
        .check_enterprise_enabled(ctx.get_license_key(), Feature::DataSharing)?;

    let named_object = GrantObject::Table(
        catalog_name.to_string(),
        database_name.to_string(),
        table.name().to_string(),
    );
    match ctx
        .validate_privilege(&named_object, UserPrivilegeType::Select, false)
        .await
    {
        Ok(()) => return Ok(()),
        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => (),
        Err(err) => return Err(err),
    }

    // Shared table metadata carries the provider's database ID. Grants and
    // ownership belong to the consumer's shared database instead.
    let database_id = ctx
        .get_catalog(catalog_name)
        .await?
        .get_database(&ctx.get_tenant(), database_name)
        .await?
        .get_db_info()
        .database_id
        .db_id;
    let id_object = GrantObject::TableById(catalog_name.to_string(), database_id, table.get_id());
    match ctx
        .validate_privilege(&id_object, UserPrivilegeType::Select, false)
        .await
    {
        Ok(()) => return Ok(()),
        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => (),
        Err(err) => return Err(err),
    }

    for object in [
        OwnershipObject::Table {
            catalog_name: catalog_name.to_string(),
            db_id: database_id,
            table_id: table.get_id(),
        },
        OwnershipObject::Database {
            catalog_name: catalog_name.to_string(),
            db_id: database_id,
        },
    ] {
        if ctx.has_ownership(&object, false).await? {
            return Ok(());
        }
    }

    Err(ErrorCode::PermissionDenied(format!(
        "SELECT privilege is required on shared table {catalog_name}.{database_name}.{}",
        table.name()
    )))
}

/// Table functions that take a table name expose its storage metadata: block and column
/// statistics, row counts, encodings, index and virtual column metadata. They are not query
/// table sources, so they check here what reading that metadata requires:
///
/// - any table: SELECT on it (by name, by ID, or on its database), ownership of the table or
///   its database, or SUPER; shared tables keep their own check;
/// - a table with a masking or row access policy: ownership of the table or its database, or
///   SUPER. The metadata describes the values the policies hide, so SELECT is not enough.
pub async fn check_table_metadata_access(
    ctx: &dyn TableContext,
    catalog_name: &str,
    database_name: &str,
    table: &dyn Table,
) -> Result<()> {
    if table.get_table_info().is_shared() {
        return check_shared_table_select(ctx, catalog_name, database_name, table).await;
    }
    // A temporary table belongs to the session that created it.
    if table.is_temp() {
        return Ok(());
    }
    if has_privilege(ctx, &GrantObject::Global, UserPrivilegeType::Super).await? {
        return Ok(());
    }

    let has_policy = has_security_policy(&table.get_table_info().meta);
    // SELECT is enough on a table without a policy. Check the grant by name first: it needs no
    // Meta read, and ownership lookups below each read Meta.
    if !has_policy
        && has_privilege(
            ctx,
            &GrantObject::Table(
                catalog_name.to_string(),
                database_name.to_string(),
                table.name().to_string(),
            ),
            UserPrivilegeType::Select,
        )
        .await?
    {
        return Ok(());
    }

    let database_id = ctx
        .get_catalog(catalog_name)
        .await?
        .get_database(&ctx.get_tenant(), database_name)
        .await?
        .get_db_info()
        .database_id
        .db_id;
    if !has_policy
        && has_privilege(
            ctx,
            &GrantObject::TableById(catalog_name.to_string(), database_id, table.get_id()),
            UserPrivilegeType::Select,
        )
        .await?
    {
        return Ok(());
    }
    if has_table_or_database_ownership(ctx, catalog_name, database_id, table.get_id()).await? {
        return Ok(());
    }

    if has_policy {
        return Err(ErrorCode::PermissionDenied(format!(
            "Permission denied: table {catalog_name}.{database_name}.{} has a masking or row access policy, \
             its metadata can only be inspected by the owner of the table or its database, or with SUPER",
            table.name()
        )));
    }
    Err(ErrorCode::PermissionDenied(format!(
        "Permission denied: SELECT privilege is required on table {catalog_name}.{database_name}.{} to inspect its metadata",
        table.name()
    )))
}

async fn has_privilege(
    ctx: &dyn TableContext,
    object: &GrantObject,
    privilege: UserPrivilegeType,
) -> Result<bool> {
    match ctx.validate_privilege(object, privilege, false).await {
        Ok(()) => Ok(true),
        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => Ok(false),
        Err(err) => Err(err),
    }
}

async fn has_table_or_database_ownership(
    ctx: &dyn TableContext,
    catalog_name: &str,
    database_id: u64,
    table_id: u64,
) -> Result<bool> {
    for object in [
        OwnershipObject::Table {
            catalog_name: catalog_name.to_string(),
            db_id: database_id,
            table_id,
        },
        OwnershipObject::Database {
            catalog_name: catalog_name.to_string(),
            db_id: database_id,
        },
    ] {
        if ctx.has_ownership(&object, false).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn has_security_policy(meta: &TableMeta) -> bool {
    !meta.column_mask_policy_columns_ids.is_empty()
        || meta
            .column_mask_policy
            .as_ref()
            .is_some_and(|policies| !policies.is_empty())
        || meta.row_access_policy_columns_ids.is_some()
        || meta
            .row_access_policy
            .as_ref()
            .is_some_and(|policy| !policy.is_empty())
}
