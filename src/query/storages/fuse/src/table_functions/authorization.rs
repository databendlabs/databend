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

use std::sync::Arc;

use databend_common_catalog::catalog_kind::CATALOG_DEFAULT;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::UserPrivilegeType;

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
    if has_privilege(ctx, &named_object, UserPrivilegeType::Select).await? {
        return Ok(());
    }

    // Shared table metadata carries the provider's database ID. Grants and
    // ownership belong to the consumer's shared database instead.
    let database_id = database_id(ctx, catalog_name, database_name).await?;
    let id_object = GrantObject::TableById(catalog_name.to_string(), database_id, table.get_id());
    if has_privilege(ctx, &id_object, UserPrivilegeType::Select).await?
        || owns_table(ctx, catalog_name, database_id, table).await?
    {
        return Ok(());
    }

    Err(ErrorCode::PermissionDenied(format!(
        "SELECT privilege is required on shared table {catalog_name}.{database_name}.{}",
        table.name()
    )))
}

/// Resolves the table a vacuum table function names in its arguments. The privilege check of
/// the statement never sees that table, so this checks what the VACUUM statements need: SUPER,
/// or for a named table ownership of the table or of its database. Without a target the
/// function works on the whole tenant and needs SUPER.
pub async fn get_vacuum_target(
    ctx: &dyn TableContext,
    target: Option<(&str, &str)>,
) -> Result<Option<Arc<dyn Table>>> {
    let is_super = has_privilege(ctx, &GrantObject::Global, UserPrivilegeType::Super).await?;
    let Some((database_name, table_name)) = target else {
        if is_super {
            return Ok(None);
        }
        return Err(ErrorCode::PermissionDenied("SUPER privilege is required"));
    };
    let table = ctx
        .get_default_catalog()?
        .get_table(&ctx.get_tenant(), database_name, table_name)
        .await?;
    // A temporary table belongs to the session that resolved it.
    if is_super || table.is_temp() {
        return Ok(Some(table));
    }
    let database_id = database_id(ctx, CATALOG_DEFAULT, database_name).await?;
    if owns_table(ctx, CATALOG_DEFAULT, database_id, table.as_ref()).await? {
        return Ok(Some(table));
    }
    Err(ErrorCode::PermissionDenied(format!(
        "SUPER privilege or ownership is required on table {CATALOG_DEFAULT}.{database_name}.{table_name}"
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

async fn database_id(
    ctx: &dyn TableContext,
    catalog_name: &str,
    database_name: &str,
) -> Result<u64> {
    Ok(ctx
        .get_catalog(catalog_name)
        .await?
        .get_database(&ctx.get_tenant(), database_name)
        .await?
        .get_db_info()
        .database_id
        .db_id)
}

/// Whether the current user owns the table or its database.
async fn owns_table(
    ctx: &dyn TableContext,
    catalog_name: &str,
    database_id: u64,
    table: &dyn Table,
) -> Result<bool> {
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
            return Ok(true);
        }
    }
    Ok(false)
}
