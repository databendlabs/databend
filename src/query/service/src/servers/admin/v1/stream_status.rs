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

use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table::Table;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::app_error::UnknownTableId;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_common_settings::Settings;
use databend_common_storages_stream::stream_table::StreamStatus;
use databend_common_storages_stream::stream_table::StreamTable;
use databend_storages_common_table_meta::table::OPT_KEY_LEGACY_SNAPSHOT_LOC;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use fastrace::func_name;
use log::debug;
use poem::IntoResponse;
use poem::Request;
use poem::http::StatusCode;
use poem::web::Json;
use poem::web::Path;
use poem::web::Query;
use serde::Deserialize;
use serde::Serialize;

use crate::interpreters::PrivilegeAccess;
use crate::sessions::SessionManager;
use crate::sessions::TaskOwnerRole;

#[derive(Debug, Serialize, Deserialize)]
pub struct StreamStatusQuery {
    pub database: Option<String>,
    pub stream_name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StreamStatusResponse {
    has_data: bool,
    params: StreamStatusQuery,
}

/// Checks that the owner role of a task may read the stream, with the same privilege check as
/// `SELECT ... FROM <stream>` in a session of the role. The user of the session has no privileges.
async fn check_owner_role_reads_stream(
    tenant: &Tenant,
    owner: &TaskOwnerRole,
    db_name: &str,
    stream_name: &str,
) -> Result<Arc<dyn Table>> {
    let session_manager = SessionManager::instance();
    let settings = Settings::create(tenant.clone());
    settings.load_session_changes().await?;
    let mut session = session_manager.create_with_settings(SessionType::Dummy, settings, None)?;
    session.set_current_tenant(tenant.clone())?;
    let session = session_manager.register_session(session)?;
    let user = UserInfo::new_no_auth("task-owner-role-stream-status", "%");
    owner.apply_to_session(&session, user).await?;
    let ctx = session
        .create_query_context(GlobalConfig::version())
        .await?;

    PrivilegeAccess::validate_stream_select_access(ctx, db_name, stream_name).await
}

/// The owner role may not use the stream: the error does not tell a missing stream from one
/// the role can not read.
fn owner_role_denied(owner: &TaskOwnerRole, db_name: &str, stream_name: &str) -> poem::Error {
    poem::Error::from_string(
        format!(
            "stream '{db_name}.{stream_name}' does not exist or the task owner role '{}' can not read it",
            owner.name
        ),
        StatusCode::FORBIDDEN,
    )
}

#[async_backtrace::framed]
/// With the owner role of a task whose WHEN condition reads the stream, in the task owner role
/// headers, the status is only returned if the role may read the stream. Tasks that run as before
/// send no owner role.
async fn check_stream_status(
    tenant: &Tenant,
    owner: Option<TaskOwnerRole>,
    params: Query<StreamStatusQuery>,
) -> poem::Result<StreamStatusResponse> {
    let db_name = params.database.clone().unwrap_or("default".to_string());
    let catalog = CatalogManager::instance()
        .get_default_catalog(Default::default())
        .map_err(poem::error::InternalServerError)?;
    let tbl = if let Some(owner) = owner {
        match check_owner_role_reads_stream(tenant, &owner, &db_name, &params.stream_name).await {
            Ok(stream) => stream,
            Err(e) if e.code() == ErrorCode::INVALID_ROLE => {
                return Err(poem::Error::from_string(e.message(), StatusCode::FORBIDDEN));
            }
            Err(e)
                if [
                    ErrorCode::PERMISSION_DENIED,
                    ErrorCode::UNKNOWN_DATABASE,
                    ErrorCode::UNKNOWN_DATABASE_ID,
                    ErrorCode::UNKNOWN_TABLE,
                    ErrorCode::ILLEGAL_STREAM,
                ]
                .contains(&e.code()) =>
            {
                debug!("check_stream_status: owner role denied: {e}");
                return Err(owner_role_denied(&owner, &db_name, &params.stream_name));
            }
            Err(e) => return Err(poem::error::InternalServerError(e)),
        }
    } else {
        catalog
            .get_table(tenant, &db_name, &params.stream_name)
            .await
            .map_err(poem::error::InternalServerError)?
    };
    let stream =
        StreamTable::try_from_table(tbl.as_ref()).map_err(poem::error::InternalServerError)?;
    let table_id = stream
        .source_table_id()
        .map_err(poem::error::InternalServerError)?;
    let seqv = catalog
        .get_table_meta_by_id(table_id)
        .await
        .map_err(poem::error::InternalServerError)?
        .ok_or_else(|| {
            let err = UnknownTableId::new(table_id, "check_stream_status");
            poem::error::InternalServerError(ErrorCode::from(AppError::from(err)))
        })?;

    let source_snapshot_loc = seqv
        .data
        .options
        .get(OPT_KEY_SNAPSHOT_LOCATION)
        .or_else(|| seqv.data.options.get(OPT_KEY_LEGACY_SNAPSHOT_LOC))
        .map(String::as_str);
    let has_data = matches!(
        stream
            .check_stream_status(seqv.seq, source_snapshot_loc)
            .map_err(poem::error::InternalServerError)?,
        StreamStatus::MayHaveData
    );

    Ok(StreamStatusResponse {
        has_data,
        params: params.0,
    })
}

// This handler returns the status of a stream. It's only enabled in management mode.
#[poem::handler]
#[async_backtrace::framed]
pub async fn stream_status_handler(
    req: &Request,
    Path(tenant): Path<String>,
    params: Query<StreamStatusQuery>,
) -> poem::Result<impl IntoResponse> {
    debug!(
        "check_stream_status: tenant: {}, params: {:?}",
        tenant, params
    );

    let tenant = Tenant::new_or_err(tenant, func_name!()).map_err(poem::error::BadRequest)?;
    let owner = TaskOwnerRole::from_headers(req.headers()).map_err(poem::error::BadRequest)?;

    let resp = check_stream_status(&tenant, owner, params).await?;
    Ok(Json(resp))
}

#[poem::handler]
#[async_backtrace::framed]
pub async fn stream_status_local_handler(
    req: &Request,
    params: Query<StreamStatusQuery>,
) -> poem::Result<impl IntoResponse> {
    let tenant = &GlobalConfig::instance().query.tenant_id;
    debug!(
        "check_stream_status(local): tenant: {:?}, params: {:?}",
        tenant, params
    );

    let owner = TaskOwnerRole::from_headers(req.headers()).map_err(poem::error::BadRequest)?;
    let resp = check_stream_status(tenant, owner, params).await?;
    Ok(Json(resp))
}
