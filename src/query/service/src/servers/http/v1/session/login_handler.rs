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

use std::collections::BTreeMap;

use poem::IntoResponse;
use poem::error::Result as PoemResult;
use poem::web::Json;
use serde::Deserialize;
use serde::Serialize;

use crate::servers::http::error::HttpErrorCode;
use crate::servers::http::v1::HttpQueryContext;
use crate::servers::http::v1::http_query_handlers::ArrowFeatures;
use crate::servers::http::v1::query::execute_state::ARROW_FEATURE_NEGOTIATION_VERSION;
use crate::servers::http::v1::query::execute_state::SERVER_MAX_ARROW_RESULT_VERSION;
use crate::servers::http::v1::session::apply_session_settings;
use crate::sessions::TableContextTableAccess;

#[derive(Deserialize, Clone)]
struct LoginRequest {
    pub catalog: Option<String>,
    pub database: Option<String>,
    pub role: Option<String>,
    pub settings: Option<BTreeMap<String, String>>,
}

#[derive(Serialize, Debug, Clone)]
pub struct LoginResponse {
    version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    server_max_arrow_result_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_arrow_features: Option<ArrowFeatures>,
}

/// Check connection options before the client submits its first query.
async fn check_login(
    ctx: &HttpQueryContext,
    req: &LoginRequest,
) -> databend_common_exception::Result<()> {
    let session = &ctx.session;
    let table_ctx = session.create_query_context(ctx.version).await?;
    // Check `database` in the catalog the client will use for its queries,
    // and reject an unknown catalog at login time.
    let catalog = req.catalog.as_deref().filter(|c| !c.is_empty());
    if catalog.is_some() || req.database.is_some() {
        let catalog = catalog
            .map(str::to_string)
            .unwrap_or_else(|| session.get_current_catalog());
        let cat = table_ctx.get_catalog(&catalog).await?;
        if let Some(database) = &req.database {
            cat.get_database(&ctx.session.get_current_tenant(), database)
                .await?;
        }
    }
    if let Some(role_name) = &req.role {
        session.set_current_role_checked(role_name).await?;
    }

    if let Some(conf_settings) = &req.settings {
        apply_session_settings(&session.get_settings(), conf_settings)?;
    }
    Ok(())
}

/// Optional connection check and capability negotiation. The client must
/// authenticate subsequent requests independently of this response.
/// Query parameters such as the former `disable_session_token` are ignored.
#[poem::handler]
#[async_backtrace::framed]
pub async fn login_handler(
    ctx: &HttpQueryContext,
    Json(req): Json<LoginRequest>,
) -> PoemResult<impl IntoResponse> {
    check_login(ctx, &req)
        .await
        .map_err(HttpErrorCode::bad_request)?;
    let version = &ctx.version.semantic;
    let server_arrow_features = (SERVER_MAX_ARROW_RESULT_VERSION
        >= ARROW_FEATURE_NEGOTIATION_VERSION)
        .then_some(ArrowFeatures::decimal64_enabled());
    Ok(Json(LoginResponse {
        version: version.to_string(),
        session_id: ctx.client_session_id.clone(),
        server_max_arrow_result_version: SERVER_MAX_ARROW_RESULT_VERSION,
        server_arrow_features,
    }))
}
