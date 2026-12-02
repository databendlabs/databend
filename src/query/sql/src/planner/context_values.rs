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

//! The values of the context a query depends on, see `ContextDeps`. Two queries that get the
//! same values agree on that context, so the planner cache and the query result cache key what
//! they store by these values.

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ContextDeps;
use databend_common_expression::types::date::date_to_string;
use itertools::Itertools;

/// The value of each dependency of `deps` for the query of `ctx`, in the order of
/// `ContextDeps::iter`.
pub(crate) async fn resolve_context_values(
    ctx: &dyn TableContext,
    deps: ContextDeps,
) -> Result<Vec<String>> {
    let mut values = Vec::new();
    for (dep, _) in deps.iter() {
        values.push(resolve_context_value(ctx, dep).await?);
    }
    Ok(values)
}

async fn resolve_context_value(ctx: &dyn TableContext, dep: ContextDeps) -> Result<String> {
    let value = match dep {
        ContextDeps::CURRENT_DATE => date_to_string(ctx.get_function_context()?.today()),
        ContextDeps::TIMEZONE => ctx.get_settings().get_timezone()?,
        ContextDeps::CURRENT_CATALOG => ctx.get_current_catalog(),
        ContextDeps::CURRENT_DATABASE => ctx.get_current_database(),
        ContextDeps::VERSION => ctx.get_fuse_version(),
        ContextDeps::CONNECTION_ID => ctx.get_connection_id(),
        ContextDeps::CLIENT_SESSION_ID => ctx.get_current_client_session_id().unwrap_or_default(),
        ContextDeps::VARIABLES => ctx
            .get_all_variables()
            .into_iter()
            .map(|(name, value)| format!("{name}={value}"))
            .sorted()
            .join(","),
        ContextDeps::CURRENT_USER => ctx.get_current_user()?.identity().display().to_string(),
        ContextDeps::CURRENT_ROLE => ctx
            .get_current_role()
            .map(|role| role.name)
            .unwrap_or_default(),
        ContextDeps::EFFECTIVE_ROLES => {
            // `current_secondary_roles()` also shows whether all secondary roles are in effect.
            let roles = ctx
                .get_all_effective_roles()
                .await?
                .into_iter()
                .map(|role| role.name)
                .sorted()
                .join(",");
            let secondary = match ctx.get_secondary_roles() {
                None => "ALL".to_string(),
                Some(roles) => format!("SOME:{}", roles.iter().sorted().join(",")),
            };
            format!("{roles};secondary:{secondary}")
        }
        ContextDeps::AVAILABLE_ROLES => ctx
            .get_all_available_roles()
            .await?
            .into_iter()
            .map(|role| role.name)
            .sorted()
            .join(","),
        ContextDeps::TENANT => ctx.get_tenant().tenant_name().to_string(),
        _ => {
            return Err(ErrorCode::Internal(format!(
                "no value is resolved for the query context {dep:?}"
            )));
        }
    };
    Ok(value)
}
