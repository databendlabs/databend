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

//! `storage.inline_location_roles`: who may write URI locations in SQL.
//!
//! An inline location is a URI written in a statement, e.g. `SELECT FROM
//! 's3://bucket/path/'`, `COPY INTO 's3://...'`, `CREATE TABLE ...
//! 's3://...'`, `ATTACH TABLE` or a database `DEFAULT_STORAGE_PATH`, also with
//! `CONNECTION_NAME`. Its path is chosen by the user, unlike a stage that an
//! administrator defined and granted. Stage and connection definitions are not
//! inline locations, they require their own privileges.

use databend_common_catalog::table_context::TableContextAuthorization;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storage::StorageSecurityRegistry;
use databend_common_storage::is_history_log_context;

/// Rejects an inline location unless one of the effective roles of the
/// session is in `storage.inline_location_roles`.
///
/// `account_admin` has every role, so it passes any non-empty list. The
/// history log queries of the node are exempt, their locations come from
/// server config.
pub async fn ensure_inline_location_allowed<A>(authorization: &A) -> Result<()>
where A: TableContextAuthorization + ?Sized {
    let Some(allowed) = StorageSecurityRegistry::inline_location_roles() else {
        return Ok(());
    };
    if is_history_log_context() {
        return Ok(());
    }
    if !allowed.is_empty() {
        let roles = authorization.get_all_effective_roles().await?;
        if has_allowed_role(&allowed, roles.iter().map(|role| role.name.as_str())) {
            return Ok(());
        }
    }
    Err(ErrorCode::PermissionDenied(format!(
        "Permission denied: user {} cannot use a URI location such as 's3://bucket/path/' in SQL, \
        storage.inline_location_roles allows roles [{}]. Use a stage granted to the user instead",
        authorization.get_current_user()?.identity().display(),
        allowed.join(", "),
    )))
}

/// Whether one of `roles` is in `allowed`. An empty list allows no role.
fn has_allowed_role<'a>(allowed: &[String], mut roles: impl Iterator<Item = &'a str>) -> bool {
    roles.any(|role| allowed.iter().any(|v| v == role))
}

#[cfg(test)]
mod tests {
    use super::has_allowed_role;

    #[test]
    fn test_has_allowed_role() {
        let allowed = ["account_admin".to_string(), "etl".to_string()];
        assert!(has_allowed_role(&allowed, ["public", "etl"].into_iter()));
        assert!(!has_allowed_role(&allowed, ["public"].into_iter()));
        assert!(!has_allowed_role(&[], ["account_admin"].into_iter()));
    }
}
