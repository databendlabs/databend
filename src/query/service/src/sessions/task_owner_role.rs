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

use chrono::DateTime;
use chrono::Utc;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE_CREATED_ON;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::BUILTIN_ROLE_ACCOUNT_ADMIN;
use databend_common_users::BUILTIN_ROLE_PUBLIC;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;

use crate::sessions::AuthRole;
use crate::sessions::Session;
use crate::sessions::SessionPrivilegeManager;

/// The owner role of a cloud task, as bound when the task was created: the name, and the
/// `created_on` that tells it from a role created again later under the same name.
/// `account_admin` can not be dropped and is bound by name only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskOwnerRole {
    pub name: String,
    pub created_on: Option<String>,
}

impl TaskOwnerRole {
    pub fn new(name: impl Into<String>, created_on: Option<String>) -> Self {
        TaskOwnerRole {
            name: name.into(),
            created_on,
        }
    }

    /// The owner role in `X-DATABEND-TASK-OWNER-ROLE` and `X-DATABEND-TASK-OWNER-ROLE-CREATED-ON`,
    /// sent by the service that runs cloud tasks; `None` without the headers.
    ///
    /// A role name may hold any character but quotes, `\b` and `\f`, and a header value only
    /// visible ASCII, so the name is percent-encoded (RFC 3986) from its UTF-8 bytes, see
    /// `decode_role_name`. `created_on` is RFC 3339 and sent as is.
    pub fn from_headers(headers: &http::HeaderMap) -> Result<Option<Self>> {
        let header = |name: &str| {
            let values = headers.get_all(name);
            let mut iter = values.iter();
            let Some(value) = iter.next() else {
                return Ok(None);
            };
            if iter.next().is_some() || value.is_empty() {
                return Err(ErrorCode::AuthenticateFailure(format!(
                    "Expected a single non-empty {name} header"
                )));
            }
            value
                .to_str()
                .map(Some)
                .map_err(|_| ErrorCode::AuthenticateFailure(format!("Invalid header {name}")))
        };
        let name = header(HEADER_TASK_OWNER_ROLE)?;
        let created_on = header(HEADER_TASK_OWNER_ROLE_CREATED_ON)?;
        match (name, created_on) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err(ErrorCode::AuthenticateFailure(format!(
                "Missing header {HEADER_TASK_OWNER_ROLE}"
            ))),
            (Some(name), created_on) => Ok(Some(Self::new(
                decode_role_name(name)?,
                created_on.map(str::to_owned),
            ))),
        }
    }

    /// Checks that the role still exists and is the one the task was bound to.
    ///
    /// Roles are read from the role cache like for any other session. A role missing from the
    /// cache, or with another `created_on`, may just be created on another node after the cache
    /// was loaded, so the cache is reloaded once before the binding is rejected.
    async fn validate(&self, tenant: &Tenant) -> Result<AuthRole> {
        if self.name == BUILTIN_ROLE_ACCOUNT_ADMIN {
            return match &self.created_on {
                None => Ok(AuthRole {
                    name: self.name.clone(),
                    expected_created_on: None,
                }),
                Some(_) => Err(self.invalid("account_admin is bound by name only")),
            };
        }
        if self.name.is_empty() || self.name == BUILTIN_ROLE_PUBLIC {
            return Err(self.invalid("a task can not be owned by role public"));
        }
        let created_on = match &self.created_on {
            None => return Err(self.invalid("the creation time of the role is missing")),
            Some(created_on) => DateTime::parse_from_rfc3339(created_on)
                .map_err(|e| self.invalid(&format!("invalid creation time {created_on}: {e}")))?
                .with_timezone(&Utc),
        };

        if created_on <= DateTime::<Utc>::UNIX_EPOCH {
            return Err(self.invalid("the creation time of the role is invalid"));
        }
        let auth_role = AuthRole {
            name: self.name.clone(),
            expected_created_on: Some(created_on),
        };
        let role_cache = RoleCacheManager::instance();
        let is_bound = |role: &Option<RoleInfo>| {
            role.as_ref()
                .is_some_and(|role| role.created_on == created_on)
        };
        let role = role_cache.find_role(tenant, &self.name).await?;
        if is_bound(&role) {
            return Ok(auth_role);
        }
        role_cache.force_reload(tenant).await?;
        let role = role_cache.find_role(tenant, &self.name).await?;
        if is_bound(&role) {
            return Ok(auth_role);
        }
        Err(self.invalid(match role {
            None => "the role does not exist",
            Some(_) => "the role was dropped and created again",
        }))
    }

    pub(crate) async fn apply_to_session(&self, session: &Session, user: UserInfo) -> Result<()> {
        let role = self.validate(&session.get_current_tenant()).await?;
        session
            .privilege_mgr()
            .set_authed_user(user, Some(role))
            .await?;
        // Authentication may have left another available role selected.
        session.set_current_role_checked(&self.name).await
    }

    fn invalid(&self, reason: &str) -> ErrorCode {
        ErrorCode::InvalidRole(format!(
            "Invalid owner role '{}' of the task: {reason}",
            self.name
        ))
    }
}

/// Decodes a percent-encoded role name: each `%XX` is one byte of the UTF-8 name, every other
/// character stands for itself, so `+` is a plus sign. The name must be valid UTF-8.
fn decode_role_name(encoded: &str) -> Result<String> {
    // percent_decode_str leaves malformed escapes untouched. Validate before decoding once.
    let mut bytes = encoded.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' && !(0..2).all(|_| bytes.next().is_some_and(|b| b.is_ascii_hexdigit())) {
            return Err(ErrorCode::AuthenticateFailure(format!(
                "Invalid percent escape in {HEADER_TASK_OWNER_ROLE}"
            )));
        }
    }
    percent_encoding::percent_decode_str(encoded)
        .decode_utf8()
        .map(|name| name.into_owned())
        .map_err(|_| {
            ErrorCode::AuthenticateFailure(format!(
                "Invalid header {HEADER_TASK_OWNER_ROLE}: the role name is not percent-encoded UTF-8"
            ))
        })
}

/// Only a configured user may carry a task owner role context: it has all privileges, so running
/// as the owner role only takes privileges away.
pub fn check_task_owner_role_caller(user_name: &str) -> Result<()> {
    if UserApiProvider::instance()
        .get_configured_user(user_name)
        .is_none()
    {
        return Err(ErrorCode::PermissionDenied(format!(
            "User '{user_name}' is not allowed to run tasks with the privileges of their owner role"
        )));
    }
    Ok(())
}

/// Runs the session with the privileges of the owner role of a cloud task, for the service that
/// runs cloud tasks. Only a configured user may send an owner role: it has all privileges, so
/// running as the owner role only takes privileges away.
///
/// The authenticated user stays the current user, but without any privileges, roles or options of
/// its own for this session: the privileges of a configured user are built in memory on each
/// authentication, and are not kept here. The owner role becomes the auth role, the start of the
/// roles available to the session, and the current role.
pub async fn run_as_task_owner_role(session: &Session, owner: &TaskOwnerRole) -> Result<()> {
    let user = session.get_current_user()?;
    check_task_owner_role_caller(&user.name)?;
    owner
        .apply_to_session(session, task_owner_role_user(&user))
        .await?;
    session.set_task_session_scope(Some(session.get_id()));
    Ok(())
}

/// The user of a session that runs as a task owner role: the same name, host and authentication,
/// with no grants, granted roles, default role or option flags.
fn task_owner_role_user(user: &UserInfo) -> UserInfo {
    UserInfo::new(&user.name, &user.hostname, user.auth_info.clone())
}

#[cfg(test)]
mod tests {
    use databend_common_meta_app::principal::AuthInfo;
    use databend_common_meta_app::principal::GrantObject;
    use databend_common_meta_app::principal::UserGrantSet;
    use databend_common_meta_app::principal::UserOptionFlag;
    use databend_common_meta_app::principal::UserPrivilegeSet;

    use super::*;

    /// The same table as `TestTaskOwnerRoleHeaderEncoding` of cloud control, which encodes the
    /// names with Go's `url.PathEscape`.
    const ROLE_NAME_ENCODINGS: &[(&str, &str)] = &[
        ("etl_role", "etl_role"),
        ("数据组", "%E6%95%B0%E6%8D%AE%E7%BB%84"),
        ("データ", "%E3%83%87%E3%83%BC%E3%82%BF"),
        ("데이터", "%EB%8D%B0%EC%9D%B4%ED%84%B0"),
        ("r🚀", "r%F0%9F%9A%80"),
        ("a b+c%d", "a%20b+c%25d"),
        ("x:y@z/w", "x:y@z%2Fw"),
        ("a\tb\nc", "a%09b%0Ac"),
        ("ctl\u{1}\u{7f}\u{85}", "ctl%01%7F%C2%85"),
        ("nul\u{0}x", "nul%00x"),
        ("zw\u{200b}x", "zw%E2%80%8Bx"),
        // typos:ignore-next-line
        ("caf\u{e9}", "caf%C3%A9"),
        ("cafe\u{301}", "cafe%CC%81"),
        (" edge ", "%20edge%20"),
        ("", ""),
    ];

    #[test]
    fn test_decode_role_name() -> Result<()> {
        for (name, encoded) in ROLE_NAME_ENCODINGS {
            assert_eq!(
                decode_role_name(encoded)?.as_bytes(),
                name.as_bytes(),
                "{encoded}"
            );
        }
        // The two forms of é are two roles.
        assert_ne!(
            // typos:ignore-next-line
            decode_role_name("caf%C3%A9")?,
            decode_role_name("cafe%CC%81")?
        );
        // Not UTF-8.
        let err = decode_role_name("%FF%FE").unwrap_err();
        assert_eq!(err.code(), ErrorCode::AUTHENTICATE_FAILURE);

        let mut headers = http::HeaderMap::new();
        headers.insert(
            HEADER_TASK_OWNER_ROLE,
            "%E6%95%B0%E6%8D%AE%E7%BB%84".parse().unwrap(),
        );
        headers.insert(
            HEADER_TASK_OWNER_ROLE_CREATED_ON,
            "2026-01-01T00:00:00Z".parse().unwrap(),
        );
        assert_eq!(
            TaskOwnerRole::from_headers(&headers)?,
            Some(TaskOwnerRole::new(
                "数据组",
                Some("2026-01-01T00:00:00Z".to_string())
            ))
        );
        Ok(())
    }

    #[test]
    fn test_task_owner_header_contract() -> Result<()> {
        let mut headers = http::HeaderMap::new();
        assert_eq!(TaskOwnerRole::from_headers(&headers)?, None);
        for (name, time) in [
            (None, Some("2026-01-01T00:00:00Z")),
            (Some(""), None),
            (Some("r1"), Some("")),
        ] {
            headers.clear();
            if let Some(name) = name {
                headers.insert(HEADER_TASK_OWNER_ROLE, name.parse().unwrap());
            }
            if let Some(time) = time {
                headers.insert(HEADER_TASK_OWNER_ROLE_CREATED_ON, time.parse().unwrap());
            }
            assert_eq!(
                TaskOwnerRole::from_headers(&headers).unwrap_err().code(),
                ErrorCode::AUTHENTICATE_FAILURE
            );
        }
        for encoded in ["%", "%0", "%xz", "%0%20"] {
            assert_eq!(
                decode_role_name(encoded).unwrap_err().code(),
                ErrorCode::AUTHENTICATE_FAILURE
            );
        }
        assert_eq!(decode_role_name("%2520+")?, "%20+");
        Ok(())
    }

    #[test]
    fn test_duplicate_task_owner_headers() {
        let mut headers = http::HeaderMap::new();
        headers.insert(HEADER_TASK_OWNER_ROLE, "r1".parse().unwrap());
        headers.insert(
            HEADER_TASK_OWNER_ROLE_CREATED_ON,
            "2026-01-01T00:00:00Z".parse().unwrap(),
        );
        for name in [HEADER_TASK_OWNER_ROLE, HEADER_TASK_OWNER_ROLE_CREATED_ON] {
            let mut repeated = headers.clone();
            repeated.append(name, headers[name].clone());
            let err = TaskOwnerRole::from_headers(&repeated).unwrap_err();
            assert_eq!(err.code(), ErrorCode::AUTHENTICATE_FAILURE);
        }
    }

    #[test]
    fn test_task_owner_role_user_has_nothing_of_its_own() {
        let mut admin = UserInfo::new("cloudctl", "%", AuthInfo::JWT);
        admin.grants.grant_privileges(
            &GrantObject::Global,
            UserPrivilegeSet::available_privileges_on_global(),
        );
        admin
            .grants
            .grant_role(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string());
        admin
            .option
            .set_default_role(Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()));
        admin.option.set_all_flag();
        assert!(admin.is_account_admin());

        let user = task_owner_role_user(&admin);
        assert_eq!(user.name, "cloudctl");
        assert_eq!(user.hostname, "%");
        assert_eq!(user.auth_info, AuthInfo::JWT);
        assert_eq!(user.grants, UserGrantSet::empty());
        assert!(!user.is_account_admin());
        assert_eq!(user.option.default_role(), None);
        assert!(user.option.flags().is_empty());
        assert!(!user.option.has_option_flag(UserOptionFlag::TenantSetting));
    }
}
