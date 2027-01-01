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

use databend_common_exception::ErrorCode;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::tenant_user_ident::Resource as UserIdentResource;
use databend_common_meta_app::tenant_key::errors::ExistError;
use databend_common_meta_app::tenant_key::errors::UnknownError;
use databend_meta_client::kvapi::ListKVReply;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::SeqV;

#[derive(Debug)]
pub enum UserUpdateError {
    NotFound(UnknownError<UserIdentResource, UserIdentity>),
    Conflict(UserIdentity),
}

impl From<UserUpdateError> for ErrorCode {
    fn from(err: UserUpdateError) -> Self {
        match err {
            UserUpdateError::NotFound(err) => err.into(),
            UserUpdateError::Conflict(user) => ErrorCode::UnresolvableConflict(format!(
                "User {} changed while updating it",
                user.display()
            )),
        }
    }
}

#[async_trait::async_trait]
pub trait UserApi: Sync + Send {
    /// Create a user.
    /// On success, returns the previous user info from the same write, if replaced.
    /// Returns `Ok(Err(ExistError))` if the user already exists and `overriding` is false.
    async fn create_user(
        &self,
        user_info: UserInfo,
        overriding: bool,
    ) -> Result<Result<Option<UserInfo>, ExistError<UserIdentResource, UserIdentity>>, MetaError>;

    /// Get a user by identity.
    /// Returns `Some(SeqV)` if the user exists, `None` otherwise.
    async fn get_user(&self, user: &UserIdentity) -> Result<Option<SeqV<UserInfo>>, MetaError>;

    async fn get_users(&self) -> Result<Vec<SeqV<UserInfo>>, MetaError>;

    /// Just get user count in meta
    async fn get_raw_users(&self) -> Result<ListKVReply, MetaError>;

    /// Update a user in place. On contention, replay the mutation on the latest
    /// state of the same account. The closure must not have external side effects.
    async fn update_user_with<F>(
        &self,
        user: &UserIdentity,
        mut f: F,
    ) -> Result<Result<u64, UserUpdateError>, MetaError>
    where
        F: FnMut(&mut UserInfo) + Send,
    {
        self.try_update_user_with(user, |current| {
            f(current);
            Ok(true)
        })
        .await
    }

    /// Like `update_user_with`, but the mutation can reject a stale snapshot with
    /// an error, or return `Ok(false)` when the latest state needs no write.
    async fn try_update_user_with<F>(
        &self,
        user: &UserIdentity,
        f: F,
    ) -> Result<Result<u64, UserUpdateError>, MetaError>
    where
        F: FnMut(&mut UserInfo) -> Result<bool, UserUpdateError> + Send;

    /// Update only at `seq`, or insert only if absent when `seq` is zero.
    async fn upsert_user_info(
        &self,
        user: &UserInfo,
        seq: u64,
    ) -> Result<Result<u64, UserUpdateError>, MetaError>;

    /// Drop a user and return the exact record removed by the delete.
    async fn drop_user(
        &self,
        user: &UserIdentity,
    ) -> Result<Result<UserInfo, UnknownError<UserIdentResource, UserIdentity>>, MetaError>;
}
