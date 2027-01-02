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

use databend_common_exception::Result;
use databend_common_meta_app::principal::RoleInfo;

#[async_trait::async_trait]
pub trait TaskContext: Send + Sync {
    fn current_role(&self) -> Option<RoleInfo>;

    /// Whether a new cloud task runs with the privileges of its owner role, by the global
    /// setting `enable_task_owner_role_execution`.
    fn task_owner_role_execution_enabled(&self) -> Result<bool>;

    fn current_user_display(&self) -> Result<String>;

    fn current_user_encoded(&self) -> Result<String>;

    fn license_key(&self) -> String;

    fn tenant_name(&self) -> String;

    fn query_id(&self) -> String;

    async fn validate_warehouse_exists(&self, warehouse: Option<&str>) -> Result<()>;

    async fn available_role_identities(&self) -> Result<Vec<String>>;
}
