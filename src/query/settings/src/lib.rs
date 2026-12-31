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

#![feature(once_cell_try)]

mod retired;
mod settings;
mod settings_default;
mod settings_getter_setter;
mod settings_global;

pub use retired::RETIRED_SETTINGS;
pub use retired::is_retired_setting;
pub use settings::ChangeValue;
pub use settings::ScopeLevel;
pub use settings::Settings;
pub use settings_default::DefaultSettings;
pub use settings_default::ReplaceIntoShuffleStrategy;
pub use settings_default::SettingMode;
pub use settings_default::SettingRange;
pub use settings_default::SettingScope;
pub use settings_getter_setter::FlightCompression;
pub use settings_getter_setter::FlightKeepAliveParams;
pub use settings_getter_setter::OutofMemoryBehavior;

pub const ENABLE_EXPERIMENTAL_RBAC_CHECK: &str = "enable_experimental_rbac_check";
pub const ENABLE_EXPERIMENTAL_CONNECTION_PRIVILEGE_CHECK: &str =
    "enable_experimental_connection_privilege_check";
pub const ENABLE_EXPERIMENTAL_SEQUENCE_PRIVILEGE_CHECK: &str =
    "enable_experimental_sequence_privilege_check";
pub const ENABLE_TASK_OWNER_ROLE_EXECUTION: &str = "enable_task_owner_role_execution";

pub fn is_rbac_upgrade_setting(key: &str) -> bool {
    key.eq_ignore_ascii_case(ENABLE_EXPERIMENTAL_RBAC_CHECK)
        || key.eq_ignore_ascii_case(ENABLE_EXPERIMENTAL_CONNECTION_PRIVILEGE_CHECK)
        || key.eq_ignore_ascii_case(ENABLE_EXPERIMENTAL_SEQUENCE_PRIVILEGE_CHECK)
        || key.eq_ignore_ascii_case(ENABLE_TASK_OWNER_ROLE_EXECUTION)
}
