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

mod accessor;
mod management_mode_access;
mod privilege_access;
mod refresh_access;

pub use accessor::AccessChecker;
pub use accessor::Accessor;
pub use management_mode_access::ManagementModeAccess;
pub use privilege_access::PrivilegeAccess;
pub(crate) use privilege_access::validate_share_management_for_connection;
pub(crate) use privilege_access::validate_share_object_by_id;
pub(crate) use privilege_access::validate_stage_write_access;
pub(crate) use refresh_access::check_refresh_mv_source_access;
pub(crate) use refresh_access::check_refresh_select_access;
pub(crate) use refresh_access::check_refresh_virtual_column_access;
