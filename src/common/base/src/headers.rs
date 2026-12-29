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

pub const HEADER_SESSION: &str = "X-DATABEND-SESSION";
pub const HEADER_SESSION_ID: &str = "X-DATABEND-SESSION-ID";
pub const HEADER_TENANT: &str = "X-DATABEND-TENANT";
pub const HEADER_QUERY_ID: &str = "X-DATABEND-QUERY-ID";
pub const HEADER_QUERY_ATTEMPT: &str = "X-DATABEND-QUERY-ATTEMPT";
pub const HEADER_USER: &str = "X-DATABEND-USER";
pub const HEADER_SQL: &str = "X-DATABEND-SQL";

pub const HEADER_FUNCTION: &str = "X-DATABEND-FUNCTION";
pub const HEADER_FUNCTION_HANDLER: &str = "X-DATABEND-FUNCTION-HANDLER";

pub const HEADER_NODE_ID: &str = "X-DATABEND-NODE-ID";

pub const HEADER_QUERY_STATE: &str = "X-DATABEND-QUERY-STATE";
pub const HEADER_QUERY_PAGE_ROWS: &str = "X-DATABEND-QUERY-PAGE-ROWS";
pub const HEADER_VERSION: &str = "X-DATABEND-VERSION";
pub const HEADER_STICKY: &str = "X-DATABEND-STICKY-NODE";
pub const HEADER_WAREHOUSE: &str = "X-DATABEND-WAREHOUSE";

pub const HEADER_AUTH_METHOD: &str = "X-DATABEND-AUTH-METHOD";
pub const HEADER_CLIENT_CAPABILITIES: &str = "X-DATABEND-CLIENT-CAPS";
pub const HEADER_QUERY_CONTEXT: &str = "X-DATABEND-QUERY-CONTEXT";

/// The owner role of the cloud task a request runs, from the service that runs cloud tasks.
pub const HEADER_TASK_OWNER_ROLE: &str = "X-DATABEND-TASK-OWNER-ROLE";
/// The `created_on` of the owner role, RFC 3339; omitted for `account_admin`.
pub const HEADER_TASK_OWNER_ROLE_CREATED_ON: &str = "X-DATABEND-TASK-OWNER-ROLE-CREATED-ON";
