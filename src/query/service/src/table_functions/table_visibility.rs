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

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_users::Object;

/// Fails unless the current user can see the table, view or stream named in a table function
/// argument, as `SHOW TABLES` would show it.
pub(crate) async fn check_table_visible(
    ctx: &Arc<dyn TableContext>,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    table_name: &str,
    table_id: u64,
    kind: &str,
) -> Result<()> {
    let visibility_checker = ctx.get_visibility_checker(false, Object::All).await?;
    if visibility_checker.check_table_visibility(catalog_name, db_name, table_name, db_id, table_id)
    {
        return Ok(());
    }
    Err(ErrorCode::PermissionDenied(format!(
        "Permission denied: No privilege on {kind} '{table_name}' for user '{}'",
        ctx.get_current_user()?.identity().display(),
    )))
}
