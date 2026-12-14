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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::table_args::TableArgs;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::StringType;
use databend_common_meta_api::AutoIncrementApi;
use databend_common_storage::DataOperator;
use databend_common_users::UserApiProvider;
use databend_meta_client::types::MetaError;
use databend_storages_common_table_meta::meta::TEMP_TABLE_STORAGE_PREFIX;
use databend_storages_common_table_meta::table_id_ranges::is_temp_table_id;
use futures_util::TryStreamExt;
use log::info;

use crate::sessions::TableContext;
use crate::table_functions::SimpleTableFunc;

fn parse_temp_table_session<'a>(
    path: &'a str,
    tenant_name: &str,
) -> Result<Option<(&'a str, &'a str, String)>> {
    let parts: Vec<_> = path.split('/').collect();
    if parts.first() != Some(&TEMP_TABLE_STORAGE_PREFIX) {
        return Err(ErrorCode::Internal(format!(
            "invalid path for temp table: {path}"
        )));
    }

    // A temporary table ID follows database ID in both layouts, which makes the
    // layouts distinguishable even when a legacy user name equals the tenant.
    let has_temp_table_id = |user_index: usize| {
        parts
            .get(user_index + 3)
            .and_then(|part| part.parse::<u64>().ok())
            .is_some_and(is_temp_table_id)
    };
    let legacy_layout = has_temp_table_id(1);
    let tenant_layout = has_temp_table_id(2);
    let user_index = match (legacy_layout, tenant_layout) {
        (true, false) => 1,
        (false, true) if parts.get(1) == Some(&tenant_name) => 2,
        (false, true) => return Ok(None),
        _ => {
            return Err(ErrorCode::Internal(format!(
                "invalid path for temp table: {path}"
            )));
        }
    };
    let session_index = user_index + 1;

    let session_path = parts[..=session_index].join("/");
    Ok(Some((
        parts[user_index],
        parts[session_index],
        session_path,
    )))
}

/// Parses the user name and session id from the temporary table prefix of a session.
///
/// HTTP sessions use `<tenant>/<user>/<session>`, MySQL sessions use `<user>/<session>`.
fn parse_temp_prefix_session<'a>(
    temp_prefix: &'a str,
    tenant_name: &str,
) -> Option<(&'a str, &'a str)> {
    let parts: Vec<_> = temp_prefix.split('/').collect();
    match parts.as_slice() {
        [tenant, user_name, session_id] if *tenant == tenant_name => Some((user_name, session_id)),
        [user_name, session_id] => Some((user_name, session_id)),
        _ => None,
    }
}

/// Removes the temporary table AUTOINCREMENT counters of sessions that no longer exist.
///
/// A session removes its counters when it drops its temporary tables, so this only finds the
/// counters of sessions that were not closed normally, e.g., the query node exited.
async fn vacuum_inactive_temp_auto_increments(
    ctx: &Arc<dyn TableContext>,
    session_limit: usize,
) -> Result<()> {
    let tenant = ctx.get_tenant();
    let client_session_mgr = UserApiProvider::instance().client_session_api(&tenant);
    let meta = UserApiProvider::instance().get_meta_store_client();

    let mut removed = 0;
    let meta_error = |e: MetaError| ErrorCode::MetaServiceError(e.to_string());

    let temp_prefixes = meta
        .list_temp_auto_increment_prefixes(&tenant)
        .await
        .map_err(meta_error)?;
    for temp_prefix in temp_prefixes {
        if removed >= session_limit {
            break;
        }
        let Some((user_name, session_id)) =
            parse_temp_prefix_session(&temp_prefix, tenant.tenant_name())
        else {
            continue;
        };
        if client_session_mgr
            .get_client_session(user_name, session_id)
            .await?
            .is_none()
        {
            info!("[TEMP TABLE] session={temp_prefix} vacuum AUTOINCREMENT counters");
            meta.remove_temp_auto_increments(&tenant, &temp_prefix, None)
                .await
                .map_err(meta_error)?;
            removed += 1;
        }
    }
    Ok(())
}

#[async_backtrace::framed]
pub async fn vacuum_inactive_temp_tables(
    ctx: &Arc<dyn TableContext>,
    limit: Option<u64>,
) -> Result<usize> {
    let op = DataOperator::instance().operator();
    let mut lister = op
        .lister_with(TEMP_TABLE_STORAGE_PREFIX)
        .recursive(true)
        .await?;

    let tenant = ctx.get_tenant();
    let client_session_mgr = UserApiProvider::instance().client_session_api(&tenant);
    let mut user_session_ids = HashSet::new();
    let mut inactive_user_session_ids = Vec::new();
    let session_limit = limit.unwrap_or(u64::MAX) as usize;

    if session_limit == 0 {
        return Ok(0);
    }

    while let Some(entry) = lister.try_next().await? {
        if entry.metadata().is_dir() {
            continue;
        }
        let path = entry.path();
        let Some((user_name, session_id, session_path)) =
            parse_temp_table_session(path, tenant.tenant_name())?
        else {
            continue;
        };
        let user_session = (user_name.to_string(), session_id.to_string(), session_path);
        if user_session_ids.contains(&user_session) {
            continue;
        }
        user_session_ids.insert(user_session.clone());
        if client_session_mgr
            .get_client_session(user_name, session_id)
            .await?
            .is_none()
        {
            inactive_user_session_ids.push(user_session);
            if inactive_user_session_ids.len() >= session_limit {
                break;
            }
        }
    }

    let mut session_num = 0;

    for (user_name, session_id, session_path) in inactive_user_session_ids {
        if client_session_mgr
            .get_client_session(&user_name, &session_id)
            .await?
            .is_none()
        {
            info!(
                "[TEMP TABLE] session={session_id} vacuum temporary table: {}",
                session_path
            );
            op.remove_all(&session_path).await?;
            session_num += 1;
        }
    }

    vacuum_inactive_temp_auto_increments(ctx, session_limit).await?;

    Ok(session_num)
}

pub struct FuseVacuumTemporaryTable {
    limit: Option<u64>,
}

#[async_trait::async_trait]
impl SimpleTableFunc for FuseVacuumTemporaryTable {
    fn get_engine_name(&self) -> String {
        "fuse_vacuum_temporary_table".to_owned()
    }

    fn table_args(&self) -> Option<TableArgs> {
        self.limit.map(|limit| {
            TableArgs::new_positioned(vec![databend_common_catalog::table_args::u64_literal(
                limit,
            )])
        })
    }

    fn schema(&self) -> TableSchemaRef {
        TableSchemaRefExt::create(vec![TableField::new("result", TableDataType::String)])
    }

    async fn apply(
        &self,
        ctx: &Arc<dyn TableContext>,
        _plan: &DataSourcePlan,
    ) -> Result<Option<DataBlock>> {
        let session_num = vacuum_inactive_temp_tables(ctx, self.limit).await?;
        let col: Vec<String> = vec![format!(
            "Ok: processed temporary tables from {} inactive sessions",
            session_num
        )];

        Ok(Some(DataBlock::new_from_columns(vec![
            StringType::from_data(col),
        ])))
    }

    fn create(func_name: &str, table_args: TableArgs) -> Result<Self>
    where Self: Sized {
        let limit = match table_args.positioned.len() {
            0 => None,
            1 => {
                let args = table_args.expect_all_positioned(func_name, Some(1))?;
                let limit_val = match &args[0] {
                    Scalar::Number(NumberScalar::UInt64(val)) => *val,
                    Scalar::Number(NumberScalar::UInt32(val)) => *val as u64,
                    Scalar::Number(NumberScalar::UInt16(val)) => *val as u64,
                    Scalar::Number(NumberScalar::UInt8(val)) => *val as u64,
                    Scalar::String(val) => val.parse::<u64>()?,
                    _ => {
                        return Err(ErrorCode::BadArguments(format!(
                            "invalid value {:?} expect to be unsigned integer literal.",
                            args[0]
                        )));
                    }
                };
                Some(limit_val)
            }
            _ => {
                return Err(ErrorCode::NumberArgumentsNotMatch(
                    "Expected 0 or 1 arguments".to_string(),
                ));
            }
        };
        Ok(Self { limit })
    }
}

#[cfg(test)]
mod tests {
    use databend_storages_common_table_meta::table_id_ranges::TEMP_TBL_ID_BEGIN;

    use super::parse_temp_prefix_session;
    use super::parse_temp_table_session;

    #[test]
    fn test_parse_temp_prefix_session() {
        assert_eq!(
            Some(("root", "http-session")),
            parse_temp_prefix_session("tenant_a/root/http-session", "tenant_a")
        );
        assert_eq!(
            Some(("root", "mysql-session")),
            parse_temp_prefix_session("root/mysql-session", "tenant_a")
        );
        assert_eq!(
            None,
            parse_temp_prefix_session("tenant_b/root/http-session", "tenant_a")
        );
        assert_eq!(None, parse_temp_prefix_session("root", "tenant_a"));
    }

    #[test]
    fn test_parse_temp_table_session() {
        assert_eq!(
            (
                "root",
                "http-session",
                "_tmp_tbl/tenant_a/root/http-session".to_string()
            ),
            parse_temp_table_session(
                &format!(
                    "_tmp_tbl/tenant_a/root/http-session/1/{TEMP_TBL_ID_BEGIN}/_b/block.parquet"
                ),
                "tenant_a"
            )
            .unwrap()
            .unwrap()
        );
        assert_eq!(
            (
                "root",
                "legacy-session",
                "_tmp_tbl/root/legacy-session".to_string()
            ),
            parse_temp_table_session(
                &format!("_tmp_tbl/root/legacy-session/1/{TEMP_TBL_ID_BEGIN}/_b/block.parquet"),
                "tenant_a"
            )
            .unwrap()
            .unwrap()
        );
        assert_eq!(
            (
                "tenant_a",
                "mysql-session",
                "_tmp_tbl/tenant_a/mysql-session".to_string()
            ),
            parse_temp_table_session(
                &format!("_tmp_tbl/tenant_a/mysql-session/1/{TEMP_TBL_ID_BEGIN}/_b/block.parquet"),
                "tenant_a"
            )
            .unwrap()
            .unwrap()
        );
    }

    #[test]
    fn test_skips_other_tenant_temp_table_path() {
        assert!(
            parse_temp_table_session(
                &format!(
                    "_tmp_tbl/tenant_b/root/http-session/1/{TEMP_TBL_ID_BEGIN}/_b/block.parquet"
                ),
                "tenant_a"
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn test_rejects_invalid_temp_table_path() {
        assert!(parse_temp_table_session("_tmp_tbl/root", "tenant_a").is_err());
        assert!(parse_temp_table_session("other/root/session/block.parquet", "tenant_a").is_err());
    }
}
