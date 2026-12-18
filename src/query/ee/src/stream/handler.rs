// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_sql::plans::CreateStreamPlan;
use databend_common_sql::plans::DropStreamPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::TableContext;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;
use databend_enterprise_stream_handler::DroppedStream;
use databend_enterprise_stream_handler::StreamHandler;
use databend_enterprise_stream_handler::StreamHandlerWrapper;
use databend_meta_client::types::MatchSeq;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING_BEGIN_VER;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_MODE;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_SHARED_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_TABLE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_VER;

pub struct RealStreamHandler {}

#[async_trait::async_trait]
impl StreamHandler for RealStreamHandler {
    #[async_backtrace::framed]
    async fn do_create_stream(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &CreateStreamPlan,
        table: Arc<dyn Table>,
        source_database_id: Option<u64>,
    ) -> Result<CreateTableReply> {
        let tenant = ctx.get_tenant();
        let catalog = ctx.get_catalog(&plan.catalog).await?;

        let target_database = catalog.get_database(&tenant, &plan.database).await?;
        if target_database.engine().eq_ignore_ascii_case("share") {
            return Err(ErrorCode::IllegalStream(
                "Create the stream in a local database, not in a shared database",
            ));
        }
        let table_info = table.get_table_info();
        if table_info.options().contains_key("TRANSIENT") {
            return Err(ErrorCode::IllegalStream(format!(
                "The table '{}.{}' is transient, can't create stream",
                plan.table_database, plan.table_name
            )));
        }
        if table.is_temp() {
            return Err(ErrorCode::IllegalStream(format!(
                "The table '{}.{}' is temporary, can't create stream",
                plan.table_database, plan.table_name
            )));
        }
        if table_info.engine() != "FUSE" {
            return Err(ErrorCode::IllegalStream(format!(
                "The table '{}.{}' uses engine '{}', only FUSE tables support stream creation",
                plan.table_database,
                plan.table_name,
                table_info.engine()
            )));
        }

        let fuse_table = FuseTable::try_from_table(table.as_ref())?;

        // Whether the source is shared comes from the table itself, not from a second lookup
        // of its database by name that could see another database.
        let shared_database_id = if table_info.is_shared() {
            Some(source_database_id.ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Database of shared table {} not resolved when creating stream",
                    table_info.desc
                ))
            })?)
        } else {
            None
        };
        let table_seq = table_info.ident.seq;
        let source_table_option =
            change_tracking_option(table_info, fuse_table.change_tracking_enabled())?;

        let change_desc = fuse_table
            .get_change_descriptor(
                &ctx,
                plan.append_only,
                "".to_string(),
                plan.navigation.as_ref(),
            )
            .await?;
        if source_table_option.is_none() {
            fuse_table.check_changes_valid(&table.get_table_info().desc, change_desc.seq)?;
        } else if table_seq > change_desc.seq {
            return Err(ErrorCode::IllegalStream(format!(
                "Change tracking has been missing for the time range requested on table {}",
                table.get_table_info().desc
            )));
        }

        let db_id = table
            .get_table_info()
            .options()
            .get(OPT_KEY_DATABASE_ID)
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Invalid fuse table, table option {} not found when creating stream",
                    OPT_KEY_DATABASE_ID
                ))
            })?;

        let mut options = BTreeMap::new();
        if let Some(id) = shared_database_id {
            options.insert(
                OPT_KEY_SOURCE_SHARED_DATABASE_ID.to_string(),
                id.to_string(),
            );
        }
        options.insert(OPT_KEY_MODE.to_string(), change_desc.mode.to_string());
        options.insert(OPT_KEY_SOURCE_DATABASE_ID.to_owned(), db_id.to_string());
        options.insert(
            OPT_KEY_SOURCE_TABLE_ID.to_string(),
            table_info.ident.table_id.to_string(),
        );
        options.insert(OPT_KEY_TABLE_VER.to_string(), change_desc.seq.to_string());
        if let Some(snapshot_loc) = change_desc.location {
            options.insert(OPT_KEY_SNAPSHOT_LOCATION.to_string(), snapshot_loc);
        }

        let req = CreateTableReq {
            create_option: plan.create_option,
            catalog_name: if plan.create_option.is_overriding() {
                Some(plan.catalog.to_string())
            } else {
                None
            },
            name_ident: TableNameIdent {
                tenant: plan.tenant.clone(),
                db_name: plan.database.clone(),
                table_name: plan.stream_name.clone(),
            },
            table_meta: TableMeta {
                engine: STREAM_ENGINE.to_string(),
                options,
                comment: plan.comment.clone().unwrap_or("".to_string()),
                ..Default::default()
            },
            source_table_option,
            as_dropped: false,
            clone: None,
            materialized_view: None,
            table_properties: None,
            table_partition: None,
        };

        catalog.create_table(req).await
    }

    #[async_backtrace::framed]
    async fn do_drop_stream(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DropStreamPlan,
    ) -> Result<Option<DroppedStream>> {
        match drop_stream(ctx, plan).await {
            Ok(stream) => Ok(Some(stream)),
            Err(e)
                if matches!(
                    e.code(),
                    ErrorCode::UNKNOWN_TABLE
                        | ErrorCode::UNKNOWN_TABLE_ID
                        | ErrorCode::UNKNOWN_DATABASE
                        | ErrorCode::DROP_TABLE_WITH_DROP_TIME
                ) =>
            {
                if plan.if_exists {
                    return Ok(None);
                }
                Err(ErrorCode::UnknownStream(format!(
                    "unknown stream `{}`.`{}` in catalog '{}'",
                    plan.database, plan.stream_name, plan.catalog
                )))
            }
            Err(e) => Err(e),
        }
    }
}

async fn drop_stream(ctx: Arc<dyn TableContext>, plan: &DropStreamPlan) -> Result<DroppedStream> {
    let catalog = ctx.get_catalog(&plan.catalog).await?;
    let tenant = ctx.get_tenant();
    let (table, db_id) = catalog
        .get_table_with_db_id(&tenant, &plan.database, &plan.stream_name)
        .await?;
    let engine = table.engine();
    if engine != STREAM_ENGINE {
        return Err(ErrorCode::TableEngineNotSupported(format!(
            "{}.{} is not STREAM, please use `DROP {} {}.{}`",
            plan.database,
            plan.stream_name,
            if engine == "VIEW" { "VIEW" } else { "TABLE" },
            plan.database,
            plan.stream_name
        )));
    }
    let db_id = match db_id {
        Some(id) => id,
        None => {
            catalog
                .get_database(&tenant, &plan.database)
                .await?
                .get_db_info()
                .database_id
                .db_id
        }
    };
    let table_id = table.get_id();
    // With IF EXISTS, Meta replies the same whether or not it dropped the stream.
    // do_drop_stream handles missing streams, so only an actual drop revokes ownership.
    catalog
        .drop_table_by_id(DropTableByIdReq {
            if_exists: false,
            tenant,
            table_name: plan.stream_name.clone(),
            tb_id: table_id,
            db_id,
            db_name: plan.database.clone(),
            engine: engine.to_string(),
            temp_prefix: String::new(),
        })
        .await?;
    Ok(DroppedStream { db_id, table_id })
}

/// The option update that turns change tracking on for a source that has it off. A shared
/// table belongs to its provider and is read-only here: the stream never writes its metadata.
fn change_tracking_option(
    table_info: &TableInfo,
    change_tracking_enabled: bool,
) -> Result<Option<UpsertTableOptionReq>> {
    if change_tracking_enabled {
        return Ok(None);
    }
    if table_info.is_shared() {
        return Err(ErrorCode::IllegalStream(format!(
            "Change tracking is not enabled on shared table {}. The provider must enable change_tracking before creating a stream",
            table_info.desc
        )));
    }
    let table_seq = table_info.ident.seq;
    // Keep the stream offset at this data boundary. The atomic option update advances the
    // source metadata seq but does not create a new snapshot; the first later data mutation
    // uses the advanced seq as its origin version and remains visible to this stream.
    Ok(Some(UpsertTableOptionReq {
        table_id: table_info.ident.table_id,
        seq: MatchSeq::Exact(table_seq),
        options: HashMap::from([
            (
                OPT_KEY_CHANGE_TRACKING.to_string(),
                Some("true".to_string()),
            ),
            (
                OPT_KEY_CHANGE_TRACKING_BEGIN_VER.to_string(),
                Some(table_seq.to_string()),
            ),
        ]),
    }))
}

impl RealStreamHandler {
    pub fn init() -> Result<()> {
        let rm = RealStreamHandler {};
        let wrapper = StreamHandlerWrapper::new(Box::new(rm));
        GlobalInstance::set(Arc::new(wrapper));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_meta_app::schema::DatabaseType;

    use super::*;
    #[test]
    fn test_stream_never_turns_on_change_tracking_of_shared_table() -> Result<()> {
        let mut table_info = TableInfo::default();
        table_info.ident.table_id = 7;
        table_info.ident.seq = 3;

        assert!(change_tracking_option(&table_info, true)?.is_none());
        let option = change_tracking_option(&table_info, false)?.expect("turns change tracking on");
        assert_eq!(option.table_id, 7);
        assert_eq!(option.seq, MatchSeq::Exact(3));

        // A shared table belongs to its provider, whichever database name it was resolved by.
        table_info.db_type = DatabaseType::SharedDB;
        assert!(change_tracking_option(&table_info, true)?.is_none());
        let err = change_tracking_option(&table_info, false).unwrap_err();
        assert_eq!(err.code(), ErrorCode::ILLEGAL_STREAM);
        Ok(())
    }
}
