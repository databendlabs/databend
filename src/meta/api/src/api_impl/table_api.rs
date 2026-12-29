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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_meta_app::KeyUnknownBuilder;
use databend_common_meta_app::KeyWithTenant;
use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::app_error::CommitTableMetaError;
use databend_common_meta_app::app_error::CreateAsDropTableWithoutDropTime;
use databend_common_meta_app::app_error::CreateTableWithDropTime;
use databend_common_meta_app::app_error::DuplicatedIndexColumnId;
use databend_common_meta_app::app_error::DuplicatedUpsertFiles;
use databend_common_meta_app::app_error::IndexColumnIdNotFound;
use databend_common_meta_app::app_error::InvalidMaterializedView;
use databend_common_meta_app::app_error::InvalidTableClone;
use databend_common_meta_app::app_error::MaterializedViewAlreadyExists;
use databend_common_meta_app::app_error::MultiStmtTxnCommitFailed;
use databend_common_meta_app::app_error::StreamAlreadyExists;
use databend_common_meta_app::app_error::StreamVersionMismatched;
use databend_common_meta_app::app_error::TableAlreadyExists;
use databend_common_meta_app::app_error::TableEngineMismatch;
use databend_common_meta_app::app_error::TableSnapshotExpired;
use databend_common_meta_app::app_error::TableVersionMismatched;
use databend_common_meta_app::app_error::UndropTableHasNoHistory;
use databend_common_meta_app::app_error::UndropTableWithNoDropTime;
use databend_common_meta_app::app_error::UnknownDatabaseId;
use databend_common_meta_app::app_error::UnknownStreamId;
use databend_common_meta_app::app_error::UnknownTable;
use databend_common_meta_app::app_error::UnknownTableId;
use databend_common_meta_app::app_error::ViewAlreadyExists;
use databend_common_meta_app::data_mask::MaskPolicyIdTableId;
use databend_common_meta_app::data_mask::MaskPolicyTableId;
use databend_common_meta_app::data_mask::MaskPolicyTableIdIdent;
use databend_common_meta_app::id_generator::IdGenerator;
use databend_common_meta_app::principal::AutoIncrementKey;
use databend_common_meta_app::row_access_policy::RowAccessPolicyTableId;
use databend_common_meta_app::row_access_policy::RowAccessPolicyTableIdIdent;
use databend_common_meta_app::row_access_policy::row_access_policy_table_id_ident::RowAccessPolicyIdTableId;
use databend_common_meta_app::schema::AutoIncrementStorageIdent;
use databend_common_meta_app::schema::AutoIncrementStorageValue;
use databend_common_meta_app::schema::CommitTableMetaReply;
use databend_common_meta_app::schema::CommitTableMetaReq;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableCloneMeta;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DBIdTableName;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::DatabaseInfo;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::DropTableReply;
use databend_common_meta_app::schema::DroppedId;
use databend_common_meta_app::schema::GetTableCopiedFileReply;
use databend_common_meta_app::schema::GetTableCopiedFileReq;
use databend_common_meta_app::schema::GetTableReq;
use databend_common_meta_app::schema::LeastVisibleTime;
use databend_common_meta_app::schema::ListDatabaseReq;
use databend_common_meta_app::schema::ListDroppedTableReq;
use databend_common_meta_app::schema::ListDroppedTableResp;
use databend_common_meta_app::schema::ListTableCopiedFileReply;
use databend_common_meta_app::schema::ListTableReq;
use databend_common_meta_app::schema::LvtUpdate;
use databend_common_meta_app::schema::MATERIALIZED_VIEW_ENGINE;
use databend_common_meta_app::schema::MVDefinitionIdent;
use databend_common_meta_app::schema::MVSourceBinding;
use databend_common_meta_app::schema::OPT_KEY_CLONE_GROUP_ID;
use databend_common_meta_app::schema::RenameTableReply;
use databend_common_meta_app::schema::RenameTableReq;
use databend_common_meta_app::schema::SourceTableMV;
use databend_common_meta_app::schema::SourceTableMVIdent;
use databend_common_meta_app::schema::SwapTableReply;
use databend_common_meta_app::schema::SwapTableReq;
use databend_common_meta_app::schema::TableCloneBinding;
use databend_common_meta_app::schema::TableCloneByGroupIdent;
use databend_common_meta_app::schema::TableCopiedFileNameIdent;
use databend_common_meta_app::schema::TableId;
use databend_common_meta_app::schema::TableIdHint;
use databend_common_meta_app::schema::TableIdHistoryIdent;
use databend_common_meta_app::schema::TableIdList;
use databend_common_meta_app::schema::TableIdToName;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::TruncateTableReply;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UndropTableByIdReq;
use databend_common_meta_app::schema::UndropTableReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaResult;
use databend_common_meta_app::schema::UpdateTableMetaReply;
use databend_common_meta_app::schema::UpsertTableOptionReply;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_meta_app::schema::least_visible_time_ident::LeastVisibleTimeIdent;
use databend_common_meta_app::schema::parse_clone_group_id;
use databend_common_meta_app::schema::table_niv::TableNIV;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_app::value_id::ValueId;
use databend_meta_client::kvapi;
use databend_meta_client::kvapi::DirName;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::kvapi::ListOptions;
use databend_meta_client::kvapi::StructKey;
use databend_meta_client::types::ConditionResult::Eq;
use databend_meta_client::types::MatchSeqExt;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::MetaId;
use databend_meta_client::types::SeqV;
use databend_meta_client::types::TxnGetRequest;
use databend_meta_client::types::TxnGetResponse;
use databend_meta_client::types::TxnOp;
use databend_meta_client::types::TxnRequest;
use databend_meta_client::types::protobuf as pb;
use databend_meta_client::types::txn_op::Request;
use databend_meta_client::types::txn_op_response::Response;
use fastrace::func_name;
use futures::StreamExt;
use log::debug;
use log::error;
use log::info;
use log::warn;
use seq_marked::SeqValue;

use super::database_api::DatabaseApi;
use super::database_util::get_db_or_err;
use super::garbage_collection_api::HistoryTablesForGc;
use super::garbage_collection_api::ORPHAN_POSTFIX;
use super::garbage_collection_api::get_history_tables_for_gc;
use super::materialized_view_api::MVSourceChanges;
use super::materialized_view_api::carry_materialized_view_count;
use super::materialized_view_api::mget_responses;
use super::materialized_view_api::put_source_table_metas;
use super::materialized_view_api::records_materialized_view_count;
use super::schema_api::VersionedTable;
use super::schema_api::construct_drop_table_txn_operations;
use super::schema_api::construct_table_reference_cleanup_operations;
use super::schema_api::get_db_by_id_or_err;
use super::schema_api::get_history_table_metas;
use super::schema_api::handle_undrop_table;
use crate::DEFAULT_MGET_SIZE;
use crate::assert_table_exist;
use crate::deserialize_struct;
use crate::error_util::table_has_to_not_exist;
use crate::error_util::unknown_database_error;
use crate::fetch_id;
use crate::kv_app_error::KVAppError;
use crate::kv_fetch_util::deserialize_struct_get_response;
use crate::kv_fetch_util::mget_pb_values;
use crate::kv_pb_api::KVPbApi;
use crate::kv_pb_api::errors::PbApiReadError;
use crate::kv_pb_crud_api::KVPbCrudApi;
use crate::txn_backoff::txn_backoff;
use crate::txn_condition_util::txn_cond_eq_seq;
use crate::txn_condition_util::txn_cond_seq;
use crate::txn_core_util::send_txn;
use crate::txn_del;
use crate::txn_get;
use crate::txn_op_builder_util::txn_put_pb_with_ttl;
use crate::txn_put_pb;
use crate::util::IdempotentKVTxnResponse;
use crate::util::IdempotentKVTxnSender;

/// Assert that `table_id` is the latest entry in `tb_id_list`.
///
/// Returns an error if the last ID in the history list doesn't match the
/// expected current table ID, indicating a concurrent modification.
fn assert_table_id_is_latest(
    table_id: u64,
    tb_id_list: &TableIdList,
    table_name: &str,
    operation: &str,
) -> Result<(), KVAppError> {
    let last = tb_id_list.last().copied();
    if Some(table_id) == last {
        return Ok(());
    }
    let msg = format!(
        "{operation} {table_name}: table id conflict, id list last: {last:?}, current: {table_id}"
    );
    error!("{msg}");
    Err(KVAppError::AppError(AppError::UnknownTable(
        UnknownTable::new(table_name, msg),
    )))
}

fn validate_index_columns(meta: &TableMeta) -> Result<(), KVAppError> {
    let mut seen = HashSet::new();
    for index in meta.indexes.values() {
        for &column_id in &index.column_ids {
            if meta.schema.is_column_deleted(column_id) {
                return Err(KVAppError::AppError(AppError::IndexColumnIdNotFound(
                    IndexColumnIdNotFound::new(column_id, &index.name),
                )));
            }
            if !seen.insert((column_id, index.index_type.clone())) {
                return Err(KVAppError::AppError(AppError::DuplicatedIndexColumnId(
                    DuplicatedIndexColumnId::new(column_id, &index.name),
                )));
            }
        }
    }
    Ok(())
}

/// Pin the live name binding and database. A staged replacement or DROP DATABASE
/// can make a table invisible without changing its TableMeta sequence.
pub(super) async fn pin_table_visibility(
    kv: &(impl KVPbApi<Error = MetaError> + ?Sized),
    table_id: u64,
    txn: &mut TxnRequest,
) -> Result<(), KVAppError> {
    let not_visible =
        || AppError::UnknownTableId(UnknownTableId::new(table_id, "table is no longer visible"));
    let name = kv
        .get_pb(&TableIdToName { table_id })
        .await?
        .ok_or_else(not_visible)?
        .data;
    // A concurrent RENAME can invalidate the old binding too. The caller can
    // resolve the new name, but must never publish against a replacement.
    let binding = kv
        .get_pb(&name)
        .await?
        .filter(|binding| binding.data.table_id == table_id)
        .ok_or_else(not_visible)?;
    let db = DatabaseId { db_id: name.db_id };
    let db_meta = kv
        .get_pb(&db)
        .await?
        .filter(|db| db.drop_on.is_none())
        .ok_or_else(not_visible)?;
    txn.condition.extend([
        txn_cond_eq_seq(&name, binding.seq),
        txn_cond_eq_seq(&db, db_meta.seq),
    ]);
    Ok(())
}

/// Build the Meta side of `CREATE TABLE ... CLONE` in the staged-create transaction.
///
/// Every source state that can make the clone unsafe is pinned by a transaction condition, so the
/// clone either commits against exactly the observed source state or the transaction retries.
async fn build_create_table_clone_txn(
    kv_api: &(impl KVPbApi<Error = MetaError> + ?Sized),
    req: &CreateTableReq,
    clone: &CreateTableCloneMeta,
    table_id: u64,
    txn: &mut TxnRequest,
) -> Result<(), KVAppError> {
    // 1. Source identity: the exact observed version of a table that is still visible in a live
    // database. DROP TABLE changes the source seq; a staged replacement or DROP DATABASE leaves
    // the old TableMeta untouched but makes it eligible for VACUUM DROP, which removes its
    // directory after its own lineage check. Pin the name binding and the database too, so a
    // clone cannot start sharing objects of a table that is already being reclaimed.
    let not_visible = || {
        KVAppError::AppError(AppError::UnknownTableId(UnknownTableId::new(
            clone.source_table_id,
            "create table clone source is no longer visible",
        )))
    };
    let source_id = TableId::new(clone.source_table_id);
    let source_meta = kv_api.get_pb(&source_id).await?.ok_or_else(not_visible)?;
    if clone.source_table_seq.match_seq(&source_meta).is_err() {
        return Err(KVAppError::AppError(AppError::from(
            TableVersionMismatched::new(
                clone.source_table_id,
                clone.source_table_seq,
                source_meta.seq,
                "create table clone source",
            ),
        )));
    }
    if source_meta.drop_on.is_some() {
        return Err(not_visible());
    }
    txn.condition
        .push(txn_cond_eq_seq(&source_id, source_meta.seq));
    pin_table_visibility(kv_api, clone.source_table_id, txn).await?;

    // 2. Group: the source's own group option, else its table ID as a new group root. The
    // request must carry the same value in the target's options.
    let clone_group_id = parse_clone_group_id(&source_meta.options)
        .map_err(|err| {
            KVAppError::AppError(
                InvalidTableClone::new(format!(
                    "invalid clone_group_id on source table {}: {}",
                    clone.source_table_id, err
                ))
                .into(),
            )
        })?
        .unwrap_or(clone.source_table_id);
    let clone_group_option = clone_group_id.to_string();
    if req.table_meta.options.get(OPT_KEY_CLONE_GROUP_ID) != Some(&clone_group_option) {
        return Err(KVAppError::AppError(
            InvalidTableClone::new("inconsistent table clone group").into(),
        ));
    }
    let first_clone = !source_meta.options.contains_key(OPT_KEY_CLONE_GROUP_ID);
    if first_clone {
        // First clone of this source: it becomes the group root.
        let mut updated_source_meta = source_meta.data.clone();
        updated_source_meta
            .options
            .insert(OPT_KEY_CLONE_GROUP_ID.to_string(), clone_group_option);
        txn.if_then
            .push(txn_put_pb(&source_id, &updated_source_meta));
    } else if clone.source_table_id != clone_group_id {
        // A non-root member must still be bound into the group; a missing binding is corrupted
        // lineage that must not gain new children.
        let source_binding_ident =
            TableCloneByGroupIdent::new(clone_group_id, clone.source_table_id);
        let source_binding = kv_api.get_pb(&source_binding_ident).await?.ok_or_else(|| {
            KVAppError::AppError(
                InvalidTableClone::new("clone source binding disappeared during create").into(),
            )
        })?;
        txn.condition
            .push(txn_cond_seq(&source_binding_ident, Eq, source_binding.seq));
    }

    // 3. Fence: the selected snapshot must not be older than the source LVT. First entry into a
    // clone group also touches the source fence, invalidating pre-group GC marks: a pre-group
    // FLASHBACK could change the owner's head without touching its fence. Later clones
    // created before a GC publication are protected by the post-publication descendant rescan,
    // like a tag created in that window.
    let lvt_ident = LeastVisibleTimeIdent::new(req.tenant(), clone.source_table_id);
    let (lvt_seq, lvt) = kv_api.get_pb_seq_and_value(&lvt_ident).await?;
    if let Some(lvt) = lvt.as_ref()
        && lvt.time > clone.snapshot_timestamp
    {
        return Err(KVAppError::AppError(AppError::TableSnapshotExpired(
            TableSnapshotExpired::new(
                clone.source_table_id,
                format!(
                    "clone snapshot timestamp {:?} is older than least visible time {:?}",
                    clone.snapshot_timestamp, lvt.time
                ),
            ),
        )));
    }
    txn.condition.push(txn_cond_seq(&lvt_ident, Eq, lvt_seq));
    if first_clone {
        txn.if_then.push(txn_put_pb(
            &lvt_ident,
            &lvt.clone().unwrap_or_else(LeastVisibleTime::unbounded),
        ));
    }

    // 4. Target state: lineage binding, inherited fence, policy references and counters.
    txn.if_then.push(txn_put_pb(
        &TableCloneByGroupIdent::new(clone_group_id, table_id),
        &TableCloneBinding {
            source_table_id: clone.source_table_id,
        },
    ));
    if let Some(lvt) = lvt {
        txn.if_then.push(txn_put_pb(
            &LeastVisibleTimeIdent::new(req.tenant(), table_id),
            &lvt,
        ));
    }

    // Security policies are embedded in TableMeta, but their reverse references are keyed by
    // table ID. No policy CAS is needed: the policies come from the source version pinned above,
    // so the source's own references still exist and block a concurrent DROP of the policy.
    let mask_policy_ids = req
        .table_meta
        .column_mask_policy_columns_ids
        .values()
        .map(|policy| policy.policy_id)
        .collect::<HashSet<_>>();
    for policy_id in mask_policy_ids {
        txn.if_then.push(txn_put_pb(
            &MaskPolicyTableIdIdent::new_generic(req.tenant(), MaskPolicyIdTableId {
                policy_id,
                table_id,
            }),
            &MaskPolicyTableId,
        ));
    }
    if let Some(policy) = &req.table_meta.row_access_policy_columns_ids {
        txn.if_then.push(txn_put_pb(
            &RowAccessPolicyTableIdIdent::new_generic(req.tenant(), RowAccessPolicyIdTableId {
                policy_id: policy.policy_id,
                table_id,
            }),
            &RowAccessPolicyTableId,
        ));
    }

    // Auto-increment counters are table-ID-scoped and advance independently of TableMeta. CAS
    // each source counter so the clone captures one coherent value, then install an independent
    // target counter.
    for field in req.table_meta.schema.fields() {
        if field.auto_increment_expr().is_none() {
            continue;
        }
        let source_ident = AutoIncrementStorageIdent::new_generic(
            req.tenant(),
            AutoIncrementKey::new(clone.source_table_id, field.column_id()),
        );
        let source_value = kv_api.get_pb(&source_ident).await?.ok_or_else(|| {
            KVAppError::AppError(
                InvalidTableClone::new(format!(
                    "auto-increment counter for clone source table {} column {} is missing",
                    clone.source_table_id,
                    field.column_id()
                ))
                .into(),
            )
        })?;
        txn.condition
            .push(txn_cond_seq(&source_ident, Eq, source_value.seq));
        txn.if_then.push(txn_put_pb(
            &AutoIncrementStorageIdent::new_generic(
                req.tenant(),
                AutoIncrementKey::new(table_id, field.column_id()),
            ),
            &source_value.data,
        ));
    }
    Ok(())
}

fn validate_create_table_request(req: &CreateTableReq) -> Result<(), KVAppError> {
    let name = &req.name_ident.table_name;
    if !req.as_dropped && req.table_meta.drop_on.is_some() {
        return Err(KVAppError::AppError(AppError::CreateTableWithDropTime(
            CreateTableWithDropTime::new(name),
        )));
    }
    if req.as_dropped && req.table_meta.drop_on.is_none() {
        return Err(KVAppError::AppError(
            AppError::CreateAsDropTableWithoutDropTime(CreateAsDropTableWithoutDropTime::new(name)),
        ));
    }
    let is_mv = is_materialized_view_engine(&req.table_meta.engine);
    if req.clone.is_some()
        && (!req.table_meta.engine.eq_ignore_ascii_case("FUSE")
            || !req.as_dropped
            || req.source_table_option.is_some())
    {
        return Err(KVAppError::AppError(
            InvalidTableClone::new(
                "table clone must create a staged FUSE table without a source option update",
            )
            .into(),
        ));
    }
    if is_mv != req.materialized_view.is_some() || (is_mv && req.as_dropped) {
        return Err(KVAppError::AppError(
            InvalidMaterializedView::new("invalid materialized view create request").into(),
        ));
    }
    Ok(())
}

/// TableApi defines APIs for table lifecycle and metadata management.
///
/// This trait handles:
/// - Table creation, deletion, and restoration
/// - Table metadata queries and listing
/// - Table batch operations and file management
/// - Table retention and garbage collection
#[async_trait::async_trait]
pub trait TableApi
where
    Self: Send + Sync,
    Self: kvapi::KVApi<Error = MetaError>,
{
    #[logcall::logcall]
    #[fastrace::trace]
    async fn create_table(&self, req: CreateTableReq) -> Result<CreateTableReply, KVAppError> {
        // Make an error if table exists.
        fn make_exists_err(req: &CreateTableReq) -> AppError {
            let name = &req.name_ident.table_name;
            let context = format!("create_table: {}", req.name_ident);

            match req.table_meta.engine.as_str() {
                "STREAM" => StreamAlreadyExists::new(name, context).into(),
                "VIEW" => ViewAlreadyExists::new(name, context).into(),
                MATERIALIZED_VIEW_ENGINE => {
                    MaterializedViewAlreadyExists::new(name, context).into()
                }
                _ => TableAlreadyExists::new(name, context).into(),
            }
        }

        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let tenant_dbname_tbname = &req.name_ident;
        let tenant_dbname = req.name_ident.db_name_ident();

        let mut maybe_key_table_id: Option<TableId> = None;

        validate_create_table_request(&req)?;

        // fixed: does not change in every loop.
        let seq_db_id = self
            .get_database_id_or_err(&tenant_dbname, "create_table")
            .await?
            .map_err(|e| KVAppError::AppError(AppError::UnknownDatabase(e)))?;

        // fixed
        let key_dbid = seq_db_id.data;

        // fixed
        let key_dbid_tbname = DBIdTableName {
            db_id: *seq_db_id.data,
            table_name: req.name_ident.table_name.clone(),
        };

        // fixed
        let key_table_id_list = TableIdHistoryIdent {
            database_id: *seq_db_id.data,
            table_name: req.name_ident.table_name.clone(),
        };
        // if req.as_dropped, append new table id to orphan table id list
        let (orphan_table_name, save_key_table_id_list) = if req.as_dropped {
            let now = Utc::now().timestamp_micros();
            let orphan_table_name = format!("{}@{}", ORPHAN_POSTFIX, now);
            (Some(orphan_table_name.clone()), TableIdHistoryIdent {
                database_id: *seq_db_id.data,
                table_name: orphan_table_name,
            })
        } else {
            (None, key_table_id_list.clone())
        };

        // The keys of values to re-fetch for every retry in this txn.
        let keys = vec![
            key_dbid.to_string_key(),
            key_dbid_tbname.to_string_key(),
            key_table_id_list.to_string_key(),
        ];

        // Initialize required key-values
        let mut data = {
            let values = self.mget_kv(&keys).await?;
            keys.iter()
                .zip(values.into_iter())
                .map(|(k, v)| TxnGetResponse::new(k, v.map(pb::SeqV::from)))
                .collect::<Vec<_>>()
        };

        validate_index_columns(&req.table_meta)?;

        // A new table has no materialized view yet.
        let mut table_meta = req.table_meta.clone();
        if records_materialized_view_count(&table_meta) {
            table_meta.set_materialized_view_count(0);
        }

        let mut trials = txn_backoff(None, func_name!());

        loop {
            trials.next().unwrap()?.await;

            // When retrying, data is cleared and re-fetched in one shot.
            if data.is_empty() {
                data = {
                    let values = self.mget_kv(&keys).await?;
                    keys.iter()
                        .zip(values.into_iter())
                        .map(|(k, v)| TxnGetResponse::new(k, v.map(pb::SeqV::from)))
                        .collect::<Vec<_>>()
                };
            }

            let db_meta = {
                let d = data.remove(0);
                let (k, v) = deserialize_struct_get_response::<DatabaseId>(d)?;
                assert_eq!(key_dbid, k);

                v.ok_or_else(|| {
                    AppError::UnknownDatabaseId(UnknownDatabaseId::new(
                        *seq_db_id.data,
                        format!("{}: {}", func_name!(), seq_db_id.data),
                    ))
                })?
            };

            let mut txn = TxnRequest::default();
            let mut mv_changes = MVSourceChanges::default();

            let seq_table_id = {
                let d = data.remove(0);
                let (k, v) = deserialize_struct_get_response::<DBIdTableName>(d)?;
                assert_eq!(key_dbid_tbname, k);

                if let Some(id) = v {
                    // TODO: move if_not_exists to upper caller. It is not duty of SchemaApi.
                    match req.create_option {
                        CreateOption::Create => {
                            let app_err = make_exists_err(&req);
                            return Err(KVAppError::AppError(app_err));
                        }
                        CreateOption::CreateIfNotExists => {
                            return Ok(CreateTableReply {
                                table_id: *id.data,
                                table_id_seq: None,
                                db_id: *seq_db_id.data,
                                new_table: false,
                                prev_table_id: None,
                                orphan_table_name: None,
                            });
                        }
                        CreateOption::CreateOrReplace => {
                            // CREATE OR REPLACE must not replace an existing table with a
                            // different engine.
                            let existing_table_meta = self
                                .get_pb(&TableId::new(*id.data))
                                .await?
                                .ok_or_else(|| {
                                KVAppError::AppError(AppError::UnknownTableId(UnknownTableId::new(
                                    *id.data,
                                    "create or replace failed to find existing table meta",
                                )))
                            })?;
                            TableEngineMismatch::ensure(
                                req.table_name(),
                                &existing_table_meta.engine,
                                &req.table_meta.engine,
                            )
                            .map_err(|e| KVAppError::AppError(e.into()))?;

                            if req.as_dropped {
                                // If the table is being created as a dropped table, we do not
                                // need to combine with drop_table_txn operations, just return
                                // the sequence number associated with the value part of
                                // the key-value pair (key_dbid_tbname, table_id).

                                SeqV::new(id.seq, *id.data)
                            } else {
                                let existing = VersionedTable {
                                    id: TableId::new(*id.data),
                                    meta: existing_table_meta,
                                };
                                let (seq, id) = construct_drop_table_txn_operations(
                                    self,
                                    req.name_ident.table_name.clone(),
                                    &req.name_ident.tenant,
                                    req.catalog_name.clone(),
                                    existing,
                                    *seq_db_id.data,
                                    true,
                                    false,
                                    &mut txn,
                                    &mut mv_changes,
                                )
                                .await?;
                                SeqV::new(seq, id)
                            }
                        }
                    }
                } else {
                    SeqV::new(0, 0)
                }
            };

            let (mut tb_id_list, prev_table_id, tb_id_list_seq) = {
                let d = data.remove(0);
                let (k, v) = deserialize_struct_get_response::<TableIdHistoryIdent>(d)?;
                assert_eq!(key_table_id_list, k);

                let tb_id_list = v.unwrap_or_default();

                // if `as_dropped` is true, append new table id into a temp new table
                // if create table return success, table id will be moved to table id list,
                // else, it will be vacuum when `vacuum drop table`
                if req.as_dropped {
                    (
                        // a new TableIdList
                        TableIdList::new(),
                        // save last table id and check when commit table meta
                        tb_id_list.data.id_list.last().copied(),
                        // seq MUST be 0
                        0,
                    )
                } else {
                    (tb_id_list.data, None, tb_id_list.seq)
                }
            };

            // Table id is unique and does not need to re-generate in every loop.
            let key_table_id = match &maybe_key_table_id {
                None => {
                    let id = fetch_id(self, IdGenerator::table_id()).await?;
                    maybe_key_table_id = Some(TableId { table_id: id });
                    maybe_key_table_id.as_ref().unwrap()
                }
                Some(id) => id,
            };

            let table_id = key_table_id.table_id;

            let key_table_id_to_name = TableIdToName { table_id };

            debug!(
                key_table_id :? =(key_table_id),
                name :? =(tenant_dbname_tbname);
                "new table id"
            );

            {
                // append new table_id into list
                tb_id_list.append(table_id);
                let dbid_tbname_seq = seq_table_id.seq;
                txn.condition.extend(vec![
                    // db has not to change, i.e., no new table is created.
                    // Renaming db is OK and does not affect the seq of db_meta.
                    txn_cond_seq(&key_dbid, Eq, db_meta.seq),
                    // no other table with the same name is inserted.
                    txn_cond_seq(&key_dbid_tbname, Eq, dbid_tbname_seq),
                    // no other table id with the same name is append.
                    txn_cond_seq(&save_key_table_id_list, Eq, tb_id_list_seq),
                ]);

                txn.if_then.extend(vec![
                    // Changing a table in a db has to update the seq of db_meta,
                    // to block the batch-delete-tables when deleting a db.
                    txn_put_pb(&key_dbid, &db_meta.data), /* (db_id) -> db_meta */
                    txn_put_pb(key_table_id, &table_meta), /* (tenant, db_id, tb_id) -> tb_meta */
                    txn_put_pb(&save_key_table_id_list, &tb_id_list), /* _fd_table_id_list/db_id/table_name -> tb_id_list */
                    // This record does not need to assert `table_id_to_name_key == 0`,
                    // Because this is a reverse index for db_id/table_name -> table_id, and it is unique.
                    txn_put_pb(&key_table_id_to_name, &key_dbid_tbname), /* __fd_table_id_to_name/db_id/table_name -> DBIdTableName */
                ]);

                if let Some(ref mv) = req.materialized_view {
                    let def_ident = MVDefinitionIdent::new(req.tenant(), table_id);
                    txn.if_then.push(txn_put_pb(&def_ident, &mv.definition));

                    let source_table_id = req.table_meta.materialized_view_source_table_id()?;
                    txn.if_then.push(txn_put_pb(
                        &SourceTableMVIdent::new_generic(
                            req.tenant(),
                            SourceTableMV::new(source_table_id, table_id),
                        ),
                        &MVSourceBinding::default(),
                    ));
                    mv_changes.add(source_table_id, table_id);
                }

                // Write the source option update and the MV count of each source whose MVs
                // change in one put per source, each guarded by the sequence it is read at.
                let source_metas = put_source_table_metas(
                    self,
                    req.tenant(),
                    req.source_table_option.as_ref(),
                    &mv_changes,
                    &mut txn,
                )
                .await?;

                if let Some(clone) = &req.clone {
                    build_create_table_clone_txn(self, &req, clone, table_id, &mut txn).await?;
                }

                if req.materialized_view.is_some() {
                    let source_table_id = req.table_meta.materialized_view_source_table_id()?;
                    let source_is_dropped = source_metas
                        .get(&source_table_id)
                        .ok_or_else(|| {
                            KVAppError::AppError(
                                InvalidMaterializedView::new(format!(
                                    "source table id {} does not exist",
                                    source_table_id
                                ))
                                .into(),
                            )
                        })?
                        .drop_on
                        .is_some();
                    if source_is_dropped {
                        return Err(KVAppError::AppError(
                            InvalidMaterializedView::new(format!(
                                "source table id {} is dropped",
                                source_table_id
                            ))
                            .into(),
                        ));
                    }
                }

                // Keep counter writes before the staged-table Get below: staged callers read its
                // final transaction response to obtain the new TableMeta sequence. A clone copies
                // its counters from the source in `build_create_table_clone_txn` above.
                if req.clone.is_none() {
                    for table_field in req.table_meta.schema.fields() {
                        let Some(auto_increment_expr) = table_field.auto_increment_expr() else {
                            continue;
                        };
                        let target_key = AutoIncrementKey::new(table_id, table_field.column_id());
                        let target_ident =
                            AutoIncrementStorageIdent::new_generic(req.tenant(), target_key);
                        let storage_value =
                            ValueId::<AutoIncrementStorageValue>::new(auto_increment_expr.start);
                        txn.if_then.push(txn_put_pb(&target_ident, &storage_value));
                    }
                }

                if req.as_dropped {
                    // To create the table in a "dropped" state,
                    // - we intentionally omit the tuple (key_dbid_name, table_id).
                    //   This ensures the table remains invisible, and available to be vacuumed.
                    // - also, the `table_id_seq` of newly create table should be obtained.
                    //   The caller need to know the `table_id_seq` to manipulate the table more efficiently
                    //   This TxnOp::Get is(should be) the last operation in the `if_then` list.
                    txn.if_then.push(txn_get(key_table_id));
                } else {
                    // Otherwise, make newly created table visible by putting the tuple:
                    // (tenant, db_id, tb_name) -> tb_id
                    txn.if_then
                        .push(txn_put_pb(&key_dbid_tbname, &TableId::new(table_id)))
                }

                let (succ, responses) = send_txn(self, txn).await?;

                debug!(
                    name :? =(tenant_dbname_tbname),
                    key_table_id :? =(key_table_id),
                    succ = succ,
                    responses :? =(responses);
                    "create_table"
                );

                // extract the table_id_seq (if any) from the kv txn responses
                let table_id_seq = if req.as_dropped {
                    responses.last().and_then(|r| match &r.response {
                        Some(Response::Get(resp)) => resp.value.as_ref().map(|v| v.seq),
                        _ => None,
                    })
                } else {
                    None
                };

                if succ {
                    return Ok(CreateTableReply {
                        table_id,
                        table_id_seq,
                        db_id: *seq_db_id.data,
                        new_table: dbid_tbname_seq == 0,
                        prev_table_id,
                        orphan_table_name,
                    });
                } else {
                    // re-run txn with re-fetched data
                    data = vec![];
                }
            }
        }
    }

    #[logcall::logcall("debug")]
    #[fastrace::trace]
    async fn drop_table_by_id(&self, req: DropTableByIdReq) -> Result<DropTableReply, KVAppError> {
        let table_id = req.tb_id;
        debug!(req :? =(&table_id); "SchemaApi: {}", func_name!());

        let tenant = &req.tenant;

        let mut trials = txn_backoff(None, func_name!());
        loop {
            trials.next().unwrap()?.await;

            let mut txn = TxnRequest::default();

            let tbid = TableId::new(table_id);
            let table_meta = self.get_pb(&tbid).await?.ok_or_else(|| {
                KVAppError::AppError(AppError::UnknownTableId(UnknownTableId::new(
                    table_id,
                    "drop_table_by_id failed to find valid tb_meta",
                )))
            })?;
            let existing = VersionedTable {
                id: tbid,
                meta: table_meta,
            };
            let mut mv_changes = MVSourceChanges::default();
            let opt = construct_drop_table_txn_operations(
                self,
                req.table_name.clone(),
                &req.tenant,
                None,
                existing,
                req.db_id,
                req.if_exists,
                true,
                &mut txn,
                &mut mv_changes,
            )
            .await?;
            // seq == 0 means that req.if_exists == true and cannot find table meta,
            // in this case just return directly
            if opt.1 == 0 {
                return Ok(DropTableReply {});
            }
            // Dropping an MV rewrites the MV count of its source, if the source still exists.
            put_source_table_metas(self, tenant, None, &mv_changes, &mut txn).await?;

            let (succ, _responses) = send_txn(self, txn).await?;

            debug!(
                tenant :% =(tenant.display()),
                id :? =(&table_id),
                succ = succ;
                "drop_table_by_id"
            );
            if succ {
                return Ok(DropTableReply {});
            }
        }
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn undrop_table(&self, req: UndropTableReq) -> Result<(), KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());
        handle_undrop_table(self, req).await
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn undrop_table_by_id(&self, req: UndropTableByIdReq) -> Result<(), KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());
        handle_undrop_table(self, req).await
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn rename_table(&self, req: RenameTableReq) -> Result<RenameTableReply, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let tenant_dbname_tbname = &req.name_ident;
        let tenant_dbname = tenant_dbname_tbname.db_name_ident();
        let tenant_newdbname_newtbname = TableNameIdent {
            tenant: tenant_dbname_tbname.tenant.clone(),
            db_name: req.new_db_name.clone(),
            table_name: req.new_table_name.clone(),
        };

        let mut trials = txn_backoff(None, func_name!());
        loop {
            trials.next().unwrap()?.await;

            // Get db by name to ensure presence

            let (seq_db_id, db_meta) = get_db_or_err(self, &tenant_dbname, "rename_table").await?;

            // Get table by db_id, table_name to assert presence.

            let dbid_tbname = DBIdTableName {
                db_id: *seq_db_id.data,
                table_name: tenant_dbname_tbname.table_name.clone(),
            };

            let (tb_id_seq, table_id) = self.get_pb_seq_and_value(&dbid_tbname).await?;
            let table_id = table_id.map(|x| x.table_id).unwrap_or(0);
            if req.if_exists {
                if tb_id_seq == 0 {
                    // TODO: table does not exist, can not return table id.
                    return Ok(RenameTableReply { table_id: 0 });
                }
            } else {
                assert_table_exist(
                    tb_id_seq,
                    tenant_dbname_tbname,
                    "rename_table: src (db,table)",
                )?;
            }

            // get table id list from _fd_table_id_list/db_id/table_name
            let dbid_tbname_idlist = TableIdHistoryIdent {
                database_id: *seq_db_id.data,
                table_name: req.name_ident.table_name.clone(),
            };

            let seq_table_history = self.get_pb(&dbid_tbname_idlist).await?;

            let tb_id_list_seq = seq_table_history.seq();
            // may the table is created before add db_id_list,
            // so we just add the id into the list.
            let mut tb_id_list = seq_table_history
                .into_value()
                .unwrap_or_else(|| TableIdList::new_with_ids([table_id]));

            assert_table_id_is_latest(
                table_id,
                &tb_id_list,
                &req.name_ident.table_name,
                "rename_table",
            )?;

            // Get the renaming target db to ensure presence.

            let tenant_new_dbname =
                DatabaseNameIdent::new(tenant_dbname.tenant(), &req.new_db_name);
            let (new_seq_db_id, new_db_meta) =
                get_db_or_err(self, &tenant_new_dbname, "rename_table: new db").await?;

            // Get the renaming target table to ensure absence

            let newdbid_newtbname = DBIdTableName {
                db_id: *new_seq_db_id.data,
                table_name: req.new_table_name.clone(),
            };
            let (new_tb_id_seq, _new_tb_id) = self.get_pb_seq_and_value(&newdbid_newtbname).await?;
            table_has_to_not_exist(new_tb_id_seq, &tenant_newdbname_newtbname, "rename_table")?;

            let new_dbid_tbname_idlist = TableIdHistoryIdent {
                database_id: *new_seq_db_id.data,
                table_name: req.new_table_name.clone(),
            };

            let seq_list = self.get_pb(&new_dbid_tbname_idlist).await?;

            let new_tb_id_list_seq = seq_list.seq();

            let mut new_tb_id_list = if let Some(seq_list) = seq_list {
                seq_list.data
            } else {
                TableIdList::new()
            };

            // get table id name
            let table_id_to_name_key = TableIdToName { table_id };
            let table_id_to_name_seq = self.get_seq(&table_id_to_name_key).await?;

            let db_id_table_name = DBIdTableName {
                db_id: *new_seq_db_id.data,
                table_name: req.new_table_name.clone(),
            };

            {
                // move table id from old table id list to new table id list
                tb_id_list.pop();
                new_tb_id_list.append(table_id);

                let mut txn = TxnRequest::new(
                    vec![
                        // db has not to change, i.e., no new table is created.
                        // Renaming db is OK and does not affect the seq of db_meta.
                        txn_cond_seq(&seq_db_id.data, Eq, db_meta.seq),
                        txn_cond_seq(&new_seq_db_id.data, Eq, new_db_meta.seq),
                        // table_name->table_id does not change.
                        // Updating the table meta is ok.
                        txn_cond_seq(&dbid_tbname, Eq, tb_id_seq),
                        txn_cond_seq(&newdbid_newtbname, Eq, 0),
                        // no other table id with the same name is append.
                        txn_cond_seq(&dbid_tbname_idlist, Eq, tb_id_list_seq),
                        txn_cond_seq(&new_dbid_tbname_idlist, Eq, new_tb_id_list_seq),
                        txn_cond_seq(&table_id_to_name_key, Eq, table_id_to_name_seq),
                    ],
                    vec![
                        txn_del(&dbid_tbname), // (db_id, tb_name) -> tb_id
                        txn_put_pb(&newdbid_newtbname, &TableId::new(table_id)), /* (db_id, new_tb_name) -> tb_id */
                        // Changing a table in a db has to update the seq of db_meta,
                        // to block the batch-delete-tables when deleting a db.
                        txn_put_pb(&seq_db_id.data, &*db_meta), // (db_id) -> db_meta
                        txn_put_pb(&dbid_tbname_idlist, &tb_id_list), /* _fd_table_id_list/db_id/old_table_name -> tb_id_list */
                        txn_put_pb(&new_dbid_tbname_idlist, &new_tb_id_list), /* _fd_table_id_list/db_id/new_table_name -> tb_id_list */
                        txn_put_pb(&table_id_to_name_key, &db_id_table_name), /* __fd_table_id_to_name/db_id/table_name -> DBIdTableName */
                    ],
                );

                if *seq_db_id.data != *new_seq_db_id.data {
                    txn.if_then
                        .push(txn_put_pb(&new_seq_db_id.data, &*new_db_meta)); // (db_id) -> db_meta
                }

                let (succ, _responses) = send_txn(self, txn).await?;

                debug!(
                    name :? =(tenant_dbname_tbname),
                    to :? =(&newdbid_newtbname),
                    table_id :? =(&table_id),
                    succ = succ;
                    "rename_table"
                );

                if succ {
                    return Ok(RenameTableReply { table_id });
                }
            }
        }
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn swap_table(&self, req: SwapTableReq) -> Result<SwapTableReply, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let mut trials = txn_backoff(None, func_name!());
        loop {
            trials.next().unwrap()?.await;

            // Get databases
            let tenant_dbname_left = req.origin_table.db_name_ident();

            let (seq_db_id_left, db_meta_left) =
                get_db_or_err(self, &tenant_dbname_left, "swap_table: tenant_dbname_left").await?;

            let dbid_tbname_left = DBIdTableName {
                db_id: *seq_db_id_left.data,
                table_name: req.origin_table.table_name.clone(),
            };

            let (tb_id_seq_left, table_id_left) =
                self.get_pb_seq_and_value(&dbid_tbname_left).await?;
            let table_id_left = table_id_left.map(|x| x.table_id).unwrap_or(0);
            if req.if_exists && tb_id_seq_left == 0 {
                return Ok(SwapTableReply {});
            }
            assert_table_exist(
                tb_id_seq_left,
                &req.origin_table,
                "swap_table: origin_table",
            )?;

            let dbid_tbname_right = DBIdTableName {
                db_id: *seq_db_id_left.data,
                table_name: req.target_table_name.clone(),
            };

            let (tb_id_seq_right, table_id_right) =
                self.get_pb_seq_and_value(&dbid_tbname_right).await?;
            let table_id_right = table_id_right.map(|x| x.table_id).unwrap_or(0);
            if req.if_exists && tb_id_seq_right == 0 {
                return Ok(SwapTableReply {});
            }
            assert_table_exist(
                tb_id_seq_right,
                &TableNameIdent {
                    tenant: req.origin_table.tenant.clone(),
                    db_name: req.origin_table.db_name.clone(),
                    table_name: req.target_table_name.clone(),
                },
                "swap_table: target_table",
            )?;

            // Get table id lists
            let dbid_tbname_idlist_left = TableIdHistoryIdent {
                database_id: *seq_db_id_left.data,
                table_name: req.origin_table.table_name.clone(),
            };
            let dbid_tbname_idlist_right = TableIdHistoryIdent {
                database_id: *seq_db_id_left.data,
                table_name: req.target_table_name.clone(),
            };

            let seq_table_history_left = self.get_pb(&dbid_tbname_idlist_left).await?;
            let seq_table_history_right = self.get_pb(&dbid_tbname_idlist_right).await?;

            let tb_id_list_seq_left = seq_table_history_left.seq();
            let tb_id_list_seq_right = seq_table_history_right.seq();

            let mut tb_id_list_left = seq_table_history_left
                .into_value()
                .unwrap_or_else(|| TableIdList::new_with_ids([table_id_left]));
            let mut tb_id_list_right = seq_table_history_right
                .into_value()
                .unwrap_or_else(|| TableIdList::new_with_ids([table_id_right]));

            assert_table_id_is_latest(
                table_id_left,
                &tb_id_list_left,
                &req.origin_table.table_name,
                "swap_table",
            )?;
            assert_table_id_is_latest(
                table_id_right,
                &tb_id_list_right,
                &req.target_table_name,
                "swap_table",
            )?;

            // Get table id to name mappings
            let table_id_to_name_key_left = TableIdToName {
                table_id: table_id_left,
            };
            let table_id_to_name_key_right = TableIdToName {
                table_id: table_id_right,
            };
            let table_id_to_name_seq_left = self.get_seq(&table_id_to_name_key_left).await?;
            let table_id_to_name_seq_right = self.get_seq(&table_id_to_name_key_right).await?;

            // Prepare new mappings after swap
            let db_id_table_name_left = DBIdTableName {
                db_id: *seq_db_id_left.data,
                table_name: req.origin_table.table_name.clone(),
            };
            let db_id_table_name_right = DBIdTableName {
                db_id: *seq_db_id_left.data,
                table_name: req.target_table_name.clone(),
            };

            {
                // Update history lists: remove current table IDs
                tb_id_list_left.pop();
                tb_id_list_right.pop();
                // Add swapped table IDs
                tb_id_list_left.append(table_id_right);
                tb_id_list_right.append(table_id_left);

                let txn = TxnRequest::new(
                    vec![
                        // Ensure databases haven't changed
                        txn_cond_seq(&seq_db_id_left.data, Eq, db_meta_left.seq),
                        // Ensure table name->table_id mappings haven't changed
                        txn_cond_seq(&dbid_tbname_left, Eq, tb_id_seq_left),
                        txn_cond_seq(&dbid_tbname_right, Eq, tb_id_seq_right),
                        // Ensure table history lists haven't changed
                        txn_cond_seq(&dbid_tbname_idlist_left, Eq, tb_id_list_seq_left),
                        txn_cond_seq(&dbid_tbname_idlist_right, Eq, tb_id_list_seq_right),
                        // Ensure table_id->name mappings haven't changed
                        txn_cond_seq(&table_id_to_name_key_left, Eq, table_id_to_name_seq_left),
                        txn_cond_seq(&table_id_to_name_key_right, Eq, table_id_to_name_seq_right),
                    ],
                    vec![
                        // Swap table name->table_id mappings
                        txn_put_pb(&dbid_tbname_left, &TableId::new(table_id_right)), /* origin_table_name -> target_table_id */
                        txn_put_pb(&dbid_tbname_right, &TableId::new(table_id_left)), /* target_table_name -> origin_table_id */
                        // Update database metadata sequences
                        txn_put_pb(&seq_db_id_left.data, &*db_meta_left),
                        // Update table history lists
                        txn_put_pb(&dbid_tbname_idlist_left, &tb_id_list_left),
                        txn_put_pb(&dbid_tbname_idlist_right, &tb_id_list_right),
                        // Update table_id->name mappings
                        txn_put_pb(&table_id_to_name_key_left, &db_id_table_name_right), /* origin_table_id -> target_table_name */
                        txn_put_pb(&table_id_to_name_key_right, &db_id_table_name_left), /* target_table_id -> origin_table_name */
                    ],
                );

                let (succ, _responses) = send_txn(self, txn).await?;

                debug!(
                    origin_table :? =(&req.origin_table),
                    target_table_name :? =(&req.target_table_name),
                    table_id_left :? =(&table_id_left),
                    table_id_right :? =(&table_id_right),
                    succ = succ;
                    "swap_table"
                );

                if succ {
                    return Ok(SwapTableReply {});
                }
            }
        }
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn truncate_table(
        &self,
        req: TruncateTableReq,
    ) -> Result<TruncateTableReply, KVAppError> {
        // NOTE: this method read and remove in multiple transactions.
        // It is not atomic, but it is safe because it deletes only the files that matches the seq.

        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let table_id = TableId {
            table_id: req.table_id,
        };

        let chunk_size = req.batch_size.unwrap_or(DEFAULT_MGET_SIZE as u64);

        // 1. Grab a snapshot view of the copied files of a table.
        //
        // If table seq is not changed before and after listing, we can be sure the list of copied
        // files is consistent to this version of the table.

        let mut seq_1 = self.get_seq(&table_id).await?;

        let mut trials = txn_backoff(None, func_name!());
        let copied_files = loop {
            trials.next().unwrap()?.await;

            let copied_file_ident = TableCopiedFileNameIdent {
                table_id: table_id.table_id,
                file: "dummy".to_string(),
            };
            let dir_name = DirName::new(copied_file_ident);
            let copied_files = self.list_pb_vec(ListOptions::unlimited(&dir_name)).await?;

            let seq_2 = self.get_seq(&table_id).await?;

            if seq_1 == seq_2 {
                debug!(
                    "list all copied file of table {}: {} files",
                    table_id.table_id,
                    copied_files.len()
                );
                break copied_files;
            } else {
                seq_1 = seq_2;
            }
        };

        // 2. Remove the copied files only when the seq of a copied file has not changed.
        //
        // - We do not assert the seq of each copied file in each transaction, since we only delete
        //   non-changed ones.

        for chunk in copied_files.chunks(chunk_size as usize) {
            let txn = TxnRequest::new(
                vec![],
                chunk
                    .iter()
                    .map(|(name, seq_file)| {
                        TxnOp::delete_exact(name.to_string_key(), Some(seq_file.seq()))
                    })
                    .collect(),
            );

            let (_succ, _responses) = send_txn(self, txn).await?;
        }

        Ok(TruncateTableReply {})
    }

    // make table meta visible by:
    // 1. move table id from orphan table id list to table id list
    // 2. set table meta.drop_on as None
    #[logcall::logcall]
    #[fastrace::trace]
    async fn commit_table_meta(
        &self,
        req: CommitTableMetaReq,
    ) -> Result<CommitTableMetaReply, KVAppError> {
        let table_id = req.table_id;
        debug!(req :? =(&table_id); "SchemaApi: {}", func_name!());

        let tenant_dbname_tbname = &req.name_ident;

        let txn_sender = IdempotentKVTxnSender::new();

        let mut trials = txn_backoff(None, func_name!());
        loop {
            trials.next().unwrap()?.await;

            // Get db by name to ensure presence

            let (db_meta_seq, db_meta) =
                get_db_by_id_or_err(self, req.db_id, "commit_table_meta").await?;
            let db_id = req.db_id;

            // Get table by tenant,db_id, table_name to assert presence.

            let dbid_tbname = DBIdTableName {
                db_id,
                table_name: tenant_dbname_tbname.table_name.clone(),
            };

            let (dbid_tbname_seq, visible_table_id) =
                self.get_pb_seq_and_value(&dbid_tbname).await?;

            // get table id list from _fd_table_id_list/db_id/table_name

            let orphan_dbid_tbname_idlist = TableIdHistoryIdent {
                database_id: db_id,
                table_name: req.orphan_table_name.clone().unwrap(),
            };
            let dbid_tbname_idlist = TableIdHistoryIdent {
                database_id: db_id,
                table_name: tenant_dbname_tbname.table_name.clone(),
            };

            let keys = vec![
                orphan_dbid_tbname_idlist.to_string_key(),
                dbid_tbname_idlist.to_string_key(),
            ];

            let mut data = {
                let values = self.mget_kv(&keys).await?;
                keys.iter()
                    .zip(values.into_iter())
                    .map(|(k, v)| TxnGetResponse::new(k, v.map(pb::SeqV::from)))
                    .collect::<Vec<_>>()
            };

            let orphan_tb_id_list = {
                let d = data.remove(0);
                let (k, v) = deserialize_struct_get_response::<TableIdHistoryIdent>(d)?;
                assert_eq!(orphan_dbid_tbname_idlist, k);

                v.unwrap_or_default()
            };
            if orphan_tb_id_list.data.id_list.len() != 1 {
                error!("table {:?} orphan list is empty", tenant_dbname_tbname);
                let exist_err = CommitTableMetaError::new(
                    tenant_dbname_tbname.table_name.clone(),
                    "orphan list length != 1".to_string(),
                );
                return Err(KVAppError::AppError(AppError::from(exist_err)));
            }

            let mut tb_id_list = {
                let d = data.remove(0);
                let (k, v) = deserialize_struct_get_response::<TableIdHistoryIdent>(d)?;
                assert_eq!(dbid_tbname_idlist, k);

                v.unwrap_or_default()
            };

            if tb_id_list.data.id_list.last() != req.prev_table_id.as_ref() {
                error!(
                    "table {:?} table id list has been changed",
                    tenant_dbname_tbname
                );
                let exist_err = CommitTableMetaError::new(
                    tenant_dbname_tbname.table_name.clone(),
                    "prev_table_id has been changed".to_string(),
                );
                return Err(KVAppError::AppError(AppError::from(exist_err)));
            }

            let table_id = match orphan_tb_id_list.data.id_list.last() {
                Some(table_id) => *table_id,
                None => {
                    return Err(KVAppError::AppError(AppError::UndropTableHasNoHistory(
                        UndropTableHasNoHistory::new(&tenant_dbname_tbname.table_name),
                    )));
                }
            };
            tb_id_list.data.id_list.push(table_id);

            // get tb_meta of the last table id
            let tbid = TableId { table_id };
            let (tb_meta_seq, tb_meta) = self.get_pb_seq_and_value(&tbid).await?;

            debug!(
                ident :% =(&tbid),
                name :% =(tenant_dbname_tbname);
                "commit_table_meta"
            );

            {
                // reset drop on time
                let mut txn_req = TxnRequest::default();
                let mut tb_meta = tb_meta.ok_or_else(|| {
                    KVAppError::AppError(AppError::UnknownTableId(UnknownTableId::new(
                        table_id,
                        "commit_table_meta",
                    )))
                })?;

                if let Some(visible_table_id) = visible_table_id {
                    let previous = self.get_pb(&visible_table_id).await?.ok_or_else(|| {
                        KVAppError::AppError(AppError::UnknownTableId(UnknownTableId::new(
                            visible_table_id.table_id,
                            "commit_table_meta previous table",
                        )))
                    })?;

                    TableEngineMismatch::ensure(
                        req.name_ident.table_name.as_str(),
                        &previous.engine,
                        &tb_meta.engine,
                    )
                    .map_err(|e| KVAppError::AppError(e.into()))?;

                    txn_req
                        .condition
                        .push(txn_cond_seq(&visible_table_id, Eq, previous.seq));

                    // A concurrent UNDROP can make a table visible during a plain CREATE.
                    // Only clean up the predecessor for CREATE OR REPLACE.
                    //
                    // Keep the predecessor's meta untouched to preserve the table history
                    // semantics established in #20562.
                    if req.catalog_name.is_some() {
                        // `TableEngineMismatch` above rules out replacing a materialized view,
                        // so `mv_changes` stays empty and no source MV count needs rewriting.
                        let mut mv_changes = MVSourceChanges::default();
                        construct_table_reference_cleanup_operations(
                            self,
                            &tenant_dbname_tbname.tenant,
                            req.catalog_name.clone(),
                            db_id,
                            visible_table_id.table_id,
                            &previous.data,
                            &mut txn_req,
                            &mut mv_changes,
                        )
                        .await?;
                    }
                }

                // undrop a table with no drop_on time
                if tb_meta.drop_on.is_none() {
                    return Err(KVAppError::AppError(AppError::UndropTableWithNoDropTime(
                        UndropTableWithNoDropTime::new(&tenant_dbname_tbname.table_name),
                    )));
                }
                tb_meta.drop_on = None;

                txn_req.condition.extend([
                    // db has not to change, i.e., no new table is created.
                    // Renaming db is OK and does not affect the seq of db_meta.
                    txn_cond_seq(&DatabaseId { db_id }, Eq, db_meta_seq),
                    // still this table id
                    txn_cond_seq(&dbid_tbname, Eq, dbid_tbname_seq),
                    // table is not changed
                    txn_cond_seq(&tbid, Eq, tb_meta_seq),
                    txn_cond_seq(&orphan_dbid_tbname_idlist, Eq, orphan_tb_id_list.seq),
                    txn_cond_seq(&dbid_tbname_idlist, Eq, tb_id_list.seq),
                ]);
                txn_req.if_then.extend([
                    // Changing a table in a db has to update the seq of db_meta,
                    // to block the batch-delete-tables when deleting a db.
                    txn_put_pb(&DatabaseId { db_id }, &db_meta), // (db_id) -> db_meta
                    txn_put_pb(&dbid_tbname, &TableId::new(table_id)), /* (tenant, db_id, tb_name) -> tb_id */
                    // txn_put_pb(&dbid_tbname_idlist, &tb_id_list), // _fd_table_id_list/db_id/table_name -> tb_id_list
                    txn_put_pb(&tbid, &tb_meta), // (tenant, db_id, tb_id) -> tb_meta
                    txn_del(&orphan_dbid_tbname_idlist), // del orphan table idlist
                    txn_put_pb(&dbid_tbname_idlist, &tb_id_list.data), /* _fd_table_id_list/db_id/table_name -> tb_id_list */
                ]);

                let txn_response = txn_sender.send_txn(self, txn_req).await?;
                let succ = match txn_response {
                    IdempotentKVTxnResponse::Success(_) => true,
                    IdempotentKVTxnResponse::AlreadyCommitted => {
                        info!(
                            "Transaction ID {} exists, the corresponding commit_table_meta transaction has been executed successfully",
                            txn_sender.get_txn_id()
                        );
                        true
                    }
                    IdempotentKVTxnResponse::Failed(_) => false,
                };

                debug!(
                    name :? =(tenant_dbname_tbname),
                    id :? =(&tbid),
                    succ = succ;
                    "commit_table_meta"
                );

                if succ {
                    return Ok(CommitTableMetaReply {});
                }
            }
        }
    }

    async fn update_multi_table_meta(
        &self,
        tenant: &Tenant,
        req: UpdateMultiTableMetaReq,
    ) -> Result<UpdateMultiTableMetaResult, KVAppError> {
        let kv_txn_sender = IdempotentKVTxnSender::new();
        self.update_multi_table_meta_with_sender(tenant, req, &kv_txn_sender)
            .await
    }

    async fn update_multi_table_meta_with_sender(
        &self,
        tenant: &Tenant,
        req: UpdateMultiTableMetaReq,
        txn_sender: &IdempotentKVTxnSender,
    ) -> Result<UpdateMultiTableMetaResult, KVAppError> {
        let UpdateMultiTableMetaReq {
            secondary_indexes,
            mut update_table_metas,
            copied_files,
            update_stream_metas,
            ..
        } = req;

        let mut tbl_seqs = HashMap::new();
        let mut txn = TxnRequest::default();
        let mut mismatched_tbs = vec![];
        let tid_vec = update_table_metas
            .iter()
            .map(|req| {
                TableId {
                    table_id: req.0.table_id,
                }
                .to_string_key()
            })
            .collect::<Vec<_>>();
        let mut tb_meta_vec: Vec<(u64, Option<TableMeta>)> = mget_pb_values(self, &tid_vec).await?;
        for ((req, _), (tb_meta_seq, table_meta)) in
            update_table_metas.iter().zip(tb_meta_vec.iter_mut())
        {
            let req_seq = req.seq;

            if *tb_meta_seq == 0 || table_meta.is_none() {
                return Err(KVAppError::AppError(AppError::UnknownTableId(
                    UnknownTableId::new(req.table_id, "update_multi_table_meta"),
                )));
            }
            if req_seq.match_seq(tb_meta_seq).is_err() {
                mismatched_tbs.push((
                    req.table_id,
                    *tb_meta_seq,
                    std::mem::take(table_meta).unwrap(),
                ));
            }
        }

        if !mismatched_tbs.is_empty() {
            return Ok(Err(mismatched_tbs));
        }

        let mut new_table_meta_map: BTreeMap<u64, TableMeta> = BTreeMap::new();
        // Capture every LVT condition so the transaction's else branch can atomically report
        // whether an LVT sequence changed while metadata was being published.
        let mut lvt_guards = Vec::new();
        for ((req, _), (tb_meta_seq, old_table_meta)) in
            update_table_metas.iter_mut().zip(tb_meta_vec.iter())
        {
            let tbid = TableId {
                table_id: req.table_id,
            };

            let mut new_table_meta = req.new_table_meta.clone();
            let old_table_meta = old_table_meta.as_ref().ok_or_else(|| {
                KVAppError::AppError(AppError::UnknownTableId(
                    tbid.unknown_error("update_multi_table_meta"),
                ))
            })?;
            // Guarded by the `tb_meta_seq` condition below.
            carry_materialized_view_count(
                self,
                tenant,
                req.table_id,
                old_table_meta,
                &mut new_table_meta,
            )
            .await?;

            tbl_seqs.insert(req.table_id, *tb_meta_seq);
            txn.condition.push(txn_cond_seq(&tbid, Eq, *tb_meta_seq));

            // Add a per-table LVT check if provided.
            if let Some(check) = req.lvt_check.as_ref() {
                let lvt_ident = LeastVisibleTimeIdent::new(tenant, req.table_id);
                let res = self.get_pb(&lvt_ident).await?;
                let (seq, current_lvt) = match res {
                    Some(v) => (v.seq, Some(v.data)),
                    None => (0, None),
                };
                if let Some(current_lvt) = current_lvt.as_ref() {
                    if current_lvt.time > check.time {
                        return Err(KVAppError::AppError(AppError::TableSnapshotExpired(
                            TableSnapshotExpired::new(
                                req.table_id,
                                format!(
                                    "snapshot timestamp {:?} is older than the table's least visible time {:?}",
                                    check.time, current_lvt.time
                                ),
                            ),
                        )));
                    }
                }
                // No other operation may advance this table's LVT before the metadata update
                // commits. Record its sequence so an LVT race can be returned as retryable.
                txn.condition.push(txn_cond_seq(&lvt_ident, Eq, seq));
                if check.touch {
                    txn.if_then.push(txn_put_pb(
                        &lvt_ident,
                        &current_lvt.unwrap_or_else(LeastVisibleTime::unbounded),
                    ));
                }
                lvt_guards.push((req.table_id, lvt_ident, seq));
            }

            txn.if_then.push(txn_put_pb(&tbid, &new_table_meta));
            txn.else_then.push(TxnOp {
                request: Some(Request::Get(TxnGetRequest::new(tbid.to_string_key()))),
            });

            new_table_meta_map.insert(req.table_id, new_table_meta);
        }

        // `remove_table_copied_files` and `upsert_table_copied_file_info`
        // all modify `TableCopiedFileInfo`,
        // so there used to has `TableCopiedFileLockKey` in these two functions
        // to protect TableCopiedFileInfo modification.
        // In issue: https://github.com/datafuselabs/databend/issues/8897,
        // there is chance that if copy files concurrently, `upsert_table_copied_file_info`
        // may return `TxnRetryMaxTimes`.
        // So now, in case that `TableCopiedFileInfo` has expire time, remove `TableCopiedFileLockKey`
        // in each function. In this case there is chance that some `TableCopiedFileInfo` may not be
        // removed in `remove_table_copied_files`, but these data can be purged in case of expire time.

        let insert_if_not_exists_table_ids = copied_files
            .iter()
            .filter(|(_, req)| req.insert_if_not_exists)
            .map(|(table_id, _)| *table_id)
            .collect::<Vec<_>>();

        for (table_id, req) in copied_files {
            let tbid = TableId { table_id };

            let table_meta_seq = tbl_seqs[&tbid.table_id];
            txn.condition.push(txn_cond_eq_seq(&tbid, table_meta_seq));

            for (file_name, file_info) in req.file_info {
                let key = TableCopiedFileNameIdent {
                    table_id: tbid.table_id,
                    file: file_name,
                };

                if req.insert_if_not_exists {
                    txn.condition.push(txn_cond_eq_seq(&key, 0));
                }
                txn.if_then
                    .push(txn_put_pb_with_ttl(&key, &file_info, req.ttl))
            }
        }

        let sid_vec = update_stream_metas
            .iter()
            .map(|req| {
                TableId {
                    table_id: req.stream_id,
                }
                .to_string_key()
            })
            .collect::<Vec<_>>();
        let stream_meta_vec: Vec<(u64, Option<TableMeta>)> = mget_pb_values(self, &sid_vec).await?;
        for (req, (stream_meta_seq, stream_meta)) in update_stream_metas.iter().zip(stream_meta_vec)
        {
            let stream_id = TableId {
                table_id: req.stream_id,
            };

            if stream_meta_seq == 0 || stream_meta.is_none() {
                return Err(KVAppError::AppError(AppError::UnknownStreamId(
                    UnknownStreamId::new(req.stream_id, "update_multi_table_meta"),
                )));
            }

            if req.seq.match_seq(&stream_meta_seq).is_err() {
                return Err(KVAppError::AppError(AppError::from(
                    StreamVersionMismatched::new(
                        req.stream_id,
                        req.seq,
                        stream_meta_seq,
                        "update_multi_table_meta",
                    ),
                )));
            }

            let mut new_stream_meta = stream_meta.unwrap();
            new_stream_meta.options = req.options.clone();
            new_stream_meta.updated_on = Utc::now();

            txn.condition
                .push(txn_cond_seq(&stream_id, Eq, stream_meta_seq));
            txn.if_then.push(txn_put_pb(&stream_id, &new_stream_meta));
        }

        for update in secondary_indexes {
            super::secondary_index::append_publication(self, tenant, update, &mut txn).await?;
        }

        // Keep these after the table metadata gets: failure parsing relies on the first N
        // responses matching `update_table_metas`, followed by one response per LVT guard.
        for (_, lvt_ident, _) in &lvt_guards {
            txn.else_then.push(TxnOp {
                request: Some(Request::Get(TxnGetRequest::new(lvt_ident.to_string_key()))),
            });
        }

        let txn_response = txn_sender.send_txn(self, txn).await?;

        let else_branch_op_responses = match txn_response {
            IdempotentKVTxnResponse::Success(_) => return Ok(Ok(UpdateTableMetaReply {})),
            IdempotentKVTxnResponse::AlreadyCommitted => {
                info!(
                    "Transaction ID {} exists, the corresponding update_multi_table_meta transaction has been executed successfully",
                    txn_sender.get_txn_id()
                );
                return Ok(Ok(UpdateTableMetaReply {}));
            }
            IdempotentKVTxnResponse::Failed(op_responses) => op_responses,
        };

        let table_response_count = update_table_metas.len();
        let mut mismatched_tbs = vec![];
        let mut current_table_metas = HashMap::new();
        for (resp, req) in else_branch_op_responses
            .iter()
            .take(table_response_count)
            .zip(update_table_metas.iter())
        {
            let Some(Response::Get(get_resp)) = &resp.response else {
                unreachable!(
                    "internal error: expect some TxnGetResponseGet, but got {:?}",
                    resp.response
                )
            };
            // Deserialize the table state returned atomically by the failed transaction.
            let (tb_meta_seq, table_meta): (_, TableMeta) = if let Some(seq_v) = &get_resp.value {
                (seq_v.seq, deserialize_struct(&seq_v.data)?)
            } else {
                return Err(KVAppError::AppError(AppError::UnknownTableId(
                    UnknownTableId::new(req.0.table_id, "update_multi_table_meta"),
                )));
            };

            current_table_metas.insert(req.0.table_id, (tb_meta_seq, table_meta.clone()));
            if req.0.seq.match_seq(&tb_meta_seq).is_err() {
                mismatched_tbs.push((req.0.table_id, tb_meta_seq, table_meta));
            }
        }

        // A table-version conflict already forces the caller to rebuild its snapshot. Otherwise,
        // return an LVT sequence race through the same retry path. If the new LVT has passed this
        // commit's timestamp, the retry's normal precheck returns TableSnapshotExpired.
        if mismatched_tbs.is_empty() {
            for (resp, (table_id, _, observed_seq)) in else_branch_op_responses
                .iter()
                .skip(table_response_count)
                .zip(lvt_guards.iter())
            {
                let Some(Response::Get(get_resp)) = &resp.response else {
                    unreachable!(
                        "internal error: expect LVT TxnGetResponseGet, but got {:?}",
                        resp.response
                    )
                };
                let current_seq = get_resp.value.as_ref().map_or(0, |seq_v| seq_v.seq);
                if current_seq == *observed_seq {
                    continue;
                }

                let (table_seq, table_meta) =
                    current_table_metas.get(table_id).ok_or_else(|| {
                        KVAppError::AppError(AppError::UnknownTableId(UnknownTableId::new(
                            *table_id,
                            "update_multi_table_meta LVT retry",
                        )))
                    })?;
                mismatched_tbs.push((*table_id, *table_seq, table_meta.clone()));
            }
        }

        if !mismatched_tbs.is_empty() {
            // The upper layer rebuilds snapshots against the returned current table state.
            return Ok(Err(mismatched_tbs));
        }
        if !insert_if_not_exists_table_ids.is_empty() {
            // If insert_if_not_exists is true and transaction failed, it's likely due to duplicated files.
            Err(KVAppError::AppError(AppError::from(
                DuplicatedUpsertFiles::new(
                    insert_if_not_exists_table_ids,
                    "update_multi_table_meta",
                ),
            )))
        } else {
            // All known table and LVT conditions still match; another transaction condition failed.
            Err(KVAppError::AppError(AppError::from(
                MultiStmtTxnCommitFailed::new("update_multi_table_meta"),
            )))
        }
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn upsert_table_option(
        &self,
        req: UpsertTableOptionReq,
    ) -> Result<UpsertTableOptionReply, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let tbid = TableId {
            table_id: req.table_id,
        };

        self.crud_upsert_with(&tbid, |seq_meta: Option<SeqV<TableMeta>>| {
            let Some(seq_meta) = seq_meta else {
                return Err(AppError::UnknownTableId(UnknownTableId::new(
                    req.table_id,
                    "upsert_table_option",
                )));
            };

            if req.seq.match_seq(&seq_meta).is_err() {
                return Err(AppError::from(TableVersionMismatched::new(
                    req.table_id,
                    req.seq,
                    seq_meta.seq(),
                    "upsert_table_option",
                )));
            }

            let mut table_meta = seq_meta.data;

            for (k, opt_v) in &req.options {
                match opt_v {
                    None => {
                        table_meta.options.remove(k);
                    }
                    Some(v) => {
                        table_meta.options.insert(k.to_string(), v.to_string());
                    }
                }
            }

            Ok(Some(table_meta))
        })
        .await??;

        Ok(UpsertTableOptionReply {})
    }

    /// Get a database and one of its tables by name.
    ///
    /// Resolving the names reads the database name, the database, the table name and the table
    /// one after another: four meta-service round trips. With a `hint` of the ids the names
    /// resolved to before, all four are read in one batch, and each name mapping is checked to
    /// still point to the hinted id whose metadata the batch read. A stale hint only costs the
    /// round trips of the reads it got wrong, so the result is the same as without a hint.
    ///
    /// The table is `None` when the database has no table of that name.
    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table_with_db(
        &self,
        name: &TableNameIdent,
        hint: Option<TableIdHint>,
    ) -> Result<(Arc<DatabaseInfo>, Option<TableNIV>), KVAppError> {
        debug!(name :? =(name), hint :? =(hint); "TableApi: {}", func_name!());

        let db_name = name.db_name_ident();
        let mut keys = vec![db_name.to_string_key()];
        if let Some(hint) = hint {
            keys.push(DatabaseId::new(hint.db_id).to_string_key());
            keys.push(DBIdTableName::new(hint.db_id, &name.table_name).to_string_key());
            keys.push(TableId::new(hint.table_id).to_string_key());
        }
        let mut responses = mget_responses(self, &keys).await?.into_iter();

        let (_, seq_db_id) =
            deserialize_struct_get_response::<DatabaseNameIdent>(responses.next().unwrap())?;
        let seq_db_id = seq_db_id
            .ok_or_else(|| unknown_database_error(&db_name, "get_database"))
            .map_err(KVAppError::AppError)?;
        let db_id = seq_db_id.data;
        let dbid_tbname = DBIdTableName::new(db_id.db_id, &name.table_name);

        // The metadata of the database, its table id, and the metadata of the hinted table.
        let (db_meta, table_id, hinted_table_meta) = match hint {
            Some(hint) if hint.db_id == db_id.db_id => {
                let (_, db_meta) =
                    deserialize_struct_get_response::<DatabaseId>(responses.next().unwrap())?;
                let (_, table_id) =
                    deserialize_struct_get_response::<DBIdTableName>(responses.next().unwrap())?;
                let (_, table_meta) =
                    deserialize_struct_get_response::<TableId>(responses.next().unwrap())?;
                let hinted_table_meta = match &table_id {
                    Some(table_id) if table_id.data.table_id == hint.table_id => table_meta,
                    _ => None,
                };
                (db_meta, table_id, hinted_table_meta)
            }
            _ => {
                let keys = vec![db_id.to_string_key(), dbid_tbname.to_string_key()];
                let mut responses = mget_responses(self, &keys).await?.into_iter();
                let (_, db_meta) =
                    deserialize_struct_get_response::<DatabaseId>(responses.next().unwrap())?;
                let (_, table_id) =
                    deserialize_struct_get_response::<DBIdTableName>(responses.next().unwrap())?;
                (db_meta, table_id, None)
            }
        };

        let db_meta = db_meta
            .ok_or_else(|| unknown_database_error(&db_name, "get_database"))
            .map_err(KVAppError::AppError)?;
        let db_info = Arc::new(DatabaseInfo {
            database_id: db_id,
            name_ident: db_name,
            meta: db_meta,
        });

        let Some(table_id) = table_id else {
            return Ok((db_info, None));
        };
        let table_meta = match hinted_table_meta {
            Some(table_meta) => Some(table_meta),
            None => self.get_pb(&table_id.data).await?,
        };
        let table =
            table_meta.map(|table_meta| TableNIV::new(dbid_tbname, table_id.data, table_meta));
        Ok((db_info, table))
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table(&self, req: GetTableReq) -> Result<Arc<TableInfo>, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let tenant_dbname_tbname = &req.inner;
        let tenant_dbname = tenant_dbname_tbname.db_name_ident();

        // Get db by name to ensure presence

        let res = get_db_or_err(
            self,
            &tenant_dbname,
            format!("get_table: {}", tenant_dbname.display()),
        )
        .await;

        let (seq_db_id, _db_meta) = res?;

        let dbid_tbname = DBIdTableName {
            db_id: *seq_db_id.data,
            table_name: tenant_dbname_tbname.table_name.clone(),
        };

        let table_niv = self.get_table_in_db(&dbid_tbname).await?;

        let Some(table_niv) = table_niv else {
            return Err(AppError::from(UnknownTable::new(
                &tenant_dbname_tbname.table_name,
                format!("get_table: {}", tenant_dbname_tbname),
            ))
            .into());
        };

        let (_name, id, seq_meta) = table_niv.unpack();

        let db_type = DatabaseType::NormalDB;

        let tb_info = TableInfo {
            ident: TableIdent {
                table_id: id.table_id,
                seq: seq_meta.seq,
            },
            desc: format!(
                "'{}'.'{}'",
                tenant_dbname.database_name(),
                tenant_dbname_tbname.table_name
            ),
            name: tenant_dbname_tbname.table_name.clone(),
            meta: seq_meta.data,
            db_type,
            catalog_info: Default::default(),
        };

        return Ok(Arc::new(tb_info));
    }

    /// Get multiple tables by db_id and table names in batch.
    /// Returns TableInfo for tables that exist, in the same order as input.
    #[logcall::logcall]
    #[fastrace::trace]
    async fn mget_tables(
        &self,
        db_id: u64,
        db_name: &str,
        table_names: &[String],
    ) -> Result<Vec<Arc<TableInfo>>, KVAppError> {
        debug!(db_id = db_id, table_names :? = table_names; "TableApi: {}", func_name!());

        // Build DBIdTableName keys for all table names
        let dbid_tbnames: Vec<DBIdTableName> = table_names
            .iter()
            .map(|name| DBIdTableName::new(db_id, name))
            .collect();

        // Batch get table ids
        let table_ids = self.get_pb_values_vec(dbid_tbnames.clone()).await?;

        // Collect valid table ids with their names
        let mut valid_tables: Vec<(String, u64)> = Vec::with_capacity(table_names.len());
        for (dbid_tbname, table_id_opt) in dbid_tbnames.into_iter().zip(table_ids.into_iter()) {
            if let Some(table_id) = table_id_opt {
                valid_tables.push((dbid_tbname.table_name, table_id.data.table_id));
            }
        }

        if valid_tables.is_empty() {
            return Ok(vec![]);
        }

        // Batch get table metas
        let table_id_keys: Vec<TableId> = valid_tables
            .iter()
            .map(|(_, id)| TableId { table_id: *id })
            .collect();
        let seq_metas = self.get_pb_values_vec(table_id_keys).await?;

        // Build TableInfo for valid tables
        let db_type = DatabaseType::NormalDB;
        let mut results = Vec::with_capacity(valid_tables.len());
        for ((table_name, table_id), seq_meta_opt) in
            valid_tables.into_iter().zip(seq_metas.into_iter())
        {
            if let Some(seq_meta) = seq_meta_opt {
                let tb_info = TableInfo {
                    ident: TableIdent {
                        table_id,
                        seq: seq_meta.seq,
                    },
                    desc: format!("'{}'.'{}'", db_name, table_name),
                    name: table_name,
                    meta: seq_meta.data,
                    db_type: db_type.clone(),
                    catalog_info: Default::default(),
                };
                results.push(Arc::new(tb_info));
            }
        }

        Ok(results)
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table_by_id(
        &self,
        table_id: MetaId,
    ) -> Result<Option<SeqV<TableMeta>>, MetaError> {
        debug!(req :? =(&table_id); "SchemaApi: {}", func_name!());

        let id = TableId { table_id };

        let seq_table_meta = self.get_pb(&id).await?;
        Ok(seq_table_meta)
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table_in_db(
        &self,
        name_ident: &DBIdTableName,
    ) -> Result<Option<TableNIV>, MetaError> {
        debug!(req :? =(name_ident); "SchemaApi: {}", func_name!());

        let table_id = {
            // Get table by tenant, db_id, table_name to assert presence.

            let (tb_id_seq, table_id) = self.get_pb_seq_and_value(name_ident).await?;
            if tb_id_seq == 0 {
                return Ok(None);
            }

            table_id.unwrap_or_default()
        };

        let tbid = table_id;

        let seq_meta = self.get_pb(&tbid).await?;

        let Some(seq_meta) = seq_meta else {
            return Ok(None);
        };

        Ok(Some(TableNIV::new(name_ident.clone(), tbid, seq_meta)))
    }

    /// List tables, skipping missing or undecodable table metadata.
    /// KV and stream errors still fail the request; skipped metadata is not modified.
    #[logcall::logcall]
    #[fastrace::trace]
    async fn list_tables(
        &self,
        req: ListTableReq,
    ) -> Result<Vec<(String, TableId, SeqV<TableMeta>)>, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let tables = self.list_table_ids(req).await?;
        self.mget_listed_table_metas(tables).await
    }

    /// The metadata of the `tables` given by name and id, such as those of `list_table_ids`,
    /// read in chunks. A table whose metadata is missing is left out, and so is, with a warning,
    /// one whose metadata cannot be decoded (e.g., written by a newer version), so that one
    /// unreadable table does not fail a listing. KV and stream errors still fail the read.
    #[logcall::logcall]
    #[fastrace::trace]
    async fn mget_listed_table_metas(
        &self,
        tables: Vec<(String, TableId)>,
    ) -> Result<Vec<(String, TableId, SeqV<TableMeta>)>, KVAppError> {
        let mut res = Vec::with_capacity(tables.len());
        let mut tables = tables.into_iter();
        loop {
            let chunk = tables.by_ref().take(Self::CHUNK_SIZE).collect::<Vec<_>>();
            if chunk.is_empty() {
                break;
            }
            let ids = chunk.iter().map(|(_, id)| id.clone());
            let strm = self.get_pb_stream_low(ids).await?;
            let seq_metas = strm.collect::<Vec<_>>().await;
            for (result, (name, id)) in seq_metas.into_iter().zip(chunk) {
                let meta = match result {
                    Ok((_, meta)) => meta,
                    Err(PbApiReadError::PbDecodeError(err)) => {
                        warn!(
                            "list_tables: skip table {} (id: {}): cannot decode table meta: {}",
                            name, id.table_id, err
                        );
                        continue;
                    }
                    Err(err) => return Err(MetaError::from(err).into()),
                };
                let Some(meta) = meta else {
                    continue;
                };
                res.push((name, id, meta));
            }
        }
        Ok(res)
    }

    /// The names and ids of the tables in a database, without reading their metadata.
    #[logcall::logcall]
    #[fastrace::trace]
    async fn list_table_ids(
        &self,
        req: ListTableReq,
    ) -> Result<Vec<(String, TableId)>, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        // Use empty name to scan all tables
        let dir = DirName::new(DBIdTableName::new(req.database_id.db_id, ""));
        let names_and_ids = self.list_pb_vec(ListOptions::unlimited(&dir)).await?;
        Ok(names_and_ids
            .into_iter()
            .map(|(name, id)| (name.table_name, id.data))
            .collect())
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn list_history_tables(
        &self,
        include_non_retainable: bool,
        req: ListTableReq,
    ) -> Result<Vec<TableNIV>, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        // List tables by tenant, db_id.
        let table_id_history_ident = TableIdHistoryIdent {
            database_id: req.database_id.db_id,
            table_name: "dummy".to_string(),
        };

        let dir_name = DirName::new(table_id_history_ident);

        let ident_histories = self.list_pb_vec(ListOptions::unlimited(&dir_name)).await?;

        let mut res = vec![];
        let now = Utc::now();

        for (ident, history) in ident_histories {
            debug!(name :% =(&ident); "get_tables_history");

            let id_metas =
                get_history_table_metas(self, include_non_retainable, &now, history.data).await?;

            let table_nivs = id_metas.into_iter().map(|(table_id, seq_meta)| {
                let name = DBIdTableName::new(ident.database_id, ident.table_name.clone());
                TableNIV::new(name, table_id, seq_meta)
            });

            res.extend(table_nivs);
        }

        return Ok(res);
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn mget_table_names_by_ids(
        &self,
        table_ids: &[MetaId],
        get_dropped_table: bool,
    ) -> Result<Vec<Option<String>>, KVAppError> {
        debug!(req :? =(&table_ids); "SchemaApi: {}", func_name!());

        let id_to_name_idents = table_ids.iter().map(|id| TableIdToName { table_id: *id });

        let seq_names = self.get_pb_values_vec(id_to_name_idents).await?;
        let mut table_names = seq_names
            .into_iter()
            .map(|seq_name| seq_name.map(|s| s.data.table_name))
            .collect::<Vec<_>>();

        let id_idents = table_ids.iter().map(|id| TableId { table_id: *id });
        let seq_metas = self.get_pb_values_vec(id_idents).await?;
        for (i, seq_meta_opt) in seq_metas.iter().enumerate() {
            if let Some(seq_meta) = seq_meta_opt {
                if seq_meta.data.drop_on.is_some() && !get_dropped_table {
                    table_names[i] = None;
                }
            } else {
                table_names[i] = None;
            }
        }

        Ok(table_names)
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table_name_by_id(&self, table_id: MetaId) -> Result<Option<String>, MetaError> {
        debug!(req :? =(&table_id); "SchemaApi: {}", func_name!());

        let table_id_to_name_key = TableIdToName { table_id };

        let seq_table_name = self.get_pb(&table_id_to_name_key).await?;

        debug!(ident :% =(&table_id_to_name_key); "get_table_name_by_id");

        let table_name = seq_table_name.map(|s| s.data.table_name);

        Ok(table_name)
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table_copied_file_info(
        &self,
        req: GetTableCopiedFileReq,
    ) -> Result<GetTableCopiedFileReply, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let table_id = req.table_id;
        let tbid = TableId { table_id };

        let seq_meta = self.get_pb(&tbid).await?;

        let Some(seq_meta) = seq_meta else {
            return Err(KVAppError::AppError(AppError::UnknownTableId(
                UnknownTableId::new(table_id, ""),
            )));
        };

        debug!(
            ident :% =(&tbid),
            table_meta :? =(&seq_meta);
            "get_table_copied_file_info"
        );

        let mut file_infos = BTreeMap::new();

        let mut keys = Vec::with_capacity(req.files.len());

        for file in req.files.iter() {
            let ident = TableCopiedFileNameIdent {
                table_id,
                file: file.clone(),
            };
            keys.push(ident.to_string_key());
        }

        let mut file_names = req.files.into_iter();

        for c in keys.chunks(DEFAULT_MGET_SIZE) {
            let seq_infos = mget_pb_values(self, c).await?;

            for (_seq, file_info) in seq_infos {
                let f_name = file_names.next().unwrap();

                if let Some(f_info) = file_info {
                    file_infos.insert(f_name, f_info);
                }
            }
        }

        Ok(GetTableCopiedFileReply {
            file_info: file_infos,
        })
    }

    async fn list_table_copied_file_info(
        &self,
        table_id: u64,
    ) -> Result<ListTableCopiedFileReply, MetaError> {
        let key = TableCopiedFileNameIdent {
            table_id,
            file: "".to_string(),
        };

        let res = self
            .list_pb_vec(ListOptions::unlimited(&DirName::new(key)))
            .await?;
        let mut file_info = BTreeMap::new();
        for (name_key, seqv) in res {
            file_info.insert(name_key.file, seqv.data);
        }

        Ok(ListTableCopiedFileReply { file_info })
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_retainable_tables(
        &self,
        history_ident: &TableIdHistoryIdent,
    ) -> Result<Vec<(TableId, SeqV<TableMeta>)>, MetaError> {
        let Some(seq_table_id_list) = self.get_pb(history_ident).await? else {
            return Ok(vec![]);
        };

        get_history_table_metas(self, false, &Utc::now(), seq_table_id_list.data).await
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_drop_table_infos(
        &self,
        req: ListDroppedTableReq,
    ) -> Result<ListDroppedTableResp, KVAppError> {
        debug!(req :? =(&req); "SchemaApi: {}", func_name!());

        let the_limit = req.limit.unwrap_or(usize::MAX);

        let drop_time_range = req.drop_time_range;

        if req.database_name.is_none() {
            let db_infos = self
                .get_tenant_history_databases(
                    ListDatabaseReq {
                        tenant: req.tenant.clone(),
                    },
                    true,
                )
                .await?;

            let mut vacuum_tables = vec![];
            let mut vacuum_ids = vec![];

            for db_info in db_infos {
                if vacuum_tables.len() >= the_limit {
                    return Ok(ListDroppedTableResp {
                        vacuum_tables,
                        drop_ids: vacuum_ids,
                    });
                }

                let vacuum_db = drop_time_range.contains(&db_info.meta.drop_on);

                // If to vacuum a db, just vacuum all tables.
                // Otherwise, choose only dropped tables(before retention time).
                let table_drop_time_range = if vacuum_db {
                    None..Some(DateTime::<Utc>::MAX_UTC)
                } else {
                    drop_time_range.clone()
                };

                let capacity = the_limit - vacuum_tables.len();
                let HistoryTablesForGc {
                    tables: table_nivs,
                    has_undecodable_table,
                } = get_history_tables_for_gc(
                    self,
                    table_drop_time_range,
                    db_info.database_id.db_id,
                    capacity,
                    vacuum_db,
                )
                .await?;

                for table_niv in table_nivs.iter() {
                    vacuum_ids.push(DroppedId::from(table_niv.clone()));
                }

                let db_name = db_info.name_ident.database_name().to_string();
                let db_name_ident = db_info.name_ident.clone();

                // A DB can be removed only when all its tables are removed.
                // An undecodable table is skipped and not removed,
                // thus the DB must be kept, otherwise the table can never be found.
                if vacuum_db && has_undecodable_table {
                    warn!(
                        "get_drop_table_infos: keep dropped db {}({}) because it has undecodable tables",
                        db_info.database_id.db_id,
                        db_info.name_ident.display()
                    );
                } else if vacuum_db && capacity > table_nivs.len() {
                    vacuum_ids.push(DroppedId::Db {
                        db_id: db_info.database_id.db_id,
                        db_name,
                    });
                }

                vacuum_tables.extend(std::iter::repeat(db_name_ident).zip(table_nivs));
            }

            return Ok(ListDroppedTableResp {
                vacuum_tables,
                drop_ids: vacuum_ids,
            });
        }

        let database_name = req.database_name.clone().unwrap();
        let tenant_dbname = DatabaseNameIdent::new(&req.tenant, database_name);

        // Get db by name to ensure presence
        let res = get_db_or_err(
            self,
            &tenant_dbname,
            format!("get_table_history: {}", tenant_dbname.display()),
        )
        .await;

        let (seq_db_id, _db_meta) = res?;

        let database_id = seq_db_id.data;
        let table_nivs = get_history_tables_for_gc(
            self,
            drop_time_range.clone(),
            database_id.db_id,
            the_limit,
            false,
        )
        .await?
        .tables;

        let mut drop_ids = vec![];
        let mut vacuum_tables = vec![];

        for niv in table_nivs {
            drop_ids.push(DroppedId::from(niv.clone()));
            vacuum_tables.push((tenant_dbname.clone(), niv));
        }

        Ok(ListDroppedTableResp {
            vacuum_tables,
            drop_ids,
        })
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn mget_table_metas_by_ids(
        &self,
        table_ids: &[u64],
    ) -> Result<Vec<(u64, Option<SeqV<TableMeta>>)>, KVAppError> {
        Ok(self
            .get_pb_vec(table_ids.iter().copied().map(TableId::new))
            .await?
            .into_iter()
            .map(|(ident, meta)| (ident.table_id, meta))
            .collect())
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn mget_table_lvts(
        &self,
        tenant: &Tenant,
        table_ids: &[u64],
    ) -> Result<Vec<(u64, Option<SeqV<LeastVisibleTime>>)>, KVAppError> {
        Ok(self
            .get_pb_vec(
                table_ids
                    .iter()
                    .map(|table_id| LeastVisibleTimeIdent::new(tenant, *table_id)),
            )
            .await?
            .into_iter()
            .map(|(ident, lvt)| (ident.table_id(), lvt))
            .collect())
    }

    #[logcall::logcall]
    #[fastrace::trace]
    async fn set_table_lvt(
        &self,
        name_ident: &LeastVisibleTimeIdent,
        value: &LeastVisibleTime,
    ) -> Result<LeastVisibleTime, KVAppError> {
        debug!(req :? =(&name_ident, &value); "TableApi: {}", func_name!());

        let transition = self
            .crud_upsert_with::<Infallible>(name_ident, |t: Option<SeqV<LeastVisibleTime>>| {
                let curr = t.into_value().unwrap_or_default();
                if curr.time >= value.time {
                    Ok(None)
                } else {
                    Ok(Some(value.clone()))
                }
            })
            .await?;

        return Ok(transition.unwrap().result.into_value().unwrap_or_default());
    }

    /// Atomically advance LVTs for `(table_id, observed_lvt_seq, candidate_lvt)` entries.
    /// `Ok(true)` commits the entire batch; `Ok(false)` means a sequence conflict and no
    /// writes from this batch. Neither outcome allows partial publication.
    /// An error may leave the transaction outcome unknown (e.g. a transport failure after
    /// commit). Callers must not sweep on either false or error, and must re-mark rather than
    /// retry with fresh sequences and an old mark set. Repeated IDs must have the same
    /// observed sequence; their candidates are merged with max before constructing writes.
    async fn set_table_lvts(
        &self,
        tenant: &Tenant,
        updates: &[LvtUpdate],
    ) -> Result<bool, KVAppError> {
        if updates.is_empty() {
            return Ok(true);
        }
        let mut unique_updates = BTreeMap::new();
        for (id, expected_seq, candidate) in updates {
            let (seq, value) = unique_updates
                .entry(*id)
                .or_insert_with(|| (*expected_seq, candidate.clone()));
            if *seq != *expected_seq {
                return Ok(false);
            }
            value.time = value.time.max(candidate.time);
        }
        let current = self
            .get_pb_vec(
                unique_updates
                    .keys()
                    .map(|id| LeastVisibleTimeIdent::new(tenant, *id)),
            )
            .await?;
        let mut txn = TxnRequest::default();
        for (ident, value) in current {
            let table_id = ident.table_id();
            let (expected_seq, candidate) = unique_updates.get(&table_id).ok_or_else(|| {
                KVAppError::AppError(
                    InvalidTableClone::new(format!(
                        "unexpected table {} in batched LVT read",
                        table_id
                    ))
                    .into(),
                )
            })?;
            let (seq, time) = value
                .map(|v| (v.seq, v.data.time))
                .unwrap_or((0, DateTime::<Utc>::MIN_UTC));
            if seq != *expected_seq {
                return Ok(false);
            }
            txn.condition.push(txn_cond_seq(&ident, Eq, *expected_seq));
            // Touch even when the lower bound is unchanged, serializing concurrent GC rounds.
            txn.if_then.push(txn_put_pb(
                &ident,
                &LeastVisibleTime::new(time.max(candidate.time)),
            ));
        }
        let (success, _) = send_txn(self, txn).await?;
        Ok(success)
    }

    /// Read the LVT and its sequence before observing snapshot heads. An absent key has seq 0.
    #[logcall::logcall]
    #[fastrace::trace]
    async fn get_table_lvt(
        &self,
        name_ident: &LeastVisibleTimeIdent,
    ) -> Result<Option<SeqV<LeastVisibleTime>>, KVAppError> {
        debug!(req :? =(&name_ident); "TableApi: {}", func_name!());
        Ok(self.get_pb(name_ident).await?)
    }
}

#[async_trait::async_trait]
impl<KV> TableApi for KV
where
    KV: Send + Sync,
    KV: kvapi::KVApi<Error = MetaError> + ?Sized,
{
}
