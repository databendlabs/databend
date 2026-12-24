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
use std::fmt::Display;

use ConditionResult::Eq;
use chrono::DateTime;
use chrono::Utc;
use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::app_error::DropTableWithDropTime;
use databend_common_meta_app::app_error::UndropTableAlreadyExists;
use databend_common_meta_app::app_error::UndropTableHasNoHistory;
use databend_common_meta_app::app_error::UndropTableRetentionGuard;
use databend_common_meta_app::app_error::UnknownTable;
use databend_common_meta_app::app_error::UnknownTableId;
use databend_common_meta_app::data_mask::DataMaskId;
use databend_common_meta_app::data_mask::DataMaskIdIdent;
use databend_common_meta_app::data_mask::MaskPolicyIdTableId;
use databend_common_meta_app::data_mask::MaskPolicyTableId;
use databend_common_meta_app::data_mask::MaskPolicyTableIdIdent;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::TenantOwnershipObjectIdent;
use databend_common_meta_app::row_access_policy::RowAccessPolicyId;
use databend_common_meta_app::row_access_policy::RowAccessPolicyIdIdent;
use databend_common_meta_app::row_access_policy::RowAccessPolicyTableId;
use databend_common_meta_app::row_access_policy::RowAccessPolicyTableIdIdent;
use databend_common_meta_app::row_access_policy::row_access_policy_table_id_ident::RowAccessPolicyIdTableId;
use databend_common_meta_app::schema::DBIdTableName;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::DatabaseMeta;
use databend_common_meta_app::schema::MVDefinitionIdent;
use databend_common_meta_app::schema::MarkedDeletedIndexMeta;
use databend_common_meta_app::schema::MarkedDeletedIndexType;
use databend_common_meta_app::schema::ObjectTagIdRef;
use databend_common_meta_app::schema::ObjectTagIdRefIdent;
use databend_common_meta_app::schema::SourceTableMV;
use databend_common_meta_app::schema::SourceTableMVIdent;
use databend_common_meta_app::schema::TableId;
use databend_common_meta_app::schema::TableIdHistoryIdent;
use databend_common_meta_app::schema::TableIdList;
use databend_common_meta_app::schema::TableIdToName;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::TagIdObjectRef;
use databend_common_meta_app::schema::TagIdObjectRefIdent;
use databend_common_meta_app::schema::TaggableObject;
use databend_common_meta_app::schema::UndropTableByIdReq;
use databend_common_meta_app::schema::UndropTableReq;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_meta_app::schema::marked_deleted_index_id::MarkedDeletedIndexId;
use databend_common_meta_app::schema::marked_deleted_index_ident::MarkedDeletedIndexIdIdent;
use databend_common_meta_app::schema::marked_deleted_table_index_id::MarkedDeletedTableIndexId;
use databend_common_meta_app::schema::marked_deleted_table_index_ident::MarkedDeletedTableIndexIdIdent;
use databend_common_meta_app::schema::vacuum_watermark_ident::VacuumWatermarkIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::kvapi;
use databend_meta_client::kvapi::DirName;
use databend_meta_client::kvapi::ListOptions;
use databend_meta_client::kvapi::StructKey;
use databend_meta_client::types::ConditionResult;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::SeqV;
use databend_meta_client::types::TxnCondition;
use databend_meta_client::types::TxnOp;
use databend_meta_client::types::TxnRequest;
use fastrace::func_name;
use futures::TryStreamExt;
use log::debug;
use log::error;
use log::warn;

use super::catalog_api::CatalogApi;
use super::data_retention_util::is_drop_time_retainable;
use super::database_api::DatabaseApi;
use super::database_util::get_db_or_err;
use super::dictionary_api::DictionaryApi;
use super::garbage_collection_api::GarbageCollectionApi;
use super::index_api::IndexApi;
use super::lock_api2::LockApi2;
use super::materialized_view_api::MVSourceChanges;
use super::materialized_view_api::MaterializedViewApi;
use super::secondary_index_util::set_index_table_drop_on;
use super::security_api::SecurityApi;
use super::table_api::TableApi;
use crate::error_util::db_id_has_to_exist;
use crate::kv_app_error::KVAppError;
use crate::kv_pb_api::KVPbApi;
use crate::serialize_struct;
use crate::txn_backoff::txn_backoff;
use crate::txn_condition_util::txn_cond_eq_seq;
use crate::txn_condition_util::txn_cond_seq;
use crate::txn_core_util::send_txn;
use crate::txn_del;
use crate::txn_op_builder_util::txn_put_pb_with_ttl;
use crate::txn_put_pb;

impl<KV> SchemaApi for KV
where
    KV: Send + Sync,
    KV: kvapi::KVApi<Error = MetaError> + ?Sized,
    Self: CatalogApi,
    Self: DatabaseApi,
    Self: DictionaryApi,
    Self: GarbageCollectionApi,
    Self: IndexApi,
    Self: LockApi2,
    Self: MaterializedViewApi,
    Self: SecurityApi,
    Self: TableApi,
{
}

/// SchemaApi is implemented upon kvapi::KVApi.
/// Thus every type that impl kvapi::KVApi impls SchemaApi.
// #[tonic::async_trait]
// impl<KV: kvapi::KVApi<Error = MetaError> + ?Sized> SchemaApi for KV {

#[async_trait::async_trait]
pub trait SchemaApi
where
    Self: Send + Sync,
    Self: kvapi::KVApi<Error = MetaError>,
    Self: CatalogApi,
    Self: DatabaseApi,
    Self: DictionaryApi,
    Self: GarbageCollectionApi,
    Self: IndexApi,
    Self: LockApi2,
    Self: MaterializedViewApi,
    Self: SecurityApi,
    Self: TableApi,
{
    // Pure trait composition - all methods moved to respective domain traits
}

pub async fn get_history_table_metas(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    include_non_retainable: bool,
    now: &DateTime<Utc>,
    tb_id_list: TableIdList,
) -> Result<Vec<(TableId, SeqV<TableMeta>)>, MetaError> {
    let mut tb_metas = vec![];

    let table_ids = tb_id_list.id_list.into_iter().map(TableId::new);

    let kvs = kv_api.get_pb_vec(table_ids).await?;

    for (k, table_meta) in kvs {
        let Some(table_meta) = table_meta else {
            error!("get_table_history cannot find {:?} table_meta", k);
            continue;
        };

        if include_non_retainable || is_drop_time_retainable(table_meta.drop_on, *now) {
            tb_metas.push((k, table_meta));
        }
    }

    Ok(tb_metas)
}

pub(crate) struct VersionedTable {
    pub id: TableId,
    pub meta: SeqV<TableMeta>,
}

/// Guard the table's current name and database. A staged replacement or DROP DATABASE
/// can retire a table without changing its own meta sequence.
pub(crate) async fn pin_table_database(
    kv_api: &(impl KVPbApi<Error = MetaError> + ?Sized),
    table_id: u64,
    context: &str,
    txn: &mut TxnRequest,
) -> Result<(DatabaseId, DatabaseMeta), KVAppError> {
    let not_visible = || AppError::UnknownTableId(UnknownTableId::new(table_id, context));
    let name = kv_api
        .get_pb(&TableIdToName { table_id })
        .await?
        .ok_or_else(not_visible)?
        .data;
    let binding = kv_api
        .get_pb(&name)
        .await?
        .filter(|binding| binding.data.table_id == table_id)
        .ok_or_else(not_visible)?;
    let db_id = DatabaseId::new(name.db_id);
    let db = kv_api
        .get_pb(&db_id)
        .await?
        .filter(|db| db.drop_on.is_none())
        .ok_or_else(not_visible)?;
    txn.condition.extend([
        txn_cond_eq_seq(&name, binding.seq),
        txn_cond_eq_seq(&db_id, db.seq),
    ]);
    Ok((db_id, db.data))
}

pub(crate) async fn construct_drop_table_txn_operations(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    table_name: String,
    tenant: &Tenant,
    catalog_name: Option<String>,
    existing: VersionedTable,
    db_id: u64,
    if_exists: bool,
    if_delete: bool,
    txn: &mut TxnRequest,
    mv_changes: &mut MVSourceChanges,
) -> Result<(u64, u64), KVAppError> {
    let VersionedTable { id: tbid, meta } = existing;
    let table_id = tbid.table_id;
    let tb_meta_seq = meta.seq;
    let mut tb_meta = meta.data;

    // Get db name, tenant name and related info for tx.
    let table_id_to_name = TableIdToName { table_id };
    let (_, table_name_opt) = kv_api.get_pb_seq_and_value(&table_id_to_name).await?;

    let dbid_tbname = if let Some(db_id_table_name) = table_name_opt {
        db_id_table_name
    } else {
        let dbid_tbname = DBIdTableName {
            db_id,
            table_name: table_name.clone(),
        };
        warn!(
            "drop_table_by_id cannot find {:?}, use {:?} instead",
            table_id_to_name, dbid_tbname
        );

        dbid_tbname
    };

    let db_id = dbid_tbname.db_id;
    let tbname = dbid_tbname.table_name.clone();
    let (tb_id_seq, _) = kv_api.get_pb_seq_and_value(&dbid_tbname).await?;
    if tb_id_seq == 0 {
        return if if_exists {
            Ok((0, 0))
        } else {
            Err(KVAppError::AppError(AppError::UnknownTable(
                UnknownTable::new(tbname, "drop_table_by_id"),
            )))
        };
    }

    let (db_meta_seq, db_meta) = get_db_by_id_or_err(kv_api, db_id, "drop_table_by_id").await?;

    debug!(
        ident :% =(&tbid),
        tenant :% =(tenant.display());
        "drop table by id"
    );

    // drop a table with drop_on time
    if tb_meta.drop_on.is_some() {
        return if if_exists {
            Ok((0, 0))
        } else {
            Err(KVAppError::AppError(AppError::DropTableWithDropTime(
                DropTableWithDropTime::new(&dbid_tbname.table_name),
            )))
        };
    }

    tb_meta.drop_on = Some(Utc::now());

    construct_table_reference_cleanup_operations(
        kv_api,
        tenant,
        catalog_name,
        db_id,
        table_id,
        &tb_meta,
        txn,
        mv_changes,
    )
    .await?;

    // There must NOT be concurrent txn(b) that list-then-delete tables:
    // Otherwise, (b) may not delete all of the tables, if this txn(a) is operating on some table.
    // We guarantee there is no `(b)` so we do not have to assert db seq.
    txn.condition.extend(vec![
        // assert db_meta seq so that no other txn can delete this db
        txn_cond_seq(&DatabaseId { db_id }, Eq, db_meta_seq),
        // table is not changed
        txn_cond_seq(&tbid, Eq, tb_meta_seq),
    ]);

    txn.if_then.extend(vec![
        // update db_meta seq so that no other txn can delete this db
        txn_put_pb(&DatabaseId { db_id }, &db_meta), // (db_id) -> db_meta
        txn_put_pb(&tbid, &tb_meta),                 // (tenant, db_id, tb_id) -> tb_meta
    ]);
    if if_delete {
        // still this table id
        txn.condition
            .push(txn_cond_seq(&dbid_tbname, Eq, tb_id_seq));
        // (db_id, tb_name) -> tb_id
        txn.if_then.push(txn_del(&dbid_tbname));
    }

    // add TableIdListKey if not exist
    if if_delete {
        // get table id list from _fd_table_id_list/db_id/table_name
        let dbid_tbname_idlist = TableIdHistoryIdent {
            database_id: db_id,
            table_name: dbid_tbname.table_name.clone(),
        };
        let (tb_id_list_seq, _tb_id_list_opt) =
            kv_api.get_pb_seq_and_value(&dbid_tbname_idlist).await?;
        if tb_id_list_seq == 0 {
            let mut tb_id_list = TableIdList::new();
            tb_id_list.append(table_id);

            warn!(
                "drop table:{:?}, table_id:{:?} has no TableIdList",
                dbid_tbname, table_id
            );

            txn.condition
                .push(txn_cond_seq(&dbid_tbname_idlist, Eq, tb_id_list_seq));
            txn.if_then
                .push(txn_put_pb(&dbid_tbname_idlist, &tb_id_list));
        }
    }

    Ok((tb_id_seq, table_id))
}

/// Appends the operations that remove what a table leaving its name keeps outside its meta:
/// policy references, materialized view relationships, ownership and tags.
///
/// The table meta itself is not written: a dropped table also needs `drop_on` and its meta
/// written by the caller, while a table superseded by a staged replace keeps its meta untouched.
/// The caller must guard `tb_meta` with a seq condition on its `TableId`.
pub(crate) async fn construct_table_reference_cleanup_operations(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    tenant: &Tenant,
    catalog_name: Option<String>,
    db_id: u64,
    table_id: u64,
    tb_meta: &TableMeta,
    txn: &mut TxnRequest,
    mv_changes: &mut MVSourceChanges,
) -> Result<(), KVAppError> {
    // GC uses updated_on for the predecessor of a staged replacement.
    let drop_marker = tb_meta.drop_on.unwrap_or(tb_meta.updated_on);
    for index in tb_meta.indexes.values() {
        set_index_table_drop_on(kv_api, Some(db_id), table_id, index, Some(drop_marker), txn)
            .await?;
    }

    // Delete table-policy references when dropping table
    //
    // Concurrency safety:
    // - The caller's `table_meta.seq` condition protects against concurrent modifications
    // - Using `txn_del` (instead of `txn_delete_exact`) is safe here because:
    //   1. Any concurrent unset/modify of policies will change `table_meta.seq`, causing this txn to fail
    //   2. Deleting a non-existent reference is idempotent and won't cause errors (returns success=false)
    //   3. The transaction ensures atomicity - either all references are deleted or none
    //
    // This avoids the overhead of reading each reference's seq while maintaining correctness.
    let policy_ids: HashSet<u64> = tb_meta
        .column_mask_policy_columns_ids
        .values()
        .map(|policy_map| policy_map.policy_id)
        .collect();

    txn.if_then.extend(policy_ids.into_iter().map(|policy_id| {
        txn_del(&MaskPolicyTableIdIdent::new_generic(
            tenant.clone(),
            MaskPolicyIdTableId {
                policy_id,
                table_id,
            },
        ))
    }));

    // Delete row access policy reference
    if let Some(policy_map) = &tb_meta.row_access_policy_columns_ids {
        txn.if_then
            .push(txn_del(&RowAccessPolicyTableIdIdent::new_generic(
                tenant.clone(),
                RowAccessPolicyIdTableId {
                    policy_id: policy_map.policy_id,
                    table_id,
                },
            )));
    }

    if is_materialized_view_engine(&tb_meta.engine) {
        // MVDefinition and the source relationship are immutable and owned by
        // this table ID. The caller's TableId seq condition prevents a concurrent
        // MV lifecycle change; txn_del is idempotent when either key is absent.
        let source_table_id = tb_meta.materialized_view_source_table_id()?;
        let def_ident = MVDefinitionIdent::new(tenant, table_id);
        txn.if_then.push(txn_del(&def_ident));
        txn.if_then.push(txn_del(&SourceTableMVIdent::new_generic(
            tenant,
            SourceTableMV::new(source_table_id, table_id),
        )));
        mv_changes.remove(source_table_id, table_id);
    }

    // Clean up ownership if catalog_name is provided (CREATE OR REPLACE case)
    if let Some(catalog_name) = catalog_name {
        let ownership_object = OwnershipObject::Table {
            catalog_name,
            db_id,
            table_id,
        };
        let ownership_key = TenantOwnershipObjectIdent::new(tenant.clone(), ownership_object);
        txn.if_then.push(txn_del(&ownership_key));
    }

    // Clean up tag references (UNDROP won't restore them; small race window is acceptable,
    // VACUUM handles orphans). See `set_object_tags` in tag_api.rs for concurrency design.
    let taggable_object = TaggableObject::Table { table_id };
    let obj_tag_prefix = ObjectTagIdRefIdent::new_generic(
        tenant.clone(),
        ObjectTagIdRef::new(taggable_object.clone(), 0),
    );
    let obj_tag_dir = DirName::new(obj_tag_prefix);
    let strm = kv_api.list_pb(ListOptions::unlimited(&obj_tag_dir)).await?;
    let tag_entries: Vec<_> = strm.try_collect().await?;
    for entry in tag_entries {
        let tag_id = entry.key.name().tag_id;
        // Delete object -> tag reference
        let obj_ref_key = ObjectTagIdRefIdent::new_generic(
            tenant.clone(),
            ObjectTagIdRef::new(taggable_object.clone(), tag_id),
        );
        // Delete tag -> object reference
        let tag_ref_key = TagIdObjectRefIdent::new_generic(
            tenant.clone(),
            TagIdObjectRef::new(tag_id, taggable_object.clone()),
        );
        txn.if_then.push(txn_del(&obj_ref_key));
        txn.if_then.push(txn_del(&tag_ref_key));
    }

    Ok(())
}

/// Returns (db_meta_seq, db_meta)
pub async fn get_db_by_id_or_err(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    db_id: u64,
    msg: impl Display,
) -> Result<(u64, DatabaseMeta), KVAppError> {
    let id_key = DatabaseId { db_id };

    let (db_meta_seq, db_meta) = kv_api.get_pb_seq_and_value(&id_key).await?;
    db_id_has_to_exist(db_meta_seq, db_id, msg)?;

    Ok((
        db_meta_seq,
        // Safe unwrap(): db_meta_seq > 0 implies db_meta is not None.
        db_meta.unwrap(),
    ))
}

#[tonic::async_trait]
pub(crate) trait UndropTableStrategy {
    fn table_name_ident(&self) -> &TableNameIdent;

    // Determines whether replacing an existing table with the same name is allowed.
    fn force_replace(&self) -> bool;

    async fn refresh_target_db_meta<'a>(
        &'a self,
        kv_api: &'a (impl kvapi::KVApi<Error = MetaError> + ?Sized),
    ) -> Result<(u64, SeqV<DatabaseMeta>), KVAppError>;

    fn extract_and_validate_table_id(
        &self,
        tb_id_list: &mut TableIdList,
    ) -> Result<u64, KVAppError>;
}

#[tonic::async_trait]
impl UndropTableStrategy for UndropTableReq {
    fn table_name_ident(&self) -> &TableNameIdent {
        &self.name_ident
    }
    fn force_replace(&self) -> bool {
        false
    }
    async fn refresh_target_db_meta<'a>(
        &'a self,
        kv_api: &'a (impl kvapi::KVApi<Error = MetaError> + ?Sized),
    ) -> Result<(u64, SeqV<DatabaseMeta>), KVAppError> {
        // for plain un-drop table (by name), database meta is refreshed by name
        let (seq_db_id, db_meta) =
            get_db_or_err(kv_api, &self.name_ident.db_name_ident(), "undrop_table").await?;
        Ok((*seq_db_id.data, db_meta))
    }

    fn extract_and_validate_table_id(
        &self,
        tb_id_list: &mut TableIdList,
    ) -> Result<u64, KVAppError> {
        // for plain un-drop table (by name), the last item of
        // tb_id_list should be used.
        let table_id = match tb_id_list.last() {
            Some(table_id) => *table_id,
            None => {
                return Err(KVAppError::AppError(AppError::UndropTableHasNoHistory(
                    UndropTableHasNoHistory::new(&self.name_ident.table_name),
                )));
            }
        };
        Ok(table_id)
    }
}

#[tonic::async_trait]
impl UndropTableStrategy for UndropTableByIdReq {
    fn table_name_ident(&self) -> &TableNameIdent {
        &self.name_ident
    }

    fn force_replace(&self) -> bool {
        self.force_replace
    }
    async fn refresh_target_db_meta<'a>(
        &'a self,
        kv_api: &'a (impl kvapi::KVApi<Error = MetaError> + ?Sized),
    ) -> Result<(u64, SeqV<DatabaseMeta>), KVAppError> {
        // for un-drop table by id, database meta is refreshed by database id
        let (db_meta_seq, db_meta) =
            get_db_by_id_or_err(kv_api, self.db_id, "undrop_table_by_id").await?;
        Ok((self.db_id, SeqV::new(db_meta_seq, db_meta)))
    }

    fn extract_and_validate_table_id(
        &self,
        tb_id_list: &mut TableIdList,
    ) -> Result<u64, KVAppError> {
        // for un-drop table by id, assumes that the last item of tb_id_list should
        // be the table id which is requested to be un-dropped.
        let target_table_id = self.table_id;
        match tb_id_list.last() {
            Some(table_id) if *table_id == target_table_id => Ok(target_table_id),
            _ => Err(KVAppError::AppError(AppError::UndropTableHasNoHistory(
                UndropTableHasNoHistory::new(&self.name_ident.table_name),
            ))),
        }
    }
}

pub async fn handle_undrop_table(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    req: impl UndropTableStrategy + std::fmt::Debug,
) -> Result<(), KVAppError> {
    let tenant_dbname_tbname = req.table_name_ident();

    let mut trials = txn_backoff(None, func_name!());
    loop {
        trials.next().unwrap()?.await;

        // Get db by name to ensure presence

        let (db_id, seq_db_meta) = req.refresh_target_db_meta(kv_api).await?;

        // Get table by tenant,db_id, table_name to assert presence.

        let dbid_tbname = DBIdTableName {
            db_id,
            table_name: tenant_dbname_tbname.table_name.clone(),
        };

        let (dbid_tbname_seq, table_id) = kv_api.get_pb_seq_and_value(&dbid_tbname).await?;
        if !req.force_replace() {
            // If table id already exists, return error.
            if dbid_tbname_seq > 0 || table_id.is_some() {
                return Err(KVAppError::AppError(AppError::UndropTableAlreadyExists(
                    UndropTableAlreadyExists::new(&tenant_dbname_tbname.table_name),
                )));
            }
        }

        // get table id list from _fd_table_id_list/db_id/table_name
        let dbid_tbname_idlist = TableIdHistoryIdent {
            database_id: db_id,
            table_name: tenant_dbname_tbname.table_name.clone(),
        };

        let Some(seq_list) = kv_api.get_pb(&dbid_tbname_idlist).await? else {
            return Err(KVAppError::AppError(AppError::UndropTableHasNoHistory(
                UndropTableHasNoHistory::new(&tenant_dbname_tbname.table_name),
            )));
        };
        let mut tb_id_list = seq_list.data;

        let table_id = req.extract_and_validate_table_id(&mut tb_id_list)?;

        // get tb_meta of the last table id
        let tbid = TableId { table_id };
        let seq_table_meta = kv_api.get_pb(&tbid).await?;
        let Some(mut seq_table_meta) = seq_table_meta else {
            return Err(
                AppError::from(UnknownTableId::new(tbid.table_id, "when undrop table")).into(),
            );
        };
        // The hidden table of a SECONDARY index lives and dies with its index.
        if seq_table_meta.data.is_secondary_index_table() {
            return Err(KVAppError::AppError(AppError::UndropTableHasNoHistory(
                UndropTableHasNoHistory::new(&tenant_dbname_tbname.table_name),
            )));
        }

        debug!(
            ident :% =(&tbid),
            name :% =(tenant_dbname_tbname);
            "undrop table"
        );

        // Check vacuum retention guard before allowing undrop
        let drop_marker = *seq_table_meta
            .data
            .drop_on
            .as_ref()
            .unwrap_or(&seq_table_meta.data.updated_on);

        // Read vacuum timestamp with seq for concurrent safety
        let vacuum_ident = VacuumWatermarkIdent::new_global(tenant_dbname_tbname.tenant().clone());
        let seq_vacuum_retention = kv_api.get_pb(&vacuum_ident).await?;

        // Early retention guard check for fast failure
        if let Some(ref sr) = seq_vacuum_retention {
            let retention_time = sr.data.time;

            if drop_marker <= retention_time {
                return Err(KVAppError::AppError(AppError::UndropTableRetentionGuard(
                    UndropTableRetentionGuard::new(
                        &tenant_dbname_tbname.table_name,
                        drop_marker,
                        retention_time,
                    ),
                )));
            }
        }

        let tenant = tenant_dbname_tbname.tenant().clone();
        let (policy_restore_ops, policy_restore_conditions) =
            restore_policy_references_on_undrop(kv_api, &tenant, table_id, &seq_table_meta.data)
                .await
                .map_err(KVAppError::from)?;

        {
            // reset drop on time
            seq_table_meta.drop_on = None;

            // Prepare conditions for concurrent safety
            let vacuum_seq = seq_vacuum_retention.as_ref().map(|sr| sr.seq).unwrap_or(0);

            let mut txn = TxnRequest::new(
                [
                    vec![
                        // db has not to change, i.e., no new table is created.
                        // Renaming db is OK and does not affect the seq of db_meta.
                        txn_cond_eq_seq(&DatabaseId { db_id }, seq_db_meta.seq),
                        // still this table id
                        txn_cond_eq_seq(&dbid_tbname, dbid_tbname_seq),
                        // table is not changed
                        txn_cond_eq_seq(&tbid, seq_table_meta.seq),
                        // Concurrent safety: vacuum timestamp seq must not change during undrop
                        // - If vacuum_retention exists: seq must remain the same (no update by vacuum)
                        // - If vacuum_retention is None: seq must remain 0 (no creation by vacuum)
                        txn_cond_eq_seq(&vacuum_ident, vacuum_seq),
                    ],
                    policy_restore_conditions,
                ]
                .concat(),
                [
                    vec![
                        // Changing a table in a db has to update the seq of db_meta,
                        // to block the batch-delete-tables when deleting a db.
                        txn_put_pb_with_ttl(&DatabaseId { db_id }, &seq_db_meta.data, None), // (db_id) -> db_meta
                        txn_put_pb(&dbid_tbname, &TableId::new(table_id)), // (tenant, db_id, tb_name) -> tb_id
                        txn_put_pb_with_ttl(&tbid, &seq_table_meta.data, None), // (tenant, db_id, tb_id) -> tb_meta
                    ],
                    policy_restore_ops,
                ]
                .concat(),
            );

            for index in seq_table_meta.data.indexes.values() {
                set_index_table_drop_on(kv_api, Some(db_id), table_id, index, None, &mut txn)
                    .await?;
            }
            let (succ, _responses) = send_txn(kv_api, txn).await?;

            debug!(
                name :? =(tenant_dbname_tbname),
                id :? =(&tbid),
                succ = succ;
                "undrop_table"
            );

            if succ {
                return Ok(());
            }
        }
    }
}

/// Restore policy references when undropping a table.
///
/// This function handles two cases:
/// 1. Policy exists: Restore the table-policy reference (deleted during drop_table)
/// 2. Policy missing: Keep the binding in table_meta. Reads of the protected columns
///    are then denied until a user with APPLY privilege unsets the binding, instead of
///    the table coming back without the protection it was dropped with.
async fn restore_policy_references_on_undrop(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    tenant: &Tenant,
    table_id: u64,
    table_meta: &TableMeta,
) -> Result<(Vec<TxnOp>, Vec<TxnCondition>), MetaError> {
    let mut ops = Vec::new();
    let mut conditions = Vec::new();

    // Process masking policies
    if !table_meta.column_mask_policy_columns_ids.is_empty() {
        // Collect unique policy IDs (one policy can be applied to multiple columns)
        let policy_ids: HashSet<u64> = table_meta
            .column_mask_policy_columns_ids
            .values()
            .map(|policy_map| policy_map.policy_id)
            .collect();

        for policy_id in policy_ids {
            let policy_ident = DataMaskIdIdent::new_generic(tenant, DataMaskId::new(policy_id));
            let seq_policy = kv_api.get_pb(&policy_ident).await?;

            match seq_policy {
                None => {
                    // Policy missing - keep the binding so reads fail closed.
                    // Note: table-policy reference was already deleted during drop_table
                    warn!(
                        "Undrop table {}: masking policy {} no longer exists, binding kept; reads of the bound columns fail until the policy is unset",
                        table_id, policy_id
                    );
                }
                Some(seq_policy) => {
                    // Policy exists - restore the table-policy reference
                    // (it was deleted during drop_table)
                    let ref_key =
                        MaskPolicyTableIdIdent::new_generic(tenant.clone(), MaskPolicyIdTableId {
                            policy_id,
                            table_id,
                        });
                    // Concurrent safety: ensure policy still exists when txn executes.
                    // Critical: if policy is dropped before txn execution, this prevents
                    // creating a dangling reference to a non-existent policy.
                    conditions.push(txn_cond_eq_seq(&policy_ident, seq_policy.seq));
                    ops.push(txn_put_pb_with_ttl(&ref_key, &MaskPolicyTableId, None));
                }
            }
        }
    }

    // Process row access policy
    if let Some(policy_map) = &table_meta.row_access_policy_columns_ids {
        let policy_id = policy_map.policy_id;
        let policy_ident =
            RowAccessPolicyIdIdent::new_generic(tenant, RowAccessPolicyId::new(policy_id));
        let seq_policy = kv_api.get_pb(&policy_ident).await?;

        match seq_policy {
            None => {
                // Policy missing - keep the binding so reads fail closed.
                // Note: table-policy reference was already deleted during drop_table
                warn!(
                    "Undrop table {}: row access policy {} no longer exists, binding kept; reads fail until all row access policies are dropped from the table",
                    table_id, policy_id
                );
            }
            Some(seq_policy) => {
                // Policy exists - restore the table-policy reference
                // (it was deleted during drop_table)
                let ref_key = RowAccessPolicyTableIdIdent::new_generic(
                    tenant.clone(),
                    RowAccessPolicyIdTableId {
                        policy_id,
                        table_id,
                    },
                );
                // Concurrent safety: ensure policy still exists when txn executes.
                // Critical: if policy is dropped before txn execution, this prevents
                // creating a dangling reference to a non-existent policy.
                conditions.push(txn_cond_eq_seq(&policy_ident, seq_policy.seq));
                ops.push(txn_put_pb_with_ttl(&ref_key, &RowAccessPolicyTableId, None));
            }
        }
    }
    Ok((ops, conditions))
}

/// add __fd_marked_deleted_index/<table_id>/<index_id> -> marked_deleted_index_meta
pub fn mark_index_as_deleted(
    tenant: &Tenant,
    table_id: u64,
    index_id: u64,
) -> Result<(String, Vec<u8>), MetaError> {
    let marked_deleted_index_id_ident = MarkedDeletedIndexIdIdent::new_generic(
        tenant,
        MarkedDeletedIndexId::new(table_id, index_id),
    );
    let marked_deleted_index_meta = MarkedDeletedIndexMeta {
        dropped_on: Utc::now(),
        index_type: MarkedDeletedIndexType::AGGREGATING,
    };

    Ok((
        marked_deleted_index_id_ident.to_string_key(),
        serialize_struct(&marked_deleted_index_meta),
    ))
}

/// DROP INDEX and replacement use the same cleanup for the previous definition.
/// A secondary index is collected by VACUUM DROP with its hidden table.
pub(crate) async fn append_drop_table_index(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    tenant: &Tenant,
    table_id: u64,
    index: &TableIndex,
    txn: &mut TxnRequest,
) -> Result<(), KVAppError> {
    let index_type = match index.index_type {
        TableIndexType::Inverted => MarkedDeletedIndexType::INVERTED,
        TableIndexType::Ngram => MarkedDeletedIndexType::NGRAM,
        TableIndexType::Vector => MarkedDeletedIndexType::VECTOR,
        TableIndexType::Spatial => MarkedDeletedIndexType::SPATIAL,
        TableIndexType::Bloom => MarkedDeletedIndexType::BLOOM,
        TableIndexType::Secondary => {
            return set_index_table_drop_on(kv_api, None, table_id, index, Some(Utc::now()), txn)
                .await;
        }
    };
    let key = MarkedDeletedTableIndexIdIdent::new_generic(
        tenant,
        MarkedDeletedTableIndexId::new(table_id, index.name.clone(), index.version.clone()),
    );
    txn.if_then.push(txn_put_pb(&key, &MarkedDeletedIndexMeta {
        dropped_on: Utc::now(),
        index_type,
    }));
    Ok(())
}
