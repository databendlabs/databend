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

//! Transaction operations for the hidden table of a SECONDARY index.
//!
//! `CREATE INDEX` and `DROP INDEX` change the index definition on the base table and the
//! hidden table in one transaction, see [`databend_common_meta_app::schema::secondary_index`].

use chrono::DateTime;
use chrono::Utc;
use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::schema::DBIdTableName;
use databend_common_meta_app::schema::OPT_KEY_INDEX_TABLE_ID;
use databend_common_meta_app::schema::OPT_KEY_SECONDARY_INDEX_OF;
use databend_common_meta_app::schema::TableId;
use databend_common_meta_app::schema::TableIdHistoryIdent;
use databend_common_meta_app::schema::TableIdList;
use databend_common_meta_app::schema::TableIdToName;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::index_name_ident::IndexName;
use databend_common_meta_app::schema::secondary_index_table_name;
use databend_common_meta_app::tenant_key::errors::UnknownError;
use databend_meta_client::kvapi;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::TxnRequest;

use super::schema_api::VersionedTable;
use super::schema_api::pin_table_database;
use crate::kv_app_error::KVAppError;
use crate::kv_pb_api::KVPbApi;
use crate::txn_condition_util::txn_cond_eq_seq;
use crate::txn_del;
use crate::txn_put_pb;

fn index_table_error(index_name: &str, context: String) -> KVAppError {
    KVAppError::AppError(AppError::UnknownIndex(UnknownError::<IndexName>::new(
        index_name.to_string(),
        context,
    )))
}

/// Index DDL changes the set of tables in the database, just like CREATE/DROP TABLE.
async fn index_database(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    table_id: u64,
    txn: &mut TxnRequest,
) -> Result<u64, KVAppError> {
    let (db_id, db_meta) = pin_table_database(
        kv_api,
        table_id,
        "secondary index: base table is no longer visible",
        txn,
    )
    .await?;
    txn.if_then.push(txn_put_pb(&db_id, &db_meta));
    Ok(*db_id)
}

/// Appends to `txn` the creation of the hidden table `index_table_id` of `index`, a new
/// SECONDARY index of the table `table_id`, from `template`, and binds the two: the hidden
/// table records `table_id`, and `index` records `index_table_id`.
///
/// The table is created as `CREATE TABLE` does, under an internal name in the database of
/// the base table, with no ownership: it is reached only through the index.
pub(crate) async fn append_create_index_table(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    table_id: u64,
    index: &mut TableIndex,
    template: &TableMeta,
    index_table_id: u64,
    txn: &mut TxnRequest,
) -> Result<(), KVAppError> {
    let db_id = index_database(kv_api, table_id, txn).await?;

    let table_name = secondary_index_table_name(table_id, &index.version);
    let name_key = DBIdTableName::new(db_id, &table_name);
    let id_list_key = TableIdHistoryIdent {
        database_id: db_id,
        table_name,
    };
    let id_key = TableId::new(index_table_id);

    let mut table_meta = template.clone();
    table_meta
        .options
        .insert(OPT_KEY_SECONDARY_INDEX_OF.to_string(), table_id.to_string());
    let id_list = TableIdList::new_with_ids([index_table_id]);

    txn.condition.extend([
        txn_cond_eq_seq(&name_key, 0),
        txn_cond_eq_seq(&id_list_key, 0),
    ]);
    txn.if_then.extend([
        txn_put_pb(&id_key, &table_meta),
        txn_put_pb(&name_key, &id_key),
        txn_put_pb(
            &TableIdToName {
                table_id: index_table_id,
            },
            &name_key,
        ),
        txn_put_pb(&id_list_key, &id_list),
    ]);

    index.options.insert(
        OPT_KEY_INDEX_TABLE_ID.to_string(),
        index_table_id.to_string(),
    );
    Ok(())
}

/// Older secondary index definitions have no bound table.
pub(crate) async fn bound_index_table(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    table_id: u64,
    index: &TableIndex,
) -> Result<Option<VersionedTable>, KVAppError> {
    if index.index_type != TableIndexType::Secondary
        || !index.options.contains_key(OPT_KEY_INDEX_TABLE_ID)
    {
        return Ok(None);
    }
    let index_table_id = index
        .index_table_id()
        .map_err(|e| index_table_error(&index.name, e))?;
    let id = TableId::new(index_table_id);
    let Some(meta) = kv_api.get_pb(&id).await? else {
        return Ok(None);
    };
    if !meta.data.is_secondary_index_table_of(table_id) {
        return Err(index_table_error(
            &index.name,
            format!("index table {index_table_id} does not belong to table {table_id}"),
        ));
    }
    Ok(Some(VersionedTable { id, meta }))
}

/// Keep the hidden table's history for VACUUM DROP and UNDROP of the base table.
/// Base table DDL already guards the database. Standalone index DDL must do so here.
pub(crate) async fn set_index_table_drop_on(
    kv_api: &(impl kvapi::KVApi<Error = MetaError> + ?Sized),
    db_id: Option<u64>,
    table_id: u64,
    index: &TableIndex,
    drop_on: Option<DateTime<Utc>>,
    txn: &mut TxnRequest,
) -> Result<(), KVAppError> {
    let Some(VersionedTable { id, mut meta }) = bound_index_table(kv_api, table_id, index).await?
    else {
        return Ok(());
    };
    if meta.drop_on.is_some() == drop_on.is_some() {
        return Ok(());
    }
    let db_id = match db_id {
        Some(id) => id,
        None => index_database(kv_api, table_id, txn).await?,
    };
    let name = DBIdTableName::new(db_id, secondary_index_table_name(table_id, &index.version));
    let (seq, binding) = kv_api.get_pb_seq_and_value(&name).await?;
    let name_op = match (drop_on, binding) {
        (Some(_), Some(current)) if current == id => txn_del(&name),
        (None, None) => txn_put_pb(&name, &id),
        _ => {
            return Err(index_table_error(
                &index.name,
                format!("unexpected binding for {name}"),
            ));
        }
    };
    meta.data.drop_on = drop_on;
    txn.condition
        .extend([txn_cond_eq_seq(&id, meta.seq), txn_cond_eq_seq(&name, seq)]);
    txn.if_then.extend([txn_put_pb(&id, &meta.data), name_op]);
    Ok(())
}
