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

use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::app_error::MultiStmtTxnCommitFailed;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::TableIdToName;
use databend_common_meta_app::schema::secondary_index::HISTORY_RETENTION;
use databend_common_meta_app::schema::secondary_index::HeadIdent;
use databend_common_meta_app::schema::secondary_index::HistoryIdent;
use databend_common_meta_app::schema::secondary_index::RetiredIndex;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexUpdate;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::TxnRequest;

use crate::kv_app_error::KVAppError;
use crate::kv_pb_api::KVPbApi;
use crate::txn_condition_util::txn_cond_eq_seq;
use crate::txn_put_pb;

/// The definition and its head are created and dropped atomically. A
/// positive sequence therefore guards the index version without coupling
/// publications to the base table's DML sequence.
pub(super) async fn append_publication(
    kv: &(impl KVPbApi<Error = MetaError> + ?Sized),
    tenant: &Tenant,
    update: SecondaryIndexUpdate,
    txn: &mut TxnRequest,
) -> Result<(), KVAppError> {
    let SecondaryIndexUpdate {
        id,
        mut seq,
        mut previous,
        snapshot,
        first_write_ms,
    } = update;
    let table_id = id.table_id;
    let conflict = || {
        AppError::from(MultiStmtTxnCommitFailed::new(format!(
            "secondary index of table {table_id} no longer writable"
        )))
    };
    if seq == 0 || first_write_ms < previous.gc_before_ms {
        return Err(conflict().into());
    }

    // DROP DATABASE and staged replacement can leave the TableMeta intact.
    let name = kv
        .get_pb(&TableIdToName { table_id })
        .await?
        .ok_or_else(conflict)?
        .data;
    let binding = kv
        .get_pb(&name)
        .await?
        .filter(|b| b.data.table_id == table_id)
        .ok_or_else(conflict)?;
    let db = DatabaseId { db_id: name.db_id };
    let db_meta = kv
        .get_pb(&db)
        .await?
        .filter(|v| v.data.drop_on.is_none())
        .ok_or_else(conflict)?;
    let key = HeadIdent::new_generic(tenant, id.clone());
    // A VACUUM may have advanced only the fence. Keep the new fence and
    // condition on its sequence if every new object is still publishable.
    if let Some(head) = kv.get_pb(&key).await?
        && head.seq != seq
        && head.data.snapshot == previous.snapshot
        && head.data.key_type == previous.key_type
        && head.data.gc_before_ms > previous.gc_before_ms
        && first_write_ms >= head.data.gc_before_ms
    {
        seq = head.seq;
        previous = head.data;
    }
    txn.condition.extend([
        txn_cond_eq_seq(&name, binding.seq),
        txn_cond_eq_seq(&db, db_meta.seq),
        txn_cond_eq_seq(&key, seq),
    ]);
    if previous.snapshot.is_some() {
        let retired = HistoryIdent::new_generic(tenant, RetiredIndex {
            table_id,
            version: id.version,
            seq,
        });
        txn.if_then
            .push(txn_put_pb(&retired, &previous).with_ttl(Some(HISTORY_RETENTION)));
    }
    previous.snapshot = Some(snapshot);
    txn.if_then.push(txn_put_pb(&key, &previous));
    Ok(())
}
