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

use std::collections::BTreeSet;

use databend_common_meta_app::principal::TempAutoIncrementKey;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReply;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::schema::TempAutoIncrementStorageIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::kvapi;
use databend_meta_client::kvapi::DirName;
use databend_meta_client::kvapi::ListOptions;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::MetaId;
use databend_meta_client::types::TxnRequest;
use fastrace::func_name;
use futures::TryStreamExt;
use log::debug;

use super::auto_increment_api::AutoIncrementApi;
use super::auto_increment_nextval_impl::NextVal;
use super::errors::AutoIncrementError;
use crate::kv_pb_api::KVPbApi;
use crate::meta_txn_error::MetaTxnError;
use crate::txn_del;

const DELETE_CHUNK_SIZE: usize = 256;

#[async_trait::async_trait]
#[tonic::async_trait]
impl<KV: kvapi::KVApi<Error = MetaError> + ?Sized> AutoIncrementApi for KV {
    async fn get_auto_increment_next_value(
        &self,
        req: GetAutoIncrementNextValueReq,
    ) -> Result<Result<GetAutoIncrementNextValueReply, AutoIncrementError>, MetaTxnError> {
        debug!(req :? =(&req); "AutoIncrementApi: {}", func_name!());

        let next_val = NextVal {
            kv_api: self,
            key: req.key.clone(),
            expr: req.expr.clone(),
            temp_prefix: req.temp_prefix.clone(),
        };

        let (start, end) = match next_val.next_val(&req.tenant, req.count).await? {
            Ok(range) => range,
            Err(err) => {
                return Ok(Err(err));
            }
        };

        Ok(Ok(GetAutoIncrementNextValueReply {
            start,
            step: req.expr.step,
            end,
        }))
    }

    async fn remove_temp_auto_increments(
        &self,
        tenant: &Tenant,
        temp_prefix: &str,
        table_id: Option<MetaId>,
    ) -> Result<(), MetaError> {
        debug!(temp_prefix :% =(temp_prefix), table_id :? =(table_id); "AutoIncrementApi: {}", func_name!());

        // Level 1 drops the column id and level 2 also drops the table id.
        let (key, level) = match table_id {
            Some(table_id) => (TempAutoIncrementKey::new(temp_prefix, table_id, 0), 1),
            None => (TempAutoIncrementKey::new(temp_prefix, 0, 0), 2),
        };
        let ident = TempAutoIncrementStorageIdent::new_generic(tenant, key);
        let dir = DirName::new_with_level(ident, level);
        let keys = self
            .list_pb_keys(ListOptions::unlimited(&dir))
            .await?
            .try_collect::<Vec<_>>()
            .await?;

        // A session has at most 10000 temporary tables, keep each transaction small.
        for chunk in keys.chunks(DELETE_CHUNK_SIZE) {
            let ops = chunk.iter().map(txn_del).collect();
            self.transaction(TxnRequest::new(vec![], ops)).await?;
        }
        Ok(())
    }

    async fn list_temp_auto_increment_prefixes(
        &self,
        tenant: &Tenant,
    ) -> Result<BTreeSet<String>, MetaError> {
        debug!("AutoIncrementApi: {}", func_name!());

        let ident =
            TempAutoIncrementStorageIdent::new_generic(tenant, TempAutoIncrementKey::new("", 0, 0));
        let dir = DirName::new_with_level(ident, 3);
        let mut keys = self.list_pb_keys(ListOptions::unlimited(&dir)).await?;

        let mut prefixes = BTreeSet::new();
        while let Some(key) = keys.try_next().await? {
            prefixes.insert(key.name().temp_prefix.clone());
        }
        Ok(prefixes)
    }
}
