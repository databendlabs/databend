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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_meta_client::kvapi::KVApi;
use databend_meta_client::kvapi::KVStream;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::kvapi::ListOptions;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::TxnOpResponse;
use databend_meta_client::types::TxnReply;
use databend_meta_client::types::TxnRequest;
use databend_meta_client::types::protobuf::txn_op::Request;
use futures::stream::BoxStream;

/// Wraps a `KVApi` and forces the next `remaining_conflicts` `transaction()` calls
/// to fail with an `"else"` reply so tests can exercise retry counts and backoff.
pub(crate) struct ConflictTxnKv {
    inner: Arc<dyn KVApi<Error = MetaError>>,
    remaining_conflicts: AtomicUsize,
    txn_calls: AtomicUsize,
}

impl ConflictTxnKv {
    pub(crate) fn new(inner: Arc<dyn KVApi<Error = MetaError>>) -> Self {
        Self {
            inner,
            remaining_conflicts: AtomicUsize::new(0),
            txn_calls: AtomicUsize::new(0),
        }
    }

    pub(crate) fn inject_conflicts(&self, count: usize) {
        self.txn_calls.store(0, Ordering::SeqCst);
        self.remaining_conflicts.store(count, Ordering::SeqCst);
    }

    pub(crate) fn txn_calls(&self) -> usize {
        self.txn_calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl KVApi for ConflictTxnKv {
    type Error = MetaError;

    async fn get_many_kv(
        &self,
        keys: BoxStream<'static, Result<String, MetaError>>,
    ) -> Result<KVStream<MetaError>, MetaError> {
        self.inner.get_many_kv(keys).await
    }

    async fn list_kv(&self, opts: ListOptions<'_, str>) -> Result<KVStream<MetaError>, MetaError> {
        self.inner.list_kv(opts).await
    }

    async fn transaction(&self, txn: TxnRequest) -> Result<TxnReply, MetaError> {
        self.txn_calls.fetch_add(1, Ordering::SeqCst);
        let injected = self
            .remaining_conflicts
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if injected {
            let mut reply = TxnReply::new("else");
            for op in txn.else_then {
                if let Some(Request::Get(get)) = op.request {
                    let val = self.inner.get_kv(&get.key).await?;
                    reply.responses.push(TxnOpResponse::get(get.key, val));
                }
            }
            return Ok(reply);
        }
        self.inner.transaction(txn).await
    }
}
