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

//! Cascade operations through the client against a real `MetaStore`, with
//! `cascade_key` turned on after the meta service has started.

use std::time::Duration;

use databend_common_meta_store::MetaStore;
use databend_meta::raft_config::StateMachineFeature;
use databend_meta_client::DEFAULT_GRPC_MESSAGE_SIZE;
use databend_meta_client::MetaGrpcClient;
use databend_meta_client::kvapi::KVApi;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::types::MatchSeq;
use databend_meta_client::types::MetaClientError;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::SeqV;
use databend_meta_client::types::UpsertKV;
use databend_meta_client::types::With;
use databend_meta_client::types::protobuf as pb;
use databend_meta_runtime::DatabendRuntime;
use databend_meta_test_harness::MetaSrvTestContext;
use databend_meta_test_harness::TokioRuntime;
use databend_meta_test_harness::start_metasrv;

async fn start_store() -> anyhow::Result<(MetaSrvTestContext<TokioRuntime>, MetaStore)> {
    let (server, addr) = start_metasrv::<TokioRuntime>().await?;
    let client = MetaGrpcClient::<DatabendRuntime>::try_create(
        vec![addr],
        "root",
        "xxx",
        None,
        Some(Duration::from_secs(10)),
        None,
        DEFAULT_GRPC_MESSAGE_SIZE,
    )?;
    Ok((server, MetaStore::R(client)))
}

async fn enable_cascade_key(server: &MetaSrvTestContext<TokioRuntime>) -> anyhow::Result<()> {
    server
        .grpc_srv
        .as_ref()
        .expect("the test server has started")
        .get_meta_node()
        .await
        .set_feature(StateMachineFeature::CascadeKey, true)
        .await?;
    Ok(())
}

fn txn_of(ops: impl IntoIterator<Item = pb::TxnOp>) -> pb::TxnRequest {
    pb::TxnRequest::new(vec![], ops.into_iter().collect())
}

fn b(x: &str) -> Vec<u8> {
    x.as_bytes().to_vec()
}

fn put_meta(r: &pb::TxnOpResponse) -> &pb::KvMeta {
    let Some(pb::txn_op_response::Response::Put(p)) = &r.response else {
        panic!("expected a put response: {r:?}");
    };
    p.current
        .as_ref()
        .and_then(|v| v.meta.as_ref())
        .expect("the put record has a KVMeta")
}

fn put_key(r: &pb::TxnOpResponse) -> String {
    let Some(pb::txn_op_response::Response::Put(p)) = &r.response else {
        panic!("expected a put response: {r:?}");
    };
    p.key.clone()
}

fn cascade_id(v: Option<SeqV>) -> Option<u64> {
    v.and_then(|v| v.meta).and_then(|m| m.cascade_id)
}

fn owner_cascade_id(v: Option<SeqV>) -> Option<u64> {
    v.and_then(|v| v.meta).and_then(|m| m.owner_cascade_id)
}

/// EnableCascade, binding, rebinding and PutSequential; renewing an owner
/// with an upsert that has a TTL and `MatchSeq::GE(0)` keeps its bindings;
/// deleting an owner deletes the keys bound to it.
#[tokio::test]
async fn test_cascade_binds_rebinds_and_deletes() -> anyhow::Result<()> {
    let (server, store) = start_store().await?;
    let refused = store
        .transaction(txn_of([pb::TxnOp::enable_cascade("o")]))
        .await
        .expect_err("cascade is disabled until the feature is enabled");
    assert!(matches!(
        refused,
        MetaError::ClientError(MetaClientError::FailedPrecondition(_))
    ));
    enable_cascade_key(&server).await?;

    // Two owners, and two keys bound to the first one.
    let reply = store
        .transaction(txn_of([
            pb::TxnOp::put("o", b("ov")),
            pb::TxnOp::enable_cascade("o"),
            pb::TxnOp::put("o2", b("ov2")),
            pb::TxnOp::enable_cascade("o2"),
            pb::TxnOp::put_cascade_key("t0", b("v0"), "o"),
            pb::TxnOp::put_cascade_key("t1", b("v1"), "o"),
        ]))
        .await?;

    let id = put_meta(&reply.responses[1])
        .cascade_id
        .expect("o has a cascade id");
    let id2 = put_meta(&reply.responses[3])
        .cascade_id
        .expect("o2 has a cascade id");
    assert_ne!(id, id2);
    assert_eq!(put_meta(&reply.responses[4]).owner_cascade_id, Some(id));
    assert_eq!(put_meta(&reply.responses[5]).owner_cascade_id, Some(id));

    // The client reads both ids from the records.
    assert_eq!(cascade_id(store.get_kv("o").await?), Some(id));
    assert_eq!(owner_cascade_id(store.get_kv("t0").await?), Some(id));

    // Rebind t1 to o2; t0 stays with o.
    store
        .transaction(txn_of([pb::TxnOp::put_cascade_key("t1", b("v1b"), "o2")]))
        .await?;
    assert_eq!(owner_cascade_id(store.get_kv("t1").await?), Some(id2));
    assert_eq!(owner_cascade_id(store.get_kv("t0").await?), Some(id));

    // PutSequential with an owner generates a key bound to it.
    let reply = store
        .transaction(txn_of([
            pb::TxnOp::put_sequential("q/", "q_seq", b("g")).with_owner("o")
        ]))
        .await?;
    let generated = put_key(&reply.responses[0]);
    assert!(generated.starts_with("q/"), "{generated}");
    assert_eq!(owner_cascade_id(store.get_kv(&generated).await?), Some(id));

    // Renew the owner the way ClientSessionMgr::upsert_client_session_id()
    // does: an Upsert with a TTL and MatchSeq::GE(0).
    let ttl = Duration::from_secs(60);
    let renewal = store
        .upsert_kv(
            UpsertKV::update("o", b"ov-renewed")
                .with(MatchSeq::GE(0))
                .with_ttl(ttl),
        )
        .await?;
    let prev = renewal.prev.expect("the owner existed before renewal");
    let renewed = renewal.result.expect("renewal writes the owner");
    assert!(renewed.seq > prev.seq);
    assert_eq!(renewed.data, b"ov-renewed");
    let meta = renewed.meta.expect("the owner has metadata");
    assert!(meta.expire_at.is_some());
    assert_eq!(meta.cascade_id, Some(id));
    assert_eq!(owner_cascade_id(store.get_kv("t0").await?), Some(id));
    assert_eq!(owner_cascade_id(store.get_kv(&generated).await?), Some(id));

    // Deleting the owner deletes the keys bound to it, and only those.
    store.transaction(txn_of([pb::TxnOp::delete("o")])).await?;
    assert!(store.get_kv("o").await?.is_none());
    assert!(store.get_kv("t0").await?.is_none());
    assert!(store.get_kv(&generated).await?.is_none());
    assert_eq!(owner_cascade_id(store.get_kv("t1").await?), Some(id2));
    assert!(store.get_kv("o2").await?.is_some());

    Ok(())
}

/// An owner that expires takes its targets and the key PutSequential
/// generated with it, at the first write applied after its expiry. The
/// PutSequential counter stays.
#[tokio::test]
async fn test_cascade_owner_ttl_cleanup() -> anyhow::Result<()> {
    let (server, store) = start_store().await?;
    enable_cascade_key(&server).await?;

    let ttl = Some(Duration::from_secs(2));
    let reply = store
        .transaction(txn_of([
            pb::TxnOp::put_with_ttl("e", b("ev"), ttl),
            pb::TxnOp::enable_cascade("e"),
            pb::TxnOp::put_cascade_key("et", b("tv"), "e"),
            pb::TxnOp::put_sequential("q/", "q_seq", b("g")).with_owner("e"),
        ]))
        .await?;

    let id = put_meta(&reply.responses[1])
        .cascade_id
        .expect("e has a cascade id");
    let generated = put_key(&reply.responses[3]);
    assert_eq!(owner_cascade_id(store.get_kv("et").await?), Some(id));
    assert_eq!(owner_cascade_id(store.get_kv(&generated).await?), Some(id));

    tokio::time::sleep(Duration::from_secs(3)).await;

    // With no later write, the expired owner reads as absent.
    assert!(store.get_kv("e").await?.is_none());

    // The next write cleans the owner and every key bound to it.
    store.upsert_kv(UpsertKV::update("other", &b("v"))).await?;
    assert!(store.get_kv("e").await?.is_none());
    assert!(store.get_kv("et").await?.is_none());
    assert!(store.get_kv(&generated).await?.is_none());
    assert!(store.get_kv("q_seq").await?.is_some());
    assert!(store.get_kv("other").await?.is_some());

    Ok(())
}
