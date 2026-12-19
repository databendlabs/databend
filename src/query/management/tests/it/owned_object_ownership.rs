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

//! CREATE writes ownership in the same Meta transaction as the object's
//! metadata, and DROP PROCEDURE removes it in the same transaction. SQL tests
//! can neither leave a stale ownership behind nor see one (SHOW GRANTS hides
//! ownership of missing objects), so the keys are seeded and checked here.

use databend_common_management::ProcedureMgr;
use databend_common_management::udf::UdfMgr;
use databend_common_meta_api::kv_pb_api::KVPbApi;
use databend_common_meta_api::kv_pb_api::UpsertPB;
use databend_common_meta_app::principal::CreateProcedureReq;
use databend_common_meta_app::principal::GetProcedureReq;
use databend_common_meta_app::principal::OwnershipInfo;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::ProcedureIdentity;
use databend_common_meta_app::principal::ProcedureMeta;
use databend_common_meta_app::principal::ProcedureNameIdent;
use databend_common_meta_app::principal::TenantOwnershipObjectIdent;
use databend_common_meta_app::principal::UdfIdent;
use databend_common_meta_app::principal::UserDefinedFunction;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_store::MetaStore;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::kvapi::StructKey;
use databend_meta_runtime::DatabendRuntime;

const NAME: &str = "stale_owned_object";

/// CREATE over a stale ownership left by a dropped object replaces it with the
/// creator, or removes it without a current role.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_create_replaces_stale_owner() -> anyhow::Result<()> {
    for role in [Some("new_owner"), None] {
        let tenant = Tenant::new_literal("stale_owned_object");
        let object = OwnershipObject::UDF { name: NAME.into() };
        let owner_key = TenantOwnershipObjectIdent::new(&tenant, object.clone());
        let kv = MetaStore::new_local_testing::<DatabendRuntime>()
            .await
            .arc();
        kv.upsert_pb(&UpsertPB::update(owner_key.clone(), OwnershipInfo {
            object,
            role: "old_owner".into(),
        }))
        .await?;

        let udf = UserDefinedFunction::create_lambda_udf(NAME, vec!["p".into()], "p + 1", "");
        UdfMgr::create(kv.clone(), &tenant)
            .add_udf_with_owner(udf, false, role)
            .await??;

        let udf_key = UdfIdent::new(&tenant, NAME).to_string_key();
        assert!(kv.get_kv(&udf_key).await?.is_some());
        let owner = kv.get_pb(&owner_key).await?.map(|owner| owner.data.role);
        assert_eq!(owner.as_deref(), role, "{role:?}");
    }
    Ok(())
}

/// DROP removes the dropped procedure's ownership and leaves the ownership of
/// an overload with the same name untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_drop_procedure_removes_only_its_ownership() -> anyhow::Result<()> {
    let tenant = Tenant::new_literal("drop_procedure_ownership");
    let kv = MetaStore::new_local_testing::<DatabendRuntime>()
        .await
        .arc();
    let mgr = ProcedureMgr::create(kv.clone(), &tenant);

    let dropped = ProcedureNameIdent::new(&tenant, ProcedureIdentity::new("p", "(Int32)"));
    let kept = ProcedureNameIdent::new(&tenant, ProcedureIdentity::new("p", "(String)"));

    let mut owner_keys = vec![];
    for (name_ident, role) in [(&dropped, "dropped_owner"), (&kept, "kept_owner")] {
        let reply = mgr
            .create_procedure(
                CreateProcedureReq {
                    name_ident: name_ident.clone(),
                    meta: ProcedureMeta::default(),
                },
                false,
            )
            .await??;
        let object = OwnershipObject::Procedure {
            procedure_id: reply.procedure_id,
        };
        let owner_key = TenantOwnershipObjectIdent::new(&tenant, object.clone());
        kv.upsert_pb(&UpsertPB::update(owner_key.clone(), OwnershipInfo {
            object,
            role: role.into(),
        }))
        .await?;
        owner_keys.push((reply.procedure_id, owner_key));
    }
    let [(dropped_id, dropped_owner), (kept_id, kept_owner)] = owner_keys.try_into().unwrap();
    assert_ne!(dropped_id, kept_id);

    let (seq_id, _) = mgr.drop_procedure(&dropped).await?.unwrap();
    assert_eq!(*seq_id.data, dropped_id);

    assert!(kv.get_pb(&dropped_owner).await?.is_none());
    assert!(mgr.get_procedure_name_by_id(dropped_id).await?.is_none());
    let req = GetProcedureReq {
        inner: dropped.clone(),
    };
    assert!(mgr.get_procedure(&req).await?.is_none());

    // Dropping a missing procedure changes nothing.
    assert!(mgr.drop_procedure(&dropped).await?.is_none());

    let owner = kv.get_pb(&kept_owner).await?.map(|v| v.data.role);
    assert_eq!(owner.as_deref(), Some("kept_owner"));
    let req = GetProcedureReq {
        inner: kept.clone(),
    };
    assert_eq!(mgr.get_procedure(&req).await?.map(|p| p.id), Some(kept_id));
    assert!(mgr.get_procedure_name_by_id(kept_id).await?.is_some());
    Ok(())
}
