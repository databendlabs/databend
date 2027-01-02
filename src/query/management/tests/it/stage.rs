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

use anyhow::Result;
use databend_common_management::*;
use databend_common_meta_app::principal::StageFile;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageParams;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_store::MetaStore;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::types::SeqV;
use databend_meta_runtime::DatabendRuntime;
use fastrace::func_name;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_add_stage() -> anyhow::Result<()> {
    let (kv_api, stage_api) = new_stage_api().await?;

    let stage_info = create_test_stage_info();
    stage_api
        .add_stage_with_owner(stage_info.clone(), false, None)
        .await?;
    let value = kv_api.get_kv("__fd_stages/admin/mystage").await?;

    match value {
        Some(SeqV {
            seq: 1,
            meta: _,
            data: value,
        }) => {
            assert_eq!(value, serialize_struct(&stage_info));
        }
        catch => panic!("GetKVActionReply{:?}", catch),
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_add_existing_stage_writes_nothing() -> anyhow::Result<()> {
    let (_, stage_api) = new_stage_api().await?;

    let stage_info = create_test_stage_info();
    assert!(
        stage_api
            .add_stage_with_owner(stage_info.clone(), false, None)
            .await?
    );

    // An existing stage is reported as not written and left unchanged; the
    // interpreter turns this into StageAlreadyExists for plain CREATE.
    let mut replacement = stage_info.clone();
    replacement.comment = "must not replace".into();
    assert!(
        !stage_api
            .add_stage_with_owner(replacement, false, None)
            .await?
    );
    assert_eq!(
        stage_api.get_stage(&stage_info.stage_name).await?.1,
        stage_info
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_successfully_get_stages() -> anyhow::Result<()> {
    let (_, stage_api) = new_stage_api().await?;

    let stages = stage_api.get_stages().await?;
    assert_eq!(stages, vec![]);

    let stage_info = create_test_stage_info();
    stage_api
        .add_stage_with_owner(stage_info.clone(), false, None)
        .await?;

    let stages = stage_api.get_stages().await?;
    assert_eq!(stages[0], stage_info);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_successfully_drop_stage() -> anyhow::Result<()> {
    let (_, stage_api) = new_stage_api().await?;

    let stage_info = create_test_stage_info();
    stage_api
        .add_stage_with_owner(stage_info.clone(), false, None)
        .await?;

    let stages = stage_api.get_stages().await?;
    assert_eq!(stages, vec![stage_info.clone()]);

    stage_api.drop_stage(&stage_info.stage_name).await?;

    let stages = stage_api.get_stages().await?;
    assert_eq!(stages, vec![]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_unknown_stage_drop_stage() -> anyhow::Result<()> {
    let (_, stage_api) = new_stage_api().await?;

    match stage_api.drop_stage("UNKNOWN_ID").await {
        Ok(_) => panic!("Unknown stage drop stage must be return Err."),
        Err(cause) => assert_eq!(cause.code(), 2501),
    }

    Ok(())
}

fn create_test_stage_info() -> StageInfo {
    StageInfo {
        stage_name: "mystage".to_string(),
        stage_params: StageParams {
            storage: StorageParams::S3(StorageS3Config {
                bucket: "mystage_bucket".to_string(),
                ..Default::default()
            }),
        },
        ..Default::default()
    }
}

async fn new_stage_api() -> Result<(Arc<MetaStore>, StageMgr)> {
    let test_api = MetaStore::new_local_testing::<DatabendRuntime>().await;
    let test_api = Arc::new(test_api);

    let mgr = StageMgr::create(
        test_api.clone(),
        &Tenant::new_or_err("admin", func_name!()).unwrap(),
    );
    Ok((test_api, mgr))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_add_stage_file() -> anyhow::Result<()> {
    let (kv_api, stage_api) = new_stage_api().await?;

    let stage_info = create_test_stage_info();
    stage_api
        .add_stage_with_owner(stage_info.clone(), false, None)
        .await?;
    let mystage = stage_api.get_stage("mystage").await?.1;
    assert_eq!(mystage.number_of_files, 0);

    let stage_file = StageFile {
        path: "books.csv".to_string(),
        size: 100,
        ..Default::default()
    };
    stage_api.add_file("mystage", stage_file.clone()).await?;
    let value = kv_api
        .get_kv("__fd_stage_files/admin/mystage/books%2ecsv")
        .await?;

    match value {
        Some(SeqV {
            seq: 2,
            meta: _,
            data: value,
        }) => {
            assert_eq!(value, serialize_struct(&stage_file));
        }
        catch => panic!("GetKVActionReply{:?}", catch),
    }

    let new_mystage = stage_api.get_stage("mystage").await?.1;
    assert_eq!(mystage.number_of_files + 1, new_mystage.number_of_files);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_remove_files() -> anyhow::Result<()> {
    let (_kv_api, stage_api) = new_stage_api().await?;
    let stage_info = create_test_stage_info();
    stage_api
        .add_stage_with_owner(stage_info.clone(), false, None)
        .await?;
    let mystage = stage_api.get_stage("mystage").await?.1;
    assert_eq!(mystage.number_of_files, 0);

    stage_api
        .add_file("mystage", StageFile {
            path: "books.csv".to_string(),
            size: 100,
            ..Default::default()
        })
        .await?;
    stage_api
        .add_file("mystage", StageFile {
            path: "test/books.csv".to_string(),
            size: 100,
            ..Default::default()
        })
        .await?;

    stage_api
        .remove_files("mystage", vec!["books.csv".to_string()])
        .await?;
    let files = stage_api.list_files("mystage").await?;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, "test/books.csv".to_string());

    let new_mystage = stage_api.get_stage("mystage").await?.1;
    assert_eq!(new_mystage.number_of_files, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stage_txn_retries_past_old_limit_with_backoff() -> anyhow::Result<()> {
    use std::time::Duration;
    use std::time::Instant;

    use crate::conflict_kv::ConflictTxnKv;

    // 11 consecutive conflicts exceed the old 10-attempt limit; attempt 12 succeeds
    // after cumulative backoff (584ms nominal, >= 467ms with -20% jitter).
    let conflicts = 11;
    let min_backoff = Duration::from_millis(400);

    let add_fut = async {
        let store = Arc::new(MetaStore::new_local_testing::<DatabendRuntime>().await);
        let kv = Arc::new(ConflictTxnKv::new(store));
        let stage_api = StageMgr::create(
            kv.clone(),
            &Tenant::new_or_err("admin", func_name!()).unwrap(),
        );
        stage_api
            .add_stage_with_owner(create_test_stage_info(), false, None)
            .await?;

        kv.inject_conflicts(conflicts);
        let start = Instant::now();
        stage_api
            .add_file("mystage", StageFile {
                path: "books.csv".to_string(),
                size: 100,
                ..Default::default()
            })
            .await?;
        let elapsed = start.elapsed();

        assert_eq!(kv.txn_calls(), conflicts + 1);
        assert!(
            elapsed >= min_backoff,
            "add_file backoff elapsed {:?} < {:?}",
            elapsed,
            min_backoff
        );
        assert_eq!(stage_api.get_stage("mystage").await?.1.number_of_files, 1);
        anyhow::Ok(())
    };

    let remove_fut = async {
        let store = Arc::new(MetaStore::new_local_testing::<DatabendRuntime>().await);
        let kv = Arc::new(ConflictTxnKv::new(store));
        let stage_api = StageMgr::create(
            kv.clone(),
            &Tenant::new_or_err("admin", func_name!()).unwrap(),
        );
        stage_api
            .add_stage_with_owner(create_test_stage_info(), false, None)
            .await?;
        stage_api
            .add_file("mystage", StageFile {
                path: "books.csv".to_string(),
                size: 100,
                ..Default::default()
            })
            .await?;

        kv.inject_conflicts(conflicts);
        let start = Instant::now();
        stage_api
            .remove_files("mystage", vec!["books.csv".to_string()])
            .await?;
        let elapsed = start.elapsed();

        assert_eq!(kv.txn_calls(), conflicts + 1);
        assert!(
            elapsed >= min_backoff,
            "remove_files backoff elapsed {:?} < {:?}",
            elapsed,
            min_backoff
        );
        assert_eq!(stage_api.get_stage("mystage").await?.1.number_of_files, 0);
        anyhow::Ok(())
    };

    let drop_fut = async {
        let store = Arc::new(MetaStore::new_local_testing::<DatabendRuntime>().await);
        let kv = Arc::new(ConflictTxnKv::new(store));
        let stage_api = StageMgr::create(
            kv.clone(),
            &Tenant::new_or_err("admin", func_name!()).unwrap(),
        );
        stage_api
            .add_stage_with_owner(create_test_stage_info(), false, None)
            .await?;

        kv.inject_conflicts(conflicts);
        let start = Instant::now();
        stage_api.drop_stage("mystage").await?;
        let elapsed = start.elapsed();

        assert_eq!(kv.txn_calls(), conflicts + 1);
        assert!(
            elapsed >= min_backoff,
            "drop_stage backoff elapsed {:?} < {:?}",
            elapsed,
            min_backoff
        );
        assert!(stage_api.get_stage("mystage").await.is_err());
        anyhow::Ok(())
    };

    let (r1, r2, r3) = tokio::join!(add_fut, remove_fut, drop_fut);
    r1?;
    r2?;
    r3?;
    Ok(())
}
