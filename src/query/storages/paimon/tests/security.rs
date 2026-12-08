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

mod common;

use std::collections::HashMap;

use common::TestWarehouse;
use common::catalog_info;
use common::catalog_info_with_options;
use common::catalog_info_with_secret;
use common::databend_table_with_catalog;
use common::filesystem_catalog;
use common::setup_append_table;
use databend_common_base::base::GlobalInstance;
use databend_common_catalog::catalog::Catalog as _;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::tenant::Tenant;
use databend_common_storage::StorageSecurityRegistry;
use databend_common_storages_paimon::PaimonCatalog;
use databend_common_storages_paimon::PaimonTable;
use databend_common_storages_paimon::PaimonTableDescriptor;
use paimon::Catalog;
use paimon::catalog::Identifier;

const FAKE_SECRET: &str = "paimon-test-secret-do-not-leak";

#[tokio::test]
async fn test_engine_options_and_debug_do_not_leak_catalog_secrets() {
    let wh = TestWarehouse::new();
    let identifier = setup_append_table(&wh.warehouse).await;
    let catalog_info = catalog_info_with_secret(&wh.warehouse, FAKE_SECRET);
    let table = databend_table_with_catalog(&wh.warehouse, catalog_info, &identifier).await;
    let paimon_table = table
        .as_any()
        .downcast_ref::<PaimonTable>()
        .expect("paimon table");

    let engine_options_json = paimon_table.engine_options_json().expect("engine options");
    assert!(
        !engine_options_json.contains(FAKE_SECRET),
        "engine_options must not embed catalog secrets"
    );
    assert!(
        !engine_options_json.contains("s3.secret-access-key"),
        "engine_options must not embed secret option keys"
    );

    let descriptor: PaimonTableDescriptor =
        serde_json::from_str(&engine_options_json).expect("descriptor json");
    let debug = format!("{descriptor:?}");
    assert!(!debug.contains(FAKE_SECRET));

    let table_info = paimon_table.get_table_info();
    let show_create = format!("{:?}", table_info.meta.engine_options);
    assert!(!show_create.contains(FAKE_SECRET));
}

#[test]
fn test_worker_can_rebuild_catalog_options_from_table_info() {
    let wh = TestWarehouse::new();
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let identifier = rt.block_on(setup_append_table(&wh.warehouse));
    let catalog_info = catalog_info_with_secret(&wh.warehouse, FAKE_SECRET);
    let table = rt.block_on(databend_table_with_catalog(
        &wh.warehouse,
        catalog_info.clone(),
        &identifier,
    ));
    let paimon_table = table
        .as_any()
        .downcast_ref::<PaimonTable>()
        .expect("paimon table");
    let rebuilt = PaimonTable::try_create(paimon_table.get_table_info().clone()).expect("rebuild");
    let rebuilt = rebuilt
        .as_any()
        .downcast_ref::<PaimonTable>()
        .expect("paimon");
    assert_eq!(
        rebuilt.get_table_info().catalog_info.meta.catalog_option,
        catalog_info.meta.catalog_option
    );
    rt.block_on(async {
        let inner = filesystem_catalog(&wh.warehouse);
        let loaded = inner
            .get_table(&Identifier::new("db", "append_t"))
            .await
            .expect("load");
        assert_eq!(loaded.identifier().database(), "db");
    });
}

#[test]
fn test_local_warehouse_fails_on_use_without_allow_insecure() {
    let thread_name = std::thread::current().name().unwrap().to_string();
    GlobalInstance::init_testing(&thread_name);
    StorageSecurityRegistry::init(false);

    let wh = TestWarehouse::new();
    // Building the catalog succeeds, so listing catalogs keeps working.
    let catalog = PaimonCatalog::try_create(catalog_info(&wh.warehouse)).expect("catalog");
    let err = catalog.paimon_catalog().err().expect("rejected");
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");
    assert!(
        err.message().starts_with(
            "paimon catalog `paimon_test`: insecure storage paimon warehouse scheme `file`"
        ),
        "{err}"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let err = rt
        .block_on(catalog.list_databases(&Tenant::new_literal("test")))
        .err()
        .expect("rejected");
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");

    GlobalInstance::drop_testing(&thread_name);
}

/// Serves `GET /v1/config` of a Paimon REST catalog with `defaults`.
fn rest_config_server(defaults: serde_json::Value) -> String {
    use std::io::Read;
    use std::io::Write;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let body = serde_json::json!({ "defaults": defaults }).to_string();
    databend_common_base::runtime::Thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut request = Vec::new();
            let mut buf = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                match stream.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => request.extend_from_slice(&buf[..n]),
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    format!("http://{addr}")
}

// `try_create` blocks on the catalog server in place, which needs a
// multi-thread runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_rest_server_defaults_fail_on_use_without_allow_insecure() {
    let thread_name = std::thread::current().name().unwrap().to_string();
    GlobalInstance::init_testing(&thread_name);
    StorageSecurityRegistry::init(false);

    let uri = rest_config_server(serde_json::json!({ "s3.endpoint": "http://127.0.0.1:9000" }));
    let options = HashMap::from(
        [
            ("metastore", "rest"),
            ("uri", uri.as_str()),
            ("warehouse", "w"),
            ("token.provider", "bear"),
            ("token", "t"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string())),
    );
    // Building the catalog succeeds, so listing catalogs keeps working.
    let catalog = PaimonCatalog::try_create(catalog_info_with_options(options)).expect("catalog");
    let err = catalog.paimon_catalog().err().expect("rejected");
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");
    assert!(
        err.message().starts_with(
            "paimon catalog `paimon_test`: paimon catalog server defaults: insecure storage paimon option `s3.endpoint` over http"
        ),
        "{err}"
    );

    GlobalInstance::drop_testing(&thread_name);
}
