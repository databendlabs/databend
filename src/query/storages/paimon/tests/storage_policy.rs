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

use common::catalog_info;
use databend_common_base::base::GlobalInstance;
use databend_common_catalog::catalog::Catalog as _;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::tenant::Tenant;
use databend_common_storage::StorageConfig;
use databend_common_storage::StorageSecurityRegistry;
use databend_common_storages_paimon::PaimonCatalog;

// Separate process: TestWarehouse opts into local storage in the other tests.
#[test]
fn test_local_warehouse_fails_on_use_without_allow_insecure() {
    assert_local_warehouse_rejected();
    GlobalInstance::init_production();
    StorageSecurityRegistry::init(&StorageConfig {
        allow_insecure: false,
        ..Default::default()
    });
    assert_local_warehouse_rejected();
}

fn assert_local_warehouse_rejected() {
    // Building the catalog succeeds, so listing catalogs keeps working.
    let catalog = PaimonCatalog::try_create(catalog_info("/warehouse")).expect("catalog");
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
}
