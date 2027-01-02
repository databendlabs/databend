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

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::TableInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::is_auto_vacuum_enabled;
use databend_common_storages_fuse::operations::set_backoff;
use databend_common_storages_fuse::secondary_index::SecondaryIndexRefresh;
use databend_common_storages_fuse::secondary_index::maintain_index;
use databend_enterprise_features::vacuum::get_vacuum_handler;
use log::warn;

use crate::servers::flight::v1::actions::IndexCluster;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSession;
use crate::sessions::TableContextTableAccess;

pub(crate) async fn refresh_secondary_index(
    ctx: &Arc<QueryContext>,
    table: Arc<dyn Table>,
    name: &str,
) -> Result<Option<u64>> {
    let workers = Arc::new(IndexCluster(ctx.clone()));
    let mut backoff = set_backoff(None, None, None);
    loop {
        // Keep the originally resolved definition across attempts. A concurrent
        // DROP followed by CREATE must never redirect this refresh.
        let refresh = SecondaryIndexRefresh::try_create(ctx.clone(), table.clone(), name).await?;
        let info = refresh.base().get_table_info().clone();
        let version = info.meta.indexes[name].version.clone();
        match refresh.execute(ctx.clone(), workers.clone()).await {
            Ok(None) => return Ok(None),
            Ok(Some(count)) => {
                if ctx.txn_mgr().lock().is_active() {
                    ctx.txn_mgr().lock().defer_index_maintenance(info, version);
                } else {
                    run_index_maintenance(ctx, info, version).await;
                }
                return Ok(Some(count));
            }
            Err(e)
                if !ctx.txn_mgr().lock().is_active()
                    && matches!(
                        e.code(),
                        ErrorCode::TABLE_VERSION_MISMATCHED | ErrorCode::UNRESOLVABLE_CONFLICT
                    ) =>
            {
                let Some(delay) = backoff.next_backoff() else {
                    return Err(e);
                };
                let abort = ctx.get_abort_notify();
                tokio::select! {
                    _ = abort.notified() => return Err(ErrorCode::aborting()),
                    _ = tokio::time::sleep(delay) => {},
                }
            }
            Err(e) => return Err(e),
        }
    }
}

pub(crate) async fn run_index_maintenance(
    ctx: &Arc<QueryContext>,
    info: TableInfo,
    version: String,
) {
    let result: Result<()> = async {
        let table = ctx
            .get_catalog(info.catalog())
            .await?
            .get_table_by_info(&info)?;
        maintain_index(
            ctx.clone(),
            Arc::new(IndexCluster(ctx.clone())),
            table.clone(),
            version.clone(),
        )
        .await?;
        if LicenseManagerSwitch::instance()
            .check_enterprise_enabled(ctx.get_license_key(), Vacuum)
            .is_ok()
            && is_auto_vacuum_enabled(ctx.as_ref(), FuseTable::try_from_table(table.as_ref())?)?
        {
            get_vacuum_handler()
                .vacuum_secondary_index(table.as_ref(), ctx.clone(), &version)
                .await?;
        }
        Ok(())
    }
    .await;
    if let Err(e) = result {
        warn!(
            "maintenance of SECONDARY index {version} on {} failed after refresh: {e}",
            info.desc
        );
    }
}
