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

use std::collections::HashSet;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexId;
use databend_storages_common_cache::CachePolicy;

use super::index_version;
use super::lsm::manifest::Manifest;
use super::validate_snapshot;
use crate::FuseTable;
use crate::io::FuseCaches;

/// Fence the version before listing objects. An incomplete set of roots
/// must never be handed to the sweeper, even for an unrefreshed index.
pub async fn protected_secondary_index_files(
    ctx: &Arc<dyn TableContext>,
    table: &FuseTable,
    version: &str,
    cutoff: DateTime<Utc>,
) -> Result<Option<(String, HashSet<String>)>> {
    let info = table.get_table_info();
    if ctx.txn_mgr().lock().is_active()
        || info.is_shared()
        || FuseTable::is_table_attached(&info.meta.options)
        || table.is_read_only_for_maintenance()
        || !info
            .meta
            .indexes
            .values()
            .any(|index| index.index_type == TableIndexType::Secondary && index.version == version)
    {
        return Ok(None);
    }
    let prefix = table
        .meta_location_generator()
        .secondary_index_prefix(&index_version(version)?);
    let id = SecondaryIndexId {
        table_id: table.get_id(),
        version: version.to_owned(),
    };
    let catalog = ctx.get_catalog(info.catalog()).await?;
    let Some(roots) = catalog
        .begin_secondary_index_gc(&ctx.get_tenant(), &id, cutoff.timestamp_millis())
        .await?
    else {
        return Ok(None);
    };
    let cache = FuseCaches::instance()
        .secondary_index
        .with_policy(CachePolicy::MAINTENANCE);
    let op = table.get_operator();
    let mut live = HashSet::new();
    for root in roots {
        ctx.check_aborting()
            .map_err(|e| e.with_context("vacuuming SECONDARY index"))?;
        validate_snapshot(table, version, &root)?;
        let manifest = Manifest::read(&op, &root, &cache).await?;
        live.extend([root.manifest, root.blocks, root.segments]);
        live.extend(manifest.files().map(|sst| sst.location.0.clone()));
    }
    Ok(Some((prefix, live)))
}
