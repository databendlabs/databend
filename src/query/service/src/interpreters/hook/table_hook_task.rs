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

// Logs from this module will show up as "[TABLE-HOOK] ...".
databend_common_tracing::register_module_tag!("[TABLE-HOOK]");

use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_meta_app::principal::SENSITIVE_SYSTEM_RESOURCE;
use databend_common_pipeline::core::SharedLockGuard;
use log::info;
use log::warn;

use crate::interpreters::hook::compact_hook::compact_after_write_enabled;
use crate::interpreters::hook::hook::HookRoute;
use crate::interpreters::hook::resolve_current_table_name_by_id;
use crate::interpreters::hook::table_id_matches_target;
use crate::sessions::QueryContext;
use crate::sessions::TableContextTableAccess;
use crate::table_maintenance::scheduler::TaskKind;

#[derive(Clone)]
pub struct TableHookTarget {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub table_id: u64,
}

impl TableHookTarget {
    /// Resolve separately for each stage: maintenance can outlive a rename or drop.
    /// Resolution refreshes the table cache and clears cached table metadata timestamps.
    pub(crate) async fn resolve(
        &self,
        ctx: &Arc<QueryContext>,
        hook_name: &str,
    ) -> Result<Option<Self>> {
        let Some((database, table)) = resolve_current_table_name_by_id(
            ctx,
            hook_name,
            &self.catalog,
            &self.database,
            &self.table,
            Some(self.table_id),
        )
        .await?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            catalog: self.catalog.clone(),
            database,
            table,
            table_id: self.table_id,
        }))
    }

    pub(super) fn is_system_history(&self) -> bool {
        self.catalog == CATALOG_DEFAULT && self.database == SENSITIVE_SYSTEM_RESOURCE
    }

    /// A queued notification can outlive a rename, including a move into system_history.
    pub(super) async fn resolve_background(
        &self,
        ctx: &Arc<QueryContext>,
        kind: TaskKind,
    ) -> Result<Option<(Self, Arc<dyn Table>)>> {
        let Some(desc) = self.resolve(ctx, kind.name()).await? else {
            return Ok(None);
        };
        let table = ctx
            .get_table(&desc.catalog, &desc.database, &desc.table)
            .await?;
        if !table_id_matches_target(
            kind.name(),
            Some(desc.table_id),
            table.get_id(),
            &desc.catalog,
            &desc.database,
            &desc.table,
        ) || !HookRoute::for_table(&desc, table.as_ref()).queues_background()
        {
            return Ok(None);
        }
        Ok(Some((desc, table)))
    }
}

pub struct TableHookTask {
    pub ctx: Arc<QueryContext>,
    pub target: TableHookTarget,
    pub hook_settings: TableHookTaskSettings,
    pub lock_opt: LockTableOption,
    /// Only autocommit tasks carry a statement lock. Post-commit tasks carry none and
    /// acquire maintenance locks where required.
    pub lock_guard: Option<SharedLockGuard>,
    pub operation_name: String,
    pub main_operation_start: Instant,
}

impl TableHookTask {
    /// Run the same inline maintenance chain for autocommit and post-commit hooks.
    /// Release any handed-over statement lock after refresh and before analyze.
    ///
    /// Each stage lives with its own hook module: `execute_compact` in `compact_hook.rs`,
    /// `execute_refresh` in `refresh_hook.rs`, and `execute_analyze` in `analyze_hook.rs`.
    pub(super) async fn execute(mut self, route: &HookRoute) {
        info!(
            "Start table hook job for operation {}, table_id={}, table={}",
            self.operation_name, self.target.table_id, self.target.table
        );
        if self.hook_settings.compact_after_write {
            self.execute_compact().await.unwrap_or_else(|e| {
                warn!(
                    "Table hook compact failed, table_id={}: {e}",
                    self.target.table_id
                )
            });
        }
        // Background maintenance cannot run on these tables.
        if matches!(route, HookRoute::ForegroundOnly) {
            self.execute_refresh().await;
        }
        if let Some(guard) = self.lock_guard.take() {
            drop(guard.try_take());
        }
        // Statistics still publish through the table version, so Analyze remains inline.
        // Background notifications are queued after it, so a panic must not escape.
        if !matches!(route, HookRoute::CompactOnly)
            && let Err(error) = CatchUnwindFuture::create(self.execute_analyze()).await
        {
            let _guard = LimitMemGuard::enter_unlimited();
            warn!(table_id = self.target.table_id, error :? = error; "Table hook analyze panicked");
        }
        info!(
            "Table hook job completed for operation {}, table_id={}, table={}",
            self.operation_name, self.target.table_id, self.target.table
        );
    }
}

#[derive(Clone, Copy)]
pub struct TableHookTaskSettings {
    pub compact_after_write: bool,
}

impl TableHookTaskSettings {
    pub fn create(ctx: &Arc<QueryContext>) -> Self {
        Self {
            compact_after_write: compact_after_write_enabled(ctx),
        }
    }
}
