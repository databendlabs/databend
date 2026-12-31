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

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_settings::ScopeLevel;
use databend_common_settings::Settings;

use crate::FUSE_OPT_KEY_ENABLE_AUTO_VACUUM;
use crate::FuseTable;
use crate::RetentionPolicy;

fn session_override(settings: &Settings, key: &str) -> bool {
    settings
        .changes()
        .get(key)
        .is_some_and(|v| v.level == ScopeLevel::Session)
}

impl FuseTable {
    fn auto_vacuum_option(&self) -> Result<Option<bool>> {
        self.table_info
            .options()
            .get(FUSE_OPT_KEY_ENABLE_AUTO_VACUUM)
            .map(|v| Ok(v.parse::<u32>()? != 0))
            .transpose()
    }

    /// Scheduling hint only. A session override can also hide a tenant-wide enable.
    pub fn may_auto_vacuum(&self, ctx: &dyn TableContext) -> Result<bool> {
        if let Some(enabled) = self.auto_vacuum_option()? {
            return Ok(enabled);
        }
        let settings = ctx.get_settings();
        Ok(settings.get_enable_auto_vacuum()? || session_override(&settings, "enable_auto_vacuum"))
    }

    /// Resolve both the trigger and retention on the refreshed owner, including at COMMIT.
    /// A writer may trigger an administrator's policy without being allowed to change it.
    pub(super) async fn auto_vacuum_policy(
        &self,
        ctx: &dyn TableContext,
    ) -> Result<Option<RetentionPolicy>> {
        if self.is_transient() {
            return self.get_table_level_retention_policy();
        }
        let enabled = self.auto_vacuum_option()?;
        if enabled == Some(false) {
            return Ok(None);
        }
        let policy = self.get_table_level_retention_policy()?;
        let mut settings = ctx.get_settings();
        let overrides_enable =
            enabled.is_none() && session_override(&settings, "enable_auto_vacuum");
        let overrides_retention = policy.is_none()
            && (session_override(&settings, "data_retention_time_in_days")
                || session_override(&settings, "data_retention_num_snapshots_to_keep"));
        if (overrides_enable || overrides_retention)
            && !self.is_temp()
            && !ctx.can_vacuum_table(self.get_table_info()).await?
        {
            // Session values replace (rather than overlay) global entries in Settings.
            // Reload into an isolated instance; never mutate the user's settings.
            settings = Settings::create(ctx.get_tenant());
            settings.load_changes().await?;
        }
        if enabled.is_none() && !settings.get_enable_auto_vacuum()? {
            return Ok(None);
        }
        match policy {
            Some(policy) => Ok(Some(policy)),
            None => Self::settings_retention_policy(&settings).map(Some),
        }
    }
}
