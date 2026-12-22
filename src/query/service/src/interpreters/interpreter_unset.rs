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

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_ast::ast::SetType;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_settings::DefaultSettings;
use databend_common_settings::SettingScope;
use databend_common_settings::is_retired_setting;
use databend_common_sql::plans::UnsetPlan;

use crate::interpreters::Interpreter;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryAffect;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextVariables;

pub struct UnSetInterpreter {
    ctx: Arc<QueryContext>,
    unset: UnsetPlan,
}

impl UnSetInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, set: UnsetPlan) -> Result<Self> {
        Ok(UnSetInterpreter { ctx, unset: set })
    }

    async fn execute_unset_settings(&self) -> Result<()> {
        let plan = self.unset.clone();
        let mut keys: Vec<String> = vec![];
        let mut values: Vec<String> = vec![];
        let mut is_globals: Vec<bool> = vec![];
        let settings = self.ctx.get_session_settings();
        let session_level = self.unset.unset_type == SetType::SettingsSession;
        if session_level {
            // Like SET, a session cannot change a global-only setting.
            for var in plan.vars.iter() {
                let key = var.to_ascii_lowercase();
                // Unknown settings only get a warning below.
                if settings.has_setting(&key)? {
                    DefaultSettings::check_setting_scope(&key, SettingScope::Session)?;
                }
            }
        }
        let mut unset_keys = Vec::with_capacity(plan.vars.len());
        for var in plan.vars {
            let key = var.to_lowercase();
            // To be compatible with some drivers
            if matches!(key.as_str(), "sql_mode" | "autocommit") {
                continue;
            }

            // Drop the global value before checking the name, so that the global
            // values of deprecated settings can still be removed.
            if !session_level {
                settings.try_drop_global_setting(&key).await?;
            }

            if is_retired_setting(&key) {
                log::warn!("Ignoring retired setting: {}", key);
                continue;
            }

            if !settings.has_setting(&key)? {
                self.ctx.push_warning(format!("Unknown setting: '{}'", key));
                continue;
            }

            if session_level {
                settings.unset_setting(&key);
            }
            unset_keys.push((var, key));
        }

        // The removed value may have replaced a config or global value, reload them.
        // Values of a higher priority (session > config > global) are kept.
        settings.load_changes().await?;

        // Report the values now in effect. Write-only settings are not listed and report "".
        let effective_values = settings
            .as_ref()
            .into_iter()
            .filter(|item| unset_keys.iter().any(|(_, key)| key == &item.name))
            .map(|item| (item.name, item.user_value.to_string()))
            .collect::<HashMap<_, _>>();
        for (var, key) in unset_keys {
            // The same key may be listed more than once.
            values.push(effective_values.get(&key).cloned().unwrap_or_default());
            keys.push(var);
            is_globals.push(false);
        }

        self.ctx.set_affect(QueryAffect::ChangeSettings {
            keys,
            values,
            is_globals,
        });
        Ok(())
    }

    async fn execute_unset_variables(&self) -> Result<()> {
        for var in self.unset.vars.iter() {
            self.ctx.unset_variable(var);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Interpreter for UnSetInterpreter {
    fn name(&self) -> &str {
        "SetInterpreter"
    }

    fn is_ddl(&self) -> bool {
        false
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            match self.unset.unset_type {
                SetType::SettingsSession | SetType::SettingsGlobal => {
                    self.execute_unset_settings().await?
                }
                SetType::Variable => self.execute_unset_variables().await?,
                SetType::SettingsQuery => {
                    return Err(ErrorCode::BadArguments(
                        "Query level setting can not be unset",
                    ));
                }
            }
            Ok(PipelineBuildResult::create())
        })
    }
}
