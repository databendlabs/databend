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

use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UserSetting;
use databend_common_meta_app::principal::UserSettingValue;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::UserApiProvider;
use log::warn;

use crate::ScopeLevel;
use crate::SettingScope;
use crate::settings::ChangeValue;
use crate::settings::Settings;
use crate::settings_default::DefaultSettings;

impl Settings {
    #[async_backtrace::framed]
    pub async fn load_settings(
        user_api: Arc<UserApiProvider>,
        tenant: &Tenant,
    ) -> Result<Vec<UserSetting>> {
        user_api.setting_api(tenant).get_settings().await
    }

    /// Drops the tenant's global value of `key`. A session or config value of `key` is kept.
    #[async_backtrace::framed]
    pub async fn try_drop_global_setting(&self, key: &str) -> Result<()> {
        self.changes
            .remove_if(key, |_, v| v.level == ScopeLevel::Global);

        UserApiProvider::instance()
            .setting_api(&self.tenant)
            .try_drop_setting(key)
            .await
    }

    #[async_backtrace::framed]
    pub async fn set_global_setting(&self, k: String, v: String) -> Result<()> {
        DefaultSettings::check_setting_scope(&k, SettingScope::Global)?;
        let (key, value) = DefaultSettings::convert_value(k.clone(), v)?;
        // A global 0 would let every abandoned HTTP query of the tenant run to completion.
        if key == "http_handler_result_timeout_secs" && value == UserSettingValue::UInt64(0) {
            return Err(ErrorCode::WrongValueForVariable(
                "http_handler_result_timeout_secs = 0 is only allowed for a session or a query, not globally",
            ));
        }
        // A fraction is stored as a string. Older nodes read the global value of an
        // integer setting with `parse::<u64>` and fail to start sessions on it.
        if let UserSettingValue::String(fraction) = &value
            && DefaultSettings::has_float_range(&key)
        {
            return Err(ErrorCode::WrongValueForVariable(format!(
                "{key} = {fraction}: a fractional value is only allowed for a session or a query, not globally"
            )));
        }
        // A session or config value of `key` still takes precedence in this session.
        self.apply_change(key.clone(), ChangeValue {
            value: value.clone(),
            level: ScopeLevel::Global,
        });

        UserApiProvider::instance()
            .setting_api(&self.tenant)
            .set_setting(UserSetting { name: key, value })
            .await?;
        Ok(())
    }

    /// Reloads the global and config values. The global values go first: dropping a deleted
    /// global `enterprise_license` must let the config license apply again.
    #[async_backtrace::framed]
    pub async fn load_changes(&self) -> Result<()> {
        let global_settings =
            Settings::load_settings(UserApiProvider::instance(), &self.tenant).await?;
        self.apply_global_changes(global_settings)?;
        self.load_config_changes()
    }

    /// Like `load_changes`, for a new session: the global settings may come from the watched
    /// copy, see `UserApiProvider::get_session_settings`.
    #[async_backtrace::framed]
    pub async fn load_session_changes(&self) -> Result<()> {
        let global_settings = UserApiProvider::instance()
            .get_session_settings(&self.tenant)
            .await?;
        self.apply_global_changes(global_settings)?;
        self.load_config_changes()
    }

    fn apply_local_config(&self, k: &str, v: String) -> Result<()> {
        let (key, value) = DefaultSettings::convert_value(k.to_string(), v)?;
        self.apply_change(key, ChangeValue {
            value,
            level: ScopeLevel::Local,
        });
        Ok(())
    }

    fn load_config_changes(&self) -> Result<()> {
        let query_config = &GlobalConfig::instance().query;
        if let Some(val) = query_config.common.parquet_fast_read_bytes {
            self.apply_local_config("parquet_fast_read_bytes", val.to_string())?;
        }

        if let Some(val) = query_config.common.max_storage_io_requests {
            self.apply_local_config("max_storage_io_requests", val.to_string())?;
        }

        if let Some(val) = query_config.common.databend_enterprise_license.clone() {
            self.apply_local_config("enterprise_license", val)?;
        }
        Ok(())
    }

    pub(crate) fn apply_global_changes(&self, global_settings: Vec<UserSetting>) -> Result<()> {
        let default_settings = DefaultSettings::instance()?;

        // Forget the global values dropped since they were loaded. Session and config
        // values are kept, so they no longer replace a stale global value on reload.
        let names = global_settings
            .iter()
            .map(|setting| setting.name.as_str())
            .collect::<HashSet<_>>();
        self.changes.retain(|key, change| {
            change.level != ScopeLevel::Global || names.contains(key.as_str())
        });

        for global_setting in global_settings {
            let name = global_setting.name;
            let val = global_setting.value.as_string();

            let change = match default_settings.settings.get(&name) {
                None => {
                    // the settings may be deprecated
                    warn!(
                        "[SETTINGS] Ignoring deprecated global setting: {} = {}",
                        name, val
                    );
                    continue;
                }
                Some(default_setting_value) => {
                    if DefaultSettings::check_setting_scope(&name, SettingScope::Global).is_err() {
                        // the setting is session only, ignore the global setting
                        warn!(
                            "[SETTINGS] Ignoring session-only setting at global scope: {} = {}",
                            name, val
                        );
                        continue;
                    }
                    // A value this version cannot read, such as one a newer version
                    // wrote, is skipped rather than failing every session.
                    let value = if DefaultSettings::has_float_range(&name) {
                        DefaultSettings::convert_value(name.clone(), val.clone())
                            .map(|(_, value)| value)
                    } else {
                        match &default_setting_value.value {
                            UserSettingValue::UInt64(_) => val
                                .parse::<u64>()
                                .map(UserSettingValue::UInt64)
                                .map_err(ErrorCode::from),
                            UserSettingValue::String(_) => {
                                Ok(UserSettingValue::String(val.clone()))
                            }
                        }
                    };
                    match value {
                        Ok(value) => ChangeValue {
                            level: ScopeLevel::Global,
                            value,
                        },
                        Err(cause) => {
                            warn!(
                                "[SETTINGS] Ignoring invalid global setting: {} = {} ({})",
                                name,
                                val,
                                cause.message()
                            );
                            // An earlier global value it replaces is gone too.
                            self.changes
                                .remove_if(&name, |_, change| change.level == ScopeLevel::Global);
                            continue;
                        }
                    }
                }
            };

            // Session and config values take precedence over the global value.
            self.apply_change(name, change);
        }

        Ok(())
    }
}
