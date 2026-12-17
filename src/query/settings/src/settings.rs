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
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::Once;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use chrono_tz::Tz;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_io::prelude::InputFormatSettings;
use databend_common_io::prelude::OutputFormatSettings;
use databend_common_meta_app::principal::UserSettingValue;
use databend_common_meta_app::tenant::Tenant;
use itertools::Itertools;
use log::warn;
use serde::Deserializer;
use serde::Serializer;

use crate::SettingMode;
use crate::settings_default::DefaultSettingValue;
use crate::settings_default::DefaultSettings;
use crate::settings_default::SettingRange;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone)]
pub enum ScopeLevel {
    Default,
    Local,
    Global,
    Session,
}

impl ScopeLevel {
    /// A change of `key` only replaces an existing one of the same or a lower priority:
    /// session > config (`Local`) > global > default, except for the keys where
    /// `config_overrides_global` is false.
    ///
    /// Query level settings are session level changes on the query's own `Settings`,
    /// which `QueryContext::get_settings` puts in front of the session's changes.
    fn priority(&self, key: &str) -> u8 {
        match self {
            ScopeLevel::Default => 0,
            ScopeLevel::Local if !config_overrides_global(key) => 1,
            ScopeLevel::Global => 2,
            ScopeLevel::Local => 3,
            ScopeLevel::Session => 4,
        }
    }
}

/// Whether a config value of `key` takes precedence over the tenant's global value.
/// The tenant's `enterprise_license` replaces the license in the config file.
fn config_overrides_global(key: &str) -> bool {
    key != "enterprise_license"
}

impl Debug for ScopeLevel {
    fn fmt(&self, f: &mut Formatter) -> core::fmt::Result {
        match self {
            ScopeLevel::Default => {
                write!(f, "DEFAULT")
            }
            ScopeLevel::Local => {
                write!(f, "LOCAL")
            }
            ScopeLevel::Global => {
                write!(f, "GLOBAL")
            }
            ScopeLevel::Session => {
                write!(f, "SESSION")
            }
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, PartialEq, Debug)]
pub struct ChangeValue {
    pub level: ScopeLevel,
    pub value: UserSettingValue,
}

#[derive(Debug)]
pub struct Settings {
    pub(crate) tenant: Tenant,
    pub(crate) changes: Arc<DashMap<String, ChangeValue>>,
    pub(crate) configs: HashMap<String, UserSettingValue>,
    pub(crate) query_level_change: Arc<AtomicBool>,
}

impl Settings {
    pub fn get_input_format_settings(&self) -> Result<InputFormatSettings> {
        let tz = self.get_timezone()?;
        let timezone = tz
            .parse::<Tz>()
            .map_err(|_| ErrorCode::InvalidTimezone("Invalid timezone format"))?;
        let geometry_format = self.get_geometry_output_format()?;
        let binary_format = self.get_binary_output_format()?;
        let is_rounding_mode = self
            .get_numeric_cast_option()
            .map(|s| s == "rounding")
            .unwrap_or(true);
        let disable_variant_check = self.get_disable_variant_check()?;
        let enable_auto_detect_datetime_format = self.get_enable_auto_detect_datetime_format()?;
        Ok(InputFormatSettings {
            timezone,
            geometry_format,
            binary_format,
            is_rounding_mode,
            disable_variant_check,
            enable_auto_detect_datetime_format,
        })
    }

    pub fn get_output_format_settings(&self) -> Result<OutputFormatSettings> {
        let tz = self.get_timezone()?;
        let timezone = tz
            .parse::<Tz>()
            .map_err(|_| ErrorCode::InvalidTimezone("Invalid timezone format"))?;
        let geometry_format = self.get_geometry_output_format()?;
        let binary_format = self.get_binary_output_format()?;
        let http_json_result_mode = self.get_http_json_result_mode()?;
        let format_null_as_str = self.get_format_null_as_str()?;
        Ok(OutputFormatSettings {
            timezone,
            geometry_format,
            binary_format,
            http_json_result_mode,
            headers: 0,
            http_arrow_use_jsonb: false,
            http_arrow_use_decimal64: true,
            json_compact: false,
            json_strings: false,
            format_null_as_str,
        })
    }
}

impl serde::Serialize for Settings {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: Serializer {
        #[derive(serde::Serialize)]
        struct SerializeSettings<'a> {
            tenant: &'a String,
            changes: &'a DashMap<String, ChangeValue>,
        }

        let serialize_settings = SerializeSettings {
            tenant: &self.tenant.tenant,
            changes: &self.changes,
        };

        serialize_settings.serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for Settings {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: Deserializer<'de> {
        #[derive(serde::Deserialize)]
        struct DeserializeSettings {
            tenant: String,
            changes: HashMap<String, ChangeValue>,
        }

        let deserialize_settings =
            <DeserializeSettings as serde::Deserialize>::deserialize(deserializer)?;
        let configs = Settings::config_settings();

        // As few shards as in `Settings::create`.
        let mut changes = DashMap::with_shard_amount(4);
        changes.extend(deserialize_settings.changes);

        Ok(Settings {
            configs,
            tenant: Tenant::new_literal(&deserialize_settings.tenant),
            changes: Arc::new(changes),
            query_level_change: Arc::new(AtomicBool::new(false)),
        })
    }
}

impl Settings {
    /// The `[query.settings]` of the node config, typed as the settings declare them.
    fn config_settings() -> HashMap<String, UserSettingValue> {
        match GlobalConfig::try_get_instance() {
            Some(conf) => Self::normalize_config_settings(conf.query.settings.clone()),
            None => HashMap::new(),
        }
    }

    /// Environment variables (`QUERY_SETTINGS_MAX_THREADS=8`) carry every value as a
    /// string, so a numeric setting arrives as `String("8")` and `as_u64` rejects it.
    /// Convert such values to the type the setting declares.
    ///
    /// A value that does not convert is dropped, so the setting keeps its default: kept
    /// as a string, it would fail every read of the setting, `system.settings` included.
    fn normalize_config_settings(
        mut configs: HashMap<String, UserSettingValue>,
    ) -> HashMap<String, UserSettingValue> {
        // Sessions normalize the same node config again and again: report it once.
        static REPORT_DROPPED: Once = Once::new();

        let mut dropped = Vec::new();
        configs.retain(|key, value| {
            let UserSettingValue::String(v) = value else {
                return true;
            };
            // Only numeric settings need a conversion; unknown keys are kept as they are.
            if DefaultSettings::try_get_u64(key).is_err() {
                return true;
            }
            match DefaultSettings::convert_value(key.clone(), v.clone()) {
                Ok((_, converted)) => {
                    *value = converted;
                    true
                }
                Err(cause) => {
                    dropped.push(format!("{key} = {v:?} ({})", cause.message()));
                    false
                }
            }
        });

        if !dropped.is_empty() {
            dropped.sort();
            REPORT_DROPPED.call_once(|| {
                warn!(
                    "Ignored invalid values of query settings in the config, their defaults are used: {}",
                    dropped.join(", ")
                );
            });
        }
        configs
    }

    pub fn create(tenant: Tenant) -> Arc<Settings> {
        let configs = Settings::config_settings();
        Arc::new(Settings {
            tenant,
            // A handful of entries, read on every `get_settings`: few shards keep
            // `is_empty` and iteration from locking `4 * cores` shards each time.
            changes: Arc::new(DashMap::with_shard_amount(4)),
            configs,
            query_level_change: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn has_setting(&self, key: &str) -> Result<bool> {
        Ok(DefaultSettings::instance()?.settings.contains_key(key))
    }

    pub fn get_default_value(&self, key: &str) -> Result<Option<UserSettingValue>> {
        let val = DefaultSettings::instance()?
            .settings
            .get(key)
            .map(|v| v.value.clone());
        Ok(val)
    }

    /// Removes the session level value of `k`. Config and global values are kept;
    /// call `load_changes` to restore the ones the session value had replaced.
    pub fn unset_setting(&self, k: &str) {
        self.changes
            .remove_if(k, |_, v| v.level == ScopeLevel::Session);
    }

    /// Records `change` unless `key` already has a value of a higher priority, see
    /// `ScopeLevel::priority`. A global value does not shadow a `[query.settings]` config value.
    pub(crate) fn apply_change(&self, key: String, change: ChangeValue) {
        if change.level == ScopeLevel::Global
            && config_overrides_global(&key)
            && self.configs.contains_key(&key)
        {
            return;
        }

        match self.changes.entry(key) {
            Entry::Occupied(mut entry) => {
                let key = entry.key();
                if entry.get().level.priority(key) <= change.level.priority(key) {
                    entry.insert(change);
                }
            }
            Entry::Vacant(entry) => {
                entry.insert(change);
            }
        }
    }

    pub fn set_batch_settings(
        &self,
        settings: &HashMap<String, String>,
        query_level_change: bool,
    ) -> Result<()> {
        for (k, v) in settings.iter() {
            if self.has_setting(k.as_str())? {
                self.set_setting(k.to_string(), v.to_string())?;
            }
        }
        if !settings.is_empty() {
            self.set_query_level_change(query_level_change);
        }

        Ok(())
    }

    pub fn is_changed(&self) -> bool {
        !self.changes.is_empty()
    }

    pub fn set_query_level_change(&self, query_level_change: bool) {
        self.query_level_change
            .store(query_level_change, Ordering::Relaxed);
    }

    pub fn query_level_change(&self) -> bool {
        self.query_level_change.load(Ordering::Relaxed)
    }

    pub fn changes(&self) -> &Arc<DashMap<String, ChangeValue>> {
        &self.changes
    }

    /// # Safety
    ///
    /// We will not validate the setting value type
    pub unsafe fn unchecked_apply_changes(&self, changes: &DashMap<String, ChangeValue>) {
        for r in changes.iter() {
            let (k, v) = r.pair();
            self.changes.insert(k.clone(), v.clone());
        }
    }
}

pub struct SettingsItem {
    pub name: String,
    pub level: ScopeLevel,
    pub desc: &'static str,
    pub user_value: UserSettingValue,
    pub default_value: UserSettingValue,
    pub range: Option<SettingRange>,
}

impl SettingsItem {
    /// The type shown by `system.settings`: a float range is stored as a string.
    pub fn type_name(&self) -> &'static str {
        match (&self.range, &self.user_value) {
            (Some(SettingRange::Float { .. }), _) => "Float",
            (_, UserSettingValue::UInt64(_)) => "UInt64",
            (_, UserSettingValue::String(_)) => "String",
        }
    }
}

pub struct SettingsIter<'a> {
    settings: &'a Settings,
    inner: std::vec::IntoIter<(String, DefaultSettingValue)>,
}

impl<'a> SettingsIter<'a> {
    pub fn create(settings: &'a Settings) -> Result<SettingsIter<'a>> {
        let iter = DefaultSettings::instance()?
            .settings
            .clone()
            .into_iter()
            .sorted_by(|(l, _), (r, _)| Ord::cmp(l, r));

        Ok(SettingsIter::<'a> {
            settings,
            inner: iter,
        })
    }
}

impl Iterator for SettingsIter<'_> {
    type Item = SettingsItem;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            return match self.inner.next() {
                None => None,
                Some((_, value)) if matches!(value.mode, SettingMode::Write) => {
                    continue;
                }
                Some((key, default_value)) => Some(match self.settings.changes.get(&key) {
                    Some(change_value) => SettingsItem {
                        name: key,
                        level: change_value.level.clone(),
                        desc: default_value.desc,
                        user_value: change_value.value.clone(),
                        default_value: default_value.value,
                        range: default_value.range,
                    },
                    None => match self.settings.configs.get(&key) {
                        Some(local_value) => SettingsItem {
                            name: key,
                            level: ScopeLevel::Local,
                            desc: default_value.desc,
                            user_value: local_value.clone(),
                            default_value: default_value.value,
                            range: default_value.range,
                        },
                        None => SettingsItem {
                            name: key,
                            level: ScopeLevel::Default,
                            desc: default_value.desc,
                            user_value: default_value.value.clone(),
                            default_value: default_value.value,
                            range: default_value.range,
                        },
                    },
                }),
            };
        }
    }
}

impl<'a> IntoIterator for &'a Settings {
    type Item = SettingsItem;
    type IntoIter = SettingsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        // TODO: Handle error properly - for now, panic in case of error
        // This should be refactored to use TryIntoIterator when stabilized
        SettingsIter::<'a>::create(self).expect("Failed to create settings iterator")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use dashmap::DashMap;
    use databend_common_exception::Result;
    use databend_common_meta_app::principal::UserSetting;
    use databend_common_meta_app::principal::UserSettingValue;
    use databend_common_meta_app::tenant::Tenant;

    use crate::ChangeValue;
    use crate::DefaultSettings;
    use crate::ScopeLevel;
    use crate::Settings;

    #[test]
    fn test_recluster_inverted_index_merge_setting() -> Result<()> {
        let settings = Settings::create(Tenant::new_literal("test"));
        assert!(settings.get_enable_recluster_inverted_index_merge()?);
        settings.set_setting("enable_recluster_inverted_index_merge".into(), "1".into())?;
        let remote: Settings = serde_json::from_str(&serde_json::to_string(&settings)?)?;
        assert!(remote.get_enable_recluster_inverted_index_merge()?);
        assert!(
            settings
                .set_setting("enable_recluster_inverted_index_merge".into(), "2".into())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_recluster_multiway_merge_setting() -> Result<()> {
        let settings = Settings::create(Tenant::new_literal("test_tenant"));
        // Disabled by default; users opt in per session or globally.
        assert!(!settings.get_enable_recluster_multiway_merge()?);
        settings.set_setting("enable_recluster_multiway_merge".into(), "1".into())?;
        assert!(settings.get_enable_recluster_multiway_merge()?);
        // Flight's QueryEnv transports Settings by serde, including session changes.
        let remote: Settings = serde_json::from_str(&serde_json::to_string(&settings)?)?;
        assert!(remote.get_enable_recluster_multiway_merge()?);
        assert!(
            settings
                .set_setting("enable_recluster_multiway_merge".into(), "2".into())
                .is_err()
        );
        settings.set_setting("enable_recluster_multiway_merge".into(), "0".into())?;
        assert!(!settings.get_enable_recluster_multiway_merge()?);
        Ok(())
    }

    #[test]
    fn test_range_recluster_setting() -> Result<()> {
        let settings = Settings::create(Tenant::new_literal("test_tenant"));
        assert!(settings.get_enable_range_recluster()?);
        settings.set_setting("enable_range_recluster".into(), "0".into())?;
        assert!(!settings.get_enable_range_recluster()?);
        let remote: Settings = serde_json::from_str(&serde_json::to_string(&settings)?)?;
        assert!(!remote.get_enable_range_recluster()?);
        assert!(
            settings
                .set_setting("enable_range_recluster".into(), "2".into())
                .is_err()
        );
        settings.set_setting("enable_range_recluster".into(), "1".into())?;
        assert!(settings.get_enable_range_recluster()?);
        Ok(())
    }

    #[test]
    fn test_serialize_and_deserialize_settings() -> Result<()> {
        let changes = DashMap::new();
        changes.insert("test_key_1".to_string(), ChangeValue {
            level: ScopeLevel::Default,
            value: UserSettingValue::String("test_value".to_string()),
        });

        let settings = Settings {
            tenant: Tenant::new_literal("test_tenant"),
            changes: Arc::new(changes),
            configs: HashMap::new(),
            query_level_change: Arc::new(AtomicBool::new(false)),
        };

        let settings_json = serde_json::to_string(&settings).expect("Failed to serialize settings");
        let settings = serde_json::from_str::<Settings>(&settings_json)
            .expect("Failed to deserialize settings");

        assert_eq!(settings.tenant.tenant.as_str(), "test_tenant");
        assert_eq!(settings.changes.len(), 1);
        Ok(())
    }

    #[test]
    fn test_spill_writer_memory_pool_setting_default() -> Result<()> {
        assert_eq!(
            DefaultSettings::try_get_u64("spill_writer_memory_pool_size_mb")?,
            20
        );
        Ok(())
    }

    fn settings_with_configs(configs: HashMap<String, UserSettingValue>) -> Settings {
        Settings {
            tenant: Tenant::new_literal("test_tenant"),
            changes: Arc::new(DashMap::new()),
            configs,
            query_level_change: Arc::new(AtomicBool::new(false)),
        }
    }

    fn change(level: ScopeLevel, value: u64) -> ChangeValue {
        ChangeValue {
            level,
            value: UserSettingValue::UInt64(value),
        }
    }

    #[test]
    fn test_setting_priority_session_config_global() -> Result<()> {
        let key = "max_threads";
        let settings = settings_with_configs(HashMap::new());

        settings.apply_change(key.to_string(), change(ScopeLevel::Global, 2));
        assert_eq!(settings.get_max_threads()?, 2);

        // config > global, regardless of the order they are applied.
        settings.apply_change(key.to_string(), change(ScopeLevel::Local, 3));
        assert_eq!(settings.get_max_threads()?, 3);
        settings.apply_change(key.to_string(), change(ScopeLevel::Global, 4));
        assert_eq!(settings.get_max_threads()?, 3);

        // session > config.
        settings.set_setting(key.to_string(), "5".to_string())?;
        assert_eq!(settings.get_max_threads()?, 5);
        settings.apply_change(key.to_string(), change(ScopeLevel::Local, 6));
        settings.apply_change(key.to_string(), change(ScopeLevel::Global, 7));
        assert_eq!(settings.get_max_threads()?, 5);

        // A newer session value replaces the old one.
        settings.set_setting(key.to_string(), "8".to_string())?;
        assert_eq!(settings.get_max_threads()?, 8);

        // Unset only removes the session value; reloading restores the config value.
        settings.unset_setting(key);
        assert_eq!(
            settings.get_max_threads()?,
            DefaultSettings::try_get_u64(key)?
        );
        settings.apply_change(key.to_string(), change(ScopeLevel::Local, 3));
        settings.apply_change(key.to_string(), change(ScopeLevel::Global, 2));
        assert_eq!(settings.get_max_threads()?, 3);

        // Unset does not remove a config value.
        settings.unset_setting(key);
        assert_eq!(settings.get_max_threads()?, 3);
        Ok(())
    }

    #[test]
    fn test_setting_priority_query_settings_config() -> Result<()> {
        let key = "max_threads";
        let configs = HashMap::from([(key.to_string(), UserSettingValue::UInt64(3))]);
        let settings = settings_with_configs(configs);
        assert_eq!(settings.get_max_threads()?, 3);

        // A `[query.settings]` config value shadows the global value.
        settings.apply_change(key.to_string(), change(ScopeLevel::Global, 2));
        assert_eq!(settings.get_max_threads()?, 3);
        assert!(!settings.changes.contains_key(key));
        let item = settings.into_iter().find(|item| item.name == key).unwrap();
        assert_eq!(item.level, ScopeLevel::Local);
        assert_eq!(item.user_value, UserSettingValue::UInt64(3));

        // The session value shadows the config value, unset restores it.
        settings.set_setting(key.to_string(), "5".to_string())?;
        assert_eq!(settings.get_max_threads()?, 5);
        settings.unset_setting(key);
        assert_eq!(settings.get_max_threads()?, 3);
        Ok(())
    }

    #[test]
    fn test_reload_forgets_dropped_global_values() -> Result<()> {
        let global = |name: &str, value: u64| UserSetting {
            name: name.to_string(),
            value: UserSettingValue::UInt64(value),
        };
        let settings = settings_with_configs(HashMap::new());
        settings.apply_global_changes(vec![
            global("max_threads", 2),
            global("max_block_size", 1024),
        ])?;
        settings.set_setting("max_block_size".to_string(), "2048".to_string())?;
        assert_eq!(settings.get_max_threads()?, 2);

        // Another session dropped both global values.
        settings.apply_global_changes(vec![])?;
        assert_eq!(
            settings.get_max_threads()?,
            DefaultSettings::try_get_u64("max_threads")?
        );
        // The session value is kept.
        assert_eq!(settings.get_max_block_size()?, 2048);
        Ok(())
    }

    /// A global value this version cannot read, such as a fraction or a value out
    /// of the range written by a newer version, is skipped: the others still apply,
    /// and the session starts.
    #[test]
    fn test_unreadable_global_values_are_skipped() -> Result<()> {
        let global = |name: &str, value: UserSettingValue| UserSetting {
            name: name.to_string(),
            value,
        };
        let string = |v: &str| UserSettingValue::String(v.to_string());
        let settings = settings_with_configs(HashMap::new());
        settings.apply_global_changes(vec![
            global("max_threads", string("abc")),
            global("max_block_size", UserSettingValue::UInt64(1024)),
            global("vector_refine_factor", string("1.5")),
        ])?;
        assert_eq!(
            settings.get_max_threads()?,
            DefaultSettings::try_get_u64("max_threads")?
        );
        assert_eq!(settings.get_max_block_size()?, 1024);
        assert_eq!(settings.get_vector_refine_factor()?, 1.5);

        settings.apply_global_changes(vec![global("vector_refine_factor", string("17"))])?;
        assert_eq!(settings.get_vector_refine_factor()?, 2.0);
        Ok(())
    }

    #[test]
    fn test_unset_setting_keeps_global_value() -> Result<()> {
        let key = "max_threads";
        let settings = settings_with_configs(HashMap::new());
        settings.apply_change(key.to_string(), change(ScopeLevel::Global, 2));

        // No session value to remove.
        settings.unset_setting(key);
        assert_eq!(settings.get_max_threads()?, 2);
        Ok(())
    }

    #[test]
    fn test_global_license_overrides_config_license() -> Result<()> {
        let key = "enterprise_license";
        let license = |level, value: &str| ChangeValue {
            level,
            value: UserSettingValue::String(value.to_string()),
        };
        let effective = |settings: &Settings| -> Result<String> {
            Ok(settings.changes.get(key).unwrap().value.as_string())
        };

        let settings = settings_with_configs(HashMap::new());
        settings.apply_change(key.to_string(), license(ScopeLevel::Local, "config"));
        settings.apply_change(key.to_string(), license(ScopeLevel::Global, "global"));
        assert_eq!(effective(&settings)?, "global");
        settings.apply_change(key.to_string(), license(ScopeLevel::Local, "config"));
        assert_eq!(effective(&settings)?, "global");

        let configs = HashMap::from([(
            key.to_string(),
            UserSettingValue::String("config".to_string()),
        )]);
        let settings = settings_with_configs(configs);
        settings.apply_change(key.to_string(), license(ScopeLevel::Global, "global"));
        assert_eq!(effective(&settings)?, "global");
        Ok(())
    }

    #[test]
    fn test_normalize_config_settings() -> Result<()> {
        let string = |v: &str| UserSettingValue::String(v.to_string());
        let configs = Settings::normalize_config_settings(HashMap::from([
            // A numeric setting given as a string, as an environment variable does.
            ("max_threads".to_string(), string("8")),
            // A numeric setting already typed, as a TOML integer is.
            (
                "max_storage_io_requests".to_string(),
                UserSettingValue::UInt64(64),
            ),
            // A string setting stays a string, even when it looks numeric.
            ("timezone".to_string(), string("Asia/Shanghai")),
            ("enterprise_license".to_string(), string("123")),
            // Not convertible, or out of the range of the setting: dropped.
            ("max_memory_usage".to_string(), string("abc")),
            ("max_block_size".to_string(), string("0")),
            // Not a setting: left untouched.
            ("max".to_string(), string("")),
        ]));

        assert_eq!(configs["max_threads"], UserSettingValue::UInt64(8));
        assert_eq!(
            configs["max_storage_io_requests"],
            UserSettingValue::UInt64(64)
        );
        assert_eq!(configs["timezone"], string("Asia/Shanghai"));
        assert_eq!(configs["enterprise_license"], string("123"));
        assert!(!configs.contains_key("max_memory_usage"));
        assert!(!configs.contains_key("max_block_size"));
        assert_eq!(configs["max"], string(""));

        let settings = settings_with_configs(configs);
        assert_eq!(settings.get_max_threads()?, 8);

        // A decimal setting is checked as `SET` checks it: a whole number becomes
        // UInt64 and a fraction a string; out of the range or not a number, dropped.
        for (value, expected) in [
            ("2", Some(UserSettingValue::UInt64(2))),
            ("2.0", Some(UserSettingValue::UInt64(2))),
            ("1.5", Some(string("1.5"))),
            ("abc", None),
            ("17", None),
            ("0.5", None),
            ("inf", None),
        ] {
            let key = "vector_refine_factor".to_string();
            let configs =
                Settings::normalize_config_settings(HashMap::from([(key.clone(), string(value))]));
            assert_eq!(configs.get(&key), expected.as_ref(), "{value}");
        }
        Ok(())
    }

    #[test]
    fn test_http_handler_result_timeout_secs_layer_precedence() -> Result<()> {
        let key = "http_handler_result_timeout_secs";
        let timeout = |level, secs| ChangeValue {
            level,
            value: UserSettingValue::UInt64(secs),
        };

        // Fallback default when neither changes nor [query.settings] configs are present.
        let settings = settings_with_configs(HashMap::new());
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 60);
        assert_eq!(settings.get_http_handler_nonzero_result_timeout_secs()?, 60);

        // Global setting overrides the fallback default; global 0 is skipped by nonzero lookup.
        settings.apply_change(key.to_string(), timeout(ScopeLevel::Global, 120));
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 120);
        assert_eq!(
            settings.get_http_handler_nonzero_result_timeout_secs()?,
            120
        );
        settings.apply_change(key.to_string(), timeout(ScopeLevel::Global, 0));
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 0);
        assert_eq!(settings.get_http_handler_nonzero_result_timeout_secs()?, 60);

        // [query.settings] config takes precedence over global, and session overrides config.
        let configs = HashMap::from([(key.to_string(), UserSettingValue::UInt64(300))]);
        let settings = settings_with_configs(configs);
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 300);
        assert_eq!(
            settings.get_http_handler_nonzero_result_timeout_secs()?,
            300
        );
        settings.apply_change(key.to_string(), timeout(ScopeLevel::Global, 120));
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 300);
        assert_eq!(
            settings.get_http_handler_nonzero_result_timeout_secs()?,
            300
        );
        settings.apply_change(key.to_string(), timeout(ScopeLevel::Session, 3600));
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 3600);

        // [query.settings] config = 0 is also skipped by the nonzero baseline lookup.
        let zero_configs = HashMap::from([(key.to_string(), UserSettingValue::UInt64(0))]);
        let settings = settings_with_configs(zero_configs);
        assert_eq!(settings.get_http_handler_result_timeout_secs()?, 0);
        assert_eq!(settings.get_http_handler_nonzero_result_timeout_secs()?, 60);
        Ok(())
    }
}
