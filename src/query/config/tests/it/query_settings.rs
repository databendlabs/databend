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

use std::io::Write;

use databend_common_config::Config;
use databend_common_config::InnerConfig;
use databend_common_meta_app::principal::UserSettingValue;

/// `QUERY_SETTINGS_<NAME>` fills `[query.settings]`. The environment carries every value
/// as a string; `Settings` converts it to the type the setting declares.
#[test]
fn test_query_settings_from_env() {
    let config = temp_env::with_vars(
        [
            ("QUERY_SETTINGS_MAX_THREADS", Some("8")),
            ("QUERY_SETTINGS_TIMEZONE", Some("Asia/Shanghai")),
            ("STORAGE_TYPE", Some("memory")),
        ],
        || Config::load_with_config_file(""),
    )
    .unwrap();

    let config: InnerConfig = config.try_into().unwrap();
    let settings = &config.query.settings;
    assert_eq!(
        settings.get("max_threads"),
        Some(&UserSettingValue::String("8".to_string()))
    );
    assert_eq!(
        settings.get("timezone"),
        Some(&UserSettingValue::String("Asia/Shanghai".to_string()))
    );
}

/// `[query.settings]` in the config file and `QUERY_SETTINGS_<NAME>` merge per setting,
/// and the environment wins when both set the same one.
#[test]
fn test_query_settings_from_file_and_env() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"[query.settings]\nmax_threads = 4\ntimezone = \"UTC\"\n")
        .unwrap();
    let path = file.path().to_str().unwrap().to_string();

    let config = temp_env::with_vars(
        [
            ("QUERY_SETTINGS_TIMEZONE", Some("Asia/Shanghai")),
            ("QUERY_SETTINGS_ENABLE_AUTO_MATERIALIZE_CTE", Some("0")),
            ("STORAGE_TYPE", Some("memory")),
        ],
        || Config::load_with_config_file(&path),
    )
    .unwrap();

    let config: InnerConfig = config.try_into().unwrap();
    let settings = &config.query.settings;
    assert_eq!(
        settings.get("max_threads"),
        Some(&UserSettingValue::UInt64(4))
    );
    assert_eq!(
        settings.get("timezone"),
        Some(&UserSettingValue::String("Asia/Shanghai".to_string()))
    );
    assert_eq!(
        settings.get("enable_auto_materialize_cte"),
        Some(&UserSettingValue::String("0".to_string()))
    );
}
