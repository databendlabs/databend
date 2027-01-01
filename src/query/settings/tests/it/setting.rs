// Copyright 2022 Datafuse Labs.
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

use databend_common_config::GlobalConfig;
use databend_common_config::InnerConfig;
use databend_common_config::default_server_memory_limit;
use databend_common_io::prelude::HttpHandlerDataFormat;
use databend_common_meta_app::principal::UserSettingValue;
use databend_common_meta_app::tenant::Tenant;
use databend_common_settings::SettingRange;
use databend_common_settings::Settings;
use databend_common_version::BUILD_INFO;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_set_vector_refine_factor() {
    let settings = Settings::create(Tenant::new_literal("test"));
    assert_eq!(settings.get_vector_refine_factor().unwrap(), 2.0);

    let stored = |settings: &Settings| {
        settings
            .into_iter()
            .find(|item| item.name == "vector_refine_factor")
            .unwrap()
            .user_value
    };
    for (value, expect) in [
        ("1.5", 1.5),
        ("3", 3.0),
        ("2.0", 2.0),
        (" 0 ", 0.0),
        ("1", 1.0),
        ("16", 16.0),
    ] {
        settings
            .set_setting("vector_refine_factor".to_string(), value.to_string())
            .unwrap();
        assert_eq!(settings.get_vector_refine_factor().unwrap(), expect);
        // A whole number is stored as UInt64, which older nodes read.
        let expect_stored = if expect.fract() == 0.0 {
            UserSettingValue::UInt64(expect as u64)
        } else {
            UserSettingValue::String(value.trim().to_string())
        };
        assert_eq!(stored(&settings), expect_stored, "{value}");
    }

    for value in ["0.1", "0.5", "0.999", "17", "-1", "nan", "abc"] {
        let result = settings.set_setting("vector_refine_factor".to_string(), value.to_string());
        assert!(result.is_err(), "{value} should be rejected");
    }
    let err = settings
        .set_setting("vector_refine_factor".to_string(), "0.5".to_string())
        .unwrap_err();
    assert!(err.message().contains("0 or [1, 16]"), "{err}");
    // A rejected value leaves the last one.
    assert_eq!(settings.get_vector_refine_factor().unwrap(), 16.0);
}

/// Older nodes read a global value of `vector_refine_factor` as an integer and
/// fail to start sessions on a fraction: a fraction is session or query only.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_set_global_fractional_vector_refine_factor() {
    let settings = Settings::create(Tenant::new_literal("test"));
    let err = settings
        .set_global_setting("vector_refine_factor".to_string(), "1.5".to_string())
        .await
        .unwrap_err();
    assert!(
        err.message()
            .contains("only allowed for a session or a query"),
        "{err}"
    );
    settings
        .set_setting("vector_refine_factor".to_string(), "1.5".to_string())
        .unwrap();
    assert_eq!(settings.get_vector_refine_factor().unwrap(), 1.5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_set_settings() {
    let settings = Settings::create(Tenant::new_literal("test"));
    // Number range.
    {
        settings.set_max_threads(2).unwrap();

        let result = settings.set_max_threads(1025);
        let expect = "WrongValueForVariable. Code: 2803, Text = max_threads: Value 1025 is not within the range [1, 1024].";
        assert_eq!(expect, format!("{}", result.unwrap_err()));
    }

    // Number range.
    {
        {
            // Ok with float.
            settings
                .set_setting("max_memory_usage".to_string(), "1610612736.0".to_string())
                .unwrap();

            // Range than u64.
            let result = settings.set_setting(
                "max_memory_usage".to_string(),
                "161061273600000000000000000000000000000000000000000000000".to_string(),
            );
            let expect = "WrongValueForVariable. Code: 2803, Text = 161061273600000000000000000000000000000000000000000000000 is not a valid integer value.";
            assert_eq!(expect, format!("{}", result.unwrap_err()));

            // Range with neg.
            let result = settings.set_setting("max_memory_usage".to_string(), "-1".to_string());
            let expect =
                "WrongValueForVariable. Code: 2803, Text = -1 is not a valid integer value.";
            assert_eq!(expect, format!("{}", result.unwrap_err()));
        }

        {
            // Ok
            settings
                .set_setting("enable_table_lock".to_string(), "1".to_string())
                .unwrap();
            // Ok
            settings
                .set_setting("enable_table_lock".to_string(), "0".to_string())
                .unwrap();

            // Ok with float.
            settings
                .set_setting("enable_table_lock".to_string(), "1.0".to_string())
                .unwrap();

            // Error
            let result = settings.set_setting("enable_table_lock".to_string(), "3".to_string());
            let expect =
                "WrongValueForVariable. Code: 2803, Text = Value 3 is not within the range [0, 1].";
            assert_eq!(expect, format!("{}", result.unwrap_err()));

            // Error
            let result = settings.set_setting("enable_table_lock".to_string(), "xx".to_string());
            let expect =
                "WrongValueForVariable. Code: 2803, Text = xx is not a valid integer value.";
            assert_eq!(expect, format!("{}", result.unwrap_err()));
        }

        {
            settings
                .set_setting(
                    "inlist_runtime_bloom_prune_threshold".to_string(),
                    "10".to_string(),
                )
                .unwrap();
            assert_eq!(
                settings.get_inlist_runtime_bloom_prune_threshold().unwrap(),
                10
            );
        }

        {
            assert!(settings.get_enable_top_n().unwrap());
            settings
                .set_setting("enable_top_n".to_string(), "0".to_string())
                .unwrap();
            assert!(!settings.get_enable_top_n().unwrap());
            settings
                .set_setting("enable_top_n".to_string(), "1".to_string())
                .unwrap();
            assert!(settings.get_enable_top_n().unwrap());

            let result = settings.set_setting("enable_top_n".to_string(), "2".to_string());
            let expect =
                "WrongValueForVariable. Code: 2803, Text = Value 2 is not within the range [0, 1].";
            assert_eq!(expect, format!("{}", result.unwrap_err()));
        }

        {
            assert!(settings.get_grouping_sets_to_union().unwrap());
            assert!(settings.get_enable_cascading_grouping_sets().unwrap());
            for name in ["grouping_sets_to_union", "enable_cascading_grouping_sets"] {
                settings
                    .set_setting(name.to_string(), "0".to_string())
                    .unwrap();
            }
            assert!(!settings.get_grouping_sets_to_union().unwrap());
            assert!(!settings.get_enable_cascading_grouping_sets().unwrap());
        }

        {
            assert!(!settings.get_enable_spatial_join().unwrap());
            assert_eq!(
                settings.get_spatial_join_max_build_rows().unwrap(),
                1_000_000
            );
            settings
                .set_setting("enable_spatial_join".to_string(), "1".to_string())
                .unwrap();
            assert!(settings.get_enable_spatial_join().unwrap());

            let result = settings.set_setting("enable_spatial_join".to_string(), "2".to_string());
            let expect =
                "WrongValueForVariable. Code: 2803, Text = Value 2 is not within the range [0, 1].";
            assert_eq!(expect, format!("{}", result.unwrap_err()));
        }

        {
            settings
                .set_setting(
                    "prewhere_selectivity_threshold".to_string(),
                    "80".to_string(),
                )
                .unwrap();
            assert_eq!(settings.get_prewhere_selectivity_threshold().unwrap(), 80);

            settings
                .set_setting(
                    "prewhere_selectivity_threshold".to_string(),
                    "0".to_string(),
                )
                .unwrap();
            assert_eq!(settings.get_prewhere_selectivity_threshold().unwrap(), 0);

            let result = settings.set_setting(
                "prewhere_selectivity_threshold".to_string(),
                "101".to_string(),
            );
            let expect = "WrongValueForVariable. Code: 2803, Text = Value 101 is not within the range [0, 100].";
            assert_eq!(expect, format!("{}", result.unwrap_err()));
        }
    }

    // String out of range.
    {
        // Ok
        settings
            .set_setting("query_flight_compression".to_string(), "LZ4".to_string())
            .unwrap();

        // Ok
        settings
            .set_setting("query_flight_compression".to_string(), "lz4".to_string())
            .unwrap();

        // Error
        let result = settings.set_setting("query_flight_compression".to_string(), "xx".to_string());
        let expect = "WrongValueForVariable. Code: 2803, Text = Value xx is not within the allowed values [\"None\", \"LZ4\", \"ZSTD\"].";
        assert_eq!(expect, format!("{}", result.unwrap_err()));
    }

    // Number Range
    {
        // Ok
        settings
            .set_setting("short_sql_max_length".to_string(), "1000".to_string())
            .unwrap();

        // Range 1024*1024
        let result =
            settings.set_setting("short_sql_max_length".to_string(), "1048577".to_string());
        let expect = "WrongValueForVariable. Code: 2803, Text = Value 1048577 is not within the range [1, 1048576].";
        assert_eq!(expect, format!("{}", result.unwrap_err()));

        // Range 1
        let result = settings.set_setting("short_sql_max_length".to_string(), "0".to_string());
        let expect = "WrongValueForVariable. Code: 2803, Text = Value 0 is not within the range [1, 1048576].";
        assert_eq!(expect, format!("{}", result.unwrap_err()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_set_global_settings() {
    let settings = Settings::create(Tenant::new_literal("test"));
    let result = settings
        .set_global_setting(
            "query_flight_compression_notfound".to_string(),
            "xx".to_string(),
        )
        .await;
    let expect = "UnknownVariable. Code: 2801, Text = Unknown variable: \"query_flight_compression_notfound\".";
    assert_eq!(expect, format!("{}", result.unwrap_err()));
}

#[test]
fn test_deduplicate_label_is_not_a_setting() {
    let settings = Settings::create(Tenant::new_literal("test"));
    let err = settings
        .set_setting("deduplicate_label".to_string(), "legacy".to_string())
        .unwrap_err();
    assert_eq!(
        err.code(),
        databend_common_exception::ErrorCode::UNKNOWN_VARIABLE
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_set_data_retention_time_in_days() {
    // Init.
    let thread_name = std::thread::current().name().unwrap().to_string();
    databend_common_base::base::GlobalInstance::init_testing(&thread_name);

    // Init with default.
    {
        GlobalConfig::init(&InnerConfig::default(), &BUILD_INFO).unwrap();
    }

    let settings = Settings::create(Tenant::new_literal("test"));

    // Default.
    {
        let actual = settings.get_data_retention_time_in_days().unwrap();
        assert_eq!(actual, 1);
    }

    // Ok, 90.
    {
        settings
            .set_setting("data_retention_time_in_days".to_string(), "90".to_string())
            .unwrap();

        let actual = settings.get_data_retention_time_in_days().unwrap();
        assert_eq!(actual, 90);
    }

    // Ok, 0.
    {
        settings
            .set_setting("data_retention_time_in_days".to_string(), "0".to_string())
            .unwrap();

        let actual = settings.get_data_retention_time_in_days().unwrap();
        assert_eq!(actual, 0);
    }

    // Out of range.
    {
        let result =
            settings.set_setting("data_retention_time_in_days".to_string(), "91".to_string());
        let expect =
            "WrongValueForVariable. Code: 2803, Text = Value 91 is not within the range [0, 90].";

        assert_eq!(expect, format!("{}", result.unwrap_err()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_set_data_retention_time_in_days_from_config() {
    // Init.
    let thread_name = std::thread::current().name().unwrap().to_string();
    databend_common_base::base::GlobalInstance::init_testing(&thread_name);

    // Change default value.
    {
        let mut conf = InnerConfig::default();
        conf.query.common.data_retention_time_in_days_max = 33;
        GlobalConfig::init(&conf, &BUILD_INFO).unwrap();
    }

    let settings = Settings::create(Tenant::new_literal("test"));

    // Ok, 0.
    {
        settings
            .set_setting("data_retention_time_in_days".to_string(), "33".to_string())
            .unwrap();

        let actual = settings.get_data_retention_time_in_days().unwrap();
        assert_eq!(actual, 33);
    }

    // Out of range.
    {
        let result =
            settings.set_setting("data_retention_time_in_days".to_string(), "34".to_string());
        let expect =
            "WrongValueForVariable. Code: 2803, Text = Value 34 is not within the range [0, 33].";

        assert_eq!(expect, format!("{}", result.unwrap_err()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_flight_keep_alive_settings() {
    let settings = Settings::create(Tenant::new_literal("test"));

    let params = settings.get_flight_keep_alive_params().unwrap();
    assert!(params.is_disabled());

    settings
        .set_setting(
            "flight_client_keep_alive_time_secs".to_string(),
            "15".to_string(),
        )
        .unwrap();
    settings
        .set_setting(
            "flight_client_keep_alive_interval_secs".to_string(),
            "5".to_string(),
        )
        .unwrap();
    settings
        .set_setting(
            "flight_client_keep_alive_retries".to_string(),
            "3".to_string(),
        )
        .unwrap();

    let params = settings.get_flight_keep_alive_params().unwrap();
    assert_eq!(params.time.unwrap().as_secs(), 15);
    assert_eq!(params.interval.unwrap().as_secs(), 5);
    assert_eq!(params.retries.unwrap(), 3);

    // Values larger than u32::MAX should trigger an error when read.
    settings
        .set_setting(
            "flight_client_keep_alive_retries".to_string(),
            (u32::MAX as u64 + 1).to_string(),
        )
        .unwrap();
    let err = settings.get_flight_keep_alive_params().unwrap_err();
    assert!(
        err.to_string()
            .contains("flight_client_keep_alive_retries must be less than or equal to u32::MAX")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_flight_query_leak_timeout_setting() {
    let settings = Settings::create(Tenant::new_literal("test"));

    // Default keeps the historical hard-coded 180 seconds.
    assert_eq!(settings.get_flight_query_leak_timeout_secs().unwrap(), 180);

    settings
        .set_setting(
            "flight_query_leak_timeout_secs".to_string(),
            "1800".to_string(),
        )
        .unwrap();
    assert_eq!(settings.get_flight_query_leak_timeout_secs().unwrap(), 1800);

    // 0 would remove leaked queries immediately, so it is rejected.
    let result = settings.set_setting(
        "flight_query_leak_timeout_secs".to_string(),
        "0".to_string(),
    );
    assert!(result.is_err());
}

/// `queries_queue_retry_timeout` is in seconds, 300 by default: it takes its default and other
/// timeouts in seconds, not only 0 and 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_queries_queue_retry_timeout_setting() {
    let settings = Settings::create(Tenant::new_literal("test"));
    assert_eq!(settings.get_queries_queue_retry_timeout().unwrap(), 300);

    for secs in [0, 300, 86400] {
        settings
            .set_setting("queries_queue_retry_timeout".to_string(), secs.to_string())
            .unwrap();
        assert_eq!(settings.get_queries_queue_retry_timeout().unwrap(), secs);
    }
}

/// The default of every setting that has a range lies within that range. A default outside it
/// could not be set again, with `SET` or in the config file.
#[test]
fn test_setting_defaults_are_within_their_ranges() {
    let settings = Settings::create(Tenant::new_literal("test"));

    for item in settings.as_ref() {
        let Some(range) = &item.range else {
            continue;
        };
        let within = match (range, &item.default_value) {
            // A float range stores its values as strings.
            (SettingRange::Float { .. }, value) => range
                .parse_within_float_range(&value.as_string())
                .map(|_| ()),
            (_, UserSettingValue::UInt64(value)) => range.is_within_numeric_range(*value),
            (_, UserSettingValue::String(value)) => range.is_within_string_range(value).map(|_| ()),
        };
        if let Err(err) = within {
            panic!("the default of {} is outside its range: {}", item.name, err);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_http_json_result_mode_settings() {
    let settings = Settings::create(Tenant::new_literal("test"));

    assert_eq!(
        settings.get_http_json_result_mode().unwrap(),
        HttpHandlerDataFormat::Display
    );

    settings
        .set_setting("http_json_result_mode".to_string(), "driver".to_string())
        .unwrap();
    assert_eq!(
        settings.get_http_json_result_mode().unwrap(),
        HttpHandlerDataFormat::Driver
    );

    let result = settings.set_setting("http_json_result_mode".to_string(), "invalid".to_string());
    let expect = "WrongValueForVariable. Code: 2803, Text = Value invalid is not within the allowed values [\"display\", \"driver\"].";
    assert_eq!(expect, format!("{}", result.unwrap_err()));
}

/// With `max_server_memory_usage` 0 the `max_memory_usage` default, from which the spill
/// thresholds derive, is the limit the allocator enforces: 80% of the machine or the cgroup.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_max_memory_usage_default_is_server_memory_limit() {
    let thread_name = std::thread::current().name().unwrap().to_string();
    databend_common_base::base::GlobalInstance::init_testing(&thread_name);
    GlobalConfig::init(&InnerConfig::default(), &BUILD_INFO).unwrap();

    let settings = Settings::create(Tenant::new_literal("test"));
    assert_eq!(
        settings.get_max_memory_usage().unwrap(),
        default_server_memory_limit()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_heavy_hitter_cache_bytes() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let settings = Settings::create(Tenant::new_literal("test"));
    for (max_memory_usage, max_query_memory_usage, expect) in [
        (32 * GIB, 16 * GIB, GIB),
        (32 * GIB, 4 * GIB, GIB / 2),
        (4 * GIB, 16 * GIB, GIB / 2),
        // Zero means unlimited, not an empty cache.
        (0, 0, GIB),
        (0, 4 * GIB, GIB / 2),
    ] {
        for (name, value) in [
            ("max_memory_usage", max_memory_usage),
            ("max_query_memory_usage", max_query_memory_usage),
        ] {
            settings
                .set_setting(name.to_string(), value.to_string())
                .unwrap();
        }
        assert_eq!(settings.get_heavy_hitter_cache_bytes().unwrap(), expect);
    }
}
