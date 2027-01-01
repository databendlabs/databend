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

/// Retired SQL settings that have been removed from `DefaultSettings` and `system.settings`
/// because they no longer have any runtime effect.
///
/// Kept in this list so legacy SQL scripts (`SET` / `SET GLOBAL` / `UNSET` / `CREATE TASK`)
/// and admin callers continue to succeed as silent no-ops without failing upgrades.
pub const RETIRED_SETTINGS: &[&str] = &[
    "collation",
    "dynamic_sample_time_budget_ms",
    "enable_aggregating_index_scan",
    "enable_backpressure_spiller",
    "enable_bloom_runtime_filter",
    "enable_distributed_compact",
    "enable_distributed_merge_into",
    "enable_distributed_recluster",
    "enable_dst_hour_fix",
    "enable_experimental_new_join",
    "enable_geo_create_table",
    "enable_hive_parquet_predict_pushdown",
    "enable_materialized_cte",
    "enable_new_copy_for_text_formats",
    "enable_range_recluster",
    "enable_recluster_multiway_merge",
    "enable_refresh_aggregating_index_after_write",
    "hive_parquet_chunk_size",
    "join_spilling_buffer_threshold_per_proc_mb",
    "join_spilling_partition_bits",
    "nested_loop_join_threshold",
    "recluster_depth_reduction",
    "storage_read_buffer_size",
    "use_parquet2",
];

/// Returns `true` if `name` is a retired setting that should be silently ignored.
pub fn is_retired_setting(name: &str) -> bool {
    RETIRED_SETTINGS
        .iter()
        .any(|retired| retired.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::RETIRED_SETTINGS;
    use super::is_retired_setting;
    use crate::DefaultSettings;

    #[test]
    fn test_retired_settings_sorted_and_absent_from_defaults() {
        assert!(RETIRED_SETTINGS.windows(2).all(|w| w[0] < w[1]));
        let defaults = DefaultSettings::instance().unwrap();
        for &name in RETIRED_SETTINGS {
            assert!(
                !defaults.settings.contains_key(name),
                "retired setting {name} must not remain in DefaultSettings"
            );
            assert!(is_retired_setting(name));
            assert!(is_retired_setting(&name.to_ascii_uppercase()));
        }
        assert!(!is_retired_setting("max_threads"));
    }
}
