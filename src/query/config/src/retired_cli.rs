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

use clap::Args;

/// Retired CLI options kept hidden on the outer binary `Cmd` parser so existing deployment
/// manifests or scripts passing removed `--flags` continue to start without error.
///
/// These fields are intentionally separate from [`crate::Config`] and [`crate::InnerConfig`],
/// so they never pollute `system.configs` or runtime state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Args)]
pub struct RetiredCliArgs {
    #[clap(long, hide = true, value_name = "VALUE")]
    pub share_endpoint_address: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub share_endpoint_auth_token_file: Option<String>,

    #[clap(
        long,
        hide = true,
        value_name = "VALUE",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true"
    )]
    pub internal_merge_on_read_mutation: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub max_cached_queries_profiles: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_disk_cache_mb_size: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_meta_cache_enabled: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_block_meta_count: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_memory_cache_mb_size: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_disk_cache_root: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_snapshot_count: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_statistic_count: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_segment_count: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_bloom_index_meta_count: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_bloom_index_filter_count: Option<String>,

    #[clap(long, hide = true, value_name = "VALUE")]
    pub table_cache_bloom_index_data_bytes: Option<String>,

    #[clap(long, hide = true, value_name = "PERCENT")]
    pub materialized_cte_spilling_disk_quota_ratio: Option<String>,

    #[clap(long, hide = true, value_name = "PERCENT")]
    pub window_partition_spilling_disk_quota_ratio: Option<String>,

    #[clap(long = "cache-block-meta-count", hide = true, value_name = "VALUE")]
    pub cache_block_meta_count: Option<String>,

    #[clap(
        long = "cache-enable-table-bloom-index-cache",
        hide = true,
        value_name = "VALUE",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true"
    )]
    pub cache_enable_table_bloom_index_cache: Option<String>,

    #[clap(
        long = "cache-table-bloom-index-filter-count",
        hide = true,
        value_name = "VALUE"
    )]
    pub cache_table_bloom_index_filter_count: Option<String>,

    #[clap(
        long = "cache-data-cache-in-memory-bytes",
        hide = true,
        value_name = "VALUE"
    )]
    pub cache_data_cache_in_memory_bytes: Option<String>,

    #[clap(
        long = "cache-table-meta-segment-count",
        hide = true,
        value_name = "VALUE"
    )]
    pub cache_table_meta_segment_count: Option<String>,

    #[clap(
        long = "cache-data-cache-population-queue-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub cache_data_cache_population_queue_size: Option<String>,

    #[clap(
        long = "disk-cache-table-bloom-index-meta-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_table_bloom_index_meta_size: Option<String>,

    #[clap(
        long = "disk-cache-table-bloom-index-data-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_table_bloom_index_data_size: Option<String>,

    #[clap(
        long = "disk-cache-inverted-index-meta-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_inverted_index_meta_size: Option<String>,

    #[clap(
        long = "disk-cache-inverted-index-lookup-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_inverted_index_lookup_size: Option<String>,

    #[clap(
        long = "disk-cache-inverted-index-payload-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_inverted_index_payload_size: Option<String>,

    #[clap(
        long = "disk-cache-vector-index-meta-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_vector_index_meta_size: Option<String>,

    #[clap(
        long = "disk-cache-vector-index-data-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_vector_index_data_size: Option<String>,

    #[clap(
        long = "disk-cache-spatial-index-meta-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_spatial_index_meta_size: Option<String>,

    #[clap(
        long = "disk-cache-spatial-index-data-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_spatial_index_data_size: Option<String>,

    #[clap(
        long = "disk-cache-virtual-column-meta-size",
        hide = true,
        value_name = "VALUE"
    )]
    pub disk_cache_virtual_column_meta_size: Option<String>,

    #[clap(
        long = "http-handler-tls-server-root-ca-cert",
        hide = true,
        value_name = "VALUE"
    )]
    pub http_handler_tls_server_root_ca_cert: Option<String>,

    #[clap(
        long = "api-tls-server-root-ca-cert",
        hide = true,
        value_name = "VALUE"
    )]
    pub api_tls_server_root_ca_cert: Option<String>,

    #[clap(long = "storage-hdfs-name-node", hide = true, value_name = "VALUE")]
    pub storage_hdfs_name_node: Option<String>,

    #[clap(long = "storage-hdfs-root", hide = true, value_name = "VALUE")]
    pub storage_hdfs_root: Option<String>,

    #[clap(long = "hive-meta-store-address", hide = true, value_name = "VALUE")]
    pub hive_meta_store_address: Option<String>,

    #[clap(long = "hive-thrift-protocol", hide = true, value_name = "VALUE")]
    pub hive_thrift_protocol: Option<String>,

    /// Post-write maintenance of persistent tables always runs in the background now.
    #[clap(long = "table-hook-mode", hide = true, value_name = "VALUE")]
    pub table_hook_mode: Option<String>,
}

impl RetiredCliArgs {
    pub fn warn_if_present(&self) {
        let entries = [
            ("--share-endpoint-address", &self.share_endpoint_address),
            (
                "--share-endpoint-auth-token-file",
                &self.share_endpoint_auth_token_file,
            ),
            (
                "--internal-merge-on-read-mutation",
                &self.internal_merge_on_read_mutation,
            ),
            (
                "--max-cached-queries-profiles",
                &self.max_cached_queries_profiles,
            ),
            ("--table-disk-cache-mb-size", &self.table_disk_cache_mb_size),
            ("--table-meta-cache-enabled", &self.table_meta_cache_enabled),
            (
                "--table-cache-block-meta-count",
                &self.table_cache_block_meta_count,
            ),
            (
                "--table-memory-cache-mb-size",
                &self.table_memory_cache_mb_size,
            ),
            ("--table-disk-cache-root", &self.table_disk_cache_root),
            (
                "--table-cache-snapshot-count",
                &self.table_cache_snapshot_count,
            ),
            (
                "--table-cache-statistic-count",
                &self.table_cache_statistic_count,
            ),
            (
                "--table-cache-segment-count",
                &self.table_cache_segment_count,
            ),
            (
                "--table-cache-bloom-index-meta-count",
                &self.table_cache_bloom_index_meta_count,
            ),
            (
                "--table-cache-bloom-index-filter-count",
                &self.table_cache_bloom_index_filter_count,
            ),
            (
                "--table-cache-bloom-index-data-bytes",
                &self.table_cache_bloom_index_data_bytes,
            ),
            (
                "--materialized-cte-spilling-disk-quota-ratio",
                &self.materialized_cte_spilling_disk_quota_ratio,
            ),
            (
                "--window-partition-spilling-disk-quota-ratio",
                &self.window_partition_spilling_disk_quota_ratio,
            ),
            ("--cache-block-meta-count", &self.cache_block_meta_count),
            (
                "--cache-enable-table-bloom-index-cache",
                &self.cache_enable_table_bloom_index_cache,
            ),
            (
                "--cache-table-bloom-index-filter-count",
                &self.cache_table_bloom_index_filter_count,
            ),
            (
                "--cache-data-cache-in-memory-bytes",
                &self.cache_data_cache_in_memory_bytes,
            ),
            (
                "--cache-table-meta-segment-count",
                &self.cache_table_meta_segment_count,
            ),
            (
                "--cache-data-cache-population-queue-size",
                &self.cache_data_cache_population_queue_size,
            ),
            (
                "--disk-cache-table-bloom-index-meta-size",
                &self.disk_cache_table_bloom_index_meta_size,
            ),
            (
                "--disk-cache-table-bloom-index-data-size",
                &self.disk_cache_table_bloom_index_data_size,
            ),
            (
                "--disk-cache-inverted-index-meta-size",
                &self.disk_cache_inverted_index_meta_size,
            ),
            (
                "--disk-cache-inverted-index-lookup-size",
                &self.disk_cache_inverted_index_lookup_size,
            ),
            (
                "--disk-cache-inverted-index-payload-size",
                &self.disk_cache_inverted_index_payload_size,
            ),
            (
                "--disk-cache-vector-index-meta-size",
                &self.disk_cache_vector_index_meta_size,
            ),
            (
                "--disk-cache-vector-index-data-size",
                &self.disk_cache_vector_index_data_size,
            ),
            (
                "--disk-cache-spatial-index-meta-size",
                &self.disk_cache_spatial_index_meta_size,
            ),
            (
                "--disk-cache-spatial-index-data-size",
                &self.disk_cache_spatial_index_data_size,
            ),
            (
                "--disk-cache-virtual-column-meta-size",
                &self.disk_cache_virtual_column_meta_size,
            ),
            (
                "--http-handler-tls-server-root-ca-cert",
                &self.http_handler_tls_server_root_ca_cert,
            ),
            (
                "--api-tls-server-root-ca-cert",
                &self.api_tls_server_root_ca_cert,
            ),
            ("--storage-hdfs-name-node", &self.storage_hdfs_name_node),
            ("--storage-hdfs-root", &self.storage_hdfs_root),
            ("--hive-meta-store-address", &self.hive_meta_store_address),
            ("--hive-thrift-protocol", &self.hive_thrift_protocol),
            ("--table-hook-mode", &self.table_hook_mode),
        ];

        for (flag, value) in entries {
            if value.is_some() {
                log::warn!("Ignoring retired CLI option {flag}");
            }
        }
    }
}
