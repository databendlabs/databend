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

use clap::Parser;
use databend_common_config::Config;

#[derive(Parser)]
struct Args {
    #[clap(flatten)]
    config: Config,
}

fn parse(args: &[&str]) -> Config {
    Args::try_parse_from(args).unwrap().config
}

/// `cache.disk.max_bytes` is unset unless configured, which sizes the disk cache from its file
/// system. A value from the file stays unless env or args set one, 0 included: the platform
/// turns the cache off with `CACHE_DISK_MAX_BYTES=0` whatever the file says.
#[test]
fn test_disk_max_bytes_is_unset_unless_configured() {
    let max_bytes = |config: &Config| config.cache.disk_cache_config.max_bytes;
    assert_eq!(max_bytes(&parse(&["databend-query"])), None);
    let flag = parse(&["databend-query", "--cache-disk-max-bytes", "0"]);
    assert_eq!(max_bytes(&flag), Some(0));

    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"[cache.disk]\nmax_bytes = 21474836480\n")
        .unwrap();
    let path = file.path().to_str().unwrap().to_string();
    let load = |env: Option<&str>| {
        temp_env::with_var("CACHE_DISK_MAX_BYTES", env, || {
            Config::load_with_config_file(&path).unwrap()
        })
    };
    assert_eq!(max_bytes(&load(None)), Some(21474836480));
    assert_eq!(max_bytes(&load(Some("0"))), Some(0));
    assert_eq!(max_bytes(&load(Some("512"))), Some(512));
    // Args leaving it unset keep the file's value.
    let merged = parse(&["databend-query"]).merge(&path).unwrap();
    assert_eq!(max_bytes(&merged), Some(21474836480));

    let unset = temp_env::with_var_unset("CACHE_DISK_MAX_BYTES", || {
        Config::load_with_config_file("").unwrap()
    });
    assert_eq!(max_bytes(&unset), None);
}

/// The disk pool ratios share their field names with the memory pool ratios under `[cache]`:
/// each is read from its own flag and its own TOML table.
#[test]
fn test_disk_pool_ratios_are_separate_from_memory_pool_ratios() {
    let config = parse(&[
        "databend-query",
        "--cache-meta-max-ratio",
        "7",
        "--cache-disk-meta-max-ratio",
        "3",
        "--cache-disk-index-max-ratio",
        "0",
        "--cache-disk-data-max-ratio",
        "5",
    ]);
    assert_eq!(config.cache.meta_max_ratio, 7);
    assert_eq!(
        (
            config.cache.disk_cache_config.meta_max_ratio,
            config.cache.disk_cache_config.index_max_ratio,
            config.cache.disk_cache_config.data_max_ratio,
        ),
        (3, 0, 5)
    );

    let conf = r#"
[cache]
meta_max_ratio = 9

[cache.disk]
meta_max_ratio = 1
data_max_ratio = 2
"#;
    let from_file: Config = toml::from_str(conf).unwrap();
    assert_eq!(from_file.cache.meta_max_ratio, 9);
    let disk = &from_file.cache.disk_cache_config;
    // Unset ratios keep their defaults.
    assert_eq!(
        (
            disk.meta_max_ratio,
            disk.index_max_ratio,
            disk.data_max_ratio
        ),
        (1, 20, 2)
    );
}

/// The disk cache writer settings are read from their flags and from `[cache.disk]`; unset
/// ones keep their defaults.
#[test]
fn test_disk_writer_settings() {
    let config = parse(&[
        "databend-query",
        "--cache-disk-queue-bytes",
        "1048576",
        "--cache-disk-queue-wait-ms",
        "0",
        "--cache-disk-watermark-ratio",
        "80",
        "--cache-disk-writer-threads",
        "8",
    ]);
    let disk = &config.cache.disk_cache_config;
    assert_eq!(
        (
            disk.queue_bytes,
            disk.queue_wait_ms,
            disk.watermark_ratio,
            disk.writer_threads
        ),
        (1048576, 0, 80, 8)
    );

    let conf = r#"
[cache.disk]
queue_bytes = 536870912
watermark_ratio = 95
"#;
    let from_file: Config = toml::from_str(conf).unwrap();
    let disk = &from_file.cache.disk_cache_config;
    assert_eq!(
        (
            disk.queue_bytes,
            disk.queue_wait_ms,
            disk.watermark_ratio,
            disk.writer_threads
        ),
        (536870912, 50, 95, 4)
    );
}

#[test]
fn test_retired_cli_toml_and_env_configs_do_not_error() {
    use databend_common_config::InnerConfig;
    use databend_common_config::RetiredCliArgs;

    #[derive(Parser)]
    struct CliWithRetired {
        #[clap(flatten)]
        config: Config,
        #[clap(flatten)]
        retired: RetiredCliArgs,
    }

    let parsed = CliWithRetired::try_parse_from([
        "databend-query",
        "--share-endpoint-address",
        "http://127.0.0.1:8080",
        "--share-endpoint-auth-token-file=/tmp/token",
        "--internal-merge-on-read-mutation",
        "--max-cached-queries-profiles=50",
        "--table-disk-cache-mb-size=1024",
        "--table-meta-cache-enabled=true",
        "--table-cache-block-meta-count=100",
        "--table-memory-cache-mb-size=512",
        "--table-disk-cache-root=/tmp/cache",
        "--table-cache-snapshot-count=256",
        "--table-cache-statistic-count=256",
        "--table-cache-segment-count=256",
        "--table-cache-bloom-index-meta-count=3000",
        "--table-cache-bloom-index-filter-count=1000",
        "--table-cache-bloom-index-data-bytes=1024",
        "--materialized-cte-spilling-disk-quota-ratio=60",
        "--window-partition-spilling-disk-quota-ratio=20",
        "--cache-block-meta-count=0",
        "--cache-enable-table-bloom-index-cache",
        "--cache-table-bloom-index-filter-count=0",
        "--cache-data-cache-in-memory-bytes=0",
        "--cache-table-meta-segment-count=100",
        "--cache-data-cache-population-queue-size=16",
        "--disk-cache-table-bloom-index-meta-size=1024",
        "--disk-cache-table-bloom-index-data-size=1024",
        "--disk-cache-inverted-index-meta-size=1024",
        "--disk-cache-inverted-index-lookup-size=1024",
        "--disk-cache-inverted-index-payload-size=1024",
        "--disk-cache-vector-index-meta-size=1024",
        "--disk-cache-vector-index-data-size=1024",
        "--disk-cache-spatial-index-meta-size=1024",
        "--disk-cache-spatial-index-data-size=1024",
        "--disk-cache-virtual-column-meta-size=1024",
        "--http-handler-tls-server-root-ca-cert=/tmp/ca.pem",
        "--api-tls-server-root-ca-cert=/tmp/ca.pem",
        "--storage-hdfs-name-node=hdfs://127.0.0.1:9000",
        "--storage-hdfs-root=/data",
        "--hive-meta-store-address=127.0.0.1:9083",
        "--hive-thrift-protocol=binary",
        "--table-hook-mode=async",
    ])
    .expect("retired CLI flags must parse cleanly without error");
    parsed.retired.warn_if_present();

    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(
        br#"
[query]
share_endpoint_address = "http://127.0.0.1:8080"
share_endpoint_auth_token_file = "/tmp/token"
http_handler_tls_server_root_ca_cert = "/tmp/ca.pem"
api_tls_server_root_ca_cert = "/tmp/ca.pem"
internal_merge_on_read_mutation = true
max_cached_queries_profiles = 50
table_disk_cache_mb_size = 1024
table_meta_cache_enabled = true
table_hook_mode = "async"
parquet_fast_read_bytes = 52428800
max_storage_io_requests = 64

[log]
log_level = "INFO"
log_dir = "/tmp/logs"
query_enabled = true
log_query_enabled = true

[log.file]
prefix_filter = "databend"

[meta]
endpoints = ["127.0.0.1:9191"]
meta_username = "root"
meta_password = "secret"
meta_client_timeout_in_second = 4

[storage]
type = "s3"
storage_type = "s3"
storage_num_cpus = 4

[storage.hdfs]
name_node = "hdfs://127.0.0.1:9000"
root = "/data"

[catalog]
address = "127.0.0.1:9083"
meta_store_address = "127.0.0.1:9083"
protocol = "binary"

[catalogs.my_hive]
type = "hive"
address = "127.0.0.1:9083"
protocol = "binary"

[cache]
block_meta_count = 0
enable_table_bloom_index_cache = false
table_bloom_index_filter_count = 1024
data_cache_in_memory_bytes = 0
table_meta_segment_count = 100
table_data_cache_population_queue_size = 16
disk_cache_table_bloom_index_meta_size = 1024
disk_cache_virtual_column_meta_size = 1024

[spill]
materialized_cte_spilling_disk_quota_ratio = 60
window_partition_spilling_disk_quota_ratio = 20
"#,
    )
    .unwrap();
    let path = file.path().to_str().unwrap();
    let loaded = parsed
        .config
        .merge(path)
        .expect("retired TOML fields must be ignored without error");
    let _inner: InnerConfig = loaded
        .try_into()
        .expect("conversion to InnerConfig must succeed without error");
}
