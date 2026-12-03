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

use std::sync::LazyLock;

use databend_common_base::runtime::metrics::FamilyCounter;
use databend_common_base::runtime::metrics::FamilyGauge;
use databend_common_base::runtime::metrics::register_counter_family;
use databend_common_base::runtime::metrics::register_gauge_family;
use prometheus_client::encoding::EncodeLabelSet;

static CLUSTER_CLUSTER_HEARTBEAT_COUNT: LazyLock<FamilyCounter<Vec<(&'static str, String)>>> =
    LazyLock::new(|| register_counter_family("cluster_heartbeat_count"));
static CLUSTER_CLUSTER_ERROR_COUNT: LazyLock<FamilyCounter<Vec<(&'static str, String)>>> =
    LazyLock::new(|| register_counter_family("cluster_error_count"));
static CLUSTER_DISCOVERED_NODE_GAUGE: LazyLock<FamilyGauge<Vec<(&'static str, String)>>> =
    LazyLock::new(|| register_gauge_family("cluster_discovered_node"));

#[derive(Clone, Debug, EncodeLabelSet, Hash, PartialEq, Eq)]
struct PartitionPlacementLabels {
    shuffle: &'static str,
    level: &'static str,
    placement: &'static str,
}

static CLUSTER_PARTITION_PLACEMENT_COUNT: LazyLock<FamilyCounter<PartitionPlacementLabels>> =
    LazyLock::new(|| register_counter_family("cluster_partition_placement_count"));

/// Counts partitions routed by hash, by how (`shuffle`): `mod`, sorted by home and cut into even
/// slices; `affinity`, placed on homes (`enable_partition_cache_affinity`); `local`, a single
/// part read on the node that planned the query; `exchange`, blocks sent by
/// `FusePartFlightScatter`. Then by whether they read blocks or segments (`level`), and whether
/// each went to its home executor, the one at `hash % executors` in cache id order, or another
/// (`placement`). A partition read away from its home does not find in the disk cache what
/// earlier reads of it cached on its home.
pub fn metrics_inc_partition_placement(
    shuffle: &'static str,
    level: &'static str,
    home: u64,
    away: u64,
) {
    for (placement, count) in [("home", home), ("away", away)] {
        if count == 0 {
            continue;
        }
        let labels = PartitionPlacementLabels {
            shuffle,
            level,
            placement,
        };
        CLUSTER_PARTITION_PLACEMENT_COUNT
            .get_or_create(&labels)
            .inc_by(count);
    }
}

pub fn metric_incr_cluster_heartbeat_count(
    local_id: &str,
    flight_address: &str,
    cluster_id: &str,
    tenant_id: &str,
    result: &str,
) {
    let labels = &vec![
        ("local_id", String::from(local_id)),
        ("flight_address", String::from(flight_address)),
        ("cluster_id", cluster_id.to_string()),
        ("tenant_id", tenant_id.to_string()),
        ("result", result.to_string()),
    ];

    CLUSTER_CLUSTER_HEARTBEAT_COUNT.get_or_create(labels).inc();
}

pub fn metric_incr_cluster_error_count(
    local_id: &str,
    function: &str,
    cluster_id: &str,
    tenant_id: &str,
    flight_address: &str,
) {
    let labels = &vec![
        ("local_id", local_id.to_string()),
        ("function", function.to_string()),
        ("cluster_id", cluster_id.to_string()),
        ("tenant_id", tenant_id.to_string()),
        ("flight_address", flight_address.to_string()),
    ];

    CLUSTER_CLUSTER_ERROR_COUNT.get_or_create(labels).inc();
}

pub fn metrics_gauge_discovered_nodes(
    local_id: &str,
    cluster_id: &str,
    tenant_id: &str,
    flight_address: &str,
    val: f64,
) {
    let labels = &vec![
        ("local_id", local_id.to_string()),
        ("cluster_id", cluster_id.to_string()),
        ("tenant_id", tenant_id.to_string()),
        ("flight_address", flight_address.to_string()),
    ];

    CLUSTER_DISCOVERED_NODE_GAUGE
        .get_or_create(labels)
        .set(val as i64);
}
