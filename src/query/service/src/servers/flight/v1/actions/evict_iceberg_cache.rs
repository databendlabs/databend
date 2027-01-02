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

//! Cluster-internal Flight RPC action and broadcaster for synchronous intra-cluster Iceberg
//! table/database cache eviction across all peer coordinator/worker nodes.

use std::collections::HashMap;
use std::time::Duration;

use databend_common_config::GlobalConfig;
use databend_common_exception::Result;
use databend_common_settings::FlightKeepAliveParams;
use databend_common_storages_iceberg::IcebergCacheEviction;
use databend_common_storages_iceberg::IcebergCacheEvictionBroadcaster;
use databend_common_storages_iceberg::apply_local_iceberg_cache_eviction;
use log::warn;

use crate::clusters::ClusterDiscovery;
use crate::clusters::ClusterHelper;
use crate::clusters::FlightParams;

pub static EVICT_ICEBERG_CACHE: &str = "/actions/evict_iceberg_cache";

pub async fn evict_iceberg_cache(eviction: IcebergCacheEviction) -> Result<()> {
    apply_local_iceberg_cache_eviction(&eviction);
    Ok(())
}

pub struct ClusterIcebergCacheBroadcaster;

#[async_trait::async_trait]
impl IcebergCacheEvictionBroadcaster for ClusterIcebergCacheBroadcaster {
    async fn broadcast(&self, eviction: IcebergCacheEviction) {
        let config = GlobalConfig::instance();
        let Ok(cluster) = ClusterDiscovery::instance().discover(&config).await else {
            return;
        };
        if cluster.is_empty() {
            return;
        }
        let mut messages = HashMap::with_capacity(cluster.nodes.len());
        for node_info in &cluster.nodes {
            if node_info.id != cluster.local_id {
                messages.insert(node_info.id.clone(), eviction.clone());
            }
        }
        if messages.is_empty() {
            return;
        }
        let flight_params = FlightParams {
            timeout: 2,
            retry_times: 1,
            retry_interval: 50,
            keep_alive: FlightKeepAliveParams::default(),
            reuse_control_channel: true,
        };
        match tokio::time::timeout(
            Duration::from_secs(3),
            cluster.do_action::<_, ()>(EVICT_ICEBERG_CACHE, messages, flight_params),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                warn!("Failed to broadcast Iceberg cache eviction to cluster peers: {err}");
            }
            Err(_) => {
                warn!("Timed out broadcasting Iceberg cache eviction to cluster peers");
            }
        }
    }
}
