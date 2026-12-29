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

use databend_common_base::runtime::IoStats;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storages_fuse::secondary_index::IndexTask;
use databend_common_storages_fuse::secondary_index::IndexTaskResult;
use databend_common_storages_fuse::secondary_index::IndexWorkers;

use super::create_session;
use crate::clusters::ClusterHelper;
use crate::clusters::FlightParams;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;

pub(super) const SECONDARY_INDEX: &str = "/actions/secondary_index";

pub(super) async fn secondary_index(task: IndexTask) -> Result<IndexTaskResult> {
    let session = create_session()?;
    let ctx = session
        .create_query_context(GlobalConfig::version())
        .await?;
    let mut payload = ThreadTracker::new_tracking_payload();
    let io = Arc::new(IoStats::default());
    payload.io_stats = Some(io.clone());
    let mut result = payload.tracking(task.run(ctx)).await?;
    result.io = io.snapshot();
    Ok(result)
}

pub struct IndexCluster(pub Arc<QueryContext>);

#[async_trait::async_trait]
impl IndexWorkers for IndexCluster {
    fn nodes(&self) -> usize {
        self.0.get_cluster().nodes.len().max(1)
    }

    async fn execute(&self, partition: usize, task: IndexTask) -> Result<IndexTaskResult> {
        let cluster = self.0.get_cluster();
        let Some(node) = cluster
            .nodes
            .get(partition % self.nodes())
            .filter(|n| n.id != cluster.local_id)
        else {
            return task.run(self.0.clone()).await;
        };
        let settings = self.0.get_settings();
        let params = FlightParams {
            timeout: settings.get_flight_client_timeout()?,
            retry_times: 0,
            retry_interval: 0,
            keep_alive: settings.get_flight_keep_alive_params()?,
            reuse_control_channel: false,
        };
        let messages = HashMap::from([(node.id.clone(), task)]);
        let result = cluster
            .do_action::<_, IndexTaskResult>(SECONDARY_INDEX, messages, params)
            .await?
            .remove(&node.id)
            .ok_or_else(|| ErrorCode::Internal("missing secondary index worker response"))?;
        if let Some(stats) = ThreadTracker::io_stats() {
            stats.merge_snapshot(&result.io);
        }
        Ok(result)
    }
}
