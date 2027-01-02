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

use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_base::runtime::defer;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexId;
use databend_common_storages_fuse::secondary_index::IndexTask;
use databend_common_storages_fuse::secondary_index::IndexTaskResult;
use databend_common_storages_fuse::secondary_index::IndexWorkers;
use databend_common_storages_fuse::secondary_index::bulk::BulkLoad;
use databend_common_storages_fuse::secondary_index::bulk::BulkOutput;
use databend_storages_common_session::IndexBuildGuard;

use super::init_query_env::tracking_payload;
use crate::clusters::ClusterHelper;
use crate::clusters::FlightParams;
use crate::servers::flight::v1::packets::QuerySession;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextSettings;

pub(crate) const SECONDARY_INDEX: &str = "/actions/secondary_index";

pub(super) async fn secondary_index(
    (session, task): (QuerySession, IndexTask),
) -> Result<IndexTaskResult> {
    tracking_payload(&session)
        .await?
        .tracking(async move {
            let ctx = session.create_query_ctx()?;
            // The RPC owns this session. Signal any CPU work still running when
            // the client drops the response, including a sibling task's failure.
            let kill = ctx.weak_killer();
            let _guard = defer(move || kill(ErrorCode::aborting()));
            let mut result = task.run(ctx).await?;
            if let Some(io) = ThreadTracker::io_stats() {
                result.io = io.snapshot();
            }
            Ok(result)
        })
        .await
}

pub struct IndexCluster(pub Arc<QueryContext>);

#[async_trait::async_trait]
impl IndexWorkers for IndexCluster {
    async fn protect_build(
        &self,
        id: &SecondaryIndexId,
        seq: u64,
    ) -> Result<Arc<dyn IndexBuildGuard>> {
        crate::locks::protect_index_build(&self.0, id, seq).await
    }

    async fn bulk_load(&self, load: BulkLoad) -> Result<BulkOutput> {
        crate::physical_plans::bulk_load(&self.0, load).await
    }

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
        let session = QuerySession::capture(&self.0, self.0.get_id())?;
        let messages = HashMap::from([(node.id.clone(), (session, task))]);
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
