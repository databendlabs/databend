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
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::PerfConfig;
use databend_common_base::runtime::drop_guard;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::cluster_info::Cluster;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::session_type::SessionType;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UserInfo;
use databend_common_settings::Settings;
use databend_meta_client::types::NodeInfo;
use futures::future::join_all;
use log::debug;
use log::warn;
use petgraph::Graph;
use petgraph::dot::Dot;
use petgraph::graph::NodeIndex;
use serde::Deserialize;
use serde::Serialize;
use tokio::time::timeout;

use crate::clusters::ClusterHelper;
use crate::clusters::FlightParams;
use crate::servers::flight::v1::actions::ABORT_QUERY_ENV;
use crate::servers::flight::v1::actions::INIT_QUERY_ENV;
use crate::sessions::QueryContext;
use crate::sessions::SessionManager;
use crate::sessions::TableContextCachePolicy;
use crate::sessions::TableContextQueryIdentity;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Edge {
    Statistics,
    /// do_get based channel (unidirectional: receiver pulls from sender)
    Fragment(String),
    /// do_exchange based channel (bidirectional: sender pushes via ping-pong)
    /// One edge per node pair, identified by exchange_id, carrying all channel_ids.
    ExchangeFragment {
        exchange_id: String,
        channels: Vec<String>,
    },
}

#[derive(Serialize, Deserialize)]
pub struct DataflowDiagram {
    graph: Graph<Arc<NodeInfo>, Edge>,
}

impl Deref for DataflowDiagram {
    type Target = Graph<Arc<NodeInfo>, Edge>;

    fn deref(&self) -> &Self::Target {
        &self.graph
    }
}

impl Debug for DataflowDiagram {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", Dot::new(&self.graph))
    }
}

pub struct DataflowDiagramBuilder {
    nodes: HashMap<String, NodeIndex>,
    graph: Graph<Arc<NodeInfo>, Edge>,
}

impl DataflowDiagramBuilder {
    pub fn create(nodes: Vec<Arc<NodeInfo>>) -> DataflowDiagramBuilder {
        let mut nodes_index = HashMap::with_capacity(nodes.len());
        let mut graph = Graph::with_capacity(nodes.len(), nodes.len() * 2);

        for node in nodes {
            let node_id = node.id.clone();
            let node_index = graph.add_node(node);
            nodes_index.insert(node_id, node_index);
        }

        DataflowDiagramBuilder {
            graph,
            nodes: nodes_index,
        }
    }

    pub fn add_data_edge(&mut self, source: &str, destination: &str, channel: &str) -> Result<()> {
        self.add_edge_inner(source, destination, Edge::Fragment(channel.to_string()))
    }

    pub fn add_exchange_edge(
        &mut self,
        source: &str,
        destination: &str,
        exchange_id: &str,
        channels: Vec<String>,
    ) -> Result<()> {
        self.add_edge_inner(source, destination, Edge::ExchangeFragment {
            exchange_id: exchange_id.to_string(),
            channels,
        })
    }

    fn add_edge_inner(&mut self, source: &str, destination: &str, edge: Edge) -> Result<()> {
        if source != destination {
            let source = self
                .nodes
                .get(source)
                .ok_or_else(|| ErrorCode::NotFoundClusterNode(format!("not found {}", source)))?;
            let destination = self.nodes.get(destination).ok_or_else(|| {
                ErrorCode::NotFoundClusterNode(format!("not found {}", destination))
            })?;

            self.graph.add_edge(*source, *destination, edge);
        }

        Ok(())
    }

    pub fn add_statistics_edge(&mut self, source: &str, destination: &str) -> Result<()> {
        if source != destination {
            // avoid local to local
            let source = self
                .nodes
                .get(source)
                .ok_or_else(|| ErrorCode::NotFoundClusterNode(""))?;
            let destination = self
                .nodes
                .get(destination)
                .ok_or_else(|| ErrorCode::NotFoundClusterNode(""))?;

            self.graph.add_edge(*source, *destination, Edge::Statistics);
        }

        Ok(())
    }

    pub fn build(self) -> DataflowDiagram {
        DataflowDiagram { graph: self.graph }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueryEnv {
    /// Run on the recipient's maintenance grant, with automatic rewrite semantics.
    #[serde(default)]
    pub automatic_maintenance: bool,
    pub query_id: String,
    pub query_created_time: SystemTime,
    pub cluster: Arc<Cluster>,
    pub settings: Arc<Settings>,
    pub query_kind: QueryKind,
    pub dataflow_diagram: Arc<DataflowDiagram>,
    pub request_server_id: String,
    pub workload_group: Option<String>,
    pub create_rpc_clint_with_current_rt: bool,
    #[serde(default)]
    pub perf_config: PerfConfig,
    pub user: UserInfo,
    /// Coordinator role for access history attribution, not a worker authorization grant.
    #[serde(default)]
    pub audit_role_name: Option<String>,
    /// What the statement's reads may do with the caches, on every node: maintenance
    /// statements bypass the disk cache (`TableContextCachePolicy`).
    #[serde(default)]
    pub cache_policy: CachePolicy,
}

/// Armed before the first INIT. On cancellation the preparing future is gone, so
/// cleanup must not depend on the coordinator polling it again.
struct AbortPreparation<F: Future<Output = ()> + Send + 'static>(Option<F>);

impl<F: Future<Output = ()> + Send + 'static> Drop for AbortPreparation<F> {
    fn drop(&mut self) {
        if let Some(abort) = self.0.take() {
            drop_guard(|| drop(GlobalIORuntime::instance().spawn(abort)));
        }
    }
}

impl<F: Future<Output = ()> + Send + 'static> AbortPreparation<F> {
    async fn run<T>(mut self, prepare: impl Future<Output = Result<T>>) -> Result<T> {
        let result = prepare.await;
        if let Some(abort) = self.0.take()
            && result.is_err()
        {
            // Await cleanup before re-admission, but let it finish even if this wait is cancelled.
            let _ = GlobalIORuntime::instance().spawn(abort).await;
        }
        result
    }
}

impl QueryEnv {
    pub async fn prepare<T>(
        &self,
        flight_params: FlightParams,
        start_fragments: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let abort = self.automatic_maintenance.then(|| {
            let cluster = self.cluster.clone();
            let query_id = self.query_id.clone();
            let coordinator = self.request_server_id.clone();
            let diagram = self.dataflow_diagram.clone();
            async move {
                // Even a peer whose INIT response was lost may hold a grant. Abort
                // independently; the receiver ignores already-started executions.
                let params = FlightParams {
                    retry_times: 0,
                    ..flight_params
                };
                let peers = diagram.node_weights().filter(|node| node.id != coordinator);
                let cluster = cluster.as_ref();
                let query_id = &query_id;
                join_all(peers.map(|node| async move {
                    let request = HashMap::from([(node.id.clone(), query_id.clone())]);
                    let result = timeout(
                        Duration::from_secs(3),
                        cluster.do_action::<_, ()>(ABORT_QUERY_ENV, request, params),
                    )
                    .await;
                    let cause = match result {
                        Ok(Ok(_)) => return,
                        Ok(Err(cause)) => cause.to_string(),
                        Err(_) => "request timed out".to_string(),
                    };
                    warn!(query_id = query_id.as_str(), node_id = node.id.as_str();
                        "Failed to abort remote query environment: {cause}");
                }))
                .await;
            }
        });
        AbortPreparation(abort)
            .run(async {
                self.init(flight_params).await?;
                start_fragments.await
            })
            .await
    }

    async fn init(&self, flight_params: FlightParams) -> Result<()> {
        debug!("Dataflow diagram {:?}", self.dataflow_diagram);

        let mut message = HashMap::with_capacity(self.dataflow_diagram.node_count());

        for node in self.dataflow_diagram.node_weights() {
            message.insert(node.id.clone(), self.clone());
        }

        self.cluster
            .do_action::<_, ()>(INIT_QUERY_ENV, message, flight_params)
            .await?;

        Ok(())
    }

    pub async fn create_query_ctx(&self) -> Result<Arc<QueryContext>> {
        let session_manager = SessionManager::instance();

        let session = session_manager.register_session(session_manager.create_with_settings(
            SessionType::FlightRPC,
            self.settings.clone(),
            Some(self.user.clone()),
        )?)?;

        if let Some(workload_group) = &self.workload_group {
            session.set_current_workload_group(workload_group.clone());
        }

        let query_ctx = session.create_query_context_with_cluster(
            Arc::new(Cluster {
                unassign: self.cluster.unassign,
                nodes: self.cluster.nodes.clone(),
                local_id: GlobalConfig::instance().query.node_id.clone(),
            }),
            GlobalConfig::version(),
            Some(self.query_created_time),
        )?;

        query_ctx.update_init_query_id(self.query_id.clone());
        query_ctx.set_remote_audit_role(self.audit_role_name.clone());
        query_ctx.attach_query_str(self.query_kind, "".to_string());
        query_ctx.set_cache_policy(self.cache_policy);

        Ok(query_ctx)
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use super::*;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_abort_preparation_on_error_or_cancellation_only() -> Result<()> {
        let _fixture = TestFixture::setup().await?;
        let guard = || {
            let (tx, rx) = oneshot::channel();
            (
                AbortPreparation(Some(async move {
                    let _ = tx.send(());
                })),
                rx,
            )
        };
        let (success, rx) = guard();
        success.run(async { Ok(()) }).await?;
        assert!(rx.await.is_err());

        let (failed, mut rx) = guard();
        let err = failed
            .run(async { Err::<(), _>(ErrorCode::Internal("fragment failed")) })
            .await
            .unwrap_err();
        assert_eq!(err.message(), "fragment failed");
        assert!(rx.try_recv().is_ok());

        let (cancelled, rx) = guard();
        let mut preparing = Box::pin(cancelled.run(std::future::pending::<Result<()>>()));
        assert!(futures::poll!(&mut preparing).is_pending());
        drop(preparing);
        timeout(Duration::from_secs(2), rx).await.unwrap().unwrap();
        Ok(())
    }
}
