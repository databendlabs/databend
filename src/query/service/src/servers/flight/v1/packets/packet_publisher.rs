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
use std::time::SystemTime;

use databend_common_base::runtime::PerfConfig;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::cluster_info::Cluster;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::session_type::SessionType;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UserInfo;
use databend_common_settings::Settings;
use databend_common_users::RoleCacheManager;
use databend_meta_client::types::NodeInfo;
use log::debug;
use petgraph::Graph;
use petgraph::dot::Dot;
use petgraph::graph::NodeIndex;
use serde::Deserialize;
use serde::Serialize;

use crate::clusters::ClusterHelper;
use crate::clusters::FlightParams;
use crate::servers::flight::v1::actions::INIT_QUERY_ENV;
use crate::sessions::AuthRole;
use crate::sessions::QueryContext;
use crate::sessions::SessionManager;
use crate::sessions::SessionPrivilegeManager;
use crate::sessions::TableContextCachePolicy;
use crate::sessions::TableContextCluster;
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
    /// The roles the coordinator session authorizes with. Workers restore them so the
    /// privilege checks of fragments, like those of `read_file` and `nextval`, see the
    /// same effective roles. `None` comes from a coordinator of an older version.
    #[serde(default)]
    pub session_roles: Option<SessionRoles>,
}

/// The role state of a session, see `SessionPrivilegeManager::get_all_effective_roles`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionRoles {
    pub current_role: Option<String>,
    /// The role granted by an external authenticator or bound caller, which limits the available roles.
    pub auth_role: Option<AuthRole>,
    /// `None` is `SET SECONDARY ROLES ALL`, `Some([])` is `SET SECONDARY ROLES NONE`.
    pub secondary_roles: Option<Vec<String>>,
}

impl QueryEnv {
    pub async fn init(&self, ctx: &Arc<QueryContext>, flight_params: FlightParams) -> Result<()> {
        debug!("Dataflow diagram {:?}", self.dataflow_diagram);

        let cluster = ctx.get_cluster();
        let mut message = HashMap::with_capacity(self.dataflow_diagram.node_count());

        for node in self.dataflow_diagram.node_weights() {
            message.insert(node.id.clone(), self.clone());
        }

        let _ = cluster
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

        if let Some(roles) = &self.session_roles {
            // Without them the session would authorize with the user's default role and all
            // the secondary roles, more than the coordinator may use. A role created on the
            // coordinator may not yet be in this worker's role cache, so reload once before
            // failing rather than falling back to PUBLIC.
            session
                .privilege_mgr()
                .set_authed_user(self.user.clone(), roles.auth_role.clone())
                .await?;
            if let Some(role) = &roles.current_role
                && session
                    .get_current_role()
                    .as_ref()
                    .map(|current| current.name.as_str())
                    != Some(role.as_str())
            {
                if let Err(err) = session.set_current_role_checked(role).await {
                    if err.code() == ErrorCode::INVALID_ROLE {
                        RoleCacheManager::instance()
                            .force_reload(&session.get_current_tenant())
                            .await?;
                        session.set_current_role_checked(role).await?;
                    } else {
                        return Err(err);
                    }
                }
            }
            session.set_secondary_roles_unchecked(roles.secondary_roles.clone());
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
