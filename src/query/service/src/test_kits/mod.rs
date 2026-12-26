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

#![allow(clippy::too_many_arguments)]

mod block_writer;
mod check;
mod cluster;
pub mod config;
mod context;
mod fixture;
mod fuse;
#[cfg(feature = "mock-s3")]
mod mock_s3;
mod old_version_generator;

pub mod maintenance {
    pub use crate::interpreters::hook::recluster_hook::ReclusterProgress;
    pub use crate::interpreters::hook::refresh_hook::run as refresh;
    pub use crate::interpreters::hook::table_hook_task::TableHookTarget;
    pub use crate::table_maintenance::MaintenanceIdentity;
    use crate::table_maintenance::TableMaintenanceService;
    pub use crate::table_maintenance::scheduler::TaskKind;
    pub use crate::table_maintenance::task::MaintenanceOutcome;

    pub fn is_registered(table_id: u64, kind: TaskKind) -> bool {
        TableMaintenanceService::instance()
            .scheduler
            .is_registered(table_id, kind)
    }
}

pub use block_writer::BlockWriter;
pub use check::*;
pub use cluster::ClusterDescriptor;
pub use config::ConfigBuilder;
pub use config::config_with_spill;
pub use context::*;
pub use fixture::*;
pub use fuse::*;
#[cfg(feature = "mock-s3")]
pub use mock_s3::*;
