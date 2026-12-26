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

//! Virtual column sidecar maintenance helpers (`plan`, `processors`, and `vacuum`).

mod plan;
mod processors;
mod vacuum;

pub(crate) use plan::MAX_PRESAMPLED_BYTES;
pub(crate) use plan::PlannedVirtualColumnRefresh;
pub(crate) use plan::PresampleCache;
pub(crate) use plan::SampleBudget;
pub(crate) use plan::SegmentPlanner;
pub(crate) use plan::VirtualColumnRefreshPartInfo;
pub(crate) use plan::catch_unwind;
pub(crate) use plan::empty_virtual_paths_mutation;
pub(crate) use plan::init_planning_runtime_holder;
pub(crate) use plan::needs_sidecar_refresh;
pub(crate) use plan::plan_refresh_virtual_column;
pub(crate) use plan::planning_runtime;
pub use plan::virtual_column_source_fields;
pub(crate) use processors::build_virtual_column_state;
pub(crate) use processors::write_virtual_column_sidecar;
pub use vacuum::VirtualColumnVacuumResult;
pub use vacuum::cleanup_vacuum_virtual_column_files;
pub use vacuum::do_vacuum_virtual_column;
