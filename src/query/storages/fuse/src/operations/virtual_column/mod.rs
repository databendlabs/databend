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

//! Virtual column sidecar maintenance operations, mirroring `operations/table_index`:
//! - `plan`: metadata-first layout planning, legacy equidistant block sampling, and
//!   block-level `VirtualColumnRefreshPartInfo` generation.
//! - `processors`: 3-stage distributed pipeline processors (`VirtualColumnRefreshSource`
//!   -> `BuildVirtualColumnTransform` -> `WriteVirtualColumnTransform`) and shared
//!   build/upload helpers.
//! - `refresh`: standalone `prepare_refresh_virtual_column` / `commit_refresh_virtual_column`
//!   helpers and shared `MutationKind::Refresh` commit pipeline wiring.
//! - `vacuum`: legacy virtual column metadata cleanup and unreferenced sidecar GC.

mod plan;
mod processors;
mod refresh;
mod vacuum;

pub use plan::PlannedVirtualColumnRefresh;
pub use plan::VirtualColumnRefreshPartInfo;
pub use plan::plan_refresh_virtual_column;
pub use plan::virtual_column_source_fields;
pub use processors::BuildVirtualColumnTransform;
pub use processors::VirtualColumnRefreshSource;
pub use processors::WriteVirtualColumnTransform;
pub use refresh::commit_refresh_virtual_column;
pub use refresh::prepare_refresh_virtual_column;
pub use vacuum::VirtualColumnVacuumResult;
pub use vacuum::cleanup_unreferenced_virtual_column_v2_files;
pub use vacuum::cleanup_vacuum_virtual_column_files;
pub use vacuum::do_vacuum_virtual_column;
pub use vacuum::probe_virtual_column_files;
