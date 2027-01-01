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

//! Virtual column sidecar maintenance helpers (`sampler`, `sidecar`, and `vacuum`).

mod sampler;
mod sidecar;
mod vacuum;

pub(crate) use sampler::SegmentPlanner;
pub(crate) use sampler::VcLayoutJob;
pub(crate) use sampler::empty_virtual_paths_mutation;
pub(crate) use sampler::exceeds_segment_limit;
pub(crate) use sampler::needs_sidecar_refresh;
pub use sampler::virtual_column_source_fields;
pub(crate) use sidecar::build_virtual_column_state;
pub(crate) use sidecar::write_virtual_column_sidecar;
pub use vacuum::VirtualColumnVacuumResult;
pub use vacuum::cleanup_vacuum_virtual_column_files;
pub use vacuum::do_vacuum_virtual_column;
