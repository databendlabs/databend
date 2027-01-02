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

//! Pluggable secondary-index lifecycle handlers and registry (`Inverted`, `Vector`, `Ngram`, `Spatial`).

mod handler;
mod inverted;
mod ngram;
mod presence;
mod registry;
mod spatial;
mod spec;
mod vector;

pub(crate) use handler::BlockIndexState;
pub use handler::IndexBuildThresholds;
pub(crate) use handler::InspectContext;
pub(crate) use presence::IndexPresence;
pub(crate) use registry::create_block_index_specs;
pub(crate) use registry::create_column_group_index_specs;
pub(crate) use registry::has_size_dependent_index;
pub(crate) use registry::hash_index_refresh_configs;
pub(crate) use registry::is_refreshable_index;
pub(crate) use registry::matches_ast_index_type;
pub(crate) use spec::BuiltIndexArtifact;
pub(crate) use spec::IndexArtifactAssembler;
pub(crate) use spec::IndexSpec;
pub(crate) use spec::build_index_specs;
pub(crate) use spec::probe_storage_dirty_indexes;
