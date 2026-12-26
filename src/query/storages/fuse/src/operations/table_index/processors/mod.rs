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

//! Table-index artifact build & assembly helpers used by `UnifiedRefreshProcessor`.

mod transform_assemble_indexes;
mod transform_build_index;

pub(crate) use transform_assemble_indexes::IndexArtifactAssembler;
pub(crate) use transform_assemble_indexes::LoadedRetainedBloom;
pub(crate) use transform_assemble_indexes::LoadedRetainedSpatial;
pub(crate) use transform_build_index::build_index_artifacts_for_block;
