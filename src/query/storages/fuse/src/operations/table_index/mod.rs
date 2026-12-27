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

//! Table-index definitions, dirty-state predicates, and artifact builders.

mod assemble;
mod build;
mod inverted_index;
mod meta;
mod plan;

pub(crate) use assemble::IndexArtifactAssembler;
pub(crate) use meta::IndexArtifact;
pub(crate) use meta::IndexSpec;
pub(crate) use plan::IndexPresence;
pub(crate) use plan::build_index_specs;
pub(crate) use plan::load_existing_bloom_meta;
pub(crate) use plan::load_existing_spatial_meta;
pub(crate) use plan::needs_ngram_refresh;
pub(crate) use plan::needs_spatial_refresh;
