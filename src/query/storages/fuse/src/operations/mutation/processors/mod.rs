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

mod compact_assembly;
mod compact_index_merge;
mod compact_source;
mod mutation_source;

pub use compact_assembly::CompactAssemblyMeta;
pub use compact_assembly::TransformCompactAssembly;
pub use compact_index_merge::CompactIndexMerger;
pub use compact_index_merge::CompactIndexTarget;
pub use compact_index_merge::TransformCompactIndexJoin;
pub use compact_source::CompactSource;
pub use compact_source::CompactTransform;
pub use mutation_source::MutationAction;
pub use mutation_source::MutationSource;
