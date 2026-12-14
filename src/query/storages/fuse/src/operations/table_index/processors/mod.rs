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

//! 3-stage table-index refresh pipeline processors:
//! 1. `TableIndexRefreshSource` (`PrefetchAsyncSource` — async merge-IO prefetch)
//! 2. `BuildTableIndexTransform` (`BlockMetaTransform` — sync CPU decode & index build)
//! 3. `WriteTableIndexTransform` (`AsyncTransform` — async upload, metadata merge & `MutationLogs`)

mod index_source;
mod transform_assemble_indexes;
mod transform_build_index;

pub use crate::operations::table_index::processors::index_source::IndexRefreshPartSource;
pub use crate::operations::table_index::processors::index_source::TableIndexRefreshSource;
pub use crate::operations::table_index::processors::transform_assemble_indexes::WriteTableIndexTransform;
pub use crate::operations::table_index::processors::transform_build_index::BuildTableIndexTransform;
