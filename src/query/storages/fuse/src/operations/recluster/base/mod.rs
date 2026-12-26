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

//! Shared algorithm-agnostic foundation for FUSE table reclustering:
//! - [`scanner`]: snapshot/segment pruning, parallel block-meta decode, TTL expiration,
//!   partition isolation, retained-block HLL/TopN preservation, and commit sidecar assembly.
//! - [`budget`]: unified memory, serializer concurrency, and wave sizing calculations.
//! - [`index_merge`]: overlapped inverted-index merge coordinator and pipeline transform.

pub mod budget;
pub mod index_merge;
pub mod scanner;

use std::sync::Arc;

pub use budget::*;
use databend_common_exception::Result;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::SortColumnDescription;
use databend_common_pipeline::core::Pipeline;
pub use index_merge::*;
pub use scanner::*;

/// Sort stage runner injected by the query execution layer (`SortPipelineBuilder`) so
/// `hilbert` and `vector` modules construct their full pipelines inside `storages/fuse`
/// without coupling to `databend-query`.
pub trait ReclusterSortRunner {
    /// Sort each stream locally without cross-stream global merge (used by Hilbert collectors,
    /// where each collector already owns a disjoint Hilbert interval).
    fn build_local_sort(
        &self,
        pipeline: &mut Pipeline,
        schema: DataSchemaRef,
        sort_descs: Arc<[SortColumnDescription]>,
        block_size_hint: usize,
    ) -> Result<()>;

    /// Full multi-stream sort + global merge with disk spill support (used by Vector layout).
    fn build_global_sort(
        &self,
        pipeline: &mut Pipeline,
        schema: DataSchemaRef,
        sort_descs: Arc<[SortColumnDescription]>,
        block_size_hint: usize,
        max_threads: usize,
    ) -> Result<()>;
}
