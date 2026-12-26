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
//! - [`sort_runner`]: query-layer sort runner trait abstraction.

pub mod budget;
pub mod index_merge;
pub mod scanner;
pub mod sort_runner;

pub use budget::*;
pub use index_merge::*;
pub use scanner::*;
pub use sort_runner::*;
