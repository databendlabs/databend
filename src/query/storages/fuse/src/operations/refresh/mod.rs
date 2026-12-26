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

//! Unified single-pass block refresh kernel for Fuse tables.
//!
//! Coalesces Stored Computed Column materialization (`_cg/`), Table Index rebuilds
//! (`Inverted`, `Vector`, `Ngram`, `Spatial`), and Virtual Column sidecar generation (`_vb_v2/`)
//! into a single metadata scan, single Parquet Merge-IO read, single CPU decode, concurrent
//! sidecar uploads, and a single `SegmentInfo` + `TableSnapshot` OCC publication.

mod ledger;
mod part;
mod plan;
mod processor;

pub use ledger::RefreshCleanLedger;
pub use ledger::TableRefreshClaimGuard;
pub use ledger::compute_refresh_digest;
pub use part::ComponentBlockCounts;
pub use part::UnifiedRefreshPartInfo;
pub use part::VirtualRefreshMode;
pub use plan::DeferredRefreshPlanCache;
pub use plan::PlannedUnifiedRefresh;
pub use plan::RefreshPlanBudget;
pub use plan::plan_unified_refresh;
pub use processor::UnifiedRefreshPipelineParams;
