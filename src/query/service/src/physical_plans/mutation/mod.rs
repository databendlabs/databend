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

//! Physical plans for `DELETE`, `UPDATE`, and `MERGE INTO` across their four execution engines:
//! - [`direct`]: block-level predicate scan / partial-column rewrite (`ColumnMutation`, `MutationSource`);
//! - [`in_place`]: row-ID in-place block patching (`MutationInPlace`);
//! - [`cow`]: row-ID copy-on-write fallback (`Mutation`, `MutationSplit`, `MutationManipulate`, `MutationOrganize`);
//! - [`iceberg`]: Iceberg v2 Merge-on-Read `RowDelta` mutations (`IcebergMutation`, `IcebergRowDeltaCommit`);
//! - [`row_id_pipeline`], [`clause_expr`], and [`guard`]: shared row-ID pipeline/commit builders,
//!   clause expression compilation, and pre-filter/lazy-column guards.

mod clause_expr;
mod cow;
mod direct;
mod guard;
mod iceberg;
mod in_place;
mod manipulate;
mod organize;
mod row_id_pipeline;
mod source;
mod split;

pub use cow::Mutation;
pub use direct::ColumnMutation;
pub use direct::PartialUpdateWrite;
pub use iceberg::IcebergMutation;
pub use iceberg::IcebergRowDeltaCommit;
pub use in_place::MutationInPlace;
pub use manipulate::MutationManipulate;
pub use organize::MutationOrganize;
pub use source::*;
pub use split::MutationSplit;
