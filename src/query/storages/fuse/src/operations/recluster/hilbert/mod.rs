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

//! Self-contained vertical module for `CLUSTER BY HILBERT(...)` planning and pipeline execution.

pub mod exchange;
pub mod pipeline;
pub mod planner;
pub mod transform;

pub use exchange::HilbertRangeExchange;
pub use pipeline::build_hilbert_task_pipeline;
pub use planner::can_reuse_hilbert_stats;
pub use planner::plan_hilbert_round;
pub use planner::select_hilbert_group_tasks;
pub use planner::select_hilbert_segments;
pub use planner::select_hilbert_window_tasks;
pub use transform::TransformHilbertCluster;
