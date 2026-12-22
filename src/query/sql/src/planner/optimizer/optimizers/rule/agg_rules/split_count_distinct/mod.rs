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

//! Unified optimizer rewrite splitting single-key, composite-key, and multi-key `COUNT(DISTINCT)`
//! aggregations (alongside decomposable companions `COUNT`, `SUM0`, `SUM`, `MIN`, `MAX`, and
//! binder-lowered `AVG`) into distributed, spillable two-stage `GROUP BY` plans.

mod classify;
mod multi_set;
mod rule;
mod single_set;

pub use rule::RuleSplitGroupedCountDistinct;
