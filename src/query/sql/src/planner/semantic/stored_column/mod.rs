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

mod index;
mod key;
mod metrics;
#[cfg(test)]
mod tests;

pub(crate) use index::StoredTableIndex;
pub(crate) use index::StoredTableTemplate;
pub(crate) use index::rewrite_scalar_with_stored_columns;
pub use metrics::inc_stored_column_rewrite_scans;
