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

//! Builds the derived data that blocks miss: `STORED` columns, table indexes, and virtual
//! columns. A refresh never changes the rows or the layout of a table.
//!
//! - [`interpreter`]: the statement, over one table or many.
//! - [`table_refresh`]: one table, in one read of each block and one commit.
//! - [`filter`]: the `WHERE` clause, and what it may read.
//! - [`report`]: the result rows and the progress.

mod filter;
mod interpreter;
mod report;
mod table_refresh;

pub(crate) use filter::is_pure_location_refresh_selection;
pub(crate) use filter::validate_refresh_data_predicate;
pub use interpreter::RefreshInterpreter;
