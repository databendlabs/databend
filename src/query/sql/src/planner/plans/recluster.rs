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

use databend_common_ast::ast::Expr;
use databend_common_meta_app::schema::SecondaryIndexBinding;

use crate::plans::MaintenanceTarget;

#[derive(Debug, Clone)]
pub struct ReclusterPlan {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub target: MaintenanceTarget,
    /// Pin automatic maintenance, including retries and history vacuum, to this table ID.
    pub expected_table_id: Option<u64>,
    /// Set when the table is the hidden table of a SECONDARY index, reached through this
    /// binding instead of by name.
    pub secondary_index: Option<SecondaryIndexBinding>,

    pub limit: Option<usize>,
    pub selection: Option<Expr>,
    pub is_final: bool,
}
