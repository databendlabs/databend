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

use std::fmt::Display;

use databend_common_expression::ColumnId;
use databend_meta_client::kvapi;
use databend_meta_client::types::MetaId;

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, kvapi::KeyCodec,
)]
pub struct AutoIncrementKey {
    pub table_id: MetaId,
    pub column_id: ColumnId,
}

impl AutoIncrementKey {
    pub fn new(table_id: MetaId, column_id: ColumnId) -> Self {
        Self {
            table_id,
            column_id,
        }
    }
}

impl Display for AutoIncrementKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AutoIncrement({}/{})", self.table_id, self.column_id)
    }
}

/// Key of the counter of an AUTOINCREMENT column of a temporary table.
///
/// Every session allocates temporary table ids from the same range, so the table id alone
/// would share one counter between sessions. The temporary table prefix of the session
/// scopes the counter to the session that owns the table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, kvapi::KeyCodec)]
pub struct TempAutoIncrementKey {
    pub temp_prefix: String,
    pub table_id: MetaId,
    pub column_id: ColumnId,
}

impl TempAutoIncrementKey {
    pub fn new(temp_prefix: impl Into<String>, table_id: MetaId, column_id: ColumnId) -> Self {
        Self {
            temp_prefix: temp_prefix.into(),
            table_id,
            column_id,
        }
    }
}

impl Display for TempAutoIncrementKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "TempAutoIncrement({}/{}/{})",
            self.temp_prefix, self.table_id, self.column_id
        )
    }
}
