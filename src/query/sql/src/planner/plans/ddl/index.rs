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

use std::collections::BTreeMap;
use std::sync::Arc;

use databend_common_ast::ast::TableIndexType;
use databend_common_catalog::plan::Filters;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::schema::CreateOption;
use databend_common_storage::init_stage_operator;
use databend_meta_client::types::MetaId;
use databend_storages_common_table_meta::meta::Location;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateTableIndexPlan {
    pub index_type: TableIndexType,
    pub create_option: CreateOption,
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub index_name: String,
    pub column_ids: Vec<ColumnId>,
    pub table_id: MetaId,
    pub sync_creation: bool,
    pub index_options: BTreeMap<String, String>,
    pub user_dictionary: Option<IndexUserDictionary>,
}

/// A `user_dictionary` inverted index option resolved by the binder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexUserDictionary {
    pub stage_info: StageInfo,
    /// Path of the file within `stage_info`.
    pub path: String,
    /// The location as the user wrote it, e.g. `@ja_dict/userdict.csv`, used in messages.
    pub location: String,
}

impl IndexUserDictionary {
    /// Reads the dictionary file from its stage, rejecting oversized files before downloading.
    pub async fn read(&self, max_size: usize) -> Result<Vec<u8>> {
        let operator = init_stage_operator(&self.stage_info)?;
        let meta = operator.stat(&self.path).await.map_err(|e| {
            ErrorCode::IndexOptionInvalid(format!(
                "failed to read user dictionary `{}`: {e}",
                self.location
            ))
        })?;
        if meta.is_dir() {
            return Err(ErrorCode::IndexOptionInvalid(format!(
                "user dictionary `{}` is a directory, expected a CSV file",
                self.location
            )));
        }
        if meta.content_length() > max_size as u64 {
            return Err(ErrorCode::IndexOptionInvalid(format!(
                "user dictionary `{}` is {} bytes, exceeds the {} bytes limit",
                self.location,
                meta.content_length(),
                max_size
            )));
        }
        let data = operator.read(&self.path).await?;
        Ok(data.to_vec())
    }
}

/// Drop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropTableIndexPlan {
    pub index_type: TableIndexType,
    pub if_exists: bool,
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub index_name: String,
    pub table_id: MetaId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshTableIndexPlan {
    pub index_type: TableIndexType,
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub index_name: String,
    pub segment_locs: Option<Vec<Location>>,
    /// The `WHERE` of the statement: only the blocks whose statistics do not exclude it are
    /// refreshed.
    pub selection: Option<Filters>,
    /// The `LIMIT` of the statement: at most this many blocks are refreshed.
    pub limit: Option<u64>,
}

impl RefreshTableIndexPlan {
    pub fn schema(&self) -> DataSchemaRef {
        Arc::new(DataSchema::new(vec![DataField::new(
            "refreshed_blocks",
            DataType::Number(NumberDataType::UInt64),
        )]))
    }
}
