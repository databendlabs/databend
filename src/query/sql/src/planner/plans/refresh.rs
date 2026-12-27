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

use std::sync::Arc;
use std::sync::OnceLock;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::TableIndexType;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_storages_common_table_meta::meta::Location;

use crate::plans::RefreshSelection;

/// The derived data that a refresh builds for the blocks that miss it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefreshComponentFilter {
    All,
    /// All `STORED` columns if `columns` is empty.
    StoredColumns {
        columns: Vec<String>,
    },
    /// All indexes if `names` is empty.
    Indexes {
        names: Vec<String>,
        expected_type: Option<TableIndexType>,
        segment_locs: Option<Vec<Location>>,
    },
    VirtualColumns {
        overwrite: bool,
    },
}

/// The IDs that the access check resolved the names of a plan to. Execution fails if the names
/// resolve to other objects by then. Clones of a plan share the pin.
#[derive(Clone, Debug, Default)]
pub struct RefreshAuthPin<T>(Arc<OnceLock<T>>);

impl<T: Copy> RefreshAuthPin<T> {
    pub fn set(&self, val: T) {
        let _ = self.0.set(val);
    }

    pub fn get(&self) -> Option<T> {
        self.0.get().copied()
    }
}

#[derive(Clone, Debug)]
pub enum RefreshScope {
    Table {
        catalog: String,
        database: String,
        table: String,
        component: RefreshComponentFilter,
        /// Database ID and table ID.
        pinned_target: RefreshAuthPin<(u64, u64)>,
    },
    /// The tables of `database`, or of every database but the system ones.
    Tables {
        catalog: String,
        database: Option<String>,
        pinned_db_id: RefreshAuthPin<u64>,
    },
}

#[derive(Clone, Debug)]
pub struct RefreshPlan {
    pub scope: RefreshScope,
    pub location_selection: Option<RefreshSelection>,
    pub selection: Option<Expr>,
    /// Blocks to refresh at most, over all tables of the scope.
    pub limit: Option<u64>,
    /// The `REFRESH <kind>` statements return the number of refreshed blocks only.
    pub legacy_scalar_output: bool,
}

impl RefreshPlan {
    pub fn legacy_table_index(
        index_type: TableIndexType,
        catalog: String,
        database: String,
        table: String,
        index_name: String,
        segment_locs: Option<Vec<Location>>,
        limit: Option<u64>,
    ) -> Self {
        Self {
            scope: RefreshScope::Table {
                catalog,
                database,
                table,
                component: RefreshComponentFilter::Indexes {
                    names: vec![index_name],
                    expected_type: Some(index_type),
                    segment_locs,
                },
                pinned_target: Default::default(),
            },
            location_selection: None,
            selection: None,
            limit,
            legacy_scalar_output: true,
        }
    }

    pub fn schema(&self) -> DataSchemaRef {
        let uint64 = DataType::Number(NumberDataType::UInt64);
        let fields = if self.legacy_scalar_output {
            vec![DataField::new("refreshed_blocks", uint64)]
        } else {
            vec![
                DataField::new("database", DataType::String),
                DataField::new("table", DataType::String),
                DataField::new("components", DataType::String),
                DataField::new("refreshed_blocks", uint64.clone()),
                DataField::new("read_bytes", uint64.clone()),
                DataField::new("written_bytes", uint64.clone()),
                DataField::new("status", DataType::String),
                DataField::new("duration_ms", uint64),
                DataField::new_nullable("error", DataType::String),
            ]
        };
        Arc::new(DataSchema::new(fields))
    }
}
