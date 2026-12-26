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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefreshComponentFilter {
    /// Refreshes every dirty derived component on the target object.
    All,
    /// Only stored computed columns (`columns` empty => all stored columns).
    StoredColumns { columns: Vec<String> },
    /// Only table indexes (`names` empty => all refreshable table indexes).
    Indexes {
        names: Vec<String>,
        expected_type: Option<TableIndexType>,
        segment_locs: Option<Vec<Location>>,
    },
    /// Only virtual columns.
    VirtualColumns { overwrite: bool },
}

/// Authorization-pinned identity slot carried across privilege validation and execution.
/// Equality ignores the runtime pin so logical SQL plan comparisons remain structural.
#[derive(Clone, Debug)]
pub struct RefreshAuthPin<T>(pub Arc<OnceLock<T>>);

impl<T> Default for RefreshAuthPin<T> {
    fn default() -> Self {
        Self(Arc::new(OnceLock::new()))
    }
}

impl<T> PartialEq for RefreshAuthPin<T> {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl<T> Eq for RefreshAuthPin<T> {}

impl<T: Copy> RefreshAuthPin<T> {
    pub fn set(&self, val: T) {
        let _ = self.0.set(val);
    }

    pub fn get(&self) -> Option<T> {
        self.0.get().copied()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefreshScope {
    /// `REFRESH ALL` across all non-system databases in `catalog`.
    All { catalog: String },
    /// `REFRESH DATABASE [<catalog>.]<db>`.
    Database {
        catalog: String,
        database: String,
        pinned_db_id: RefreshAuthPin<u64>,
    },
    /// Single table, materialized view, or external table.
    Object {
        catalog: String,
        database: String,
        object: String,
        component: RefreshComponentFilter,
        pinned_target: RefreshAuthPin<(u64, u64)>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct RefreshPlan {
    pub scope: RefreshScope,
    pub location_selection: Option<RefreshSelection>,
    pub selection: Option<Expr>,
    pub limit: Option<u64>,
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
            scope: RefreshScope::Object {
                catalog,
                database,
                object: table,
                component: RefreshComponentFilter::Indexes {
                    names: vec![index_name],
                    expected_type: Some(index_type),
                    segment_locs,
                },
                pinned_target: RefreshAuthPin::default(),
            },
            location_selection: None,
            selection: None,
            limit,
            legacy_scalar_output: true,
        }
    }

    pub fn summary_schema() -> DataSchemaRef {
        Arc::new(DataSchema::new(vec![
            DataField::new("database", DataType::String),
            DataField::new("object", DataType::String),
            DataField::new("kind", DataType::String),
            DataField::new("components", DataType::String),
            DataField::new("refreshed_blocks", DataType::Number(NumberDataType::UInt64)),
            DataField::new("read_bytes", DataType::Number(NumberDataType::UInt64)),
            DataField::new("written_bytes", DataType::Number(NumberDataType::UInt64)),
            DataField::new("status", DataType::String),
            DataField::new("duration_ms", DataType::Number(NumberDataType::UInt64)),
            DataField::new_nullable("error", DataType::String),
        ]))
    }

    pub fn scalar_schema() -> DataSchemaRef {
        Arc::new(DataSchema::new(vec![DataField::new(
            "refreshed_blocks",
            DataType::Number(NumberDataType::UInt64),
        )]))
    }

    pub fn schema(&self) -> DataSchemaRef {
        if self.legacy_scalar_output {
            Self::scalar_schema()
        } else {
            Self::summary_schema()
        }
    }
}
