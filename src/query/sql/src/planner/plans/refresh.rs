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

use std::sync::*;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::TableIndexType;
use databend_common_expression::types::*;
use databend_common_expression::*;
use databend_storages_common_table_meta::meta::Location;

use crate::plans::RefreshSelection;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefreshComponentFilter {
    All,
    StoredColumns {
        columns: Vec<String>,
    },
    Indexes {
        names: Vec<String>,
        expected_type: Option<TableIndexType>,
        segment_locs: Option<Vec<Location>>,
    },
    VirtualColumns {
        overwrite: bool,
    },
}

#[derive(Clone, Debug, Default)]
pub struct RefreshAuthPin<T>(pub Arc<OnceLock<T>>);

impl<T> PartialEq for RefreshAuthPin<T> {
    fn eq(&self, _: &Self) -> bool {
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
    All {
        catalog: String,
    },
    Database {
        catalog: String,
        database: String,
        pinned_db_id: RefreshAuthPin<u64>,
    },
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
        t: TableIndexType,
        catalog: String,
        database: String,
        object: String,
        idx: String,
        segment_locs: Option<Vec<Location>>,
        limit: Option<u64>,
    ) -> Self {
        let component = RefreshComponentFilter::Indexes {
            names: vec![idx],
            expected_type: Some(t),
            segment_locs,
        };
        let pinned_target = Default::default();
        let scope = RefreshScope::Object {
            catalog,
            database,
            object,
            component,
            pinned_target,
        };
        Self {
            scope,
            location_selection: None,
            selection: None,
            limit,
            legacy_scalar_output: true,
        }
    }

    pub fn schema(&self) -> DataSchemaRef {
        let (s, u) = (DataType::String, DataType::Number(NumberDataType::UInt64));
        if self.legacy_scalar_output {
            return Arc::new(DataSchema::new(vec![DataField::new("refreshed_blocks", u)]));
        }
        Arc::new(DataSchema::new(vec![
            DataField::new("database", s.clone()),
            DataField::new("object", s.clone()),
            DataField::new("kind", s.clone()),
            DataField::new("components", s.clone()),
            DataField::new("refreshed_blocks", u.clone()),
            DataField::new("read_bytes", u.clone()),
            DataField::new("written_bytes", u.clone()),
            DataField::new("status", s.clone()),
            DataField::new("duration_ms", u),
            DataField::new_nullable("error", s),
        ]))
    }
}
