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

use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;

/// The result of `OPTIMIZE`: one row for each action on each table.
pub fn maintenance_report_schema() -> DataSchemaRef {
    let uint64 = || DataType::Number(NumberDataType::UInt64);
    Arc::new(DataSchema::new(vec![
        DataField::new("database", DataType::String),
        DataField::new("table", DataType::String),
        DataField::new("action", DataType::String),
        DataField::new("status", DataType::String),
        DataField::new("blocks_before", uint64()),
        DataField::new("blocks_after", uint64()),
        DataField::new("refreshed_blocks", uint64()),
        DataField::new("components", DataType::String),
        DataField::new("read_bytes", uint64()),
        DataField::new("written_bytes", uint64()),
        DataField::new("duration_ms", uint64()),
        DataField::new_nullable("error", DataType::String),
    ]))
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum MaintenanceTarget {
    Table,
    MaterializedView { table_id: u64 },
}
