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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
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

/// Target object identity pinned at bind/hook or authorization time so execution aborts if the
/// table name later resolves to another database, another table ID, or a different temporary status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PinnedTableTarget {
    pub database_id: Option<u64>,
    pub table_id: u64,
    pub is_temp: Option<bool>,
}

impl PinnedTableTarget {
    pub const fn table_id(table_id: u64) -> Self {
        Self {
            database_id: None,
            table_id,
            is_temp: None,
        }
    }
}

/// Shared write-once authorization pin cloned across multi-stage maintenance plans.
#[derive(Clone, Debug)]
pub struct MaintenanceAuthPin<T>(Arc<OnceLock<T>>);

impl<T> Default for MaintenanceAuthPin<T> {
    fn default() -> Self {
        Self(Arc::new(OnceLock::new()))
    }
}

impl<T: Copy + Eq> MaintenanceAuthPin<T> {
    pub fn pinned(val: T) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(val);
        Self(Arc::new(cell))
    }

    /// Pins `val` once; subsequent calls succeed only if `val` equals the already-pinned target.
    pub fn pin(&self, val: T) -> Result<()> {
        match self.0.set(val) {
            Ok(()) => Ok(()),
            Err(_) if self.0.get() == Some(&val) => Ok(()),
            Err(_) => Err(ErrorCode::InvalidOperation(
                "Maintenance target changed during authorization",
            )),
        }
    }

    pub fn get(&self) -> Option<T> {
        self.0.get().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_auth_pin_is_write_once_and_rejects_mismatched_repin() {
        let pin = MaintenanceAuthPin::default();
        let stage_clone = pin.clone();
        assert_eq!(pin.get(), None);

        let target = PinnedTableTarget {
            database_id: Some(10),
            table_id: 42,
            is_temp: Some(false),
        };
        pin.pin(target).unwrap();
        assert_eq!(stage_clone.get(), Some(target));

        // Re-pinning the exact same target from a later stage succeeds.
        stage_clone.pin(target).unwrap();

        // Any divergence in database_id, table_id, or temporary status fails without overwriting.
        for mismatched in [
            PinnedTableTarget {
                database_id: Some(11),
                ..target
            },
            PinnedTableTarget {
                table_id: 43,
                ..target
            },
            PinnedTableTarget {
                is_temp: Some(true),
                ..target
            },
        ] {
            let err = stage_clone.pin(mismatched).unwrap_err();
            assert_eq!(err.code(), ErrorCode::INVALID_OPERATION);
            assert_eq!(pin.get(), Some(target));
        }
    }
}
