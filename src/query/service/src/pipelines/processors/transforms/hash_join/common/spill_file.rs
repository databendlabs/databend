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

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::SpillTarget;
use crate::spillers::SpilledRowGroup;
use crate::spillers::SpillsBufferPool;
use crate::spillers::SpillsDataReader;

/// Row groups spilled by one join processor, which one processor reads back.
#[derive(Clone, Debug)]
pub struct SpillMetadata {
    pub row_groups: Vec<SpilledRowGroup>,
}

impl SpillMetadata {
    /// Reads the row groups in order, one block each.
    pub fn reader(self, schema: DataSchemaRef, settings: ReadSettings) -> Result<SpillsDataReader> {
        let data_operator = DataOperator::instance();
        SpillsBufferPool::instance().reader(
            data_operator.spill_operator(),
            schema,
            self.row_groups,
            SpillTarget::from_storage_params(data_operator.spill_params()),
            settings,
        )
    }
}

/// Writes the blocks spilled by one join processor, each to a file of its own.
pub struct JoinSpillWriter {
    location_prefix: String,
    row_groups: Vec<SpilledRowGroup>,
    written: usize,
}

impl JoinSpillWriter {
    pub fn create(location_prefix: &str) -> JoinSpillWriter {
        JoinSpillWriter {
            location_prefix: location_prefix.to_string(),
            row_groups: vec![],
            written: 0,
        }
    }

    pub fn write(&mut self, ctx: &Arc<QueryContext>, block: DataBlock) -> Result<()> {
        let data_operator = DataOperator::instance();
        let path = format!("{}/{}", self.location_prefix, GlobalUniq::unique());
        let mut writer = SpillsBufferPool::instance().writer(
            data_operator.spill_operator(),
            path,
            SpillTarget::from_storage_params(data_operator.spill_params()),
        );
        writer.write(block)?;
        let (written, row_groups) = writer.close()?;
        if let Some(row_group) = row_groups.first() {
            row_group.file.register(ctx);
        }
        self.written += written;
        self.row_groups.extend(row_groups);
        Ok(())
    }

    /// `None` if nothing was written.
    pub fn finish(self, ctx: &Arc<QueryContext>) -> Option<SpillMetadata> {
        if self.row_groups.is_empty() {
            return None;
        }

        ctx.get_join_spill_progress().incr(&ProgressValues {
            rows: self.row_groups.iter().map(SpilledRowGroup::num_rows).sum(),
            bytes: self.written,
        });
        Some(SpillMetadata {
            row_groups: self.row_groups,
        })
    }
}
