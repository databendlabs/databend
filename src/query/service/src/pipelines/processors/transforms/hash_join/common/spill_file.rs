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
use std::sync::Mutex;
use std::sync::PoisonError;

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::ProgressValues;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline_transforms::traits::Location;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use parquet::file::metadata::RowGroupMetaData;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::Layout;
use crate::spillers::SpillAdapter;
use crate::spillers::SpillTarget;
use crate::spillers::SpillsBufferPool;
use crate::spillers::SpillsDataReader;
use crate::spillers::SpillsDataWriter;

/// Row groups of one spill file.
#[derive(Clone, Debug)]
pub struct SpillMetadata {
    pub path: String,
    pub row_groups: Vec<RowGroupMetaData>,
}

impl SpillMetadata {
    /// Reads the row groups in order, one block each.
    pub fn reader(self, schema: DataSchemaRef, settings: ReadSettings) -> Result<SpillsDataReader> {
        let data_operator = DataOperator::instance();
        SpillsBufferPool::instance().reader(
            data_operator.spill_operator(),
            self.path,
            schema,
            self.row_groups,
            SpillTarget::from_storage_params(data_operator.spill_params()),
            settings,
        )
    }
}

/// Writes the blocks spilled by one join processor to one file.
pub struct JoinSpillWriter {
    path: String,
    /// Never locked: a `Join` must be `Sync`, which the Parquet writer is not.
    writer: Mutex<SpillsDataWriter>,
}

impl JoinSpillWriter {
    pub fn create(location_prefix: &str, writer_pool_bytes: usize) -> Result<JoinSpillWriter> {
        let data_operator = DataOperator::instance();
        let path = format!("{}/{}", location_prefix, GlobalUniq::unique());
        let writer = SpillsBufferPool::instance().writer(
            data_operator.spill_operator(),
            path.clone(),
            writer_pool_bytes,
            SpillTarget::from_storage_params(data_operator.spill_params()),
        )?;

        Ok(JoinSpillWriter {
            path,
            writer: Mutex::new(writer),
        })
    }

    /// Writes `block` as one row group.
    pub fn write(&mut self, block: DataBlock) -> Result<()> {
        let writer = self
            .writer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        writer.write(block)?;
        writer.flush()
    }

    /// Closes the file and records it in the query. `None` if nothing was written.
    pub fn close(self, ctx: &Arc<QueryContext>) -> Result<Option<SpillMetadata>> {
        let writer = self
            .writer
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let (written, row_groups) = writer.close()?;
        ctx.add_spill_file(
            Location::Remote(self.path.clone()),
            Layout::Parquet,
            written,
        );

        if row_groups.is_empty() {
            return Ok(None);
        }

        ctx.get_join_spill_progress().incr(&ProgressValues {
            rows: row_groups.iter().map(|rg| rg.num_rows() as usize).sum(),
            bytes: written,
        });
        Ok(Some(SpillMetadata {
            path: self.path,
            row_groups,
        }))
    }
}
