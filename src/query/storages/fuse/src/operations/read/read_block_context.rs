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

use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;
use databend_storages_common_io::ReadSettings;

use super::block_format::FuseParquetBlockFormat;
use super::parquet_data_source::ParquetDataSource;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::io::BlockReadContext;
use crate::io::VirtualBlockReadResult;
use crate::io::VirtualColumnReader;

pub struct ReadBlockContext {
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    block_read_ctx: BlockReadContext,
    block_format: FuseParquetBlockFormat,
    virtual_reader: Arc<Option<VirtualColumnReader>>,
    table_info: Arc<TableInfo>,
}

impl ReadBlockContext {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        storage_format: FuseStorageFormat,
        block_read_ctx: BlockReadContext,
        block_format: FuseParquetBlockFormat,
        virtual_reader: Arc<Option<VirtualColumnReader>>,
        table_info: Arc<TableInfo>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            read_settings: ReadSettings::from_ctx(&ctx)?,
            storage_format,
            block_read_ctx,
            block_format,
            virtual_reader,
            table_info,
        }))
    }

    #[inline]
    pub fn read_settings(&self) -> ReadSettings {
        self.read_settings
    }

    #[async_backtrace::framed]
    pub async fn read_data(&self, part: PartInfoPtr) -> Result<ParquetDataSource> {
        let fuse_part = FuseBlockPartInfo::from_part(&part)?;

        let virtual_source = self.read_virtual_data(fuse_part).await;
        let ignore_column_ids = virtual_source
            .as_ref()
            .and_then(|source| source.ignore_column_ids.clone());

        let data = self
            .block_format
            .read_data_by_merge_io(
                &self.block_read_ctx,
                &self.read_settings,
                &fuse_part.data_files(),
                &ignore_column_ids,
            )
            .await
            .map_err(|err| missing_table_file_error(&self.table_info, "Block file", err))?;

        Ok(ParquetDataSource {
            data,
            virtual_data: virtual_source,
            condition: None,
            io_skipped: false,
        })
    }

    async fn read_virtual_data(
        &self,
        fuse_part: &FuseBlockPartInfo,
    ) -> Option<VirtualBlockReadResult> {
        if !matches!(self.storage_format, FuseStorageFormat::Parquet) {
            return None;
        }

        let virtual_reader = self.virtual_reader.as_ref().as_ref()?;
        let virtual_block_meta = fuse_part
            .block_meta_index
            .as_ref()
            .and_then(|block_meta| block_meta.virtual_block_meta.as_ref());

        virtual_reader
            .read_parquet_data_by_merge_io(
                &self.read_settings,
                &virtual_block_meta,
                fuse_part.nums_rows,
            )
            .await
    }
}

/// Names the table in the error of a table file that a read did not find. `file_kind`
/// names the file in the message, such as "Block file".
///
/// A commit to a TRANSIENT table purges the files that its new snapshot no longer
/// references. An append-only `INSERT` still references the old block files, so it removes
/// none of them. A commit that replaces or deletes data (`DELETE`, `UPDATE`, `MERGE`,
/// `INSERT OVERWRITE`, `COMPACT`) removes the old block files, and a read that started on
/// the old snapshot then does not find them. The error of the object store gives only the
/// path of the file.
pub(super) fn missing_table_file_error(
    table_info: &TableInfo,
    file_kind: &str,
    err: ErrorCode,
) -> ErrorCode {
    if err.code() != ErrorCode::STORAGE_NOT_FOUND {
        return err;
    }
    let table = &table_info.desc;
    let hint = if table_info.meta.options.contains_key("TRANSIENT") {
        format!(
            "{file_kind} of TRANSIENT table {table} is missing. TRANSIENT tables keep no \
             history: a concurrent commit (such as DELETE, UPDATE, MERGE, INSERT OVERWRITE, \
             or COMPACT) may have purged the file during this read. Avoid concurrent reads \
             and data-replacing writes, or recreate the table without TRANSIENT (for example \
             with a short `data_retention_period_in_hours`)."
        )
    } else {
        format!(
            "{file_kind} of table {table} is missing. A concurrent VACUUM or `DROP TABLE ... \
             ALL` may have purged the file during this read. Check table options \
             `data_retention_period_in_hours` and `data_retention_num_snapshots_to_keep`, or \
             setting `data_retention_time_in_days`."
        )
    };
    err.add_message(hint)
}
