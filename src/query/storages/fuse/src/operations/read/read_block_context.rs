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
use databend_common_exception::Result;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_io::TrimmedRead;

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
    virtual_reader: Arc<Option<VirtualColumnReader>>,
}

impl ReadBlockContext {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        storage_format: FuseStorageFormat,
        block_read_ctx: BlockReadContext,
        virtual_reader: Arc<Option<VirtualColumnReader>>,
    ) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            read_settings: ReadSettings::from_ctx(&ctx)?,
            storage_format,
            block_read_ctx,
            virtual_reader,
        }))
    }

    #[inline]
    pub fn read_settings(&self) -> ReadSettings {
        self.read_settings
    }

    #[inline]
    pub fn storage_format(&self) -> FuseStorageFormat {
        self.storage_format
    }

    #[inline]
    pub fn has_virtual_reader(&self) -> bool {
        self.virtual_reader.as_ref().is_some()
    }

    #[inline]
    pub fn virtual_reader(&self) -> Arc<Option<VirtualColumnReader>> {
        self.virtual_reader.clone()
    }

    #[async_backtrace::framed]
    pub async fn read_base_only(
        &self,
        fuse_part: &FuseBlockPartInfo,
    ) -> Result<crate::io::BlockReadResult> {
        self.block_read_ctx
            .read_files_by_merge_io(&self.read_settings, &fuse_part.data_files(), &None)
            .await
    }

    pub async fn read_trimmed(
        &self,
        part: &FuseBlockPartInfo,
        plan: TrimmedRead,
    ) -> Result<ParquetDataSource> {
        debug_assert!(!self.has_virtual_reader());
        let data = self
            .block_read_ctx
            .read_trimmed(&part.location, plan)
            .await?;
        Ok(ParquetDataSource {
            data,
            virtual_data: None,
            condition: None,
            io_skipped: false,
            early: None,
        })
    }

    #[async_backtrace::framed]
    pub async fn read_data(&self, part: PartInfoPtr) -> Result<ParquetDataSource> {
        let fuse_part = FuseBlockPartInfo::from_part(&part)?;
        let data_files = fuse_part.data_files();

        let Some(virtual_reader) = self.virtual_reader.as_ref().as_ref() else {
            let data = self
                .block_read_ctx
                .read_files_by_merge_io(&self.read_settings, &data_files, &None)
                .await?;
            return Ok(ParquetDataSource {
                data,
                virtual_data: None,
                condition: None,
                io_skipped: false,
                early: None,
            });
        };

        let virtual_block_meta = fuse_part
            .block_meta_index
            .as_ref()
            .and_then(|block_meta| block_meta.virtual_block_meta.as_ref());
        let planned_ignore = if matches!(self.storage_format, FuseStorageFormat::Parquet) {
            virtual_reader.planned_ignore_column_ids(virtual_block_meta)
        } else {
            None
        };

        let (virtual_source, base_res) = tokio::join!(
            self.read_virtual_data(fuse_part),
            self.block_read_ctx.read_files_by_merge_io(
                &self.read_settings,
                &data_files,
                &planned_ignore,
            ),
        );

        let data = if virtual_source.is_none() && planned_ignore.is_some() {
            // Virtual sidecar read failed after skipping ignored source columns;
            // re-read the base block with all projected source columns intact.
            self.block_read_ctx
                .read_files_by_merge_io(&self.read_settings, &data_files, &None)
                .await?
        } else {
            base_res?
        };

        Ok(ParquetDataSource {
            data,
            virtual_data: virtual_source,
            condition: None,
            io_skipped: false,
            early: None,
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
