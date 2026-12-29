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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader;
use opendal::Buffer;
use parking_lot::Mutex;

use super::SpillTarget;
use super::Spiller;
use super::record_read_profile;
use super::serialize::Layout;
use super::serialize::deserialize_block;
use super::serialize::serialize_blocks;
use super::spiller::SpillBuffer;
use super::store::SpillFile;
use super::store::SpillStore;
use super::store::task_lost;
use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

/// Writes one file per spill, for sort and Hilbert recluster, in the format that `spilling_file_format` selects.
#[derive(Clone)]
pub struct SortSpillerImpl(Arc<SortStorage>);

struct SortStorage {
    spiller: Spiller,
    memory_settings: MemorySettings,
    use_parquet: bool,
    /// By path: the sort passes its blocks between processors in block metas, which cannot hold
    /// the files.
    files: Mutex<HashMap<String, SortFile>>,
}

#[derive(Clone)]
struct SortFile {
    file: SpillFile,
    layout: Layout,
}

impl SortSpillerImpl {
    pub fn new(ctx: Arc<QueryContext>) -> Result<Self> {
        let settings = ctx.get_settings();
        Ok(Self(Arc::new(SortStorage {
            memory_settings: MemorySettings::from_sort_settings(&ctx)?,
            use_parquet: settings.get_spilling_file_format()?.is_parquet(),
            spiller: Spiller::create(ctx),
            files: Default::default(),
        })))
    }
}

impl SortSpiller for SortSpillerImpl {
    type Reader = SortReader;

    fn spill(&self, blocks: Vec<DataBlock>) -> Result<String> {
        let start = Instant::now();
        let storage = &self.0;
        let mut buffer = SpillBuffer::default();
        let (layout, _) = serialize_blocks(blocks, storage.use_parquet, &mut buffer)?;
        let file = storage
            .spiller
            .write_file(buffer.into_data(), start.elapsed());
        let path = file.path().to_owned();
        storage
            .files
            .lock()
            .insert(path.clone(), SortFile { file, layout });
        Ok(path)
    }

    fn reader(&self, path: &str) -> Result<SortReader> {
        let storage = &self.0;
        let SortFile { file, layout } = storage
            .files
            .lock()
            .get(path)
            .cloned()
            .ok_or_else(|| ErrorCode::Internal(format!("Missing sort spill file: {path}")))?;
        let store = storage.spiller.store();
        Ok(SortReader {
            receiver: read_file(store, file),
            layout,
            target: store.target(),
        })
    }

    fn memory_settings(&self) -> &MemorySettings {
        &self.0.memory_settings
    }
}

pub(super) fn read_file(
    store: &SpillStore,
    file: SpillFile,
) -> async_channel::Receiver<Result<Buffer>> {
    let (sender, receiver) = async_channel::bounded(1);
    store.spawn("spill_read_file", async move {
        if !sender.is_closed() {
            let _ = sender.send(file.read().await).await;
        }
    });
    receiver
}

pub struct SortReader {
    receiver: async_channel::Receiver<Result<Buffer>>,
    layout: Layout,
    target: SpillTarget,
}

impl SpillReader for SortReader {
    fn read(self) -> Result<DataBlock> {
        let start = Instant::now();
        let data = self.receiver.recv_blocking().map_err(|_| task_lost())??;
        let size = data.len();
        let block = deserialize_block(&self.layout, data)?;
        record_read_profile(self.target, start.elapsed(), size);
        Ok(block)
    }
}
