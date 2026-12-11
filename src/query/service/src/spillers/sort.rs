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
use std::fs::File;
use std::io::Read;
use std::io::Write;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::time::Instant;

use arrow_schema::Schema;
use databend_base::uniq_id::GlobalUniq;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::spawn_blocking;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader;
use databend_common_storage::DataOperator;
use databend_storages_common_cache::TempDir;
use databend_storages_common_cache::TempDirManager;
use databend_storages_common_cache::TempPath;
use opendal::Buffer;
use opendal::Operator;

use super::Location;
use super::SpillTarget;
use super::SpillsBufferPool;
use super::record_read_profile;
use super::record_write_profile;
use super::serialize::Layout;
use super::serialize::LocalIpcZstdLayout;
use super::serialize::deserialize_block;
use super::serialize::deserialize_local_ipc_zstd;
use super::serialize::serialize_blocks;
use super::serialize::serialize_local_ipc_zstd;
use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextSettings;

const LOCAL_SPILL_PREFIX: &str = "local:";
/// Maximum number of local sort-spill blocks compressed and written concurrently
/// on background blocking threads per node (`<= 4 * 20 MiB = 80 MiB` in-flight).
/// Offloading `serialize_local_ipc_zstd` keeps `TransformSort` draining Flight
/// receive channels without triggering cross-node exchange backpressure.
const MAX_IN_FLIGHT_LOCAL_SPILLS: usize = 4;

#[derive(Clone)]
enum LocalSpillLayout {
    IpcZstd(LocalIpcZstdLayout),
    Standard(Layout),
}

struct PendingLocalSpill {
    state: Mutex<Option<Result<()>>>,
    cv: Condvar,
}

impl PendingLocalSpill {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
            cv: Condvar::new(),
        }
    }

    fn finish(&self, result: Result<()>) {
        let mut guard = self.state.lock().unwrap();
        if guard.is_none() {
            *guard = Some(result);
            self.cv.notify_all();
        }
    }

    fn wait(&self) -> Result<()> {
        let mut guard = self.state.lock().unwrap();
        while guard.is_none() {
            guard = self.cv.wait(guard).unwrap();
        }
        guard.as_ref().unwrap().clone()
    }
}

struct PendingLocalSpillGuard {
    pending: Arc<PendingLocalSpill>,
    completed: bool,
}

impl PendingLocalSpillGuard {
    fn finish(mut self, result: Result<()>) {
        self.completed = true;
        self.pending.finish(result);
    }
}

impl Drop for PendingLocalSpillGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.pending.finish(Err(ErrorCode::Internal(
                "Local sort spill background task cancelled",
            )));
        }
    }
}

struct LocalSpillWriteBudget {
    in_flight: Mutex<usize>,
    cv: Condvar,
    limit: usize,
}

impl LocalSpillWriteBudget {
    fn new(limit: usize) -> Self {
        Self {
            in_flight: Mutex::new(0),
            cv: Condvar::new(),
            limit: limit.max(1),
        }
    }

    fn acquire(self: &Arc<Self>) -> LocalSpillWritePermit {
        let mut guard = self.in_flight.lock().unwrap();
        while *guard >= self.limit {
            guard = self.cv.wait(guard).unwrap();
        }
        *guard += 1;
        LocalSpillWritePermit(self.clone())
    }
}

struct LocalSpillWritePermit(Arc<LocalSpillWriteBudget>);

impl Drop for LocalSpillWritePermit {
    fn drop(&mut self) {
        let mut guard = self.0.in_flight.lock().unwrap();
        *guard -= 1;
        self.0.cv.notify_one();
    }
}

enum LocalSpillEntry {
    Pending(Arc<PendingLocalSpill>),
    Ready(TempPath, LocalSpillLayout),
    RemoteFallback(String),
}

enum LocalReadTarget {
    File(File, LocalSpillLayout),
    Remote(String),
}

struct SortLocalDisk {
    query_id: String,
    disk_bytes_limit: usize,
    temp_dir: Arc<TempDir>,
    schema_cache: OnceLock<(DataSchemaRef, Arc<Schema>)>,
    files: RwLock<HashMap<String, LocalSpillEntry>>,
    write_budget: Arc<LocalSpillWriteBudget>,
}

impl Drop for SortLocalDisk {
    fn drop(&mut self) {
        self.files.get_mut().unwrap().clear();
        let _ = TempDirManager::instance().drop_disk_spill_dir_if_empty(&self.query_id);
    }
}

#[derive(Clone)]
pub struct SortSpillerImpl(Arc<SortStorage>);

struct SortStorage {
    ctx: Arc<QueryContext>,
    operator: Operator,
    local_disk: Option<SortLocalDisk>,
    buffer_pool: Arc<SpillsBufferPool>,
    memory_settings: MemorySettings,
    use_parquet: bool,
    writer_pool_bytes: usize,
    target: SpillTarget,
}

impl SortSpillerImpl {
    pub fn new(ctx: Arc<QueryContext>) -> Result<Self> {
        Self::create(ctx, false)
    }

    /// Create a sort spiller that writes to local NVMe (`TempDirManager`) first
    /// and transparently falls back to `spill_operator()` when local quota is
    /// unavailable or exhausted. Local files are scoped to this spiller and
    /// removed automatically on drop.
    pub fn new_local_first(ctx: Arc<QueryContext>) -> Result<Self> {
        Self::create(ctx, true)
    }

    fn create(ctx: Arc<QueryContext>, prefer_local_disk: bool) -> Result<Self> {
        let settings = ctx.get_settings();
        let data_operator = DataOperator::instance();
        let local_disk = if prefer_local_disk {
            let disk_bytes_limit = GlobalConfig::instance().spill.sort_spill_bytes_limit();
            let query_id = ctx.get_id();
            TempDirManager::instance()
                .get_disk_spill_dir(disk_bytes_limit, &query_id)
                .map(|temp_dir| SortLocalDisk {
                    query_id,
                    disk_bytes_limit,
                    temp_dir,
                    schema_cache: OnceLock::new(),
                    files: RwLock::new(HashMap::new()),
                    write_budget: Arc::new(LocalSpillWriteBudget::new(MAX_IN_FLIGHT_LOCAL_SPILLS)),
                })
        } else {
            None
        };
        Ok(Self(Arc::new(SortStorage {
            memory_settings: MemorySettings::from_sort_settings(&ctx)?,
            use_parquet: settings.get_spilling_file_format()?.is_parquet(),
            writer_pool_bytes: settings
                .get_spill_writer_memory_pool_size_mb()?
                .saturating_mul(1024 * 1024),
            operator: data_operator.spill_operator(),
            local_disk,
            target: SpillTarget::from_storage_params(data_operator.spill_params()),
            buffer_pool: SpillsBufferPool::instance(),
            ctx,
        })))
    }
}

impl SortStorage {
    fn write_remote_block(&self, block: DataBlock, start: Instant) -> Result<String> {
        let path = format!(
            "{}/{}",
            self.ctx.query_id_spill_prefix(),
            GlobalUniq::unique()
        );
        let mut writer = self.buffer_pool.buffer_writer(
            self.operator.clone(),
            path.clone(),
            self.writer_pool_bytes,
        )?;
        let (layout, size) = serialize_blocks(vec![block], self.use_parquet, &mut writer)?;
        writer.close()?;
        // Publish only after the background writer has closed the complete file.
        self.ctx
            .add_spill_file(Location::Remote(path.clone()), layout);
        self.ctx.incr_spill_progress(1, size);
        record_write_profile(self.target, start.elapsed(), size);
        Ok(path)
    }

    fn write_local_entry(
        &self,
        local: &SortLocalDisk,
        block: DataBlock,
        start: Instant,
    ) -> Result<LocalSpillEntry> {
        if let Some((ipc_layout, compressed)) =
            serialize_local_ipc_zstd(&block, &local.schema_cache)?
        {
            let size = compressed.len();
            if let Some(temp_path) = local.temp_dir.new_file_with_size(size)? {
                std::fs::write(temp_path.as_ref(), &compressed)?;
                record_write_profile(SpillTarget::Local, start.elapsed(), size);
                return Ok(LocalSpillEntry::Ready(
                    temp_path,
                    LocalSpillLayout::IpcZstd(ipc_layout),
                ));
            }
            let remote = self.write_remote_block(block, start)?;
            return Ok(LocalSpillEntry::RemoteFallback(remote));
        }

        let mut encoded = Vec::new();
        let (layout, size) = serialize_blocks(vec![block], self.use_parquet, &mut encoded)?;
        if let Some(temp_path) = local.temp_dir.new_file_with_size(size)? {
            std::fs::write(temp_path.as_ref(), &encoded)?;
            record_write_profile(SpillTarget::Local, start.elapsed(), size);
            return Ok(LocalSpillEntry::Ready(
                temp_path,
                LocalSpillLayout::Standard(layout),
            ));
        }
        let path = format!(
            "{}/{}",
            self.ctx.query_id_spill_prefix(),
            GlobalUniq::unique()
        );
        let mut writer = self.buffer_pool.buffer_writer(
            self.operator.clone(),
            path.clone(),
            self.writer_pool_bytes,
        )?;
        writer.write_all(&encoded)?;
        writer.close()?;
        self.ctx
            .add_spill_file(Location::Remote(path.clone()), layout);
        self.ctx.incr_spill_progress(1, size);
        record_write_profile(self.target, start.elapsed(), size);
        Ok(LocalSpillEntry::RemoteFallback(path))
    }
}

impl SortSpiller for SortSpillerImpl {
    type Reader = SortReader;

    fn spill(&self, block: DataBlock) -> Result<String> {
        let start = Instant::now();
        let storage = &self.0;
        if let Some(local) = &storage.local_disk {
            let block_mem_bytes = block.memory_size().max(1 << 20);
            let min_headroom = block_mem_bytes.saturating_mul(MAX_IN_FLIGHT_LOCAL_SPILLS);
            if TempDirManager::instance().available_disk_bytes(local.disk_bytes_limit)
                >= min_headroom
            {
                let permit = local.write_budget.acquire();
                let key = format!("{LOCAL_SPILL_PREFIX}{}", GlobalUniq::unique());
                let pending = Arc::new(PendingLocalSpill::new());
                local
                    .files
                    .write()
                    .unwrap()
                    .insert(key.clone(), LocalSpillEntry::Pending(pending.clone()));

                let storage_arc = storage.clone();
                let key_bg = key.clone();
                GlobalIORuntime::instance().spawn(async move {
                    let _ = spawn_blocking(move || {
                        let _permit = permit;
                        let guard = PendingLocalSpillGuard {
                            pending,
                            completed: false,
                        };
                        let local = storage_arc.local_disk.as_ref().unwrap();
                        match storage_arc.write_local_entry(local, block, start) {
                            Ok(entry) => {
                                let mut files = local.files.write().unwrap();
                                if let Some(slot) = files.get_mut(&key_bg) {
                                    *slot = entry;
                                }
                                drop(files);
                                guard.finish(Ok(()));
                            }
                            Err(err) => {
                                local.files.write().unwrap().remove(&key_bg);
                                guard.finish(Err(err));
                            }
                        }
                    })
                    .await;
                });
                return Ok(key);
            }

            match storage.write_local_entry(local, block, start)? {
                LocalSpillEntry::Ready(temp_path, layout) => {
                    let file_name = temp_path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .ok_or_else(|| ErrorCode::Internal("Invalid local sort spill file name"))?
                        .to_owned();
                    let key = format!("{LOCAL_SPILL_PREFIX}{file_name}");
                    local
                        .files
                        .write()
                        .unwrap()
                        .insert(key.clone(), LocalSpillEntry::Ready(temp_path, layout));
                    return Ok(key);
                }
                LocalSpillEntry::RemoteFallback(path) => return Ok(path),
                LocalSpillEntry::Pending(_) => unreachable!(),
            }
        }

        storage.write_remote_block(block, start)
    }

    fn reader(&self, path: &str) -> Result<SortReader> {
        let storage = &self.0;
        let remote_path = if path.starts_with(LOCAL_SPILL_PREFIX) {
            let local = storage.local_disk.as_ref().ok_or_else(|| {
                ErrorCode::Internal(format!("Missing local sort spill storage: {path}"))
            })?;
            // Wait if an async local spill is still compressing, then open the local
            // file handle under the map read lock (POSIX FD stays valid across unlink)
            // and prefetch bytes asynchronously on `GlobalIORuntime`'s blocking pool.
            let target = loop {
                let pending = {
                    let guard = local.files.read().unwrap();
                    match guard.get(path) {
                        Some(LocalSpillEntry::Ready(temp_path, layout)) => {
                            let file = File::open(temp_path.as_ref())?;
                            break LocalReadTarget::File(file, layout.clone());
                        }
                        Some(LocalSpillEntry::RemoteFallback(remote)) => {
                            break LocalReadTarget::Remote(remote.clone());
                        }
                        Some(LocalSpillEntry::Pending(pending)) => pending.clone(),
                        None => {
                            return Err(ErrorCode::Internal(format!(
                                "Missing local sort spill layout: {path}"
                            )));
                        }
                    }
                };
                pending.wait()?;
            };
            match target {
                LocalReadTarget::File(mut file, layout) => {
                    let (tx, rx) = async_channel::bounded(1);
                    GlobalIORuntime::instance().spawn(async move {
                        let res = spawn_blocking(move || {
                            let len = file.metadata().map(|m| m.len() as usize).unwrap_or(0);
                            let mut buf = Vec::with_capacity(len);
                            file.read_to_end(&mut buf)?;
                            Ok::<Buffer, ErrorCode>(Buffer::from(buf))
                        })
                        .await
                        .unwrap_or_else(|err| {
                            Err(ErrorCode::Internal(format!(
                                "Local sort spill read task failed: {err}"
                            )))
                        });
                        let _ = tx.send(res).await;
                    });
                    return Ok(SortReader {
                        receiver: rx,
                        layout,
                        target: SpillTarget::Local,
                    });
                }
                LocalReadTarget::Remote(remote) => remote,
            }
        } else {
            path.to_owned()
        };

        let layout = storage
            .ctx
            .get_spill_layout(&Location::Remote(remote_path.clone()))
            .ok_or_else(|| {
                ErrorCode::Internal(format!("Missing sort spill layout: {remote_path}"))
            })?;
        Ok(SortReader {
            receiver: storage
                .buffer_pool
                .read_buffer(storage.operator.clone(), remote_path),
            layout: LocalSpillLayout::Standard(layout),
            target: storage.target,
        })
    }

    fn remove(&self, path: &str) {
        if path.starts_with(LOCAL_SPILL_PREFIX)
            && let Some(local) = &self.0.local_disk
        {
            local.files.write().unwrap().remove(path);
        }
    }

    fn memory_settings(&self) -> &MemorySettings {
        &self.0.memory_settings
    }
}

pub struct SortReader {
    receiver: async_channel::Receiver<Result<Buffer>>,
    layout: LocalSpillLayout,
    target: SpillTarget,
}

impl SpillReader for SortReader {
    fn read(self) -> Result<DataBlock> {
        let start = Instant::now();
        let data = self
            .receiver
            .recv_blocking()
            .map_err(|err| ErrorCode::Internal(format!("Sort spill read interrupted: {err}")))??;
        let size = data.len();
        let block = match &self.layout {
            LocalSpillLayout::IpcZstd(layout) => deserialize_local_ipc_zstd(layout, data)?,
            LocalSpillLayout::Standard(layout) => deserialize_block(layout, data)?,
        };
        record_read_profile(self.target, start.elapsed(), size);
        Ok(block)
    }
}
