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

use std::mem;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::time::Duration;

use bytes::Bytes;
use databend_base::uniq_id::GlobalUniq;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use opendal::Buffer;
use opendal::ErrorKind;
use opendal::Operator;
use opendal::Writer;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::Layout;
use super::Location;
use super::SpillAdapter;
use super::codec::ChunkFormat;
use super::runtime::SpillRuntime;
use super::runtime::task_lost;

/// The smallest part S3 accepts, except for the last one.
const PART_SIZE: usize = 5 << 20;
/// An object is closed once it holds this much. The storage client keeps the parts of an open
/// object in memory, and a closed one can be read.
const OBJECT_SIZE: u64 = 64 << 20;
const UPLOADS_PER_OBJECT: usize = 16;
/// Bounds the cleanup of an object nobody will read.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Frees the memory of an object once its upload ended, however it did.
struct UploadGuard {
    runtime: Arc<SpillRuntime>,
    id: u64,
    failure: Arc<OnceLock<ErrorCode>>,
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let _ = self.failure.set(task_lost());
        }
        self.runtime.uploads.free(self.id);
    }
}

#[derive(Clone)]
enum ObjectState {
    Uploading,
    Ready,
    Failed(ErrorCode),
}

/// An object that holds chunks. Its upload is abandoned once nobody holds it.
pub(super) struct SpillObject {
    id: u64,
    path: String,
    state: watch::Receiver<ObjectState>,
    packer: Weak<ObjectPacker>,
}

impl SpillObject {
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Finishes the object if it is still being written, so that it becomes readable.
    pub fn close(&self) {
        if let Some(packer) = self.packer.upgrade() {
            packer.close_object(self.id);
        }
    }

    /// Waits until the object can be read.
    pub async fn ready(&self) -> Result<()> {
        let mut state = self.state.clone();
        let state = state
            .wait_for(|state| !matches!(state, ObjectState::Uploading))
            .await
            .map_err(|_| task_lost())?;
        match &*state {
            ObjectState::Failed(err) => Err(err.clone()),
            _ => Ok(()),
        }
    }
}

/// Rows written by one `SpillStore::write`.
#[derive(Clone)]
pub struct SpilledChunk(pub(super) Arc<ChunkInner>);

pub(super) struct ChunkInner {
    pub object: Arc<SpillObject>,
    pub offset: u64,
    pub bytes: usize,
    pub rows: usize,
    pub format: ChunkFormat,
}

impl SpilledChunk {
    pub fn rows(&self) -> usize {
        self.0.rows
    }

    /// Bytes in the storage.
    pub fn bytes(&self) -> usize {
        self.0.bytes
    }
}

struct OpenObject {
    /// Dropped before `parts`, so that an abandoned upload is not completed.
    object: Arc<SpillObject>,
    parts: async_channel::Sender<Buffer>,
    size: u64,
    tail: Vec<Bytes>,
    tail_bytes: usize,
}

impl OpenObject {
    fn push(&mut self, data: Vec<Bytes>) {
        for mut bytes in data {
            self.size += bytes.len() as u64;
            while self.tail_bytes + bytes.len() >= PART_SIZE {
                self.tail.push(bytes.split_to(PART_SIZE - self.tail_bytes));
                self.send_tail();
            }
            if !bytes.is_empty() {
                self.tail_bytes += bytes.len();
                self.tail.push(bytes);
            }
        }
    }

    fn send_tail(&mut self) {
        self.tail_bytes = 0;
        let part = Buffer::from(mem::take(&mut self.tail));
        // Fails only after the upload failed, which the next write or read reports.
        let _ = self.parts.try_send(part);
    }
}

/// Appends the chunks of a query to one open object at a time.
pub(super) struct ObjectPacker {
    operator: Operator,
    prefix: String,
    adapter: Arc<dyn SpillAdapter>,
    runtime: Arc<SpillRuntime>,
    open: Mutex<Option<OpenObject>>,
    /// The first upload that failed.
    failure: Arc<OnceLock<ErrorCode>>,
}

impl ObjectPacker {
    pub fn create(
        operator: Operator,
        prefix: String,
        adapter: Arc<dyn SpillAdapter>,
        runtime: Arc<SpillRuntime>,
    ) -> Arc<Self> {
        Arc::new(ObjectPacker {
            operator,
            prefix,
            adapter,
            runtime,
            open: Default::default(),
            failure: Default::default(),
        })
    }

    pub fn operator(&self) -> &Operator {
        &self.operator
    }

    pub fn runtime(&self) -> &Arc<SpillRuntime> {
        &self.runtime
    }

    /// Fails if an upload of the query failed: its data is lost.
    pub fn check_failure(&self) -> Result<()> {
        match self.failure.get() {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }

    /// Appends `data` in one piece. Returns the object and the offset in it. Waits while too much
    /// data is being uploaded.
    pub fn append(self: &Arc<Self>, data: Vec<Bytes>, len: usize) -> (Arc<SpillObject>, u64) {
        self.runtime.uploads.reserve(len);

        let mut slot = self.open.lock();
        let open = slot.get_or_insert_with(|| self.open_object());
        let object = open.object.clone();
        let offset = open.size;
        self.runtime.uploads.assign(object.id, len);
        open.push(data);
        if open.size >= OBJECT_SIZE {
            self.close(slot.take());
        }
        self.adapter.incr_spill_bytes(len);
        (object, offset)
    }

    /// Closes the object if it is the open one.
    pub fn close_object(&self, id: u64) {
        let mut slot = self.open.lock();
        if matches!(&*slot, Some(open) if open.object.id == id) {
            self.close(slot.take());
        }
    }

    fn close(&self, open: Option<OpenObject>) {
        if let Some(mut open) = open {
            if open.tail_bytes > 0 {
                open.send_tail();
            }
            open.parts.close();
            self.runtime.uploads.close(open.object.id);
        }
    }

    fn open_object(self: &Arc<Self>) -> OpenObject {
        let id = self.runtime.uploads.open(Arc::downgrade(self));

        let path = format!("{}/{}", self.prefix, GlobalUniq::unique());
        // Recorded first, so that the query deletes the object however the upload ends.
        self.adapter
            .add_spill_file(Location::Remote(path.clone()), Layout::Parquet, 0);

        let (parts, receiver) = async_channel::unbounded();
        let (state_tx, state) = watch::channel(ObjectState::Uploading);
        let guard = UploadGuard {
            runtime: self.runtime.clone(),
            id,
            failure: self.failure.clone(),
        };
        self.runtime.spawn("SpillUpload", {
            let operator = self.operator.clone();
            let path = path.clone();
            let failure = self.failure.clone();
            async move {
                let result = upload(&operator, &path, &receiver, &state_tx).await;
                receiver.close();
                while receiver.try_recv().is_ok() {}
                drop(guard);
                state_tx.send_replace(match result {
                    Ok(()) => ObjectState::Ready,
                    Err(err) => {
                        let _ = failure.set(err.clone());
                        ObjectState::Failed(err)
                    }
                });
            }
        });

        OpenObject {
            object: Arc::new(SpillObject {
                id,
                path,
                state,
                packer: Arc::downgrade(self),
            }),
            parts,
            size: 0,
            tail: vec![],
            tail_bytes: 0,
        }
    }
}

impl Drop for ObjectPacker {
    fn drop(&mut self) {
        let Some(open) = self.open.get_mut().take() else {
            return;
        };
        if Arc::strong_count(&open.object) == 1 {
            // Nobody will read it: dropping it abandons the upload.
            self.runtime.uploads.close(open.object.id);
        } else {
            self.close(Some(open));
        }
    }
}

/// Uploads the parts of one object, until the channel is closed or nobody holds the object.
async fn upload(
    operator: &Operator,
    path: &str,
    parts: &async_channel::Receiver<Buffer>,
    state: &watch::Sender<ObjectState>,
) -> Result<()> {
    let mut writer = operator
        .writer_with(path)
        .concurrent(UPLOADS_PER_OBJECT)
        .await?;
    match upload_parts(&mut writer, parts, state).await {
        Ok(true) if !state.is_closed() => Ok(()),
        Ok(true) => {
            delete(operator, path).await;
            Ok(())
        }
        Ok(false) => {
            abort(writer, operator, path).await;
            Ok(())
        }
        Err(err) => {
            abort(writer, operator, path).await;
            Err(err.into())
        }
    }
}

/// Returns whether the object was written, or false if nobody holds it.
async fn upload_parts(
    writer: &mut Writer,
    parts: &async_channel::Receiver<Buffer>,
    state: &watch::Sender<ObjectState>,
) -> opendal::Result<bool> {
    loop {
        let part = tokio::select! {
            biased;
            _ = state.closed() => return Ok(false),
            part = parts.recv() => part,
        };
        match part {
            Ok(part) => writer.write(part).await?,
            Err(_) => break,
        }
    }
    writer.close().await?;
    Ok(true)
}

/// Unlike an object, the parts of an unfinished upload are not listed, so nothing else would
/// delete them.
async fn abort(mut writer: Writer, operator: &Operator, path: &str) {
    match tokio::time::timeout(CLEANUP_TIMEOUT, writer.abort()).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) if err.kind() == ErrorKind::Unsupported => {}
        Ok(Err(err)) => log::warn!("Failed to abort the spill upload {path}: {err}"),
        Err(_) => log::warn!("Timed out aborting the spill upload {path}"),
    }
    // The object exists if only the response of its completion was lost.
    delete(operator, path).await;
}

async fn delete(operator: &Operator, path: &str) {
    match tokio::time::timeout(CLEANUP_TIMEOUT, operator.delete(path)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => log::warn!("Failed to delete the spill file {path}: {err}"),
        Err(_) => log::warn!("Timed out deleting the spill file {path}"),
    }
}
