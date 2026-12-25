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

//! An in-process, in-memory S3 server that backs the storage of unit tests.
//!
//! The server starts once per process and is shared by every test in it;
//! [`MockS3::storage_params`] hands each caller a fresh root, so tests do not
//! see each other's data. Requests go through the real S3 client of opendal
//! over plain HTTP on a loopback port, so the params need
//! `storage.allow_insecure`. It implements the object operations opendal
//! issues; bucket management, versioning and checksums are not modeled.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use bytes::Bytes;
use bytes::BytesMut;
use databend_base::uniq_id::GlobalUniq;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use futures::TryStreamExt;
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto::Builder as ConnBuilder;
use parking_lot::Mutex;
use parking_lot::RwLock;
use s3s::S3;
use s3s::S3Request;
use s3s::S3Response;
use s3s::S3Result;
use s3s::auth::SimpleAuth;
use s3s::dto::*;
use s3s::s3_error;
use s3s::service::S3ServiceBuilder;

pub const MOCK_S3_BUCKET: &str = "databend";
pub const MOCK_S3_ACCESS_KEY_ID: &str = "databend-test";
pub const MOCK_S3_SECRET_ACCESS_KEY: &str = "databend-test-secret";
pub const MOCK_S3_REGION: &str = "us-east-1";

pub struct MockS3 {
    endpoint_url: String,
    objects: Arc<RwLock<BTreeMap<String, StoredObject>>>,
}

static MOCK_S3: OnceLock<MockS3> = OnceLock::new();

/// Key prefixes under which writes fail, see [`MockS3::fail_writes_under`].
static FAILING_WRITE_PREFIXES: RwLock<Vec<String>> = RwLock::new(Vec::new());

impl MockS3 {
    /// The server of this process, started on first use.
    pub fn instance() -> &'static MockS3 {
        MOCK_S3.get_or_init(start)
    }

    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    /// S3 params on a root that no other caller gets.
    pub fn storage_params(&self) -> StorageParams {
        self.storage_params_at(&Self::unique_root())
    }

    pub fn storage_params_at(&self, root: &str) -> StorageParams {
        StorageParams::S3(StorageS3Config {
            endpoint_url: self.endpoint_url.clone(),
            region: MOCK_S3_REGION.to_string(),
            bucket: MOCK_S3_BUCKET.to_string(),
            access_key_id: MOCK_S3_ACCESS_KEY_ID.to_string(),
            secret_access_key: MOCK_S3_SECRET_ACCESS_KEY.to_string(),
            root: root.to_string(),
            ..Default::default()
        })
    }

    /// The `'<uri>' CONNECTION = (...)` clause of a location at `root`, for
    /// `CREATE STAGE ... URL = ` and `CREATE TABLE ... `.
    pub fn location_sql(&self, root: &str) -> String {
        let root = root.trim_start_matches('/');
        format!(
            "'s3://{MOCK_S3_BUCKET}/{root}' CONNECTION = (ENDPOINT_URL = '{}' ACCESS_KEY_ID = '{MOCK_S3_ACCESS_KEY_ID}' SECRET_ACCESS_KEY = '{MOCK_S3_SECRET_ACCESS_KEY}' REGION = '{MOCK_S3_REGION}')",
            self.endpoint_url
        )
    }

    /// The options of `CREATE CONNECTION <name> <options>` to this server.
    pub fn connection_sql(&self) -> String {
        format!(
            "STORAGE_TYPE = 's3' ENDPOINT_URL = '{}' ACCESS_KEY_ID = '{MOCK_S3_ACCESS_KEY_ID}' SECRET_ACCESS_KEY = '{MOCK_S3_SECRET_ACCESS_KEY}' REGION = '{MOCK_S3_REGION}'",
            self.endpoint_url
        )
    }

    /// Makes every later write of an object whose key, `<root>/<path>` without the
    /// leading `/`, starts with `key_prefix` fail with `AccessDenied`.
    pub fn fail_writes_under(&self, key_prefix: &str) {
        FAILING_WRITE_PREFIXES.write().push(key_prefix.to_string());
    }

    /// Undoes [`Self::fail_writes_under`].
    pub fn stop_failing_writes_under(&self, key_prefix: &str) {
        FAILING_WRITE_PREFIXES
            .write()
            .retain(|prefix| prefix != key_prefix);
    }

    /// Sets the last modified time of the object at `key`, `<root>/<path>` without the
    /// leading `/`, as an old write would have left it.
    pub fn set_last_modified(&self, key: &str, last_modified: SystemTime) -> bool {
        match self.objects.write().get_mut(key) {
            Some(object) => {
                object.last_modified = last_modified;
                true
            }
            None => false,
        }
    }

    /// A root that no other caller gets.
    pub fn unique_root() -> String {
        format!("/{}/", GlobalUniq::unique())
    }
}

fn start() -> MockS3 {
    let memory = MemoryS3::default();
    let objects = memory.objects.clone();
    let mut builder = S3ServiceBuilder::new(memory);
    builder.set_auth(SimpleAuth::from_single(
        MOCK_S3_ACCESS_KEY_ID,
        MOCK_S3_SECRET_ACCESS_KEY,
    ));
    let service = builder.build();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock s3");
    listener
        .set_nonblocking(true)
        .expect("set mock s3 nonblocking");
    let addr = listener.local_addr().expect("mock s3 local addr");

    // A runtime of its own: the server outlives the runtime of every test.
    std::thread::Builder::new()
        .name("mock-s3".to_string())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("mock-s3")
                .enable_all()
                .build()
                .expect("build mock s3 runtime");
            runtime.block_on(async move {
                let listener =
                    tokio::net::TcpListener::from_std(listener).expect("mock s3 listener");
                let http = ConnBuilder::new(TokioExecutor::new());
                loop {
                    let Ok((socket, _)) = listener.accept().await else {
                        continue;
                    };
                    let conn = http
                        .serve_connection(TokioIo::new(socket), service.clone())
                        .into_owned();
                    // The server runs on a tokio runtime of its own, outside databend's.
                    #[allow(clippy::disallowed_methods)]
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                }
            });
        })
        .expect("spawn mock s3 thread");

    MockS3 {
        endpoint_url: format!("http://{addr}"),
        objects,
    }
}
#[derive(Clone)]
struct StoredObject {
    data: Bytes,
    e_tag: String,
    last_modified: SystemTime,
    content_type: Option<ContentType>,
    metadata: Option<Metadata>,
}

#[derive(Default)]
struct Upload {
    key: String,
    content_type: Option<ContentType>,
    metadata: Option<Metadata>,
    parts: BTreeMap<i32, Bytes>,
}

/// A single bucket held in memory.
#[derive(Default)]
struct MemoryS3 {
    objects: Arc<RwLock<BTreeMap<String, StoredObject>>>,
    uploads: Mutex<HashMap<String, Upload>>,
    next_id: AtomicU64,
}

impl MemoryS3 {
    fn next_id(&self) -> String {
        format!("{:032x}", self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    fn check_bucket(bucket: &str) -> S3Result<()> {
        if bucket != MOCK_S3_BUCKET {
            return Err(s3_error!(NoSuchBucket));
        }
        Ok(())
    }

    fn check_write(key: &str) -> S3Result<()> {
        if FAILING_WRITE_PREFIXES
            .read()
            .iter()
            .any(|prefix| key.starts_with(prefix.as_str()))
        {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }

    fn get(&self, key: &str) -> S3Result<StoredObject> {
        self.objects
            .read()
            .get(key)
            .cloned()
            .ok_or_else(|| s3_error!(NoSuchKey))
    }

    /// Stores `data` at `key` if the preconditions of the write hold.
    fn insert(
        &self,
        key: String,
        data: Bytes,
        content_type: Option<ContentType>,
        metadata: Option<Metadata>,
        if_match: Option<&ETagCondition>,
        if_none_match: Option<&ETagCondition>,
    ) -> S3Result<String> {
        Self::check_write(&key)?;
        let mut objects = self.objects.write();
        let existing = objects.get(&key).map(|o| o.e_tag.as_str());
        if !matches_condition(existing, if_match, if_none_match) {
            return Err(s3_error!(PreconditionFailed));
        }
        let e_tag = self.next_id();
        objects.insert(key, StoredObject {
            data,
            e_tag: e_tag.clone(),
            last_modified: SystemTime::now(),
            content_type,
            metadata,
        });
        Ok(e_tag)
    }
}

fn matches_condition(
    existing: Option<&str>,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
) -> bool {
    let matches = |cond: &ETagCondition| match (cond, existing) {
        (_, None) => false,
        (ETagCondition::Any, Some(_)) => true,
        (ETagCondition::ETag(tag), Some(current)) => tag.value() == current,
    };
    if_match.is_none_or(matches) && !if_none_match.is_some_and(matches)
}

async fn read_body(body: Option<StreamingBlob>) -> S3Result<Bytes> {
    let Some(body) = body else {
        return Ok(Bytes::new());
    };
    let chunks: Vec<Bytes> = body
        .try_collect()
        .await
        .map_err(|e| s3_error!(IncompleteBody, "{e}"))?;
    let mut buf = BytesMut::with_capacity(chunks.iter().map(Bytes::len).sum());
    for chunk in chunks {
        buf.extend_from_slice(&chunk);
    }
    Ok(buf.freeze())
}

fn size_of(data: &Bytes) -> i64 {
    data.len() as i64
}
#[async_trait::async_trait]
impl S3 for MemoryS3 {
    async fn head_bucket(
        &self,
        req: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        Self::check_bucket(&req.input.bucket)?;
        Ok(S3Response::new(HeadBucketOutput::default()))
    }

    async fn get_bucket_location(
        &self,
        req: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        Self::check_bucket(&req.input.bucket)?;
        Ok(S3Response::new(GetBucketLocationOutput::default()))
    }

    async fn put_object(
        &self,
        req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let data = read_body(input.body).await?;
        let e_tag = self.insert(
            input.key,
            data,
            input.content_type,
            input.metadata,
            input.if_match.as_ref(),
            input.if_none_match.as_ref(),
        )?;
        Ok(S3Response::new(PutObjectOutput {
            e_tag: Some(ETag::Strong(e_tag)),
            ..Default::default()
        }))
    }

    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let object = self.get(&input.key)?;
        if input
            .if_match
            .as_ref()
            .is_some_and(|c| !matches_condition(Some(&object.e_tag), Some(c), None))
        {
            return Err(s3_error!(PreconditionFailed));
        }
        if input
            .if_none_match
            .as_ref()
            .is_some_and(|c| !matches_condition(Some(&object.e_tag), None, Some(c)))
        {
            return Err(s3_error!(NotModified));
        }

        let len = object.data.len() as u64;
        let (data, content_range) = match input.range {
            None => (object.data.clone(), None),
            Some(range) => {
                let r = range.check(len)?;
                let data = object.data.slice(r.start as usize..r.end as usize);
                (
                    data,
                    Some(format!("bytes {}-{}/{}", r.start, r.end - 1, len)),
                )
            }
        };
        Ok(S3Response::new(GetObjectOutput {
            content_length: Some(size_of(&data)),
            body: Some(StreamingBlob::from_bytes(data)),
            content_range,
            e_tag: Some(ETag::Strong(object.e_tag)),
            last_modified: Some(Timestamp::from(object.last_modified)),
            content_type: object.content_type,
            metadata: object.metadata,
            ..Default::default()
        }))
    }

    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let object = self.get(&input.key)?;
        if input
            .if_match
            .as_ref()
            .is_some_and(|c| !matches_condition(Some(&object.e_tag), Some(c), None))
        {
            return Err(s3_error!(PreconditionFailed));
        }
        if input
            .if_none_match
            .as_ref()
            .is_some_and(|c| !matches_condition(Some(&object.e_tag), None, Some(c)))
        {
            return Err(s3_error!(NotModified));
        }
        Ok(S3Response::new(HeadObjectOutput {
            content_length: Some(size_of(&object.data)),
            e_tag: Some(ETag::Strong(object.e_tag)),
            last_modified: Some(Timestamp::from(object.last_modified)),
            content_type: object.content_type,
            metadata: object.metadata,
            ..Default::default()
        }))
    }

    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        Self::check_bucket(&req.input.bucket)?;
        self.objects.write().remove(&req.input.key);
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let mut objects = self.objects.write();
        let deleted = input
            .delete
            .objects
            .into_iter()
            .map(|object| {
                objects.remove(&object.key);
                DeletedObject {
                    key: Some(object.key),
                    version_id: object.version_id,
                    ..Default::default()
                }
            })
            .collect();
        Ok(S3Response::new(DeleteObjectsOutput {
            deleted: Some(deleted),
            ..Default::default()
        }))
    }

    async fn copy_object(
        &self,
        req: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let (bucket, key) = match &input.copy_source {
            CopySource::Bucket { bucket, key, .. } => (bucket, key),
            _ => return Err(s3_error!(NotImplemented)),
        };
        Self::check_bucket(bucket)?;
        let source = self.get(key)?;
        let e_tag = self.insert(
            input.key,
            source.data,
            source.content_type,
            source.metadata,
            None,
            None,
        )?;
        Ok(S3Response::new(CopyObjectOutput {
            copy_object_result: Some(CopyObjectResult {
                e_tag: Some(ETag::Strong(e_tag)),
                last_modified: Some(Timestamp::from(SystemTime::now())),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let prefix = input.prefix.as_deref().unwrap_or("");
        let delimiter = input.delimiter.as_deref().filter(|d| !d.is_empty());
        let max_keys = input.max_keys.unwrap_or(1000).clamp(0, 1000) as usize;
        let resume_after = match (
            input.continuation_token.as_deref(),
            input.start_after.as_deref(),
        ) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };

        let mut contents = Vec::new();
        let mut common_prefixes = BTreeSet::new();
        let mut last_key = None;
        let mut is_truncated = false;
        {
            let objects = self.objects.read();
            for (key, object) in objects.range(prefix.to_string()..) {
                if !key.starts_with(prefix) {
                    break;
                }
                // Keys under one common prefix, a key that ends with the delimiter
                // included, collapse into a single entry.
                let common = delimiter.and_then(|d| {
                    key[prefix.len()..]
                        .find(d)
                        .map(|i| &key[..prefix.len() + i + d.len()])
                });
                let entry = common.unwrap_or(key.as_str());
                if resume_after.is_some_and(|after| entry <= after) {
                    continue;
                }
                if common.is_some() && common_prefixes.contains(entry) {
                    continue;
                }
                if contents.len() + common_prefixes.len() == max_keys {
                    is_truncated = true;
                    break;
                }
                last_key = Some(entry.to_string());
                if common.is_none() {
                    contents.push(Object {
                        key: Some(key.clone()),
                        size: Some(size_of(&object.data)),
                        e_tag: Some(ETag::Strong(object.e_tag.clone())),
                        last_modified: Some(Timestamp::from(object.last_modified)),
                        ..Default::default()
                    });
                } else {
                    common_prefixes.insert(entry.to_string());
                }
            }
        }

        let key_count = (contents.len() + common_prefixes.len()) as i32;
        Ok(S3Response::new(ListObjectsV2Output {
            name: Some(input.bucket),
            prefix: input.prefix,
            delimiter: input.delimiter,
            start_after: input.start_after,
            continuation_token: input.continuation_token,
            encoding_type: input.encoding_type,
            max_keys: Some(max_keys as i32),
            key_count: Some(key_count),
            is_truncated: Some(is_truncated),
            next_continuation_token: if is_truncated { last_key } else { None },
            contents: (!contents.is_empty()).then_some(contents),
            common_prefixes: (!common_prefixes.is_empty()).then(|| {
                common_prefixes
                    .into_iter()
                    .map(|prefix| CommonPrefix {
                        prefix: Some(prefix),
                    })
                    .collect()
            }),
            ..Default::default()
        }))
    }

    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        Self::check_write(&input.key)?;
        let upload_id = self.next_id();
        self.uploads.lock().insert(upload_id.clone(), Upload {
            key: input.key.clone(),
            content_type: input.content_type,
            metadata: input.metadata,
            parts: BTreeMap::new(),
        });
        Ok(S3Response::new(CreateMultipartUploadOutput {
            bucket: Some(input.bucket),
            key: Some(input.key),
            upload_id: Some(upload_id),
            ..Default::default()
        }))
    }

    async fn upload_part(
        &self,
        req: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let data = read_body(input.body).await?;
        let mut uploads = self.uploads.lock();
        let upload = uploads
            .get_mut(&input.upload_id)
            .filter(|upload| upload.key == input.key)
            .ok_or_else(|| s3_error!(NoSuchUpload))?;
        upload.parts.insert(input.part_number, data);
        Ok(S3Response::new(UploadPartOutput {
            e_tag: Some(ETag::Strong(format!("part-{}", input.part_number))),
            ..Default::default()
        }))
    }

    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        let input = req.input;
        Self::check_bucket(&input.bucket)?;
        let upload = {
            let mut uploads = self.uploads.lock();
            match uploads.get(&input.upload_id) {
                Some(upload) if upload.key == input.key => {}
                _ => return Err(s3_error!(NoSuchUpload)),
            }
            uploads.remove(&input.upload_id).unwrap_or_default()
        };
        let part_numbers = input
            .multipart_upload
            .and_then(|m| m.parts)
            .unwrap_or_default()
            .into_iter()
            .map(|part| part.part_number.ok_or_else(|| s3_error!(InvalidPart)))
            .collect::<S3Result<Vec<_>>>()?;
        if part_numbers.is_empty() {
            return Err(s3_error!(InvalidPart));
        }
        let mut data = BytesMut::new();
        for number in part_numbers {
            let part = upload
                .parts
                .get(&number)
                .ok_or_else(|| s3_error!(InvalidPart))?;
            data.extend_from_slice(part);
        }
        let e_tag = self.insert(
            input.key.clone(),
            data.freeze(),
            upload.content_type,
            upload.metadata,
            input.if_match.as_ref(),
            input.if_none_match.as_ref(),
        )?;
        Ok(S3Response::new(CompleteMultipartUploadOutput {
            bucket: Some(input.bucket),
            key: Some(input.key),
            e_tag: Some(ETag::Strong(e_tag)),
            ..Default::default()
        }))
    }

    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        Self::check_bucket(&req.input.bucket)?;
        self.uploads.lock().remove(&req.input.upload_id);
        Ok(S3Response::new(AbortMultipartUploadOutput::default()))
    }
}
