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

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::io;
use std::ops::Range;
use std::ops::RangeInclusive;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Weak;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_read_bytes;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_read_milliseconds;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::CacheRef;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::MemCache;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::kinds::inverted;
use databend_storages_common_index::BundleExternalFiles;
use databend_storages_common_index::BundleFileRanges;
use databend_storages_common_index::FooterDirectory;
use databend_storages_common_index::INVERTED_INDEX_BUNDLE_INITIAL_FOOTER_READ_SIZE;
use databend_storages_common_index::InvertedIndexBundleFooter;
use databend_storages_common_index::InvertedIndexLookupBytes;
use databend_storages_common_index::InvertedIndexMeta;
use databend_storages_common_index::InvertedIndexPayloadBytes;
use databend_storages_common_index::InvertedIndexSearcher;
use databend_storages_common_index::InvertedIndexTermInfo;
use databend_storages_common_index::SearchPinDirectory;
use databend_storages_common_index::inverted_index_meta_cache_key;
use databend_storages_common_index::with_search_scope;
use databend_storages_common_io::ReadSettings;
use parking_lot::Mutex;
use tantivy::Directory;
use tantivy::HasLen;
use tantivy::directory::DirectoryLock;
use tantivy::directory::FileHandle;
use tantivy::directory::Lock;
use tantivy::directory::OwnedBytes;
use tantivy::directory::WatchCallback;
use tantivy::directory::WatchHandle;
use tantivy::directory::WritePtr;
use tantivy::directory::error::DeleteError;
use tantivy::directory::error::LockError;
use tantivy::directory::error::OpenReadError;
use tantivy::directory::error::OpenWriteError;

use crate::io::FuseCaches;
use crate::io::InvertedIndexCache;
use crate::io::read::inverted_index::cold_tail::ColdBundleTail;

const CACHE_PAGE_SIZE: usize = 64 * 1024;
const MAX_FULL_LOOKUP_CACHE_SIZE: usize = 1024 * 1024;
const LOOKUP_FULL_CACHE_KEY_PREFIX: &str = "ii-lookup-full-v1:";
const LOOKUP_PAGE_CACHE_KEY_PREFIX: &str = "ii-lookup-page-v1:";
const PAYLOAD_CACHE_KEY_PREFIX: &str = "ii-payload-page-v1:";
const FULL_PAYLOAD_CACHE_KEY_PREFIX: &str = "ii-payload-full-v1:";

/// Maximum number of contiguous 64 KiB pages merged into one storage request,
/// derived from the caller's unified `ReadSettings::max_range_size`.
fn max_merged_pages(read_settings: &ReadSettings) -> usize {
    usize::try_from(read_settings.max_range_size / CACHE_PAGE_SIZE as u64)
        .unwrap_or(usize::MAX)
        .max(1)
}

fn record_inverted_index_read(bytes: usize, elapsed: std::time::Duration) {
    metrics_inc_block_inverted_index_read_bytes(u64::try_from(bytes).unwrap_or(u64::MAX));
    metrics_inc_block_inverted_index_read_milliseconds(
        u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RangeCachePolicy {
    LookupWhole,
    Pages(PageCacheKind),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PageCacheKind {
    Lookup,
    Payload,
}

fn component_name(path: &Path) -> &str {
    path.extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or("file")
}

fn range_cache_policy(component: &str, file_len: u64) -> RangeCachePolicy {
    // Policy is a function of component and file length only, so a later read uses the same cache
    // as the tail prefill. Small `.fieldnorm` / `.fast` files live entirely in Lookup; large ones
    // are Payload pages. They are never stored in both caches.
    match component {
        "term" if file_len <= MAX_FULL_LOOKUP_CACHE_SIZE as u64 => RangeCachePolicy::LookupWhole,
        "term" => RangeCachePolicy::Pages(PageCacheKind::Lookup),
        "fieldnorm" | "fast" if file_len <= MAX_FULL_LOOKUP_CACHE_SIZE as u64 => {
            RangeCachePolicy::LookupWhole
        }
        _ => RangeCachePolicy::Pages(PageCacheKind::Payload),
    }
}

fn whole_lookup_cache_key(location: &str, component: &str, file_id: usize) -> String {
    format!("{LOOKUP_FULL_CACHE_KEY_PREFIX}{location}:{component}:{file_id}")
}

fn page_cache_key(
    kind: PageCacheKind,
    location: &str,
    component: &str,
    file_id: usize,
    page_no: usize,
) -> String {
    let prefix = match kind {
        PageCacheKind::Lookup => LOOKUP_PAGE_CACHE_KEY_PREFIX,
        PageCacheKind::Payload => PAYLOAD_CACHE_KEY_PREFIX,
    };
    format!("{prefix}{location}:{component}:{file_id}:{page_no}")
}

type FetchLock = tokio::sync::Mutex<()>;
static FETCH_LOCKS: LazyLock<Mutex<HashMap<String, Weak<FetchLock>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn fetch_lock(key: String) -> Arc<FetchLock> {
    let mut locks = FETCH_LOCKS.lock();
    if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
        return lock;
    }
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(FetchLock::new(()));
    locks.insert(key, Arc::downgrade(&lock));
    lock
}

fn page_fetch_lock(
    location: &str,
    file_id: usize,
    kind: PageCacheKind,
    page_no: usize,
) -> Arc<FetchLock> {
    let domain = match kind {
        PageCacheKind::Lookup => "lookup",
        PageCacheKind::Payload => "payload",
    };
    fetch_lock(format!("page:{location}:{domain}:{file_id}:{page_no}"))
}

fn full_payload_fetch_lock(location: &str, file_id: usize) -> Arc<FetchLock> {
    fetch_lock(format!("full-payload:{location}:{file_id}"))
}

fn footer_fetch_lock(location: &str) -> Arc<FetchLock> {
    fetch_lock(format!("footer:{location}"))
}

#[derive(Clone)]
struct BundleSearchScope {
    storage: DiskCachedStorage,
    read_settings: ReadSettings,
    cold_tail: Option<ColdBundleTail>,
}

tokio::task_local! {
    static SEARCH_SCOPE: BundleSearchScope;
}

/// Pins the warmed ranges and supplies the calling table's operator and read settings for any
/// range misses. The cached searcher must not retain credentials, settings, or metrics from the
/// query that opened it.
#[cfg(test)]
pub(crate) async fn with_bundle_search_scope<F: Future>(
    storage: DiskCachedStorage,
    read_settings: ReadSettings,
    search: F,
) -> F::Output {
    with_bundle_search_scope_and_tail(storage, read_settings, None, search).await
}

pub(crate) async fn with_bundle_search_scope_and_tail<F: Future>(
    storage: DiskCachedStorage,
    read_settings: ReadSettings,
    cold_tail: Option<ColdBundleTail>,
    search: F,
) -> F::Output {
    SEARCH_SCOPE
        .scope(
            BundleSearchScope {
                storage,
                read_settings,
                cold_tail,
            },
            with_search_scope(search),
        )
        .await
}

#[derive(Clone)]
struct RemoteBundleDirectory {
    location: Arc<str>,
    file_ranges: BundleFileRanges,
    external_files: BundleExternalFiles,
    lookup_cache: MemCache<InvertedIndexLookupBytes>,
    payload_cache: MemCache<InvertedIndexPayloadBytes>,
    full_payload_cache: MemCache<InvertedIndexPayloadBytes>,
}

impl RemoteBundleDirectory {
    /// Object holding `path`, its byte range inside that object, and a bundle-wide file id used
    /// by cache keys and fetch locks (inline files first, then external files).
    fn locate(&self, path: &Path) -> Option<(Arc<str>, Range<u64>, usize)> {
        let mut file_id = 0;
        for (candidate, range) in &self.file_ranges.files {
            if candidate == path {
                return Some((self.location.clone(), range.clone(), file_id));
            }
            file_id += 1;
        }
        for (candidate, external) in &self.external_files.files {
            if candidate == path {
                let object = Arc::from(format!("{}{}", self.location, external.suffix));
                return Some((object, 0..external.len, file_id));
            }
            file_id += 1;
        }
        None
    }
}

impl fmt::Debug for RemoteBundleDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("RemoteBundleDirectory")
            .field("location", &self.location)
            .field("files", &self.file_ranges.files.len())
            .finish()
    }
}

struct RemoteBundleFileHandle {
    /// Bundle location; cache keys and fetch locks are scoped by it.
    location: Arc<str>,
    /// Object actually read: the bundle itself or a sibling object for an external file.
    object: Arc<str>,
    file_range: Range<u64>,
    file_len: usize,
    file_id: usize,
    cache_policy: RangeCachePolicy,
    lookup_cache: MemCache<InvertedIndexLookupBytes>,
    payload_cache: MemCache<InvertedIndexPayloadBytes>,
    full_payload_cache: MemCache<InvertedIndexPayloadBytes>,
    path: PathBuf,
    component_name: String,
}

impl fmt::Debug for RemoteBundleFileHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("RemoteBundleFileHandle")
            .field("path", &self.path)
            .field("component_name", &self.component_name)
            .field("file_range", &self.file_range)
            .finish()
    }
}

impl HasLen for RemoteBundleFileHandle {
    fn len(&self) -> usize {
        self.file_len
    }
}

impl RemoteBundleFileHandle {
    fn page_range(&self, page_no: usize) -> io::Result<Range<usize>> {
        let start = page_no.checked_mul(CACHE_PAGE_SIZE).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "inverted-index page offset overflow",
            )
        })?;
        let end = start.saturating_add(CACHE_PAGE_SIZE).min(self.len());
        Ok(start..end)
    }

    fn whole_lookup_key(&self) -> String {
        whole_lookup_cache_key(&self.location, &self.component_name, self.file_id)
    }

    fn full_payload_key(&self) -> String {
        format!(
            "{FULL_PAYLOAD_CACHE_KEY_PREFIX}{}:{}:{}",
            self.location, self.component_name, self.file_id
        )
    }

    fn cached_full_payload(&self) -> Option<Bytes> {
        let cache = &self.full_payload_cache;
        let key = self.full_payload_key();
        let data = cache.lookup(&key)?.data.clone();
        if data.len() != self.len() {
            cache.evict(&key);
            return None;
        }
        Some(data)
    }

    fn page_key(&self, kind: PageCacheKind, page_no: usize) -> String {
        page_cache_key(
            kind,
            &self.location,
            &self.component_name,
            self.file_id,
            page_no,
        )
    }

    fn slice_from_cold_tail(&self, range: &Range<usize>) -> io::Result<Option<Bytes>> {
        let Ok(Some(tail)) = SEARCH_SCOPE.try_with(|scope| scope.cold_tail.clone()) else {
            return Ok(None);
        };
        let absolute = self.absolute_range(range)?;
        Ok(tail.slice(self.object.as_ref(), absolute))
    }

    fn cold_tail_page(&self, kind: PageCacheKind, page_no: usize) -> io::Result<Option<Bytes>> {
        let page_range = self.page_range(page_no)?;
        let Some(slice) = self.slice_from_cold_tail(&page_range)? else {
            return Ok(None);
        };
        // Copy only the requested 64 KiB page so dropping `ColdBundleTail` releases the rest of
        // the 1 MiB tail buffer and non-matching blocks never insert unused payload pages.
        Ok(Some(self.insert_page(
            kind,
            page_no,
            Bytes::copy_from_slice(&slice),
        )))
    }

    fn cached_page(&self, kind: PageCacheKind, page_no: usize) -> io::Result<Option<Bytes>> {
        let key = self.page_key(kind, page_no);
        let expected_len = self.page_range(page_no)?.len();
        let data = match kind {
            PageCacheKind::Lookup => self
                .lookup_cache
                .lookup(&key)
                .map(|value| value.data.clone()),
            PageCacheKind::Payload => self
                .payload_cache
                .lookup(&key)
                .map(|value| value.data.clone()),
        };
        let Some(data) = data else {
            return Ok(None);
        };
        if data.len() != expected_len {
            match kind {
                PageCacheKind::Lookup => {
                    self.lookup_cache.evict(&key);
                }
                PageCacheKind::Payload => {
                    self.payload_cache.evict(&key);
                }
            }
            return Ok(None);
        }
        Ok(Some(data))
    }

    fn insert_page(&self, kind: PageCacheKind, page_no: usize, data: Bytes) -> Bytes {
        let key = self.page_key(kind, page_no);
        match kind {
            PageCacheKind::Lookup => self
                .lookup_cache
                .fill(&key, InvertedIndexLookupBytes::new(data))
                .data
                .clone(),
            PageCacheKind::Payload => self
                .payload_cache
                .fill(&key, InvertedIndexPayloadBytes::new(data))
                .data
                .clone(),
        }
    }

    /// Range of the object holding `range` of the file.
    fn absolute_range(&self, range: &Range<usize>) -> io::Result<Range<u64>> {
        let logical_start = u64::try_from(range.start).map_err(io::Error::other)?;
        let logical_end = u64::try_from(range.end).map_err(io::Error::other)?;
        let absolute_start = self
            .file_range
            .start
            .checked_add(logical_start)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bundle range overflow"))?;
        let absolute_end = self
            .file_range
            .start
            .checked_add(logical_end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bundle range overflow"))?;
        Ok(absolute_start..absolute_end)
    }

    async fn fetch(
        &self,
        storage: &DiskCachedStorage,
        range: Range<usize>,
        disk: Option<(CacheKind, CacheFill)>,
    ) -> io::Result<Bytes> {
        let absolute = self.absolute_range(&range)?;
        let start = Instant::now();
        let data = match disk {
            Some((kind, fill)) => storage
                .read(kind, self.object.as_ref(), Some(absolute), fill)
                .await
                .map_err(io::Error::other)?,
            None => storage
                .operator()
                .read_with(self.object.as_ref())
                .range(absolute)
                .await
                .map_err(io::Error::other)?
                .to_bytes(),
        };
        if data.len() != range.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "object storage returned a short inverted-index range",
            ));
        }
        record_inverted_index_read(data.len(), start.elapsed());
        Ok(data)
    }

    async fn fetch_page_group(
        &self,
        storage: &DiskCachedStorage,
        read_settings: &ReadSettings,
        kind: PageCacheKind,
        first_page: usize,
        last_page: usize,
    ) -> io::Result<Vec<(usize, Bytes)>> {
        let (disk_kind, fill) = match kind {
            PageCacheKind::Lookup => (
                CacheKind::of::<inverted::Lookup>(),
                self.lookup_cache.policy().disk,
            ),
            PageCacheKind::Payload => (
                CacheKind::of::<inverted::Payload>(),
                self.payload_cache.policy().disk,
            ),
        };
        if storage.uses_disk(disk_kind, fill) {
            return self
                .fetch_disk_pages(
                    storage,
                    read_settings,
                    disk_kind,
                    fill,
                    kind,
                    first_page..=last_page,
                )
                .await;
        }

        let logical_start = self.page_range(first_page)?.start;
        let logical_end = self.page_range(last_page)?.end;
        let data = self
            .fetch(storage, logical_start..logical_end, None)
            .await?;

        let mut pages = Vec::with_capacity(last_page - first_page + 1);
        for page_no in first_page..=last_page {
            let page_range = self.page_range(page_no)?;
            let start = page_range.start - logical_start;
            let end = page_range.end - logical_start;
            // Copy each page so evicting one page does not retain the complete merged read.
            pages.push((
                page_no,
                self.insert_page(kind, page_no, Bytes::copy_from_slice(&data[start..end])),
            ));
        }
        Ok(pages)
    }

    /// Each page is a unit of the disk cache; the pages missing on disk are read with one
    /// request, as without it.
    async fn fetch_disk_pages(
        &self,
        storage: &DiskCachedStorage,
        read_settings: &ReadSettings,
        disk_kind: CacheKind,
        fill: CacheFill,
        kind: PageCacheKind,
        pages: RangeInclusive<usize>,
    ) -> io::Result<Vec<(usize, Bytes)>> {
        let mut units = Vec::with_capacity(pages.end() - pages.start() + 1);
        for page_no in pages {
            let id = u32::try_from(page_no).map_err(io::Error::other)?;
            units.push((id, self.absolute_range(&self.page_range(page_no)?)?));
        }
        // Adjacent missing pages are merged up to `read_settings.max_range_size` without bridging
        // across pages already cached on disk (`max_gap_size = 0`).
        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: read_settings.max_range_size,
            parquet_fast_read_bytes: 0,
        };
        let start = Instant::now();
        let read = storage
            .read_units(disk_kind, self.object.as_ref(), &units, fill, &settings)
            .await
            .map_err(io::Error::other)?;
        let mut pages = Vec::with_capacity(units.len());
        let mut read_bytes = 0;
        for (id, range) in &units {
            let data = read.unit(*id).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "inverted-index page was not read")
            })?;
            if data.len() as u64 != range.end - range.start {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "object storage returned a short inverted-index range",
                ));
            }
            read_bytes += data.len();
            let page_no = *id as usize;
            // Copy each page so evicting one page does not retain the complete merged read.
            pages.push((
                page_no,
                self.insert_page(kind, page_no, Bytes::copy_from_slice(&data)),
            ));
        }
        record_inverted_index_read(read_bytes, start.elapsed());
        Ok(pages)
    }

    fn is_full_postings_read(&self, range: &Range<usize>) -> bool {
        range.start == 0
            && range.end == self.len()
            && matches!(self.component_name.as_str(), "idx" | "pos")
    }

    async fn read_full_postings_file(&self, storage: &DiskCachedStorage) -> io::Result<OwnedBytes> {
        // The warmup planner explicitly requests the complete physical `.idx` / `.pos` through
        // the raw bundle directory, not Tantivy's footer-stripped field slices. Preserve one
        // full-read singleflight per component instead of translating it into page requests.
        let fetch_lock = full_payload_fetch_lock(&self.location, self.file_id);
        let _guard = fetch_lock.lock().await;
        if let Some(cached) = self.cached_full_payload() {
            return Ok(OwnedBytes::new(cached.to_vec()));
        }
        let data = match self.slice_from_cold_tail(&(0..self.len()))? {
            Some(slice) => Bytes::copy_from_slice(&slice),
            None => {
                self.fetch(
                    storage,
                    0..self.len(),
                    Some((
                        CacheKind::of::<inverted::FullPayload>(),
                        self.full_payload_cache.policy().disk,
                    )),
                )
                .await?
            }
        };
        // Full components are stored as one entry in a separate memory pool. Oversized files
        // are only pinned for this search; they must not evict hot payload pages.
        let cache = &self.full_payload_cache;
        let bytes = data
            .len()
            .saturating_add(std::mem::size_of::<InvertedIndexPayloadBytes>());
        if cache.is_enabled() && cache.stats().capacity.is_none_or(|cap| bytes <= cap) {
            cache.fill(
                &self.full_payload_key(),
                InvertedIndexPayloadBytes::new(data.clone()),
            );
        }
        Ok(OwnedBytes::new(Vec::<u8>::from(data)))
    }

    async fn read_cached_lookup_file(
        &self,
        storage: &DiskCachedStorage,
        range: Range<usize>,
    ) -> io::Result<OwnedBytes> {
        let key = self.whole_lookup_key();
        if let Some(value) = self.lookup_cache.lookup(&key)
            && value.data.len() == self.len()
        {
            return Ok(OwnedBytes::new(value.data.slice(range).to_vec()));
        }

        let fetch_lock = page_fetch_lock(&self.location, self.file_id, PageCacheKind::Lookup, 0);
        let _guard = fetch_lock.lock().await;
        // Recheck after waiting for another fetch. Only evict invalid entries under the lock,
        // so a stale lock-free lookup cannot remove a component just populated by another reader.
        if let Some(value) = self.lookup_cache.lookup(&key) {
            if value.data.len() == self.len() {
                return Ok(OwnedBytes::new(value.data.slice(range).to_vec()));
            }
            self.lookup_cache.evict(&key);
        }

        let data = self
            .fetch(
                storage,
                0..self.len(),
                Some((
                    CacheKind::of::<inverted::Lookup>(),
                    self.lookup_cache.policy().disk,
                )),
            )
            .await?;
        self.lookup_cache
            .fill(&key, InvertedIndexLookupBytes::new(data.clone()));
        Ok(OwnedBytes::new(data.slice(range).to_vec()))
    }

    /// Dispatch whole-file, full-payload, paged, and uncached reads before entering page logic.
    async fn read_range(
        &self,
        storage: &DiskCachedStorage,
        read_settings: &ReadSettings,
        range: Range<usize>,
    ) -> io::Result<OwnedBytes> {
        if range.end > self.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "inverted-index range exceeds logical file length",
            ));
        }
        if range.is_empty() {
            return Ok(OwnedBytes::empty());
        }

        // A tier is used when the kind is cached in memory or on disk, either alone.
        let lookup = CacheKind::of::<inverted::Lookup>();
        let lookup_disk = self.lookup_cache.policy().disk;
        // The whole component is fetched only for a tier that can keep it: one the disk pool
        // refuses as too large would be fetched again by every read. One the disk cache already
        // holds, kept before its pool shrank, is read from there.
        let lookup_whole = self.lookup_cache.is_enabled()
            || storage.admits(lookup, self.len() as u64, lookup_disk)
            || self.absolute_range(&(0..self.len())).is_ok_and(|whole| {
                storage.holds(lookup, self.object.as_ref(), Some(whole), lookup_disk)
            });
        match self.cache_policy {
            RangeCachePolicy::LookupWhole if lookup_whole => {
                return self.read_cached_lookup_file(storage, range).await;
            }
            RangeCachePolicy::Pages(kind) => {
                if kind == PageCacheKind::Payload {
                    if let Some(data) = self.cached_full_payload() {
                        return Ok(OwnedBytes::new(data.slice(range).to_vec()));
                    }
                    let full_payload = CacheKind::of::<inverted::FullPayload>();
                    if self.is_full_postings_read(&range)
                        && (self.payload_cache.is_enabled()
                            || self.full_payload_cache.is_enabled()
                            || storage
                                .uses_disk(full_payload, self.full_payload_cache.policy().disk))
                    {
                        return self.read_full_postings_file(storage).await;
                    }
                }
                if self.pages_kept(storage, kind, &range) {
                    return self.read_pages(storage, read_settings, kind, range).await;
                }
            }
            RangeCachePolicy::LookupWhole => {}
        }

        if let Some(slice) = self.slice_from_cold_tail(&range)? {
            return Ok(OwnedBytes::new(slice.to_vec()));
        }

        self.fetch(storage, range, None)
            .await
            .map(|data| OwnedBytes::new(data.to_vec()))
    }

    /// Whether the pages of `range` are worth reading whole: a tier can keep each of them, at
    /// its own length, or the disk cache holds it, kept before its pool shrank. Pages no tier
    /// keeps would be fetched again by every read; the range alone is read then.
    fn pages_kept(
        &self,
        storage: &DiskCachedStorage,
        kind: PageCacheKind,
        range: &Range<usize>,
    ) -> bool {
        let (memory, disk_kind, fill) = match kind {
            PageCacheKind::Lookup => (
                self.lookup_cache.is_enabled(),
                CacheKind::of::<inverted::Lookup>(),
                self.lookup_cache.policy().disk,
            ),
            PageCacheKind::Payload => (
                self.payload_cache.is_enabled(),
                CacheKind::of::<inverted::Payload>(),
                self.payload_cache.policy().disk,
            ),
        };
        if memory {
            return true;
        }
        let first_page = range.start / CACHE_PAGE_SIZE;
        let last_page = (range.end - 1) / CACHE_PAGE_SIZE;
        (first_page..=last_page).all(|page_no| {
            let Ok(page) = self.page_range(page_no) else {
                return false;
            };
            storage.admits(disk_kind, page.len() as u64, fill)
                || self.absolute_range(&page).is_ok_and(|page| {
                    storage.holds(disk_kind, self.object.as_ref(), Some(page), fill)
                })
        })
    }

    async fn read_pages(
        &self,
        storage: &DiskCachedStorage,
        read_settings: &ReadSettings,
        kind: PageCacheKind,
        range: Range<usize>,
    ) -> io::Result<OwnedBytes> {
        let first_page = range.start / CACHE_PAGE_SIZE;
        let last_page = (range.end - 1) / CACHE_PAGE_SIZE;
        // Retain pages for this request even if the global cache evicts them before assembly.
        let mut request_pages = HashMap::new();
        for page_no in first_page..=last_page {
            if let Some(page) = self.cached_page(kind, page_no)? {
                request_pages.insert(page_no, page);
            } else if let Some(page) = self.cold_tail_page(kind, page_no)? {
                request_pages.insert(page_no, page);
            }
        }
        self.fill_missing_pages(
            storage,
            read_settings,
            kind,
            first_page,
            last_page,
            &mut request_pages,
        )
        .await?;

        let mut output = Vec::with_capacity(range.len());
        for page_no in first_page..=last_page {
            let page = request_pages.get(&page_no).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "inverted-index page was not available for the current request",
                )
            })?;
            let page_range = self.page_range(page_no)?;
            let copy_start = range.start.max(page_range.start) - page_range.start;
            let copy_end = range.end.min(page_range.end) - page_range.start;
            output.extend_from_slice(&page[copy_start..copy_end]);
        }
        Ok(OwnedBytes::new(output))
    }

    async fn fill_missing_pages(
        &self,
        storage: &DiskCachedStorage,
        read_settings: &ReadSettings,
        kind: PageCacheKind,
        first_page: usize,
        last_page: usize,
        request_pages: &mut HashMap<usize, Bytes>,
    ) -> io::Result<()> {
        let max_pages = max_merged_pages(read_settings);
        let mut page_no = first_page;
        while page_no <= last_page {
            if request_pages.contains_key(&page_no) {
                page_no += 1;
                continue;
            }
            let missing_start = page_no;
            while page_no < last_page
                && page_no - missing_start + 1 < max_pages
                && !request_pages.contains_key(&(page_no + 1))
            {
                page_no += 1;
            }
            self.fetch_missing_run(
                storage,
                read_settings,
                kind,
                missing_start,
                page_no,
                request_pages,
            )
            .await?;
            page_no += 1;
        }
        Ok(())
    }

    async fn fetch_missing_run(
        &self,
        storage: &DiskCachedStorage,
        read_settings: &ReadSettings,
        kind: PageCacheKind,
        first_page: usize,
        last_page: usize,
        request_pages: &mut HashMap<usize, Bytes>,
    ) -> io::Result<()> {
        // Always acquire locks in ascending order, including for overlapping requests.
        let mut _guards = Vec::with_capacity(last_page - first_page + 1);
        for page_no in first_page..=last_page {
            let fetch_lock = page_fetch_lock(&self.location, self.file_id, kind, page_no);
            _guards.push(fetch_lock.lock_owned().await);
        }

        // Another request may have filled some pages while we waited. Retain each hit, then
        // group the remaining holes without probing the global cache again during the scan.
        for page_no in first_page..=last_page {
            if let Some(page) = self.cached_page(kind, page_no)? {
                request_pages.insert(page_no, page);
            }
        }
        let mut page_no = first_page;
        while page_no <= last_page {
            if request_pages.contains_key(&page_no) {
                page_no += 1;
                continue;
            }
            let fetch_start = page_no;
            while page_no < last_page && !request_pages.contains_key(&(page_no + 1)) {
                page_no += 1;
            }
            request_pages.extend(
                self.fetch_page_group(storage, read_settings, kind, fetch_start, page_no)
                    .await?,
            );
            page_no += 1;
        }
        Ok(())
    }
}

#[async_trait]
impl FileHandle for RemoteBundleFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "remote inverted-index range {}..{} for {} must be warmed asynchronously",
                range.start,
                range.end,
                self.path.display()
            ),
        ))
    }

    async fn read_bytes_async(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        let scope = SEARCH_SCOPE.try_with(Clone::clone).map_err(|_| {
            io::Error::other("inverted-index range read outside a bundle search scope")
        })?;
        self.read_range(&scope.storage, &scope.read_settings, range)
            .await
    }
}

impl Directory for RemoteBundleDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        let (object, file_range, file_id) = self
            .locate(path)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        let file_len_u64 = file_range.end - file_range.start;
        let file_len = usize::try_from(file_len_u64).map_err(|error| {
            OpenReadError::wrap_io_error(io::Error::other(error), path.to_path_buf())
        })?;
        let component_name = component_name(path).to_owned();
        let cache_policy = range_cache_policy(&component_name, file_len_u64);
        Ok(Arc::new(RemoteBundleFileHandle {
            location: self.location.clone(),
            object,
            file_range,
            file_len,
            file_id,
            cache_policy,
            lookup_cache: self.lookup_cache.clone(),
            payload_cache: self.payload_cache.clone(),
            full_payload_cache: self.full_payload_cache.clone(),
            path: path.to_path_buf(),
            component_name,
        }))
    }

    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        Err(OpenReadError::wrap_io_error(
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "remote atomic read must be served by the bundle footer",
            ),
            path.to_path_buf(),
        ))
    }

    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        Ok(self.file_ranges.contains(path) || self.external_files.contains(path))
    }

    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: Arc::new(io::Error::new(io::ErrorKind::Unsupported, "read-only")),
            filepath: path.to_path_buf(),
        })
    }

    fn open_write(&self, path: &Path) -> std::result::Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::wrap_io_error(
            io::Error::new(io::ErrorKind::Unsupported, "read-only"),
            path.to_path_buf(),
        ))
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "read-only"))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }

    fn acquire_lock(&self, _lock: &Lock) -> std::result::Result<DirectoryLock, LockError> {
        Ok(DirectoryLock::from(Box::new(|| {})))
    }
}

struct FooterCacheState {
    meta_cache: MemCache<InvertedIndexMeta>,
    lookup_cache: MemCache<InvertedIndexLookupBytes>,
    meta_key: String,
    location: Arc<str>,
    object_size: u64,
}

impl FooterCacheState {
    fn new(
        location: &str,
        object_size: u64,
        meta_cache: MemCache<InvertedIndexMeta>,
        lookup_cache: MemCache<InvertedIndexLookupBytes>,
    ) -> Self {
        Self {
            meta_cache,
            lookup_cache,
            meta_key: inverted_index_meta_cache_key(location),
            location: Arc::from(location),
            object_size,
        }
    }

    fn load(&self) -> Option<InvertedIndexBundleFooter> {
        let metadata = self.meta_cache.lookup(&self.meta_key)?;
        if metadata.object_size != self.object_size {
            self.meta_cache.evict(&self.meta_key);
            return None;
        }
        match InvertedIndexBundleFooter::open_footer_for_object(
            metadata.footer_bytes.as_ref(),
            self.object_size,
            None,
        ) {
            Ok(footer) => Some(footer),
            Err(_) => {
                self.meta_cache.evict(&self.meta_key);
                None
            }
        }
    }

    fn store(&self, footer_bytes: Bytes) {
        self.meta_cache.fill(
            &self.meta_key,
            InvertedIndexMeta::new(self.object_size, footer_bytes),
        );
    }

    fn populate_tail_lookup_cache(
        &self,
        tail: &Bytes,
        tail_start: u64,
        footer: &InvertedIndexBundleFooter,
    ) {
        // Only Lookup entries (whole small lookup files and trailing pages of >1 MiB `.term`
        // dictionaries) are eagerly cached from the tail. `.idx` / `.pos` / `.store` stay out of
        // `payload_cache` until a search actually requests specific pages via `ColdBundleTail`.
        if !self.lookup_cache.is_enabled() {
            return;
        }
        for (file_id, (path, range)) in footer.file_ranges.files.iter().enumerate() {
            let Some(file_len) = range.end.checked_sub(range.start) else {
                continue;
            };
            let component = component_name(path);
            match range_cache_policy(component, file_len) {
                RangeCachePolicy::LookupWhole => {
                    if range.start < tail_start || range.end > footer.footer_start {
                        continue;
                    }
                    let Ok(start) = usize::try_from(range.start - tail_start) else {
                        continue;
                    };
                    let Ok(end) = usize::try_from(range.end - tail_start) else {
                        continue;
                    };
                    let Some(data) = tail.get(start..end) else {
                        continue;
                    };
                    let key = whole_lookup_cache_key(&self.location, component, file_id);
                    self.lookup_cache.fill(
                        &key,
                        InvertedIndexLookupBytes::new(Bytes::copy_from_slice(data)),
                    );
                }
                RangeCachePolicy::Pages(PageCacheKind::Lookup) => {
                    let Ok(file_len_usize) = usize::try_from(file_len) else {
                        continue;
                    };
                    if file_len_usize == 0 || range.end <= tail_start {
                        continue;
                    }
                    let total_pages = file_len_usize.div_ceil(CACHE_PAGE_SIZE);
                    let first_offset = usize::try_from(tail_start.saturating_sub(range.start))
                        .unwrap_or(usize::MAX);
                    let first_page = first_offset / CACHE_PAGE_SIZE;
                    for page_no in first_page..total_pages {
                        let logical_start = page_no * CACHE_PAGE_SIZE;
                        let logical_end = (logical_start + CACHE_PAGE_SIZE).min(file_len_usize);
                        let abs_start = range.start + logical_start as u64;
                        let abs_end = range.start + logical_end as u64;
                        if abs_start < tail_start || abs_end > footer.footer_start {
                            continue;
                        }
                        let Ok(start) = usize::try_from(abs_start - tail_start) else {
                            continue;
                        };
                        let Ok(end) = usize::try_from(abs_end - tail_start) else {
                            continue;
                        };
                        let Some(data) = tail.get(start..end) else {
                            continue;
                        };
                        let key = page_cache_key(
                            PageCacheKind::Lookup,
                            &self.location,
                            component,
                            file_id,
                            page_no,
                        );
                        self.lookup_cache.fill(
                            &key,
                            InvertedIndexLookupBytes::new(Bytes::copy_from_slice(data)),
                        );
                    }
                }
                RangeCachePolicy::Pages(PageCacheKind::Payload) => {}
            }
        }
    }

    async fn load_or_fetch(
        &self,
        storage: &DiskCachedStorage,
        location: &str,
    ) -> Result<(InvertedIndexBundleFooter, Option<ColdBundleTail>)> {
        if let Some(footer) = self.load() {
            return Ok((footer, None));
        }
        if !self.meta_cache.is_enabled() {
            return self.fetch_and_store(storage, location).await;
        }

        // Serialize cold recovery per immutable object. Recheck under the lock so waiters reuse
        // the first caller's complete cached footer instead of issuing another tail read.
        let fetch_lock = footer_fetch_lock(location);
        let _guard = fetch_lock.lock().await;
        if let Some(footer) = self.load() {
            return Ok((footer, None));
        }
        self.fetch_and_store(storage, location).await
    }

    async fn fetch_and_store(
        &self,
        storage: &DiskCachedStorage,
        location: &str,
    ) -> Result<(InvertedIndexBundleFooter, Option<ColdBundleTail>)> {
        let initial_read_size = u64::try_from(INVERTED_INDEX_BUNDLE_INITIAL_FOOTER_READ_SIZE)
            .map_err(|_| ErrorCode::StorageOther("inverted-index footer read size is invalid"))?;
        let tail_start = self.object_size.saturating_sub(initial_read_size);
        // The tail and, when larger, the footer are units of the disk cache.
        let meta_kind = CacheKind::of::<inverted::Meta>();
        let fill = self.meta_cache.policy().disk;
        let start = Instant::now();
        let tail_bytes = storage
            .read(
                meta_kind,
                location,
                Some(tail_start..self.object_size),
                fill,
            )
            .await?;
        record_inverted_index_read(tail_bytes.len(), start.elapsed());
        let footer_start = InvertedIndexBundleFooter::footer_start_from_tail(
            tail_bytes.as_ref(),
            self.object_size,
            tail_start,
        )
        .map_err(|error| {
            ErrorCode::StorageOther(format!(
                "failed to inspect inverted-index footer for {location}: {error}"
            ))
        })?;

        let (footer_bytes, footer) = if footer_start >= tail_start {
            let (footer_bytes, footer) = InvertedIndexBundleFooter::open_footer_from_tail(
                tail_bytes.as_ref(),
                self.object_size,
                tail_start,
            )
            .map_err(|error| {
                ErrorCode::StorageOther(format!(
                    "failed to open inverted-index footer for {location}: {error}"
                ))
            })?;
            (Bytes::copy_from_slice(footer_bytes), footer)
        } else {
            let start = Instant::now();
            let footer_bytes = storage
                .read(
                    meta_kind,
                    location,
                    Some(footer_start..self.object_size),
                    fill,
                )
                .await?;
            record_inverted_index_read(footer_bytes.len(), start.elapsed());
            let footer = InvertedIndexBundleFooter::open_footer_for_object(
                footer_bytes.as_ref(),
                self.object_size,
                Some(footer_start),
            )
            .map_err(|error| {
                ErrorCode::StorageOther(format!(
                    "failed to open inverted-index footer for {location}: {error}"
                ))
            })?;
            (footer_bytes, footer)
        };

        self.populate_tail_lookup_cache(&tail_bytes, tail_start, &footer);
        let cold_tail = ColdBundleTail::new(
            self.location.clone(),
            tail_start,
            footer.footer_start,
            &tail_bytes,
        );
        self.store(footer_bytes);
        Ok((footer, cold_tail))
    }
}

/// Opens bundles for search: the footer, through its cache, then the Tantivy index.
struct BundleSearcherReader<'a> {
    storage: &'a DiskCachedStorage,
    caches: &'a InvertedIndexCache,
    cold_tail: Mutex<Option<ColdBundleTail>>,
}

impl Reader for BundleSearcherReader<'_> {
    /// The location and size of the bundle object, and the policy its searches read under:
    /// a searcher reads its pages under the policy it was opened with.
    type Key = (String, u64, CachePolicy);
    type Item = InvertedIndexSearcher;

    fn cache_key<'a>(&self, (location, object_size, policy): &'a Self::Key) -> Cow<'a, str> {
        Cow::Owned(format!(
            "{location}:{object_size}:{:?}:{:?}",
            policy.memory, policy.disk
        ))
    }

    async fn read(
        &self,
        (location, object_size, policy): &Self::Key,
        _: &CachePolicy,
    ) -> Result<InvertedIndexSearcher> {
        let caches = self.caches.with_policy(*policy);
        let cache_state =
            FooterCacheState::new(location, *object_size, caches.meta, caches.lookup.clone());
        let (footer, cold_tail) = cache_state.load_or_fetch(self.storage, location).await?;
        *self.cold_tail.lock() = cold_tail;
        // The searcher keeps handles of the process-wide caches that hold it. Evicting it ends
        // that cycle; the caches themselves live as long as the process.
        let remote = RemoteBundleDirectory {
            location: Arc::from(location.as_str()),
            file_ranges: footer.file_ranges.clone(),
            external_files: footer.external_files.clone(),
            lookup_cache: caches.lookup,
            payload_cache: caches.payload,
            full_payload_cache: caches.full_payload,
        };
        let pin = SearchPinDirectory::shared(Arc::new(remote), InvertedIndexSearcher::retains);
        InvertedIndexSearcher::open(FooterDirectory::new(pin, footer))
    }
}

/// The searcher of a bundle, opened once for all its searches unless `policy` does not cache
/// it, the cache its searches keep term infos in, and any transient tail bytes from a cold open.
/// Index files are immutable, so the location and size identify one.
pub(crate) async fn load_bundle_searcher(
    storage: &DiskCachedStorage,
    location: &str,
    object_size: u64,
    policy: CachePolicy,
) -> Result<(
    CacheRef<InvertedIndexSearcher>,
    MemCache<InvertedIndexTermInfo>,
    Option<ColdBundleTail>,
)> {
    let caches = &FuseCaches::instance().inverted;
    load_bundle_searcher_from(caches, storage, location, object_size, policy).await
}

async fn load_bundle_searcher_from(
    caches: &InvertedIndexCache,
    storage: &DiskCachedStorage,
    location: &str,
    object_size: u64,
    policy: CachePolicy,
) -> Result<(
    CacheRef<InvertedIndexSearcher>,
    MemCache<InvertedIndexTermInfo>,
    Option<ColdBundleTail>,
)> {
    let reader = BundleSearcherReader {
        storage,
        caches,
        cold_tail: Mutex::new(None),
    };
    let searcher = caches
        .searcher
        .with_policy(policy)
        .get(&reader, (location.to_string(), object_size, policy))
        .await?;
    // Term infos are keyed by searcher. A searcher the cache did not admit is opened again by
    // the next search, under another key: the term infos of its searches would never be read.
    let term_policy = if searcher.is_charged() {
        policy
    } else {
        CachePolicy::BYPASS
    };
    Ok((
        searcher,
        caches.term_info.with_policy(term_policy),
        reader.cold_tail.into_inner(),
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::time::Duration;

    use databend_storages_common_cache::CacheKind;
    use databend_storages_common_cache::CachedItem;
    use databend_storages_common_cache::DiskCache;
    use databend_storages_common_cache::kinds::inverted;
    use databend_storages_common_cache::legacy::LegacyCapacity;
    use databend_storages_common_cache::legacy::LegacyStore;
    use databend_storages_common_index::BundleOpenSlice;
    use opendal::Operator;
    use opendal::raw::Access;
    use opendal::raw::Layer;
    use opendal::raw::LayeredAccess;
    use opendal::raw::OpList;
    use opendal::raw::OpRead;
    use opendal::raw::OpWrite;
    use opendal::raw::RpDelete;
    use opendal::raw::RpList;
    use opendal::raw::RpRead;
    use opendal::raw::RpWrite;
    use opendal::services::Memory;

    use super::*;

    #[derive(Clone, Debug, Default)]
    struct RecordingLayer {
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
    }

    impl<A: Access> Layer<A> for RecordingLayer {
        type LayeredAccess = RecordingAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            RecordingAccessor {
                inner,
                ranges: self.ranges.clone(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct RecordingAccessor<A: Access> {
        inner: A,
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
    }

    impl<A: Access> LayeredAccess for RecordingAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            let range = args.range();
            if let Some(size) = range.size() {
                self.ranges
                    .lock()
                    .unwrap()
                    .push(range.offset()..range.offset() + size);
            }
            self.inner.read(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            self.inner.write(path, args).await
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    /// Holds each read until released, then fails it: a connection whose credentials were
    /// revoked while it read.
    #[derive(Clone, Debug, Default)]
    struct RevokedLayer {
        reading: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl<A: Access> Layer<A> for RevokedLayer {
        type LayeredAccess = RevokedAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            RevokedAccessor {
                inner,
                gate: self.clone(),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct RevokedAccessor<A: Access> {
        inner: A,
        gate: RevokedLayer,
    }

    impl<A: Access> LayeredAccess for RevokedAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, _: &str, _: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.gate.reading.notify_one();
            self.gate.release.notified().await;
            Err(opendal::Error::new(
                opendal::ErrorKind::PermissionDenied,
                "credentials revoked",
            ))
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            self.inner.write(path, args).await
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    /// A cache of its own, so tests do not share process-wide state.
    fn local_cache<T: CachedItem>(kind: CacheKind, capacity: LegacyCapacity) -> MemCache<T> {
        MemCache::new(Arc::new(LegacyStore::new([(kind, capacity)])), kind)
    }

    fn term_info_cache() -> MemCache<InvertedIndexTermInfo> {
        local_cache(
            CacheKind::of::<inverted::TermInfo>(),
            LegacyCapacity::Bytes(1 << 20),
        )
    }

    fn lookup_cache(capacity: usize) -> MemCache<InvertedIndexLookupBytes> {
        local_cache(
            CacheKind::of::<inverted::Lookup>(),
            LegacyCapacity::Bytes(capacity),
        )
    }

    fn no_lookup_cache() -> MemCache<InvertedIndexLookupBytes> {
        local_cache(
            CacheKind::of::<inverted::Lookup>(),
            LegacyCapacity::Disabled,
        )
    }

    fn payload_cache(capacity: usize) -> MemCache<InvertedIndexPayloadBytes> {
        local_cache(
            CacheKind::of::<inverted::Payload>(),
            LegacyCapacity::Bytes(capacity),
        )
    }

    fn full_payload_cache(capacity: usize) -> MemCache<InvertedIndexPayloadBytes> {
        let capacity = match capacity {
            0 => LegacyCapacity::Disabled,
            n => LegacyCapacity::Bytes(n),
        };
        local_cache(CacheKind::of::<inverted::FullPayload>(), capacity)
    }

    async fn payload_file_handle_with_full_capacity(
        location: &str,
        data: Vec<u8>,
        full_capacity: usize,
    ) -> Result<(
        RemoteBundleFileHandle,
        DiskCachedStorage,
        Arc<Mutex<Vec<Range<u64>>>>,
    )> {
        let layer = RecordingLayer::default();
        let ranges = layer.ranges.clone();
        let operator = Operator::new(Memory::default())?.layer(layer).finish();
        operator.write(location, data.clone()).await?;
        Ok((
            RemoteBundleFileHandle {
                location: Arc::from(location),
                object: Arc::from(location),
                file_range: 0..u64::try_from(data.len()).unwrap(),
                file_len: data.len(),
                file_id: 0,
                cache_policy: RangeCachePolicy::Pages(PageCacheKind::Payload),
                lookup_cache: no_lookup_cache(),
                payload_cache: payload_cache(data.len() * 2),
                full_payload_cache: full_payload_cache(full_capacity),
                path: PathBuf::from("segment.idx"),
                component_name: "idx".to_owned(),
            },
            DiskCachedStorage::with_disk(operator, None),
            ranges,
        ))
    }

    async fn payload_file_handle(
        location: &str,
        data: Vec<u8>,
    ) -> Result<(
        RemoteBundleFileHandle,
        DiskCachedStorage,
        Arc<Mutex<Vec<Range<u64>>>>,
    )> {
        let full_capacity = data.len() * 2;
        payload_file_handle_with_full_capacity(location, data, full_capacity).await
    }

    fn footer_fixture() -> (Vec<u8>, u64, InvertedIndexBundleFooter) {
        let object = InvertedIndexBundleFooter::build(
            [("segment.idx", b"postings".as_slice())],
            BTreeMap::new(),
            BTreeMap::from([(PathBuf::from("segment.idx"), vec![BundleOpenSlice {
                range: 0..4,
                bytes: Arc::from(b"post".as_slice()),
            }])]),
            b"managed".to_vec(),
            b"meta".to_vec(),
        )
        .unwrap();
        let object_size = u64::try_from(object.len()).unwrap();
        let footer = InvertedIndexBundleFooter::open(&object).unwrap();
        (object, object_size, footer)
    }

    fn cache_state(location: &str, object_size: u64) -> FooterCacheState {
        let meta_cache = local_cache(CacheKind::of::<inverted::Meta>(), LegacyCapacity::Items(10));
        let lookup_cache = lookup_cache(4 * MAX_FULL_LOOKUP_CACHE_SIZE);
        FooterCacheState::new(location, object_size, meta_cache, lookup_cache)
    }

    fn persisted_footer(object: &[u8], footer: &InvertedIndexBundleFooter) -> Bytes {
        Bytes::copy_from_slice(&object[usize::try_from(footer.footer_start).unwrap()..])
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_page_reads_merge_misses_and_reuse_cache() -> Result<()> {
        let one_mib = 1024 * 1024;
        let one_mib_pages = one_mib / CACHE_PAGE_SIZE;
        let one_mib_settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: one_mib as u64,
            parquet_fast_read_bytes: 0,
        };
        let requested_len = (one_mib_pages * 2 + 1) * CACHE_PAGE_SIZE;
        let data = (0..requested_len + CACHE_PAGE_SIZE)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        for kind in [PageCacheKind::Lookup, PageCacheKind::Payload] {
            let (mut file, storage, ranges) =
                payload_file_handle("merged-pages", data.clone()).await?;
            file.cache_policy = RangeCachePolicy::Pages(kind);
            if kind == PageCacheKind::Lookup {
                file.path = PathBuf::from("segment.term");
                file.component_name = "term".to_owned();
                file.lookup_cache = lookup_cache(data.len() * 2);
            }
            for _ in 0..2 {
                assert_eq!(
                    file.read_range(&storage, &one_mib_settings, 0..requested_len)
                        .await?
                        .as_ref(),
                    &data[..requested_len]
                );
            }
            assert!(file.cached_page(kind, 0)?.is_some());
            assert!(file.cached_full_payload().is_none());
            if kind == PageCacheKind::Lookup {
                assert!(file.cached_page(PageCacheKind::Payload, 0)?.is_none());
            }
            assert_eq!(*ranges.lock().unwrap(), vec![
                0..one_mib as u64,
                one_mib as u64..(2 * one_mib) as u64,
                (2 * one_mib) as u64..requested_len as u64,
            ]);
        }

        // With the unified default `ReadSettings` (`max_range_size = 8 MiB`), the same
        // 2 MiB + 64 KiB read coalesces into a single GET.
        let (file, storage, ranges) =
            payload_file_handle("merged-pages-default", data.clone()).await?;
        assert_eq!(
            file.read_range(&storage, &ReadSettings::default(), 0..requested_len)
                .await?
                .as_ref(),
            &data[..requested_len]
        );
        assert_eq!(*ranges.lock().unwrap(), vec![0..requested_len as u64]);
        Ok(())
    }

    /// With a disk cache, each page is a unit of it: the pages missing on disk are read with
    /// the same merged requests as without it, and a later read of the same pages, with the
    /// memory cache gone, reads nothing from storage.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_pages_are_units_of_the_disk_cache() -> Result<()> {
        let one_mib = 1024 * 1024;
        let one_mib_pages = one_mib / CACHE_PAGE_SIZE;
        let one_mib_settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: one_mib as u64,
            parquet_fast_read_bytes: 0,
        };
        let requested_len = (one_mib_pages + 1) * CACHE_PAGE_SIZE;
        // One page more than read, so the read is not of the whole component.
        let data = (0..requested_len + CACHE_PAGE_SIZE)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        let dir = tempfile::TempDir::new()?;
        let disk = Arc::new(DiskCache::new(
            dir.path(),
            1 << 30,
            [1 << 20, 1 << 29, 1 << 20],
            false,
        )?);
        let (file, storage, ranges) = payload_file_handle("disk-pages", data.clone()).await?;
        let storage = DiskCachedStorage::with_disk(storage.operator().clone(), Some(disk.clone()));

        assert_eq!(
            file.read_range(&storage, &one_mib_settings, 0..requested_len)
                .await?
                .as_ref(),
            &data[..requested_len]
        );
        assert_eq!(*ranges.lock().unwrap(), vec![
            0..one_mib as u64,
            one_mib as u64..requested_len as u64,
        ]);
        let last_page = requested_len / CACHE_PAGE_SIZE - 1;
        let on_disk = |page_no: usize| {
            let range =
                (page_no * CACHE_PAGE_SIZE) as u64..((page_no + 1) * CACHE_PAGE_SIZE) as u64;
            disk.contains(
                CacheKind::of::<inverted::Payload>(),
                &storage.key("disk-pages", Some(range)),
            )
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(0..=last_page).all(on_disk) {
            assert!(Instant::now() < deadline, "pages not written in time");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Memory gone, disk serves every page; storage is not read.
        for page_no in 0..=last_page {
            assert!(
                file.payload_cache
                    .evict(&file.page_key(PageCacheKind::Payload, page_no))
            );
        }
        ranges.lock().unwrap().clear();
        assert_eq!(
            file.read_range(&storage, &one_mib_settings, 0..requested_len)
                .await?
                .as_ref(),
            &data[..requested_len]
        );
        assert!(ranges.lock().unwrap().is_empty());

        // One page evicted from disk: one request, for that page alone.
        assert!(disk.evict(
            CacheKind::of::<inverted::Payload>(),
            &storage.key("disk-pages", Some(0..CACHE_PAGE_SIZE as u64)),
        ));
        for page_no in 0..=last_page {
            file.payload_cache
                .evict(&file.page_key(PageCacheKind::Payload, page_no));
        }
        assert_eq!(
            file.read_range(&storage, &one_mib_settings, 0..requested_len)
                .await?
                .as_ref(),
            &data[..requested_len]
        );
        assert_eq!(*ranges.lock().unwrap(), vec![0..CACHE_PAGE_SIZE as u64]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_missing_run_rechecks_pages_after_waiting_for_lock() -> Result<()> {
        let data = (0..6 * CACHE_PAGE_SIZE)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        let (file, storage, ranges) =
            payload_file_handle("rechecked-page-holes", data.clone()).await?;
        let lock = page_fetch_lock(&file.location, file.file_id, PageCacheKind::Payload, 0);
        let guard = lock.lock().await;
        let range = 7..5 * CACHE_PAGE_SIZE - 11;
        let settings = ReadSettings::default();
        let read = file.read_range(&storage, &settings, range.clone());
        tokio::pin!(read);
        // Force the initial cache scan to finish, then populate pages while the read waits.
        assert!(futures::poll!(read.as_mut()).is_pending());
        for page_no in [2, 4] {
            file.insert_page(
                PageCacheKind::Payload,
                page_no,
                Bytes::copy_from_slice(&data[file.page_range(page_no)?]),
            );
        }
        drop(guard);

        assert_eq!(read.await?.as_ref(), &data[range]);
        assert_eq!(*ranges.lock().unwrap(), vec![
            0..(2 * CACHE_PAGE_SIZE) as u64,
            (3 * CACHE_PAGE_SIZE) as u64..(4 * CACHE_PAGE_SIZE) as u64,
        ]);
        Ok(())
    }

    // Build actual Tantivy managed/composite files rather than manufacturing a 0..len request.
    // Local caches keep this regression independent of process-wide cache state.
    async fn expansion_bundle_fixture() -> Result<(
        RemoteBundleDirectory,
        InvertedIndexBundleFooter,
        DiskCachedStorage,
        Arc<Mutex<Vec<Range<u64>>>>,
    )> {
        use databend_storages_common_index::collect_index_open_slices;
        use tantivy::Index;
        use tantivy::IndexSettings;
        use tantivy::directory::RamDirectory;
        use tantivy::schema::FAST;
        use tantivy::schema::Schema;
        use tantivy::schema::TEXT;

        let mut schema = Schema::builder();
        let body = schema.add_text_field("body", TEXT);
        let title = schema.add_text_field("title", TEXT);
        let num = schema.add_u64_field("num", FAST);
        let raw = RamDirectory::default();
        let index = Index::create(raw.clone(), schema.build(), IndexSettings::default())?;
        let mut writer = index.writer_with_num_threads(1, 50_000_000)?;
        for row in 0..4000 {
            let body_text = if row % 2 == 0 {
                "alpha beta"
            } else {
                "omega gamma"
            };
            let title_text = if row % 3 == 0 { "needle" } else { "other" };
            writer.add_document(
                tantivy::doc!(body => body_text, title => title_text, num => row as u64),
            )?;
        }
        writer.commit()?;
        drop(writer);

        let open_slices = collect_index_open_slices(raw.clone())?;
        let mut paths = index
            .directory()
            .list_managed_files()
            .into_iter()
            .collect::<Vec<_>>();
        paths.sort_unstable();
        let files = paths
            .into_iter()
            .filter(|path| {
                path != Path::new(".managed.json")
                    && path != Path::new("meta.json")
                    && raw.exists(path).unwrap()
            })
            .map(|path| raw.atomic_read(&path).map(|bytes| (path, bytes)))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let data = InvertedIndexBundleFooter::build(
            files,
            BTreeMap::new(),
            open_slices,
            raw.atomic_read(Path::new(".managed.json"))?,
            raw.atomic_read(Path::new("meta.json"))?,
        )?;
        let footer = InvertedIndexBundleFooter::open(&data)?;
        let layer = RecordingLayer::default();
        let ranges = layer.ranges.clone();
        let operator = Operator::new(Memory::default())?.layer(layer).finish();
        let location = "real-expansion-bundle";
        operator.write(location, data).await?;
        Ok((
            RemoteBundleDirectory {
                location: Arc::from(location),
                file_ranges: footer.file_ranges.clone(),
                external_files: footer.external_files.clone(),
                lookup_cache: no_lookup_cache(),
                payload_cache: payload_cache(16 * 1024 * 1024),
                full_payload_cache: full_payload_cache(16 * 1024 * 1024),
            },
            footer,
            DiskCachedStorage::with_disk(operator, None),
            ranges,
        ))
    }

    async fn execute_expansion_bundle_query(
        remote: &RemoteBundleDirectory,
        footer: &InvertedIndexBundleFooter,
        storage: &DiskCachedStorage,
        text: &str,
        fuzziness: Option<u8>,
        has_score: bool,
    ) -> Result<Vec<u32>> {
        use tantivy::collector::DocSetCollector;
        use tantivy::collector::TopDocs;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        let directory = FooterDirectory::new(
            SearchPinDirectory::shared(Arc::new(remote.clone()), InvertedIndexSearcher::retains),
            footer.clone(),
        );
        let searcher = InvertedIndexSearcher::open(directory)?;
        let index = searcher.searcher().index();
        let schema = index.schema();
        let body = schema.get_field("body")?;
        let mut parser = QueryParser::new(schema.clone(), vec![body], index.tokenizers().clone());
        if let Some(distance) = fuzziness {
            parser.set_field_fuzzy(body, false, distance, true);
        }
        let query = parser.parse_query(text)?;
        let ast = parse_query(text).unwrap();
        let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
            query.as_ref(),
            &ast,
            &schema,
            &[body],
            fuzziness,
        )?;
        let term_infos = term_info_cache();
        let mut rows = with_bundle_search_scope(storage.clone(), ReadSettings::default(), async {
            match warmup
                .warm_searcher(&searcher, &term_infos, query.as_ref(), has_score)
                .await?
            {
                crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Empty => {
                    Ok::<_, ErrorCode>(Vec::new())
                }
                crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Ready(
                    statistics,
                ) => {
                    // Search is synchronous and must succeed using pinned data, without remote reads.
                    let searcher = searcher.searcher();
                    Ok(if has_score {
                        searcher
                            .search_with_statistics_provider(
                                query.as_ref(),
                                &TopDocs::with_limit(searcher.num_docs() as usize).order_by_score(),
                                &statistics,
                            )?
                            .into_iter()
                            .map(|(score, address)| {
                                assert!(score.is_finite());
                                address.doc_id
                            })
                            .collect::<Vec<_>>()
                    } else {
                        searcher
                            .search(query.as_ref(), &DocSetCollector)?
                            .into_iter()
                            .map(|address| address.doc_id)
                            .collect::<Vec<_>>()
                    })
                }
            }
        })
        .await?;
        rows.sort_unstable();
        Ok(rows)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_real_expansion_warmups_cache_physical_components() -> Result<()> {
        let (fixture, footer, storage, ranges) = expansion_bundle_fixture().await?;
        let idx = footer
            .file_ranges
            .files
            .iter()
            .find(|(path, _)| component_name(path) == "idx")
            .unwrap()
            .1
            .clone();
        let pos = footer
            .file_ranges
            .files
            .iter()
            .find(|(path, _)| component_name(path) == "pos")
            .unwrap()
            .1
            .clone();

        for (text, fuzziness, with_positions) in [
            ("body:\"alpha be\"*", None, true),
            ("body:alpa", Some(1), false),
            ("body:[alpha TO alpha]", None, false),
            // Full and exact terms on different fields share the same physical component.
            ("body:\"alpha be\"* OR title:needle", None, true),
            // Fast-field and scoring metadata may warm concurrently with full postings.
            ("body:\"alpha be\"* OR num:[1 TO 1]", None, true),
        ] {
            let mut remote = fixture.clone();
            remote.payload_cache = payload_cache(16 * 1024 * 1024);
            remote.full_payload_cache = full_payload_cache(16 * 1024 * 1024);
            let full_cache = remote.full_payload_cache.clone();
            let page_cache = remote.payload_cache.clone();
            ranges.lock().unwrap().clear();

            let rows =
                execute_expansion_bundle_query(&remote, &footer, &storage, text, fuzziness, true)
                    .await?;
            let expected = (0..4000u32)
                .filter(|row| {
                    row % 2 == 0
                        || (text.contains("title:") && row % 3 == 0)
                        || (text.contains("num:") && *row == 1)
                })
                .collect::<Vec<_>>();
            assert_eq!(rows, expected, "{text}");
            assert_eq!(
                full_cache.stats().items,
                if with_positions { 2 } else { 1 },
                "{text}"
            );
            assert_eq!(page_cache.stats().items, 0, "{text}");

            let payload_reads = || {
                let mut reads = ranges
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|range| {
                        (range.start < idx.end && range.end > idx.start)
                            || (range.start < pos.end && range.end > pos.start)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                reads.sort_unstable_by_key(|range| range.start);
                reads
            };
            let first_reads = payload_reads();
            let mut expected_reads = vec![idx.clone()];
            if with_positions {
                expected_reads.push(pos.clone());
            }
            expected_reads.sort_unstable_by_key(|range| range.start);
            assert_eq!(first_reads, expected_reads, "{text}");

            // Reopening gives a new SearchPinDirectory, so this verifies cross-query full-cache
            // reuse rather than reuse of the first search's pin. No further payload GET is allowed.
            assert_eq!(
                execute_expansion_bundle_query(&remote, &footer, &storage, text, fuzziness, false)
                    .await?,
                expected
            );
            assert_eq!(payload_reads(), first_reads, "{text}");
            assert_eq!(
                execute_expansion_bundle_query(
                    &remote,
                    &footer,
                    &storage,
                    "body:alpha",
                    None,
                    false
                )
                .await?,
                (0..4000u32).filter(|row| row % 2 == 0).collect::<Vec<_>>(),
            );
            assert_eq!(payload_reads(), first_reads, "partial query after {text}");
            assert_eq!(page_cache.stats().items, 0, "{text}");
        }
        Ok(())
    }

    /// The term infos the first search of a searcher looks up serve its second search, which
    /// reads no term dictionary from storage. Scores with the document frequencies of the warmup
    /// equal those of Tantivy's own statistics.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_term_infos_serve_later_searches_of_the_searcher() -> Result<()> {
        use tantivy::Term;
        use tantivy::collector::TopDocs;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        let (remote, footer, storage, ranges) = expansion_bundle_fixture().await?;
        let term_file = footer
            .file_ranges
            .files
            .iter()
            .find(|(path, _)| component_name(path) == "term")
            .unwrap()
            .1
            .clone();
        let pin = SearchPinDirectory::shared(Arc::new(remote), InvertedIndexSearcher::retains);
        let directory = FooterDirectory::new(pin, footer);
        let searcher = InvertedIndexSearcher::open(directory)?;
        let index = searcher.searcher().index();
        let schema = index.schema();
        let body = schema.get_field("body")?;
        let title = schema.get_field("title")?;
        let parser = QueryParser::new(schema.clone(), vec![body], index.tokenizers().clone());
        let text = "body:alpha OR title:needle OR body:absent";
        let query = parser.parse_query(text)?;
        let ast = parse_query(text).unwrap();
        let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
            query.as_ref(),
            &ast,
            &schema,
            &[body],
            None,
        )?;
        let term_infos = term_info_cache();
        let collector = TopDocs::with_limit(100).order_by_score();
        let search = || {
            with_bundle_search_scope(storage.clone(), ReadSettings::default(), async {
                let crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Ready(
                    statistics,
                ) = warmup
                    .warm_searcher(&searcher, &term_infos, query.as_ref(), true)
                    .await?
                else {
                    unreachable!("matching OR query must not short-circuit as empty");
                };
                let warmed = searcher.searcher().search_with_statistics_provider(
                    query.as_ref(),
                    &collector,
                    &statistics,
                )?;
                let own = searcher.searcher().search(query.as_ref(), &collector)?;
                Ok::<_, ErrorCode>((warmed, own))
            })
        };
        let term_reads = || {
            ranges
                .lock()
                .unwrap()
                .iter()
                .filter(|range| range.start < term_file.end && range.end > term_file.start)
                .count()
        };
        let cached = |field, text| {
            let key = searcher.term_key(&Term::from_field_text(field, text));
            term_infos
                .lookup(&key)
                .map(|cached| cached.info.as_ref().map(|info| info.doc_freq))
        };

        let (first, own) = search().await?;
        assert_eq!(first.len(), 100);
        assert_eq!(first, own);
        let first_reads = term_reads();
        assert!(first_reads > 0);
        assert_eq!(cached(body, "alpha"), Some(Some(2000)));
        assert_eq!(cached(title, "needle"), Some(Some(1334)));
        assert_eq!(cached(body, "absent"), Some(None));

        let (second, _) = search().await?;
        assert_eq!(second, first);
        assert_eq!(term_reads(), first_reads);
        Ok(())
    }

    /// The term infos of a searcher do not serve a searcher opened again from the same bundle:
    /// its shared pin does not keep the dictionary blocks that its synchronous search reads.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_reopened_searcher_looks_its_terms_up_again() -> Result<()> {
        use tantivy::collector::Count;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        let (remote, footer, storage, _) = expansion_bundle_fixture().await?;
        let open = || {
            let remote = Arc::new(remote.clone());
            let pin = SearchPinDirectory::shared(remote, InvertedIndexSearcher::retains);
            InvertedIndexSearcher::open(FooterDirectory::new(pin, footer.clone()))
        };
        let term_infos = term_info_cache();
        for searcher in [open()?, open()?] {
            let index = searcher.searcher().index();
            let schema = index.schema();
            let body = schema.get_field("body")?;
            let query = QueryParser::for_index(index, vec![body]).parse_query("alpha")?;
            let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
                query.as_ref(),
                &parse_query("alpha").unwrap(),
                &schema,
                &[body],
                None,
            )?;
            let count = with_bundle_search_scope(storage.clone(), ReadSettings::default(), async {
                let crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Ready(
                    statistics,
                ) = warmup
                    .warm_searcher(&searcher, &term_infos, query.as_ref(), true)
                    .await?
                else {
                    unreachable!("matching term query must not short-circuit as empty");
                };
                let searcher = searcher.searcher();
                Ok::<_, ErrorCode>(searcher.search_with_statistics_provider(
                    query.as_ref(),
                    &Count,
                    &statistics,
                )?)
            })
            .await?;
            assert_eq!(count, 2000);
        }
        assert_eq!(term_infos.stats().items, 2);
        Ok(())
    }

    /// Searches of a searcher the cache did not admit cache no term infos: the next search opens
    /// the bundle again, under another key. Searches of a cached searcher do, and keep finding
    /// the same rows.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_term_infos_are_cached_only_for_cached_searchers() -> Result<()> {
        use tantivy::collector::Count;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        let (remote, _, storage, _) = expansion_bundle_fixture().await?;
        let location = remote.location.to_string();
        let object_size = storage.operator().read(&location).await?.len() as u64;
        for (capacity, cached) in [
            (LegacyCapacity::Disabled, false),
            (LegacyCapacity::Bytes(1 << 24), true),
        ] {
            let caches = InvertedIndexCache {
                meta: cache_state(&location, object_size).meta_cache,
                lookup: no_lookup_cache(),
                payload: payload_cache(16 * 1024 * 1024),
                full_payload: full_payload_cache(0),
                searcher: local_cache(CacheKind::of::<inverted::Searcher>(), capacity),
                term_info: term_info_cache(),
            };
            let mut counts = Vec::new();
            for _ in 0..2 {
                let (searcher, term_infos, _) = load_bundle_searcher_from(
                    &caches,
                    &storage,
                    &location,
                    object_size,
                    CachePolicy::DEFAULT,
                )
                .await?;
                assert_eq!(searcher.is_charged(), cached);
                let index = searcher.searcher().index();
                let schema = index.schema();
                let body = schema.get_field("body")?;
                let query = QueryParser::for_index(index, vec![body]).parse_query("alpha")?;
                let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
                    query.as_ref(),
                    &parse_query("alpha").unwrap(),
                    &schema,
                    &[body],
                    None,
                )?;
                let count =
                    with_bundle_search_scope(storage.clone(), ReadSettings::default(), async {
                        let crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Ready(
                            statistics,
                        ) = warmup
                            .warm_searcher(&searcher, &term_infos, query.as_ref(), true)
                            .await?
                        else {
                            unreachable!("matching term query must not short-circuit as empty");
                        };
                        Ok::<_, ErrorCode>(searcher.searcher().search_with_statistics_provider(
                            query.as_ref(),
                            &Count,
                            &statistics,
                        )?)
                    })
                    .await?;
                counts.push(count);
            }
            assert_eq!(counts, [2000, 2000], "cached searcher: {cached}");
            let expected = usize::from(cached);
            assert_eq!(caches.term_info.stats().items, expected, "cached: {cached}");
        }
        Ok(())
    }

    /// Term infos are cached as the policy of the search allows: `READ_ONLY` reads them without
    /// putting any, `BYPASS` neither reads nor puts them.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_term_infos_follow_the_cache_policy() -> Result<()> {
        use tantivy::Term;
        use tantivy::query::Bm25StatisticsProvider;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        let (remote, footer, storage, _) = expansion_bundle_fixture().await?;
        let pin = SearchPinDirectory::shared(Arc::new(remote), InvertedIndexSearcher::retains);
        let searcher = InvertedIndexSearcher::open(FooterDirectory::new(pin, footer))?;
        let index = searcher.searcher().index();
        let schema = index.schema();
        let body = schema.get_field("body")?;
        let query = QueryParser::for_index(index, vec![body]).parse_query("alpha")?;
        let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
            query.as_ref(),
            &parse_query("alpha").unwrap(),
            &schema,
            &[body],
            None,
        )?;
        let alpha = Term::from_field_text(body, "alpha");
        let term_infos = term_info_cache();
        let doc_freq = |policy| {
            let term_infos = term_infos.with_policy(policy);
            let (warmup, searcher, query, alpha) = (&warmup, &searcher, query.as_ref(), &alpha);
            with_bundle_search_scope(storage.clone(), ReadSettings::default(), async move {
                match warmup
                    .warm_searcher(searcher, &term_infos, query, true)
                    .await?
                {
                    crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Empty => {
                        Ok::<_, ErrorCode>(None)
                    }
                    crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Ready(
                        statistics,
                    ) => Ok(Some(statistics.doc_freq(alpha)?)),
                }
            })
        };

        assert_eq!(doc_freq(CachePolicy::READ_ONLY).await?, Some(2000));
        assert_eq!(term_infos.stats().items, 0);
        // A wrong present info, as if cached: policies that read `term_infos` score with it.
        let key = searcher.term_key(&alpha);
        let key_len = key.len();
        term_infos.put(&key, InvertedIndexTermInfo {
            info: Some(tantivy::postings::TermInfo {
                doc_freq: 7,
                postings_range: 0..0,
                positions_range: 0..0,
            }),
            key_len,
        });
        assert_eq!(doc_freq(CachePolicy::DEFAULT).await?, Some(7));
        assert_eq!(doc_freq(CachePolicy::READ_ONLY).await?, Some(7));
        assert_eq!(doc_freq(CachePolicy::BYPASS).await?, Some(2000));
        // A wrong absent info, as if cached: policies that read `term_infos` short-circuit empty.
        term_infos.put(&key, InvertedIndexTermInfo {
            info: None,
            key_len,
        });
        assert_eq!(doc_freq(CachePolicy::DEFAULT).await?, None);
        assert_eq!(doc_freq(CachePolicy::READ_ONLY).await?, None);
        assert_eq!(doc_freq(CachePolicy::BYPASS).await?, Some(2000));
        Ok(())
    }

    #[tokio::test]
    async fn test_cached_searcher_reads_misses_with_the_current_operator() -> Result<()> {
        use tantivy::collector::Count;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        let (remote, _, old, old_reads) = expansion_bundle_fixture().await?;
        let location = remote.location.to_string();
        let bundle = old.operator().read(&location).await?;
        let key = (location.clone(), bundle.len() as u64, CachePolicy::DEFAULT);
        let layer = RecordingLayer::default();
        let current_reads = layer.ranges.clone();
        let operator = Operator::new(Memory::default())?.layer(layer).finish();
        operator.write(&location, bundle).await?;
        let current = DiskCachedStorage::with_disk(operator, None);
        let caches = InvertedIndexCache {
            meta: cache_state(&location, key.1).meta_cache,
            lookup: no_lookup_cache(),
            payload: local_cache(
                CacheKind::of::<inverted::Payload>(),
                LegacyCapacity::Disabled,
            ),
            full_payload: full_payload_cache(0),
            searcher: local_cache(
                CacheKind::of::<inverted::Searcher>(),
                LegacyCapacity::Bytes(1 << 24),
            ),
            term_info: term_info_cache(),
        };
        let first = caches
            .searcher
            .get(
                &BundleSearcherReader {
                    storage: &old,
                    caches: &caches,
                    cold_tail: parking_lot::Mutex::new(None),
                },
                key.clone(),
            )
            .await?;
        // The old connection can no longer read the bundle. Keep the location and size.
        old.operator().delete(&location).await?;
        old_reads.lock().unwrap().clear();
        let hit = caches
            .searcher
            .get(
                &BundleSearcherReader {
                    storage: &current,
                    caches: &caches,
                    cold_tail: parking_lot::Mutex::new(None),
                },
                key,
            )
            .await?;
        assert!(std::ptr::eq(&*first, &*hit));
        assert!(
            current_reads.lock().unwrap().is_empty(),
            "searcher should hit the cache"
        );

        let index = hit.searcher().index();
        let schema = index.schema();
        let fields = [schema.get_field("body")?];
        let query = QueryParser::for_index(index, fields.to_vec()).parse_query("alpha")?;
        let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
            query.as_ref(),
            &parse_query("alpha").unwrap(),
            &schema,
            &fields,
            None,
        )?;
        let count = with_bundle_search_scope(current, ReadSettings::default(), async {
            let crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome::Ready(_) =
                warmup
                    .warm_searcher(&hit, &caches.term_info, query.as_ref(), false)
                    .await?
            else {
                unreachable!("matching term query must not short-circuit as empty");
            };
            Ok::<_, ErrorCode>(hit.searcher().search(query.as_ref(), &Count)?)
        })
        .await?;
        assert_eq!(count, 2000);
        assert!(old_reads.lock().unwrap().is_empty());
        assert!(!current_reads.lock().unwrap().is_empty());
        Ok(())
    }

    /// A query opening a bundle with a revoked connection fails alone: another one opening it
    /// meanwhile, with the current connection, opens it with its own.
    #[tokio::test]
    async fn test_failed_searcher_load_fails_no_other_query() -> Result<()> {
        use databend_storages_common_cache::CacheManager;

        let (remote, _, storage, _) = expansion_bundle_fixture().await?;
        let bundle = storage.operator().read(remote.location.as_ref()).await?;
        let location = "revoked-connection-bundle";
        let revoked = RevokedLayer::default();
        let old = Operator::new(Memory::default())?
            .layer(revoked.clone())
            .finish();
        old.write(location, bundle.clone()).await?;
        let old = DiskCachedStorage::with_disk(old, None);
        let current = Operator::new(Memory::default())?.finish();
        current.write(location, bundle.clone()).await?;
        let current = DiskCachedStorage::with_disk(current, None);

        // A handle made as for the process, which shares loads if the kind does.
        let kind = CacheKind::of::<inverted::Searcher>();
        let store = LegacyStore::new([(kind, LegacyCapacity::Bytes(1 << 24))]);
        let manager = CacheManager::new(Arc::new(store), None);
        let key = (
            location.to_string(),
            bundle.len() as u64,
            CachePolicy::DEFAULT,
        );
        let caches = InvertedIndexCache {
            meta: cache_state(location, key.1).meta_cache,
            lookup: no_lookup_cache(),
            payload: payload_cache(16 * 1024 * 1024),
            full_payload: full_payload_cache(0),
            searcher: manager.cache::<inverted::Searcher>(),
            term_info: term_info_cache(),
        };
        let first = databend_common_base::runtime::spawn({
            let (caches, key) = (caches.clone(), key.clone());
            async move {
                let reader = BundleSearcherReader {
                    storage: &old,
                    caches: &caches,
                    cold_tail: parking_lot::Mutex::new(None),
                };
                caches.searcher.get(&reader, key).await.map(drop)
            }
        });
        revoked.reading.notified().await;

        // Fail the first load once the second one has started.
        let release = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            revoked.release.notify_one();
        };
        let reader = BundleSearcherReader {
            storage: &current,
            caches: &caches,
            cold_tail: parking_lot::Mutex::new(None),
        };
        let (_, second) = tokio::join!(release, caches.searcher.get(&reader, key.clone()));
        assert!(first.await.unwrap().is_err());
        let second = second?;
        let hit = caches.searcher.get(&reader, key).await?;
        assert!(std::ptr::eq(&*second, &*hit));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_unavailable_full_cache_preserves_pages_and_falls_back() -> Result<()> {
        let data = (0..3 * CACHE_PAGE_SIZE)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        for oversized in [false, true] {
            let capacity = if oversized {
                data.len() - 1
            } else {
                data.len() * 2
            };
            let (file, storage, ranges) = payload_file_handle_with_full_capacity(
                "full-cache-fallback",
                data.clone(),
                capacity,
            )
            .await?;
            let settings = ReadSettings::default();
            file.read_range(&storage, &settings, 0..CACHE_PAGE_SIZE)
                .await?;
            assert_eq!(
                file.read_range(&storage, &settings, 0..data.len())
                    .await?
                    .as_ref(),
                data
            );
            if !oversized {
                assert!(file.cached_full_payload().is_some());
                file.full_payload_cache.evict(&file.full_payload_key());
            }
            assert!(file.cached_full_payload().is_none());
            assert!(file.cached_page(PageCacheKind::Payload, 0)?.is_some());
            assert!(file.cached_page(PageCacheKind::Payload, 1)?.is_none());
            assert_eq!(
                file.read_range(&storage, &settings, 0..CACHE_PAGE_SIZE)
                    .await?
                    .as_ref(),
                &data[..CACHE_PAGE_SIZE]
            );
            let partial = CACHE_PAGE_SIZE + 7..CACHE_PAGE_SIZE + 31;
            assert_eq!(
                file.read_range(&storage, &settings, partial.clone())
                    .await?
                    .as_ref(),
                &data[partial]
            );
            assert_eq!(*ranges.lock().unwrap(), vec![
                0..CACHE_PAGE_SIZE as u64,
                0..data.len() as u64,
                CACHE_PAGE_SIZE as u64..(2 * CACHE_PAGE_SIZE) as u64,
            ]);
        }
        Ok(())
    }

    /// A lookup component the disk pool refuses as too large, with no memory cache, is read by
    /// range: fetched whole, it would be kept nowhere and fetched again by every read.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_lookup_too_large_for_the_disk_pool_is_read_by_range() -> Result<()> {
        // Over a quarter of the 1 MiB index pool.
        let data = (0..512 * 1024).map(|index| index as u8).collect::<Vec<_>>();
        let dir = tempfile::TempDir::new()?;
        let disk = Arc::new(DiskCache::new(
            dir.path(),
            1 << 30,
            [1 << 20, 1 << 20, 1 << 20],
            false,
        )?);
        let (mut file, storage, ranges) =
            payload_file_handle("lookup-oversized", data.clone()).await?;
        let storage = DiskCachedStorage::with_disk(storage.operator().clone(), Some(disk));
        file.path = PathBuf::from("segment.term");
        file.component_name = "term".to_owned();
        file.cache_policy = RangeCachePolicy::LookupWhole;
        file.lookup_cache = no_lookup_cache();

        let range = 7..31;
        assert_eq!(
            file.read_range(&storage, &ReadSettings::default(), range.clone())
                .await?
                .as_ref(),
            &data[range]
        );
        assert_eq!(*ranges.lock().unwrap(), vec![7..31]);
        Ok(())
    }

    /// Pages no tier can keep are not fetched whole: the range alone is read. A short final page
    /// the pool can keep is.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_lookup_pages_too_large_for_the_disk_pool_are_read_by_range() -> Result<()> {
        let data = (0..4 * CACHE_PAGE_SIZE + 1024)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        let dir = tempfile::TempDir::new()?;
        // A page is over a quarter of the 128 KiB index pool.
        let disk = Arc::new(DiskCache::new(
            dir.path(),
            1 << 30,
            [1 << 20, 128 << 10, 1 << 20],
            false,
        )?);
        let (mut file, storage, ranges) =
            payload_file_handle("lookup-pages-oversized", data.clone()).await?;
        let storage = DiskCachedStorage::with_disk(storage.operator().clone(), Some(disk));
        file.path = PathBuf::from("segment.term");
        file.component_name = "term".to_owned();
        file.cache_policy = RangeCachePolicy::Pages(PageCacheKind::Lookup);
        file.lookup_cache = no_lookup_cache();

        let settings = ReadSettings::default();
        let range = 7..39;
        for _ in 0..2 {
            let read = file.read_range(&storage, &settings, range.clone()).await?;
            assert_eq!(read.as_ref(), &data[range.clone()]);
        }
        assert_eq!(*ranges.lock().unwrap(), vec![7..39, 7..39]);

        let last = 4 * CACHE_PAGE_SIZE;
        let range = last + 7..last + 39;
        ranges.lock().unwrap().clear();
        let read = file.read_range(&storage, &settings, range.clone()).await?;
        assert_eq!(read.as_ref(), &data[range]);
        let last = last as u64;
        assert_eq!(*ranges.lock().unwrap(), vec![last..last + 1024]);
        Ok(())
    }

    /// A whole component kept on disk before its pool shrank under the admission limit is
    /// still read from disk.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_lookup_kept_on_disk_is_read_after_the_pool_shrinks() -> Result<()> {
        // Under a quarter of the 4 MiB index pool, over a quarter of 1 MiB.
        let data = (0..512 * 1024).map(|index| index as u8).collect::<Vec<_>>();
        let dir = tempfile::TempDir::new()?;
        let disk = Arc::new(DiskCache::new(
            dir.path(),
            1 << 30,
            [1 << 20, 4 << 20, 1 << 20],
            false,
        )?);
        let (mut file, storage, ranges) = payload_file_handle("lookup-kept", data.clone()).await?;
        let storage = DiskCachedStorage::with_disk(storage.operator().clone(), Some(disk.clone()));
        file.path = PathBuf::from("segment.term");
        file.component_name = "term".to_owned();
        file.cache_policy = RangeCachePolicy::LookupWhole;
        file.lookup_cache = no_lookup_cache();

        let settings = ReadSettings::default();
        let range = 7..31;
        let read = file.read_range(&storage, &settings, range.clone()).await?;
        assert_eq!(read.as_ref(), &data[range.clone()]);
        let whole = 0..data.len() as u64;
        assert_eq!(*ranges.lock().unwrap(), vec![whole.clone()]);
        let key = storage.key("lookup-kept", Some(whole));
        let deadline = Instant::now() + Duration::from_secs(5);
        while !disk.contains(CacheKind::of::<inverted::Lookup>(), &key) {
            assert!(Instant::now() < deadline, "the component was not written");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        disk.set_pool_cap(databend_storages_common_cache::Pool::Index, 1 << 20)?;
        assert!(disk.contains(CacheKind::of::<inverted::Lookup>(), &key));
        ranges.lock().unwrap().clear();
        assert_eq!(
            file.read_range(&storage, &settings, range.clone())
                .await?
                .as_ref(),
            &data[range]
        );
        assert!(ranges.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_lookup_reads_replace_invalid_entry_and_share_fetch() -> Result<()> {
        let data = (0..CACHE_PAGE_SIZE + 23)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        let (mut file, storage, ranges) =
            payload_file_handle("lookup-singleflight", data.clone()).await?;
        file.path = PathBuf::from("segment.term");
        file.component_name = "term".to_owned();
        file.cache_policy = RangeCachePolicy::LookupWhole;
        file.lookup_cache = lookup_cache(data.len() * 2);
        let key = file.whole_lookup_key();
        file.lookup_cache.put(
            &key,
            InvertedIndexLookupBytes::new(Bytes::from_static(b"invalid length")),
        );

        let settings = ReadSettings::default();
        let first_range = 7..31;
        let second_range = CACHE_PAGE_SIZE + 5..CACHE_PAGE_SIZE + 12;
        let (first, second) = tokio::try_join!(
            file.read_range(&storage, &settings, first_range.clone()),
            file.read_range(&storage, &settings, second_range.clone()),
        )?;
        assert_eq!(first.as_ref(), &data[first_range]);
        assert_eq!(second.as_ref(), &data[second_range]);
        assert_eq!(file.lookup_cache.lookup(&key).unwrap().data, data);
        assert_eq!(*ranges.lock().unwrap(), vec![0..data.len() as u64]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_overlapping_reads_share_page_fetches() -> Result<()> {
        let one_mib = 1024 * 1024;
        let one_mib_pages = one_mib / CACHE_PAGE_SIZE;
        let one_mib_settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: one_mib as u64,
            parquet_fast_read_bytes: 0,
        };
        let page_count = one_mib_pages + 8;
        let data = (0..page_count * CACHE_PAGE_SIZE)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        let (file, storage, ranges) =
            payload_file_handle("overlapping-pages", data.clone()).await?;
        let left_end = one_mib_pages * CACHE_PAGE_SIZE;
        let right_start = 8 * CACHE_PAGE_SIZE;
        let right_end = page_count * CACHE_PAGE_SIZE;

        let (left, right) = tokio::try_join!(
            file.read_range(&storage, &one_mib_settings, 0..left_end),
            file.read_range(&storage, &one_mib_settings, right_start..right_end),
        )?;

        assert_eq!(left.as_ref(), &data[..left_end]);
        assert_eq!(right.as_ref(), &data[right_start..right_end]);
        assert_eq!(*ranges.lock().unwrap(), vec![
            0..one_mib as u64,
            one_mib as u64..right_end as u64,
        ]);
        Ok(())
    }

    #[test]
    fn test_range_cache_policy() {
        assert_eq!(range_cache_policy("term", 1), RangeCachePolicy::LookupWhole);
        assert_eq!(
            range_cache_policy("term", MAX_FULL_LOOKUP_CACHE_SIZE as u64 + 1),
            RangeCachePolicy::Pages(PageCacheKind::Lookup)
        );
        assert_eq!(
            range_cache_policy("fieldnorm", 1),
            RangeCachePolicy::LookupWhole
        );
        assert_eq!(range_cache_policy("fast", 1), RangeCachePolicy::LookupWhole);
        assert_eq!(
            range_cache_policy("fast", MAX_FULL_LOOKUP_CACHE_SIZE as u64 + 1),
            RangeCachePolicy::Pages(PageCacheKind::Payload)
        );
        for component in ["idx", "pos", "store", "del"] {
            assert_eq!(
                range_cache_policy(component, 1),
                RangeCachePolicy::Pages(PageCacheKind::Payload)
            );
        }
    }

    #[test]
    fn test_footer_cache_validates_cached_entries() {
        let (object, object_size, footer) = footer_fixture();
        for (name, size, bytes, valid) in [
            (
                "valid",
                object_size,
                persisted_footer(&object, &footer),
                true,
            ),
            (
                "corrupt",
                object_size,
                Bytes::from_static(b"corrupt"),
                false,
            ),
            (
                "stale",
                object_size + 1,
                persisted_footer(&object, &footer),
                false,
            ),
        ] {
            let state = cache_state(name, size);
            state
                .meta_cache
                .put(&state.meta_key, InvertedIndexMeta::new(object_size, bytes));
            if valid {
                let cached = state.load().unwrap();
                assert_eq!(cached.file_ranges, footer.file_ranges);
                assert_eq!(cached.open_slices, footer.open_slices);
                assert_eq!(cached.managed_json, footer.managed_json);
                assert_eq!(cached.meta_json, footer.meta_json);
            } else {
                assert!(state.load().is_none());
            }
            assert_eq!(state.meta_cache.contains(&state.meta_key), valid, "{name}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_initial_tail_prefills_meta_and_small_lookup_files() -> Result<()> {
        let files = [
            ("segment.idx", b"postings".as_slice()),
            ("segment.store", b"store".as_slice()),
            ("segment.fast", b"fast".as_slice()),
            ("segment.fieldnorm", b"norms".as_slice()),
            ("segment.term", b"terms".as_slice()),
        ];
        let object = InvertedIndexBundleFooter::build(
            files,
            BTreeMap::new(),
            BTreeMap::new(),
            b"managed".to_vec(),
            b"meta".to_vec(),
        )?;
        let object_size = object.len() as u64;
        let layer = RecordingLayer::default();
        let ranges = layer.ranges.clone();
        let operator = Operator::new(Memory::default())?.layer(layer).finish();
        operator.write("index", object).await?;
        let state = cache_state("index", object_size);
        for _ in 0..2 {
            let (footer, _) = state
                .load_or_fetch(
                    &DiskCachedStorage::with_disk(operator.clone(), None),
                    "index",
                )
                .await?;
            assert!(state.meta_cache.contains(&state.meta_key));
            for (path, bytes) in files {
                let file_id = footer
                    .file_ranges
                    .files
                    .keys()
                    .position(|p| p == Path::new(path))
                    .unwrap();
                let component = component_name(Path::new(path));
                let entry = state
                    .lookup_cache
                    .lookup(&whole_lookup_cache_key("index", component, file_id));
                if matches!(component, "term" | "fast" | "fieldnorm") {
                    assert_eq!(entry.unwrap().data.as_ref(), bytes);
                } else {
                    assert!(entry.is_none());
                }
            }
        }
        assert_eq!(*ranges.lock().unwrap(), vec![0..object_size]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_load_or_fetch_reads_large_footer_by_exact_range() -> Result<()> {
        let managed_json = vec![b'm'; INVERTED_INDEX_BUNDLE_INITIAL_FOOTER_READ_SIZE + 128];
        let object = InvertedIndexBundleFooter::build(
            [("segment.idx", b"postings".as_slice())],
            BTreeMap::new(),
            BTreeMap::new(),
            managed_json.clone(),
            b"meta".to_vec(),
        )?;
        let object_size = u64::try_from(object.len()).unwrap();
        let initial_tail_start =
            object_size - u64::try_from(INVERTED_INDEX_BUNDLE_INITIAL_FOOTER_READ_SIZE).unwrap();
        let expected = InvertedIndexBundleFooter::open(&object)?;
        assert!(expected.footer_start < initial_tail_start);
        let operator = Operator::new(Memory::default())?.finish();
        operator.write("index", object).await?;
        let state = cache_state("index", object_size);

        let (footer, _) = state
            .load_or_fetch(&DiskCachedStorage::with_disk(operator, None), "index")
            .await?;

        assert_eq!(footer.managed_json.as_ref(), managed_json);
        let metadata = state.meta_cache.lookup(&state.meta_key).unwrap();
        assert_eq!(
            metadata.footer_bytes.len(),
            usize::try_from(object_size - footer.footer_start).unwrap()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_external_files_are_read_from_sibling_objects() -> Result<()> {
        let postings = (0..3 * CACHE_PAGE_SIZE)
            .map(|i| i as u8)
            .collect::<Vec<_>>();
        let object = InvertedIndexBundleFooter::build(
            [("segment.term", b"terms".as_slice())],
            BTreeMap::from([(
                PathBuf::from("segment.idx"),
                databend_storages_common_index::ExternalFile {
                    suffix: ".idx".to_string(),
                    len: postings.len() as u64,
                },
            )]),
            BTreeMap::new(),
            b"managed".to_vec(),
            b"meta".to_vec(),
        )?;
        let layer = RecordingLayer::default();
        let ranges = layer.ranges.clone();
        let operator = Operator::new(Memory::default())?.layer(layer).finish();
        operator.write("index", object.clone()).await?;
        operator.write("index.idx", postings.clone()).await?;
        let footer = InvertedIndexBundleFooter::open(&object)?;
        let storage = DiskCachedStorage::with_disk(operator, None);
        let remote = RemoteBundleDirectory {
            location: Arc::from("index"),
            file_ranges: footer.file_ranges.clone(),
            external_files: footer.external_files.clone(),
            lookup_cache: no_lookup_cache(),
            payload_cache: payload_cache(postings.len() * 2),
            full_payload_cache: full_payload_cache(postings.len() * 2),
        };

        assert!(remote.exists(Path::new("segment.idx"))?);
        assert!(remote.exists(Path::new("segment.term"))?);
        let idx = remote.get_file_handle(Path::new("segment.idx"))?;
        assert_eq!(idx.len(), postings.len());
        let middle = CACHE_PAGE_SIZE + 10..2 * CACHE_PAGE_SIZE - 10;
        assert_eq!(
            with_bundle_search_scope(
                storage.clone(),
                ReadSettings::default(),
                idx.read_bytes_async(middle.clone()),
            )
            .await?
            .as_ref(),
            &postings[middle]
        );
        // The range is read from `index.idx` at its own offsets, not from the bundle object.
        assert_eq!(*ranges.lock().unwrap(), vec![
            CACHE_PAGE_SIZE as u64..(2 * CACHE_PAGE_SIZE) as u64
        ]);
        let term = remote.get_file_handle(Path::new("segment.term"))?;
        let bytes = with_bundle_search_scope(
            storage,
            ReadSettings::default(),
            term.read_bytes_async(0..5),
        )
        .await?;
        assert_eq!(bytes.as_ref(), b"terms");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_large_term_dictionary_prefills_trailing_lookup_pages_from_tail() -> Result<()> {
        let term_len = MAX_FULL_LOOKUP_CACHE_SIZE + 2 * CACHE_PAGE_SIZE + 123;
        let term_bytes = (0..term_len).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let object = InvertedIndexBundleFooter::build(
            [
                ("segment.idx", b"postings".as_slice()),
                ("segment.term", term_bytes.as_slice()),
            ],
            BTreeMap::new(),
            BTreeMap::new(),
            b"managed".to_vec(),
            b"meta".to_vec(),
        )?;
        let object_size = object.len() as u64;
        let tail_start =
            object_size.saturating_sub(INVERTED_INDEX_BUNDLE_INITIAL_FOOTER_READ_SIZE as u64);
        let operator = Operator::new(Memory::default())?.finish();
        operator.write("large-term", object).await?;
        let state = cache_state("large-term", object_size);

        let (footer, cold_tail) = state
            .load_or_fetch(&DiskCachedStorage::with_disk(operator, None), "large-term")
            .await?;
        assert!(cold_tail.is_some());

        let (term_id, (_, term_range)) = footer
            .file_ranges
            .files
            .iter()
            .enumerate()
            .find(|(_, (p, _))| component_name(p) == "term")
            .unwrap();
        let total_pages = term_len.div_ceil(CACHE_PAGE_SIZE);
        let mut cached_pages = 0usize;
        for page_no in 0..total_pages {
            let start = page_no * CACHE_PAGE_SIZE;
            let end = (start + CACHE_PAGE_SIZE).min(term_len);
            let abs_start = term_range.start + start as u64;
            let abs_end = term_range.start + end as u64;
            let key = page_cache_key(
                PageCacheKind::Lookup,
                "large-term",
                "term",
                term_id,
                page_no,
            );
            let entry = state.lookup_cache.lookup(&key);
            if abs_start >= tail_start && abs_end <= footer.footer_start {
                assert_eq!(entry.unwrap().data.as_ref(), &term_bytes[start..end]);
                cached_pages += 1;
            } else {
                assert!(entry.is_none());
            }
        }
        assert!(cached_pages > 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cold_small_bundle_search_uses_single_read_without_polluting_payload_cache()
    -> Result<()> {
        use tantivy::collector::TopDocs;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;

        use crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome;

        let (fixture, _, storage, ranges) = expansion_bundle_fixture().await?;
        let location = fixture.location.to_string();
        let object_size = storage.operator().read(&location).await?.len() as u64;
        assert!(object_size < INVERTED_INDEX_BUNDLE_INITIAL_FOOTER_READ_SIZE as u64);

        let fresh_caches = || InvertedIndexCache {
            meta: cache_state(&location, object_size).meta_cache,
            lookup: lookup_cache(4 * MAX_FULL_LOOKUP_CACHE_SIZE),
            payload: payload_cache(16 * 1024 * 1024),
            full_payload: full_payload_cache(16 * 1024 * 1024),
            searcher: local_cache(
                CacheKind::of::<inverted::Searcher>(),
                LegacyCapacity::Bytes(1 << 24),
            ),
            term_info: term_info_cache(),
        };

        // 1. Non-matching cold query (`alpha AND absent`): 1 read total, 0 payload pages cached.
        let caches = fresh_caches();
        ranges.lock().unwrap().clear();
        let (searcher, term_infos, cold_tail) = load_bundle_searcher_from(
            &caches,
            &storage,
            &location,
            object_size,
            CachePolicy::DEFAULT,
        )
        .await?;
        let index = searcher.searcher().index();
        let schema = index.schema();
        let body = schema.get_field("body")?;
        let parser = QueryParser::new(schema.clone(), vec![body], index.tokenizers().clone());
        let absent_text = "body:alpha AND body:absent";
        let absent_query = parser.parse_query(absent_text)?;
        let absent_warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
            absent_query.as_ref(),
            &parse_query(absent_text).unwrap(),
            &schema,
            &[body],
            None,
        )?;
        let empty = with_bundle_search_scope_and_tail(
            storage.clone(),
            ReadSettings::default(),
            cold_tail,
            async {
                Ok::<_, ErrorCode>(matches!(
                    absent_warmup
                        .warm_searcher(&searcher, &term_infos, absent_query.as_ref(), true)
                        .await?,
                    WarmupOutcome::Empty
                ))
            },
        )
        .await?;
        assert!(empty);
        assert_eq!(*ranges.lock().unwrap(), vec![0..object_size]);
        assert_eq!(caches.payload.stats().items, 0);

        // 2. Matching cold phrase query (`"alpha beta"`): 1 read total (no second GET for `.idx`
        //    or `.pos`), and only the requested `.idx` and `.pos` pages enter `payload_cache`.
        let caches = fresh_caches();
        ranges.lock().unwrap().clear();
        let (searcher, term_infos, cold_tail) = load_bundle_searcher_from(
            &caches,
            &storage,
            &location,
            object_size,
            CachePolicy::DEFAULT,
        )
        .await?;
        let phrase_text = "body:\"alpha beta\"";
        let phrase_query = parser.parse_query(phrase_text)?;
        let phrase_warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
            phrase_query.as_ref(),
            &parse_query(phrase_text).unwrap(),
            &schema,
            &[body],
            None,
        )?;
        let hits = with_bundle_search_scope_and_tail(
            storage.clone(),
            ReadSettings::default(),
            cold_tail,
            async {
                match phrase_warmup
                    .warm_searcher(&searcher, &term_infos, phrase_query.as_ref(), true)
                    .await?
                {
                    WarmupOutcome::Empty => Ok::<_, ErrorCode>(0),
                    WarmupOutcome::Ready(stats) => Ok(searcher
                        .searcher()
                        .search_with_statistics_provider(
                            phrase_query.as_ref(),
                            &TopDocs::with_limit(5000).order_by_score(),
                            &stats,
                        )?
                        .len()),
                }
            },
        )
        .await?;
        assert_eq!(hits, 2000);
        assert_eq!(*ranges.lock().unwrap(), vec![0..object_size]);
        assert_eq!(caches.payload.stats().items, 2);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_multistage_warmup_short_circuits_absent_terms_and_disjoint_phrases() -> Result<()>
    {
        use databend_storages_common_index::collect_index_open_slices;
        use tantivy::Index;
        use tantivy::IndexSettings;
        use tantivy::collector::DocSetCollector;
        use tantivy::collector::TopDocs;
        use tantivy::directory::RamDirectory;
        use tantivy::query::QueryParser;
        use tantivy::query_grammar::parse_query;
        use tantivy::schema::Schema;
        use tantivy::schema::TEXT;

        use crate::io::read::inverted_index::inverted_index_warmup::WarmupOutcome;

        // Build a bundle whose `.idx` (> 192 KiB) and `.pos` (> 384 KiB) span multiple 64 KiB
        // pages, with `alpha` only on even rows, `beta` only on odd rows, and `rareneedlexyz`
        // only on row 7. Use pure alphanumeric tokens because `TEXT` (`SimpleTokenizer`) splits
        // on underscores.
        let mut schema_builder = Schema::builder();
        let body = schema_builder.add_text_field("body", TEXT);
        let schema = schema_builder.build();
        let raw = RamDirectory::default();
        let ram_index = Index::create(raw.clone(), schema.clone(), IndexSettings::default())?;
        let mut writer = ram_index.writer_with_num_threads(1, 50_000_000)?;
        for row in 0..3000u32 {
            let mut text = if row % 2 == 0 {
                String::from("alpha commoneven")
            } else {
                String::from("beta commonodd")
            };
            if row == 7 {
                text.push_str(" rareneedlexyz");
            }
            for tok in 0..20 {
                text.push_str(&format!(" filler{}x{}", (row + tok) % 1500, tok));
            }
            writer.add_document(tantivy::doc!(body => text))?;
        }
        writer.commit()?;
        drop(writer);
        let ref_searcher = ram_index.reader()?.searcher();

        let open_slices = collect_index_open_slices(raw.clone())?;
        let mut paths = ram_index
            .directory()
            .list_managed_files()
            .into_iter()
            .filter(|p| p != Path::new(".managed.json") && p != Path::new("meta.json"))
            .filter(|p| raw.exists(p).unwrap())
            .collect::<Vec<_>>();
        paths.sort_unstable();
        let files = paths
            .into_iter()
            .map(|p| raw.atomic_read(&p).map(|b| (p, b)))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let bundle_data = InvertedIndexBundleFooter::build(
            files,
            BTreeMap::new(),
            open_slices,
            raw.atomic_read(Path::new(".managed.json"))?,
            raw.atomic_read(Path::new("meta.json"))?,
        )?;
        let footer = InvertedIndexBundleFooter::open(&bundle_data)?;
        let find_range = |ext: &str| {
            footer
                .file_ranges
                .files
                .iter()
                .find(|(p, _)| component_name(p) == ext)
                .unwrap()
                .1
                .clone()
        };
        let idx_range = find_range("idx");
        let pos_range = find_range("pos");
        let norm_range = find_range("fieldnorm");
        assert!(
            idx_range.end - idx_range.start > (2 * CACHE_PAGE_SIZE) as u64,
            "idx_len={}",
            idx_range.end - idx_range.start
        );

        let layer = RecordingLayer::default();
        let ranges = layer.ranges.clone();
        let operator = Operator::new(Memory::default())?.layer(layer).finish();
        let location = "multistage-large-bundle";
        operator.write(location, bundle_data).await?;
        let storage = DiskCachedStorage::with_disk(operator, None);

        let run_query = |text: &str, has_score: bool| {
            let text = text.to_string();
            let footer = footer.clone();
            let storage = storage.clone();
            let ranges = ranges.clone();
            let schema = schema.clone();
            async move {
                let remote = RemoteBundleDirectory {
                    location: Arc::from(location),
                    file_ranges: footer.file_ranges.clone(),
                    external_files: footer.external_files.clone(),
                    lookup_cache: no_lookup_cache(),
                    payload_cache: payload_cache(16 * 1024 * 1024),
                    full_payload_cache: full_payload_cache(16 * 1024 * 1024),
                };
                let page_cache = remote.payload_cache.clone();
                let full_cache = remote.full_payload_cache.clone();
                let pin =
                    SearchPinDirectory::shared(Arc::new(remote), InvertedIndexSearcher::retains);
                let searcher = InvertedIndexSearcher::open(FooterDirectory::new(pin, footer))?;
                let mut parser = QueryParser::new(
                    schema.clone(),
                    vec![body],
                    searcher.searcher().index().tokenizers().clone(),
                );
                parser.allow_regexes();
                let query = parser.parse_query(&text)?;
                let ast = parse_query(&text).unwrap();
                let warmup = crate::io::read::InvertedIndexWarmupInfo::try_create(
                    query.as_ref(),
                    &ast,
                    &schema,
                    &[body],
                    None,
                )?;
                let term_infos = term_info_cache();
                ranges.lock().unwrap().clear();
                let outcome = with_bundle_search_scope(storage, ReadSettings::default(), async {
                    match warmup
                        .warm_searcher(&searcher, &term_infos, query.as_ref(), has_score)
                        .await?
                    {
                        WarmupOutcome::Empty => Ok::<_, ErrorCode>(Vec::new()),
                        WarmupOutcome::Ready(stats) => {
                            if has_score {
                                Ok(searcher
                                    .searcher()
                                    .search_with_statistics_provider(
                                        query.as_ref(),
                                        &TopDocs::with_limit(7000).order_by_score(),
                                        &stats,
                                    )?
                                    .into_iter()
                                    .map(|(s, d)| (d.doc_id, Some(s)))
                                    .collect())
                            } else {
                                let mut docs: Vec<_> = searcher
                                    .searcher()
                                    .search(query.as_ref(), &DocSetCollector)?
                                    .into_iter()
                                    .map(|d| (d.doc_id, None))
                                    .collect();
                                docs.sort_unstable_by_key(|(id, _)| *id);
                                Ok(docs)
                            }
                        }
                    }
                })
                .await?;
                let recorded = ranges.lock().unwrap().clone();
                Ok::<_, ErrorCode>((outcome, recorded, page_cache, full_cache))
            }
        };

        let overlaps = |reads: &[Range<u64>], target: &Range<u64>| {
            reads
                .iter()
                .any(|r| r.start < target.end && r.end > target.start)
        };

        // Stage 1 dictionary short-circuit: 0 `.idx`, 0 `.pos`, and 0 `.fieldnorm` reads.
        for empty_q in [
            "body:alpha AND body:absent",
            "body:\"alpha absent\"",
            "body:\"absent alpha\"*",
            "body:absent AND body:/alp.*/",
            "body:absent^2",
        ] {
            let (rows, reads, _, _) = run_query(empty_q, true).await?;
            assert!(rows.is_empty(), "{empty_q}");
            assert!(!overlaps(&reads, &idx_range), "{empty_q}: {reads:?}");
            assert!(!overlaps(&reads, &pos_range), "{empty_q}: {reads:?}");
            assert!(!overlaps(&reads, &norm_range), "{empty_q}: {reads:?}");
        }

        // Stage 2 disjoint phrase short-circuit (`"alpha beta"` — both exist in 1,500 rows each,
        // 0 rows contain both): warms `.idx`, skips `.pos` and `.fieldnorm` completely!
        let (rows, reads, _, _) = run_query("body:\"alpha beta\"", true).await?;
        assert!(rows.is_empty());
        assert!(overlaps(&reads, &idx_range));
        assert!(
            !overlaps(&reads, &pos_range),
            "disjoint phrase read .pos: {reads:?}"
        );
        assert!(
            !overlaps(&reads, &norm_range),
            "disjoint phrase read .fieldnorm: {reads:?}"
        );

        // Selective exact term (`body:rareneedlexyz`): warms paged `.idx` slice, NOT full `.idx`.
        let (rows, reads, page_cache, full_cache) = run_query("body:rareneedlexyz", true).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, 7);
        assert_eq!(full_cache.stats().items, 0);
        assert!(page_cache.stats().items >= 1);
        let idx_bytes_read: u64 = reads
            .iter()
            .filter(|r| r.start < idx_range.end && r.end > idx_range.start)
            .map(|r| r.end - r.start)
            .sum();
        assert!(
            idx_bytes_read < (idx_range.end - idx_range.start),
            "expected partial .idx read, got {idx_bytes_read} vs {}",
            idx_range.end - idx_range.start
        );

        // Differential parity against native in-RAM Tantivy across boolean, negation, boost,
        // slop phrases, term sets, and regex queries.
        let mut ref_parser =
            QueryParser::new(schema.clone(), vec![body], ram_index.tokenizers().clone());
        ref_parser.allow_regexes();
        for q in [
            "body:alpha",
            "body:\"alpha commoneven\"",
            "body:\"commoneven alpha\"~2",
            "body:\"alpha beta\" OR body:rareneedlexyz",
            "* -body:alpha",
            "(* -body:absent)^2",
            "body:alpha^2 OR body:rareneedlexyz",
            "body: IN [rareneedlexyz absent]",
            "body:/rareneedle.*/",
        ] {
            let parsed = ref_parser.parse_query(q)?;
            for has_score in [false, true] {
                let (actual, _, _, _) = run_query(q, has_score).await?;
                let expected: Vec<(u32, Option<f32>)> = if has_score {
                    ref_searcher
                        .search(parsed.as_ref(), &TopDocs::with_limit(7000).order_by_score())?
                        .into_iter()
                        .map(|(s, d)| (d.doc_id, Some(s)))
                        .collect()
                } else {
                    let mut docs: Vec<_> = ref_searcher
                        .search(parsed.as_ref(), &DocSetCollector)?
                        .into_iter()
                        .map(|d| (d.doc_id, None))
                        .collect();
                    docs.sort_unstable_by_key(|(id, _)| *id);
                    docs
                };
                assert_eq!(
                    actual, expected,
                    "parity mismatch on query={q}, score={has_score}"
                );
            }
        }
        Ok(())
    }
}
