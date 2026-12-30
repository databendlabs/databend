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

//! One disk pool: an LRU index in memory over the files of one directory, the legacy disk
//! cache's design. The disk holds nothing but the entry files; a restart rebuilds the index by
//! scanning the directory.
//!
//! The pool lock guards the index and the byte counts only. File IO happens outside it: a writer
//! reserves room under the lock (taking victims out of the index), deletes the victims' files and
//! writes its own under a temporary name without the lock, then publishes the entry under the
//! lock again, renaming the file into place only if the entry is accepted. A file under its
//! final name is so always an entry the pool accepted, also for the restart scan after a crash.
//!
//! A file is never deleted while a new one may be written under its name, and never written
//! while it may be deleted: otherwise the delete could remove the new file and leave an indexed
//! entry without one. So an entry taken out of the index stays marked as being deleted until
//! `delete` has tried to remove its file, a key reserved for writing stays marked until it is
//! published or released, and a key marked either way cannot be reserved; the restart scan
//! leaves the files of marked keys alone, and marks a file it rejects before deleting it. A
//! file whose delete failed stays marked, its key not written until a restart: an unindexed
//! file would otherwise be indexed by a `fuzzy` restart scan, or left behind by a write.
//!
//! The pool also keeps the entries of each object, by object id, so `remove_object` can drop
//! all of them when the object is rewritten in place or deleted.
//! A `fuzzy` restart scans the directory in the background while queries run; an object
//! removed before the scan reached its files is remembered until the scan ends, which then
//! deletes those files instead of indexing what the removal dropped.
//!
//! `publish` checks the capacity again: it may have shrunk while the entry was written. A kind
//! turned off is refused by `reserve`, `publish` and the restart scan alike, so no entry of it
//! comes back from a write queued or a file scanned before.

use std::collections::HashMap;
use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::LimitMemGuard;
use databend_common_cache::Cache;
use databend_common_cache::LruCache;
use log::info;
use log::warn;
use parking_lot::Mutex;
use rayon::prelude::*;

use crate::CacheKind;
use crate::CacheValue;
use crate::Pool;
use crate::disk::disk_file::TMP_SUFFIX;
use crate::disk::disk_file::is_own_tmp;
use crate::disk::key::object_of;

/// Entries larger than this share of the pool are not cached, as in the memory pools.
const OVERSIZED_DIVISOR: u64 = 4;

/// Bytes of one entry file, the unit the index accounts in.
struct FileSize(u64);

impl From<FileSize> for CacheValue<FileSize> {
    fn from(value: FileSize) -> Self {
        let bytes = value.0 as usize;
        CacheValue::new(value, bytes)
    }
}

/// The outcome of `DiskPool::reserve`. When `reserved`, the room is held until `publish` or
/// `release`. Either way, `victims` were taken out of the index and must be passed to
/// `DiskPool::delete`.
#[derive(Debug)]
#[must_use]
pub struct Reservation {
    pub reserved: bool,
    pub victims: Vec<String>,
}

/// The outcome of `DiskPool::publish`. `victims`, possibly the entry itself, were taken out of
/// the index and must be passed to `DiskPool::delete`.
#[derive(Debug)]
#[must_use]
pub struct Published {
    pub indexed: bool,
    pub victims: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskPoolStats {
    pub items: u64,
    pub bytes: u64,
    /// Bytes reserved by writes not yet published.
    pub writing: u64,
    pub cap: u64,
    pub hit: u64,
    pub miss: u64,
    /// Entries, and their bytes, evicted since the pool started, by `Eviction` reason.
    pub evicted: [u64; 2],
    pub evicted_bytes: [u64; 2],
}

/// What happened to the entries of one kind in a pool since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskKindEvents {
    /// Entries written and indexed, and their bytes.
    pub written: u64,
    pub written_bytes: u64,
    /// Entries evicted, and their bytes, by `Eviction` reason.
    pub evicted: [u64; 2],
    pub evicted_bytes: [u64; 2],
    /// Entries dropped because their object was rewritten in place or deleted
    /// (`DiskCache::evict_object`).
    pub invalidated: u64,
    pub invalidated_bytes: u64,
}

/// Why least recently used entries leave a pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Eviction {
    /// For room within the pool's capacity: a write, or a lowered capacity.
    Capacity,
    /// The file system is over the watermark (`cache.disk.watermark_ratio`).
    DiskPressure,
}

impl Eviction {
    pub const ALL: [Eviction; 2] = [Eviction::Capacity, Eviction::DiskPressure];

    pub fn name(self) -> &'static str {
        match self {
            Eviction::Capacity => "capacity",
            Eviction::DiskPressure => "disk_pressure",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

struct State {
    /// Keyed by the entry's path relative to the pool root, `<kind>/<prefix>/<hash>`. Its own
    /// capacity is unbounded: the pool enforces `cap`, so the LRU never drops an entry whose
    /// file would then stay on disk.
    index: LruCache<String, CacheValue<FileSize>>,
    cap: u64,
    /// Bytes reserved by writers and not yet published.
    writing: u64,
    /// Items and bytes per kind, by kind index, kept with the index.
    kinds: Vec<(u64, u64)>,
    /// Entries taken out whose files `delete` has not tried to remove yet.
    deleting: HashSet<String>,
    /// Keys reserved by writers and not yet published or released.
    in_flight: HashSet<String>,
    /// The entries of each object, by object id.
    objects: HashMap<String, HashSet<String>>,
    /// Kinds turned off, by kind index.
    kinds_off: Vec<bool>,
    /// By kind index.
    events: Vec<DiskKindEvents>,
    /// While the restart scan is pending or running, the objects removed meanwhile: their
    /// files of the previous run, not indexed yet, are deleted by the scan rather than indexed.
    /// `None` otherwise.
    removed_before_scan: Option<HashSet<String>>,
    /// Keys deleted during reload. A worker may still hold metadata read before deletion.
    deleted_during_scan: Option<HashSet<String>>,
}

impl State {
    fn kind_off(&self, rel: &str) -> bool {
        kind_of(rel).is_some_and(|kind| self.kinds_off[kind.index()])
    }

    /// Whether `rel` is of an object removed since the restart scan was announced: its file,
    /// of the previous run, holds what the removal dropped.
    fn removed_before_scan(&self, rel: &str) -> bool {
        self.removed_before_scan
            .as_ref()
            .zip(object_of(rel))
            .is_some_and(|(removed, object)| removed.contains(object))
    }

    /// Whether `reserve` takes `rel` of `bytes`: see `DiskPool::reserve`. Room held by writes
    /// in flight cannot be evicted, so an entry they alone leave no room for is refused.
    fn reservable(&self, rel: &str, bytes: u64) -> bool {
        self.cap > 0
            && bytes <= self.cap / OVERSIZED_DIVISOR
            && self.writing + bytes <= self.cap
            && !self.kind_off(rel)
            && !self.index.contains(rel)
            && !self.deleting.contains(rel)
            && !self.in_flight.contains(rel)
    }

    /// Takes every entry of `object` out of the index.
    fn take_object(&mut self, object: &str) -> Vec<String> {
        if let Some(removed) = &mut self.removed_before_scan {
            removed.insert(object.to_string());
        }
        // Detached first: taking each entry out then finds no set to update.
        let rels = self.objects.remove(object).unwrap_or_default();
        rels.into_iter()
            .filter(|rel| {
                let Some(size) = self.pop(rel) else {
                    return false;
                };
                if let Some(events) = self.events_of(rel) {
                    events.invalidated += 1;
                    events.invalidated_bytes += size;
                }
                true
            })
            .collect()
    }

    fn events_of(&mut self, rel: &str) -> Option<&mut DiskKindEvents> {
        kind_of(rel).map(|kind| &mut self.events[kind.index()])
    }

    fn used(&self) -> u64 {
        self.index.bytes_size() + self.writing
    }

    fn insert(&mut self, rel: String, size: u64) {
        let kind = kind_of(&rel);
        match self.index.insert(rel.clone(), FileSize(size).into()) {
            Some(old) => self.account(kind, old.get_inner().0, false),
            None => {
                if let Some(object) = object_of(&rel) {
                    self.objects
                        .entry(object.to_string())
                        .or_default()
                        .insert(rel);
                }
            }
        }
        self.account(kind, size, true);
    }

    /// Takes the least recently used entry out, marking it as being deleted.
    fn pop_lru(&mut self, reason: Eviction) -> Option<(String, u64)> {
        let (rel, size) = self.index.pop_by_policy()?;
        let size = size.get_inner().0;
        self.taken(&rel, size);
        if let Some(events) = self.events_of(&rel) {
            events.evicted[reason.index()] += 1;
            events.evicted_bytes[reason.index()] += size;
        }
        Some((rel, size))
    }

    /// Takes `rel` out, marking it as being deleted.
    fn pop(&mut self, rel: &str) -> Option<u64> {
        let size = self.index.pop(rel)?.get_inner().0;
        self.taken(rel, size);
        Some(size)
    }

    fn mark_deleting(&mut self, rel: &str) {
        self.deleting.insert(rel.to_string());
    }

    fn invalidate_scan_entry(&mut self, rel: &str) {
        if let Some(deleted) = &mut self.deleted_during_scan {
            deleted.insert(rel.to_owned());
        }
    }

    fn finish_delete(&mut self, rel: &str) {
        // Keep stale scan metadata out without blocking a new writer.
        self.invalidate_scan_entry(rel);
        self.deleting.remove(rel);
    }

    /// Accounts an entry taken out of the index.
    fn taken(&mut self, rel: &str, size: u64) {
        self.account(kind_of(rel), size, false);
        self.mark_deleting(rel);
        if let Some(object) = object_of(rel) {
            if let Some(rels) = self.objects.get_mut(object) {
                rels.remove(rel);
                if rels.is_empty() {
                    self.objects.remove(object);
                }
            }
        }
    }

    fn account(&mut self, kind: Option<CacheKind>, size: u64, add: bool) {
        let Some(kind) = kind else { return };
        let (items, bytes) = &mut self.kinds[kind.index()];
        if add {
            *items += 1;
            *bytes += size;
        } else {
            *items = items.saturating_sub(1);
            *bytes = bytes.saturating_sub(size);
        }
    }
}

/// The kind of an entry, from the first component of its index key.
fn kind_of(rel: &str) -> Option<CacheKind> {
    rel.split('/').next().and_then(CacheKind::from_name)
}

/// The index of one pool. Its methods that change the index, and the deletions they hand off,
/// are not held to the caller's memory limit: an allocation failing between two updates would
/// leave files unindexed and never deleted, or keys marked forever.
pub struct DiskPool {
    pool: Pool,
    root: PathBuf,
    state: Mutex<State>,
    hit: AtomicU64,
    miss: AtomicU64,
}

impl DiskPool {
    /// A pool of `cap` bytes over `root`. The index starts empty; `reload` fills it from the
    /// files under `root`.
    pub fn new(pool: Pool, root: PathBuf, cap: u64) -> Self {
        DiskPool {
            pool,
            root,
            state: Mutex::new(State {
                index: LruCache::with_bytes_capacity(usize::MAX),
                cap,
                writing: 0,
                kinds: CacheKind::all().map(|_| (0, 0)).collect(),
                deleting: HashSet::new(),
                in_flight: HashSet::new(),
                objects: HashMap::new(),
                kinds_off: CacheKind::all().map(|_| false).collect(),
                events: CacheKind::all()
                    .map(|_| DiskKindEvents::default())
                    .collect(),
                removed_before_scan: None,
                deleted_during_scan: None,
            }),
            hit: AtomicU64::new(0),
            miss: AtomicU64::new(0),
        }
    }

    pub fn pool(&self) -> Pool {
        self.pool
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The entry's file and size, marking it most recently used.
    pub fn lookup(&self, rel: &str) -> Option<(PathBuf, u64)> {
        let size = self.state.lock().index.get(rel).map(|v| v.get_inner().0)?;
        Some((self.root.join(rel), size))
    }

    /// Counts a lookup for the pool's row in `system.caches`.
    pub fn record(&self, hit: bool) {
        let counter = if hit { &self.hit } else { &self.miss };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn contains(&self, rel: &str) -> bool {
        self.state.lock().index.contains(rel)
    }

    /// Whether an entry of `len` bytes, its file `len` plus the checksum, can be kept: the pool
    /// and the kind are on, and it is no larger than a quarter of the pool.
    pub fn admits(&self, rel: &str, len: u64) -> bool {
        let state = self.state.lock();
        state.cap > 0
            && !state.kind_off(rel)
            && len.saturating_add(4) <= state.cap / OVERSIZED_DIVISOR
    }

    /// Whether `reserve` would take `rel`, its file `bytes`, as things stand, by evicting
    /// entries if need be: the same conditions, under one lock. The writer checks it before
    /// evicting anything for the entry under disk pressure, so an entry `reserve` refuses
    /// anyway evicts nothing.
    pub fn would_reserve(&self, rel: &str, bytes: u64) -> bool {
        self.state.lock().reservable(rel, bytes)
    }

    /// Reserves `bytes` for `rel`, taking least recently used entries out of the index until
    /// they fit. Rejects an entry larger than a quarter of the pool, any entry when the pool is
    /// off, one that outstanding writes alone leave no room for, and `rel` while it is indexed
    /// (found by the restart scan since it was queued), its previous file is being deleted, or
    /// another write of it runs.
    pub fn reserve(&self, rel: &str, bytes: u64) -> Reservation {
        let _unlimited = LimitMemGuard::enter_unlimited();
        // Allocated before anything changes: an allocation that unwinds leaves no reservation.
        let key = rel.to_string();
        let mut state = self.state.lock();
        let mut victims = Vec::new();
        if !state.reservable(rel, bytes) {
            return Reservation {
                reserved: false,
                victims,
            };
        }
        while state.used() + bytes > state.cap {
            match state.pop_lru(Eviction::Capacity) {
                Some((rel, _)) => victims.push(rel),
                // Only bytes being written are left; they are published or released soon.
                None => {
                    return Reservation {
                        reserved: false,
                        victims,
                    };
                }
            }
        }
        state.in_flight.insert(key);
        state.writing += bytes;
        Reservation {
            reserved: true,
            victims,
        }
    }

    /// Publishes the entry written under a reservation, and gives the reservation back. A key
    /// reserved is neither indexed nor scanned meanwhile, so the entry is new to the index. The
    /// entry is rejected when its kind is off or it no longer fits the capacity; entries are
    /// evicted when the capacity shrank below what is held. `commit` makes the entry's file
    /// visible under its name, and runs only for an accepted entry, under the lock: a removal
    /// of the object waits for it, then finds the entry indexed. Its error is returned, the
    /// entry not indexed.
    ///
    /// A reservation given back without an entry, here or by `release`, leaves no file under
    /// the key: the restart scan skips a reserved key, so a file of the previous run under it
    /// would otherwise stay, unindexed.
    pub fn publish(
        &self,
        rel: String,
        reserved: u64,
        written: u64,
        commit: impl FnOnce() -> std::io::Result<()>,
    ) -> std::io::Result<Published> {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let mut state = self.state.lock();
        state.writing -= reserved;
        state.in_flight.remove(&rel);
        if state.cap == 0 || written > state.cap / OVERSIZED_DIVISOR || state.kind_off(&rel) {
            state.invalidate_scan_entry(&rel);
            let _ = fs::remove_file(self.root.join(&rel));
            return Ok(Published {
                indexed: false,
                victims: Vec::new(),
            });
        }
        if let Err(e) = commit() {
            state.invalidate_scan_entry(&rel);
            let _ = fs::remove_file(self.root.join(&rel));
            return Err(e);
        }
        state.insert(rel.clone(), written);
        if let Some(events) = state.events_of(&rel) {
            events.written += 1;
            events.written_bytes += written;
        }
        let mut victims = Vec::new();
        while state.used() > state.cap {
            match state.pop_lru(Eviction::Capacity) {
                Some((victim, _)) => victims.push(victim),
                None => break,
            }
        }
        Ok(Published {
            indexed: !victims.contains(&rel),
            victims,
        })
    }

    /// Gives back the reservation of `rel`, whose write failed or was abandoned.
    pub fn release(&self, rel: &str, reserved: u64) {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let mut state = self.state.lock();
        state.writing -= reserved;
        state.in_flight.remove(rel);
        state.invalidate_scan_entry(rel);
        let _ = fs::remove_file(self.root.join(rel));
    }

    /// Takes every entry of the object `object` (see `DiskKey::object_id`) out of the index, in
    /// any kind; returns them, for `delete`.
    pub fn remove_object(&self, object: &str) -> Vec<String> {
        let _unlimited = LimitMemGuard::enter_unlimited();
        self.state.lock().take_object(object)
    }

    /// Announces a restart scan, before queries run: an object removed from now on until the
    /// scan ends keeps its previous run's files out of the index (see `reload`).
    pub fn expect_reload(&self) {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let mut state = self.state.lock();
        if state.removed_before_scan.is_none() {
            state.removed_before_scan = Some(HashSet::new());
        }
    }

    /// Takes the entry out of the index and deletes its file. Returns whether it was indexed.
    pub fn remove(&self, rel: &str) -> bool {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let removed = self.state.lock().pop(rel).is_some();
        if removed {
            self.delete(&[rel.to_string()]);
        }
        removed
    }

    /// Deletes the files of entries taken out of the index, then lets their keys be written
    /// again. A file that could not be deleted stays marked as being deleted, its key not
    /// written again before a restart (see the module docs).
    pub fn delete(&self, victims: &[String]) {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let failed = match remove_files(&self.root, victims) {
            Ok(()) => HashSet::new(),
            Err((e, failed)) => {
                warn!(
                    "[DiskCache] failed to remove a file of pool {}: {e}",
                    self.pool.name()
                );
                failed
            }
        };
        let mut state = self.state.lock();
        for rel in victims {
            if !failed.contains(rel) {
                state.finish_delete(rel);
            }
        }
    }

    /// Changes the capacity; returns the entries taken out to fit it, for `delete`.
    pub fn set_cap(&self, cap: u64) -> Vec<String> {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let mut state = self.state.lock();
        state.cap = cap;
        let mut victims = Vec::new();
        while state.used() > cap {
            match state.pop_lru(Eviction::Capacity) {
                Some((rel, _)) => victims.push(rel),
                None => break,
            }
        }
        victims
    }

    /// Takes at least `bytes` of the least recently used entries out, or all of them; returns
    /// them, for `delete`.
    pub fn evict_bytes(&self, bytes: u64) -> Vec<String> {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let mut state = self.state.lock();
        let mut freed = 0;
        let mut victims = Vec::new();
        while freed < bytes {
            let Some((rel, size)) = state.pop_lru(Eviction::DiskPressure) else {
                break;
            };
            freed += size;
            victims.push(rel);
        }
        victims
    }

    pub fn cap(&self) -> u64 {
        self.state.lock().cap
    }

    pub fn stats(&self) -> DiskPoolStats {
        let state = self.state.lock();
        DiskPoolStats {
            items: state.index.len() as u64,
            bytes: state.index.bytes_size(),
            writing: state.writing,
            cap: state.cap,
            hit: self.hit.load(Ordering::Relaxed),
            miss: self.miss.load(Ordering::Relaxed),
            evicted: [0, 1].map(|i| state.events.iter().map(|e| e.evicted[i]).sum()),
            evicted_bytes: [0, 1].map(|i| state.events.iter().map(|e| e.evicted_bytes[i]).sum()),
        }
    }

    /// Turns `kind` on or off. Turning it off takes its entries out, returned for `delete`,
    /// and refuses its writes and files from then on.
    pub fn set_kind_enabled(&self, kind: CacheKind, enabled: bool) -> Vec<String> {
        let _unlimited = LimitMemGuard::enter_unlimited();
        self.state.lock().kinds_off[kind.index()] = !enabled;
        if enabled {
            Vec::new()
        } else {
            self.remove_kind(kind)
        }
    }

    /// Takes every entry of `kind` out; returns them, for `delete`.
    pub fn remove_kind(&self, kind: CacheKind) -> Vec<String> {
        let _unlimited = LimitMemGuard::enter_unlimited();
        let prefix = format!("{}/", kind.name());
        let mut state = self.state.lock();
        let rels: Vec<String> = state
            .index
            .iter()
            .filter(|(rel, _)| rel.starts_with(&prefix))
            .map(|(rel, _)| rel.clone())
            .collect();
        rels.into_iter()
            .filter(|rel| state.pop(rel).is_some())
            .collect()
    }

    /// Items and bytes of `kind` in the pool.
    pub fn kind_usage(&self, kind: CacheKind) -> (u64, u64) {
        self.state.lock().kinds[kind.index()]
    }

    /// See `DiskKindEvents`.
    pub fn kind_events(&self, kind: CacheKind) -> DiskKindEvents {
        self.state.lock().events[kind.index()]
    }

    /// Rebuilds the index from the files under the root, in scan order, and deletes what does
    /// not belong: files of unknown kinds or kinds turned off, files left half written, and
    /// files beyond the capacity. Returns the entries loaded and the files deleted. Runs
    /// concurrently with reads and writes: a key indexed meanwhile, being deleted or being
    /// written is skipped.
    /// The scan is not held to the memory limit, on its thread or the workers': an allocation
    /// failing between two updates of the index would leave an entry its object does not list.
    pub fn reload(&self) -> (u64, u64) {
        self.reload_with_metadata(|path| fs::metadata(path))
    }

    fn reload_with_metadata(
        &self,
        metadata: impl Fn(&Path) -> std::io::Result<fs::Metadata> + Sync,
    ) -> (u64, u64) {
        let _unlimited = LimitMemGuard::enter_unlimited();
        self.expect_reload();
        let loaded = AtomicU64::new(0);
        let deleted = AtomicU64::new(0);
        let complete = AtomicBool::new(true);
        let entries = scan_files(&self.root, &complete);
        // Only metadata read below can go stale, not the list of paths itself.
        self.state.lock().deleted_during_scan = Some(HashSet::new());
        entries.par_iter().for_each(|path| {
            let _unlimited = LimitMemGuard::enter_unlimited();
            let Some(rel) = rel_key(&self.root, path) else {
                remove(path, &deleted);
                return;
            };
            if rel.ends_with(TMP_SUFFIX) {
                // Left by a crashed process; a write of this one is still in progress.
                if !is_own_tmp(&rel) {
                    remove(path, &deleted);
                }
                return;
            }
            // Files of unknown kinds, or not named `<object>.<unit>`.
            if kind_of(&rel).is_none() || object_of(&rel).is_none() {
                remove(path, &deleted);
                return;
            }
            let size = match metadata(path) {
                Ok(meta) => meta.len(),
                // Deleted meanwhile, by an eviction.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
                Err(e) => {
                    warn!("[DiskCache] failed to scan {path:?}: {e}");
                    complete.store(false, Ordering::Relaxed);
                    return;
                }
            };
            self.reload_entry(path, rel, size, &loaded, &deleted);
        });
        // Free the potentially large sets outside the pool lock.
        let _finished_scan = {
            let mut state = self.state.lock();
            (
                state.removed_before_scan.take(),
                state.deleted_during_scan.take(),
            )
        };
        if !complete.into_inner() {
            warn!(
                "[DiskCache] pool {}: the restart scan is incomplete; files it could not see stay \
                 unindexed",
                self.pool.name()
            );
        }
        let (loaded, deleted) = (loaded.into_inner(), deleted.into_inner());
        info!(
            "[DiskCache] pool {}: reloaded {loaded} entries, deleted {deleted} files",
            self.pool.name()
        );
        (loaded, deleted)
    }

    fn reload_entry(
        &self,
        path: &Path,
        rel: String,
        size: u64,
        loaded: &AtomicU64,
        deleted: &AtomicU64,
    ) {
        let admitted = {
            let mut state = self.state.lock();
            if state.in_flight.contains(&rel)
                || state.index.contains(&rel)
                || state.deleting.contains(&rel)
                || state
                    .deleted_during_scan
                    .as_ref()
                    .is_some_and(|keys| keys.contains(&rel))
            {
                // A writer or eviction owns this key, or has already deleted the file
                // since metadata was read. Do not index or delete it again.
                true
            } else if state.used() + size <= state.cap
                && size <= state.cap / OVERSIZED_DIVISOR
                && !state.kind_off(&rel)
                && !state.removed_before_scan(&rel)
            {
                state.insert(rel.clone(), size);
                loaded.fetch_add(1, Ordering::Relaxed);
                true
            } else {
                // Marked until deleted, so no write of the key starts meanwhile.
                state.mark_deleting(&rel);
                false
            }
        };
        if !admitted {
            remove(path, deleted);
            self.state.lock().finish_delete(&rel);
        }
    }
}

/// Deletes the files of `rels` under `root`, all of them; a file already gone is deleted.
/// Fails with the first error and the files not deleted.
fn remove_files(root: &Path, rels: &[String]) -> Result<(), (std::io::Error, HashSet<String>)> {
    let mut first = None;
    let mut failed = HashSet::new();
    for rel in rels {
        let path = root.join(rel);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                first
                    .get_or_insert_with(|| std::io::Error::new(e.kind(), format!("{path:?}: {e}")));
                failed.insert(rel.clone());
            }
        }
    }
    match first {
        None => Ok(()),
        Some(e) => Err((e, failed)),
    }
}

/// Every file under `root`, recursively, scanning directories in parallel. `complete` is
/// cleared when a directory or entry could not be read.
pub(crate) fn scan_files(root: &Path, complete: &AtomicBool) -> Vec<PathBuf> {
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) => {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!("[DiskCache] failed to scan {root:?}: {e}");
                complete.store(false, Ordering::Relaxed);
            }
            return Vec::new();
        }
    };
    entries
        .filter_map(|e| match e {
            Ok(entry) => Some(entry),
            Err(e) => {
                warn!("[DiskCache] failed to scan {root:?}: {e}");
                complete.store(false, Ordering::Relaxed);
                None
            }
        })
        .collect::<Vec<_>>()
        .into_par_iter()
        .flat_map(|entry| {
            let path = entry.path();
            match entry.file_type() {
                Ok(t) if t.is_dir() => scan_files(&path, complete),
                Ok(_) => vec![path],
                Err(e) => {
                    warn!("[DiskCache] failed to scan {path:?}: {e}");
                    complete.store(false, Ordering::Relaxed);
                    Vec::new()
                }
            }
        })
        .collect()
}

fn rel_key(root: &Path, path: &Path) -> Option<String> {
    path.strip_prefix(root)
        .ok()
        .and_then(|rel| rel.to_str())
        .map(|rel| rel.replace(std::path::MAIN_SEPARATOR, "/"))
}

fn remove(path: &Path, deleted: &AtomicU64) {
    match fs::remove_file(path) {
        Ok(()) => {
            deleted.fetch_add(1, Ordering::Relaxed);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => warn!("[DiskCache] failed to remove {path:?}: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::DiskPool;
    use crate::CacheKind;
    use crate::DiskKey;
    use crate::Pool;
    use crate::kinds::column;

    fn check_stale_metadata(invalidate: impl Fn(&DiskPool, &str, &std::path::Path) + Sync) {
        let dir = tempfile::tempdir().unwrap();
        let pool = DiskPool::new(Pool::Data, dir.path().to_owned(), 1000);
        let rel = DiskKey::whole("block.parquet").rel_path(CacheKind::of::<column::Data>());
        let path = dir.path().join(&rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, [0; 100]).unwrap();

        let counts = pool.reload_with_metadata(|path| {
            let meta = fs::metadata(path)?;
            invalidate(&pool, &rel, path);
            assert!(!path.exists());
            // Check before release, which would itself invalidate the scan entry.
            assert!(
                pool.state
                    .lock()
                    .deleted_during_scan
                    .as_ref()
                    .unwrap()
                    .contains(&rel)
            );
            assert!(pool.reserve(&rel, 100).reserved);
            pool.release(&rel, 100);
            Ok(meta)
        });
        assert_eq!(counts, (0, 0));
        assert!(!pool.contains(&rel));
        assert_eq!(pool.stats().bytes, 0);

        fs::write(&path, [0; 100]).unwrap();
        assert_eq!(pool.reload(), (1, 0));
    }

    #[test]
    fn test_reload_does_not_restore_an_evicted_key() {
        check_stale_metadata(|pool, rel, _| {
            assert!(pool.reserve(rel, 100).reserved);
            let published = pool.publish(rel.to_owned(), 100, 100, || Ok(())).unwrap();
            assert!(published.indexed && published.victims.is_empty());
            pool.delete(&pool.evict_bytes(100));
        });
    }

    #[test]
    fn test_reload_skips_duplicate_after_rejection() {
        check_stale_metadata(|pool, rel, path| {
            // A second worker sees the same path, but the pool is full for it.
            assert!(pool.set_cap(0).is_empty());
            pool.reload_entry(
                path,
                rel.to_owned(),
                100,
                &Default::default(),
                &Default::default(),
            );
            assert!(pool.set_cap(1000).is_empty());
        });
    }

    #[test]
    fn test_reload_skips_abandoned_writes() {
        check_stale_metadata(|pool, rel, _| {
            assert!(pool.reserve(rel, 100).reserved);
            pool.release(rel, 100);
        });
        check_stale_metadata(|pool, rel, _| {
            assert!(pool.reserve(rel, 100).reserved);
            assert!(pool.set_cap(0).is_empty());
            let published = pool
                .publish(rel.to_owned(), 100, 100, || unreachable!())
                .unwrap();
            assert!(!published.indexed);
            assert!(pool.set_cap(1000).is_empty());
        });
        check_stale_metadata(|pool, rel, _| {
            assert!(pool.reserve(rel, 100).reserved);
            assert!(
                pool.publish(rel.to_owned(), 100, 100, || Err(std::io::Error::other(
                    "commit failed"
                )))
                .is_err()
            );
        });
    }
}
