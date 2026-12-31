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
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::BytesMut;
use databend_common_base::runtime::UnlimitedFuture;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_metrics::storage::*;
use futures::future::try_join_all;
use opendal::Buffer;
use opendal::Operator;
use opendal::Scheme;

use crate::MergeIOReadResult;
use crate::ReadSettings;
use crate::io_plan::CoalescedRanges;
use crate::io_plan::TrimmedRead;
use crate::io_plan::coalesce_ranges;
use crate::io_plan::desired_split_parts;
use crate::io_plan::split_range_balanced;
use crate::io_plan::trim_splits;
use crate::merge_io_result::OwnerMemory;

/// Target total concurrent remote streams when deciding how aggressively to split
/// an oversized single-column read.
///
/// Low-concurrency queries split up to this target to saturate object-store bandwidth,
/// while high-block-count or multi-query workloads already saturating remote I/O
/// automatically back off splitting without blocking any query.
const MIN_SPLIT_CONCURRENCY_TARGET: usize = 16;
const MAX_SPLIT_CONCURRENCY_TARGET: usize = 64;

/// Target byte size per sub-request when splitting a single oversized column read on
/// remote object storage. Ranges smaller than 1.5x this size (12 MiB) stay a single GET.
const REMOTE_SPLIT_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// Upper bound on how many balanced sub-requests a single oversized column range can split into.
const MAX_SPLITS_PER_RANGE: usize = 16;

/// Lock-free node-wide remote read activity tracker used strictly to scale oversized-column
/// splitting up or down. It never blocks or queues requests; node-level I/O concurrency
/// limiting remains the responsibility of OpenDAL's `ConcurrentLimitLayer`.
struct RemoteSplitTracker {
    split_target: usize,
    active_non_splittable: AtomicUsize,
    active_splittable: AtomicUsize,
}

impl RemoteSplitTracker {
    fn new(split_target: usize) -> Self {
        Self {
            split_target: split_target.max(1),
            active_non_splittable: AtomicUsize::new(0),
            active_splittable: AtomicUsize::new(0),
        }
    }

    fn global() -> &'static Arc<Self> {
        static INSTANCE: LazyLock<Arc<RemoteSplitTracker>> = LazyLock::new(|| {
            let cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(16);
            let split_target = cpus
                .saturating_mul(2)
                .clamp(MIN_SPLIT_CONCURRENCY_TARGET, MAX_SPLIT_CONCURRENCY_TARGET);
            Arc::new(RemoteSplitTracker::new(split_target))
        });
        &INSTANCE
    }

    fn effective_split_parts(&self, desired_parts: usize) -> usize {
        if desired_parts <= 1 {
            return 1;
        }
        let non_splittable = self.active_non_splittable.load(Ordering::Acquire);
        let splittable = self.active_splittable.load(Ordering::Acquire).max(1);
        let split_budget = self.split_target.saturating_sub(non_splittable);
        let fair_share = (split_budget / splittable).max(1);
        desired_parts.min(fair_share)
    }
}

struct ActiveReadGuard {
    tracker: Arc<RemoteSplitTracker>,
    splittable: bool,
}

impl ActiveReadGuard {
    fn enter(tracker: Arc<RemoteSplitTracker>, splittable: bool) -> Self {
        if splittable {
            tracker.active_splittable.fetch_add(1, Ordering::AcqRel);
        } else {
            tracker.active_non_splittable.fetch_add(1, Ordering::AcqRel);
        }
        Self {
            tracker,
            splittable,
        }
    }
}

impl Drop for ActiveReadGuard {
    fn drop(&mut self) {
        if self.splittable {
            self.tracker
                .active_splittable
                .fetch_sub(1, Ordering::AcqRel);
        } else {
            self.tracker
                .active_non_splittable
                .fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[inline]
fn is_remote_object_store(scheme: &str) -> bool {
    scheme != Scheme::Memory.into_static()
}

pub struct MergeIOReader {}

impl MergeIOReader {
    /// Reads logical column ranges from `location` using config-free adaptive merge/split I/O:
    ///
    /// - Small adjacent/nearby ranges (within `max_gap_size` and post-merge span `<= max_range_size`)
    ///   are coalesced into one request to reduce GET count and tail latency.
    /// - Single oversized ranges on remote object storage (`>= 12 MiB`) are split into balanced
    ///   `~8 MiB` concurrent sub-requests (up to `MAX_SPLITS_PER_RANGE`), adaptively scaled down
    ///   without blocking via lock-free in-flight observation when concurrent remote reads already
    ///   saturate the node's split target, and filled in place into one contiguous `BytesMut`
    ///   reassembled via `unsplit` into a single-chunk [`Buffer`].
    /// - The `Memory` backend bypasses remote splitting and activity tracking.
    #[async_backtrace::framed]
    pub async fn merge_io_read(
        read_settings: &ReadSettings,
        op: Operator,
        location: &str,
        raw_ranges: &[(ColumnId, Range<u64>)],
    ) -> Result<MergeIOReadResult> {
        Self::merge_io_read_with_policy(
            read_settings,
            op,
            location,
            raw_ranges,
            REMOTE_SPLIT_CHUNK_BYTES,
            RemoteSplitTracker::global(),
        )
        .await
    }

    #[async_backtrace::framed]
    async fn merge_io_read_with_policy(
        read_settings: &ReadSettings,
        op: Operator,
        location: &str,
        raw_ranges: &[(ColumnId, Range<u64>)],
        split_chunk_bytes: u64,
        tracker: &Arc<RemoteSplitTracker>,
    ) -> Result<MergeIOReadResult> {
        let plan = Self::plan_ranges(read_settings, raw_ranges);
        Self::execute(op, location, plan, None, split_chunk_bytes, tracker).await
    }

    /// Plan on complete columns, then discard only unused ends of merged reads.
    pub fn plan_trimmed(
        settings: &ReadSettings,
        full: &[(ColumnId, Range<u64>)],
        trims: &HashMap<ColumnId, Range<u64>>,
    ) -> Option<TrimmedRead> {
        Self::plan_ranges(settings, full).trim(trims)
    }

    pub async fn read_trimmed(
        op: Operator,
        location: &str,
        read: TrimmedRead,
    ) -> Result<MergeIOReadResult> {
        Self::execute(
            op,
            location,
            read.plan,
            Some(read.windows),
            REMOTE_SPLIT_CHUNK_BYTES,
            RemoteSplitTracker::global(),
        )
        .await
    }

    async fn execute(
        op: Operator,
        location: &str,
        plan: CoalescedRanges,
        windows: Option<Vec<Range<u64>>>,
        split_chunk_bytes: u64,
        tracker: &Arc<RemoteSplitTracker>,
    ) -> Result<MergeIOReadResult> {
        if plan.column_offsets.is_empty() {
            return Ok(MergeIOReadResult::create(
                OwnerMemory::create(vec![]),
                HashMap::new(),
                location.to_string(),
            ));
        }
        if plan.segments.is_empty() {
            let mut columns_chunk_offsets = HashMap::with_capacity(plan.column_offsets.len());
            for (col_id, idx, range) in plan.column_offsets {
                columns_chunk_offsets.insert(col_id, (idx, range));
            }
            return Ok(MergeIOReadResult::create(
                OwnerMemory::create(vec![(0, Buffer::new())]),
                columns_chunk_offsets,
                location.to_string(),
            ));
        }

        let start = Instant::now();
        let scheme = op.info().scheme();
        let is_remote = is_remote_object_store(scheme);
        let reader = op.reader(location).await?;

        // Pre-register all remote segments before launching I/O futures so concurrent
        // oversized reads in the same block or across parallel queries observe each other.
        let segment_plans: Vec<_> = plan
            .segments
            .into_iter()
            .enumerate()
            .map(|(idx, seg)| {
                let desired_parts = if is_remote && !seg.coalesced {
                    desired_split_parts(seg.len(), split_chunk_bytes, MAX_SPLITS_PER_RANGE)
                } else {
                    1
                };
                let active_guard = if is_remote {
                    Some(ActiveReadGuard::enter(tracker.clone(), desired_parts > 1))
                } else {
                    None
                };
                (idx, seg, desired_parts, active_guard)
            })
            .collect();

        let read_handlers =
            segment_plans
                .into_iter()
                .map(|(idx, seg, desired_parts, active_guard)| {
                    let reader = reader.clone();
                    let tracker = tracker.clone();
                    let window = windows
                        .as_ref()
                        .map(|w| w[idx].clone())
                        .unwrap_or_else(|| seg.range.clone());
                    let len = window.end - window.start;

                    UnlimitedFuture::create(async move {
                        let _active_guard = active_guard;

                        let parts = tracker.effective_split_parts(desired_parts);

                        if parts <= 1 {
                            metrics_inc_remote_io_seeks_after_merged(1);
                            metrics_inc_remote_io_read_bytes_after_merged(len);
                            // Copy the response into one exact-sized buffer instead of keeping its
                            // chunks until the block is decoded. Each chunk pins an HTTP read
                            // buffer that can be several times its size, and the connection task
                            // allocates those buffers charged to no query. This buffer is charged
                            // to the reading query.
                            let mut buf = BytesMut::with_capacity(len as usize);
                            reader.read_into(&mut buf, window).await?;
                            return Ok::<_, opendal::Error>((idx, Buffer::from(buf.freeze())));
                        }

                        let clipped = window != seg.range;
                        let sub_ranges = split_range_balanced(seg.range, parts);
                        let sub_ranges = if clipped {
                            trim_splits(sub_ranges, &window)
                        } else {
                            sub_ranges
                        };
                        // Pre-allocate one contiguous buffer and split disjoint mutable slices so
                        // parallel sub-reads fill it in place and `unsplit` reassembles a single
                        // contiguous `Bytes` (`Buffer::count() == 1`) with zero extra copies.
                        // Downstream byte-only consumers (e.g. vector index loaders, disk cache
                        // fill, length-only scans) therefore clone the single `Bytes` in O(1)
                        // instead of flattening a multi-chunk `Buffer`.
                        let mut backing = BytesMut::zeroed(len as usize);
                        let sub_futs: Vec<_> = sub_ranges
                            .into_iter()
                            .map(|sub| {
                                let sub_len = sub.end - sub.start;
                                let mut piece = backing.split_to(sub_len as usize);
                                piece.clear();
                                let reader = reader.clone();
                                async move {
                                    metrics_inc_remote_io_seeks_after_merged(1);
                                    metrics_inc_remote_io_read_bytes_after_merged(sub_len);
                                    reader.read_into(&mut piece, sub).await?;
                                    Ok::<BytesMut, opendal::Error>(piece)
                                }
                            })
                            .collect();
                        debug_assert!(backing.is_empty());
                        drop(backing);

                        let pieces = try_join_all(sub_futs).await?;
                        let mut iter = pieces.into_iter();
                        let mut merged = iter.next().expect("split_range_balanced yields >= 1");
                        for piece in iter {
                            merged.unsplit(piece);
                        }
                        Ok((idx, Buffer::from(merged.freeze())))
                    })
                });

        let owner_memory = OwnerMemory::create(try_join_all(read_handlers).await?);

        {
            metrics_inc_remote_io_read_milliseconds(start.elapsed().as_millis() as u64);
        }

        let mut columns_chunk_offsets = HashMap::with_capacity(plan.column_offsets.len());
        for (col_id, merged_range_idx, rel_range) in plan.column_offsets {
            columns_chunk_offsets.insert(col_id, (merged_range_idx, rel_range));
        }

        Ok(MergeIOReadResult::create(
            owner_memory,
            columns_chunk_offsets,
            location.to_string(),
        ))
    }

    fn plan_ranges(
        read_settings: &ReadSettings,
        raw_ranges: &[(ColumnId, Range<u64>)],
    ) -> CoalescedRanges {
        coalesce_ranges(
            raw_ranges,
            read_settings.max_gap_size,
            read_settings.max_range_size,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;
    use opendal::Capability;
    use opendal::OperatorBuilder;
    use opendal::raw::Access;
    use opendal::raw::AccessorInfo;
    use opendal::raw::OpRead;
    use opendal::raw::RpRead;

    use super::*;

    #[test]
    fn test_fuse_merge_io_does_not_whole_read_disjoint_ranges() {
        let read_settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            // A large global fast-read threshold must not override Fuse's MergeIO policy.
            parquet_fast_read_bytes: u64::MAX,
        };
        let raw_ranges = [(0, 0..64), (1, 16 * 1024 * 1024..16 * 1024 * 1024 + 64)];

        let plan = MergeIOReader::plan_ranges(&read_settings, &raw_ranges);

        let ranges: Vec<_> = plan.segments.into_iter().map(|s| s.range).collect();
        assert_eq!(ranges, vec![0..64, 16 * 1024 * 1024..16 * 1024 * 1024 + 64]);
    }

    #[derive(Debug)]
    struct ChunkedHttp;

    impl Access for ChunkedHttp {
        type Reader = Buffer;
        type Writer = ();
        type Lister = ();
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_scheme(Scheme::Http.into_static())
                .set_native_capability(Capability {
                    read: true,
                    ..Default::default()
                });
            info.into()
        }

        async fn read(&self, _: &str, args: OpRead) -> opendal::Result<(RpRead, Buffer)> {
            assert_eq!(args.range().offset(), 0);
            assert_eq!(args.range().size(), Some(6));
            let parts = vec![Bytes::from_static(b"abc"), Bytes::from_static(b"def")];
            Ok((RpRead::new(), Buffer::from(parts)))
        }
    }

    #[derive(Debug)]
    struct RecordingHttp {
        data: Bytes,
        ranges: Mutex<Vec<Range<u64>>>,
        fail_offset: Option<u64>,
        delay_ms: u64,
    }

    impl RecordingHttp {
        fn new(data: Vec<u8>) -> Arc<Self> {
            Arc::new(Self {
                data: Bytes::from(data),
                ranges: Mutex::new(Vec::new()),
                fail_offset: None,
                delay_ms: 0,
            })
        }

        fn recorded_ranges(&self) -> Vec<Range<u64>> {
            let mut r = self.ranges.lock().unwrap().clone();
            r.sort_by_key(|x| x.start);
            r
        }
    }

    impl Access for RecordingHttp {
        type Reader = Buffer;
        type Writer = ();
        type Lister = ();
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_scheme(Scheme::Http.into_static())
                .set_native_capability(Capability {
                    read: true,
                    ..Default::default()
                });
            info.into()
        }

        async fn read(&self, _: &str, args: OpRead) -> opendal::Result<(RpRead, Buffer)> {
            let start = args.range().offset();
            let size = args
                .range()
                .size()
                .unwrap_or(self.data.len() as u64 - start);
            let end = start + size;
            self.ranges.lock().unwrap().push(start..end);

            if self.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
            }
            if self.fail_offset == Some(start) {
                return Err(opendal::Error::new(
                    opendal::ErrorKind::Unexpected,
                    "injected read error",
                ));
            }
            Ok((
                RpRead::new(),
                Buffer::from(self.data.slice(start as usize..end as usize)),
            ))
        }
    }

    #[tokio::test]
    async fn test_merge_io_read_copies_http_chunks_into_one_buffer() {
        let op = OperatorBuilder::new(ChunkedHttp).finish();
        let settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: u64::MAX,
        };
        let result = MergeIOReader::merge_io_read(&settings, op, "block", &[(0, 0..6)])
            .await
            .unwrap();
        let chunk = result.owner_memory.get_chunk(0, "block").unwrap();
        assert_eq!(chunk.clone().count(), 1);
        assert_eq!(chunk.to_bytes().as_ref(), b"abcdef");
    }

    #[tokio::test]
    async fn trim_keeps_gaps_and_drops_unused_split_requests() {
        let data: Vec<u8> = (0..160).collect();
        let http = RecordingHttp::new(data.clone());
        let settings = ReadSettings {
            max_gap_size: 4,
            max_range_size: 48,
            parquet_fast_read_bytes: u64::MAX,
        };
        let read = MergeIOReader::plan_trimmed(
            &settings,
            &[(0, 0..20), (1, 22..42), (2, 60..160)],
            &HashMap::from([(0, 4..10), (1, 15..18), (2, 28..73)]),
        )
        .unwrap();
        let result = MergeIOReader::execute(
            OperatorBuilder::new(http.clone()).finish(),
            "block",
            read.plan,
            Some(read.windows),
            25,
            &Arc::new(RemoteSplitTracker::new(16)),
        )
        .await
        .unwrap();
        assert_eq!(http.recorded_ranges(), [4..40, 88..110, 110..133]);
        for (id, expected) in [(0, 4..10), (1, 37..40), (2, 88..133)] {
            let (index, offsets) = &result.columns_chunk_offsets[&id];
            let buffer = result.owner_memory.get_chunk(*index, "block").unwrap();
            assert_eq!(
                buffer.slice(offsets.clone()).to_bytes().as_ref(),
                &data[expected]
            );
        }
    }

    #[tokio::test]
    async fn test_merge_io_merges_small_and_splits_large_remote_columns() {
        // Layout:
        // col 0: 0..1000 (small)
        // col 1: 1100..2100 (small, gap 100 <= 256 -> merges with col 0)
        // col 2: 2100..12100 (large 10000 B >= 1.5 * 3000 -> isolated & split into 3 balanced parts)
        // col 3: 12100..12600 (small trailing)
        let data: Vec<u8> = (0..13000).map(|i| ((i * 31 + 7) % 251) as u8).collect();
        let http = RecordingHttp::new(data.clone());
        let op = OperatorBuilder::new(http.clone()).finish();
        let tracker = Arc::new(RemoteSplitTracker::new(16));
        let settings = ReadSettings {
            max_gap_size: 256,
            max_range_size: 4000,
            parquet_fast_read_bytes: u64::MAX,
        };
        let raw_ranges = [
            (0, 0..1000),
            (1, 1100..2100),
            (2, 2100..12100),
            (3, 12100..12600),
        ];

        let result = MergeIOReader::merge_io_read_with_policy(
            &settings,
            op,
            "block",
            &raw_ranges,
            3000,
            &tracker,
        )
        .await
        .unwrap();

        // Expected HTTP requests:
        // 1 merged request for col 0 + col 1: 0..2100
        // 3 balanced split requests for col 2 (10000 B / 3 = 3334, 3333, 3333):
        //   2100..5434, 5434..8767, 8767..12100
        // 1 request for col 3: 12100..12600
        assert_eq!(http.recorded_ranges(), vec![
            0..2100,
            2100..5434,
            5434..8767,
            8767..12100,
            12100..12600,
        ]);

        for (col_id, range) in raw_ranges {
            let (chunk_idx, offsets) = result.columns_chunk_offsets[&col_id].clone();
            let chunk = result.owner_memory.get_chunk(chunk_idx, "block").unwrap();
            if col_id == 2 {
                // Split sub-reads fill one contiguous BytesMut and unsplit into a single Bytes.
                assert_eq!(chunk.clone().count(), 1);
            }
            assert_eq!(
                chunk.slice(offsets).to_bytes().as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
        assert_eq!(tracker.active_splittable.load(Ordering::Acquire), 0);
        assert_eq!(tracker.active_non_splittable.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn test_merge_io_does_not_resplit_coalesced_small_columns() {
        // 4 small 1000-byte columns coalesced into one 4000-byte segment when max_range_size = 4000.
        // Even with split_chunk_bytes = 2000 (1.5x = 3000 < 4000), the coalesced segment stays 1 GET.
        let data: Vec<u8> = (0..4000).map(|i| (i % 251) as u8).collect();
        let http = RecordingHttp::new(data.clone());
        let op = OperatorBuilder::new(http.clone()).finish();
        let tracker = Arc::new(RemoteSplitTracker::new(16));
        let settings = ReadSettings {
            max_gap_size: 256,
            max_range_size: 4000,
            parquet_fast_read_bytes: u64::MAX,
        };
        let raw_ranges = [
            (0, 0..1000),
            (1, 1000..2000),
            (2, 2000..3000),
            (3, 3000..4000),
        ];

        let result = MergeIOReader::merge_io_read_with_policy(
            &settings,
            op,
            "block",
            &raw_ranges,
            2000,
            &tracker,
        )
        .await
        .unwrap();

        assert_eq!(http.recorded_ranges(), vec![0..4000]);
        for (col_id, range) in raw_ranges {
            let (chunk_idx, offsets) = result.columns_chunk_offsets[&col_id].clone();
            let chunk = result.owner_memory.get_chunk(chunk_idx, "block").unwrap();
            assert_eq!(
                chunk.slice(offsets).to_bytes().as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
        assert_eq!(tracker.active_non_splittable.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn test_merge_io_adaptive_split_backs_off_under_high_concurrency() {
        // 4 oversized columns in flight concurrently against split_target = 4 -> fair_share = 4 / 4 = 1,
        // so none of them splits unnecessarily even though each splits into 4 parts when alone.
        let data: Vec<u8> = (0..16000).map(|i| (i % 251) as u8).collect();
        let http = Arc::new(RecordingHttp {
            data: Bytes::from(data.clone()),
            ranges: Mutex::new(Vec::new()),
            fail_offset: None,
            delay_ms: 20,
        });
        let op = OperatorBuilder::new(http.clone()).finish();
        let tracker = Arc::new(RemoteSplitTracker::new(4));
        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 2000,
            parquet_fast_read_bytes: u64::MAX,
        };
        let raw_ranges = [
            (0, 0..4000),
            (1, 4000..8000),
            (2, 8000..12000),
            (3, 12000..16000),
        ];

        let result = MergeIOReader::merge_io_read_with_policy(
            &settings,
            op.clone(),
            "block",
            &raw_ranges,
            1000,
            &tracker,
        )
        .await
        .unwrap();

        assert_eq!(http.recorded_ranges(), vec![
            0..4000,
            4000..8000,
            8000..12000,
            12000..16000,
        ]);
        for (col_id, range) in raw_ranges {
            let (chunk_idx, offsets) = result.columns_chunk_offsets[&col_id].clone();
            let chunk = result.owner_memory.get_chunk(chunk_idx, "block").unwrap();
            assert_eq!(
                chunk.slice(offsets).to_bytes().as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
        assert_eq!(tracker.active_splittable.load(Ordering::Acquire), 0);
        assert_eq!(tracker.active_non_splittable.load(Ordering::Acquire), 0);

        // When concurrent non-splittable remote reads already saturate split_target,
        // a single oversized column also backs off to 1 GET without blocking.
        http.ranges.lock().unwrap().clear();
        let _busy_guards: Vec<_> = (0..4)
            .map(|_| ActiveReadGuard::enter(tracker.clone(), false))
            .collect();
        let busy_single = MergeIOReader::merge_io_read_with_policy(
            &settings,
            op.clone(),
            "block",
            &[(0, 0..4000)],
            1000,
            &tracker,
        )
        .await
        .unwrap();
        assert_eq!(http.recorded_ranges(), vec![0..4000]);
        let (chunk_idx, offsets) = busy_single.columns_chunk_offsets[&0].clone();
        assert_eq!(
            busy_single
                .owner_memory
                .get_chunk(chunk_idx, "block")
                .unwrap()
                .slice(offsets)
                .to_bytes()
                .as_ref(),
            &data[0..4000]
        );
        drop(_busy_guards);

        // Once idle, a single oversized column gets full split_target = 4 parts.
        http.ranges.lock().unwrap().clear();
        let single = MergeIOReader::merge_io_read_with_policy(
            &settings,
            op,
            "block",
            &[(0, 0..4000)],
            1000,
            &tracker,
        )
        .await
        .unwrap();
        assert_eq!(http.recorded_ranges(), vec![
            0..1000,
            1000..2000,
            2000..3000,
            3000..4000,
        ]);
        let (chunk_idx, offsets) = single.columns_chunk_offsets[&0].clone();
        assert_eq!(
            single
                .owner_memory
                .get_chunk(chunk_idx, "block")
                .unwrap()
                .slice(offsets)
                .to_bytes()
                .as_ref(),
            &data[0..4000]
        );
        assert_eq!(tracker.active_splittable.load(Ordering::Acquire), 0);
        assert_eq!(tracker.active_non_splittable.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn test_merge_io_releases_tracking_counters_on_error() {
        let data: Vec<u8> = (0..8000).map(|i| (i % 251) as u8).collect();
        let http = Arc::new(RecordingHttp {
            data: Bytes::from(data),
            ranges: Mutex::new(Vec::new()),
            fail_offset: Some(4000),
            delay_ms: 15,
        });
        let op = OperatorBuilder::new(http).finish();
        let tracker = Arc::new(RemoteSplitTracker::new(16));
        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 1000,
            parquet_fast_read_bytes: u64::MAX,
        };

        let err = MergeIOReader::merge_io_read_with_policy(
            &settings,
            op,
            "block",
            &[(0, 0..8000)],
            1000,
            &tracker,
        )
        .await;
        assert!(err.is_err());
        assert_eq!(tracker.active_splittable.load(Ordering::Acquire), 0);
        assert_eq!(tracker.active_non_splittable.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn test_merge_io_small_read_is_not_blocked_by_concurrent_reads() {
        #[derive(Debug)]
        struct GatedHttp {
            entered: Arc<tokio::sync::Barrier>,
            release: tokio::sync::watch::Receiver<bool>,
        }

        impl Access for GatedHttp {
            type Reader = Buffer;
            type Writer = ();
            type Lister = ();
            type Deleter = ();

            fn info(&self) -> Arc<AccessorInfo> {
                let info = AccessorInfo::default();
                info.set_scheme(Scheme::Http.into_static())
                    .set_native_capability(Capability {
                        read: true,
                        ..Default::default()
                    });
                info.into()
            }

            async fn read(&self, _: &str, args: OpRead) -> opendal::Result<(RpRead, Buffer)> {
                let size = args.range().size().unwrap() as usize;
                if args.range().offset() == 0 {
                    self.entered.wait().await;
                    let mut rx = self.release.clone();
                    let _ = rx.wait_for(|&go| go).await;
                }
                Ok((RpRead::new(), Buffer::from(vec![b'x'; size])))
            }
        }

        let entered = Arc::new(tokio::sync::Barrier::new(5));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let op = OperatorBuilder::new(GatedHttp {
            entered: entered.clone(),
            release: release_rx,
        })
        .finish();
        let tracker = Arc::new(RemoteSplitTracker::new(2));
        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 1000,
            parquet_fast_read_bytes: u64::MAX,
        };

        // Start 4 concurrent large reads (exceeding split_target = 2) and park them in flight.
        let big_op = op.clone();
        let big_tracker = tracker.clone();
        let big_fut = async move {
            let futs = (0..4).map(|_| {
                MergeIOReader::merge_io_read_with_policy(
                    &settings,
                    big_op.clone(),
                    "block",
                    &[(0, 0..4000)],
                    1000,
                    &big_tracker,
                )
            });
            try_join_all(futs).await
        };

        let small_fut = async {
            entered.wait().await;
            // Small read must complete immediately without waiting behind the parked big reads.
            let res = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                MergeIOReader::merge_io_read_with_policy(
                    &settings,
                    op.clone(),
                    "block",
                    &[(0, 8000..8064)],
                    1000,
                    &tracker,
                ),
            )
            .await
            .expect("small read should not be blocked by concurrent big reads")
            .unwrap();
            let (chunk_idx, offsets) = res.columns_chunk_offsets[&0].clone();
            assert_eq!(
                res.owner_memory
                    .get_chunk(chunk_idx, "block")
                    .unwrap()
                    .slice(offsets)
                    .to_bytes()
                    .len(),
                64
            );
            let _ = release_tx.send(true);
        };

        let (big_res, ()) = tokio::join!(big_fut, small_fut);
        assert!(big_res.is_ok());
        assert_eq!(tracker.active_splittable.load(Ordering::Acquire), 0);
        assert_eq!(tracker.active_non_splittable.load(Ordering::Acquire), 0);
    }
}
