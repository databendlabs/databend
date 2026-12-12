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
use std::time::Instant;

use bytes::BytesMut;
use databend_common_base::rangemap::RangeMerger;
use databend_common_base::runtime::UnlimitedFuture;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_metrics::storage::*;
use futures::future::try_join_all;
use opendal::Buffer;
use opendal::Operator;
use opendal::Scheme;

use crate::MergeIOReadResult;
use crate::ReadSettings;
use crate::merge_io_result::OwnerMemory;

/// The bytes a merged read of a remote object spans at most. A request costs about 25 ms before
/// its first byte on S3, so a few MiB per request lose little to that latency.
const REMOTE_MAX_RANGE_SIZE: u64 = 8 * 1024 * 1024;
/// The bytes two ranges of a remote object may be apart and still merge.
const REMOTE_MAX_GAP_SIZE: u64 = 512 * 1024;
/// The hole bytes a merged read of a remote object may read, in percent of its useful bytes.
const REMOTE_MAX_HOLE_PERCENT: u64 = 25;
/// A merged read of a remote object of at most this many bytes may read any amount of holes:
/// below it, a request costs its latency, not its bytes.
const REMOTE_MAX_UNCHECKED_SPAN: u64 = 128 * 1024;

pub struct MergeIOReader {}

impl MergeIOReader {
    /// Reads `raw_ranges` of the object at `location` with fewer, merged requests.
    ///
    /// For local files and memory, ranges at most `max_gap_size` apart merge until a read
    /// reaches `max_range_size` bytes. A remote object, whose requests cost a round trip each,
    /// uses [`Self::merge_remote_ranges`].
    #[async_backtrace::framed]
    pub async fn merge_io_read(
        read_settings: &ReadSettings,
        op: Operator,
        location: &str,
        raw_ranges: &[(ColumnId, Range<u64>)],
    ) -> Result<MergeIOReadResult> {
        if raw_ranges.is_empty() {
            // shortcut
            let read_res = MergeIOReadResult::create(
                OwnerMemory::create(vec![]),
                HashMap::new(),
                location.to_string(),
            );
            return Ok(read_res);
        }

        // Build merged read ranges.
        let scheme = op.info().scheme();
        let is_local_fs = scheme == Scheme::Fs.into_static();
        let remote = !is_local_fs && scheme != Scheme::Memory.into_static();
        let merged_ranges = Self::merge_ranges(read_settings, remote, raw_ranges);

        // Read merged range data.
        let start = Instant::now();
        let read_handlers = merged_ranges
            .iter()
            .cloned()
            .enumerate()
            .map(|(idx, range)| {
                // Perf.
                {
                    metrics_inc_remote_io_seeks_after_merged(1);
                    metrics_inc_remote_io_read_bytes_after_merged(range.end - range.start);
                }

                let op = op.clone();
                UnlimitedFuture::create(async move {
                    let reader = op.reader(location).await?;
                    if is_local_fs {
                        // Keep the file read chunks without copying the whole range again.
                        return Ok((idx, reader.read(range).await?));
                    }

                    // Copy the response into one exact-sized buffer instead of keeping its
                    // chunks until the block is decoded. Each chunk pins an HTTP read buffer that
                    // can be several times its size, and the connection task allocates those
                    // buffers charged to no query. This buffer is charged to the reading query.
                    let mut buf = BytesMut::with_capacity((range.end - range.start) as usize);
                    reader.read_into(&mut buf, range).await?;
                    Ok::<_, opendal::Error>((idx, Buffer::from(buf.freeze())))
                })
            });
        let owner_memory = OwnerMemory::create(try_join_all(read_handlers).await?);

        // Perf.
        {
            metrics_inc_remote_io_read_milliseconds(start.elapsed().as_millis() as u64);
        }

        let mut columns_chunk_offsets = HashMap::with_capacity(raw_ranges.len());
        for (raw_idx, raw_range) in raw_ranges {
            let column_range = raw_range.start..raw_range.end;

            // Find the range index and Range from merged ranges.
            let (merged_range_idx, merged_range) = merged_ranges
                .iter()
                .enumerate()
                .find(|(_, r)| r.start <= column_range.start && r.end >= column_range.end)
                .ok_or_else(|| ErrorCode::Internal(format!(
                "It's a terrible bug, not found raw range:[{:?}], path:{} from merged ranges\n: {:?}",
                column_range, location, merged_ranges
            )))?;

            // Fetch the raw data for the raw range.
            let start = (column_range.start - merged_range.start) as usize;
            let end = (column_range.end - merged_range.start) as usize;
            columns_chunk_offsets.insert(*raw_idx, (merged_range_idx, start..end));
        }

        let read_res =
            MergeIOReadResult::create(owner_memory, columns_chunk_offsets, location.to_string());

        Ok(read_res)
    }

    fn merge_ranges(
        read_settings: &ReadSettings,
        remote: bool,
        raw_ranges: &[(ColumnId, Range<u64>)],
    ) -> Vec<Range<u64>> {
        let ranges = raw_ranges.iter().map(|(_, range)| range.clone());
        if remote {
            return Self::merge_remote_ranges(read_settings, ranges);
        }
        RangeMerger::from_iter(
            ranges,
            read_settings.max_gap_size,
            read_settings.max_range_size,
        )
        .ranges()
    }

    /// Merges ranges of a remote object: ranges up to [`REMOTE_MAX_GAP_SIZE`] apart merge into
    /// reads of up to [`REMOTE_MAX_RANGE_SIZE`] bytes, as long as a read longer than
    /// [`REMOTE_MAX_UNCHECKED_SPAN`] spends at most [`REMOTE_MAX_HOLE_PERCENT`] of its useful
    /// bytes on holes. `read_settings` only widen the gap and the span.
    ///
    /// Overlapping ranges merge first, so each range lies in one merged range and no byte is
    /// read twice; the bounds apply to merging the disjoint ranges that result.
    fn merge_remote_ranges(
        read_settings: &ReadSettings,
        ranges: impl Iterator<Item = Range<u64>>,
    ) -> Vec<Range<u64>> {
        let max_gap_size = read_settings.max_gap_size.max(REMOTE_MAX_GAP_SIZE);
        let max_range_size = read_settings.max_range_size.max(REMOTE_MAX_RANGE_SIZE);
        let mut ranges: Vec<_> = ranges.collect();
        ranges.sort_by_key(|range| range.start);

        let mut disjoint: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
        for range in ranges {
            match disjoint.last_mut() {
                Some(last) if range.start < last.end => last.end = last.end.max(range.end),
                _ => disjoint.push(range),
            }
        }

        // Each merged range with the bytes of the ranges it serves.
        let mut merged: Vec<(Range<u64>, u64)> = Vec::with_capacity(disjoint.len());
        for range in disjoint {
            let len = range.end - range.start;
            if let Some((last, useful)) = merged.last_mut() {
                let span = range.end - last.start;
                let merged_useful = *useful + len;
                let hole = span - merged_useful;
                if range.start - last.end <= max_gap_size
                    && span <= max_range_size
                    && (span <= REMOTE_MAX_UNCHECKED_SPAN
                        || u128::from(hole) * 100
                            <= u128::from(merged_useful) * u128::from(REMOTE_MAX_HOLE_PERCENT))
                {
                    last.end = range.end;
                    *useful = merged_useful;
                    continue;
                }
            }
            merged.push((range, len));
        }
        merged.into_iter().map(|(range, _)| range).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;
    use opendal::Capability;
    use opendal::OperatorBuilder;
    use opendal::raw::Access;
    use opendal::raw::AccessorInfo;
    use opendal::raw::OpRead;
    use opendal::raw::RpRead;
    use opendal::services::Fs;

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

        for remote in [false, true] {
            assert_eq!(
                MergeIOReader::merge_ranges(&read_settings, remote, &raw_ranges),
                vec![0..64, 16 * 1024 * 1024..16 * 1024 * 1024 + 64]
            );
        }
    }

    #[test]
    fn test_remote_merge_widens_local_bounds() {
        const KIB: u64 = 1024;
        const MIB: u64 = 1024 * KIB;
        let read_settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * KIB,
            parquet_fast_read_bytes: u64::MAX,
        };
        let merge = |remote, ranges: &[Range<u64>]| {
            let raw_ranges = (0..).zip(ranges.iter().cloned()).collect::<Vec<_>>();
            MergeIOReader::merge_ranges(&read_settings, remote, &raw_ranges)
        };

        // Four contiguous 300 KiB chunks: one remote read. The local bound is checked before
        // merging, so a local read may exceed it.
        let ranges = (0..4)
            .map(|i| i * 300 * KIB..(i + 1) * 300 * KIB)
            .collect::<Vec<_>>();
        assert_eq!(merge(false, &ranges), vec![
            0..600 * KIB,
            600 * KIB..1200 * KIB
        ]);
        assert_eq!(merge(true, &ranges), vec![0..1200 * KIB]);

        // Every second 300 KiB chunk: a merged read would be half holes.
        let ranges = (0..8)
            .map(|i| i * 600 * KIB..i * 600 * KIB + 300 * KIB)
            .collect::<Vec<_>>();
        assert_eq!(merge(true, &ranges), ranges);

        // Small reads merge across any holes.
        assert_eq!(merge(true, &[0..KIB, 100 * KIB..101 * KIB]), vec![
            0..101 * KIB
        ]);

        // The span is bounded after merging: 12 contiguous 1 MiB chunks make two reads.
        let ranges = (0..12).map(|i| i * MIB..(i + 1) * MIB).collect::<Vec<_>>();
        assert_eq!(merge(true, &ranges), vec![0..8 * MIB, 8 * MIB..12 * MIB]);

        // Overlapping ranges merge past every bound.
        assert_eq!(merge(true, &[0..9 * MIB, 4 * MIB..10 * MIB]), vec![
            0..10 * MIB
        ]);

        // An overlap merges before the bounds apply, so it cannot carry a merge past them.
        assert_eq!(
            merge(true, &[0..KIB, 126 * KIB..128 * KIB, 127 * KIB..129 * KIB]),
            vec![0..KIB, 126 * KIB..129 * KIB]
        );
        assert_eq!(
            merge(true, &[0..MIB, MIB..7 * MIB, 6 * MIB..9 * MIB]),
            vec![0..MIB, MIB..9 * MIB]
        );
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
    async fn test_merge_io_read_keeps_local_fs_chunks() {
        const SIZE: usize = 5 * 1024 * 1024;
        let data: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("block"), &data).unwrap();
        // OpenDAL FS returns chunks of at most 2 MiB.
        let op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))
            .unwrap()
            .finish();
        let read_settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: u64::MAX,
        };
        // Columns 0 and 1 merge into one read, column 2 is a read of its own.
        let raw_ranges = [(0, 0..64), (1, 64..128), (2, 1024 * 1024..SIZE as u64)];

        let result = MergeIOReader::merge_io_read(&read_settings, op, "block", &raw_ranges)
            .await
            .unwrap();

        assert_eq!(result.owner_memory.chunks.len(), 2);
        for (column_id, range) in raw_ranges {
            let (chunk_idx, offsets) = result.columns_chunk_offsets[&column_id].clone();
            let chunk = result.owner_memory.get_chunk(chunk_idx, "block").unwrap();
            if column_id == 2 {
                assert!(chunk.clone().count() > 1);
            }
            assert_eq!(
                chunk.slice(offsets).to_bytes().as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
    }

    #[derive(Debug)]
    struct MemS3 {
        data: Bytes,
        reads: Arc<AtomicUsize>,
    }

    impl Access for MemS3 {
        type Reader = Buffer;
        type Writer = ();
        type Lister = ();
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_scheme(Scheme::S3.into_static())
                .set_native_capability(Capability {
                    read: true,
                    ..Default::default()
                });
            info.into()
        }

        async fn read(&self, _: &str, args: OpRead) -> opendal::Result<(RpRead, Buffer)> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let start = args.range().offset() as usize;
            let end = start + args.range().size().unwrap() as usize;
            Ok((RpRead::new(), Buffer::from(self.data.slice(start..end))))
        }
    }

    #[tokio::test]
    async fn test_merge_io_read_of_a_remote_object_serves_each_range() {
        const MIB: u64 = 1024 * 1024;
        let data = Bytes::from((0..4 * MIB).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let reads = Arc::new(AtomicUsize::new(0));
        let op = OperatorBuilder::new(MemS3 {
            data: data.clone(),
            reads: reads.clone(),
        })
        .finish();
        let read_settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: u64::MAX,
        };
        // The last chunk is 512 KiB away from the others: a hole of a seventh of the useful bytes.
        let raw_ranges = [
            (0, 0..MIB),
            (1, MIB..2 * MIB),
            (2, 2 * MIB..3 * MIB),
            (3, 3 * MIB + MIB / 2..4 * MIB),
        ];

        let result = MergeIOReader::merge_io_read(&read_settings, op, "block", &raw_ranges)
            .await
            .unwrap();

        assert_eq!(reads.load(Ordering::Relaxed), 1);
        for (column_id, range) in raw_ranges {
            let (chunk_idx, offsets) = result.columns_chunk_offsets[&column_id].clone();
            let chunk = result.owner_memory.get_chunk(chunk_idx, "block").unwrap();
            assert_eq!(
                chunk.slice(offsets).to_bytes().as_ref(),
                &data[range.start as usize..range.end as usize]
            );
        }
    }
}
