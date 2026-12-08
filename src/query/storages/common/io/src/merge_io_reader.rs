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
use databend_common_base::rangemap::RangeMergePolicy;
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
/// its first byte on S3, in which about 2.7 MiB arrive, so a few MiB per request lose little
/// latency to the bandwidth of the reads that run at the same time.
pub const REMOTE_MAX_RANGE_SIZE: u64 = 8 * 1024 * 1024;
/// The bytes two ranges of a remote object may be apart and still merge, when the merged read
/// stays within its hole bytes.
pub const REMOTE_MAX_GAP_SIZE: u64 = 512 * 1024;
/// The hole bytes a merged read of a remote object may read, in thousandths of its useful bytes.
pub const REMOTE_MAX_HOLE_PERMILLE: u64 = 250;
/// A merged read of a remote object of at most this many bytes is not checked for hole bytes.
pub const REMOTE_MAX_UNCHECKED_SPAN: u64 = 128 * 1024;

pub struct MergeIOReader {}

impl MergeIOReader {
    /// Reads `raw_ranges` of the object at `location` with fewer, merged requests.
    ///
    /// Ranges at most `max_gap_size` apart merge into reads of at most `max_range_size` bytes
    /// (by default the settings `storage_io_min_bytes_for_seek`, 48 bytes, and
    /// `storage_io_max_page_bytes_for_read`, 512 KiB). With `remote_merge`, a remote object,
    /// whose requests cost a round trip each, uses [`Self::remote_policy`].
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
        let range_merger = Self::merge_ranges(
            read_settings,
            &op,
            raw_ranges.iter().map(|(_, range)| range.clone()),
        );
        let merged_ranges = range_merger.ranges();

        // Read merged range data.
        let start = Instant::now();
        let is_local_fs = op.info().scheme() == Scheme::Fs.into_static();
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
            let (merged_range_idx, merged_range) = range_merger.get(column_range.clone()).ok_or_else(|| ErrorCode::Internal(format!(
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

    /// The merged reads [`Self::merge_io_read`] makes of `ranges` of an object of `op`.
    pub fn merge_ranges(
        read_settings: &ReadSettings,
        op: &Operator,
        ranges: impl IntoIterator<Item = Range<u64>>,
    ) -> RangeMerger {
        // A request to local files or memory costs no round trip.
        let scheme = op.info().scheme();
        let remote = scheme != Scheme::Fs.into_static() && scheme != Scheme::Memory.into_static();
        RangeMerger::from_iter_with_policy(ranges, Self::policy(read_settings, remote))
    }

    fn policy(read_settings: &ReadSettings, remote: bool) -> RangeMergePolicy {
        match remote && read_settings.remote_merge {
            true => Self::remote_policy(read_settings),
            false => {
                RangeMergePolicy::bounded(read_settings.max_gap_size, read_settings.max_range_size)
            }
        }
    }

    /// The merge policy of a remote object: ranges up to [`REMOTE_MAX_GAP_SIZE`] apart merge
    /// into reads of up to [`REMOTE_MAX_RANGE_SIZE`], as long as a read spends at most
    /// [`REMOTE_MAX_HOLE_PERMILLE`] of its useful bytes on holes. The settings only widen it.
    pub fn remote_policy(read_settings: &ReadSettings) -> RangeMergePolicy {
        RangeMergePolicy {
            max_gap_size: read_settings.max_gap_size.max(REMOTE_MAX_GAP_SIZE),
            max_range_size: read_settings.max_range_size.max(REMOTE_MAX_RANGE_SIZE),
            max_hole_permille: Some(REMOTE_MAX_HOLE_PERMILLE),
            max_unchecked_span: REMOTE_MAX_UNCHECKED_SPAN,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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
            remote_merge: true,
        };
        let raw_ranges = [(0, 0..64), (1, 16 * 1024 * 1024..16 * 1024 * 1024 + 64)];

        for remote in [false, true] {
            let range_merger = RangeMerger::from_iter_with_policy(
                raw_ranges.iter().map(|(_, range)| range.clone()),
                MergeIOReader::policy(&read_settings, remote),
            );
            assert_eq!(range_merger.ranges(), vec![
                0..64,
                16 * 1024 * 1024..16 * 1024 * 1024 + 64
            ]);
        }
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
            remote_merge: false,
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
            remote_merge: false,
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

    #[test]
    fn test_remote_merge_policy_is_wider_than_local() {
        let read_settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: u64::MAX,
            remote_merge: true,
        };
        let merge = |remote, read_settings: &ReadSettings, ranges: &[Range<u64>]| {
            let policy = MergeIOReader::policy(read_settings, remote);
            RangeMerger::from_iter_with_policy(ranges.iter().cloned(), policy)
        };
        // Four contiguous 300 KiB chunks, as a column group file of updated columns holds.
        let ranges = (0..4u64)
            .map(|i| i * 300 * 1024..(i + 1) * 300 * 1024)
            .collect::<Vec<_>>();
        assert_eq!(merge(false, &read_settings, &ranges).ranges().len(), 4);
        assert_eq!(merge(true, &read_settings, &ranges).ranges(), vec![
            0..1200 * 1024
        ]);
        // Settings a reader built for its own bounds keep them for a remote object too.
        let own = ReadSettings {
            remote_merge: false,
            ..read_settings
        };
        assert_eq!(merge(true, &own, &ranges).ranges().len(), 4);

        // Every second chunk of a block: the remote policy reads no hole.
        let ranges = (0..8u64)
            .map(|i| i * 600 * 1024..i * 600 * 1024 + 300 * 1024)
            .collect::<Vec<_>>();
        let remote = merge(true, &read_settings, &ranges);
        assert_eq!(remote.ranges().len(), 8);
        assert_eq!(remote.hole_bytes(), 0);
    }

    #[derive(Debug)]
    struct MemHttp {
        data: Bytes,
        reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Access for MemHttp {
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
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let start = args.range().offset() as usize;
            let end = start + args.range().size().unwrap() as usize;
            Ok((RpRead::new(), Buffer::from(self.data.slice(start..end))))
        }
    }

    #[tokio::test]
    async fn test_merge_io_read_of_a_remote_object_serves_each_range() {
        const SIZE: usize = 4 * 1024 * 1024;
        let data = Bytes::from((0..SIZE).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let op = OperatorBuilder::new(MemHttp {
            data: data.clone(),
            reads: reads.clone(),
        })
        .finish();
        let settings = ReadSettings {
            max_gap_size: 48,
            max_range_size: 512 * 1024,
            parquet_fast_read_bytes: u64::MAX,
            remote_merge: true,
        };
        // Contiguous chunks 0..3 MiB merge into one read; the chunk at 3.5 MiB is 512 KiB away
        // from them, a hole of a sixth of the bytes: it merges too.
        let raw_ranges = [
            (0, 0..1024 * 1024),
            (1, 1024 * 1024..2 * 1024 * 1024),
            (2, 2 * 1024 * 1024..3 * 1024 * 1024),
            (3, 3584 * 1024..SIZE as u64),
        ];
        let result = MergeIOReader::merge_io_read(&settings, op, "block", &raw_ranges)
            .await
            .unwrap();
        assert_eq!(reads.load(std::sync::atomic::Ordering::Relaxed), 1);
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
