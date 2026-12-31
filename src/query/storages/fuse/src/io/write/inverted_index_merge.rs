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

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_generate_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_nums;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_index::MergeOptions;
use databend_storages_common_index::MergeOutput;
use databend_storages_common_index::MergeSource;
use databend_storages_common_index::MergeSourceReader;
use databend_storages_common_index::StreamHead;
use databend_storages_common_index::check_schema;
use databend_storages_common_index::merge_source_tail_range;
use databend_storages_common_index::merge_sources_parallel;
use databend_storages_common_index::open_merge_source_with_tail;
use databend_storages_common_index::streaming_chunk_size;
use databend_storages_common_table_meta::meta::BlockMeta;
use futures::StreamExt;
use futures::TryStreamExt;
use opendal::Operator;
use tantivy::IndexSettings;
use tantivy::schema::Schema;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use super::block_index::BlockIndexMerge;
use super::block_index::BlockIndexMergeCheck;
use super::block_index::BlockIndexMergeContext;
use super::block_index::BlockIndexMergeSource;
use super::block_index::WrittenBlockIndexOutput;
use super::block_index::WrittenInvertedIndex;
use super::inverted_index_writer::InvertedIndexBuilder;
use super::inverted_index_writer::create_index_schema;

pub(super) struct InvertedIndexMerge {
    name: String,
    version: String,
    sources: Vec<MergeSource>,
    schema: Schema,
    opened: Mutex<Option<Vec<MergeSourceReader>>>,
}

impl InvertedIndexMerge {
    pub(super) fn try_create(
        builder: &InvertedIndexBuilder,
        inputs: &[BlockIndexMergeSource<'_>],
    ) -> Result<Option<Arc<dyn BlockIndexMerge>>> {
        if inputs.is_empty() {
            return Ok(None);
        }
        let mut sources = Vec::with_capacity(inputs.len());
        for input in inputs {
            let Some(meta) = input.indexes.iter().find(|meta| {
                meta.index_name == builder.name
                    && meta.index_version == builder.version
                    && meta.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
                    && meta.size > 0
            }) else {
                return Ok(None);
            };
            sources.push(MergeSource {
                location: meta.location.0.clone(),
                bundle_size: meta.size,
                num_rows: input.num_rows,
            });
        }
        let (schema, _) = create_index_schema(Arc::new(builder.schema.clone()), &builder.options)?;
        if check_schema(&schema).is_err() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            name: builder.name.clone(),
            version: builder.version.clone(),
            sources,
            schema,
            opened: Mutex::new(None),
        })))
    }
}

/// Cap total eagerly prefetched sibling `.idx`/`.pos` head bytes across all sources so large
/// fan-ins never pin gigabytes of unconsumed heads before window merging begins.
const MAX_PREFETCH_HEAD_BYTES: usize = 640 << 20;

/// Async source-opener concurrency: scales above CPU `threads` to hide object-storage GET latency
/// while staying bounded to `<= 128` and never panicking when `threads > 128`.
fn opener_concurrency(threads: usize, total_sources: usize) -> usize {
    threads
        .max(1)
        .saturating_mul(8)
        .min(128)
        .min(total_sources.max(1))
}

struct TailQueue {
    items: VecDeque<(usize, Vec<u8>, OwnedSemaphorePermit)>,
    closed: bool,
}

struct CloseQueueOnDrop<'a> {
    queue: &'a Mutex<TailQueue>,
    cv: &'a Condvar,
}

impl Drop for CloseQueueOnDrop<'_> {
    fn drop(&mut self) {
        self.queue.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.cv.notify_all();
    }
}

struct FailOpenOnDrop<'a> {
    failed: &'a AtomicBool,
    tail_sem: &'a Semaphore,
    queue: &'a Mutex<TailQueue>,
    cv: &'a Condvar,
    armed: bool,
}

impl Drop for FailOpenOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.failed.store(true, Ordering::Release);
            self.tail_sem.close();
            let _q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            self.cv.notify_all();
        }
    }
}

/// Opens the sources of an index, which checks them against the current index definition;
/// `prefetch_heads` also prefetches the stream heads that the merge reads first.
fn open_sources_concurrent(
    index_name: &str,
    operator: &Operator,
    sources: &[MergeSource],
    schema: &Schema,
    threads: usize,
    check_interrupt: &BlockIndexMergeCheck,
    prefetch_heads: bool,
) -> Result<Vec<MergeSourceReader>> {
    let t_open = Instant::now();
    let n = sources.len();
    let concurrency = opener_concurrency(threads, n);
    let chunk_size = streaming_chunk_size(n);

    // Overlap async S3 bundle-tail GETs with parallel CPU bundle opens on OS threads.
    // `tail_sem` strictly bounds peak in-flight + queued raw 4 MiB tails to `<= concurrency`.
    let tail_sem = Arc::new(Semaphore::new(concurrency));
    let queue = Mutex::new(TailQueue {
        items: VecDeque::with_capacity(concurrency),
        closed: false,
    });
    let cv = Condvar::new();
    let failed = AtomicBool::new(false);
    let first_err: Mutex<Option<ErrorCode>> = Mutex::new(None);
    let readers: Vec<Mutex<Option<MergeSourceReader>>> = (0..n).map(|_| Mutex::new(None)).collect();
    let workers = threads.max(1).min(n);
    let parent_name = std::thread::current().name().map(str::to_owned);

    let record_err = |err: ErrorCode| {
        failed.store(true, Ordering::Release);
        tail_sem.close();
        let mut g = first_err.lock().unwrap_or_else(|e| e.into_inner());
        if g.is_none() {
            *g = Some(err);
        }
        let _q = queue.lock().unwrap_or_else(|e| e.into_inner());
        cv.notify_all();
    };

    std::thread::scope(|scope| {
        let _close_guard = CloseQueueOnDrop {
            queue: &queue,
            cv: &cv,
        };
        for _ in 0..workers {
            let mut builder = std::thread::Builder::new();
            if let Some(ref name) = parent_name {
                builder = builder.name(name.clone());
            }
            let (queue, cv, failed, first_err, readers, tail_sem) =
                (&queue, &cv, &failed, &first_err, &readers, &tail_sem);
            let f = ThreadTracker::tracking_function(move || {
                let mut fail_guard = FailOpenOnDrop {
                    failed,
                    tail_sem,
                    queue,
                    cv,
                    armed: true,
                };
                loop {
                    let item = {
                        let mut q = queue.lock().unwrap_or_else(|e| e.into_inner());
                        loop {
                            if failed.load(Ordering::Acquire) {
                                break None;
                            }
                            if let Some(item) = q.items.pop_front() {
                                break Some(item);
                            }
                            if q.closed {
                                break None;
                            }
                            q = cv.wait(q).unwrap_or_else(|e| e.into_inner());
                        }
                    };
                    let Some((i, tail, permit)) = item else {
                        break;
                    };
                    if let Err(err) = check_interrupt() {
                        failed.store(true, Ordering::Release);
                        tail_sem.close();
                        let mut g = first_err.lock().unwrap_or_else(|e| e.into_inner());
                        if g.is_none() {
                            *g = Some(ErrorCode::AbortedQuery(err.to_string()));
                        }
                        let _q = queue.lock().unwrap_or_else(|e| e.into_inner());
                        cv.notify_all();
                        drop(permit);
                        break;
                    }
                    let opened = open_merge_source_with_tail(
                        operator.clone(),
                        &sources[i],
                        Some(schema),
                        Some(tail),
                        Some(chunk_size),
                    );
                    drop(permit);
                    match opened {
                        Ok(r) => *readers[i].lock().unwrap() = Some(r),
                        Err(err) => {
                            failed.store(true, Ordering::Release);
                            tail_sem.close();
                            let mut g = first_err.lock().unwrap_or_else(|e| e.into_inner());
                            if g.is_none() {
                                *g = Some(ErrorCode::StorageOther(err.to_string()));
                            }
                            let _q = queue.lock().unwrap_or_else(|e| e.into_inner());
                            cv.notify_all();
                            break;
                        }
                    }
                }
                fail_guard.armed = false;
            });
            builder
                .spawn_scoped(scope, move || {
                    ThreadTracker::init();
                    f();
                })
                .expect("spawn source opener thread");
        }

        let fetch_res: Result<()> = GlobalIORuntime::instance().block_on(async {
            let mut stream = futures::stream::iter(sources.iter().enumerate().map(|(i, src)| {
                let op = operator.clone();
                let loc = src.location.clone();
                let range = merge_source_tail_range(src.bundle_size);
                let check = check_interrupt.clone();
                let sem = tail_sem.clone();
                let failed = &failed;
                async move {
                    if failed.load(Ordering::Acquire) {
                        return Ok::<_, ErrorCode>(None);
                    }
                    check().map_err(|e| ErrorCode::AbortedQuery(e.to_string()))?;
                    let Ok(permit) = sem.acquire_owned().await else {
                        return Ok(None);
                    };
                    if failed.load(Ordering::Acquire) {
                        return Ok(None);
                    }
                    let bytes = op.read_with(&loc).range(range).await?;
                    Ok(Some((i, bytes.to_vec(), permit)))
                }
            }))
            .buffer_unordered(concurrency);
            while let Some(item) = stream.try_next().await? {
                let Some(entry) = item else {
                    break;
                };
                queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .items
                    .push_back(entry);
                cv.notify_one();
            }
            Ok(())
        });
        if let Err(err) = fetch_res {
            record_err(err);
        }
    });
    if let Some(err) = first_err.into_inner().unwrap() {
        return Err(err);
    }
    let readers: Vec<MergeSourceReader> = readers
        .into_iter()
        .map(|s| s.into_inner().unwrap().unwrap())
        .collect();
    if !prefetch_heads {
        return Ok(readers);
    }

    // Concurrently prefetch unseeded sibling `.idx`/`.pos` stream heads up to MAX_PREFETCH_HEAD_BYTES.
    let mut head_jobs: Vec<(usize, StreamHead)> = Vec::new();
    let mut prefetch_bytes = 0usize;
    'collect_heads: for (i, reader) in readers.iter().enumerate() {
        for head in reader
            .directory
            .stream_heads()
            .map_err(|e| ErrorCode::StorageOther(e.to_string()))?
        {
            let len = (head.range.end - head.range.start) as usize;
            if prefetch_bytes.saturating_add(len) > MAX_PREFETCH_HEAD_BYTES {
                break 'collect_heads;
            }
            prefetch_bytes += len;
            head_jobs.push((i, head));
        }
    }
    let prefetched_heads = head_jobs.len();
    if !head_jobs.is_empty() {
        let head_conc = opener_concurrency(threads, head_jobs.len());
        let fetched_heads: Vec<(usize, PathBuf, Vec<u8>)> =
            GlobalIORuntime::instance().block_on(async {
                futures::stream::iter(head_jobs.into_iter().map(|(i, head)| {
                    let op = operator.clone();
                    let check = check_interrupt.clone();
                    async move {
                        check().map_err(|e| ErrorCode::AbortedQuery(e.to_string()))?;
                        let bytes = op.read_with(&head.object).range(head.range).await?;
                        Ok::<_, ErrorCode>((i, head.path, bytes.to_vec()))
                    }
                }))
                .buffer_unordered(head_conc)
                .try_collect()
                .await
            })?;
        for (i, path, bytes) in fetched_heads {
            readers[i]
                .directory
                .seed_stream(&path, bytes)
                .map_err(|e| ErrorCode::StorageOther(e.to_string()))?;
        }
    }

    log::info!(
        "recluster opened inverted index sources: name={index_name}, sources={n}, chunk_kb={}, prefetched_heads={prefetched_heads}, elapsed_ms={}",
        chunk_size / 1024,
        t_open.elapsed().as_millis()
    );
    Ok(readers)
}

impl BlockIndexMerge for InvertedIndexMerge {
    fn index_name(&self) -> &str {
        &self.name
    }

    fn prepare(
        &self,
        operator: &Operator,
        threads: usize,
        check_interrupt: &BlockIndexMergeCheck,
    ) -> Result<()> {
        if self.opened.lock().unwrap().is_some() {
            return Ok(());
        }
        let readers = open_sources_concurrent(
            &self.name,
            operator,
            &self.sources,
            &self.schema,
            threads,
            check_interrupt,
            true,
        )?;
        *self.opened.lock().unwrap() = Some(readers);
        Ok(())
    }

    fn validate(
        &self,
        operator: &Operator,
        threads: usize,
        check_interrupt: &BlockIndexMergeCheck,
    ) -> Result<()> {
        open_sources_concurrent(
            &self.name,
            operator,
            &self.sources,
            &self.schema,
            threads,
            check_interrupt,
            false,
        )
        .map(drop)
    }

    fn merge(&self, context: BlockIndexMergeContext) -> Result<Vec<WrittenBlockIndexOutput>> {
        let start = Instant::now();
        let readers = match self.opened.lock().unwrap().take() {
            Some(r) => r,
            None => open_sources_concurrent(
                &self.name,
                &context.operator,
                &self.sources,
                &self.schema,
                context.threads,
                &context.check_interrupt,
                true,
            )?,
        };

        let mut locations = Vec::with_capacity(context.outputs.len());
        let mut outputs = Vec::with_capacity(context.outputs.len());
        for rows in context.outputs.iter() {
            let location = context
                .locations
                .gen_inverted_index_v2_location(&self.version, context.table_meta_timestamps);
            locations.push((location.clone(), INVERTED_INDEX_FILE_FORMAT_VERSION));
            outputs.push(MergeOutput {
                location,
                rows: rows.clone(),
            });
        }

        let settings = IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        };
        let options = MergeOptions {
            threads: context.threads,
            max_live_writer_bytes: context.max_live_writer_bytes,
            removed_rows: context.removed_rows,
            ..Default::default()
        };
        let sizes = merge_sources_parallel(
            context.operator,
            readers,
            outputs,
            &self.schema,
            settings,
            options,
            context.check_interrupt,
        )
        .map_err(|err| ErrorCode::StorageOther(err.to_string()))?;

        let elapsed_ms = start.elapsed().as_millis() as u64;
        metrics_inc_block_inverted_index_generate_milliseconds(elapsed_ms);
        metrics_inc_block_inverted_index_write_milliseconds(elapsed_ms);
        let mut result = Vec::with_capacity(sizes.len());
        for (location, size) in locations.into_iter().zip(sizes) {
            let total_size = size
                .bundle
                .checked_add(size.siblings)
                .ok_or_else(|| ErrorCode::Internal("inverted index total size overflow"))?;
            metrics_inc_block_inverted_index_write_nums(1);
            metrics_inc_block_inverted_index_write_bytes(total_size);
            result.push(WrittenBlockIndexOutput {
                inverted: vec![WrittenInvertedIndex {
                    index_name: self.name.clone(),
                    index_version: self.version.clone(),
                    location,
                    bundle_size: size.bundle,
                    total_size,
                }],
            });
        }
        Ok(result)
    }

    fn apply_output(&self, block: &mut BlockMeta, output: WrittenBlockIndexOutput) -> Result<()> {
        if output.inverted.len() != 1 {
            return Err(ErrorCode::Internal(
                "unexpected inverted index merge output",
            ));
        }
        let written = output.inverted.into_iter().next().unwrap();
        if written.index_name != self.name || written.index_version != self.version {
            return Err(ErrorCode::Internal(
                "inverted index merge output definition mismatch",
            ));
        }
        let metas = block.inverted_index_metas.get_or_insert_with(Vec::new);
        if metas.iter().any(|meta| meta.index_name == self.name) {
            return Err(ErrorCode::Internal("duplicate merged inverted index"));
        }
        let current_size = block.inverted_index_size.unwrap_or(0);
        let total_size = current_size
            .checked_add(written.total_size)
            .ok_or_else(|| ErrorCode::Internal("inverted index size overflow"))?;
        block.inverted_index_size = Some(total_size);
        metas.push(written.to_block_index_meta());
        metas.sort_unstable_by(|a, b| a.index_name.cmp(&b.index_name));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::types::DataType;
    use databend_storages_common_table_meta::meta::BlockIndexMeta;

    use super::*;
    use crate::io::block_index::BlockIndexSpec;

    #[test]
    fn test_opener_concurrency_bounds() {
        assert_eq!(opener_concurrency(16, 80), 80);
        assert_eq!(opener_concurrency(16, 500), 128);
        assert_eq!(opener_concurrency(16, 10), 10);
        assert_eq!(opener_concurrency(256, 2), 2);
        assert_eq!(opener_concurrency(256, 500), 128);
        assert_eq!(opener_concurrency(1024, 500), 128);
        assert_eq!(opener_concurrency(0, 0), 1);
    }

    #[test]
    fn test_inverted_spec_full_writer_output_is_mergeable() -> Result<()> {
        use databend_common_expression::BlockThresholds;
        use databend_common_expression::DataBlock;
        use databend_common_expression::FromData;
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchema;
        use databend_common_expression::types::StringType;
        use databend_storages_common_index::MergeSourceDirectory;
        use databend_storages_common_table_meta::meta::TableMetaTimestamps;
        use opendal::services::Memory;

        use crate::io::TableMetaLocationGenerator;
        use crate::io::WriteSettings;
        use crate::io::block_index::BlockIndexWriteContext;

        crate::test_utils::init_test_globals()?;
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "content",
            TableDataType::String,
        )]));
        let builder = InvertedIndexBuilder {
            name: "text_idx".into(),
            version: "v1".into(),
            schema: DataSchema::new(vec![DataField::new("content", DataType::String)]),
            options: BTreeMap::new(),
            user_dictionary: None,
        };
        let locations = TableMetaLocationGenerator::new("reuse".into());
        let spec = builder.into_write_spec(BlockThresholds::default(), 0);
        let context = BlockIndexWriteContext {
            func_ctx: Default::default(),
            physical_schema: schema,
            meta_locations: locations,
            table_meta_timestamps: TableMetaTimestamps::new(None, chrono::Duration::hours(1)),
            bloom_location: ("bloom.parquet".into(), 0),
            operator: Operator::new(Memory::default()).unwrap().finish(),
            write_settings: WriteSettings::default(),
        };
        let column = StringType::from_data(vec!["alpha", "beta"]);
        let mut writer = spec.new_writer(context.clone())?;
        writer.write(&DataBlock::new_from_columns(vec![column.clone()]))?;
        let full = writer.finish(0, 0)?;
        let mut writer = spec.new_writer(context.clone())?;
        writer.write(&DataBlock::new_from_columns(vec![column]))?;
        let second = writer.finish(0, 0)?;
        assert_ne!(full.inverted[0].location, second.inverted[0].location);
        for output in [full.inverted, second.inverted] {
            let meta = &output[0];
            let directory = MergeSourceDirectory::open(
                context.operator.clone(),
                meta.location.0.clone(),
                meta.bundle_size,
            )
            .unwrap();
            let index = directory.open_index().unwrap();
            let reader = index.reader().unwrap();
            assert_eq!(reader.searcher().num_docs(), 2);
        }
        Ok(())
    }

    #[test]
    fn test_inverted_spec_merge_capability_admission() -> Result<()> {
        let builder = InvertedIndexBuilder {
            name: "text_idx".into(),
            version: "v1".into(),
            schema: DataSchema::new(vec![DataField::new("content", DataType::String)]),
            options: BTreeMap::new(),
            user_dictionary: None,
        };
        let spec: Box<dyn BlockIndexSpec> =
            Box::new(builder.into_write_spec(BlockThresholds::default(), 0));
        assert!(spec.prepare_merge(&[])?.is_none());
        let mut metas = vec![BlockIndexMeta {
            index_name: "text_idx".into(),
            index_version: "v1".into(),
            location: ("source.index".into(), INVERTED_INDEX_FILE_FORMAT_VERSION),
            size: 128,
        }];
        let prepare = |metas: &[BlockIndexMeta]| {
            spec.prepare_merge(&[
                BlockIndexMergeSource {
                    num_rows: 10,
                    indexes: metas,
                },
                BlockIndexMergeSource {
                    num_rows: 20,
                    indexes: metas,
                },
            ])
        };
        let merge = prepare(&metas)?.unwrap();
        assert_eq!(merge.index_name(), "text_idx");
        assert!(prepare(&[])?.is_none());
        metas[0].index_version = "old".into();
        assert!(prepare(&metas)?.is_none());
        metas[0].index_version = "v1".into();
        metas[0].location.1 = INVERTED_INDEX_FILE_FORMAT_VERSION + 1;
        assert!(prepare(&metas)?.is_none());
        metas[0].location.1 = INVERTED_INDEX_FILE_FORMAT_VERSION;
        metas[0].size = 0;
        assert!(prepare(&metas)?.is_none());
        Ok(())
    }
}
