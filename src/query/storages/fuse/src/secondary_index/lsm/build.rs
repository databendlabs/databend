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

//! Block scanning and the worker-local run builder for incremental refreshes.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::RayonContext;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexId;
use databend_common_sql::DefaultExprBinder;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_session::IndexBuildGuard;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use futures::StreamExt;
use futures::TryStreamExt;
use rayon::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use super::bulk::BulkLoad;
use super::bulk::BulkOutput;
use super::codec::Key;
use super::codec::MAX_KEY;
use super::codec::encode_into;
use super::compaction::Merge;
use super::manifest::Run;
use super::manifest::SstMeta;
use super::sst::Builder;
use super::sst::SST_BYTES;
use crate::FuseTable;
use crate::secondary_index::IndexObject;
use crate::secondary_index::IndexWrite;
use crate::secondary_index::check_index_worker;
use crate::secondary_index::refresh::SecondaryIndexRefresh;
use crate::secondary_index::run_index_task;
use crate::secondary_index::until_aborted;

/// A block of the base table to scan for new keys.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct IndexBlock {
    pub seq: u64,
    pub meta: Arc<BlockMeta>,
}

/// Send workers only the chunks needed to read the indexed column.
/// In a wide table other columns would dominate refresh metadata.
pub(crate) fn index_read_meta(meta: &BlockMeta, column_id: ColumnId) -> BlockMeta {
    let chunk_of = |metas: &HashMap<ColumnId, ColumnMeta>| {
        metas
            .get(&column_id)
            .map(|chunk| HashMap::from([(column_id, chunk.clone())]))
            .unwrap_or_default()
    };
    // A split block keeps its groups, so it is read as one; only a group with the
    // column has a chunk to read.
    let column_groups = meta
        .column_groups
        .iter()
        .map(|group| ColumnGroupFileMeta {
            location: group.location.clone(),
            file_size: group.file_size,
            leaf_column_metas: chunk_of(&group.leaf_column_metas),
            bloom: None,
            compression: group.compression,
        })
        .collect();
    BlockMeta {
        row_count: meta.row_count,
        block_size: meta.block_size,
        file_size: meta.file_size,
        col_stats: meta
            .col_stats
            .get(&column_id)
            .map(|stats| HashMap::from([(column_id, stats.clone())]))
            .unwrap_or_default(),
        col_metas: chunk_of(&meta.col_metas),
        cluster_stats: None,
        partition_stats: None,
        location: meta.location.clone(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        inverted_index_size: None,
        inverted_index_metas: None,
        ngram_filter_index_size: None,
        vector_index_size: None,
        vector_index_location: None,
        vector_index_metas: None,
        spatial_index_size: None,
        spatial_index_location: None,
        spatial_stats: None,
        vector_stats: None,
        packed_vector_stats: None,
        virtual_block_meta: None,
        virtual_path_statistics: None,
        column_groups,
        compression: meta.compression,
        create_on: meta.create_on,
    }
}

#[async_trait::async_trait]
pub trait IndexWorkers: Send + Sync {
    fn nodes(&self) -> usize;
    async fn protect_build(
        &self,
        id: &SecondaryIndexId,
        seq: u64,
    ) -> Result<Arc<dyn IndexBuildGuard>>;
    async fn bulk_load(&self, load: BulkLoad) -> Result<BulkOutput>;
    async fn execute(&self, partition: usize, task: IndexTask) -> Result<IndexTaskResult>;
}

#[derive(Clone, Serialize, Deserialize)]
pub struct IndexTask {
    pub(super) table: TableInfo,
    pub(super) write: IndexWrite,
    pub(super) work: Work,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Work {
    BuildBlocks {
        column_id: u32,
        blocks: Vec<IndexBlock>,
    },
    Merge(Merge),
}

#[derive(Default, Serialize, Deserialize)]
pub struct IndexTaskResult {
    pub(super) files: Vec<SstMeta>,
    pub(super) dropped: u64,
    pub(super) read_bytes: u64,
    pub(super) scan_ms: u64,
    pub(super) build_ms: u64,
    pub io: databend_common_base::runtime::IoStatsSnapshot,
}

/// One base block, compacted into contiguous bytes and offsets.
pub(super) struct Keys {
    pub seq: u64,
    pub bytes: Vec<u8>,
    pub offsets: Vec<u32>,
}

impl Keys {
    #[cfg(test)]
    fn pack(seq: u64, keys: Vec<Key>) -> Result<Self> {
        let mut raw_bytes = Vec::new();
        let mut raw_offsets = Vec::with_capacity(keys.len() + 1);
        raw_offsets.push(0);
        for k in keys {
            raw_bytes.extend(k);
            raw_offsets.push(u32::try_from(raw_bytes.len())?);
        }
        Self::pack_flat(seq, &raw_bytes, &raw_offsets)
    }

    /// Sort and deduplicate keys directly from a flat byte buffer without per-row allocations.
    fn pack_flat(seq: u64, raw_bytes: &[u8], raw_offsets: &[u32]) -> Result<Self> {
        let count = raw_offsets.len().saturating_sub(1);
        let slice = |i: u32| -> &[u8] {
            let i = i as usize;
            &raw_bytes[raw_offsets[i] as usize..raw_offsets[i + 1] as usize]
        };
        let mut order: Vec<u32> = (0..u32::try_from(count)?).collect();
        order.sort_unstable_by(|&a, &b| slice(a).cmp(slice(b)));
        let mut bytes = Vec::with_capacity(raw_bytes.len());
        let mut offsets = Vec::with_capacity(count + 1);
        offsets.push(0);
        let mut prev: Option<&[u8]> = None;
        for idx in order {
            let k = slice(idx);
            if prev == Some(k) {
                continue;
            }
            prev = Some(k);
            bytes.extend_from_slice(k);
            offsets.push(u32::try_from(bytes.len())?);
        }
        // A retained sample or scan batch can outlive the raw block. Do not
        // keep the full row allocation alive for a low-cardinality column.
        if offsets.len() <= count / 2 {
            bytes.shrink_to_fit();
            offsets.shrink_to_fit();
        }
        Ok(Self {
            seq,
            bytes,
            offsets,
        })
    }

    pub(super) fn key(&self, i: usize) -> &[u8] {
        &self.bytes[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    fn bounds(&self, lo: &[u8], hi: &[u8]) -> (usize, usize) {
        let bound = |key: &[u8]| {
            let (mut left, mut right) = (0, self.offsets.len() - 1);
            while left < right {
                let mid = (left + right) / 2;
                if self.key(mid) < key {
                    left = mid + 1;
                } else {
                    right = mid;
                }
            }
            left
        };
        (bound(lo), bound(hi))
    }
}

impl IndexTask {
    pub async fn run(self, ctx: Arc<dyn TableContext>) -> Result<IndexTaskResult> {
        let worker = ctx.clone();
        until_aborted(
            worker.as_ref(),
            run_index_task(async move {
                let version = self.write.version.simple().to_string();
                if !self.table.meta.indexes.values().any(|index| {
                    index.index_type == TableIndexType::Secondary
                        && index.version == version
                        && match &self.work {
                            Work::BuildBlocks { column_id, .. } => index.column_ids == [*column_id],
                            Work::Merge(_) => true,
                        }
                }) {
                    return Err(ErrorCode::RefreshIndexError(
                        "SECONDARY task does not match the table definition",
                    ));
                }
                let catalog = ctx.get_catalog(self.table.catalog()).await?;
                let base_tbl = catalog.get_table_by_info(&self.table)?;
                let table = FuseTable::try_from_table(base_tbl.as_ref())?;
                match self.work {
                    Work::BuildBlocks { column_id, blocks } => {
                        build_blocks_local(ctx, base_tbl, self.write, column_id, blocks).await
                    }
                    Work::Merge(merge) => merge.execute(ctx, table, self.write).await,
                }
            }),
        )
        .await
    }
}

pub(super) async fn scan(
    ctx: Arc<dyn TableContext>,
    base: &FuseTable,
    column_id: u32,
    block: IndexBlock,
) -> Result<Keys> {
    let schema = base.schema();
    let field = schema.field_of_column_id(column_id)?;
    let meta = block.meta;
    let packed = if meta.column_chunk(&column_id).is_none() {
        let missing = match DefaultExprBinder::try_new(ctx.clone())?
            .get_session_independent_missing_scalar(&schema, field)?
        {
            Some(value) => value,
            None if field.default_expr().is_none() => {
                Scalar::default_value(&DataType::from(field.data_type()))
            }
            None => {
                return Err(ErrorCode::RefreshIndexError(format!(
                    "some blocks of table {} do not store column {}, and its default depends on the session; fill the column first, e.g. with UPDATE",
                    base.get_table_info().name,
                    field.name()
                )));
            }
        };
        let mut raw_bytes = Vec::with_capacity(MAX_KEY);
        let mut raw_offsets = vec![0u32];
        encode_into(missing.as_ref(), &mut raw_bytes)?;
        raw_offsets.push(u32::try_from(raw_bytes.len())?);
        Keys::pack_flat(block.seq, &raw_bytes, &raw_offsets)?
    } else {
        let position = schema.index_of(field.name())?;
        let reader = base.create_block_reader(
            ctx.clone(),
            Projection::Columns(vec![position]),
            CachePolicy::READ_ONLY.at_most(ctx.cache_policy()),
        )?;
        let settings = ReadSettings::from_ctx(&ctx)?;
        let files = meta.data_files();
        let read = reader
            .read_files_by_merge_io(&settings, &files, &None)
            .await?;
        let data = reader.deserialize_files(
            meta.row_count as usize,
            &files,
            read.columns_chunks()?,
            &base.get_storage_format(),
        )?;
        ctx.get_scan_progress().incr(&ProgressValues {
            rows: data.num_rows(),
            bytes: data.memory_size(),
        });
        let col = data.get_by_offset(0).to_column();
        let mut raw_bytes = Vec::with_capacity(data.memory_size().min(64 << 20));
        let mut raw_offsets = Vec::with_capacity(col.len() + 1);
        raw_offsets.push(0);
        for value in col.iter() {
            encode_into(value, &mut raw_bytes)?;
            raw_offsets.push(u32::try_from(raw_bytes.len())?);
        }
        Keys::pack_flat(block.seq, &raw_bytes, &raw_offsets)?
    };
    Ok(packed)
}

pub(super) async fn flush(
    ctx: &dyn TableContext,
    builder: &mut Builder,
    table: &FuseTable,
    write: IndexWrite,
    result: &mut IndexTaskResult,
) -> Result<()> {
    write_sst(builder, table, write, &mut result.files, || {
        check_index_worker(ctx)
    })
    .await
}

pub(super) async fn write_sst(
    builder: &mut Builder,
    table: &FuseTable,
    write: IndexWrite,
    files: &mut Vec<SstMeta>,
    check: impl Fn() -> Result<()> + Sync,
) -> Result<()> {
    if builder.is_empty() {
        return Ok(());
    }
    check()?;
    let location = table
        .meta_location_generator()
        .gen_secondary_index_location(write, IndexObject::Posting);
    let (file, data) = std::mem::take(builder).finish(location, &check)?;
    // Encoding can outlive the request. Check again before issuing the PUT.
    check()?;
    table.get_operator().write(&file.location.0, data).await?;
    files.push(file);
    Ok(())
}

pub(super) fn partitions(mut samples: Vec<Key>, parts: usize) -> Vec<(Key, Key)> {
    samples.sort_unstable();
    let mut cuts = vec![vec![]];
    if !samples.is_empty() {
        for i in 1..parts {
            cuts.push(samples[i * samples.len() / parts].clone());
        }
    }
    cuts.push(vec![2]);
    cuts.dedup();
    cuts.windows(2)
        .map(|pair| (pair[0].clone(), pair[1].clone()))
        .collect()
}

/// Estimate deduplicated `Builder` load (`dedup_key_bytes + total_postings * 2`)
/// via a narrow median key-range probe so multi-block refreshes with heavy cross-block
/// key reuse (e.g. after weekly FINAL recluster) do not shatter into tiny SSTs.
fn estimate_dedup_load(columns: &[Keys], samples: &[Key]) -> usize {
    let total_postings: usize = columns
        .iter()
        .map(|c| c.offsets.len().saturating_sub(1))
        .sum();
    let raw_key_bytes: usize = columns.iter().map(|c| c.bytes.len()).sum();
    let fallback = raw_key_bytes.saturating_add(total_postings.saturating_mul(2));
    if columns.len() <= 1 || samples.len() < 128 {
        return fallback;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let mid = sorted.len() / 2;
    let half = (sorted.len() / 1024).max(1);
    let lo = &sorted[mid.saturating_sub(half)];
    let hi = &sorted[(mid + half).min(sorted.len() - 1)];
    if lo >= hi {
        return fallback;
    }
    let mut window_keys: Vec<&[u8]> = Vec::new();
    let mut window_raw_bytes = 0usize;
    for col in columns {
        let (start, end) = col.bounds(lo, hi);
        if start < end {
            window_raw_bytes += (col.offsets[end] - col.offsets[start]) as usize;
            for i in start..end {
                window_keys.push(col.key(i));
            }
        }
    }
    if window_raw_bytes == 0 || window_keys.is_empty() {
        return fallback;
    }
    window_keys.sort_unstable();
    window_keys.dedup();
    let window_dedup_bytes: usize = window_keys.iter().map(|k| k.len()).sum();
    let est_dedup_keys = ((raw_key_bytes as u128) * (window_dedup_bytes as u128)
        / (window_raw_bytes as u128)) as usize;
    est_dedup_keys.saturating_add(total_postings.saturating_mul(2))
}

#[derive(Default)]
pub(crate) struct BuildStats {
    pub scan_base_ms: u64,
    pub build_sst_ms: u64,
}

/// Merge keys in `[lo, hi)` directly from `columns` without copying bytes.
/// `columns` must be sorted in strictly ascending `seq` order.
pub(super) fn merge_range(
    check: impl Fn() -> Result<()>,
    columns: &[Keys],
    lo: &[u8],
    hi: &[u8],
    mut emit: impl FnMut(&[u8], &[u64]),
) -> Result<()> {
    let mut heap = BinaryHeap::new();
    let mut ends = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        let (start, end) = col.bounds(lo, hi);
        ends.push(end);
        if start < end {
            heap.push(Reverse((col.key(start), i, start)));
        }
    }
    let mut seqs = Vec::new();
    let mut processed = 0usize;
    while let Some(Reverse((key, i, row))) = heap.pop() {
        if processed.is_multiple_of(super::MERGE_CHECK_INTERVAL) {
            check()?;
        }
        processed += 1;
        let col = &columns[i];
        seqs.push(col.seq);
        if row + 1 < ends[i] {
            heap.push(Reverse((col.key(row + 1), i, row + 1)));
        }
        if heap.peek().is_none_or(|Reverse((next, _, _))| *next != key) {
            emit(key, &seqs);
            seqs.clear();
        }
    }
    Ok(())
}

fn partitions_bounded(mut samples: Vec<Key>, lo: Key, hi: Key, parts: usize) -> Vec<(Key, Key)> {
    samples.sort_unstable();
    let mut cuts = vec![lo];
    if !samples.is_empty() {
        for i in 1..parts {
            let k = &samples[i * samples.len() / parts];
            if *k > cuts[0] && *k < hi {
                cuts.push(k.clone());
            }
        }
    }
    cuts.push(hi);
    cuts.dedup();
    cuts.windows(2)
        .map(|pair| (pair[0].clone(), pair[1].clone()))
        .collect()
}

async fn build_blocks_local(
    ctx: Arc<dyn TableContext>,
    base_tbl: Arc<dyn Table>,
    write: IndexWrite,
    column_id: u32,
    blocks: Vec<IndexBlock>,
) -> Result<IndexTaskResult> {
    let scan_start = Instant::now();
    let threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let scan_conc = (threads * 2).min(64);
    let mut scans = futures::stream::iter(blocks)
        .map(|block| {
            let ctx = ctx.clone();
            let base_tbl = base_tbl.clone();
            run_index_task(async move {
                let base = FuseTable::try_from_table(base_tbl.as_ref())?;
                scan(ctx, base, column_id, block).await
            })
        })
        .buffer_unordered(scan_conc);
    let mut columns = Vec::new();
    let mut samples = Vec::new();
    let mut bytes = 0usize;
    let mut total_postings = 0usize;
    while let Some(col) = scans.try_next().await? {
        check_index_worker(ctx.as_ref())?;
        let len = col.offsets.len().saturating_sub(1);
        if len == 0 {
            continue;
        }
        for i in (0..len).step_by(len.div_ceil(256)) {
            samples.push(col.key(i).to_vec());
        }
        bytes += col.bytes.len();
        total_postings += len;
        columns.push(col);
    }
    let scan_ms = scan_start.elapsed().as_millis() as u64;
    let build_start = Instant::now();
    if columns.is_empty() {
        return Ok(IndexTaskResult {
            scan_ms,
            ..Default::default()
        });
    }
    // `buffer_unordered` finishes scans out of order; restore strict seq order
    // so heap tie-breaking emits sorted, distinct posting sequences.
    columns.sort_unstable_by_key(|c| c.seq);

    let est_load = estimate_dedup_load(&columns, &samples);
    let sst_parts = if est_load < SST_BYTES && bytes < 2 * SST_BYTES {
        1
    } else {
        est_load
            .div_ceil(SST_BYTES + SST_BYTES / 2)
            .max(bytes.div_ceil(512 << 20))
            .max(1)
    };
    let sub_per_sst = if total_postings >= 500_000 && sst_parts < threads {
        (threads / sst_parts).clamp(1, 8)
    } else {
        1
    };

    let sst_ranges = partitions(samples.clone(), sst_parts);
    let columns = Arc::new(columns);
    let samples = Arc::new(samples);
    let write_conc = threads.clamp(1, 12);
    let mut writes = futures::stream::iter(sst_ranges)
        .map(|(lo, hi)| {
            let ctx = ctx.clone();
            let columns = columns.clone();
            let samples = samples.clone();
            let base_tbl = base_tbl.clone();
            run_index_task(async move {
                check_index_worker(ctx.as_ref())?;
                let table = FuseTable::try_from_table(base_tbl.as_ref())?;
                let sub_ranges = if sub_per_sst > 1 {
                    let sub_samples: Vec<Key> = samples
                        .iter()
                        .filter(|k| k.as_slice() >= lo.as_slice() && k.as_slice() < hi.as_slice())
                        .cloned()
                        .collect();
                    partitions_bounded(sub_samples, lo, hi, sub_per_sst)
                } else {
                    vec![(lo, hi)]
                };
                let merge = |(lo, hi): &(Key, Key)| {
                    let mut finished = Vec::new();
                    let mut builder = Builder::default();
                    merge_range(
                        || check_index_worker(ctx.as_ref()),
                        &columns,
                        lo,
                        hi,
                        |key, seqs| {
                            builder.push(key, seqs, false);
                            if builder.full() {
                                finished.push(std::mem::take(&mut builder));
                            }
                        },
                    )?;
                    if !builder.is_empty() {
                        finished.push(builder);
                    }
                    Ok::<_, ErrorCode>(finished)
                };
                let builders = if sub_ranges.len() > 1 {
                    let worker = RayonContext::capture();
                    sub_ranges
                        .par_iter()
                        .map(|range| worker.run(|| merge(range)))
                        .collect::<Result<Vec<_>>>()?
                } else {
                    vec![merge(&sub_ranges[0])?]
                };
                // Pack ordered disjoint sub-builders into full SSTs without
                // exceeding `2 * SST_BYTES` per SST.
                let mut packed = Vec::new();
                let mut cur = Builder::default();
                for b in builders.into_iter().flatten() {
                    if !cur.is_empty()
                        && cur.estimated_bytes() + b.estimated_bytes() >= 2 * SST_BYTES
                    {
                        packed.push(std::mem::take(&mut cur));
                    }
                    cur.append_sorted(b);
                }
                if !cur.is_empty() {
                    packed.push(cur);
                }
                let mut res = IndexTaskResult::default();
                for mut b in packed {
                    flush(ctx.as_ref(), &mut b, table, write, &mut res).await?;
                }
                Ok::<_, ErrorCode>(res.files)
            })
        })
        .buffer_unordered(write_conc);

    let mut files = Vec::new();
    while let Some(part_files) = writes.try_next().await? {
        files.extend(part_files);
    }
    let build_ms = build_start.elapsed().as_millis() as u64;
    Ok(IndexTaskResult {
        files,
        scan_ms,
        build_ms,
        ..Default::default()
    })
}

const LOCAL_MAX_BLOCKS: usize = 512;
const LOCAL_MAX_COL_BYTES: u64 = 1280 << 20;
const CHUNK_MAX_BLOCKS: usize = 800;
const CHUNK_MAX_COL_BYTES: u64 = 768 << 20;

fn chunk_blocks(blocks: Vec<IndexBlock>, column_id: u32, nodes: usize) -> Vec<Vec<IndexBlock>> {
    let total_blocks = blocks.len();
    let total_bytes: u64 = blocks
        .iter()
        .map(|b| {
            b.meta
                .column_chunk(&column_id)
                .map_or(0, |c| c.meta.offset_length().1)
        })
        .sum();
    let by_blocks = total_blocks.div_ceil(CHUNK_MAX_BLOCKS);
    let by_bytes = (total_bytes.div_ceil(CHUNK_MAX_COL_BYTES) as usize).max(1);
    let num_chunks = nodes.max(by_blocks).max(by_bytes).min(total_blocks).max(1);
    let base_len = total_blocks / num_chunks;
    let extra = total_blocks % num_chunks;
    let mut iter = blocks.into_iter();
    let mut chunks = Vec::with_capacity(num_chunks);
    for i in 0..num_chunks {
        let take = base_len + usize::from(i < extra);
        let chunk: Vec<IndexBlock> = iter.by_ref().take(take).collect();
        if !chunk.is_empty() {
            chunks.push(chunk);
        }
    }
    chunks
}

impl SecondaryIndexRefresh {
    pub(crate) async fn build_incremental(
        &self,
        ctx: Arc<dyn TableContext>,
        workers: &dyn IndexWorkers,
        blocks: Vec<IndexBlock>,
        created: &mut Vec<String>,
    ) -> Result<(Vec<Run>, BuildStats)> {
        if blocks.is_empty() {
            return Ok((Vec::new(), BuildStats::default()));
        }
        let col_id = self.field().column_id();
        let total_col_bytes: u64 = blocks
            .iter()
            .map(|b| {
                b.meta
                    .column_chunk(&col_id)
                    .map_or(0, |c| c.meta.offset_length().1)
            })
            .sum();
        let nodes = workers.nodes().max(1);
        if nodes == 1
            || (blocks.len() <= LOCAL_MAX_BLOCKS && total_col_bytes <= LOCAL_MAX_COL_BYTES)
        {
            let res =
                build_blocks_local(ctx, self.base_table(), self.write(), col_id, blocks).await?;
            created.extend(res.files.iter().map(|file| file.location.0.clone()));
            let stats = BuildStats {
                scan_base_ms: res.scan_ms,
                build_sst_ms: res.build_ms,
            };
            let runs = if res.files.is_empty() {
                Vec::new()
            } else {
                vec![Run::new(0, res.files)?]
            };
            return Ok((runs, stats));
        }

        // Distributed worker-local build: each worker scans its bounded block
        // shard, builds disjoint sorted SSTs directly to S3, and returns only
        // compact `SstMeta` handles—zero key payloads cross Flight or accumulate
        // on the coordinator.
        let wall = Instant::now();
        let chunks = chunk_blocks(blocks, col_id, nodes);
        let mut results = futures::stream::iter(chunks.into_iter().enumerate())
            .map(|(i, chunk)| {
                workers.execute(i, IndexTask {
                    table: self.base().get_table_info().clone(),
                    write: self.write(),
                    work: Work::BuildBlocks {
                        column_id: col_id,
                        blocks: chunk,
                    },
                })
            })
            .buffer_unordered(nodes);
        let mut runs = Vec::new();
        let mut max_scan = 0u64;
        let mut max_build = 0u64;
        while let Some(res) = results.try_next().await? {
            max_scan = max_scan.max(res.scan_ms);
            max_build = max_build.max(res.build_ms);
            if !res.files.is_empty() {
                created.extend(res.files.iter().map(|file| file.location.0.clone()));
                runs.push(Run::new(0, res.files)?);
            }
        }
        let elapsed = wall.elapsed().as_millis() as u64;
        let stats = BuildStats {
            scan_base_ms: max_scan.min(elapsed),
            build_sst_ms: max_build.min(elapsed.saturating_sub(max_scan.min(elapsed))),
        };
        Ok((runs, stats))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::NumberScalar;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;
    use uuid::Uuid;

    use super::*;
    use crate::secondary_index::index_block_id;

    fn chunk(offset: u64) -> ColumnMeta {
        ColumnMeta::Parquet(SingleColumnMeta::new(offset, 10, 100))
    }

    fn block(col_metas: HashMap<ColumnId, ColumnMeta>) -> BlockMeta {
        let stats = (0..3)
            .map(|id| {
                let value = Scalar::Number(NumberScalar::Int32(1));
                (id, ColumnStatistics::new(value.clone(), value, 0, 4, None))
            })
            .collect();
        BlockMeta::new(
            100,
            400,
            300,
            stats,
            col_metas,
            None,
            ("1/2/_b/a.parquet".to_string(), 0),
            Some(("1/2/_i_b_v2/a.parquet".to_string(), 0)),
            10,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        )
    }

    #[test]
    fn test_index_read_meta_keeps_the_indexed_chunk() {
        let meta = block((0..3).map(|id| (id, chunk(id as u64 * 10))).collect());
        let slim = index_read_meta(&meta, 1);
        assert_eq!(slim.col_stats.len(), 1);
        assert_eq!(slim.col_stats[&1], meta.col_stats[&1]);
        assert_eq!(slim.col_metas.len(), 1);
        assert_eq!(slim.column_meta(&1), meta.column_meta(&1));
        assert_eq!(slim.row_count, meta.row_count);
        assert_eq!(slim.location, meta.location);
        assert_eq!(slim.bloom_filter_index_location, None);

        // A split block: the chunk is in the second group, which stays where it is.
        let mut meta = block(HashMap::new());
        meta.column_groups = (0..2)
            .map(|group| ColumnGroupFileMeta {
                location: (format!("1/2/_b/{group:032x}_v2.parquet"), 0),
                file_size: 30,
                leaf_column_metas: HashMap::from([(group, chunk(0)), (group + 2, chunk(10))]),
                bloom: None,
                compression: Compression::Zstd,
            })
            .collect();
        let slim = index_read_meta(&meta, 1);
        assert!(slim.is_split());
        let chunk = slim.column_chunk(&1).unwrap();
        assert_eq!(chunk.location, meta.column_groups[1].location.0);
        let indexed = Some(Uuid::from_u128(1));
        assert_eq!(index_block_id(&slim, 1, true).unwrap(), indexed);
        meta.column_groups[0].location.0 = format!("1/2/_b/{:032x}_v2.parquet", 2);
        assert_eq!(index_block_id(&meta, 1, true).unwrap(), indexed);
        meta.column_groups[1].location.0 = format!("1/2/_b/{:032x}_v2.parquet", 3);
        assert_ne!(index_block_id(&meta, 1, true).unwrap(), indexed);
        assert_eq!(index_block_id(&meta, 4, true).unwrap(), None);
        let files = slim.data_files();
        assert_eq!(files.len(), 2);
        assert!(files[0].col_metas.is_empty());
        assert_eq!(files[1].col_metas.len(), 1);
        assert!(slim.column_chunk(&3).is_none());
    }

    #[test]
    fn partitions_assign_each_distinct_key_once() -> Result<()> {
        let keys = vec![vec![0], vec![1, 0], vec![1, 0, 0], vec![1, 1, 0]];
        let col = Keys::pack(
            1 << 35,
            keys.iter().chain(keys.iter().rev()).cloned().collect(),
        )?;
        let mut received = Vec::new();
        for (lo, hi) in partitions(keys.clone(), 2) {
            let (start, end) = col.bounds(&lo, &hi);
            received.extend((start..end).map(|i| col.key(i).to_vec()));
        }
        assert_eq!(keys, received);
        Ok(())
    }
}
