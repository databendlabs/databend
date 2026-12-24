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

//! The layout model of a vector recluster, trained once on a sample of all its
//! input blocks and given to every task (`SharedVectorLayout::with_model`). The
//! first rows a task reads come from one or two of its blocks: once the table is
//! clustered, they cover a small region of the vector space, and a model trained on
//! them would lay out the other regions with few leaves.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::EncodedVectorLayoutModel;
use databend_storages_common_index::VectorLayoutModel;
use databend_storages_common_index::for_each_vector_row;
use databend_storages_common_index::is_layout_point;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::table::VECTOR_REFINE_PAGE_ROWS;
use log::info;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::io::SegmentsIO;
use crate::io::read::VectorIndexIdentity;
use crate::io::read::sample_fp16_rows;
use crate::operations::ReclusterFinalCarry;
use crate::operations::SharedVectorLayout;
use crate::statistics::VectorClusterInfo;

/// Sampled rows per leaf of the model, at least `MIN_SAMPLE_ROWS` and at most
/// `MAX_SAMPLE_BYTES` of f32 vectors in all: a split needs a few rows on each side.
const SAMPLE_ROWS_PER_LEAF: usize = 8;
const MIN_SAMPLE_ROWS: usize = 16_384;
const MAX_SAMPLE_BYTES: usize = 256 * 1024 * 1024;
/// Rows taken from each FP16 page read: the rows of a page are close, so a sample
/// over more pages covers more of the block for the same rows.
const SAMPLE_ROWS_PER_PAGE: usize = 16;

/// Rows of the training sample of a model of `leaf_budget` leaves of
/// `dimension`-dimensional vectors.
fn sample_rows(dimension: usize, leaf_budget: usize) -> usize {
    let max_rows = (MAX_SAMPLE_BYTES / (dimension.max(1) * std::mem::size_of::<f32>())).max(1);
    leaf_budget
        .saturating_mul(SAMPLE_ROWS_PER_LEAF)
        .max(MIN_SAMPLE_ROWS)
        .min(max_rows)
}

/// The rows to sample of each block: `target` rows in all, or all rows if fewer,
/// in proportion to the rows of the blocks. A block takes the sample rows that fall
/// in its range of the cumulative rows, so the quotas sum to the target, however
/// many blocks there are, and none exceeds the rows of its block; a block of fewer
/// than `total / target` rows may take none.
fn block_quotas(rows: &[u64], target: usize) -> Vec<usize> {
    let total: u128 = rows.iter().map(|&rows| rows as u128).sum();
    if total == 0 {
        return vec![0; rows.len()];
    }
    let target = (target as u128).min(total);
    let mut before = 0;
    rows.iter()
        .map(|&rows| {
            let start = target * before / total;
            before += rows as u128;
            (target * before / total - start) as usize
        })
        .collect()
}

fn encode_layout(model: Option<Arc<VectorLayoutModel>>) -> Option<Arc<Vec<u8>>> {
    model.map(|model| EncodedVectorLayoutModel::encode(&model).0)
}

/// The cluster key a layout model is trained for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct VectorLayoutKey {
    cluster_key_id: u32,
    column_id: ColumnId,
    dimension: usize,
    distance: VectorDistanceType,
}

/// The encoded layout model of a vector full pass, and the cluster key it lays rows
/// out by: after an `ALTER TABLE ... CLUSTER BY` between rounds, the next round
/// trains another.
#[derive(Clone, Debug)]
pub(crate) struct VectorFullPassLayout {
    key: VectorLayoutKey,
    model: Option<Arc<Vec<u8>>>,
}

/// `count` evenly spaced positions among `len`, centered in their intervals.
fn evenly_spaced(len: usize, count: usize) -> impl Iterator<Item = usize> {
    let count = count.min(len);
    (0..count).map(move |i| (2 * i + 1) * len / (2 * count))
}

impl FuseTable {
    /// The encoded layout model of the tasks of a vector recluster. The full pass of a
    /// RECLUSTER FINAL trains one model in its first round, on all its blocks, and
    /// keeps it in `carry` for its later rounds; other rounds train on the blocks of
    /// their tasks, `task_blocks`.
    #[async_backtrace::framed]
    pub(crate) async fn vector_recluster_layout(
        &self,
        ctx: Arc<dyn TableContext>,
        info: &VectorClusterInfo,
        carry: &mut ReclusterFinalCarry,
        snapshot: &TableSnapshot,
        task_blocks: &[Arc<BlockMeta>],
    ) -> Result<Option<Arc<Vec<u8>>>> {
        let Some(full_pass) = carry.vector_full_pass.clone() else {
            let model = self
                .train_vector_recluster_layout(ctx, info, task_blocks)
                .await?;
            return Ok(encode_layout(model));
        };
        let key = VectorLayoutKey {
            cluster_key_id: carry.cluster_key_id,
            column_id: info.column_id,
            dimension: info.dimension,
            distance: info.distance_type,
        };
        if let Some(layout) = &carry.vector_full_pass_layout
            && layout.key == key
        {
            return Ok(layout.model.clone());
        }
        let blocks = self
            .snapshot_blocks_in(ctx.clone(), snapshot, &full_pass)
            .await?;
        let model = encode_layout(
            self.train_vector_recluster_layout(ctx, info, &blocks)
                .await?,
        );
        carry.vector_full_pass_layout = Some(VectorFullPassLayout {
            key,
            model: model.clone(),
        });
        Ok(model)
    }

    /// The blocks of `snapshot` at `locations`.
    async fn snapshot_blocks_in(
        &self,
        ctx: Arc<dyn TableContext>,
        snapshot: &TableSnapshot,
        locations: &HashSet<String>,
    ) -> Result<Vec<Arc<BlockMeta>>> {
        let chunk_size = (ctx.get_settings().get_max_threads()? as usize * 4).max(1);
        let segments_io = SegmentsIO::create(ctx, self.get_operator(), self.schema());
        let mut blocks = Vec::with_capacity(locations.len());
        for chunk in snapshot.segments.chunks(chunk_size) {
            for segment in segments_io
                .read_segments::<SegmentInfo>(chunk, CachePolicy::DEFAULT)
                .await?
            {
                blocks.extend(
                    segment?
                        .blocks
                        .into_iter()
                        .filter(|block| locations.contains(&block.location.0)),
                );
            }
        }
        Ok(blocks)
    }

    /// The layout model of a recluster of `blocks`, trained on a sample of all of
    /// them, sized for their rows; `None` without a vector cluster key column of
    /// `info` or without rows. Each block gives rows in proportion to its rows:
    /// evenly spaced FP16 pages of its vector index when it has them, evenly spaced
    /// rows of its vector column otherwise.
    #[async_backtrace::framed]
    pub(crate) async fn train_vector_recluster_layout(
        &self,
        ctx: Arc<dyn TableContext>,
        info: &VectorClusterInfo,
        blocks: &[Arc<BlockMeta>],
    ) -> Result<Option<Arc<VectorLayoutModel>>> {
        let start = Instant::now();
        let rows: Vec<u64> = blocks.iter().map(|block| block.row_count).collect();
        let total_rows: u64 = rows.iter().sum();
        if total_rows == 0 {
            return Ok(None);
        }
        let total_bytes: u64 = blocks.iter().map(|block| block.block_size).sum();
        let total_compressed: u64 = blocks.iter().map(|block| block.file_size).sum();
        let (rows_per_block, _) = self.get_block_thresholds().calc_rows_for_recluster(
            total_rows as usize,
            (total_bytes as usize).max(1),
            (total_compressed as usize).max(1),
        );
        let leaf_budget = SharedVectorLayout::leaf_budget(rows_per_block);
        let target = sample_rows(info.dimension, leaf_budget);
        let quotas = block_quotas(&rows, target);

        let identities: Arc<Vec<VectorIndexIdentity>> = Arc::new(
            self.table_info
                .meta
                .indexes
                .values()
                .filter(|index| {
                    index.index_type == TableIndexType::Vector
                        && index.column_ids.contains(&info.column_id)
                })
                .map(|index| VectorIndexIdentity {
                    name: index.name.clone(),
                    version: index.version.clone(),
                    column_id: info.column_id,
                })
                .collect(),
        );
        let schema = self.schema_with_stream();
        let column_index = schema
            .fields()
            .iter()
            .position(|field| field.column_id() == info.column_id);
        let column_reader = match column_index {
            Some(index) => Some(self.create_block_reader(
                ctx.clone(),
                Projection::Columns(vec![index]),
                ctx.cache_policy(),
            )?),
            None => None,
        };
        let operator = self.get_operator();
        let settings = ReadSettings::from_ctx(&ctx)?;
        let policy = ctx.cache_policy();
        let storage_format = self.get_storage_format();
        let (dimension, distance) = (info.dimension, info.distance_type);
        // The sample of all blocks, which each block's task appends to as it ends: no
        // more than its quota, so the sample is bounded by `target`, and the samples
        // of only the blocks being read are held besides it.
        let quota_rows: usize = quotas.iter().sum();
        let merged = Arc::new(Mutex::new(Vec::with_capacity(
            quota_rows.saturating_mul(dimension),
        )));

        // Collected before `await`: an iterator of closures over references, kept in
        // the future, fails its `Send` check (rust-lang/rust#100013).
        let futures: Vec<_> = blocks
            .iter()
            .zip(quotas)
            .filter(|(_, quota)| *quota > 0)
            .map(|(block, quota)| {
                let block = block.clone();
                let identities = identities.clone();
                let column_reader = column_reader.clone();
                let operator = operator.clone();
                let storage_format = storage_format.clone();
                let merged = merged.clone();
                let append = move |mut samples: Vec<f32>| {
                    samples.truncate(quota.saturating_mul(dimension));
                    let mut merged = merged.lock();
                    for point in samples.chunks_exact(dimension) {
                        if is_layout_point(point, distance) {
                            merged.extend_from_slice(point);
                        }
                    }
                };
                async move {
                    let row_count = block.row_count as usize;
                    for identity in identities.iter() {
                        let Some(location) =
                            block.vector_index_file(&identity.name, &identity.version)
                        else {
                            continue;
                        };
                        let pages = row_count
                            .div_ceil(VECTOR_REFINE_PAGE_ROWS)
                            .min(quota.div_ceil(SAMPLE_ROWS_PER_PAGE));
                        let rows_per_page = quota.div_ceil(pages.max(1));
                        if let Some(samples) = sample_fp16_rows(
                            &operator,
                            &settings,
                            &location,
                            identity,
                            row_count,
                            policy,
                            pages,
                            rows_per_page,
                        )
                        .await?
                        {
                            append(samples);
                            return Ok(true);
                        }
                    }
                    // No FP16 data: evenly spaced rows of the vector column.
                    let Some(reader) = column_reader else {
                        return Ok(false);
                    };
                    let data = reader
                        .read_by_meta(&settings, &block, &storage_format)
                        .await?;
                    let column = data.get_by_offset(0).to_column();
                    let mut wanted = evenly_spaced(row_count, quota).peekable();
                    let mut samples = Vec::with_capacity(quota * dimension);
                    let mut row = 0;
                    for_each_vector_row(&column, dimension, |point| {
                        if wanted.peek() == Some(&row) {
                            wanted.next();
                            if let Some(point) = point {
                                samples.extend(point.iter().map(|value| value.0));
                            }
                        }
                        row += 1;
                        wanted.peek().is_some()
                    })?;
                    append(samples);
                    Ok::<_, databend_common_exception::ErrorCode>(false)
                }
            })
            .collect();
        let threads = ctx.get_settings().get_max_threads()? as usize;
        let sampled = execute_futures_in_parallel(
            futures,
            threads.max(1),
            threads.max(1) * 2,
            "recluster-vector-sample-worker".to_owned(),
        )
        .await?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;

        let fp16_blocks = sampled.iter().filter(|fp16| **fp16).count();
        let column_blocks = sampled.len() - fp16_blocks;
        let samples = std::mem::take(&mut *merged.lock());
        let sample_rows = samples.len() / dimension.max(1);
        if sample_rows == 0 {
            return Ok(None);
        }
        // Training is CPU work, and a recluster may run on `GlobalIORuntime` (the table
        // hook of a write): it gets a runtime of its own.
        let runtime = Runtime::with_worker_threads(1, Some("recluster-vector-layout".to_owned()))?;
        let task = runtime.spawn(async move {
            VectorLayoutModel::train(samples, dimension, distance, leaf_budget)
        });
        let model = Runtime::try_join_all([task])
            .await?
            .pop()
            .expect("one training task")?;
        info!(
            "Vector recluster layout model trained: blocks={}, rows={total_rows}, fp16_blocks={fp16_blocks}, column_blocks={column_blocks}, sample_rows={sample_rows}, leaf_budget={leaf_budget}, leaves={}, elapsed_ms={}",
            blocks.len(),
            model.leaf_count(),
            start.elapsed().as_millis()
        );
        Ok(Some(Arc::new(model)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_rows_follow_the_leaves_and_the_byte_cap() {
        assert_eq!(sample_rows(768, 16), MIN_SAMPLE_ROWS);
        assert_eq!(sample_rows(768, 4096), 4096 * SAMPLE_ROWS_PER_LEAF);
        // 256 MiB of 4096-dimensional f32 vectors.
        assert_eq!(sample_rows(4096, 4096), 16_384);
        assert_eq!(sample_rows(1 << 30, 4096), 1);
    }

    #[test]
    fn quotas_follow_the_rows_of_the_blocks() {
        assert_eq!(block_quotas(&[100, 300, 0], 40), vec![10, 30, 0]);
        // A block below its share of one sample row may take none.
        assert_eq!(block_quotas(&[1, 1000], 10), vec![0, 10]);
        // At most all rows.
        assert_eq!(block_quotas(&[5, 5], 100), vec![5, 5]);
        assert_eq!(block_quotas(&[0, 0], 10), vec![0, 0]);
        assert_eq!(block_quotas(&[], 10), Vec::<usize>::new());
    }

    /// More blocks than sample rows: the quotas still sum to the target.
    #[test]
    fn quotas_keep_the_target_over_many_blocks() {
        let rows = vec![100; 32_768];
        let quotas = block_quotas(&rows, 16_384);
        assert_eq!(quotas.iter().sum::<usize>(), 16_384);
        assert!(quotas.iter().all(|&quota| quota <= 1));
        let rows = [7, 1, 1_000_000, 3, 0, 250];
        for target in [1, 10, 999, 1_000_261, 2_000_000] {
            let quotas = block_quotas(&rows, target);
            let total: u64 = rows.iter().sum();
            assert_eq!(
                quotas.iter().sum::<usize>() as u64,
                (target as u64).min(total)
            );
            assert!(
                quotas
                    .iter()
                    .zip(rows)
                    .all(|(&quota, rows)| quota as u64 <= rows)
            );
        }
    }

    #[test]
    fn positions_spread_over_the_rows() {
        assert_eq!(evenly_spaced(10, 2).collect::<Vec<_>>(), vec![2, 7]);
        assert_eq!(evenly_spaced(3, 5).collect::<Vec<_>>(), vec![0, 1, 2]);
        assert_eq!(evenly_spaced(100, 0).count(), 0);
    }
}
