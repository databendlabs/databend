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
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader;
use futures::StreamExt;
use futures::TryStreamExt;
use parking_lot::Mutex;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use super::super::build::IndexBlock;
use super::super::build::Keys;
use super::super::build::scan;
use super::super::codec::Key;
use super::super::codec::MAX_KEY;
use super::super::codec::encode;
use super::super::codec::widen;
use super::super::sst::SST_BYTES;
use super::BulkLayout;
use super::BulkLoad;
use super::scan::pack;
use crate::FuseTable;
use crate::operations::current_node_memory_budget;
use crate::secondary_index::check_index_aborting;
use crate::secondary_index::run_index_task;

const SAMPLE_BLOCKS: usize = 192;
const SAMPLE_KEYS: usize = 65_536;

pub(super) enum Replay {
    Memory(DataBlock),
    Spill(Box<dyn FnOnce() -> Result<DataBlock> + Send>),
}

#[derive(Clone, Serialize, Deserialize)]
pub struct BulkPlan {
    pub layout: Arc<BulkLayout>,
    pub(super) shards: HashMap<String, Arc<Vec<IndexBlock>>>,
    // Only the coordinator scans the sample. Its local fragment is built
    // in-process, so no retained posting payload goes into a Flight plan.
    #[serde(skip)]
    pub(super) replay: Arc<Mutex<Vec<Replay>>>,
}

impl std::fmt::Debug for BulkPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BulkPlan")
            .field("layout", &self.layout)
            .finish_non_exhaustive()
    }
}

impl BulkPlan {
    pub fn retain_worker(&mut self, node: &str) {
        self.shards.retain(|id, _| id == node);
    }
}

fn bytes(block: &IndexBlock, column: u32) -> u64 {
    block
        .meta
        .column_chunk(&column)
        .map_or(0, |c| c.meta.offset_length().1)
}

fn bounds(block: &IndexBlock, column: u32) -> Option<(Key, Key)> {
    let stats = block.meta.col_stats.get(&column)?;
    block.meta.column_chunk(&column)?;
    if stats.null_count == block.meta.row_count {
        return Some((vec![0], vec![0]));
    }
    if stats.min.is_null() || stats.max.is_null() {
        return None;
    }
    let lo = if stats.null_count > 0 {
        vec![0]
    } else {
        widen(encode(stats.min.as_ref()).ok()?, true)
    };
    let hi = widen(encode(stats.max.as_ref()).ok()?, false);
    (lo <= hi).then_some((lo, hi))
}

/// Only cut between strictly disjoint connected components of closed
/// intervals. If a large component would serialize the build, sample it.
fn clustered(blocks: &[IndexBlock], column: u32, parts: usize) -> Option<Vec<Key>> {
    let mut ranges = blocks
        .iter()
        .map(|b| {
            let (lo, hi) = bounds(b, column)?;
            Some((lo, hi, b.meta.row_count))
        })
        .collect::<Option<Vec<_>>>()?;
    ranges.sort_unstable();
    let mut groups: Vec<(Key, Key, u64)> = Vec::new();
    for (lo, hi, rows) in ranges {
        if let Some(last) = groups.last_mut()
            && lo <= last.1
        {
            last.1 = std::mem::take(&mut last.1).max(hi);
            last.2 += rows;
        } else {
            groups.push((lo, hi, rows));
        }
    }
    let total = groups.iter().map(|g| g.2).sum::<u64>();
    if groups.len() < parts {
        return None;
    }
    let target = total.div_ceil(parts as u64);
    let mut cuts = Vec::new();
    let mut done = 0;
    let mut start = 0;
    for (i, (lo, _, rows)) in groups.iter().enumerate() {
        // Prefer the gap closest to each quantile, leaving at least one
        // connected component for every remaining range.
        if done > start
            && cuts.len() + 1 < parts
            && (done + rows / 2 >= target * (cuts.len() as u64 + 1)
                || groups.len() - i == parts - cuts.len() - 1)
        {
            cuts.push(lo.clone());
            start = done;
        }
        done += rows;
        if done - start > target + target / 2 {
            return None;
        }
    }
    Some(cuts)
}

fn weighted_cuts(mut samples: Vec<(Key, u64)>, parts: usize) -> Vec<Key> {
    samples.sort_unstable();
    let total: u128 = samples.iter().map(|s| s.1 as u128).sum();
    let mut cuts = Vec::new();
    let mut weight = 0;
    let mut next = 1;
    for (key, w) in &samples {
        while next < parts && weight * parts as u128 >= total * next as u128 {
            if key != &samples[0].0 && cuts.last() != Some(key) {
                cuts.push(key.clone());
            }
            next += 1;
        }
        weight += *w as u128;
    }
    cuts
}

// Uniform sample without replacement within a block. Each retained key represents D/k
// postings and its encoded width, corrected for the block's stratum size.
fn sample_keys(keys: &Keys, limit: usize, stratum: usize, samples: &mut Vec<(Key, u64)>) {
    let n = keys.offsets.len() - 1;
    let k = limit.min(n);
    let mut rng = SmallRng::from_entropy();
    for i in rand::seq::index::sample(&mut rng, n, k).iter() {
        let key = keys.key(i);
        let weight = (n as u128 * stratum as u128 * (key.len() + 8) as u128 * 1024) / k as u128;
        samples.push((key.to_vec(), weight.min(u64::MAX as u128) as u64));
    }
}

impl BulkLoad {
    pub async fn plan(
        mut self,
        ctx: Arc<dyn TableContext>,
        spiller: &impl SortSpiller,
    ) -> Result<BulkPlan> {
        let cluster = ctx.get_cluster();
        let column = self.column_id;
        let count = self.blocks.len() as u64;
        let first = self.blocks[0].seq;
        let budget = current_node_memory_budget(&ctx, 60, 1)?;
        let input: u64 = self.blocks.iter().map(|b| bytes(b, column)).sum();
        let rows: u64 = self.blocks.iter().map(|b| b.meta.row_count).sum();
        let estimated = input.max(rows.saturating_mul(16));
        let parts = (estimated.div_ceil(SST_BYTES as u64) as usize)
            .max((estimated as usize).div_ceil((budget / 2).max(1)))
            .min(cluster.nodes.len())
            .min(self.blocks.len())
            .max(1);
        let mut nodes = vec![cluster.local_id.clone()];
        if parts > 1 {
            nodes.extend(
                cluster
                    .nodes
                    .iter()
                    .filter(|n| n.id != cluster.local_id)
                    .map(|n| n.id.clone()),
            );
        }
        let mut replay = Vec::new();
        let (cuts, shuffle) = if parts == 1 {
            (vec![], false)
        } else if let Some(cuts) = clustered(&self.blocks, column, parts) {
            (cuts, false)
        } else {
            let samples = self.sample(&ctx, spiller, budget, &mut replay).await?;
            (weighted_cuts(samples, parts), true)
        };
        let layout = BulkLayout {
            attempt: Uuid::new_v4(),
            table: self.table.get_table_info().clone(),
            write: self.write,
            column_id: column,
            nodes,
            cuts,
            first,
            count,
            shuffle,
        };
        let mut shards = vec![Vec::new(); layout.nodes.len()];
        // The coordinator has already read the sample. Prefer local writes
        // without pinning a whole hot range's scan to one worker.
        let mut loads = vec![0; shards.len()];
        loads[0] = rows - self.blocks.iter().map(|b| b.meta.row_count).sum::<u64>();
        let target = rows.div_ceil(shards.len() as u64);
        for block in self.blocks {
            let direct = if parts == 1 {
                Some(0)
            } else {
                bounds(&block, column).and_then(|(lo, hi)| {
                    let owner = layout.owner(&lo);
                    (layout.owner(&hi) == owner).then_some(owner)
                })
            };
            let worker = direct
                .filter(|&i| !shuffle || loads[i] < target)
                .unwrap_or_else(|| loads.iter().enumerate().min_by_key(|(_, n)| *n).unwrap().0);
            loads[worker] += block.meta.row_count;
            shards[worker].push(block);
        }
        log::info!(
            "SECONDARY bulk load: {count} blocks, {} ranges, {} sampled blocks, shuffle={shuffle}",
            layout.cuts.len() + 1,
            replay.len()
        );
        let shards = layout
            .nodes
            .iter()
            .cloned()
            .zip(shards.into_iter().map(Arc::new))
            .collect();
        Ok(BulkPlan {
            layout: Arc::new(layout),
            shards,
            replay: Arc::new(Mutex::new(replay)),
        })
    }

    async fn sample(
        &mut self,
        ctx: &Arc<dyn TableContext>,
        spiller: &impl SortSpiller,
        budget: usize,
        replay: &mut Vec<Replay>,
    ) -> Result<Vec<(Key, u64)>> {
        let column = self.column_id;
        let mut candidates = self
            .blocks
            .iter()
            .filter(|b| b.meta.row_count > 0)
            .collect::<Vec<_>>();
        candidates.sort_unstable_by_key(|b| bytes(b, column));
        let n = candidates.len();
        // Sample across the size distribution. Keep the coordinator's share
        // below one ordinary scan shard even on a very wide cluster.
        let take = n
            .div_ceil(ctx.get_cluster().nodes.len().max(8))
            .min(SAMPLE_BLOCKS);
        let mut rng = SmallRng::from_entropy();
        let mut chosen = HashMap::new();
        for i in 0..take {
            let lo = i * n / take;
            let hi = (i + 1) * n / take;
            chosen.insert(candidates[rng.gen_range(lo..hi)].seq, hi - lo);
        }
        let mut selected = Vec::new();
        self.blocks.retain(|b| {
            if let Some(&size) = chosen.get(&b.seq) {
                selected.push((b.clone(), size));
                false
            } else {
                true
            }
        });
        let concurrency = (ctx.get_settings().get_max_threads()? as usize)
            .min(budget / (128 << 20))
            .clamp(1, 16);
        let mut scans = futures::stream::iter(selected)
            .map(|(block, size)| {
                let table = self.table.clone();
                let ctx = ctx.clone();
                run_index_task(async move {
                    let keys = scan(
                        ctx,
                        FuseTable::try_from_table(table.as_ref())?,
                        column,
                        block,
                    )
                    .await?;
                    Ok((keys, size))
                })
            })
            .buffer_unordered(concurrency);
        let sample_limit =
            (budget / 16 / (MAX_KEY + size_of::<(Key, u64)>())).clamp(take, SAMPLE_KEYS);
        let mut samples = Vec::with_capacity(sample_limit);
        let mut retained = 0;
        while let Some((keys, stratum)) = scans.try_next().await? {
            check_index_aborting(ctx.as_ref())?;
            sample_keys(&keys, sample_limit / take, stratum, &mut samples);
            let data = pack(ctx.as_ref(), vec![keys])?;
            let size = data.memory_size();
            if ctx.get_enable_sort_spill()
                && (retained + size > (budget / 8).min(128 << 20)
                    || spiller.memory_settings().check_spill())
            {
                // The spill layout belongs to the writer. Keep it alive and
                // start the read only when the local scan consumes this sample.
                let path = spiller.spill(vec![data])?;
                let spiller = spiller.clone();
                replay.push(Replay::Spill(Box::new(move || {
                    spiller.reader(&path)?.read()
                })));
            } else {
                retained += size;
                replay.push(Replay::Memory(data));
            }
        }
        Ok(samples)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_use_posting_weights_and_never_split_ties() {
        let hot = vec![1, 5];
        let samples = vec![
            (vec![0], 1),
            (hot.clone(), 20),
            (hot.clone(), 80),
            (vec![1, 6], 1),
        ];
        assert_eq!(weighted_cuts(samples, 8), [hot.clone(), vec![1, 6]]);
        assert!(weighted_cuts(vec![(hot.clone(), 100), (hot, 900)], 8).is_empty());
    }
}
