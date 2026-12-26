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

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_config::GlobalConfig;
use databend_common_exception::Result;
use databend_common_metrics::cluster::metrics_inc_partition_placement;
use databend_meta_client::types::NodeInfo;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::RawBlockHLL;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use parking_lot::RwLock;
use rand::prelude::SliceRandom;
use rand::thread_rng;
use sha2::Digest;

use crate::plan::PartStatistics;
use crate::plan::VirtualColumnLayout;
use crate::table_context::TableContext;

/// Partition information.
#[derive(PartialEq)]
pub enum PartInfoType {
    // Block level partition information.
    // Read the data from the block level.
    BlockLevel,
    // In lazy level, we need:
    // 1. read the block location information from the segment.
    // 2. read the block data from the block level.
    LazyLevel,
}

#[typetag::serde(tag = "type")]
pub trait PartInfo: Send + Sync {
    fn as_any(&self) -> &dyn Any;

    #[allow(clippy::borrowed_box)]
    fn equals(&self, info: &Box<dyn PartInfo>) -> bool;

    /// Used for partition distributed.
    fn hash(&self) -> u64;

    /// Get the partition type.
    /// Default is block level.
    /// If the partition is lazy level, it should be override.
    fn part_type(&self) -> PartInfoType {
        PartInfoType::BlockLevel
    }

    /// Whether this part carries metadata that must stay with any reshuffled
    /// slice of the real partitions.
    fn is_reshuffle_header(&self) -> bool {
        false
    }

    /// Bytes the part holds, itself and on the heap, for caches of parts. By default the part
    /// itself only: parts owning heap data count it.
    fn mem_bytes(&self) -> usize {
        size_of_val(self)
    }
}

impl Debug for Box<dyn PartInfo> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(json) => f.write_str(&json),
            Err(cause) => f
                .debug_struct("PartInfo")
                .field("serialization_error", &cause)
                .finish(),
        }
    }
}

impl PartialEq for Box<dyn PartInfo> {
    fn eq(&self, other: &Self) -> bool {
        let this_type_id = self.as_any().type_id();
        let other_type_id = other.as_any().type_id();

        match this_type_id == other_type_id {
            true => self.equals(other),
            false => false,
        }
    }
}

#[allow(dead_code)]
pub type PartInfoPtr = Arc<Box<dyn PartInfo>>;

/// For cache affinity, we consider some strategies when reshuffle partitions.
/// For example:
/// Under PartitionsShuffleKind::Mod, the same partition is always routed to the same executor.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub enum PartitionsShuffleKind {
    // Bind the Partition to executor one by one with order.
    Seq,
    // Bind the Partition to executor by partition.hash()%executor_nums order; with cache
    // affinity, to its home executor if the home has room, see `affinity_positions`.
    Mod,
    // Bind the Partition to executor by ConsistentHash(partition.hash()) order.
    ConsistentHash,
    // Bind the Partition to executor by partition.rand() order.
    Rand,
    // Bind the Partition to executor by broadcast
    BroadcastCluster,
    // Bind the Partition to warehouse executor by broadcast
    BroadcastWarehouse,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub struct Partitions {
    pub kind: PartitionsShuffleKind,
    pub partitions: Vec<PartInfoPtr>,
}

impl Partitions {
    pub fn create(kind: PartitionsShuffleKind, partitions: Vec<PartInfoPtr>) -> Self {
        Partitions { kind, partitions }
    }

    pub fn len(&self) -> usize {
        self.partitions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }

    pub fn reshuffle(&self, executors: Vec<Arc<NodeInfo>>) -> Result<HashMap<String, Partitions>> {
        self.reshuffle_with(executors, None)
    }

    /// With `cache_affinity` (setting `enable_partition_cache_affinity`), `Mod` parts go to
    /// their home executors, see `affinity_positions`, a single part too. Without it, `Mod`
    /// parts are sorted by home and cut into even slices, and a single part is read on the
    /// local node.
    pub fn reshuffle_with(
        &self,
        executors: Vec<Arc<NodeInfo>>,
        cache_affinity: Option<CacheAffinity>,
    ) -> Result<HashMap<String, Partitions>> {
        let mut executors_sorted = executors;
        // The order `FusePartFlightScatter` routes blocks by, so that a part has one home
        // executor whichever way it is sent.
        executors_sorted.sort_by(|left, right| {
            left.cache_id
                .cmp(&right.cache_id)
                .then_with(|| left.id.cmp(&right.id))
        });

        let num_executors = executors_sorted.len();
        // Some partition lists include synthetic header parts that carry
        // metadata needed to interpret the real partitions. Reshuffle must not
        // assign such a header to only the first executor slice:
        //
        //   executor-1: [header, part1, part2]
        //   executor-2: [part3, part4]         // missing metadata
        //
        // Instead, every non-empty executor slice receives the headers:
        //
        //   executor-1: [header, part1, part2]
        //   executor-2: [header, part3, part4]
        let headers = self
            .partitions
            .iter()
            .filter(|part| part.is_reshuffle_header())
            .cloned()
            .collect::<Vec<_>>();
        let regular_partitions = self
            .partitions
            .iter()
            .filter(|part| !part.is_reshuffle_header())
            .cloned()
            .collect::<Vec<_>>();

        // `homes`: the home of each part, for `Mod` parts sorted by home, counted by
        // `cluster_partition_placement_count`. Other kinds are not hashed for it.
        let (partitions, homes) = match self.kind {
            PartitionsShuffleKind::Seq => (regular_partitions, None),
            // Placed by `affinity_positions` below.
            PartitionsShuffleKind::Mod if cache_affinity.is_some() => (regular_partitions, None),
            PartitionsShuffleKind::Mod => {
                // Sort by hash%executor_nums.
                let mut parts = regular_partitions
                    .into_iter()
                    .map(|p| (home_position(p.hash(), num_executors), p))
                    .collect::<Vec<_>>();
                parts.sort_by_key(|a| a.0);
                let (homes, parts): (Vec<_>, Vec<_>) = parts.into_iter().unzip();
                (parts, Some(homes))
            }
            PartitionsShuffleKind::ConsistentHash => {
                let mut scale = 0;
                let num_executors = executors_sorted.len();
                const EXPECT_NODES: usize = 100;
                while num_executors << scale < EXPECT_NODES {
                    scale += 1;
                }

                let mut executor_part = executors_sorted
                    .iter()
                    .map(|e| (e.id.clone(), Partitions::default()))
                    .collect::<HashMap<_, _>>();

                if !headers.is_empty() && regular_partitions.is_empty() {
                    let local_id = &GlobalConfig::instance().query.node_id;
                    if let Some(part) = executor_part.get_mut(local_id) {
                        part.partitions = headers;
                    }
                    return Ok(executor_part);
                }

                let mut ring = executors_sorted
                    .iter()
                    .flat_map(|e| {
                        let mut s = DefaultHasher::new();
                        e.cache_id.hash(&mut s);
                        (0..1 << scale).map(move |i| {
                            i.hash(&mut s);
                            (e.id.clone(), s.finish())
                        })
                    })
                    .collect::<Vec<_>>();

                ring.sort_by_key(|&(_, a)| a);

                for p in &regular_partitions {
                    let k = p.hash();
                    let idx = ring
                        .binary_search_by(|&(_, h)| h.cmp(&k))
                        .unwrap_or_else(|i| i);
                    let executor = if idx == ring.len() {
                        ring[0].0.clone()
                    } else {
                        ring[idx].0.clone()
                    };
                    let part = executor_part.get_mut(&executor).unwrap();
                    part.partitions.push(p.clone());
                }
                if !headers.is_empty() {
                    for part in executor_part.values_mut() {
                        if !part.partitions.is_empty() {
                            part.partitions.splice(0..0, headers.clone());
                        }
                    }
                }
                return Ok(executor_part);
            }
            PartitionsShuffleKind::Rand => {
                let mut rng = thread_rng();
                let mut parts = regular_partitions;
                parts.shuffle(&mut rng);
                (parts, None)
            }
            // the executors will be all nodes in the warehouse if a query is BroadcastWarehouse.
            PartitionsShuffleKind::BroadcastCluster | PartitionsShuffleKind::BroadcastWarehouse => {
                return Ok(executors_sorted
                    .into_iter()
                    .map(|executor| {
                        (
                            executor.id.clone(),
                            Partitions::create(PartitionsShuffleKind::Seq, self.partitions.clone()),
                        )
                    })
                    .collect());
            }
        };

        // If there is only one partition, we prioritize executing the query on the local node.
        if partitions.is_empty() && !headers.is_empty() {
            let mut executor_part = HashMap::default();

            let local_id = &GlobalConfig::instance().query.node_id;
            for executor in executors_sorted.into_iter() {
                let parts = match &executor.id == local_id {
                    true => headers.clone(),
                    false => vec![],
                };

                executor_part.insert(
                    executor.id.clone(),
                    Partitions::create(PartitionsShuffleKind::Seq, parts),
                );
            }

            return Ok(executor_part);
        }

        // Before the single part case: a single part also goes to its home, as
        // `FusePartFlightScatter` sends it.
        if let Some(affinity) = cache_affinity
            && self.kind == PartitionsShuffleKind::Mod
            && !partitions.is_empty()
        {
            let hashes = partitions.iter().map(|p| p.hash()).collect::<Vec<_>>();
            let positions = affinity_positions(&hashes, num_executors, affinity.parts_per_round);
            let mut assigned = vec![Vec::new(); num_executors];
            let mut placement = PlacementCounts::default();
            for ((part, hash), position) in partitions.into_iter().zip(hashes).zip(positions) {
                placement.add(&part, home_position(hash, num_executors) == position);
                assigned[position].push(part);
            }
            placement.record("affinity");

            return Ok(executors_sorted
                .iter()
                .zip(assigned)
                .map(|(executor, parts)| {
                    let parts = match parts.is_empty() {
                        true => parts,
                        false => headers.iter().cloned().chain(parts).collect(),
                    };
                    (
                        executor.id.clone(),
                        Partitions::create(PartitionsShuffleKind::Seq, parts),
                    )
                })
                .collect());
        }

        if partitions.len() == 1 {
            let mut executor_part = HashMap::default();

            let local_id = &GlobalConfig::instance().query.node_id;
            let mut placement = PlacementCounts::default();
            for (position, executor) in executors_sorted.iter().enumerate() {
                if let Some(homes) = &homes
                    && &executor.id == local_id
                {
                    placement.add(&partitions[0], homes[0] == position);
                }
                let parts = match &executor.id == local_id {
                    true => headers
                        .iter()
                        .cloned()
                        .chain(partitions.iter().cloned())
                        .collect(),
                    false => vec![],
                };

                executor_part.insert(
                    executor.id.clone(),
                    Partitions::create(PartitionsShuffleKind::Seq, parts),
                );
            }

            placement.record("local");
            return Ok(executor_part);
        }

        // parts_per_executor = num_parts / num_executors
        // remain = num_parts % num_executors
        // part distribution:
        //   executor number      | Part number of each executor
        // ------------------------------------------------------
        // num_executors - remain |   parts_per_executor
        //     remain             |   parts_per_executor + 1
        let num_parts = partitions.len();
        let mut executor_part = HashMap::default();
        let mut placement = PlacementCounts::default();
        for (idx, executor) in executors_sorted.iter().enumerate() {
            let begin = num_parts * idx / num_executors;
            let end = num_parts * (idx + 1) / num_executors;
            if let Some(homes) = &homes {
                for (part, home) in partitions[begin..end].iter().zip(&homes[begin..end]) {
                    placement.add(part, *home == idx);
                }
            }
            let parts = if begin == end {
                // reach here only when num_executors > num_parts
                vec![]
            } else {
                headers
                    .iter()
                    .cloned()
                    .chain(partitions[begin..end].iter().cloned())
                    .collect()
            };

            executor_part.insert(
                executor.id.clone(),
                Partitions::create(PartitionsShuffleKind::Seq, parts),
            );
        }

        if homes.is_some() {
            placement.record("mod");
        }
        Ok(executor_part)
    }

    pub fn compute_sha256(&self) -> Result<String> {
        // Convert to serde_json::Value first, then sort all object keys recursively
        // to ensure deterministic serialization (HashMap key order is not guaranteed).
        let value = serde_json::to_value(&self.partitions)?;
        let sorted_value = Self::sort_json_keys(value);
        let buf = serde_json::to_vec(&sorted_value)?;
        let sha = sha2::Sha256::digest(buf);
        Ok(format!("{:x}", sha))
    }

    /// Recursively sort all object keys in a JSON value to ensure deterministic serialization.
    fn sort_json_keys(value: serde_json::Value) -> serde_json::Value {
        use serde_json::Value;
        match value {
            Value::Object(map) => {
                let sorted: serde_json::Map<String, Value> = map
                    .into_iter()
                    .map(|(k, v)| (k, Self::sort_json_keys(v)))
                    .collect::<std::collections::BTreeMap<_, _>>()
                    .into_iter()
                    .collect();
                Value::Object(sorted)
            }
            Value::Array(arr) => Value::Array(arr.into_iter().map(Self::sort_json_keys).collect()),
            other => other,
        }
    }

    /// Get the partition type.
    pub fn partitions_type(&self) -> PartInfoType {
        // If the self.partitions is empty, it means that the partition is block level.
        if self.partitions.is_empty() {
            return PartInfoType::BlockLevel;
        }

        self.partitions[0].part_type()
    }
}

impl Default for Partitions {
    fn default() -> Self {
        Self {
            kind: PartitionsShuffleKind::Seq,
            partitions: vec![],
        }
    }
}

/// The position, among `num_executors` executors in cache id order, of the home executor of a
/// part with `hash`: where the part is read when it can be, so that its reads find what the
/// earlier ones cached.
pub fn home_position(hash: u64, num_executors: usize) -> usize {
    (hash % num_executors as u64) as usize
}

/// How `Partitions::reshuffle_with` places `Mod` parts with cache affinity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheAffinity {
    /// Parts an executor reads in one round, at least: up to this many parts are kept on their
    /// home, see `affinity_positions`. 0 for parts too heavy to pile up, such as segments.
    pub parts_per_round: usize,
}

/// The executor position of each part, by the parts' `hashes`. Parts first go to their homes
/// while the homes have room, in hash order, not the query's, so which parts of a full home
/// stay does not depend on where they are in the input. Each part left over then goes to the
/// executor with room it ranks first by rendezvous hash, so a part moved off its home is moved
/// to the same executor each time the same executors have room. Parts of one hash, such as
/// the splits of one file, rank the executors each by its position among them, so those left
/// over spread instead of filling one executor after another.
///
/// Room is `ceil(parts / executors)`, the largest share of an even split, and at least `floor`:
/// an executor given no more parts than it reads at once reads them in one round, so piling
/// them on their homes does not delay the query. A query left with a few parts after pruning
/// then reads them all on their homes.
fn affinity_positions(hashes: &[u64], num_executors: usize, floor: usize) -> Vec<usize> {
    let room = hashes.len().div_ceil(num_executors).max(floor);
    let mut order = (0..hashes.len()).collect::<Vec<_>>();
    order.sort_by_key(|i| (hashes[*i], *i));
    // The position of each part among the parts of its hash.
    let mut ordinals = vec![0; hashes.len()];
    for pair in order.windows(2) {
        if hashes[pair[0]] == hashes[pair[1]] {
            ordinals[pair[1]] = ordinals[pair[0]] + 1;
        }
    }
    let mut loads = vec![0; num_executors];
    let mut positions = vec![None; hashes.len()];
    for i in &order {
        let home = home_position(hashes[*i], num_executors);
        if loads[home] < room {
            loads[home] += 1;
            positions[*i] = Some(home);
        }
    }
    for i in order {
        if positions[i].is_some() {
            continue;
        }
        // `room * executors >= parts`: some executor has room.
        let position = (0..num_executors)
            .filter(|p| loads[*p] < room)
            .max_by_key(|p| rendezvous(hashes[i], ordinals[i], *p))
            .unwrap_or_default();
        loads[position] += 1;
        positions[i] = Some(position);
    }
    positions
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect()
}

/// The rank of the executor at `position` for the part with `hash` at `ordinal` among the parts
/// of that hash, see `affinity_positions`.
fn rendezvous(hash: u64, ordinal: usize, position: usize) -> u64 {
    let mut s = DefaultHasher::new();
    (hash, ordinal, position).hash(&mut s);
    s.finish()
}

/// Counts of parts placed on their home executor and away from it, by part level.
#[derive(Default)]
struct PlacementCounts {
    home: [u64; 2],
    away: [u64; 2],
}

impl PlacementCounts {
    const LEVELS: [&'static str; 2] = ["block", "lazy"];

    fn add(&mut self, part: &PartInfoPtr, at_home: bool) {
        let level = match part.part_type() {
            PartInfoType::BlockLevel => 0,
            PartInfoType::LazyLevel => 1,
        };
        match at_home {
            true => self.home[level] += 1,
            false => self.away[level] += 1,
        }
    }

    fn record(&self, shuffle: &'static str) {
        for (level, name) in Self::LEVELS.into_iter().enumerate() {
            metrics_inc_partition_placement(shuffle, name, self.home[level], self.away[level]);
        }
    }
}

/// StealablePartitions is used for cache affinity
/// that is, the same partition is always routed to the same executor as possible.
#[derive(Clone)]
pub struct StealablePartitions {
    pub partitions: Arc<RwLock<Vec<VecDeque<PartInfoPtr>>>>,
    pub ctx: Arc<dyn TableContext>,
    // In some cases, we need to disable steal.
    // Such as topk queries, this is suitable that topk will respect all the pagecache and reduce false sharing between threads.
    pub disable_steal: bool,
}

impl StealablePartitions {
    pub fn new(partitions: Vec<VecDeque<PartInfoPtr>>, ctx: Arc<dyn TableContext>) -> Self {
        StealablePartitions {
            partitions: Arc::new(RwLock::new(partitions)),
            ctx,
            disable_steal: false,
        }
    }

    pub fn disable_steal(&mut self) {
        self.disable_steal = true;
    }

    pub fn steal(&self, idx: usize, max_size: usize) -> Option<Vec<PartInfoPtr>> {
        let mut partitions = self.partitions.write();
        if partitions.is_empty() {
            return None;
        }

        let idx = if idx >= partitions.len() {
            idx % partitions.len()
        } else {
            idx
        };

        for step in 0..partitions.len() {
            let index = (idx + step) % partitions.len();

            if !partitions[index].is_empty() {
                let ps = &mut partitions[index];
                let size = ps.len().min(max_size);
                return Some(ps.drain(..size).collect());
            }

            if self.disable_steal {
                break;
            }
        }

        drop(partitions);

        None
    }
}

/// Per-level block counts, rows and sizes for insert/recluster diagnostic logs, not table statistics.
/// `None` means no cluster statistics; -1 denotes a perfect block.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ClusterLevelLogStats {
    pub level: Option<i32>,
    pub block_count: u64,
    pub row_count: u64,
    pub block_size: u64,
    pub file_size: u64,
}

impl ClusterLevelLogStats {
    pub fn accumulate(levels: &mut BTreeMap<Option<i32>, Self>, block: &BlockMeta) {
        let level = block.cluster_stats.as_ref().map(|stats| stats.level);
        let stats = levels.entry(level).or_default();
        stats.level = level;
        stats.block_count += 1;
        stats.row_count += block.row_count;
        stats.block_size += block.block_size;
        stats.file_size += block.file_size;
    }
}

/// Work performed by the row-sort stage of a recluster task.
///
/// Task plans are exchanged only between query processes running the same version;
/// this enum is not part of persisted FUSE metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReclusterTaskKind {
    /// Establish row order. Ordinary linear FUSE tasks form output blocks first
    /// and sort each one independently. Other layouts retain their existing
    /// sort paths.
    SortBlocks,
    /// Merge blocks already ordered by the current linear cluster key, without
    /// sorting their rows again.
    MergeBlocks,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ReclusterTask {
    pub parts: Partitions,
    pub stats: PartStatistics,
    pub total_rows: usize,
    pub total_bytes: usize,
    pub total_compressed: usize,
    /// Base level; the serializer requests `level + 1` (perfect blocks may become -1).
    pub level: i32,
    /// Effective input levels under the current cluster key, not historical stored levels.
    #[serde(default)]
    pub input_level_stats: Vec<ClusterLevelLogStats>,
    pub kind: ReclusterTaskKind,
    /// The most selected blocks that overlap at one key, as task selection measured it; 0
    /// when it was not measured. A chain of blocks is shallower than its block count.
    #[serde(default)]
    pub overlap_depth: usize,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    pub ttl_filter: bool,
    /// Index metadata in original input-block order; absent when reuse is disabled.
    #[serde(default)]
    pub inverted_index_sources: Vec<Vec<BlockIndexMeta>>,
}

/// A surviving block keeps its segment-local virtual-column interpretation
/// and per-block statistics when maintenance replaces the containing segment.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RetainedBlockMeta {
    pub block_meta: Arc<BlockMeta>,
    pub hll: Option<RawBlockHLL>,
    pub top_n: Option<BlockTopN>,
    /// Local index into the enclosing container's `virtual_schemas`.
    pub virtual_schema_index: usize,
}

#[derive(Clone, Default)]
pub struct ReclusterParts {
    pub tasks: Vec<ReclusterTask>,
    /// Placement witness: indices into `tasks`, grouped by executor. Scheduling
    /// must preserve these batches rather than reshuffling individual tasks.
    pub task_batches: Option<Vec<Vec<usize>>>,
    pub remained_blocks: Vec<RetainedBlockMeta>,
    pub virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    pub removed_segment_indexes: Vec<usize>,
    pub removed_segment_summary: Statistics,
    /// Rows dropped by metadata, excluding rows filtered by workers.
    pub deleted_rows: u64,
}

impl ReclusterParts {
    /// A batch occupies one executor, not one executor per task. A metadata-only
    /// repack or TTL deletion still runs its commit on the coordinator.
    pub fn executor_count(&self) -> usize {
        self.task_batches
            .as_ref()
            .map_or(self.tasks.len(), Vec::len)
            .max(1)
    }

    /// The largest executor input, including all tasks packed on that executor.
    pub fn max_batch_bytes(&self) -> usize {
        match &self.task_batches {
            Some(batches) => batches
                .iter()
                .map(|batch| {
                    batch.iter().fold(0usize, |sum, &idx| {
                        sum.saturating_add(self.tasks[idx].total_bytes)
                    })
                })
                .max(),
            None => self.tasks.iter().map(|task| task.total_bytes).max(),
        }
        .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        // A round may only drop segments that expired as a whole.
        self.tasks.is_empty()
            && self.remained_blocks.is_empty()
            && self.removed_segment_indexes.is_empty()
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct ReclusterInfoSideCar {
    pub merged_blocks: Vec<RetainedBlockMeta>,
    pub virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    pub removed_segment_indexes: Vec<usize>,
    pub removed_statistics: Statistics,
    /// Initial count from planning, before workers report their deletions.
    pub deleted_rows: u64,
    /// Acquire the table lock only around refresh, sequence validation, and CAS publish.
    #[serde(default)]
    pub acquire_commit_lock: bool,
}
