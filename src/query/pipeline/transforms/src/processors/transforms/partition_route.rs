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

//! Shared skew-resistant adaptive partition routing primitives for cross-node (`TableWriteRoute`)
//! and intra-node (`Exchange`) partitioned writes across storage engines (FUSE, Iceberg).
//!
//! Small and normal partitions (`< fanout_ramp_bytes`) deterministically route to a single
//! writer node and lane across an MPP cluster (preventing `N_nodes * N_threads` small files),
//! while hot partitions (`>= fanout_ramp_bytes`) exponentially widen their concurrent fanout
//! (`1 -> 2 -> 4 -> 8 -> 16 -> 32`) across available nodes and lanes so skewed single-partition
//! bulk loads saturate cluster CPU and object-storage upload bandwidth.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::BinaryType;
use parking_lot::RwLock;

const MAX_TRACKED_PARTITIONS: usize = 4096;
pub const MIN_FANOUT_RAMP_BYTES: u64 = 8 << 20;
pub const MAX_FANOUT_RAMP_BYTES: u64 = 32 << 20;
pub const MAX_CLUSTER_ROUTE_FANOUT: usize = 32;

#[derive(Default)]
struct PartitionSaltState {
    total_bytes: AtomicU64,
    rr: AtomicU64,
}

pub struct HotPartitionTracker {
    partitions: RwLock<HashMap<u64, PartitionSaltState>>,
    fanout_ramp_bytes: u64,
}

impl HotPartitionTracker {
    pub fn new(target_file_size_bytes: usize) -> Self {
        let ramp = ((target_file_size_bytes as u64) / 16)
            .clamp(MIN_FANOUT_RAMP_BYTES, MAX_FANOUT_RAMP_BYTES);
        Self::new_with_ramp_bytes(ramp)
    }

    pub fn new_with_ramp_bytes(fanout_ramp_bytes: u64) -> Self {
        Self {
            partitions: RwLock::new(HashMap::new()),
            fanout_ramp_bytes: fanout_ramp_bytes.max(1),
        }
    }

    pub fn new_for_compaction(target_file_size_bytes: usize) -> Self {
        let ramp = (target_file_size_bytes as u64)
            .saturating_mul(4)
            .max(MAX_FANOUT_RAMP_BYTES);
        Self::new_with_ramp_bytes(ramp)
    }

    pub fn fanout_ramp_bytes(&self) -> u64 {
        self.fanout_ramp_bytes
    }

    pub fn slot_for(&self, hash: u64, bytes: u64, max_fanout: usize) -> u64 {
        let max_fanout = max_fanout.max(1);
        let advance = |state: &PartitionSaltState| -> u64 {
            let prev = state.total_bytes.fetch_add(bytes, Ordering::Relaxed);
            if max_fanout <= 1 || prev < self.fanout_ramp_bytes {
                return 0;
            }
            let multiple = (prev / self.fanout_ramp_bytes) as usize;
            let fanout = (multiple.saturating_add(1))
                .next_power_of_two()
                .min(max_fanout);
            if fanout <= 1 {
                0
            } else {
                state.rr.fetch_add(1, Ordering::Relaxed) % (fanout as u64)
            }
        };

        if let Some(state) = self.partitions.read().get(&hash) {
            return advance(state);
        }

        let mut map = self.partitions.write();
        if map.len() >= MAX_TRACKED_PARTITIONS && !map.contains_key(&hash) {
            let cutoff = self.fanout_ramp_bytes / 2;
            map.retain(|_, st| st.total_bytes.load(Ordering::Relaxed) >= cutoff);
            if map.len() >= MAX_TRACKED_PARTITIONS {
                map.clear();
            }
        }
        let state = map.entry(hash).or_default();
        advance(state)
    }

    pub fn select_lane(&self, hash: u64, bytes: u64, n: usize) -> usize {
        let base_lane = (hash % n as u64) as usize;
        if n <= 1 {
            return base_lane;
        }
        let slot = self.slot_for(hash, bytes, n);
        ((base_lane as u64).wrapping_add(slot) % (n as u64)) as usize
    }

    pub fn salted_hash(&self, hash: u64, bytes: u64) -> u64 {
        let slot = self.slot_for(hash, bytes, MAX_CLUSTER_ROUTE_FANOUT);
        if slot == 0 {
            hash
        } else {
            hash ^ slot.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        }
    }
}

/// Scatters `data_block` across `n` local lanes according to row partition `hashes`, using
/// `tracker` to keep normal partitions on one lane while fanning out hot partitions.
pub fn scatter_by_partition_hashes(
    data_block: DataBlock,
    hashes: &[u64],
    tracker: &HotPartitionTracker,
    n: usize,
) -> Result<Vec<DataBlock>> {
    if n <= 1 || data_block.is_empty() {
        let mut out = vec![DataBlock::empty(); n.max(1)];
        out[0] = data_block;
        return Ok(out);
    }

    let first_hash = hashes[0];
    let block_bytes = data_block.memory_size() as u64;
    if hashes.iter().all(|&h| h == first_hash) {
        let lane = tracker.select_lane(first_hash, block_bytes, n);
        let mut out = vec![DataBlock::empty(); n];
        out[lane] = data_block;
        return Ok(out);
    }

    let num_rows = hashes.len() as u64;
    let mut counts: HashMap<u64, u64> = HashMap::new();
    for &h in hashes {
        *counts.entry(h).or_insert(0) += 1;
    }
    let mut lane_by_hash: HashMap<u64, u64> = HashMap::with_capacity(counts.len());
    for (h, count) in counts {
        let part_bytes = ((block_bytes as u128 * count as u128) / num_rows as u128) as u64;
        let lane = tracker.select_lane(h, part_bytes.max(1), n) as u64;
        lane_by_hash.insert(h, lane);
    }
    let indices: Vec<u64> = hashes.iter().map(|h| lane_by_hash[h]).collect();
    DataBlock::scatter(&data_block, &indices, n)
}

/// Appends an 8-byte `Binary` route-key column to `block` for `Exchange(GlobalShuffle)`,
/// keeping cold/normal partitions deterministic while salting hot partitions across nodes.
pub fn append_salted_route_key_column(
    mut block: DataBlock,
    hashes: &[u64],
    tracker: &HotPartitionTracker,
) -> DataBlock {
    if block.is_empty() || hashes.is_empty() {
        block.add_column(BinaryType::from_data(Vec::<Vec<u8>>::new()));
        return block;
    }

    let first_hash = hashes[0];
    let block_bytes = block.memory_size() as u64;
    if hashes.iter().all(|&h| h == first_hash) {
        let salted = tracker.salted_hash(first_hash, block_bytes.max(1));
        let key = salted.to_le_bytes();
        let keys: Vec<&[u8]> = vec![key.as_slice(); hashes.len()];
        block.add_column(BinaryType::from_data(keys));
        return block;
    }

    let num_rows = hashes.len() as u64;
    let mut counts: HashMap<u64, u64> = HashMap::new();
    for &h in hashes {
        *counts.entry(h).or_insert(0) += 1;
    }
    let mut key_by_hash: HashMap<u64, [u8; 8]> = HashMap::with_capacity(counts.len());
    for (h, count) in counts {
        let part_bytes = ((block_bytes as u128 * count as u128) / num_rows as u128) as u64;
        let salted = tracker.salted_hash(h, part_bytes.max(1));
        key_by_hash.insert(h, salted.to_le_bytes());
    }

    let keys: Vec<Vec<u8>> = hashes.iter().map(|h| key_by_hash[h].to_vec()).collect();
    block.add_column(BinaryType::from_data(keys));
    block
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use databend_common_expression::types::Int64Type;

    use super::*;

    #[test]
    fn test_hot_partition_tracker_keeps_small_deterministic_and_ramps_hot_fanout() {
        let tracker = HotPartitionTracker::new_with_ramp_bytes(1024);
        let hash = 0x1234_5678_9abc_def0;

        // First 1024 bytes stay strictly on slot 0 (1 node / 1 lane).
        assert_eq!(tracker.salted_hash(hash, 512), hash);
        assert_eq!(tracker.salted_hash(hash, 512), hash);

        // Once total bytes reach `fanout_ramp_bytes` (1024), fanout widens to 2, then 4, etc.
        let mut distinct = HashSet::new();
        for _ in 0..16 {
            distinct.insert(tracker.salted_hash(hash, 1024));
        }
        assert!(
            distinct.len() >= 4,
            "expected hot partition to fan out across >= 4 route keys, got {}",
            distinct.len()
        );

        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![10, 20, 30])]);
        let routed = append_salted_route_key_column(block, &[1, 2, 1], &tracker);
        assert_eq!(routed.num_columns(), 2);
        assert_eq!(routed.num_rows(), 3);
    }
}
