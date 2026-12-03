// Copyright 2022 Datafuse Labs.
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
use std::assert_eq;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::io::Write;
use std::sync::Arc;

use databend_base::uniq_id::GlobalUniq;
use databend_common_catalog::plan::CacheAffinity;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::compute_row_id_prefix;
use databend_common_catalog::plan::split_prefix;
use databend_meta_client::types::NodeInfo;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use goldenfile::Mint;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct TestPartInfo {
    pub loc: String,
}

#[typetag::serde(name = "fuse_lazy")]
impl PartInfo for TestPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<TestPartInfo>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.loc.hash(&mut s);
        s.finish()
    }

    fn part_type(&self) -> PartInfoType {
        PartInfoType::LazyLevel
    }
}

impl TestPartInfo {
    pub fn create(loc: String) -> PartInfoPtr {
        Arc::new(Box::new(TestPartInfo { loc }))
    }
}

/// A block part with a given hash, to place parts on chosen homes.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct HashPartInfo {
    id: usize,
    hash: u64,
}

#[typetag::serde(name = "test_hash_part")]
impl PartInfo for HashPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<HashPartInfo>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        self.hash
    }
}

/// A part whose metadata every executor reading parts needs.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct HeaderPartInfo;

#[typetag::serde(name = "test_header_part")]
impl PartInfo for HeaderPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any().downcast_ref::<HeaderPartInfo>().is_some()
    }

    fn hash(&self) -> u64 {
        0
    }

    fn is_reshuffle_header(&self) -> bool {
        true
    }
}

fn hash_part(id: usize, hash: u64) -> PartInfoPtr {
    Arc::new(Box::new(HashPartInfo { id, hash }))
}

fn part_id(part: &PartInfoPtr) -> usize {
    part.as_any().downcast_ref::<HashPartInfo>().unwrap().id
}

fn location_hash(id: usize) -> u64 {
    let mut s = DefaultHasher::new();
    format!("block-{id}").hash(&mut s);
    s.finish()
}

/// The ids of the parts each executor got with cache affinity, executors in `executors` order.
fn placed_ids(parts: Vec<PartInfoPtr>, executors: &[Arc<NodeInfo>]) -> Vec<Vec<usize>> {
    placed_ids_with(parts, executors, 0)
}

/// As `placed_ids`, executors reading `parts_per_round` parts in one round.
fn placed_ids_with(
    parts: Vec<PartInfoPtr>,
    executors: &[Arc<NodeInfo>],
    parts_per_round: usize,
) -> Vec<Vec<usize>> {
    let affinity = CacheAffinity { parts_per_round };
    let shuffle = Partitions::create(PartitionsShuffleKind::Mod, parts)
        .reshuffle_with(executors.to_vec(), Some(affinity))
        .unwrap();
    executors
        .iter()
        .map(|e| shuffle[&e.id].partitions.iter().map(part_id).collect())
        .collect()
}

fn gen_parts(kind: PartitionsShuffleKind, size: usize) -> Partitions {
    let mut parts = vec![];
    for i in 0..size {
        parts.push(TestPartInfo::create(format!("{}", i)));
    }

    Partitions::create(kind, parts)
}

fn create_node(cache_id: String) -> Arc<NodeInfo> {
    Arc::new(NodeInfo::create(
        GlobalUniq::unique(),
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        cache_id,
    ))
}

#[test]
fn test_partition_reshuffle() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("partition-reshuffle.txt").unwrap();

    let executors_3 = vec![
        create_node("node-1".to_string()),
        create_node("node-2".to_string()),
        create_node("node-3".to_string()),
    ];

    let executors_2 = vec![
        create_node("node-1".to_string()),
        create_node("node-2".to_string()),
    ];

    // None.
    {
        let partitions = gen_parts(PartitionsShuffleKind::Seq, 11);
        let shuffle = partitions.reshuffle(executors_3.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Seq : 11 partitions of 3 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_3[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_3[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();

        let e3_parts = shuffle.get(&executors_3[2].id).unwrap();
        writeln!(file, "{:?}", e3_parts).unwrap();
    }

    // None.
    {
        let partitions = gen_parts(PartitionsShuffleKind::Seq, 2);
        let shuffle = partitions.reshuffle(executors_3.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Seq : 2 partitions of 3 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_3[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_3[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();

        let e3_parts = shuffle.get(&executors_3[2].id).unwrap();
        writeln!(file, "{:?}", e3_parts).unwrap();
    }

    // Mod.
    {
        let partitions = gen_parts(PartitionsShuffleKind::Mod, 10);
        let shuffle = partitions.reshuffle(executors_3.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Mod : 10 partitions of 3 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_3[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_3[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();

        let e3_parts = shuffle.get(&executors_3[2].id).unwrap();
        writeln!(file, "{:?}", e3_parts).unwrap();
    }

    // Mod.
    {
        let partitions = gen_parts(PartitionsShuffleKind::Mod, 11);
        let shuffle = partitions.reshuffle(executors_3.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Mod : 11 partitions of 3 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_3[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_3[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();

        let e3_parts = shuffle.get(&executors_3[2].id).unwrap();
        writeln!(file, "{:?}", e3_parts).unwrap();
    }

    // Mod.
    {
        let partitions = gen_parts(PartitionsShuffleKind::Mod, 11);
        let shuffle = partitions.reshuffle(executors_2.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Mod : 11 partitions of 2 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_2[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_2[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();
    }

    // ConsistentHash.
    {
        let partitions = gen_parts(PartitionsShuffleKind::ConsistentHash, 11);
        let shuffle = partitions.reshuffle(executors_2.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::ConsistentHash : 11 partitions of 2 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_2[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_2[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();
    }

    // ConsistentHash.
    {
        let partitions = gen_parts(PartitionsShuffleKind::ConsistentHash, 11);
        let shuffle = partitions.reshuffle(executors_3.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::ConsistentHash : 11 partitions of 3 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_3[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_3[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();

        let e3_parts = shuffle.get(&executors_3[2].id).unwrap();
        writeln!(file, "{:?}", e3_parts).unwrap();
    }

    // Rand.
    {
        let partitions = gen_parts(PartitionsShuffleKind::Rand, 11);
        let shuffle = partitions.reshuffle(executors_2.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Rand: 11 partitions of 2 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_2[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts.len()).unwrap();

        let e2_parts = shuffle.get(&executors_2[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts.len()).unwrap();
    }

    // Broadcast.
    {
        let partitions = gen_parts(PartitionsShuffleKind::BroadcastCluster, 3);
        let shuffle = partitions.reshuffle(executors_2.clone()).unwrap();

        writeln!(
            file,
            "PartitionsShuffleKind::Broadcast: 3 partitions of 2 executors"
        )
        .unwrap();
        let e1_parts = shuffle.get(&executors_2[0].id).unwrap();
        writeln!(file, "{:?}", e1_parts).unwrap();

        let e2_parts = shuffle.get(&executors_2[1].id).unwrap();
        writeln!(file, "{:?}", e2_parts).unwrap();
    }
}

#[test]
fn test_split() {
    for seg in 0..1024 * 10 {
        for block in 0..(1 << NUM_BLOCK_ID_BITS) - 1 {
            let prefix = compute_row_id_prefix(seg, block);
            let (seg_id, block_id) = split_prefix(prefix);
            assert_eq!(seg_id, seg);
            assert_eq!(block_id, block);
        }
    }
}

#[test]
fn test_mod_reshuffle_keeps_parts_on_their_home() {
    let executors = vec![
        create_node("node-1".to_string()),
        create_node("node-2".to_string()),
        create_node("node-3".to_string()),
    ];
    // 9 parts with home 0, 5 with home 1, 6 with home 2: room is ceil(20 / 3) = 7. Sorting by
    // home and cutting even slices would move parts 6, 7, 8 to node-2 and part 13 to node-3.
    let parts = (0..20)
        .map(|id| {
            let home = match id {
                0..9 => 0,
                9..14 => 1,
                _ => 2,
            };
            hash_part(id, 3 * id as u64 + home)
        })
        .collect::<Vec<_>>();
    let placed = placed_ids(parts, &executors);

    // Of the parts with home 0, the 7 of the lowest hashes stay; 7 and 8 move to executors
    // with room.
    assert_eq!(placed[0], (0..7).collect::<Vec<_>>());
    assert!((9..14).all(|id| placed[1].contains(&id)));
    assert!((14..20).all(|id| placed[2].contains(&id)));
    let mut moved = placed[1]
        .iter()
        .chain(&placed[2])
        .filter(|id| **id < 9)
        .copied()
        .collect::<Vec<_>>();
    moved.sort();
    assert_eq!(moved, vec![7, 8]);
}

#[test]
fn test_mod_reshuffle_reads_few_parts_on_their_homes() {
    // Executors reading 8 parts at once: up to 8 parts per executor are read in one round, so
    // a query left with few parts reads them all on their homes, even if they share a home.
    let executors = (1..=3)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    let parts = (0..6).map(|id| hash_part(id, 3 * id as u64)).collect();
    assert_eq!(placed_ids_with(parts, &executors, 8), vec![
        (0..6).collect::<Vec<_>>(),
        vec![],
        vec![]
    ]);

    // Past 8 parts, the room is 8 and the rest move.
    let parts = (0..10).map(|id| hash_part(id, 3 * id as u64)).collect();
    let placed = placed_ids_with(parts, &executors, 8);
    assert_eq!(placed[0], (0..8).collect::<Vec<_>>());
    assert_eq!(placed[1].len() + placed[2].len(), 2);
}

#[test]
fn test_mod_reshuffle_moves_parts_to_the_same_executor() {
    let executors = (1..=4)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    // 8 parts with home 0 and 8 spread over the other homes: room 4, 4 parts of home 0 move.
    // Queries reading them with other parts, the same number on each home, move them to the
    // same executors.
    let crowded = (0..8)
        .map(|id| hash_part(id, 4 * id as u64))
        .collect::<Vec<_>>();
    let spread = |offset: usize| {
        (0..8)
            .map(move |i| {
                hash_part(
                    100 + offset + i,
                    4 * (offset + i) as u64 + 1 + (i % 3) as u64,
                )
            })
            .collect::<Vec<_>>()
    };
    let moved_to = |offset: usize| {
        let parts = crowded.iter().cloned().chain(spread(offset)).collect();
        let placed = placed_ids(parts, &executors);
        (0..8)
            .filter_map(|id| (1..4).find(|p| placed[*p].contains(&id)).map(|p| (id, p)))
            .collect::<Vec<_>>()
    };
    let first = moved_to(0);
    assert_eq!(first.len(), 4);
    assert_eq!(moved_to(8), first);
    assert_eq!(moved_to(16), first);
}

#[test]
fn test_mod_reshuffle_moves_parts_only_off_full_homes() {
    let executors = (1..=4)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    // Queries reading different subsets of the same parts, as filters prune them.
    for keep in [1, 2, 3, 7] {
        let parts = (0..400)
            .filter(|id| id % keep == 0)
            .map(|id| hash_part(id, location_hash(id)))
            .collect::<Vec<_>>();
        let num_parts = parts.len();
        let room = num_parts.div_ceil(executors.len());
        let placed = placed_ids(parts, &executors);

        assert_eq!(placed.iter().map(Vec::len).sum::<usize>(), num_parts);
        for (position, ids) in placed.iter().enumerate() {
            assert!(
                ids.len() <= room,
                "executor {position} reads more than an even share"
            );
            assert!(
                ids.is_sorted(),
                "executor {position} reads its parts out of order"
            );
        }
        for (position, ids) in placed.iter().enumerate() {
            for id in ids {
                let home = (location_hash(*id) % executors.len() as u64) as usize;
                if home != position {
                    // Away only when the home is full of parts at home.
                    let at_home = placed[home]
                        .iter()
                        .filter(|id| {
                            (location_hash(**id) % executors.len() as u64) as usize == home
                        })
                        .count();
                    assert_eq!(at_home, room, "part {id} is away from a home with room");
                }
            }
        }
    }
}

#[test]
fn test_mod_reshuffle_ignores_executor_order() {
    let executors = (1..=3)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    let parts = (0..50)
        .map(|id| hash_part(id, location_hash(id)))
        .collect::<Vec<_>>();
    let reversed = executors.iter().rev().cloned().collect::<Vec<_>>();

    let by_id = |placed: Vec<Vec<usize>>, executors: &[Arc<NodeInfo>]| {
        executors
            .iter()
            .map(|e| e.id.clone())
            .zip(placed)
            .collect::<std::collections::HashMap<_, _>>()
    };
    assert_eq!(
        by_id(placed_ids(parts.clone(), &executors), &executors),
        by_id(placed_ids(parts, &reversed), &reversed)
    );
}

#[test]
fn test_mod_reshuffle_sends_headers_with_parts() {
    let executors = (1..=3)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    let header: PartInfoPtr = Arc::new(Box::new(HeaderPartInfo));
    // Both parts have home 0, which has room for one: the other moves, and one executor reads
    // nothing.
    let parts = vec![header, hash_part(0, 0), hash_part(1, 3)];
    let shuffle = Partitions::create(PartitionsShuffleKind::Mod, parts)
        .reshuffle_with(
            executors.clone(),
            Some(CacheAffinity { parts_per_round: 0 }),
        )
        .unwrap();

    let mut placed = executors
        .iter()
        .map(|e| {
            shuffle[&e.id]
                .partitions
                .iter()
                .map(|p| match p.is_reshuffle_header() {
                    true => None,
                    false => Some(part_id(p)),
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(placed[0], vec![None, Some(0)]);
    placed[1..].sort();
    assert_eq!(placed[1..], [vec![], vec![None, Some(1)]]);
}

#[test]
fn test_mod_reshuffle_without_cache_affinity_cuts_even_slices() {
    let executors = vec![
        create_node("node-1".to_string()),
        create_node("node-2".to_string()),
        create_node("node-3".to_string()),
    ];
    // The parts of `test_mod_reshuffle_keeps_parts_on_their_home`: off, parts sorted by home
    // are cut into slices of 6, 7 and 7, moving parts 6, 7, 8 and 13.
    let parts = (0..20)
        .map(|id| {
            let home = match id {
                0..9 => 0,
                9..14 => 1,
                _ => 2,
            };
            hash_part(id, 3 * id as u64 + home)
        })
        .collect::<Vec<_>>();
    let shuffle = Partitions::create(PartitionsShuffleKind::Mod, parts)
        .reshuffle(executors.clone())
        .unwrap();
    let placed = executors
        .iter()
        .map(|e| shuffle[&e.id].partitions.iter().map(part_id).collect())
        .collect::<Vec<Vec<_>>>();
    assert_eq!(placed, vec![
        (0..6).collect::<Vec<_>>(),
        (6..13).collect(),
        (13..20).collect()
    ]);
}

#[test]
fn test_mod_reshuffle_sends_a_single_part_to_its_home() {
    let executors = (1..=4)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    // As two parts are: a single one is not read on whichever node planned the query.
    for home in 0..4 {
        let placed = placed_ids(vec![hash_part(0, 4 * 10 + home as u64)], &executors);
        let expected = (0..4)
            .map(|p| match p == home {
                true => vec![0],
                false => vec![],
            })
            .collect::<Vec<_>>();
        assert_eq!(placed, expected);
    }
}

#[test]
fn test_mod_reshuffle_spreads_parts_of_one_hash() {
    // The splits of one large file share the file's hash: those past the room of their home
    // spread over the other executors, as an even split would place them.
    let executors = (1..=8)
        .map(|i| create_node(format!("node-{i}")))
        .collect::<Vec<_>>();
    let parts = (0..32).map(|id| hash_part(id, 7)).collect();
    let loads = placed_ids(parts, &executors)
        .iter()
        .map(Vec::len)
        .collect::<Vec<_>>();
    assert_eq!(loads, vec![4; 8]);
}
