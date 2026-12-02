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

//! Simulates the disk caches of a warehouse under placements of `Mod` partitions, to compare
//! their cache hits on the same queries. Not run by default:
//! `cargo test --release -p databend-common-catalog --test it placement_sim -- --ignored --nocapture`.

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_catalog::plan::CacheAffinity;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_meta_client::types::NodeInfo;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;

const NODES: usize = 4;
/// Parts one node reads at once.
const THREADS: f64 = 8.0;
/// Reading a part from the disk cache, and from object storage, in ms.
const DISK_MS: f64 = 1.0;
const STORAGE_MS: f64 = 30.0;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct SimPart {
    id: usize,
}

#[typetag::serde(name = "sim_part")]
impl PartInfo for SimPart {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<SimPart>()
            .is_some_and(|other| self == other)
    }

    /// As fuse parts do: the hash of the location.
    fn hash(&self) -> u64 {
        part_hash(self.id)
    }
}

fn part_hash(id: usize) -> u64 {
    let mut s = DefaultHasher::new();
    format!("1/2/_b/{id:032x}_v2.parquet").hash(&mut s);
    s.finish()
}

#[derive(Clone, Copy, Debug)]
enum Placement {
    /// `Mod` before this change: parts sorted by `hash % N`, cut into even slices.
    Before,
    /// `Partitions::reshuffle_with` and cache affinity, this change.
    Reshuffle,
    /// Every part on its home, however many a home gets.
    Home,
}

struct Cluster {
    executors: Vec<Arc<NodeInfo>>,
    caches: Vec<Lru>,
}

impl Cluster {
    fn new(capacity: usize) -> Self {
        let executors = (0..NODES)
            .map(|i| {
                Arc::new(NodeInfo::create(
                    format!("node-{i}"),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    format!("cache-{i:02}"),
                ))
            })
            .collect::<Vec<_>>();
        Cluster {
            caches: (0..NODES).map(|_| Lru::new(capacity)).collect(),
            executors,
        }
    }

    /// The parts each executor reads, executors in cache id order. Before this change, a
    /// single part is read on the coordinator, a fixed node, executor 0.
    fn place(&self, placement: Placement, ids: &[usize]) -> Vec<Vec<usize>> {
        let n = self.executors.len();
        let mut placed = vec![Vec::new(); n];
        match placement {
            Placement::Before if ids.len() == 1 => placed[0] = ids.to_vec(),
            Placement::Before => {
                let mut parts = ids
                    .iter()
                    .map(|id| (part_hash(*id) % n as u64, *id))
                    .collect::<Vec<_>>();
                parts.sort_by_key(|p| p.0);
                for (idx, slot) in placed.iter_mut().enumerate() {
                    let begin = ids.len() * idx / n;
                    let end = ids.len() * (idx + 1) / n;
                    *slot = parts[begin..end].iter().map(|p| p.1).collect();
                }
            }
            Placement::Reshuffle => {
                let parts = ids
                    .iter()
                    .map(|id| Arc::new(Box::new(SimPart { id: *id }) as Box<dyn PartInfo>))
                    .collect::<Vec<PartInfoPtr>>();
                let shuffle = Partitions::create(PartitionsShuffleKind::Mod, parts)
                    // Each node reads `THREADS` parts at once.
                    .reshuffle_with(
                        self.executors.clone(),
                        Some(CacheAffinity {
                            parts_per_round: THREADS as usize,
                        }),
                    )
                    .unwrap();
                for (position, executor) in self.executors.iter().enumerate() {
                    placed[position] = shuffle[&executor.id]
                        .partitions
                        .iter()
                        .map(|p| p.as_any().downcast_ref::<SimPart>().unwrap().id)
                        .collect();
                }
            }
            Placement::Home => {
                for id in ids {
                    placed[(part_hash(*id) % n as u64) as usize].push(*id);
                }
            }
        }
        placed
    }

    fn run(&mut self, placement: Placement, query: &Query, stats: &mut Stats) {
        let placed = self.place(placement, &query.ids);
        let share = query.ids.len().div_ceil(NODES).max(1);
        let most = placed.iter().map(Vec::len).max().unwrap_or(0);
        let mut latency: f64 = 0.0;
        let mut misses = 0;
        for (cache, ids) in self.caches.iter_mut().zip(placed) {
            let mut total = 0.0;
            let mut slowest: f64 = 0.0;
            for id in ids {
                let cost = match cache.read(id) {
                    true => DISK_MS,
                    false => {
                        misses += 1;
                        STORAGE_MS
                    }
                };
                total += cost;
                slowest = slowest.max(cost);
            }
            latency = latency.max(slowest.max(total / THREADS));
        }
        if query.measure {
            stats.reads += query.ids.len() as u64;
            stats.misses += misses;
            stats.latencies.push(latency);
            let load = most as f64 / share as f64;
            stats.load += load;
            stats.max_load = stats.max_load.max(load);
        }
    }
}

/// An LRU of part ids, all of one size; `capacity` 0 is unbounded.
struct Lru {
    capacity: usize,
    by_tick: BTreeMap<u64, usize>,
    held: HashMap<usize, u64>,
    tick: u64,
}

impl Lru {
    fn new(capacity: usize) -> Self {
        Lru {
            capacity,
            by_tick: BTreeMap::new(),
            held: HashMap::new(),
            tick: 0,
        }
    }

    /// Whether `id` was held; it is held afterwards, as the latest used.
    fn read(&mut self, id: usize) -> bool {
        self.tick += 1;
        let old = self.held.insert(id, self.tick);
        if let Some(old) = old {
            self.by_tick.remove(&old);
        }
        self.by_tick.insert(self.tick, id);
        if self.capacity > 0 && self.held.len() > self.capacity {
            let (_, evicted) = self.by_tick.pop_first().unwrap();
            self.held.remove(&evicted);
        }
        old.is_some()
    }
}

struct Query {
    kind: &'static str,
    ids: Vec<usize>,
    /// Past the warm-up.
    measure: bool,
}

#[derive(Default)]
struct Stats {
    reads: u64,
    misses: u64,
    latencies: Vec<f64>,
    /// Sum over queries of the most parts one executor read, over the even share.
    load: f64,
    /// The most of these.
    max_load: f64,
}

impl Stats {
    fn row(&mut self) -> String {
        self.latencies.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = self.latencies.len().max(1);
        let avg = self.latencies.iter().sum::<f64>() / n as f64;
        let p99 = self.latencies[(n * 99 / 100).min(n - 1)];
        format!(
            "{} | {:.1}% | {avg:.1} | {p99:.1} | {:.2} | {:.2}",
            self.misses,
            100.0 * (self.reads - self.misses) as f64 / self.reads.max(1) as f64,
            self.load / n as f64,
            self.max_load,
        )
    }
}

/// Zipf(1) over `0..n`, by inverse CDF.
struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    fn new(n: usize) -> Self {
        let mut acc = 0.0;
        let mut cdf = (1..=n)
            .map(|i| {
                acc += 1.0 / i as f64;
                acc
            })
            .collect::<Vec<_>>();
        cdf.iter_mut().for_each(|c| *c /= acc);
        Zipf { cdf }
    }

    fn sample(&self, rng: &mut StdRng) -> usize {
        self.cdf.partition_point(|c| *c < rng.r#gen::<f64>())
    }
}

/// `k` distinct hot parts of a table of `parts`, a hot key's rank not being its location.
fn lookups(rng: &mut StdRng, zipf: &Zipf, perm: &[usize], k: usize) -> Vec<usize> {
    let mut ids = Vec::with_capacity(k);
    while ids.len() < k {
        let id = perm[zipf.sample(rng)];
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    ids
}

fn shuffled(rng: &mut StdRng, n: usize) -> Vec<usize> {
    let mut perm = (0..n).collect::<Vec<_>>();
    for i in (1..n).rev() {
        perm.swap(i, rng.gen_range(0..=i));
    }
    perm
}

/// Selective queries left with `k` parts after pruning, over hot keys of 20,000 parts.
fn point_lookups(k: usize) -> Vec<Query> {
    let mut rng = StdRng::seed_from_u64(42);
    let zipf = Zipf::new(20_000);
    let perm = shuffled(&mut rng, 20_000);
    (0..30_000)
        .map(|q| Query {
            kind: "point",
            ids: lookups(&mut rng, &zipf, &perm, k),
            measure: q >= 10_000,
        })
        .collect()
}

/// Full scans of a table of `parts`, growing by `append` parts between scans, the new ones
/// first as in a snapshot.
fn full_scans(parts: usize, append: usize) -> Vec<Query> {
    (0..100)
        .map(|q| Query {
            kind: "scan",
            ids: (0..parts + q * append).rev().collect(),
            measure: q >= 10,
        })
        .collect()
}

/// One table of 4,000 parts under full scans, scans filtered to 10% and point lookups of 4
/// parts, interleaved.
fn mixed() -> Vec<Query> {
    let parts = 4_000;
    let mut rng = StdRng::seed_from_u64(7);
    let zipf = Zipf::new(parts);
    let perm = shuffled(&mut rng, parts);
    let mut queries = Vec::new();
    for round in 0..60 {
        let measure = round >= 10;
        queries.push(Query {
            kind: "scan",
            ids: (0..parts).collect(),
            measure,
        });
        for _ in 0..5 {
            let ids = (0..parts).filter(|_| rng.gen_range(0..10) == 0).collect();
            queries.push(Query {
                kind: "filtered",
                ids,
                measure,
            });
        }
        for _ in 0..50 {
            queries.push(Query {
                kind: "point",
                ids: lookups(&mut rng, &zipf, &perm, 4),
                measure,
            });
        }
    }
    queries
}

fn simulate(title: &str, capacity: usize, queries: &[Query], placements: &[Placement]) {
    let mut kinds = Vec::new();
    for query in queries {
        if !kinds.contains(&query.kind) {
            kinds.push(query.kind);
        }
    }
    println!("\n### {title}\n");
    println!(
        "| placement | query | storage reads | hit rate | avg ms | p99 ms | avg load | max load |"
    );
    println!("|---|---|---|---|---|---|---|---|");
    for placement in placements {
        let mut cluster = Cluster::new(capacity);
        let mut stats = kinds
            .iter()
            .map(|k| (*k, Stats::default()))
            .collect::<HashMap<_, _>>();
        for query in queries {
            cluster.run(*placement, query, stats.get_mut(query.kind).unwrap());
        }
        for kind in &kinds {
            let row = stats.get_mut(kind).unwrap().row();
            println!("| {placement:?} | {kind} | {row} |");
        }
    }
}

#[test]
#[ignore]
fn placement_sim() {
    let placements = [Placement::Before, Placement::Reshuffle, Placement::Home];
    for k in [1, 2, 4, 8, 16] {
        let title = format!("point lookups of {k} parts, caches of 1,000 parts each");
        simulate(&title, 1_000, &point_lookups(k), &placements);
    }
    simulate(
        "full scans of 40 segments, +1 segment per scan",
        0,
        &full_scans(40, 1),
        &placements,
    );
    simulate(
        "full scans of 2,000 blocks, +20 blocks per scan",
        0,
        &full_scans(2_000, 20),
        &placements,
    );
    simulate(
        "mixed, 4,000 parts, caches of 1,250 parts each",
        1_250,
        &mixed(),
        &placements,
    );
}
