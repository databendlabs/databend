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

//! A maintenance edit replaces immutable inputs, never a snapshot. Replaying
//! edits on a newer manifest cannot lose a concurrent refresh.
//!
//! Compaction uses a dynamic-level hybrid tiered-leveled policy:
//! - Levels `0..bottom` hold multiple sorted runs; `bottom` holds one leveled run.
//! - Low-R slices (empty/small/disjoint base overlap) promote directly to `bottom`
//!   to eliminate redundant L0->L1->L2 bounces.
//! - High-R small batches consolidate inside upper tiers via geometric size-ratio
//!   grouping under a bounded read-amplification cap, preventing both premature
//!   bottom rewrites and quadratic same-level rewrites.
//! - Oversized upper SSTs whose base overlap exceeds `budget` split along `bottom`
//!   fences so maintenance always makes forward progress.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;
use futures::StreamExt;
use futures::TryStreamExt;
use log::info;
use roaring::RoaringTreemap;
use serde::Deserialize;
use serde::Serialize;

use super::build::IndexTask;
use super::build::IndexTaskResult;
use super::build::IndexWorkers;
use super::build::Work;
use super::build::flush;
use super::build::partitions;
use super::codec::Key;
use super::directory::Directory;
use super::invalid;
use super::manifest::Manifest;
use super::manifest::Run;
use super::manifest::SstMeta;
use super::sst::Builder;
use super::sst::Cursor;
use super::sst::SST_BYTES;
use crate::FuseTable;
use crate::secondary_index::IndexWrite;

const FAN_IN: usize = 4;
const CAPACITY_RATIO: u64 = 8;
const TIER_TARGET_RATIO: u64 = 4;
const MIN_L1_CAP: u64 = (SST_BYTES as u64) * 8;
/// Direct L0->base promotion threshold: base overlap <= 1.25x upper bytes.
const DIRECT_BASE_R_PCT: u64 = 125;
/// Pre-base low-R promotion threshold at FAN_IN runs: base overlap <= 1.50x upper bytes.
const LOW_R_BASE_PCT: u64 = 150;
const SEVERE_DEAD_PCT: usize = 80;
const SCRUB_DEAD_PCT: usize = 35;
const MAX_SPLIT_CUTS: usize = 31;

#[derive(Clone, Serialize, Deserialize)]
pub struct Merge {
    files: Vec<SstMeta>,
    live: RoaringTreemap,
    lo: Key,
    hi: Key,
}

impl Merge {
    pub async fn execute(
        self,
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        write: IndexWrite,
    ) -> Result<IndexTaskResult> {
        let op = table.get_operator();
        let mut reads = futures::stream::iter(self.files)
            .map(|file| Cursor::open(&op, file, &self.lo, &self.hi))
            .buffer_unordered(8);
        let mut result = IndexTaskResult::default();
        let mut cursors = Vec::new();
        let mut heap = BinaryHeap::new();
        let mut heads = Vec::new();
        while let Some((mut cursor, bytes)) = reads.try_next().await? {
            result.read_bytes += bytes;
            if let Some(entry) = cursor.next(&self.live)? {
                heap.push(Reverse((entry.key, cursors.len())));
                heads.push((entry.seqs, entry.approximate));
                cursors.push(cursor);
            }
        }
        let mut builder = Builder::default();
        let mut seqs = Vec::new();
        let mut approximate = false;
        while let Some(Reverse((key, i))) = heap.pop() {
            if key >= self.hi {
                break;
            }
            let (values, approx) = &heads[i];
            if key >= self.lo {
                for &seq in values {
                    if self.live.contains(seq) {
                        seqs.push(seq);
                        approximate |= approx;
                    } else {
                        result.dropped += 1;
                    }
                }
            }
            if let Some(entry) = cursors[i].next(&self.live)? {
                heap.push(Reverse((entry.key, i)));
                heads[i] = (entry.seqs, entry.approximate);
            }
            if !seqs.is_empty() && heap.peek().is_none_or(|Reverse((next, _))| *next != key) {
                if seqs.len() > 1 {
                    seqs.sort_unstable();
                    seqs.dedup();
                }
                builder.push(&key, &seqs, approximate);
                seqs.clear();
                approximate = false;
                if builder.full() {
                    ctx.check_aborting()
                        .map_err(|e| e.with_context("maintaining a SECONDARY index"))?;
                    flush(&mut builder, table, write, &mut result).await?;
                }
            }
        }
        flush(&mut builder, table, write, &mut result).await?;
        Ok(result)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    DeadDrop,
    PromoteBase,
    Coalesce,
    L0Merge,
    TierMerge,
    SameTier,
    BaseSlice,
    Split,
    Scrub,
}

impl Reason {
    fn name(self) -> &'static str {
        match self {
            Self::DeadDrop => "dead_drop",
            Self::PromoteBase => "promote_base",
            Self::Coalesce => "coalesce",
            Self::L0Merge => "l0_merge",
            Self::TierMerge => "tier_merge",
            Self::SameTier => "same_tier",
            Self::BaseSlice => "lmax_slice",
            Self::Split => "split",
            Self::Scrub => "scrub",
        }
    }

    fn is_zero_io(self) -> bool {
        matches!(self, Self::DeadDrop | Self::PromoteBase | Self::Coalesce)
    }
}

struct Plan {
    reason: Reason,
    inputs: Vec<SstMeta>,
    target: u32,
    bottom: bool,
    split_cuts: Vec<Key>,
}

impl Plan {
    fn new(reason: Reason, inputs: Vec<SstMeta>, target: u32, bottom: bool) -> Self {
        Self {
            reason,
            inputs,
            target,
            bottom,
            split_cuts: Vec::new(),
        }
    }
}

pub struct Edit {
    plan: Plan,
    outputs: Vec<SstMeta>,
}

impl Edit {
    pub fn apply(&self, manifest: &mut Manifest) -> Result<bool> {
        let names: HashSet<_> = self.plan.inputs.iter().map(|f| &f.location).collect();
        if manifest
            .files()
            .filter(|f| names.contains(&f.location))
            .count()
            != names.len()
        {
            return Ok(false);
        }
        if self.plan.reason == Reason::PromoteBase
            && manifest.runs.iter().any(|r| r.level == self.plan.target)
        {
            return Ok(false);
        }
        if self.plan.reason == Reason::BaseSlice {
            for run in manifest.runs.iter().filter(|r| r.level == self.plan.target) {
                for existing in run.files.iter().filter(|f| !names.contains(&f.location)) {
                    if self.outputs.iter().any(|out| {
                        out.min_key <= existing.max_key && existing.min_key <= out.max_key
                    }) {
                        return Ok(false);
                    }
                }
            }
        }
        if self.plan.reason != Reason::DeadDrop {
            let base = self.plan.target + u32::from(!self.plan.bottom);
            manifest.base_level = manifest.base_level.max(base);
        }
        let mut replacement = self.outputs.clone();
        for run in &mut manifest.runs {
            let size = run.files.len();
            run.files.retain(|f| !names.contains(&f.location));
            if (matches!(self.plan.reason, Reason::Scrub | Reason::Split)
                && size != run.files.len())
                || (matches!(self.plan.reason, Reason::BaseSlice | Reason::PromoteBase)
                    && run.level == self.plan.target)
            {
                replacement.append(&mut run.files);
            }
        }
        manifest.runs.retain(|r| !r.files.is_empty());
        if !replacement.is_empty() {
            manifest.runs.push(Run::new(self.plan.target, replacement)?);
        }
        Ok(true)
    }
}

pub(crate) fn level_capacity(level: u32) -> u64 {
    capacity(level)
}

fn capacity(level: u32) -> u64 {
    (SST_BYTES as u64).saturating_mul(CAPACITY_RATIO.saturating_pow(level))
}

fn sum_bytes<'a>(files: impl IntoIterator<Item = &'a SstMeta>) -> u64 {
    files
        .into_iter()
        .map(|f| f.file_size)
        .fold(0u64, u64::saturating_add)
}

fn ratio_le_pct(num: u64, den: u64, pct: u64) -> bool {
    (num as u128) * 100 <= (den as u128) * (pct as u128)
}

fn sample_dead_ratio(file: &SstMeta, dir: &Directory) -> (usize, usize) {
    if !dir.intersects(file.min_block_seq, file.max_block_seq) {
        return (1, 1);
    }
    if file.block_sample.is_empty() {
        return (0, 1);
    }
    let dead = file
        .block_sample
        .iter()
        .filter(|&&seq| !dir.live_seqs.contains(seq))
        .count();
    (dead, file.block_sample.len())
}

fn live_bytes_est(file: &SstMeta, dir: &Directory) -> u64 {
    let (dead, total) = sample_dead_ratio(file, dir);
    ((file.file_size as u128 * (total - dead) as u128) / (total as u128)) as u64
}

fn dead_bytes_est(file: &SstMeta, dir: &Directory) -> u64 {
    file.file_size.saturating_sub(live_bytes_est(file, dir))
}

fn run_live_bytes(run: &Run, dir: &Directory) -> u64 {
    run.files
        .iter()
        .map(|f| live_bytes_est(f, dir))
        .fold(0u64, u64::saturating_add)
}

fn sum_run_live<'a>(runs: impl IntoIterator<Item = &'a Run>, dir: &Directory) -> u64 {
    runs.into_iter()
        .map(|r| run_live_bytes(r, dir))
        .fold(0u64, u64::saturating_add)
}

/// Exact worst-case point-lookup SST depth across `runs`.
fn max_key_overlap<'a>(runs: impl IntoIterator<Item = &'a Run>) -> usize {
    let mut events: Vec<(&[u8], u8)> = Vec::new();
    for run in runs {
        for file in &run.files {
            events.push((file.min_key.as_slice(), 0));
            events.push((file.max_key.as_slice(), 1));
        }
    }
    events.sort_unstable();
    let (mut cur, mut best) = (0usize, 0usize);
    for (_, kind) in events {
        if kind == 0 {
            cur += 1;
            best = best.max(cur);
        } else {
            cur -= 1;
        }
    }
    best
}

fn runs_disjoint(a: &Run, b: &Run) -> bool {
    max_key_overlap([a, b]) <= 1
}

fn base_overlaps<'a>(base_files: &'a [SstMeta], lo: &[u8], hi: &[u8]) -> &'a [SstMeta] {
    let start = base_files.partition_point(|b| b.max_key.as_slice() < lo);
    let pending = &base_files[start..];
    let len = pending.partition_point(|b| b.min_key.as_slice() <= hi);
    &pending[..len]
}

fn has_base_gap(base_files: &[SstMeta], left_hi: &[u8], right_lo: &[u8]) -> bool {
    let idx = base_files.partition_point(|b| b.min_key.as_slice() <= left_hi);
    base_files
        .get(idx)
        .is_some_and(|b| b.max_key.as_slice() < right_lo)
}

fn pick_disjoint_coalesce(runs: &[&Run]) -> Option<Vec<SstMeta>> {
    let min_file = (SST_BYTES as u64) / 4;
    let mut chosen: Vec<&SstMeta> = Vec::new();
    let mut run_count = 0usize;
    for run in runs {
        if run.files.iter().any(|f| f.file_size < min_file) {
            continue;
        }
        let disjoint = run.files.iter().all(|f| {
            chosen
                .iter()
                .all(|c| f.max_key < c.min_key || c.max_key < f.min_key)
        });
        if disjoint {
            chosen.extend(run.files.iter());
            run_count += 1;
        }
    }
    (run_count >= 2).then(|| chosen.into_iter().cloned().collect())
}

struct SliceBuilder<'a> {
    base_files: &'a [SstMeta],
    include_base: bool,
    budget: u64,
    chosen: Vec<&'a SstMeta>,
    chosen_locs: HashSet<&'a str>,
    hull_lo: Option<&'a [u8]>,
    hull_hi: Option<&'a [u8]>,
    src_bytes: u64,
}

impl<'a> SliceBuilder<'a> {
    fn new(base_files: &'a [SstMeta], include_base: bool, budget: u64) -> Self {
        Self {
            base_files,
            include_base,
            budget,
            chosen: Vec::new(),
            chosen_locs: HashSet::new(),
            hull_lo: None,
            hull_hi: None,
            src_bytes: 0,
        }
    }

    fn try_add(&mut self, f: &'a SstMeta) -> bool {
        let n_lo = self
            .hull_lo
            .map_or(f.min_key.as_slice(), |lo| lo.min(f.min_key.as_slice()));
        let n_hi = self
            .hull_hi
            .map_or(f.max_key.as_slice(), |hi| hi.max(f.max_key.as_slice()));
        let ov_bytes = if self.include_base {
            sum_bytes(base_overlaps(self.base_files, n_lo, n_hi))
        } else {
            0
        };
        if self
            .src_bytes
            .saturating_add(f.file_size)
            .saturating_add(ov_bytes)
            > self.budget
        {
            return false;
        }
        self.hull_lo = Some(n_lo);
        self.hull_hi = Some(n_hi);
        self.src_bytes = self.src_bytes.saturating_add(f.file_size);
        self.chosen.push(f);
        self.chosen_locs.insert(f.location.0.as_str());
        true
    }
}

/// Select a budget-bounded key-range slice across `selected_runs` starting at the
/// leftmost key reaching peak overlap, advancing the right frontier in lockstep by
/// smallest `max_key`.
fn pick_hotspot_slice<'a>(
    selected_runs: &[&'a Run],
    base_files: &'a [SstMeta],
    include_base: bool,
    budget: u64,
) -> (Vec<&'a SstMeta>, Vec<&'a SstMeta>) {
    let all_files: Vec<&SstMeta> = selected_runs.iter().flat_map(|r| r.files.iter()).collect();
    if all_files.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let total_src = sum_bytes(all_files.iter().copied());
    if !include_base && total_src <= budget {
        return (all_files, Vec::new());
    }
    if include_base {
        let lo_all = all_files
            .iter()
            .map(|f| f.min_key.as_slice())
            .min()
            .unwrap();
        let hi_all = all_files
            .iter()
            .map(|f| f.max_key.as_slice())
            .max()
            .unwrap();
        let ov_all = base_overlaps(base_files, lo_all, hi_all);
        if total_src.saturating_add(sum_bytes(ov_all)) <= budget {
            return (all_files, ov_all.iter().collect());
        }
    }

    let mut events: Vec<(&[u8], u8)> = Vec::with_capacity(all_files.len() * 2);
    for f in &all_files {
        events.push((f.min_key.as_slice(), 0));
        events.push((f.max_key.as_slice(), 1));
    }
    events.sort_unstable();
    let (mut cur, mut peak) = (0usize, 0usize);
    let mut hotspot = all_files[0].min_key.as_slice();
    for (k, kind) in events {
        if kind == 0 {
            cur += 1;
            if cur > peak {
                peak = cur;
                hotspot = k;
            }
        } else {
            cur -= 1;
        }
    }

    let mut covering: Vec<&SstMeta> = all_files
        .iter()
        .copied()
        .filter(|f| f.min_key.as_slice() <= hotspot && hotspot <= f.max_key.as_slice())
        .collect();
    let mut right_of: Vec<&SstMeta> = all_files
        .iter()
        .copied()
        .filter(|f| f.min_key.as_slice() > hotspot)
        .collect();
    covering.sort_unstable_by(|a, b| {
        a.max_key
            .cmp(&b.max_key)
            .then(a.file_size.cmp(&b.file_size))
    });
    right_of.sort_unstable_by(|a, b| a.max_key.cmp(&b.max_key).then(a.min_key.cmp(&b.min_key)));

    let mut sb = SliceBuilder::new(base_files, include_base, budget);
    for f in covering {
        sb.try_add(f);
    }
    if sb.chosen.is_empty() {
        return (Vec::new(), Vec::new());
    }

    for f in right_of {
        if include_base
            && let Some(hi) = sb.hull_hi
            && has_base_gap(base_files, hi, f.min_key.as_slice())
        {
            break;
        }
        if !sb.try_add(f) {
            break;
        }
    }

    if let (Some(lo), Some(hi)) = (sb.hull_lo, sb.hull_hi) {
        for f in all_files {
            if !sb.chosen_locs.contains(f.location.0.as_str())
                && f.min_key.as_slice() <= hi
                && f.max_key.as_slice() >= lo
            {
                sb.try_add(f);
            }
        }
    }

    let ov_final = if include_base {
        base_overlaps(base_files, sb.hull_lo.unwrap(), sb.hull_hi.unwrap())
            .iter()
            .collect()
    } else {
        Vec::new()
    };
    (sb.chosen, ov_final)
}

/// Score-driven contiguous `BaseSlice` selection maximizing
/// `(upper_bytes + base_dead_bytes) / total_bytes`, breaking ties toward retiring
/// more upper bytes while preserving untouched base gaps.
fn pick_best_base_slice<'a>(
    mut sources: Vec<&'a SstMeta>,
    base_files: &'a [SstMeta],
    dir: &Directory,
    budget: u64,
) -> (Vec<&'a SstMeta>, Vec<&'a SstMeta>) {
    sources.sort_unstable_by(|a, b| a.min_key.cmp(&b.min_key).then(a.max_key.cmp(&b.max_key)));
    let mut best_src: Vec<&SstMeta> = Vec::new();
    let mut best_base: Vec<&SstMeta> = Vec::new();
    let (mut best_num, mut best_den, mut best_upper) = (0u128, 1u128, 0u64);

    for start in 0..sources.len() {
        let f0 = sources[start];
        let hull_lo = f0.min_key.as_slice();
        let mut hull_hi = f0.max_key.as_slice();
        let mut cur_ov = base_overlaps(base_files, hull_lo, hull_hi);
        let mut cur_base_bytes = sum_bytes(cur_ov);
        if f0.file_size.saturating_add(cur_base_bytes) > budget {
            continue;
        }
        let mut cur_src = vec![f0];
        let mut cur_src_bytes = f0.file_size;

        for &fj in &sources[start + 1..] {
            if has_base_gap(base_files, hull_hi, fj.min_key.as_slice()) {
                break;
            }
            let n_hi = hull_hi.max(fj.max_key.as_slice());
            let n_ov = base_overlaps(base_files, hull_lo, n_hi);
            let n_base_bytes = sum_bytes(n_ov);
            if cur_src_bytes
                .saturating_add(fj.file_size)
                .saturating_add(n_base_bytes)
                > budget
            {
                break;
            }
            hull_hi = n_hi;
            cur_src.push(fj);
            cur_src_bytes = cur_src_bytes.saturating_add(fj.file_size);
            cur_ov = n_ov;
            cur_base_bytes = n_base_bytes;
        }

        let base_dead = cur_ov
            .iter()
            .map(|b| dead_bytes_est(b, dir))
            .fold(0u64, u64::saturating_add);
        let num = (cur_src_bytes as u128) + (base_dead as u128);
        let den = cur_src_bytes.saturating_add(cur_base_bytes).max(1) as u128;
        let (lhs, rhs) = (num * best_den, best_num * den);
        if best_src.is_empty() || lhs > rhs || (lhs == rhs && cur_src_bytes > best_upper) {
            (best_num, best_den, best_upper) = (num, den, cur_src_bytes);
            best_src = cur_src;
            best_base = cur_ov.iter().collect();
        }
    }
    (best_src, best_base)
}

/// Geometric size-ratio subset selection within a tiered level:
/// - Pair seed (`len == 1`): `next <= 2 * acc` (within 2x, >= 1.5x growth).
/// - Extension (`len >= 2`): `next <= acc` (strict doubling for every larger run included).
fn pick_size_tiered_group<'a>(
    runs: &[&'a Run],
    dir: &Directory,
    min_group: usize,
) -> Option<Vec<&'a Run>> {
    let mut ordered: Vec<(u64, u64, &Run)> = runs
        .iter()
        .map(|&r| {
            let oldest = r
                .files
                .iter()
                .map(|f| f.min_block_seq)
                .min()
                .unwrap_or(u64::MAX);
            (run_live_bytes(r, dir), oldest, r)
        })
        .collect();
    ordered.sort_unstable_by_key(|&(live, oldest, _)| (live, oldest));

    for s in 0..ordered.len() {
        let mut group = vec![ordered[s].2];
        let mut acc = ordered[s].0.max(1);
        for &(sz, _, run) in &ordered[s + 1..] {
            let limit = if group.len() == 1 {
                acc.saturating_mul(2)
            } else {
                acc
            };
            if sz <= limit {
                group.push(run);
                acc = acc.saturating_add(sz);
            } else {
                break;
            }
        }
        if group.len() >= min_group && max_key_overlap(group.iter().copied()) >= 2 {
            return Some(group);
        }
    }
    None
}

/// Collect up to one highest-reclaim contiguous dirty span per distinct run
/// within `budget`, ordered by reclaim ratio so `maintain` can scrub independent
/// runs in parallel in a single wave.
fn select_scrub_batch(
    manifest: &Manifest,
    bottom: u32,
    budget: u64,
    min_dead_pct: usize,
) -> Vec<Plan> {
    let dir = &manifest.directory;
    let mut per_run: Vec<(u64, u64, Plan)> = Vec::new();

    for run in &manifest.runs {
        let files = &run.files;
        let mut best: Option<(u64, u64, Plan)> = None;
        let mut i = 0;
        while i < files.len() {
            let (dead, total) = sample_dead_ratio(&files[i], dir);
            if files[i].block_sample.is_empty()
                || dead * 100 < total * min_dead_pct
                || files[i].file_size > budget
            {
                i += 1;
                continue;
            }
            let mut span = vec![files[i].clone()];
            let mut read_bytes = files[i].file_size;
            let mut dead_bytes = dead_bytes_est(&files[i], dir);
            let mut j = i + 1;
            while j < files.len() {
                let (dj, totj) = sample_dead_ratio(&files[j], dir);
                if !files[j].block_sample.is_empty()
                    && dj * 100 >= totj * SCRUB_DEAD_PCT
                    && read_bytes.saturating_add(files[j].file_size) <= budget
                {
                    span.push(files[j].clone());
                    read_bytes = read_bytes.saturating_add(files[j].file_size);
                    dead_bytes = dead_bytes.saturating_add(dead_bytes_est(&files[j], dir));
                    j += 1;
                } else {
                    break;
                }
            }
            let live_est = read_bytes.saturating_sub(dead_bytes);
            if live_est > 0 && live_est < (SST_BYTES as u64) / 4 {
                let small_neighbor = |f: &&SstMeta| {
                    f.file_size < (SST_BYTES as u64) / 2
                        && read_bytes.saturating_add(f.file_size) <= budget
                };
                let neighbor = files.get(j).filter(small_neighbor).or_else(|| {
                    i.checked_sub(1)
                        .and_then(|k| files.get(k))
                        .filter(small_neighbor)
                });
                if let Some(n) = neighbor {
                    span.push(n.clone());
                    read_bytes = read_bytes.saturating_add(n.file_size);
                    dead_bytes = dead_bytes.saturating_add(dead_bytes_est(n, dir));
                }
            }
            let replace = match &best {
                None => true,
                Some((bd, br, _)) => {
                    let lhs = (dead_bytes as u128) * (*br as u128);
                    let rhs = (*bd as u128) * (read_bytes.max(1) as u128);
                    lhs > rhs || (lhs == rhs && dead_bytes > *bd)
                }
            };
            if replace {
                best = Some((
                    dead_bytes,
                    read_bytes.max(1),
                    Plan::new(Reason::Scrub, span, run.level, run.level == bottom),
                ));
            }
            i = j;
        }
        if let Some(item) = best {
            per_run.push(item);
        }
    }

    per_run.sort_unstable_by(|(da, ra, _), (db, rb, _)| {
        let lhs = (*db as u128) * (*ra as u128);
        let rhs = (*da as u128) * (*rb as u128);
        lhs.cmp(&rhs).then_with(|| db.cmp(da))
    });

    let mut chosen = Vec::new();
    let mut rem = budget;
    for (_, _, plan) in per_run {
        let sz = sum_bytes(&plan.inputs);
        if sz <= rem {
            rem = rem.saturating_sub(sz);
            chosen.push(plan);
        }
    }
    chosen
}

/// Pick the highest-reclaim contiguous dirty span within one run up to `budget`.
fn select_batched_scrub(
    manifest: &Manifest,
    bottom: u32,
    budget: u64,
    min_dead_pct: usize,
) -> Option<Plan> {
    select_scrub_batch(manifest, bottom, budget, min_dead_pct)
        .into_iter()
        .next()
}

/// Deterministic canonical fence grid derived solely from `base_files` so that
/// multiple upper runs split or merged into `bottom - 1` land on identical base
/// boundaries, enabling a single `BaseSlice` to co-retire stacked upper slices.
fn canonical_base_cuts(
    base_files: &[SstMeta],
    lo: &[u8],
    hi: &[u8],
    target_base_chunk: u64,
    max_cuts: usize,
) -> Vec<Key> {
    let mut grid = Vec::new();
    let mut acc = 0u64;
    for b in base_files {
        if acc > 0 && acc.saturating_add(b.file_size) > target_base_chunk {
            grid.push(b.min_key.clone());
            acc = 0;
        }
        acc = acc.saturating_add(b.file_size);
    }
    let mut cuts: Vec<Key> = grid
        .into_iter()
        .filter(|c| c.as_slice() > lo && c.as_slice() <= hi)
        .collect();
    if cuts.is_empty() {
        let ov = base_overlaps(base_files, lo, hi);
        if ov.len() >= 2 {
            let mid = &ov[ov.len() / 2];
            if mid.min_key.as_slice() > lo && mid.min_key.as_slice() <= hi {
                cuts.push(mid.min_key.clone());
            } else if let Some(b) = ov
                .iter()
                .find(|b| b.min_key.as_slice() > lo && b.min_key.as_slice() <= hi)
            {
                cuts.push(b.min_key.clone());
            }
        }
    }
    if cuts.len() > max_cuts && max_cuts > 0 {
        let step = cuts.len().div_ceil(max_cuts);
        cuts = cuts.into_iter().step_by(step).collect();
    }
    cuts.dedup();
    cuts
}

/// Co-split one or more wide upper files onto canonical `base_files` fences.
/// When 2+ wide files fit inside `budget`, merges and splits them together via
/// `SameTier` to simultaneously reduce overlap and align them for high-yield
/// `BaseSlice` draining; when only 1 fits, emits a single-file `Split`.
fn select_split_plan(
    sources: &[&SstMeta],
    base_files: &[SstMeta],
    level: u32,
    budget: u64,
) -> Option<Plan> {
    let mut wide: Vec<(&SstMeta, u64)> = sources
        .iter()
        .copied()
        .filter(|f| f.file_size > 0 && f.file_size <= budget)
        .filter_map(|f| {
            let ov = base_overlaps(base_files, f.min_key.as_slice(), f.max_key.as_slice());
            let ov_bytes = sum_bytes(ov);
            (ov.len() >= 2 && f.file_size.saturating_add(ov_bytes) > budget)
                .then_some((f, ov_bytes))
        })
        .collect();
    if wide.is_empty() {
        return None;
    }
    wide.sort_unstable_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| b.0.file_size.cmp(&a.0.file_size))
    });

    let mut chosen = vec![wide[0].0];
    let mut acc = wide[0].0.file_size;
    let mut hull_lo = wide[0].0.min_key.as_slice();
    let mut hull_hi = wide[0].0.max_key.as_slice();
    // Greedily pack additional overlapping wide files up to `budget` so one
    // pass both collapses overlap and aligns multiple runs onto the same grid.
    for &(f, _) in &wide[1..] {
        if f.min_key.as_slice() <= hull_hi
            && f.max_key.as_slice() >= hull_lo
            && acc.saturating_add(f.file_size) <= budget
        {
            chosen.push(f);
            acc = acc.saturating_add(f.file_size);
            hull_lo = hull_lo.min(f.min_key.as_slice());
            hull_hi = hull_hi.max(f.max_key.as_slice());
        }
    }

    let target_chunk = (budget * 55 / 100).max(1);
    let cuts = canonical_base_cuts(base_files, hull_lo, hull_hi, target_chunk, MAX_SPLIT_CUTS);
    if cuts.is_empty() {
        return None;
    }
    let reason = if chosen.len() >= 2 {
        Reason::SameTier
    } else {
        Reason::Split
    };
    Some(Plan {
        reason,
        inputs: chosen.into_iter().cloned().collect(),
        target: level,
        bottom: false,
        split_cuts: cuts,
    })
}

fn select(manifest: &Manifest, budget: u64, full_budget: u64, spent_io: bool) -> Option<Plan> {
    let dir = &manifest.directory;

    // Priority 1: Zero-I/O dead file drop.
    let dead: Vec<SstMeta> = manifest
        .files()
        .filter(|f| !dir.intersects(f.min_block_seq, f.max_block_seq))
        .cloned()
        .collect();
    if !dead.is_empty() {
        return Some(Plan::new(Reason::DeadDrop, dead, 0, false));
    }

    // Priority 2: Dynamic bottom level & zero-I/O base promotion when live base exceeds capacity.
    let mut bottom = manifest.base_level.max(2);
    let base_run = manifest.runs.iter().find(|r| r.level == bottom);
    let base_live = base_run.map_or(0, |r| run_live_bytes(r, dir));
    if base_live > capacity(bottom) {
        if let Some(run) = base_run
            && !manifest.runs.iter().any(|r| r.level == bottom + 1)
        {
            return Some(Plan::new(
                Reason::PromoteBase,
                run.files.clone(),
                bottom + 1,
                true,
            ));
        }
        bottom += 1;
    } else if base_run.is_none() {
        let non_l0_live = sum_run_live(manifest.runs.iter().filter(|r| r.level > 0), dir);
        while non_l0_live > capacity(bottom) {
            bottom += 1;
        }
    }

    // Stop chasing tiny leftover scraps after already performing productive I/O in this round.
    if spent_io
        && full_budget >= 2 * SST_BYTES as u64
        && budget < (full_budget / 4).min(2 * SST_BYTES as u64)
    {
        return None;
    }

    // Priority 3: Urgent severe-dead scrub (>= 80% dead).
    if let Some(plan) = select_batched_scrub(manifest, bottom, budget, SEVERE_DEAD_PCT) {
        return Some(plan);
    }

    let base_run = manifest.runs.iter().find(|r| r.level == bottom);
    let base_files = base_run.map_or(&[][..], |r| r.files.as_slice());
    let base_live = base_run.map_or(0, |r| run_live_bytes(r, dir));
    let max_ra = 8usize.saturating_add(bottom.saturating_sub(2) as usize * 2);
    let total_ra = max_key_overlap(&manifest.runs);

    // Priority 4: Level 0 (disjoint coalesce, large disjoint base settlement, low-R direct-to-base, L0->L1).
    let l0_runs: Vec<&Run> = manifest.runs.iter().filter(|r| r.level == 0).collect();
    let l0_overlap = max_key_overlap(l0_runs.iter().copied());
    let l0_live = sum_run_live(l0_runs.iter().copied(), dir);

    if l0_runs.len() >= FAN_IN
        && let Some(inputs) = pick_disjoint_coalesce(&l0_runs)
    {
        return Some(Plan::new(Reason::Coalesce, inputs, 0, false));
    }

    if l0_overlap == 1 && l0_live > MIN_L1_CAP {
        let sources: Vec<&SstMeta> = l0_runs.iter().flat_map(|r| r.files.iter()).collect();
        let (src_b, ov_b) = pick_best_base_slice(sources, base_files, dir, budget);
        if !src_b.is_empty()
            && ratio_le_pct(
                sum_bytes(ov_b.iter().copied()),
                sum_bytes(src_b.iter().copied()),
                DIRECT_BASE_R_PCT,
            )
        {
            let mut inputs: Vec<SstMeta> = src_b.into_iter().cloned().collect();
            inputs.extend(ov_b.into_iter().cloned());
            return Some(Plan::new(Reason::BaseSlice, inputs, bottom, true));
        }
    }

    if l0_overlap >= FAN_IN || l0_runs.len() >= FAN_IN {
        let (src_b, ov_b) = pick_hotspot_slice(&l0_runs, base_files, true, budget);
        if !src_b.is_empty() {
            let src_sz = sum_bytes(src_b.iter().copied());
            let ov_sz = sum_bytes(ov_b.iter().copied());
            let lo_s = src_b.iter().map(|f| f.min_key.as_slice()).min().unwrap();
            let hi_s = src_b.iter().map(|f| f.max_key.as_slice()).max().unwrap();
            let mid_ov: Vec<&SstMeta> = manifest
                .runs
                .iter()
                .filter(|r| r.level > 0 && r.level < bottom)
                .flat_map(|r| r.files.iter())
                .filter(|f| f.max_key.as_slice() >= lo_s && f.min_key.as_slice() <= hi_s)
                .collect();
            if !mid_ov.is_empty() {
                let n_lo = mid_ov
                    .iter()
                    .map(|f| f.min_key.as_slice())
                    .fold(lo_s, Ord::min);
                let n_hi = mid_ov
                    .iter()
                    .map(|f| f.max_key.as_slice())
                    .fold(hi_s, Ord::max);
                let n_ov = base_overlaps(base_files, n_lo, n_hi);
                let upper_sz = src_sz.saturating_add(sum_bytes(mid_ov.iter().copied()));
                let n_ov_sz = sum_bytes(n_ov);
                if upper_sz.saturating_add(n_ov_sz) <= budget
                    && ratio_le_pct(n_ov_sz, upper_sz, DIRECT_BASE_R_PCT)
                {
                    let mut inputs: Vec<SstMeta> = src_b.into_iter().cloned().collect();
                    inputs.extend(mid_ov.into_iter().cloned());
                    inputs.extend(n_ov.iter().cloned());
                    return Some(Plan::new(Reason::BaseSlice, inputs, bottom, true));
                }
            }
            if ratio_le_pct(ov_sz, src_sz, DIRECT_BASE_R_PCT) && (src_b.len() >= 2 || ov_sz == 0) {
                let mut inputs: Vec<SstMeta> = src_b.into_iter().cloned().collect();
                inputs.extend(ov_b.into_iter().cloned());
                return Some(Plan::new(Reason::BaseSlice, inputs, bottom, true));
            }
        }
        let (src, _) = pick_hotspot_slice(&l0_runs, &[], false, budget);
        if src.len() >= 2 {
            let src_sz = sum_bytes(src.iter().copied());
            let mut plan = Plan::new(
                Reason::L0Merge,
                src.iter().copied().cloned().collect(),
                1,
                false,
            );
            // When L1 feeds `bottom` directly and `base` exceeds the compaction
            // budget, align larger L0->L1 merges onto canonical base fences so
            // they do not keep injecting un-drainable wide L1 files.
            if bottom == 2 && base_live > full_budget && src_sz >= (SST_BYTES as u64) / 2 {
                let lo = src.iter().map(|f| f.min_key.as_slice()).min().unwrap();
                let hi = src.iter().map(|f| f.max_key.as_slice()).max().unwrap();
                let max_cuts = (src_sz / (8 << 20)).clamp(2, MAX_SPLIT_CUTS as u64) as usize;
                let target_chunk = (full_budget * 55 / 100).max(1);
                plan.split_cuts = canonical_base_cuts(base_files, lo, hi, target_chunk, max_cuts);
            }
            return Some(plan);
        }
    }

    // Priority 5: Intermediate tiered levels (`1..bottom`).
    for level in 1..bottom {
        let runs: Vec<&Run> = manifest.runs.iter().filter(|r| r.level == level).collect();
        if runs.is_empty() {
            continue;
        }
        if runs.len() >= FAN_IN
            && let Some(inputs) = pick_disjoint_coalesce(&runs)
        {
            return Some(Plan::new(Reason::Coalesce, inputs, level, false));
        }

        let lv_live = sum_run_live(runs.iter().copied(), dir);
        let lv_overlap = max_key_overlap(runs.iter().copied());
        let steps = bottom - level;
        let dyn_cap = base_live / TIER_TARGET_RATIO.saturating_pow(steps).max(1);
        let min_cap = MIN_L1_CAP.saturating_mul(TIER_TARGET_RATIO.saturating_pow(level - 1));
        let tcap = min_cap.max(dyn_cap);

        if level + 1 == bottom {
            let sources: Vec<&SstMeta> = runs.iter().flat_map(|r| r.files.iter()).collect();
            let (src_b, ov_b) = pick_best_base_slice(sources.clone(), base_files, dir, budget);
            let want_base = lv_live > tcap
                || (!src_b.is_empty()
                    && (lv_overlap >= FAN_IN || runs.len() >= FAN_IN)
                    && ratio_le_pct(
                        sum_bytes(ov_b.iter().copied()),
                        sum_bytes(src_b.iter().copied()),
                        LOW_R_BASE_PCT,
                    ));
            if want_base {
                let poor_base_yield = lv_live > tcap
                    && !src_b.is_empty()
                    && sum_bytes(src_b.iter().copied()).saturating_mul(6)
                        < sum_bytes(ov_b.iter().copied());
                if !src_b.is_empty() && !poor_base_yield {
                    let mut inputs: Vec<SstMeta> = src_b.into_iter().cloned().collect();
                    inputs.extend(ov_b.into_iter().cloned());
                    return Some(Plan::new(Reason::BaseSlice, inputs, bottom, true));
                }
                if !spent_io
                    && let Some(split) = select_split_plan(&sources, base_files, level, budget)
                {
                    return Some(split);
                }
                if !src_b.is_empty() {
                    let mut inputs: Vec<SstMeta> = src_b.into_iter().cloned().collect();
                    inputs.extend(ov_b.into_iter().cloned());
                    return Some(Plan::new(Reason::BaseSlice, inputs, bottom, true));
                }
                if spent_io {
                    continue;
                }
                if lv_overlap >= 2
                    && let Some(grp) = pick_size_tiered_group(&runs, dir, 2)
                {
                    let (src, _) = pick_hotspot_slice(&grp, &[], false, budget);
                    if src.len() >= 2 {
                        return Some(Plan::new(
                            Reason::SameTier,
                            src.into_iter().cloned().collect(),
                            level,
                            false,
                        ));
                    }
                }
            }
        } else if lv_live > tcap {
            let (src, _) = pick_hotspot_slice(&runs, &[], false, budget);
            if !src.is_empty() {
                return Some(Plan::new(
                    Reason::TierMerge,
                    src.into_iter().cloned().collect(),
                    level + 1,
                    false,
                ));
            }
        }

        if (lv_overlap >= FAN_IN || runs.len() >= FAN_IN)
            && let Some(grp) = pick_size_tiered_group(&runs, dir, FAN_IN - 1)
        {
            let (src, _) = pick_hotspot_slice(&grp, &[], false, budget);
            if src.len() >= 2 {
                return Some(Plan::new(
                    Reason::SameTier,
                    src.into_iter().cloned().collect(),
                    level,
                    false,
                ));
            }
        }
    }

    // Priority 6: Hard read-amplification cap across non-bottom tiers.
    if total_ra >= max_ra {
        for strict in [true, false] {
            let mut best: Option<(Plan, u64, usize)> = None;
            for level in (0..bottom).rev() {
                let runs: Vec<&Run> = manifest.runs.iter().filter(|r| r.level == level).collect();
                if max_key_overlap(runs.iter().copied()) < 2 {
                    continue;
                }
                let grp = pick_size_tiered_group(&runs, dir, 2).or_else(|| {
                    if strict {
                        return None;
                    }
                    let mut ordered: Vec<(u64, &Run)> =
                        runs.iter().map(|&r| (run_live_bytes(r, dir), r)).collect();
                    ordered.sort_unstable_by_key(|&(live, _)| live);
                    for i in 0..ordered.len() {
                        for j in (i + 1)..ordered.len() {
                            if !runs_disjoint(ordered[i].1, ordered[j].1) {
                                return Some(vec![ordered[i].1, ordered[j].1]);
                            }
                        }
                    }
                    None
                });
                let Some(grp) = grp else {
                    continue;
                };
                let (src, _) = pick_hotspot_slice(&grp, &[], false, budget);
                if src.len() < 2 {
                    continue;
                }
                let cost = sum_bytes(src.iter().copied());
                let elim = grp.len().saturating_sub(1).max(1);
                if best.as_ref().is_none_or(|(_, bc, be)| {
                    (cost as u128) * (*be as u128) < (*bc as u128) * (elim as u128)
                }) {
                    let (reason, target) = if level == 0 {
                        (Reason::L0Merge, 1)
                    } else {
                        (Reason::SameTier, level)
                    };
                    best = Some((
                        Plan::new(reason, src.into_iter().cloned().collect(), target, false),
                        cost,
                        elim,
                    ));
                }
            }
            if let Some((plan, _, _)) = best {
                return Some(plan);
            }
        }
    }

    // Priority 7: Background batched scrub (>= 35% dead).
    select_batched_scrub(manifest, bottom, budget, SCRUB_DEAD_PCT)
}

fn ranges_from_cuts(cuts: &[Key]) -> Vec<(Key, Key)> {
    let mut bounds = Vec::with_capacity(cuts.len() + 2);
    bounds.push(vec![]);
    bounds.extend(cuts.iter().cloned());
    bounds.push(vec![2]);
    bounds.dedup();
    bounds
        .windows(2)
        .map(|pair| (pair[0].clone(), pair[1].clone()))
        .collect()
}

fn weighted_samples(inputs: &[SstMeta]) -> Vec<Key> {
    let mut samples = Vec::new();
    for f in inputs {
        samples.push(f.min_key.clone());
        if f.split_keys.is_empty() {
            continue;
        }
        let want = ((f.file_size / (4 << 20)) as usize).clamp(1, f.split_keys.len());
        let step = f.split_keys.len().div_ceil(want);
        for key in f.split_keys.iter().step_by(step) {
            samples.push(key.clone());
        }
    }
    samples
}

fn merge_ranges(plan: &Plan, dir: &Directory, max_conc: usize) -> Vec<(Key, Key)> {
    if !plan.split_cuts.is_empty() {
        return ranges_from_cuts(&plan.split_cuts);
    }
    // A scrub decodes every source block, including all the stale entries.
    let work = if plan.reason == Reason::Scrub {
        sum_bytes(&plan.inputs)
    } else {
        plan.inputs
            .iter()
            .map(|f| live_bytes_est(f, dir))
            .fold(0u64, u64::saturating_add)
    };
    let parts = if work < SST_BYTES as u64 {
        1
    } else {
        (work.div_ceil(SST_BYTES as u64) as usize).clamp(1, max_conc.max(1))
    };
    if parts == 1 {
        return vec![(vec![], vec![2])];
    }
    partitions(weighted_samples(&plan.inputs), parts)
}

pub async fn maintain(
    manifest: &mut Manifest,
    mut budget: u64,
    workers: &dyn IndexWorkers,
    info: &TableInfo,
    write: IndexWrite,
    threads: usize,
) -> Result<Vec<Edit>> {
    let full_budget = budget;
    let max_conc = (threads.clamp(1, 8) * workers.nodes()).max(1);
    let mut edits = Vec::new();
    let mut spent_io = false;
    while budget > 0
        && let Some(plan) = select(manifest, budget, full_budget, spent_io)
    {
        let start = Instant::now();
        let overlap_before = max_key_overlap(&manifest.runs);

        // Execute disjoint per-run scrub plans in one concurrent wave instead
        // of serializing many small single-partition scrubs across runs.
        if plan.reason == Reason::Scrub {
            let bottom = manifest.base_level.max(2);
            let severe = select_scrub_batch(manifest, bottom, budget, SEVERE_DEAD_PCT);
            let batch = if !severe.is_empty() {
                severe
            } else {
                select_scrub_batch(manifest, bottom, budget, SCRUB_DEAD_PCT)
            };
            let plans = if batch.is_empty() { vec![plan] } else { batch };
            let batch_size: u64 = plans.iter().map(|p| sum_bytes(&p.inputs)).sum();
            budget = budget.saturating_sub(batch_size.max(1));
            spent_io = true;

            let mut tasks = Vec::new();
            let mut per_plan_parts = Vec::with_capacity(plans.len());
            let mut task_idx = 0usize;
            for (pi, p) in plans.iter().enumerate() {
                let ranges = merge_ranges(p, &manifest.directory, max_conc);
                per_plan_parts.push(ranges.len());
                for (lo, hi) in ranges {
                    let files = p
                        .inputs
                        .iter()
                        .filter(|f| f.max_key >= lo && f.min_key < hi)
                        .cloned()
                        .collect();
                    let worker_slot = task_idx;
                    task_idx += 1;
                    tasks.push((pi, worker_slot, Merge {
                        files,
                        live: manifest.directory.live_seqs.clone(),
                        lo,
                        hi,
                    }));
                }
            }
            let mut per_plan_out: Vec<(Vec<SstMeta>, u64, u64)> =
                (0..plans.len()).map(|_| (Vec::new(), 0, 0)).collect();
            let mut results = futures::stream::iter(tasks)
                .map(|(pi, slot, merge)| async move {
                    let res = workers
                        .execute(slot, IndexTask {
                            table: info.clone(),
                            write,
                            work: Work::Merge(merge),
                        })
                        .await?;
                    Ok::<_, databend_common_exception::ErrorCode>((pi, res))
                })
                .buffer_unordered(max_conc);
            while let Some((pi, res)) = results.try_next().await? {
                per_plan_out[pi].0.extend(res.files);
                per_plan_out[pi].1 += res.dropped;
                per_plan_out[pi].2 += res.read_bytes;
            }
            let elapsed_ms = start.elapsed().as_millis() as u64;
            let plan_count = plans.len() as u64;
            for ((p, (outputs, dropped, read_bytes)), part_count) in
                plans.into_iter().zip(per_plan_out).zip(per_plan_parts)
            {
                let written = sum_bytes(&outputs);
                let input_ssts = p.inputs.len();
                let output_ssts = outputs.len();
                let target_level = p.target;
                let edit = Edit { plan: p, outputs };
                if !edit.apply(manifest)? {
                    return Err(invalid("maintenance input disappeared"));
                }
                let overlap_after = max_key_overlap(&manifest.runs);
                let dir = &manifest.directory;
                let upper_live_bytes =
                    sum_run_live(manifest.runs.iter().filter(|r| r.level < bottom), dir);
                let base_live_bytes =
                    sum_run_live(manifest.runs.iter().filter(|r| r.level == bottom), dir);
                info!(
                    event = "secondary_index.maintenance",
                    trigger_reason = "scrub",
                    target_level = target_level,
                    partitions = part_count,
                    input_ssts = input_ssts,
                    output_ssts = output_ssts,
                    read_bytes = read_bytes,
                    written_bytes = written,
                    dead_postings_dropped = dropped,
                    duration_ms = elapsed_ms / plan_count.max(1),
                    write_amplification = written as f64 / read_bytes.max(1) as f64,
                    max_overlap_before = overlap_before,
                    max_overlap_after = overlap_after,
                    upper_live_bytes = upper_live_bytes,
                    base_live_bytes = base_live_bytes;
                    "Secondary index maintenance"
                );
                edits.push(edit);
            }
            continue;
        }

        let mut outputs = Vec::new();
        let mut dropped = 0u64;
        let mut read_bytes = 0u64;
        let mut part_count = 0usize;

        if plan.reason == Reason::DeadDrop {
            dropped = plan.inputs.iter().map(|f| f.num_postings).sum();
        } else if plan.reason.is_zero_io() {
            outputs = plan.inputs.clone();
        } else {
            let size = sum_bytes(&plan.inputs);
            budget = budget.saturating_sub(size.max(1));
            spent_io = true;
            let ranges = merge_ranges(&plan, &manifest.directory, max_conc);
            part_count = ranges.len();
            let mut results = futures::stream::iter(ranges.into_iter().enumerate())
                .map(|(i, (lo, hi))| {
                    let files = plan
                        .inputs
                        .iter()
                        .filter(|f| f.max_key >= lo && f.min_key < hi)
                        .cloned()
                        .collect();
                    workers.execute(i, IndexTask {
                        table: info.clone(),
                        write,
                        work: Work::Merge(Merge {
                            files,
                            live: manifest.directory.live_seqs.clone(),
                            lo,
                            hi,
                        }),
                    })
                })
                .buffer_unordered(max_conc);
            while let Some(result) = results.try_next().await? {
                outputs.extend(result.files);
                dropped += result.dropped;
                read_bytes += result.read_bytes;
            }
        }

        let written = sum_bytes(&outputs);
        let trigger_reason = plan.reason.name();
        let input_ssts = plan.inputs.len();
        let output_ssts = outputs.len();
        let target_level = plan.target;
        let edit = Edit { plan, outputs };
        if !edit.apply(manifest)? {
            return Err(invalid("maintenance input disappeared"));
        }
        let overlap_after = max_key_overlap(&manifest.runs);
        let bottom = manifest.base_level.max(2);
        let dir = &manifest.directory;
        let upper_live_bytes = sum_run_live(manifest.runs.iter().filter(|r| r.level < bottom), dir);
        let base_live_bytes = sum_run_live(manifest.runs.iter().filter(|r| r.level == bottom), dir);
        info!(
            event = "secondary_index.maintenance",
            trigger_reason = trigger_reason,
            target_level = target_level,
            partitions = part_count,
            input_ssts = input_ssts,
            output_ssts = output_ssts,
            read_bytes = read_bytes,
            written_bytes = written,
            dead_postings_dropped = dropped,
            duration_ms = start.elapsed().as_millis() as u64,
            write_amplification = written as f64 / read_bytes.max(1) as f64,
            max_overlap_before = overlap_before,
            max_overlap_after = overlap_after,
            upper_live_bytes = upper_live_bytes,
            base_live_bytes = base_live_bytes;
            "Secondary index maintenance"
        );
        edits.push(edit);
    }
    Ok(edits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secondary_index::lsm::directory::Directory;

    fn file(id: u8) -> SstMeta {
        SstMeta {
            location: (id.to_string(), 1),
            min_key: vec![id],
            max_key: vec![id + 1],
            file_size: 100,
            min_block_seq: 1,
            max_block_seq: 100,
            block_sample: vec![1; 64],
            ..Default::default()
        }
    }

    fn sized_file(id: &str, lo: u8, hi: u8, file_size: u64) -> SstMeta {
        SstMeta {
            location: (id.to_string(), 1),
            min_key: vec![1, lo],
            max_key: vec![1, hi],
            file_size,
            min_block_seq: 1,
            max_block_seq: 100,
            block_sample: vec![1; 64],
            ..Default::default()
        }
    }

    fn manifest(level: u32) -> Manifest {
        let mut directory = Directory::default();
        directory.live_seqs.insert_range(1..=100);
        Manifest {
            directory,
            next_block_seq: 101,
            base_level: 2,
            runs: (1..=4)
                .map(|id| Run {
                    level,
                    files: vec![file(id)],
                })
                .collect(),
        }
    }

    #[test]
    fn fan_in_budget_base_slices_and_occ() -> Result<()> {
        let mut current = manifest(0);
        assert!(select(&current, 99, 99, false).is_none());
        assert_eq!(select(&current, 200, 200, false).unwrap().inputs.len(), 2);
        let plan = select(&current, 400, 400, false).unwrap();
        assert_eq!(plan.reason, Reason::BaseSlice);
        assert_eq!(plan.target, 2);
        let edit = Edit {
            plan,
            outputs: vec![file(20)],
        };
        current.next_block_seq += 1;
        current.directory.live_seqs.insert(101);
        current.runs.push(Run {
            level: 0,
            files: vec![file(21)],
        });
        assert!(edit.apply(&mut current)?);
        assert!(!edit.apply(&mut current)?);
        assert_eq!(current.next_block_seq, 102);
        assert!(current.directory.live_seqs.contains(101));
        assert_eq!(current.runs.len(), 2);
        assert_eq!(current.runs[0].files[0].location.0, "21");

        // Large base -> high-R L0 merges to L1 without rewriting bottom.
        let mut high_r = manifest(0);
        let mut big_base = file(0);
        big_base.location = ("b0".to_string(), 1);
        big_base.min_key = vec![0];
        big_base.max_key = vec![255];
        big_base.file_size = 10_000;
        high_r.runs.push(Run::new(2, vec![big_base])?);
        let plan = select(&high_r, 400, 400, false).unwrap();
        assert_eq!(plan.reason, Reason::L0Merge);
        assert_eq!(plan.target, 1);

        // Base slice prefers lowest overlap ratio and respects untouched base gaps.
        let mut base = manifest(1);
        base.runs.push(Run::new(2, vec![file(0), file(8)])?);
        let plan = select(&base, 500, 500, false).unwrap();
        assert_eq!(plan.reason, Reason::BaseSlice);
        assert_eq!(plan.inputs.len(), 3);
        assert!(
            plan.inputs
                .iter()
                .all(|f| f.location.0 != "0" && f.location.0 != "8")
        );
        base.runs[4].files[0].max_key = vec![5];
        let plan = select(&base, 500, 500, false).unwrap();
        assert_eq!(plan.reason, Reason::BaseSlice);
        assert_eq!(plan.inputs.len(), 5);
        assert!(plan.inputs.iter().all(|f| f.location.0 != "8"));
        base.runs[3].files = vec![file(16)];
        let slice = select(&base, u64::MAX, u64::MAX, false).unwrap();
        assert!(slice.inputs.iter().all(|f| f.location.0 != "8"));
        // Must not span across untouched base file(8) (`[8..=9]`).
        assert!(
            slice.inputs.iter().all(|f| f.max_key < vec![8])
                || slice.inputs.iter().all(|f| f.min_key > vec![9])
        );
        assert!(Run::new(2, vec![file(0), file(1)]).is_err());

        // Tier growth advances base_level when non-L0 exceeds capacity(2).
        let mut tier = manifest(1);
        tier.runs[0].files[0].file_size = capacity(2);
        let plan = select(&tier, u64::MAX, u64::MAX, false).unwrap();
        assert_eq!(plan.reason, Reason::TierMerge);
        assert!(
            Edit {
                plan,
                outputs: vec![file(11)]
            }
            .apply(&mut tier)?
        );
        assert_eq!(tier.base_level, 3);
        Ok(())
    }

    #[test]
    fn high_r_small_batches_consolidate_same_tier_without_rewriting_big_run_or_base() -> Result<()>
    {
        let mut m = manifest(1);
        let mb = 1u64 << 20;
        m.runs = vec![
            Run::new(1, vec![sized_file("big", 0, 250, 400 * mb)])?,
            Run::new(1, vec![sized_file("s1", 0, 250, 20 * mb)])?,
            Run::new(1, vec![sized_file("s2", 0, 250, 22 * mb)])?,
            Run::new(1, vec![sized_file("s3", 0, 250, 25 * mb)])?,
            Run::new(2, vec![
                sized_file("b0", 0, 120, 2048 * mb),
                sized_file("b1", 125, 250, 2048 * mb),
            ])?,
        ];
        let budget = 1u64 << 30;
        let plan = select(&m, budget, budget, false).unwrap();
        assert_eq!(plan.reason, Reason::SameTier);
        assert_eq!(plan.target, 1);
        assert_eq!(plan.inputs.len(), 3);
        assert!(plan.inputs.iter().all(|f| f.location.0 != "big"));
        assert!(plan.inputs.iter().all(|f| !f.location.0.starts_with('b')));
        Ok(())
    }

    #[test]
    fn oversized_base_overlap_triggers_split_for_forward_progress() -> Result<()> {
        let mut m = manifest(1);
        let mb = 1u64 << 20;
        m.runs = vec![
            Run::new(1, vec![sized_file("wide", 0, 200, 150 * mb)])?,
            Run::new(1, vec![sized_file("wide2", 0, 200, 400 * mb)])?,
            Run::new(2, vec![
                sized_file("b0", 0, 40, 100 * mb),
                sized_file("b1", 50, 90, 100 * mb),
                sized_file("b2", 100, 140, 100 * mb),
                sized_file("b3", 150, 200, 100 * mb),
            ])?,
        ];
        let budget = 256 * mb;
        let plan = select(&m, budget, budget, false).unwrap();
        assert_eq!(plan.reason, Reason::Split);
        assert_eq!(plan.inputs.len(), 1);
        assert_eq!(plan.inputs[0].location.0, "wide");
        assert!(!plan.split_cuts.is_empty());
        assert!(
            plan.split_cuts
                .iter()
                .all(|c| *c > plan.inputs[0].min_key && *c <= plan.inputs[0].max_key)
        );
        Ok(())
    }

    #[test]
    fn zero_io_promote_base_and_disjoint_coalesce() -> Result<()> {
        let mut m = manifest(0);
        let mb = 1u64 << 20;
        m.runs = vec![
            Run::new(0, vec![sized_file("d0", 0, 10, 32 * mb)])?,
            Run::new(0, vec![sized_file("d1", 20, 30, 32 * mb)])?,
            Run::new(0, vec![sized_file("d2", 40, 50, 32 * mb)])?,
            Run::new(0, vec![sized_file("d3", 60, 70, 32 * mb)])?,
        ];
        let budget = 1u64 << 30;
        let plan = select(&m, budget, budget, false).unwrap();
        assert_eq!(plan.reason, Reason::Coalesce);
        let outputs = plan.inputs.clone();
        assert!(Edit { plan, outputs }.apply(&mut m)?);
        assert_eq!(m.runs.len(), 1);
        assert_eq!(m.runs[0].files.len(), 4);

        m.runs = vec![Run::new(2, vec![sized_file(
            "bigbase",
            0,
            200,
            capacity(2) + 1,
        )])?];
        let plan = select(&m, budget, budget, false).unwrap();
        assert_eq!(plan.reason, Reason::PromoteBase);
        assert_eq!(plan.target, 3);
        let outputs = plan.inputs.clone();
        assert!(Edit { plan, outputs }.apply(&mut m)?);
        assert_eq!(m.base_level, 3);
        assert_eq!(m.runs[0].level, 3);
        Ok(())
    }

    #[test]
    fn dead_drop_and_severe_scrub_precede_regular_compaction() -> Result<()> {
        let mut current = manifest(0);
        current.runs.truncate(2);
        current.runs[0].files[0].max_block_seq = 1;
        current.directory.live_seqs.remove(1);
        current.runs[1].files[0].block_sample[23..].fill(2);
        let plan = select(&current, 1, 1, false).unwrap();
        assert_eq!(plan.reason, Reason::DeadDrop);
        assert!(
            Edit {
                plan,
                outputs: vec![]
            }
            .apply(&mut current)?
        );
        assert_eq!(
            select(&current, 100, 100, false).unwrap().reason,
            Reason::Scrub
        );
        current.runs[0].files[0].block_sample[22] = 2;
        assert!(select(&current, 100, 100, false).is_none());

        let mut severe = manifest(0);
        severe.directory.live_seqs.remove(1);
        severe.runs[0].files[0].block_sample = vec![1; 64];
        let plan = select(&severe, 1000, 1000, false).unwrap();
        assert_eq!(plan.reason, Reason::Scrub);
        assert_eq!(plan.inputs.len(), 1);
        Ok(())
    }

    #[test]
    fn occ_concurrent_base_slice_conflict_returns_false() -> Result<()> {
        let mut m = manifest(0);
        let plan = select(&m, 400, 400, false).unwrap();
        assert_eq!(plan.reason, Reason::BaseSlice);
        let edit = Edit {
            plan,
            outputs: vec![file(1)],
        };
        let mut concurrent = file(1);
        concurrent.location = ("other_base".into(), 1);
        m.runs.push(Run::new(2, vec![concurrent])?);
        assert!(!edit.apply(&mut m)?);
        Ok(())
    }

    #[test]
    fn co_aligned_split_packs_multiple_wide_files_and_batches_scrubs() -> Result<()> {
        let mut m = manifest(1);
        let mb = 1u64 << 20;
        m.runs = vec![
            Run::new(1, vec![sized_file("w1", 0, 200, 60 * mb)])?,
            Run::new(1, vec![sized_file("w2", 0, 200, 60 * mb)])?,
            Run::new(1, vec![sized_file("w3", 0, 200, 420 * mb)])?,
            Run::new(2, vec![
                sized_file("b0", 0, 40, 60 * mb),
                sized_file("b1", 50, 90, 60 * mb),
                sized_file("b2", 100, 140, 60 * mb),
                sized_file("b3", 150, 200, 60 * mb),
            ])?,
        ];
        let budget = 144 * mb;
        let plan = select(&m, budget, budget, false).unwrap();
        assert_eq!(plan.reason, Reason::SameTier);
        assert_eq!(plan.inputs.len(), 2);
        assert_eq!(plan.split_cuts.len(), 3);

        // Multi-run scrub batching should collect disjoint dirty runs in one wave.
        let mut dirty = manifest(1);
        dirty.directory.live_seqs.remove_range(1..=50);
        let mut r0 = sized_file("d0", 0, 50, 30 * mb);
        r0.block_sample = (1..=64).collect();
        let mut r1 = sized_file("d1", 0, 50, 30 * mb);
        r1.block_sample = (1..=64).collect();
        dirty.runs = vec![Run::new(1, vec![r0])?, Run::new(1, vec![r1])?];
        let batch = select_scrub_batch(&dirty, 2, 100 * mb, SCRUB_DEAD_PCT);
        assert_eq!(batch.len(), 2);
        Ok(())
    }
}
