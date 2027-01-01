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

use std::cmp::Reverse;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::marker::PhantomData;
use std::mem;

use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::sampler::FixedRateSampler;
use databend_common_pipeline::core::check_interrupt;
use rand::SeedableRng;
use rand::rngs::StdRng;

use super::Base;
use super::OrderColRebuilder;
use super::RowsStat;
use super::SortCollectedMeta;
use super::SortSpillParams;
use super::core::Bounds;
use super::core::Merger;
use super::core::Rows;
use super::core::SortedStream;
use super::core::algorithm::SortAlgorithm;
use super::sort_spill_regroup::IntervalGroupingPayload;
use super::sort_spill_regroup::regroup_min_interval_groups;
use crate::MemorySettings;
use crate::traits::SortSpiller;
use crate::traits::SpillReader;

pub struct SortSpill<A: SortAlgorithm, S: SortSpiller> {
    base: Base<S>,
    step: Step<A, S>,
}

/// How the merged blocks of a collected run are stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunSpill {
    /// Write every merged block to storage.
    Always,
    /// Keep merged blocks in memory until the spill budget is exhausted, then
    /// write the rest. Used for the final run, which is merged after ingestion
    /// ends and would otherwise hold both its input and its merged output.
    OnPressure,
}

enum Step<A: SortAlgorithm, S: SortSpiller> {
    Collect(StepCollect<A, S>),
    Sort(StepSort<A, S>),
}

struct StepCollect<A: SortAlgorithm, S: SortSpiller> {
    params: SortSpillParams,
    /// `None` when the restore merges all runs at once and needs no bounds.
    sampler: Option<FixedRateSampler<StdRng>>,
    streams: Vec<BoundBlockStream<A::Rows, S>>,
}

struct StepSort<A: SortAlgorithm, S: SortSpiller> {
    params: SortSpillParams,
    /// Partition boundaries for restoring and sorting blocks.
    /// Each boundary represents a cutoff point where data less than or equal to it belongs to one partition.
    bounds: Bounds,
    cur_bound: Option<Scalar>,
    bound_index: i32,

    subsequent: Vec<BoundBlockStream<A::Rows, S>>,
    current: Vec<BoundBlockStream<A::Rows, S>>,

    output_merger: Option<Merger<A, BoundBlockStream<A::Rows, S>>>,
}

impl<A, S> SortSpill<A, S>
where
    A: SortAlgorithm,
    S: SortSpiller,
{
    pub fn new(base: Base<S>, params: SortSpillParams) -> Self {
        let step = Step::Collect(StepCollect {
            sampler: Some(
                FixedRateSampler::new(
                    vec![base.sort_row_offset],
                    params.batch_rows,
                    params.batch_rows * params.num_merge,
                    params.batch_rows,
                    StdRng::seed_from_u64(rand::random()),
                )
                .unwrap(),
            ),
            params,
            streams: vec![],
        });

        Self { base, step }
    }

    /// For callers that ignore `OutputData::bound`. Restoring bound by bound
    /// splits a block of nearly every run at each bound and may spill the
    /// merged tails again.
    pub fn new_unbounded(base: Base<S>, params: SortSpillParams) -> Self {
        let step = Step::Collect(StepCollect {
            sampler: None,
            params,
            streams: vec![],
        });

        Self { base, step }
    }

    pub(super) fn from_meta(base: Base<S>, meta: SortCollectedMeta) -> Self {
        let SortCollectedMeta {
            params,
            bounds,
            sequences,
        } = meta;

        let subsequent = sequences
            .into_iter()
            .filter_map(|seq| {
                (!seq.is_empty()).then(|| base.new_stream(Vec::from(seq).into(), None))
            })
            .collect::<Vec<_>>();
        debug_assert!(!subsequent.is_empty());
        Self {
            base,
            step: Step::Sort(StepSort {
                params,
                bounds,
                cur_bound: None,
                bound_index: -1,
                subsequent,
                current: vec![],
                output_merger: None,
            }),
        }
    }

    pub fn sort_input_data(&mut self, input_data: Vec<DataBlock>, spill: RunSpill) -> Result<()> {
        let Step::Collect(collect) = &mut self.step else {
            unreachable!()
        };
        collect.sort_input_data(&self.base, input_data, spill)
    }

    pub fn collect_total_rows(&self) -> usize {
        match &self.step {
            Step::Collect(step_collect) => step_collect.streams.total_rows(),
            _ => unreachable!(),
        }
    }

    pub fn on_restore(&mut self, memory_settings: &MemorySettings) -> Result<OutputData> {
        match &mut self.step {
            Step::Collect(collect) => self.step = Step::Sort(collect.next_step(&self.base)?),
            Step::Sort(_) => (),
        };

        let Step::Sort(sort) = &mut self.step else {
            unreachable!()
        };

        if sort.output_merger.is_some() {
            return sort.restore_and_output(&self.base);
        }

        while sort.current.is_empty() {
            sort.choice_streams_by_bound();
        }

        if sort.params.stream_regroup && sort.current.len() >= 2 {
            let before = sort.current.len();
            BoundBlockStream::compact_streams_by_domain(&mut sort.current);
            log::debug!(before, current_len = sort.current.len(); "compact streams by domain");
        }

        // Shortest streams last: prepare_merge restores from the end and
        // merge_current merges from the end, so a merged stream is not rewritten
        // by every following merge. Equal lengths prefer resident heads.
        sort.current
            .sort_by_cached_key(|s| (Reverse(s.total_rows()), s.first_has_data()));

        let num_merge = sort.prepare_merge(memory_settings)?;
        assert!(num_merge >= 2);
        log::debug!(
            current_len = sort.current.len(),
            subsequent_len = sort.subsequent.len(),
            num_merge,
            batch_rows = sort.params.batch_rows;
        "restore params");
        if sort.current.len() <= num_merge {
            sort.restore_and_output(&self.base)
        } else {
            let width = intermediate_merge_width(sort.current.len(), num_merge);
            sort.merge_current(&self.base, width)?;
            Ok(OutputData {
                block: None,
                bound: (u32::MAX, None),
                finish: false,
            })
        }
    }

    pub fn params(&self) -> SortSpillParams {
        match &self.step {
            Step::Collect(collect) => collect.params,
            Step::Sort(sort) => sort.params,
        }
    }

    pub fn format_memory_usage(&self) -> FmtMemoryUsage<'_, A, S> {
        FmtMemoryUsage(self)
    }

    pub(super) fn dump_collect(self) -> Result<SortCollectedMeta> {
        let Self {
            base,
            step: Step::Collect(mut collect),
        } = self
        else {
            unreachable!()
        };

        let StepSort {
            params,
            bounds,
            subsequent,
            ..
        } = collect.next_step(&base)?;

        let sequences = subsequent
            .into_iter()
            .map(|stream| {
                assert!(stream.bound.is_none());
                Vec::from(stream.blocks).into_boxed_slice()
            })
            .collect();

        Ok(SortCollectedMeta {
            params,
            sequences,
            bounds,
        })
    }
}

impl<A: SortAlgorithm, S: SortSpiller> StepCollect<A, S> {
    #[fastrace::trace(name = "StepCollect::sort_input_data")]
    fn sort_input_data(
        &mut self,
        base: &Base<S>,
        mut input_data: Vec<DataBlock>,
        spill: RunSpill,
    ) -> Result<()> {
        let batch_rows = self.params.batch_rows;

        if let Some(sampler) = &mut self.sampler {
            for data in &input_data {
                sampler.add_block(data.clone());
            }
            sampler.compact_blocks(false);
        }

        let sorted = if input_data.len() == 1 {
            let data = input_data.pop().unwrap();
            let mut block = base.new_block(data);
            if spill == RunSpill::Always {
                base.spill_block(&mut block)?;
            }
            vec![block].into()
        } else {
            let mut merger =
                create_memory_merger::<A>(input_data, base.sort_row_offset, base.limit, batch_rows);

            let mut spilling = spill == RunSpill::Always;
            let mut sorted: VecDeque<SpillableBlock> = VecDeque::new();
            while let Some(data) = merger.next_block()? {
                check_interrupt()?;

                let mut block = base.new_block(data);
                // The merger retains its input until the run is exhausted, so
                // merged output must stop accumulating once the budget is reached.
                if !spilling && base.spiller.memory_settings().check_spill() {
                    // Keep the head resident for restore.
                    for b in sorted.iter_mut().skip(1) {
                        check_interrupt()?;

                        base.spill_block(b)?;
                    }
                    spilling = true;
                }
                if spilling && (spill == RunSpill::Always || !sorted.is_empty()) {
                    base.spill_block(&mut block)?;
                }
                sorted.push_back(block);
            }
            debug_assert!(merger.is_finished());
            sorted
        };

        let stream = base.new_stream(sorted, None);
        self.streams.push(stream);
        Ok(())
    }

    fn next_step(&mut self, base: &Base<S>) -> Result<StepSort<A, S>> {
        let bounds = match &mut self.sampler {
            Some(sampler) => {
                sampler.compact_blocks(true);
                let sampled_rows = std::mem::take(&mut sampler.dense_blocks);
                base.determine_bounds::<A>(sampled_rows, self.params.batch_rows)?
            }
            None => Bounds::default(),
        };

        Ok(StepSort {
            bounds,
            cur_bound: None,
            bound_index: -1,
            subsequent: std::mem::take(&mut self.streams),
            current: vec![],
            output_merger: None,
            params: self.params,
        })
    }
}

pub struct OutputData {
    pub block: Option<DataBlock>,
    pub bound: (u32, Option<Scalar>),
    pub finish: bool,
}

/// How many of `streams` to merge now, given that at most `num_merge` can be
/// merged at once: no more than needed for all later merges to be full. With
/// `num_merge` 32, 40 streams take one merge of 9 instead of one of 32.
fn intermediate_merge_width(streams: usize, num_merge: usize) -> usize {
    debug_assert!(num_merge >= 2 && streams > num_merge);
    match (streams - 1) % (num_merge - 1) {
        0 => num_merge,
        extra => extra + 1,
    }
}

impl<A: SortAlgorithm, S: SortSpiller> StepSort<A, S> {
    fn next_bound(&mut self) {
        match self.bounds.next_bound() {
            Some(bound) => self.cur_bound = Some(bound),
            None => self.cur_bound = None,
        }
        self.bound_index += 1;
    }

    #[fastrace::trace(name = "StepSort::merge_current")]
    fn merge_current(&mut self, base: &Base<S>, num_merge: usize) -> Result<()> {
        for s in &mut self.current {
            s.set_prefetch(0);
        }
        let split = self.current.len() - num_merge;

        // prepare_merge budgets by the number of resident heads, whichever streams
        // they belong to. Release one for each head this merge has to restore.
        let (rest, merging) = self.current.split_at_mut(split);
        let restores = merging.iter().filter(|s| !s.first_has_data()).count();
        for s in rest
            .iter_mut()
            .filter(|s| s.first_has_data())
            .take(restores)
        {
            s.spill_skip(0)?;
        }

        let streams = self.current.drain(split..).collect();

        let mut merger = Merger::<A, _>::new(streams, self.params.batch_rows, None);

        let mut sorted = VecDeque::new();
        while let Some(data) = merger.next_block()? {
            check_interrupt()?;

            let mut block = base.new_block(data);
            base.spill_block(&mut block)?;
            sorted.push_back(block);
        }
        debug_assert!(merger.is_finished());

        let stream = base.new_stream(sorted, self.cur_bound.clone());
        self.current.insert(0, stream);
        self.subsequent
            .extend(merger.streams().into_iter().filter(|s| !s.is_empty()));
        Ok(())
    }

    #[fastrace::trace(name = "StepSort::restore_and_output")]
    fn restore_and_output(&mut self, base: &Base<S>) -> Result<OutputData> {
        let merger = match self.output_merger.as_mut() {
            Some(merger) => merger,
            None => {
                debug_assert!(!self.current.is_empty());
                if self.params.prefetch {
                    for s in &mut self.current {
                        s.set_prefetch(1);
                    }
                }
                if self.current.len() == 1 {
                    let mut s = self.current.pop().unwrap();
                    s.restore_first()?;
                    let block = Some(s.take_next_bounded_block());
                    assert!(self.bound_index >= 0);
                    let bound = (self.bound_index as _, s.bound.clone());

                    if !s.is_empty() {
                        match s.should_include_first() {
                            true => self.current.push(s),
                            false => self.subsequent.push(s),
                        }
                        return Ok(OutputData {
                            block,
                            bound,
                            finish: false,
                        });
                    }

                    return Ok(OutputData {
                        block,
                        bound,
                        finish: self.subsequent.is_empty(),
                    });
                }

                let merger =
                    Merger::<A, _>::new(mem::take(&mut self.current), self.params.batch_rows, None);
                self.output_merger.insert(merger)
            }
        };

        let Some(data) = merger.next_block()? else {
            debug_assert!(merger.is_finished());
            let streams = self.output_merger.take().unwrap().streams();
            self.subsequent
                .extend(streams.into_iter().filter(|s| !s.is_empty()));

            return Ok(OutputData {
                block: None,
                bound: (u32::MAX, None),
                finish: self.subsequent.is_empty(),
            });
        };

        let mut sorted = base.new_stream([base.new_block(data)].into(), self.cur_bound.clone());
        let (block, bound) = if sorted.should_include_first() {
            let block = Some(sorted.take_next_bounded_block());
            debug_assert!(self.bound_index >= 0);
            let bound = (self.bound_index as _, sorted.bound.clone());
            if sorted.is_empty() {
                return Ok(OutputData {
                    block,
                    bound,
                    finish: false,
                });
            }
            (block, bound)
        } else {
            (None, (u32::MAX, None))
        };

        while let Some(data) = merger.next_block()? {
            check_interrupt()?;

            let mut block = base.new_block(data);
            // Later bounds need these blocks again; prepare_merge spills the
            // resident ones if memory runs short by then.
            if base.spiller.memory_settings().check_spill() {
                base.spill_block(&mut block)?;
            }
            sorted.blocks.push_back(block);
        }
        debug_assert!(merger.is_finished());

        if !sorted.is_empty() {
            self.subsequent.push(sorted);
        }
        let streams = self.output_merger.take().unwrap().streams();
        self.subsequent
            .extend(streams.into_iter().filter(|s| !s.is_empty()));

        Ok(OutputData {
            block,
            bound,
            finish: self.subsequent.is_empty(),
        })
    }

    #[fastrace::trace(name = "StepSort::choice_streams_by_bound")]
    fn choice_streams_by_bound(&mut self) {
        debug_assert!(self.current.is_empty());
        debug_assert!(!self.subsequent.is_empty());

        self.next_bound();
        log::debug!(cur_bound:? = self.cur_bound, bound_index = self.bound_index; "next_bound");
        if self.cur_bound.is_none() {
            mem::swap(&mut self.current, &mut self.subsequent);
            for s in &mut self.current {
                s.bound = None
            }
            return;
        }

        self.current
            .extend(self.subsequent.extract_if(.., |stream| {
                stream.bound = self.cur_bound.clone();
                stream.should_include_first()
            }));

        for stream in &mut self.current {
            if let Some(tail) = stream.split_head_tail_by_bound() {
                self.subsequent.push(tail);
            }
        }
    }

    #[fastrace::trace(name = "StepSort::prepare_merge")]
    fn prepare_merge(&mut self, memory_settings: &MemorySettings) -> Result<usize> {
        let batch_rows = self.params.batch_rows;
        let mem = MemCheck {
            memory_settings,
            batch_rows: batch_rows as f64,
        };
        let Some(remain) = mem.remain_rows() else {
            return Ok(self.params.num_merge);
        };

        let (mut ready, mut unready): (Vec<_>, Vec<_>) =
            self.current.iter_mut().partition(|s| s.first_has_data());

        let need = (unready.len() * batch_rows) as isize;
        let remain = if remain < need {
            for s in &mut self.subsequent {
                s.spill_skip(0)?;
            }
            mem.remain_rows().unwrap()
        } else {
            remain
        };

        let remain = if remain < need {
            for s in unready.iter_mut() {
                s.spill_skip(1)?;
            }
            mem.remain_rows().unwrap()
        } else {
            remain
        };

        let mut remain = if remain < need {
            for s in ready.iter_mut() {
                s.spill_skip(1)?;
            }
            mem.remain_rows().unwrap()
        } else {
            remain
        };

        if remain > 0 {
            while !unready.is_empty()
                && (remain > self.params.batch_rows as isize || ready.len() < 2)
            {
                check_interrupt()?;

                let s = unready.pop().unwrap();
                s.restore_first()?;
                ready.push(s);
                remain = mem.remain_rows().unwrap();
            }
        } else {
            while ready.len() > 2 && remain < -(self.params.batch_rows as isize) {
                // The longest stream is merged last.
                let s = ready.remove(0);
                s.spill_skip(0)?;
                unready.push(s);
                remain = mem.remain_rows().unwrap();
            }
        }
        Ok(ready.len().max(2))
    }
}

struct MemCheck<'a> {
    memory_settings: &'a MemorySettings,
    batch_rows: f64,
}

impl MemCheck<'_> {
    fn remain_rows(&self) -> Option<isize> {
        self.memory_settings.check_spill_remain().map(|remain| {
            (remain as f64 / self.memory_settings.spill_unit_size as f64 * self.batch_rows) as isize
        })
    }
}

impl<S: SortSpiller> Base<S> {
    fn new_stream<R: Rows>(
        &self,
        blocks: VecDeque<SpillableBlock>,
        bound: Option<Scalar>,
    ) -> BoundBlockStream<R, S> {
        assert!(!blocks.is_empty());
        BoundBlockStream {
            blocks,
            bound,
            sort_row_offset: self.sort_row_offset,
            spiller: self.spiller.clone(),
            order_col_rebuilder: self.order_col_rebuilder.clone(),
            prefetch: 0,
            fetch: HashMap::new(),
            _r: Default::default(),
        }
    }

    fn new_block(&self, data: DataBlock) -> SpillableBlock {
        SpillableBlock::new(data, self.sort_row_offset)
    }

    fn spill_block(&self, block: &mut SpillableBlock) -> Result<()> {
        block.spill(&self.spiller, self.order_col_rebuilder.is_some())
    }

    fn determine_bounds<A: SortAlgorithm>(
        &self,
        sampled_rows: Vec<DataBlock>,
        batch_rows: usize,
    ) -> Result<Bounds> {
        match sampled_rows.len() {
            0 => Ok(Bounds::default()),
            1 => Bounds::from_column::<A::Rows>(sampled_rows[0].get_last_column().clone()),
            _ => {
                let ls = sampled_rows
                    .into_iter()
                    .map(|data| {
                        let col = data.get_last_column().clone();
                        Bounds::from_column::<A::Rows>(col)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Bounds::merge::<A::Rows>(ls, batch_rows)
            }
        }
    }

    pub fn scatter_stream<R: Rows>(
        &self,
        mut blocks: VecDeque<SpillableBlock>,
        mut bounds: Bounds,
    ) -> Result<Vec<Vec<SpillableBlock>>> {
        let mut scattered = Vec::with_capacity(bounds.len() + 1);
        while !blocks.is_empty() {
            let bound = bounds.next_bound();
            let mut stream = self.new_stream::<R>(blocks, bound);

            let mut part = Vec::new();
            while let Some(block) = stream.take_next_bounded_spillable()? {
                part.push(block);
            }

            scattered.push(part);
            blocks = stream.blocks;
        }
        Ok(scattered)
    }
}

impl<R: Rows, S: SortSpiller> RowsStat for Vec<BoundBlockStream<R, S>> {
    fn total_rows(&self) -> usize {
        self.iter().map(|s| s.total_rows()).sum::<usize>()
    }

    fn in_memory_rows(&self) -> usize {
        self.iter().map(|s| s.in_memory_rows()).sum::<usize>()
    }
}

pub struct FmtMemoryUsage<'a, A: SortAlgorithm, S: SortSpiller>(&'a SortSpill<A, S>);

impl<A: SortAlgorithm, S: SortSpiller> fmt::Debug for FmtMemoryUsage<'_, A, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let debug = &mut f.debug_struct("SortSpill");
        match &self.0.step {
            Step::Collect(step_collect) => debug
                .field("num_merge", &step_collect.params.num_merge)
                .field("batch_rows", &step_collect.params.batch_rows)
                .field("subsequent", &step_collect.streams)
                .field(
                    "subsequent_memory_rows",
                    &step_collect.streams.in_memory_rows(),
                ),
            Step::Sort(step_sort) => debug
                .field("num_merge", &step_sort.params.num_merge)
                .field("batch_rows", &step_sort.params.batch_rows)
                .field("cur_bound", &step_sort.cur_bound)
                .field(
                    "subsequent_memory_rows",
                    &step_sort.subsequent.in_memory_rows(),
                )
                .field("current_memory_rows", &step_sort.current.in_memory_rows())
                .field("current", &step_sort.current)
                .field("subsequent", &step_sort.subsequent)
                .field("has_output_merger", &step_sort.output_merger.is_some()),
        }
        .finish()
    }
}

pub struct SpillableBlock {
    data: Option<DataBlock>,
    rows: usize,
    location: Option<String>,
    pub(super) domain: Column,
    processed: usize,
}

impl SpillableBlock {
    fn new(data: DataBlock, sort_row_offset: usize) -> Self {
        Self {
            location: None,
            processed: 0,
            rows: data.num_rows(),
            domain: get_domain(data.get_by_offset(sort_row_offset)),
            data: Some(data),
        }
    }

    fn slice(&mut self, pos: usize, sort_row_offset: usize) -> DataBlock {
        let data = self.data.as_ref().unwrap();

        let left = data.slice(0..pos);
        let right = data.slice(pos..data.num_rows());

        self.domain = get_domain(right.get_by_offset(sort_row_offset));
        self.rows = right.num_rows();
        self.data = Some(right);
        if self.location.is_some() {
            self.processed += pos;
        }
        left
    }

    fn domain<R: Rows>(&self) -> R {
        R::from_column(&self.domain).unwrap()
    }

    fn spill(&mut self, spiller: &impl SortSpiller, drop_order_col: bool) -> Result<()> {
        let mut data = self.data.take().unwrap();
        if self.location.is_none() {
            if drop_order_col {
                data.pop_columns(1);
            }
            let location = spiller.spill(vec![data])?;
            self.location = Some(location);
        }
        Ok(())
    }
}

impl Debug for SpillableBlock {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpillableBlock")
            .field("has_data", &self.data.is_some())
            .field("rows", &self.rows)
            .field("location", &self.location)
            .field("domain", &self.domain)
            .field("processed", &self.processed)
            .finish()
    }
}

fn sort_column(data: &DataBlock, sort_row_offset: usize) -> Column {
    data.get_by_offset(sort_row_offset).to_column()
}

struct BlockGroupingPayload<R: Rows> {
    block: SpillableBlock,
    domain: R,
}

impl<R: Rows> IntervalGroupingPayload for BlockGroupingPayload<R> {
    type Key<'a>
        = R::Item<'a>
    where Self: 'a;

    fn start(&self) -> Self::Key<'_> {
        self.domain.first()
    }

    fn end(&self) -> Self::Key<'_> {
        self.domain.last()
    }
}

impl<R: Rows> From<BlockGroupingPayload<R>> for SpillableBlock {
    fn from(value: BlockGroupingPayload<R>) -> Self {
        value.block
    }
}

/// BoundBlockStream is a stream of blocks that are cutoff less or equal than bound.
struct BoundBlockStream<R: Rows, S: SortSpiller> {
    blocks: VecDeque<SpillableBlock>,
    bound: Option<Scalar>,
    sort_row_offset: usize,
    spiller: S,
    order_col_rebuilder: Option<OrderColRebuilder>,
    prefetch: usize,
    fetch: HashMap<String, S::Reader>,
    _r: PhantomData<R>,
}

impl<R: Rows, S: SortSpiller> Debug for BoundBlockStream<R, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundBlockStream")
            .field("blocks", &self.blocks)
            .field("bound", &self.bound)
            .field("sort_row_offset", &self.sort_row_offset)
            .field("prefetch", &self.prefetch)
            .finish()
    }
}

impl<R: Rows, S: SortSpiller> SortedStream for BoundBlockStream<R, S> {
    fn next(&mut self) -> Result<(Option<(DataBlock, Column)>, bool)> {
        if self.should_include_first() {
            self.restore_first()?;
            let data = self.take_next_block();
            let col = sort_column(&data, self.sort_row_offset);
            Ok((Some((data, col)), false))
        } else {
            Ok((None, false))
        }
    }
}

impl<R: Rows, S: SortSpiller> BoundBlockStream<R, S> {
    fn compact_streams_by_domain(streams: &mut Vec<Self>) {
        if streams.len() < 2 {
            return;
        }

        let bound = streams[0].bound.clone();
        let sort_row_offset = streams[0].sort_row_offset;
        let spiller = streams[0].spiller.clone();
        let order_col_rebuilder = streams[0].order_col_rebuilder.clone();

        debug_assert!(
            streams.iter().all(|s| s.bound == bound),
            "compact_streams_by_domain expects same bound for all streams"
        );
        debug_assert!(
            streams.iter().all(|s| s.sort_row_offset == sort_row_offset),
            "all streams in compact_current_by_domain should have same sort row offset"
        );
        debug_assert!(
            streams.iter().all(|s| s.fetch.is_empty()),
            "compact path assumes no pending reads"
        );

        let mut items = Vec::with_capacity(streams.iter().map(|s| s.blocks.len()).sum());
        for mut stream in streams.drain(..) {
            for block in stream.blocks.drain(..) {
                let domain = block.domain::<R>();
                items.push(BlockGroupingPayload { block, domain });
            }
        }

        streams.extend(regroup_min_interval_groups(items).into_iter().map(|group| {
            debug_assert!(!group.is_empty());
            Self {
                blocks: group.into(),
                bound: bound.clone(),
                sort_row_offset,
                spiller: spiller.clone(),
                order_col_rebuilder: order_col_rebuilder.clone(),
                prefetch: 0,
                fetch: HashMap::new(),
                _r: Default::default(),
            }
        }));
    }

    fn split_head_tail_by_bound(&mut self) -> Option<Self> {
        self.fetch.clear();

        let split_index = self.blocks.iter().position(|b| !self.should_include(b))?;

        assert!(
            split_index != 0,
            "stream in current should have at least one block included by bound"
        );

        Some(Self {
            blocks: self.blocks.split_off(split_index),
            bound: self.bound.clone(),
            sort_row_offset: self.sort_row_offset,
            spiller: self.spiller.clone(),
            order_col_rebuilder: self.order_col_rebuilder.clone(),
            prefetch: self.prefetch,
            fetch: HashMap::new(),
            _r: Default::default(),
        })
    }

    fn should_include_first(&self) -> bool {
        let Some(block) = self.blocks.front() else {
            return false;
        };
        self.should_include(block)
    }

    fn should_include(&self, block: &SpillableBlock) -> bool {
        match &self.bound {
            None => true,
            Some(bound) => block.domain::<R>().first() <= R::scalar_as_item(bound),
        }
    }

    fn first_has_data(&self) -> bool {
        self.blocks[0].data.is_some()
    }

    fn take_next_bounded_block(&mut self) -> DataBlock {
        let Some(bound) = &self.bound else {
            return self.take_next_block();
        };

        let block = self.blocks.front_mut().unwrap();
        if let Some(pos) =
            block_split_off_position::<R>(block.data.as_ref().unwrap(), bound, self.sort_row_offset)
        {
            block.slice(pos, self.sort_row_offset)
        } else {
            self.take_next_block()
        }
    }

    fn take_next_block(&mut self) -> DataBlock {
        let mut block = self.blocks.pop_front().unwrap();
        block.data.take().unwrap()
    }

    fn set_prefetch(&mut self, prefetch: usize) {
        self.prefetch = prefetch;
    }

    fn len(&self) -> usize {
        self.blocks.len()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn total_rows(&self) -> usize {
        self.blocks.iter().map(|b| b.rows).sum()
    }

    fn in_memory_rows(&self) -> usize {
        self.blocks
            .iter()
            .map(|b| if b.data.is_some() { b.rows } else { 0 })
            .sum()
    }

    fn restore_first(&mut self) -> Result<()> {
        self.fetch_spilled_blocks()?;
        self.read_front_block()?;
        Ok(())
    }

    fn fetch_spilled_blocks(&mut self) -> Result<()> {
        for block in self.blocks.iter().take(self.prefetch + 1) {
            if block.data.is_some() || !self.should_include(block) {
                continue;
            }
            let location = block.location.as_ref().unwrap();
            if self.fetch.contains_key(location) {
                continue;
            }

            self.fetch
                .insert(location.clone(), self.spiller.reader(location)?);
        }
        Ok(())
    }

    fn read_front_block(&mut self) -> Result<()> {
        let Some(block) = self.blocks.front_mut() else {
            return Ok(());
        };
        if block.data.is_some() {
            return Ok(());
        }

        let location = block
            .location
            .as_ref()
            .expect("spilled block lost its location before restore");
        let data = self
            .fetch
            .remove(location)
            .expect("fetch state not found for spilled block location")
            .read()?;
        let mut data = if block.processed != 0 {
            debug_assert_eq!(block.rows + block.processed, data.num_rows());
            data.slice(block.processed..data.num_rows())
        } else {
            data
        };
        if let Some(rebuild) = &self.order_col_rebuilder {
            let order_col = rebuild(&data)?;
            data.add_column(order_col);
        }
        block.data = Some(data);
        debug_assert_eq!(
            block.domain,
            get_domain(
                block
                    .data
                    .as_ref()
                    .unwrap()
                    .get_by_offset(self.sort_row_offset)
            )
        );
        Ok(())
    }

    fn spill_skip(&mut self, skip: usize) -> Result<()> {
        for b in &mut self.blocks.iter_mut().skip(skip) {
            if let Some(loc) = &b.location {
                self.fetch.remove(loc);
            }
            if b.data.is_some() {
                check_interrupt()?;

                b.spill(&self.spiller, self.order_col_rebuilder.is_some())?;
            }
        }
        Ok(())
    }

    fn take_next_bounded_spillable(&mut self) -> Result<Option<SpillableBlock>> {
        let Some(bound) = &self.bound else {
            return Ok(self.blocks.pop_front());
        };
        let Some(block) = self.blocks.front() else {
            return Ok(None);
        };
        {
            let domain = block.domain::<R>();
            let bound_item = R::scalar_as_item(bound);
            if domain.first() > bound_item {
                return Ok(None);
            }
            if domain.last() <= bound_item {
                return Ok(self.blocks.pop_front());
            }
        }
        self.restore_first()?;

        let block = self.blocks.front_mut().unwrap();
        if let Some(pos) = block_split_off_position::<R>(
            block.data.as_ref().unwrap(),
            self.bound.as_ref().unwrap(),
            self.sort_row_offset,
        ) {
            let data = block.slice(pos, self.sort_row_offset);
            Ok(Some(SpillableBlock::new(data, self.sort_row_offset)))
        } else {
            Ok(self.blocks.pop_front())
        }
    }
}

pub fn block_split_off_position<R: Rows>(
    data: &DataBlock,
    bound: &Scalar,
    sort_row_offset: usize,
) -> Option<usize> {
    let rows = R::from_column(&sort_column(data, sort_row_offset)).unwrap();
    debug_assert!(rows.len() > 0);
    let bound = R::scalar_as_item(bound);
    partition_point(&rows, &bound)
}

/// partition_point find the first element that is greater than bound
fn partition_point<'a, R: Rows>(list: &'a R, bound: &R::Item<'a>) -> Option<usize> {
    if *bound >= list.last() {
        return None;
    }

    let mut size = list.len();
    let mut left = 0;
    let mut right = size;
    while left < right {
        let mid = left + size / 2;
        if list.row(mid) <= *bound {
            left = mid + 1;
        } else {
            right = mid;
        }
        size = right - left;
    }
    Some(left)
}

pub struct DataBlockStream(Option<(DataBlock, Column)>);

impl SortedStream for DataBlockStream {
    fn next(&mut self) -> Result<(Option<(DataBlock, Column)>, bool)> {
        Ok((self.0.take(), false))
    }
}

impl DataBlockStream {
    pub(super) fn new(data: DataBlock, sort_row_offset: usize) -> Self {
        let col = sort_column(&data, sort_row_offset);
        Self(Some((data, col)))
    }
}

pub type MemoryMerger<A> = Merger<A, DataBlockStream>;

pub fn create_memory_merger<A: SortAlgorithm>(
    blocks: Vec<DataBlock>,
    sort_row_offset: usize,
    limit: Option<usize>,
    batch_rows: usize,
) -> MemoryMerger<A> {
    let streams = blocks
        .into_iter()
        .map(|data| DataBlockStream::new(data, sort_row_offset))
        .collect();
    Merger::<A, _>::new(streams, batch_rows, limit)
}

fn get_domain(entry: &BlockEntry) -> Column {
    match entry {
        BlockEntry::Column(col) => match col.len() {
            0 => unreachable!(),
            1 | 2 => col.clone(),
            n => {
                let mut bitmap = MutableBitmap::with_capacity(n);
                bitmap.push(true);
                bitmap.extend_constant(n - 2, false);
                bitmap.push(true);

                col.filter(&bitmap.freeze())
            }
        },
        BlockEntry::Const(scalar, data_type, n) => match n {
            0 => unreachable!(),
            1 => BlockEntry::new_const_column(data_type.clone(), scalar.clone(), 1).to_column(),
            _ => BlockEntry::new_const_column(data_type.clone(), scalar.clone(), 2).to_column(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::Mutex;

    use databend_base::uniq_id::GlobalUniq;
    use databend_common_expression::Column;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRef;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;

    use super::*;
    use crate::sorts::MergeSorter;
    use crate::sorts::core::SimpleRowsAsc;
    use crate::sorts::core::SimpleRowsDesc;
    use crate::sorts::core::algorithm::HeapSort;
    use crate::sorts::core::convert_rows;

    fn test_data() -> (DataSchemaRef, DataBlock) {
        let col1 = Int32Type::from_data(vec![7, 7, 8, 11, 3, 5, 10, 11]);
        let col2 = StringType::from_data(vec!["e", "w", "d", "g", "h", "d", "e", "f"]);

        let schema = DataSchemaRefExt::create(vec![
            DataField::new("a", DataType::Number(NumberDataType::Int32)),
            DataField::new("b", DataType::String),
        ]);

        let block = DataBlock::new_from_columns(vec![col1, col2]);

        (schema, block)
    }

    fn run_bound_block_stream<R: Rows>(
        spiller: impl SortSpiller,
        sort_desc: &[SortColumnDescription],
        bound: Scalar,
        block_part: usize,
        want: Column,
    ) -> Result<()> {
        let (schema, block) = test_data();
        let block = DataBlock::sort(&block, sort_desc, None)?;
        let bound = Some(bound);
        let sort_row_offset = schema.fields().len();

        let blocks = vec![
            block.slice(0..block_part),
            block.slice(block_part..block.num_rows()),
        ]
        .into_iter()
        .map(|mut data| {
            let col = convert_rows(schema.clone(), sort_desc, data.clone(), true).unwrap();
            data.add_column(col);

            SpillableBlock::new(data, sort_row_offset)
        })
        .collect::<VecDeque<_>>();

        let mut stream = BoundBlockStream::<R, _> {
            blocks,
            bound,
            sort_row_offset,
            spiller: spiller.clone(),
            order_col_rebuilder: None,
            prefetch: 0,
            fetch: HashMap::new(),
            _r: Default::default(),
        };

        let data = stream.take_next_bounded_block();
        let got = sort_column(&data, stream.sort_row_offset);
        assert_eq!(want, got);

        Ok(())
    }

    #[test]
    fn test_bound_block_stream() -> Result<()> {
        let spiller = MockSpiller {
            map: Arc::new(Mutex::new(HashMap::new())),
            memory_settings: MemorySettings::builder().build(),
        };

        {
            let sort_desc = [SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }];

            run_bound_block_stream::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Scalar::Number(NumberScalar::Int32(5)),
                4,
                Int32Type::from_data(vec![3, 5]),
            )?;

            run_bound_block_stream::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Scalar::Number(NumberScalar::Int32(8)),
                4,
                Int32Type::from_data(vec![3, 5, 7, 7]),
            )?;
        }

        {
            let sort_desc = [SortColumnDescription {
                offset: 1,
                asc: false,
                nulls_first: false,
            }];

            run_bound_block_stream::<SimpleRowsDesc<StringType>>(
                spiller.clone(),
                &sort_desc,
                Scalar::String("f".to_string()),
                4,
                StringType::from_data(vec!["w", "h", "g", "f"]),
            )?;
        }

        Ok(())
    }

    fn create_spillable_block(
        block: &DataBlock,
        range: Range<usize>,
        schema: &DataSchemaRef,
        sort_desc: &[SortColumnDescription],
        sort_row_offset: usize,
    ) -> SpillableBlock {
        let mut sliced_block = block.slice(range);
        let col = convert_rows(schema.clone(), sort_desc, sliced_block.clone(), true).unwrap();
        sliced_block.add_column(col);
        SpillableBlock::new(sliced_block, sort_row_offset)
    }

    fn prepare_test_blocks(
        spiller: &impl SortSpiller,
        sort_desc: &[SortColumnDescription],
        with_spilled: bool,
        with_sliced: bool,
    ) -> Result<(DataSchemaRef, VecDeque<SpillableBlock>, usize)> {
        let (schema, block) = test_data();
        let block = DataBlock::sort(&block, sort_desc, None)?;
        let sort_row_offset = schema.fields().len();

        // Create multiple blocks with different splits
        let mut blocks = VecDeque::new();

        // First block: 0..2
        blocks.push_back(create_spillable_block(
            &block,
            0..2,
            &schema,
            sort_desc,
            sort_row_offset,
        ));

        // Second block: 2..5
        blocks.push_back(create_spillable_block(
            &block,
            2..5,
            &schema,
            sort_desc,
            sort_row_offset,
        ));

        // Spill some blocks if requested
        if with_spilled {
            // Spill the second block
            blocks[1].spill(spiller, false)?;
        }

        if !with_sliced {
            // Third block: 5..8
            blocks.push_back(create_spillable_block(
                &block,
                5..8,
                &schema,
                sort_desc,
                sort_row_offset,
            ));
        } else {
            // Create a block for values 8..11 (the last part of the sorted data)
            let mut spillable_block =
                create_spillable_block(&block, 5..8, &schema, sort_desc, sort_row_offset);

            spillable_block.spill(spiller, false)?;
            spillable_block.data = Some(
                spiller
                    .reader(spillable_block.location.as_ref().unwrap())?
                    .read()?,
            );

            let sliced_data = spillable_block.slice(1, sort_row_offset);
            let sliced_block = SpillableBlock::new(sliced_data, sort_row_offset);

            // Add both blocks to maintain the order
            blocks.push_back(sliced_block);
            blocks.push_back(spillable_block);
        }

        Ok((schema, blocks, sort_row_offset))
    }

    fn collect_and_verify_blocks<R: Rows>(
        stream: &mut BoundBlockStream<R, impl SortSpiller>,
        spiller: &impl SortSpiller,
        expected_blocks: &[Column],
    ) -> Result<()> {
        let mut result_blocks = Vec::new();
        while let Some(mut block) = stream.take_next_bounded_spillable()? {
            // If the block data is None (spilled), restore it first
            if block.data.is_none() {
                block.data = Some(spiller.reader(block.location.as_ref().unwrap())?.read()?);
            }

            let data = block.data.unwrap();
            let col = sort_column(&data, stream.sort_row_offset);
            result_blocks.push(col);
        }

        assert_eq!(
            expected_blocks.len(),
            result_blocks.len(),
            "Number of blocks doesn't match"
        );
        for (expected, actual) in expected_blocks.iter().zip(result_blocks.iter()) {
            assert_eq!(expected, actual, "Block content doesn't match");
        }

        Ok(())
    }

    fn run_take_next_bounded_spillable<R: Rows>(
        spiller: impl SortSpiller,
        sort_desc: &[SortColumnDescription],
        bound: Option<Scalar>,
        expected_blocks: Vec<Column>,
        with_spilled: bool,
        with_sliced: bool,
    ) -> Result<()> {
        let (_, blocks, sort_row_offset) =
            prepare_test_blocks(&spiller, sort_desc, with_spilled, with_sliced)?;

        let mut stream = BoundBlockStream::<R, _> {
            blocks,
            bound,
            sort_row_offset,
            spiller: spiller.clone(),
            order_col_rebuilder: None,
            prefetch: 0,
            fetch: HashMap::new(),
            _r: Default::default(),
        };

        collect_and_verify_blocks(&mut stream, &spiller, &expected_blocks)
    }

    #[test]
    fn test_take_next_bounded_spillable() -> Result<()> {
        let spiller = MockSpiller {
            map: Arc::new(Mutex::new(HashMap::new())),
            memory_settings: MemorySettings::builder().build(),
        };

        // Test with ascending Int32 type
        {
            let sort_desc = [SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }];

            // Test 1: Basic test with bound = 5 (should return blocks with values <= 5)
            // No spilled blocks, no sliced blocks
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::Number(NumberScalar::Int32(5))),
                vec![Int32Type::from_data(vec![3, 5])],
                false,
                false,
            )?;

            // Test 2: With spilled blocks, bound = 8 (should return blocks with values <= 8)
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::Number(NumberScalar::Int32(8))),
                vec![
                    Int32Type::from_data(vec![3, 5]),
                    Int32Type::from_data(vec![7, 7, 8]),
                ],
                true,
                false,
            )?;

            // Test 3: With sliced blocks, bound = 7 (should return blocks with values <= 7)
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::Number(NumberScalar::Int32(7))),
                vec![
                    Int32Type::from_data(vec![3, 5]),
                    Int32Type::from_data(vec![7, 7]),
                ],
                false,
                true,
            )?;

            // Test 4: With both spilled and sliced blocks, bound = 10
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::Number(NumberScalar::Int32(10))),
                vec![
                    Int32Type::from_data(vec![3, 5]),
                    Int32Type::from_data(vec![7, 7, 8]),
                    Int32Type::from_data(vec![10]),
                ],
                true,
                true,
            )?;

            // Test 5: With bound = 2 (should return no blocks as all values > 2)
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::Number(NumberScalar::Int32(2))),
                vec![],
                true,
                true,
            )?;

            // Test 6: With bound = 12 (should return all blocks as all values <= 12)
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::Number(NumberScalar::Int32(12))),
                vec![
                    Int32Type::from_data(vec![3, 5]),
                    Int32Type::from_data(vec![7, 7, 8]),
                    Int32Type::from_data(vec![10, 11, 11]),
                ],
                true,
                false,
            )?;

            // Test 7: With no bound (should return all blocks)
            run_take_next_bounded_spillable::<SimpleRowsAsc<Int32Type>>(
                spiller.clone(),
                &sort_desc,
                None,
                vec![
                    Int32Type::from_data(vec![3, 5]),
                    Int32Type::from_data(vec![7, 7, 8]),
                    Int32Type::from_data(vec![10, 11, 11]),
                ],
                true,
                false,
            )?;
        }

        // Test with descending String type
        {
            let sort_desc = [SortColumnDescription {
                offset: 1,
                asc: false,
                nulls_first: false,
            }];

            // Test 8: With bound = "f" (should return blocks with values >= "f")
            run_take_next_bounded_spillable::<SimpleRowsDesc<StringType>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::String("f".to_string())),
                vec![
                    StringType::from_data(vec!["w", "h"]),
                    StringType::from_data(vec!["g", "f"]),
                ],
                false,
                false,
            )?;

            // Test 9: With spilled blocks, bound = "e" (should return blocks with values >= "e")
            run_take_next_bounded_spillable::<SimpleRowsDesc<StringType>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::String("e".to_string())),
                vec![
                    StringType::from_data(vec!["w", "h"]),
                    StringType::from_data(vec!["g", "f", "e"]),
                    StringType::from_data(vec!["e"]),
                ],
                true,
                false,
            )?;

            // Test 10: With sliced blocks, bound = "d" (should return blocks with values >= "d")
            run_take_next_bounded_spillable::<SimpleRowsDesc<StringType>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::String("d".to_string())),
                vec![
                    StringType::from_data(vec!["w", "h"]),
                    StringType::from_data(vec!["g", "f", "e"]),
                    StringType::from_data(vec!["e"]),
                    StringType::from_data(vec!["d", "d"]),
                ],
                false,
                true,
            )?;

            // Test 11: With both spilled and sliced blocks, bound = "c" (should return all blocks)
            run_take_next_bounded_spillable::<SimpleRowsDesc<StringType>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::String("c".to_string())),
                vec![
                    StringType::from_data(vec!["w", "h"]),
                    StringType::from_data(vec!["g", "f", "e"]),
                    StringType::from_data(vec!["e"]),
                    StringType::from_data(vec!["d", "d"]),
                ],
                true,
                true,
            )?;

            // Test 12: With bound = "z" (should return no blocks as all values < "z")
            run_take_next_bounded_spillable::<SimpleRowsDesc<StringType>>(
                spiller.clone(),
                &sort_desc,
                Some(Scalar::String("z".to_string())),
                vec![],
                true,
                true,
            )?;
        }

        Ok(())
    }

    fn create_int_stream_asc(
        spiller: MockSpiller,
        parts: Vec<Vec<i32>>,
        bound: Option<Scalar>,
        spill: bool,
    ) -> Result<BoundBlockStream<SimpleRowsAsc<Int32Type>, MockSpiller>> {
        let mut blocks = VecDeque::with_capacity(parts.len());
        for part in parts {
            let col = Int32Type::from_data(part);
            let mut data = DataBlock::new_from_columns(vec![col.clone()]);
            data.add_column(col);

            let mut block = SpillableBlock::new(data, 1);
            if spill {
                block.spill(&spiller, false)?;
            }
            blocks.push_back(block);
        }

        Ok(BoundBlockStream {
            blocks,
            bound,
            sort_row_offset: 1,
            spiller,
            order_col_rebuilder: None,
            prefetch: 0,
            fetch: HashMap::new(),
            _r: Default::default(),
        })
    }

    fn create_int_stream_desc(
        spiller: MockSpiller,
        parts: Vec<Vec<i32>>,
        bound: Option<Scalar>,
    ) -> Result<BoundBlockStream<SimpleRowsDesc<Int32Type>, MockSpiller>> {
        let mut blocks = VecDeque::with_capacity(parts.len());
        for part in parts {
            let col = Int32Type::from_data(part);
            let mut data = DataBlock::new_from_columns(vec![col.clone()]);
            data.add_column(col);
            blocks.push_back(SpillableBlock::new(data, 1));
        }

        Ok(BoundBlockStream {
            blocks,
            bound,
            sort_row_offset: 1,
            spiller,
            order_col_rebuilder: None,
            prefetch: 0,
            fetch: HashMap::new(),
            _r: Default::default(),
        })
    }

    #[test]
    fn test_compact_streams_by_domain() -> Result<()> {
        let spiller = MockSpiller {
            map: Arc::new(Mutex::new(HashMap::new())),
            memory_settings: MemorySettings::builder().build(),
        };

        let stream_1 = create_int_stream_asc(
            spiller.clone(),
            vec![vec![1, 2], vec![3]],
            Some(Scalar::Number(NumberScalar::Int32(10))),
            true,
        )?;
        let stream_2 = create_int_stream_asc(
            spiller.clone(),
            vec![vec![4], vec![5, 6]],
            Some(Scalar::Number(NumberScalar::Int32(10))),
            true,
        )?;
        let mut stream_1 = stream_1;
        let mut stream_2 = stream_2;
        stream_1.prefetch = 3;
        stream_2.prefetch = 2;

        let mut streams = vec![stream_2, stream_1];
        BoundBlockStream::<SimpleRowsAsc<Int32Type>, _>::compact_streams_by_domain(&mut streams);
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].total_rows(), 6);
        assert_eq!(streams[0].prefetch, 0);
        assert!(streams[0].blocks.iter().all(|b| b.data.is_none()));

        let overlap_1 = create_int_stream_asc(spiller.clone(), vec![vec![1, 4]], None, true)?;
        let overlap_2 = create_int_stream_asc(spiller.clone(), vec![vec![3, 5]], None, true)?;
        let mut streams = vec![overlap_1, overlap_2];
        BoundBlockStream::<SimpleRowsAsc<Int32Type>, _>::compact_streams_by_domain(&mut streams);
        assert_eq!(streams.len(), 2);
        assert!(
            streams
                .iter()
                .all(|s| s.blocks.iter().all(|b| b.data.is_none()))
        );

        // This layout would produce 3 groups with append-to-last greedy strategy.
        // Optimal interval grouping should compact it to 2 streams.
        let min_group_1 = create_int_stream_asc(spiller.clone(), vec![vec![1, 4]], None, true)?;
        let min_group_2 = create_int_stream_asc(spiller.clone(), vec![vec![2, 6]], None, true)?;
        let min_group_3 = create_int_stream_asc(spiller.clone(), vec![vec![5, 7]], None, true)?;
        let mut streams = vec![min_group_1, min_group_2, min_group_3];
        BoundBlockStream::<SimpleRowsAsc<Int32Type>, _>::compact_streams_by_domain(&mut streams);
        assert_eq!(streams.len(), 2);
        assert!(streams.iter().any(|s| s.total_rows() == 4));
        assert!(
            streams
                .iter()
                .all(|s| s.blocks.iter().all(|b| b.data.is_none()))
        );

        let mut streams = vec![
            create_int_stream_desc(spiller.clone(), vec![vec![9, 8]], None)?,
            create_int_stream_desc(spiller.clone(), vec![vec![7, 6]], None)?,
        ];
        BoundBlockStream::<SimpleRowsDesc<Int32Type>, _>::compact_streams_by_domain(&mut streams);
        assert_eq!(streams.len(), 1);
        assert_eq!(streams[0].total_rows(), 4);

        Ok(())
    }

    #[test]
    fn test_choice_streams_by_bound_split_tail_to_subsequent() -> Result<()> {
        let spiller = MockSpiller {
            map: Arc::new(Mutex::new(HashMap::new())),
            memory_settings: MemorySettings::builder().build(),
        };

        let stream_1 =
            create_int_stream_asc(spiller.clone(), vec![vec![1, 2], vec![7, 8]], None, true)?;
        let stream_2 = create_int_stream_asc(spiller.clone(), vec![vec![3, 4]], None, true)?;
        let existed_subsequent =
            create_int_stream_asc(spiller.clone(), vec![vec![10, 11]], None, true)?;

        let mut sort = StepSort::<HeapSort<SimpleRowsAsc<Int32Type>>, _> {
            params: SortSpillParams {
                batch_rows: 2,
                num_merge: 2,
                prefetch: false,
                stream_regroup: true,
            },
            bounds: Bounds::new_unchecked(Int32Type::from_data(vec![5])),
            cur_bound: None,
            bound_index: -1,
            current: vec![],
            subsequent: vec![stream_1, stream_2, existed_subsequent],
            output_merger: None,
        };

        sort.choice_streams_by_bound();
        assert_eq!(sort.current.len(), 2);
        assert_eq!(sort.current.total_rows(), 4);
        assert_eq!(sort.subsequent.len(), 2);
        assert_eq!(sort.subsequent.total_rows(), 4);
        assert!(
            sort.current
                .iter()
                .all(|s| s.blocks.iter().all(|b| b.data.is_none()))
        );
        assert!(
            sort.subsequent
                .iter()
                .all(|s| s.blocks.iter().all(|b| b.data.is_none()))
        );

        let before = sort.current.len();
        BoundBlockStream::compact_streams_by_domain(&mut sort.current);
        let compressed = before - sort.current.len();
        assert_eq!(compressed, 1);
        assert_eq!(sort.current.len(), 1);
        assert_eq!(sort.current[0].total_rows(), 4);
        assert!(sort.current[0].blocks.iter().all(|b| b.data.is_none()));
        assert_eq!(sort.subsequent.len(), 2);
        assert_eq!(sort.subsequent.total_rows(), 4);
        Ok(())
    }

    /// Merge one run of three interleaved blocks, then restore it. Returns the
    /// residency of the merged blocks, the number of spilled files and the
    /// restored values.
    fn run_collected_run(
        memory_settings: MemorySettings,
        spill: RunSpill,
    ) -> Result<(Vec<bool>, usize, Vec<i32>)> {
        let map = Arc::new(Mutex::new(HashMap::new()));
        let spiller = MockSpiller {
            map: map.clone(),
            memory_settings: memory_settings.clone(),
        };
        let base = Base {
            spiller,
            sort_row_offset: 1,
            limit: None,
            order_col_rebuilder: None,
        };
        let params = SortSpillParams {
            batch_rows: 2,
            num_merge: 2,
            prefetch: false,
            stream_regroup: false,
        };
        let mut sort_spill = SortSpill::<HeapSort<SimpleRowsAsc<Int32Type>>, _>::new(base, params);

        let input = [vec![1, 4, 7, 10], vec![2, 5, 8, 11], vec![3, 6, 9, 12]]
            .into_iter()
            .map(|part| {
                let col = Int32Type::from_data(part);
                let mut data = DataBlock::new_from_columns(vec![col.clone()]);
                data.add_column(col);
                data
            })
            .collect();
        sort_spill.sort_input_data(input, spill)?;

        let Step::Collect(collect) = &sort_spill.step else {
            unreachable!()
        };
        assert_eq!(collect.streams.len(), 1);
        let resident = collect.streams[0]
            .blocks
            .iter()
            .map(|b| b.data.is_some())
            .collect();
        let spilled_files = map.lock().unwrap().len();

        let mut restored = Vec::new();
        loop {
            let output = sort_spill.on_restore(&memory_settings)?;
            if let Some(block) = output.block {
                let col = block.get_by_offset(0).to_column();
                restored.extend(
                    Int32Type::try_downcast_column(&col)
                        .unwrap()
                        .iter()
                        .copied(),
                );
            }
            if output.finish {
                break;
            }
        }
        Ok((resident, spilled_files, restored))
    }

    #[test]
    fn test_collected_run_spill_policy() -> Result<()> {
        let want = (1..=12).collect::<Vec<_>>();

        // No budget configured: the final run stays in memory.
        let (resident, spilled, restored) =
            run_collected_run(MemorySettings::builder().build(), RunSpill::OnPressure)?;
        assert_eq!(resident, vec![true; 6]);
        assert_eq!(spilled, 0);
        assert_eq!(restored, want);

        // Budget exhausted: only the head block stays resident.
        let exhausted = || MemorySettings::builder().with_max_memory_usage(0).build();
        let (resident, spilled, restored) = run_collected_run(exhausted(), RunSpill::OnPressure)?;
        assert_eq!(resident, [vec![true], vec![false; 5]].concat());
        assert_eq!(spilled, 5);
        assert_eq!(restored, want);

        // Mid-ingestion runs are always written, regardless of the budget.
        let (resident, spilled, restored) =
            run_collected_run(MemorySettings::builder().build(), RunSpill::Always)?;
        assert_eq!(resident, vec![false; 6]);
        assert_eq!(spilled, 6);
        assert_eq!(restored, want);
        Ok(())
    }

    #[test]
    fn test_intermediate_merge_width() {
        assert_eq!(intermediate_merge_width(40, 32), 9);
        assert_eq!(intermediate_merge_width(33, 32), 2);
        assert_eq!(intermediate_merge_width(63, 32), 32);
        assert_eq!(intermediate_merge_width(5, 2), 2);
        // Every merge after the first is full, and the last one takes all streams.
        for num_merge in 2..20 {
            for total in num_merge + 1..200 {
                let mut streams = total + 1 - intermediate_merge_width(total, num_merge);
                while streams > num_merge {
                    assert_eq!(intermediate_merge_width(streams, num_merge), num_merge);
                    streams = streams + 1 - num_merge;
                }
                assert_eq!(streams, num_merge);
            }
        }
    }

    /// Spill 16 interleaved runs of 8 rows, then restore them merging two at a time.
    /// Returns the rows written after collection and the restored values.
    fn run_multi_pass_restore(unbounded: bool, drop_order_col: bool) -> Result<(usize, Vec<i32>)> {
        const RUNS: i32 = 16;
        // An exhausted budget keeps the merge width at two.
        let memory_settings = MemorySettings::builder()
            .with_max_memory_usage(0)
            .with_spill_unit_size(1024)
            .with_workload_group(false)
            .build();
        let map = Arc::new(Mutex::new(HashMap::new()));
        let base = Base {
            spiller: MockSpiller {
                map: map.clone(),
                memory_settings: memory_settings.clone(),
            },
            sort_row_offset: 1,
            limit: None,
            order_col_rebuilder: drop_order_col.then(|| -> OrderColRebuilder {
                Arc::new(|data| Ok(data.get_by_offset(0).to_column()))
            }),
        };
        let params = SortSpillParams {
            batch_rows: 2,
            num_merge: 2,
            prefetch: false,
            stream_regroup: false,
        };
        let mut sort_spill = if unbounded {
            SortSpill::<HeapSort<SimpleRowsAsc<Int32Type>>, _>::new_unbounded(base, params)
        } else {
            SortSpill::new(base, params)
        };
        for run in 0..RUNS {
            let input = (0..2)
                .map(|part| {
                    let col = Int32Type::from_data(
                        (0..4)
                            .map(|i| (i * 2 + part) * RUNS + run)
                            .collect::<Vec<_>>(),
                    );
                    DataBlock::new_from_columns(vec![col.clone(), col])
                })
                .collect();
            sort_spill.sort_input_data(input, RunSpill::Always)?;
        }

        let spilled_rows = || {
            let map = map.lock().unwrap();
            let columns = if drop_order_col { 1 } else { 2 };
            assert!(map.values().all(|b| b.num_columns() == columns));
            map.values().map(|b| b.num_rows()).sum::<usize>()
        };
        let collected = spilled_rows();
        assert_eq!(collected, RUNS as usize * 8);

        let mut restored = Vec::new();
        loop {
            let output = sort_spill.on_restore(&memory_settings)?;
            if let Some(block) = output.block {
                assert_eq!(block.num_columns(), 2);
                let col = block.get_by_offset(0).to_column();
                restored.extend(
                    Int32Type::try_downcast_column(&col)
                        .unwrap()
                        .iter()
                        .copied(),
                );
            }
            if output.finish {
                break;
            }
        }
        Ok((spilled_rows() - collected, restored))
    }

    #[test]
    fn test_multi_pass_restore() -> Result<()> {
        let want = (0..128).collect::<Vec<_>>();
        for drop_order_col in [false, true] {
            let (rewritten, restored) = run_multi_pass_restore(true, drop_order_col)?;
            assert_eq!(restored, want);
            // 16 runs shrink to 2 in three levels, each writing every row once.
            assert_eq!(rewritten, 128 * 3);

            let (_, restored) = run_multi_pass_restore(false, drop_order_col)?;
            assert_eq!(restored, want);
        }
        Ok(())
    }

    #[test]
    fn test_merge_current_keeps_resident_heads() -> Result<()> {
        let spiller = MockSpiller {
            map: Arc::new(Mutex::new(HashMap::new())),
            memory_settings: MemorySettings::builder().with_max_memory_usage(0).build(),
        };
        let stream = |blocks, spill| create_int_stream_asc(spiller.clone(), blocks, None, spill);
        let mut sort = StepSort::<HeapSort<SimpleRowsAsc<Int32Type>>, _> {
            params: SortSpillParams {
                batch_rows: 2,
                num_merge: 2,
                prefetch: false,
                stream_regroup: false,
            },
            bounds: Bounds::default(),
            cur_bound: None,
            bound_index: 0,
            current: vec![
                stream(vec![vec![1, 5], vec![9, 13]], false)?,
                stream(vec![vec![2, 6], vec![10, 14]], false)?,
                stream(vec![vec![3, 7]], true)?,
                stream(vec![vec![4, 8]], true)?,
            ],
            subsequent: vec![],
            output_merger: None,
        };
        let base = Base {
            spiller: spiller.clone(),
            sort_row_offset: 1,
            limit: None,
            order_col_rebuilder: None,
        };

        // The merge restores the heads of the two short streams.
        sort.merge_current(&base, 2)?;
        assert_eq!(sort.current.len(), 3);
        assert_eq!(sort.current.total_rows(), 12);
        assert_eq!(sort.current.in_memory_rows(), 0);
        Ok(())
    }

    /// One run holds enough of the smallest key to satisfy the limit, so none of
    /// the other runs may be merged.
    #[test]
    fn test_limited_sort_stops_early() -> Result<()> {
        const LIMIT: usize = 8;
        let map = Arc::new(Mutex::new(HashMap::new()));
        let base = Base {
            spiller: MockSpiller {
                map: map.clone(),
                memory_settings: MemorySettings::builder().with_max_memory_usage(0).build(),
            },
            sort_row_offset: 1,
            limit: Some(LIMIT),
            order_col_rebuilder: None,
        };
        let mut sorter = MergeSorter::<HeapSort<SimpleRowsAsc<Int32Type>>, _>::new(base, 2);
        for run in 0..8 {
            for _ in 0..2 {
                let col = Int32Type::from_data(vec![run; 4]);
                sorter.add_block(DataBlock::new_from_columns(vec![col.clone(), col]));
            }
            sorter.start_spill(SortSpillParams {
                batch_rows: 2,
                num_merge: 2,
                prefetch: false,
                stream_regroup: false,
            });
            sorter.process()?;
        }
        let collected = map.lock().unwrap().len();

        sorter.finish_input(RunSpill::Always);
        let mut rows = 0;
        while rows < LIMIT {
            sorter.process()?;
            if let Some(block) = sorter.take_output() {
                let col = block.get_by_offset(0).to_column();
                assert_eq!(col, Int32Type::from_data(vec![0; block.num_rows()]));
                rows += block.num_rows();
            }
        }
        assert_eq!(map.lock().unwrap().len(), collected);
        Ok(())
    }

    #[derive(Clone)]
    struct MockSpiller {
        map: Arc<Mutex<HashMap<String, DataBlock>>>,
        memory_settings: MemorySettings,
    }

    impl SpillReader for DataBlock {
        fn read(self) -> Result<DataBlock> {
            Ok(self)
        }
    }

    impl SortSpiller for MockSpiller {
        type Reader = DataBlock;

        fn spill(&self, blocks: Vec<DataBlock>) -> Result<String> {
            let name = GlobalUniq::unique();
            let block = DataBlock::concat(&blocks)?;
            self.map.lock().unwrap().insert(name.clone(), block);
            Ok(name)
        }

        fn reader(&self, location: &str) -> Result<Self::Reader> {
            Ok(self.map.lock().unwrap().get(location).unwrap().clone())
        }

        fn memory_settings(&self) -> &MemorySettings {
            &self.memory_settings
        }
    }
}
