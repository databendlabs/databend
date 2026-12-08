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

use std::cmp::Ordering;

use databend_common_exception::Result;
use databend_common_expression as expr;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types;
use databend_common_expression::types::encoded::NarrowBuffer;
use databend_common_expression::with_number_type;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;

use super::window_partition_buffer::WindowPartitionBuffer;
use crate::physical_plans::WindowPartitionTopNFunc;
use crate::pipelines::processors::transforms::DataProcessorStrategy;

const EMPTY: u32 = u32::MAX;
const DEFAULT_MIN_SPILL_BYTES: usize = 10 * 1024 * 1024;

type Row<'a> = (&'a DataBlock, usize);
type ColRow<'a> = (&'a Column, usize);

#[inline(always)]
fn mix_hash(h: u64) -> u64 {
    let m = h.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    m ^ (m >> 32)
}

#[derive(Default)]
struct HashIndex {
    slots: Vec<u32>,
    len: usize,
}

impl HashIndex {
    fn probe(
        &mut self,
        hash: u64,
        eq: impl Fn(u32) -> bool,
        hash_of: impl Fn(u32) -> u64,
    ) -> std::result::Result<usize, usize> {
        if (self.len + 1) * 10 > self.slots.len() * 6 {
            let cap = (self.slots.len() * 2).next_power_of_two().max(16);
            let mut next = vec![EMPTY; cap];
            for &v in self.slots.iter().filter(|&&v| v != EMPTY) {
                let mut i = (mix_hash(hash_of(v)) as usize) & (cap - 1);
                while next[i] != EMPTY {
                    i = (i + 1) & (cap - 1);
                }
                next[i] = v;
            }
            self.slots = next;
        }
        let mask = self.slots.len() - 1;
        let mut i = (mix_hash(hash) as usize) & mask;
        loop {
            match self.slots[i] {
                EMPTY => return Err(i),
                cur if eq(cur) => return Ok(i),
                _ => i = (i + 1) & mask,
            }
        }
    }
}

/// Whether equal values always produce equal `group_hash_entries` hashes (excludes e.g. `Variant`).
fn has_canonical_partition_hash(ty: &types::DataType) -> bool {
    use types::DataType::*;
    match ty {
        Nullable(inner) => has_canonical_partition_hash(inner),
        Null | Boolean | Number(_) | Date | Timestamp | TimestampNtz | String | Binary
        | Decimal(_) => true,
        _ => false,
    }
}

#[inline(always)]
fn unwrap_dict((col, row): ColRow<'_>) -> ColRow<'_> {
    if let Column::Encoded(enc) = col
        && let Some(d) = enc.as_dict()
    {
        let idx = match &d.keys {
            NarrowBuffer::U8(b) => b[row] as usize,
            NarrowBuffer::U16(b) => b[row] as usize,
            NarrowBuffer::U32(b) => b[row] as usize,
            NarrowBuffer::U64(b) => b[row] as usize,
        };
        return (&d.values, idx);
    }
    (col, row)
}

#[inline]
fn scalar_cmp(
    a: Option<expr::ScalarRef<'_>>,
    b: Option<expr::ScalarRef<'_>>,
    asc: bool,
    nf: bool,
) -> Ordering {
    let ok = |s: &expr::ScalarRef<'_>| !matches!(s, expr::ScalarRef::Null);
    match (a.filter(ok), b.filter(ok)) {
        (Some(a), Some(b)) if asc => a.cmp(&b),
        (Some(a), Some(b)) => b.cmp(&a),
        (a, b) => {
            let o = a.is_none().cmp(&b.is_none());
            if nf { o.reverse() } else { o }
        }
    }
}

/// Column comparison matching `SortCompare` (`NULL == NULL`, `NaN == NaN`, `asc`, `nulls_first`).
fn column_cmp(a: ColRow<'_>, b: ColRow<'_>, asc: bool, nf: bool) -> Ordering {
    use types::DecimalColumn as DC;
    let ((ca, ra), (cb, rb)) = (unwrap_dict(a), unwrap_dict(b));
    if let (Column::Nullable(a), Column::Nullable(b)) = (ca, cb) {
        let (an, bn) = (!a.validity().get_bit(ra), !b.validity().get_bit(rb));
        if an || bn {
            let o = an.cmp(&bn);
            return if nf { o.reverse() } else { o };
        }
        return column_cmp((a.column(), ra), (b.column(), rb), asc, nf);
    }
    let ord = match (ca, cb) {
        (Column::Null { .. }, Column::Null { .. })
        | (Column::EmptyArray { .. }, Column::EmptyArray { .. })
        | (Column::EmptyMap { .. }, Column::EmptyMap { .. }) => Ordering::Equal,
        (Column::Boolean(a), Column::Boolean(b)) => a.get_bit(ra).cmp(&b.get_bit(rb)),
        (Column::Date(a), Column::Date(b)) => a[ra].cmp(&b[rb]),
        (Column::Timestamp(a), Column::Timestamp(b))
        | (Column::TimestampNtz(a), Column::TimestampNtz(b)) => a[ra].cmp(&b[rb]),
        (Column::String(a), Column::String(b)) => types::StringColumn::compare(a, ra, b, rb),
        (Column::Binary(a), Column::Binary(b)) => a.index(ra).cmp(&b.index(rb)),
        (Column::Number(a), Column::Number(b)) => with_number_type!(|T| match (a, b) {
            (types::NumberColumn::T(a), types::NumberColumn::T(b)) => a[ra].cmp(&b[rb]),
            _ => return scalar_cmp(ca.index(ra), cb.index(rb), asc, nf),
        }),
        (Column::Decimal(a), Column::Decimal(b)) => match (a, b) {
            (DC::Decimal64(a, _), DC::Decimal64(b, _)) => a[ra].cmp(&b[rb]),
            (DC::Decimal128(a, _), DC::Decimal128(b, _)) => a[ra].cmp(&b[rb]),
            (DC::Decimal256(a, _), DC::Decimal256(b, _)) => a[ra].cmp(&b[rb]),
            _ => return scalar_cmp(ca.index(ra), cb.index(rb), asc, nf),
        },
        _ => return scalar_cmp(ca.index(ra), cb.index(rb), asc, nf),
    };
    if asc { ord } else { ord.reverse() }
}

#[inline]
fn col_at_cmp(a: Row<'_>, b: Row<'_>, off: usize, asc: bool, nf: bool) -> Ordering {
    match (a.0.get_by_offset(off), b.0.get_by_offset(off)) {
        (BlockEntry::Const(..), BlockEntry::Const(..)) if std::ptr::eq(a.0, b.0) => Ordering::Equal,
        (BlockEntry::Column(ca), BlockEntry::Column(cb)) => {
            column_cmp((ca, a.1), (cb, b.1), asc, nf)
        }
        (ea, eb) => scalar_cmp(ea.index(a.1), eb.index(b.1), asc, nf),
    }
}

#[inline]
fn keys_eq(a: Row<'_>, b: Row<'_>, keys: &[usize]) -> bool {
    keys.iter().all(
        |&off| match (a.0.get_by_offset(off), b.0.get_by_offset(off)) {
            (BlockEntry::Column(Column::String(ca)), BlockEntry::Column(Column::String(cb))) => {
                types::StringColumn::equal(ca, a.1, cb, b.1)
            }
            _ => col_at_cmp(a, b, off, true, false) == Ordering::Equal,
        },
    )
}

#[inline]
fn order_cmp(a: Row<'_>, b: Row<'_>, ord: &[SortColumnDescription]) -> Ordering {
    ord.iter()
        .map(|d| col_at_cmp(a, b, d.offset, d.asc, d.nulls_first))
        .find(|&c| c != Ordering::Equal)
        .unwrap_or(Ordering::Equal)
}

/// O(N) single-block top-1 selection for `ROW_NUMBER() = 1` (`None` = all rows survive, zero-copy).
pub(super) fn hash_top1_kept_indices(
    block: &DataBlock,
    keys: &[usize],
    order_by: &[SortColumnDescription],
) -> Option<Vec<u32>> {
    let rows = block.num_rows();
    if rows <= 1 {
        return None;
    }
    let mut hashes = vec![0u64; rows];
    expr::group_hash_entries(expr::ProjectedBlock::project(keys, block), &mut hashes);
    let ord: Vec<_> = order_by
        .iter()
        .filter(|d| !keys.contains(&d.offset))
        .cloned()
        .collect();
    let cap = (rows * 2).next_power_of_two().max(16);
    let mut table = HashIndex {
        slots: vec![EMPTY; cap],
        len: 0,
    };
    for (row, &h) in hashes.iter().enumerate() {
        let eq =
            |p: u32| hashes[p as usize] == h && keys_eq((block, p as usize), (block, row), keys);
        match table.probe(h, eq, |p| hashes[p as usize]) {
            Err(slot) => {
                table.slots[slot] = row as u32;
                table.len += 1;
            }
            Ok(slot) if !ord.is_empty() => {
                let prev = table.slots[slot] as usize;
                if order_cmp((block, row), (block, prev), &ord) == Ordering::Less {
                    table.slots[slot] = row as u32;
                }
            }
            Ok(_) => {}
        }
    }
    if table.len == rows {
        return None;
    }
    let mut kept: Vec<u32> = table.slots.into_iter().filter(|&v| v != EMPTY).collect();
    kept.sort_unstable();
    Some(kept)
}

#[derive(Clone, Copy)]
struct Winner(u64, u32, u32);

fn compact_entries(
    block: &DataBlock,
    entries: &mut [Winner],
    idxs: &mut [u32],
) -> Result<DataBlock> {
    idxs.sort_unstable_by_key(|&e| entries[e as usize].2);
    let rows: Vec<u32> = idxs
        .iter()
        .enumerate()
        .map(|(r, &e)| std::mem::replace(&mut entries[e as usize].2, r as u32))
        .collect();
    block.take(rows.as_slice())
}

#[derive(Default)]
struct Top1HashTable {
    blocks: Vec<(DataBlock, usize)>,
    buffered_bytes: usize,
    entries: Vec<Winner>,
    table: HashIndex,
}

impl Top1HashTable {
    fn add_block(
        &mut self,
        block: DataBlock,
        keys: &[usize],
        ord: &[SortColumnDescription],
    ) -> Result<()> {
        let rows = block.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let mut hashes = vec![0u64; rows];
        expr::group_hash_entries(expr::ProjectedBlock::project(keys, &block), &mut hashes);
        let new_b = self.blocks.len() as u32;
        let mut new_entries = Vec::with_capacity(rows);
        for (row, &h) in hashes.iter().enumerate() {
            let eq = |i: u32| {
                let Winner(eh, eb, er) = self.entries[i as usize];
                let blk = if eb == new_b {
                    &block
                } else {
                    &self.blocks[eb as usize].0
                };
                eh == h && keys_eq((blk, er as usize), (&block, row), keys)
            };
            match self.table.probe(h, eq, |i| self.entries[i as usize].0) {
                Err(slot) => {
                    let idx = self.entries.len() as u32;
                    self.entries.push(Winner(h, new_b, row as u32));
                    self.table.slots[slot] = idx;
                    self.table.len += 1;
                    new_entries.push(idx);
                }
                Ok(slot) if !ord.is_empty() => {
                    let idx = self.table.slots[slot] as usize;
                    let Winner(_, eb, er) = self.entries[idx];
                    let blk = if eb == new_b {
                        &block
                    } else {
                        &self.blocks[eb as usize].0
                    };
                    if order_cmp((&block, row), (blk, er as usize), ord) != Ordering::Less {
                        continue;
                    }
                    if eb != new_b {
                        let (old_blk, live) = &mut self.blocks[eb as usize];
                        *live -= 1;
                        if *live == 0 {
                            let freed = old_blk.memory_size();
                            self.buffered_bytes = self.buffered_bytes.saturating_sub(freed);
                            *old_blk = DataBlock::empty();
                        }
                        new_entries.push(idx as u32);
                    }
                    self.entries[idx] = Winner(h, new_b, row as u32);
                }
                Ok(_) => {}
            }
        }
        let live = new_entries.len();
        if live == 0 {
            return Ok(());
        }
        let stored = if live * 2 <= rows {
            compact_entries(&block, &mut self.entries, &mut new_entries)?
        } else {
            block
        };
        self.buffered_bytes += stored.memory_size();
        self.blocks.push((stored, live));
        Ok(())
    }

    fn compact_dead_blocks(&mut self) -> Result<bool> {
        let mut per_block = vec![Vec::new(); self.blocks.len()];
        for (i, Winner(_, b, _)) in self.entries.iter().enumerate() {
            let (blk, live) = &self.blocks[*b as usize];
            if live * 4 < blk.num_rows() * 3 {
                per_block[*b as usize].push(i as u32);
            }
        }
        let mut any = false;
        for (b, mut idxs) in per_block.into_iter().enumerate() {
            if idxs.is_empty() {
                continue;
            }
            check_interrupt()?;
            let old = std::mem::replace(&mut self.blocks[b].0, DataBlock::empty());
            let compacted = compact_entries(&old, &mut self.entries, &mut idxs)?;
            let freed = old.memory_size();
            self.buffered_bytes =
                self.buffered_bytes.saturating_sub(freed) + compacted.memory_size();
            self.blocks[b].0 = compacted;
            any = true;
        }
        Ok(any)
    }

    fn into_blocks(self) -> SortedBlockIterator {
        let Self {
            blocks, entries, ..
        } = self;
        let mut per_block: Vec<_> = blocks.iter().map(|(_, l)| Vec::with_capacity(*l)).collect();
        for Winner(_, b, r) in entries {
            per_block[b as usize].push(r);
        }
        let mut it = blocks
            .into_iter()
            .zip(per_block)
            .filter(|((b, _), r)| !r.is_empty() && !b.is_empty());
        Box::new(std::iter::from_fn(move || {
            let ((block, _), mut rows) = it.next()?;
            if let Err(err) = check_interrupt() {
                return Some(Err(err));
            }
            if rows.len() == block.num_rows() {
                return Some(Ok(block));
            }
            rows.sort_unstable();
            Some(block.take(rows.as_slice()))
        }))
    }
}

/// Streaming per-partition Hash Top-1 state owned by `TransformWindowPartitionCollect`.
/// `slots[i]` is `Some(table)` in memory and `None` once spilled to `WindowPartitionBuffer`.
pub(super) struct WindowPartitionTop1 {
    keys: Vec<usize>,
    order_by: Vec<SortColumnDescription>,
    slots: Vec<Option<Top1HashTable>>,
    next_slot: usize,
    min_spill_bytes: usize,
}

impl WindowPartitionTop1 {
    pub(super) fn try_new(
        num_slots: usize,
        schema: &DataSchema,
        keys: &[usize],
        order_by: &[SortColumnDescription],
        top_n: Option<(usize, WindowPartitionTopNFunc)>,
    ) -> Option<Self> {
        let ok = top_n.is_some_and(|(top, f)| {
            top == 1
                && matches!(f, WindowPartitionTopNFunc::RowNumber)
                && !keys.is_empty()
                && keys
                    .iter()
                    .all(|&o| has_canonical_partition_hash(schema.field(o).data_type()))
        });
        ok.then(|| Self {
            order_by: order_by
                .iter()
                .filter(|d| !keys.contains(&d.offset))
                .cloned()
                .collect(),
            keys: keys.to_vec(),
            slots: (0..num_slots)
                .map(|_| Some(Top1HashTable::default()))
                .collect(),
            next_slot: 0,
            min_spill_bytes: DEFAULT_MIN_SPILL_BYTES,
        })
    }

    pub(super) fn is_exhausted(&self) -> bool {
        self.next_slot >= self.slots.len()
    }

    pub(super) fn add_block(
        &mut self,
        slot: usize,
        block: DataBlock,
        buf: &mut WindowPartitionBuffer,
    ) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        match &mut self.slots[slot] {
            Some(t) => t.add_block(block, &self.keys, &self.order_by),
            None => {
                buf.add_data_block(slot, block);
                Ok(())
            }
        }
    }

    pub(super) fn maybe_reclaim_or_spill(
        &mut self,
        buf: &mut WindowPartitionBuffer,
        strategy: &impl DataProcessorStrategy,
    ) -> Result<()> {
        if buf.need_spill() {
            return buf.spill(strategy);
        }
        if !buf.check_spill() {
            return Ok(());
        }
        let min = self.min_spill_bytes;
        let cand = self.slots.iter().enumerate().filter_map(|(i, s)| {
            s.as_ref()
                .filter(|t| t.buffered_bytes >= min)
                .map(|t| (i, t.buffered_bytes))
        });
        let Some((slot, _)) = cand.max_by_key(|&(_, b)| b) else {
            return Ok(());
        };
        if self.slots[slot].as_mut().unwrap().compact_dead_blocks()? {
            return Ok(());
        }
        let winners: Vec<_> = self.slots[slot]
            .take()
            .unwrap()
            .into_blocks()
            .collect::<Result<_>>()?;
        buf.spill_partition_blocks(slot, winners, strategy)
    }

    pub(super) fn next_partition(
        &mut self,
        buf: &mut WindowPartitionBuffer,
        strategy: &impl DataProcessorStrategy,
    ) -> Result<Option<SortedBlockIterator>> {
        while self.next_slot < self.slots.len() {
            check_interrupt()?;
            let idx = self.next_slot;
            self.next_slot += 1;
            match self.slots[idx].take() {
                Some(t) if !t.entries.is_empty() => return Ok(Some(t.into_blocks())),
                Some(_) => {}
                None => {
                    if let Some(it) = buf.restore_partition(idx, strategy)? {
                        return Ok(Some(it));
                    }
                }
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::FromData;
    use databend_common_expression::types::encoded;
    use databend_common_pipeline::core;
    use databend_common_pipeline::core::Event;
    use databend_common_pipeline::core::Processor;
    use databend_common_pipeline_transforms::MemorySettings;
    use databend_common_pipeline_transforms::window;

    use super::*;
    use crate::pipelines::processors::transforms::SortStrategy;
    use crate::sessions::QueryContext;
    use crate::sessions::TableContextSettings;
    use crate::test_kits::TestFixture;

    fn sd(offset: usize, asc: bool, nulls_first: bool) -> SortColumnDescription {
        SortColumnDescription {
            offset,
            asc,
            nulls_first,
        }
    }

    fn run_rn1(ctx: &Arc<QueryContext>, blocks: Vec<DataBlock>, all1: bool) -> Result<Vec<String>> {
        let (in_p, out_p) = (core::InputPort::create(), core::OutputPort::create());
        let (up, dn) = (core::OutputPort::create(), core::InputPort::create());
        unsafe {
            core::port::connect(&in_p, &up);
            core::port::connect(&dn, &out_p);
        }
        dn.set_need_data();
        let ws = window::WindowSortDesc {
            offset: 1,
            asc: false,
            nulls_first: false,
            is_nullable: true,
        };
        let frame = (
            window::FrameBound::Preceding(None),
            window::FrameBound::CurrentRow,
        );
        let mut win = window::TransformWindow::try_create_rows(
            in_p,
            out_p,
            window::WindowFunctionInfo::RowNumber,
            vec![0],
            vec![ws],
            frame,
            ctx.get_function_context()?,
        )?;
        let (mut it, mut rows) = (blocks.into_iter(), Vec::new());
        loop {
            match win.event()? {
                Event::NeedData => {
                    if let Some(b) = it.next() {
                        up.push_data(Ok(b));
                    } else {
                        up.finish();
                    }
                }
                Event::NeedConsume | Event::Finished => {
                    while dn.has_data() {
                        let wb = dn.pull_data().unwrap()?;
                        let col = wb.get_by_offset(2).to_column();
                        let rn = col.as_number().unwrap().as_u_int64().unwrap();
                        assert!(!all1 || rn.iter().all(|&v| v == 1));
                        for (r, _) in rn.iter().enumerate().filter(|&(_, &v)| v == 1) {
                            rows.push(format!(
                                "{:?}:{:?}",
                                wb.get_by_offset(0).index(r),
                                wb.get_by_offset(1).index(r)
                            ));
                        }
                    }
                    if dn.is_finished() {
                        rows.sort();
                        return Ok(rows);
                    }
                    dn.set_need_data();
                }
                Event::Sync => win.process()?,
                Event::Async => unreachable!(),
            }
        }
    }

    #[test]
    fn test_top1_compare_nulls_ties_and_reclaim() -> Result<()> {
        let dict = Column::Encoded(Box::new(encoded::EncodedColumn::Dict(
            encoded::DictColumn {
                keys: NarrowBuffer::U8(vec![0, 0, 0, 1, 1, 2, 2].into()),
                values: types::StringType::from_opt_data(vec![Some("k1"), Some("k2"), None]),
            },
        )));
        let o1 = vec![Some(20), None, Some(10), Some(5), None, Some(7), Some(7)];
        let blk = DataBlock::new(
            vec![
                dict.into(),
                BlockEntry::new_const_column_arg::<types::StringType>("s".into(), 7),
                types::Int32Type::from_opt_data(o1).into(),
                types::Int64Type::from_data(vec![1, 2, 3, 4, 5, 9, 1]).into(),
            ],
            7,
        );
        for (asc, nf, exp) in [
            (true, false, vec![2, 3, 6]),
            (true, true, vec![1, 4, 6]),
            (false, false, vec![0, 3, 6]),
            (false, true, vec![1, 4, 6]),
        ] {
            assert_eq!(
                hash_top1_kept_indices(&blk, &[0, 1], &[sd(2, asc, nf), sd(3, true, false)]),
                Some(exp)
            );
        }
        assert_eq!(hash_top1_kept_indices(&blk, &[0], &[]), Some(vec![0, 3, 5]));
        let ublk = DataBlock::new_from_columns(vec![types::Int32Type::from_data(vec![1, 2, 3, 4])]);
        assert!(hash_top1_kept_indices(&ublk, &[0], &[]).is_none());
        let ns = types::DataType::Nullable(Box::new(types::DataType::String));
        assert!(
            has_canonical_partition_hash(&ns)
                && !has_canonical_partition_hash(&types::DataType::Variant)
        );

        let mut t = Top1HashTable::default();
        let ord = [sd(1, false, false)];
        let mk = |k: &[Option<&str>], v: &[Option<i64>]| {
            DataBlock::new_from_columns(vec![
                types::StringType::from_opt_data(k.to_vec()),
                types::Int64Type::from_opt_data(v.to_vec()),
            ])
        };
        let (k3, k4) = ([Some("a"), Some("b"), None], [
            Some("a"),
            Some("b"),
            None,
            Some("c"),
        ]);
        t.add_block(mk(&k3, &[Some(10), Some(20), None]), &[0], &ord)?;
        t.add_block(mk(&k3, &[Some(100), Some(200), Some(30)]), &[0], &ord)?;
        t.add_block(mk(&k4, &[Some(500), Some(1), Some(1), Some(9)]), &[0], &ord)?;
        assert!(
            t.blocks[0].0.is_empty() && t.blocks[2].0.num_rows() == 2 && t.compact_dead_blocks()?
        );
        assert_eq!(t.blocks[1].0.num_rows(), 2);
        let kept: Vec<DataBlock> = t.into_blocks().collect::<Result<_>>()?;
        assert_eq!(kept.iter().map(DataBlock::num_rows).sum::<usize>(), 4);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_top1_spill_and_transform_window_equivalence() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();
        settings.set_setting("max_block_size".into(), "64".into())?;
        let blocks: Vec<DataBlock> = (0..5i64)
            .map(|b| {
                let ks = (0..80i64).map(|i| {
                    let id = (b * 31 + i * 13) % 100;
                    (id != 0).then(|| format!("k-{id:03}"))
                });
                let vs = (0..80i64).map(|i| ((b + i) % 11 != 0).then_some(b * 100 + i));
                DataBlock::new_from_columns(vec![
                    types::StringType::from_opt_data(ks.collect()),
                    types::Int64Type::from_opt_data(vs.collect()),
                ])
            })
            .collect();
        let schema = Arc::new(blocks[0].infer_schema());
        let sort = vec![sd(0, true, false), sd(1, false, false)];
        let strategy = SortStrategy::try_create(&settings, sort.clone(), schema.clone())?;
        let ref_blk = DataBlock::sort(&DataBlock::concat(&blocks)?, &sort, None)?;
        let expected = run_rn1(&ctx, vec![ref_blk], false)?;
        let top_n = Some((1, WindowPartitionTopNFunc::RowNumber));
        for force_spill in [false, true] {
            let mut mb = MemorySettings::builder().with_workload_group(false);
            if force_spill {
                mb = mb.with_max_memory_usage(0).with_spill_unit_size(8 * 1024);
            }
            let pfx = ctx.query_id_spill_prefix();
            let mut buf =
                WindowPartitionBuffer::new(ctx.clone(), pfx, 4 << 20, 1, 256, mb.build())?;
            let mut top1 = WindowPartitionTop1::try_new(1, &schema, &[0], &sort, top_n).unwrap();
            if force_spill {
                top1.min_spill_bytes = 1;
            }
            for b in &blocks {
                top1.add_block(0, b.clone(), &mut buf)?;
                top1.maybe_reclaim_or_spill(&mut buf, &strategy)?;
            }
            assert_eq!(top1.slots[0].is_none(), force_spill);
            let mut out = Vec::new();
            while let Some(it) = top1.next_partition(&mut buf, &strategy)? {
                out.extend(it.collect::<Result<Vec<_>>>()?);
            }
            assert_eq!(run_rn1(&ctx, out, !force_spill)?, expected);
        }
        Ok(())
    }
}
