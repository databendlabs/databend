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
use databend_common_expression::types::*;
use databend_common_expression::*;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;

use super::window_partition_buffer::WindowPartitionBuffer;
use crate::physical_plans::WindowPartitionTopNFunc;
use crate::pipelines::processors::transforms::DataProcessorStrategy;

const EMPTY: u32 = u32::MAX;
type Row<'a> = (&'a DataBlock, usize);

fn is_non_float_number(ty: &NumberDataType) -> bool {
    !matches!(ty, NumberDataType::Float32 | NumberDataType::Float64)
}

fn canonical_hash(ty: &DataType) -> bool {
    use DataType::*;
    match ty {
        Nullable(t) => canonical_hash(t),
        Null | Boolean | Date | Timestamp | TimestampNtz | String | Binary | Decimal(_) => true,
        Number(n) => is_non_float_number(n),
        _ => false,
    }
}

fn consistent_order_type(ty: &DataType) -> bool {
    use DataType::*;
    match ty {
        Nullable(t) => consistent_order_type(t),
        Null | Boolean | Decimal(_) | Date | Timestamp | TimestampTz | TimestampNtz | Interval
        | String | Binary | Variant => true,
        Number(n) => is_non_float_number(n),
        _ => false,
    }
}

#[inline]
fn scalar_cmp(a: ScalarRef<'_>, b: ScalarRef<'_>) -> Ordering {
    match (a, b) {
        (ScalarRef::Decimal(x), ScalarRef::Decimal(y)) if x.size() == y.size() => x
            .partial_cmp(&y)
            .unwrap_or_else(|| x.as_decimal::<i256>().cmp(&y.as_decimal())),
        (a, b) => a.cmp(&b),
    }
}

#[inline]
fn scmp(a: Option<ScalarRef<'_>>, b: Option<ScalarRef<'_>>, asc: bool, nf: bool) -> Ordering {
    let ok = |s: &ScalarRef<'_>| !matches!(s, ScalarRef::Null);
    match (a.filter(ok), b.filter(ok)) {
        (Some(a), Some(b)) if asc => scalar_cmp(a, b),
        (Some(a), Some(b)) => scalar_cmp(b, a),
        (a, b) if nf => b.is_none().cmp(&a.is_none()),
        (a, b) => a.is_none().cmp(&b.is_none()),
    }
}

#[inline]
fn entry_cmp(a: Row<'_>, b: Row<'_>, off: usize, asc: bool, nf: bool) -> Ordering {
    use Column::*;
    let (ea, eb) = (a.0.get_by_offset(off), b.0.get_by_offset(off));
    let o = match (ea, eb) {
        (BlockEntry::Const(..), BlockEntry::Const(..)) if std::ptr::eq(a.0, b.0) => {
            return Ordering::Equal;
        }
        (BlockEntry::Column(String(x)), BlockEntry::Column(String(y))) => {
            StringColumn::compare(x, a.1, y, b.1)
        }
        (BlockEntry::Column(Timestamp(x)), BlockEntry::Column(Timestamp(y)))
        | (BlockEntry::Column(TimestampNtz(x)), BlockEntry::Column(TimestampNtz(y))) => {
            x[a.1].cmp(&y[b.1])
        }
        (BlockEntry::Column(Decimal(x)), BlockEntry::Column(Decimal(y)))
            if x.size() == y.size() =>
        {
            with_decimal_type!(|D| match (x, y) {
                (DecimalColumn::D(x, _), DecimalColumn::D(y, _)) => x[a.1].cmp(&y[b.1]),
                _ => return scmp(ea.index(a.1), eb.index(b.1), asc, nf),
            })
        }
        (BlockEntry::Column(Number(x)), BlockEntry::Column(Number(y))) => {
            with_number_type!(|T| match (x, y) {
                (NumberColumn::T(x), NumberColumn::T(y)) => x[a.1].cmp(&y[b.1]),
                _ => return scmp(ea.index(a.1), eb.index(b.1), asc, nf),
            })
        }
        _ => return scmp(ea.index(a.1), eb.index(b.1), asc, nf),
    };
    if asc { o } else { o.reverse() }
}

fn is_for_encoded(col: &Column) -> bool {
    match col {
        Column::Encoded(enc) => matches!(enc.as_ref(), EncodedColumn::For(_)),
        Column::Nullable(n) => is_for_encoded(n.column()),
        _ => false,
    }
}

fn is_oversized_dict(col: &Column, max_rows: usize) -> bool {
    match col {
        Column::Encoded(enc) => {
            matches!(enc.as_ref(), EncodedColumn::Dict(d) if d.values.len() > max_rows)
        }
        Column::Nullable(n) => is_oversized_dict(n.column(), max_rows),
        _ => false,
    }
}

fn decode_for_columns(
    blk: &DataBlock,
    keys: &[usize],
    ord: &[SortColumnDescription],
) -> Option<DataBlock> {
    let needs =
        |off: usize| matches!(blk.get_by_offset(off), BlockEntry::Column(c) if is_for_encoded(c));
    if !keys.iter().copied().any(needs) && !ord.iter().map(|d| d.offset).any(needs) {
        return None;
    }
    let entries = blk
        .columns()
        .iter()
        .enumerate()
        .map(|(i, e)| match e {
            BlockEntry::Column(c)
                if is_for_encoded(c)
                    && (keys.contains(&i) || ord.iter().any(|d| d.offset == i)) =>
            {
                BlockEntry::Column(c.clone().decode_owned())
            }
            _ => e.clone(),
        })
        .collect();
    Some(DataBlock::new(entries, blk.num_rows()))
}

#[derive(Clone, Copy)]
struct Winner(u64, u32, u32);

fn compact_entries(blk: &DataBlock, entries: &mut [Winner], idxs: &mut [u32]) -> Result<DataBlock> {
    idxs.sort_unstable_by_key(|&e| entries[e as usize].2);
    let rows: Vec<u32> = idxs
        .iter()
        .enumerate()
        .map(|(r, &e)| std::mem::replace(&mut entries[e as usize].2, r as u32))
        .collect();
    let taken = blk.take(rows.as_slice())?;
    let nr = taken.num_rows();
    if !taken
        .columns()
        .iter()
        .any(|e| matches!(e, BlockEntry::Column(c) if is_oversized_dict(c, nr)))
    {
        return Ok(taken);
    }
    let cols = taken
        .take_columns()
        .into_iter()
        .map(|e| match e {
            BlockEntry::Column(c) if is_oversized_dict(&c, nr) => {
                BlockEntry::Column(c.decode_owned())
            }
            other => other,
        })
        .collect();
    Ok(DataBlock::new(cols, nr))
}

#[derive(Default)]
struct Top1HashTable {
    blocks: Vec<(DataBlock, usize)>,
    bytes: usize,
    entries: Vec<Winner>,
    slots: Vec<u32>,
}

fn probe_slot(
    slots: &mut Vec<u32>,
    entries: &[Winner],
    h: u64,
    eq: impl Fn(u32) -> bool,
) -> std::result::Result<usize, usize> {
    let mix = |x: u64| {
        let m = x.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (m ^ (m >> 32)) as usize
    };
    if (entries.len() + 1) * 10 > slots.len() * 6 {
        let cap = (slots.len() * 2).next_power_of_two().max(16);
        let mut next = vec![EMPTY; cap];
        for &v in slots.iter().filter(|&&v| v != EMPTY) {
            let mut i = mix(entries[v as usize].0) & (cap - 1);
            while next[i] != EMPTY {
                i = (i + 1) & (cap - 1);
            }
            next[i] = v;
        }
        *slots = next;
    }
    let mask = slots.len() - 1;
    let mut i = mix(h) & mask;
    loop {
        match slots[i] {
            EMPTY => return Err(i),
            cur if eq(cur) => return Ok(i),
            _ => i = (i + 1) & mask,
        }
    }
}

impl Top1HashTable {
    #[inline]
    fn memory_size(&self) -> usize {
        self.bytes
            + self.blocks.capacity() * std::mem::size_of::<(DataBlock, usize)>()
            + self.entries.capacity() * std::mem::size_of::<Winner>()
            + self.slots.capacity() * std::mem::size_of::<u32>()
    }

    #[inline]
    fn has_dead(&self) -> bool {
        self.blocks
            .iter()
            .any(|(b, l)| *l > 0 && *l * 4 < b.num_rows() * 3)
    }

    fn insert(
        &mut self,
        block: &DataBlock,
        keys: &[usize],
        ord: &[SortColumnDescription],
    ) -> Vec<u32> {
        let rows = block.num_rows();
        if self.slots.is_empty() {
            self.slots = vec![EMPTY; (rows * 2).next_power_of_two().max(16)];
        }
        let mut hashes = vec![0u64; rows];
        group_hash_entries(ProjectedBlock::project(keys, block), &mut hashes);
        let (nb, mut added) = (self.blocks.len() as u32, Vec::with_capacity(rows));
        for (row, &h) in hashes.iter().enumerate() {
            let eq = |i: u32| {
                let Winner(eh, eb, er) = self.entries[i as usize];
                let blk = if eb == nb {
                    block
                } else {
                    &self.blocks[eb as usize].0
                };
                eh == h
                    && keys
                        .iter()
                        .all(|&o| match (blk.get_by_offset(o), block.get_by_offset(o)) {
                            (
                                BlockEntry::Column(Column::String(x)),
                                BlockEntry::Column(Column::String(y)),
                            ) => StringColumn::equal(x, er as usize, y, row),
                            _ => {
                                entry_cmp((blk, er as usize), (block, row), o, true, false)
                                    == Ordering::Equal
                            }
                        })
            };
            match probe_slot(&mut self.slots, &self.entries, h, eq) {
                Err(s) => {
                    let id = self.entries.len() as u32;
                    self.entries.push(Winner(h, nb, row as u32));
                    self.slots[s] = id;
                    added.push(id);
                }
                Ok(s) if !ord.is_empty() => {
                    let id = self.slots[s] as usize;
                    let Winner(_, eb, er) = self.entries[id];
                    let blk = if eb == nb {
                        block
                    } else {
                        &self.blocks[eb as usize].0
                    };
                    let better = ord
                        .iter()
                        .map(|d| {
                            entry_cmp(
                                (block, row),
                                (blk, er as usize),
                                d.offset,
                                d.asc,
                                d.nulls_first,
                            )
                        })
                        .find(|&c| c != Ordering::Equal);
                    if better != Some(Ordering::Less) {
                        continue;
                    }
                    if eb != nb {
                        let (ob, live) = &mut self.blocks[eb as usize];
                        *live -= 1;
                        if *live == 0 {
                            self.bytes = self.bytes.saturating_sub(ob.memory_size());
                            *ob = DataBlock::empty();
                        }
                        added.push(id as u32);
                    }
                    self.entries[id] = Winner(h, nb, row as u32);
                }
                Ok(_) => {}
            }
        }
        added
    }

    fn add_block(
        &mut self,
        block: DataBlock,
        keys: &[usize],
        ord: &[SortColumnDescription],
    ) -> Result<()> {
        let block = decode_for_columns(&block, keys, ord).unwrap_or(block);
        let (rows, mut added) = (block.num_rows(), self.insert(&block, keys, ord));
        let live = added.len();
        if live == 0 {
            return Ok(());
        }
        let b = if live * 2 <= rows {
            compact_entries(&block, &mut self.entries, &mut added)?
        } else {
            block
        };
        self.bytes += b.memory_size();
        self.blocks.push((b, live));
        Ok(())
    }

    fn compact_dead(&mut self) -> Result<bool> {
        let mut per = vec![Vec::new(); self.blocks.len()];
        for (i, w) in self.entries.iter().enumerate() {
            let (b, l) = &self.blocks[w.1 as usize];
            if l * 4 < b.num_rows() * 3 {
                per[w.1 as usize].push(i as u32);
            }
        }
        let mut any = false;
        for (b, mut ids) in per.into_iter().enumerate().filter(|(_, v)| !v.is_empty()) {
            check_interrupt()?;
            let old = std::mem::replace(&mut self.blocks[b].0, DataBlock::empty());
            let c = compact_entries(&old, &mut self.entries, &mut ids)?;
            self.bytes = self.bytes.saturating_sub(old.memory_size()) + c.memory_size();
            self.blocks[b].0 = c;
            any = true;
        }
        Ok(any)
    }

    fn into_blocks(self) -> SortedBlockIterator {
        let mut per: Vec<_> = self
            .blocks
            .iter()
            .map(|(_, l)| Vec::with_capacity(*l))
            .collect();
        for Winner(_, b, r) in self.entries {
            per[b as usize].push(r);
        }
        let mut it = self
            .blocks
            .into_iter()
            .zip(per)
            .filter(|((b, _), r)| !r.is_empty() && !b.is_empty());
        Box::new(std::iter::from_fn(move || {
            let ((blk, _), mut rows) = it.next()?;
            check_interrupt().err().map(Err).or_else(|| {
                if rows.len() == blk.num_rows() {
                    Some(Ok(blk))
                } else {
                    rows.sort_unstable();
                    Some(blk.take(rows.as_slice()))
                }
            })
        }))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Top1BatchResult {
    Unsupported,
    KeepAll,
    Kept(Vec<u32>),
}

pub(super) fn hash_top1_kept_indices(
    blk: &DataBlock,
    keys: &[usize],
    ord: &[SortColumnDescription],
) -> Top1BatchResult {
    if keys.is_empty()
        || !keys
            .iter()
            .all(|&o| consistent_order_type(&blk.get_by_offset(o).data_type()))
        || !ord
            .iter()
            .all(|d| consistent_order_type(&blk.get_by_offset(d.offset).data_type()))
    {
        return Top1BatchResult::Unsupported;
    }
    if blk.num_rows() <= 1 {
        return Top1BatchResult::KeepAll;
    }
    let ord: Vec<_> = ord
        .iter()
        .filter(|d| !keys.contains(&d.offset))
        .cloned()
        .collect();
    let decoded = decode_for_columns(blk, keys, &ord);
    let work = decoded.as_ref().unwrap_or(blk);
    let mut t = Top1HashTable::default();
    t.insert(work, keys, &ord);
    if t.entries.len() == work.num_rows() {
        return Top1BatchResult::KeepAll;
    }
    let mut kept: Vec<u32> = t.entries.into_iter().map(|w| w.2).collect();
    kept.sort_unstable();
    Top1BatchResult::Kept(kept)
}

pub(super) struct WindowPartitionTop1 {
    keys: Vec<usize>,
    order_by: Vec<SortColumnDescription>,
    slots: Vec<Option<Top1HashTable>>,
    next: usize,
    min_spill: usize,
}

impl WindowPartitionTop1 {
    pub(super) fn try_new(
        n: usize,
        schema: &DataSchema,
        keys: &[usize],
        ord: &[SortColumnDescription],
        top_n: Option<(usize, WindowPartitionTopNFunc)>,
    ) -> Option<Self> {
        let ok = top_n.is_some_and(|(top, f)| {
            top == 1
                && matches!(f, WindowPartitionTopNFunc::RowNumber)
                && !keys.is_empty()
                && keys
                    .iter()
                    .all(|&o| canonical_hash(schema.field(o).data_type()))
                && ord
                    .iter()
                    .all(|d| consistent_order_type(schema.field(d.offset).data_type()))
        });
        ok.then(|| Self {
            order_by: ord
                .iter()
                .filter(|d| !keys.contains(&d.offset))
                .cloned()
                .collect(),
            keys: keys.to_vec(),
            slots: (0..n).map(|_| Some(Top1HashTable::default())).collect(),
            next: 0,
            min_spill: 10 << 20,
        })
    }

    pub(super) fn is_exhausted(&self) -> bool {
        self.next >= self.slots.len()
    }

    pub(super) fn add_block(
        &mut self,
        slot: usize,
        b: DataBlock,
        buf: &mut WindowPartitionBuffer,
    ) -> Result<()> {
        if b.is_empty() {
            Ok(())
        } else if let Some(t) = &mut self.slots[slot] {
            t.add_block(b, &self.keys, &self.order_by)
        } else {
            buf.add_data_block(slot, b);
            Ok(())
        }
    }

    pub(super) fn has_in_memory_slots(&self) -> bool {
        self.slots[self.next..]
            .iter()
            .any(|s| s.as_ref().is_some_and(|t| !t.entries.is_empty()))
    }

    pub(super) fn maybe_reclaim_or_spill(
        &mut self,
        buf: &mut WindowPartitionBuffer,
        st: &impl DataProcessorStrategy,
    ) -> Result<()> {
        while buf.need_spill() {
            buf.spill(st)?;
        }
        if !buf.check_spill() {
            return Ok(());
        }
        // First reclaim dead rows across all in-memory slots regardless of per-slot `min_spill`
        // so 256 medium slots cannot pin gigabytes of superseded rows without spilling.
        for t in self.slots[self.next..].iter_mut().flatten() {
            if t.has_dead() {
                t.compact_dead()?;
                if !buf.check_spill() {
                    return Ok(());
                }
            }
        }
        while buf.check_spill() {
            let mut best = None;
            let mut fallback = None;
            for (offset, s) in self.slots[self.next..].iter().enumerate() {
                if let Some(t) = s
                    && !t.entries.is_empty()
                {
                    let i = self.next + offset;
                    let sz = t.memory_size();
                    if sz >= self.min_spill && best.is_none_or(|(_, b)| sz > b) {
                        best = Some((i, sz));
                    } else if best.is_none() && fallback.is_none_or(|(_, b)| sz > b) {
                        fallback = Some((i, sz));
                    }
                }
            }
            let Some((i, _)) = best.or(fallback) else {
                break;
            };
            let ws: Vec<_> = self.slots[i]
                .take()
                .unwrap()
                .into_blocks()
                .collect::<Result<_>>()?;
            buf.spill_partition_blocks(i, ws, st)?;
        }
        Ok(())
    }

    pub(super) fn next_partition(
        &mut self,
        buf: &mut WindowPartitionBuffer,
        st: &impl DataProcessorStrategy,
    ) -> Result<Option<SortedBlockIterator>> {
        while self.next < self.slots.len() {
            check_interrupt()?;
            let i = self.next;
            self.next += 1;
            match self.slots[i].take() {
                Some(t) if !t.entries.is_empty() => return Ok(Some(t.into_blocks())),
                None => {
                    if let Some(it) = buf.restore_partition(i, st)? {
                        return Ok(Some(it));
                    }
                }
                Some(_) => {}
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use databend_common_pipeline_transforms::MemorySettings;

    use super::*;
    use crate::pipelines::processors::transforms::SortStrategy;
    use crate::sessions::TableContextSettings;
    use crate::test_kits::TestFixture;

    fn sd(offset: usize, asc: bool, nulls_first: bool) -> SortColumnDescription {
        SortColumnDescription {
            offset,
            asc,
            nulls_first,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_window_top1_all() -> Result<()> {
        let dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn {
            keys: NarrowBuffer::U8(vec![0, 0, 0, 1, 1, 2, 2].into()),
            values: StringType::from_opt_data(vec![Some("k1"), Some("k2"), None]),
        })));
        let o1 = Int32Type::from_opt_data(vec![
            Some(20),
            None,
            Some(10),
            Some(5),
            None,
            Some(7),
            Some(7),
        ]);
        let c1 = BlockEntry::new_const_column_arg::<StringType>("s".into(), 7);
        let o2 = Int64Type::from_data(vec![1, 2, 3, 4, 5, 9, 1]);
        let blk = DataBlock::new(vec![dict.into(), c1, o1.into(), o2.into()], 7);
        for (asc, nf, exp) in [
            (true, false, vec![2, 3, 6]),
            (true, true, vec![1, 4, 6]),
            (false, false, vec![0, 3, 6]),
            (false, true, vec![1, 4, 6]),
        ] {
            let got = hash_top1_kept_indices(&blk, &[0, 1], &[sd(2, asc, nf), sd(3, true, false)]);
            assert_eq!(got, Top1BatchResult::Kept(exp));
        }
        assert_eq!(
            hash_top1_kept_indices(&blk, &[0], &[]),
            Top1BatchResult::Kept(vec![0, 3, 5])
        );
        let ublk = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1, 2, 3])]);
        assert_eq!(
            hash_top1_kept_indices(&ublk, &[0], &[]),
            Top1BatchResult::KeepAll
        );
        let ns = DataType::Nullable(Box::new(DataType::String));
        assert!(canonical_hash(&ns) && !canonical_hash(&DataType::Variant));

        let mut t = Top1HashTable::default();
        let mk = |k: &[Option<&str>], v: &[Option<i64>]| {
            let cols = vec![
                StringType::from_opt_data(k.to_vec()),
                Int64Type::from_opt_data(v.to_vec()),
            ];
            DataBlock::new_from_columns(cols)
        };
        let (k3, k4) = ([Some("a"), Some("b"), None], [
            Some("a"),
            Some("b"),
            None,
            Some("c"),
        ]);
        for (k, v) in [
            (&k3[..], &[Some(10), Some(20), None][..]),
            (&k3[..], &[Some(100), Some(200), Some(30)][..]),
            (&k4[..], &[Some(500), Some(1), Some(1), Some(9)][..]),
        ] {
            t.add_block(mk(k, v), &[0], &[sd(1, false, false)])?;
        }
        assert!(t.blocks[0].0.is_empty() && t.blocks[2].0.num_rows() == 2 && t.compact_dead()?);
        assert_eq!(t.blocks[1].0.num_rows(), 2);
        let out: Vec<_> = t.into_blocks().collect::<Result<_>>()?;
        assert_eq!(out.iter().map(DataBlock::num_rows).sum::<usize>(), 4);

        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();
        settings.set_setting("max_block_size".into(), "64".into())?;
        let blocks: Vec<_> = (0..5i64)
            .map(|b| {
                let ks: Vec<_> = (0..80i64)
                    .map(|i| {
                        let id = (b * 31 + i * 13) % 100;
                        (id != 0).then(|| format!("k-{id:03}"))
                    })
                    .collect();
                let vs: Vec<_> = (0..80i64)
                    .map(|i| ((b + i) % 11 != 0).then_some(b * 100 + i))
                    .collect();
                DataBlock::new_from_columns(vec![
                    StringType::from_opt_data(ks),
                    Int64Type::from_opt_data(vs),
                ])
            })
            .collect();
        let schema = Arc::new(blocks[0].infer_schema());
        let sort = vec![sd(0, true, false), sd(1, false, false)];
        let st = SortStrategy::try_create(&settings, sort.clone(), schema.clone())?;
        let first = |bs: &[DataBlock], uniq: bool| {
            let mut m = BTreeMap::new();
            for b in bs {
                for r in 0..b.num_rows() {
                    let k = format!("{:?}", b.get_by_offset(0).index(r));
                    m.entry(k)
                        .or_insert_with(|| format!("{:?}", b.get_by_offset(1).index(r)));
                }
            }
            if uniq {
                assert_eq!(m.len(), bs.iter().map(DataBlock::num_rows).sum::<usize>());
            }
            m
        };
        let exp = first(
            &[DataBlock::sort(&DataBlock::concat(&blocks)?, &sort, None)?],
            false,
        );
        for spill in [false, true] {
            let mut mb = MemorySettings::builder().with_workload_group(false);
            if spill {
                mb = mb.with_max_memory_usage(0).with_spill_unit_size(8 << 10);
            }
            let pfx = ctx.query_id_spill_prefix();
            let mut buf =
                WindowPartitionBuffer::new(ctx.clone(), pfx, 4 << 20, 1, 256, mb.build())?;
            let tn = Some((1, WindowPartitionTopNFunc::RowNumber));
            let mut top1 = WindowPartitionTop1::try_new(1, &schema, &[0], &sort, tn).unwrap();
            if spill {
                top1.min_spill = 1;
            }
            for b in &blocks {
                top1.add_block(0, b.clone(), &mut buf)?;
                top1.maybe_reclaim_or_spill(&mut buf, &st)?;
            }
            assert_eq!(top1.slots[0].is_none(), spill);
            let mut out = Vec::new();
            while let Some(it) = top1.next_partition(&mut buf, &st)? {
                out.extend(it.collect::<Result<Vec<_>>>()?);
            }
            assert_eq!(first(&out, !spill), exp);
        }

        // Verify Geometry and Array(Encoded(String)) are rejected by consistent_order_type so
        // both WindowPartitionTop1::try_new and hash_top1_kept_indices fall back to SortCompare /
        // WindowPartitionBuffer instead of using ScalarRef::cmp mismatched ordering.
        assert!(!consistent_order_type(&DataType::Geometry));
        assert!(!consistent_order_type(&DataType::Array(Box::new(
            DataType::String
        ))));
        assert!(consistent_order_type(&DataType::Variant));
        assert!(consistent_order_type(&DataType::TimestampTz));
        assert!(consistent_order_type(&DataType::Interval));

        // Float32 / Float64 (including nullable forms) must bypass both hash Top-1 paths so
        // -0.0 vs +0.0 ordering matches sorted-merge row encoding.
        let tn = Some((1, WindowPartitionTopNFunc::RowNumber));
        for fty in [
            DataType::Number(NumberDataType::Float32),
            DataType::Number(NumberDataType::Float64),
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Float32))),
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Float64))),
        ] {
            assert!(!canonical_hash(&fty));
            assert!(!consistent_order_type(&fty));
            let f_ord_schema = DataSchema::new(vec![
                DataField::new("k", DataType::String),
                DataField::new("f", fty.clone()),
                DataField::new("id", DataType::Number(NumberDataType::Int64)),
            ]);
            assert!(
                WindowPartitionTop1::try_new(
                    1,
                    &f_ord_schema,
                    &[0],
                    &[sd(0, true, false), sd(1, true, false), sd(2, true, false)],
                    tn,
                )
                .is_none()
            );
            let f_key_schema = DataSchema::new(vec![
                DataField::new("f", fty),
                DataField::new("id", DataType::Number(NumberDataType::Int64)),
            ]);
            assert!(
                WindowPartitionTop1::try_new(
                    1,
                    &f_key_schema,
                    &[0],
                    &[sd(0, true, false), sd(1, true, false)],
                    tn,
                )
                .is_none()
            );
        }
        let float_blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["p", "p"]),
            Float64Type::from_opt_data(vec![Some(-0.0), Some(0.0)]),
            Int64Type::from_data(vec![2, 1]),
        ]);
        assert_eq!(
            hash_top1_kept_indices(&float_blk, &[0], &[sd(1, true, false), sd(2, true, false)]),
            Top1BatchResult::Unsupported
        );
        assert_eq!(
            hash_top1_kept_indices(&float_blk, &[1], &[sd(2, true, false)]),
            Top1BatchResult::Unsupported
        );

        let geom_schema = DataSchema::new(vec![
            DataField::new("k", DataType::String),
            DataField::new("g", DataType::Geometry),
        ]);
        assert!(
            WindowPartitionTop1::try_new(
                1,
                &geom_schema,
                &[0],
                &[sd(0, true, false), sd(1, true, false)],
                tn,
            )
            .is_none()
        );
        // Geometry EWKB raw bytes vs EWKT string order: POINT(2 0) vs POINT(10 0).
        let pt2 = vec![
            1u8, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let pt10 = vec![
            1u8, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 36, 64, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let geom_blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["p", "p"]),
            GeometryType::from_data(vec![pt10, pt2]),
        ]);
        assert_eq!(
            hash_top1_kept_indices(&geom_blk, &[0], &[sd(1, true, false)]),
            Top1BatchResult::Unsupported
        );

        // Encoded inner Array column must also bypass hash_top1_kept_indices.
        let dict_inner = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn {
            keys: NarrowBuffer::U8(vec![0, 1, 2].into()),
            values: StringType::from_data(vec!["z", "m", "a"]),
        })));
        let arr_col = Column::Array(Box::new(ArrayColumn::new(
            dict_inner,
            vec![0u64, 1, 3].into(),
        )));
        let arr_blk =
            DataBlock::new_from_columns(vec![StringType::from_data(vec!["p", "p"]), arr_col]);
        assert_eq!(
            hash_top1_kept_indices(&arr_blk, &[0], &[sd(1, true, false)]),
            Top1BatchResult::Unsupported
        );

        // Cross-width Decimal comparison (Decimal64(100) vs non-strict Decimal256(1) of same DecimalSize(10, 2)).
        let dec_size = DecimalSize::new(10, 2)?;
        let dec64_blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["k"]),
            Column::Decimal(DecimalColumn::Decimal64(vec![100i64].into(), dec_size)),
        ]);
        let dec256_blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["k"]),
            Column::Decimal(DecimalColumn::Decimal256(
                vec![i256::from(1)].into(),
                dec_size,
            )),
        ]);
        for (asc, expected) in [(true, i256::from(1)), (false, i256::from(100))] {
            let mut dt = Top1HashTable::default();
            dt.add_block(dec64_blk.clone(), &[0], &[sd(1, asc, false)])?;
            dt.add_block(dec256_blk.clone(), &[0], &[sd(1, asc, false)])?;
            let out: Vec<_> = dt.into_blocks().collect::<Result<_>>()?;
            assert_eq!(out.len(), 1);
            let got = out[0]
                .get_by_offset(1)
                .index(0)
                .and_then(|s| match s {
                    ScalarRef::Decimal(d) => Some(d.as_decimal::<i256>()),
                    _ => None,
                })
                .unwrap();
            assert_eq!(got, expected);
        }

        // Oversized DictColumn dictionary is released upon sparse compaction.
        let big_dict_vals: Vec<String> = (0..1024).map(|i| format!("dict_val_{i:04}")).collect();
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn {
            keys: NarrowBuffer::U16(vec![3u16, 3, 3, 3].into()),
            values: StringType::from_data(big_dict_vals),
        })));
        let dict_blk =
            DataBlock::new_from_columns(vec![dict_col, Int64Type::from_data(vec![40, 10, 20, 30])]);
        let mut dict_tbl = Top1HashTable::default();
        dict_tbl.add_block(dict_blk, &[0], &[sd(1, true, false)])?;
        assert!(!dict_tbl.blocks[0].0.get_by_offset(0).is_dict_encoded());
        assert!(dict_tbl.bytes < 256);

        // Multi-slot spill & metadata memory accounting under max_memory_usage = 0:
        // single maybe_reclaim_or_spill call must drain all >= min_spill slots (even after dead-row
        // compaction) and restore_partition must advance next_to_restore.
        let mb = MemorySettings::builder()
            .with_workload_group(false)
            .with_max_memory_usage(0)
            .with_spill_unit_size(8 << 10)
            .build();
        let mut buf = WindowPartitionBuffer::new(
            ctx.clone(),
            ctx.query_id_spill_prefix(),
            4 << 20,
            4,
            256,
            mb,
        )?;
        let mut top1 = WindowPartitionTop1::try_new(4, &schema, &[0], &sort, tn).unwrap();
        // Set min_spill so hash table metadata + block size exceeds min_spill in all 4 slots.
        top1.min_spill = 64;
        for slot in 0..4 {
            for b in &blocks[..3] {
                top1.add_block(slot, b.clone(), &mut buf)?;
            }
            assert!(
                top1.slots[slot].as_ref().unwrap().memory_size()
                    > top1.slots[slot].as_ref().unwrap().bytes
            );
        }
        top1.maybe_reclaim_or_spill(&mut buf, &st)?;
        assert!(top1.slots.iter().all(Option::is_none));
        let mut restored_slots = 0usize;
        while let Some(it) = top1.next_partition(&mut buf, &st)? {
            let rows: usize = it
                .collect::<Result<Vec<_>>>()?
                .iter()
                .map(DataBlock::num_rows)
                .sum();
            assert!(rows > 0);
            restored_slots += 1;
        }
        assert_eq!(restored_slots, 4);
        assert!(buf.is_empty());

        Ok(())
    }
}
