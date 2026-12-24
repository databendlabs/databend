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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use async_channel::Receiver;
use async_channel::Sender;
use databend_common_catalog::table_context::TableContextCluster;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::*;
use databend_common_expression::*;
use databend_common_sql::plans::JoinType;

use crate::clusters::ClusterHelper;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::sessions::QueryContext;

const SEQ_MASK: u64 = (1u64 << 48) - 1;
const MAX_DENSE_RANKS: usize = 1024;
const SYNC_CHUNK_WORDS: usize = 65_536;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
struct SyncBlockMeta {
    schema: DataSchemaRef,
    is_dense: bool,
    producer_rank: u16,
    word_offset: u64,
}

impl SyncBlockMeta {
    fn sparse(schema: DataSchemaRef) -> Self {
        Self {
            schema,
            is_dense: false,
            producer_rank: 0,
            word_offset: 0,
        }
    }

    fn dense(schema: DataSchemaRef, producer_rank: u16, word_offset: u64) -> Self {
        Self {
            schema,
            is_dense: true,
            producer_rank,
            word_offset,
        }
    }
}

#[typetag::serde(name = "broadcast_right_matched_meta")]
impl BlockMetaInfo for SyncBlockMeta {
    fn equals(&self, i: &Box<dyn BlockMetaInfo>) -> bool {
        Self::downcast_ref_from(i).is_some_and(|o| self == o)
    }
    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
    fn override_block_schema(&self) -> Option<DataSchemaRef> {
        Some(self.schema.clone())
    }
}

fn sync_schema() -> DataSchemaRef {
    let t = DataType::Number(NumberDataType::UInt64);
    DataSchemaRef::new(DataSchema::new(vec![DataField::new("matched_row_id", t)]))
}

fn wrap_u64_block(vals: &[u64], meta: SyncBlockMeta) -> Result<DataBlock> {
    let col = Column::Number(NumberColumn::UInt64(vals.to_vec().into()));
    let m = Some(Box::new(meta) as Box<dyn BlockMetaInfo>);
    DataBlock::new_from_columns(vec![col]).add_meta(m)
}

enum GlobalMatched {
    Dense {
        /// Per producer rank (`id >> 48`), packed 64-bit bitset indexed by `id & SEQ_MASK`.
        by_rank: Vec<Vec<u64>>,
        overflow: HashSet<u64>,
    },
    Sparse(HashSet<u64>),
}

impl GlobalMatched {
    fn from_local(st: &BasicHashJoinState) -> (Self, usize) {
        let mut total_rows = 0usize;
        let mut matched_rows = 0usize;
        let mut max_seq: Vec<Option<usize>> = Vec::new();
        let mut can_dense = true;

        for (fs, ids) in st.scan_map.iter().zip(st.broadcast_row_ids.iter()) {
            total_rows += ids.len();
            for (&f, &id) in fs.iter().zip(ids.iter()) {
                if f != 0 {
                    matched_rows += 1;
                }
                if !can_dense {
                    continue;
                }
                let rank = (id >> 48) as usize;
                let seq_u64 = id & SEQ_MASK;
                if rank >= MAX_DENSE_RANKS || seq_u64 > (usize::MAX - 64) as u64 {
                    can_dense = false;
                    continue;
                }
                let seq = seq_u64 as usize;
                if rank >= max_seq.len() {
                    max_seq.resize(rank + 1, None);
                }
                max_seq[rank] = Some(max_seq[rank].map_or(seq, |m| m.max(seq)));
            }
        }

        let total_bits = if can_dense {
            max_seq.iter().fold(0usize, |acc, m| {
                m.map_or(acc, |s| acc.saturating_add(s.saturating_add(1)))
            })
        } else {
            usize::MAX
        };

        if can_dense && total_bits <= total_rows.saturating_mul(2).max(SYNC_CHUNK_WORDS) {
            let mut by_rank: Vec<Vec<u64>> = max_seq
                .into_iter()
                .map(|m| m.map_or_else(Vec::new, |s| vec![0u64; (s >> 6) + 1]))
                .collect();
            for (fs, ids) in st.scan_map.iter().zip(st.broadcast_row_ids.iter()) {
                for (&f, &id) in fs.iter().zip(ids.iter()) {
                    if f != 0 {
                        let rank = (id >> 48) as usize;
                        let seq = (id & SEQ_MASK) as usize;
                        by_rank[rank][seq >> 6] |= 1u64 << (seq & 63);
                    }
                }
            }
            return (
                Self::Dense {
                    by_rank,
                    overflow: HashSet::new(),
                },
                matched_rows,
            );
        }

        let mut set = HashSet::with_capacity(matched_rows);
        for (fs, ids) in st.scan_map.iter().zip(st.broadcast_row_ids.iter()) {
            set.extend(
                fs.iter()
                    .zip(ids.iter())
                    .filter_map(|(&f, &i)| (f != 0).then_some(i)),
            );
        }
        (Self::Sparse(set), matched_rows)
    }

    fn build_sync_blocks(&self, matched_rows: usize) -> Result<Vec<DataBlock>> {
        if matched_rows == 0 {
            return Ok(Vec::new());
        }
        let sc = sync_schema();
        let mut blocks = Vec::new();
        match self {
            Self::Dense { by_rank, .. } => {
                let spans: Vec<Option<(usize, usize)>> = by_rank
                    .iter()
                    .map(|words| {
                        let first = words.iter().position(|&w| w != 0)?;
                        let last = words.iter().rposition(|&w| w != 0)?;
                        Some((first, last))
                    })
                    .collect();
                let dense_words: usize = spans
                    .iter()
                    .flatten()
                    .map(|&(first, last)| last - first + 1)
                    .sum();
                if dense_words < matched_rows {
                    for (rank, (words, span)) in by_rank.iter().zip(spans).enumerate() {
                        let Some((first, last)) = span else {
                            continue;
                        };
                        for (ci, ch) in words[first..=last].chunks(SYNC_CHUNK_WORDS).enumerate() {
                            let word_offset = (first + ci * SYNC_CHUNK_WORDS) as u64;
                            blocks.push(wrap_u64_block(
                                ch,
                                SyncBlockMeta::dense(sc.clone(), rank as u16, word_offset),
                            )?);
                        }
                    }
                } else {
                    let mut ids = Vec::with_capacity(matched_rows);
                    for (rank, words) in by_rank.iter().enumerate() {
                        let prefix = (rank as u64) << 48;
                        for (wi, &word) in words.iter().enumerate() {
                            let mut w = word;
                            let base = (wi as u64) << 6;
                            while w != 0 {
                                let tz = w.trailing_zeros() as u64;
                                ids.push(prefix | (base + tz));
                                w &= w - 1;
                            }
                        }
                    }
                    for ch in ids.chunks(SYNC_CHUNK_WORDS) {
                        blocks.push(wrap_u64_block(ch, SyncBlockMeta::sparse(sc.clone()))?);
                    }
                }
            }
            Self::Sparse(set) => {
                let ids: Vec<u64> = set.iter().copied().collect();
                for ch in ids.chunks(SYNC_CHUNK_WORDS) {
                    blocks.push(wrap_u64_block(ch, SyncBlockMeta::sparse(sc.clone()))?);
                }
            }
        }
        Ok(blocks)
    }

    fn merge_block(&mut self, blk: DataBlock) -> Result<()> {
        if blk.is_empty() || blk.num_columns() == 0 {
            return Ok(());
        }
        let meta = blk
            .get_meta()
            .and_then(SyncBlockMeta::downcast_ref_from)
            .cloned()
            .ok_or_else(|| ErrorCode::Internal("sync"))?;
        let c = blk.get_by_offset(0).to_column().into_number().ok();
        let vals = c
            .and_then(|c| c.into_u_int64().ok())
            .ok_or_else(|| ErrorCode::Internal("sync"))?;

        match (self, meta.is_dense) {
            (Self::Dense { by_rank, .. }, true) => {
                if let Some(dst) = by_rank.get_mut(meta.producer_rank as usize) {
                    let start = meta.word_offset.min(dst.len() as u64) as usize;
                    let end = start.saturating_add(vals.len()).min(dst.len());
                    for (d, &s) in dst[start..end].iter_mut().zip(vals.iter()) {
                        *d |= s;
                    }
                }
            }
            (Self::Dense { by_rank, overflow }, false) => {
                for &id in vals.iter() {
                    let rank = (id >> 48) as usize;
                    let seq = (id & SEQ_MASK) as usize;
                    if let Some(word) = by_rank.get_mut(rank).and_then(|v| v.get_mut(seq >> 6)) {
                        *word |= 1u64 << (seq & 63);
                    } else {
                        overflow.insert(id);
                    }
                }
            }
            (Self::Sparse(set), false) => {
                set.extend(vals.iter().copied());
            }
            (Self::Sparse(set), true) => {
                let prefix = (meta.producer_rank as u64) << 48;
                for (wi, &word) in vals.iter().enumerate() {
                    let mut w = word;
                    let base = meta.word_offset.saturating_add(wi as u64) << 6;
                    while w != 0 {
                        let tz = w.trailing_zeros() as u64;
                        set.insert(prefix | (base + tz));
                        w &= w - 1;
                    }
                }
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn contains(&self, id: u64) -> bool {
        match self {
            Self::Dense { by_rank, overflow } => {
                let rank = (id >> 48) as usize;
                let seq = (id & SEQ_MASK) as usize;
                match by_rank.get(rank).and_then(|v| v.get(seq >> 6)) {
                    Some(&w) => ((w >> (seq & 63)) & 1) != 0,
                    None => overflow.contains(&id),
                }
            }
            Self::Sparse(set) => set.contains(&id),
        }
    }
}

fn flush_matched_ids_and_close(tx: &Sender<DataBlock>, st: &BasicHashJoinState) {
    let (local, matched_rows) = GlobalMatched::from_local(st);
    if let Ok(blocks) = local.build_sync_blocks(matched_rows) {
        for blk in blocks {
            if tx.try_send(blk).is_err() {
                break;
            }
        }
    }
    tx.close();
}

async fn recv_global_matched(
    mut global: GlobalMatched,
    rx: &Receiver<DataBlock>,
) -> Result<GlobalMatched> {
    while let Ok(blk) = rx.recv().await {
        global.merge_block(blk)?;
    }
    Ok(global)
}

pub struct BroadcastRightSyncDesc(Arc<QueryContext>, u32, JoinType, AtomicBool);
impl BroadcastRightSyncDesc {
    pub fn create(ctx: Arc<QueryContext>, id: u32, jt: JoinType) -> Arc<Self> {
        Arc::new(Self(ctx, id, jt, AtomicBool::new(false)))
    }
    pub fn close_broadcast(&self) {
        if !self.3.swap(true, Ordering::AcqRel) {
            self.0.broadcast_source_sender(self.1).close();
        }
    }
    /// Flush locally matched build row IDs before closing the broadcast channel on early finish
    /// (e.g. downstream `LIMIT`), so peer nodes never emit already-matched build rows as
    /// unmatched NULL-extended / anti rows.
    pub fn flush_local_and_close_broadcast(&self, st: &BasicHashJoinState) {
        if !self.3.swap(true, Ordering::AcqRel) {
            let tx = self.0.broadcast_source_sender(self.1);
            flush_matched_ids_and_close(&tx, st);
        }
    }
    pub async fn sync_scan_map(&self, st: &BasicHashJoinState) -> Result<()> {
        let (rank, n) = self.0.get_cluster().ordered_rank_and_count();
        let (local, matched_rows) = GlobalMatched::from_local(st);
        let rx = self.0.broadcast_sink_receiver(self.1);
        if !self.3.swap(true, Ordering::AcqRel) {
            let tx = self.0.broadcast_source_sender(self.1);
            for blk in local.build_sync_blocks(matched_rows)? {
                tx.send(blk)
                    .await
                    .map_err(|_| ErrorCode::TokioError("sync"))?;
            }
            tx.close();
        }
        let global = recv_global_matched(local, &rx).await?;
        apply_global(self.2, rank, n, &global, st);
        Ok(())
    }
}
fn apply_global(jt: JoinType, rank: usize, n: usize, g: &GlobalMatched, st: &BasicHashJoinState) {
    use JoinType::*;
    assert!(matches!(jt, Right | RightAnti | RightSemi));
    let semi = jt == RightSemi;
    let sms = st.scan_map.as_mut();
    for (sm, ids) in sms.iter_mut().zip(st.broadcast_row_ids.iter()) {
        for (f, &id) in sm.iter_mut().zip(ids.iter()) {
            let mut z = id.wrapping_add(0x9e37_79b9_7f4a_7c15);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            let h = z ^ (z >> 31);
            let owner = if n > 1 { h % n as u64 } else { 0 } as usize;
            let (owned, hit) = (owner == rank, g.contains(id));
            *f = u8::from(if semi { hit && owned } else { hit || !owned });
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_broadcast_right_exact_once_across_nodes() {
        use JoinType::*;
        type N<'a> = &'a [&'a [(&'a [u64], &'a [u8])]];
        let run = |jt: JoinType, nodes: N<'_>| {
            let mut g = HashSet::new();
            for &(ids, fs) in nodes.iter().flat_map(|c| c.iter()) {
                let it = fs.iter().zip(ids);
                g.extend(it.filter_map(|(&f, &i)| (f != 0).then_some(i)));
            }
            let global = GlobalMatched::Sparse(g);
            let (mut out, semi) = (Vec::new(), jt == RightSemi);
            for (r, ch) in nodes.iter().enumerate() {
                let st = BasicHashJoinState::create();
                for &(ids, fs) in *ch {
                    st.broadcast_row_ids.as_mut().push(ids.to_vec().into());
                    st.scan_map.as_mut().push(fs.to_vec());
                }
                apply_global(jt, r, nodes.len(), &global, &st);
                for (fs, ids) in st.scan_map.iter().zip(st.broadcast_row_ids.iter()) {
                    let it = fs.iter().zip(ids.iter());
                    out.extend(it.filter_map(|(&f, &i)| (semi == (f != 0)).then_some(i)));
                }
            }
            out.sort_unstable();
            out
        };
        let n3: N = &[
            &[(&[1, 2, 3], &[1, 0, 1]), (&[4, 5, 6], &[0; 3])],
            &[(&[6, 5, 4], &[0, 1, 0]), (&[3, 2, 1], &[1, 0, 0])],
            &[(&[1, 2, 3, 4, 5, 6], &[0; 6])],
        ];
        let a: N = &[&[(&[1, 2], &[1, 0])], &[(&[2, 1], &[1, 0])]];
        let z: N = &[&[(&[1, 2, 3], &[0; 3])], &[(&[1, 2, 3], &[0; 3])]];
        assert!(run(Right, n3) == [2, 4, 6] && run(RightAnti, n3) == [2, 4, 6]);
        assert!(run(RightSemi, n3) == [1, 3, 5] && run(Right, a).is_empty());
        assert_eq!(run(Right, z), [1, 2, 3]);
    }

    #[tokio::test]
    async fn test_broadcast_right_early_finish_flushes_matched_ids() -> Result<()> {
        // 2-node simulation: node 0 matches build row 2 and finishes early (e.g. LIMIT),
        // flushing its matched IDs before closing. Node 1 matched nothing locally and finishes
        // full probe; node 1 must NOT emit row 2 as unmatched even when node 1 owns row 2.
        let build_ids: Vec<u64> = (1..=8).collect();
        let node0_st = BasicHashJoinState::create();
        node0_st
            .broadcast_row_ids
            .as_mut()
            .push(build_ids.clone().into());
        // Node 0 matched every row in [1..=8] before early finish.
        node0_st.scan_map.as_mut().push(vec![1; build_ids.len()]);

        for jt in [JoinType::Right, JoinType::RightAnti] {
            let (tx, rx) = async_channel::unbounded();
            flush_matched_ids_and_close(&tx, &node0_st);

            let node1_st = BasicHashJoinState::create();
            node1_st
                .broadcast_row_ids
                .as_mut()
                .push(build_ids.clone().into());
            node1_st.scan_map.as_mut().push(vec![0; build_ids.len()]);

            let (node1_local, _) = GlobalMatched::from_local(&node1_st);
            let global = recv_global_matched(node1_local, &rx).await?;
            apply_global(jt, 1, 2, &global, &node1_st);

            // Every row was matched on node 0, so node 1 marks all scan_map slots as 1
            // (nothing emitted as unmatched / NULL-extended).
            assert!(
                node1_st.scan_map[0].iter().all(|&f| f == 1),
                "node 1 must not emit build rows matched on early-finishing node 0 ({jt:?})"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_broadcast_right_dense_bitset_multi_rank_roundtrip() -> Result<()> {
        // Simulate 2 producer ranks with 200 rows each, high match rate (dense bitset path)
        // on node 0 and sparse matches on node 1.
        let r0: Vec<u64> = (0..200).collect();
        let r1: Vec<u64> = (0..200).map(|i| (1u64 << 48) | i).collect();
        let f0_n0: Vec<u8> = (0..200).map(|i| u8::from(i % 2 == 0)).collect();
        let f1_n0: Vec<u8> = (0..200).map(|i| u8::from(i % 3 == 0)).collect();
        let f0_n1: Vec<u8> = (0..200).map(|i| u8::from(i == 1)).collect();
        let f1_n1: Vec<u8> = (0..200).map(|i| u8::from(i == 199)).collect();

        let mk_state = |f0: &[u8], f1: &[u8]| {
            let st = BasicHashJoinState::create();
            st.broadcast_row_ids.as_mut().push(r0.clone().into());
            st.broadcast_row_ids.as_mut().push(r1.clone().into());
            st.scan_map.as_mut().push(f0.to_vec());
            st.scan_map.as_mut().push(f1.to_vec());
            st
        };

        let n0 = mk_state(&f0_n0, &f1_n0);
        let n1 = mk_state(&f0_n1, &f1_n1);

        let (m0, c0) = GlobalMatched::from_local(&n0);
        let (m1, c1) = GlobalMatched::from_local(&n1);
        let blks0 = m0.build_sync_blocks(c0)?;
        let blks1 = m1.build_sync_blocks(c1)?;
        // High match rate uses compact DenseBitset; very sparse (2/400) uses SparseIds.
        assert!(blks0.iter().all(|b| {
            b.get_meta()
                .and_then(SyncBlockMeta::downcast_ref_from)
                .is_some_and(|m| m.is_dense)
        }));
        assert!(blks1.iter().all(|b| {
            b.get_meta()
                .and_then(SyncBlockMeta::downcast_ref_from)
                .is_some_and(|m| !m.is_dense)
        }));

        // Verify Flight bincode wire round-trip of SyncBlockMeta for both dense and sparse blocks.
        for blk in blks0.iter().chain(blks1.iter()) {
            let meta: Option<BlockMetaInfoPtr> = blk.get_meta().map(|m| m.clone_self());
            let mut buf = Vec::new();
            databend_common_io::prelude::bincode_serialize_into_buf(&mut buf, &meta)?;
            let mut cursor = buf.as_slice();
            let decoded: Option<BlockMetaInfoPtr> =
                databend_common_io::prelude::bincode_deserialize_from_stream(&mut cursor)?;
            assert_eq!(
                decoded.as_ref().and_then(SyncBlockMeta::downcast_ref_from),
                blk.get_meta().and_then(SyncBlockMeta::downcast_ref_from)
            );
        }

        let (tx0, rx1) = async_channel::unbounded();
        for b in blks0 {
            tx0.send(b).await.unwrap();
        }
        tx0.close();
        let (tx1, rx0) = async_channel::unbounded();
        for b in blks1 {
            tx1.send(b).await.unwrap();
        }
        tx1.close();

        let g0 = recv_global_matched(m0, &rx0).await?;
        let g1 = recv_global_matched(m1, &rx1).await?;

        for i in 0..200u64 {
            let exp0 = i % 2 == 0 || i == 1;
            let exp1 = i % 3 == 0 || i == 199;
            assert_eq!(g0.contains(i), exp0);
            assert_eq!(g1.contains(i), exp0);
            assert_eq!(g0.contains((1u64 << 48) | i), exp1);
            assert_eq!(g1.contains((1u64 << 48) | i), exp1);
        }
        Ok(())
    }
}
