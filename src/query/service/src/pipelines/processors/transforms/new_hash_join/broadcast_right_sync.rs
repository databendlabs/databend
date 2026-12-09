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
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::sessions::QueryContext;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
struct Meta(DataSchemaRef);
#[typetag::serde(name = "broadcast_right_matched_meta")]
impl BlockMetaInfo for Meta {
    fn equals(&self, i: &Box<dyn BlockMetaInfo>) -> bool {
        Self::downcast_ref_from(i).is_some_and(|o| self == o)
    }
    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
    fn override_block_schema(&self) -> Option<DataSchemaRef> {
        Some(self.0.clone())
    }
}

fn collect_local_matched_ids(st: &BasicHashJoinState) -> Vec<u64> {
    let mut local = Vec::new();
    for (fs, ids) in st.scan_map.iter().zip(st.broadcast_row_ids.iter()) {
        let it = fs.iter().zip(ids.iter());
        local.extend(it.filter_map(|(&f, &i)| (f != 0).then_some(i)));
    }
    local
}

fn build_matched_id_blocks(local: &[u64]) -> Result<Vec<DataBlock>> {
    let t = DataType::Number(NumberDataType::UInt64);
    let sc = DataSchemaRef::new(DataSchema::new(vec![DataField::new("matched_row_id", t)]));
    let mut blocks = Vec::new();
    for ch in local.chunks(65_536) {
        let col = Column::Number(NumberColumn::UInt64(ch.to_vec().into()));
        let m = Some(Box::new(Meta(sc.clone())) as Box<dyn BlockMetaInfo>);
        blocks.push(DataBlock::new_from_columns(vec![col]).add_meta(m)?);
    }
    Ok(blocks)
}

fn flush_matched_ids_and_close(tx: &Sender<DataBlock>, st: &BasicHashJoinState) {
    let local = collect_local_matched_ids(st);
    if let Ok(blocks) = build_matched_id_blocks(&local) {
        for blk in blocks {
            if tx.try_send(blk).is_err() {
                break;
            }
        }
    }
    tx.close();
}

async fn recv_global_matched_ids(
    local: Vec<u64>,
    rx: &Receiver<DataBlock>,
) -> Result<HashSet<u64>> {
    let mut global: HashSet<u64> = local.into_iter().collect();
    while let Ok(blk) = rx.recv().await {
        if !blk.is_empty() && blk.num_columns() > 0 {
            let c = blk.get_by_offset(0).to_column().into_number().ok();
            let ids = c.and_then(|c| c.into_u_int64().ok());
            let ids = ids.ok_or_else(|| ErrorCode::Internal("sync"))?;
            global.extend(ids.iter().copied());
        }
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
        let local = collect_local_matched_ids(st);
        let rx = self.0.broadcast_sink_receiver(self.1);
        if !self.3.swap(true, Ordering::AcqRel) {
            let tx = self.0.broadcast_source_sender(self.1);
            for blk in build_matched_id_blocks(&local)? {
                tx.send(blk)
                    .await
                    .map_err(|_| ErrorCode::TokioError("sync"))?;
            }
            tx.close();
        }
        let global = recv_global_matched_ids(local, &rx).await?;
        apply_global(self.2, rank, n, &global, st);
        Ok(())
    }
}
fn apply_global(jt: JoinType, rank: usize, n: usize, g: &HashSet<u64>, st: &BasicHashJoinState) {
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
            let (owned, hit) = (owner == rank, g.contains(&id));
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
            let (mut out, semi) = (Vec::new(), jt == RightSemi);
            for (r, ch) in nodes.iter().enumerate() {
                let st = BasicHashJoinState::create();
                for &(ids, fs) in *ch {
                    st.broadcast_row_ids.as_mut().push(ids.to_vec().into());
                    st.scan_map.as_mut().push(fs.to_vec());
                }
                apply_global(jt, r, nodes.len(), &g, &st);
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

            let node1_local = collect_local_matched_ids(&node1_st);
            let global = recv_global_matched_ids(node1_local, &rx).await?;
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
}
