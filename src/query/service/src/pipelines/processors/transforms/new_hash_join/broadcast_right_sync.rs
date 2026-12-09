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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::*;
use databend_common_expression::*;
use databend_common_sql::plans::JoinType;

use crate::physical_plans::compute_local_node_rank_and_count;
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
    pub async fn sync_scan_map(&self, st: &BasicHashJoinState) -> Result<()> {
        let (rank, n) = compute_local_node_rank_and_count(&self.0);
        let mut local = Vec::new();
        for (fs, ids) in st.scan_map.iter().zip(st.broadcast_row_ids.iter()) {
            let it = fs.iter().zip(ids.iter());
            local.extend(it.filter_map(|(&f, &i)| (f != 0).then_some(i)));
        }
        let tx = self.0.broadcast_source_sender(self.1);
        let rx = self.0.broadcast_sink_receiver(self.1);
        if !self.3.swap(true, Ordering::AcqRel) {
            let t = DataType::Number(NumberDataType::UInt64);
            let sc = DataSchemaRef::new(DataSchema::new(vec![DataField::new("matched_row_id", t)]));
            for ch in local.chunks(65_536) {
                let col = Column::Number(NumberColumn::UInt64(ch.to_vec().into()));
                let m = Some(Box::new(Meta(sc.clone())) as Box<dyn BlockMetaInfo>);
                let blk = DataBlock::new_from_columns(vec![col]).add_meta(m)?;
                tx.send(blk)
                    .await
                    .map_err(|_| ErrorCode::TokioError("sync"))?;
            }
            tx.close();
        }
        let mut global: HashSet<u64> = local.into_iter().collect();
        while let Ok(blk) = rx.recv().await {
            if !blk.is_empty() && blk.num_columns() > 0 {
                let c = blk.get_by_offset(0).to_column().into_number().ok();
                let ids = c.and_then(|c| c.into_u_int64().ok());
                let ids = ids.ok_or_else(|| ErrorCode::Internal("sync"))?;
                global.extend(ids.iter().copied());
            }
        }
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
}
