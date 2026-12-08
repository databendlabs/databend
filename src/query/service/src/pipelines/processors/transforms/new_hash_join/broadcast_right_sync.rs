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
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_sql::plans::JoinType;

use crate::physical_plans::compute_local_node_rank_and_count;
use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::sessions::QueryContext;

const SYNC_CHUNK_ROWS: usize = 65_536;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
struct BroadcastRightMatchedMeta {
    schema: DataSchemaRef,
}

#[typetag::serde(name = "broadcast_right_matched_meta")]
impl BlockMetaInfo for BroadcastRightMatchedMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        BroadcastRightMatchedMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }

    fn override_block_schema(&self) -> Option<DataSchemaRef> {
        Some(self.schema.clone())
    }
}

/// Deterministic 64-bit mixing hash so unmatched/matched build rows are distributed evenly
/// across all `num_nodes` executors regardless of which node produced the source rows.
#[inline]
pub(crate) fn owner_node_for_row_id(row_id: u64, num_nodes: usize) -> usize {
    if num_nodes <= 1 {
        return 0;
    }
    let mut z = row_id.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    (z % num_nodes as u64) as usize
}

/// Coordinates cross-node matched build-row synchronization for distributed broadcast
/// `RIGHT OUTER`, `RIGHT ANTI`, and `RIGHT SEMI` joins using Databend's `broadcast_registry`.
pub struct BroadcastRightSyncDesc {
    ctx: Arc<QueryContext>,
    broadcast_id: u32,
    join_type: JoinType,
    closed: AtomicBool,
}

impl BroadcastRightSyncDesc {
    pub fn create(ctx: Arc<QueryContext>, broadcast_id: u32, join_type: JoinType) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            broadcast_id,
            join_type,
            closed: AtomicBool::new(false),
        })
    }

    /// Close the broadcast channel if this join terminates before reaching `sync_scan_map`
    /// (e.g., empty build side or downstream `LIMIT` short-circuit).
    pub fn close_broadcast(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.ctx.broadcast_source_sender(self.broadcast_id).close();
        }
    }

    /// All-to-all exchange of locally matched `__broadcast_row_id` values followed by
    /// owner-partitioned `scan_map` adjustment so each globally unmatched (Right/RightAnti)
    /// or globally matched (RightSemi) build row is emitted by exactly one executor node.
    pub async fn sync_scan_map(&self, basic_state: &BasicHashJoinState) -> Result<()> {
        let (node_rank, num_nodes) = compute_local_node_rank_and_count(&self.ctx);
        let local_matched = collect_local_matched_ids(basic_state);

        let sender = self.ctx.broadcast_source_sender(self.broadcast_id);
        let receiver = self.ctx.broadcast_sink_receiver(self.broadcast_id);

        if !self.closed.swap(true, Ordering::AcqRel) {
            let schema = DataSchemaRef::new(DataSchema::new(vec![DataField::new(
                "matched_row_id",
                DataType::Number(NumberDataType::UInt64),
            )]));
            for chunk in local_matched.chunks(SYNC_CHUNK_ROWS) {
                let col = Column::Number(NumberColumn::UInt64(chunk.to_vec().into()));
                let block = DataBlock::new_from_columns(vec![col]).add_meta(Some(Box::new(
                    BroadcastRightMatchedMeta {
                        schema: schema.clone(),
                    },
                )))?;
                sender.send(block).await.map_err(|_| {
                    ErrorCode::TokioError("send broadcast right join matched ids failed")
                })?;
            }
            sender.close();
        }

        let mut global_matched = HashSet::with_capacity(local_matched.len());
        global_matched.extend(local_matched);

        while let Ok(block) = receiver.recv().await {
            if block.is_empty() || block.num_columns() == 0 {
                continue;
            }
            let col = block.get_by_offset(0).to_column();
            let ids = col
                .into_number()
                .map_err(|_| ErrorCode::Internal("broadcast right sync expected number column"))?
                .into_u_int64()
                .map_err(|_| ErrorCode::Internal("broadcast right sync expected UInt64 column"))?;
            global_matched.extend(ids.iter().copied());
        }

        apply_global_matched_to_scan_map(
            self.join_type,
            node_rank,
            num_nodes,
            &global_matched,
            basic_state,
        );
        Ok(())
    }
}

pub(crate) fn collect_local_matched_ids(basic_state: &BasicHashJoinState) -> Vec<u64> {
    let mut matched = Vec::new();
    let scan_maps = &*basic_state.scan_map;
    let row_id_chunks = &*basic_state.broadcast_row_ids;
    for (scan_map, row_ids) in scan_maps.iter().zip(row_id_chunks.iter()) {
        debug_assert_eq!(scan_map.len(), row_ids.len());
        for (&flag, &row_id) in scan_map.iter().zip(row_ids.iter()) {
            if flag != 0 {
                matched.push(row_id);
            }
        }
    }
    matched
}

pub(crate) fn apply_global_matched_to_scan_map(
    join_type: JoinType,
    node_rank: usize,
    num_nodes: usize,
    global_matched: &HashSet<u64>,
    basic_state: &BasicHashJoinState,
) {
    let scan_maps = basic_state.scan_map.as_mut();
    let row_id_chunks = &*basic_state.broadcast_row_ids;
    for (scan_map, row_ids) in scan_maps.iter_mut().zip(row_id_chunks.iter()) {
        debug_assert_eq!(scan_map.len(), row_ids.len());
        match join_type {
            JoinType::Right | JoinType::RightAnti => {
                // Final stream emits rows where `scan_map[i] == 0`.
                // Keep `0` ONLY for rows that are globally unmatched AND owned by this node.
                for (flag, &row_id) in scan_map.iter_mut().zip(row_ids.iter()) {
                    if global_matched.contains(&row_id)
                        || owner_node_for_row_id(row_id, num_nodes) != node_rank
                    {
                        *flag = 1;
                    } else {
                        *flag = 0;
                    }
                }
            }
            JoinType::RightSemi => {
                // Final stream emits rows where `scan_map[i] != 0`.
                // Keep `1` ONLY for rows that are globally matched AND owned by this node.
                for (flag, &row_id) in scan_map.iter_mut().zip(row_ids.iter()) {
                    if global_matched.contains(&row_id)
                        && owner_node_for_row_id(row_id, num_nodes) == node_rank
                    {
                        *flag = 1;
                    } else {
                        *flag = 0;
                    }
                }
            }
            _ => unreachable!("BroadcastRightSyncDesc only supports Right/RightAnti/RightSemi"),
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;

    use super::*;

    fn make_state(chunks: Vec<(Vec<u64>, Vec<u8>)>) -> BasicHashJoinState {
        let state = BasicHashJoinState::create();
        for (ids, flags) in chunks {
            state.broadcast_row_ids.as_mut().push(Buffer::from(ids));
            state.scan_map.as_mut().push(flags);
        }
        state
    }

    fn emitted_ids(join_type: JoinType, state: &BasicHashJoinState) -> Vec<u64> {
        let mut out = Vec::new();
        for (flags, ids) in state.scan_map.iter().zip(state.broadcast_row_ids.iter()) {
            for (&f, &id) in flags.iter().zip(ids.iter()) {
                let emit = match join_type {
                    JoinType::Right | JoinType::RightAnti => f == 0,
                    JoinType::RightSemi => f != 0,
                    _ => unreachable!(),
                };
                if emit {
                    out.push(id);
                }
            }
        }
        out
    }

    fn run_nodes(join_type: JoinType, nodes: Vec<Vec<(Vec<u64>, Vec<u8>)>>) -> Vec<u64> {
        let states: Vec<_> = nodes.into_iter().map(make_state).collect();
        let mut global = HashSet::new();
        for st in &states {
            global.extend(collect_local_matched_ids(st));
        }
        let n = states.len();
        let mut out = Vec::new();
        for (rank, st) in states.iter().enumerate() {
            apply_global_matched_to_scan_map(join_type, rank, n, &global, st);
            out.extend(emitted_ids(join_type, st));
        }
        out.sort_unstable();
        out
    }

    #[test]
    fn test_broadcast_right_exact_once_across_nodes() {
        // 3 nodes with different chunk orders: globally unmatched = {101, 103, 105}.
        assert_eq!(
            run_nodes(JoinType::Right, vec![
                vec![
                    (vec![100, 101, 102], vec![1, 0, 1]),
                    (vec![103, 104, 105], vec![0, 0, 0])
                ],
                vec![
                    (vec![105, 104, 103], vec![0, 1, 0]),
                    (vec![102, 101, 100], vec![1, 0, 0])
                ],
                vec![(vec![100, 101, 102, 103, 104, 105], vec![0; 6])],
            ]),
            vec![101, 103, 105]
        );
        // RightAnti vs RightSemi across 2 nodes.
        let pair = || {
            vec![vec![(vec![1, 2, 3, 4], vec![1, 0, 0, 0])], vec![(
                vec![4, 3, 2, 1],
                vec![1, 0, 0, 0],
            )]]
        };
        assert_eq!(run_nodes(JoinType::RightAnti, pair()), vec![2, 3]);
        assert_eq!(run_nodes(JoinType::RightSemi, pair()), vec![1, 4]);
        // All matched -> empty; none matched -> every row emitted once.
        assert!(
            run_nodes(JoinType::Right, vec![
                vec![(vec![10, 20], vec![1, 0])],
                vec![(vec![20, 10], vec![1, 0])],
            ])
            .is_empty()
        );
        assert_eq!(
            run_nodes(JoinType::Right, vec![
                vec![(vec![10, 20, 30, 40], vec![0; 4])],
                vec![(vec![10, 20, 30, 40], vec![0; 4])],
            ]),
            vec![10, 20, 30, 40]
        );
    }
}
