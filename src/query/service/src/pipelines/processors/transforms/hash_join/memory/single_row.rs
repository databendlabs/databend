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

use std::sync::Arc;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_sql::plans::JoinType;

use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;

pub(super) struct SingleRowProbeStream<'a> {
    inner: Box<dyn ProbeStream + 'a>,
    matched: MatchedFlags,
}

enum MatchedFlags {
    Probe(Vec<u8>),
    Build(Arc<BasicHashJoinState>),
}

impl<'a> SingleRowProbeStream<'a> {
    pub fn wrap(
        desc: &HashJoinDesc,
        state: &Arc<BasicHashJoinState>,
        probe_rows: usize,
        inner: Box<dyn ProbeStream + 'a>,
    ) -> Box<dyn ProbeStream + 'a> {
        let matched = match desc.single_to_inner.unwrap_or(desc.join_type) {
            JoinType::LeftSingle => MatchedFlags::Probe(vec![0; probe_rows]),
            JoinType::RightSingle => MatchedFlags::Build(state.clone()),
            _ => return inner,
        };
        Box::new(SingleRowProbeStream { inner, matched })
    }

    pub fn marks_build_rows(desc: &HashJoinDesc) -> bool {
        matches!(
            desc.single_to_inner.unwrap_or(desc.join_type),
            JoinType::RightSingle
        )
    }
}

impl ProbeStream for SingleRowProbeStream<'_> {
    fn advance(&mut self, res: &mut ProbedRows, max_rows: usize) -> Result<()> {
        self.inner.advance(res, max_rows)?;
        match &mut self.matched {
            MatchedFlags::Probe(matched) => {
                for row in &res.matched_probe {
                    if std::mem::replace(&mut matched[*row as usize], 1) != 0 {
                        return Err(more_than_one_row());
                    }
                }
            }
            MatchedFlags::Build(state) => {
                for row_ptr in &res.matched_build {
                    let flag = &mut state.scan_map.as_mut()[row_ptr.chunk_index as usize]
                        [row_ptr.row_index as usize];
                    // Safety: `from_ptr` requires no concurrent non-atomic access to this byte.
                    // While a RIGHT SINGLE join probes, every access to `scan_map` is this swap.
                    let flag = unsafe { AtomicU8::from_ptr(flag) };
                    if flag.swap(1, Ordering::Relaxed) != 0 {
                        return Err(more_than_one_row());
                    }
                }
            }
        }
        Ok(())
    }
}

fn more_than_one_row() -> ErrorCode {
    ErrorCode::Internal("Scalar subquery can't return more than one row")
}
