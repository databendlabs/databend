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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::HashMethod;
use databend_common_expression::HashMethodSingleBinary;
use databend_common_expression::ProjectedBlock;

use crate::pipelines::processors::transforms::hash_join::hashtable::ProbeData;
use crate::pipelines::processors::transforms::hash_join::hashtable::SingleBinaryHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::AllUnmatchedProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::EmptyProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::serialize_keys::BinaryKeyProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::serialize_keys::EarlyFilteringProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::serialize_keys::insert_binary_keys;
use crate::pipelines::processors::transforms::hash_join::hashtable::serialize_keys::insert_or_stage_binary_keys;
use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashtableLike;
use crate::pipelines::processors::transforms::hash_join_table::StagedChunk;
use crate::pipelines::processors::transforms::hash_join_table::should_prefetch;

impl<const UNIQUE: bool> SingleBinaryHashJoinHashTable<UNIQUE> {
    pub fn new(
        hash_table: BinaryHashJoinHashMap<UNIQUE>,
        hash_method: HashMethodSingleBinary,
    ) -> SingleBinaryHashJoinHashTable<UNIQUE> {
        SingleBinaryHashJoinHashTable {
            hash_table,
            hash_method,
        }
    }

    pub fn insert(&self, keys: DataBlock, chunk: usize, arena: &mut Vec<u8>) -> Result<()> {
        insert_binary_keys(&self.hash_table, &self.hash_method, keys, chunk, arena)
    }

    pub(crate) fn insert_or_stage(
        &self,
        keys: DataBlock,
        chunk: usize,
        arena: &mut Vec<u8>,
        hashes_buf: &mut Vec<u64>,
    ) -> Result<Option<StagedChunk>> {
        insert_or_stage_binary_keys(
            &self.hash_table,
            &self.hash_method,
            keys,
            chunk,
            arena,
            hashes_buf,
        )
    }

    pub(crate) fn publish_staged_chunk(&self, chunk: Option<StagedChunk>) {
        self.hash_table.publish_staged_chunk(chunk);
    }

    pub(crate) fn abort_partitioned_build(&self) {
        self.hash_table.abort_partitioned_build();
    }

    pub(crate) fn build_next_partition(&self) -> bool {
        self.hash_table.build_next_partition()
    }

    pub fn probe_matched<'a>(&'a self, data: ProbeData<'a>) -> Result<Box<dyn ProbeStream + 'a>> {
        let num_rows = data.num_rows();
        let hash_method = &self.hash_method;

        let keys = ProjectedBlock::from(data.columns());
        let keys_state = hash_method.build_keys_state(keys, num_rows)?;

        let probed_rows = data.non_null_rows();
        let (_, valids, ctx) = data.into_raw();

        ctx.hashes.clear();
        hash_method.build_keys_hashes(&keys_state, &mut ctx.hashes);
        let keys = hash_method.build_keys_accessor(keys_state)?;

        let enable_early_filtering = match ctx.probed_rows {
            0 => false,
            probed_rows => (ctx.matched_rows as f64) / (probed_rows as f64) < 0.8,
        };

        let matched_rows = match enable_early_filtering {
            true => self.hash_table.early_filtering_matched_probe(
                &mut ctx.hashes,
                valids,
                &mut ctx.selection,
            ),
            false => self.hash_table.probe(&mut ctx.hashes, valids),
        };

        ctx.probed_rows += probed_rows;
        ctx.matched_rows += matched_rows;

        let prefetch = should_prefetch(self.hash_table.pointers.len());
        match matched_rows {
            0 => Ok(Box::new(EmptyProbeStream)),
            _ => match enable_early_filtering {
                true => Ok(EarlyFilteringProbeStream::<true, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                    &ctx.selection,
                    &[],
                )),
                false => Ok(BinaryKeyProbeStream::<true, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                )),
            },
        }
    }

    pub fn probe<'a>(&'a self, data: ProbeData<'a>) -> Result<Box<dyn ProbeStream + 'a>> {
        let num_rows = data.num_rows();
        let hash_method = &self.hash_method;

        let keys = ProjectedBlock::from(data.columns());
        let keys_state = hash_method.build_keys_state(keys, num_rows)?;

        let probed_rows = data.non_null_rows();
        let (_, valids, ctx) = data.into_raw();

        ctx.hashes.clear();
        hash_method.build_keys_hashes(&keys_state, &mut ctx.hashes);
        let keys = hash_method.build_keys_accessor(keys_state)?;

        let enable_early_filtering = match ctx.probed_rows {
            0 => false,
            probed_rows => (ctx.matched_rows as f64) / (probed_rows as f64) < 0.8,
        };

        let matched_rows = match enable_early_filtering {
            true => {
                let (matched_rows, _) = self.hash_table.early_filtering_probe(
                    &mut ctx.hashes,
                    valids,
                    &mut ctx.selection,
                    &mut ctx.unmatched_selection,
                );
                matched_rows
            }
            false => self.hash_table.probe(&mut ctx.hashes, valids),
        };

        ctx.probed_rows += probed_rows;
        ctx.matched_rows += matched_rows;

        let prefetch = should_prefetch(self.hash_table.pointers.len());
        match matched_rows {
            0 => Ok(AllUnmatchedProbeStream::create(ctx.hashes.len())),
            _ => match enable_early_filtering {
                true => Ok(EarlyFilteringProbeStream::<false, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                    &ctx.selection,
                    &ctx.unmatched_selection,
                )),
                false => Ok(BinaryKeyProbeStream::<false, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                )),
            },
        }
    }
}
