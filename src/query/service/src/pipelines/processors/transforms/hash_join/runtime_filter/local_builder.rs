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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::sbbf::Sbbf;
use databend_common_catalog::sbbf::SbbfAtomic;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Domain;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use parking_lot::RwLock;

use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::BloomFilterPayload;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::JoinRuntimeFilterPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::MAX_RUNTIME_BLOOM_FILTER_BYTES;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::RUNTIME_BLOOM_FILTER_FPP;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::RuntimeFilterPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SerializableDomain;
use crate::pipelines::processors::transforms::hash_join::util::hash_by_method_for_bloom;

/// Maximum per-worker raw hash buffer before spilling into a compact SBBF (131K hashes = 1 MiB).
const LOCAL_BLOOM_HASH_BUFFER_LIMIT: usize = 131_072;

/// Target SBBF size in bytes for a given `bloom_threshold`, capped at [`MAX_RUNTIME_BLOOM_FILTER_BYTES`].
pub(super) fn target_bloom_bytes(bloom_threshold: usize) -> Result<usize> {
    Sbbf::optimal_bytes_for_ndv_fpp_max_bytes(
        bloom_threshold.max(1) as u64,
        RUNTIME_BLOOM_FILTER_FPP,
        MAX_RUNTIME_BLOOM_FILTER_BYTES,
    )
    .map_err(ErrorCode::Internal)
}

/// Node-level shared Bloom filter collector shared by all local hash-join build workers.
///
/// Small joins keep per-worker raw hashes (zero shared allocation). Once any worker's local hash
/// buffer exceeds [`LOCAL_BLOOM_HASH_BUFFER_LIMIT`], workers lazily allocate a single lock-free
/// [`SbbfAtomic`] per runtime filter ID (bounded by [`MAX_RUNTIME_BLOOM_FILTER_BYTES`]) and
/// insert directly into it, capping node-wide build memory independently of worker count.
pub struct SharedBloomCollector {
    bloom_threshold: usize,
    target_bytes: usize,
    node_rows: AtomicUsize,
    overflowed: AtomicBool,
    filters: HashMap<usize, RwLock<Option<SbbfAtomic>>>,
}

impl SharedBloomCollector {
    pub fn new(descs: &[RuntimeFilterDesc], bloom_threshold: usize) -> Result<Arc<Self>> {
        let target_bytes = if bloom_threshold > 0 {
            target_bloom_bytes(bloom_threshold)?
        } else {
            0
        };
        let mut filters = HashMap::new();
        if bloom_threshold > 0 {
            for desc in descs {
                if desc.enable_bloom_runtime_filter {
                    filters.insert(desc.id, RwLock::new(None));
                }
            }
        }
        Ok(Arc::new(Self {
            bloom_threshold,
            target_bytes,
            node_rows: AtomicUsize::new(0),
            overflowed: AtomicBool::new(bloom_threshold == 0),
            filters,
        }))
    }

    pub fn is_overflowed(&self) -> bool {
        self.overflowed.load(Ordering::Acquire)
    }

    /// Record `rows` added on this node. Returns `false` once node-wide rows exceed `bloom_threshold`.
    pub fn record_rows(&self, rows: usize) -> bool {
        if self.is_overflowed() {
            return false;
        }
        let prev = self.node_rows.fetch_add(rows, Ordering::Relaxed);
        if prev.saturating_add(rows) > self.bloom_threshold {
            if !self.overflowed.swap(true, Ordering::AcqRel) {
                for slot in self.filters.values() {
                    *slot.write() = None;
                }
            }
            return false;
        }
        true
    }

    fn is_initialized(&self, rf_id: usize) -> bool {
        self.filters
            .get(&rf_id)
            .is_some_and(|slot| slot.read().is_some())
    }

    fn insert_hashes(&self, rf_id: usize, hashes: &[u64]) {
        if hashes.is_empty() || self.is_overflowed() {
            return;
        }
        let Some(slot) = self.filters.get(&rf_id) else {
            return;
        };
        {
            let guard = slot.read();
            if let Some(sbbf) = guard.as_ref() {
                sbbf.insert_hash_batch(hashes);
                return;
            }
        }
        {
            let mut guard = slot.write();
            if self.is_overflowed() {
                *guard = None;
                return;
            }
            let sbbf =
                guard.get_or_insert_with(|| SbbfAtomic::with_num_of_bytes(self.target_bytes));
            sbbf.insert_hash_batch(hashes);
        }
    }

    /// Extract all lazily allocated shared SBBFs (converted in-place to [`Sbbf`]).
    pub(super) fn take_sbbfs(&self) -> HashMap<usize, Sbbf> {
        let mut out = HashMap::new();
        if self.is_overflowed() {
            for slot in self.filters.values() {
                *slot.write() = None;
            }
            return out;
        }
        for (&id, slot) in &self.filters {
            if let Some(atomic) = slot.write().take() {
                out.insert(id, atomic.finish());
            }
        }
        out
    }
}

enum BloomBuilderState {
    Disabled,
    Hashes(Vec<u64>),
    Shared,
    LocalSbbf(Sbbf),
}

struct SingleFilterBuilder {
    id: usize,
    inlist_data_type: DataType,
    hash_method: HashMethodKind,

    min_max_domain: Option<Domain>,
    min_max_threshold: usize,

    inlist_builder: Option<ColumnBuilder>,
    inlist_threshold: usize,

    bloom_state: BloomBuilderState,
    hash_scratch: Vec<u64>,
    bloom_threshold: usize,
    shared_bloom: Option<Arc<SharedBloomCollector>>,
}

impl SingleFilterBuilder {
    fn new(
        desc: &RuntimeFilterDesc,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
        shared_bloom: Option<Arc<SharedBloomCollector>>,
    ) -> Result<Self> {
        let data_type = desc.build_key.data_type().clone();
        let bloom_data_type = data_type.remove_nullable();
        let hash_method = DataBlock::choose_hash_method_with_types(&[bloom_data_type.clone()])?;
        let effective_bloom_threshold = if desc.enable_bloom_runtime_filter {
            bloom_threshold
        } else {
            0
        };
        let bloom_state = if effective_bloom_threshold > 0 {
            BloomBuilderState::Hashes(Vec::new())
        } else {
            BloomBuilderState::Disabled
        };

        Ok(Self {
            id: desc.id,
            inlist_data_type: bloom_data_type,
            hash_method,
            min_max_domain: None,
            min_max_threshold: if desc.enable_min_max_runtime_filter {
                min_max_threshold
            } else {
                0
            },
            inlist_builder: None,
            inlist_threshold: if desc.enable_inlist_runtime_filter {
                inlist_threshold
            } else {
                0
            },
            bloom_state,
            hash_scratch: Vec::new(),
            bloom_threshold: effective_bloom_threshold,
            shared_bloom,
        })
    }

    fn add_column(&mut self, column: &Column, total_rows: usize) -> Result<()> {
        let new_total = total_rows + column.len();
        self.add_min_max(column, new_total);
        self.add_inlist(column, new_total);
        self.add_bloom(column, new_total)?;
        Ok(())
    }

    fn add_min_max(&mut self, column: &Column, new_total: usize) {
        if new_total > self.min_max_threshold {
            self.min_max_domain = None;
            return;
        }
        let col_domain = column.remove_nullable().domain();
        self.min_max_domain = Some(match self.min_max_domain.take() {
            Some(d) => d.merge(&col_domain),
            None => col_domain,
        });
    }

    fn add_inlist(&mut self, column: &Column, new_total: usize) {
        if new_total > self.inlist_threshold {
            self.inlist_builder = None;
            return;
        }
        let column = column.remove_nullable();
        let mut builder = match self.inlist_builder.take() {
            Some(b) => b,
            None => ColumnBuilder::with_capacity(&self.inlist_data_type, column.len()),
        };
        builder.append_column(&column);
        self.inlist_builder = Some(builder);
    }

    fn add_bloom(&mut self, column: &Column, new_total: usize) -> Result<()> {
        if matches!(self.bloom_state, BloomBuilderState::Disabled) {
            return Ok(());
        }
        if new_total > self.bloom_threshold
            || self
                .shared_bloom
                .as_ref()
                .is_some_and(|shared| shared.is_overflowed())
        {
            self.bloom_state = BloomBuilderState::Disabled;
            self.hash_scratch = Vec::new();
            return Ok(());
        }

        let entry = BlockEntry::from(column.remove_nullable());
        match &mut self.bloom_state {
            BloomBuilderState::Disabled => Ok(()),
            BloomBuilderState::Hashes(hashes) => {
                let should_spill = hashes.len() + column.len() > LOCAL_BLOOM_HASH_BUFFER_LIMIT
                    || self
                        .shared_bloom
                        .as_ref()
                        .is_some_and(|shared| shared.is_initialized(self.id));
                if !should_spill {
                    hashes.reserve(column.len());
                    hash_by_method_for_bloom(
                        &self.hash_method,
                        (&[entry]).into(),
                        column.len(),
                        hashes,
                    )?;
                    return Ok(());
                }

                self.hash_scratch.clear();
                self.hash_scratch.reserve(column.len());
                hash_by_method_for_bloom(
                    &self.hash_method,
                    (&[entry]).into(),
                    column.len(),
                    &mut self.hash_scratch,
                )?;

                if let Some(shared) = &self.shared_bloom {
                    shared.insert_hashes(self.id, hashes);
                    shared.insert_hashes(self.id, &self.hash_scratch);
                    self.bloom_state = BloomBuilderState::Shared;
                } else {
                    let num_bytes = target_bloom_bytes(self.bloom_threshold)?;
                    let mut sbbf = Sbbf::with_num_of_bytes(num_bytes);
                    sbbf.insert_hash_batch(hashes);
                    sbbf.insert_hash_batch(&self.hash_scratch);
                    self.bloom_state = BloomBuilderState::LocalSbbf(sbbf);
                }
                Ok(())
            }
            BloomBuilderState::Shared => {
                self.hash_scratch.clear();
                self.hash_scratch.reserve(column.len());
                hash_by_method_for_bloom(
                    &self.hash_method,
                    (&[entry]).into(),
                    column.len(),
                    &mut self.hash_scratch,
                )?;
                if let Some(shared) = &self.shared_bloom {
                    shared.insert_hashes(self.id, &self.hash_scratch);
                }
                Ok(())
            }
            BloomBuilderState::LocalSbbf(sbbf) => {
                self.hash_scratch.clear();
                self.hash_scratch.reserve(column.len());
                hash_by_method_for_bloom(
                    &self.hash_method,
                    (&[entry]).into(),
                    column.len(),
                    &mut self.hash_scratch,
                )?;
                sbbf.insert_hash_batch(&self.hash_scratch);
                Ok(())
            }
        }
    }

    fn finish(mut self, func_ctx: &FunctionContext) -> Result<RuntimeFilterPacket> {
        let min_max = self.min_max_domain.take().map(|domain| {
            let (min, max) = domain.to_minmax();
            SerializableDomain { min, max }
        });

        let inlist = if let Some(builder) = self.inlist_builder.take() {
            let column = builder.build();
            if column.len() == 0 {
                None
            } else {
                Some(dedup_column(column, func_ctx, &self.inlist_data_type)?)
            }
        } else {
            None
        };

        let bloom = match self.bloom_state {
            BloomBuilderState::Disabled => None,
            BloomBuilderState::Hashes(hashes) => {
                if hashes.is_empty() {
                    None
                } else {
                    Some(BloomFilterPayload::Hashes(hashes))
                }
            }
            BloomBuilderState::Shared => {
                if self
                    .shared_bloom
                    .as_ref()
                    .is_some_and(|shared| shared.is_overflowed())
                {
                    None
                } else {
                    Some(BloomFilterPayload::Hashes(Vec::new()))
                }
            }
            BloomBuilderState::LocalSbbf(sbbf) => Some(BloomFilterPayload::Sbbf(sbbf)),
        };

        Ok(RuntimeFilterPacket {
            id: self.id,
            min_max,
            inlist,
            bloom,
        })
    }
}

pub struct RuntimeFilterLocalBuilder {
    func_ctx: FunctionContext,
    builders: Vec<SingleFilterBuilder>,
    total_rows: usize,
    runtime_filters: Vec<RuntimeFilterDesc>,
    shared_bloom: Option<Arc<SharedBloomCollector>>,
}

impl RuntimeFilterLocalBuilder {
    pub fn try_create(
        func_ctx: &FunctionContext,
        descs: Vec<RuntimeFilterDesc>,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
    ) -> Result<Option<Self>> {
        Self::try_create_with_shared(
            func_ctx,
            descs,
            inlist_threshold,
            bloom_threshold,
            min_max_threshold,
            None,
        )
    }

    pub fn try_create_with_shared(
        func_ctx: &FunctionContext,
        descs: Vec<RuntimeFilterDesc>,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
        shared_bloom: Option<Arc<SharedBloomCollector>>,
    ) -> Result<Option<Self>> {
        if descs.is_empty() {
            return Ok(None);
        }

        let mut builders = Vec::with_capacity(descs.len());
        for desc in descs.iter() {
            builders.push(SingleFilterBuilder::new(
                desc,
                inlist_threshold,
                bloom_threshold,
                min_max_threshold,
                shared_bloom.clone(),
            )?);
        }

        Ok(Some(Self {
            func_ctx: func_ctx.clone(),
            builders,
            total_rows: 0,
            runtime_filters: descs,
            shared_bloom,
        }))
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        if let Some(shared) = &self.shared_bloom {
            shared.record_rows(block.num_rows());
        }

        let evaluator = Evaluator::new(block, &self.func_ctx, &BUILTIN_FUNCTIONS);

        for (builder, desc) in self.builders.iter_mut().zip(self.runtime_filters.iter()) {
            let column = evaluator
                .run(&desc.build_key)?
                .convert_to_full_column(desc.build_key.data_type(), block.num_rows());
            builder.add_column(&column, self.total_rows)?;
        }

        self.total_rows += block.num_rows();
        Ok(())
    }

    pub fn finish(self, spill_happened: bool) -> Result<JoinRuntimeFilterPacket> {
        let total_rows = self.total_rows;

        if spill_happened {
            return Ok(JoinRuntimeFilterPacket::disable_all(total_rows));
        }

        if total_rows == 0 {
            return Ok(JoinRuntimeFilterPacket::complete_without_filters(0));
        }

        let packets: Vec<_> = self
            .builders
            .into_iter()
            .map(|b| {
                let id = b.id;
                b.finish(&self.func_ctx).map(|p| (id, p))
            })
            .collect::<Result<_>>()?;

        Ok(JoinRuntimeFilterPacket::complete(
            packets.into_iter().collect(),
            total_rows,
        ))
    }
}

fn dedup_column(
    column: Column,
    func_ctx: &FunctionContext,
    data_type: &DataType,
) -> Result<Column> {
    let array_expr = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(column),
        data_type: DataType::Array(Box::new(data_type.clone())),
    });
    let expr = local_fn!("array_distinct").call(vec![array_expr])?;
    let evaluator = Evaluator::new_constant(func_ctx, &BUILTIN_FUNCTIONS);
    let value = evaluator.run(&expr)?;

    Ok(value.into_scalar().unwrap().into_array().unwrap())
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_inlist_runtime_filter_removes_nullable_build_key() -> Result<()> {
        let desc = RuntimeFilterDesc {
            build_key_index: None,
            id: 0,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Nullable(Box::new(DataType::String)),
                display_name: "build_key".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(2),
            probe_table_rows: None,
            enable_bloom_runtime_filter: false,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: false,
        };

        let mut builder = SingleFilterBuilder::new(&desc, 10, 0, 0, None)?;
        let column = StringType::from_opt_data(vec![Some("a"), Some("b")]);
        builder.add_column(&column, 0)?;

        let packet = builder.finish(&FunctionContext::default())?;
        let inlist = packet.inlist.unwrap();
        assert_eq!(inlist.data_type(), DataType::String);
        assert_eq!(inlist.len(), 2);
        Ok(())
    }
}
