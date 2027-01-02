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

//! Adaptive Two-Phase Runtime-Filter IO for Fuse Parquet scans.
//!
//! Splits selective runtime-filter scans into three stages so CPU decoding and hash probing
//! never block `GlobalIORuntime`:
//! 1. **Phase 1 IO** (`Event::Async`): read only runtime-filter key columns from storage.
//! 2. **Phase 1 Eval** (`Event::Sync`): decode key columns in `PHASE1_BATCH_ROWS` batches on
//!    `QueryWorkerPool`, probe runtime filters with short-circuiting on the first matching batch,
//!    and record Bloom filter statistics (`RuntimeFilterStats::record_bloom`).
//! 3. **Phase 2 IO** (`Event::Async`): on matching blocks only, read remaining columns and
//!    virtual sidecars, then merge with Phase 1 chunks.
//!
//! Automatically disables itself after warmup if fewer than 25% of evaluated blocks skip.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::MutableBitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::IndexType;
use opendal::Buffer;
use parking_lot::Mutex;

use super::read_block_context::ReadBlockContext;
use super::read_state::BloomRuntimeFilterRef;
use super::read_state::RuntimeFilterPredicateRef;
use super::read_state::project_rf;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::DataItem;
use crate::io::FieldLevelsCache;
use crate::pruning::ExprBloomFilter;

const WINDOW_BLOCKS: usize = 64;
const INITIAL_COOLDOWN_BLOCKS: usize = 512;
const MAX_COOLDOWN_BLOCKS: usize = 4096;
/// Batch size for Phase 1 filter-only Parquet decoding (matches `read_state::BATCH_ROWS`).
const PHASE1_BATCH_ROWS: usize = 8192;

enum GateState {
    Active {
        evaluated: usize,
        skipped: usize,
        next_cooldown: usize,
    },
    Cooldown {
        remaining: usize,
        next_cooldown: usize,
    },
}

pub struct TwoPhaseRfGate {
    state: Mutex<GateState>,
}

impl Default for TwoPhaseRfGate {
    fn default() -> Self {
        Self {
            state: Mutex::new(GateState::Active {
                evaluated: 0,
                skipped: 0,
                next_cooldown: INITIAL_COOLDOWN_BLOCKS,
            }),
        }
    }
}

impl TwoPhaseRfGate {
    /// Returns whether the next eligible block should use two-phase IO.
    ///
    /// When a dense region yields fewer than 25% skipped blocks across a `WINDOW_BLOCKS` window,
    /// enters exponential cooldown (`512 -> 1024 -> 2048 -> 4096` blocks) and then re-probes a
    /// fresh window so clustered tables that start on a hot/dense partition still recover
    /// two-phase savings on subsequent sparse partitions.
    pub fn should_probe(&self) -> bool {
        let mut st = self.state.lock();
        match &mut *st {
            GateState::Active { .. } => true,
            GateState::Cooldown {
                remaining,
                next_cooldown,
            } => {
                if *remaining > 0 {
                    *remaining -= 1;
                    false
                } else {
                    let cd = *next_cooldown;
                    *st = GateState::Active {
                        evaluated: 0,
                        skipped: 0,
                        next_cooldown: cd,
                    };
                    true
                }
            }
        }
    }

    fn record(&self, skipped: bool) {
        let mut st = self.state.lock();
        if let GateState::Active {
            evaluated,
            skipped: s,
            next_cooldown,
        } = &mut *st
        {
            *evaluated += 1;
            if skipped {
                *s += 1;
            }
            if *evaluated >= WINDOW_BLOCKS {
                if s.saturating_mul(4) >= *evaluated {
                    *evaluated = 0;
                    *s = 0;
                    *next_cooldown = INITIAL_COOLDOWN_BLOCKS;
                } else {
                    let remaining = *next_cooldown;
                    let doubled = remaining.saturating_mul(2).min(MAX_COOLDOWN_BLOCKS);
                    *st = GateState::Cooldown {
                        remaining,
                        next_cooldown: doubled,
                    };
                }
            }
        }
    }
}

pub(super) struct TwoPhaseRfPlan {
    rf_reader: Arc<BlockReader>,
    rf_field_levels: FieldLevelsCache,
    rf_read_ctx: Arc<ReadBlockContext>,
    remain_read_ctx: Arc<ReadBlockContext>,
    rf_col_ids: HashSet<ColumnId>,
    remain_col_ids: HashSet<ColumnId>,
    has_virtual_reader: bool,
    filters: Vec<BloomRuntimeFilterRef>,
}

impl TwoPhaseRfPlan {
    pub(super) fn try_create(
        ctx: &Arc<dyn TableContext>,
        scan_id: IndexType,
        block_reader: &Arc<BlockReader>,
        read_block_context: &Arc<ReadBlockContext>,
    ) -> Result<Option<Self>> {
        if !ctx
            .get_settings()
            .get_enable_runtime_filter_two_phase_read()?
            || !matches!(
                read_block_context.storage_format(),
                FuseStorageFormat::Parquet
            )
        {
            return Ok(None);
        }
        let all_rf = ctx.get_runtime_filters(scan_id);
        if all_rf.is_empty() {
            return Ok(None);
        }
        let projected_schema = block_reader.data_schema();
        let ok = |n: &String| projected_schema.index_of(n).is_ok();
        let exact_ok = |e: &RuntimeFilterEntry| {
            e.exact.as_ref().is_some_and(|x| {
                !x.probe_exprs.is_empty()
                    && x.probe_exprs
                        .iter()
                        .all(|p| p.column_refs().keys().all(&ok))
            })
        };
        let covered: HashSet<_> = all_rf
            .iter()
            .filter(|e| exact_ok(e))
            .filter_map(|e| e.exact.as_ref())
            .flat_map(|x| x.covered_filter_ids.iter().copied())
            .collect();

        let (mut rf_entries, mut rf_cols) = (Vec::new(), Vec::new());
        for e in all_rf {
            if e.stats.bloom_disabled() {
                continue;
            }
            let use_exact = exact_ok(&e);
            let ps = if use_exact {
                e.exact.as_ref().unwrap().probe_exprs.as_slice()
            } else if !covered.contains(&e.id)
                && e.bloom.is_some()
                && e.probe_expr.column_refs().keys().all(&ok)
            {
                std::slice::from_ref(&e.probe_expr)
            } else {
                continue;
            };
            for n in ps.iter().flat_map(|p| p.column_refs().into_keys()) {
                if !rf_cols.contains(&n) {
                    rf_cols.push(n);
                }
            }
            rf_entries.push((e, use_exact));
        }
        if rf_cols.is_empty() {
            return Ok(None);
        }

        let rf_refs: Vec<&String> = rf_cols.iter().collect();
        let rf_proj = Projection::from_column_names(&block_reader.original_schema, &rf_refs)?;
        let remain_proj = block_reader.projection.difference(&rf_proj);
        if remain_proj.is_empty() && !read_block_context.has_virtual_reader() {
            return Ok(None);
        }

        let mut rf_reader = block_reader.change_projection(rf_proj)?;
        if !rf_reader.length_only_columns().is_empty() {
            let mut len_only = rf_reader.length_only_columns().clone();
            for id in rf_reader.schema().to_leaf_column_id_set() {
                len_only.remove(&id);
            }
            rf_reader = rf_reader.with_length_only_columns(len_only);
        }
        let rf_schema = rf_reader.data_schema();
        let filters: Vec<_> = rf_entries
            .iter()
            .filter_map(|(e, ex)| project_rf(e, *ex, &rf_schema))
            .collect();
        if filters.is_empty() {
            return Ok(None);
        }
        let remain_reader = block_reader.change_projection(remain_proj)?;
        let rf_col_ids = rf_reader.schema().to_leaf_column_id_set();
        let remain_col_ids = remain_reader.schema().to_leaf_column_id_set();
        let rf_read_ctx = ReadBlockContext::create(
            ctx.clone(),
            FuseStorageFormat::Parquet,
            rf_reader.read_context(),
            Arc::new(None),
        )?;
        let remain_read_ctx = ReadBlockContext::create(
            ctx.clone(),
            FuseStorageFormat::Parquet,
            remain_reader.read_context(),
            read_block_context.virtual_reader(),
        )?;
        let rf_field_levels = rf_reader.field_levels_cache();
        Ok(Some(Self {
            rf_reader,
            rf_field_levels,
            rf_read_ctx,
            remain_read_ctx,
            rf_col_ids,
            remain_col_ids,
            has_virtual_reader: read_block_context.has_virtual_reader(),
            filters,
        }))
    }

    fn phase2_skipped_bytes(&self, part_info: &FuseBlockPartInfo) -> u64 {
        let vmeta = part_info
            .block_meta_index
            .as_ref()
            .and_then(|idx| idx.virtual_block_meta.as_ref());
        let base_bytes: u64 = self
            .remain_col_ids
            .iter()
            .filter(|id| vmeta.is_none_or(|vm| !vm.ignored_source_column_ids.contains(*id)))
            .filter_map(|id| part_info.columns_meta.get(id))
            .map(|m| m.offset_length().1)
            .sum();
        let virt_bytes: u64 = if self.has_virtual_reader {
            vmeta
                .filter(|vm| !vm.fields.is_empty())
                .map_or(0, |vm| vm.read_slots.iter().map(|s| s.len).sum())
        } else {
            0
        };
        base_bytes.saturating_add(virt_bytes)
    }

    pub(super) fn is_eligible(&self, part_info: &FuseBlockPartInfo) -> bool {
        if self.filters.iter().all(|f| f.stats.bloom_disabled())
            || !part_info.column_groups.is_empty()
            || part_info.nums_rows == 0
            || !self
                .rf_col_ids
                .iter()
                .all(|id| part_info.columns_meta.contains_key(id))
        {
            return false;
        }
        let vmeta = part_info
            .block_meta_index
            .as_ref()
            .and_then(|idx| idx.virtual_block_meta.as_ref());
        let rf_ok = vmeta.is_none_or(|vm| {
            self.rf_col_ids
                .iter()
                .all(|id| !vm.ignored_source_column_ids.contains(id))
        });
        let has_virt = self.has_virtual_reader && vmeta.is_some_and(|vm| !vm.fields.is_empty());
        let rf_bytes: u64 = self
            .rf_col_ids
            .iter()
            .filter_map(|id| part_info.columns_meta.get(id))
            .map(|m| m.offset_length().1)
            .sum();
        rf_ok && (has_virt || self.phase2_skipped_bytes(part_info) > rf_bytes)
    }

    pub(super) fn rf_read_ctx(&self) -> &Arc<ReadBlockContext> {
        &self.rf_read_ctx
    }

    pub(super) fn remain_read_ctx(&self) -> &Arc<ReadBlockContext> {
        &self.remain_read_ctx
    }

    /// Sync CPU (`QueryWorkerPool`): decode Phase 1 key columns in `PHASE1_BATCH_ROWS` batches,
    /// evaluate runtime filters with short-circuiting on the first matching batch, and record
    /// Bloom filter stats. Returns `true` if Phase 2 IO is needed, `false` to skip the block.
    pub(super) fn eval_phase1(
        &mut self,
        part_info: &FuseBlockPartInfo,
        rf_data: &BlockReadResult,
        func_ctx: &FunctionContext,
        gate: &TwoPhaseRfGate,
    ) -> Result<bool> {
        if self.filters.iter().all(|f| f.stats.bloom_disabled()) {
            return Ok(true);
        }

        let mut stats_acc = vec![(0u64, 0u64, 0u64); self.filters.len()];
        let mut total_eval_ns: usize = 0;

        let chunks = rf_data.columns_chunks()?;
        let matched = if part_info.nums_rows > PHASE1_BATCH_ROWS
            && self.rf_reader.can_parquet_batches()
            && !chunks.is_empty()
            && !chunks.values().any(DataItem::is_column_array)
        {
            let raw_chunks: HashMap<ColumnId, Buffer> = chunks
                .into_iter()
                .filter_map(|(id, item)| Some((id, item.into_raw_data().ok()?)))
                .collect();
            let mut batches = self.rf_reader.parquet_batches(
                part_info,
                raw_chunks,
                None,
                PHASE1_BATCH_ROWS,
                &mut self.rf_field_levels,
            )?;
            let mut any_match = false;
            while let Some(batch) = batches.next_block() {
                let batch = batch?;
                let eval_start = Instant::now();
                let batch_matched = eval_batch(&self.filters, func_ctx, &batch, &mut stats_acc)?;
                total_eval_ns =
                    total_eval_ns.saturating_add(eval_start.elapsed().as_nanos() as usize);
                if batch_matched {
                    any_match = true;
                    break;
                }
            }
            any_match
        } else {
            let rf_block = self.rf_reader.deserialize_files_with_field_levels(
                part_info.nums_rows,
                &part_info.data_files(),
                chunks,
                &FuseStorageFormat::Parquet,
                Some(&mut self.rf_field_levels),
            )?;
            let eval_start = Instant::now();
            let block_matched = eval_batch(&self.filters, func_ctx, &rf_block, &mut stats_acc)?;
            total_eval_ns = total_eval_ns.saturating_add(eval_start.elapsed().as_nanos() as usize);
            block_matched
        };

        record_phase1_bloom_stats(&self.filters, &stats_acc, matched, total_eval_ns);
        if !matched {
            Profile::record_usize_profile(
                ProfileStatisticsName::RuntimeFilterTwoPhaseSkippedBlocks,
                1,
            );
            let skipped_bytes = self.phase2_skipped_bytes(part_info);
            if skipped_bytes > 0 {
                Profile::record_usize_profile(
                    ProfileStatisticsName::RuntimeFilterTwoPhaseSkippedBytes,
                    skipped_bytes as usize,
                );
            }
        }
        gate.record(!matched);
        Ok(matched)
    }
}

fn record_phase1_bloom_stats(
    filters: &[BloomRuntimeFilterRef],
    stats_acc: &[(u64, u64, u64)],
    matched: bool,
    total_eval_ns: usize,
) {
    for (rf, &(time_ns, rows_filtered, rows_checked)) in filters.iter().zip(stats_acc) {
        if matched {
            // Matching blocks proceed to Phase 2 -> ReadState, which records row counts.
            // Record elapsed time only here so checked/filtered rows are never double-counted.
            if time_ns > 0 {
                rf.stats.record_bloom(time_ns, 0, 0, rf.sample_rows);
            }
        } else if rows_checked > 0 {
            // Skipped blocks never reach ReadState, so record both time and filtered row counts.
            rf.stats
                .record_bloom(time_ns, rows_filtered, rows_checked, rf.sample_rows);
        }
    }
    if total_eval_ns > 0 {
        Profile::record_usize_profile(ProfileStatisticsName::RuntimeFilterBloomTime, total_eval_ns);
    }
}

fn eval_batch(
    rfs: &[BloomRuntimeFilterRef],
    func_ctx: &FunctionContext,
    block: &DataBlock,
    stats_acc: &mut [(u64, u64, u64)],
) -> Result<bool> {
    let num_rows = block.num_rows();
    if num_rows == 0 {
        return Ok(false);
    }
    let ev = Evaluator::new(block, func_ctx, &BUILTIN_FUNCTIONS);
    let eval_c = |e: &Expr<FieldIndex>, enc| -> Result<_> {
        let v = ev
            .partial_run(e, None, &mut EvaluateOptions::default(), enc)
            .map_err(|err| Evaluator::map_err(err, e))?;
        Ok(v.convert_to_full_column(e.data_type(), num_rows))
    };
    let mut combined: Option<MutableBitmap> = None;
    for (idx, rf) in rfs.iter().enumerate() {
        if rf.stats.bloom_disabled() {
            continue;
        }
        let filter_start = Instant::now();
        let bm = match &rf.kind {
            RuntimeFilterPredicateRef::Bloom { probe_expr, filter } => {
                ExprBloomFilter::new(filter).apply(eval_c(probe_expr, true)?)?
            }
            RuntimeFilterPredicateRef::Exact {
                probe_exprs,
                filter,
            } => {
                let cols = probe_exprs
                    .iter()
                    .map(|e| eval_c(e, true))
                    .collect::<Result<Vec<_>>>()?;
                filter
                    .filter_columns(&cols, num_rows)?
                    .into_mut()
                    .right_or_else(|b| b.iter().collect())
            }
        };
        let acc = &mut stats_acc[idx];
        acc.0 = acc
            .0
            .saturating_add(filter_start.elapsed().as_nanos() as u64);
        acc.1 = acc.1.saturating_add(bm.null_count() as u64);
        acc.2 = acc.2.saturating_add(bm.len() as u64);

        let next = match combined {
            Some(acc_bm) => {
                let rhs: Bitmap = bm.into();
                acc_bm & &rhs
            }
            None => bm,
        };
        if next.null_count() == next.len() {
            return Ok(false);
        }
        combined = Some(next);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
    use databend_common_catalog::sbbf::Sbbf;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataBlock;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::hash_util::hash_by_method_for_bloom;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::ForColumn;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::number::NumberColumn;
    use databend_common_expression::types::number::NumberScalar;

    use super::*;

    fn make_i64_column(vals: Vec<i64>) -> Column {
        Column::Number(NumberColumn::Int64(vals.into()))
    }

    fn make_bloom_rf(keys: Vec<i64>, sample_rows: u64) -> BloomRuntimeFilterRef {
        let mut bf = Sbbf::new_with_ndv_fpp(keys.len().max(16) as u64, 0.01).unwrap();
        let col = make_i64_column(keys);
        let method = DataBlock::choose_hash_method_with_types(&[col.data_type()]).unwrap();
        let len = col.len();
        let entries = &[col.into()];
        let mut hashes = Vec::with_capacity(len);
        hash_by_method_for_bloom(&method, entries.into(), len, &mut hashes).unwrap();
        for h in hashes {
            bf.insert_hash(h);
        }
        let col_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Number(NumberDataType::Int64),
            display_name: "k".to_string(),
        });
        BloomRuntimeFilterRef {
            kind: RuntimeFilterPredicateRef::Bloom {
                probe_expr: col_expr,
                filter: Arc::new(bf),
            },
            stats: Arc::new(RuntimeFilterStats::new()),
            sample_rows,
        }
    }

    fn make_i64_block(vals: Vec<i64>) -> DataBlock {
        DataBlock::new_from_columns(vec![make_i64_column(vals)])
    }

    #[test]
    fn test_phase1_bloom_stats_accounting() {
        let rf = make_bloom_rf(vec![1, 2, 3], 1000);
        let filters = vec![rf.clone()];
        let func_ctx = FunctionContext::default();

        // Skipped block (0 matches): records time AND filtered/checked rows so ReadState
        // does not falsely disable Bloom when most blocks are skipped in Phase 1.
        let miss_block = make_i64_block((1000..2000).collect());
        let mut acc = vec![(0, 0, 0)];
        let matched = eval_batch(&filters, &func_ctx, &miss_block, &mut acc).unwrap();
        assert!(!matched);
        record_phase1_bloom_stats(&filters, &acc, matched, acc[0].0 as usize);
        let snap = rf.stats.snapshot();
        assert_eq!(snap.bloom_rows_checked, 1000);
        assert_eq!(snap.bloom_rows_filtered, 1000);
        assert!(snap.bloom_time_ns > 0);
        assert!(!rf.stats.bloom_disabled());

        // Matching block: records elapsed time only, leaving row counts to ReadState.
        let hit_block = make_i64_block(vec![1, 2, 1000, 1001]);
        let mut acc2 = vec![(0, 0, 0)];
        let matched2 = eval_batch(&filters, &func_ctx, &hit_block, &mut acc2).unwrap();
        assert!(matched2);
        let prev_time = snap.bloom_time_ns;
        record_phase1_bloom_stats(&filters, &acc2, matched2, acc2[0].0 as usize);
        let snap2 = rf.stats.snapshot();
        assert_eq!(snap2.bloom_rows_checked, 1000);
        assert_eq!(snap2.bloom_rows_filtered, 1000);
        assert!(snap2.bloom_time_ns >= prev_time);
    }

    /// Keeps the rows equal to 101, and fails unless the key column is still encoded.
    struct EncodedOnly;

    impl ExactKeyFilter for EncodedOnly {
        fn filter_columns(&self, columns: &[Column], num_rows: usize) -> Result<Bitmap> {
            assert!(columns[0].is_encoded());
            let key = ScalarRef::Number(NumberScalar::Int64(101));
            Ok((0..num_rows)
                .map(|i| columns[0].index(i) == Some(key.clone()))
                .collect())
        }
    }

    #[test]
    fn test_phase1_exact_filter_reads_encoded_columns() {
        let mut rf = make_bloom_rf(vec![1], 1000);
        let RuntimeFilterPredicateRef::Bloom { probe_expr, .. } = rf.kind else {
            unreachable!()
        };
        rf.kind = RuntimeFilterPredicateRef::Exact {
            probe_exprs: vec![probe_expr],
            filter: Arc::new(EncodedOnly),
        };
        for (values, expected) in [(vec![100, 101, 102], true), (vec![200, 201], false)] {
            let column = ForColumn::try_encode(&make_i64_column(values)).unwrap();
            let column = Column::Encoded(Box::new(EncodedColumn::For(column)));
            let block = DataBlock::new_from_columns(vec![column]);
            let mut acc = vec![(0, 0, 0)];
            let matched =
                eval_batch(&[rf.clone()], &FunctionContext::default(), &block, &mut acc).unwrap();
            assert_eq!(matched, expected);
        }
    }

    #[test]
    fn test_two_phase_gate_cooldown_and_recovery() {
        let gate = TwoPhaseRfGate::default();
        // Initial dense window (0/64 skipped) enters 512-block cooldown.
        for _ in 0..WINDOW_BLOCKS {
            assert!(gate.should_probe());
            gate.record(false);
        }
        for _ in 0..INITIAL_COOLDOWN_BLOCKS {
            assert!(!gate.should_probe());
        }
        // Cooldown expires and re-probes a sparse window (50% skipped) -> recovers & resets cooldown.
        for i in 0..WINDOW_BLOCKS {
            assert!(gate.should_probe());
            gate.record(i % 2 == 0);
        }
        assert!(gate.should_probe());

        // Subsequent dense window backs off starting from INITIAL_COOLDOWN_BLOCKS again.
        for _ in 0..WINDOW_BLOCKS {
            assert!(gate.should_probe());
            gate.record(false);
        }
        for _ in 0..INITIAL_COOLDOWN_BLOCKS {
            assert!(!gate.should_probe());
        }
        // Second consecutive dense window doubles cooldown to 1024 blocks.
        for _ in 0..WINDOW_BLOCKS {
            assert!(gate.should_probe());
            gate.record(false);
        }
        for _ in 0..(INITIAL_COOLDOWN_BLOCKS * 2) {
            assert!(!gate.should_probe());
        }
        assert!(gate.should_probe());
    }
}
