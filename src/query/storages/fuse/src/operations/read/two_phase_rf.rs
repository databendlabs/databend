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
//! Reads only runtime-filter key columns first and skips remaining columns / virtual sidecar IO
//! on 0-match blocks; automatically disables itself after warmup if fewer than 25% of blocks skip.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::plan::PartInfoPtr;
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

use super::block_format::FuseParquetBlockFormat;
use super::parquet_data_source::ParquetDataSource;
use super::read_block_context::ReadBlockContext;
use super::read_state::BloomRuntimeFilterRef;
use super::read_state::RuntimeFilterPredicateRef;
use super::read_state::project_rf;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;
use crate::pruning::ExprBloomFilter;

const WARMUP_BLOCKS: usize = 64;

#[derive(Default)]
pub struct TwoPhaseRfGate {
    evaluated: AtomicUsize,
    skipped: AtomicUsize,
}

impl TwoPhaseRfGate {
    #[inline]
    pub fn is_enabled(&self) -> bool {
        let eval = self.evaluated.load(Ordering::Relaxed);
        eval < WARMUP_BLOCKS || self.skipped.load(Ordering::Relaxed).saturating_mul(4) >= eval
    }

    #[inline]
    fn record(&self, skipped: bool) {
        self.evaluated.fetch_add(1, Ordering::Relaxed);
        if skipped {
            self.skipped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(super) enum TwoPhaseRfOutcome {
    Skipped,
    Read(ParquetDataSource),
    Fallback,
}

pub(super) struct TwoPhaseRfPlan {
    rf_reader: Arc<BlockReader>,
    rf_field_levels: FieldLevelsCache,
    rf_read_ctx: Arc<ReadBlockContext>,
    remain_read_ctx: Arc<ReadBlockContext>,
    rf_col_ids: HashSet<ColumnId>,
    remain_col_ids: HashSet<ColumnId>,
    filters: Vec<BloomRuntimeFilterRef>,
}

impl TwoPhaseRfPlan {
    pub(super) fn try_create(
        ctx: &Arc<dyn TableContext>,
        scan_id: IndexType,
        block_reader: &Arc<BlockReader>,
        read_block_context: &Arc<ReadBlockContext>,
        gate: &TwoPhaseRfGate,
    ) -> Result<Option<Self>> {
        if !matches!(
            read_block_context.storage_format(),
            FuseStorageFormat::Parquet
        ) || !gate.is_enabled()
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
            FuseParquetBlockFormat::create(),
            Arc::new(None),
        )?;
        let remain_read_ctx = ReadBlockContext::create(
            ctx.clone(),
            FuseStorageFormat::Parquet,
            remain_reader.read_context(),
            FuseParquetBlockFormat::create(),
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
            filters,
        }))
    }

    pub(super) async fn try_read_part(
        &mut self,
        part: &PartInfoPtr,
        part_info: &FuseBlockPartInfo,
        has_virtual_reader: bool,
        func_ctx: &FunctionContext,
        gate: &TwoPhaseRfGate,
    ) -> Result<TwoPhaseRfOutcome> {
        if !part_info.column_groups.is_empty()
            || part_info.nums_rows == 0
            || !self
                .rf_col_ids
                .iter()
                .all(|id| part_info.columns_meta.contains_key(id))
        {
            return Ok(TwoPhaseRfOutcome::Fallback);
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
        let has_virt = has_virtual_reader && vmeta.is_some_and(|vm| !vm.fields.is_empty());
        let sum_bytes = |ids: &HashSet<ColumnId>, skip_ignored: bool| -> u64 {
            ids.iter()
                .filter(|id| {
                    !skip_ignored
                        || vmeta.is_none_or(|vm| !vm.ignored_source_column_ids.contains(*id))
                })
                .filter_map(|id| part_info.columns_meta.get(id))
                .map(|m| m.offset_length().1)
                .sum()
        };
        if !rf_ok
            || (!has_virt
                && sum_bytes(&self.remain_col_ids, true) <= sum_bytes(&self.rf_col_ids, false))
        {
            return Ok(TwoPhaseRfOutcome::Fallback);
        }

        let rf_data = self.rf_read_ctx.read_base_only(part_info).await?;
        let rf_block = self.rf_reader.deserialize_files_with_field_levels(
            part_info.nums_rows,
            &part_info.data_files(),
            rf_data.columns_chunks()?,
            &FuseStorageFormat::Parquet,
            Some(&mut self.rf_field_levels),
        )?;
        if !eval_any_match(&self.filters, func_ctx, &rf_block, part_info.nums_rows)? {
            gate.record(true);
            return Ok(TwoPhaseRfOutcome::Skipped);
        }
        gate.record(false);
        let mut phase2 = self.remain_read_ctx.read_data(part.clone()).await?;
        phase2.data = BlockReadResult::merge(vec![rf_data, phase2.data]);
        Ok(TwoPhaseRfOutcome::Read(phase2))
    }
}

fn eval_any_match(
    rfs: &[BloomRuntimeFilterRef],
    func_ctx: &FunctionContext,
    block: &DataBlock,
    num_rows: usize,
) -> Result<bool> {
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
    for rf in rfs {
        if rf.stats.bloom_disabled() {
            continue;
        }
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
                    .map(|e| eval_c(e, false))
                    .collect::<Result<Vec<_>>>()?;
                filter
                    .filter_columns(&cols, num_rows)?
                    .into_mut()
                    .right_or_else(|b| b.iter().collect())
            }
        };
        let next = match combined {
            Some(acc) => {
                let rhs: Bitmap = bm.into();
                acc & &rhs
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
