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
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::types::Bitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;

use super::block_format::FuseParquetBlockFormat;
use super::read_block_context::ReadBlockContext;
use super::read_state::BloomRuntimeFilterRef;
use super::read_state::RuntimeFilterPredicateRef;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;
use crate::pruning::ExprBloomFilter;

/// Sliding window size of recent Phase 1 blocks used for adaptive fallback.
const ADAPTIVE_WINDOW_SIZE: usize = 16;
/// Minimum Phase 1 blocks observed before triggering adaptive single-pass fallback.
const ADAPTIVE_MIN_SAMPLES: usize = 8;
/// If strictly more than this percentage of recent blocks require Phase 2 I/O, fall back
/// temporarily to single-pass reads so non-selective joins pay zero extra S3 RTT.
const ADAPTIVE_MAX_PASS_RATE_PERCENT: usize = 50;
/// When a 0%-FPP ExactKeyFilter is active and Phase 2 payload columns are at least as large as
/// Phase 1 key columns (`remain_compressed_bytes >= rf_compressed_bytes`), allow up to 80% block
/// survival before falling back to single-pass since skipping even 20-45% of heavy payload
/// columns saves substantial S3 GETs and bytes.
const ADAPTIVE_EXACT_HEAVY_REMAIN_MAX_PASS_RATE_PERCENT: usize = 80;
/// Initial number of blocks to stay in single-pass mode before re-probing selectivity.
const ADAPTIVE_INITIAL_COOLDOWN: usize = 64;
/// Upper bound on cooldown backoff when consecutive probes remain non-selective.
const ADAPTIVE_MAX_COOLDOWN: usize = 256;

/// Result of Phase 1 runtime-filter evaluation carried from [`ReadDataTransform`] to
/// [`DeserializeDataTransform`].
pub enum PrefilteredRf {
    /// Phase 1 decoded `rf_cols`, evaluated all active RFs, and filtered `rf_block` to the
    /// surviving rows of `selection`. `ParquetDataSource.data` holds only `remain_cols`.
    Decoded {
        selection: Bitmap,
        rf_block: DataBlock,
        rf_schema: DataSchema,
        rf_scan_bytes: usize,
        remain_reader: Arc<BlockReader>,
    },
    /// Phase 1 evaluated all active RFs and confirmed surviving rows exist; `ParquetDataSource.data`
    /// holds merged chunks for all projected columns so `ReadState` can run static prewhere /
    /// condition cache without re-evaluating Bloom runtime filters.
    SelectionOnly(Bitmap),
}

/// Adaptive controller deciding whether to use two-phase late-column reads or fall back to
/// single-pass reads when block pass rate exceeds 50%.
#[derive(Debug, Clone)]
pub struct LateRfAdaptiveController {
    recent_passed: VecDeque<bool>,
    recent_passed_count: usize,
    cooldown_remaining: usize,
    current_cooldown: usize,
}

impl Default for LateRfAdaptiveController {
    fn default() -> Self {
        Self::new()
    }
}

impl LateRfAdaptiveController {
    pub fn new() -> Self {
        Self {
            recent_passed: VecDeque::with_capacity(ADAPTIVE_WINDOW_SIZE),
            recent_passed_count: 0,
            cooldown_remaining: 0,
            current_cooldown: ADAPTIVE_INITIAL_COOLDOWN,
        }
    }

    /// Returns `true` if the next block should use two-phase late-column I/O, or `false` if it
    /// should use single-pass I/O during cooldown.
    pub fn should_use_two_phase(&mut self) -> bool {
        if self.cooldown_remaining > 0 {
            self.cooldown_remaining -= 1;
            return false;
        }
        true
    }

    /// Record whether Phase 1 found surviving rows (`survived_rows > 0` means Phase 2 I/O was
    /// required; `0` means Phase 2 I/O was completely skipped), using the default 50% threshold.
    #[cfg(test)]
    pub fn record_phase1_result(&mut self, survived_rows: usize) {
        self.record_phase1_result_with_exact_hint(survived_rows, false);
    }

    /// Record whether Phase 1 found surviving rows, raising the pass-rate threshold to 80% when
    /// a 0%-FPP exact filter guards payload columns heavier than the Phase 1 key columns.
    pub fn record_phase1_result_with_exact_hint(
        &mut self,
        survived_rows: usize,
        exact_heavy_remain: bool,
    ) {
        let max_pass_rate_percent = if exact_heavy_remain {
            ADAPTIVE_EXACT_HEAVY_REMAIN_MAX_PASS_RATE_PERCENT
        } else {
            ADAPTIVE_MAX_PASS_RATE_PERCENT
        };
        let passed = survived_rows > 0;
        if self.recent_passed.len() == ADAPTIVE_WINDOW_SIZE
            && let Some(evicted) = self.recent_passed.pop_front()
            && evicted
        {
            self.recent_passed_count -= 1;
        }
        self.recent_passed.push_back(passed);
        if passed {
            self.recent_passed_count += 1;
        }

        if self.recent_passed.len() >= ADAPTIVE_MIN_SAMPLES {
            if self.recent_passed_count * 100 > self.recent_passed.len() * max_pass_rate_percent {
                self.cooldown_remaining = self.current_cooldown;
                self.current_cooldown = (self.current_cooldown * 2).min(ADAPTIVE_MAX_COOLDOWN);
                self.recent_passed.clear();
                self.recent_passed_count = 0;
            } else if self.recent_passed.len() == ADAPTIVE_WINDOW_SIZE {
                self.current_cooldown = ADAPTIVE_INITIAL_COOLDOWN;
            }
        }
    }

    #[cfg(test)]
    pub fn is_in_cooldown(&self) -> bool {
        self.cooldown_remaining > 0
    }
}

/// Phase 1 evaluation outcome for a single block.
pub enum Phase1EvalOutcome {
    /// No active filter actually evaluated (e.g. all bloom filters just disabled concurrently).
    /// Caller should fetch remaining columns and fall back to normal processing.
    NoFilterApplied,
    /// Zero rows survived runtime filters (and any index/condition candidates): skip Phase 2 I/O!
    SkipBlock,
    /// Rows survived on a scan without static prewhere: Phase 1 columns are already decoded and
    /// filtered; Phase 2 only needs to fetch `remain_cols`.
    Decoded {
        selection: Bitmap,
        rf_block: DataBlock,
        rf_schema: DataSchema,
        rf_scan_bytes: usize,
        remain_reader: Arc<BlockReader>,
    },
    /// Rows survived on a scan with static prewhere: Phase 2 fetches `remain_cols` and merges raw
    /// chunks with Phase 1 so `ReadState` applies prewhere + `rf_selection`.
    SelectionOnly(Bitmap),
}

/// Fingerprint of the runtime filter set used to detect mid-scan RF readiness updates cheaply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterFingerprint {
    entries: Vec<(usize, bool, bool, bool)>,
}

impl RuntimeFilterFingerprint {
    pub fn from_entries(entries: &[RuntimeFilterEntry]) -> Self {
        Self {
            entries: entries
                .iter()
                .map(|e| {
                    (
                        e.id,
                        e.bloom.is_some(),
                        e.inlist.is_some(),
                        e.exact.is_some(),
                    )
                })
                .collect(),
        }
    }
}

/// Precomputed two-phase late-column read plan for active RuntimeFilters.
pub struct LateRfPlan {
    rf_reader: Arc<BlockReader>,
    rf_schema: DataSchema,
    rf_read_ctx: Arc<ReadBlockContext>,
    rf_leaf_ids: HashSet<ColumnId>,
    remain_reader: Arc<BlockReader>,
    remain_read_ctx: Arc<ReadBlockContext>,
    remain_leaf_ids: HashSet<ColumnId>,
    rf_field_levels: FieldLevelsCache,
    exact_filters: Vec<BloomRuntimeFilterRef>,
    bloom_filters: Vec<BloomRuntimeFilterRef>,
    inlist_filters: Vec<Expr<FieldIndex>>,
    has_prewhere: bool,
    func_ctx: FunctionContext,
}

impl LateRfPlan {
    /// Build a two-phase late-column plan if active selective RuntimeFilters reference a strict,
    /// leaf-disjoint subset of `block_reader`'s projected columns.
    pub fn try_create(
        ctx: &Arc<dyn TableContext>,
        storage_format: FuseStorageFormat,
        block_reader: &Arc<BlockReader>,
        runtime_filters: &[RuntimeFilterEntry],
        has_prewhere: bool,
        func_ctx: &FunctionContext,
    ) -> Result<Option<Self>> {
        if !matches!(storage_format, FuseStorageFormat::Parquet) || runtime_filters.is_empty() {
            return Ok(None);
        }

        let original_schema = block_reader.original_schema.as_ref();
        let projected_leaf_ids = block_reader.schema().to_leaf_column_id_set();
        if projected_leaf_ids.len() < 2 {
            return Ok(None);
        }

        let col_is_read = |name: &str| {
            let Ok(proj) = Projection::from_column_names(original_schema, &[name]) else {
                return false;
            };
            proj.project_schema(original_schema)
                .to_leaf_column_id_set()
                .is_subset(&projected_leaf_ids)
        };

        let mut covered_bloom_ids = HashSet::new();
        for entry in runtime_filters {
            if !entry.stats.bloom_disabled()
                && let Some(exact) = &entry.exact
                && !exact.probe_exprs.is_empty()
                && exact
                    .probe_exprs
                    .iter()
                    .all(|expr| expr.column_refs().keys().all(|name| col_is_read(name)))
            {
                covered_bloom_ids.extend(exact.covered_filter_ids.iter().copied());
            }
        }

        let mut usable_entries = Vec::new();
        let mut rf_col_names: Vec<String> = Vec::new();
        for entry in runtime_filters {
            let has_active_exact = !entry.stats.bloom_disabled()
                && entry
                    .exact
                    .as_ref()
                    .is_some_and(|e| !e.probe_exprs.is_empty());
            let has_active_bloom = !covered_bloom_ids.contains(&entry.id)
                && entry.bloom.is_some()
                && !entry.stats.bloom_disabled();
            // Only include InList in two-phase late-column reads when selective Bloom filtering
            // is active for this entry; non-selective joins (where Bloom/Exact were skipped by
            // selectivity threshold) should stay single-pass, and covered Exact filters are already 0%-FPP.
            let has_inlist = has_active_bloom && !has_active_exact && entry.inlist.is_some();
            if !has_active_exact && !has_active_bloom {
                continue;
            }

            let mut refs: Vec<String> = Vec::new();
            if has_active_exact && let Some(exact) = &entry.exact {
                for expr in &exact.probe_exprs {
                    for name in expr.column_refs().into_keys() {
                        if !refs.contains(&name) {
                            refs.push(name);
                        }
                    }
                }
            }
            if has_active_bloom {
                for name in entry.probe_expr.column_refs().into_keys() {
                    if !refs.contains(&name) {
                        refs.push(name);
                    }
                }
            }
            if has_inlist && let Some(inlist) = &entry.inlist {
                for name in inlist.column_refs().into_keys() {
                    if !refs.contains(&name) {
                        refs.push(name);
                    }
                }
            }
            if refs.is_empty() {
                continue;
            }

            if !refs.iter().all(|name| col_is_read(name)) {
                continue;
            }

            for name in refs {
                if !rf_col_names.contains(&name) {
                    rf_col_names.push(name);
                }
            }
            usable_entries.push((entry, has_active_exact, has_active_bloom));
        }

        if usable_entries.is_empty() || rf_col_names.is_empty() {
            return Ok(None);
        }

        let rf_col_refs: Vec<&String> = rf_col_names.iter().collect();
        let rf_projection = Projection::from_column_names(original_schema, &rf_col_refs)?;
        let remain_projection = block_reader.projection.difference(&rf_projection);

        // Runtime filter columns must be decoded as full values, never length-only.
        let mut length_only_ids = block_reader.length_only_columns().clone();
        for name in &rf_col_names {
            if let Ok(field) = original_schema.field_with_name(name) {
                length_only_ids.remove(&field.column_id());
            }
        }
        let rf_base_reader = if length_only_ids == *block_reader.length_only_columns() {
            block_reader.clone()
        } else {
            block_reader.with_length_only_columns(length_only_ids)
        };

        let rf_reader = rf_base_reader.change_projection(rf_projection)?;
        let remain_reader = block_reader.change_projection(remain_projection)?;

        let rf_leaf_ids = rf_reader.schema().to_leaf_column_id_set();
        let remain_leaf_ids = remain_reader.schema().to_leaf_column_id_set();

        // Must be a strict, leaf-disjoint subset so Phase 1 and Phase 2 fetch disjoint chunks.
        if rf_leaf_ids.is_empty()
            || remain_leaf_ids.is_empty()
            || !rf_leaf_ids.is_disjoint(&remain_leaf_ids)
        {
            return Ok(None);
        }

        let rf_schema = rf_reader.data_schema();
        let mut exact_filters = Vec::new();
        let mut bloom_filters = Vec::new();
        let mut inlist_filters = Vec::new();
        for (entry, has_active_exact, has_active_bloom) in usable_entries {
            if has_active_exact
                && let Some(exact) = &entry.exact
                && let Some(probe_exprs) = exact
                    .probe_exprs
                    .iter()
                    .map(|expr| {
                        expr.clone()
                            .project_column_ref(|name| rf_schema.index_of(name))
                            .ok()
                    })
                    .collect::<Option<Vec<_>>>()
            {
                exact_filters.push(BloomRuntimeFilterRef {
                    kind: RuntimeFilterPredicateRef::Exact {
                        probe_exprs,
                        filter: exact.filter.clone(),
                    },
                    stats: entry.stats.clone(),
                    sample_rows: RuntimeFilterStats::bloom_sample_rows(entry.build_rows),
                });
            }
            if has_active_bloom
                && let Some(bloom) = &entry.bloom
                && let Ok(probe_expr) = entry
                    .probe_expr
                    .clone()
                    .project_column_ref(|name| rf_schema.index_of(name))
            {
                bloom_filters.push(BloomRuntimeFilterRef {
                    kind: RuntimeFilterPredicateRef::Bloom {
                        probe_expr,
                        filter: bloom.filter.clone(),
                    },
                    stats: entry.stats.clone(),
                    sample_rows: RuntimeFilterStats::bloom_sample_rows(entry.build_rows),
                });
            }
            if has_active_bloom
                && !has_active_exact
                && let Some(inlist) = &entry.inlist
                && let Ok(projected) = inlist
                    .clone()
                    .project_column_ref(|name| rf_schema.index_of(name))
            {
                inlist_filters.push(projected);
            }
        }

        if exact_filters.is_empty() && bloom_filters.is_empty() && inlist_filters.is_empty() {
            return Ok(None);
        }

        let rf_read_ctx = ReadBlockContext::create(
            ctx.clone(),
            storage_format,
            rf_reader.read_context(),
            FuseParquetBlockFormat::create(),
            Arc::new(None),
        )?;
        let remain_read_ctx = ReadBlockContext::create(
            ctx.clone(),
            storage_format,
            remain_reader.read_context(),
            FuseParquetBlockFormat::create(),
            Arc::new(None),
        )?;

        Ok(Some(Self {
            rf_field_levels: rf_reader.field_levels_cache(),
            rf_reader,
            rf_schema,
            rf_read_ctx,
            rf_leaf_ids,
            remain_reader,
            remain_read_ctx,
            remain_leaf_ids,
            exact_filters,
            bloom_filters,
            inlist_filters,
            has_prewhere,
            func_ctx: func_ctx.clone(),
        }))
    }

    pub fn has_active_filters(&self) -> bool {
        self.has_active_exact_filters()
            || self
                .bloom_filters
                .iter()
                .any(|bf| !bf.stats.bloom_disabled())
            || !self.inlist_filters.is_empty()
    }

    pub fn has_active_exact_filters(&self) -> bool {
        self.exact_filters
            .iter()
            .any(|ef| !ef.stats.bloom_disabled())
    }

    /// Returns `true` when an active 0%-FPP exact filter guards Phase 2 columns whose compressed
    /// size on `part` is at least as large as the Phase 1 key columns.
    pub fn is_exact_with_heavy_remain(&self, part: &FuseBlockPartInfo) -> bool {
        if !self.has_active_exact_filters() {
            return false;
        }
        let rf_bytes: u64 = self
            .rf_leaf_ids
            .iter()
            .filter_map(|id| part.columns_meta.get(id))
            .map(|meta| meta.offset_length().1)
            .sum();
        let remain_bytes: u64 = self
            .remain_leaf_ids
            .iter()
            .filter_map(|id| part.columns_meta.get(id))
            .map(|meta| meta.offset_length().1)
            .sum();
        remain_bytes >= rf_bytes
    }

    pub fn rf_read_ctx(&self) -> &Arc<ReadBlockContext> {
        &self.rf_read_ctx
    }

    pub fn remain_read_ctx(&self) -> &Arc<ReadBlockContext> {
        &self.remain_read_ctx
    }

    /// Decode Phase 1 columns from `rf_data`, evaluate active Bloom and InList runtime filters,
    /// and decide whether Phase 2 I/O can be skipped or narrowed.
    pub fn evaluate_phase1(
        &mut self,
        part: &FuseBlockPartInfo,
        rf_data: &BlockReadResult,
        cached_candidates: Option<&Bitmap>,
    ) -> Result<(Phase1EvalOutcome, Option<usize>)> {
        let rf_chunks = rf_data.columns_chunks()?;
        let rf_block = self.rf_reader.deserialize_part(
            part,
            rf_chunks,
            None,
            Some(&mut self.rf_field_levels),
        )?;
        let num_rows = rf_block.num_rows();
        let rf_scan_bytes = rf_block.memory_size();

        let bloom_start = Instant::now();
        let mut selection: Option<Bitmap> = None;

        let evaluator = Evaluator::new(&rf_block, &self.func_ctx, &BUILTIN_FUNCTIONS);

        // 1. Evaluate active 0%-FPP exact broadcast runtime filters first.
        for ef in &self.exact_filters {
            if ef.stats.bloom_disabled() {
                continue;
            }
            let RuntimeFilterPredicateRef::Exact {
                probe_exprs,
                filter,
            } = &ef.kind
            else {
                continue;
            };
            let filter_start = Instant::now();
            let mut probe_cols = Vec::with_capacity(probe_exprs.len());
            for probe_expr in probe_exprs {
                let col = evaluator
                    .partial_run(probe_expr, None, &mut EvaluateOptions::default(), false)
                    .map_err(|err| Evaluator::map_err(err, probe_expr))?
                    .convert_to_full_column(probe_expr.data_type(), num_rows);
                probe_cols.push(col);
            }
            let bitmap = filter.filter_columns(&probe_cols, num_rows)?;
            ef.stats.record_bloom(
                filter_start.elapsed().as_nanos() as u64,
                bitmap.null_count() as u64,
                bitmap.len() as u64,
                ef.sample_rows,
            );
            selection = Some(match selection {
                Some(acc) => &acc & &bitmap,
                None => bitmap,
            });
            if selection
                .as_ref()
                .is_some_and(|b| b.null_count() == b.len())
            {
                break;
            }
        }

        // 2. Evaluate remaining non-covered Bloom runtime filters (if any rows still survive).
        if !selection
            .as_ref()
            .is_some_and(|b| b.null_count() == b.len())
        {
            for bf in &self.bloom_filters {
                if bf.stats.bloom_disabled() {
                    continue;
                }
                let RuntimeFilterPredicateRef::Bloom { probe_expr, filter } = &bf.kind else {
                    continue;
                };
                let filter_start = Instant::now();
                let probe_column = evaluator
                    .partial_run(probe_expr, None, &mut EvaluateOptions::default(), true)
                    .map_err(|err| Evaluator::map_err(err, probe_expr))?
                    .convert_to_full_column(probe_expr.data_type(), num_rows);
                let bitmap = ExprBloomFilter::new(filter).apply(probe_column)?;
                bf.stats.record_bloom(
                    filter_start.elapsed().as_nanos() as u64,
                    bitmap.null_count() as u64,
                    bitmap.len() as u64,
                    bf.sample_rows,
                );
                let bitmap: Bitmap = bitmap.into();
                selection = Some(match selection {
                    Some(acc) => &acc & &bitmap,
                    None => bitmap,
                });
                if selection
                    .as_ref()
                    .is_some_and(|b| b.null_count() == b.len())
                {
                    break;
                }
            }
        }
        Profile::record_usize_profile(
            ProfileStatisticsName::RuntimeFilterBloomTime,
            bloom_start.elapsed().as_nanos() as usize,
        );

        // 3. Evaluate InList runtime filters (if any rows still survive).
        if !selection
            .as_ref()
            .is_some_and(|b| b.null_count() == b.len())
        {
            for inlist in &self.inlist_filters {
                let predicate = evaluator
                    .partial_run(inlist, None, &mut EvaluateOptions::default(), false)
                    .map_err(|err| Evaluator::map_err(err, inlist))?;
                let predicate = match predicate {
                    databend_common_expression::Value::Column(
                        databend_common_expression::Column::Null { .. },
                    ) => databend_common_expression::Value::Scalar(false),
                    other => FilterHelpers::decode_predicate(other),
                };
                let bitmap: Bitmap = FilterHelpers::filter_to_bitmap(predicate, num_rows).into();
                selection = Some(match selection {
                    Some(acc) => &acc & &bitmap,
                    None => bitmap,
                });
                if selection
                    .as_ref()
                    .is_some_and(|b| b.null_count() == b.len())
                {
                    break;
                }
            }
        }

        let Some(rf_selection) = selection else {
            return Ok((Phase1EvalOutcome::NoFilterApplied, None));
        };

        // Intersect with any index row selection (`BlockMetaIndex::selected_rows`) for emptiness
        // and final selection on non-prewhere scans.
        let index_rows = part
            .block_meta_index()
            .and_then(|meta| meta.selected_rows(part.nums_rows));
        let effective_selection = match index_rows {
            Some(rows) => &rf_selection & &rows,
            None => rf_selection.clone(),
        };

        let effective_survived = match cached_candidates {
            Some(candidates) => {
                let combined = &effective_selection & candidates;
                combined.len() - combined.null_count()
            }
            None => effective_selection.len() - effective_selection.null_count(),
        };

        if effective_survived == 0 {
            return Ok((Phase1EvalOutcome::SkipBlock, Some(0)));
        }

        if self.has_prewhere {
            return Ok((
                Phase1EvalOutcome::SelectionOnly(rf_selection),
                Some(effective_survived),
            ));
        }

        let filtered_rf_block = if effective_selection.null_count() == 0 {
            rf_block
        } else {
            rf_block.filter_with_bitmap(&effective_selection)?
        };
        Ok((
            Phase1EvalOutcome::Decoded {
                selection: effective_selection,
                rf_block: filtered_rf_block,
                rf_schema: self.rf_schema.clone(),
                rf_scan_bytes,
                remain_reader: self.remain_reader.clone(),
            },
            Some(effective_survived),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_late_rf_adaptive_controller_stays_enabled_when_selective() {
        let mut ctrl = LateRfAdaptiveController::new();
        // 25% of blocks survive (1 in 4) -> <= 50% threshold -> never falls back!
        for i in 0..100 {
            assert!(
                ctrl.should_use_two_phase(),
                "unexpected fallback at block {i}"
            );
            let survived = if i % 4 == 0 { 10 } else { 0 };
            ctrl.record_phase1_result(survived);
            assert!(!ctrl.is_in_cooldown());
        }
    }

    #[test]
    fn test_late_rf_adaptive_controller_exact_heavy_remain_80_percent() {
        let mut ctrl = LateRfAdaptiveController::new();
        // 75% survival (3 out of 4 blocks) -> > 50%, but <= 80% with exact_heavy_remain = true!
        for i in 0..64 {
            assert!(
                ctrl.should_use_two_phase(),
                "exact heavy remain must stay enabled at 75% survival (block {i})"
            );
            let survived = if i % 4 == 0 { 0 } else { 5 };
            ctrl.record_phase1_result_with_exact_hint(survived, true);
            assert!(!ctrl.is_in_cooldown());
        }

        // 87.5% survival (7 out of 8 blocks > 80%) -> triggers cooldown even with exact filter.
        let mut ctrl_high = LateRfAdaptiveController::new();
        for i in 0..ADAPTIVE_MIN_SAMPLES {
            assert!(ctrl_high.should_use_two_phase());
            let survived = if i == 0 { 0 } else { 5 };
            ctrl_high.record_phase1_result_with_exact_hint(survived, true);
        }
        assert!(ctrl_high.is_in_cooldown());
    }

    #[test]
    fn test_late_rf_adaptive_controller_fallback_and_reprobe() {
        let mut ctrl = LateRfAdaptiveController::new();

        // Feed 8 blocks where 6 survive (75% > 50%) -> triggers 64-block cooldown.
        for i in 0..ADAPTIVE_MIN_SAMPLES {
            assert!(ctrl.should_use_two_phase());
            let survived = if i < 6 { 50 } else { 0 };
            ctrl.record_phase1_result(survived);
        }
        assert!(ctrl.is_in_cooldown());

        // Next 64 blocks run single-pass (ZERO extra RTT).
        for _ in 0..ADAPTIVE_INITIAL_COOLDOWN {
            assert!(!ctrl.should_use_two_phase());
        }

        // Cooldown expired -> re-probes! Feed 8 selective blocks (0 surviving) -> stays enabled.
        for _ in 0..ADAPTIVE_WINDOW_SIZE {
            assert!(ctrl.should_use_two_phase());
            ctrl.record_phase1_result(0);
            assert!(!ctrl.is_in_cooldown());
        }

        // After a full 16-block selective window, 8 non-selective blocks bring the window to
        // 8/16 = 50% (still within threshold); the 9th brings it to 9/16 > 50% -> backs off!
        for _ in 0..ADAPTIVE_MIN_SAMPLES {
            assert!(ctrl.should_use_two_phase());
            ctrl.record_phase1_result(100);
        }
        assert!(!ctrl.is_in_cooldown());
        assert!(ctrl.should_use_two_phase());
        ctrl.record_phase1_result(100);
        assert!(ctrl.is_in_cooldown());
        // Cooldown was reset to initial 64 after the full selective window.
        for _ in 0..ADAPTIVE_INITIAL_COOLDOWN {
            assert!(!ctrl.should_use_two_phase());
        }
        // If re-probe is STILL non-selective, cooldown doubles to 128.
        for _ in 0..ADAPTIVE_MIN_SAMPLES {
            assert!(ctrl.should_use_two_phase());
            ctrl.record_phase1_result(100);
        }
        for _ in 0..(ADAPTIVE_INITIAL_COOLDOWN * 2) {
            assert!(!ctrl.should_use_two_phase());
        }
        assert!(ctrl.should_use_two_phase());
    }
}
