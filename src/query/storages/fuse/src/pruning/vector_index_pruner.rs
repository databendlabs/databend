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

// Logs from this module will show up as "[FUSE-PRUNER] ...".
databend_common_tracing::register_module_tag!("[FUSE-PRUNER]");

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::VectorIndexInfo;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::VECTOR_SCORE_COL_NAME;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_metrics::storage::metrics_inc_block_vector_index_pruning_milliseconds;
use databend_common_metrics::storage::metrics_inc_blocks_vector_index_pruning_after;
use databend_common_metrics::storage::metrics_inc_blocks_vector_index_pruning_before;
use databend_common_metrics::storage::metrics_inc_bytes_block_vector_index_pruning_after;
use databend_common_metrics::storage::metrics_inc_bytes_block_vector_index_pruning_before;
use databend_storages_common_index::DistanceType;
use databend_storages_common_index::FixedLengthPriorityQueue;
use databend_storages_common_index::ScoredPointOffset;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::IndexMatches;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::IndexFileLocation;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use log::info;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use crate::io::VectorIndexSearchOptions;
use crate::io::read::VectorIndexIdentity;
use crate::io::read::VectorIndexReader;
use crate::pruning::PruningContext;
use crate::pruning::PruningCostKind;
use crate::pruning::row_filter::BlockRows;
use crate::pruning::row_filter::ColumnFilter;
use crate::pruning::row_filter::ScoreConjuncts;
use crate::pruning::row_filter::conjuncts;
use crate::pruning::row_filter::filter_blocks;
use crate::pruning::row_filter::split_score_conjuncts;

/// How the pruner answers a vector TopN, from its filters and order.
#[derive(Clone)]
enum TopNStrategy {
    /// Ascending, with optional deterministic filters on other columns: HNSW
    /// search of the rows the column filters pass.
    Hnsw { columns: Option<Arc<ColumnFilter>> },
    /// Ascending, with an upper bound on the score and optional deterministic
    /// filters on other columns: every row the column filters pass is scored,
    /// then the bound applied.
    ScoreBound {
        columns: Option<Arc<ColumnFilter>>,
        /// Over the score at position 0.
        max_score: Expr,
    },
    /// Descending, or another filter on the score only: every row is scored.
    Scores {
        asc: bool,
        /// Deterministic, over the score at position 0.
        filter: Option<Expr>,
    },
}

impl TopNStrategy {
    /// The name of the strategy in logs.
    fn name(&self) -> &'static str {
        match self {
            Self::Hnsw { columns: None, .. } => "hnsw",
            Self::Hnsw {
                columns: Some(_), ..
            } => "filtered hnsw",
            Self::ScoreBound { .. } => "score bound",
            Self::Scores { .. } => "calculate score",
        }
    }

    /// `None` when the filters can only run after reading, and every row is
    /// scored without pruning: a conjunct reads the score and other columns
    /// (`d < 0.5 OR id > 10`), a filter is volatile (`d > rand()`: it runs
    /// again after reading and may reject the rows selected here), or the column
    /// filters read columns the pruner cannot read, or come with descending
    /// order or a score filter that is not an upper bound.
    fn try_create(
        pruning_ctx: &PruningContext,
        func_ctx: &FunctionContext,
        schema: TableSchemaRef,
        filters: Option<&Filters>,
        asc: bool,
    ) -> Result<Option<Self>> {
        let conjuncts = match filters {
            Some(filters) => {
                let filter = filters.filter.as_expr(&BUILTIN_FUNCTIONS);
                match split_score_conjuncts(filter)? {
                    Some(parts) => parts,
                    None => return Ok(None),
                }
            }
            None => ScoreConjuncts::default(),
        };
        Self::from_conjuncts(conjuncts, asc, |expr| {
            ColumnFilter::try_create(pruning_ctx, func_ctx.clone(), schema, expr)
        })
    }

    /// [`Self::try_create`] from the split filters. `column_filter` builds the
    /// filter on other columns, `None` when the pruner cannot read them.
    fn from_conjuncts(
        ScoreConjuncts { score, columns }: ScoreConjuncts,
        asc: bool,
        column_filter: impl FnOnce(Expr<String>) -> Result<Option<ColumnFilter>>,
    ) -> Result<Option<Self>> {
        let hnsw = asc
            && score.as_ref().is_none_or(|expr| {
                expr.is_deterministic(&BUILTIN_FUNCTIONS) && is_score_upper_bound(expr)
            });
        if hnsw {
            // A volatile filter (`id > rand()`) may reject the selected rows after
            // reading.
            let columns = match columns {
                None => None,
                Some(expr) if expr.is_deterministic(&BUILTIN_FUNCTIONS) => {
                    match column_filter(expr)? {
                        Some(column_filter) => Some(Arc::new(column_filter)),
                        None => return Ok(None),
                    }
                }
                Some(_) => return Ok(None),
            };
            let max_score = score
                .map(|expr| expr.project_column_ref(|_| Ok(0)))
                .transpose()?;
            return Ok(Some(match max_score {
                Some(max_score) => Self::ScoreBound { columns, max_score },
                None => Self::Hnsw { columns },
            }));
        }
        if columns.is_some()
            || score
                .as_ref()
                .is_some_and(|expr| !expr.is_deterministic(&BUILTIN_FUNCTIONS))
        {
            return Ok(None);
        }
        let filter = score
            .map(|expr| expr.project_column_ref(|_| Ok(0)))
            .transpose()?;
        Ok(Some(Self::Scores { asc, filter }))
    }
}

/// Whether `filter` is a conjunction of `d < c`, `d <= c`, `c > d` or `c >= d`
/// on the score `d`. Every row nearer than a passing row passes too, so an
/// ascending search finds the passing rows.
fn is_score_upper_bound(filter: &Expr<String>) -> bool {
    conjuncts(filter.clone()).iter().all(|conjunct| {
        let Expr::FunctionCall(call) = conjunct else {
            return false;
        };
        let [left, right] = call.args.as_slice() else {
            return false;
        };
        let is_constant = |expr: &Expr<String>| matches!(expr, Expr::Constant(_));
        match call.function.signature.name.as_str() {
            "lt" | "lte" => is_score(left) && is_constant(right),
            "gt" | "gte" => is_constant(left) && is_score(right),
            _ => false,
        }
    })
}

/// The vector score, possibly cast to a type that keeps its order.
fn is_score(expr: &Expr<String>) -> bool {
    match expr {
        Expr::ColumnRef(column) => column.id == VECTOR_SCORE_COL_NAME,
        Expr::Cast(cast) => {
            matches!(
                cast.dest_type.remove_nullable(),
                DataType::Number(NumberDataType::Float32 | NumberDataType::Float64)
                    | DataType::Decimal(_)
            ) && is_score(&cast.expr)
        }
        _ => false,
    }
}

#[derive(Clone)]
struct VectorTopNParam {
    strategy: TopNStrategy,
    limit: usize,
    candidate_limit: usize,
    /// Whether the rows that tie with the last TopN row are kept: only a later
    /// sort key can choose among them.
    keep_ties: bool,
}

/// Vector index pruner.
#[derive(Clone)]
pub struct VectorIndexPruner {
    func_ctx: FunctionContext,
    pruning_ctx: Arc<PruningContext>,
    vector_index: VectorIndexInfo,
    vector_reader: VectorIndexReader,
    query_values: Vec<f32>,
    vector_distance_type: VectorDistanceType,
    vector_topn_param: Option<VectorTopNParam>,
    refine_options: VectorIndexSearchOptions,
}

impl VectorIndexPruner {
    pub fn create(
        pruning_ctx: Arc<PruningContext>,
        schema: TableSchemaRef,
        vector_index: VectorIndexInfo,
        filters: Option<Filters>,
        sort: Vec<(RemoteExpr<String>, bool, bool)>,
        limit: Option<usize>,
    ) -> Result<Self> {
        let func_ctx = pruning_ctx.ctx.get_function_context()?;

        let settings = ReadSettings::from_ctx(&pruning_ctx.ctx)?;
        let distance_type = match vector_index.func_name.as_str() {
            "cosine_distance" => DistanceType::Dot,
            "l1_distance" => DistanceType::L1,
            "l2_distance" => DistanceType::L2,
            _ => unreachable!(),
        };

        let query_values: Vec<f32> = vector_index.query_values.iter().map(|v| v.0).collect();
        let vector_distance_type = distance_type.vector_distance_type();

        let query_settings = pruning_ctx.ctx.get_settings();
        let refine_options = VectorIndexSearchOptions::new(
            &vector_index.index_options,
            query_settings.get_vector_refine_factor()?,
            query_settings.get_vector_search_ef()?,
        )?;
        let identity = VectorIndexIdentity {
            name: vector_index.index_name.clone(),
            version: vector_index.index_version.clone(),
            column_id: vector_index.column_id,
        };
        let vector_reader = VectorIndexReader::create(
            pruning_ctx.dal.clone(),
            settings,
            pruning_ctx.ctx.cache_policy(),
            distance_type,
            query_values.clone(),
            identity,
            refine_options,
        );

        // Ordering by the vector score first with a limit allows vector TopN
        // pruning, unless the filters are evaluated after reading only.
        let vector_topn_param = match (sort.first(), limit) {
            (Some((RemoteExpr::ColumnRef { id, .. }, asc, _)), Some(limit))
                if id == VECTOR_SCORE_COL_NAME =>
            {
                // Prepare the budget once for all pruning batches. Saturation treats
                // an overflowing budget as effectively unlimited.
                let candidate_limit = match refine_options.refine_factor {
                    Some(factor) => limit.saturating_mul(factor),
                    None => limit,
                };
                TopNStrategy::try_create(&pruning_ctx, &func_ctx, schema, filters.as_ref(), *asc)?
                    .map(|strategy| VectorTopNParam {
                        strategy,
                        limit,
                        candidate_limit,
                        keep_ties: has_tie_breaker(&sort),
                    })
            }
            _ => None,
        };

        Ok(Self {
            func_ctx,
            pruning_ctx,
            vector_index,
            vector_reader,
            query_values,
            vector_distance_type,
            vector_topn_param,
            refine_options,
        })
    }

    /// Prunes the blocks and attaches the vector scores of their rows, in one of
    /// these ways:
    ///
    /// 1. [`TopNStrategy::Hnsw`]: ascending TopN, optionally with filters on
    ///    other columns. HNSW search of each block, then FP16 refinement of the
    ///    candidates when enabled.
    /// 2. [`TopNStrategy::ScoreBound`]: ascending TopN with an upper bound on
    ///    the score. Every row the column filters pass is scored (FP16 when
    ///    refined), then the bound applied.
    /// 3. [`TopNStrategy::Scores`]: descending TopN, or another score filter.
    ///    Every row is scored.
    /// 4. Not a prunable TopN (no limit, not ordered by the score first, or
    ///    filters the pruner cannot evaluate, such as volatile ones): every row
    ///    is scored and no block pruned.
    pub async fn prune(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let Some(param) = &self.vector_topn_param else {
            // Not a prunable vector TopN: only compute the scores.
            return self.vector_index_scores(metas).await;
        };

        let start = Instant::now();
        let block_size = metas.iter().map(|(_, m)| m.block_size).sum();
        metrics_inc_blocks_vector_index_pruning_before(metas.len() as u64);
        metrics_inc_bytes_block_vector_index_pruning_before(block_size);
        self.pruning_ctx
            .pruning_stats
            .set_blocks_vector_index_pruning_before(metas.len() as u64);

        let topn = async {
            if param.limit == 0 || metas.is_empty() {
                return Ok(Vec::new());
            }
            match &param.strategy {
                TopNStrategy::Hnsw { columns } => {
                    self.vector_index_hnsw_topn_prune(param, columns.as_ref(), metas)
                        .await
                }
                TopNStrategy::ScoreBound { columns, max_score } => {
                    self.vector_index_score_bound_prune(param, columns.as_ref(), max_score, metas)
                        .await
                }
                TopNStrategy::Scores { asc, filter } => {
                    self.vector_index_topn_prune(param, *asc, filter.as_ref(), metas)
                        .await
                }
            }
        };
        let pruned_metas = self
            .pruning_ctx
            .pruning_cost
            .measure_async(PruningCostKind::BlocksVector, topn)
            .await?;

        let elapsed = start.elapsed().as_millis() as u64;
        let block_size = pruned_metas.iter().map(|(_, m)| m.block_size).sum();
        metrics_inc_blocks_vector_index_pruning_after(pruned_metas.len() as u64);
        metrics_inc_bytes_block_vector_index_pruning_after(block_size);
        self.pruning_ctx
            .pruning_stats
            .set_blocks_vector_index_pruning_after(pruned_metas.len() as u64);
        metrics_inc_block_vector_index_pruning_milliseconds(elapsed);
        info!(
            "Vector index {} topn prune elapsed: {elapsed}",
            param.strategy.name()
        );
        Ok(pruned_metas)
    }

    /// Ascending TopN by HNSW search of each block. `columns` are evaluated per
    /// block first to choose its `BlockSearchMode`.
    async fn vector_index_hnsw_topn_prune(
        &self,
        param: &VectorTopNParam,
        columns: Option<&Arc<ColumnFilter>>,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let candidate_limit = param.candidate_limit;
        let keep_ties = param.keep_ties;
        let (metas, block_modes) = match columns {
            Some(columns) => {
                let (metas, block_modes) = self
                    .block_search_modes(columns, metas, candidate_limit)
                    .await?;
                if metas.is_empty() {
                    return Ok(Vec::new());
                }
                (metas, Some(block_modes))
            }
            None => (self.prune_by_vector_stats(metas, param.limit)?, None),
        };

        // Each block returns its `candidate_limit` nearest passing rows, and
        // their ties with `keep_ties`.
        let mut results = self
            .score_blocks(metas, move |reader, block_idx, row_count, location| {
                let block_modes = block_modes.clone();
                async move {
                    let mode = block_modes
                        .as_ref()
                        .map(|block_modes| &block_modes[block_idx]);
                    if let Some(BlockSearchMode::BruteForce(rows)) = mode {
                        let mut scores = reader
                            .generate_scores(row_count, &location, Some(rows))
                            .await?;
                        if !keep_ties && scores.len() > candidate_limit {
                            scores.sort_by(|a, b| a.score.total_cmp(&b.score));
                            scores.truncate(candidate_limit);
                        }
                        return Ok(scores);
                    }
                    let rows = mode.and_then(BlockSearchMode::rows);
                    reader
                        .prune(candidate_limit, keep_ties, row_count, &location, rows)
                        .await
                }
            })
            .await?;

        if self.refine_options.refine_factor.is_some() {
            let candidates =
                select_refine_candidates(all_scores(&results), candidate_limit, keep_ties);
            results = self.refine_candidates(results, candidates).await?;
        }
        let passed = vec![None; results.len()];
        let top_scores = topn_with_ties(
            ranked_scores(&results, &passed, true),
            param.limit,
            keep_ties,
        );
        let rows_only = fills_topn(&top_scores, param.limit);
        Ok(topn_block_metas(results, top_scores, rows_only))
    }

    /// Ascending TopN under an upper bound on the score: the scores of every row
    /// that `columns` pass, see [`TopNStrategy::ScoreBound`]. With refinement,
    /// the FP16 data of a block is read whole, as for a score filter alone,
    /// unless the column filters reject some of its rows: then only the pages
    /// of the passing rows are read.
    async fn vector_index_score_bound_prune(
        &self,
        param: &VectorTopNParam,
        columns: Option<&Arc<ColumnFilter>>,
        max_score: &Expr,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        // The rows of each block that the column filters pass; `None` for all.
        let (metas, block_rows) = match columns {
            Some(columns) => {
                let (metas, block_rows) =
                    filter_blocks(columns, &self.pruning_ctx, metas, |rows| match rows {
                        BlockRows::All => Some(None),
                        BlockRows::Rows(rows) => match rows.true_count() {
                            0 => None,
                            passed if passed == rows.len() => Some(None),
                            _ => Some(Some(rows)),
                        },
                    })
                    .await?;
                if metas.is_empty() {
                    return Ok(Vec::new());
                }
                (metas, Some(Arc::new(block_rows)))
            }
            None => (self.prune_by_vector_stats(metas, param.limit)?, None),
        };
        let refine = self.refine_options.refine_factor.is_some();
        let results = self
            .score_blocks(metas, move |reader, block_idx, row_count, location| {
                let block_rows = block_rows.clone();
                async move {
                    let rows = block_rows
                        .as_ref()
                        .and_then(|block_rows| block_rows[block_idx].as_ref());
                    match (refine, rows) {
                        (true, Some(rows)) => reader.refine_rows(row_count, &location, rows).await,
                        (true, None) => reader.generate_refined_scores(row_count, &location).await,
                        (false, rows) => reader.generate_scores(row_count, &location, rows).await,
                    }
                }
            })
            .await?;
        let passed = self.eval_score_filters(Some(max_score), &results)?;
        let top_scores = topn_with_ties(
            ranked_scores(&results, &passed, true),
            param.limit,
            param.keep_ties,
        );
        // Every row that may pass is scored: the unscored rows need not be read.
        Ok(topn_block_metas(results, top_scores, true))
    }

    /// Drops the blocks that cannot hold TopN rows, by vector statistics. Only
    /// without refinement: statistics bound the Float32 vectors, not FP16 scores.
    /// Still valid with an upper bound on the score, as it rejects farther rows
    /// too.
    fn prune_by_vector_stats(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
        limit: usize,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        if self.refine_options.refine_factor.is_some() {
            return Ok(metas);
        }
        let candidates = self.vector_prune_candidates(metas)?;
        let (candidates, skipped_blocks) = self.filter_candidates_by_topn_stats(candidates, limit);
        if skipped_blocks > 0 {
            info!("Vector stat pruned {skipped_blocks} blocks before hnsw topn");
        }
        Ok(candidates
            .into_iter()
            .map(|candidate| (candidate.block_meta_index, candidate.block_meta))
            .collect())
    }

    /// The search mode of each block from `column_filter`; blocks without
    /// passing rows are dropped.
    async fn block_search_modes(
        &self,
        column_filter: &Arc<ColumnFilter>,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
        candidate_limit: usize,
    ) -> Result<(
        Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
        Arc<Vec<BlockSearchMode>>,
    )> {
        let start = Instant::now();
        let blocks_before = metas.len();
        let (metas, block_modes) =
            filter_blocks(column_filter, &self.pruning_ctx, metas, move |rows| {
                BlockSearchMode::try_create(
                    rows,
                    candidate_limit,
                    BRUTE_FORCE_PERCENT,
                    MIN_GRAPH_SEARCH_ROWS,
                )
            })
            .await?;
        let (mut graph_blocks, mut brute_force_blocks) = (0, 0);
        for mode in &block_modes {
            match mode {
                BlockSearchMode::Unfiltered => {}
                BlockSearchMode::Graph(_) => graph_blocks += 1,
                BlockSearchMode::BruteForce(_) => brute_force_blocks += 1,
            }
        }
        info!(
            "Vector filtered topn: blocks={blocks_before}, rejected={}, graph_filtered={graph_blocks}, brute_force={brute_force_blocks}, filter_elapsed_ms={}",
            blocks_before - metas.len(),
            start.elapsed().as_millis()
        );
        Ok((metas, Arc::new(block_modes)))
    }

    /// TopN with a score filter or in descending order: every row is scored. A
    /// selected block keeps the scores of all its rows, or only its TopN rows.
    async fn vector_index_topn_prune(
        &self,
        param: &VectorTopNParam,
        asc: bool,
        filter: Option<&Expr>,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        // Descending order and score filters need the scores of every row to select
        // the TopN rows: a row without a score would get the placeholder score,
        // which ranks first in descending order and passes a lower-bound filter.
        // With refinement, every row is scored with FP16 data (one read per block,
        // not cached), as for full-row scoring, so the filter and TopN below use
        // the FP16 scores.
        let refine = self.refine_options.refine_factor.is_some();
        let results = self
            .score_blocks(metas, move |reader, _, row_count, location| async move {
                if refine {
                    reader.generate_refined_scores(row_count, &location).await
                } else {
                    reader.generate_scores(row_count, &location, None).await
                }
            })
            .await?;

        let passed = self.eval_score_filters(filter, &results)?;
        let top_scores = topn_with_ties(
            ranked_scores(&results, &passed, asc),
            param.limit,
            param.keep_ties,
        );
        // Read only the TopN rows (and their ties) for ascending order.
        let rows_only = asc && fills_topn(&top_scores, param.limit);
        if rows_only {
            return Ok(topn_block_metas(results, top_scores, true));
        }
        let top_blocks: HashSet<usize> = top_scores.iter().map(|score| score.index).collect();
        Ok(results
            .into_iter()
            .filter(|result| top_blocks.contains(&result.block_idx))
            .map(VectorPruneResult::into_block_meta_with_all_scores)
            .collect())
    }

    /// Rescores the candidate rows (`candidates`, selected across all blocks from
    /// approximate scores) with FP16 data. Returns only the blocks with candidates;
    /// the caller performs the final global TopK.
    async fn refine_candidates(
        &self,
        results: Vec<VectorPruneResult>,
        mut candidates: HashMap<usize, Vec<u32>>,
    ) -> Result<Vec<VectorPruneResult>> {
        let start = Instant::now();
        let candidate_rows: usize = candidates.values().map(Vec::len).sum();
        // The offsets of each kept block, in the order `score_blocks` numbers them.
        let mut block_offsets = Vec::with_capacity(candidates.len());
        let mut metas = Vec::with_capacity(candidates.len());
        for result in results {
            if let Some(offsets) = candidates.remove(&result.block_idx) {
                block_offsets.push(offsets);
                metas.push((result.block_meta_index, result.block_meta));
            }
        }
        let block_offsets = Arc::new(block_offsets);
        let refined = self
            .score_blocks(metas, move |reader, block_idx, row_count, location| {
                let block_offsets = block_offsets.clone();
                async move {
                    let offsets = &block_offsets[block_idx];
                    reader.refine_scores(row_count, &location, offsets).await
                }
            })
            .await?;
        info!(
            "Vector FP16 refine: candidate_rows={candidate_rows}, blocks={}, elapsed_ms={}",
            refined.len(),
            start.elapsed().as_millis()
        );
        Ok(refined)
    }

    /// Score filter result of each block; `None` without a filter.
    fn eval_score_filters(
        &self,
        filter_expr: Option<&Expr>,
        results: &[VectorPruneResult],
    ) -> Result<Vec<Option<Bitmap>>> {
        results
            .iter()
            .map(|result| match filter_expr {
                Some(expr) if !result.scores.is_empty() => {
                    self.eval_score_filter(expr, &result.scores).map(Some)
                }
                _ => Ok(None),
            })
            .collect()
    }

    /// Evaluates the score-only predicate `filter_expr` for each score. Scores may
    /// be sparse because NULL vectors are not index candidates; the bitmap follows
    /// `scores`, which keep their original row ids.
    fn eval_score_filter(&self, filter_expr: &Expr, scores: &[VectorScore]) -> Result<Bitmap> {
        let num_rows = scores.len();
        let column = Column::Number(NumberColumn::Float32(Buffer::from(
            scores.iter().map(|score| score.score).collect::<Vec<_>>(),
        )));
        let block = DataBlock::new(vec![BlockEntry::from(column)], num_rows);
        let evaluator = Evaluator::new(&block, &self.func_ctx, &BUILTIN_FUNCTIONS);
        let res = evaluator.run(filter_expr)?;
        let res_column = res
            .into_full_column(filter_expr.data_type(), num_rows)
            .remove_nullable();
        Ok(res_column.as_boolean().unwrap().clone())
    }

    /// Scores of all rows, without TopN pruning.
    async fn vector_index_scores(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let start = Instant::now();
        // Every row's score is output. With refinement, scores are FP16 as in a
        // refined TopN, so a row's score does not depend on the query having a
        // limit. Each block's FP16 data is read whole in one uncached request
        // (vector_refine_factor = 0 uses SQ8 scores instead).
        let refine = self.refine_options.refine_factor.is_some();
        let scoring = self.score_blocks(metas, move |reader, _, row_count, location| async move {
            if refine {
                reader.generate_refined_scores(row_count, &location).await
            } else {
                reader.generate_scores(row_count, &location, None).await
            }
        });
        let results = self
            .pruning_ctx
            .pruning_cost
            .measure_async(PruningCostKind::BlocksVector, scoring)
            .await?;
        // Full-row scoring must retain even all-NULL blocks. Missing scores keep
        // the internal column's MAX placeholder until nullable scores are supported.
        let metas = results
            .into_iter()
            .map(VectorPruneResult::into_block_meta_with_all_scores)
            .collect();

        let elapsed = start.elapsed().as_millis() as u64;
        metrics_inc_block_vector_index_pruning_milliseconds(elapsed);
        info!("Vector index calculate score elapsed: {elapsed}");
        Ok(metas)
    }

    /// The index file of a block, or an error asking to refresh the index.
    fn index_file(&self, block_meta: &BlockMeta) -> Result<IndexFileLocation> {
        let index = &self.vector_index;
        block_meta
            .vector_index_file(&index.index_name, &index.index_version)
            .ok_or_else(|| {
                ErrorCode::StorageUnavailable(format!(
                    "vector index {} file don't exist, need refresh",
                    index.index_name
                ))
            })
    }

    /// Runs `op` on the index file of every block, concurrently (bounded by the
    /// pruning semaphore), and returns the scores of each block in block order.
    /// `op` gets the block position in `metas` as `block_idx`.
    async fn score_blocks<F, Fut>(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
        op: F,
    ) -> Result<Vec<VectorPruneResult>>
    where
        F: Fn(VectorIndexReader, usize, usize, IndexFileLocation) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Vec<ScoredPointOffset>>> + Send,
    {
        let mut metas = metas.into_iter().enumerate();
        let tasks = std::iter::from_fn(|| {
            if self.pruning_ctx.check_aborting().is_err() {
                return None;
            }
            let (block_idx, (block_meta_index, block_meta)) = metas.next()?;
            let reader = self.vector_reader.clone();
            let location = self.index_file(&block_meta);
            let op = op.clone();
            let pruning_ctx = self.pruning_ctx.clone();
            Some(move |permit: OwnedSemaphorePermit| async move {
                let _permit = permit;
                pruning_ctx.check_aborting()?;
                let row_count = block_meta.row_count as usize;
                let scores = op(reader, block_idx, row_count, location?)
                    .await?
                    .into_iter()
                    .map(|score| VectorScore {
                        index: block_idx,
                        row_idx: score.idx,
                        score: F32::from(score.score),
                    })
                    .collect();
                Ok(VectorPruneResult {
                    block_idx,
                    scores,
                    block_meta_index,
                    block_meta,
                })
            })
        });

        let mut semaphore = self.pruning_ctx.pruning_semaphore.clone();
        // The index search is CPU bound. The runtime of a query has `max_threads`
        // threads; the global one may have more, and must not run more of them.
        // The tasks read the index too: never allow more than the I/O limit.
        let max_threads = self.pruning_ctx.ctx.get_settings().get_max_threads()? as usize;
        let workers = self
            .pruning_ctx
            .pruning_runtime()?
            .inner()
            .metrics()
            .num_workers();
        if max_threads < workers.min(semaphore.available_permits()) {
            semaphore = Arc::new(Semaphore::new(max_threads.max(1)));
        }
        self.pruning_ctx.run_tasks(semaphore, tasks).await
    }

    fn vector_prune_candidates(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<VectorPruneCandidate>> {
        metas
            .into_iter()
            .map(|(block_meta_index, block_meta)| {
                let vector_stat = self.vector_stat_score_domain(block_meta.as_ref())?;
                Ok(VectorPruneCandidate {
                    block_meta_index,
                    block_meta,
                    vector_stat,
                })
            })
            .collect()
    }

    fn filter_candidates_by_topn_stats(
        &self,
        candidates: Vec<VectorPruneCandidate>,
        limit: usize,
    ) -> (Vec<VectorPruneCandidate>, usize) {
        // Build a safe threshold for ascending vector TopN.
        //
        // Each block vector stat gives a score interval [lower, upper] that
        // contains every row score in that block. If the blocks with the
        // smallest upper bounds already contain at least `limit` rows, then
        // those rows are guaranteed to have scores <= the last selected upper
        // bound. Any other block whose lower bound is greater than that
        // threshold cannot contribute to ORDER BY score ASC LIMIT N.
        //
        // Example, LIMIT 10:
        //   A: rows=6, [0.10, 0.20]
        //   B: rows=4, [0.15, 0.30]
        //   C: rows=8, [0.35, 0.50]
        //   D: rows=8, [0.05, 0.80]
        // A + B already provide 10 rows with scores <= 0.30, so C can be
        // skipped because all its rows have scores > 0.30. D must be kept
        // because it may contain rows with scores as low as 0.05.
        let mut upper_bounds = candidates
            .iter()
            .filter_map(|candidate| {
                let ((_, upper_bound), row_count) = candidate.vector_stat?;
                Some((upper_bound, row_count))
            })
            .collect::<Vec<_>>();
        upper_bounds.sort_by(|left, right| left.0.total_cmp(&right.0));

        let target_rows = limit as u64;
        let mut row_count = 0u64;
        let mut threshold = None;
        for (upper_bound, rows) in upper_bounds {
            row_count = row_count.saturating_add(rows);
            if row_count >= target_rows {
                threshold = Some(upper_bound);
                break;
            }
        }

        let Some(threshold) = threshold else {
            return (candidates, 0);
        };

        let mut skipped_blocks = 0usize;
        let mut keep_candidates = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            let Some(lower_bound) = candidate.score_lower_bound() else {
                keep_candidates.push(candidate);
                continue;
            };

            // There are already at least `limit` rows in blocks whose maximum
            // possible score is not greater than `threshold`. A block whose
            // minimum possible score is greater than that threshold cannot
            // contribute rows to the ascending vector TopN result.
            if lower_bound > threshold {
                skipped_blocks += 1;
                continue;
            }

            keep_candidates.push(candidate);
        }

        (keep_candidates, skipped_blocks)
    }

    fn vector_stat_score_domain(
        &self,
        block_meta: &BlockMeta,
    ) -> Result<Option<((f32, f32), u64)>> {
        let Some(vector_stats) = block_meta.vector_stats.as_ref() else {
            return Ok(None);
        };
        let Some(vector_stat) =
            vector_stats.get(&(self.vector_index.column_id, self.vector_distance_type))
        else {
            return Ok(None);
        };

        let score_domain =
            vector_stat.distance_domain(&self.query_values, self.vector_distance_type)?;
        Ok(Some((score_domain, vector_stat.row_count)))
    }
}

/// Blocks passing at most this percent of their rows are scored row by row. On
/// 1M Cohere 768-dim rows in 66k-row blocks, this beats the filtered graph
/// search (ACORN) up to about 20% and loses beyond 25%.
const BRUTE_FORCE_PERCENT: usize = 20;

/// Blocks passing at most this many rows are scored row by row, whatever their
/// share. Scoring them is cheap (tens of microseconds at 768 dimensions), while
/// the graph of a few rows is often poorly connected: equidistant vectors keep
/// one link each, and a filtered search that cannot cross a rejected row stops
/// before the nearest passing ones.
const MIN_GRAPH_SEARCH_ROWS: usize = 1000;

/// How a block is searched, from the rows that pass the column filters.
enum BlockSearchMode {
    /// Every row passes.
    Unfiltered,
    /// Graph search skipping the rows that fail.
    Graph(Bitmap),
    /// Few rows pass: scored row by row.
    BruteForce(Bitmap),
}

impl BlockSearchMode {
    /// `None` without passing rows. Brute force when the passing rows are at
    /// most `brute_force_percent` of the block, or at most `candidate_limit`
    /// or `min_graph_rows` rows.
    fn try_create(
        rows: BlockRows,
        candidate_limit: usize,
        brute_force_percent: usize,
        min_graph_rows: usize,
    ) -> Option<Self> {
        let bitmap = match rows {
            BlockRows::All => return Some(Self::Unfiltered),
            BlockRows::Rows(bitmap) => bitmap,
        };
        let passed = bitmap.true_count();
        if passed == 0 {
            return None;
        }
        if passed == bitmap.len() {
            return Some(Self::Unfiltered);
        }
        let scan = passed <= candidate_limit.max(min_graph_rows)
            || passed * 100 <= bitmap.len() * brute_force_percent;
        Some(if scan {
            Self::BruteForce(bitmap)
        } else {
            Self::Graph(bitmap)
        })
    }

    /// The passing rows; `None` when all rows pass.
    fn rows(&self) -> Option<&Bitmap> {
        match self {
            Self::Unfiltered => None,
            Self::Graph(rows) | Self::BruteForce(rows) => Some(rows),
        }
    }
}

/// The scores of every block of `results`, in block order.
fn all_scores(results: &[VectorPruneResult]) -> impl Iterator<Item = VectorScore> + Clone + '_ {
    results
        .iter()
        .flat_map(|result| result.scores.iter().copied())
}

/// Scores that pass the score filter, ranked so that the best is the lowest
/// (negated for descending order).
fn ranked_scores<'a>(
    results: &'a [VectorPruneResult],
    passed: &'a [Option<Bitmap>],
    asc: bool,
) -> impl Iterator<Item = VectorScore> + Clone + 'a {
    results
        .iter()
        .zip(passed)
        .flat_map(move |(result, passed)| {
            result
                .scores
                .iter()
                .enumerate()
                .filter(move |(i, _)| passed.as_ref().is_none_or(|bitmap| bitmap.get_bit(*i)))
                .map(
                    move |(_, score)| {
                        if asc { *score } else { score.negative_score() }
                    },
                )
        })
}

/// Whether `top_scores` has `limit` rows or more (with ties), all ranking before
/// the placeholder `f32::MAX` of unscored rows. Then the scan only needs these rows.
fn fills_topn(top_scores: &[VectorScore], limit: usize) -> bool {
    top_scores.len() >= limit
        && top_scores
            .iter()
            .all(|score| score.score < F32::from(f32::MAX))
}

/// The blocks with TopN rows, each with its TopN rows attached. The `index` of a
/// score is the position of its block in `results`, as returned by `score_blocks`.
fn topn_block_metas(
    results: Vec<VectorPruneResult>,
    top_scores: Vec<VectorScore>,
    rows_only: bool,
) -> Vec<(BlockMetaIndex, Arc<BlockMeta>)> {
    debug_assert!(results.iter().enumerate().all(|(i, r)| r.block_idx == i));
    let mut top_rows: Vec<Vec<(u32, F32)>> = vec![Vec::new(); results.len()];
    for score in top_scores {
        top_rows[score.index].push((score.row_idx, score.score));
    }
    results
        .into_iter()
        .zip(top_rows)
        .filter(|(_, scores)| !scores.is_empty())
        .map(|(result, scores)| result.into_block_meta(scores, rows_only))
        .collect()
}

/// Whether a sort key after the vector score can order rows with the same
/// score, as `id` in `ORDER BY d, id`.
fn has_tie_breaker(sort: &[(RemoteExpr<String>, bool, bool)]) -> bool {
    sort.iter().skip(1).any(|(expr, _, _)| {
        !matches!(expr, RemoteExpr::ColumnRef { id, .. } if id == VECTOR_SCORE_COL_NAME)
    })
}

/// The `limit` lowest scores of `scores` (callers negate scores for descending
/// order), plus, with `keep_ties`, the rows that tie with the last of them. Another
/// sort key, such as `id` in `ORDER BY d, id`, may choose any tied row, so all of
/// them are kept; without one, any tied row is a correct result.
fn topn_with_ties(
    scores: impl Iterator<Item = VectorScore> + Clone,
    limit: usize,
    keep_ties: bool,
) -> Vec<VectorScore> {
    if limit == 0 {
        return Vec::new();
    }
    let mut queue = FixedLengthPriorityQueue::new(limit);
    for score in scores.clone() {
        queue.push(score);
    }
    let mut top_scores = queue.into_sorted_vec();
    // With fewer rows than the limit, every row is already selected.
    if !keep_ties || top_scores.len() < limit {
        return top_scores;
    }
    let Some(last) = top_scores.iter().map(|score| score.score).max() else {
        return top_scores;
    };
    // Replace the selected rows at the last score with every row at that score.
    top_scores.retain(|score| score.score < last);
    top_scores.extend(scores.filter(|score| score.score == last));
    top_scores
}

/// Keeps the `candidate_limit` lowest scores (callers negate scores for descending
/// order), and their ties with `keep_ties`, and groups their row ids by block.
fn select_refine_candidates(
    scores: impl Iterator<Item = VectorScore> + Clone,
    candidate_limit: usize,
    keep_ties: bool,
) -> HashMap<usize, Vec<u32>> {
    let mut offsets: HashMap<usize, Vec<u32>> = HashMap::new();
    for score in topn_with_ties(scores, candidate_limit, keep_ties) {
        offsets.entry(score.index).or_default().push(score.row_idx);
    }
    offsets
}

struct VectorPruneCandidate {
    block_meta_index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    /// Score domain `(lower, upper)` and row count, from vector statistics.
    vector_stat: Option<((f32, f32), u64)>,
}

impl VectorPruneCandidate {
    fn score_lower_bound(&self) -> Option<f32> {
        self.vector_stat.map(|((lower_bound, _), _)| lower_bound)
    }
}

struct VectorPruneResult {
    /// The index of the block in this pruning batch: its position in the results
    /// of `score_blocks`, which numbers the blocks again after refinement.
    block_idx: usize,
    scores: Vec<VectorScore>,
    block_meta_index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
}

impl VectorPruneResult {
    /// Attaches `scores` (row, score). With `rows_only` the scan outputs only
    /// these rows; otherwise it outputs every row, and the other rows get the
    /// placeholder score.
    fn into_block_meta(
        self,
        scores: Vec<(u32, F32)>,
        rows_only: bool,
    ) -> (BlockMetaIndex, Arc<BlockMeta>) {
        let (rows, scores) = scores.into_iter().unzip();
        let mut block_meta_index = self.block_meta_index;
        block_meta_index.vector_index_matches = Some(IndexMatches {
            rows,
            scores: Some(scores),
            rows_only,
        });
        (block_meta_index, self.block_meta)
    }

    /// The block with the scores of all its scored rows attached.
    fn into_block_meta_with_all_scores(self) -> (BlockMetaIndex, Arc<BlockMeta>) {
        let scores = self
            .scores
            .iter()
            .map(|score| (score.row_idx, score.score))
            .collect::<Vec<_>>();
        self.into_block_meta(scores, false)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VectorScore {
    index: usize,
    row_idx: u32,
    score: F32,
}

impl Ord for VectorScore {
    fn cmp(&self, other: &Self) -> Ordering {
        // reverse order to keep lower score.
        other.score.cmp(&self.score)
    }
}

impl PartialOrd for VectorScore {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl VectorScore {
    // Create a modified vector score with negated score to reverse ordering
    fn negative_score(&self) -> Self {
        Self {
            index: self.index,
            row_idx: self.row_idx,
            score: -self.score,
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::F64;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::VectorColumn;
    use databend_storages_common_index::HNSWIndex;
    use databend_storages_common_table_meta::meta::Compression;

    use super::*;

    fn score() -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: VECTOR_SCORE_COL_NAME.to_string(),
            data_type: DataType::Number(NumberDataType::Float32),
            display_name: VECTOR_SCORE_COL_NAME.to_string(),
        })
    }

    fn constant(value: f64) -> Expr<String> {
        Expr::Constant(Constant {
            span: None,
            data_type: DataType::Number(NumberDataType::Float64),
            scalar: Scalar::Number(NumberScalar::Float64(F64::from(value))),
        })
    }

    fn call(name: &str, args: Vec<Expr<String>>) -> Expr<String> {
        check_function(None, name, &[], &args, &BUILTIN_FUNCTIONS).unwrap()
    }

    #[test]
    fn test_is_score_upper_bound() {
        let (d, c) = (score(), constant(0.5));
        for upper in [
            call("lt", vec![d.clone(), c.clone()]),
            call("gte", vec![c.clone(), d.clone()]),
            call("and_filters", vec![
                call("lt", vec![d.clone(), c.clone()]),
                call("lte", vec![d.clone(), c.clone()]),
            ]),
        ] {
            assert!(is_score_upper_bound(&upper));
        }
        // Lower bounds, ranges, other comparisons, and functions of the score,
        // which may not keep its order.
        for other in [
            call("gt", vec![d.clone(), c.clone()]),
            call("and_filters", vec![
                call("lt", vec![d.clone(), c.clone()]),
                call("gt", vec![d.clone(), c.clone()]),
            ]),
            call("eq", vec![d.clone(), c.clone()]),
            call("lt", vec![
                call("minus", vec![c.clone(), d.clone()]),
                c.clone(),
            ]),
        ] {
            assert!(!is_score_upper_bound(&other));
        }
    }

    /// An ascending TopN is searched through the graph, unless an upper bound on
    /// the score needs every passing row scored; other orders and score filters
    /// score every row.
    #[test]
    fn test_top_n_strategy() -> Result<()> {
        let (d, c) = (score(), constant(0.5));
        let strategy = |score: Option<Expr<String>>, columns: Option<Expr<String>>, asc| {
            // No test builds a `ColumnFilter`: as when the pruner cannot read them.
            TopNStrategy::from_conjuncts(ScoreConjuncts { score, columns }, asc, |_| Ok(None))
        };
        let upper = call("lt", vec![d.clone(), c.clone()]);
        let lower = call("gt", vec![d.clone(), c.clone()]);

        assert!(matches!(
            strategy(None, None, true)?,
            Some(TopNStrategy::Hnsw { columns: None })
        ));
        assert!(matches!(
            strategy(Some(upper.clone()), None, true)?,
            Some(TopNStrategy::ScoreBound { columns: None, .. })
        ));
        assert!(matches!(
            strategy(Some(lower.clone()), None, true)?,
            Some(TopNStrategy::Scores {
                asc: true,
                filter: Some(_)
            })
        ));
        assert!(matches!(
            strategy(Some(upper.clone()), None, false)?,
            Some(TopNStrategy::Scores { asc: false, .. })
        ));
        // Column filters are pruned with an upper bound only, and only if the
        // pruner can read them.
        assert!(strategy(Some(upper), Some(c.clone()), true)?.is_none());
        assert!(strategy(Some(lower), Some(c), true)?.is_none());
        // A volatile score filter runs again after reading: no pruning.
        let rand = call("gt", vec![d, call("rand", vec![])]);
        assert!(strategy(Some(rand.clone()), None, true)?.is_none());
        assert!(strategy(Some(rand), None, false)?.is_none());
        Ok(())
    }

    #[test]
    fn test_block_search_mode_try_create() {
        let mode = |passed: usize, rows: usize, candidates, min_graph_rows| {
            let bitmap = (0..rows).map(|i| i < passed).collect();
            match BlockSearchMode::try_create(
                BlockRows::Rows(bitmap),
                candidates,
                BRUTE_FORCE_PERCENT,
                min_graph_rows,
            ) {
                None => "none",
                Some(BlockSearchMode::Unfiltered) => "all",
                Some(BlockSearchMode::BruteForce(rows)) => {
                    assert_eq!(rows.true_count(), passed);
                    "scan"
                }
                Some(BlockSearchMode::Graph(rows)) => {
                    assert_eq!(rows.true_count(), passed);
                    "graph"
                }
            }
        };
        assert!(matches!(
            BlockSearchMode::try_create(BlockRows::All, 10, BRUTE_FORCE_PERCENT, 0),
            Some(BlockSearchMode::Unfiltered)
        ));
        assert_eq!(mode(0, 100, 10, 0), "none");
        assert_eq!(mode(100, 100, 10, 0), "all");
        // At most `BRUTE_FORCE_PERCENT` (20%) of the rows: scanned.
        assert_eq!(mode(20, 100, 10, 0), "scan");
        assert_eq!(mode(21, 100, 10, 0), "graph");
        // No more rows than the candidates: scanned, the graph would return them.
        assert_eq!(mode(30, 100, 30, 0), "scan");
        assert_eq!(mode(31, 100, 30, 0), "graph");
        // At most `min_graph_rows`: scanned, whatever their share.
        assert_eq!(mode(1000, 2000, 10, 1000), "scan");
        assert_eq!(mode(1001, 2000, 10, 1000), "graph");
    }

    /// A block passing more than `MIN_GRAPH_SEARCH_ROWS` rows is searched
    /// through the graph, which finds the nearest passing rows as scanning them
    /// does. As in qdrant's `test_filterable_hnsw`, the search is approximate and
    /// the graph random, so a few queries out of 100 may miss a row.
    #[test]
    fn test_filtered_graph_search_of_block() -> Result<()> {
        use rand::Rng as _;
        use rand::SeedableRng as _;

        // 16 dimensions: in 4, the graph keeps too few links per row, and a
        // filter rejecting a third of the rows cuts off about 100 passing rows.
        let (rows, dim, limit) = (2000, 16, 10);
        let (attempts, max_failures) = (100, 5);
        let mut rng = rand::rngs::StdRng::seed_from_u64(42);
        let values: Vec<F32> = (0..rows * dim)
            .map(|_| F32::from(rng.gen_range(-1.0_f32..1.0)))
            .collect();
        let column = Column::Vector(VectorColumn::Float32((values.into(), dim)));
        let (_, entries) = HNSWIndex::build(16, 64, 0, column, DistanceType::L2)?;
        let columns: Vec<_> = entries.iter().map(|entry| entry.to_column()).collect();
        let components: Vec<_> = columns
            .iter()
            .map(|column| column.as_binary().unwrap().index(0).unwrap())
            .collect();
        let index = HNSWIndex::open(DistanceType::L2, dim, rows, &components, None)?;

        // 1333 of the 2000 rows pass.
        let filter: Bitmap = (0..rows).map(|i| i % 3 != 0).collect();
        let Some(BlockSearchMode::Graph(passing)) = BlockSearchMode::try_create(
            BlockRows::Rows(filter.clone()),
            limit,
            BRUTE_FORCE_PERCENT,
            MIN_GRAPH_SEARCH_ROWS,
        ) else {
            panic!("expected a graph search");
        };

        // Compare scores, not rows: two rows may share an SQ8 score.
        let sorted = |mut points: Vec<ScoredPointOffset>| -> Vec<f32> {
            points.sort_by(|a, b| a.score.total_cmp(&b.score));
            points.into_iter().map(|point| point.score).collect()
        };
        let mut hits = 0;
        for _ in 0..attempts {
            let query: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect();
            // An ef of every row explores every passing row the graph reaches.
            let found = index.search_with_ef(limit, Some(rows), &query, false, Some(&passing))?;
            assert_eq!(found.len(), limit);
            assert!(found.iter().all(|point| filter.get_bit(point.idx as usize)));

            let mut nearest = sorted(index.generate_scores(rows as u32, &query, Some(&passing))?);
            assert_eq!(nearest.len(), filter.true_count());
            nearest.truncate(limit);
            if sorted(found) == nearest {
                hits += 1;
            }
        }
        assert!(
            attempts - hits <= max_failures,
            "hits: {hits} of {attempts}"
        );
        Ok(())
    }

    #[test]
    fn test_refine_candidate_budget_is_global() {
        let scores = [(0, 91, 0.5_f32), (0, 17, 0.2), (1, 42, 0.1), (2, 99, 0.9)]
            .into_iter()
            .map(|(index, row_idx, score)| VectorScore {
                index,
                row_idx,
                score: F32::from(score),
            })
            .collect::<Vec<_>>();
        for keep_ties in [false, true] {
            assert_eq!(
                select_refine_candidates(scores.iter().copied(), 2, keep_ties),
                HashMap::from([(0, vec![17]), (1, vec![42])])
            );
        }
        // Row 5 of block 2 ties with the last candidate.
        let mut scores = scores;
        scores.push(VectorScore {
            index: 2,
            row_idx: 5,
            score: F32::from(0.2_f32),
        });
        assert_eq!(
            select_refine_candidates(scores.iter().copied(), 2, true),
            HashMap::from([(0, vec![17]), (1, vec![42]), (2, vec![5])])
        );
        let candidates = select_refine_candidates(scores.iter().copied(), 2, false);
        assert_eq!(candidates.values().map(Vec::len).sum::<usize>(), 2);
        assert_eq!(candidates[&1], vec![42]);
    }

    #[test]
    fn test_topn_with_ties() {
        let scores = [(0, 1, 0.1_f32), (0, 7, 0.2), (1, 5, 0.2), (1, 3, 0.3)]
            .into_iter()
            .map(|(index, row_idx, score)| VectorScore {
                index,
                row_idx,
                score: F32::from(score),
            })
            .collect::<Vec<_>>();
        let rows = |limit, keep_ties| {
            let mut rows = topn_with_ties(scores.iter().copied(), limit, keep_ties)
                .into_iter()
                .map(|score| (score.index, score.row_idx))
                .collect::<Vec<_>>();
            rows.sort();
            rows
        };
        // The rows of both blocks with the last score 0.2 are kept.
        assert_eq!(rows(2, true), vec![(0, 1), (0, 7), (1, 5)]);
        assert_eq!(rows(3, true), vec![(0, 1), (0, 7), (1, 5)]);
        // No tie at the last score, or fewer rows than the limit.
        assert_eq!(rows(1, true), vec![(0, 1)]);
        assert_eq!(rows(5, true), vec![(0, 1), (0, 7), (1, 3), (1, 5)]);
        assert_eq!(rows(0, true), vec![]);
        // Without `keep_ties`, one of the tied rows fills the limit.
        let top = rows(2, false);
        assert_eq!(top.len(), 2);
        assert_eq!(top[0], (0, 1));
        assert!([(0, 7), (1, 5)].contains(&top[1]));
        assert_eq!(rows(3, false), vec![(0, 1), (0, 7), (1, 5)]);
    }

    #[test]
    fn test_has_tie_breaker() {
        let key = |name: &str| {
            (
                RemoteExpr::ColumnRef {
                    span: None,
                    id: name.to_string(),
                    data_type: DataType::Null,
                    display_name: name.to_string(),
                },
                true,
                false,
            )
        };
        let score = || key(VECTOR_SCORE_COL_NAME);
        assert!(!has_tie_breaker(&[score()]));
        assert!(!has_tie_breaker(&[score(), score()]));
        assert!(has_tie_breaker(&[score(), key("id")]));
    }

    #[test]
    fn test_fills_topn() {
        let scores = |values: &[f32]| {
            values
                .iter()
                .map(|&score| VectorScore {
                    index: 0,
                    row_idx: 0,
                    score: F32::from(score),
                })
                .collect::<Vec<_>>()
        };
        assert!(fills_topn(&scores(&[0.1, 0.2]), 2));
        // Ties with the last row beyond the limit.
        assert!(fills_topn(&scores(&[0.1, 0.2, 0.2]), 2));
        // Fewer rows than the limit, or scores that do not rank before the
        // placeholder of other rows.
        assert!(!fills_topn(&scores(&[0.1]), 2));
        assert!(!fills_topn(&scores(&[0.1, f32::MAX]), 2));
        assert!(!fills_topn(&scores(&[0.1, f32::NAN]), 2));
    }

    #[test]
    fn test_topn_block_metas() {
        let result = |block_idx: usize, row_count: u64| VectorPruneResult {
            block_idx,
            scores: Vec::new(),
            block_meta_index: BlockMetaIndex::default(),
            block_meta: Arc::new(BlockMeta::new(
                row_count,
                0,
                0,
                Default::default(),
                Default::default(),
                None,
                (format!("block_{block_idx}"), 0),
                None,
                0,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Compression::None,
                None,
            )),
        };
        // Rows 2 and 1 of block 0 and row 0 of block 1; block 2 has no TopN rows.
        let top_scores = [(0, 2, 0.1_f32), (1, 0, 0.2), (0, 1, 0.2)]
            .into_iter()
            .map(|(index, row_idx, score)| VectorScore {
                index,
                row_idx,
                score: F32::from(score),
            })
            .collect::<Vec<_>>();
        let blocks = |rows_only| {
            let results = vec![result(0, 4), result(1, 3), result(2, 2)];
            topn_block_metas(results, top_scores.clone(), rows_only)
                .into_iter()
                .map(|(index, meta)| (meta.location.0.clone(), index.vector_index_matches.unwrap()))
                .collect::<Vec<_>>()
        };
        let matches = |rows: &[u32], scores: &[f32], rows_only| IndexMatches {
            rows: rows.to_vec(),
            scores: Some(scores.iter().map(|score| F32::from(*score)).collect()),
            rows_only,
        };
        // Each block gets its TopN rows, and `rows_only` as given.
        for rows_only in [true, false] {
            assert_eq!(blocks(rows_only), vec![
                (
                    "block_0".to_string(),
                    matches(&[2, 1], &[0.1, 0.2], rows_only)
                ),
                ("block_1".to_string(), matches(&[0], &[0.2], rows_only)),
            ]);
        }
    }
}
