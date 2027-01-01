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
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::VectorIndexInfo;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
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
use databend_storages_common_index::Fp16QueryScorer;
use databend_storages_common_index::ScoredPointOffset;
use databend_storages_common_index::default_search_ef;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::IndexMatches;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::IndexFileLocation;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use log::debug;
use log::info;
use log::warn;
use tokio::sync::OwnedSemaphorePermit;

use crate::FuseStorageFormat;
use crate::io::BlockReader;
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

    /// `None` when a filter can only run after reading: it reads the score and
    /// other columns (`d < 0.5 OR id > 10`), is volatile (`d > rand()`), reads
    /// columns the pruner cannot read, or is a column filter with descending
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
            // A volatile filter runs again after reading, and may reject the
            // selected rows.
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
    /// For reading the vector column of blocks without an index file.
    schema: TableSchemaRef,
    read_settings: ReadSettings,
    distance_type: DistanceType,
    /// Only used to report blocks that REFRESH would index in this session.
    build_threshold: usize,
    block_thresholds: BlockThresholds,
    query_values: Vec<f32>,
    vector_distance_type: VectorDistanceType,
    vector_topn_param: Option<VectorTopNParam>,
    refine_options: VectorIndexSearchOptions,
    centroid_budget: Option<CentroidSearchBudget>,
}

/// Up to this many blocks with vector statistics all search alike.
const MAX_BLOCKS_WITHOUT_BUDGET: usize = 8;
/// At least this many blocks are near.
const MIN_NEAR_BLOCKS: usize = 4;
/// Percent of the ranked blocks that are near: the nearest centroids.
const NEAR_BLOCK_PERCENT: usize = 25;
/// Percent of the candidates and of the ef that far blocks search with.
const FAR_PERCENT: usize = 25;
/// At least this many of the nearest large blocks are not skipped.
const MIN_SEARCHED_BLOCKS: usize = 3;
/// A skipped block is farther than the nearest one by more than this fraction of the
/// largest radius.
const SKIP_RADIUS_FRACTION: f32 = 0.2;
/// The HNSW ef of a block grows up to this many times with its rows.
const MAX_EF_FACTOR: f64 = 4.0;

/// `(limit, ef)` of each block; a limit of 0 skips the block.
type BlockSearchBudgets = Arc<Vec<(usize, usize)>>;

/// The distance from the query to the centroid of a block, and the radius of the block.
type CentroidSphere = (f32, f32);

#[derive(Clone, Copy)]
struct RankedBlock {
    block_idx: usize,
    distance: f32,
    radius: f32,
    rows: usize,
}

/// HNSW search budget of each block of a vector TopN:
/// - the ef grows by `1 + log2(rows / base_rows)`, up to [`MAX_EF_FACTOR`];
/// - above [`MAX_BLOCKS_WITHOUT_BUDGET`] blocks, the [`NEAR_BLOCK_PERCENT`] with the
///   nearest centroids (at least [`MIN_NEAR_BLOCKS`]) search fully, the others with
///   [`FAR_PERCENT`] of the candidates and of the ef;
/// - with `enable_pruning`, blocks far from the query are skipped, see
///   [`Self::skipped_blocks`].
///
/// Only for the vector cluster key column, and only the blocks written under that
/// cluster key (one region of the layout model each) with packed vector statistics
/// are ranked; other blocks search as near ones.
#[derive(Clone, Copy, Debug)]
struct CentroidSearchBudget {
    /// Default rows per block for the vector dimension.
    base_rows: usize,
    /// The table's cluster key: blocks written under another, or none, are not ranked.
    cluster_key_id: u32,
    /// Whether far blocks may be skipped.
    enable_pruning: bool,
}

impl CentroidSearchBudget {
    fn scale(value: usize, percent: usize) -> usize {
        value.saturating_mul(percent).div_ceil(100)
    }

    /// The HNSW ef of a block with `rows` rows, for `ef`.
    fn block_ef(&self, ef: usize, rows: usize) -> usize {
        if rows <= self.base_rows {
            return ef;
        }
        let factor = (1.0 + (rows as f64 / self.base_rows as f64).log2()).min(MAX_EF_FACTOR);
        (ef as f64 * factor).ceil() as usize
    }

    /// The number of near blocks among `blocks` ranked ones.
    fn near_blocks(blocks: usize) -> usize {
        Self::scale(blocks, NEAR_BLOCK_PERCENT)
            .max(MIN_NEAR_BLOCKS)
            .min(blocks)
    }

    /// The `(limit, ef)` of a far block, for the `(limit, ef)` of a near one.
    fn far(limit: usize, ef: usize) -> (usize, usize) {
        let limit = Self::scale(limit, FAR_PERCENT).max(1);
        (limit, Self::scale(ef, FAR_PERCENT).max(limit))
    }

    /// The blocks that likely hold no TopN row, of `ranked` ones by distance. The query
    /// is outside their sphere, and their centroid farther than the nearest one by more
    /// than [`SKIP_RADIUS_FRACTION`] of the largest radius. A centroid alone does not tell:
    /// a block that mixes distant groups has it between them, far from the rows of both.
    ///
    /// Only blocks with more rows than the candidates are skipped or compared with. The
    /// others are cheap to search, and near ones, such as single inserted rows, would make
    /// every other block look far.
    fn skipped_blocks(ranked: &[RankedBlock], candidate_limit: usize) -> Vec<usize> {
        let large: Vec<_> = ranked
            .iter()
            .copied()
            .filter(|block| block.rows > candidate_limit)
            .collect();
        let Some(nearest) = large.first().map(|block| block.distance) else {
            return Vec::new();
        };
        let max_radius = large.iter().map(|block| block.radius).fold(0.0, f32::max);
        large
            .into_iter()
            .skip(MIN_SEARCHED_BLOCKS)
            .filter(|block| {
                block.distance > block.radius
                    && block.distance - nearest > max_radius * SKIP_RADIUS_FRACTION
            })
            .map(|block| block.block_idx)
            .collect()
    }

    /// `(limit, ef)` of each block from its sphere (`None` without statistics) and
    /// rows; `None` when all blocks search alike.
    fn block_budgets(
        &self,
        blocks: &[(Option<CentroidSphere>, usize)],
        candidate_limit: usize,
        ef: usize,
    ) -> Option<Vec<(usize, usize)>> {
        let mut ranked = blocks
            .iter()
            .enumerate()
            .filter_map(|(block_idx, &(sphere, rows))| {
                sphere.map(|(distance, radius)| RankedBlock {
                    block_idx,
                    distance,
                    radius,
                    rows,
                })
            })
            .collect::<Vec<_>>();
        if ranked.len() <= MAX_BLOCKS_WITHOUT_BUDGET {
            return None;
        }
        ranked.sort_by(|left, right| left.distance.total_cmp(&right.distance));
        let near_blocks = Self::near_blocks(ranked.len());
        let mut budgets = blocks
            .iter()
            .map(|(_, rows)| {
                let ef = self.block_ef(ef, *rows).max(candidate_limit);
                (candidate_limit, ef)
            })
            .collect::<Vec<_>>();
        for block in ranked.iter().skip(near_blocks) {
            let (limit, ef) = budgets[block.block_idx];
            budgets[block.block_idx] = Self::far(limit, ef);
        }
        if self.enable_pruning {
            for block_idx in Self::skipped_blocks(&ranked, candidate_limit) {
                budgets[block_idx] = (0, 0);
            }
        }
        Some(budgets)
    }
}

impl VectorIndexPruner {
    pub fn create(
        pruning_ctx: Arc<PruningContext>,
        schema: TableSchemaRef,
        vector_index: VectorIndexInfo,
        push_down: &PushDownInfo,
        cluster_column: Option<(ColumnId, u32)>,
        block_thresholds: BlockThresholds,
    ) -> Result<Self> {
        let filters = push_down.effective_filters(&BUILTIN_FUNCTIONS);
        let sort = &push_down.order_by;
        let limit = push_down.limit;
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
        let enable_pruning = query_settings.get_enable_vector_block_pruning()?;
        // See `CentroidSearchBudget` for why only the vector cluster key column.
        let centroid_budget = cluster_column
            .filter(|(column_id, _)| *column_id == vector_index.column_id)
            .map(|(_, cluster_key_id)| CentroidSearchBudget {
                base_rows: BlockThresholds::default_vector_min_rows(query_values.len()),
                cluster_key_id,
                enable_pruning,
            });
        let build_threshold = query_settings.get_vector_index_build_threshold()? as usize;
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
                let candidate_limit = refine_options.candidates(limit);
                TopNStrategy::try_create(
                    &pruning_ctx,
                    &func_ctx,
                    schema.clone(),
                    filters.as_ref(),
                    *asc,
                )?
                .map(|strategy| VectorTopNParam {
                    strategy,
                    limit,
                    candidate_limit,
                    keep_ties: has_tie_breaker(sort),
                })
            }
            _ => None,
        };

        Ok(Self {
            func_ctx,
            pruning_ctx,
            vector_index,
            vector_reader,
            schema,
            read_settings: settings,
            distance_type,
            build_threshold,
            block_thresholds,
            query_values,
            vector_distance_type,
            vector_topn_param,
            refine_options,
            centroid_budget,
        })
    }

    /// Prunes the blocks and attaches the vector scores of their rows:
    ///
    /// 1. [`TopNStrategy::Hnsw`]: HNSW search of each block, then FP16
    ///    refinement of the candidates when enabled.
    /// 2. [`TopNStrategy::ScoreBound`]: every row the column filters pass is
    ///    scored, then the bound applied.
    /// 3. [`TopNStrategy::Scores`]: every row is scored.
    /// 4. Not a prunable TopN: every row is scored and no block pruned.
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
                    .filter_blocks_for_search(columns, metas, candidate_limit)
                    .await?;
                if metas.is_empty() {
                    return Ok(Vec::new());
                }
                (metas, Some(block_modes))
            }
            None => (self.prune_by_vector_stats(metas, param.limit)?, None),
        };

        // Far blocks return fewer candidates, or are skipped. Column filters break the
        // budget's assumption that passing rows are near the centroid.
        let mut budgets = match columns {
            Some(_) => None,
            None => self.block_search_budgets(&metas, candidate_limit)?,
        };
        let mut metas = metas;
        let mut results = loop {
            let results = self
                .score_candidates(
                    metas,
                    block_modes.clone(),
                    budgets.clone(),
                    candidate_limit,
                    keep_ties,
                )
                .await?;
            if budgets.is_none() || !short_of_limit(&results, param.limit) {
                break results;
            }
            // Far or skipped blocks may hold the rows that are missing: search again
            // without a budget, so that short of the limit every valid row is scored.
            debug!(
                "Vector centroid budget left fewer than {} candidates, searching without it",
                param.limit
            );
            budgets = None;
            metas = results
                .into_iter()
                .map(|result| (result.block_meta_index, result.block_meta))
                .collect();
        };

        if self.refine_options.refine_factor.is_some() {
            results = self
                .refine_candidates(results, candidate_limit, keep_ties)
                .await?;
        }
        let passed = vec![None; results.len()];
        let top_scores = topn_with_ties(
            ranked_scores(&results, &passed, true),
            param.limit,
            keep_ties,
        );
        // Short of the limit, every row of every block is output, the rows outside
        // the TopN (such as NULL vectors) with the placeholder score.
        let rows_only = scan_top_rows_only(&top_scores, param.limit);
        Ok(topn_block_metas(results, top_scores, rows_only))
    }

    /// The candidates of each block of a TopN: its `candidate_limit` nearest rows (the
    /// `(limit, ef)` of `budgets`, if any), and their ties with `keep_ties`.
    async fn score_candidates(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
        block_modes: Option<Arc<Vec<BlockSearchMode>>>,
        budgets: Option<BlockSearchBudgets>,
        candidate_limit: usize,
        keep_ties: bool,
    ) -> Result<Vec<VectorPruneResult>> {
        self.score_blocks(metas, move |reader, block_idx, row_count, source| {
            let block_modes = block_modes.clone();
            let budgets = budgets.clone();
            async move {
                let budget = budgets.as_ref().map(|budgets| budgets[block_idx]);
                if matches!(budget, Some((0, _))) {
                    return Ok(Vec::new());
                }
                let mode = block_modes
                    .as_ref()
                    .map(|block_modes| &block_modes[block_idx]);
                let rows = mode.and_then(BlockSearchMode::rows);
                // A block without an index file is scored row by row.
                if let BlockVectors::Index(location) = &source
                    && !matches!(mode, Some(BlockSearchMode::BruteForce(_)))
                {
                    let limit = budget.map_or(candidate_limit, |(limit, _)| limit);
                    let ef = budget.map(|(_, ef)| ef);
                    let found = reader
                        .prune_with_ef(limit, ef, keep_ties, row_count, location, rows)
                        .await?;
                    // A filtered search may miss passing rows: score all of them instead.
                    if rows.is_none() || found.len() >= limit {
                        return Ok(found);
                    }
                }
                let mut scores = source.scores(&reader, row_count, rows, false).await?;
                if !keep_ties && scores.len() > candidate_limit {
                    scores.sort_by(|a, b| a.score.total_cmp(&b.score));
                    scores.truncate(candidate_limit);
                }
                Ok(scores)
            }
        })
        .await
    }

    /// Ascending TopN under an upper bound on the score, from the scores (FP16
    /// when refined) of every row that `columns` pass.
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
            .score_blocks(metas, move |reader, block_idx, row_count, source| {
                let block_rows = block_rows.clone();
                async move {
                    let rows = block_rows
                        .as_ref()
                        .and_then(|block_rows| block_rows[block_idx].as_ref());
                    source.scores(&reader, row_count, rows, refine).await
                }
            })
            .await?;
        let passed = self.eval_score_filters(Some(max_score), &results)?;
        let top_scores = topn_with_ties(
            ranked_scores(&results, &passed, true),
            param.limit,
            param.keep_ties,
        );
        // Every row that may pass is scored: the others need not be read.
        Ok(topn_block_metas(results, top_scores, true))
    }

    /// Drops the blocks that cannot hold TopN rows, by vector statistics. Only
    /// without refinement: statistics bound the Float32 vectors, not FP16 scores.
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

    /// Drops the blocks without rows passing `column_filter`, and chooses how each
    /// other block is searched.
    async fn filter_blocks_for_search(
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

    /// TopN with a score filter or in descending order, from the scores of every
    /// row. A selected block keeps only its TopN rows, or all its rows.
    async fn vector_index_topn_prune(
        &self,
        param: &VectorTopNParam,
        asc: bool,
        filter: Option<&Expr>,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        // Every row is scored: a row without a score would get the placeholder,
        // which ranks first in descending order and passes a lower bound. With
        // refinement, the FP16 data of each block is read whole.
        let refine = self.refine_options.refine_factor.is_some();
        let results = self
            .score_blocks(metas, move |reader, _, row_count, source| async move {
                source.scores(&reader, row_count, None, refine).await
            })
            .await?;

        let passed = self.eval_score_filters(filter, &results)?;
        let top_scores = topn_with_ties(
            ranked_scores(&results, &passed, asc),
            param.limit,
            param.keep_ties,
        );
        // Read only the TopN rows (and their ties) for ascending order.
        let rows_only = asc && scan_top_rows_only(&top_scores, param.limit);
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

    /// Rescores with FP16 the `candidate_limit` best approximate candidates of all
    /// blocks, and their ties with `keep_ties`. Blocks without an index file keep
    /// their exact scores. Returns every block, in order.
    async fn refine_candidates(
        &self,
        mut results: Vec<VectorPruneResult>,
        candidate_limit: usize,
        keep_ties: bool,
    ) -> Result<Vec<VectorPruneResult>> {
        debug_assert!(results.iter().enumerate().all(|(i, r)| r.block_idx == i));
        let start = Instant::now();
        // Candidates of indexed blocks only: the exact scores of the others do not
        // rank against SQ8 scores.
        let indexed_scores = results
            .iter()
            .filter(|result| result.indexed)
            .flat_map(|result| result.scores.iter().copied());
        let top_scores = topn_with_ties(indexed_scores, candidate_limit, keep_ties);
        let candidate_rows = top_scores.len();
        let mut candidates: Vec<Vec<VectorScore>> = vec![Vec::new(); results.len()];
        for score in top_scores {
            candidates[score.index].push(score);
        }
        // Indexed blocks with candidates: position in `results`, and offsets.
        let mut block_indexes = Vec::new();
        let mut block_offsets: Vec<Vec<u32>> = Vec::new();
        let mut metas = Vec::new();
        for (result, candidates) in results.iter_mut().zip(candidates) {
            if !result.indexed {
                continue;
            }
            result.scores.clear();
            if !candidates.is_empty() {
                block_indexes.push(result.block_idx);
                block_offsets.push(candidates.iter().map(|score| score.row_idx).collect());
                // Given back below.
                let block_meta_index = std::mem::take(&mut result.block_meta_index);
                metas.push((block_meta_index, result.block_meta.clone()));
            }
        }
        let block_offsets = Arc::new(block_offsets);
        let refined_results = self
            .score_blocks(metas, move |reader, block_idx, row_count, source| {
                let block_offsets = block_offsets.clone();
                async move {
                    let BlockVectors::Index(location) = source else {
                        return Err(ErrorCode::Internal("Refining a block without index file"));
                    };
                    let offsets = &block_offsets[block_idx];
                    reader.refine_scores(row_count, &location, offsets).await
                }
            })
            .await?;
        info!(
            "Vector FP16 refine: candidate_rows={candidate_rows}, blocks={}, elapsed_ms={}",
            refined_results.len(),
            start.elapsed().as_millis()
        );
        for refined_result in refined_results {
            let block_idx = block_indexes[refined_result.block_idx];
            let result = &mut results[block_idx];
            result.block_meta_index = refined_result.block_meta_index;
            result.scores = refined_result
                .scores
                .into_iter()
                .map(|score| VectorScore {
                    index: block_idx,
                    ..score
                })
                .collect();
        }
        Ok(results)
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

    /// Evaluates the score-only predicate `filter_expr` for each of `scores`.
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

    /// The scores of all rows, without pruning.
    async fn vector_index_scores(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let start = Instant::now();
        // With refinement, FP16 scores as in a refined TopN, so a row's score does
        // not depend on the query having a limit.
        let refine = self.refine_options.refine_factor.is_some();
        let scoring = self.score_blocks(metas, move |reader, _, row_count, source| async move {
            source.scores(&reader, row_count, None, refine).await
        });
        let results = self
            .pruning_ctx
            .pruning_cost
            .measure_async(PruningCostKind::BlocksVector, scoring)
            .await?;
        // Every block is kept, all-NULL ones too: unscored rows get the placeholder.
        let metas = results
            .into_iter()
            .map(VectorPruneResult::into_block_meta_with_all_scores)
            .collect();

        let elapsed = start.elapsed().as_millis() as u64;
        metrics_inc_block_vector_index_pruning_milliseconds(elapsed);
        info!("Vector index calculate score elapsed: {elapsed}");
        Ok(metas)
    }

    /// `(limit, ef)` of each block, see [`CentroidSearchBudget`]; `None` when all alike.
    fn block_search_budgets(
        &self,
        metas: &[(BlockMetaIndex, Arc<BlockMeta>)],
        candidate_limit: usize,
    ) -> Result<Option<BlockSearchBudgets>> {
        let Some(budget) = self.centroid_budget else {
            return Ok(None);
        };
        let blocks = metas
            .iter()
            .map(|(_, block_meta)| {
                let rows = block_meta.row_count as usize;
                if !written_under_cluster_key(block_meta, budget.cluster_key_id) {
                    return Ok((None, rows));
                }
                let Some(stats) = block_meta.packed_vector_column_statistics(
                    self.vector_index.column_id,
                    self.vector_distance_type,
                ) else {
                    return Ok((None, rows));
                };
                let distance =
                    stats.centroid_distance(&self.query_values, self.vector_distance_type)?;
                Ok((Some((distance, stats.radius.0)), rows))
            })
            .collect::<Result<Vec<_>>>()?;
        // As the HNSW search without an ef.
        let ef = self
            .refine_options
            .search_ef
            .unwrap_or_else(|| default_search_ef(candidate_limit))
            .max(candidate_limit);
        let Some(budgets) = budget.block_budgets(&blocks, candidate_limit, ef) else {
            return Ok(None);
        };
        let skipped = budgets.iter().filter(|(limit, _)| *limit == 0).count();
        let far = budgets
            .iter()
            .filter(|(limit, _)| (1..candidate_limit).contains(limit))
            .count();
        let max_ef = budgets.iter().map(|(_, ef)| *ef).max().unwrap_or(ef);
        info!(
            "Vector centroid budget {budget:?}: blocks={}, far={far}, skipped={skipped}, without_stats={}, candidates={candidate_limit}, ef={ef}, max ef={max_ef}, far limit={:?}",
            metas.len(),
            blocks.iter().filter(|(sphere, _)| sphere.is_none()).count(),
            budgets
                .iter()
                .map(|(limit, _)| *limit)
                .filter(|limit| (1..candidate_limit).contains(limit))
                .min(),
        );
        Ok(Some(Arc::new(budgets)))
    }

    /// Reads and scores the vector column of blocks without an index file.
    fn column_reader(&self) -> Result<VectorColumnReader> {
        let column_id = self.vector_index.column_id;
        let index = self
            .schema
            .fields()
            .iter()
            .position(|field| field.column_id() == column_id)
            .ok_or_else(|| {
                ErrorCode::Internal(format!("Vector index column {column_id} not in schema"))
            })?;
        let reader = BlockReader::create(
            self.pruning_ctx.ctx.clone(),
            self.pruning_ctx.file_owner.clone(),
            self.pruning_ctx.dal.clone(),
            self.schema.clone(),
            Projection::Columns(vec![index]),
            self.pruning_ctx.ctx.cache_policy(),
        )?;
        Ok(VectorColumnReader {
            reader,
            settings: self.read_settings,
            scorer: Fp16QueryScorer::new(self.query_values.clone(), self.distance_type),
            as_fp16: self.refine_options.refine_factor.is_some(),
        })
    }

    /// Runs `op` on every block concurrently, returning the scores in block order.
    /// `op` gets the block position, and its index file or, without one, its vector column.
    async fn score_blocks<F, Fut>(
        &self,
        metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
        op: F,
    ) -> Result<Vec<VectorPruneResult>>
    where
        F: Fn(VectorIndexReader, usize, usize, BlockVectors) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Vec<ScoredPointOffset>>> + Send,
    {
        let index = &self.vector_index;
        let mut column_reader: Option<Arc<VectorColumnReader>> = None;
        let (mut column_blocks, mut column_rows, mut unbuilt_blocks) = (0, 0, 0);
        let mut sources = Vec::with_capacity(metas.len());
        for (_, block_meta) in &metas {
            let source = match block_meta.vector_index_file(&index.index_name, &index.index_version)
            {
                Some(location) => BlockVectors::Index(location),
                None => {
                    // The writer may have used different thresholds, or the index is ASYNC.
                    if self.block_thresholds.should_build_vector_index(
                        self.build_threshold,
                        block_meta.row_count as usize,
                        block_meta.block_size as usize,
                        block_meta.file_size as usize,
                    ) {
                        unbuilt_blocks += 1;
                    }
                    column_blocks += 1;
                    column_rows += block_meta.row_count;
                    let column_reader = match &column_reader {
                        Some(column_reader) => column_reader.clone(),
                        None => column_reader
                            .insert(Arc::new(self.column_reader()?))
                            .clone(),
                    };
                    BlockVectors::Column(column_reader, block_meta.clone())
                }
            };
            sources.push(source);
        }
        if unbuilt_blocks > 0 {
            warn!(
                "Vector index {}: {column_blocks} of {} blocks without index file, {column_rows} rows scored from the vector column; REFRESH VECTOR INDEX would index {unbuilt_blocks} of them",
                index.index_name,
                metas.len()
            );
        } else if column_blocks > 0 {
            info!(
                "Vector index {}: {column_blocks} of {} blocks without index file, {column_rows} rows scored from the vector column",
                index.index_name,
                metas.len()
            );
        }
        let mut metas = metas.into_iter().zip(sources).enumerate();
        let tasks = std::iter::from_fn(|| {
            if self.pruning_ctx.check_aborting().is_err() {
                return None;
            }
            let (block_idx, ((block_meta_index, block_meta), source)) = metas.next()?;
            let reader = self.vector_reader.clone();
            let op = op.clone();
            let pruning_ctx = self.pruning_ctx.clone();
            Some(move |permit: OwnedSemaphorePermit| async move {
                let _permit = permit;
                pruning_ctx.check_aborting()?;
                let row_count = block_meta.row_count as usize;
                let indexed = matches!(source, BlockVectors::Index(_));
                let scores = op(reader, block_idx, row_count, source)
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
                    indexed,
                    block_meta_index,
                    block_meta,
                })
            })
        });

        // The pruning runtime keeps the CPU bound index search within `max_threads`,
        // see `PruningRuntime::create`; the semaphore keeps its reads within the I/O limit.
        let semaphore = self.pruning_ctx.pruning_semaphore.clone();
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
        let Some(vector_stat) = block_meta
            .vector_column_statistics(self.vector_index.column_id, self.vector_distance_type)
        else {
            return Ok(None);
        };

        let score_domain =
            vector_stat.distance_domain(&self.query_values, self.vector_distance_type)?;
        Ok(Some((score_domain, vector_stat.row_count)))
    }
}

/// Score passing rows directly when at most this percentage of the block passes.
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
    /// Graph search skipping the rows that fail; scored row by row when it finds
    /// fewer than the candidates.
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

/// Whether `block_meta` was written under the cluster key `cluster_key_id`, so its
/// rows were laid out by the vector layout model.
fn written_under_cluster_key(block_meta: &BlockMeta, cluster_key_id: u32) -> bool {
    block_meta
        .cluster_stats
        .as_ref()
        .is_some_and(|stats| stats.cluster_key_id == cluster_key_id)
}

/// A block's index file, or its vector column when it has none.
#[derive(Clone)]
enum BlockVectors {
    Index(IndexFileLocation),
    Column(Arc<VectorColumnReader>, Arc<BlockMeta>),
}

impl BlockVectors {
    /// Scores of the valid rows of `rows` (all valid rows without it): SQ8, or FP16
    /// with `refined`, from the index file; see [`VectorColumnReader`] otherwise.
    async fn scores(
        &self,
        reader: &VectorIndexReader,
        row_count: usize,
        rows: Option<&Bitmap>,
        refined: bool,
    ) -> Result<Vec<ScoredPointOffset>> {
        match self {
            Self::Index(location) if refined => {
                reader
                    .generate_refined_scores(row_count, location, rows)
                    .await
            }
            Self::Index(location) => reader.generate_scores(row_count, location, rows).await,
            Self::Column(column_reader, block_meta) => column_reader.scores(block_meta, rows).await,
        }
    }
}

/// Scores the vector column of blocks without an index file. It is read on every
/// query and not cached: such blocks wait for compaction, recluster or REFRESH, and
/// their vectors would evict those of indexed blocks.
struct VectorColumnReader {
    /// Reads the vector column alone.
    reader: Arc<BlockReader>,
    settings: ReadSettings,
    /// With the original query, as refinement.
    scorer: Fp16QueryScorer,
    /// With refinement, scores as FP16 like refined candidates; exactly otherwise.
    as_fp16: bool,
}

impl VectorColumnReader {
    /// Scores of the valid rows of `rows`, or of all valid rows without it.
    async fn scores(
        &self,
        block_meta: &BlockMeta,
        rows: Option<&Bitmap>,
    ) -> Result<Vec<ScoredPointOffset>> {
        let block = self
            .reader
            .read_by_meta(&self.settings, block_meta, &FuseStorageFormat::Parquet)
            .await?;
        if block.num_rows() != block_meta.row_count as usize || block.num_columns() != 1 {
            return Err(ErrorCode::StorageOther("Invalid vector column read"));
        }
        let column = block.get_by_offset(0).to_column();
        self.scorer.score_column(&column, rows, self.as_fp16)
    }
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

/// Whether the blocks returned fewer than `limit` candidates in all.
fn short_of_limit(results: &[VectorPruneResult], limit: usize) -> bool {
    results
        .iter()
        .map(|result| result.scores.len())
        .sum::<usize>()
        < limit
}

/// Whether the scan needs only the rows of `top_scores`: `limit` rows or more,
/// all ranking before the placeholder `f32::MAX` of unscored rows.
fn scan_top_rows_only(top_scores: &[VectorScore], limit: usize) -> bool {
    top_scores.len() >= limit
        && top_scores
            .iter()
            .all(|score| score.score < F32::from(f32::MAX))
}

/// The blocks with TopN rows, each with its TopN rows attached; every block
/// without `rows_only`. The `index` of a score is the position of its block in
/// `results`.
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
        .filter(|(_, scores)| !rows_only || !scores.is_empty())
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

/// The `limit` lowest scores of `scores` (negated for descending order), and
/// with `keep_ties` every row that ties with the last of them, for a later sort
/// key to choose among.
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
    /// The position of the block in the results of `score_blocks`, kept by
    /// refinement.
    block_idx: usize,
    scores: Vec<VectorScore>,
    /// Scored from the index file; otherwise exactly, from the vector column.
    indexed: bool,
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
    /// The score negated, to rank in descending order.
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
    use databend_storages_common_table_meta::meta::ClusterStatistics;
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
        check_function(None, name, &[], args, &BUILTIN_FUNCTIONS).unwrap()
    }

    /// Scores from (block index, row, score).
    fn vector_scores(scores: &[(usize, u32, f32)]) -> Vec<VectorScore> {
        scores
            .iter()
            .map(|&(index, row_idx, score)| VectorScore {
                index,
                row_idx,
                score: F32::from(score),
            })
            .collect()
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

    /// Compare filtered graph search with an exact scan. The graph is random
    /// and the search approximate, so a few queries out of 100 may miss a row.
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
    fn test_topn_with_ties() {
        let scores = vector_scores(&[(0, 1, 0.1), (0, 7, 0.2), (1, 5, 0.2), (1, 3, 0.3)]);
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
    fn test_scan_top_rows_only() {
        let scores =
            |values: &[f32]| vector_scores(&values.iter().map(|&v| (0, 0, v)).collect::<Vec<_>>());
        assert!(scan_top_rows_only(&scores(&[0.1, 0.2]), 2));
        // Ties with the last row beyond the limit.
        assert!(scan_top_rows_only(&scores(&[0.1, 0.2, 0.2]), 2));
        // Fewer rows than the limit, or scores that do not rank before the
        // placeholder of other rows.
        assert!(!scan_top_rows_only(&scores(&[0.1]), 2));
        assert!(!scan_top_rows_only(&scores(&[0.1, f32::MAX]), 2));
        assert!(!scan_top_rows_only(&scores(&[0.1, f32::NAN]), 2));
    }

    /// The search result of block `block_idx` (located at `block_{block_idx}`),
    /// without scores.
    fn prune_result(block_idx: usize) -> VectorPruneResult {
        VectorPruneResult {
            block_idx,
            scores: Vec::new(),
            indexed: true,
            block_meta_index: BlockMetaIndex::default(),
            block_meta: Arc::new(BlockMeta::new(
                0,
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
        }
    }

    /// 8 blocks with 1 candidate and a far block cut to 25 are short of a limit of
    /// 100, so the TopN searches again without a budget; 100 candidates are not.
    #[test]
    fn test_short_of_limit() {
        let candidates = |block_idx: usize, rows: u32| {
            let mut result = prune_result(block_idx);
            result.scores = (0..rows)
                .map(|row_idx| VectorScore {
                    index: block_idx,
                    row_idx,
                    score: F32::from(row_idx as f32),
                })
                .collect();
            result
        };
        let mut results = (0..8).map(|block| candidates(block, 1)).collect::<Vec<_>>();
        results.push(candidates(8, 25));
        assert!(short_of_limit(&results, 100));
        assert!(!short_of_limit(&results, 33));
        results[8] = candidates(8, 100);
        assert!(!short_of_limit(&results, 100));
    }

    /// Only blocks written under the table's cluster key are ranked by centroid.
    #[test]
    fn test_written_under_cluster_key() {
        let mut block_meta = (*prune_result(0).block_meta).clone();
        assert!(!written_under_cluster_key(&block_meta, 3));
        block_meta.cluster_stats = Some(ClusterStatistics::new(3, vec![], vec![], 0));
        assert!(written_under_cluster_key(&block_meta, 3));
        assert!(!written_under_cluster_key(&block_meta, 4));
    }

    #[test]
    fn test_centroid_search_budgets() {
        let budget = CentroidSearchBudget {
            base_rows: 1000,
            cluster_key_id: 0,
            enable_pruning: false,
        };
        // The ef grows with the log of the rows beyond 1000, up to 4 times.
        assert_eq!(budget.block_ef(40, 500), 40);
        assert_eq!(budget.block_ef(40, 1000), 40);
        assert_eq!(budget.block_ef(40, 4000), 120);
        assert_eq!(budget.block_ef(40, 64000), 160);
        // 25% of the blocks are near, at least 4.
        assert_eq!(CentroidSearchBudget::near_blocks(9), 4);
        assert_eq!(CentroidSearchBudget::near_blocks(37), 10);
        assert_eq!(CentroidSearchBudget::near_blocks(97), 25);
        // Far blocks search with 25% of the candidates and of the ef, at least 1.
        assert_eq!(CentroidSearchBudget::far(200, 800), (50, 200));
        assert_eq!(CentroidSearchBudget::far(100, 100), (25, 25));
        assert_eq!(CentroidSearchBudget::far(1, 1), (1, 1));

        // Up to 8 blocks with statistics all search alike.
        let blocks = (0..8)
            .map(|distance| (Some((distance as f32, 0.0)), 1000))
            .chain([(None, 1000)])
            .collect::<Vec<_>>();
        assert_eq!(budget.block_budgets(&blocks, 10, 40), None);

        // 40 blocks, ranked by their index in reverse: blocks 30 to 39 are near.
        // Block 39 has 4000 rows and block 0 64000; block 40 has no statistics.
        let mut blocks = (0..40)
            .map(|block_idx| (Some(((40 - block_idx) as f32, 0.0)), 1000))
            .chain([(None, 1000)])
            .collect::<Vec<_>>();
        blocks[39].1 = 4000;
        blocks[0].1 = 64000;
        let budgets = budget.block_budgets(&blocks, 100, 400).unwrap();
        // The 30 far blocks search with 25 candidates and a quarter of the ef.
        assert_eq!(budgets[0], (25, 400));
        assert!(budgets[1..30].iter().all(|budget| *budget == (25, 100)));
        assert!(budgets[30..39].iter().all(|budget| *budget == (100, 400)));
        assert_eq!(budgets[39], (100, 1200));
        assert_eq!(budgets[40], (100, 400));
        // The ef never drops below the candidates.
        let budgets = budget.block_budgets(&blocks, 100, 100).unwrap();
        assert_eq!(budgets[1], (25, 25));
        assert_eq!(budgets[30], (100, 100));
    }

    #[test]
    fn test_centroid_block_pruning() {
        let budgets = |enable_pruning, blocks: &[(f32, f32, usize)]| {
            let input: Vec<_> = blocks
                .iter()
                .map(|&(d, r, rows)| (Some((d, r)), rows))
                .chain([(None, 1000)])
                .collect();
            CentroidSearchBudget {
                base_rows: 1000,
                cluster_key_id: 0,
                enable_pruning,
            }
            .block_budgets(&input, 100, 400)
        };
        let (full, far, skip) = ((100, 400), (25, 100), (0, 0));

        // max_radius=1.3 -> skip when distance > radius and distance - 0.5 > 0.26;
        // keeps inside-sphere (1.2, 1.3), small (1.6, 0.0, 100), and no-stats blocks.
        let blocks = [
            (0.5, 0.8, 1000),
            (0.52, 0.8, 1000),
            (1.5, 0.8, 1000),
            (0.6, 0.8, 1000),
            (0.9, 0.8, 1000),
            (0.68, 0.6, 1000),
            (1.2, 1.3, 1000),
            (1.4, 0.5, 1000),
            (0.62, 0.8, 1000),
            (1.6, 0.0, 100),
        ];
        assert_eq!(
            budgets(true, &blocks),
            Some(vec![
                full, full, skip, full, skip, far, far, skip, full, far, full
            ])
        );
        assert_eq!(
            budgets(false, &blocks),
            Some(vec![
                full, full, far, full, far, far, far, far, full, far, full
            ])
        );

        // Small near blocks do not skew `nearest` (0.5) for large blocks.
        let mut small_near = vec![(0.1, 0.0, 100); 4];
        small_near.extend([
            (0.5, 0.8, 1000),
            (0.55, 0.8, 1000),
            (0.6, 0.8, 1000),
            (0.65, 0.3, 1000),
            (1.5, 0.8, 1000),
        ]);
        assert_eq!(
            budgets(true, &small_near),
            Some(vec![full, full, full, full, far, far, far, far, skip, full])
        );

        // Keeps >= 3 nearest large blocks (+ 1 unranked), <= 8 ranked returns None, NaN never skips.
        let chain: Vec<_> = (1..=9).map(|i| (i as f32, 0.1, 1000)).collect();
        assert_eq!(
            budgets(true, &chain)
                .unwrap()
                .iter()
                .filter(|b| **b != skip)
                .count(),
            4
        );
        assert_eq!(budgets(true, &chain[..8]), None);
        assert!(
            budgets(true, &[(f32::NAN, 0.1, 1000); 9])
                .unwrap()
                .iter()
                .all(|b| *b != skip)
        );
    }

    #[test]
    fn test_topn_block_metas() {
        // Rows 2 and 1 of block 0 and row 0 of block 1; blocks 2 and 3 have no
        // TopN rows.
        let top_scores = vector_scores(&[(0, 2, 0.1), (1, 0, 0.2), (0, 1, 0.2)]);
        let blocks = |rows_only| {
            let results = (0..4).map(prune_result).collect();
            topn_block_metas(results, top_scores.clone(), rows_only)
                .into_iter()
                .map(|(index, meta)| (meta.location.0.clone(), index.vector_index_matches.unwrap()))
                .collect::<Vec<_>>()
        };
        let matches = |name: &str, rows: &[u32], scores: &[f32], rows_only| {
            (name.to_string(), IndexMatches {
                rows: rows.to_vec(),
                scores: Some(scores.iter().map(|score| F32::from(*score)).collect()),
                rows_only,
            })
        };
        // Only the TopN rows of the blocks with one.
        assert_eq!(blocks(true), vec![
            matches("block_0", &[2, 1], &[0.1, 0.2], true),
            matches("block_1", &[0], &[0.2], true),
        ]);
        // The scan outputs every row: the blocks without TopN rows are kept too.
        assert_eq!(blocks(false), vec![
            matches("block_0", &[2, 1], &[0.1, 0.2], false),
            matches("block_1", &[0], &[0.2], false),
            matches("block_2", &[], &[], false),
            matches("block_3", &[], &[], false),
        ]);
    }
}
