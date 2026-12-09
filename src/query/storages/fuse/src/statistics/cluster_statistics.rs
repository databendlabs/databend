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

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnId;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::TableSchema;
use databend_common_expression::compare_scalars;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::aggregates::eval_aggr;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_sql::evaluator::BlockOperator;
use databend_storages_common_index::statistics_to_domain;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::PartitionStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::meta::valid_cluster_stats_hilbert_minmax;
use databend_storages_common_table_meta::table::HILBERT_CLUSTER_DIMENSIONS;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_DISTANCE;
use log::warn;

/// Vector cluster metadata resolved from a vector cluster key expression.
#[derive(Clone, Debug)]
pub struct VectorClusterInfo {
    pub key_index: usize,
    pub column_id: ColumnId,
    pub column_name: String,
    pub dimension: usize,
    pub distance_type: VectorDistanceType,
}

/// Runtime metadata for injecting vector cluster ids into the physical sort key.
#[derive(Clone, Debug)]
pub struct VectorClusterOperator {
    pub info: VectorClusterInfo,
    pub vector_column_input_offset: usize,
    pub vector_cluster_id_offset: usize,
}

/// One evaluated key persisted in `ClusterStatistics`.
#[derive(Clone, Copy, Debug)]
pub struct ClusterStatsKey {
    pub offset: usize,
    pub source_column_id: Option<ColumnId>,
}

/// Mutually exclusive runtime layout used to generate cluster statistics.
#[derive(Clone, Debug, Default)]
pub enum ClusterStatsLayout {
    #[default]
    Linear,
    Vector(VectorClusterOperator),
    Hilbert,
}

/// Cluster statistics and reusable state produced for block serialization.
pub struct ClusterStatsState {
    /// Persisted cluster ranges for the block, when clustering is active.
    pub cluster_stats: Option<ClusterStatistics>,
    /// Data block to serialize after temporary cluster-key columns are removed.
    pub data_block: DataBlock,
    /// Direct-column bounds reusable by the column-statistics pass.
    pub column_min_max: HashMap<ColumnId, (Option<Scalar>, Option<Scalar>)>,
}

impl ClusterStatsState {
    fn without_stats(data_block: DataBlock) -> Self {
        Self {
            cluster_stats: None,
            data_block,
            column_min_max: HashMap::new(),
        }
    }
}

/// Resolve vector cluster metadata from table indexes and the vector key column.
pub fn vector_cluster_info_from_column(
    table_indexes: &BTreeMap<String, TableIndex>,
    key_index: usize,
    column_id: ColumnId,
    column_name: &str,
    dimension: usize,
) -> Result<VectorClusterInfo> {
    let distances = table_indexes
        .values()
        .filter(|index| {
            index.index_type == TableIndexType::Vector && index.column_ids.contains(&column_id)
        })
        .map(|index| {
            index
                .options
                .get(VECTOR_INDEX_OPT_DISTANCE)
                .map(String::as_str)
        });

    let distance_type = VectorDistanceType::from_index_options(column_name, distances)?;
    Ok(VectorClusterInfo {
        key_index,
        column_id,
        column_name: column_name.to_string(),
        dimension,
        distance_type,
    })
}

/// Generates cluster statistics and temporary sort-key columns for block writes.
#[derive(Clone, Default)]
pub struct ClusterStatsGenerator {
    cluster_key_id: u32,

    level: i32,
    block_thresholds: BlockThresholds,
    /// Keys persisted into `ClusterStatistics`; direct columns carry reusable column IDs.
    stats_keys: Vec<ClusterStatsKey>,
    layout: ClusterStatsLayout,

    pub extra_key_num: usize,
    /// Physical offsets of evaluated PARTITION BY expressions.
    pub partition_key_index: Vec<usize>,
    pub partition_key_id: Option<u32>,
    pub eval_operators: Vec<BlockOperator>,
    pub out_fields: Vec<DataField>,
    pub func_ctx: FunctionContext,
}

impl ClusterStatsGenerator {
    #![allow(clippy::too_many_arguments)]
    pub fn new(
        cluster_key_id: u32,
        stats_keys: Vec<ClusterStatsKey>,
        extra_key_num: usize,
        level: i32,
        block_thresholds: BlockThresholds,
        eval_operators: Vec<BlockOperator>,
        layout: ClusterStatsLayout,
        out_fields: Vec<DataField>,
        func_ctx: FunctionContext,
    ) -> Self {
        Self {
            cluster_key_id,
            partition_key_index: Vec::new(),
            partition_key_id: None,
            stats_keys,
            extra_key_num,
            level,
            block_thresholds,
            eval_operators,
            layout,
            out_fields,
            func_ctx,
        }
    }

    pub fn sort_descs(&self) -> Vec<SortColumnDescription> {
        let capacity = self.stats_keys.len() + usize::from(self.vector_operator().is_some());
        let mut descs = Vec::with_capacity(capacity);
        let mut push = |offset| {
            descs.push(SortColumnDescription {
                offset,
                asc: true,
                nulls_first: false,
            });
        };
        match &self.layout {
            ClusterStatsLayout::Linear => {
                self.stats_keys.iter().for_each(|key| push(key.offset));
            }
            ClusterStatsLayout::Vector(operator) => {
                debug_assert!(operator.info.key_index <= self.stats_keys.len());
                for (index, key) in self.stats_keys.iter().enumerate() {
                    if index == operator.info.key_index {
                        push(operator.vector_cluster_id_offset);
                    }
                    push(key.offset);
                }
                if operator.info.key_index == self.stats_keys.len() {
                    push(operator.vector_cluster_id_offset);
                }
            }
            ClusterStatsLayout::Hilbert => {}
        }
        descs
    }

    /// Return the vector operator when vector clustering is active.
    pub fn vector_operator(&self) -> Option<&VectorClusterOperator> {
        match &self.layout {
            ClusterStatsLayout::Vector(operator) => Some(operator),
            ClusterStatsLayout::Linear | ClusterStatsLayout::Hilbert => None,
        }
    }

    /// Stable name of the resolved clustering layout for diagnostics.
    pub fn layout_name(&self) -> &'static str {
        match &self.layout {
            ClusterStatsLayout::Linear => "linear",
            ClusterStatsLayout::Hilbert => "hilbert",
            ClusterStatsLayout::Vector(_) => "vector",
        }
    }

    pub fn is_linear(&self) -> bool {
        matches!(self.layout, ClusterStatsLayout::Linear)
    }

    pub fn is_hilbert(&self) -> bool {
        matches!(self.layout, ClusterStatsLayout::Hilbert)
    }

    /// Physical offsets of the two evaluated Hilbert dimensions.
    pub fn hilbert_dimension_offsets(&self) -> Result<[usize; HILBERT_CLUSTER_DIMENSIONS]> {
        if !self.is_hilbert() {
            return Err(ErrorCode::Internal(
                "cluster stats generator is not configured for Hilbert clustering",
            ));
        }
        self.stats_keys
            .iter()
            .map(|key| key.offset)
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|_| {
                ErrorCode::Internal(format!(
                    "Hilbert clustering requires exactly {HILBERT_CLUSTER_DIMENSIONS} dimensions"
                ))
            })
    }

    /// Generate cluster statistics for append and remove temporary columns.
    ///
    /// The input block already contains evaluated cluster key columns.
    /// Direct-column bounds are returned for the following column-statistics pass.
    pub fn gen_stats_for_append(&self, data_block: DataBlock) -> Result<ClusterStatsState> {
        let mut state = self.clusters_statistics(data_block, self.level)?;
        state.data_block.pop_columns(self.extra_key_num);
        Ok(state)
    }

    pub fn extract_partition_stats(
        &self,
        data_block: &DataBlock,
    ) -> Result<Option<PartitionStatistics>> {
        if self.partition_key_index.is_empty() {
            return Ok(None);
        }
        if data_block.is_empty() {
            return Err(ErrorCode::Internal(
                "cannot extract partition statistics from an empty block",
            ));
        }

        // Append blocks already contain evaluated key expressions. Mutation paths may
        // serialize source columns directly, so evaluate key expressions on demand.
        let evaluated_block = if self
            .partition_key_index
            .iter()
            .any(|index| *index >= data_block.num_columns())
        {
            Some(
                self.eval_operators
                    .iter()
                    .try_fold(data_block.clone(), |block, operator| {
                        operator.execute(&self.func_ctx, block)
                    })?,
            )
        } else {
            None
        };
        let data_block = evaluated_block.as_ref().unwrap_or(data_block);
        if self
            .partition_key_index
            .iter()
            .any(|index| *index >= data_block.num_columns())
        {
            return Err(ErrorCode::Internal(
                "partition key columns are missing before block serialization",
            ));
        }

        let mut values = Vec::with_capacity(self.partition_key_index.len());
        for index in &self.partition_key_index {
            let entry = data_block.get_by_offset(*index);
            let value = entry
                .index(0)
                .ok_or_else(|| ErrorCode::Internal("partition key is missing from block"))?;
            if (1..data_block.num_rows()).any(|row| entry.index(row).as_ref() != Some(&value)) {
                return Err(ErrorCode::Internal(
                    "serialized block contains more than one partition",
                ));
            }
            values.push(value.to_owned());
        }
        let partition_key_id = self.partition_key_id.ok_or_else(|| {
            ErrorCode::Internal("partition key identity is missing before block serialization")
        })?;
        Ok(Some(PartitionStatistics::new(partition_key_id, values)))
    }

    /// Recompute cluster statistics and reusable direct-column bounds during mutation.
    pub fn gen_with_origin_stats(
        &self,
        data_block: DataBlock,
        origin_stats: Option<ClusterStatistics>,
    ) -> Result<ClusterStatsState> {
        let level = match origin_stats {
            Some(origin_stats) if origin_stats.cluster_key_id == self.cluster_key_id => {
                origin_stats.level
            }
            _ if self.is_hilbert() => 0,
            _ => return Ok(ClusterStatsState::without_stats(data_block)),
        };

        let mut stats_block = data_block.clone();

        if self.is_linear() && !self.stats_keys.is_empty() {
            let indices = [0u32, stats_block.num_rows() as u32 - 1];
            stats_block = stats_block.take(indices.as_slice())?;
        }

        stats_block = self
            .eval_operators
            .iter()
            .try_fold(stats_block, |input, op| op.execute(&self.func_ctx, input))?;

        let mut state = self.clusters_statistics(stats_block, level)?;
        state.data_block = data_block;
        Ok(state)
    }

    /// Generate persisted cluster ranges from evaluated key columns.
    fn clusters_statistics(&self, data_block: DataBlock, level: i32) -> Result<ClusterStatsState> {
        // A vector-only cluster key has no persisted scalar bound, but clustering is still active
        // and callers require `cluster_stats` to be present. Only skip stats when clustering is not
        // configured at all.
        let is_linear = self.is_linear();
        let is_hilbert = self.is_hilbert();
        if self.stats_keys.is_empty() && is_linear {
            return Ok(ClusterStatsState::without_stats(data_block));
        }
        let mut min = Vec::with_capacity(self.stats_keys.len());
        let mut max = Vec::with_capacity(self.stats_keys.len());
        let mut column_min_max = HashMap::with_capacity(self.stats_keys.len());

        if is_hilbert {
            let dimension_offsets = self.hilbert_dimension_offsets()?;
            for (key, offset) in self.stats_keys.iter().zip(dimension_offsets) {
                debug_assert_eq!(key.offset, offset);
                let (left, right, can_reuse_max) =
                    aggregate_cluster_key_min_max(&data_block, offset)?;
                if let Some(column_id) = key.source_column_id {
                    cache_column_min_max(
                        &mut column_min_max,
                        column_id,
                        &left,
                        &right,
                        can_reuse_max,
                    );
                }
                min.push(left);
                max.push(right);
            }
        } else {
            let proxy_sort_key_position = match &self.layout {
                ClusterStatsLayout::Vector(operator) => operator.info.key_index,
                ClusterStatsLayout::Linear => self.stats_keys.len(),
                ClusterStatsLayout::Hilbert => unreachable!(),
            };
            let mut prefix_is_constant = true;
            for (key_index, key) in self.stats_keys.iter().enumerate() {
                let (left, right, can_reuse_max) = if key_index < proxy_sort_key_position {
                    let val = data_block.get_by_offset(key.offset);
                    let left = unsafe { val.index_unchecked(0) }.to_owned();
                    // The stored max must not exceed the last value in the sorted block.
                    let right = unsafe { val.index_unchecked(val.value().len() - 1) }.to_owned();
                    let null_count = block_entry_null_count(val);
                    let can_reuse_max = null_count == 0 || null_count == data_block.num_rows();
                    (left, right, can_reuse_max)
                } else {
                    aggregate_cluster_key_min_max(&data_block, key.offset)?
                };

                // Lexicographic endpoints are independent column bounds only while every
                // preceding key is constant. Keys after a vector proxy key were aggregated.
                if (key_index >= proxy_sort_key_position || prefix_is_constant)
                    && let Some(column_id) = key.source_column_id
                {
                    cache_column_min_max(
                        &mut column_min_max,
                        column_id,
                        &left,
                        &right,
                        can_reuse_max,
                    );
                }
                if key_index < proxy_sort_key_position {
                    prefix_is_constant &= left == right;
                }
                min.push(left);
                max.push(right);
            }
        }
        debug_assert!(
            if is_hilbert {
                min.iter()
                    .zip(&max)
                    .all(|(min, max)| min.as_ref().cmp(&max.as_ref()) != Ordering::Greater)
            } else {
                min.iter()
                    .map(Scalar::as_ref)
                    .cmp(max.iter().map(Scalar::as_ref))
                    != Ordering::Greater
            },
            "cluster statistics: min > max"
        );

        let level = if (is_linear || is_hilbert)
            && min == max
            && self.block_thresholds.check_large_enough(
                data_block.num_rows(),
                data_block.estimate_block_size(data_block.num_columns() - self.extra_key_num),
            ) {
            -1
        } else {
            level
        };

        let cluster_stats = ClusterStatistics::new(self.cluster_key_id, min, max, level);
        Ok(ClusterStatsState {
            cluster_stats: Some(cluster_stats),
            data_block,
            column_min_max,
        })
    }
}

fn block_entry_null_count(entry: &BlockEntry) -> usize {
    match entry {
        BlockEntry::Const(value, _, len) => usize::from(matches!(value, Scalar::Null)) * len,
        BlockEntry::Column(column) => {
            let (all_null, validity) = column.validity();
            validity.map_or_else(|| usize::from(all_null) * column.len(), |v| v.null_count())
        }
    }
}

fn cache_column_min_max(
    values: &mut HashMap<ColumnId, (Option<Scalar>, Option<Scalar>)>,
    column_id: ColumnId,
    min: &Scalar,
    max: &Scalar,
    can_reuse_max: bool,
) {
    let cached = values.entry(column_id).or_default();
    cached.0.get_or_insert_with(|| min.clone());
    if can_reuse_max {
        cached.1.get_or_insert_with(|| max.clone());
    }
}

pub fn sort_by_cluster_stats(
    v1: Option<&ClusterStatistics>,
    v2: Option<&ClusterStatistics>,
    default_cluster_key: u32,
) -> Ordering {
    // Stats without the current cluster key are not comparable; sort them last as one group.
    let v1 = v1.filter(|v| v.cluster_key_id == default_cluster_key);
    let v2 = v2.filter(|v| v.cluster_key_id == default_cluster_key);
    match (v1, v2) {
        (Some(a), Some(b)) => {
            let ord_min = a
                .min()
                .iter()
                .map(Scalar::as_ref)
                .cmp(b.min().iter().map(Scalar::as_ref));
            if ord_min != Ordering::Equal {
                return ord_min;
            }
            a.max()
                .iter()
                .map(Scalar::as_ref)
                .cmp(b.max().iter().map(Scalar::as_ref))
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

/// Use exact values only when both the definition identity and arity match.
/// Legacy or stale statistics are unknown, not evidence that rows can be pruned.
pub(crate) fn partition_values(
    stats: Option<&PartitionStatistics>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
) -> Option<&[Scalar]> {
    let partition_key_id = partition_key_id?;
    stats
        .filter(|stats| stats.partition_key_id == Some(partition_key_id))
        .map(|stats| stats.values.as_slice())
        .filter(|values| values.len() == partition_key_count)
}

pub(crate) fn same_partition(
    left: Option<&PartitionStatistics>,
    right: Option<&PartitionStatistics>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
) -> bool {
    if partition_key_count == 0 {
        return true;
    }
    match (
        partition_values(left, partition_key_count, partition_key_id),
        partition_values(right, partition_key_count, partition_key_id),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

/// Aggregate one cluster-key range, using NULL as the NULLS LAST upper bound when present.
///
/// The boolean indicates whether the returned max is also reusable as column statistics.
/// A mixed-NULL cluster range ends at NULL, while column max must ignore those NULL values.
pub(crate) fn aggregate_cluster_key_min_max(
    data_block: &DataBlock,
    key: usize,
) -> Result<(Scalar, Scalar, bool)> {
    let entry = data_block.get_by_offset(key).clone();
    let row_count = data_block.num_rows();
    let null_count = block_entry_null_count(&entry);
    if null_count == row_count {
        return Ok((Scalar::Null, Scalar::Null, true));
    }

    let entries = [entry];
    let (min, _) = eval_aggr("min", vec![], &entries, row_count, vec![])?;
    let min = min.index(0).unwrap().to_owned();
    if null_count > 0 {
        return Ok((min, Scalar::Null, false));
    }

    let (max, _) = eval_aggr("max", vec![], &entries, row_count, vec![])?;
    Ok((min, max.index(0).unwrap().to_owned(), true))
}

/// Iterative segment tree answering range-max queries over a fixed sequence.
/// `build` is O(n), `range_max` is O(log n) over an inclusive `[l, r]` range.
pub(crate) struct RangeMaxTree {
    size: usize,
    tree: Vec<usize>,
}

impl RangeMaxTree {
    pub(crate) fn build(values: &[usize]) -> Self {
        let size = values.len();
        debug_assert!(size > 0, "RangeMaxTree requires a non-empty input");
        let mut tree = vec![0usize; size * 2];
        tree[size..(size * 2)].copy_from_slice(values);
        for i in (1..size).rev() {
            tree[i] = tree[i * 2].max(tree[i * 2 + 1]);
        }
        Self { size, tree }
    }

    /// Max over the inclusive range `[l, r]`. Caller must ensure `l <= r < size`.
    pub(crate) fn range_max(&self, l: usize, r: usize) -> usize {
        debug_assert!(l <= r && r < self.size, "range [{l}, {r}] out of bounds");
        let mut lo = l + self.size;
        let mut hi = r + self.size + 1;
        let mut acc = 0usize;
        while lo < hi {
            if lo & 1 == 1 {
                acc = acc.max(self.tree[lo]);
                lo += 1;
            }
            if hi & 1 == 1 {
                hi -= 1;
                acc = acc.max(self.tree[hi]);
            }
            lo >>= 1;
            hi >>= 1;
        }
        acc
    }
}

/// Calculate each block's maximum scalar cluster depth from min/max ranges.
pub(crate) fn calculate_block_depths(
    ranges: &[(Vec<Scalar>, Vec<Scalar>)],
    cluster_key_types: &[DataType],
) -> Result<Vec<usize>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }

    let mut points_map: HashMap<&[Scalar], (Vec<usize>, Vec<usize>)> = HashMap::new();
    for (index, (min, max)) in ranges.iter().enumerate() {
        points_map
            .entry(min.as_slice())
            .and_modify(|v| v.0.push(index))
            .or_insert((vec![index], vec![]));
        points_map
            .entry(max.as_slice())
            .and_modify(|v| v.1.push(index))
            .or_insert((vec![], vec![index]));
    }

    let (keys, values): (Vec<_>, Vec<_>) = points_map.into_iter().unzip();
    let indices = compare_scalars(&keys, cluster_key_types)?;
    let point_count = indices.len();
    let unset_pos = usize::MAX;
    let mut point_depths = vec![0usize; point_count];
    let mut open_pos = vec![unset_pos; ranges.len()];
    let mut close_pos = vec![unset_pos; ranges.len()];
    let mut live = vec![false; ranges.len()];
    let mut live_count = 0usize;

    for (pos, idx) in indices.into_iter().enumerate() {
        let start = &values[idx as usize].0;
        let end = &values[idx as usize].1;
        point_depths[pos] = live_count + start.len();

        start.iter().for_each(|idx| {
            if !live[*idx] {
                live[*idx] = true;
                live_count += 1;
            }
            open_pos[*idx] = pos;
        });

        end.iter().for_each(|idx| {
            if live[*idx] {
                live[*idx] = false;
                live_count -= 1;
            }
            close_pos[*idx] = pos;
        });
    }

    let range_max_tree = RangeMaxTree::build(&point_depths);
    let mut depths = vec![0; ranges.len()];
    for idx in 0..ranges.len() {
        let open = open_pos[idx];
        let close = close_pos[idx];
        if open != unset_pos && close != unset_pos && open <= close {
            depths[idx] = range_max_tree.range_max(open, close);
        }
    }

    Ok(depths)
}

#[derive(Clone)]
pub(crate) struct PreparedClusterKeyExpr {
    expr: Expr<usize>,
    data_type: DataType,
    column_refs: Vec<(usize, DataType, Vec<ColumnId>)>,
    context_independent: bool,
}

pub(crate) fn prepare_cluster_key_exprs(
    exprs: &[Expr<usize>],
    schema: &TableSchema,
) -> Vec<PreparedClusterKeyExpr> {
    let context_independent = vec![true; exprs.len()];
    prepare_cluster_key_exprs_with_context_independence(exprs, &context_independent, schema)
}

pub(crate) fn prepare_cluster_key_exprs_with_context_independence(
    exprs: &[Expr<usize>],
    context_independent: &[bool],
    schema: &TableSchema,
) -> Vec<PreparedClusterKeyExpr> {
    debug_assert_eq!(exprs.len(), context_independent.len());
    exprs
        .iter()
        .enumerate()
        .map(|(idx, expr)| {
            let data_type = expr.data_type().clone();
            let is_context_independent = context_independent.get(idx).copied().unwrap_or(false)
                && expr.is_context_independent(&BUILTIN_FUNCTIONS);
            PreparedClusterKeyExpr {
                expr: expr.clone(),
                data_type,
                column_refs: expr
                    .column_refs()
                    .into_iter()
                    .map(|(index, ty)| {
                        let column_ids = schema.field(index).leaf_column_ids();
                        (index, ty, column_ids)
                    })
                    .collect(),
                context_independent: is_context_independent,
            }
        })
        .collect()
}

/// Reconstruct cluster min/max stats from the column stats of `row_count`
/// rows and prepared key domains.
pub(crate) fn get_min_max_stats(
    prepared_exprs: &[PreparedClusterKeyExpr],
    col_stats: &StatisticsOfColumns,
    row_count: u64,
    cluster_stats: Option<&ClusterStatistics>,
    default_key_id: Option<u32>,
) -> (Vec<Scalar>, Vec<Scalar>) {
    get_min_max_stats_with_context(
        prepared_exprs,
        col_stats,
        row_count,
        cluster_stats,
        default_key_id,
        None,
    )
}

/// Reconstruct cluster min/max stats using `eval_ctx` when the evaluation session is
/// known (e.g., custom-key diagnostics), or conservatively fall back to full domains
/// for context-dependent expressions when the writer context is unknown (`None`).
pub(crate) fn get_min_max_stats_with_context(
    prepared_exprs: &[PreparedClusterKeyExpr],
    col_stats: &StatisticsOfColumns,
    row_count: u64,
    cluster_stats: Option<&ClusterStatistics>,
    default_key_id: Option<u32>,
    eval_ctx: Option<&FunctionContext>,
) -> (Vec<Scalar>, Vec<Scalar>) {
    if let Some(v) = cluster_stats.filter(|stats| Some(stats.cluster_key_id) == default_key_id) {
        // Cluster stats min/max are guaranteed when generated; reuse them directly.
        return (v.min().clone(), v.max().clone());
    }

    let default_ctx = FunctionContext::default();
    let mut mins = Vec::with_capacity(prepared_exprs.len());
    let mut maxs = Vec::with_capacity(prepared_exprs.len());
    for prepared_expr in prepared_exprs {
        let domain = if eval_ctx.is_some() || prepared_expr.context_independent {
            let func_ctx = eval_ctx.unwrap_or(&default_ctx);
            let input_domains = prepared_expr
                .column_refs
                .iter()
                .map(|(index, ty, column_ids)| {
                    let stats = column_ids
                        .iter()
                        .filter_map(|column_id| col_stats.get(column_id))
                        .collect();
                    let domain = statistics_to_domain(stats, ty, Some(row_count));
                    (*index, domain)
                })
                .collect();

            ConstantFolder::fold_with_domain(
                Cow::Borrowed(&prepared_expr.expr),
                &input_domains,
                func_ctx,
                &BUILTIN_FUNCTIONS,
            )
            .1
        } else {
            None
        }
        .unwrap_or_else(|| Domain::full(&prepared_expr.data_type));
        let (mut min, mut max) = domain.to_minmax();
        if min.as_ref().cmp(&max.as_ref()) == Ordering::Greater {
            warn!("invalid cluster key expression range, fallback to full domain");
            (min, max) = Domain::full(&prepared_expr.data_type).to_minmax();
        }
        mins.push(min);
        maxs.push(max);
    }

    (mins, maxs)
}

/// Rebuild ClusterStatistics from column stats.
pub(crate) fn cluster_stats_from_col_stats(
    prepared_exprs: &[PreparedClusterKeyExpr],
    col_stats: &StatisticsOfColumns,
    row_count: u64,
    cluster_key_id: u32,
    level: i32,
) -> ClusterStatistics {
    let (min, max) = get_min_max_stats(prepared_exprs, col_stats, row_count, None, None);
    ClusterStatistics::new(cluster_key_id, min, max, level)
}

/// Reuse a valid persisted Hilbert MBR or rebuild diagnostics bounds from column stats.
pub(crate) fn hilbert_bounds_for_diagnostics(
    prepared_exprs: &[PreparedClusterKeyExpr],
    col_stats: &StatisticsOfColumns,
    row_count: u64,
    cluster_stats: Option<&ClusterStatistics>,
    cluster_key_id: u32,
) -> [Scalar; HILBERT_CLUSTER_DIMENSIONS * 2] {
    debug_assert_eq!(prepared_exprs.len(), HILBERT_CLUSTER_DIMENSIONS);
    if let Some((min, max)) = cluster_stats
        .filter(|stats| {
            stats.cluster_key_id == cluster_key_id
                && stats.min().len() == HILBERT_CLUSTER_DIMENSIONS
                && stats.max().len() == HILBERT_CLUSTER_DIMENSIONS
        })
        .and_then(|stats| valid_cluster_stats_hilbert_minmax(stats, HILBERT_CLUSTER_DIMENSIONS))
    {
        return [
            min[0].clone(),
            max[0].clone(),
            min[1].clone(),
            max[1].clone(),
        ];
    }

    let (min, max) = get_min_max_stats(prepared_exprs, col_stats, row_count, None, None);
    debug_assert_eq!(min.len(), HILBERT_CLUSTER_DIMENSIONS);
    debug_assert_eq!(max.len(), HILBERT_CLUSTER_DIMENSIONS);
    [
        min[0].clone(),
        max[0].clone(),
        min[1].clone(),
        max[1].clone(),
    ]
}

/// Types used by scalar overlap depth calculation.
pub(crate) fn cluster_key_types_for_depth(exprs: &[Expr<usize>]) -> Vec<DataType> {
    exprs
        .iter()
        .map(|expr| {
            let data_type = expr.data_type();
            if matches!(*data_type, DataType::String) {
                data_type.wrap_nullable()
            } else {
                data_type.clone()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::RawExpr;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::type_check::check;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::UInt32Type;
    use databend_common_expression::types::number::NumberScalar;
    use databend_storages_common_table_meta::meta::ColumnStatistics;

    use super::*;

    fn int32_scalar(value: i32) -> Scalar {
        Scalar::Number(NumberScalar::Int32(value))
    }

    fn int32_column_expr(index: usize, name: &str) -> Expr<usize> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: index,
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: name.to_string(),
        })
    }

    fn int32_schema(names: &[&str]) -> TableSchema {
        TableSchema::new(
            names
                .iter()
                .map(|name| TableField::new(name, TableDataType::Number(NumberDataType::Int32)))
                .collect(),
        )
    }

    fn int32_col_stats(ranges: &[(u32, i32, i32)]) -> StatisticsOfColumns {
        let mut col_stats = StatisticsOfColumns::new();
        for (column_id, min, max) in ranges {
            col_stats.insert(
                *column_id,
                ColumnStatistics::new(int32_scalar(*min), int32_scalar(*max), 0, 0, None),
            );
        }
        col_stats
    }

    fn stats_generator_with_thresholds(
        stats_keys: Vec<ClusterStatsKey>,
        extra_key_num: usize,
        level: i32,
        layout: ClusterStatsLayout,
        block_thresholds: BlockThresholds,
    ) -> ClusterStatsGenerator {
        ClusterStatsGenerator::new(
            7,
            stats_keys,
            extra_key_num,
            level,
            block_thresholds,
            vec![],
            layout,
            vec![],
            FunctionContext::default(),
        )
    }

    fn stats_generator(
        stats_keys: Vec<ClusterStatsKey>,
        extra_key_num: usize,
        level: i32,
        layout: ClusterStatsLayout,
    ) -> ClusterStatsGenerator {
        stats_generator_with_thresholds(
            stats_keys,
            extra_key_num,
            level,
            layout,
            BlockThresholds::new(1_000_000, 125 * 1024 * 1024, 16 * 1024 * 1024, 1000),
        )
    }

    #[test]
    fn test_sort_by_cluster_stats_is_total_order_with_mixed_stats() {
        const KEY: u32 = 7;
        let matched = |min: i32, max: i32| {
            Some(ClusterStatistics::new(
                KEY,
                vec![int32_scalar(min)],
                vec![int32_scalar(max)],
                0,
            ))
        };
        let stale = |min: i32, max: i32| {
            Some(ClusterStatistics::new(
                KEY + 1,
                vec![int32_scalar(min)],
                vec![int32_scalar(max)],
                0,
            ))
        };

        let mut stats: Vec<Option<ClusterStatistics>> = vec![
            matched(9, 10),
            None,
            matched(1, 2),
            stale(0, 0),
            matched(5, 6),
            None,
            matched(1, 3),
            stale(100, 200),
            matched(0, 1),
        ];
        let cmp = |a: &Option<ClusterStatistics>, b: &Option<ClusterStatistics>| {
            sort_by_cluster_stats(a.as_ref(), b.as_ref(), KEY)
        };

        for a in &stats {
            for b in &stats {
                assert_eq!(cmp(a, b), cmp(b, a).reverse());
                for c in &stats {
                    let ab = cmp(a, b);
                    let bc = cmp(b, c);
                    if ab == bc {
                        assert_eq!(cmp(a, c), ab, "{a:?} {b:?} {c:?}");
                    }
                    if ab == Ordering::Equal {
                        assert_eq!(cmp(a, c), cmp(b, c), "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }

        stats.sort_by(cmp);
        let ordered: Vec<Option<(i32, i32)>> = stats
            .iter()
            .map(|s| {
                s.as_ref().filter(|s| s.cluster_key_id == KEY).map(|s| {
                    match (&s.min[0], &s.max[0]) {
                        (
                            Scalar::Number(NumberScalar::Int32(min)),
                            Scalar::Number(NumberScalar::Int32(max)),
                        ) => (*min, *max),
                        _ => unreachable!(),
                    }
                })
            })
            .collect();
        assert_eq!(ordered, vec![
            Some((0, 1)),
            Some((1, 2)),
            Some((1, 3)),
            Some((5, 6)),
            Some((9, 10)),
            None,
            None,
            None,
            None,
        ]);
    }

    #[test]
    fn test_calculate_block_depths_keeps_boundary_touch_semantics() -> Result<()> {
        let ranges = vec![
            (vec![int32_scalar(1)], vec![int32_scalar(2)]),
            (vec![int32_scalar(2)], vec![int32_scalar(3)]),
            (vec![int32_scalar(4)], vec![int32_scalar(5)]),
        ];
        let cluster_key_types = vec![DataType::Number(NumberDataType::Int32)];

        let depths = calculate_block_depths(&ranges, &cluster_key_types)?;

        assert_eq!(depths, vec![2, 2, 1]);
        Ok(())
    }

    #[test]
    fn test_get_min_max_stats_expands_multi_column_range() {
        let schema = int32_schema(&["a", "b"]);
        let exprs = vec![int32_column_expr(0, "a"), int32_column_expr(1, "b")];
        let prepared_exprs = prepare_cluster_key_exprs(&exprs, &schema);
        let col_stats = int32_col_stats(&[(0, 1, 3), (1, 2, 5)]);

        let (min, max) = get_min_max_stats(&prepared_exprs, &col_stats, 1, None, Some(0));

        assert_eq!(min, vec![int32_scalar(1), int32_scalar(2)]);
        assert_eq!(max, vec![int32_scalar(3), int32_scalar(5)]);
    }

    #[test]
    fn test_get_min_max_stats_falls_back_on_invalid_expression_range() {
        let schema = int32_schema(&["a"]);
        let exprs = vec![int32_column_expr(0, "a")];
        let prepared_exprs = prepare_cluster_key_exprs(&exprs, &schema);
        let col_stats = int32_col_stats(&[(0, 10, 1)]);

        let (min, max) = get_min_max_stats(&prepared_exprs, &col_stats, 1, None, Some(0));

        assert_eq!(min, vec![int32_scalar(i32::MIN)]);
        assert_eq!(max, vec![int32_scalar(i32::MAX)]);
    }

    #[test]
    fn test_get_min_max_stats_bounds_context_dependent_convert_timezone() {
        use databend_common_expression::Column;
        use databend_common_expression::Constant;
        use databend_common_expression::Evaluator;
        use databend_common_expression::type_check::check_function;
        use databend_common_expression::types::timestamp::MICROS_PER_SEC;

        let mut field = TableField::new("ts", TableDataType::Timestamp);
        field.column_id = 0;
        let schema = TableSchema::new(vec![field]);
        let tz_const = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::String("UTC".into()),
            data_type: DataType::String,
        });
        let ts_ref = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Timestamp,
            display_name: "ts".into(),
        });
        let expr = check_function(
            None,
            "convert_timezone",
            &[],
            vec![tz_const, ts_ref],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();

        let (t0, t1) = (
            1_769_904_000 * MICROS_PER_SEC,
            (1_769_904_000 + 60) * MICROS_PER_SEC,
        );
        let ny_ctx = FunctionContext {
            tz: "America/New_York".parse().unwrap(),
            ..Default::default()
        };
        let block = DataBlock::new_from_columns(vec![Column::Timestamp(vec![t0, t1].into())]);
        let written = Evaluator::new(&block, &ny_ctx, &BUILTIN_FUNCTIONS)
            .run(&expr)
            .unwrap()
            .into_column()
            .unwrap()
            .into_timestamp()
            .unwrap();

        let col_stats = HashMap::from([(0u32, ColumnStatistics {
            min: Scalar::Timestamp(t0),
            max: Scalar::Timestamp(t1),
            null_count: 0,
            in_memory_size: 16,
            distinct_of_values: Some(2),
        })]);
        let prepared = prepare_cluster_key_exprs(&[expr], &schema);
        let (min, max) = get_min_max_stats(&prepared, &col_stats, 2, None, Some(0));
        let (Scalar::Timestamp(lo), Scalar::Timestamp(hi)) = (&min[0], &max[0]) else {
            panic!("expected timestamp bounds");
        };
        for &k in written.iter() {
            assert!(
                (*lo..=*hi).contains(&k),
                "reconstructed [{lo}, {hi}] missed writer key {k}"
            );
        }

        // Session-independent date arithmetic (Date + 1) preserves exact disjoint bounds.
        let mut d_field = TableField::new("d", TableDataType::Date);
        d_field.column_id = 0;
        let d_schema = TableSchema::new(vec![d_field]);
        let d_plus_1 = check_function(
            None,
            "plus",
            &[],
            vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: 0,
                    data_type: DataType::Date,
                    display_name: "d".into(),
                }),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int64(1)),
                    data_type: DataType::Number(NumberDataType::Int64),
                }),
            ],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let d_prep = prepare_cluster_key_exprs(&[d_plus_1], &d_schema);
        for (a, b, exp_a, exp_b) in [(10, 20, 11, 21), (30, 40, 31, 41)] {
            let cs = HashMap::from([(0u32, ColumnStatistics {
                min: Scalar::Date(a),
                max: Scalar::Date(b),
                null_count: 0,
                in_memory_size: 8,
                distinct_of_values: Some(2),
            })]);
            let (lo, hi) = get_min_max_stats(&d_prep, &cs, 2, None, Some(0));
            assert_eq!(
                (lo, hi),
                (vec![Scalar::Date(exp_a)], vec![Scalar::Date(exp_b)])
            );
        }

        // Stored `to_date(add_hours(ts, 1))` with distinct timestamps (00:10Z, 00:20Z) under a
        // non-UTC writer (Jan 31 in America/New_York) must be bounded, while pure `add_hours(ts, 1)`
        // retains exact tight bounds.
        let (a0, a1) = (t0 + 600 * MICROS_PER_SEC, t0 + 1_200 * MICROS_PER_SEC);
        let add_1h = check_function(
            None,
            "add_hours",
            &[],
            vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: 0,
                    data_type: DataType::Timestamp,
                    display_name: "ts".into(),
                }),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int64(1)),
                    data_type: DataType::Number(NumberDataType::Int64),
                }),
            ],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let to_date_add_1h = check_function(
            None,
            "to_date",
            &[],
            vec![add_1h.clone()],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let a_stats = HashMap::from([(0u32, ColumnStatistics {
            min: Scalar::Timestamp(a0),
            max: Scalar::Timestamp(a1),
            null_count: 0,
            in_memory_size: 16,
            distinct_of_values: Some(2),
        })]);
        let a_block = DataBlock::new_from_columns(vec![Column::Timestamp(vec![a0, a1].into())]);
        let ny_days = Evaluator::new(&a_block, &ny_ctx, &BUILTIN_FUNCTIONS)
            .run(&to_date_add_1h)
            .unwrap()
            .into_column()
            .unwrap()
            .into_date()
            .unwrap();
        let td_add_prep = prepare_cluster_key_exprs(&[to_date_add_1h], &schema);
        let (d_lo, d_hi) = get_min_max_stats(&td_add_prep, &a_stats, 2, None, Some(0));
        let (Scalar::Date(d_min), Scalar::Date(d_max)) = (&d_lo[0], &d_hi[0]) else {
            panic!("expected date bounds");
        };
        for &d in ny_days.iter() {
            assert!((*d_min..=*d_max).contains(&d));
        }
        let add_prep = prepare_cluster_key_exprs(&[add_1h], &schema);
        let hour_us = 3_600 * MICROS_PER_SEC;
        assert_eq!(
            get_min_max_stats(&add_prep, &a_stats, 2, None, Some(0)),
            (vec![Scalar::Timestamp(a0 + hour_us)], vec![
                Scalar::Timestamp(a1 + hour_us)
            ])
        );

        // Custom-key diagnostic with caller session context preserves disjoint to_date(ts) bounds.
        let to_date_expr = check_function(
            None,
            "to_date",
            &[],
            vec![Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Timestamp,
                display_name: "ts".into(),
            })],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let td_prep = prepare_cluster_key_exprs(&[to_date_expr], &schema);
        let utc_ctx = FunctionContext::default();
        let day_us = 86_400 * MICROS_PER_SEC;
        for (start, expected_day) in [(t0, 20485), (t0 + day_us, 20486)] {
            let cs = HashMap::from([(0u32, ColumnStatistics {
                min: Scalar::Timestamp(start),
                max: Scalar::Timestamp(start + 60 * MICROS_PER_SEC),
                null_count: 0,
                in_memory_size: 16,
                distinct_of_values: Some(2),
            })]);
            let (lo, hi) =
                get_min_max_stats_with_context(&td_prep, &cs, 2, None, None, Some(&utc_ctx));
            assert_eq!(
                (lo, hi),
                (vec![Scalar::Date(expected_day)], vec![Scalar::Date(
                    expected_day
                )])
            );
        }

        // Stored key whose session dependency was folded by the binder
        // (e.g. `add_hours(ts, to_hour('2026-02-01 00:00:00Z'::TIMESTAMP))` ->
        // `add_hours(ts, 9)` in Tokyo vs `add_hours(ts, 0)` in UTC):
        // post-folding `is_context_independent()` is true, so pre-folding flag `false`
        // must guard reconstruction so UTC rebinding still encloses Tokyo writer keys.
        let mk_add_hours = |hours: i64| {
            check_function(
                None,
                "add_hours",
                &[],
                vec![
                    Expr::ColumnRef(ColumnRef {
                        span: None,
                        id: 0,
                        data_type: DataType::Timestamp,
                        display_name: "ts".into(),
                    }),
                    Expr::Constant(Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int64(hours)),
                        data_type: DataType::Number(NumberDataType::Int64),
                    }),
                ],
                &BUILTIN_FUNCTIONS,
            )
            .unwrap()
        };
        let tokyo_bound = mk_add_hours(9);
        let utc_bound = mk_add_hours(0);
        assert!(utc_bound.is_context_independent(&BUILTIN_FUNCTIONS));
        let tokyo_ctx = FunctionContext {
            tz: "Asia/Tokyo".parse().unwrap(),
            ..Default::default()
        };
        let tokyo_written = Evaluator::new(&block, &tokyo_ctx, &BUILTIN_FUNCTIONS)
            .run(&tokyo_bound)
            .unwrap()
            .into_column()
            .unwrap()
            .into_timestamp()
            .unwrap();

        // Without the pre-folding flag (`true`), UTC rebinding misses Tokyo keys.
        let unguarded = prepare_cluster_key_exprs_with_context_independence(
            std::slice::from_ref(&utc_bound),
            &[true],
            &schema,
        );
        let (u_lo, u_hi) = get_min_max_stats(&unguarded, &col_stats, 2, None, Some(0));
        let (Scalar::Timestamp(u_min), Scalar::Timestamp(u_max)) = (&u_lo[0], &u_hi[0]) else {
            panic!("expected timestamp bounds");
        };
        assert!(
            tokyo_written.iter().any(|k| !(*u_min..=*u_max).contains(k)),
            "expected unguarded UTC rebinding [{u_min}, {u_max}] to miss Tokyo writer keys"
        );

        // With the pre-folding flag (`false`), reconstructed bounds enclose every Tokyo key.
        let guarded =
            prepare_cluster_key_exprs_with_context_independence(&[utc_bound], &[false], &schema);
        let (g_lo, g_hi) = get_min_max_stats(&guarded, &col_stats, 2, None, Some(0));
        let (Scalar::Timestamp(g_min), Scalar::Timestamp(g_max)) = (&g_lo[0], &g_hi[0]) else {
            panic!("expected timestamp bounds");
        };
        for &k in tokyo_written.iter() {
            assert!(
                (*g_min..=*g_max).contains(&k),
                "reconstructed [{g_min}, {g_max}] missed Tokyo writer key {k}"
            );
        }

        // Cross-dialect `add_days(d, length(substr('12345', 0, 1)))`: Hive folds to `add_days(d, 1)`
        // (Jan 1..=2 -> Jan 2..=3), MySQL folds to `add_days(d, 0)` (Jan 1..=2). With the pre-folding
        // flag `false`, MySQL reconstruction still covers Jan 3.
        let mk_add_days = |days: i64| {
            check_function(
                None,
                "add_days",
                &[],
                vec![
                    Expr::ColumnRef(ColumnRef {
                        span: None,
                        id: 0,
                        data_type: DataType::Date,
                        display_name: "d".into(),
                    }),
                    Expr::Constant(Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int64(days)),
                        data_type: DataType::Number(NumberDataType::Int64),
                    }),
                ],
                &BUILTIN_FUNCTIONS,
            )
            .unwrap()
        };
        let (jan1, jan2, jan3) = (20454, 20455, 20456);
        let d_block = DataBlock::new_from_columns(vec![Column::Date(vec![jan1, jan2].into())]);
        let hive_written = Evaluator::new(&d_block, &utc_ctx, &BUILTIN_FUNCTIONS)
            .run(&mk_add_days(1))
            .unwrap()
            .into_column()
            .unwrap()
            .into_date()
            .unwrap();
        assert_eq!(hive_written.iter().copied().collect::<Vec<_>>(), vec![
            jan2, jan3
        ]);
        let d_stats = HashMap::from([(0u32, ColumnStatistics {
            min: Scalar::Date(jan1),
            max: Scalar::Date(jan2),
            null_count: 0,
            in_memory_size: 8,
            distinct_of_values: Some(2),
        })]);
        let mysql_bound = mk_add_days(0);
        let unguarded_d = prepare_cluster_key_exprs_with_context_independence(
            std::slice::from_ref(&mysql_bound),
            &[true],
            &d_schema,
        );
        let (_, u_d_hi) = get_min_max_stats(&unguarded_d, &d_stats, 2, None, Some(0));
        assert_eq!(u_d_hi, vec![Scalar::Date(jan2)]);
        let guarded_d = prepare_cluster_key_exprs_with_context_independence(
            &[mysql_bound],
            &[false],
            &d_schema,
        );
        let (g_d_lo, g_d_hi) = get_min_max_stats(&guarded_d, &d_stats, 2, None, Some(0));
        let (Scalar::Date(d_lo), Scalar::Date(d_hi)) = (&g_d_lo[0], &g_d_hi[0]) else {
            panic!("expected date bounds");
        };
        assert!((*d_lo..=*d_hi).contains(&jan3));
    }

    #[test]
    fn test_partition_values_returns_none_for_missing_stats() {
        assert_eq!(partition_values(None, 1, Some(0)), None);
    }

    #[test]
    fn test_partition_values_returns_exact_values() {
        let stats = PartitionStatistics::new(0, vec![int32_scalar(3)]);
        let values = partition_values(Some(&stats), 1, Some(0)).unwrap();
        assert_eq!(values, &[int32_scalar(3)]);
        assert_eq!(partition_values(Some(&stats), 2, Some(0)), None);
        assert_eq!(partition_values(Some(&stats), 1, Some(1)), None);
        assert_eq!(partition_values(Some(&stats), 1, None), None);
        let legacy = PartitionStatistics {
            values: stats.values,
            partition_key_id: None,
        };
        assert_eq!(partition_values(Some(&legacy), 1, Some(0)), None);
    }

    #[test]
    fn test_partition_and_cluster_statistics_are_independent() -> Result<()> {
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![6, 6]),
            Int32Type::from_data(vec![1, 2]),
        ]);
        let partition_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "plus".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::ColumnRef {
                        span: None,
                        id: 0,
                        data_type: DataType::Number(NumberDataType::Int32),
                        display_name: "p".to_string(),
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: int32_scalar(1),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )?;
        let mut generator = ClusterStatsGenerator::new(
            3,
            vec![ClusterStatsKey {
                offset: 1,
                source_column_id: Some(1),
            }],
            1,
            0,
            BlockThresholds::default(),
            vec![BlockOperator::Map {
                exprs: vec![partition_expr],
                projections: None,
            }],
            ClusterStatsLayout::Linear,
            vec![],
            FunctionContext::default(),
        );
        generator.partition_key_index = vec![2];
        generator.partition_key_id = Some(0);

        let partition_stats = generator.extract_partition_stats(&block)?.unwrap();
        let cluster_stats = generator
            .clusters_statistics(block, 0)?
            .cluster_stats
            .unwrap();

        assert_eq!(partition_stats.values, vec![Scalar::Number(
            NumberScalar::Int64(7)
        )]);
        assert_eq!(cluster_stats.min, vec![int32_scalar(1)]);
        assert_eq!(cluster_stats.max, vec![int32_scalar(2)]);
        Ok(())
    }

    #[test]
    fn test_same_partition_returns_false_when_either_side_has_no_stats() {
        // Without partition metadata on either side, compact must not merge the segments.
        let stats = PartitionStatistics::new(0, vec![int32_scalar(1)]);
        assert!(!same_partition(None, None, 1, Some(0)));
        assert!(!same_partition(Some(&stats), None, 1, Some(0)));
        assert!(!same_partition(None, Some(&stats), 1, Some(0)));
    }

    #[test]
    fn test_same_partition_returns_true_when_partition_key_count_is_zero() {
        // Tables without PARTITION BY always treat segments as the same partition.
        assert!(same_partition(None, None, 0, None));
    }

    #[test]
    fn test_same_partition_distinguishes_different_partition_values() {
        let left = PartitionStatistics::new(0, vec![int32_scalar(0)]);
        let right = PartitionStatistics::new(0, vec![int32_scalar(1)]);
        assert!(!same_partition(Some(&left), Some(&right), 1, Some(0)));
        assert!(same_partition(Some(&left), Some(&left), 1, Some(0)));
        let next_key = PartitionStatistics::new(1, left.values.clone());
        assert!(!same_partition(Some(&left), Some(&next_key), 1, Some(1)));
        assert!(!same_partition(Some(&left), Some(&left), 1, Some(1)));
    }

    #[test]
    fn test_hilbert_mutation_rebuilds_missing_stats_and_marks_constant_block() -> Result<()> {
        let generator = stats_generator_with_thresholds(
            vec![
                ClusterStatsKey {
                    offset: 0,
                    source_column_id: Some(10),
                },
                ClusterStatsKey {
                    offset: 1,
                    source_column_id: Some(20),
                },
            ],
            0,
            4,
            ClusterStatsLayout::Hilbert,
            BlockThresholds::new(2, 125 * 1024 * 1024, 16 * 1024 * 1024, 1000),
        );
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![3, 3]),
            Int32Type::from_data(vec![7, 7]),
        ]);

        let state = generator.gen_with_origin_stats(block, None)?;
        let stats = state.cluster_stats.unwrap();
        assert_eq!(stats.cluster_key_id, 7);
        assert_eq!(stats.min(), &vec![int32_scalar(3), int32_scalar(7)]);
        assert_eq!(stats.max(), &vec![int32_scalar(3), int32_scalar(7)]);
        assert_eq!(stats.level, -1);
        Ok(())
    }

    #[test]
    fn test_hilbert_append_removes_all_trailing_temporary_columns() -> Result<()> {
        let generator = stats_generator_with_thresholds(
            vec![
                ClusterStatsKey {
                    offset: 0,
                    source_column_id: Some(10),
                },
                ClusterStatsKey {
                    offset: 1,
                    source_column_id: Some(20),
                },
            ],
            1,
            4,
            ClusterStatsLayout::Hilbert,
            BlockThresholds::new(2, 125 * 1024 * 1024, 16 * 1024 * 1024, 1000),
        );
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 3]),
            Int32Type::from_data(vec![2, 4]),
            UInt32Type::from_data(vec![0, u32::MAX]),
        ]);

        let state = generator.gen_stats_for_append(block)?;
        assert_eq!(state.data_block.num_columns(), 2);
        let stats = state.cluster_stats.unwrap();
        assert_eq!(stats.min(), &vec![int32_scalar(1), int32_scalar(2)]);
        assert_eq!(stats.max(), &vec![int32_scalar(3), int32_scalar(4)]);
        assert_eq!(stats.level, 4);
        Ok(())
    }

    #[test]
    fn test_linear_min_max_cache_uses_source_ids_and_constant_prefix() -> Result<()> {
        let stats_gen = stats_generator(
            vec![
                ClusterStatsKey {
                    offset: 0,
                    source_column_id: Some(10),
                },
                ClusterStatsKey {
                    offset: 1,
                    source_column_id: Some(20),
                },
            ],
            0,
            0,
            ClusterStatsLayout::Linear,
        );

        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 1]),
            Int32Type::from_data(vec![2, 3, 4]),
        ]);
        let state = stats_gen.gen_stats_for_append(block)?;
        assert_eq!(state.column_min_max.len(), 2);
        assert_eq!(
            state.column_min_max[&10],
            (Some(int32_scalar(1)), Some(int32_scalar(1)))
        );
        assert_eq!(
            state.column_min_max[&20],
            (Some(int32_scalar(2)), Some(int32_scalar(4)))
        );

        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 2, 3]),
            Int32Type::from_data(vec![10, 0, 5]),
        ]);
        let state = stats_gen.gen_stats_for_append(block)?;
        assert!(state.column_min_max.contains_key(&10));
        assert!(!state.column_min_max.contains_key(&20));

        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(1), Some(2), None]),
            Int32Type::from_data(vec![0, 0, 0]),
        ]);
        let origin_stats = ClusterStatistics::new(
            7,
            vec![int32_scalar(1), int32_scalar(0)],
            vec![Scalar::Null, int32_scalar(0)],
            0,
        );
        let state = stats_gen.gen_with_origin_stats(block, Some(origin_stats))?;
        assert_eq!(state.column_min_max[&10], (Some(int32_scalar(1)), None));
        assert!(!state.column_min_max.contains_key(&20));
        Ok(())
    }
}
