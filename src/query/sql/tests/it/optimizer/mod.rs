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

use databend_common_catalog::BasicColumnStatistics;
use databend_common_catalog::TableStatistics;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_sql_test_support::ColumnStats;
use databend_common_sql_test_support::HistogramStats;
use databend_common_statistics::Histogram;

mod cascades_task_dedup;
mod collect_statistics;
mod column_scope;
mod constant_substitution;
mod decorrelate_correlated_aliases;
mod decorrelate_scalar_aggregate;
mod decorrelate_window;
mod distributed_join;
mod eager_aggregation;
mod eliminate_eval_scalar;
mod grouping_sets_duplicates;
mod heavy_hitter_aggregate;
mod hierarchical_grouping_sets;
mod insert_multi_table;
mod join_cardinality;
mod late_split_aggregate;
mod materialized_cte_distribution;
mod mutation;
mod non_broadcast;
mod normalize_scalar;
mod optimize_table;
mod outer_join_to_anti;
mod physical_planner;
mod plan_cache_query_specific;
mod planning_context;
mod proven_empty;
mod push_down_filter_project_set;
mod push_down_filter_row_dependent;
mod push_down_filter_window;
mod push_down_rank_limit_aggregate;
mod push_down_top_n_union_scan;
mod reorder_semi_anti_join;
mod runtime_filter;
mod selectivity;
mod selectivity_smoke;
mod shuffle_keys;
mod simplify_outer_join;
mod split_grouped_count_distinct;
mod stat_derivation;
mod statistics_trace;
mod stored_column_rewrite;
mod type_consistency;
mod typed_constant;
mod union_all;
mod upper_only_ndv;

fn table_statistics(rows: u64) -> TableStatistics {
    TableStatistics {
        num_rows: Some(rows),
        data_size: Some(rows.saturating_mul(8)),
        data_size_compressed: None,
        index_size: None,
        bloom_index_size: None,
        ngram_index_size: None,
        inverted_index_size: None,
        vector_index_size: None,
        virtual_column_size: None,
        number_of_blocks: Some(1),
        number_of_segments: Some(1),
    }
}

fn column_stat(json: &str, num_rows: u64) -> Result<BasicColumnStatistics> {
    let stats: ColumnStats = serde_json::from_str(json)
        .map_err(|err| ErrorCode::Internal(format!("invalid column statistics JSON: {err}")))?;
    stats.to_basic_column_statistics(Some(num_rows))
}

fn histogram_stat(json: &str) -> Result<Histogram> {
    let stats: HistogramStats = serde_json::from_str(json)
        .map_err(|err| ErrorCode::Internal(format!("invalid histogram statistics JSON: {err}")))?;
    stats.to_histogram()
}
