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

mod index_top_n;
mod mutation_guard;
mod physical_adaptive_topk_count;
mod physical_add_stream_column;
mod physical_aggregate_expand;
mod physical_aggregate_final;
mod physical_aggregate_partial;
mod physical_async_func;
mod physical_attach_broadcast_row_id;
#[allow(dead_code)]
mod physical_broadcast;
mod physical_cache_scan;
mod physical_column_mutation;
mod physical_commit_sink;
mod physical_compact_source;
mod physical_constant_table_scan;
#[cfg(feature = "storage-stage")]
mod physical_copy_into_location;
mod physical_copy_into_table;
mod physical_count_distinct;
mod physical_distributed_insert_select;
mod physical_distributed_pruning;
mod physical_eval_scalar;
mod physical_exchange;
mod physical_exchange_sink;
mod physical_exchange_source;
mod physical_expression_scan;
mod physical_filter;
mod physical_fuse_block_read;
mod physical_fuse_prune;
mod physical_hash_join;
mod physical_join;
mod physical_limit;
mod physical_multi_table_insert;
mod physical_mutation;
mod physical_mutation_in_place;
mod physical_mutation_into_organize;
mod physical_mutation_into_split;
mod physical_mutation_manipulate;
mod physical_mutation_source;
mod physical_paimon_write_route;
mod physical_project_set;
mod physical_r_cte_scan;
mod physical_range_join;
mod physical_recluster;
mod physical_recluster_range;
mod physical_refresh_source;
mod physical_replace_async_source;
mod physical_replace_deduplicate;
mod physical_replace_into;
mod physical_row_fetch;
mod physical_sort;
mod physical_spatial_join;
mod physical_table_scan;
mod physical_table_write_prepare;
mod physical_top_n;
mod physical_udf;
mod physical_union_all;
mod physical_window;
mod physical_window_partition;
mod runtime_filter;
mod runtime_scan_filter;

pub use databend_common_sql::executor::physical_plans::window::*;
pub use physical_add_stream_column::AddStreamColumn;
pub use physical_aggregate_expand::AggregateExpand;
pub use physical_aggregate_final::AggregateFinal;
pub use physical_aggregate_partial::AggregatePartial;
pub use physical_async_func::AsyncFunction;
pub use physical_attach_broadcast_row_id::*;
pub use physical_broadcast::BroadcastSink;
pub use physical_broadcast::*;
pub use physical_cache_scan::CacheScan;
pub use physical_column_mutation::ColumnMutation;
pub use physical_column_mutation::PartialUpdateWrite;
pub use physical_commit_sink::*;
pub use physical_compact_source::CompactSource;
pub use physical_constant_table_scan::ConstantTableScan;
#[cfg(feature = "storage-stage")]
pub use physical_copy_into_location::CopyIntoLocation;
pub use physical_copy_into_table::*;
pub use physical_count_distinct::CountDistinct;
pub use physical_cte_consumer::MaterializeCTERef;
pub use physical_distributed_insert_select::DistributedInsertSelect;
pub use physical_distributed_pruning::optimize_distributed_fuse_pruning;
pub use physical_eval_scalar::EvalScalar;
pub use physical_exchange::Exchange;
pub use physical_exchange_sink::ExchangeSink;
pub use physical_exchange_source::ExchangeSource;
pub use physical_filter::Filter;
pub use physical_fuse_block_read::FuseBlockRead;
pub use physical_fuse_prune::FusePrune;
pub use physical_hash_join::*;
pub use physical_limit::Limit;
pub use physical_materialized_cte::*;
pub use physical_multi_table_insert::*;
pub use physical_mutation::Mutation;
pub use physical_mutation_in_place::MutationInPlace;
pub use physical_mutation_into_organize::MutationOrganize;
pub use physical_mutation_into_split::MutationSplit;
pub use physical_mutation_manipulate::MutationManipulate;
pub use physical_mutation_source::*;
pub use physical_paimon_write_route::PAIMON_ROUTE_KEY_NAME;
pub use physical_paimon_write_route::PaimonWriteRoute;
pub use physical_project_set::ProjectSet;
pub use physical_r_cte_scan::RecursiveCteScan;
pub use physical_range_join::*;
pub use physical_recluster::Recluster;
pub use physical_recluster_range::RECLUSTER_RANGE_BUCKET_OVERFLOW;
pub use physical_recluster_range::ReclusterRangeSink;
pub use physical_recluster_range::ReclusterRangeSource;
pub use physical_refresh_source::RefreshCommitSpec;
pub use physical_refresh_source::RefreshKind;
pub use physical_refresh_source::RefreshSource;
pub use physical_refresh_source::build_refresh_physical_plan;
pub use physical_replace_async_source::ReplaceAsyncSourcer;
pub use physical_replace_deduplicate::*;
pub use physical_replace_into::ReplaceInto;
pub use physical_row_fetch::RowFetch;
pub use physical_row_fetch::RowFetchBranch;
pub use physical_sequence::*;
pub use physical_sort::Sort;
pub use physical_sort::SortStep;
pub use physical_spatial_join::PhysicalSpatialJoin;
pub use physical_table_scan::TableScan;
pub use physical_table_write_prepare::TableWritePrepare;
pub use physical_top_n::FinalTopNPlan;
pub use physical_top_n::PartialTopNPlan;
pub use physical_udf::UdfFunctionDesc;
pub use physical_union_all::UnionAll;
pub use physical_window::*;
pub use physical_window_partition::*;
pub use runtime_filter::PhysicalRuntimeFilter;
pub use runtime_filter::PhysicalRuntimeFilters;

pub mod explain;
mod format;
mod physical_cte_consumer;
mod physical_materialized_cte;
mod physical_plan;
pub mod physical_plan_builder;
mod physical_sequence;

pub use format::FormatContext;
pub use physical_plan::*;
pub use physical_plan_builder::*;
