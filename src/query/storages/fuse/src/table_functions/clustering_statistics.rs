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

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_sql::parse_cluster_keys_for_stats;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::valid_cluster_stats_hilbert_minmax;
use databend_storages_common_table_meta::table::HILBERT_CLUSTER_DIMENSIONS;

use crate::FuseTable;
use crate::io::SegmentsIO;
use crate::sessions::TableContext;
use crate::statistics::calculate_block_depths;
use crate::statistics::cluster_key_types_for_depth;
use crate::statistics::get_min_max_stats;
use crate::statistics::prepare_cluster_key_exprs_with_context_independence;
use crate::table_functions::TableMetaFunc;
use crate::table_functions::TableMetaFuncTemplate;

pub struct ClusteringStatistics;

pub type ClusteringStatisticsFunc = TableMetaFuncTemplate<ClusteringStatistics>;

#[async_trait::async_trait]
impl TableMetaFunc for ClusteringStatistics {
    fn schema() -> Arc<TableSchema> {
        TableSchemaRefExt::create(vec![
            TableField::new("segment_name", TableDataType::String),
            TableField::new("block_name", TableDataType::String),
            TableField::new("min", TableDataType::String),
            TableField::new("max", TableDataType::String),
            TableField::new(
                "level",
                TableDataType::Number(NumberDataType::Int32).wrap_nullable(),
            ),
            TableField::new(
                "block_depth",
                TableDataType::Number(NumberDataType::UInt64).wrap_nullable(),
            ),
            // `pages` is intentionally removed from this public schema rather than kept as an
            // always-NULL compatibility placeholder. It represented the removed Native-format
            // page statistics, and retaining it would expose a capability that no longer exists.
        ])
    }

    async fn apply(
        ctx: &Arc<dyn TableContext>,
        tbl: &FuseTable,
        snapshot: Arc<TableSnapshot>,
        limit: Option<usize>,
    ) -> Result<DataBlock> {
        // NOTE (design choice):
        // Clustering statistics are only meaningful for the current cluster key definition.
        // Historical cluster information stored in snapshots is intentionally ignored.
        //
        // Once the cluster key changes, historical cluster_stats cannot be interpreted
        // or compared correctly, so snapshots are evaluated against the live table's
        // cluster key only.
        let Some(cluster_key_id) = tbl.cluster_key_id() else {
            return Err(ErrorCode::UnclusteredTable(format!(
                "Unclustered table {}",
                tbl.get_table_info().desc,
            )));
        };

        let limit = limit.unwrap_or(usize::MAX);
        let capacity = snapshot.summary.block_count as usize;
        let output_len = std::cmp::min(capacity, limit);

        let cluster_keys = tbl.resolve_cluster_keys().unwrap();
        let (cluster_keys, context_independent) =
            parse_cluster_keys_for_stats(ctx.clone(), Arc::new(tbl.clone()), cluster_keys)?;
        let calculate_depth = !cluster_keys.is_hilbert();
        let is_hilbert = cluster_keys.is_hilbert();
        let stats_exprs = cluster_keys.into_stats_keys();
        if output_len == 0 {
            return Ok(DataBlock::empty_with_schema(&Self::schema().into()));
        }
        let scalar_cluster_key_types = cluster_key_types_for_depth(&stats_exprs);

        let mut segment_names = Vec::with_capacity(output_len);
        let mut block_names = Vec::with_capacity(output_len);
        let mut ranges = Vec::with_capacity(if calculate_depth {
            capacity
        } else {
            output_len
        });
        let mut levels = Vec::with_capacity(output_len);

        let segments_io = SegmentsIO::create(ctx.clone(), tbl.operator.clone(), tbl.schema());
        let schema = tbl.schema();
        let prepared_cluster_key_exprs = prepare_cluster_key_exprs_with_context_independence(
            &stats_exprs,
            &context_independent,
            schema.as_ref(),
        );

        let chunk_size = ctx.get_settings().get_max_threads()? as usize * 4;
        let format_vec = |v: &[Scalar]| -> String {
            format!(
                "[{}]",
                v.iter()
                    .map(|item| format!("{}", item))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        // block_depth is a global overlap metric for Linear and Vector scalar keys, so collect all
        // scalar ranges before LIMIT is applied. Hilbert depth is intentionally unavailable here;
        // for that layout, collect only the rows that will be returned.
        let mut row_idx = 0usize;
        'chunks: for chunk in snapshot.segments.chunks(chunk_size) {
            let segments = segments_io
                .read_segments::<SegmentInfo>(chunk, CachePolicy::DEFAULT)
                .await?;
            for (i, segment) in segments.into_iter().enumerate() {
                let segment = segment?;
                let segment_loc = &chunk[i].0;

                for block in segment.blocks.iter() {
                    if !calculate_depth && row_idx >= output_len {
                        break 'chunks;
                    }
                    let block = block.as_ref();
                    let current_cluster_stats = block.cluster_stats.as_ref().filter(|stats| {
                        stats.cluster_key_id == cluster_key_id
                            && (!is_hilbert
                                || valid_cluster_stats_hilbert_minmax(
                                    stats,
                                    HILBERT_CLUSTER_DIMENSIONS,
                                )
                                .is_some())
                    });
                    ranges.push(get_min_max_stats(
                        &prepared_cluster_key_exprs,
                        &block.col_stats,
                        block.row_count,
                        current_cluster_stats,
                        Some(cluster_key_id),
                    ));

                    if row_idx < output_len {
                        segment_names.push(segment_loc.clone());
                        block_names.push(block.location.0.clone());
                        levels.push(current_cluster_stats.map(|v| v.level));
                    }
                    row_idx += 1;
                }
            }
        }

        let block_depths = if calculate_depth {
            Some(if scalar_cluster_key_types.is_empty() {
                vec![0; ranges.len()]
            } else {
                calculate_block_depths(&ranges, &scalar_cluster_key_types)?
            })
        } else {
            None
        };
        let mut segment_name = StringColumnBuilder::with_capacity(output_len);
        let mut block_name = StringColumnBuilder::with_capacity(output_len);
        let mut min = Vec::with_capacity(output_len);
        let mut max = Vec::with_capacity(output_len);
        let mut level = Vec::with_capacity(output_len);
        let mut block_depth = Vec::with_capacity(output_len);

        for row_idx in 0..output_len {
            segment_name.put_and_commit(&segment_names[row_idx]);
            block_name.put_and_commit(&block_names[row_idx]);

            min.push(format_vec(&ranges[row_idx].0));
            max.push(format_vec(&ranges[row_idx].1));
            level.push(levels[row_idx]);
            block_depth.push(block_depths.as_ref().map(|depths| depths[row_idx] as u64));
        }

        Ok(DataBlock::new(
            vec![
                Column::String(segment_name.build()).into(),
                Column::String(block_name.build()).into(),
                StringType::from_data(min).into(),
                StringType::from_data(max).into(),
                Int32Type::from_opt_data(level).into(),
                UInt64Type::from_opt_data(block_depth).into(),
            ],
            output_len,
        ))
    }
}
