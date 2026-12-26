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

//! Quantile split-key routing, zero-copy contiguous block slicing, Phase-A wide-block
//! slicing, TTL deletion reporting (`RangeDeletedRows`), and storage-side partition routing.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::RemoteExpr;
use databend_common_expression::local_block_meta_serde;
use databend_common_meta_app::schema::TableInfo;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_sql::StreamContext;

use crate::FuseTable;
use crate::operations::TransformTtlFilter;
use crate::statistics::ClusterStatsGenerator;

/// Compute `num_buckets - 1` sorted quantile split keys from sampled encoded rows.
pub fn compute_split_keys(samples: &mut [Vec<u8>], num_buckets: usize) -> Vec<Vec<u8>> {
    if num_buckets <= 1 || samples.is_empty() {
        return Vec::new();
    }
    samples.sort_unstable();
    (1..num_buckets)
        .map(|i| samples[(samples.len() * i) / num_buckets].clone())
        .collect()
}

/// Route a mem-comparable encoded cluster key into `0..=split_keys.len()`.
/// When `deterministic_ties` is `true` (e.g. `AggregatingFuse` Materialized Views),
/// identical keys always route to the same bucket so downstream state re-aggregation
/// merges all rows of each group key. Otherwise, hot duplicate keys are spread via `salt`.
pub fn route_key_to_bucket(
    split_keys: &[Vec<u8>],
    key: &[u8],
    salt: usize,
    deterministic_ties: bool,
) -> usize {
    if split_keys.is_empty() {
        return 0;
    }
    let lo = split_keys.partition_point(|b| b.as_slice() < key);
    let hi = split_keys.partition_point(|b| b.as_slice() <= key);
    if deterministic_ties {
        return hi.min(split_keys.len());
    }
    let eq = hi - lo;
    if lo == 0 && hi == split_keys.len() {
        salt % (split_keys.len() + 1)
    } else if eq <= 1 {
        hi
    } else {
        (lo + 1) + (salt % eq)
    }
}

pub fn bucket_to_local_channel(local_b: usize, bpn: usize, channels: usize) -> usize {
    if channels <= 1 || bpn <= 1 {
        0
    } else {
        ((local_b * channels) / bpn).min(channels - 1)
    }
}

pub fn build_bucket_to_partition(node_channels: &[usize], num_buckets: usize) -> Vec<u64> {
    if node_channels.iter().sum::<usize>() == 0 || num_buckets == 0 {
        return Vec::new();
    }
    let (n, mut off) = (node_channels.len(), 0usize);
    let offsets: Vec<usize> = node_channels
        .iter()
        .map(|&c| {
            let cur = off;
            off += c;
            cur
        })
        .collect();
    let bpn = num_buckets.div_ceil(n).max(1);
    (0..num_buckets)
        .map(|b| {
            let mut node = (b / bpn).min(n - 1);
            if node_channels[node] == 0 {
                node = node_channels.iter().position(|&c| c > 0).unwrap();
            }
            (offsets[node] + bucket_to_local_channel(b % bpn, bpn, node_channels[node])) as u64
        })
        .collect()
}

pub fn encode_bucket_ids(
    block: &DataBlock,
    split_keys: &[Vec<u8>],
    converter: &VariableRowConverter,
    salt: &AtomicUsize,
    deterministic_ties: bool,
) -> Result<Vec<usize>> {
    let n = block.num_rows();
    if n == 0 {
        return Ok(Vec::new());
    }
    let base = salt.fetch_add(n, Ordering::Relaxed);
    let enc = converter.convert(block)?;
    Ok((0..n)
        .map(|r| {
            route_key_to_bucket(
                split_keys,
                enc.row(r),
                base.wrapping_add(r),
                deterministic_ties,
            )
        })
        .collect())
}

/// Returns `(bucket, start, end)` slices when `ids` groups every bucket into a single
/// contiguous run (always true for already-sorted blocks), enabling zero-copy slicing.
pub fn contiguous_bucket_runs(
    ids: &[usize],
    lo: usize,
    hi: usize,
) -> Option<Vec<(usize, usize, usize)>> {
    if ids.is_empty() {
        return Some(Vec::new());
    }
    let span = hi.checked_sub(lo)?.saturating_add(1);
    let mut seen = vec![false; span];
    let mut runs = Vec::new();
    let mut cur = ids[0];
    let mut start = 0usize;
    let cur_off = cur.checked_sub(lo)?;
    if cur_off >= span {
        return None;
    }
    seen[cur_off] = true;
    for (i, &b) in ids.iter().enumerate().skip(1) {
        if b != cur {
            let off = b.checked_sub(lo)?;
            if off >= span || seen[off] {
                return None;
            }
            runs.push((cur, start, i));
            seen[off] = true;
            cur = b;
            start = i;
        }
    }
    runs.push((cur, start, ids.len()));
    Some(runs)
}

pub fn scatter_by_ids(
    block: DataBlock,
    ids: &[usize],
    lo: usize,
    hi: usize,
) -> Result<Vec<(usize, DataBlock)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    if ids.iter().all(|&b| b == ids[0]) {
        return Ok(vec![(ids[0], block)]);
    }
    if let Some(runs) = contiguous_bucket_runs(ids, lo, hi) {
        return Ok(runs
            .into_iter()
            .map(|(b, s, e)| (b, block.slice(s..e).maybe_gc()))
            .collect());
    }
    let (mut slot_of, mut present) = (vec![u32::MAX; hi - lo + 1], Vec::new());
    let indices: Vec<u32> = ids
        .iter()
        .map(|&b| match slot_of[b - lo] {
            u32::MAX => {
                let s = present.len() as u32;
                slot_of[b - lo] = s;
                present.push(b);
                s
            }
            s => s,
        })
        .collect();
    let scattered = block.scatter(&indices, present.len())?;
    Ok(present
        .into_iter()
        .zip(scattered)
        .filter(|(_, s)| !s.is_empty())
        .collect())
}

#[allow(clippy::too_many_arguments)]
pub fn route_and_scatter_rows(
    block: DataBlock,
    lo: usize,
    hi: usize,
    node_bucket_start: usize,
    split_keys: &[Vec<u8>],
    converter: &VariableRowConverter,
    salt: &AtomicUsize,
    deterministic_ties: bool,
) -> Result<Vec<(usize, DataBlock)>> {
    if block.is_empty() {
        return Ok(Vec::new());
    }
    if lo >= hi || split_keys.is_empty() {
        return Ok(vec![(lo, block)]);
    }
    let raw: Vec<usize> =
        encode_bucket_ids(&block, split_keys, converter, salt, deterministic_ties)?
            .into_iter()
            .map(|g| g.saturating_sub(node_bucket_start).clamp(lo, hi))
            .collect();
    scatter_by_ids(block, &raw, lo, hi)
}

/// Phase A reports TTL deletions independently of surviving rows, even if none survive.
#[derive(Debug)]
pub struct RangeDeletedRows(pub u64);

local_block_meta_serde!(RangeDeletedRows);

#[typetag::serde(name = "recluster_range_deleted_rows")]
impl BlockMetaInfo for RangeDeletedRows {}

/// Storage-side range partition router wrapped by `FlightScatter` in `query/service`.
pub struct RangePartitionRouter {
    converter: VariableRowConverter,
    split_keys: Arc<[Vec<u8>]>,
    bucket_to_partition: Vec<u64>,
    num_partitions: usize,
    local_partition: usize,
    deterministic_ties: bool,
    salt: AtomicUsize,
}

impl RangePartitionRouter {
    pub fn try_create(
        key_desc: SortKeyDescription,
        split_keys: Arc<[Vec<u8>]>,
        node_channels: &[usize],
        num_buckets: usize,
        local_node: usize,
        deterministic_ties: bool,
    ) -> Result<Self> {
        if node_channels.get(local_node).is_none_or(|&n| n == 0) {
            return Err(ErrorCode::Internal(
                "RangePartitionRouter needs a local channel",
            ));
        }
        let eff = (split_keys.len() + 1).max(1).min(num_buckets.max(1));
        Ok(Self {
            converter: VariableRowConverter::new(key_desc)?,
            split_keys,
            bucket_to_partition: build_bucket_to_partition(node_channels, eff),
            num_partitions: node_channels.iter().sum(),
            local_partition: node_channels[..local_node].iter().sum(),
            deterministic_ties,
            salt: AtomicUsize::new(0),
        })
    }

    pub fn execute(&self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let idx: Vec<usize> = self
            .scatter_indices(&block)?
            .unwrap_or_default()
            .into_iter()
            .map(|i| i as usize)
            .collect();
        if let Some(runs) = contiguous_bucket_runs(&idx, 0, self.num_partitions.saturating_sub(1)) {
            let mut out = vec![block.slice(0..0); self.num_partitions];
            for (p, s, e) in runs {
                out[p] = block.slice(s..e);
            }
            return Ok(out);
        }
        let u32_idx: Vec<u32> = idx.into_iter().map(|i| i as u32).collect();
        block.scatter(&u32_idx, self.num_partitions)
    }

    pub fn route_meta_block(&self, block: DataBlock) -> Result<Option<Vec<DataBlock>>> {
        if block
            .get_meta()
            .and_then(RangeDeletedRows::downcast_ref_from)
            .is_none()
        {
            return Ok(None);
        }
        // Only one local sink counts this source's deletions; never broadcast the count.
        let mut parts = vec![DataBlock::empty(); self.num_partitions];
        parts[self.local_partition] = block;
        Ok(Some(parts))
    }

    pub fn scatter_indices(&self, block: &DataBlock) -> Result<Option<Vec<u64>>> {
        let n = block.num_rows();
        if n == 0 {
            return Ok(Some(Vec::new()));
        }
        if self.split_keys.is_empty() || self.bucket_to_partition.len() <= 1 {
            return Ok(Some(vec![
                self.bucket_to_partition
                    .first()
                    .copied()
                    .unwrap_or(0);
                n
            ]));
        }
        let max_idx = self.bucket_to_partition.len() - 1;
        Ok(Some(
            encode_bucket_ids(
                block,
                &self.split_keys,
                &self.converter,
                &self.salt,
                self.deterministic_ties,
            )?
            .into_iter()
            .map(|b| self.bucket_to_partition[b.min(max_idx)])
            .collect(),
        ))
    }
}

/// Caps wide Phase-A blocks before network shuffle and emits `RangeDeletedRows` on stream finish.
pub struct SliceWideBlocks {
    pub max_bytes: usize,
    pub deleted_rows: Option<Arc<AtomicU64>>,
}

impl AccumulatingTransform for SliceWideBlocks {
    const NAME: &'static str = "SliceWideBlocks";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let (n, mem) = (
            block.num_rows(),
            block.estimate_block_size(block.num_columns()),
        );
        if n <= 1 || mem <= self.max_bytes {
            return Ok(vec![block]);
        }
        let step = n.div_ceil(mem.div_ceil(self.max_bytes).max(2)).max(1);
        Ok((0..n)
            .step_by(step)
            .map(|s| block.slice(s..(s + step).min(n)))
            .collect())
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if output && let Some(rows) = &self.deleted_rows {
            let n = rows.swap(0, Ordering::Relaxed);
            if n != 0 {
                return Ok(vec![DataBlock::empty_with_meta(
                    RangeDeletedRows(n).boxed(),
                )]);
            }
        }
        Ok(vec![])
    }
}

/// Builds the Phase-A source scan + stream columns + TTL filter + cluster-key evaluation
/// + `SliceWideBlocks` pipeline for a range recluster wave.
#[allow(clippy::too_many_arguments)]
pub fn build_range_shuffle_source_pipeline(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    table_info: &TableInfo,
    source: &DataSourcePlan,
    stats_gen: &ClusterStatsGenerator,
    ttl: Option<&RemoteExpr<String>>,
) -> Result<()> {
    if source.parts.is_empty() {
        return pipeline.add_source(EmptySource::create, 1);
    }
    metrics_inc_recluster_block_nums_to_read(source.parts.len() as u64);
    metrics_inc_recluster_block_bytes_to_read(source.statistics.read_bytes as u64);
    metrics_inc_recluster_row_nums_to_read(source.statistics.read_rows as u64);

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let avg_block = source
        .statistics
        .read_bytes
        .checked_div(source.parts.len())
        .unwrap_or(0);
    let max_io = if avg_block >= 64 << 20 {
        8
    } else {
        (max_threads * 2).clamp(8, 16)
    };
    ctx.set_partitions(source.parts.clone())?;
    table.read_data_with_parallelism(
        ctx.clone(),
        source,
        pipeline,
        CachePolicy::READ_ONLY,
        max_threads,
        max_io,
    )?;
    let schema = table.schema_with_stream();
    let num_cols = schema.fields().len();
    if table.change_tracking_enabled() {
        let sctx = StreamContext::try_create(
            ctx.get_function_context()?,
            schema.clone(),
            table_info.ident.seq,
            false,
            false,
        )?;
        pipeline.add_transformer(move || TransformAddStreamColumns::new(sctx.clone()));
    }
    // Preserve original row numbers for change tracking before removing expired rows.
    let mut deleted_rows = None;
    if let Some(ttl) = ttl {
        let filter = TransformTtlFilter::try_create(stats_gen.func_ctx.clone(), ttl, &schema)?;
        deleted_rows = Some(filter.deleted_rows());
        pipeline.add_transformer(move || filter.clone());
    }
    if !stats_gen.eval_operators.is_empty() {
        let (ops, fctx) = (stats_gen.eval_operators.clone(), stats_gen.func_ctx.clone());
        pipeline.add_transformer(move || {
            CompoundBlockOperator::new(ops.clone(), fctx.clone(), num_cols)
        });
    }
    pipeline.add_accumulating_transformer(move || SliceWideBlocks {
        max_bytes: 48 << 20,
        deleted_rows: deleted_rows.clone(),
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_split_keys_and_routing() {
        let mut s: Vec<Vec<u8>> = (0u8..100).map(|v| vec![v]).collect();
        let splits = compute_split_keys(&mut s, 4);
        assert_eq!(splits, vec![vec![25], vec![50], vec![75]]);
        assert_eq!(route_key_to_bucket(&splits, &[25], 0, false), 1);

        // Non-deterministic tie spreading distributes hot duplicate keys across tied buckets.
        assert_eq!(
            (0..6)
                .map(|salt| route_key_to_bucket(&[vec![7], vec![7]], &[7], salt, false))
                .collect::<HashSet<_>>(),
            HashSet::from([0, 1, 2])
        );
        // Deterministic tie routing (`AggregatingFuse` MV) maps identical keys to one bucket.
        assert_eq!(
            (0..6)
                .map(|salt| route_key_to_bucket(&[vec![7], vec![7]], &[7], salt, true))
                .collect::<HashSet<_>>(),
            HashSet::from([2])
        );
    }

    #[test]
    fn test_bucket_mapping_and_contiguous_runs() {
        assert_eq!(bucket_to_local_channel(3, 1, 4), 0);
        assert_eq!(build_bucket_to_partition(&[0, 0], 4), Vec::<u64>::new());
        assert_eq!(build_bucket_to_partition(&[2, 2, 2, 2], 16), vec![
            0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7
        ]);
        assert_eq!(
            contiguous_bucket_runs(&[0, 0, 2, 2, 2, 3], 0, 3),
            Some(vec![(0, 0, 2), (2, 2, 5), (3, 5, 6)])
        );
        assert_eq!(contiguous_bucket_runs(&[0, 1, 0], 0, 3), None);
        assert_eq!(
            contiguous_bucket_runs(&[1, 1, 1], 1, 3),
            Some(vec![(1, 0, 3)])
        );
        assert_eq!(contiguous_bucket_runs(&[], 0, 3), Some(vec![]));
    }

    #[test]
    fn test_range_partition_router_and_deleted_rows_routing() {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::String),
            DataField::new("v", DataType::Number(NumberDataType::Int64)),
        ]);
        let key_desc = SortKeyDescription::new(
            Arc::from(vec![SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            schema,
            false,
        )
        .unwrap();
        let converter = VariableRowConverter::new(key_desc.clone()).unwrap();
        let blk = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["d", "a", "c", "b", "e", "b"]),
            Int64Type::from_data(vec![4i64, 1, 3, 2, 5, 6]),
        ]);
        let enc = converter.convert(&blk).unwrap();
        let mut keys: Vec<Vec<u8>> = (0..enc.len()).map(|i| enc.row(i).to_vec()).collect();
        let splits = compute_split_keys(&mut keys, 4);

        let router = RangePartitionRouter::try_create(
            key_desc,
            Arc::from(splits.clone()),
            &[2, 2],
            4,
            1,
            false,
        )
        .unwrap();

        let deleted_rows = Arc::new(AtomicU64::new(7));
        let [mut first, mut idle, mut last] = std::array::from_fn(|_| SliceWideBlocks {
            max_bytes: 1024,
            deleted_rows: Some(deleted_rows.clone()),
        });
        let route = |source: &mut SliceWideBlocks| {
            let [count]: [_; 1] = source.on_finish(true).unwrap().try_into().unwrap();
            let parts = router.route_meta_block(count).unwrap().unwrap();
            parts
                .iter()
                .map(|b| {
                    b.get_meta()
                        .and_then(RangeDeletedRows::downcast_ref_from)
                        .map(|m| m.0)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(route(&mut first), [None, None, Some(7), None]);
        assert!(idle.on_finish(true).unwrap().is_empty());
        deleted_rows.fetch_add(3, Ordering::Relaxed);
        assert_eq!(route(&mut last), [None, None, Some(3), None]);
        assert_eq!(
            router
                .execute(blk.clone())
                .unwrap()
                .iter()
                .map(DataBlock::num_rows)
                .sum::<usize>(),
            6
        );
        let salt = AtomicUsize::new(0);
        let routed =
            route_and_scatter_rows(blk, 0, 3, 0, &splits, &converter, &salt, false).unwrap();
        assert_eq!(routed.iter().map(|(_, b)| b.num_rows()).sum::<usize>(), 6);
    }
}
