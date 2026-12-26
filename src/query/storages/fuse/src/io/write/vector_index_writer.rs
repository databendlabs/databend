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

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::F32;
use databend_common_expression::types::VectorColumn;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_metrics::storage::metrics_inc_block_vector_index_generate_milliseconds;
use databend_storages_common_index::DistanceType;
use databend_storages_common_index::HNSWIndex;
use databend_storages_common_index::VectorBundleBuilder;
use databend_storages_common_index::normalize_vector;
use databend_storages_common_index::vector_stat_distance;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::StatisticsOfVectorColumns;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::VectorColumnStatistics;
use databend_storages_common_table_meta::meta::fp16_centroid;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_DISTANCE;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_EF_CONSTRUCT;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_M;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_REFINE;
use databend_storages_common_table_meta::table::parse_vector_index_refine;
use log::debug;
use log::info;
use opendal::Buffer;

use crate::io::TableMetaLocationGenerator;
use crate::io::write::block_index::BlockIndexSpec;
use crate::io::write::block_index::BlockIndexWriteContext;
use crate::io::write::block_index::BlockIndexWriter;
use crate::io::write::block_index::PendingBlockIndexOutput;
use crate::io::write::block_index::PendingIndexFile;
use crate::io::write::block_index::PendingVectorIndex;

const DEFAULT_M: usize = 16;
const DEFAULT_EF_CONSTRUCT: usize = 100;
/// Blocks of at least this many rows default to `LARGE_BLOCK_M` and
/// `LARGE_BLOCK_EF_CONSTRUCT`.
const LARGE_BLOCK_ROWS: usize = 100_000;
/// Larger graphs use more links per node to improve recall.
const LARGE_BLOCK_M: usize = 24;
/// Larger graphs need a deeper search per insert to link each point to its true
/// neighbours. At 100 the graph of a reclustered block, where nearby vectors gather,
/// misses close points the search must find.
const LARGE_BLOCK_EF_CONSTRUCT: usize = 200;

/// The options of a vector index (`TableIndex::options`), as vector index writes,
/// searches and the block size limit use them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VectorIndexOptions {
    /// `None` unless set: see [`hnsw_build_params`].
    pub m: Option<usize>,
    pub ef_construct: Option<usize>,
    /// The known distance types, in their configured order. Without any, no index
    /// is built.
    pub distances: Vec<DistanceType>,
    /// Whether the index stores FP16 vectors for refinement (`refine = true`).
    pub refine: bool,
}

impl VectorIndexOptions {
    /// Non-numeric `m` or `ef_construct` take the defaults (see [`hnsw_build_params`]);
    /// unknown distances are skipped. An invalid `refine` is an error, so FP16 data is
    /// never silently omitted. Other options are ignored.
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        let number = |key: &str| {
            options
                .get(key)
                .and_then(|value| value.parse::<usize>().ok())
        };
        let distances = options
            .get(VECTOR_INDEX_OPT_DISTANCE)
            .into_iter()
            .flat_map(|value| value.split(','))
            .filter_map(|distance| match distance {
                "cosine" => Some(DistanceType::Dot),
                "l1" => Some(DistanceType::L1),
                "l2" => Some(DistanceType::L2),
                _ => None,
            })
            .collect();
        let refine = match options.get(VECTOR_INDEX_OPT_REFINE) {
            None => false,
            Some(value) => parse_vector_index_refine(value).ok_or_else(|| {
                ErrorCode::IndexOptionInvalid("`refine` must be `true` or `false`")
            })?,
        };
        Ok(Self {
            m: number(VECTOR_INDEX_OPT_M),
            ef_construct: number(VECTOR_INDEX_OPT_EF_CONSTRUCT),
            distances,
            refine,
        })
    }
}

/// Query-time search parameters, from the `vector_refine_factor` and
/// `vector_search_ef` settings (0 disables / uses the default).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct VectorIndexSearchOptions {
    /// Candidate multiplier; set only when the index stores FP16 data.
    pub refine_factor: Option<f64>,
    pub search_ef: Option<usize>,
}

impl VectorIndexSearchOptions {
    pub fn new(
        index_options: &BTreeMap<String, String>,
        refine_factor: f64,
        search_ef: u64,
    ) -> Result<Self> {
        let refine = refine_factor > 0.0 && VectorIndexOptions::parse(index_options)?.refine;
        Ok(Self {
            refine_factor: refine.then_some(refine_factor),
            search_ef: (search_ef > 0).then_some(search_ef as usize),
        })
    }

    /// `limit * refine_factor` rounded up, at least `limit`.
    pub fn candidates(&self, limit: usize) -> usize {
        match self.refine_factor {
            Some(factor) => {
                // Lowered by a few ulps first: 100 * 1.1 is 110.00000000000001 in
                // f64, while 3 * 1.0000001 must still round up to 4.
                let product = limit as f64 * factor * (1.0 - 4.0 * f64::EPSILON);
                (product.ceil() as usize).max(limit)
            }
            None => limit,
        }
    }
}

#[derive(Debug, Clone)]
struct VectorIndexParam {
    index_name: String,
    index_version: String,
    m: Option<usize>,
    ef_construct: Option<usize>,
    refine: bool,
    distances: Vec<DistanceType>,
    field_offsets: Vec<(usize, ColumnId)>,
}

#[derive(Clone)]
pub struct VectorIndexBuilder {
    // Parameters for each vector index
    index_params: Vec<VectorIndexParam>,
    field_offsets_set: HashSet<usize>,
    statistics_params: BTreeMap<usize, (ColumnId, DistanceType)>,

    // Collected vector columns
    columns: BTreeMap<usize, Vec<Column>>,
}

pub(crate) struct VectorIndexWriteSpec {
    builder: VectorIndexBuilder,
    thresholds: BlockThresholds,
    build_threshold: usize,
}

impl BlockIndexSpec for VectorIndexWriteSpec {
    fn new_writer(&self, context: BlockIndexWriteContext) -> Result<Box<dyn BlockIndexWriter>> {
        Ok(Box::new(VectorIndexBlockWriter {
            builder: self.builder.clone(),
            thresholds: self.thresholds,
            build_threshold: self.build_threshold,
            locations: context.meta_locations,
            table_meta_timestamps: context.table_meta_timestamps,
        }))
    }
}

struct VectorIndexBlockWriter {
    builder: VectorIndexBuilder,
    thresholds: BlockThresholds,
    build_threshold: usize,
    locations: TableMetaLocationGenerator,
    table_meta_timestamps: TableMetaTimestamps,
}

impl BlockIndexWriter for VectorIndexBlockWriter {
    fn write(&mut self, block: &DataBlock) -> Result<()> {
        self.builder.add_block(block)
    }

    fn needs_file_size(&self, rows: usize, block_size: usize) -> bool {
        !self
            .thresholds
            .should_build_vector_index(self.build_threshold, rows, block_size, 0)
    }

    fn finish(
        mut self: Box<Self>,
        block_size: usize,
        file_size: usize,
    ) -> Result<PendingBlockIndexOutput> {
        let pending =
            self.builder
                .finalize_block(&self.locations, self.table_meta_timestamps, |rows| {
                    self.thresholds.should_build_vector_index(
                        self.build_threshold,
                        rows,
                        block_size,
                        file_size,
                    )
                })?;
        Ok(PendingBlockIndexOutput {
            vector: Some(pending),
            ..Default::default()
        })
    }
}

impl VectorIndexBuilder {
    pub(crate) fn into_write_spec(
        self,
        thresholds: BlockThresholds,
        build_threshold: usize,
    ) -> VectorIndexWriteSpec {
        VectorIndexWriteSpec {
            builder: self,
            thresholds,
            build_threshold,
        }
    }

    pub fn try_create(
        table_indexes: &BTreeMap<String, TableIndex>,
        schema: TableSchemaRef,
        is_sync: bool,
    ) -> Result<Option<VectorIndexBuilder>> {
        let mut index_params = Vec::with_capacity(table_indexes.len());
        let mut field_offsets_set = HashSet::new();
        let mut statistics_params = BTreeMap::new();

        for index in table_indexes.values() {
            if !matches!(index.index_type, TableIndexType::Vector) {
                continue;
            }
            if is_sync && !index.sync_creation {
                continue;
            }

            let mut offsets = Vec::with_capacity(index.column_ids.len());
            for column_id in &index.column_ids {
                for (offset, field) in schema.fields.iter().enumerate() {
                    if field.column_id() == *column_id {
                        offsets.push((offset, *column_id));
                        break;
                    }
                }
            }
            // ignore invalid index
            if offsets.len() != index.column_ids.len() {
                debug!(
                    "Ignoring invalid vector index: {}, missing columns",
                    index.name
                );
                continue;
            }

            let VectorIndexOptions {
                m,
                ef_construct,
                distances,
                refine,
            } = VectorIndexOptions::parse(&index.options)?;
            if distances.is_empty() {
                debug!(
                    "Ignoring vector index: {}, no valid distance types",
                    index.name
                );
                continue;
            }
            for (offset, column_id) in &offsets {
                field_offsets_set.insert(*offset);
                // Vector statistics currently use only the first configured distance type
                // to avoid scanning the same vectors multiple times during block writing.
                // If stat-based pruning needs full coverage for multi-distance indexes,
                // extend statistics_params to keep all distance types per column.
                statistics_params
                    .entry(*offset)
                    .or_insert((*column_id, distances[0]));
            }
            info!(
                "Added vector index parameters for {}: m={:?}, ef_construct={:?}, distances={:?}",
                index.name, m, ef_construct, distances
            );
            let index_param = VectorIndexParam {
                index_name: index.name.clone(),
                index_version: index.version.clone(),
                // Without refine the bundle contains HNSW components only.
                refine,
                m,
                ef_construct,
                distances,
                field_offsets: offsets,
            };
            index_params.push(index_param);
        }

        let mut columns = BTreeMap::new();
        for offset in &field_offsets_set {
            columns.insert(*offset, vec![]);
        }

        if !field_offsets_set.is_empty() {
            Ok(Some(VectorIndexBuilder {
                index_params,
                field_offsets_set,
                statistics_params,
                columns,
            }))
        } else {
            Ok(None)
        }
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        for offset in &self.field_offsets_set {
            let block_entry = block.get_by_offset(*offset);
            let column = block_entry.to_column();

            if let Some(columns) = self.columns.get_mut(offset) {
                columns.push(column);
            } else {
                return Err(ErrorCode::Internal("Can't find vector column"));
            }
        }
        Ok(())
    }

    /// Always build statistics, even when the block needs no index files.
    pub(crate) fn finalize_block(
        &mut self,
        locations: &TableMetaLocationGenerator,
        table_meta_timestamps: TableMetaTimestamps,
        should_build: impl FnOnce(usize) -> bool,
    ) -> Result<PendingVectorIndex> {
        let start = Instant::now();
        let columns = self.take_concated_columns()?;
        let statistics = self.build_vector_statistics(&columns)?;
        // All columns are concatenated from the same blocks.
        let row_count = columns.values().next().map(Column::len).unwrap_or(0);
        let mut files = Vec::with_capacity(self.index_params.len());
        let params: &[VectorIndexParam] = if should_build(row_count) {
            &self.index_params
        } else {
            &[]
        };
        for param in params {
            let (m, ef_construct) = hnsw_build_params(param.m, param.ef_construct, row_count);
            let mut bundle = VectorBundleBuilder::new(
                param.index_name.clone(),
                param.index_version.clone(),
                row_count as u64,
            );
            for &(offset, column_id) in &param.field_offsets {
                let column = columns
                    .get(&offset)
                    .ok_or_else(|| ErrorCode::Internal("Vector source column missing"))?;
                // Common to all distance representations and optional FP16 pages.
                // Non-nullable and nullable-but-all-valid columns need no bitmap.
                let validity = column
                    .as_nullable()
                    .map(|nullable| nullable.validity())
                    .filter(|bitmap| bitmap.null_count() != 0);
                if let Some(bitmap) = validity {
                    bundle.add_validity(column_id, bitmap)?;
                }
                for &distance in &param.distances {
                    let (fields, entries) =
                        HNSWIndex::build(m, ef_construct, column_id, column.clone(), distance)?;
                    for (field, entry) in fields.into_iter().zip(entries) {
                        let column = entry.to_column();
                        let bytes = column
                            .as_binary()
                            .and_then(|column| column.index(0))
                            .ok_or_else(|| ErrorCode::Internal("Invalid HNSW component"))?;
                        bundle.add_hnsw(field.name().clone(), bytes)?;
                    }
                }
                if param.refine {
                    bundle.add_fp16_data(column_id, column)?;
                }
            }
            let file = PendingIndexFile {
                location: locations
                    .gen_vector_index_v2_location(&param.index_version, table_meta_timestamps),
                data: Buffer::from(bundle.finish()?),
            };
            let meta = BlockIndexMeta {
                index_name: param.index_name.clone(),
                index_version: param.index_version.clone(),
                location: file.location.clone(),
                size: file.size(),
            };
            files.push((meta, file));
        }
        metrics_inc_block_vector_index_generate_milliseconds(start.elapsed().as_millis() as u64);
        Ok(PendingVectorIndex { files, statistics })
    }

    fn take_concated_columns(&mut self) -> Result<BTreeMap<usize, Column>> {
        let mut columns = BTreeMap::new();
        for offset in &self.field_offsets_set {
            columns.insert(*offset, vec![]);
        }
        std::mem::swap(&mut self.columns, &mut columns);

        let mut concated_columns = BTreeMap::new();
        for (offset, columns) in columns.into_iter() {
            let concated_column = Column::concat_columns(columns)?;
            concated_columns.insert(offset, concated_column);
        }

        Ok(concated_columns)
    }

    fn build_vector_statistics(
        &self,
        concated_columns: &BTreeMap<usize, Column>,
    ) -> Result<Option<StatisticsOfVectorColumns>> {
        if self.statistics_params.is_empty() {
            return Ok(None);
        }

        let mut statistics = StatisticsOfVectorColumns::new();
        for (offset, (column_id, distance_type)) in &self.statistics_params {
            let Some(column) = concated_columns.get(offset) else {
                return Err(ErrorCode::Internal("Can't find vector column"));
            };
            let vector_distance_type = distance_type.vector_distance_type();
            if let Some(vector_stats) = vector_statistics_from_column(column, *distance_type)? {
                statistics.insert((*column_id, vector_distance_type), vector_stats);
            }
        }

        Ok((!statistics.is_empty()).then_some(statistics))
    }
}

/// HNSW `(m, ef_construct)` for a block of `rows` rows: the options when set,
/// otherwise the defaults, with `LARGE_BLOCK_M` and `LARGE_BLOCK_EF_CONSTRUCT` from
/// `LARGE_BLOCK_ROWS` rows.
fn hnsw_build_params(m: Option<usize>, ef_construct: Option<usize>, rows: usize) -> (usize, usize) {
    let (default_m, default_ef_construct) = match rows >= LARGE_BLOCK_ROWS {
        true => (LARGE_BLOCK_M, LARGE_BLOCK_EF_CONSTRUCT),
        false => (DEFAULT_M, DEFAULT_EF_CONSTRUCT),
    };
    (
        m.unwrap_or(default_m),
        ef_construct.unwrap_or(default_ef_construct),
    )
}

fn vector_statistics_from_column(
    column: &Column,
    distance_type: DistanceType,
) -> Result<Option<VectorColumnStatistics>> {
    match column {
        Column::Nullable(nullable_column) => match nullable_column.column() {
            Column::Vector(VectorColumn::Float32((values, dimension))) => {
                let valid_rows = nullable_column.validity().true_count();
                let null_rows = nullable_column.validity().null_count();
                if null_rows == 0 {
                    vector_statistics_from_vectors(values.as_slice(), *dimension, distance_type)
                } else {
                    let mut valid_values = Vec::with_capacity(valid_rows * *dimension);
                    for (row, vector) in values.chunks_exact(*dimension).enumerate() {
                        if nullable_column.validity().get_bit(row) {
                            valid_values.extend_from_slice(vector);
                        }
                    }
                    vector_statistics_from_vectors(
                        valid_values.as_slice(),
                        *dimension,
                        distance_type,
                    )
                }
            }
            _ => Ok(None),
        },
        Column::Vector(VectorColumn::Float32((values, dimension))) => {
            vector_statistics_from_vectors(values.as_slice(), *dimension, distance_type)
        }
        _ => Ok(None),
    }
}

fn vector_statistics_from_vectors(
    values: &[F32],
    dimension: usize,
    distance_type: DistanceType,
) -> Result<Option<VectorColumnStatistics>> {
    if dimension == 0 || values.is_empty() || !values.len().is_multiple_of(dimension) {
        return Ok(None);
    }

    let rows = values.len() / dimension;
    if matches!(distance_type, DistanceType::Dot) {
        return vector_dot_statistics_from_vectors(values, dimension, rows);
    }

    vector_l1_l2_statistics_from_vectors(values, dimension, rows, distance_type)
}

fn vector_l1_l2_statistics_from_vectors(
    values: &[F32],
    dimension: usize,
    rows: usize,
    distance_type: DistanceType,
) -> Result<Option<VectorColumnStatistics>> {
    let values = values.iter().map(|value| value.0).collect::<Vec<_>>();
    let mut centroid = vec![0.0_f64; dimension];
    for vector in values.chunks_exact(dimension) {
        for (idx, value) in vector.iter().enumerate() {
            centroid[idx] += *value as f64;
        }
    }

    let centroid = centroid
        .into_iter()
        .map(|value| (value / rows as f64) as f32)
        .collect::<Vec<_>>();
    // Rounded to FP16 when possible, so the statistics pack; the radius is around it.
    let centroid = fp16_centroid(&centroid).unwrap_or(centroid);

    let mut radius = 0.0_f32;
    let vector_distance_type = distance_type.vector_distance_type();
    for vector in values.chunks_exact(dimension) {
        radius = radius.max(vector_stat_distance(
            vector,
            &centroid,
            vector_distance_type,
        )?);
    }

    Ok(Some(VectorColumnStatistics {
        centroid: centroid.into_iter().map(F32::from).collect(),
        radius: F32::from(radius),
        row_count: rows as u64,
    }))
}

fn vector_dot_statistics_from_vectors(
    values: &[F32],
    dimension: usize,
    rows: usize,
) -> Result<Option<VectorColumnStatistics>> {
    let mut normalized_values = Vec::with_capacity(values.len());
    for vector in values.chunks_exact(dimension) {
        let mut vector = vector.iter().map(|value| value.0).collect::<Vec<_>>();
        normalize_vector(&mut vector);
        normalized_values.extend_from_slice(&vector);
    }

    let mut centroid = vec![0.0_f64; dimension];
    for vector in normalized_values.chunks_exact(dimension) {
        for (idx, value) in vector.iter().enumerate() {
            centroid[idx] += *value as f64;
        }
    }

    let mut centroid = centroid
        .into_iter()
        .map(|value| (value / rows as f64) as f32)
        .collect::<Vec<_>>();
    normalize_vector(&mut centroid);
    // Rounded to FP16 as above.
    let centroid = fp16_centroid(&centroid).unwrap_or(centroid);

    let mut radius = 0.0_f32;
    let vector_distance_type = DistanceType::Dot.vector_distance_type();
    for vector in normalized_values.chunks_exact(dimension) {
        radius = radius.max(vector_stat_distance(
            vector,
            &centroid,
            vector_distance_type,
        )?);
    }

    Ok(Some(VectorColumnStatistics {
        centroid: centroid.into_iter().map(F32::from).collect(),
        radius: F32::from(radius),
        row_count: rows as u64,
    }))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchemaRefExt;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::VectorDataType;

    use super::*;

    fn vector_index(name: &str, options: &[(&str, &str)]) -> TableIndex {
        let mut options = options
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<BTreeMap<_, _>>();
        options.insert(VECTOR_INDEX_OPT_DISTANCE.to_string(), "l2".to_string());
        TableIndex {
            index_type: TableIndexType::Vector,
            name: name.to_string(),
            column_ids: vec![1],
            sync_creation: true,
            version: format!("{name}_v1"),
            options,
        }
    }

    /// The indexes `finalize_block` writes for `rows` rows, and whether it builds statistics.
    fn index_files(
        indexes: &[TableIndex],
        rows: usize,
        build_threshold: usize,
    ) -> Result<(Vec<String>, bool)> {
        let schema = TableSchemaRefExt::create(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::UInt64)),
            TableField::new(
                "embedding",
                TableDataType::Vector(VectorDataType::Float32(4)),
            ),
        ]);
        let indexes = indexes
            .iter()
            .map(|index| (index.name.clone(), index.clone()))
            .collect();
        let builder = VectorIndexBuilder::try_create(&indexes, schema, true)?
            .ok_or_else(|| ErrorCode::Internal("No vector index"))?;
        let mut writer = Box::new(VectorIndexBlockWriter {
            builder,
            thresholds: BlockThresholds::default(),
            build_threshold,
            locations: TableMetaLocationGenerator::new("test".into()),
            table_meta_timestamps: TableMetaTimestamps::new(None, chrono::Duration::hours(1)),
        });
        let values = (0..rows * 4)
            .map(|value| F32::from(value as f32))
            .collect::<Vec<_>>();
        let block = DataBlock::new_from_columns(vec![
            UInt64Type::from_data(0..rows as u64),
            Column::Vector(VectorColumn::Float32((values.into(), 4))),
        ]);
        let size = block.estimate_block_size(block.num_columns());
        writer.write(&block)?;
        assert_eq!(writer.needs_file_size(rows, size), rows < build_threshold);
        let pending = writer.finish(size, 0)?.vector.unwrap();
        let names = pending
            .files
            .iter()
            .map(|(meta, _)| meta.index_name.clone())
            .collect();
        Ok((names, pending.statistics.is_some()))
    }

    #[test]
    fn test_search_options_candidates() -> Result<()> {
        let refine = BTreeMap::from([
            ("distance".to_string(), "l2".to_string()),
            ("refine".to_string(), "true".to_string()),
        ]);
        let candidates = |factor: f64, limit: usize| -> Result<usize> {
            Ok(VectorIndexSearchOptions::new(&refine, factor, 0)?.candidates(limit))
        };
        assert_eq!(candidates(2.0, 100)?, 200);
        assert_eq!(candidates(1.5, 100)?, 150);
        assert_eq!(candidates(1.1, 100)?, 110);
        assert_eq!(candidates(1.0000001, 3)?, 4);
        assert_eq!(candidates(1.5, 3)?, 5);
        assert_eq!(candidates(0.5, 100)?, 100);
        assert_eq!(
            VectorIndexSearchOptions::new(&refine, 0.0, 0)?.refine_factor,
            None
        );
        assert_eq!(candidates(16.0, usize::MAX)?, usize::MAX);
        // Without FP16 data there is no refinement.
        let plain = BTreeMap::from([("distance".to_string(), "l2".to_string())]);
        let options = VectorIndexSearchOptions::new(&plain, 2.0, 0)?;
        assert_eq!(options.refine_factor, None);
        assert_eq!(options.candidates(100), 100);
        Ok(())
    }

    /// Options set win; otherwise `LARGE_BLOCK_M` and `LARGE_BLOCK_EF_CONSTRUCT`
    /// from `LARGE_BLOCK_ROWS` rows.
    #[test]
    fn test_hnsw_build_params() {
        let large = LARGE_BLOCK_ROWS;
        assert_eq!(hnsw_build_params(None, None, large - 1), (16, 100));
        assert_eq!(hnsw_build_params(None, None, large), (24, 200));
        assert_eq!(hnsw_build_params(Some(32), None, 10), (32, 100));
        assert_eq!(hnsw_build_params(Some(32), None, large), (32, 200));
        assert_eq!(hnsw_build_params(Some(8), Some(64), large), (8, 64));
        assert_eq!(hnsw_build_params(None, Some(100), large), (24, 100));
        assert_eq!(hnsw_build_params(None, Some(300), 10), (16, 300));

        // Unset or invalid options are unset.
        let options = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<BTreeMap<_, _>>()
        };
        let parsed = VectorIndexOptions::parse(&options(&[
            (VECTOR_INDEX_OPT_M, "abc"),
            (VECTOR_INDEX_OPT_EF_CONSTRUCT, "64"),
        ]))
        .unwrap();
        assert_eq!((parsed.m, parsed.ef_construct), (None, Some(64)));
    }

    /// Small blocks respect the session threshold, not a per-index option.
    #[test]
    fn test_finalize_block_build_threshold() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let indexes = [
            vector_index("idx_a", &[]),
            vector_index("idx_b", &[("build_threshold", "0")]),
        ];
        let names = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();
        assert_eq!(index_files(&indexes, 4, 5)?, (names(&[]), true));
        assert_eq!(
            index_files(&indexes, 5, 5)?,
            (names(&["idx_a", "idx_b"]), true)
        );
        assert_eq!(
            index_files(&indexes, 2, 0)?,
            (names(&["idx_a", "idx_b"]), true)
        );
        Ok(())
    }
}
