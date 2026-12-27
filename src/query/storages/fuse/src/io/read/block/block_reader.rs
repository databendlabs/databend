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
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::Field;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table_context::TableContext;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::FieldIndex;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_sql::DefaultExprBinder;
use databend_common_storage::ColumnNode;
use databend_common_storage::ColumnNodes;
use databend_storages_common_cache::CachePolicy;
use opendal::Operator;

use super::stored_column_fallback::StoredColumnFallback;
use crate::BlockReadResult;
use crate::fuse_part::FuseBlockPartInfo;
use crate::io::FuseCaches;
use crate::io::TableFileOwner;
use crate::io::read::block::parquet::ColumnEncoding;
use crate::io::read::block::parquet::ParquetReadSchema;
use crate::io::read::block::parquet::column_name_paths;
use crate::io::read::block::parquet::dictionary_hint_fields;

// TODO: make BlockReader as a trait.
#[derive(Clone)]
pub struct BlockReader {
    pub(crate) ctx: Arc<dyn TableContext>,
    pub(crate) operator: Operator,
    pub(crate) projection: Projection,
    pub(crate) projected_schema: TableSchemaRef,
    pub(crate) project_indices: Arc<BTreeMap<FieldIndex, (ColumnId, Field, DataType)>>,
    /// By projection order, whether each projected field is a nested column or a field
    /// inside one, such as `t.2` of a tuple `t`: its leaf alone does not hold the nulls of
    /// its parents, so it is neither cached nor read as lengths only.
    pub(crate) project_nested: Arc<Vec<bool>>,
    pub(crate) default_vals: Vec<Scalar>,
    pub(crate) all_field_default_vals: Vec<Scalar>,
    pub policy: CachePolicy,
    /// In-memory encoding of the projected columns that are kept encoded, by column id; see
    /// `enable_encoded_columns`. Nested columns are never encoded. Fixed per reader, so computed
    /// once here and shared with [`BlockReadContext`], which builds the cache keys.
    pub(crate) column_encodings: Arc<HashMap<ColumnId, ColumnEncoding>>,
    /// Config `cache.table_data_encoded_dictionary_ndv_ratio`, read once here.
    pub(crate) dictionary_ndv_ratio: u64,
    /// Whether encoding may build encodings from the data (frame of reference, dictionaries of
    /// regular columns), see [`ColumnEncoding::encode`]. Only with the column array cache on:
    /// without it an encoded column is used once, and building it costs more than it saves.
    pub(crate) build_encodings: bool,
    /// Schema forms the Parquet column chunks are read with, including the Arrow fields the
    /// columns are read as (see [`dictionary_hint_fields`]). Fixed per reader, so built once
    /// here instead of per block.
    pub(crate) parquet_read_schema: Arc<ParquetReadSchema>,
    /// Name path of each projected column in the record batches read, by projection order.
    pub(crate) parquet_name_paths: Arc<Vec<Vec<String>>>,
    /// The projected `String` columns of which only the byte lengths of the values are read:
    /// their columns hold strings of NUL bytes of those lengths. See
    /// [`BlockReader::with_length_only_columns`].
    pub(crate) length_only_columns: Arc<HashSet<ColumnId>>,

    pub original_schema: TableSchemaRef,
    /// Pre-compiled per-block fallback for projected `STORED` computed columns absent from legacy blocks.
    pub(crate) stored_fallback: Option<Arc<StoredColumnFallback>>,
    /// The table whose blocks this reader reads, named in the error of a missing block file.
    file_owner: Arc<TableFileOwner>,
}

#[derive(Clone)]
pub struct BlockReadProjection {
    pub(crate) project_indices: Arc<BTreeMap<FieldIndex, (ColumnId, Field, DataType)>>,
}

#[derive(Clone)]
pub struct BlockReadContext {
    ctx: Arc<dyn TableContext>,
    operator: Operator,
    projection: BlockReadProjection,
    policy: CachePolicy,
    column_encodings: Arc<HashMap<ColumnId, ColumnEncoding>>,
    stored_fallback: Option<Arc<StoredColumnFallback>>,
    pub(crate) file_owner: Arc<TableFileOwner>,
}

fn inner_project_field_default_values(default_vals: &[Scalar], paths: &[usize]) -> Result<Scalar> {
    if paths.is_empty() {
        return Err(ErrorCode::BadArguments(
            "path should not be empty".to_string(),
        ));
    }
    let index = paths[0];
    if paths.len() == 1 {
        return Ok(default_vals[index].clone());
    }

    match &default_vals[index] {
        Scalar::Tuple(s) => inner_project_field_default_values(s, &paths[1..]),
        // If the default value of a tuple type is Null,
        // the default value of inner fields are also Null.
        Scalar::Null => Ok(Scalar::Null),
        _ => {
            if paths.len() > 1 {
                return Err(ErrorCode::BadArguments(
                    "Unable to get field default value by paths".to_string(),
                ));
            }
            inner_project_field_default_values(&[default_vals[index].clone()], &paths[1..])
        }
    }
}

impl BlockReader {
    fn project_schema_and_default_vals(
        schema: &TableSchemaRef,
        projection: &Projection,
        all_field_default_vals: &[Scalar],
    ) -> (TableSchemaRef, Vec<Scalar>) {
        match projection {
            Projection::Columns(indices) => {
                let projected_schema = TableSchemaRef::new(schema.project(indices));
                let default_vals: Vec<Scalar> = indices
                    .iter()
                    .map(|&i| all_field_default_vals[i].clone())
                    .collect();
                (projected_schema, default_vals)
            }
            Projection::InnerColumns(path_indices) => {
                let projected_schema = TableSchemaRef::new(schema.inner_project(path_indices));
                let default_vals: Vec<Scalar> = path_indices
                    .values()
                    .map(|path| {
                        inner_project_field_default_values(all_field_default_vals, path).unwrap()
                    })
                    .collect();
                (projected_schema, default_vals)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_reader(
        ctx: Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        operator: Operator,
        original_schema: TableSchemaRef,
        all_field_default_vals: Vec<Scalar>,
        projection: Projection,
        policy: CachePolicy,
        length_only_columns: Arc<HashSet<ColumnId>>,
        parent_stored: Option<Option<&StoredColumnFallback>>,
        enable_stored_fallback: bool,
    ) -> Result<Arc<BlockReader>> {
        let arrow_schema = Arc::new(original_schema.as_ref().into());
        let (projected_schema, default_vals) = Self::project_schema_and_default_vals(
            &original_schema,
            &projection,
            &all_field_default_vals,
        );

        let column_nodes = ColumnNodes::new_from_schema(&arrow_schema, Some(&original_schema));
        let project_column_nodes: Vec<ColumnNode> = projection
            .project_column_nodes(&column_nodes)?
            .iter()
            .map(|c| (*c).clone())
            .collect();
        let project_indices = Arc::new(Self::build_projection_indices(&project_column_nodes));
        let project_nested = Arc::new(
            project_column_nodes
                .iter()
                .map(|column_node| column_node.is_nested)
                .collect::<Vec<_>>(),
        );
        // The statement's policy applies too, as for every reader built from its context.
        let policy = policy.at_most(ctx.cache_policy());
        // Only query scans (which populate the memory cache) produce encoded columns.
        let encode_columns =
            policy.memory.writes() && ctx.get_settings().get_enable_encoded_columns()?;
        let column_encodings = projected_schema
            .fields
            .iter()
            .zip(project_column_nodes.iter())
            .filter(|_| encode_columns)
            .filter(|(_, column_node)| !column_node.is_nested)
            .filter_map(|(field, _)| {
                let encoding = ColumnEncoding::for_type(&field.data_type().into())?;
                Some((field.column_id, encoding))
            })
            .collect::<HashMap<_, _>>();
        let build_encodings = FuseCaches::instance().column_arrays.is_enabled();
        let dictionary_ndv_ratio = if encode_columns {
            GlobalConfig::instance()
                .cache
                .table_data_encoded_dictionary_ndv_ratio
                .min(100)
        } else {
            0
        };
        // Projected columns whose Parquet dictionary is kept.
        let parquet_hint_fields = dictionary_hint_fields(
            &original_schema,
            projected_schema
                .fields
                .iter()
                .filter(|field| {
                    column_encodings
                        .get(&field.column_id)
                        .is_some_and(|encoding| {
                            encoding.reuses_parquet_dictionary(&field.data_type().into())
                        })
                })
                .map(|field| field.column_id),
        );

        let parquet_read_schema = Arc::new(ParquetReadSchema::try_new(
            &original_schema,
            parquet_hint_fields,
            None,
        )?);
        let parquet_name_paths = Arc::new(column_name_paths(&projection, &original_schema));
        let stored_fallback = match parent_stored {
            Some(parent) => parent.and_then(|fb| fb.reproject(&projection, &projected_schema)),
            None if enable_stored_fallback => StoredColumnFallback::try_new(
                &ctx,
                &original_schema,
                &projection,
                &projected_schema,
            )?,
            None => None,
        };

        Ok(Arc::new(BlockReader {
            ctx,
            operator,
            projection,
            projected_schema,
            project_indices,
            project_nested,
            default_vals,
            all_field_default_vals,
            policy,
            column_encodings: Arc::new(column_encodings),
            dictionary_ndv_ratio,
            build_encodings,
            parquet_read_schema,
            parquet_name_paths,
            length_only_columns,
            original_schema,
            stored_fallback,
            file_owner,
        }))
    }

    /// The columns of which this reader reads only the byte lengths of the values.
    pub fn length_only_columns(&self) -> &HashSet<ColumnId> {
        &self.length_only_columns
    }

    /// This reader, reading only the byte lengths of the values of `columns`, projected
    /// `String` or `Nullable(String)` columns, when their chunks are not cached as columns: their
    /// columns hold strings of NUL bytes of the lengths of the values. Only for columns whose
    /// values are read by nothing but functions of their lengths, such as `octet_length`.
    pub fn with_length_only_columns(&self, columns: HashSet<ColumnId>) -> Arc<BlockReader> {
        Arc::new(BlockReader {
            length_only_columns: Arc::new(columns),
            ..self.clone()
        })
    }

    pub fn create(
        ctx: Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        operator: Operator,
        schema: TableSchemaRef,
        projection: Projection,
        policy: CachePolicy,
    ) -> Result<Arc<BlockReader>> {
        Self::create_with_stored_fallback(
            ctx, file_owner, operator, schema, projection, policy, true,
        )
    }

    pub fn create_with_stored_fallback(
        ctx: Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        operator: Operator,
        schema: TableSchemaRef,
        projection: Projection,
        policy: CachePolicy,
        enable_stored_fallback: bool,
    ) -> Result<Arc<BlockReader>> {
        let mut all_field_default_vals = Vec::with_capacity(schema.fields().len());
        let mut default_exprs_binder = DefaultExprBinder::try_new(ctx.clone())?;
        for field in schema.fields() {
            // A block that lacks a column reads the value the rows written before the column
            // was added, or before its default changed, read.
            all_field_default_vals.push(default_exprs_binder.get_missing_scalar(&schema, field)?);
        }

        Self::build_reader(
            ctx,
            file_owner,
            operator,
            schema,
            all_field_default_vals,
            projection,
            policy,
            Default::default(),
            None,
            enable_stored_fallback,
        )
    }

    /// A reader of `projection`, which reads only the lengths of the columns this reader does.
    pub fn change_projection(&self, projection: Projection) -> Result<Arc<BlockReader>> {
        Self::build_reader(
            self.ctx.clone(),
            self.file_owner.clone(),
            self.operator.clone(),
            self.original_schema.clone(),
            self.all_field_default_vals.clone(),
            projection,
            self.policy,
            self.length_only_columns.clone(),
            Some(self.stored_fallback.as_deref()),
            self.stored_fallback.is_some(),
        )
    }

    // Build non duplicate leaf_indices to avoid repeated read column from parquet
    pub(crate) fn build_projection_indices(
        columns: &[ColumnNode],
    ) -> BTreeMap<FieldIndex, (ColumnId, Field, DataType)> {
        let mut indices = BTreeMap::new();
        for column in columns {
            for (i, index) in column.leaf_indices.iter().enumerate() {
                let f = DataField::try_from(&column.field).unwrap();
                indices.insert(
                    *index,
                    (
                        column.leaf_column_ids[i],
                        column.field.clone(),
                        f.data_type().clone(),
                    ),
                );
            }
        }
        indices
    }

    pub fn schema(&self) -> TableSchemaRef {
        self.projected_schema.clone()
    }

    pub fn data_fields(&self) -> Vec<DataField> {
        self.schema().fields().iter().map(DataField::from).collect()
    }

    pub fn data_schema(&self) -> DataSchema {
        self.schema().into()
    }

    pub fn default_values(&self) -> &[Scalar] {
        &self.default_vals
    }

    pub fn operator(&self) -> Operator {
        self.operator.clone()
    }

    pub fn read_context(&self) -> BlockReadContext {
        BlockReadContext {
            ctx: self.ctx.clone(),
            operator: self.operator.clone(),
            projection: BlockReadProjection {
                project_indices: self.project_indices.clone(),
            },
            policy: self.policy,
            column_encodings: self.column_encodings.clone(),
            stored_fallback: self.stored_fallback.clone(),
            file_owner: self.file_owner.clone(),
        }
    }

    pub(crate) fn missing_stored_dep_column_ids(
        &self,
        part: &FuseBlockPartInfo,
    ) -> HashSet<ColumnId> {
        self.stored_fallback
            .as_deref()
            .map_or_else(HashSet::new, |fb| {
                let files = part.data_files();
                fb.missing_with_deps(|id| files.iter().any(|f| f.col_metas.contains_key(id)))
                    .1
            })
    }
}

impl BlockReadContext {
    pub fn operator(&self) -> &Operator {
        &self.operator
    }

    pub(crate) fn project_indices(&self) -> &BTreeMap<FieldIndex, (ColumnId, Field, DataType)> {
        self.projection.project_indices.as_ref()
    }

    pub(crate) fn policy(&self) -> CachePolicy {
        self.policy
    }

    pub(crate) fn column_encoding(&self, column_id: ColumnId) -> Option<ColumnEncoding> {
        self.column_encodings.get(&column_id).copied()
    }

    pub(crate) fn storage_fetch_part_num(&self) -> Result<usize> {
        Ok(self.ctx.get_settings().get_storage_fetch_part_num()? as usize)
    }

    pub(crate) fn storage_io_merge_equivalent_bytes(&self) -> Result<u64> {
        self.ctx
            .get_settings()
            .get_storage_io_merge_equivalent_bytes()
    }

    pub(crate) fn stored_fallback(&self) -> Option<&StoredColumnFallback> {
        self.stored_fallback.as_deref()
    }

    pub(crate) fn report_cache_metrics<'a>(
        &self,
        block_read_res: &BlockReadResult,
        ranges: impl Iterator<Item = &'a std::ops::Range<u64>>,
    ) {
        let bytes_read_from_storage: usize = ranges
            .map(|range| range.end as usize - range.start as usize)
            .sum();

        let cache_metrics = self.ctx.get_data_cache_metrics();
        let read_from_disk_cache: usize = block_read_res
            .disk_column_data
            .iter()
            .map(|(_, bytes)| bytes.len())
            .sum();

        let read_from_in_mem_cache_array: usize = block_read_res
            .cached_column_array
            .iter()
            .map(|(_, sized_array)| sized_array.1)
            .sum();

        cache_metrics.add_cache_metrics(
            bytes_read_from_storage,
            read_from_disk_cache,
            read_from_in_mem_cache_array,
        );
    }
}
