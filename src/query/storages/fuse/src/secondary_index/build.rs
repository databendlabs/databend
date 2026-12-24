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

//! The pipeline that builds index rows for the blocks a refresh adds and appends them to the
//! hidden table:
//!
//! 1. Async I/O ([`IndexColumnSource`]): read the chunks of the indexed column of a block.
//! 2. Sync CPU ([`BuildIndexRows`]): decode them and keep each distinct key once, NULL
//!    included, with the block ID.
//! 3. The append of the hidden table, which sorts rows by its cluster key `index_key`, writes
//!    blocks and segments, and collects them in one `CommitMeta` ([`CommitMetaSlot`]).

use std::collections::VecDeque;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::Sink;
use databend_common_pipeline::sinks::Sinker;
use databend_common_pipeline::sources::PrefetchAsyncSource;
use databend_common_pipeline::sources::PrefetchAsyncSourcer;
use databend_common_pipeline_transforms::processors::BlockMetaTransform;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_pipeline_transforms::processors::UnknownMode;
use databend_common_sql::DefaultExprBinder;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use parking_lot::Mutex;
use uuid::Uuid;

use crate::BlockReadResult;
use crate::FuseStorageFormat;
use crate::io::BlockReader;
use crate::operations::CommitMeta;
use crate::secondary_index::refresh::IndexBlock;
use crate::secondary_index::refresh::SecondaryIndexRefresh;

/// Holds the `CommitMeta` of the index rows once the pipeline finished.
#[derive(Clone, Default)]
pub struct CommitMetaSlot(Arc<Mutex<Option<CommitMeta>>>);

impl CommitMetaSlot {
    pub fn take(&self) -> Result<CommitMeta> {
        self.0
            .lock()
            .take()
            .ok_or_else(|| ErrorCode::Internal("index rows were written without a commit meta"))
    }
}

impl Sink for CommitMetaSlot {
    const NAME: &'static str = "SecondaryIndexCommitMetaSink";

    fn consume(&mut self, block: DataBlock) -> Result<()> {
        let meta = CommitMeta::try_from(block)?;
        if self.0.lock().replace(meta).is_some() {
            return Err(ErrorCode::Internal(
                "index rows were written with more than one commit meta",
            ));
        }
        Ok(())
    }
}

impl SecondaryIndexRefresh {
    /// Adds to `pipeline` the build and the append of the index rows of `blocks`. The
    /// returned slot holds what the append wrote, for [`SecondaryIndexRefresh::commit`].
    pub fn build_index_rows(
        &self,
        ctx: Arc<dyn TableContext>,
        blocks: Vec<IndexBlock>,
        pipeline: &mut Pipeline,
    ) -> Result<CommitMetaSlot> {
        let base = self.base();
        let field = self.field();
        let column_id = field.column_id();
        // A block that does not store an ordinary column reads its missing value, which
        // index rows may keep only if every session reads the same value.
        let missing = match blocks
            .iter()
            .any(|block| block.meta.column_chunk(&column_id).is_none())
        {
            false => None,
            true => {
                let value = DefaultExprBinder::try_new(ctx.clone())?
                    .get_session_independent_missing_scalar(&base.schema(), field)?;
                Some(value.ok_or_else(|| {
                    ErrorCode::RefreshIndexError(format!(
                        "some blocks of table {} do not store column {}, and its default depends on the session; fill the column first, e.g. with UPDATE",
                        base.get_table_info().name,
                        field.name()
                    ))
                })?)
            }
        };

        let position = base
            .schema()
            .fields()
            .iter()
            .position(|f| f.column_id() == column_id)
            .ok_or_else(|| ErrorCode::Internal("the indexed column is not in the table"))?;
        let reader = base.create_block_reader(
            ctx.clone(),
            Projection::Columns(vec![position]),
            CachePolicy::READ_ONLY,
        )?;
        let hidden = self.index_table();
        let key_type = hidden
            .schema()
            .fields()
            .first()
            .map(|field| DataType::from(field.data_type()))
            .ok_or_else(|| ErrorCode::Internal("the index table has no index key"))?;
        let field_type = DataType::from(field.data_type());
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let max_threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(blocks.len())
            .max(1);
        let queue = Arc::new(Mutex::new(VecDeque::from(blocks)));

        pipeline.add_source(
            |output| {
                let source = IndexColumnSource {
                    queue: queue.clone(),
                    reader: reader.clone(),
                    column_id,
                    settings: read_settings,
                };
                PrefetchAsyncSourcer::create(ctx.get_scan_progress(), output, source)
            },
            max_threads,
        )?;
        let storage_format = base.get_storage_format();
        pipeline.add_block_meta_transformer(|| BuildIndexRows {
            ctx: ctx.clone(),
            reader: reader.clone(),
            storage_format,
            field_type: field_type.clone(),
            key_type: key_type.clone(),
            missing: missing.clone(),
        });

        hidden.do_append_data(ctx.clone(), pipeline, self.timestamps())?;
        hidden.add_append_commit_meta(ctx, pipeline, self.timestamps())?;
        let slot = CommitMetaSlot::default();
        pipeline.add_sink(|input| Ok(ProcessorPtr::create(Sinker::create(input, slot.clone()))))?;
        Ok(slot)
    }
}

/// Stage 1 -> stage 2: the indexed column of one block, `read` unless the block does not
/// store it.
struct IndexColumnRead {
    block_id: Uuid,
    meta: Arc<BlockMeta>,
    read: Option<BlockReadResult>,
}

impl Debug for IndexColumnRead {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "IndexColumnRead({})", self.block_id)
    }
}

local_block_meta_serde!(IndexColumnRead);
#[typetag::serde(name = "secondary_index_column_read")]
impl BlockMetaInfo for IndexColumnRead {}

struct IndexColumnSource {
    queue: Arc<Mutex<VecDeque<IndexBlock>>>,
    reader: Arc<BlockReader>,
    column_id: u32,
    settings: ReadSettings,
}

#[async_trait::async_trait]
impl PrefetchAsyncSource for IndexColumnSource {
    const NAME: &'static str = "SecondaryIndexColumnSource";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    fn is_full(&self, prefetched: &[DataBlock]) -> bool {
        !prefetched.is_empty()
    }

    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        let Some(IndexBlock { block_id, meta }) = self.queue.lock().pop_front() else {
            return Ok(None);
        };
        let read = match meta.column_chunk(&self.column_id) {
            None => None,
            Some(_) => Some(
                self.reader
                    .read_files_by_merge_io(&self.settings, &meta.data_files(), &None)
                    .await?,
            ),
        };
        Ok(Some(DataBlock::empty_with_meta(Box::new(
            IndexColumnRead {
                block_id,
                meta,
                read,
            },
        ))))
    }
}

struct BuildIndexRows {
    ctx: Arc<dyn TableContext>,
    reader: Arc<BlockReader>,
    storage_format: FuseStorageFormat,
    field_type: DataType,
    key_type: DataType,
    missing: Option<Scalar>,
}

impl BlockMetaTransform<IndexColumnRead> for BuildIndexRows {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Error;
    const NAME: &'static str = "SecondaryIndexBuildRows";

    fn transform(&mut self, input: IndexColumnRead) -> Result<Vec<DataBlock>> {
        self.ctx
            .check_aborting()
            .map_err(|e| e.with_context("building SECONDARY index rows"))?;
        let IndexColumnRead {
            block_id,
            meta,
            read,
        } = input;
        let column = match read {
            Some(read) => {
                let block = self.reader.deserialize_files(
                    meta.row_count as usize,
                    &meta.data_files(),
                    read.columns_chunks()?,
                    &self.storage_format,
                )?;
                self.ctx.get_scan_progress().incr(&ProgressValues {
                    rows: block.num_rows(),
                    bytes: block.memory_size(),
                });
                block.get_by_offset(0).to_column()
            }
            None => {
                let missing = self.missing.as_ref().ok_or_else(|| {
                    ErrorCode::Internal("a block does not store the indexed column")
                })?;
                ColumnBuilder::repeat(&missing.as_ref(), 1, &self.field_type).build()
            }
        };
        let keys = distinct_keys(column)?;
        let keys = match keys.data_type() == self.key_type {
            true => keys,
            false => keys.wrap_nullable(None),
        };
        if keys.data_type() != self.key_type {
            return Err(ErrorCode::Internal(format!(
                "index keys of type {} do not match the index table type {}",
                keys.data_type(),
                self.key_type
            )));
        }
        let block_ids = BinaryType::from_data(vec![block_id.as_bytes().to_vec(); keys.len()]);
        Ok(vec![DataBlock::new_from_columns(vec![keys, block_ids])])
    }
}

/// The distinct values of `column`, NULL included, sorted. Values are compared as the
/// comparison functions do, so a float key equal to another under `=` is kept once.
fn distinct_keys(column: Column) -> Result<Column> {
    let rows = column.len();
    let block = DataBlock::new_from_columns(vec![column]);
    let sorted = DataBlock::sort(
        &block,
        &[SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: true,
        }],
        None,
    )?;
    let column = sorted.get_by_offset(0).to_column();
    let mut keep = MutableBitmap::with_capacity(rows);
    let mut previous = None;
    for row in 0..rows {
        let value = column.index(row);
        keep.push(row == 0 || value != previous);
        previous = value;
    }
    Ok(column.filter(&keep.into()))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int32Type;

    use super::*;

    #[test]
    fn test_distinct_keys_keeps_one_null() -> Result<()> {
        let column = Int32Type::from_opt_data(vec![Some(42), Some(42), None, None, Some(7)]);
        let keys = distinct_keys(column)?;
        assert_eq!(
            keys,
            Int32Type::from_opt_data(vec![None, Some(7), Some(42)])
        );
        Ok(())
    }

    #[test]
    fn test_distinct_keys_compares_floats_as_equality_does() -> Result<()> {
        let values = [0.0, -0.0, f64::NAN, f64::NAN, 1.5];
        let column = Float64Type::from_data(values.to_vec());
        let keys = distinct_keys(column)?;
        assert_eq!(keys.len(), 3);
        Ok(())
    }
}
