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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_nums;
use databend_common_pipeline::sources::PrefetchAsyncSource;
use databend_common_pipeline_transforms::processors::AsyncTransform;
use databend_common_pipeline_transforms::processors::BlockMetaTransform;
use databend_common_pipeline_transforms::processors::UnknownMode;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use log::debug;
use log::info;
use opendal::Operator;
use parking_lot::Mutex;

use super::plan::VirtualColumnRefreshPartInfo;
use crate::BlockReadResult;
use crate::FuseStorageFormat;
use crate::io::BlockReader;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnState;
use crate::io::WriteSettings;
use crate::io::write_data;
use crate::operations::BlockMetaIndex;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;

const VIRTUAL_COLUMN_PROGRESS_LOG_STEP: usize = 10;

pub enum VirtualColumnRefreshInput {
    Raw {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        read_res: BlockReadResult,
    },
    PreDecoded {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        block: DataBlock,
    },
}

local_block_meta_serde!(VirtualColumnRefreshInput);
#[typetag::serde(name = "virtual_column_refresh_input")]
impl BlockMetaInfo for VirtualColumnRefreshInput {}
impl std::fmt::Debug for VirtualColumnRefreshInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VirtualColumnRefreshInput")
    }
}

pub struct BuiltVirtualColumnSidecar {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
    pub state: VirtualColumnState,
}

local_block_meta_serde!(BuiltVirtualColumnSidecar);
#[typetag::serde(name = "built_virtual_column_sidecar")]
impl BlockMetaInfo for BuiltVirtualColumnSidecar {}
impl std::fmt::Debug for BuiltVirtualColumnSidecar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BuiltVirtualColumnSidecar")
    }
}

/// Builds a `_vb_v2` sidecar from a decoded Variant `DataBlock`, dropping the
/// source block before Parquet serialization to keep peak RSS bounded.
pub(super) fn build_virtual_column_state(
    builder_template: &VirtualColumnBuilder,
    segment_layouts: &HashMap<usize, Arc<VirtualColumnLayout>>,
    segment_idx: usize,
    write_settings: &WriteSettings,
    block_location: &Location,
    location_generator: &TableMetaLocationGenerator,
    table_meta_timestamps: Option<TableMetaTimestamps>,
    block: DataBlock,
) -> Result<VirtualColumnState> {
    let mut vc_builder = match segment_layouts.get(&segment_idx) {
        Some(layout) => builder_template
            .clone()
            .with_adaptive_layout(layout.clone()),
        None => builder_template.clone(),
    };
    vc_builder.add_block(&block)?;
    drop(block);
    vc_builder.finalize_for_table(
        write_settings,
        block_location,
        location_generator,
        table_meta_timestamps,
    )
}

/// Writes non-empty serialized `_vb_v2` Parquet bytes to object storage,
/// records write metrics, and returns the finalized draft metadata.
#[async_backtrace::framed]
pub(super) async fn write_virtual_column_sidecar(
    operator: &Operator,
    state: VirtualColumnState,
) -> Result<DraftVirtualBlockMeta> {
    if let Some(vc) = &state.draft_virtual_block_meta.virtual_columns
        && vc.virtual_column_size > 0
    {
        let start = Instant::now();
        write_data(state.data, operator, &vc.virtual_location.0).await?;
        metrics_inc_block_virtual_column_write_nums(1);
        metrics_inc_block_virtual_column_write_bytes(vc.virtual_column_size);
        metrics_inc_block_virtual_column_write_milliseconds(start.elapsed().as_millis() as u64);
    }
    Ok(state.draft_virtual_block_meta)
}

/// Stage 1 (Async I/O): downloads raw compressed Variant column chunks via
/// merge-IO (`CachePolicy::READ_ONLY`), reusing any pre-sampled local blocks.
pub struct VirtualColumnRefreshSource {
    ctx: Arc<dyn TableContext>,
    block_reader: Arc<BlockReader>,
    presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    prefetch_num: usize,
}

impl VirtualColumnRefreshSource {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        block_reader: Arc<BlockReader>,
        presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
        prefetch_num: usize,
    ) -> Self {
        Self {
            ctx,
            block_reader,
            presampled_blocks,
            prefetch_num,
        }
    }
}

#[async_trait::async_trait]
impl PrefetchAsyncSource for VirtualColumnRefreshSource {
    const NAME: &'static str = "VirtualColumnRefreshSource";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    fn is_full(&self, prefetched: &[DataBlock]) -> bool {
        prefetched.len() >= self.prefetch_num
    }

    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        let Some(part) = self.ctx.get_partition() else {
            return Ok(None);
        };
        let part = VirtualColumnRefreshPartInfo::from_part(&part)?;

        let meta = if let Some(block) = self
            .presampled_blocks
            .lock()
            .remove(&part.block_meta.location.0)
        {
            VirtualColumnRefreshInput::PreDecoded {
                index: part.index.clone(),
                block_meta: part.block_meta.clone(),
                block,
            }
        } else {
            let settings = ReadSettings::from_ctx(&self.ctx)?;
            let read_res = self
                .block_reader
                .read_files_by_merge_io(&settings, &part.block_meta.data_files(), &None)
                .await?;
            VirtualColumnRefreshInput::Raw {
                index: part.index.clone(),
                block_meta: part.block_meta.clone(),
                read_res,
            }
        };
        Ok(Some(DataBlock::empty_with_meta(Box::new(meta))))
    }
}

/// Stage 2 (Sync CPU): decompresses Parquet chunks and runs zero-copy `VirtualColumnBuilder`.
pub struct BuildVirtualColumnTransform {
    scan_progress: Arc<Progress>,
    block_reader: Arc<BlockReader>,
    storage_format: FuseStorageFormat,
    write_settings: WriteSettings,
    builder_template: VirtualColumnBuilder,
    segment_layouts: Arc<HashMap<usize, Arc<VirtualColumnLayout>>>,
    location_generator: TableMetaLocationGenerator,
    table_meta_timestamps: Option<TableMetaTimestamps>,
}

impl BuildVirtualColumnTransform {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        ctx: Arc<dyn TableContext>,
        block_reader: Arc<BlockReader>,
        storage_format: FuseStorageFormat,
        write_settings: WriteSettings,
        builder_template: VirtualColumnBuilder,
        segment_layouts: Arc<HashMap<usize, Arc<VirtualColumnLayout>>>,
        location_generator: TableMetaLocationGenerator,
        table_meta_timestamps: Option<TableMetaTimestamps>,
    ) -> Self {
        Self {
            scan_progress: ctx.get_scan_progress(),
            block_reader,
            storage_format,
            write_settings,
            builder_template,
            segment_layouts,
            location_generator,
            table_meta_timestamps,
        }
    }
}

impl BlockMetaTransform<VirtualColumnRefreshInput> for BuildVirtualColumnTransform {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Pass;
    const NAME: &'static str = "BuildVirtualColumnTransform";

    fn transform(&mut self, input: VirtualColumnRefreshInput) -> Result<Vec<DataBlock>> {
        let (index, block_meta, block) = match input {
            VirtualColumnRefreshInput::Raw {
                index,
                block_meta,
                read_res,
            } => {
                let block = self.block_reader.deserialize_files(
                    block_meta.row_count as usize,
                    &block_meta.data_files(),
                    read_res.columns_chunks()?,
                    &self.storage_format,
                )?;
                (index, block_meta, block)
            }
            VirtualColumnRefreshInput::PreDecoded {
                index,
                block_meta,
                block,
            } => (index, block_meta, block),
        };

        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes: block.memory_size(),
        });

        let state = build_virtual_column_state(
            &self.builder_template,
            &self.segment_layouts,
            index.segment_idx,
            &self.write_settings,
            &block_meta.location,
            &self.location_generator,
            self.table_meta_timestamps,
            block,
        )?;
        Ok(vec![DataBlock::empty_with_meta(Box::new(
            BuiltVirtualColumnSidecar {
                index,
                block_meta,
                state,
            },
        ))])
    }
}

/// Stage 3 (Async I/O): uploads `_vb_v2` sidecars and emits `MutationLogs`.
pub struct WriteVirtualColumnTransform {
    operator: Operator,
    processed: Arc<AtomicUsize>,
    total_blocks: usize,
}

impl WriteVirtualColumnTransform {
    pub fn create(operator: Operator, processed: Arc<AtomicUsize>, total_blocks: usize) -> Self {
        Self {
            operator,
            processed,
            total_blocks,
        }
    }
}

#[async_trait::async_trait]
impl AsyncTransform for WriteVirtualColumnTransform {
    const NAME: &'static str = "WriteVirtualColumnTransform";

    async fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        let built = block
            .get_owned_meta()
            .and_then(BuiltVirtualColumnSidecar::downcast_from)
            .ok_or_else(|| ErrorCode::Internal("Missing BuiltVirtualColumnSidecar meta"))?;
        let draft_virtual_block_meta =
            write_virtual_column_sidecar(&self.operator, built.state).await?;

        let done = self.processed.fetch_add(1, Ordering::Relaxed) + 1;
        if done == 1
            || done == self.total_blocks
            || done.is_multiple_of(VIRTUAL_COLUMN_PROGRESS_LOG_STEP)
        {
            info!(
                "Virtual column build progress: {}/{}",
                done, self.total_blocks
            );
        } else {
            debug!(
                "Virtual column build progress: {}/{}",
                done, self.total_blocks
            );
        }

        let mut entries = Vec::new();
        if !(draft_virtual_block_meta.is_authoritative_empty()
            && built.block_meta.has_authoritative_empty_virtual_paths())
        {
            entries.push(MutationLogEntry::ReplacedBlock {
                index: built.index,
                block_meta: Arc::new(ExtendedBlockMeta {
                    block_meta: Arc::unwrap_or_clone(built.block_meta),
                    draft_virtual_block_meta: Some(draft_virtual_block_meta),
                    column_hlls: None,
                    column_top_n: None,
                }),
            });
        }
        Ok(DataBlock::from(MutationLogs {
            entries,
            ..Default::default()
        }))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::VirtualColumnPath;
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::VariantType;
    use opendal::services::Memory;

    use super::*;
    use crate::io::VirtualColumnLayoutPolicy;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_build_and_write_virtual_column_sidecar_non_empty_and_empty() -> Result<()> {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let col_id = schema.fields[0].column_id;
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 8,
        };
        let template = VirtualColumnBuilder::try_create(schema, policy)?;
        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let write_settings = WriteSettings::default();
        let operator = Operator::new(Memory::default())?.finish();

        // 1. Segment adaptive layout forces `cold` (count=1) as direct and `hot` (count=2) into shared map.
        let layouts = HashMap::from([(
            0usize,
            Arc::new(VirtualColumnLayout {
                direct_paths: vec![VirtualColumnPath {
                    source_column_id: col_id,
                    path: "cold".to_string(),
                }],
            }),
        )]);
        let block = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
            jb(r#"{"hot":1,"cold":"x"}"#),
            jb(r#"{"hot":2}"#),
        ])]);
        let clone_location_generator = TableMetaLocationGenerator::new("1/200".to_string());
        let state = build_virtual_column_state(
            &template,
            &layouts,
            0,
            &write_settings,
            &("1/100/_b/b0.parquet".to_string(), 0),
            &clone_location_generator,
            None,
            block,
        )?;
        let draft = write_virtual_column_sidecar(&operator, state).await?;
        let vc = draft.virtual_columns.unwrap();
        assert_eq!(vc.virtual_column_metas.len(), 1);
        assert_eq!(vc.virtual_column_metas[0].name, "cold");
        assert!(
            vc.virtual_location.0.starts_with("1/200/_vb_v2/"),
            "clone refresh must write under clone prefix, got {}",
            vc.virtual_location.0
        );
        let stored = operator.read(&vc.virtual_location.0).await?;
        assert_eq!(stored.len() as u64, vc.virtual_column_size);

        // 2. Empty / scalar-only Variant block writes zero objects to storage.
        let scalar_block =
            DataBlock::new_from_columns(vec![VariantType::from_data(vec![jb("[1,2]")])]);
        let empty_state = build_virtual_column_state(
            &template,
            &layouts,
            99,
            &write_settings,
            &("1/100/_b/b1.parquet".to_string(), 0),
            &clone_location_generator,
            None,
            scalar_block,
        )?;
        assert!(empty_state.data.is_empty());
        let empty_draft = write_virtual_column_sidecar(&operator, empty_state).await?;
        assert!(empty_draft.virtual_columns.is_none());
        assert!(empty_draft.is_authoritative_empty());

        // 3. `WriteVirtualColumnTransform` stamps unsampled `S0` pathless blocks once
        //    and suppresses no-op `ReplacedBlock` mutations on already-`S1` blocks.
        let s0_bm = Arc::new(BlockMeta::new(
            1,
            1,
            1,
            HashMap::new(),
            HashMap::new(),
            None,
            ("1/100/_b/s0.parquet".to_string(), 0),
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
            databend_storages_common_table_meta::meta::Compression::Lz4,
            None,
        ));
        let mut s1_raw = (*s0_bm).clone();
        s1_raw.location = ("1/100/_b/s1.parquet".to_string(), 0);
        s1_raw.virtual_path_statistics = Some(HashMap::new());
        let s1_bm = Arc::new(s1_raw);

        let mk_empty_state = |loc: &Location| {
            build_virtual_column_state(
                &template,
                &layouts,
                99,
                &write_settings,
                loc,
                &clone_location_generator,
                None,
                DataBlock::new_from_columns(vec![VariantType::from_data(vec![jb("[1,2]")])]),
            )
        };
        let mut writer =
            WriteVirtualColumnTransform::create(operator, Arc::new(AtomicUsize::new(0)), 2);

        let s0_out = writer
            .transform(DataBlock::empty_with_meta(Box::new(
                BuiltVirtualColumnSidecar {
                    index: BlockMetaIndex {
                        segment_idx: 0,
                        block_idx: 0,
                    },
                    block_meta: s0_bm.clone(),
                    state: mk_empty_state(&s0_bm.location)?,
                },
            )))
            .await?;
        assert_eq!(MutationLogs::try_from(s0_out)?.entries.len(), 1);

        let s1_out = writer
            .transform(DataBlock::empty_with_meta(Box::new(
                BuiltVirtualColumnSidecar {
                    index: BlockMetaIndex {
                        segment_idx: 0,
                        block_idx: 1,
                    },
                    block_meta: s1_bm.clone(),
                    state: mk_empty_state(&s1_bm.location)?,
                },
            )))
            .await?;
        assert!(MutationLogs::try_from(s1_out)?.entries.is_empty());
        Ok(())
    }
}
