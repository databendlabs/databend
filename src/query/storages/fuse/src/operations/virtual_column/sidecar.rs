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
use std::time::Instant;

use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_nums;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Operator;

use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnState;
use crate::io::WriteSettings;
use crate::io::write_data;

/// Builds a `_vb_v2` sidecar from a decoded Variant `DataBlock`, dropping the
/// source block before Parquet serialization to keep peak RSS bounded.
pub(crate) fn build_virtual_column_state(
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
pub(crate) async fn write_virtual_column_sidecar(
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
        Ok(())
    }
}
