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

use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use opendal::Operator;

use crate::io::read::load_spatial_index_files;
use crate::io::read::load_spatial_index_meta;

pub struct SpatialIndexReadResult {
    pub columns: Vec<Column>,
    pub column_id_to_index: HashMap<ColumnId, usize>,
}

#[derive(Clone)]
pub struct SpatialIndexReader {
    operator: Operator,
    settings: ReadSettings,
    policy: CachePolicy,
    columns: Vec<(ColumnId, String)>,
}

impl SpatialIndexReader {
    pub fn create(
        operator: Operator,
        settings: ReadSettings,
        policy: CachePolicy,
        column_ids: Vec<ColumnId>,
    ) -> Self {
        let columns = column_ids
            .into_iter()
            .map(|column_id| (column_id, format!("{column_id}")))
            .collect();

        Self {
            operator,
            settings,
            policy,
            columns,
        }
    }

    pub async fn read(&self, location: &str) -> Result<SpatialIndexReadResult> {
        let meta = load_spatial_index_meta(self.operator.clone(), location, self.policy).await?;
        let mut present_names = Vec::with_capacity(self.columns.len());
        let mut column_id_to_index = HashMap::with_capacity(self.columns.len());
        for (column_id, column_name) in &self.columns {
            if meta.columns.iter().any(|(name, _)| name == column_name) {
                column_id_to_index.insert(*column_id, present_names.len());
                present_names.push(column_name.clone());
            }
        }
        if present_names.is_empty() {
            return Ok(SpatialIndexReadResult {
                columns: Vec::new(),
                column_id_to_index,
            });
        }

        let columns = load_spatial_index_files(
            self.operator.clone(),
            &self.settings,
            &present_names,
            location,
            self.policy,
        )
        .await?;

        Ok(SpatialIndexReadResult {
            columns,
            column_id_to_index,
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchemaRefExt;
    use databend_common_expression::types::DataType;
    use databend_storages_common_blocks::blocks_to_parquet;
    use databend_storages_common_table_meta::table::TableCompression;
    use opendal::services::Memory;

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spatial_index_reader_skips_missing_columns() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let operator = Operator::new(Memory::default())?.finish();
        let location = "1/2/_i_s/partial_v4.parquet";

        let index_schema =
            TableSchemaRefExt::create(vec![TableField::new("2", TableDataType::Binary)]);
        let index_block = DataBlock::new(
            vec![BlockEntry::new_const_column(
                DataType::Binary,
                Scalar::Binary(b"rtree-col-2".to_vec()),
                1,
            )],
            1,
        );
        let serialized = blocks_to_parquet(
            index_schema.as_ref(),
            vec![index_block],
            TableCompression::Zstd,
            false,
            None,
        )?;
        operator.write(location, serialized.payload).await?;

        // Requesting only an unrefreshed geometry column returns an empty result instead of
        // failing with an Arrow missing-field error.
        let missing_only = SpatialIndexReader::create(
            operator.clone(),
            ReadSettings::default(),
            CachePolicy::DEFAULT,
            vec![1],
        );
        let res = missing_only.read(location).await?;
        assert!(res.columns.is_empty());
        assert!(res.column_id_to_index.is_empty());

        // Requesting both a missing and a present column loads only the present column.
        let mixed = SpatialIndexReader::create(
            operator,
            ReadSettings::default(),
            CachePolicy::DEFAULT,
            vec![1, 2],
        );
        let res = mixed.read(location).await?;
        assert_eq!(res.columns.len(), 1);
        assert_eq!(res.column_id_to_index.get(&1), None);
        assert_eq!(res.column_id_to_index.get(&2), Some(&0));
        Ok(())
    }
}
