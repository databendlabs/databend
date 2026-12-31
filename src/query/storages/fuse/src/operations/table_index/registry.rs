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

//! Single secondary-index registration point shared by block writes, compaction/recluster, and
//! single-pass `OPTIMIZE` / `REFRESH`.
//!
//! Adding a new secondary index type (e.g. `Bitmap`) requires:
//! 1. `io/write/bitmap_index_writer.rs`: file format codec + `BlockIndexSpec`.
//! 2. `operations/table_index/bitmap.rs`: `impl RefreshIndexHandler`.
//! 3. `operations/table_index/registry.rs`: register in [`create_block_index_specs`] and
//!    [`create_refresh_handler`].
//! 4. `ee/src/storages/fuse/operations/vacuum_derived_objects.rs`: add a `DerivedSweep` entry.

use std::collections::hash_map::DefaultHasher;
use std::sync::Arc;

use databend_common_ast::ast;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_index::BloomIndex;

use super::handler::ErasedRefreshHandler;
use super::handler::IndexBuildThresholds;
use super::handler::erase_handler;
use super::inverted::InvertedRefreshHandler;
use super::ngram::NgramRefreshHandler;
use super::spatial::SpatialRefreshHandler;
use super::vector::VectorRefreshHandler;
use crate::FuseTable;
use crate::io::BloomIndexWriteSpec;
use crate::io::SpatialIndexBuilder;
use crate::io::VectorIndexBuilder;
use crate::io::block_index::BlockIndexSpec;
use crate::io::create_inverted_index_builders;

/// Instantiates the refresh lifecycle handler for `index`.
pub(super) fn create_refresh_handler(
    table: &FuseTable,
    index: &TableIndex,
    prepare_for_build: bool,
) -> Result<Box<dyn ErasedRefreshHandler>> {
    match index.index_type {
        TableIndexType::Inverted => Ok(erase_handler(InvertedRefreshHandler::try_create(
            table,
            index,
            prepare_for_build,
        )?)),
        TableIndexType::Vector => Ok(erase_handler(VectorRefreshHandler::new(table))),
        TableIndexType::Ngram => Ok(erase_handler(NgramRefreshHandler)),
        TableIndexType::Spatial => Ok(erase_handler(SpatialRefreshHandler)),
        TableIndexType::Bloom => Err(ErrorCode::RefreshIndexError(format!(
            "BLOOM index {} is not supported by this release and cannot be refreshed",
            index.name
        ))),
    }
}

pub(crate) fn is_refreshable_index(index: &TableIndex) -> bool {
    index.index_type != TableIndexType::Bloom
}

pub(crate) fn matches_ast_index_type(index: &TableIndex, expected: ast::TableIndexType) -> bool {
    if !is_refreshable_index(index) {
        return true;
    }
    let expected = match expected {
        ast::TableIndexType::Inverted => TableIndexType::Inverted,
        ast::TableIndexType::Ngram => TableIndexType::Ngram,
        ast::TableIndexType::Vector => TableIndexType::Vector,
        ast::TableIndexType::Spatial => TableIndexType::Spatial,
    };
    index.index_type == expected
}

pub(crate) fn has_size_dependent_index(table: &FuseTable) -> bool {
    table
        .get_table_info()
        .meta
        .indexes
        .values()
        .filter(|index| is_refreshable_index(index))
        .filter_map(|index| create_refresh_handler(table, index, false).ok())
        .any(|handler| handler.size_dependent())
}

pub(crate) fn hash_index_refresh_configs(
    table: &FuseTable,
    build_thresholds: IndexBuildThresholds,
    hasher: &mut DefaultHasher,
) {
    let mut seen_kinds = Vec::new();
    for index in table.get_table_info().meta.indexes.values() {
        if is_refreshable_index(index)
            && let Ok(handler) = create_refresh_handler(table, index, false)
        {
            let kind = handler.kind_id();
            if !seen_kinds.contains(&kind) {
                seen_kinds.push(kind);
                handler.hash_config(table, build_thresholds, hasher);
            }
        }
    }
}

/// Builds the write-time / compaction [`BlockIndexSpec`]s for `table`.
/// `build_thresholds` holds the vector and inverted index build thresholds; `sync_only` skips
/// `ASYNC` secondary indexes.
pub(crate) fn create_block_index_specs(
    table: &FuseTable,
    schema: TableSchemaRef,
    build_thresholds: IndexBuildThresholds,
    sync_only: bool,
) -> Result<Vec<Arc<dyn BlockIndexSpec>>> {
    let columns = table
        .bloom_index_cols
        .bloom_index_fields(schema.clone(), BloomIndex::supported_type)?;
    let indexes = &table.table_info.meta.indexes;
    let ngram_args = FuseTable::create_ngram_index_args(indexes, &table.schema(), sync_only)?;
    let thresholds = table.get_block_thresholds();
    let mut specs: Vec<Arc<dyn BlockIndexSpec>> =
        vec![Arc::new(BloomIndexWriteSpec::new(columns, ngram_args))];
    for builder in create_inverted_index_builders(table, sync_only)? {
        specs.push(Arc::new(
            builder.into_write_spec(thresholds, build_thresholds.inverted),
        ));
    }
    if let Some(builder) = VectorIndexBuilder::try_create(indexes, schema.clone(), sync_only)? {
        specs.push(Arc::new(
            builder.into_write_spec(thresholds, build_thresholds.vector),
        ));
    }
    if let Some(builder) = SpatialIndexBuilder::try_create(indexes, schema, sync_only) {
        specs.push(Arc::new(builder.into_write_spec()));
    }
    Ok(specs)
}

/// The indexes of a column group file written by partial `UPDATE` or `STORED` materialization:
/// ordinary Bloom filters for the columns of `schema`.
pub(crate) fn create_column_group_index_specs(
    table: &FuseTable,
    schema: TableSchemaRef,
) -> Result<Vec<Arc<dyn BlockIndexSpec>>> {
    let columns = table
        .bloom_index_cols
        .bloom_index_fields(schema, BloomIndex::supported_type)?;
    Ok(vec![Arc::new(BloomIndexWriteSpec::new(columns, vec![]))])
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::storage::StorageParams;

    use super::*;

    fn make_index(name: &str, index_type: TableIndexType) -> TableIndex {
        TableIndex {
            name: name.to_string(),
            column_ids: vec![0],
            sync_creation: false,
            options: BTreeMap::new(),
            index_type,
            version: "v1".to_string(),
        }
    }

    #[test]
    fn test_handler_capabilities_distributable_and_size_dependent() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let mut info = TableInfo::default();
        info.meta.storage_params = Some(StorageParams::Memory);
        info.meta.options.insert(
            "storage_prefix".to_string(),
            "test_registry_prefix".to_string(),
        );
        let table = FuseTable::try_create(info, None, true)?;

        let inv =
            create_refresh_handler(&table, &make_index("inv", TableIndexType::Inverted), false)?;
        let vec =
            create_refresh_handler(&table, &make_index("vec", TableIndexType::Vector), false)?;
        let ng = create_refresh_handler(&table, &make_index("ng", TableIndexType::Ngram), false)?;
        let sp = create_refresh_handler(&table, &make_index("sp", TableIndexType::Spatial), false)?;

        assert!(inv.distributable());
        assert!(vec.distributable());
        assert!(!ng.distributable());
        assert!(sp.distributable());

        assert!(inv.size_dependent());
        assert!(vec.size_dependent());
        assert!(!ng.size_dependent());
        assert!(!sp.size_dependent());

        let without_ngram = [&inv, &vec, &sp];
        assert!(without_ngram.iter().all(|h| h.distributable()));
        let with_ngram = [&inv, &ng, &sp];
        assert!(!with_ngram.iter().all(|h| h.distributable()));

        assert!(!is_refreshable_index(&make_index(
            "bl",
            TableIndexType::Bloom
        )));
        assert!(matches_ast_index_type(
            &make_index("inv", TableIndexType::Inverted),
            ast::TableIndexType::Inverted
        ));
        assert!(!matches_ast_index_type(
            &make_index("inv", TableIndexType::Inverted),
            ast::TableIndexType::Vector
        ));
        Ok(())
    }
}
