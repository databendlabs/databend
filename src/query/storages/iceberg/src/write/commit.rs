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

//! Atomic Iceberg snapshot commits for distributed and standalone `INSERT INTO` / `CTAS`
//! via `FastAppendAction` with `check_duplicate = false` (avoiding serial downloads of all
//! historical manifests on every commit since each writer generates fresh UUID v4 file names).

use std::sync::Arc;

use async_trait::async_trait;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_common_storage::MutationStatus;
use iceberg::spec::DataFile;
use iceberg::spec::Operation;
use iceberg::transaction::ApplyTransactionAction;
use iceberg::transaction::Transaction;

use super::rolling_writer::IcebergDataFileMeta;
use super::snapshot_commit::commit_replace_all;
use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::meta::cache::evict_table_cache;
use crate::meta::cache::invalidate_table_statistics;

/// Coordinator commit sink that gathers serialized [`DataFile`] descriptors from all writer
/// lanes/nodes and commits a single atomic `FastAppend` Iceberg snapshot.
pub(crate) struct IcebergCommitSink {
    ctx: Arc<dyn TableContext>,
    catalog_info: Arc<databend_common_meta_app::schema::CatalogInfo>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    overwrite: bool,
    data_files_json: Vec<String>,
}

impl IcebergCommitSink {
    pub fn try_create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
        overwrite: bool,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(AsyncSinker::create(input, Self {
            ctx,
            catalog_info: table.get_table_info().catalog_info.clone(),
            iceberg_table: table.iceberg_table().clone(),
            catalog: table.catalog().clone(),
            overwrite,
            data_files_json: Vec::new(),
        })))
    }
}

pub(crate) fn deserialize_data_files(
    table: &iceberg::table::Table,
    data_files_json: &[String],
) -> Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let spec_id = metadata.default_partition_spec_id();
    let partition_type = metadata.default_partition_type().clone();
    let current_schema = metadata.current_schema().clone();

    let mut data_files = Vec::with_capacity(data_files_json.len());
    for json in data_files_json {
        let file = iceberg::spec::deserialize_data_file_from_json(
            json,
            spec_id,
            &partition_type,
            &current_schema,
        )
        .map_err(|e| ErrorCode::Internal(format!("Failed to deserialize data file: {e:?}")))?;
        data_files.push(file);
    }
    Ok(data_files)
}

pub(crate) fn verify_compatible_write_metadata(
    bound: &iceberg::table::Table,
    latest: &iceberg::table::Table,
) -> Result<()> {
    let bound_meta = bound.metadata();
    let latest_meta = latest.metadata();
    if bound_meta.uuid() != latest_meta.uuid() {
        return Err(ErrorCode::UnknownTable(format!(
            "Iceberg table '{}' was dropped and recreated during insert (expected UUID {}, found {})",
            bound.identifier(),
            bound_meta.uuid(),
            latest_meta.uuid()
        )));
    }
    if bound_meta.current_schema_id() != latest_meta.current_schema_id()
        || bound_meta.current_schema() != latest_meta.current_schema()
    {
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' schema changed concurrently during insert (expected schema id {}, found {})",
            bound.identifier(),
            bound_meta.current_schema_id(),
            latest_meta.current_schema_id()
        )));
    }
    if bound_meta.default_partition_spec_id() != latest_meta.default_partition_spec_id()
        || bound_meta.default_partition_spec() != latest_meta.default_partition_spec()
    {
        return Err(ErrorCode::Internal(format!(
            "Iceberg table '{}' default partition spec changed concurrently during insert (expected spec id {}, found {})",
            bound.identifier(),
            bound_meta.default_partition_spec_id(),
            latest_meta.default_partition_spec_id()
        )));
    }
    Ok(())
}

pub(crate) async fn commit_fast_append(
    table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    data_files: Vec<DataFile>,
) -> Result<(u64, iceberg::table::Table)> {
    if data_files.is_empty() {
        return Ok((0, table));
    }
    let insert_rows: u64 = data_files.iter().map(DataFile::record_count).sum();
    let table_uuid = table.metadata().uuid();

    let tx = Transaction::new(&table);
    let action = tx
        .fast_append()
        .with_check_duplicate(false)
        .add_data_files(data_files);

    let committed = action
        .apply(tx)
        .map_err(|e| ErrorCode::Internal(format!("Failed to apply transaction: {e:?}")))?
        .commit(catalog.as_ref())
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to commit transaction: {e:?}")))?;

    invalidate_table_statistics(table_uuid);
    Ok((insert_rows, committed))
}

#[async_trait]
impl AsyncSink for IcebergCommitSink {
    const NAME: &'static str = "IcebergCommitSink";
    // `AsyncSinker` calls `on_finish` when the pipeline aborts; a failed statement must never
    // publish partial files as a committed snapshot.
    const CALL_ON_FINISH_ON_ERROR: bool = false;

    #[async_backtrace::framed]
    async fn consume(&mut self, data_block: DataBlock) -> Result<bool> {
        if let Some(meta) = data_block.get_meta()
            && let Some(iceberg_meta) = IcebergDataFileMeta::downcast_ref_from(meta)
        {
            self.data_files_json
                .extend(iceberg_meta.data_files_json.iter().cloned());
        }
        Ok(false)
    }

    async fn on_finish(&mut self) -> Result<()> {
        if !self.overwrite && self.data_files_json.is_empty() {
            return Ok(());
        }

        let data_files_json = std::mem::take(&mut self.data_files_json);
        let overwrite = self.overwrite;
        let table = self.iceberg_table.clone();
        let catalog = self.catalog.clone();
        let catalog_info = self.catalog_info.clone();
        let db_name = table.identifier().namespace().to_url_string();
        let table_name = table.identifier().name().to_string();

        // `GlobalQueryRuntime::run` aborts the spawned commit task if the awaiting future is
        // dropped (e.g. on query cancellation), preventing detached post-cancel snapshot commits.
        let insert_rows = GlobalQueryRuntime::run("IcebergCommitSink", async move {
            // Reload the latest authoritative snapshot from the catalog right before building
            // the transaction so sequential or concurrent INSERT statements never commit against
            // a stale bind-time cached snapshot.
            let latest_table =
                IcebergTable::load_iceberg_table(catalog.clone(), &db_name, &table_name).await?;
            verify_compatible_write_metadata(&table, &latest_table)?;
            let data_files = deserialize_data_files(&table, &data_files_json)?;
            let (rows, _) = if overwrite {
                let committer = CatalogInfoCommitBackend(catalog_info.clone());
                commit_replace_all(latest_table, &committer, data_files, Operation::Overwrite)
                    .await?
            } else {
                commit_fast_append(latest_table, catalog.clone(), data_files).await?
            };
            // Evict the cached table rather than installing `update_table`'s return value directly:
            // `RestCatalog::update_table` builds `FileIO` without `LoadTableResult.config` vended
            // storage credentials, whereas evicting lets the next access reload via `load_table`.
            evict_table_cache(&catalog_info, &db_name, &table_name);
            Ok::<u64, ErrorCode>(rows)
        })
        .await?;

        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows,
                update_rows: 0,
                deleted_rows: 0,
            });

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::Catalog;
    use iceberg::Namespace;
    use iceberg::NamespaceIdent;
    use iceberg::TableCreation;
    use iceberg::TableIdent;
    use iceberg::TableRequirement;
    use iceberg::TableUpdate;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    #[derive(Debug)]
    struct UnreachableCatalog;

    #[async_trait]
    impl Catalog for UnreachableCatalog {
        async fn list_namespaces(
            &self,
            _parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            unreachable!("catalog RPC must not be called")
        }

        async fn create_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> iceberg::Result<Namespace> {
            unreachable!("catalog RPC must not be called")
        }

        async fn get_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
            unreachable!("catalog RPC must not be called")
        }

        async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            unreachable!("catalog RPC must not be called")
        }

        async fn update_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            unreachable!("catalog RPC must not be called")
        }

        async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
            unreachable!("catalog RPC must not be called")
        }

        async fn list_tables(
            &self,
            _namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            unreachable!("catalog RPC must not be called")
        }

        async fn create_table(
            &self,
            _namespace: &NamespaceIdent,
            _creation: TableCreation,
        ) -> iceberg::Result<iceberg::table::Table> {
            unreachable!("catalog RPC must not be called")
        }

        async fn load_table(&self, _table: &TableIdent) -> iceberg::Result<iceberg::table::Table> {
            unreachable!("catalog RPC must not be called")
        }

        async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            unreachable!("catalog RPC must not be called")
        }

        async fn table_exists(&self, _table: &TableIdent) -> iceberg::Result<bool> {
            unreachable!("catalog RPC must not be called")
        }

        async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
            unreachable!("catalog RPC must not be called")
        }

        async fn register_table(
            &self,
            _table: &TableIdent,
            _metadata_location: String,
        ) -> iceberg::Result<iceberg::table::Table> {
            unreachable!("catalog RPC must not be called")
        }

        async fn update_table(
            &self,
            _commit: iceberg::TableCommit,
        ) -> iceberg::Result<iceberg::table::Table> {
            let _ = (TableRequirement::NotExist, Vec::<TableUpdate>::new());
            unreachable!("catalog RPC must not be called on empty append")
        }
    }

    fn isolated_table() -> iceberg::table::Table {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_empty_fast_append_skips_catalog_and_corrupted_datafile_json_fails() {
        let table = isolated_table();
        let catalog: Arc<dyn Catalog> = Arc::new(UnreachableCatalog);

        assert_eq!(
            commit_fast_append(table.clone(), catalog, Vec::new())
                .await
                .unwrap()
                .0,
            0
        );

        let err = deserialize_data_files(&table, &["{corrupted-json".to_string()]).unwrap_err();
        assert!(
            err.message().contains("Failed to deserialize data file"),
            "unexpected error: {err}"
        );

        assert!(verify_compatible_write_metadata(&table, &table).is_ok());
        let recreated = isolated_table();
        let uuid_err = verify_compatible_write_metadata(&table, &recreated).unwrap_err();
        assert_eq!(uuid_err.code(), ErrorCode::UNKNOWN_TABLE);

        // Concurrent default partition-spec evolution on the same table UUID must fail closed.
        let evolved_spec = PartitionSpec::builder(table.metadata().current_schema().clone())
            .with_spec_id(1)
            .add_partition_field("id", "id_ident", iceberg::spec::Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let spec_evolved_meta = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_partition_spec(evolved_spec.into())
            .unwrap()
            .set_default_partition_spec(1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let spec_evolved_table = iceberg::table::Table::builder()
            .identifier(table.identifier().clone())
            .metadata(Arc::new(spec_evolved_meta))
            .file_io(table.file_io().clone())
            .build()
            .unwrap();
        let spec_err = verify_compatible_write_metadata(&table, &spec_evolved_table).unwrap_err();
        assert!(
            spec_err
                .message()
                .contains("default partition spec changed concurrently"),
            "unexpected error: {spec_err}"
        );
    }
}
