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
use iceberg::transaction::ApplyTransactionAction;
use iceberg::transaction::Transaction;

use super::rolling_writer::IcebergDataFileMeta;
use crate::IcebergTable;
use crate::meta::cache::invalidate_table_statistics;

/// Coordinator commit sink that gathers serialized [`DataFile`] descriptors from all writer
/// lanes/nodes and commits a single atomic `FastAppend` Iceberg snapshot.
pub(crate) struct IcebergCommitSink {
    ctx: Arc<dyn TableContext>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    data_files_json: Vec<String>,
}

impl IcebergCommitSink {
    pub fn try_create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(AsyncSinker::create(input, Self {
            ctx,
            iceberg_table: table.iceberg_table().clone(),
            catalog: table.catalog().clone(),
            data_files_json: Vec::new(),
        })))
    }
}

pub(crate) async fn commit_fast_append(
    table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    data_files: Vec<DataFile>,
) -> Result<u64> {
    if data_files.is_empty() {
        return Ok(0);
    }
    let insert_rows: u64 = data_files.iter().map(DataFile::record_count).sum();
    let table_uuid = table.metadata().uuid();

    let tx = Transaction::new(&table);
    let action = tx
        .fast_append()
        .with_check_duplicate(false)
        .add_data_files(data_files);

    action
        .apply(tx)
        .map_err(|e| ErrorCode::Internal(format!("Failed to apply transaction: {e:?}")))?
        .commit(catalog.as_ref())
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to commit transaction: {e:?}")))?;

    invalidate_table_statistics(table_uuid);
    Ok(insert_rows)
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
        if self.data_files_json.is_empty() {
            return Ok(());
        }

        let data_files_json = std::mem::take(&mut self.data_files_json);
        let table = self.iceberg_table.clone();
        let catalog = self.catalog.clone();

        // `GlobalQueryRuntime::run` aborts the spawned commit task if the awaiting future is
        // dropped (e.g. on query cancellation), preventing detached post-cancel snapshot commits.
        let insert_rows = GlobalQueryRuntime::run("IcebergCommitSink", async move {
            let metadata = table.metadata();
            let spec_id = metadata.default_partition_spec_id();
            let partition_type = metadata.default_partition_type().clone();
            let current_schema = metadata.current_schema().clone();

            let mut data_files = Vec::with_capacity(data_files_json.len());
            for json in &data_files_json {
                let file = iceberg::spec::deserialize_data_file_from_json(
                    json,
                    spec_id,
                    &partition_type,
                    &current_schema,
                )
                .map_err(|e| {
                    ErrorCode::Internal(format!("Failed to deserialize data file: {e:?}"))
                })?;
                data_files.push(file);
            }

            commit_fast_append(table, catalog, data_files).await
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
    use iceberg::CatalogBuilder;
    use iceberg::NamespaceIdent;
    use iceberg::TableCreation;
    use iceberg::memory::MEMORY_CATALOG_WAREHOUSE;
    use iceberg::memory::MemoryCatalogBuilder;
    use iceberg::spec::DataContentType;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::DataFileFormat;
    use iceberg::spec::NestedField;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Struct;
    use iceberg::spec::Type;

    use super::*;

    fn make_file(path: &str, rows: u64, bytes: u64) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("memory:///wh/db/t/data/{path}"))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(bytes)
            .record_count(rows)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_commit_fast_append_skips_empty_and_commits_without_duplicate_scan() {
        let catalog = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "mem",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "memory:///wh".to_string(),
                    )]),
                )
                .await
                .unwrap(),
        ) as Arc<dyn Catalog>;
        let ns = NamespaceIdent::new("db".to_string());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();

        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let table = catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("t".to_string())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();

        assert_eq!(
            commit_fast_append(table.clone(), catalog.clone(), vec![])
                .await
                .unwrap(),
            0
        );
        assert!(
            catalog
                .load_table(table.identifier())
                .await
                .unwrap()
                .metadata()
                .current_snapshot()
                .is_none()
        );

        let rows = commit_fast_append(table.clone(), catalog.clone(), vec![
            make_file("a.parquet", 60, 4096),
            make_file("b.parquet", 40, 2048),
        ])
        .await
        .unwrap();
        assert_eq!(rows, 100);
        let reloaded = catalog.load_table(table.identifier()).await.unwrap();
        let snap = reloaded.metadata().current_snapshot().unwrap();
        assert_eq!(
            snap.summary()
                .additional_properties
                .get("total-records")
                .map(String::as_str),
            Some("100")
        );
    }
}
