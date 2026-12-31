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

use std::sync::Arc;

use async_trait::async_trait;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_common_storage::MutationStatus;
use iceberg::transaction::ApplyTransactionAction;
use iceberg::transaction::Transaction;

use super::writer::IcebergDataFileMeta;
use crate::IcebergTable;
use crate::cache;

/// Sink that commits iceberg data files via the Transaction API.
pub(crate) struct IcebergCommitSink {
    ctx: Arc<dyn TableContext>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    catalog_info: Arc<CatalogInfo>,
    db_name: String,
    table_name: String,
    data_files_json: Vec<String>,
}

impl IcebergCommitSink {
    pub fn try_create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
    ) -> Result<ProcessorPtr> {
        let catalog = table.catalog().clone();
        let catalog_info = table.get_table_info().catalog_info.clone();
        let ident = table.iceberg_table().identifier();
        let db_name = ident
            .namespace()
            .as_ref()
            .first()
            .cloned()
            .unwrap_or_default();
        let table_name = ident.name().to_string();

        Ok(ProcessorPtr::create(AsyncSinker::create(input, Self {
            ctx,
            iceberg_table: table.iceberg_table().clone(),
            catalog,
            catalog_info,
            db_name,
            table_name,
            data_files_json: Vec::new(),
        })))
    }
}

#[async_trait]
impl AsyncSink for IcebergCommitSink {
    const NAME: &'static str = "IcebergCommitSink";
    // `AsyncSinker` calls `on_finish` when the pipeline aborts, and `on_finish` commits every
    // data file consumed so far. A failed statement must not publish part of its rows.
    const CALL_ON_FINISH_ON_ERROR: bool = false;

    #[async_backtrace::framed]
    async fn consume(&mut self, data_block: DataBlock) -> Result<bool> {
        if let Some(meta) = data_block.get_meta() {
            if let Some(iceberg_meta) = IcebergDataFileMeta::downcast_ref_from(meta) {
                self.data_files_json
                    .extend(iceberg_meta.data_files_json.iter().cloned());
            }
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

            let insert_rows: u64 = data_files.iter().map(|f| f.record_count()).sum();
            let tx = Transaction::new(&table);
            let action = tx.fast_append().add_data_files(data_files);

            action
                .apply(tx)
                .map_err(|e| ErrorCode::Internal(format!("Failed to apply transaction: {e:?}")))?
                .commit(catalog.as_ref())
                .await
                .map_err(|e| ErrorCode::Internal(format!("Failed to commit transaction: {e:?}")))?;

            Ok(insert_rows)
        })
        .await?;

        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows,
                update_rows: 0,
                deleted_rows: 0,
            });

        let cache_key = cache::table_cache_key(
            self.catalog_info.catalog_name(),
            &self.db_name,
            &self.table_name,
        );
        let reader =
            cache::iceberg_table_cache_reader(self.catalog.clone(), self.catalog_info.clone());
        reader.remove(&cache_key);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_commit_sink_does_not_commit_on_abort() {
        const {
            assert!(!IcebergCommitSink::CALL_ON_FINISH_ON_ERROR);
        }
    }
}
