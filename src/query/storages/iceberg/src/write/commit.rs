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

//! Atomic Iceberg snapshot commits for distributed and standalone `INSERT INTO`, `INSERT OVERWRITE`,
//! and `CTAS` via the unified snapshot commit engine (`commit_row_delta` / `commit_replace_all`).

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_common_storage::MutationStatus;
use iceberg::spec::DataFile;
use iceberg::spec::Operation;

use super::rolling_writer::IcebergDataFileMeta;
use super::snapshot_commit::commit_replace_all;
use super::snapshot_commit::commit_row_delta;
use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::catalog::commit_client::IcebergCommitBackend;
use crate::catalog::commit_client::is_retryable_commit_conflict;
use crate::catalog::staged_ctas::IcebergCtasPlan;
use crate::catalog::staged_ctas::commit_staged_ctas;
use crate::catalog::staged_ctas::parse_ctas_plan;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::copy_history::COPY_HISTORY_LOCATION_SUMMARY_KEY;
use crate::meta::copy_history::ensure_no_duplicate_copied_files;
use crate::meta::copy_history::write_copy_history_sidecar;
use crate::meta::manifest_io::normalize_nanos_partition_struct_type;

const MAX_APPEND_COMMIT_ATTEMPTS: usize = 8;
const INITIAL_APPEND_BACKOFF_MS: u64 = 20;
const MAX_APPEND_BACKOFF_MS: u64 = 500;

/// Coordinator commit sink that gathers serialized [`DataFile`] descriptors from all writer
/// lanes/nodes and commits a single atomic `FastAppend` Iceberg snapshot.
pub(crate) struct IcebergCommitSink {
    ctx: Arc<dyn TableContext>,
    catalog_info: Arc<databend_common_meta_app::schema::CatalogInfo>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    overwrite: bool,
    ctas_plan: Option<IcebergCtasPlan>,
    copied_files: Option<UpsertTableCopiedFileReq>,
    data_files_json: Vec<String>,
}

impl IcebergCommitSink {
    pub fn try_create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
        overwrite: bool,
        copied_files: Option<UpsertTableCopiedFileReq>,
    ) -> Result<ProcessorPtr> {
        let ctas_plan = parse_ctas_plan(&table.get_table_info().meta.engine_options)?;
        Ok(ProcessorPtr::create(AsyncSinker::create(input, Self {
            ctx,
            catalog_info: table.get_table_info().catalog_info.clone(),
            iceberg_table: table.iceberg_table().clone(),
            catalog: table.catalog().clone(),
            overwrite,
            ctas_plan,
            copied_files,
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
    let (partition_type, _) =
        normalize_nanos_partition_struct_type(metadata.default_partition_type());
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
    committer: &dyn IcebergCommitBackend,
    data_files: Vec<DataFile>,
    extra_summary_props: HashMap<String, String>,
) -> Result<(u64, iceberg::table::Table)> {
    if data_files.is_empty() && extra_summary_props.is_empty() {
        return Ok((0, table));
    }
    let insert_rows: u64 = data_files.iter().map(DataFile::record_count).sum();
    let expected_snapshot_id = table.metadata().current_snapshot_id();
    let committed = commit_row_delta(
        table,
        committer,
        expected_snapshot_id,
        None,
        data_files,
        Vec::new(),
        HashSet::new(),
        extra_summary_props,
    )
    .await?;
    Ok((insert_rows, committed))
}

async fn retry_append_on_conflict<L, LFut, C, CFut>(
    bound_table: &iceberg::table::Table,
    copied_check: Option<(&UpsertTableCopiedFileReq, u64)>,
    mut reload_latest: L,
    mut try_commit: C,
) -> Result<(u64, iceberg::table::Table)>
where
    L: FnMut() -> LFut,
    LFut: Future<Output = Result<iceberg::table::Table>>,
    C: FnMut(iceberg::table::Table) -> CFut,
    CFut: Future<Output = Result<(u64, iceberg::table::Table)>>,
{
    let mut backoff_ms = INITIAL_APPEND_BACKOFF_MS;
    for attempt in 0..MAX_APPEND_COMMIT_ATTEMPTS {
        let latest_table = reload_latest().await?;
        verify_compatible_write_metadata(bound_table, &latest_table)?;
        if let Some((req, expire_hours)) = copied_check {
            ensure_no_duplicate_copied_files(&latest_table, req, expire_hours).await?;
        }
        match try_commit(latest_table).await {
            Ok(res) => return Ok(res),
            Err(err)
                if attempt + 1 < MAX_APPEND_COMMIT_ATTEMPTS
                    && is_retryable_commit_conflict(&err) =>
            {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms.saturating_mul(2)).min(MAX_APPEND_BACKOFF_MS);
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("bounded loop always returns on final attempt")
}

pub(crate) async fn commit_fast_append_with_retry<L, Fut>(
    bound_table: &iceberg::table::Table,
    committer: &dyn IcebergCommitBackend,
    data_files: Vec<DataFile>,
    copied_check: Option<(&UpsertTableCopiedFileReq, u64)>,
    extra_summary_props: HashMap<String, String>,
    reload_latest: L,
) -> Result<(u64, iceberg::table::Table)>
where
    L: FnMut() -> Fut,
    Fut: Future<Output = Result<iceberg::table::Table>>,
{
    retry_append_on_conflict(bound_table, copied_check, reload_latest, |latest_table| {
        commit_fast_append(
            latest_table,
            committer,
            data_files.clone(),
            extra_summary_props.clone(),
        )
    })
    .await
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
        let has_copied_files = self
            .copied_files
            .as_ref()
            .is_some_and(|r| !r.file_info.is_empty());
        if !self.overwrite
            && self.ctas_plan.is_none()
            && !has_copied_files
            && self.data_files_json.is_empty()
        {
            return Ok(());
        }

        let expire_hours = self
            .ctx
            .get_settings()
            .get_load_file_metadata_expire_hours()?;
        let data_files_json = std::mem::take(&mut self.data_files_json);
        let overwrite = self.overwrite;
        let ctas_plan = self.ctas_plan.take();
        let copied_files = self.copied_files.take();
        let table = self.iceberg_table.clone();
        let catalog = self.catalog.clone();
        let catalog_info = self.catalog_info.clone();
        let db_name = table.identifier().namespace().to_url_string();
        let table_name = table.identifier().name().to_string();

        // `GlobalQueryRuntime::run` aborts the spawned commit task if the awaiting future is
        // dropped (e.g. on query cancellation), preventing detached post-cancel snapshot commits.
        let insert_rows = GlobalQueryRuntime::run("IcebergCommitSink", async move {
            let data_files = deserialize_data_files(&table, &data_files_json)?;
            let mut extra_summary_props = HashMap::new();
            if let Some(req) = &copied_files
                && (!data_files.is_empty() || !req.file_info.is_empty())
                && let Some(sidecar_loc) = write_copy_history_sidecar(&table, req).await?
            {
                extra_summary_props
                    .insert(COPY_HISTORY_LOCATION_SUMMARY_KEY.to_string(), sidecar_loc);
            }
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            let (rows, _) = if let Some(ctas) = ctas_plan {
                commit_staged_ctas(
                    &table,
                    catalog,
                    &catalog_info,
                    ctas,
                    data_files,
                    extra_summary_props,
                )
                .await?
            } else if overwrite {
                let latest_table =
                    IcebergTable::load_iceberg_table(catalog.clone(), &db_name, &table_name)
                        .await?;
                verify_compatible_write_metadata(&table, &latest_table)?;
                commit_replace_all(
                    latest_table,
                    &committer,
                    data_files,
                    Operation::Overwrite,
                    extra_summary_props,
                )
                .await?
            } else {
                // Appends do not depend on the base snapshot as long as schema, default partition
                // spec, and table UUID remain unchanged; reload and retry on CAS conflicts while
                // re-validating `COPY INTO (FORCE = FALSE)` deduplication against each reloaded snapshot.
                let copied_check = copied_files.as_ref().map(|req| (req, expire_hours));
                commit_fast_append_with_retry(
                    &table,
                    &committer,
                    data_files,
                    copied_check,
                    extra_summary_props,
                    || {
                        let ctl = catalog.clone();
                        let db = db_name.clone();
                        let tbl = table_name.clone();
                        async move { IcebergTable::load_iceberg_table(ctl, &db, &tbl).await }
                    },
                )
                .await?
            };
            // Evict the cached table rather than installing `update_table`'s return value directly:
            // `RestCatalog::update_table` builds `FileIO` without `LoadTableResult.config` vended
            // storage credentials, whereas evicting lets the next access reload via `load_table`.
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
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

    struct UnreachableCommitBackend;

    #[async_trait]
    impl IcebergCommitBackend for UnreachableCommitBackend {
        async fn commit_updates(
            &self,
            _table: &iceberg::table::Table,
            _requirements: Vec<TableRequirement>,
            _updates: Vec<TableUpdate>,
        ) -> Result<iceberg::table::Table> {
            unreachable!("catalog commit RPC must not be called on empty append")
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
        let backend = UnreachableCommitBackend;

        assert_eq!(
            commit_fast_append(table.clone(), &backend, Vec::new(), HashMap::new())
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

    #[tokio::test]
    async fn test_retry_append_on_conflict_recovers_and_stops_on_non_retryable_errors() {
        let table = isolated_table();
        let reloads = std::sync::atomic::AtomicUsize::new(0);
        let attempts = std::sync::atomic::AtomicUsize::new(0);

        let (rows, committed) = retry_append_on_conflict(
            &table,
            None,
            || {
                reloads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let t = table.clone();
                async move { Ok(t) }
            },
            |latest| {
                let idx = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    if idx < 2 {
                        Err(ErrorCode::Internal(
                            "Iceberg commit conflict on 'db.t': 409 Conflict".to_string(),
                        ))
                    } else {
                        Ok((7, latest))
                    }
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(rows, 7);
        assert_eq!(reloads.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(committed.metadata().uuid(), table.metadata().uuid());

        // Non-conflict errors must fail closed on the first attempt without retrying.
        let non_retry_attempts = std::sync::atomic::AtomicUsize::new(0);
        let err = retry_append_on_conflict(
            &table,
            None,
            || {
                let t = table.clone();
                async move { Ok(t) }
            },
            |_latest| {
                non_retry_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move { Err(ErrorCode::StorageOther("permanent I/O failure")) }
            },
        )
        .await
        .unwrap_err();
        assert!(err.message().contains("permanent I/O failure"));
        assert_eq!(
            non_retry_attempts.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    #[test]
    fn test_deserialize_data_files_supports_v3_nanosecond_and_uuid_partitions() {
        use iceberg::spec::DataContentType;
        use iceberg::spec::DataFileBuilder;
        use iceberg::spec::DataFileFormat;
        use iceberg::spec::Datum;
        use iceberg::spec::Literal;
        use iceberg::spec::Struct;
        use iceberg::spec::Transform;
        use iceberg::spec::UnboundPartitionSpec;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "ts_ns", Type::Primitive(PrimitiveType::TimestampNs))
                    .into(),
                NestedField::required(2, "u", Type::Primitive(PrimitiveType::Uuid)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .with_spec_id(1)
            .add_partition_field(1, "ts_ns", Transform::Identity)
            .unwrap()
            .add_partition_field(2, "u", Transform::Identity)
            .unwrap()
            .build();
        let metadata = TableMetadataBuilder::new(
            schema,
            spec,
            SortOrder::unsorted_order(),
            "memory:///wh/db/t_v3".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t_v3"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();

        let ns = 1_700_000_000_123_456_789_i64;
        let uuid_val = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
        let df = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://bucket/f0.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([
                Some(Literal::long(ns)),
                Some(Literal::uuid(uuid_val)),
            ]))
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .record_count(1)
            .file_size_in_bytes(256)
            .lower_bounds(HashMap::from([(1, Datum::timestamp_nanos(ns))]))
            .upper_bounds(HashMap::from([(1, Datum::timestamp_nanos(ns))]))
            .build()
            .unwrap();
        let json = iceberg::spec::serialize_data_file_to_json(
            df.clone(),
            table.metadata().default_partition_type(),
            FormatVersion::V3,
        )
        .unwrap();

        let round_tripped = deserialize_data_files(&table, &[json]).unwrap();
        assert_eq!(round_tripped, vec![df]);
    }

    #[tokio::test]
    async fn test_history_only_copy_append_retains_existing_manifests_and_rejects_concurrent_dup() {
        use std::collections::BTreeMap;

        use databend_common_meta_app::schema::TableCopiedFileInfo;
        use iceberg::spec::DataContentType;
        use iceberg::spec::DataFileBuilder;
        use iceberg::spec::DataFileFormat;
        use iceberg::spec::Struct;

        use crate::catalog::commit_client::apply_table_updates;

        struct InMemoryBackend;

        #[async_trait]
        impl IcebergCommitBackend for InMemoryBackend {
            async fn commit_updates(
                &self,
                table: &iceberg::table::Table,
                requirements: Vec<TableRequirement>,
                updates: Vec<TableUpdate>,
            ) -> Result<iceberg::table::Table> {
                apply_table_updates(table, &requirements, updates)
            }
        }

        let base = isolated_table();
        let backend = InMemoryBackend;
        let df = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("memory:///wh/db/t/data/f1.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(42)
            .file_size_in_bytes(512)
            .build()
            .unwrap();
        let (rows1, tbl1) = commit_fast_append(base, &backend, vec![df], HashMap::new())
            .await
            .unwrap();
        assert_eq!(rows1, 42);

        // A 0-row history-only `COPY INTO` commit must carry forward existing manifests and rows.
        let copy_req = UpsertTableCopiedFileReq {
            file_info: BTreeMap::from([("empty_header.csv".to_string(), TableCopiedFileInfo {
                etag: Some("e0".to_string()),
                content_length: 12,
                last_modified: None,
            })]),
            ttl: None,
            insert_if_not_exists: true,
        };
        let sidecar = write_copy_history_sidecar(&tbl1, &copy_req)
            .await
            .unwrap()
            .unwrap();
        let (rows2, tbl2) = commit_fast_append(
            tbl1.clone(),
            &backend,
            Vec::new(),
            HashMap::from([(COPY_HISTORY_LOCATION_SUMMARY_KEY.to_string(), sidecar)]),
        )
        .await
        .unwrap();
        assert_eq!(rows2, 0);
        let snap2 = tbl2.metadata().current_snapshot().unwrap();
        assert_eq!(
            snap2.summary().additional_properties.get("total-records"),
            Some(&"42".to_string())
        );
        let ml = snap2
            .load_manifest_list(tbl2.file_io(), tbl2.metadata())
            .await
            .unwrap();
        assert_eq!(ml.entries().len(), 1);

        // Concurrent `COPY INTO (FORCE = FALSE)` rebasing onto `tbl2` must reject duplicate file.
        let dup_err = retry_append_on_conflict(
            &tbl1,
            Some((&copy_req, 24)),
            || {
                let latest = tbl2.clone();
                async move { Ok(latest) }
            },
            |latest| async move { Ok((0, latest)) },
        )
        .await
        .unwrap_err();
        assert!(dup_err.message().contains("empty_header.csv"));
    }
}
