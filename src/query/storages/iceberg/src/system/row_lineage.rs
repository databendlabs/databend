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

//! `iceberg_row_lineage('db', 'table')` inspection table function exposing Iceberg Format Version
//! 3 table `format_version`, `next_row_id`, per-data-file inherited/explicit `first_row_id` and
//! `data_sequence_number`, and active Puffin Deletion Vector metadata (`deletion-vector-v1`).

use std::any::Any;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use chrono::DateTime;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_args::TableArgs;
use databend_common_catalog::table_args::parse_db_tb_args;
use databend_common_catalog::table_context::TableContext;
use databend_common_catalog::table_function::TableFunction;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::utils::FromData;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::AsyncSource;
use databend_common_pipeline::sources::AsyncSourcer;
use databend_common_pipeline::sources::EmptySource;
use iceberg::spec::DataContentType;
use iceberg::spec::ManifestContentType;

use crate::IcebergTable;
use crate::meta::lineage::format_version_number;
use crate::meta::lineage::resolve_manifest_entries_lineage;
use crate::read::delete_index::SnapshotDeleteIndex;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
struct IcebergRowLineagePart {
    catalog: String,
}

#[typetag::serde(name = "iceberg_row_lineage")]
impl PartInfo for IcebergRowLineagePart {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.catalog.hash(&mut s);
        s.finish()
    }
}

pub struct IcebergRowLineageTable {
    table_info: TableInfo,
    database: String,
    table: String,
    table_args: TableArgs,
}

impl IcebergRowLineageTable {
    pub fn schema() -> TableSchemaRef {
        TableSchemaRefExt::create(vec![
            TableField::new(
                "format_version",
                TableDataType::Number(NumberDataType::Int32),
            ),
            TableField::new(
                "table_next_row_id",
                TableDataType::Number(NumberDataType::Int64),
            ),
            TableField::new("file_path", TableDataType::String),
            TableField::new("record_count", TableDataType::Number(NumberDataType::Int64)),
            TableField::new(
                "first_row_id",
                TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
            ),
            TableField::new(
                "data_sequence_number",
                TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
            ),
            TableField::new(
                "deletion_vector_path",
                TableDataType::String.wrap_nullable(),
            ),
            TableField::new(
                "deletion_vector_offset",
                TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
            ),
            TableField::new(
                "deletion_vector_size",
                TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
            ),
            TableField::new("deleted_rows", TableDataType::Number(NumberDataType::Int64)),
        ])
    }

    pub fn create(
        _database_name: &str,
        table_func_name: &str,
        table_id: u64,
        table_args: TableArgs,
    ) -> Result<Arc<dyn TableFunction>> {
        let (database, table) = parse_db_tb_args(&table_args, table_func_name)?;
        let table_info = TableInfo {
            ident: TableIdent::new(table_id, 0),
            desc: format!("'{database}'.'{table}'"),
            name: table_func_name.to_string(),
            meta: TableMeta {
                schema: Self::schema(),
                engine: table_func_name.to_string(),
                created_on: DateTime::from_timestamp(0, 0).unwrap(),
                updated_on: DateTime::from_timestamp(0, 0).unwrap(),
                ..Default::default()
            },
            ..Default::default()
        };
        Ok(Arc::new(Self {
            table_info,
            database,
            table,
            table_args,
        }))
    }
}

#[async_trait::async_trait]
impl Table for IcebergRowLineageTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        _push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        let part: PartInfoPtr = Arc::new(Box::new(IcebergRowLineagePart {
            catalog: ctx.get_current_catalog(),
        }));
        Ok((
            PartStatistics::new_exact(1, 1, 1, 1),
            Partitions::create(PartitionsShuffleKind::Seq, vec![part]),
        ))
    }

    fn table_args(&self) -> Option<TableArgs> {
        Some(self.table_args.clone())
    }

    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        _cache_policy: CachePolicy,
    ) -> Result<()> {
        let Some(first_part) = plan.parts.partitions.first() else {
            pipeline.add_source(EmptySource::create, 1)?;
            return Ok(());
        };
        let catalog = first_part
            .as_any()
            .downcast_ref::<IcebergRowLineagePart>()
            .map(|p| p.catalog.clone())
            .unwrap_or_else(|| ctx.get_current_catalog());
        let database = self.database.clone();
        let table = self.table.clone();
        pipeline.add_source(
            |output| {
                AsyncSourcer::create(ctx.get_scan_progress(), output, IcebergRowLineageSource {
                    is_finished: false,
                    ctx: ctx.clone(),
                    catalog: catalog.clone(),
                    database: database.clone(),
                    table: table.clone(),
                })
            },
            1,
        )?;
        Ok(())
    }
}

impl TableFunction for IcebergRowLineageTable {
    fn function_name(&self) -> &str {
        self.name()
    }

    fn as_table<'a>(self: Arc<Self>) -> Arc<dyn Table + 'a>
    where Self: 'a {
        self
    }
}

struct IcebergRowLineageSource {
    is_finished: bool,
    ctx: Arc<dyn TableContext>,
    catalog: String,
    database: String,
    table: String,
}

struct LineageRow {
    file_path: String,
    record_count: i64,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
    dv_path: Option<String>,
    dv_offset: Option<i64>,
    dv_size: Option<i64>,
    deleted_rows: i64,
}

#[async_trait::async_trait]
impl AsyncSource for IcebergRowLineageSource {
    const NAME: &'static str = "iceberg_row_lineage";

    #[async_backtrace::framed]
    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        if self.is_finished {
            return Ok(None);
        }
        self.is_finished = true;

        let ctx = self.ctx.clone();
        let catalog = self.catalog.clone();
        let database = self.database.clone();
        let table = self.table.clone();

        GlobalQueryRuntime::run("IcebergRowLineageSource::generate", async move {
            let tbl = ctx.get_table(&catalog, &database, &table).await?;
            let ice_tbl = IcebergTable::try_from_table(tbl.as_ref())?;
            let meta = ice_tbl.table.metadata();
            let format_ver = format_version_number(meta.format_version());
            let next_row_id = i64::try_from(meta.next_row_id()).unwrap_or(i64::MAX);

            let Some(snapshot) = meta.current_snapshot() else {
                return Ok(None);
            };
            let manifest_list = snapshot
                .load_manifest_list(ice_tbl.table.file_io(), meta)
                .await
                .map_err(|e| ErrorCode::Internal(format!("Failed to load manifest list: {e:?}")))?;

            let mut delete_index = SnapshotDeleteIndex::default();
            let mut data_entries: Vec<(String, i64, Option<i64>, i64)> = Vec::new();

            for mf in manifest_list.entries() {
                let manifest = mf
                    .load_manifest(ice_tbl.table.file_io())
                    .await
                    .map_err(|e| ErrorCode::Internal(format!("Failed to load manifest: {e:?}")))?;
                let lineage = resolve_manifest_entries_lineage(mf, manifest.entries());
                for (entry, resolved) in manifest.entries().iter().zip(lineage) {
                    let Some((first_row_id, data_seq)) = resolved else {
                        continue;
                    };
                    if mf.content == ManifestContentType::Deletes
                        || entry.content_type() != DataContentType::Data
                    {
                        delete_index.insert_delete_file(
                            meta,
                            mf.partition_spec_id,
                            data_seq,
                            entry.data_file(),
                        )?;
                    } else {
                        data_entries.push((
                            entry.file_path().to_string(),
                            entry.record_count() as i64,
                            first_row_id,
                            data_seq,
                        ));
                    }
                }
            }

            if data_entries.is_empty() {
                return Ok(None);
            }

            let mut rows: Vec<LineageRow> = data_entries
                .into_iter()
                .map(|(file_path, record_count, first_row_id, data_seq)| {
                    let dv = delete_index.active_deletion_vector_for_file(&file_path, data_seq);
                    LineageRow {
                        file_path,
                        record_count,
                        first_row_id,
                        data_sequence_number: Some(data_seq),
                        dv_path: dv.as_ref().map(|d| d.puffin_path.clone()),
                        dv_offset: dv.as_ref().map(|d| d.content_offset as i64),
                        dv_size: dv.as_ref().map(|d| d.content_size_in_bytes as i64),
                        deleted_rows: dv.as_ref().map_or(0, |d| d.deleted_rows as i64),
                    }
                })
                .collect();
            rows.sort_unstable_by(|a, b| a.file_path.cmp(&b.file_path));

            let n = rows.len();
            let block = DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![format_ver; n]),
                Int64Type::from_data(vec![next_row_id; n]),
                StringType::from_data(
                    rows.iter()
                        .map(|r| r.file_path.as_str())
                        .collect::<Vec<_>>(),
                ),
                Int64Type::from_data(rows.iter().map(|r| r.record_count).collect::<Vec<_>>()),
                Int64Type::from_opt_data(rows.iter().map(|r| r.first_row_id)),
                Int64Type::from_opt_data(rows.iter().map(|r| r.data_sequence_number)),
                StringType::from_opt_data(rows.iter().map(|r| r.dv_path.as_deref())),
                Int64Type::from_opt_data(rows.iter().map(|r| r.dv_offset)),
                Int64Type::from_opt_data(rows.iter().map(|r| r.dv_size)),
                Int64Type::from_data(rows.iter().map(|r| r.deleted_rows).collect::<Vec<_>>()),
            ]);
            Ok(Some(block))
        })
        .await
    }
}
