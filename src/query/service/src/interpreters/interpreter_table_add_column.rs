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

use chrono::DateTime;
use chrono::Utc;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_license::license::Feature::ComputedColumn;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_meta_app::tenant::Tenant;
use databend_common_sql::DefaultExprBinder;
use databend_common_sql::RewriteItem;
use databend_common_sql::plans::AddColumnOption;
use databend_common_sql::plans::AddTableColumnPlan;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_common_storages_factory::StorageTable;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::statistics::ColumnDefaults;
use databend_common_storages_iceberg::IcebergAddColumnPosition;
use databend_common_storages_iceberg::IcebergTable;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;
use databend_meta_client::types::MatchSeq;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use log::info;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_computed_mask_dependencies;
use crate::interpreters::common::table_maintenance::build_table_rewrite_pipeline;
use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::interpreters::common::table_maintenance::fill_column;
use crate::interpreters::common::table_maintenance::rewrite_failure;
use crate::interpreters::interpreter_table_create::is_valid_column;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

pub struct AddTableColumnInterpreter {
    ctx: Arc<QueryContext>,
    plan: AddTableColumnPlan,
}

impl AddTableColumnInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: AddTableColumnPlan) -> Result<Self> {
        Ok(AddTableColumnInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for AddTableColumnInterpreter {
    fn name(&self) -> &str {
        "AddTableColumnInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let catalog_name = self.plan.catalog.as_str();
            let db_name = self.plan.database.as_str();
            let tbl_name = self.plan.table.as_str();

            let mut binder = DefaultExprBinder::try_new(self.ctx.clone())?;
            let catalog = self.ctx.get_catalog(catalog_name).await?;
            // Column definitions were bound against this query's cached schema: a commit
            // fails if another statement changed the table meanwhile, and is not tried again.
            let tbl = self.ctx.get_table(catalog_name, db_name, tbl_name).await?;
            let existing_rows = self.existing_rows(&mut binder, tbl.as_ref())?;
            // Only writing the existing rows on FUSE needs the table lock: it keeps compactions and
            // other mutations from rewriting the same blocks meanwhile. Iceberg ADD COLUMN (including
            // v3 `initial-default` / `write-default`) commits atomically via catalog metadata without
            // rewriting existing Parquet files.
            let lock = if existing_rows.writes_rows()
                && !matches!(
                    StorageTable::from_table(tbl.as_ref()),
                    StorageTable::Iceberg(_)
                ) {
                self.ctx
                    .clone()
                    .acquire_table_lock(
                        catalog_name,
                        db_name,
                        tbl_name,
                        &LockTableOption::LockWithRetry,
                    )
                    .await?
            } else {
                None
            };
            let mut result = self
                .add_column(catalog, tbl, &mut binder, &existing_rows)
                .await?;
            result.main_pipeline.add_lock_guard(lock);
            Ok(result)
        })
    }
}

/// What the rows that exist when a column is added get for it.
enum ExistingRows {
    /// They read the default of the column, which reads the same in every session.
    ReadDefault,
    /// They read one value of the statement, kept as the initial default of the column.
    InitialDefault(String),
    /// They lack a STORED column, which their blocks compute on read until
    /// `REFRESH STORED COLUMN` writes it, see `FuseTable::computes_stored_on_read`.
    ComputeOnRead,
    /// The table is rewritten: a STORED column is computed, and a value of the statement
    /// without a literal that reads the same in every session is written.
    Rewrite(Option<Scalar>),
    /// Each row gets its own value, by an UPDATE after the column is committed.
    PerRow,
}

impl ExistingRows {
    fn writes_rows(&self) -> bool {
        matches!(self, ExistingRows::Rewrite(_) | ExistingRows::PerRow)
    }
}

impl AddTableColumnInterpreter {
    async fn add_iceberg_column(
        &self,
        iceberg_table: &IcebergTable,
        binder: &mut DefaultExprBinder,
        existing_rows: &ExistingRows,
    ) -> Result<PipelineBuildResult> {
        if self.plan.field.computed_expr().is_some()
            || self.plan.is_autoincrement
            || self.plan.is_nextval
            || matches!(existing_rows, ExistingRows::PerRow)
        {
            return Err(ErrorCode::TableEngineNotSupported(
                "Iceberg ADD COLUMN does not support DEFAULT or computed columns".to_string(),
            ));
        }
        let default_scalar = match &self.plan.bound_default {
            Some(expr) => binder.statement_constant_value(expr, &self.plan.field)?,
            None => None,
        };
        is_valid_column(self.plan.field.name())?;
        let pos = match &self.plan.option {
            AddColumnOption::First => IcebergAddColumnPosition::First,
            AddColumnOption::After(name) => IcebergAddColumnPosition::After(name.clone()),
            AddColumnOption::End => IcebergAddColumnPosition::End,
        };
        iceberg_table
            .add_column(
                &self.plan.field,
                default_scalar.as_ref(),
                pos,
                self.plan.if_not_exists,
            )
            .await?;
        Ok(PipelineBuildResult::create())
    }

    fn existing_rows(
        &self,
        binder: &mut DefaultExprBinder,
        tbl: &dyn Table,
    ) -> Result<ExistingRows> {
        let field = &self.plan.field;
        if matches!(field.computed_expr(), Some(ComputedExpr::Stored(_))) {
            let on_read = matches!(StorageTable::from_table(tbl), StorageTable::Fuse(_))
                && FuseTable::computes_stored_on_read(tbl.get_table_info())?;
            return Ok(match on_read {
                true => ExistingRows::ComputeOnRead,
                false => ExistingRows::Rewrite(None),
            });
        }
        let Some(expr) = &self.plan.bound_default else {
            return Ok(ExistingRows::ReadDefault);
        };
        let Some(value) = binder.statement_constant_value(expr, field)? else {
            return Ok(ExistingRows::PerRow);
        };
        if self
            .ctx
            .get_settings()
            .get_enable_experimental_column_initial_default()?
            && let Some(literal) = binder.initial_default_literal(field, field, &value)
        {
            return Ok(ExistingRows::InitialDefault(literal));
        }
        Ok(ExistingRows::Rewrite(Some(value)))
    }

    async fn add_column(
        &self,
        catalog: Arc<dyn Catalog>,
        tbl: Arc<dyn Table>,
        binder: &mut DefaultExprBinder,
        existing_rows: &ExistingRows,
    ) -> Result<PipelineBuildResult> {
        let db_name = self.plan.database.as_str();
        // check mutability
        tbl.check_mutable()?;

        match StorageTable::from_table(tbl.as_ref()) {
            StorageTable::Iceberg(iceberg_table) => {
                return self
                    .add_iceberg_column(iceberg_table, binder, existing_rows)
                    .await;
            }
            StorageTable::Paimon(_) => {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "{}.{} engine is {} that doesn't support alter",
                    self.plan.database,
                    self.plan.table,
                    tbl.engine()
                )));
            }
            StorageTable::Other(_) if catalog.is_external() => {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "{}.{} engine is {} that doesn't support alter",
                    self.plan.database,
                    self.plan.table,
                    tbl.engine()
                )));
            }
            StorageTable::Fuse(_) | StorageTable::Other(_) => {}
        }

        let mut table_info = tbl.get_table_info().clone();
        let engine = table_info.engine();
        if matches!(engine.to_uppercase().as_str(), VIEW_ENGINE | STREAM_ENGINE) {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "{}.{} engine is {} that doesn't support alter",
                self.plan.database, self.plan.table, engine
            )));
        }
        if table_info.db_type != DatabaseType::NormalDB {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "{}.{} doesn't support alter",
                self.plan.database, self.plan.table
            )));
        }
        let field = self.plan.field.clone();
        let index = match &self.plan.option {
            AddColumnOption::First => 0,
            AddColumnOption::After(name) => table_info.meta.schema.index_of(name)? + 1,
            AddColumnOption::End => table_info.meta.schema.num_fields(),
        };
        if self.plan.if_not_exists {
            if table_info
                .meta
                .schema
                .index_of(self.plan.field.name())
                .is_ok()
            {
                return Ok(PipelineBuildResult::create());
            }
        }
        if field.computed_expr().is_some() {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), ComputedColumn)?;
        }
        // A computed column, STORED or VIRTUAL, cannot read a masked column.
        let masks = &table_info.meta.column_mask_policy_columns_ids;
        if !masks.is_empty() {
            check_computed_mask_dependencies(
                self.ctx.clone(),
                &table_info.meta.schema,
                &field,
                |input| masks.contains_key(&input.column_id),
            )?;
        }

        let fuse = FuseTable::try_from_table(tbl.as_ref()).ok();
        // Only the checks below that depend on the rows read the snapshot. For any other
        // ADD of a Fuse table, `num_rows` stays 0 and is not used.
        let base_snapshot = match fuse {
            Some(t)
                if existing_rows.writes_rows()
                    || self.plan.is_nextval
                    || self.plan.is_autoincrement =>
            {
                t.read_table_snapshot().await?
            }
            _ => None,
        };
        let num_rows = if fuse.is_some() {
            base_snapshot.as_ref().map_or(0, |s| s.summary.row_count)
        } else {
            table_info.meta.statistics.number_of_rows
        };
        if self.plan.is_nextval && num_rows > 0 {
            return Err(ErrorCode::AlterTableError(format!(
                "Cannot add column '{}' with `nextval` as default value to non-empty table '{}'",
                self.plan.field.name, self.plan.table
            )));
        }
        if self.plan.is_autoincrement && num_rows > 0 {
            return Err(ErrorCode::AlterTableError(format!(
                "Cannot add column '{}' with `AUTOINCREMENT` to non-empty table '{}'",
                self.plan.field.name, self.plan.table
            )));
        }
        // Validate the serialized default used by future inserts, even if we already
        // evaluated the bound expression for existing rows.
        if field.default_expr().is_some() {
            binder.get_scalar(&field)?;
        }
        is_valid_column(field.name())?;
        table_info
            .meta
            .add_column(&field, &self.plan.comment, index)?;
        let added = table_info.meta.schema.field(index).clone();
        if let ExistingRows::InitialDefault(literal) = existing_rows {
            Arc::make_mut(&mut table_info.meta.schema)
                .set_initial_default(added.column_id, literal.clone());
        }
        // Writing the rows anew, CHANGES would report each one as deleted and inserted.
        if num_rows > 0 && existing_rows.writes_rows() && tbl.change_tracking_enabled() {
            return Err(ErrorCode::AlterTableError(format!(
                "Cannot add column '{}' to table '{}' with change tracking enabled: the existing rows would have to be rewritten",
                self.plan.field.name, self.plan.table
            )));
        }
        if num_rows > 0
            && let ExistingRows::Rewrite(value) = existing_rows
        {
            let prev = base_snapshot.snapshot_id().map(|(id, _)| id);
            let timestamps = self
                .ctx
                .get_table_meta_timestamps(tbl.as_ref(), base_snapshot)?;
            // The writer fills omitted defaults and recomputes every STORED field.
            let mut insert = tbl.schema().remove_computed_fields();
            let mut items = insert
                .fields()
                .iter()
                .map(|f| RewriteItem::Column(f.column_id))
                .collect::<Vec<_>>();
            if let Some(value) = value {
                items.push(RewriteItem::Constant(
                    value.clone(),
                    DataType::from(added.data_type()),
                ));
                insert.fields.push(added);
            }
            let result = build_table_rewrite_pipeline(
                self.ctx.clone(),
                tbl.clone(),
                db_name,
                items,
                table_info,
                Arc::new(insert),
                prev,
                timestamps,
            )
            .await?;
            return match execute_pipeline(&self.ctx, result).await {
                Ok(()) => Ok(PipelineBuildResult::create()),
                Err(err) => Err(rewrite_failure(&self.ctx, tbl.as_ref(), prev, err).await),
            };
        }

        // The rows of the snapshot do not store the new column and read its initial default,
        // or its default. Only now is that known: a summary without statistics of a column
        // can also come from blocks that store it without them.
        let new_column_defaults =
            ColumnDefaults::of_fields(self.ctx.clone(), &table_info.meta.schema, |f| {
                f.name() == field.name()
            });
        commit_table_meta(
            &self.ctx,
            tbl.as_ref(),
            table_info.meta.clone(),
            catalog,
            |snapshot_opt, _| {
                if let Some(snapshot) = snapshot_opt {
                    snapshot.schema = table_info.meta.schema.as_ref().clone();
                    new_column_defaults.complete_new_columns(&mut snapshot.summary);
                    // Binaries that cannot compute the column on read must not read the
                    // blocks lacking it; the version returns to V4 once none does.
                    if matches!(existing_rows, ExistingRows::ComputeOnRead) {
                        snapshot.format_version = TableSnapshot::UNMATERIALIZED_STORED_VERSION;
                    }
                }
            },
        )
        .await?;
        if num_rows > 0 && matches!(existing_rows, ExistingRows::PerRow) {
            // Until the UPDATE commits, the rows that lack the column read a value of the
            // default per query, and they keep doing so if it fails.
            let (catalog, database, table) = (&self.plan.catalog, db_name, &self.plan.table);
            fill_column(&self.ctx, catalog, database, table, &added)
                .await
                .map_err(|err| {
                    err.add_message_back(format!(
                        ". The column '{}' was added, but its values of the existing rows were not written: an UPDATE of the column can write them",
                        added.name()
                    ))
                })?;
        }
        Ok(PipelineBuildResult::create())
    }
}

pub(crate) async fn commit_table_meta<F>(
    ctx: &QueryContext,
    tbl: &dyn Table,
    mut new_table_meta: TableMeta,
    catalog: Arc<dyn Catalog>,
    f: F,
) -> Result<()>
where
    F: FnOnce(&mut Option<TableSnapshot>, &mut TableMeta),
{
    if let Ok(fuse_tbl) = FuseTable::try_from_table(tbl) {
        let mut new_snapshot = if let Some(prev) = fuse_tbl.read_table_snapshot().await? {
            // Build new snapshot from previous
            Some(TableSnapshot::try_from_previous(
                prev.clone(),
                fuse_tbl.cluster_key_info(),
                Some(fuse_tbl.get_table_info().ident.seq),
                ctx.get_table_meta_timestamps(fuse_tbl, Some(prev))?,
            )?)
        } else {
            info!("Snapshot not found, no need to generate new snapshot");
            None
        };

        f(&mut new_snapshot, &mut new_table_meta);

        let mut new_snapshot_location = None;
        let mut gc_safe_time = None;
        if let Some(new_snapshot) = new_snapshot.map(TableSnapshot::with_resolved_format_version) {
            // Persist the snapshot
            gc_safe_time = new_snapshot.timestamp;
            let new_snapshot_loc = fuse_tbl
                .meta_location_generator()
                .gen_snapshot_location(&new_snapshot.snapshot_id, new_snapshot.format_version)?;

            let data = new_snapshot.to_bytes()?;
            fuse_tbl
                .get_operator_ref()
                .write(&new_snapshot_loc, data)
                .await?;
            new_table_meta.options.insert(
                OPT_KEY_SNAPSHOT_LOCATION.to_owned(),
                new_snapshot_loc.clone(),
            );
            new_snapshot_location = Some(new_snapshot_loc);
        }
        new_table_meta.updated_on = Utc::now();
        update_table_meta(
            fuse_tbl,
            &new_table_meta,
            catalog,
            ctx.get_tenant(),
            gc_safe_time,
        )
        .await?;

        if let Some(new_snapshot_location) = new_snapshot_location {
            FuseTable::write_last_snapshot_hint(
                ctx,
                fuse_tbl.get_operator_ref(),
                fuse_tbl.meta_location_generator(),
                &new_snapshot_location,
                &new_table_meta,
            )
            .await;
        }
    }
    Ok(())
}

pub(crate) async fn update_table_meta(
    fuse_tbl: &FuseTable,
    new_table_meta: &TableMeta,
    catalog: Arc<dyn Catalog>,
    tenant: Tenant,
    gc_safe_time: Option<DateTime<Utc>>,
) -> Result<()> {
    let table_info = fuse_tbl.get_table_info().clone();
    let table_id = table_info.ident.table_id;
    let table_version = table_info.ident.seq;
    let lvt_check = if gc_safe_time.is_some() {
        FuseTable::build_table_lvt_check(&table_info, gc_safe_time)?
    } else {
        None
    };
    let req = UpdateTableMetaReq {
        table_id,
        seq: MatchSeq::Exact(table_version),
        new_table_meta: new_table_meta.clone(),
        base_snapshot_location: fuse_tbl.snapshot_loc(),
        lvt_check,
    };
    catalog
        .update_single_table_meta(&tenant, req, &table_info)
        .await?;
    Ok(())
}
