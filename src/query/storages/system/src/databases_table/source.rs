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

use std::any::Any;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::database::Database;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_users::BUILTIN_ROLE_ACCOUNT_ADMIN;
use databend_common_users::MGET_OWNERSHIP_BATCH_SIZE;
use databend_common_users::Object;
use databend_common_users::UserApiProvider;
use log::warn;

use super::block_builder::DatabaseRow;
use super::block_builder::build_databases_batch_block;
use super::table::DatabasesTable;

const BATCH_SIZE: usize = 1024;

#[derive(Clone)]
pub(super) struct DatabasesScanPlan {
    pub needed_cols: Vec<bool>,
    pub projection_empty: bool,
    pub get_owner_field: bool,
    pub safe_limit: Option<usize>,
    pub filter_catalog_name: Option<Vec<String>>,
}

enum SourceState {
    FetchAsync,
    BuildSync(Vec<DatabaseRow>),
    PushOutput(DataBlock),
    Finished,
}

pub(super) struct DatabasesTableSource<const WITH_HISTORY: bool> {
    ctx: Arc<dyn TableContext>,
    catalog_name: String,
    schema: TableSchemaRef,
    plan: DatabasesScanPlan,
    output: Arc<OutputPort>,
    scan_progress: Arc<Progress>,
    pending_batches: VecDeque<Vec<DatabaseRow>>,
    state: SourceState,
}

impl<const WITH_HISTORY: bool> DatabasesTableSource<WITH_HISTORY> {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        catalog_name: String,
        schema: TableSchemaRef,
        plan: DatabasesScanPlan,
        output: Arc<OutputPort>,
        scan_progress: Arc<Progress>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            ctx,
            catalog_name,
            schema,
            plan,
            output,
            scan_progress,
            pending_batches: VecDeque::new(),
            state: SourceState::FetchAsync,
        })))
    }

    async fn list_databases(
        catalog: &Arc<dyn Catalog>,
        tenant: &Tenant,
    ) -> Result<Vec<Arc<dyn Database>>> {
        if WITH_HISTORY {
            catalog.list_databases_history(tenant).await
        } else {
            catalog.list_databases(tenant).await
        }
    }

    async fn fetch_visible_databases(&self) -> Result<Vec<DatabaseRow>> {
        if self.plan.safe_limit == Some(0) {
            return Ok(Vec::new());
        }

        let tenant = self.ctx.get_tenant();
        let ctl = self.ctx.get_catalog(&self.catalog_name).await?;
        let is_external = ctl.is_external();
        let visibility_checker = if is_external {
            None
        } else {
            Some(self.ctx.get_visibility_checker(false, Object::All).await?)
        };
        let catalog_dbs = visibility_checker
            .as_ref()
            .and_then(|c| c.get_visibility_database());

        let catalogs = if self
            .plan
            .filter_catalog_name
            .as_ref()
            .is_none_or(|filter_names| {
                filter_names.is_empty()
                    || filter_names.iter().any(|name| name == &self.catalog_name)
            }) {
            vec![(ctl.name(), ctl)]
        } else {
            vec![]
        };

        let mut rows = Vec::new();
        let mut seen_db_ids = HashSet::new();

        if let Some(catalog_dbs) = catalog_dbs {
            if WITH_HISTORY {
                for (ctl_name, dbs) in catalog_dbs {
                    let catalog = self.ctx.get_catalog(ctl_name).await?;
                    let dbs_history = catalog.list_databases_history(&tenant).await?;
                    for db_history in dbs_history {
                        let db_name = db_history
                            .get_db_info()
                            .name_ident
                            .database_name()
                            .to_string();
                        let id = db_history.get_db_info().database_id.db_id;
                        if (dbs.contains(&(None, Some(&id)))
                            || db_name.eq_ignore_ascii_case("information_schema")
                            || db_name.eq_ignore_ascii_case("system"))
                            && seen_db_ids.insert(id)
                        {
                            rows.push(DatabaseRow {
                                catalog_name: ctl_name.to_string(),
                                db_name,
                                db_id: id,
                                owner: None,
                                dropped_on: db_history
                                    .get_db_info()
                                    .meta
                                    .drop_on
                                    .map(|v| v.timestamp_micros()),
                            });
                        }
                    }
                }
            } else {
                for (catalog, dbs) in catalog_dbs {
                    let mut catalog_db_ids = Vec::new();
                    let mut catalog_db_names = Vec::new();
                    let ctl = self.ctx.get_catalog(catalog).await?;
                    catalog_db_names.extend(
                        dbs.iter()
                            .filter_map(|(db_name, _)| *db_name)
                            .map(str::to_string),
                    );
                    catalog_db_ids.extend(dbs.iter().filter_map(|(_, db_id)| *db_id));

                    if !catalog_db_ids.is_empty() {
                        if let Ok(databases) = ctl
                            .mget_database_names_by_ids(&tenant, &catalog_db_ids)
                            .await
                        {
                            catalog_db_names.extend(databases.into_iter().flatten());
                        } else {
                            warn!("Failed to get database name by id: {}", ctl.name());
                        }
                    }
                    let db_idents: Vec<DatabaseNameIdent> = catalog_db_names
                        .iter()
                        .map(|name| DatabaseNameIdent::new(&tenant, name))
                        .collect();
                    let dbs = ctl.mget_databases(&tenant, &db_idents).await?;

                    for db in dbs {
                        let db_id = db.get_db_info().database_id.db_id;
                        if !seen_db_ids.insert(db_id) {
                            continue;
                        }
                        rows.push(DatabaseRow {
                            catalog_name: catalog.to_string(),
                            db_name: db.get_db_info().name_ident.database_name().to_string(),
                            db_id,
                            owner: None,
                            dropped_on: db.get_db_info().meta.drop_on.map(|v| v.timestamp_micros()),
                        });
                    }
                }
            }
        } else {
            for (ctl_name, catalog) in catalogs {
                let databases = Self::list_databases(&catalog, &tenant).await?;
                for db in databases {
                    let db_id = db.get_db_info().database_id.db_id;
                    let visible = visibility_checker
                        .as_ref()
                        .map(|c| c.check_database_visibility(&ctl_name, db.name(), db_id))
                        .unwrap_or(true);
                    if !visible {
                        continue;
                    }
                    rows.push(DatabaseRow {
                        catalog_name: ctl_name.clone(),
                        db_name: db.name().to_string(),
                        db_id,
                        owner: None,
                        dropped_on: db.get_db_info().meta.drop_on.map(|v| v.timestamp_micros()),
                    });
                }
            }
        }

        if let Some(limit) = self.plan.safe_limit {
            rows.truncate(limit);
        }

        if self.plan.get_owner_field && !is_external && !rows.is_empty() {
            Self::populate_owners(&tenant, &mut rows).await;
        }

        Ok(rows)
    }

    /// Resolve database owners in at most 2 Meta RPCs (`get_roles` + `mget_ownerships` /
    /// `list_ownerships`) instead of `2 * N` sequential per-DB RPCs, preserving the exact
    /// dropped-role fallback to `account_admin`.
    async fn populate_owners(tenant: &Tenant, rows: &mut [DatabaseRow]) {
        let user_api = UserApiProvider::instance();
        let existing_roles: Option<HashSet<String>> = user_api
            .get_roles(tenant)
            .await
            .ok()
            .map(|roles| roles.into_iter().map(|r| r.name).collect());

        let normalize_role = |role: String| -> String {
            match &existing_roles {
                Some(valid) if !valid.contains(&role) => BUILTIN_ROLE_ACCOUNT_ADMIN.to_string(),
                _ => role,
            }
        };

        if !WITH_HISTORY && rows.len() <= MGET_OWNERSHIP_BATCH_SIZE {
            let objects: Vec<OwnershipObject> = rows
                .iter()
                .map(|r| OwnershipObject::Database {
                    catalog_name: r.catalog_name.clone(),
                    db_id: r.db_id,
                })
                .collect();
            if let Ok(ownerships) = user_api.mget_ownerships(tenant, &objects).await {
                for (row, ownership) in rows.iter_mut().zip(ownerships) {
                    row.owner = ownership.map(|o| normalize_role(o.role));
                }
            }
        } else if let Ok(all_owners) = user_api.list_ownerships(tenant).await {
            for row in rows.iter_mut() {
                let key = OwnershipObject::Database {
                    catalog_name: row.catalog_name.clone(),
                    db_id: row.db_id,
                };
                row.owner = all_owners.get(&key).cloned().map(normalize_role);
            }
        }
    }
}

#[async_trait::async_trait]
impl<const WITH_HISTORY: bool> Processor for DatabasesTableSource<WITH_HISTORY> {
    fn name(&self) -> String {
        format!("system.{}", DatabasesTable::<WITH_HISTORY>::TABLE_NAME)
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.pending_batches.clear();
            self.state = SourceState::Finished;
            return Ok(Event::Finished);
        }

        match &self.state {
            SourceState::Finished => {
                self.output.finish();
                Ok(Event::Finished)
            }
            SourceState::PushOutput(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let next_state = match self.pending_batches.pop_front() {
                    Some(next_batch) => SourceState::BuildSync(next_batch),
                    None => SourceState::Finished,
                };
                let SourceState::PushOutput(block) = std::mem::replace(&mut self.state, next_state)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(block));
                Ok(Event::NeedConsume)
            }
            SourceState::BuildSync(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                Ok(Event::Sync)
            }
            SourceState::FetchAsync => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                Ok(Event::Async)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        check_interrupt()?;
        let SourceState::BuildSync(batch) =
            std::mem::replace(&mut self.state, SourceState::Finished)
        else {
            return Ok(());
        };

        let block = build_databases_batch_block(
            &self.schema,
            &self.plan.needed_cols,
            self.plan.projection_empty,
            batch,
        )?;

        if block.is_empty() {
            self.state = match self.pending_batches.pop_front() {
                Some(next_batch) => SourceState::BuildSync(next_batch),
                None => SourceState::Finished,
            };
            return Ok(());
        }

        #[cfg(debug_assertions)]
        {
            use databend_common_expression::types::DataType;
            let data_types: Vec<DataType> = block.columns().iter().map(|v| v.data_type()).collect();
            let schema_types: Vec<DataType> = self
                .schema
                .fields()
                .iter()
                .map(|f| f.data_type().into())
                .collect();
            assert_eq!(data_types, schema_types);
        }

        let bytes = block.memory_size();
        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes,
        });
        Profile::record_usize_profile(ProfileStatisticsName::ScanBytes, bytes);

        self.state = SourceState::PushOutput(block);
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        check_interrupt()?;
        if self.output.is_finished() {
            self.state = SourceState::Finished;
            return Ok(());
        }

        let all_rows = self.fetch_visible_databases().await?;
        let mut iter = all_rows.into_iter();
        loop {
            let chunk: Vec<DatabaseRow> = iter.by_ref().take(BATCH_SIZE).collect();
            if chunk.is_empty() {
                break;
            }
            self.pending_batches.push_back(chunk);
        }

        self.state = match self.pending_batches.pop_front() {
            Some(first) => SourceState::BuildSync(first),
            None => SourceState::Finished,
        };
        Ok(())
    }
}
