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

use std::collections::BTreeMap;
use std::collections::HashSet;

use databend_common_ast::ast::CreateOption;
use databend_common_ast::ast::CreateTableIndexStmt;
use databend_common_ast::ast::DropTableIndexStmt;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::RefreshTableIndexStmt;
use databend_common_ast::ast::TableIndexDefinition;
use databend_common_ast::ast::TableIndexType as AstTableIndexType;
use databend_common_catalog::table::Table;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_users::UserApiProvider;
use databend_enterprise_features::materialized_view::get_materialized_view_handler;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_USER_DICTIONARY;
use uuid::Uuid;

use super::index_spec::validate_index_definition;
pub use super::index_spec::validate_table_indexes_by_schema;
use crate::BindContext;
use crate::binder::Binder;
use crate::binder::StagePathAccess;
use crate::binder::StageResolver;
use crate::parse_materialized_view_query;
use crate::planner::semantic::MaterializedViewChecker;
use crate::plans::CreateTableIndexPlan;
use crate::plans::DropTableIndexPlan;
use crate::plans::IndexUserDictionary;
use crate::plans::Plan;
use crate::plans::RefreshTableIndexPlan;

impl Binder {
    fn ensure_table_supports_index_ddl(
        &self,
        table: &dyn Table,
        is_mv: bool,
        action: &str,
    ) -> Result<()> {
        if is_mv {
            self.check_materialized_view_license()?;
        }
        if table.is_read_only() && !is_mv {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "Table {} is read-only, {action} index not allowed",
                table.name()
            )));
        }
        if !table.support_index() {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "Table engine {} does not support create index",
                table.engine()
            )));
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn resolve_validated_index(
        &self,
        table_schema: &TableSchemaRef,
        index_type: AstTableIndexType,
        columns: &[Identifier],
        raw_options: &BTreeMap<String, String>,
    ) -> Result<(
        TableIndexType,
        Vec<ColumnId>,
        BTreeMap<String, String>,
        Option<IndexUserDictionary>,
    )> {
        let (meta_type, column_ids, options) =
            validate_index_definition(table_schema, index_type, columns, raw_options)?;
        let user_dictionary = match options.get(INVERTED_INDEX_OPT_USER_DICTIONARY) {
            Some(location) => {
                let (stage_info, path) = StageResolver::from_table_context(
                    self.ctx.clone(),
                    UserApiProvider::instance(),
                    GlobalConfig::instance().storage.allow_insecure,
                )?
                .resolve_stage_location(location, StagePathAccess::Read)
                .await?;
                Some(IndexUserDictionary {
                    stage_info,
                    path,
                    location: location.clone(),
                })
            }
            None => None,
        };
        Ok((meta_type, column_ids, options, user_dictionary))
    }

    /// Validates inline `CREATE TABLE (... INDEX ...)` definitions and resolves any inverted
    /// `user_dictionary` stage locations.
    #[async_backtrace::framed]
    pub(super) async fn analyze_table_indexes(
        &self,
        table_schema: TableSchemaRef,
        table_index_defs: &[TableIndexDefinition],
    ) -> Result<(
        BTreeMap<String, TableIndex>,
        Option<BTreeMap<String, IndexUserDictionary>>,
    )> {
        let mut table_indexes = BTreeMap::new();
        let mut index_user_dictionaries: Option<BTreeMap<String, IndexUserDictionary>> = None;
        for def in table_index_defs {
            if def.index_type == AstTableIndexType::Secondary {
                return Err(ErrorCode::UnsupportedIndex(
                    "SECONDARY index cannot be defined in CREATE TABLE, use CREATE INDEX",
                ));
            }
            let name = self.normalize_object_identifier(&def.index_name);
            if table_indexes.contains_key(&name) {
                return Err(ErrorCode::BadArguments(format!(
                    "Duplicated index name: {name}"
                )));
            }
            let (index_type, column_ids, options, user_dict) = self
                .resolve_validated_index(
                    &table_schema,
                    def.index_type,
                    &def.columns,
                    &def.index_options,
                )
                .await?;
            if let Some(dict) = user_dict {
                index_user_dictionaries
                    .get_or_insert_default()
                    .insert(name.clone(), dict);
            }
            table_indexes.insert(name.clone(), TableIndex {
                index_type,
                name,
                column_ids,
                sync_creation: def.sync_creation,
                version: Uuid::new_v4().simple().to_string(),
                options,
            });
        }
        Ok((table_indexes, index_user_dictionaries))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_create_table_index(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &CreateTableIndexStmt,
    ) -> Result<Plan> {
        let CreateTableIndexStmt {
            create_option,
            index_name,
            index_type,
            catalog,
            database,
            table,
            columns,
            sync_creation,
            index_options,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);
        let table = self.ctx.get_table(&catalog, &database, &table).await?;
        let is_mv = is_materialized_view_engine(table.engine());
        self.ensure_table_supports_index_ddl(table.as_ref(), is_mv, "creating")?;
        if is_mv && !*sync_creation {
            return Err(ErrorCode::UnsupportedIndex(
                "ASYNC indexes on materialized views are not supported",
            ));
        }
        if table.is_temp() {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "Table {} is temporary table, creating index not allowed",
                table.name()
            )));
        }
        if *index_type == AstTableIndexType::Secondary && table.is_column_oriented() {
            return Err(ErrorCode::UnsupportedIndex(
                "SECONDARY index does not support column-oriented segments",
            ));
        }
        if is_mv {
            let catalog_impl = self.ctx.get_catalog(&catalog).await?;
            let definition = get_materialized_view_handler()
                .get_mv_definition(
                    catalog_impl.as_ref(),
                    &self.ctx.get_tenant(),
                    table.get_id(),
                )
                .await?
                .ok_or_else(|| {
                    ErrorCode::InvalidMaterializedView(format!(
                        "materialized view {} has no definition",
                        table.name()
                    ))
                })?;
            let query = parse_materialized_view_query(
                &definition.data.original_query,
                "invalid materialized view logical query",
            )?;
            if MaterializedViewChecker::check_query(&query).is_aggregating() {
                return Err(ErrorCode::UnsupportedIndex(
                    "Indexes on aggregating materialized views are not supported",
                ));
            }
            if columns.iter().any(|c| {
                c.name
                    .eq_ignore_ascii_case(MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN)
            }) {
                return Err(ErrorCode::UnsupportedIndex(format!(
                    "Materialized view internal column {MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN} cannot be indexed"
                )));
            }
        }

        let table_schema = table.schema();
        let index_name = self.normalize_object_identifier(index_name);
        let normalized_columns;
        let columns = if *index_type == AstTableIndexType::Secondary {
            normalized_columns = columns
                .iter()
                .map(|column| {
                    Identifier::from_name(column.span, self.normalize_object_identifier(column))
                })
                .collect::<Vec<_>>();
            &normalized_columns[..]
        } else {
            columns.as_slice()
        };
        let (meta_index_type, column_ids, index_options, user_dictionary) = self
            .resolve_validated_index(&table_schema, *index_type, columns, index_options)
            .await?;

        let table_info = table.get_table_info();
        let column_ids_set: HashSet<ColumnId> = column_ids.iter().copied().collect();
        // CREATE INDEX IF NOT EXISTS keeps an existing SECONDARY index of that name,
        // so the columns of other indexes do not matter.
        let keeps_existing = meta_index_type == TableIndexType::Secondary
            && matches!(create_option, CreateOption::CreateIfNotExists)
            && table_info.meta.indexes.contains_key(&index_name);
        for table_index in table_info.meta.indexes.values() {
            if index_name == table_index.name {
                if matches!(
                    create_option,
                    CreateOption::CreateIfNotExists | CreateOption::CreateOrReplace
                ) {
                    continue;
                }
                return Err(ErrorCode::UnsupportedIndex(format!(
                    "Index `{index_name}` already exist"
                )));
            }
            if keeps_existing || meta_index_type != table_index.index_type {
                continue;
            }
            let overlap: Vec<String> = table_index
                .column_ids
                .iter()
                .filter(|id| column_ids_set.contains(id))
                .map(|id| table_schema.field_of_column_id(*id).unwrap().name.clone())
                .collect();
            if !overlap.is_empty() {
                return Err(ErrorCode::UnsupportedIndex(format!(
                    "{index_type} index for columns ({}) already exist",
                    overlap.join(", ")
                )));
            }
        }

        Ok(Plan::CreateTableIndex(Box::new(CreateTableIndexPlan {
            index_type: *index_type,
            create_option: create_option.clone().into(),
            catalog,
            database,
            table: table.name().to_string(),
            index_name,
            column_ids,
            table_id: table.get_id(),
            sync_creation: *sync_creation,
            index_options,
            user_dictionary,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_drop_table_index(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &DropTableIndexStmt,
    ) -> Result<Plan> {
        let DropTableIndexStmt {
            if_exists,
            index_name,
            index_type,
            catalog,
            database,
            table,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);
        let table = self.ctx.get_table(&catalog, &database, &table).await?;
        let is_mv = is_materialized_view_engine(table.engine());
        self.ensure_table_supports_index_ddl(table.as_ref(), is_mv, "dropping")?;

        Ok(Plan::DropTableIndex(Box::new(DropTableIndexPlan {
            index_type: *index_type,
            if_exists: *if_exists,
            catalog,
            database,
            table: table.name().to_string(),
            index_name: self.normalize_object_identifier(index_name),
            table_id: table.get_id(),
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_refresh_table_index(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &RefreshTableIndexStmt,
    ) -> Result<Plan> {
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        Ok(Plan::RefreshTableIndex(Box::new(RefreshTableIndexPlan {
            index_type: stmt.index_type,
            catalog,
            database,
            table,
            index_name: self.normalize_object_identifier(&stmt.index_name),
            segment_locs: None,
            limit: stmt.limit,
        })))
    }
}
