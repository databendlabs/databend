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
use std::iter;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::AddColumnOption as AstAddColumnOption;
use databend_common_ast::ast::AlterTableAction;
use databend_common_ast::ast::AlterTableStmt;
use databend_common_ast::ast::AnalyzeTableStmt;
use databend_common_ast::ast::AttachTableStmt;
use databend_common_ast::ast::ClusterOption;
use databend_common_ast::ast::ClusterType as AstClusterType;
use databend_common_ast::ast::ColumnDefinition;
use databend_common_ast::ast::ColumnExpr;
use databend_common_ast::ast::CompactTarget;
use databend_common_ast::ast::ConstraintDefinition;
use databend_common_ast::ast::ConstraintType as AstConstraintType;
use databend_common_ast::ast::CreateTableSource;
use databend_common_ast::ast::CreateTableStmt;
use databend_common_ast::ast::DeleteStmt;
use databend_common_ast::ast::DescribeTableStmt;
use databend_common_ast::ast::DropTableStmt;
use databend_common_ast::ast::Engine;
use databend_common_ast::ast::ExistsTableStmt;
use databend_common_ast::ast::Expr as AstExpr;
use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IntervalKind;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::ModifyColumnAction;
use databend_common_ast::ast::OptimizeTableAction as AstOptimizeTableAction;
use databend_common_ast::ast::OptimizeTableStmt;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::RenameTableStmt;
use databend_common_ast::ast::ShowCreateTableStmt;
use databend_common_ast::ast::ShowDropTablesStmt;
use databend_common_ast::ast::ShowLimit;
use databend_common_ast::ast::ShowStatisticsStmt;
use databend_common_ast::ast::ShowStatsTarget;
use databend_common_ast::ast::ShowTablesStatusStmt;
use databend_common_ast::ast::ShowTablesStmt;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableIndexDefinition;
use databend_common_ast::ast::TableIndexType as AstTableIndexType;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::TableType;
use databend_common_ast::ast::TruncateTableStmt;
use databend_common_ast::ast::TypeName;
use databend_common_ast::ast::UndropTableStmt;
use databend_common_ast::ast::UriLocation;
use databend_common_ast::ast::VacuumAllStmt;
use databend_common_ast::ast::VacuumDropTableStmt;
use databend_common_ast::ast::VacuumTableStmt;
use databend_common_ast::ast::VacuumTablesStmt;
use databend_common_ast::ast::VacuumTemporaryFiles;
use databend_common_ast::ast::quote::QuotedIdent;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::tokenize_sql;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::CompactionLimits;
use databend_common_catalog::table::NavigationPoint;
use databend_common_catalog::table_context::TableContext;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AutoIncrementExpr;
use databend_common_expression::ColumnRef;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::Expr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::infer_schema_type;
use databend_common_expression::infer_table_schema;
use databend_common_expression::resolve_type_name;
use databend_common_expression::resolve_type_name_by_str;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::scalars::dt_func::TIMEZONE_ARGUMENT_FUNCTIONS;
use databend_common_meta_api::DatamaskApi;
use databend_common_meta_api::RowAccessPolicyApi;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::Constraint;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::SecurityPolicyColumnMap;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::set_s3_storage_class;
use databend_common_pipeline::core::SharedLockGuard;
use databend_common_storage::EndpointPolicyScope;
use databend_common_storage::check_operator;
use databend_common_storage::init_operator_with_policy_scope;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_common_users::UserApiProvider;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_USER_DICTIONARY;
use databend_storages_common_table_meta::table::OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_storages_common_table_meta::table::OPT_KEY_CLUSTER_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
use databend_storages_common_table_meta::table::OPT_KEY_S3_STORAGE_CLASS;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_PREFIX;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_ATTACHED_DATA_URI;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_COMPRESSION;
use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
use databend_storages_common_table_meta::table::OPT_KEY_WRITE_DISTRIBUTION_MODE;
use databend_storages_common_table_meta::table::TableCompression;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_DISTANCE;
use databend_storages_common_table_meta::table::WriteDistributionMode;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use databend_storages_common_table_meta::table::is_reserved_opt_key;
use derive_visitor::Drive;
use derive_visitor::DriveMut;
use derive_visitor::Visitor;
use derive_visitor::VisitorMut;
use log::debug;
use parking_lot::RwLock;
use uuid::Uuid;

use crate::BindContext;
use crate::DefaultExprBinder;
use crate::Planner;
use crate::SelectBuilder;
use crate::StoredKeyNormalizer;
use crate::bind_selection_to_filters;
use crate::bind_ttl_definition;
use crate::binder::Binder;
use crate::binder::ConstraintExprBinder;
use crate::binder::StagePathAccess;
use crate::binder::StageResolver;
use crate::binder::scalar::ScalarBinder;
use crate::materialize_ttl_predicate;
use crate::optimizer::ir::SExpr;
use crate::parse_computed_expr_to_string;
use crate::planner::binder::ddl::database::DEFAULT_STORAGE_CONNECTION;
use crate::planner::binder::ddl::database::DEFAULT_STORAGE_PATH;
use crate::planner::semantic::AdjacentDayFunction;
use crate::planner::semantic::PersistedTypeCheckAdapter;
use crate::planner::semantic::adjacent_day_function;
use crate::planner::semantic::check_timestamp_ntz_enabled;
use crate::planner::semantic::extract_function;
use crate::planner::semantic::last_day_function;
use crate::planner::semantic::normalize_identifier;
use crate::plans::AddColumnOption;
use crate::plans::AddTableColumnPlan;
use crate::plans::AddTableConstraintPlan;
use crate::plans::AddTableRowAccessPolicyPlan;
use crate::plans::AlterTableClusterKeyPlan;
use crate::plans::AlterTablePartitionByPlan;
use crate::plans::AlterTableTtlPlan;
use crate::plans::AnalyzeTablePlan;
use crate::plans::CLONE_EXPERIMENTAL_DISABLED_MESSAGE;
use crate::plans::CloneTableSource;
use crate::plans::CreateTablePlan;
use crate::plans::CreateTableTagPlan;
use crate::plans::DescribeTablePlan;
use crate::plans::DropAllTableRowAccessPoliciesPlan;
use crate::plans::DropTableClusterKeyPlan;
use crate::plans::DropTableColumnPlan;
use crate::plans::DropTableConstraintPlan;
use crate::plans::DropTablePartitionKeyPlan;
use crate::plans::DropTablePlan;
use crate::plans::DropTableRowAccessPolicyPlan;
use crate::plans::DropTableTagPlan;
use crate::plans::ExistsTablePlan;
use crate::plans::IndexUserDictionary;
use crate::plans::MaintenanceTarget;
use crate::plans::ModifyColumnAction as ModifyColumnActionInPlan;
use crate::plans::ModifyTableColumnPlan;
use crate::plans::ModifyTableCommentPlan;
use crate::plans::ModifyTableConnectionPlan;
use crate::plans::OptimizeCompactBlock;
use crate::plans::OptimizeCompactSegmentPlan;
use crate::plans::Plan;
use crate::plans::ReclusterPlan;
use crate::plans::RefreshTableCachePlan;
use crate::plans::RelOperator;
use crate::plans::RenameTableColumnPlan;
use crate::plans::RenameTablePlan;
use crate::plans::RevertTablePlan;
use crate::plans::RewriteKind;
use crate::plans::ScalarExpr;
use crate::plans::SetOptionsPlan;
use crate::plans::ShowCreateTablePlan;
use crate::plans::SwapTablePlan;
use crate::plans::TruncateTablePlan;
use crate::plans::UndropTablePlan;
use crate::plans::UnsetOptionsPlan;
use crate::plans::VacuumAllPlan;
use crate::plans::VacuumDropTablePlan;
use crate::plans::VacuumTablePlan;
use crate::plans::VacuumTablesPlan;
use crate::plans::VacuumTemporaryFilesPlan;

#[derive(Visitor)]
#[visitor(FunctionCall(enter))]
struct PartitionBucketValidator {
    invalid: bool,
}

impl PartitionBucketValidator {
    fn enter_function_call(&mut self, func: &FunctionCall) {
        if func.name.name.eq_ignore_ascii_case("bucket") {
            self.invalid |= !matches!(
                func.args.as_slice(),
                [
                    AstExpr::Literal {
                        value: Literal::UInt64(buckets),
                        ..
                    },
                    _
                ] if (1..=u32::MAX as u64).contains(buckets)
            );
        }
    }
}

/// Rewrite time functions of a TIMESTAMP that read the session time zone into their
/// overloads with an explicit time zone, such as `to_date(ts)` into
/// `to_date(ts, 'Asia/Shanghai')`, so that a partition key does not depend on the session.
#[derive(VisitorMut)]
#[visitor(AstExpr(exit))]
struct PartitionKeyTimezonePinner<'a> {
    timezone: &'a str,
    data_type: &'a mut dyn FnMut(&AstExpr) -> Option<DataType>,
}

impl PartitionKeyTimezonePinner<'_> {
    fn exit_ast_expr(&mut self, expr: &mut AstExpr) {
        let (span, func_name, arg) = match expr {
            AstExpr::FunctionCall { func, .. }
                if func.args.len() == 1
                    && func.params.is_empty()
                    && !func.distinct
                    && func.window.is_none()
                    && func.lambda.is_none()
                    && has_timezone_overload(&func.name.name) =>
            {
                if self.is_timestamp(&func.args[0]) {
                    func.args.push(self.timezone_literal());
                }
                return;
            }
            // Keep a NOT NULL cast so that a NULL still fails it; pin only its argument.
            AstExpr::Cast {
                span,
                expr: arg,
                target_type: TypeName::NotNull(target_type),
                ..
            } if matches!(**target_type, TypeName::Date) => {
                if self.is_timestamp(arg) {
                    let ts = take_ast_expr(arg);
                    **arg = self.pinned_call(*span, "to_date", ts);
                }
                return;
            }
            // Keep TRY_CAST so that the key keeps its type; pin only its argument.
            AstExpr::TryCast {
                span,
                expr: arg,
                target_type,
            } if is_date_type(target_type) => {
                if self.is_timestamp(arg) {
                    let ts = take_ast_expr(arg);
                    **arg = self.pinned_call(*span, "to_date", ts);
                }
                return;
            }
            AstExpr::Cast {
                span,
                expr: arg,
                target_type,
                ..
            } if is_date_type(target_type) => (*span, "to_date", arg),
            AstExpr::DateTrunc { span, unit, date } => match date_trunc_function(unit) {
                Some(func_name) => (*span, func_name, date),
                None => return,
            },
            // `EXTRACT(EPOCH FROM ts)` lowers to `epoch`, which has no time zone overload
            // and does not read the session, so it is left as is.
            AstExpr::Extract {
                span,
                kind,
                expr: arg,
            }
            | AstExpr::DatePart {
                span,
                kind,
                expr: arg,
            } => match extract_function(kind) {
                Some(func_name) => (*span, func_name, arg),
                None => return,
            },
            AstExpr::LastDay { span, unit, date } => match last_day_function(unit) {
                Some(func_name) => (*span, func_name, date),
                None => return,
            },
            AstExpr::PreviousDay { span, unit, date } => (
                *span,
                adjacent_day_function(unit, AdjacentDayFunction::Previous),
                date,
            ),
            AstExpr::NextDay { span, unit, date } => (
                *span,
                adjacent_day_function(unit, AdjacentDayFunction::Next),
                date,
            ),
            _ => return,
        };
        if !has_timezone_overload(func_name) || !self.is_timestamp(arg) {
            return;
        }
        // `expr` is overwritten right after its argument is moved out.
        let arg = take_ast_expr(arg);
        *expr = self.pinned_call(span, func_name, arg);
    }

    fn pinned_call(&self, span: Span, func_name: &str, arg: AstExpr) -> AstExpr {
        AstExpr::FunctionCall {
            span,
            func: FunctionCall {
                name: Identifier::from_name(span, func_name),
                args: vec![arg, self.timezone_literal()],
                ..Default::default()
            },
        }
    }

    fn is_timestamp(&mut self, expr: &AstExpr) -> bool {
        (self.data_type)(expr)
            .is_some_and(|data_type| data_type.remove_nullable() == DataType::Timestamp)
    }

    fn timezone_literal(&self) -> AstExpr {
        AstExpr::Literal {
            span: None,
            value: Literal::String(self.timezone.to_string()),
        }
    }
}

/// Whether `name` has a `(timestamp, time_zone)` overload.
fn has_timezone_overload(name: &str) -> bool {
    let name = name.to_lowercase();
    let name = BUILTIN_FUNCTIONS.aliases.get(&name).unwrap_or(&name);
    TIMEZONE_ARGUMENT_FUNCTIONS.contains(&name.as_str())
}

/// Move `expr` out, leaving a NULL literal in its place.
fn take_ast_expr(expr: &mut AstExpr) -> AstExpr {
    std::mem::replace(expr, AstExpr::Literal {
        span: None,
        value: Literal::Null,
    })
}

fn is_date_type(type_name: &TypeName) -> bool {
    match type_name {
        TypeName::Date => true,
        TypeName::Nullable(type_name) => matches!(**type_name, TypeName::Date),
        _ => false,
    }
}

/// The rounder with a time zone argument that `date_trunc(unit, ts)` lowers to.
/// A week depends on `week_start`, so it is left to be rejected.
fn date_trunc_function(unit: &IntervalKind) -> Option<&'static str> {
    Some(match unit {
        IntervalKind::Year => "to_start_of_year",
        IntervalKind::ISOYear => "to_start_of_iso_year",
        IntervalKind::Quarter => "to_start_of_quarter",
        IntervalKind::Month => "to_start_of_month",
        IntervalKind::ISOWeek => "to_monday",
        IntervalKind::Day => "to_start_of_day",
        IntervalKind::Hour => "to_start_of_hour",
        IntervalKind::Minute => "to_start_of_minute",
        IntervalKind::Second => "to_start_of_second",
        _ => return None,
    })
}

pub(in crate::planner::binder) struct AnalyzeCreateTableResult {
    pub(in crate::planner::binder) schema: TableSchemaRef,
    pub(in crate::planner::binder) field_comments: Vec<String>,
    pub(in crate::planner::binder) field_stats_truncate_len: Vec<Option<u64>>,
    pub(in crate::planner::binder) table_indexes: Option<BTreeMap<String, TableIndex>>,
    pub(in crate::planner::binder) table_constraints: Option<BTreeMap<String, Constraint>>,
    /// `user_dictionary` options of inline inverted indexes, keyed by index name.
    pub(in crate::planner::binder) index_user_dictionaries:
        Option<BTreeMap<String, IndexUserDictionary>>,
}

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_tables(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowTablesStmt,
    ) -> Result<Plan> {
        let ShowTablesStmt {
            catalog,
            database,
            full,
            limit,
            with_history,
        } = stmt;

        let catalog_name = match catalog {
            None => self.ctx.get_current_catalog(),
            Some(ident) => {
                // check in check_database_exist
                normalize_identifier(ident, &self.name_resolution_ctx).name
            }
        };
        let database = self.check_database_exist(catalog, database).await?;

        let mut select_builder = if stmt.with_history {
            SelectBuilder::from(&format!(
                "{}.system.tables_with_history",
                QuotedIdent(catalog_name.to_lowercase(), '`')
            ))
        } else {
            SelectBuilder::from(&format!(
                "{}.system.tables",
                QuotedIdent(catalog_name.to_lowercase(), '`')
            ))
        };

        if *full {
            select_builder
                .with_column("name AS Tables")
                .with_column("'BASE TABLE' AS Table_type")
                .with_column("database AS Database")
                .with_column("catalog AS Catalog")
                .with_column("owner")
                .with_column("engine")
                .with_column("cluster_by AS Cluster_by")
                .with_column("created_on AS create_time");
            if *with_history {
                select_builder.with_column("dropped_on AS drop_time");
            }

            select_builder
                .with_column("num_rows")
                .with_column("data_size")
                .with_column("data_compressed_size")
                .with_column("index_size");
        } else {
            select_builder.with_column(format!(
                "name AS {}",
                QuotedIdent(format!("Tables_in_{database}"), '`')
            ));
            if *with_history {
                select_builder.with_column("dropped_on AS drop_time");
            };
        }

        select_builder
            .with_order_by("catalog")
            .with_order_by("database")
            .with_order_by("name");

        select_builder.with_filter(format!("database = {}", QuotedString(&database, '\'')));
        select_builder.with_filter("table_type = 'BASE TABLE'".to_string());

        select_builder.with_filter(format!("catalog = {}", QuotedString(&catalog_name, '\'')));
        let query = match limit {
            None => select_builder.build(),
            Some(ShowLimit::Like { pattern }) => {
                select_builder.with_filter(format!("name LIKE {}", QuotedString(pattern, '\'')));
                select_builder.build()
            }
            Some(ShowLimit::Where { selection }) => {
                select_builder.with_filter(format!("({selection})"));
                select_builder.build()
            }
        };
        debug!("show tables rewrite to: {:?}", query);
        self.bind_rewrite_to_query(
            bind_context,
            query.as_str(),
            RewriteKind::ShowTables(catalog_name, database),
        )
        .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_create_table(
        &mut self,
        stmt: &ShowCreateTableStmt,
    ) -> Result<Plan> {
        let ShowCreateTableStmt {
            catalog,
            database,
            table,
            with_quoted_ident,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        let schema = DataSchemaRefExt::create(vec![
            DataField::new("Table", DataType::String),
            DataField::new("Create Table", DataType::String),
        ]);
        Ok(Plan::ShowCreateTable(Box::new(ShowCreateTablePlan {
            catalog,
            database,
            table,
            schema,
            with_quoted_ident: *with_quoted_ident,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_describe_table(
        &mut self,
        stmt: &DescribeTableStmt,
    ) -> Result<Plan> {
        let DescribeTableStmt {
            catalog,
            database,
            table,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("Field", DataType::String),
            DataField::new("Type", DataType::String),
            DataField::new("Null", DataType::String),
            DataField::new("Default", DataType::String),
            DataField::new("Extra", DataType::String),
        ]);

        Ok(Plan::DescribeTable(Box::new(DescribeTablePlan {
            catalog,
            database,
            table,
            schema,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_statistics(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowStatisticsStmt,
    ) -> Result<Plan> {
        let ShowStatisticsStmt {
            catalog,
            database,
            target,
        } = stmt;

        let catalog_name = match catalog {
            None => self.ctx.get_current_catalog(),
            Some(ident) => {
                let catalog = normalize_identifier(ident, &self.name_resolution_ctx).name;
                self.ctx.get_catalog(&catalog).await?;
                catalog
            }
        };
        let catalog = self.ctx.get_catalog(&catalog_name).await?;
        let mut select_builder = SelectBuilder::from(&format!(
            "{}.system.statistics",
            QuotedIdent(&catalog_name, '`')
        ));

        let database = match database {
            None => self.ctx.get_current_database(),
            Some(ident) => {
                let database = normalize_identifier(ident, &self.name_resolution_ctx).name;
                catalog
                    .get_database(&self.ctx.get_tenant(), &database)
                    .await?;
                database
            }
        };
        select_builder.with_filter(format!("database = {}", QuotedString(&database, '\'')));

        if let ShowStatsTarget::Table(table) = target {
            let table_name = normalize_identifier(table, &self.name_resolution_ctx).name;
            catalog
                .get_table(&self.ctx.get_tenant(), database.as_str(), &table_name)
                .await?;
            select_builder.with_filter(format!("table = {}", QuotedString(table_name, '\'')));
        }

        select_builder
            .with_column("database")
            .with_column("table")
            .with_column("column_name")
            .with_column("stats_row_count")
            .with_column("actual_row_count")
            .with_column("distinct_count")
            .with_column("null_count")
            .with_column("min")
            .with_column("max")
            .with_column("avg_size")
            .with_column("histogram");

        select_builder
            .with_order_by("database")
            .with_order_by("table")
            .with_order_by("column_name");

        let query = select_builder.build();

        debug!("show statistics rewrite to: {:?}", query);
        self.bind_rewrite_to_query(bind_context, query.as_str(), RewriteKind::ShowStatistics)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_tables_status(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowTablesStatusStmt,
    ) -> Result<Plan> {
        let ShowTablesStatusStmt { database, limit } = stmt;

        let default_catalog = self.ctx.get_current_catalog();
        let database = self.check_database_exist(&None, database).await?;

        let select_cols = "name AS Name, engine AS Engine, 0 AS Version, \
        NULL AS Row_format, num_rows AS Rows, NULL AS Avg_row_length, data_size AS Data_length, \
        NULL AS Max_data_length, index_size AS Index_length, NULL AS Data_free, NULL AS Auto_increment, \
        created_on AS Create_time, NULL AS Update_time, NULL AS Check_time, NULL AS Collation, \
        NULL AS Checksum, '' AS Comment, cluster_by as Cluster_by"
            .to_string();

        // Use `system.tables` AS the "base" table to construct the result-set of `SHOW TABLE STATUS ..`
        //
        // To constraint the schema of the final result-set,
        //  `(select ${select_cols} from default.system.tables where ..)`
        // is used AS a derived table.
        // (unlike mysql, alias of derived table is not required in databend).
        let query = match limit {
            None => format!(
                "SELECT {} FROM {}.system.tables WHERE database = {} ORDER BY Name",
                select_cols,
                QuotedIdent(&default_catalog, '`'),
                QuotedString(&database, '\'')
            ),
            Some(ShowLimit::Like { pattern }) => format!(
                "SELECT * from (SELECT {} FROM {}.system.tables WHERE database = {}) \
            WHERE Name LIKE {} ORDER BY Name",
                select_cols,
                QuotedIdent(&default_catalog, '`'),
                QuotedString(&database, '\''),
                QuotedString(pattern, '\'')
            ),
            Some(ShowLimit::Where { selection }) => format!(
                "SELECT * from (SELECT {} FROM {}.system.tables WHERE database = {}) \
            WHERE ({}) ORDER BY Name",
                select_cols,
                QuotedIdent(&default_catalog, '`'),
                QuotedString(&database, '\''),
                selection
            ),
        };

        let tokens = tokenize_sql(query.as_str())?;
        let (stmt, _) = parse_sql(&tokens, self.dialect)?;
        self.bind_statement(bind_context, &stmt).await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_drop_tables(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowDropTablesStmt,
    ) -> Result<Plan> {
        let ShowDropTablesStmt { database, limit } = stmt;

        let default_catalog = self.ctx.get_default_catalog()?.name();
        let database = self.check_database_exist(&None, database).await?;

        let mut select_builder = SelectBuilder::from(&format!(
            "{}.system.tables_with_history",
            QuotedIdent(&default_catalog, '`')
        ));

        select_builder
            .with_column("name AS Tables")
            .with_column("'BASE TABLE' AS Table_type")
            .with_column("database AS Database")
            .with_column("catalog AS Catalog")
            .with_column("engine")
            .with_column("created_on AS create_time");
        select_builder.with_column("dropped_on AS drop_time");

        select_builder
            .with_column("num_rows")
            .with_column("data_size")
            .with_column("data_compressed_size")
            .with_column("index_size");

        select_builder
            .with_order_by("catalog")
            .with_order_by("database")
            .with_order_by("name");

        select_builder.with_filter(format!("database = {}", QuotedString(&database, '\'')));
        select_builder.with_filter("dropped_on IS NOT NULL".to_string());

        let query = match limit {
            None => select_builder.build(),
            Some(ShowLimit::Like { pattern }) => {
                select_builder.with_filter(format!("name LIKE {}", QuotedString(pattern, '\'')));
                select_builder.build()
            }
            Some(ShowLimit::Where { selection }) => {
                select_builder.with_filter(format!("({selection})"));
                select_builder.build()
            }
        };

        debug!("show drop tables rewrite to: {:?}", query);
        let catalog = self.ctx.get_current_catalog();
        self.bind_rewrite_to_query(
            bind_context,
            query.as_str(),
            RewriteKind::ShowTables(catalog, database),
        )
        .await
    }

    #[async_backtrace::framed]
    pub async fn check_database_exist(
        &mut self,
        catalog: &Option<Identifier>,
        database: &Option<Identifier>,
    ) -> Result<String> {
        let ctl_name = match catalog {
            Some(ctl) => ctl.to_string(),
            None => self.ctx.get_current_catalog(),
        };
        match database {
            None => Ok(self.ctx.get_current_database()),
            Some(ident) => {
                let database = normalize_identifier(ident, &self.name_resolution_ctx).name;
                self.ctx
                    .get_catalog(&ctl_name)
                    .await?
                    .get_database(&self.ctx.get_tenant(), &database)
                    .await?;
                Ok(database)
            }
        }
    }

    pub(in crate::planner::binder) async fn as_query_plan(
        &mut self,
        query: &Query,
    ) -> Result<Plan> {
        let stmt = Statement::Query(Box::new(query.clone()));
        let mut bind_context = BindContext::new();
        self.bind_statement(&mut bind_context, &stmt).await
    }

    /// Bind `CREATE TABLE ... CLONE`. The clone is an independent table whose metadata is built by
    /// the interpreter from the captured source `TableInfo`; the binder only validates the source
    /// and the target location.
    #[async_backtrace::framed]
    async fn bind_create_table_clone(
        &mut self,
        stmt: &CreateTableStmt,
        catalog: Arc<dyn Catalog>,
        database: String,
        table: String,
    ) -> Result<Plan> {
        let CreateTableStmt {
            create_option,
            source,
            table_options,
            cluster_by,
            as_query,
            table_type,
            engine,
            uri_location,
            partition_by,
            table_properties,
            ttl,
            ..
        } = stmt;
        let Some(CreateTableSource::Clone {
            catalog: source_catalog,
            database: source_database,
            table: source_table,
            travel_point,
        }) = source
        else {
            return Err(ErrorCode::Internal(
                "CREATE TABLE CLONE plan requires a CLONE source",
            ));
        };
        if !self
            .ctx
            .get_settings()
            .get_enable_experimental_clone_table()?
        {
            return Err(ErrorCode::Unimplemented(
                CLONE_EXPERIMENTAL_DISABLED_MESSAGE,
            ));
        }
        if engine.is_some()
            || uri_location.is_some()
            || cluster_by.is_some()
            || !table_options.is_empty()
            || partition_by.is_some()
            || table_properties.is_some()
            || as_query.is_some()
            || ttl.is_some()
            || !matches!(table_type, TableType::Normal)
        {
            return Err(ErrorCode::BadArguments(
                "CREATE TABLE CLONE cannot be combined with table definitions, ENGINE, LOCATION, PARTITION BY, CLUSTER BY, options, PROPERTIES, TTL, AS SELECT, TRANSIENT, or TEMPORARY",
            ));
        }

        let (source_catalog_name, source_database, source_table) =
            self.normalize_object_identifier_triple(source_catalog, source_database, source_table);
        if source_catalog_name != catalog.name() {
            return Err(ErrorCode::BadArguments(
                "CREATE TABLE CLONE requires source and target in the same catalog",
            ));
        }
        if catalog.is_external() {
            return Err(ErrorCode::TableEngineNotSupported(
                "CREATE TABLE CLONE supports only managed FUSE tables in the default catalog",
            ));
        }
        let source = self
            .ctx
            .get_table(&source_catalog_name, &source_database, &source_table)
            .await?;
        let source_info = source.get_table_info().clone();
        let source_database_id = catalog
            .get_database(&self.ctx.get_tenant(), &source_database)
            .await?
            .get_db_info()
            .database_id
            .db_id;
        if source.engine() != "FUSE"
            || source.is_read_only()
            || source_info.meta.storage_params.is_some()
            || source_info
                .meta
                .options
                .contains_key(OPT_KEY_STORAGE_PREFIX)
            || source_info.meta.options.contains_key(OPT_KEY_TEMP_PREFIX)
        {
            return Err(ErrorCode::TableEngineNotSupported(
                "CREATE TABLE CLONE supports only managed FUSE tables",
            ));
        }

        let navigation = travel_point
            .as_ref()
            .map(|point| {
                let mut bind_context = BindContext::new();
                self.resolve_data_travel_point(&mut bind_context, point)
            })
            .transpose()?;
        if matches!(navigation, Some(NavigationPoint::StreamInfo(_))) {
            return Err(ErrorCode::BadArguments(
                "CREATE TABLE CLONE does not support AT (STREAM => ...); use SNAPSHOT, TIMESTAMP, OFFSET, or TAG",
            ));
        }

        let db = catalog
            .get_database(&self.ctx.get_tenant(), &database)
            .await?;
        let options = [(
            OPT_KEY_DATABASE_ID.to_owned(),
            db.get_db_info().database_id.db_id.to_string(),
        )]
        .into();

        return Ok(Plan::CreateTable(Box::new(CreateTablePlan {
            create_option: create_option.clone().into(),
            tenant: self.ctx.get_tenant(),
            catalog: catalog.name(),
            database,
            table,
            // CLONE metadata is built from CloneTableSource::table_info. These fields only satisfy
            // the common CreateTablePlan shape and must not become a second metadata source.
            schema: source_info.meta.schema.clone(),
            engine: Engine::Fuse,
            engine_options: Default::default(),
            // A clone stays on the source's managed storage, ignoring target database defaults.
            // New objects use the target's own prefix in that storage.
            storage_params: None,
            options,
            table_properties: None,
            table_partition: None,
            field_comments: vec![],
            field_stats_truncate_len: vec![],
            cluster_key: None,
            as_select: None,
            table_indexes: None,
            table_constraints: None,
            ttl: None,
            clone: Some(CloneTableSource {
                table_info: source_info,
                source_database,
                source_database_id,
                navigation,
            }),
            attached_columns: None,
            index_user_dictionaries: None,
        })));
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_create_table(
        &mut self,
        stmt: &CreateTableStmt,
    ) -> Result<Plan> {
        let CreateTableStmt {
            create_option,
            catalog,
            database,
            table,
            source,
            table_options,
            cluster_by,
            ttl,
            as_query,
            table_type,
            engine,
            uri_location,
            partition_by,
            table_properties,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        let catalog = self.ctx.get_catalog(&catalog).await?;

        if matches!(source, Some(CreateTableSource::Clone { .. })) {
            return self
                .bind_create_table_clone(stmt, catalog, database, table)
                .await;
        }

        if catalog.info().meta.catalog_option.catalog_type() == CatalogType::Paimon {
            return Err(ErrorCode::StorageUnsupported(
                "Paimon catalog is read-only, CREATE TABLE is not supported".to_string(),
            ));
        }

        let mut options: BTreeMap<String, String> = BTreeMap::new();

        // FUSE tables can inherit database connection defaults for external storage
        let engine = engine.unwrap_or(catalog.default_table_engine());
        // CREATE TABLE ... ENGINE = MATERIALIZED_VIEW is still parseable via Engine::MaterializedView,
        // but it would bypass CREATE MATERIALIZED VIEW (definition, source binding, generation).
        // Reject here so MV can only be published through bind_create_materialized_view.
        if matches!(engine, Engine::MaterializedView | Engine::DynamicTable) {
            return Err(ErrorCode::TableEngineNotSupported(
                "MATERIALIZED_VIEW and DYNAMIC_TABLE engines can only be created with their dedicated CREATE statements",
            ));
        }
        let stage_resolver = StageResolver::from_table_context(
            self.ctx.clone(),
            UserApiProvider::instance(),
            GlobalConfig::instance().storage.allow_insecure,
        )?;

        let fuse_database = if engine == Engine::Fuse {
            Some(
                catalog
                    .get_database(&self.ctx.get_tenant(), &database)
                    .await?,
            )
        } else {
            None
        };

        // Construct a UriLocation from database defaults if table doesn't have explicit location
        let uri_location_to_use: Option<UriLocation> =
            if uri_location.is_none() && matches!(engine, Engine::Fuse) {
                match fuse_database.as_ref() {
                    Some(database_info) => {
                        Self::database_default_storage_location(
                            &stage_resolver,
                            database_info.options(),
                        )
                        .await?
                    }
                    None => None,
                }
            } else {
                // Use the provided uri_location by cloning it
                uri_location.clone()
            };

        if catalog.support_partition() != (engine == Engine::Iceberg) {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Catalog '{}' engine type is {:?} but table {} engine type is {}",
                catalog.name(),
                catalog.info().catalog_type(),
                table,
                engine
            )));
        }

        let engine_options: BTreeMap<String, String> = BTreeMap::new();
        // Table-specific options override database defaults
        for table_option in table_options.iter() {
            self.insert_table_option_with_validation(
                &mut options,
                table_option.0.to_lowercase(),
                table_option.1.to_string(),
            )?;
        }

        let table_properties = match &table_properties {
            Some(props) => {
                let mut iceberg_table_options = BTreeMap::new();
                props.iter().try_for_each(|(k, v)| {
                    self.insert_table_option_with_validation(
                        &mut iceberg_table_options,
                        k.to_lowercase(),
                        v.to_string(),
                    )
                })?;
                Some(iceberg_table_options)
            }
            None => None,
        };

        if partition_by.is_some() && !matches!(engine, Engine::Fuse | Engine::Iceberg) {
            return Err(ErrorCode::UnsupportedEngineParams(format!(
                "PARTITION BY is not supported for engine {engine}"
            )));
        }

        // Iceberg currently supports identity partition columns. Fuse partition expressions
        // are normalized after the table schema has been bound below.
        let table_partition = if matches!(engine, Engine::Iceberg) {
            partition_by
                .as_ref()
                .map(|partitions| {
                    partitions
                        .iter()
                        .map(|partition| match partition {
                            AstExpr::ColumnRef { column, .. }
                                if column.database.is_none() && column.table.is_none() =>
                            {
                                Ok(column.column.to_string())
                            }
                            _ => Err(ErrorCode::BadArguments(format!(
                                "Iceberg PARTITION BY only supports column identifiers, got `{partition:#}`"
                            ))),
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
        } else {
            None
        };

        let is_temporary = matches!(table_type, TableType::Temporary);
        if is_temporary && options.contains_key(OPT_KEY_S3_STORAGE_CLASS) {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{OPT_KEY_S3_STORAGE_CLASS} is not supported for temporary tables"
            )));
        }
        if uri_location_to_use.is_some()
            && !is_temporary
            && let Some(db) = fuse_database.as_ref()
        {
            // Resolve the final table override before any permission probe, not after it.
            Self::inherit_database_storage_class(&mut options, db.options());
        }

        let storage_params = match (uri_location_to_use.as_ref(), engine) {
            (Some(uri), Engine::Fuse) => Some(
                self.resolve_external_storage_params(&stage_resolver, uri, &options, is_temporary)
                    .await?,
            ),
            (Some(uri), _) => Err(ErrorCode::BadArguments(format!(
                "Incorrect CREATE query: CREATE TABLE with external location is only supported for FUSE engine, but got {:?} for {:?}",
                engine, uri
            )))?,
            _ => None,
        };

        match table_type {
            TableType::Normal => {}
            TableType::Transient => {
                let _ = options.insert("TRANSIENT".to_owned(), "T".to_owned());
            }
            TableType::Temporary => {
                if engine != Engine::Fuse && engine != Engine::Memory {
                    return Err(ErrorCode::BadArguments(
                        "Temporary table is only supported for FUSE and MEMORY engine",
                    ));
                }
                let _ = options.insert(
                    OPT_KEY_TEMP_PREFIX.to_string(),
                    self.ctx.get_temp_table_prefix()?,
                );
            }
        };

        // Build table schema
        let (
            AnalyzeCreateTableResult {
                schema,
                field_comments,
                field_stats_truncate_len,
                table_indexes,
                table_constraints,
                index_user_dictionaries,
            },
            as_query_plan,
        ) = match (&source, &as_query) {
            (Some(source), None) => {
                // `CREATE TABLE` without `AS SELECT ...`
                let result = self.analyze_create_table_schema(&table, source).await?;
                (result, None)
            }
            (None, Some(query)) => {
                // `CREATE TABLE AS SELECT ...` without column definitions
                let as_query_plan = self.as_query_plan(query).await?;
                let bind_context = as_query_plan.bind_context().unwrap();
                let mut schema = bind_context.output_table_schema(self.metadata.clone())?;
                let mut fields = schema.fields().clone();
                for field in fields.iter_mut() {
                    if field.data_type == TableDataType::Null {
                        field.data_type = TableDataType::String.wrap_nullable();
                    } else if !field.data_type().is_nullable_or_null() && !self.is_column_not_null()
                    {
                        field.data_type = field.data_type().clone().wrap_nullable();
                    }
                }
                schema = TableSchemaRefExt::create(fields);

                Self::validate_create_table_schema(&schema)?;
                (
                    AnalyzeCreateTableResult {
                        schema,
                        field_comments: vec![],
                        field_stats_truncate_len: vec![],
                        table_indexes: None,
                        table_constraints: None,
                        index_user_dictionaries: None,
                    },
                    Some(Box::new(as_query_plan)),
                )
            }
            (Some(source), Some(query)) => {
                // e.g. `CREATE TABLE t (i INT) AS SELECT * from old_t` with columns specified
                let result = self.analyze_create_table_schema(&table, source).await?;
                let as_query_plan = self.as_query_plan(query).await?;
                let bind_context = as_query_plan.bind_context().unwrap();
                let query_fields: Vec<TableField> = bind_context
                    .columns
                    .iter()
                    .map(|column_binding| {
                        Ok(TableField::new(
                            &column_binding.column_name,
                            infer_schema_type(&column_binding.data_type)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                if result.schema.fields().len() != query_fields.len() {
                    return Err(ErrorCode::BadArguments("Number of columns does not match"));
                }
                Self::validate_create_table_schema(&result.schema)?;
                (result, Some(Box::new(as_query_plan)))
            }
            (None, None) => match engine {
                Engine::Iceberg => {
                    return Err(ErrorCode::StorageUnsupported(
                        "CREATE TABLE with ICEBERG engine is not supported".to_string(),
                    ));
                }
                Engine::Paimon => {
                    return Err(ErrorCode::StorageUnsupported(
                        "CREATE TABLE with PAIMON engine is not supported".to_string(),
                    ));
                }
                _ => {
                    return Err(ErrorCode::BadArguments(
                        "Incorrect CREATE query: required list of column descriptions or AS section or SELECT",
                    ));
                }
            },
        };

        if matches!(table_type, TableType::Temporary)
            && index_user_dictionaries
                .as_ref()
                .is_some_and(|dictionaries| !dictionaries.is_empty())
        {
            return Err(ErrorCode::StorageUnsupported(
                "Inverted indexes with user_dictionary are not supported on temporary tables",
            ));
        }

        if engine == Engine::Memory {
            let db = catalog
                .get_database(&self.ctx.get_tenant(), &database)
                .await?;
            let db_id = db.get_db_info().database_id.db_id;
            options.insert(OPT_KEY_DATABASE_ID.to_owned(), db_id.to_string());
        }

        if let Some(db) = fuse_database.as_ref() {
            // Currently, [Table] can not accesses its database id yet, thus
            // here we keep the db id AS an entry of `table_meta.options`.
            //
            // To make the unit/stateless test cases (`show create ..`) easier,
            // here we care about the FUSE engine only.
            //
            // Later, when database id is kept, let say in `TableInfo`, we can
            // safely eliminate this "FUSE" constant and the table meta option entry.
            let db_id = db.get_db_info().database_id.db_id;
            options.insert(OPT_KEY_DATABASE_ID.to_owned(), db_id.to_string());

            let config = GlobalConfig::instance();
            let is_blocking_fs = matches!(
                storage_params.as_ref().unwrap_or(&config.storage.params),
                StorageParams::Fs(_)
            );

            // we should persist the storage format and compression type instead of using the default value in fuse table
            if !options.contains_key(OPT_KEY_STORAGE_FORMAT) {
                let default_storage_format =
                    match config.query.common.default_storage_format.as_str() {
                        "" | "auto" | "native" => "parquet",
                        _ => config.query.common.default_storage_format.as_str(),
                    };
                options.insert(
                    OPT_KEY_STORAGE_FORMAT.to_owned(),
                    default_storage_format.to_owned(),
                );
            }

            if !options.contains_key(OPT_KEY_TABLE_COMPRESSION) {
                let default_compression = match config.query.common.default_compression.as_str() {
                    "" | "auto" => {
                        if is_blocking_fs {
                            "lz4"
                        } else {
                            "zstd"
                        }
                    }
                    _ => config.query.common.default_compression.as_str(),
                };
                options.insert(
                    OPT_KEY_TABLE_COMPRESSION.to_owned(),
                    default_compression.to_owned(),
                );
            } else {
                // validate the compression type
                let _: TableCompression = options
                    .get(OPT_KEY_TABLE_COMPRESSION)
                    .ok_or_else(|| {
                        ErrorCode::BadArguments("Table compression type is not specified")
                    })?
                    .as_str()
                    .try_into()?;
            }
        } else if table_indexes.is_some() {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "Table engine {} does not support create index",
                engine
            )));
        } else if table_constraints.is_some() {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "Table engine {} does not support create constraints",
                engine
            )));
        }

        if matches!(engine, Engine::Fuse) {
            if let Some(mode) = options.get(OPT_KEY_WRITE_DISTRIBUTION_MODE) {
                let mode = mode.parse::<WriteDistributionMode>()?;
                if mode == WriteDistributionMode::Hash && partition_by.is_none() {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "{OPT_KEY_WRITE_DISTRIBUTION_MODE}='hash' requires PARTITION BY"
                    )));
                }
            }
        }

        if matches!(engine, Engine::Fuse)
            && let Some(partition_exprs) = partition_by
        {
            let keys = self
                .analyze_partition_keys(partition_exprs, schema.clone())
                .await?;
            options.insert(
                OPT_KEY_PARTITION_BY.to_owned(),
                format!("({})", keys.join(", ")),
            );
        }

        let mut cluster_key = None;
        if let Some(cluster_opt) = cluster_by {
            let keys = self
                .analyze_cluster_keys(
                    cluster_opt,
                    schema.clone(),
                    table_indexes.as_ref(),
                    partition_by.is_none(),
                )
                .await?;
            if !keys.is_empty() {
                options.insert(
                    OPT_KEY_CLUSTER_TYPE.to_owned(),
                    cluster_opt.cluster_type.to_string().to_lowercase(),
                );
                options
                    .entry(OPT_KEY_AGGRESSIVE_RECLUSTER.to_owned())
                    .or_insert_with(|| "1".to_owned());
                cluster_key = Some(format!("({})", keys.join(", ")));
            }
        }

        let ttl = match ttl {
            Some(ttl_expr) => Some(self.analyze_ttl_expr(ttl_expr, schema.clone()).await?),
            None => None,
        };

        let plan = CreateTablePlan {
            create_option: create_option.clone().into(),
            tenant: self.ctx.get_tenant(),
            catalog: catalog.name(),
            database: database.clone(),
            table,
            schema: schema.clone(),
            engine,
            engine_options,
            storage_params,
            options,
            table_properties,
            table_partition,
            field_comments,
            field_stats_truncate_len,
            cluster_key,
            ttl,
            as_select: as_query_plan,
            table_indexes,
            table_constraints,
            clone: None,
            attached_columns: None,
            index_user_dictionaries,
        };
        Ok(Plan::CreateTable(Box::new(plan)))
    }

    /// The external location a FUSE-backed table inherits from its database, if the
    /// database has both a default storage connection and a default storage path.
    pub(in crate::planner::binder) async fn database_default_storage_location(
        stage_resolver: &StageResolver<Arc<dyn TableContext>>,
        database_options: &BTreeMap<String, String>,
    ) -> Result<Option<UriLocation>> {
        let (Some(connection_name), Some(path)) = (
            database_options.get(DEFAULT_STORAGE_CONNECTION),
            database_options.get(DEFAULT_STORAGE_PATH),
        ) else {
            return Ok(None);
        };
        let connection = stage_resolver
            .resolve_connection(connection_name)
            .await
            .map_err(|e| {
                ErrorCode::BadArguments(format!(
                    "Database default connection '{}' does not exist: {}",
                    connection_name, e
                ))
            })?;
        let uri = UriLocation::from_uri(path.clone(), connection.storage_params).map_err(|e| {
            ErrorCode::BadArguments(format!(
                "Failed to parse database default storage path '{}': {}",
                path, e
            ))
        })?;
        Ok(Some(uri))
    }

    /// Resolve an external FUSE-backed table location and verify access with the
    /// storage class the table will write with. `options` must already contain any
    /// class inherited from the database.
    pub(in crate::planner::binder) async fn resolve_external_storage_params(
        &self,
        stage_resolver: &StageResolver<Arc<dyn TableContext>>,
        uri: &UriLocation,
        options: &BTreeMap<String, String>,
        is_temporary: bool,
    ) -> Result<StorageParams> {
        let mut uri = UriLocation {
            protocol: uri.protocol.clone(),
            name: uri.name.clone(),
            path: uri.path.clone(),
            connection: uri.connection.clone(),
        };
        let sp = stage_resolver
            .resolve_storage_params_from_uri(&mut uri, "when create TABLE with external location")
            .await?;

        // create a temporary op to check if params is correct
        let op = init_operator_with_policy_scope(&sp, EndpointPolicyScope::External)?;
        check_operator(&op, &sp).await?;

        // Verify essential privileges.
        // The permission check might fail for reasons other than the permissions themselves,
        // such as network communication issues.
        let storage_class = if is_temporary {
            S3StorageClass::Standard
        } else if let Some(value) = options.get(OPT_KEY_S3_STORAGE_CLASS) {
            value
                .parse::<S3StorageClass>()
                .map_err(ErrorCode::TableOptionInvalid)?
        } else {
            self.ctx.get_settings().get_s3_storage_class()?
        };
        verify_external_location_privileges(&sp, storage_class).await?;
        Ok(sp)
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_attach_table(
        &mut self,
        stmt: &AttachTableStmt,
    ) -> Result<Plan> {
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);

        let mut path = stmt.uri_location.path.clone();
        // First, to make it easy for users to use, path = "/testbucket/data/1/2" and path = "/testbucket/data/1/2/" are both legal
        // So we need to remove the last "/"
        if path.ends_with('/') {
            path.pop();
        }
        // Then, split the path into two parts, the first part is the root, and the second part is the storage_prefix
        // For example, path = "/testbucket/data/1/2", then root = "/testbucket/data/", storage_prefix = "1/2"
        // root is used by OpenDAL operator, storage_prefix is used to specify the storage location of the table
        // Note that the root must end with "/", and the storage_prefix must not start or end with "/"
        let mut parts = path.split('/').collect::<Vec<_>>();
        if parts.len() < 2 {
            return Err(ErrorCode::BadArguments(format!(
                "Invalid path: {}",
                stmt.uri_location
            )));
        }
        let storage_prefix = parts.split_off(parts.len() - 2).join("/");
        let root = format!("{}/", parts.join("/"));
        let mut options = BTreeMap::new();
        options.insert(OPT_KEY_STORAGE_PREFIX.to_string(), storage_prefix);

        // keep a copy of table data uri_location, will be used in "show create table"
        options.insert(
            OPT_KEY_TABLE_ATTACHED_DATA_URI.to_string(),
            format!("{}", stmt.uri_location.mask()),
        );

        let mut uri = stmt.uri_location.clone();
        uri.path = root;
        let sp = StageResolver::from_table_context(
            self.ctx.clone(),
            UserApiProvider::instance(),
            GlobalConfig::instance().storage.allow_insecure,
        )?
        .resolve_storage_params_from_uri(&mut uri, "when ATTACH TABLE")
        .await?;

        // create a temporary op to check if params is correct
        let op = init_operator_with_policy_scope(&sp, EndpointPolicyScope::External)?;
        check_operator(&op, &sp).await?;

        Ok(Plan::CreateTable(Box::new(CreateTablePlan {
            create_option: CreateOption::Create,
            tenant: self.ctx.get_tenant(),
            catalog,
            database,
            table,
            schema: Arc::new(TableSchema::default()),
            engine: Engine::Fuse,
            engine_options: BTreeMap::new(),
            storage_params: Some(sp),
            options,
            table_properties: None,
            table_partition: None,
            field_comments: vec![],
            field_stats_truncate_len: vec![],
            cluster_key: None,
            ttl: None,
            as_select: None,
            table_indexes: None,
            table_constraints: None,
            clone: None,
            attached_columns: stmt.columns_opt.clone(),
            index_user_dictionaries: None,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_drop_table(
        &mut self,
        stmt: &DropTableStmt,
    ) -> Result<Plan> {
        let DropTableStmt {
            if_exists,
            catalog,
            database,
            table,
            all,
        } = stmt;

        let tenant = self.ctx.get_tenant();
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        Ok(Plan::DropTable(Box::new(DropTablePlan {
            if_exists: *if_exists,
            tenant,
            catalog,
            database,
            table,
            all: *all,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_undrop_table(
        &mut self,
        stmt: &UndropTableStmt,
    ) -> Result<Plan> {
        let UndropTableStmt {
            catalog,
            database,
            table,
        } = stmt;

        let tenant = self.ctx.get_tenant();
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        Ok(Plan::UndropTable(Box::new(UndropTablePlan {
            tenant,
            catalog,
            database,
            table,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_alter_table(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &AlterTableStmt,
    ) -> Result<Plan> {
        let AlterTableStmt {
            if_exists,
            table_reference,
            action,
        } = stmt;

        let tenant = self.ctx.get_tenant();

        let (catalog, database, table) = if let TableReference::Table { table, .. } =
            table_reference
        {
            self.normalize_object_identifier_triple(&table.catalog, &table.database, &table.table)
        } else {
            return Err(ErrorCode::Internal(
                "should not happen, parser should have report error already",
            ));
        };

        match action {
            AlterTableAction::RenameTable { new_table } => {
                Ok(Plan::RenameTable(Box::new(RenameTablePlan {
                    tenant,
                    if_exists: *if_exists,
                    new_database: database.clone(),
                    new_table: normalize_identifier(new_table, &self.name_resolution_ctx).name,
                    catalog,
                    database,
                    table,
                })))
            }
            AlterTableAction::SwapWith { target_table } => {
                Ok(Plan::SwapTable(Box::new(SwapTablePlan {
                    tenant,
                    if_exists: *if_exists,
                    catalog: catalog.clone(),
                    database: database.clone(),
                    table: table.clone(),
                    target_table: normalize_identifier(target_table, &self.name_resolution_ctx)
                        .name,
                })))
            }
            AlterTableAction::ModifyTableComment { new_comment } => {
                Ok(Plan::ModifyTableComment(Box::new(ModifyTableCommentPlan {
                    if_exists: *if_exists,
                    new_comment: new_comment.to_string(),
                    catalog,
                    database,
                    table,
                    target: MaintenanceTarget::Table,
                })))
            }
            AlterTableAction::ModifyConnection { new_connection } => Ok(
                Plan::ModifyTableConnection(Box::new(ModifyTableConnectionPlan {
                    new_connection: new_connection.clone(),
                    catalog,
                    database,
                    table,
                })),
            ),
            AlterTableAction::RenameColumn {
                old_column,
                new_column,
            } => {
                let schema = self
                    .ctx
                    .get_table(&catalog, &database, &table)
                    .await?
                    .schema();
                let (new_schema, old_column, new_column) = self
                    .analyze_rename_column(old_column, new_column, schema)
                    .await?;
                Ok(Plan::RenameTableColumn(Box::new(RenameTableColumnPlan {
                    tenant: self.ctx.get_tenant(),
                    catalog,
                    database,
                    table,
                    schema: new_schema,
                    old_column,
                    new_column,
                })))
            }
            AlterTableAction::AddColumn {
                if_not_exists,
                column,
                option: ast_option,
            } => {
                let schema = self
                    .ctx
                    .get_table(&catalog, &database, &table)
                    .await?
                    .schema();
                let (field, comment, bound_default, is_nextval, is_autoincrement) =
                    self.analyze_add_column(column, schema.clone()).await?;
                let option = match ast_option {
                    AstAddColumnOption::First => AddColumnOption::First,
                    AstAddColumnOption::After(ident) => AddColumnOption::After(
                        normalize_identifier(ident, &self.name_resolution_ctx).name,
                    ),
                    AstAddColumnOption::End => AddColumnOption::End,
                };
                Ok(Plan::AddTableColumn(Box::new(AddTableColumnPlan {
                    tenant: self.ctx.get_tenant(),
                    catalog,
                    database,
                    table,
                    if_not_exists: *if_not_exists,
                    field,
                    comment,
                    option,
                    bound_default,
                    is_nextval,
                    is_autoincrement,
                })))
            }
            AlterTableAction::AddConstraint { constraint } => {
                let schema = self
                    .ctx
                    .get_table(&catalog, &database, &table)
                    .await?
                    .schema();
                let (constraint_name, constraint) = self
                    .analyze_constraints(&table, schema, iter::once(constraint))
                    .await?
                    .pop_first()
                    .unwrap();

                Ok(Plan::AddTableConstraint(Box::new(AddTableConstraintPlan {
                    tenant,
                    catalog,
                    database,
                    table,
                    constraint_name,
                    constraint,
                })))
            }
            AlterTableAction::DropConstraint { constraint_name } => {
                let constraint_name = self.normalize_object_identifier(constraint_name);

                Ok(Plan::DropTableConstraint(Box::new(
                    DropTableConstraintPlan {
                        tenant,
                        catalog,
                        database,
                        table,
                        constraint_name,
                    },
                )))
            }
            AlterTableAction::ModifyColumn { action } => {
                let mut lock_guard = None;
                let action_in_plan = match action {
                    ModifyColumnAction::SetMaskingPolicy(
                        column,
                        name,
                        using_columns,
                        where_use_unmasked_value,
                    ) => {
                        let column = self.normalize_object_identifier(column);
                        if let Some(columns) = using_columns {
                            if columns.len() < 2 {
                                return Err(ErrorCode::InvalidArgument(format!(
                                    "Invalid number of arguments for attaching policy '{}' to '{}': \
                                     expected at least 2 arguments (masked column + condition columns), \
                                     got {} argument(s)",
                                    name,
                                    table,
                                    columns.len()
                                )));
                            }

                            let first_column = self.normalize_object_identifier(&columns[0]);
                            if first_column != column {
                                return Err(ErrorCode::InvalidArgument(format!(
                                    "First column argument to masking policy does not match the masked column '{}'. \
                                     The first column in USING clause must be the column being masked.",
                                    column
                                )));
                            }

                            let cols = columns
                                .iter()
                                .map(|col| self.normalize_object_identifier(col))
                                .collect();
                            ModifyColumnActionInPlan::SetMaskingPolicy(
                                name.to_string(),
                                cols,
                                where_use_unmasked_value.unwrap_or(false),
                            )
                        } else {
                            ModifyColumnActionInPlan::SetMaskingPolicy(
                                name.to_string(),
                                vec![column],
                                where_use_unmasked_value.unwrap_or(false),
                            )
                        }
                    }
                    ModifyColumnAction::UnsetMaskingPolicy(column) => {
                        let column = self.normalize_object_identifier(column);
                        ModifyColumnActionInPlan::UnsetMaskingPolicy(column)
                    }
                    ModifyColumnAction::ConvertStoredComputedColumn(column) => {
                        let column = self.normalize_object_identifier(column);
                        ModifyColumnActionInPlan::ConvertStoredComputedColumn(column)
                    }
                    ModifyColumnAction::SetDataType(column_def_vec) => {
                        let mut field_and_comment = Vec::with_capacity(column_def_vec.len());
                        // try add lock table.
                        lock_guard = self
                            .ctx
                            .clone()
                            .acquire_table_lock(
                                &catalog,
                                &database,
                                &table,
                                &LockTableOption::LockWithRetry,
                            )
                            .await?
                            .map(SharedLockGuard::new);
                        let schema = self
                            .ctx
                            .get_table(&catalog, &database, &table)
                            .await?
                            .schema();
                        for column in column_def_vec {
                            let (field, comment, _, _, _) =
                                self.analyze_add_column(column, schema.clone()).await?;
                            field_and_comment.push((field, comment));
                        }
                        ModifyColumnActionInPlan::SetDataType(field_and_comment)
                    }
                    ModifyColumnAction::Comment(column_comments) => {
                        let mut field_and_comment = Vec::with_capacity(column_comments.len());
                        let schema = self
                            .ctx
                            .get_table(&catalog, &database, &table)
                            .await?
                            .schema();

                        for column_comment in column_comments {
                            let column = self.normalize_object_identifier(&column_comment.name);
                            let field = schema.field_with_name(&column)?.clone();
                            let comment = column_comment.comment.to_string();
                            field_and_comment.push((field, comment));
                        }
                        ModifyColumnActionInPlan::Comment(field_and_comment)
                    }
                };
                Ok(Plan::ModifyTableColumn(Box::new(ModifyTableColumnPlan {
                    catalog,
                    database,
                    table,
                    action: action_in_plan,
                    lock_guard,
                })))
            }
            AlterTableAction::DropColumn { column } => {
                let column = self.normalize_object_identifier(column);
                Ok(Plan::DropTableColumn(Box::new(DropTableColumnPlan {
                    catalog,
                    database,
                    table,
                    column,
                })))
            }
            AlterTableAction::AlterTableClusterKey { cluster_by } => {
                let tbl = self.ctx.get_table(&catalog, &database, &table).await?;
                let cluster_keys = self
                    .analyze_cluster_keys(
                        cluster_by,
                        tbl.schema(),
                        Some(&tbl.get_table_info().meta.indexes),
                        !tbl.get_table_info()
                            .meta
                            .options
                            .contains_key(OPT_KEY_PARTITION_BY),
                    )
                    .await?;

                Ok(Plan::AlterTableClusterKey(Box::new(
                    AlterTableClusterKeyPlan {
                        tenant,
                        catalog,
                        database,
                        table,
                        target: MaintenanceTarget::Table,
                        cluster_keys,
                        cluster_type: cluster_by.cluster_type.to_string().parse()?,
                    },
                )))
            }
            AlterTableAction::AlterTablePartitionBy { partition_by } => {
                let tbl = match self.ctx.get_table(&catalog, &database, &table).await {
                    Ok(tbl) => tbl,
                    Err(e)
                        if *if_exists
                            && matches!(
                                e.code(),
                                ErrorCode::UNKNOWN_CATALOG
                                    | ErrorCode::UNKNOWN_DATABASE
                                    | ErrorCode::UNKNOWN_TABLE
                            ) =>
                    {
                        return Ok(Plan::AlterTablePartitionBy(Box::new(
                            AlterTablePartitionByPlan {
                                if_exists: true,
                                catalog,
                                database,
                                table,
                                table_id: None,
                                partition_keys: vec![],
                            },
                        )));
                    }
                    Err(e) => return Err(e),
                };

                let engine = Engine::from(tbl.engine());
                if !matches!(engine, Engine::Fuse) {
                    return Err(ErrorCode::UnsupportedEngineParams(format!(
                        "ALTER TABLE PARTITION BY is not supported for engine {engine}"
                    )));
                }

                if let Some(cluster_keys) = tbl.resolve_cluster_keys() {
                    self.analyze_table_keys(
                        &cluster_keys,
                        tbl.schema(),
                        Some(&tbl.get_table_info().meta.indexes),
                        "CLUSTER BY with PARTITION BY",
                        false,
                        false,
                    )
                    .await?;
                }

                let partition_keys = self
                    .analyze_partition_keys(partition_by, tbl.schema())
                    .await?;

                Ok(Plan::AlterTablePartitionBy(Box::new(
                    AlterTablePartitionByPlan {
                        if_exists: *if_exists,
                        catalog,
                        database,
                        table,
                        table_id: Some(tbl.get_id()),
                        partition_keys,
                    },
                )))
            }
            AlterTableAction::DropTablePartitionKey => {
                let tbl = match self.ctx.get_table(&catalog, &database, &table).await {
                    Ok(tbl) => Some(tbl),
                    Err(e)
                        if *if_exists
                            && matches!(
                                e.code(),
                                ErrorCode::UNKNOWN_CATALOG
                                    | ErrorCode::UNKNOWN_DATABASE
                                    | ErrorCode::UNKNOWN_TABLE
                            ) =>
                    {
                        None
                    }
                    Err(e) => return Err(e),
                };
                if let Some(tbl) = &tbl {
                    let engine = Engine::from(tbl.engine());
                    if !matches!(engine, Engine::Fuse) {
                        return Err(ErrorCode::UnsupportedEngineParams(format!(
                            "ALTER TABLE DROP PARTITION KEY is not supported for engine {engine}"
                        )));
                    }
                }
                Ok(Plan::DropTablePartitionKey(Box::new(
                    DropTablePartitionKeyPlan {
                        if_exists: *if_exists,
                        catalog,
                        database,
                        table,
                        table_id: tbl.map(|tbl| tbl.get_id()),
                    },
                )))
            }
            AlterTableAction::DropTableClusterKey => Ok(Plan::DropTableClusterKey(Box::new(
                DropTableClusterKeyPlan {
                    tenant,
                    catalog,
                    database,
                    table,
                    target: MaintenanceTarget::Table,
                },
            ))),
            AlterTableAction::SetTableTtl { .. } | AlterTableAction::RemoveTableTtl => {
                let tbl = match self.ctx.get_table(&catalog, &database, &table).await {
                    Ok(tbl) => Some(tbl),
                    Err(e)
                        if *if_exists
                            && matches!(
                                e.code(),
                                ErrorCode::UNKNOWN_CATALOG
                                    | ErrorCode::UNKNOWN_DATABASE
                                    | ErrorCode::UNKNOWN_TABLE
                            ) =>
                    {
                        None
                    }
                    Err(e) => return Err(e),
                };
                let ttl = match (action, &tbl) {
                    (AlterTableAction::SetTableTtl { ttl }, Some(tbl)) => {
                        Some(self.analyze_ttl_expr(ttl, tbl.schema()).await?)
                    }
                    _ => None,
                };
                Ok(Plan::AlterTableTtl(Box::new(AlterTableTtlPlan {
                    catalog,
                    database,
                    table,
                    if_exists: *if_exists,
                    table_id: tbl.map(|tbl| tbl.get_id()),
                    ttl,
                })))
            }
            AlterTableAction::MaterializeTableTtl => {
                if self.ctx.txn_mgr().lock().is_active() {
                    return Err(ErrorCode::Unimplemented(
                        "MATERIALIZE TTL is not supported inside explicit transactions",
                    ));
                }
                let tbl = match self.ctx.get_table(&catalog, &database, &table).await {
                    Ok(tbl) => tbl,
                    Err(e)
                        if *if_exists
                            && matches!(
                                e.code(),
                                ErrorCode::UNKNOWN_CATALOG
                                    | ErrorCode::UNKNOWN_DATABASE
                                    | ErrorCode::UNKNOWN_TABLE
                            ) =>
                    {
                        return Ok(Plan::AlterTableTtl(Box::new(AlterTableTtlPlan {
                            catalog,
                            database,
                            table,
                            if_exists: true,
                            table_id: None,
                            ttl: None,
                        })));
                    }
                    Err(e) => return Err(e),
                };
                if !is_fuse_backed_engine(tbl.engine())
                    || tbl.is_temp()
                    || tbl.get_table_info().meta.options.contains_key("TRANSIENT")
                {
                    return Err(ErrorCode::Unimplemented(
                        "MATERIALIZE TTL is only supported for persistent Fuse tables",
                    ));
                }
                let ttl = tbl
                    .get_table_info()
                    .meta
                    .ttl
                    .clone()
                    .ok_or_else(|| ErrorCode::SemanticError("Table has no TTL definition"))?;
                let selection = materialize_ttl_predicate(self.ctx.clone(), &tbl.schema(), &ttl)?;
                let table_ref = match table_reference {
                    TableReference::Table { table, .. } => table,
                    _ => unreachable!(),
                };
                let stmt = DeleteStmt {
                    hints: None,
                    catalog: table_ref.catalog.clone(),
                    database: table_ref.database.clone(),
                    table: table_ref.table.clone(),
                    table_alias: None,
                    selection: Some(selection),
                    with: None,
                };
                self.bind_delete(bind_context, &stmt, Some(ttl)).await
            }
            AlterTableAction::FlashbackTo { point } => {
                let point = self.resolve_data_travel_point(bind_context, point)?;
                Ok(Plan::RevertTable(Box::new(RevertTablePlan {
                    tenant,
                    catalog,
                    database,
                    table,
                    point,
                })))
            }
            AlterTableAction::SetOptions { set_options } => {
                Ok(Plan::SetOptions(Box::new(SetOptionsPlan {
                    set_options: set_options.clone(),
                    catalog,
                    database,
                    table,
                    target: MaintenanceTarget::Table,
                })))
            }
            AlterTableAction::UnsetOptions { targets } => {
                Ok(Plan::UnsetOptions(Box::new(UnsetOptionsPlan {
                    options: targets.iter().map(|i| i.name.to_lowercase()).collect(),
                    catalog,
                    database,
                    table,
                    target: MaintenanceTarget::Table,
                })))
            }
            AlterTableAction::RefreshTableCache => {
                Ok(Plan::RefreshTableCache(Box::new(RefreshTableCachePlan {
                    tenant,
                    catalog,
                    database,
                    table,
                })))
            }
            AlterTableAction::AddRowAccessPolicy { columns, policy } => {
                if !self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_row_access_policy()?
                {
                    return Err(ErrorCode::Unimplemented(
                        "Experimental Row Access Policy is unstable and may have compatibility issues. To use it, set enable_experimental_row_access_policy=1",
                    ));
                }
                let columns = columns
                    .iter()
                    .map(|c| self.normalize_identifier(c).name)
                    .collect();
                let policy = self.normalize_identifier(policy).name;
                Ok(Plan::AddTableRowAccessPolicy(Box::new(
                    AddTableRowAccessPolicyPlan {
                        tenant,
                        catalog,
                        database,
                        table,
                        columns,
                        policy,
                    },
                )))
            }
            AlterTableAction::DropRowAccessPolicy { policy } => {
                if !self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_row_access_policy()?
                {
                    return Err(ErrorCode::Unimplemented(
                        "Experimental Row Access Policy is unstable and may have compatibility issues. To use it, set enable_experimental_row_access_policy=1",
                    ));
                }
                let policy = self.normalize_identifier(policy).name;
                Ok(Plan::DropTableRowAccessPolicy(Box::new(
                    DropTableRowAccessPolicyPlan {
                        tenant,
                        catalog,
                        database,
                        table,
                        policy,
                    },
                )))
            }
            AlterTableAction::DropAllRowAccessPolicies => {
                if !self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_row_access_policy()?
                {
                    return Err(ErrorCode::Unimplemented(
                        "Experimental Row Access Policy is unstable and may have compatibility issues. To use it, set enable_experimental_row_access_policy=1",
                    ));
                }
                Ok(Plan::DropAllTableRowAccessPolicies(Box::new(
                    DropAllTableRowAccessPoliciesPlan {
                        tenant,
                        catalog,
                        database,
                        table,
                    },
                )))
            }
            AlterTableAction::CreateTableTag { spec } => {
                let navigation = if let Some(point) = &spec.travel_point {
                    Some(self.resolve_data_travel_point(bind_context, point)?)
                } else {
                    None
                };
                let name = self.normalize_identifier(&spec.name).name;
                Ok(Plan::CreateTableTag(Box::new(CreateTableTagPlan {
                    tenant,
                    catalog,
                    database,
                    table,
                    name,
                    navigation,
                    retain: spec.retain,
                })))
            }
            AlterTableAction::DropTableTag { tag_name } => {
                let name = self.normalize_identifier(tag_name).name;
                Ok(Plan::DropTableTag(Box::new(DropTableTagPlan {
                    tenant,
                    catalog,
                    database,
                    table,
                    name,
                })))
            }
        }
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_rename_table(
        &mut self,
        stmt: &RenameTableStmt,
    ) -> Result<Plan> {
        let RenameTableStmt {
            if_exists,
            catalog,
            database,
            table,
            new_catalog,
            new_database,
            new_table,
        } = stmt;

        let tenant = self.ctx.get_tenant();
        let (catalog, db_name, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        let (new_catalog, new_database, new_table) =
            self.normalize_object_identifier_triple(new_catalog, new_database, new_table);

        if new_catalog != catalog || new_database != db_name {
            return Err(ErrorCode::BadArguments(
                "Rename table not allow modify catalog or database",
            )
            .set_span(database.as_ref().and_then(|ident| ident.span)));
        }

        Ok(Plan::RenameTable(Box::new(RenameTablePlan {
            tenant,
            if_exists: *if_exists,
            catalog,
            database: db_name,
            table,
            new_database,
            new_table,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_truncate_table(
        &mut self,
        stmt: &TruncateTableStmt,
    ) -> Result<Plan> {
        let TruncateTableStmt {
            catalog,
            database,
            table,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        Ok(Plan::TruncateTable(Box::new(TruncateTablePlan {
            catalog,
            database,
            table,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_optimize_table(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &OptimizeTableStmt,
    ) -> Result<Plan> {
        let OptimizeTableStmt {
            catalog,
            database,
            table,
            action: ast_action,
            limit,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);
        let limit = limit.map(|v| v as usize);
        let plan = match ast_action {
            AstOptimizeTableAction::Compact { target, selection } => match target {
                CompactTarget::Block => {
                    let selection = match selection {
                        Some(selection) => {
                            let target_table =
                                self.ctx.get_table(&catalog, &database, &table).await?;
                            Some(bind_selection_to_filters(
                                self.ctx.clone(),
                                target_table,
                                selection,
                            )?)
                        }
                        None => None,
                    };
                    let compact_block = RelOperator::CompactBlock(OptimizeCompactBlock {
                        catalog,
                        database,
                        table,
                        expected_table_id: None,
                        limit: CompactionLimits {
                            segment_limit: limit,
                            block_limit: None,
                        },
                        selection,
                    });
                    let s_expr = SExpr::create_leaf(Arc::new(compact_block));
                    Plan::OptimizeCompactBlock {
                        s_expr: Box::new(s_expr),
                    }
                }
                CompactTarget::Segment => {
                    if selection.is_some() {
                        return Err(ErrorCode::Unimplemented(
                            "COMPACT SEGMENT WHERE is not supported",
                        ));
                    }
                    Plan::OptimizeCompactSegment(Box::new(OptimizeCompactSegmentPlan {
                        catalog,
                        database,
                        table,
                        num_segment_limit: limit,
                    }))
                }
            },
            AstOptimizeTableAction::Recluster {
                is_final,
                selection,
            } => {
                let target_table = self.ctx.get_table(&catalog, &database, &table).await?;
                let target = if is_materialized_view_engine(target_table.engine()) {
                    self.check_materialized_view_license()?;
                    if selection.is_some() {
                        return Err(ErrorCode::Unimplemented(
                            "RECLUSTER WHERE is not supported for materialized views",
                        ));
                    }
                    MaintenanceTarget::MaterializedView {
                        table_id: target_table.get_id(),
                    }
                } else {
                    MaintenanceTarget::Table
                };
                Plan::ReclusterTable(Box::new(ReclusterPlan {
                    catalog,
                    database,
                    table,
                    target,
                    expected_table_id: None,
                    limit,
                    selection: selection.as_deref().cloned(),
                    is_final: *is_final,
                }))
            }
        };

        Ok(plan)
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_vacuum_table(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &VacuumTableStmt,
    ) -> Result<Plan> {
        let database = stmt
            .database
            .as_ref()
            .map(|database| normalize_identifier(database, &self.name_resolution_ctx).name)
            .unwrap_or_else(|| self.ctx.get_current_database());
        let table = normalize_identifier(&stmt.table, &self.name_resolution_ctx).name;

        Ok(Plan::VacuumTable(Box::new(VacuumTablePlan {
            catalog: self.ctx.get_current_catalog(),
            database,
            table,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_vacuum_tables(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &VacuumTablesStmt,
    ) -> Result<Plan> {
        let database = stmt
            .database
            .as_ref()
            .map(|database| normalize_identifier(database, &self.name_resolution_ctx).name);

        Ok(Plan::VacuumTables(Box::new(VacuumTablesPlan {
            catalog: self.ctx.get_current_catalog(),
            database,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_vacuum_all(
        &mut self,
        _bind_context: &mut BindContext,
        _stmt: &VacuumAllStmt,
    ) -> Result<Plan> {
        Ok(Plan::VacuumAll(Box::new(VacuumAllPlan {
            catalog: self.ctx.get_current_catalog(),
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_vacuum_drop_table(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &VacuumDropTableStmt,
    ) -> Result<Plan> {
        let database = stmt
            .database
            .as_ref()
            .map(|database| normalize_identifier(database, &self.name_resolution_ctx).name)
            .unwrap_or_default();

        Ok(Plan::VacuumDropTable(Box::new(VacuumDropTablePlan {
            catalog: self.ctx.get_current_catalog(),
            database,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_vacuum_temporary_files(
        &mut self,
        _bind_context: &mut BindContext,
        stmt: &VacuumTemporaryFiles,
    ) -> Result<Plan> {
        Ok(Plan::VacuumTemporaryFiles(Box::new(
            VacuumTemporaryFilesPlan {
                limit: stmt.limit,
                retain: stmt.retain,
            },
        )))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_analyze_table(
        &mut self,
        stmt: &AnalyzeTableStmt,
    ) -> Result<Plan> {
        let AnalyzeTableStmt {
            catalog,
            database,
            table,
            no_scan,
            histogram_options,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        Ok(Plan::AnalyzeTable(Box::new(AnalyzeTablePlan {
            catalog,
            database,
            table,
            no_scan: *no_scan,
            histogram_requested: histogram_options.is_some(),
            histogram_algorithm: histogram_options
                .as_ref()
                .and_then(|options| options.algorithm.clone()),
            histogram_kll_relative_error: histogram_options
                .as_ref()
                .and_then(|options| options.error_rate),
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_exists_table(
        &mut self,
        stmt: &ExistsTableStmt,
    ) -> Result<Plan> {
        let ExistsTableStmt {
            catalog,
            database,
            table,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);

        Ok(Plan::ExistsTable(Box::new(ExistsTablePlan {
            catalog,
            database,
            table,
        })))
    }

    #[async_backtrace::framed]
    async fn analyze_rename_column(
        &self,
        old_column: &Identifier,
        new_column: &Identifier,
        table_schema: TableSchemaRef,
    ) -> Result<(TableSchema, String, String)> {
        let old_name = normalize_identifier(old_column, &self.name_resolution_ctx).name;
        let new_name = normalize_identifier(new_column, &self.name_resolution_ctx).name;

        if old_name == new_name {
            return Err(ErrorCode::SemanticError(
                "new column name is the same as old column name".to_string(),
            ));
        }
        let mut new_schema = table_schema.as_ref().clone();
        let mut old_column_existed = false;
        for (i, field) in table_schema.fields().iter().enumerate() {
            if field.name() == &new_name {
                return Err(ErrorCode::SemanticError(
                    "new column name existed".to_string(),
                ));
            }
            if field.name() == &old_name {
                new_schema.rename_field(i, &new_name);
                old_column_existed = true;
            }
        }
        if !old_column_existed {
            return Err(ErrorCode::SemanticError(
                "rename column not existed".to_string(),
            ));
        }
        Ok((new_schema, old_name, new_name))
    }

    #[async_backtrace::framed]
    async fn analyze_add_column(
        &self,
        column: &ColumnDefinition,
        table_schema: TableSchemaRef,
    ) -> Result<(TableField, String, Option<ScalarExpr>, bool, bool)> {
        let name = normalize_identifier(&column.name, &self.name_resolution_ctx).name;
        let not_null = self.is_column_not_null();
        check_timestamp_ntz_enabled(
            &column.data_type,
            self.ctx.get_settings().get_enable_timestamp_ntz()?,
        )?;
        let data_type = resolve_type_name(&column.data_type, not_null)?;
        let mut bound_default = None;
        let mut is_nextval = false;
        let mut is_autoincrement = false;
        let mut field = TableField::new(&name, data_type);

        if let Some(expr) = &column.expr {
            match expr {
                ColumnExpr::Default(default_expr) => {
                    let mut default_expr_binder = DefaultExprBinder::try_new(self.ctx.clone())?;
                    let (expr, bound, expr_is_nextval) =
                        default_expr_binder.parse_default_expr_to_string(&field, default_expr)?;
                    field = field.with_default_expr(Some(expr));
                    bound_default = bound;
                    is_nextval = expr_is_nextval;
                }
                ColumnExpr::Virtual(virtual_expr) => {
                    let expr = parse_computed_expr_to_string(
                        self.ctx.clone(),
                        table_schema.clone(),
                        &field,
                        virtual_expr,
                    )?;
                    field = field.with_computed_expr(Some(ComputedExpr::Virtual(expr)));
                }
                ColumnExpr::Stored(stored_expr) => {
                    let expr = parse_computed_expr_to_string(
                        self.ctx.clone(),
                        table_schema.clone(),
                        &field,
                        stored_expr,
                    )?;
                    field = field.with_computed_expr(Some(ComputedExpr::Stored(expr)));
                }
                ColumnExpr::AutoIncrement {
                    start,
                    step,
                    is_ordered,
                } => {
                    Self::check_autoincrement_expr(&field, step, is_ordered)?;
                    field.auto_increment_expr = Some(AutoIncrementExpr {
                        column_id: table_schema.next_column_id(),
                        start: *start,
                        step: *step,
                        is_ordered: *is_ordered,
                    });
                    is_autoincrement = true;
                }
            }
        }
        let comment = column.comment.clone().unwrap_or_default();
        Ok((field, comment, bound_default, is_nextval, is_autoincrement))
    }

    fn check_autoincrement_expr(field: &TableField, step: &i64, is_ordered: &bool) -> Result<()> {
        if !matches!(
            field.data_type().remove_nullable(),
            TableDataType::Number(_) | TableDataType::Decimal(_)
        ) {
            return Err(ErrorCode::SemanticError(
                "AUTOINCREMENT only supports Decimal or Numeric (e.g. INT32) types",
            ));
        }
        if !is_ordered {
            return Err(ErrorCode::SemanticError(
                "AUTOINCREMENT only support ORDER now",
            ));
        }
        if step == &0 {
            return Err(ErrorCode::SemanticError("INCREMENT cannot be 0"));
        }
        if step < &0 {
            return Err(ErrorCode::SemanticError(
                "INCREMENT does not currently support negative numbers",
            ));
        }
        Ok(())
    }

    #[async_backtrace::framed]
    pub async fn analyze_create_table_schema_by_columns(
        &self,
        columns: &[ColumnDefinition],
    ) -> Result<(TableSchemaRef, Vec<String>, Vec<Option<u64>>)> {
        let mut has_computed = false;
        let mut has_autoincrement = false;
        let mut fields = Vec::with_capacity(columns.len());
        let mut fields_comments = Vec::with_capacity(columns.len());
        let mut fields_stats_truncate_len = Vec::with_capacity(columns.len());
        let not_null = self.is_column_not_null();
        let mut default_expr_binder = DefaultExprBinder::try_new(self.ctx.clone())?;
        let enable_timestamp_ntz = self.ctx.get_settings().get_enable_timestamp_ntz()?;
        for column in columns.iter() {
            let name = normalize_identifier(&column.name, &self.name_resolution_ctx).name;
            check_timestamp_ntz_enabled(&column.data_type, enable_timestamp_ntz)?;
            let schema_data_type = resolve_type_name(&column.data_type, not_null)?;
            fields_comments.push(column.comment.clone().unwrap_or_default());
            if let Some(len) = column.stats_truncate_len {
                let inner_type = schema_data_type.remove_nullable();
                if inner_type != databend_common_expression::TableDataType::String {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "STATS_TRUNCATE_LEN can only be set on STRING columns, but column '{}' is {:?}",
                        name, inner_type
                    )));
                }
                if len == 0 || len > 4096 {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "STATS_TRUNCATE_LEN must be in range [1, 4096], got {}",
                        len
                    )));
                }
            }
            fields_stats_truncate_len.push(column.stats_truncate_len);
            let mut field = TableField::new(&name, schema_data_type);
            if let Some(expr) = &column.expr {
                match expr {
                    ColumnExpr::Default(default_expr) => {
                        let (expr, _, _) = default_expr_binder
                            .parse_default_expr_to_string(&field, default_expr)?;
                        field = field.with_default_expr(Some(expr));
                    }
                    ColumnExpr::AutoIncrement {
                        start,
                        step,
                        is_ordered,
                    } => {
                        Self::check_autoincrement_expr(&field, step, is_ordered)?;
                        has_autoincrement = true;
                        field.auto_increment_expr = Some(AutoIncrementExpr {
                            column_id: 0,
                            start: *start,
                            step: *step,
                            is_ordered: *is_ordered,
                        });
                    }
                    _ => has_computed = true,
                }
            }
            fields.push(field);
        }

        let mut fields = if has_computed {
            let mut source_fields = Vec::with_capacity(fields.len());
            for (column, field) in columns.iter().zip(fields.iter()) {
                match &column.expr {
                    Some(ColumnExpr::Virtual(_)) | Some(ColumnExpr::Stored(_)) => {
                        continue;
                    }
                    _ => {}
                }
                source_fields.push(field.clone());
            }
            let source_schema = TableSchemaRefExt::create(source_fields);
            let mut new_fields = Vec::with_capacity(fields.len());
            for (column, field) in columns.iter().zip(fields.into_iter()) {
                match &column.expr {
                    Some(ColumnExpr::Virtual(virtual_expr)) => {
                        let expr = parse_computed_expr_to_string(
                            self.ctx.clone(),
                            source_schema.clone(),
                            &field,
                            virtual_expr,
                        )?;
                        new_fields
                            .push(field.with_computed_expr(Some(ComputedExpr::Virtual(expr))));
                    }
                    Some(ColumnExpr::Stored(stored_expr)) => {
                        let expr = parse_computed_expr_to_string(
                            self.ctx.clone(),
                            source_schema.clone(),
                            &field,
                            stored_expr,
                        )?;
                        new_fields.push(field.with_computed_expr(Some(ComputedExpr::Stored(expr))));
                    }
                    _ => {
                        new_fields.push(field);
                    }
                }
            }
            new_fields
        } else {
            fields
        };
        // update auto increment expr column id
        if has_autoincrement {
            let table_schema = TableSchema::new(fields.clone());

            for (i, table_field) in table_schema.fields().iter().enumerate() {
                let Some(auto_increment_expr) = fields[i].auto_increment_expr.as_mut() else {
                    continue;
                };

                auto_increment_expr.column_id = table_field.column_id;
            }
        }

        let schema = TableSchemaRefExt::create(fields);
        Self::validate_create_table_schema(&schema)?;
        Ok((schema, fields_comments, fields_stats_truncate_len))
    }

    #[async_backtrace::framed]
    async fn analyze_constraints(
        &self,
        table_name: &str,
        table_schema: TableSchemaRef,
        constraint_defs: impl Iterator<Item = &ConstraintDefinition> + Send,
    ) -> Result<BTreeMap<String, Constraint>> {
        let mut constraints = BTreeMap::new();
        let mut binder =
            ConstraintExprBinder::try_new(self.ctx.clone(), Arc::new(table_schema.clone().into()))?;

        for constraint_def in constraint_defs {
            let (constraint, used_columns) = match &constraint_def.constraint_type {
                AstConstraintType::Check(expr) => {
                    // test check expr bindable
                    let scalar_expr = binder.bind(expr)?;

                    (
                        Constraint::Check(expr.to_string()),
                        scalar_expr.used_columns(),
                    )
                }
            };
            let name = constraint_def
                .name
                .as_ref()
                .map(|ident| self.normalize_object_identifier(ident))
                .unwrap_or_else(|| {
                    let base_name = binder.default_name(table_name, &used_columns, &constraint);
                    let mut index = 0;

                    let mut constraint_name = base_name.clone();
                    while constraints.contains_key(&constraint_name) {
                        index += 1;
                        constraint_name = format!("{}{}", base_name, index);
                    }
                    constraint_name
                });
            constraints.insert(name, constraint);
        }

        Ok(constraints)
    }

    /// Returns the index definitions plus, for inverted indexes declaring `user_dictionary`, the
    /// resolved stage location the interpreter must snapshot once the table storage exists.
    #[async_backtrace::framed]
    async fn analyze_table_indexes(
        &self,
        table_schema: TableSchemaRef,
        table_index_defs: &[TableIndexDefinition],
    ) -> Result<(
        BTreeMap<String, TableIndex>,
        Option<BTreeMap<String, IndexUserDictionary>>,
    )> {
        let mut table_indexes = BTreeMap::new();
        let mut index_user_dictionaries: Option<BTreeMap<String, IndexUserDictionary>> = None;
        for table_index_def in table_index_defs {
            let name = self.normalize_object_identifier(&table_index_def.index_name);
            if matches!(table_index_def.index_type, AstTableIndexType::Bloom)
                && !table_index_def.sync_creation
            {
                return Err(ErrorCode::UnsupportedIndex(
                    "ASYNC BLOOM INDEX is not supported".to_string(),
                ));
            }
            if table_indexes.contains_key(&name) {
                return Err(ErrorCode::BadArguments(format!(
                    "Duplicated index name: {}",
                    name
                )));
            }
            let (index_type, column_ids, options) = match table_index_def.index_type {
                AstTableIndexType::Inverted => {
                    let column_ids = Self::validate_inverted_index_columns(
                        table_schema.clone(),
                        &table_index_def.columns,
                    )?;
                    let options =
                        Self::validate_inverted_index_options(&table_index_def.index_options)?;
                    if let Some(location) = options.get(INVERTED_INDEX_OPT_USER_DICTIONARY) {
                        let (stage_info, path) = StageResolver::from_table_context(
                            self.ctx.clone(),
                            UserApiProvider::instance(),
                            GlobalConfig::instance().storage.allow_insecure,
                        )?
                        .resolve_stage_location(location, StagePathAccess::Read)
                        .await?;
                        index_user_dictionaries
                            .get_or_insert_with(BTreeMap::new)
                            .insert(name.clone(), IndexUserDictionary {
                                stage_info,
                                path,
                                location: location.clone(),
                            });
                    }
                    (TableIndexType::Inverted, column_ids, options)
                }
                AstTableIndexType::Ngram => {
                    let column_ids = Self::validate_ngram_index_columns(
                        table_schema.clone(),
                        &table_index_def.columns,
                    )?;
                    let options =
                        Self::validate_ngram_index_options(&table_index_def.index_options)?;
                    (TableIndexType::Ngram, column_ids, options)
                }
                AstTableIndexType::Vector => {
                    let column_ids = Self::validate_vector_index_columns(
                        table_schema.clone(),
                        &table_index_def.columns,
                    )?;
                    let options =
                        Self::validate_vector_index_options(&table_index_def.index_options)?;
                    (TableIndexType::Vector, column_ids, options)
                }
                AstTableIndexType::Spatial => {
                    let column_ids = Self::validate_spatial_index_columns(
                        table_schema.clone(),
                        &table_index_def.columns,
                    )?;
                    let options =
                        Self::validate_spatial_index_options(&table_index_def.index_options)?;
                    (TableIndexType::Spatial, column_ids, options)
                }
                AstTableIndexType::Bloom => {
                    let column_ids = Self::validate_bloom_index_columns(
                        table_schema.clone(),
                        &table_index_def.columns,
                    )?;
                    let options =
                        Self::validate_bloom_index_options(&table_index_def.index_options)?;
                    (TableIndexType::Bloom, column_ids, options)
                }
            };

            let table_index = TableIndex {
                index_type,
                name: name.clone(),
                column_ids,
                sync_creation: table_index_def.sync_creation,
                version: Uuid::new_v4().simple().to_string(),
                options,
            };
            table_indexes.insert(name, table_index);
        }
        Ok((table_indexes, index_user_dictionaries))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn analyze_create_table_schema(
        &self,
        table: &str,
        source: &CreateTableSource,
    ) -> Result<AnalyzeCreateTableResult> {
        match source {
            CreateTableSource::Columns {
                columns,
                opt_table_indexes,
                opt_table_constraints,
                opt_column_constraints,
            } => {
                let (schema, comments, stats_truncate_len) =
                    self.analyze_create_table_schema_by_columns(columns).await?;
                let (table_indexes, index_user_dictionaries) =
                    if let Some(table_index_defs) = opt_table_indexes {
                        let (table_indexes, index_user_dictionaries) = self
                            .analyze_table_indexes(schema.clone(), table_index_defs)
                            .await?;
                        (Some(table_indexes), index_user_dictionaries)
                    } else {
                        (None, None)
                    };

                let constraints = match (opt_column_constraints, opt_table_constraints) {
                    (Some(column_constraints), Some(table_constraints)) => Some(Box::new(
                        column_constraints.iter().chain(table_constraints.iter()),
                    )
                        as Box<dyn Iterator<Item = &ConstraintDefinition> + Send>),
                    (Some(constraints), None) | (None, Some(constraints)) => {
                        Some(Box::new(constraints.iter()) as _)
                    }
                    (None, None) => None,
                };
                let table_constraints = if let Some(constraints) = constraints {
                    let constraints = self
                        .analyze_constraints(table, schema.clone(), constraints)
                        .await?;
                    Some(constraints)
                } else {
                    None
                };
                Ok(AnalyzeCreateTableResult {
                    schema,
                    field_comments: comments,
                    field_stats_truncate_len: stats_truncate_len,
                    table_indexes,
                    table_constraints,
                    index_user_dictionaries,
                })
            }
            CreateTableSource::Like {
                catalog,
                database,
                table,
            } => {
                let (catalog, database, table) =
                    self.normalize_object_identifier_triple(catalog, database, table);
                let table = self.ctx.get_table(&catalog, &database, &table).await?;

                if table.engine() == VIEW_ENGINE {
                    if let Some(query) = table.get_table_info().options().get(QUERY) {
                        let mut planner = Planner::new(self.ctx.clone())
                            .with_stored_definition(table.get_table_info().options());
                        let (plan, _) = planner.plan_sql(query).await?;
                        Ok(AnalyzeCreateTableResult {
                            schema: infer_table_schema(&plan.schema())?,
                            field_comments: vec![],
                            field_stats_truncate_len: vec![],
                            table_indexes: None,
                            table_constraints: None,
                            index_user_dictionaries: None,
                        })
                    } else {
                        Err(ErrorCode::Internal(
                            "Logical error, View Table must have a SelectQuery inside.",
                        ))
                    }
                } else {
                    Ok(AnalyzeCreateTableResult {
                        // LIKE copies the definition, not the blocks the initial defaults
                        // describe.
                        schema: {
                            let mut schema = table.schema();
                            Arc::make_mut(&mut schema).clear_initial_defaults();
                            schema
                        },
                        field_comments: table.field_comments().clone(),
                        field_stats_truncate_len: vec![],
                        table_indexes: None,
                        table_constraints: None,
                        index_user_dictionaries: None,
                    })
                }
            }
            CreateTableSource::Clone { .. } => Err(ErrorCode::Internal(
                "CREATE TABLE CLONE must be bound by the dedicated clone path",
            )),
        }
    }

    /// Validate the schema of the table to be created.
    pub(in crate::planner::binder) fn validate_create_table_schema(
        schema: &TableSchemaRef,
    ) -> Result<()> {
        // Check if there are duplicated column names
        let mut name_set = HashSet::new();
        for field in schema.fields() {
            if !name_set.insert(field.name().clone()) {
                return Err(ErrorCode::BadArguments(format!(
                    "Duplicated column name: {}",
                    field.name()
                )));
            }
            if field.data_type == TableDataType::Null {
                return Err(ErrorCode::BadArguments(format!(
                    "Column `{}` have NULL type is not allowed",
                    field.name()
                )));
            }
        }

        Ok(())
    }

    pub(in crate::planner::binder) fn insert_table_option_with_validation(
        &self,
        options: &mut BTreeMap<String, String>,
        key: String,
        value: String,
    ) -> Result<()> {
        if is_reserved_opt_key(&key) {
            Err(ErrorCode::TableOptionInvalid(format!(
                "table option {key} reserved, please do not specify in the CREATE TABLE statement",
            )))
        } else if options.insert(key.clone(), value).is_some() {
            Err(ErrorCode::TableOptionInvalid(format!(
                "table option {key} duplicated"
            )))
        } else {
            Ok(())
        }
    }

    /// Validate a row-level TTL expression and normalize it to the text form
    /// persisted in `TableMeta.ttl`.
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn analyze_ttl_expr(
        &mut self,
        ttl_expr: &AstExpr,
        schema: TableSchemaRef,
    ) -> Result<String> {
        bind_ttl_definition(
            self.ctx.clone(),
            &schema,
            ttl_expr,
            &self.name_resolution_ctx,
        )?;

        // Resolve names with the defining session, then store them canonically.
        let mut normalized = ttl_expr.clone();
        normalized.drive_mut(&mut StoredKeyNormalizer::new(&self.name_resolution_ctx));
        Ok(format!("{normalized:#}"))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn analyze_cluster_keys(
        &mut self,
        cluster_opt: &ClusterOption,
        schema: TableSchemaRef,
        table_indexes: Option<&BTreeMap<String, TableIndex>>,
        allow_vector: bool,
    ) -> Result<Vec<String>> {
        if cluster_opt.cluster_type == AstClusterType::Hilbert
            && cluster_opt.cluster_exprs.len() != 2
        {
            return Err(ErrorCode::InvalidClusterKeys(
                "Hilbert clustering requires exactly two dimensions",
            ));
        }
        let allow_vector = allow_vector && cluster_opt.cluster_type == AstClusterType::Linear;
        self.analyze_table_keys(
            &cluster_opt.cluster_exprs,
            schema,
            table_indexes,
            if allow_vector {
                "CLUSTER BY"
            } else {
                "CLUSTER BY with PARTITION BY"
            },
            allow_vector,
            false,
        )
        .await
    }

    /// Partition values are compared across sessions, so a key must not depend on the
    /// session, for example on its time zone.
    async fn analyze_partition_keys(
        &mut self,
        key_exprs: &[AstExpr],
        schema: TableSchemaRef,
    ) -> Result<Vec<String>> {
        self.analyze_table_keys(key_exprs, schema, None, "PARTITION BY", false, true)
            .await
    }

    async fn analyze_table_keys(
        &mut self,
        key_exprs: &[AstExpr],
        schema: TableSchemaRef,
        table_indexes: Option<&BTreeMap<String, TableIndex>>,
        key_name: &str,
        allow_vector: bool,
        require_context_independent: bool,
    ) -> Result<Vec<String>> {
        let expr_len = key_exprs.len();

        // Build a temporary BindContext to resolve the expr
        let metadata = Arc::new(RwLock::new(self.metadata.read().clone()));
        let mut bind_context = crate::bind_context_from_schema(&schema, &metadata);
        let adapter = PersistedTypeCheckAdapter::new(
            &self.ctx.get_settings(),
            self.ctx.get_function_context()?,
        )?;
        let mut scalar_binder = ScalarBinder::with_adapter(
            &mut bind_context,
            adapter,
            &self.name_resolution_ctx,
            metadata,
            &[],
        );
        scalar_binder.set_binding_table_key(true);

        let timezone = self.ctx.get_settings().get_timezone()?;
        let mut normalizer = StoredKeyNormalizer::new(&self.name_resolution_ctx);
        let mut table_keys = Vec::with_capacity(expr_len);
        let mut vector_cluster_key_num = 0;
        for key_expr in key_exprs {
            let mut validator = PartitionBucketValidator { invalid: false };
            key_expr.drive(&mut validator);
            if validator.invalid {
                return Err(ErrorCode::InvalidClusterKeys(format!(
                    "{key_name} expression `{key_expr:#}` must use bucket with a constant count between 1 and {}",
                    u32::MAX
                )));
            }

            // The stored key: pinned to the session time zone, then normalized.
            let mut stored_key = key_expr.clone();
            if require_context_independent {
                stored_key.drive_mut(&mut PartitionKeyTimezonePinner {
                    timezone: &timezone,
                    data_type: &mut |expr| scalar_binder.bind(expr).ok().map(|(_, ty)| ty),
                });
            }
            // The check runs before constant folding.
            scalar_binder.set_require_context_independent(require_context_independent);
            let bound = scalar_binder.bind(&stored_key);
            scalar_binder.set_require_context_independent(false);
            let (table_key, _) = match bound {
                Ok(bound) => bound,
                // Only the check failed if the key binds without it.
                Err(_)
                    if require_context_independent && scalar_binder.bind(&stored_key).is_ok() =>
                {
                    return Err(ErrorCode::InvalidClusterKeys(format!(
                        "{key_name} expression `{key_expr:#}` depends on session settings"
                    )));
                }
                Err(err) => return Err(err),
            };
            if table_key.used_columns().len() != 1 || !table_key.evaluable() {
                return Err(ErrorCode::InvalidClusterKeys(format!(
                    "{key_name} expression `{key_expr:#}` is invalid"
                )));
            }

            let expr = table_key.as_expr()?;
            // Also check the final expression, as runtime pruning does: binding may build
            // calls without the check, such as `get` of a map access, and the casts that
            // `as_expr` adds to their arguments.
            if require_context_independent && !expr.is_context_independent(&BUILTIN_FUNCTIONS) {
                return Err(ErrorCode::InvalidClusterKeys(format!(
                    "{key_name} expression `{key_expr:#}` depends on session settings"
                )));
            }
            if !expr.is_deterministic(&BUILTIN_FUNCTIONS) {
                return Err(ErrorCode::InvalidClusterKeys(format!(
                    "{key_name} expression `{key_expr:#}` is not deterministic"
                )));
            }

            let data_type = expr.data_type();
            let (is_valid_type, is_vector_type) = Self::valid_cluster_key_type(data_type);
            if is_vector_type && !allow_vector {
                return Err(ErrorCode::InvalidClusterKeys(format!(
                    "Vector data type is not supported for {key_name}"
                )));
            }
            if !is_valid_type {
                return Err(ErrorCode::InvalidClusterKeys(format!(
                    "Unsupported data type '{data_type}' for {key_name} expression `{key_expr:#}`"
                )));
            }
            if is_vector_type {
                vector_cluster_key_num += 1;
                if vector_cluster_key_num > 1 {
                    return Err(ErrorCode::InvalidClusterKeys(
                        "Only one vector column is supported in cluster by",
                    ));
                }

                let Expr::ColumnRef(ColumnRef { id, .. }) = &expr else {
                    return Err(ErrorCode::InvalidClusterKeys(
                        "Vector cluster key only supports direct column reference",
                    ));
                };
                let Ok(field) = schema.field_with_name(&id.column_name) else {
                    return Err(ErrorCode::InvalidClusterKeys(format!(
                        "{key_name} expression `{key_expr:#}` is invalid"
                    )));
                };
                let distances = table_indexes
                    .into_iter()
                    .flat_map(|table_indexes| table_indexes.values())
                    .filter(|index| {
                        index.index_type == TableIndexType::Vector
                            && index.column_ids.contains(&field.column_id())
                    })
                    .map(|index| {
                        index
                            .options
                            .get(VECTOR_INDEX_OPT_DISTANCE)
                            .map(String::as_str)
                    });
                VectorDistanceType::from_index_options(field.name(), distances)?;
            }

            stored_key.drive_mut(&mut normalizer);
            table_keys.push(format!("{stored_key:#}"));
        }

        Ok(table_keys)
    }

    pub(crate) fn valid_cluster_key_type(data_type: &DataType) -> (bool, bool) {
        let inner_type = data_type.remove_nullable();
        let is_valid_type = matches!(
            inner_type,
            DataType::Number(_)
                | DataType::String
                | DataType::Timestamp
                | DataType::Date
                | DataType::Boolean
                | DataType::Decimal(_)
                | DataType::Vector(_)
        );
        let is_vector_type = matches!(inner_type, DataType::Vector(_));
        (is_valid_type, is_vector_type)
    }

    fn is_column_not_null(&self) -> bool {
        !self
            .ctx
            .get_settings()
            .get_ddl_column_type_nullable()
            .unwrap_or(true)
    }
}

fn validate_policy_column_types(
    table_meta: &TableMeta,
    policy: &SecurityPolicyColumnMap,
    policy_args: &[(String, String)],
    policy_kind: &str,
    operation: &str,
) -> Result<()> {
    if policy.columns_ids.len() != policy_args.len() {
        return Err(ErrorCode::UnmatchColumnDataType(format!(
            "Cannot {operation} the selected snapshot: {policy_kind} policy {} expects {} column(s), but its assignment contains {}",
            policy.policy_id,
            policy_args.len(),
            policy.columns_ids.len()
        )));
    }

    for (column_id, (_, type_name)) in policy.columns_ids.iter().zip(policy_args) {
        let field = table_meta
            .schema
            .field_of_column_id(*column_id)
            .map_err(|_| {
                ErrorCode::IllegalReference(format!(
                    "Cannot {operation} the selected snapshot: {policy_kind} policy {} references column ID {} that does not exist in its schema",
                    policy.policy_id, column_id
                ))
            })?;
        let policy_type = resolve_type_name_by_str(type_name, false)?.remove_nullable();
        if field.data_type().remove_nullable() != policy_type {
            return Err(ErrorCode::UnmatchColumnDataType(format!(
                "Cannot {operation} the selected snapshot: column '{}' type {} does not match {policy_kind} policy {} argument type {}",
                field.name(),
                field.data_type(),
                policy.policy_id,
                policy_type
            )));
        }
    }
    Ok(())
}

/// Validate security-policy assignments against a projected table schema.
///
/// Policy definitions live in Meta and belong to the SQL/security layer rather than storage.
/// Callers that persist historical metadata use this to reject missing or type-incompatible
/// definitions before publishing the projected schema.
pub async fn validate_security_policies_by_schema(
    ctx: Arc<dyn TableContext>,
    table_meta: &TableMeta,
    operation: &str,
) -> Result<()> {
    if table_meta.column_mask_policy_columns_ids.is_empty()
        && table_meta.row_access_policy_columns_ids.is_none()
    {
        return Ok(());
    }
    let tenant = ctx.get_tenant();
    let meta_api = UserApiProvider::instance().get_meta_store_client();
    let mut mask_definitions = BTreeMap::new();
    for (column_id, policy) in &table_meta.column_mask_policy_columns_ids {
        if policy.columns_ids.first() != Some(column_id) {
            return Err(ErrorCode::IllegalReference(format!(
                "Cannot {operation} the selected snapshot: masking policy {} assignment owner {} does not match its first referenced column",
                policy.policy_id, column_id
            )));
        }
        if !mask_definitions.contains_key(&policy.policy_id) {
            let definition = meta_api
                .get_data_mask_by_id(&tenant, policy.policy_id)
                .await
                .map_err(|err| ErrorCode::MetaServiceError(err.to_string()))?
                .ok_or_else(|| {
                    ErrorCode::UnknownDatamask(format!(
                        "Masking policy {} referenced by the table no longer exists",
                        policy.policy_id
                    ))
                })?;
            mask_definitions.insert(policy.policy_id, definition);
        }
        let definition = mask_definitions.get(&policy.policy_id).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "masking policy {} definition cache is inconsistent",
                policy.policy_id
            ))
        })?;
        let first_argument_type = definition
            .data
            .args
            .first()
            .ok_or_else(|| {
                ErrorCode::UnmatchMaskPolicyReturnType(format!(
                    "Masking policy {} has no input argument",
                    policy.policy_id
                ))
            })
            .and_then(|(_, type_name)| resolve_type_name_by_str(type_name, false))?
            .remove_nullable();
        let return_type =
            resolve_type_name_by_str(&definition.data.return_type, false)?.remove_nullable();
        if first_argument_type != return_type {
            return Err(ErrorCode::UnmatchMaskPolicyReturnType(format!(
                "Masking policy {} first argument type {} does not match its return type {}",
                policy.policy_id, first_argument_type, return_type
            )));
        }
        validate_policy_column_types(
            table_meta,
            policy,
            &definition.data.args,
            "masking",
            operation,
        )?;
    }

    if let Some(policy) = &table_meta.row_access_policy_columns_ids {
        let definition = meta_api
            .get_row_access_policy_by_id(&tenant, policy.policy_id)
            .await
            .map_err(|err| ErrorCode::MetaServiceError(err.to_string()))?
            .ok_or_else(|| {
                ErrorCode::UnknownRowAccessPolicy(format!(
                    "Row access policy {} referenced by the table no longer exists",
                    policy.policy_id
                ))
            })?;
        validate_policy_column_types(
            table_meta,
            policy,
            &definition.data.args,
            "row access",
            operation,
        )?;
    }

    Ok(())
}

/// Reserved object written by external-location permission checks.
pub const VERIFICATION_KEY: &str = "_v_d77aa11285c22e0e1d4593a035c98c0d";
const VERIFICATION_KEY_DEL: &str = "_v_d77aa11285c22e0e1d4593a035c98c0d_del";

// verify that essential privileges has granted for accessing external location
//
// The permission check might fail for reasons other than the permissions themselves,
// such as network communication issues.
pub async fn verify_external_location_privileges(
    storage_params: &StorageParams,
    storage_class: S3StorageClass,
) -> Result<()> {
    // Match the intended PUT class, including for the one-byte probe. Bucket
    // policies can restrict class independently of the object's tiering eligibility.
    // Use a copy: a session default must not become persistent table metadata.
    let mut probe_params = storage_params.clone();
    set_s3_storage_class(&mut probe_params, storage_class);
    let dal = init_operator_with_policy_scope(&probe_params, EndpointPolicyScope::External)?;
    let verification_task = async move {
        // verify privilege to put
        let mut errors = Vec::new();
        if let Err(e) = dal.write(VERIFICATION_KEY, "V").await {
            errors.push(format!("Permission check for [Write] failed: {}", e));
        }

        // verify privilege to get
        if let Err(e) = dal.read_with(VERIFICATION_KEY).range(0..1).await {
            errors.push(format!("Permission check for [Read] failed: {}", e));
        }

        // verify privilege to stat
        if let Err(e) = dal.stat(VERIFICATION_KEY).await {
            errors.push(format!("Permission check for [Stat] failed: {}", e));
        }

        // verify privilege to list
        // Append "/" to the verification key to ensure we are listing the contents of the directory/prefix
        // rather than attempting to list a single object.
        // Like aws s3 express one, the list requires a end delimiter.
        if let Err(e) = dal.list(&format!("{}{}", VERIFICATION_KEY, "/")).await {
            errors.push(format!("Permission check for [List] failed: {}", e));
        }

        // verify privilege to delete (del something not exist)
        if let Err(e) = dal.delete(VERIFICATION_KEY_DEL).await {
            errors.push(format!("Permission check for [Delete] failed: {}", e));
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(ErrorCode::StorageOther(
                "Checking essential permissions for the external location failed.",
            )
            .add_message(errors.join("\n")))
        }
    };

    GlobalIORuntime::instance()
        .spawn(verification_task)
        .await
        .expect("join must succeed")
}
