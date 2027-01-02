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

use std::clone::Share;
use std::str::FromStr;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID as AstColumnID;
use databend_common_ast::ast::ColumnMatchMode;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::CopyIntoTableOptions;
use databend_common_ast::ast::CopyIntoTableSource;
use databend_common_ast::ast::CopyIntoTableStmt;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FileLocation;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::LiteralStringOrVariable;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::TypeName;
use databend_common_ast::parser::parse_values;
use databend_common_ast::parser::tokenize_sql;
use databend_common_ast::visit::Walk;
use databend_common_catalog::plan::StageTableInfo;
use databend_common_catalog::plan::list_stage_files;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::StageAttachment;
use databend_common_catalog::table_context::TableContext;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::shrink_scalar;
use databend_common_expression::types::DataType;
use databend_common_meta_app::principal::COPY_MAX_FILES_PER_COMMIT;
use databend_common_meta_app::principal::EmptyFieldAs;
use databend_common_meta_app::principal::FileFormatOptionsReader;
use databend_common_meta_app::principal::FileFormatParams;
use databend_common_meta_app::principal::NullAs;
use databend_common_meta_app::principal::StageInfo;
use databend_common_settings::Settings;
use databend_common_storage::StageFilesInfo;
use databend_common_users::UserApiProvider;
use databend_storages_common_table_meta::table::OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH;
use databend_storages_common_table_meta::table::OPT_KEY_ENABLE_SCHEMA_EVOLUTION;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
use databend_storages_common_table_meta::table::StorageEngineKind;
use parking_lot::RwLock;

use crate::BindContext;
use crate::DefaultExprBinder;
use crate::Metadata;
use crate::NameResolutionContext;
use crate::binder::Binder;
use crate::binder::StagePathAccess;
use crate::binder::StageResolver;
use crate::binder::bind_query::MaxColumnPosition;
use crate::binder::parse_file_format;
use crate::binder::validate_stage_files_path_traversal;
use crate::planner::expression::ClusterKeys;
use crate::planner::expression::parse_cluster_keys;
use crate::plans::CopyIntoTableMode;
use crate::plans::CopyIntoTablePlan;
use crate::plans::Plan;
use crate::plans::ValidationMode;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_copy_into_table(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &CopyIntoTableStmt,
    ) -> Result<Plan> {
        match &stmt.src {
            CopyIntoTableSource::Location(location) => {
                let mut plan = self
                    .bind_copy_into_table_common(stmt, location, false)
                    .await?;

                // for copy from location, collect files explicitly
                plan.collect_files(self.ctx.as_ref()).await?;
                self.bind_copy_into_table_from_location(bind_context, plan)
                    .await
            }
            CopyIntoTableSource::Query {
                select_list,
                from,
                alias_name,
            } => {
                let mut max_column_position =
                    MaxColumnPosition::new(self.name_resolution_ctx.clone());
                for target in select_list.iter() {
                    if let SelectTarget::AliasedExpr { expr, .. } = target {
                        expr.walk(&mut max_column_position)?;
                    }
                }
                self.metadata.write().set_stage_column_references(
                    max_column_position.max_pos,
                    max_column_position.has_name_ref,
                );
                let plan = self.bind_copy_into_table_common(stmt, from, true).await?;

                let alias = alias_name.as_ref().map(|name| TableAlias {
                    name: name.clone(),
                    columns: vec![],
                    keep_database_name: false,
                });
                self.bind_copy_from_query_into_table(bind_context, plan, select_list, &alias)
                    .await
            }
        }
    }

    /// Bind `SORTED_BY_CLUSTER_KEY = TRUE` to the cluster key of the target table, and check
    /// that preserving the file order keeps the blocks written from one file non-overlapping.
    fn resolve_file_sort_keys(
        &self,
        table: &Arc<dyn Table>,
        sorted_by_cluster_key: bool,
        source_schema: &TableSchema,
        is_transform: bool,
        file_format_params: &FileFormatParams,
        enable_schema_evolution: bool,
    ) -> Result<Option<Vec<RemoteExpr<String>>>> {
        if !sorted_by_cluster_key {
            return Ok(None);
        }
        if is_transform {
            return Err(ErrorCode::BadArguments(
                "SORTED_BY_CLUSTER_KEY is not supported for COPY with a transform query",
            ));
        }
        if table.engine() != "FUSE" {
            return Err(ErrorCode::BadArguments(
                "SORTED_BY_CLUSTER_KEY requires a FUSE target table",
            ));
        }
        if table.options().contains_key(OPT_KEY_PARTITION_BY) {
            return Err(ErrorCode::BadArguments(
                "SORTED_BY_CLUSTER_KEY is not supported for tables with PARTITION BY",
            ));
        }
        let cluster_keys = match table.resolve_cluster_keys() {
            Some(ast_exprs) => parse_cluster_keys(self.ctx.clone(), table.clone(), ast_exprs)?,
            None => {
                return Err(ErrorCode::BadArguments(
                    "SORTED_BY_CLUSTER_KEY requires the target table to have a linear cluster key",
                ));
            }
        };
        let ClusterKeys::Linear(cluster_keys) = cluster_keys else {
            return Err(ErrorCode::BadArguments(
                "SORTED_BY_CLUSTER_KEY requires the target table to have a linear cluster key",
            ));
        };

        // Parquet keys are checked as the source reads them, before the NULL_IF and the
        // STRUCT to VARIANT conversions that later steps of the load apply.
        let parquet = match file_format_params {
            FileFormatParams::Parquet(fmt) => {
                if enable_schema_evolution || fmt.missing_field_as != NullAs::Error {
                    return Err(ErrorCode::BadArguments(
                        "SORTED_BY_CLUSTER_KEY does not support Parquet files with MISSING_FIELD_AS other than ERROR, or with schema evolution, for now",
                    ));
                }
                if !fmt.null_if.is_empty() {
                    return Err(ErrorCode::BadArguments(
                        "SORTED_BY_CLUSTER_KEY does not support Parquet files with NULL_IF, for now",
                    ));
                }
                true
            }
            _ => false,
        };

        let table_schema = table.schema();
        let mut remote_keys = Vec::with_capacity(cluster_keys.len());
        for key in cluster_keys {
            let key = key.project_column_ref(|index| {
                let field = table_schema.field(*index);
                let name = field.name();
                if source_schema.field_with_name(name).is_err() {
                    return Err(ErrorCode::BadArguments(format!(
                        "SORTED_BY_CLUSTER_KEY requires the cluster key columns to be loaded from the files, but `{name}` is not"
                    )));
                }
                if parquet && field.data_type().remove_nullable() == TableDataType::Variant {
                    return Err(ErrorCode::BadArguments(format!(
                        "SORTED_BY_CLUSTER_KEY does not support VARIANT cluster key columns in Parquet files, such as `{name}`, for now"
                    )));
                }
                Ok(name.to_string())
            })?;
            remote_keys.push(key.as_remote_expr());
        }
        Ok(Some(remote_keys))
    }

    pub(crate) fn resolve_copy_pattern(
        ctx: Arc<dyn TableContext>,
        pattern: &LiteralStringOrVariable,
    ) -> Result<String> {
        match pattern {
            LiteralStringOrVariable::Literal(s) => Ok(s.clone()),
            LiteralStringOrVariable::Variable(var_name) => {
                let var_value = ctx.get_variable(var_name).unwrap_or(Scalar::Null);
                let var_value = shrink_scalar(var_value);
                if let Scalar::String(s) = var_value {
                    Ok(s)
                } else {
                    Err(ErrorCode::BadArguments(format!(
                        "invalid pattern expr: {var_value}"
                    )))
                }
            }
        }
    }

    async fn bind_copy_into_table_common(
        &mut self,
        stmt: &CopyIntoTableStmt,
        location: &FileLocation,
        is_transform: bool,
    ) -> Result<CopyIntoTablePlan> {
        let (catalog_name, database_name, table_name) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        let catalog = self.ctx.get_catalog(&catalog_name).await?;
        let catalog_info = catalog.info();
        let table = self
            .ctx
            .get_table(&catalog_name, &database_name, &table_name)
            .await?;
        let dedup_full_path = table
            .get_table_info()
            .get_option(OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH, false);

        let engine_kind = StorageEngineKind::from_engine(table.engine());
        let enable_schema_evolution = table
            .get_table_info()
            .get_option(OPT_KEY_ENABLE_SCHEMA_EVOLUTION, false)
            || (engine_kind == StorageEngineKind::Iceberg
                && stmt.options.schema_evolution.is_some());

        // FUSE and Iceberg tables persist load history to skip files loaded before; other
        // engines (e.g. Paimon) require explicit `FORCE = TRUE`.
        if !engine_kind.supports_copy_load_history() {
            if !stmt.options.force {
                return Err(ErrorCode::BadArguments(format!(
                    "COPY INTO table {database_name}.{table_name} with engine {} requires FORCE = TRUE, because the engine does not keep load history to skip files that were loaded before",
                    table.engine()
                )));
            }
            if enable_schema_evolution {
                return Err(ErrorCode::BadArguments(format!(
                    "COPY INTO table {database_name}.{table_name} with engine {} does not support schema evolution",
                    table.engine()
                )));
            }
        }

        let validation_mode = ValidationMode::from_str(stmt.options.validation_mode.as_str())
            .map_err(ErrorCode::SyntaxException)?;

        let file_format = if stmt.file_format.is_empty() {
            None
        } else {
            Some(self.try_resolve_file_format(&stmt.file_format).await?)
        };
        let (stage_info, path) = StageResolver::from_table_context(
            self.ctx.clone(),
            UserApiProvider::instance(),
            GlobalConfig::instance().storage.allow_insecure,
        )?
        .resolve_data_file_location(location, StagePathAccess::Read, file_format)
        .await?;
        let mut options = stmt.options.clone();
        stage_info
            .file_format_params
            .check_copy_options(&mut options)?;

        if engine_kind.has_copy_files_per_commit_limit()
            && !(stmt.options.purge && stmt.options.force)
            && stmt.options.max_files > COPY_MAX_FILES_PER_COMMIT
        {
            return Err(ErrorCode::InvalidArgument(format!(
                "max_files {} is too large, max_files should be less than {COPY_MAX_FILES_PER_COMMIT}",
                stmt.options.max_files
            )));
        }
        let pattern = match &stmt.pattern {
            None => None,
            Some(pattern) => Some(Self::resolve_copy_pattern(self.ctx.clone(), pattern)?),
        };

        let files_info = StageFilesInfo {
            path,
            files: stmt.files.clone(),
            pattern,
        };
        validate_stage_files_path_traversal(
            self.ctx.get_settings().as_ref(),
            &files_info.path,
            files_info.files.as_deref(),
            false,
        )?;

        let dest_entity_name = format!("{database_name}.{table_name}");
        let required_values_table_schema = match &stmt.dst_columns {
            Some(cols) => self.schema_project(&table.schema(), cols, &dest_entity_name)?,
            None => self.schema_project(&table.schema(), &[], &dest_entity_name)?,
        };

        let required_values_schema: DataSchemaRef =
            Arc::new(required_values_table_schema.clone().into());

        let file_sort_keys = self.resolve_file_sort_keys(
            &table,
            stmt.options.sorted_by_cluster_key,
            &required_values_table_schema,
            is_transform,
            &stage_info.file_format_params,
            enable_schema_evolution,
        )?;

        let default_values = if stage_info.file_format_params.need_field_default() {
            Some(
                DefaultExprBinder::try_new(self.ctx.clone())?
                    .prepare_default_values(&required_values_schema)?,
            )
        } else {
            None
        };

        Ok(CopyIntoTablePlan {
            catalog_info,
            database_name,
            table_name,
            validation_mode,
            is_transform,
            dedup_full_path,
            enable_schema_evolution,
            path_prefix: None,
            no_file_to_copy: false,
            from_stage_attachment: false,
            stage_table_info: StageTableInfo {
                schema: required_values_table_schema,
                files_info,
                stage_info,
                is_select: false,
                default_exprs: default_values,
                copy_into_table_options: stmt.options.clone(),
                is_variant: false,
                file_sort_keys,
                ..Default::default()
            },
            values_consts: vec![],
            required_source_schema: required_values_schema.clone(),
            required_values_schema,
            write_mode: CopyIntoTableMode::Copy,
            query: None,
            enable_distributed: false,
            files_collected: false,
        })
    }

    /// Bind COPY INFO <table> FROM <stage_location>
    #[async_backtrace::framed]
    async fn bind_copy_into_table_from_location(
        &mut self,
        bind_ctx: &mut BindContext,
        plan: CopyIntoTablePlan,
    ) -> Result<Plan> {
        let use_query = !plan.enable_schema_evolution
            && matches!(&plan.stage_table_info.stage_info.file_format_params,
            FileFormatParams::Parquet(fmt) if fmt.missing_field_as == NullAs::Error);

        if use_query {
            let mut select_list = Vec::with_capacity(plan.required_source_schema.num_fields());
            let case_sensitive = plan
                .stage_table_info
                .copy_into_table_options
                .column_match_mode
                == Some(ColumnMatchMode::CaseSensitive);
            for dest_field in plan.required_source_schema.fields().iter() {
                let column = Expr::ColumnRef {
                    span: None,
                    column: ColumnRef {
                        database: None,
                        table: None,
                        column: AstColumnID::Name(if case_sensitive {
                            Identifier::from_name_with_quoted(
                                None,
                                dest_field.name().to_string(),
                                Some('"'),
                            )
                        } else {
                            Identifier::from_name(None, dest_field.name().to_lowercase())
                        }),
                    },
                };
                // cast types to variant, a nested column keeps its STRUCT member names
                // (see `TypeChecker::resolve_cast_to_variant`)
                let expr = if dest_field.data_type().remove_nullable() == DataType::Variant {
                    Expr::Cast {
                        span: None,
                        expr: Box::new(column),
                        target_type: TypeName::Variant,
                        pg_style: false,
                    }
                } else {
                    column
                };
                select_list.push(SelectTarget::AliasedExpr {
                    expr: Box::new(expr),
                    alias: Some(Identifier::from_name(
                        Span::None,
                        dest_field.name().to_string(),
                    )),
                });
            }

            self.bind_copy_from_query_into_table(bind_ctx, plan, &select_list, &None)
                .await
        } else {
            Ok(Plan::CopyIntoTable(Box::new(plan)))
        }
    }

    #[async_backtrace::framed]
    pub(crate) async fn bind_attachment(
        &mut self,
        attachment: StageAttachment,
    ) -> Result<(StageInfo, StageFilesInfo, CopyIntoTableOptions)> {
        let file_format = if let Some(ref options) = attachment.file_format_options {
            let mut params = parse_file_format(FileFormatOptionsReader::from_map(options.clone()))?;
            if let FileFormatParams::Csv(fmt) = &mut params {
                // TODO: remove this after 1. the old server is no longer supported 2. Driver add the option "EmptyFieldAs=FieldDefault"
                // CSV attachment is mainly used in Drivers for insert.
                // In the future, client should use EmptyFieldAs=STRING or FieldDefault to distinguish NULL and empty string.
                // However, old server does not support `empty_field_as`, so client can not add the option directly at now.
                // So we will get empty_field_as = NULL, which will raise error if there is empty string for non-nullable string field.
                if fmt.empty_field_as == EmptyFieldAs::Null {
                    fmt.empty_field_as = EmptyFieldAs::FieldDefault;
                }
            }
            Some(params)
        } else {
            None
        };
        let (stage_info, path) = StageResolver::from_table_context(
            self.ctx.clone(),
            UserApiProvider::instance(),
            GlobalConfig::instance().storage.allow_insecure,
        )?
        .resolve_data_stage_location(
            &attachment.location[1..],
            StagePathAccess::Read,
            file_format,
        )
        .await?;
        let mut copy_options = CopyIntoTableOptions::default();
        if let Some(ref options) = attachment.copy_options {
            copy_options.apply(options, true)?;
        }
        copy_options.force = true;
        stage_info
            .file_format_params
            .check_copy_options(&mut copy_options)?;

        let files_info = StageFilesInfo {
            path,
            files: None,
            pattern: None,
        };
        validate_stage_files_path_traversal(
            self.ctx.get_settings().as_ref(),
            &files_info.path,
            files_info.files.as_deref(),
            false,
        )?;
        Ok((stage_info, files_info, copy_options))
    }

    /// Bind COPY INFO <table> FROM <location>
    /// called by bind_insert
    #[allow(clippy::too_many_arguments)]
    #[async_backtrace::framed]
    pub(crate) async fn bind_copy_from_attachment(
        &mut self,
        bind_context: &mut BindContext,
        attachment: StageAttachment,
        catalog_name: String,
        database_name: String,
        table_name: String,
        required_values_schema: TableSchemaRef,
        values_str: &str,
        write_mode: CopyIntoTableMode,
    ) -> Result<Plan> {
        let expr_or_placeholders = if values_str.is_empty() {
            None
        } else {
            Some(self.parse_values_str(values_str).await?)
        };

        let (stage_info, files_info, options) = self.bind_attachment(attachment).await?;
        self.bind_copy_from_upload(
            bind_context,
            catalog_name,
            database_name,
            table_name,
            required_values_schema,
            expr_or_placeholders,
            stage_info,
            files_info,
            options,
            write_mode,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    #[async_backtrace::framed]
    pub(crate) async fn bind_copy_from_upload(
        &mut self,
        bind_context: &mut BindContext,
        catalog_name: String,
        database_name: String,
        table_name: String,
        required_values_schema: TableSchemaRef,
        expr_or_placeholders: Option<Vec<Expr>>,
        stage_info: StageInfo,
        files_info: StageFilesInfo,
        copy_into_table_options: CopyIntoTableOptions,
        write_mode: CopyIntoTableMode,
        from_stage_attachment: bool,
    ) -> Result<Plan> {
        let catalog = self.ctx.get_catalog(&catalog_name).await?;
        let catalog_info = catalog.info();
        let settings = self.ctx.get_settings();
        let (required_source_schema, values_consts) = if let Some(exprs) = expr_or_placeholders {
            self.prepared_values(exprs, &required_values_schema, settings.clone())
                .await?
        } else {
            (required_values_schema.clone(), vec![])
        };

        // list the files to be copied in binding phase
        // note that, this method(`bind_copy_from_attachment`) are used by
        // - bind_insert (insert from attachment)
        // - bind_replace only (replace from attachment),
        // currently, they do NOT enforce the deduplication detection rules,
        // as the vanilla Copy-Into does.
        // thus, we do not care about the "duplicated_files_detected", just set it to empty vector.
        let thread_num = settings.get_max_threads()? as usize;
        let files_to_copy = list_stage_files(&stage_info, &files_info, thread_num, None).await?;
        let duplicated_files_detected = vec![];

        let required_values_schema = Arc::new(DataSchema::from(required_values_schema));
        let default_values = DefaultExprBinder::try_new(self.ctx.clone())?
            .prepare_default_values(&required_values_schema)?;

        let plan = CopyIntoTablePlan {
            catalog_info,
            database_name,
            table_name,
            no_file_to_copy: false,
            from_stage_attachment,
            required_source_schema: Arc::new(DataSchema::from(&required_source_schema)),
            required_values_schema,
            dedup_full_path: false,
            path_prefix: None,
            values_consts,
            stage_table_info: StageTableInfo {
                schema: required_source_schema,
                files_info,
                stage_info,
                files_to_copy: Some(files_to_copy),
                duplicated_files_detected,
                is_select: false,
                default_exprs: Some(default_values),
                copy_into_table_options,
                is_variant: false,
                ..Default::default()
            },
            write_mode,
            query: None,
            validation_mode: ValidationMode::None,

            enable_distributed: false,
            is_transform: false,
            files_collected: true,
            enable_schema_evolution: false,
        };

        self.bind_copy_into_table_from_location(bind_context, plan)
            .await
    }

    /// Bind COPY INTO <table> FROM <query>
    #[async_backtrace::framed]
    async fn bind_copy_from_query_into_table(
        &mut self,
        bind_context: &mut BindContext,
        mut plan: CopyIntoTablePlan,
        select_list: &[SelectTarget],
        alias: &Option<TableAlias>,
    ) -> Result<Plan> {
        plan.collect_files(self.ctx.as_ref()).await?;
        if plan.no_file_to_copy {
            return Ok(Plan::CopyIntoTable(Box::new(plan)));
        }

        let table_ctx = self.ctx.clone();
        let (s_expr, mut from_context) = self
            .bind_stage_table(
                table_ctx,
                bind_context,
                plan.stage_table_info.stage_info.clone(),
                plan.stage_table_info.files_info.clone(),
                alias,
                plan.stage_table_info.files_to_copy.clone(),
                Some(
                    plan.stage_table_info
                        .copy_into_table_options
                        .on_error
                        .clone(),
                ),
            )
            .await?;

        // Generate an analyzed select list with from context
        let ast_pool = self.ast_pool.share();
        let select_list = self.normalize_select_list(&ast_pool, &mut from_context, select_list)?;

        for item in select_list.items.iter() {
            if !self.check_allowed_scalar_expr_with_subquery_for_copy_table(&item.scalar)? {
                // in fact, if there is a join, we will stop in `check_transform_query()`
                return Err(ErrorCode::SemanticError(
                    "copy into <table> can't contain aggregate|flatten|window functions"
                        .to_string(),
                ));
            };
        }
        let select_info = self.analyze_projection(&from_context, &select_list)?;

        if select_info.column_count() != plan.required_source_schema.num_fields() {
            return Err(ErrorCode::BadArguments(format!(
                "Number of columns in select list ({}) does not match that of the corresponding table ({})",
                select_info.column_count(),
                plan.required_source_schema.num_fields(),
            )));
        }

        let mut s_expr = self.bind_projection(&mut from_context, select_info, s_expr)?;

        // rewrite async function and udf
        s_expr = self.rewrite_udf(&mut from_context, s_expr)?;
        s_expr = self.add_bound_columns_into_expr(&mut from_context, s_expr)?;

        let mut output_context = BindContext::new();
        output_context.binding_depth = from_context.depth();
        output_context.parent = from_context.parent;
        output_context.columns = from_context.columns;

        plan.query = Some(Box::new(Plan::Query {
            s_expr: Box::new(s_expr.into()),
            metadata: self.metadata.clone(),
            bind_context: Box::new(output_context),
            rewrite_kind: None,
            ignore_result: false,
            formatted_ast: None,
        }));

        Ok(Plan::CopyIntoTable(Box::new(plan)))
    }

    pub(crate) async fn parse_values_str(&self, values_str: &str) -> Result<Vec<Expr>> {
        let settings = self.ctx.get_settings();
        let sql_dialect = settings.get_sql_dialect()?;
        let tokens = tokenize_sql(values_str)?;
        let values = parse_values(&tokens, sql_dialect)?;
        Ok(values)
    }

    #[async_backtrace::framed]
    pub(crate) async fn prepared_values(
        &self,
        expr_or_placeholders: Vec<Expr>,
        source_schema: &TableSchemaRef,
        settings: Arc<Settings>,
    ) -> Result<(TableSchemaRef, Vec<Scalar>)> {
        if source_schema.num_fields() != expr_or_placeholders.len() {
            return Err(ErrorCode::SemanticError(format!(
                "need {} fields in values, got only {}",
                source_schema.num_fields(),
                expr_or_placeholders.len()
            )));
        }

        let mut attachment_fields = vec![];
        let mut const_fields = vec![];
        let mut exprs = vec![];
        for (i, eo) in expr_or_placeholders.into_iter().enumerate() {
            match eo {
                Expr::Placeholder { .. } => {
                    attachment_fields.push(source_schema.fields()[i].clone());
                }
                e => {
                    exprs.push(e);
                    const_fields.push(DataField::from(&source_schema.fields()[i]));
                }
            }
        }
        let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
        let mut bind_context = BindContext::new();
        let metadata = Arc::new(RwLock::new(Metadata::default()));
        let const_schema = Arc::new(DataSchema::new(const_fields));
        let const_values = bind_context
            .exprs_to_scalar(
                &exprs,
                &const_schema,
                self.ctx.clone(),
                &name_resolution_ctx,
                metadata,
            )
            .await?;
        Ok((Arc::new(TableSchema::new(attachment_fields)), const_values))
    }
}
