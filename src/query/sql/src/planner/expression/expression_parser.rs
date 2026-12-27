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

use databend_common_ast::ast::Expr as AExpr;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_cluster_key_exprs;
use databend_common_ast::parser::parse_comma_separated_exprs;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::Constant;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionCall;
use databend_common_expression::Scalar;
use databend_common_expression::Symbol;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::infer_table_schema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_storages_common_table_meta::table::ClusterType;
use databend_storages_common_table_meta::table::HILBERT_CLUSTER_DIMENSIONS;
use databend_storages_common_table_meta::table::cluster_type_from_options;
use derive_visitor::DriveMut;
use parking_lot::RwLock;

use crate::BaseTableColumn;
use crate::Binder;
use crate::ColumnBinding;
use crate::ColumnEntry;
use crate::IdentifierNormalizer;
use crate::Metadata;
use crate::MetadataRef;
use crate::StoredKeyNormalizer;
use crate::Visibility;
use crate::binder::ColumnBindingBuilder;
use crate::planner::binder::BindContext;
use crate::planner::semantic::FullTypeCheckAdapter;
use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::PersistedTypeCheckAdapter;
use crate::planner::semantic::TypeCheckAdapter;
use crate::planner::semantic::TypeChecker;

const TABLE_KEY_STRING_PREFIX_LEN: u64 = 8;

/// Parsed and bound cluster keys, encoded by their mutually exclusive layout.
#[derive(Clone, Debug)]
pub enum ClusterKeys {
    /// Ordinary lexicographic cluster keys.
    Linear(Vec<Expr<usize>>),
    /// Lexicographic keys containing one vector key at `vector_index`.
    Vector {
        keys: Vec<Expr<usize>>,
        vector_index: usize,
    },
    /// Dimensions used for Hilbert clustering and MBR statistics.
    Hilbert(Vec<Expr<usize>>),
}

impl ClusterKeys {
    pub fn into_keys(self) -> Vec<Expr<usize>> {
        match self {
            Self::Linear(keys) | Self::Vector { keys, .. } => keys,
            Self::Hilbert(dimensions) => dimensions,
        }
    }

    /// Return expressions persisted in `ClusterStatistics`.
    pub fn into_stats_keys(self) -> Vec<Expr<usize>> {
        match self {
            Self::Vector {
                mut keys,
                vector_index,
            } => {
                debug_assert!(vector_index < keys.len());
                keys.remove(vector_index);
                keys
            }
            Self::Linear(keys) => keys,
            Self::Hilbert(dimensions) => dimensions,
        }
    }

    pub fn is_hilbert(&self) -> bool {
        matches!(self, Self::Hilbert(_))
    }
}

fn normalize_key_expr(expr: Expr<usize>) -> Result<Expr<usize>> {
    let is_substr = matches!(
        &expr,
        Expr::FunctionCall(FunctionCall { function, .. })
            if function.signature.name == "substr"
    );
    if expr.data_type().remove_nullable() != DataType::String || is_substr {
        return Ok(expr);
    }

    local_fn!("substr").call(vec![
        expr,
        Constant {
            span: None,
            scalar: Scalar::Number(1i64.into()),
            data_type: DataType::Number(NumberDataType::Int64),
        }
        .into(),
        Constant {
            span: None,
            scalar: Scalar::Number(TABLE_KEY_STRING_PREFIX_LEN.into()),
            data_type: DataType::Number(NumberDataType::UInt64),
        }
        .into(),
    ])
}

/// Build a schema-backed context, preserving virtual expressions so CREATE and
/// schema-change revalidation resolve computed columns identically.
pub(crate) fn bind_context_from_schema(
    schema: &TableSchemaRef,
    metadata: &MetadataRef,
) -> BindContext {
    let mut bind_context = BindContext::new();
    for field in schema.fields() {
        let data_type = DataType::from(field.data_type());
        let column_index = metadata
            .write()
            .add_derived_column(field.name().clone(), data_type.clone());
        let virtual_expr = match field.computed_expr() {
            Some(ComputedExpr::Virtual(expr)) => Some(expr.clone()),
            Some(ComputedExpr::Stored(_)) | None => None,
        };
        bind_context.add_column_binding(
            ColumnBindingBuilder::new(
                field.name().clone(),
                column_index,
                Box::new(data_type),
                Visibility::Visible,
            )
            .virtual_expr(virtual_expr)
            .build(),
        );
    }
    bind_context
}

pub fn bind_table(table_meta: Arc<dyn Table>) -> Result<(BindContext, MetadataRef)> {
    let mut bind_context = BindContext::new();
    let metadata = Arc::new(RwLock::new(Metadata::default()));
    let table_index = metadata.write().add_table(
        CATALOG_DEFAULT.to_owned(),
        "default".to_string(),
        table_meta,
        None,
        false,
        false,
        None,
    );

    {
        let metadata = metadata.read();
        let table = metadata.table(table_index);
        for column in metadata.columns_by_table_index(table_index) {
            let column_binding = match column {
                ColumnEntry::BaseTableColumn(BaseTableColumn {
                    column_index,
                    column_name,
                    data_type,
                    path_indices,
                    virtual_expr,
                    ..
                }) => {
                    let visibility = if path_indices.is_some() {
                        Visibility::InVisible
                    } else {
                        Visibility::Visible
                    };
                    ColumnBindingBuilder::new(
                        column_name.clone(),
                        *column_index,
                        Box::new(data_type.into()),
                        visibility,
                    )
                    .database_name(Some("default".to_string()))
                    .table_name(Some(table.name().to_string()))
                    .table_index(Some(table.index()))
                    .virtual_expr(virtual_expr.clone())
                    .build()
                }
                _ => {
                    return Err(ErrorCode::Internal("Invalid column entry"));
                }
            };

            bind_context.add_column_binding(column_binding);
        }
    }
    Ok((bind_context, metadata))
}

pub fn parse_exprs(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    sql: &str,
) -> Result<Vec<Expr<ColumnBinding>>> {
    let sql_dialect = ctx.get_settings().get_sql_dialect().unwrap_or_default();
    let tokens = tokenize_sql(sql)?;
    let ast_exprs = parse_comma_separated_exprs(&tokens, sql_dialect)?;
    let names = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    // Also used for default expressions, which may legitimately depend on the
    // session (e.g. `DEFAULT current_user()`), so no context policy here.
    parse_ast_exprs_with_adapter(
        FullTypeCheckAdapter::new(ctx)?,
        table_meta,
        ast_exprs,
        &names,
    )
}

pub fn parse_exprs_to_field_index(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    sql: &str,
) -> Result<Vec<Expr<FieldIndex>>> {
    parse_exprs(ctx, table_meta, sql)?
        .into_iter()
        .map(|expr| expr.project_column_ref(|binding| Ok(binding.index.as_field_index())))
        .collect()
}

fn parse_ast_exprs_with_adapter<A: TypeCheckAdapter>(
    adapter: A,
    table_meta: Arc<dyn Table>,
    ast_exprs: Vec<AExpr>,
    names: &NameResolutionContext,
) -> Result<Vec<Expr<ColumnBinding>>> {
    let (mut bind_context, metadata) = bind_table(table_meta)?;
    let mut type_checker =
        TypeChecker::try_create_with_adapter(&mut bind_context, adapter, names, metadata, &[])?;

    ast_exprs
        .iter()
        .map(|ast| {
            let (scalar, _) = *type_checker.resolve(ast)?;
            scalar.as_expr()
        })
        .collect()
}

pub fn parse_to_filters(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    sql: &str,
) -> Result<Filters> {
    let schema = table_meta.schema();
    let sql_dialect = ctx.get_settings().get_sql_dialect().unwrap_or_default();
    let tokens = tokenize_sql(sql)?;
    let ast_exprs = parse_comma_separated_exprs(&tokens, sql_dialect)?;
    let names = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    // Storage-level filters drive pruning, so they must be context independent
    // and deterministic.
    let adapter = PersistedTypeCheckAdapter::new(&ctx.get_settings(), ctx.get_function_context()?)?;
    let exprs = parse_ast_exprs_with_adapter(adapter, table_meta, ast_exprs, &names)?
        .into_iter()
        .map(|expr| {
            if !expr.is_deterministic(&BUILTIN_FUNCTIONS) {
                return Err(ErrorCode::SemanticError(format!(
                    "filter expression `{}` is not deterministic",
                    expr.sql_display(),
                )));
            }
            Ok(expr
                .project_column_ref(|binding| {
                    Ok(schema
                        .field(binding.index.as_field_index())
                        .name()
                        .to_string())
                })?
                .as_remote_expr())
        })
        .collect::<Result<Vec<_>>>()?;

    if exprs.len() == 1 {
        let filter = exprs[0].clone();

        let inverted_filter = local_fn!("not").call(vec![filter.as_expr(&BUILTIN_FUNCTIONS)])?;

        Ok(Filters {
            filter,
            inverted_filter: inverted_filter.as_remote_expr(),
        })
    } else {
        Err(ErrorCode::BadDataValueType(format!(
            "Expected single expr, but got {}",
            exprs.len()
        )))
    }
}

/// Binds the `WHERE` of a maintenance statement on `table_meta`, such as `COMPACT WHERE`,
/// to filters that prune the segments of the table.
pub fn bind_selection_to_filters(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    selection: &AExpr,
) -> Result<Filters> {
    let schema = table_meta.schema();
    let names = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let adapter = FullTypeCheckAdapter::new(ctx)?;
    let mut exprs =
        parse_ast_exprs_with_adapter(adapter, table_meta, vec![selection.clone()], &names)?;
    let Some(expr) = exprs.pop() else {
        return Err(ErrorCode::Internal("the selection binds no expression"));
    };
    let filter =
        crate::executor::cast_expr_to_non_null_boolean(expr.project_column_ref(|binding| {
            Ok(schema
                .field(binding.index.as_field_index())
                .name()
                .to_string())
        })?)?;
    let inverted_filter = local_fn!("not").call(vec![filter.clone()])?;
    Ok(Filters {
        filter: filter.as_remote_expr(),
        inverted_filter: inverted_filter.as_remote_expr(),
    })
}

pub fn parse_computed_expr(
    ctx: Arc<dyn TableContext>,
    schema: DataSchemaRef,
    sql: &str,
) -> Result<Expr<ColumnBinding>> {
    let table_schema = infer_table_schema(&schema)?;
    let settings = ctx.get_settings();
    let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
    let sql_dialect = settings.get_sql_dialect()?;
    parse_computed_expr_with_table_schema(
        ctx,
        &table_schema,
        sql,
        &name_resolution_ctx,
        sql_dialect,
    )
}

fn parse_computed_expr_with_table_schema(
    ctx: Arc<dyn TableContext>,
    table_schema: &TableSchema,
    sql: &str,
    name_resolution_ctx: &NameResolutionContext,
    sql_dialect: Dialect,
) -> Result<Expr<ColumnBinding>> {
    let (mut bind_context, metadata) = bind_base_columns_from_schema(table_schema, true);
    let mut type_checker = TypeChecker::try_create(
        &mut bind_context,
        ctx,
        name_resolution_ctx,
        metadata,
        &[],
        false,
    )?;

    let tokens = tokenize_sql(sql)?;
    let mut asts = parse_comma_separated_exprs(&tokens, sql_dialect)?;
    if asts.len() != 1 {
        return Err(ErrorCode::BadDataValueType(format!(
            "Expected single expr, but got {}",
            asts.len()
        )));
    }
    let ast = asts.remove(0);
    let (scalar, _) = *type_checker.resolve(&ast)?;
    let expr = scalar.as_expr()?;
    Ok(expr)
}

pub fn parse_computed_field_index_expr(
    ctx: Arc<dyn TableContext>,
    schema: DataSchemaRef,
    sql: &str,
) -> Result<Expr<FieldIndex>> {
    parse_computed_expr(ctx, schema, sql)?
        .project_column_ref(|binding| Ok(binding.index.as_field_index()))
}

/// Parses a persisted computed-column expression directly against `table_schema`, preserving
/// named tuple fields and using the canonical persisted dialect regardless of reader session.
pub fn parse_computed_table_field_index_expr(
    ctx: Arc<dyn TableContext>,
    table_schema: &TableSchema,
    sql: &str,
) -> Result<Expr<FieldIndex>> {
    parse_computed_expr_with_table_schema(
        ctx,
        table_schema,
        sql,
        &NameResolutionContext::preserve_identifier_case(),
        Dialect::default(),
    )?
    .project_column_ref(|binding| Ok(binding.index.as_field_index()))
}

/// Whether a computed-column expression of `expr_type` satisfies a declared column `field_type`.
///
/// Permits exact matches and implicit top-level `T -> Nullable(T)` widening so DDL definitions
/// that omit `NOT NULL` (e.g. `has_id BOOLEAN AS (v['id'] IS NOT NULL) STORED`) do not reject
/// non-nullable expressions.
pub fn is_computed_column_type_compatible(expr_type: &DataType, field_type: &DataType) -> bool {
    expr_type == field_type || &expr_type.wrap_nullable() == field_type
}

fn bind_base_columns_from_schema(
    table_schema: &TableSchema,
    include_computed: bool,
) -> (BindContext, MetadataRef) {
    let mut bind_context = BindContext::new();
    let mut metadata = Metadata::default();
    for (index, field) in table_schema.fields().iter().enumerate() {
        if !include_computed && field.computed_expr().is_some() {
            continue;
        }
        let col_id = if include_computed {
            index as ColumnId
        } else {
            field.column_id
        };
        let column_index = metadata.add_base_table_column(
            field.name().clone(),
            field.data_type().clone(),
            0,
            None,
            col_id,
            None,
            None,
        );
        bind_context.add_column_binding(
            ColumnBindingBuilder::new(
                field.name().clone(),
                column_index,
                Box::new(DataType::from(field.data_type())),
                Visibility::Visible,
            )
            .build(),
        );
    }
    (bind_context, Arc::new(RwLock::new(metadata)))
}

pub fn parse_computed_expr_to_string(
    ctx: Arc<dyn TableContext>,
    table_schema: TableSchemaRef,
    field: &TableField,
    ast: &AExpr,
) -> Result<String> {
    // ALTER TABLE supplies the full schema; expose only base columns, matching CREATE TABLE.
    let (mut bind_context, metadata) = bind_base_columns_from_schema(&table_schema, false);
    let settings = ctx.get_settings();
    let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
    // Computed columns are persisted and re-evaluated in other sessions.
    let adapter = PersistedTypeCheckAdapter::new(&settings, ctx.get_function_context()?)?;
    let mut type_checker = TypeChecker::try_create_with_adapter(
        &mut bind_context,
        adapter,
        &name_resolution_ctx,
        metadata,
        &[],
    )?;

    let (scalar, data_type) = *type_checker.resolve(ast)?;
    if !scalar.evaluable() {
        return Err(ErrorCode::SemanticError(format!(
            "computed column expression `{:#}` is invalid",
            ast
        )));
    }
    let target_type = DataType::from(field.data_type());
    if !is_computed_column_type_compatible(&data_type, &target_type) {
        return Err(ErrorCode::SemanticError(format!(
            "expected computed column expression have type {}, but `{}` has type {}.",
            field.data_type(),
            ast,
            data_type,
        )));
    }
    let computed_expr = scalar.as_expr()?;
    if !computed_expr.is_deterministic(&BUILTIN_FUNCTIONS) {
        return Err(ErrorCode::SemanticError(format!(
            "computed column expression `{}` is not deterministic.",
            computed_expr.sql_display(),
        )));
    }
    let mut ast = ast.clone();
    let mut normalizer = IdentifierNormalizer::new(&name_resolution_ctx);
    ast.drive_mut(&mut normalizer);
    Ok(format!("{:#}", ast))
}

pub fn parse_cluster_keys(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    ast_exprs: Vec<AExpr>,
) -> Result<ClusterKeys> {
    let cluster_type = cluster_type_from_options(table_meta.options());
    if cluster_type == ClusterType::Hilbert && ast_exprs.len() != HILBERT_CLUSTER_DIMENSIONS {
        return Err(ErrorCode::InvalidClusterKeys(format!(
            "Hilbert clustering requires exactly {HILBERT_CLUSTER_DIMENSIONS} dimensions"
        )));
    }

    let mut vector_index = None;
    let keys = bind_normalized_key_exprs(ctx, table_meta, ast_exprs)?;
    for (index, key) in keys.iter().enumerate() {
        if !matches!(key.data_type().remove_nullable(), DataType::Vector(_)) {
            continue;
        }
        if cluster_type == ClusterType::Hilbert {
            return Err(ErrorCode::InvalidClusterKeys(
                "Hilbert clustering does not support vector dimensions",
            ));
        }
        if vector_index.replace(index).is_some() {
            return Err(ErrorCode::InvalidClusterKeys(
                "Only one vector column is supported in cluster by",
            ));
        }
    }

    match (cluster_type, vector_index) {
        (ClusterType::Hilbert, _) => Ok(ClusterKeys::Hilbert(keys)),
        (ClusterType::Linear, Some(vector_index)) => Ok(ClusterKeys::Vector { keys, vector_index }),
        (ClusterType::Linear, None) => Ok(ClusterKeys::Linear(keys)),
    }
}

/// Bind and normalize persisted partition or cluster key expressions.
pub fn bind_normalized_key_exprs(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    ast_exprs: Vec<AExpr>,
) -> Result<Vec<Expr<usize>>> {
    bind_key_exprs(ctx, table_meta, &ast_exprs, false, |key| key)
}

/// Session-dependent keys, only found in tables defined before PARTITION BY
/// rejected them, are `None`.
pub fn bind_partition_keys_for_pruning(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    ast_exprs: Vec<AExpr>,
) -> Result<Vec<Option<Expr<usize>>>> {
    bind_key_exprs(ctx, table_meta, &ast_exprs, true, |key| {
        Ok(key
            .ok()
            .filter(|key| key.is_context_independent(&BUILTIN_FUNCTIONS)))
    })
}

/// `on_key` decides what a key, or the error binding it, becomes in the result.
fn bind_key_exprs<T>(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    ast_exprs: &[AExpr],
    require_context_independent: bool,
    on_key: impl Fn(Result<Expr<usize>>) -> Result<T>,
) -> Result<Vec<T>> {
    let schema = table_meta.schema();
    let names = NameResolutionContext::preserve_identifier_case();
    // Runtime rebinding of already persisted keys: keep permissive so tables
    // created before the definition-time check stay readable and writable.
    let (mut bind_context, metadata) = bind_table(table_meta)?;
    let mut checker = TypeChecker::try_create_with_adapter(
        &mut bind_context,
        FullTypeCheckAdapter::new(ctx)?,
        &names,
        metadata,
        &[],
    )?;
    // Physical keys are evaluated on stored values, independently of roles and
    // SELECT WHERE authorization. Keep the permissive runtime adapter for old keys.
    checker.set_apply_masking_policy(false);
    checker.set_require_context_independent(require_context_independent);
    checker.set_binding_table_key(true);
    let mut bind = |ast: &AExpr| -> Result<Expr<usize>> {
        let (scalar, _) = *checker.resolve(ast)?;
        scalar
            .try_as_expr_with(&|col| schema.index_of(&col.column_name))
            .and_then(normalize_key_expr)
    };
    ast_exprs.iter().map(|ast| on_key(bind(ast))).collect()
}

/// Bind and normalize cluster-key SQL using the caller-provided name rules.
pub fn analyze_cluster_keys(
    ctx: Arc<dyn TableContext>,
    table_meta: Arc<dyn Table>,
    sql: &str,
    name_resolution_ctx: &NameResolutionContext,
) -> Result<(String, Vec<Expr<Symbol>>)> {
    let ast_exprs = parse_cluster_key_exprs(sql)?;
    let (mut bind_context, metadata) = bind_table(table_meta)?;
    let adapter = PersistedTypeCheckAdapter::new(&ctx.get_settings(), ctx.get_function_context()?)?;
    let mut type_checker = TypeChecker::try_create_with_adapter(
        &mut bind_context,
        adapter,
        name_resolution_ctx,
        metadata,
        &[],
    )?;
    type_checker.set_binding_table_key(true);

    let mut normalizer = StoredKeyNormalizer::new(name_resolution_ctx);
    let mut exprs = Vec::with_capacity(ast_exprs.len());
    let mut cluster_keys = Vec::with_capacity(ast_exprs.len());
    let mut vector_cluster_key_num = 0;
    for ast in &ast_exprs {
        let (scalar, _) = *type_checker.resolve(ast)?;
        if scalar.used_columns().len() != 1 || !scalar.evaluable() {
            return Err(ErrorCode::InvalidClusterKeys(format!(
                "Cluster by expression `{:#}` is invalid",
                ast
            )));
        }

        let expr = scalar.as_expr_with(&|col| col.index)?;
        if !expr.is_deterministic(&BUILTIN_FUNCTIONS) {
            return Err(ErrorCode::InvalidClusterKeys(format!(
                "Cluster by expression `{:#}` is not deterministic",
                ast
            )));
        }

        let data_type = expr.data_type();
        let (is_valid_type, is_vector_type) = Binder::valid_cluster_key_type(data_type);
        if !is_valid_type {
            return Err(ErrorCode::InvalidClusterKeys(format!(
                "Unsupported data type '{}' for cluster by expression `{:#}`",
                data_type, ast
            )));
        }
        if is_vector_type {
            vector_cluster_key_num += 1;
            if vector_cluster_key_num > 1 {
                return Err(ErrorCode::InvalidClusterKeys(
                    "Only one vector column is supported in cluster by",
                ));
            }
        }

        exprs.push(expr);

        let mut cluster_by = ast.clone();
        cluster_by.drive_mut(&mut normalizer);
        cluster_keys.push(format!("{:#}", cluster_by));
    }

    let cluster_by_str = format!("({})", cluster_keys.join(", "));
    Ok((cluster_by_str, exprs))
}

/// `expr`, over the fields of `table_schema`, with each virtual computed field replaced by its
/// expression, cast to the field type.
pub fn inline_virtual_computed_fields(
    ctx: Arc<dyn TableContext>,
    table_schema: &TableSchema,
    expr: Expr<FieldIndex>,
) -> Result<Expr<FieldIndex>> {
    struct Inliner<'a> {
        ctx: Arc<dyn TableContext>,
        table_schema: &'a TableSchema,
    }

    impl databend_common_expression::ExprVisitor<FieldIndex> for Inliner<'_> {
        type Error = ErrorCode;

        fn enter_column_ref(
            &mut self,
            column: &databend_common_expression::ColumnRef<FieldIndex>,
        ) -> Result<Option<Expr<FieldIndex>>> {
            let field = self.table_schema.field(column.id);
            let Some(ComputedExpr::Virtual(sql)) = field.computed_expr() else {
                return Ok(None);
            };
            let data_schema = Arc::new(databend_common_expression::DataSchema::from(
                self.table_schema,
            ));
            let expr = parse_computed_field_index_expr(self.ctx.clone(), data_schema, sql)?;
            let expr = databend_common_expression::type_check::check_cast(
                column.span,
                false,
                expr,
                &column.data_type,
                &BUILTIN_FUNCTIONS,
            )?;
            Ok(Some(
                databend_common_expression::visit_expr(&expr, self)?.unwrap_or(expr),
            ))
        }
    }

    Ok(
        databend_common_expression::visit_expr(&expr, &mut Inliner { ctx, table_schema })?
            .unwrap_or(expr),
    )
}

/// Re-validate a persisted TTL expression against `table_meta`'s current schema.
///
/// Used by schema-changing DDL to reject a target schema on which the stored
/// TTL can no longer be evaluated.
pub fn validate_stored_ttl_expr(
    ctx: Arc<dyn TableContext>,
    schema: TableSchemaRef,
    sql: &str,
) -> Result<()> {
    let ast = parse_expr(&tokenize_sql(sql)?, Dialect::default())?;
    super::ttl::bind_ttl_definition(
        ctx,
        &schema,
        &ast,
        &NameResolutionContext::preserve_identifier_case(),
    )?;
    Ok(())
}
