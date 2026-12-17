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

use chrono_tz::Tz;
use databend_common_ast::ast::Expr as AExpr;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::TypeName;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Constant;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteDefaultExpr;
use databend_common_expression::Scalar;
use databend_common_expression::Symbol;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::date::string_to_date;
use databend_common_expression::types::timestamp::string_to_timestamp;
use databend_common_expression::types::timestamp_tz::string_to_timestamp_tz;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_io::datetime::parse_standard_timestamp;
use databend_common_io::prelude::BinaryDisplayFormat;
use databend_common_meta_app::principal::AutoIncrementKey;
use databend_meta_client::types::MetaId;
use jsonb::ParseOptions;
use log::warn;
use parking_lot::RwLock;

use crate::Metadata;
use crate::MetadataRef;
use crate::binder::AsyncFunctionDesc;
use crate::binder::wrap_cast;
use crate::planner::binder::BindContext;
use crate::planner::semantic::FullTypeCheckAdapter;
use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::TypeChecker;
use crate::plans::AsyncFunctionArgument;
use crate::plans::AsyncFunctionCall;
use crate::plans::ConstantExpr;
use crate::plans::ScalarExpr;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

/// Helper for binding scalar expression with `BindContext`.
pub struct DefaultExprBinder {
    // the table id of the auto increment column processed by the binder
    auto_increment_table_id: Option<MetaId>,
    bind_context: BindContext,
    ctx: Arc<dyn TableContext>,
    dialect: Dialect,
    name_resolution_ctx: NameResolutionContext,
    metadata: MetadataRef,

    rewriter: DefaultValueRewriter,
    func_ctx: FunctionContext,
}

fn get_nextval(s: &ScalarExpr) -> Option<AsyncFunctionCall> {
    match s {
        ScalarExpr::AsyncFunctionCall(c) => {
            if c.func_name == "nextval" {
                Some(c.clone())
            } else {
                None
            }
        }
        ScalarExpr::CastExpr(c) => get_nextval(&c.argument),
        _ => None,
    }
}

impl DefaultExprBinder {
    pub fn try_new(ctx: Arc<dyn TableContext>) -> Result<Self> {
        let settings = ctx.get_settings();
        let dialect = ctx.get_settings().get_sql_dialect().unwrap_or_default();
        let bind_context = BindContext::new();
        let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
        let metadata = Arc::new(RwLock::new(Metadata::default()));

        let func_ctx = ctx.get_function_context()?;
        let rewriter = DefaultValueRewriter::new();

        Ok(DefaultExprBinder {
            auto_increment_table_id: None,
            bind_context,
            ctx,
            dialect,
            name_resolution_ctx,
            metadata,
            rewriter,
            func_ctx,
        })
    }

    pub fn auto_increment_table_id(mut self, table_id: u64) -> Self {
        self.auto_increment_table_id = Some(table_id);
        self
    }

    fn evaluator(&self) -> Evaluator<'_> {
        Evaluator::new_constant(&self.func_ctx, &BUILTIN_FUNCTIONS)
    }

    pub fn parse_default_expr_to_string(
        &mut self,
        field: &TableField,
        ast: &AExpr,
    ) -> Result<(String, Option<ScalarExpr>, bool)> {
        let data_field: DataField = field.into();
        let (scalar_expr, data_type) = self.bind(ast)?;
        let evaluable = scalar_expr.is_compile_time_evaluable();
        let is_nextval = scalar_expr.contains_nextval();
        // The nextval can not work with other expressions.
        if !evaluable || (is_nextval && !matches!(scalar_expr, ScalarExpr::AsyncFunctionCall(_))) {
            return Err(ErrorCode::SemanticError(format!(
                "default value expression `{:#}` is invalid",
                ast
            )));
        }
        let dest_type = data_field.data_type();
        // The data type of nextval must be number or decimal.
        if is_nextval
            && !matches!(
                dest_type.remove_nullable(),
                DataType::Number(_) | DataType::Decimal(_)
            )
        {
            return Err(ErrorCode::SemanticError(format!(
                "default data type does not match data type for column {}",
                data_field.name()
            )));
        }

        let scalar_expr = if data_type != *dest_type {
            wrap_cast(&scalar_expr, dest_type)
        } else {
            scalar_expr
        };
        let expr = if is_nextval {
            scalar_expr.as_expr()?
        } else if scalar_expr.is_deterministic() {
            let expr = match scalar_expr.constant_value(&self.func_ctx) {
                Some((scalar, data_type)) => Constant {
                    span: scalar_expr.span(),
                    scalar,
                    data_type,
                }
                .into(),
                None => scalar_expr.as_expr()?,
            };
            expr
        } else {
            scalar_expr.as_expr()?
        };
        let text = expr.to_sql_string();
        let needs_evaluation = !is_nextval
            && !(scalar_expr.is_deterministic()
                && parse_stored_default(&text)
                    .is_ok_and(|ast| is_session_independent_literal(&ast, dest_type)));
        Ok((text, needs_evaluation.then_some(scalar_expr), is_nextval))
    }

    pub fn parse(&mut self, default_expr: &str) -> Result<AExpr> {
        let tokens = tokenize_sql(default_expr)?;
        let ast = parse_expr(&tokens, self.dialect)?;
        Ok(ast)
    }

    fn bind_impl(
        &mut self,
        ast: &AExpr,
        skip_sequence_check: bool,
    ) -> Result<(ScalarExpr, DataType)> {
        let adapter = FullTypeCheckAdapter::new(self.ctx.clone())?
            .with_forbid_udf(true)
            .with_skip_sequence_check(skip_sequence_check);
        let mut type_checker = TypeChecker::try_create_with_adapter(
            &mut self.bind_context,
            adapter,
            &self.name_resolution_ctx,
            self.metadata.clone(),
            &[],
        )?;
        let (scalar_expr, data_type) = *type_checker.resolve(ast)?;
        Ok((scalar_expr, data_type))
    }

    pub fn bind(&mut self, ast: &AExpr) -> Result<(ScalarExpr, DataType)> {
        self.bind_impl(ast, false)
    }

    pub fn parse_and_bind(&mut self, field: &DataField) -> Result<ScalarExpr> {
        if let Some(default_expr) = field.default_expr() {
            let ast = self.parse(default_expr).map_err(|e| {
                format!(
                    "fail to parse default expr `{}` (string length = {}) of field {}, {}",
                    default_expr,
                    default_expr.len(),
                    field.name(),
                    e
                )
            })?;
            self.bind_default(&ast, field.data_type())
        } else if let (Some(table_id), Some(auto_increment_expr)) =
            (&self.auto_increment_table_id, field.auto_increment_expr())
        {
            let auto_increment_key =
                AutoIncrementKey::new(*table_id, auto_increment_expr.column_id);

            Ok(ScalarExpr::AsyncFunctionCall(AsyncFunctionCall {
                span: None,
                func_name: "nextval".to_string(),
                display_name: "".to_string(),
                return_type: Box::new(field.data_type().clone()),
                arguments: vec![],
                func_arg: AsyncFunctionArgument::AutoIncrement {
                    key: auto_increment_key,
                    expr: auto_increment_expr.clone(),
                },
            }))
        } else {
            Ok(ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: Scalar::default_value(field.data_type()),
            }))
        }
    }

    fn bind_default(&mut self, ast: &AExpr, dest_type: &DataType) -> Result<ScalarExpr> {
        let (scalar_expr, data_type) = self.bind_impl(ast, true)?;
        if data_type != *dest_type {
            Ok(wrap_cast(&scalar_expr, dest_type))
        } else {
            Ok(scalar_expr)
        }
    }

    pub fn get_scalar(&mut self, field: &TableField) -> Result<Scalar> {
        let data_field: DataField = field.into();
        let scalar_expr = self.parse_and_bind(&data_field)?;
        self.eval_default(scalar_expr, field)
    }

    /// The value that a row which does not store `field`, a field of `schema`, reads: the
    /// initial default the schema keeps for the column, or else the default of the column.
    /// A row written now stores `get_scalar` instead.
    pub fn get_missing_scalar(
        &mut self,
        schema: &TableSchema,
        field: &TableField,
    ) -> Result<Scalar> {
        if let Some(value) = self.initial_default_value(schema, field) {
            return Ok(value);
        }
        self.get_scalar(field)
    }

    /// `get_missing_scalar` if every session reads the same value, or `None`. An initial
    /// default is kept only as such a literal. DDL stores a folded default as a literal, and
    /// a timestamp literal with an explicit offset since #21319. Other stored forms are not
    /// inspected: binding folds them in the session context, so their value cannot be shown
    /// to be the same.
    pub fn get_session_independent_missing_scalar(
        &mut self,
        schema: &TableSchema,
        field: &TableField,
    ) -> Result<Option<Scalar>> {
        if let Some(value) = self.initial_default_value(schema, field) {
            return Ok(Some(value));
        }
        let Some(default_expr) = field.default_expr() else {
            return Ok(None);
        };
        self.eval_session_independent_literal(&parse_stored_default(default_expr)?, field)
    }

    /// The value of the initial default of `field`, or `None` if the schema keeps none or it
    /// does not read as the type of `field`. Initial defaults are validated when kept and not
    /// checked again. One stops reading only after an older version changed the type of the
    /// column; the rows then read the default, as on that version.
    fn initial_default_value(
        &mut self,
        schema: &TableSchema,
        field: &TableField,
    ) -> Option<Scalar> {
        let literal = schema.initial_default(field.column_id)?;
        match parse_stored_default(literal).and_then(|ast| self.eval_literal(&ast, field)) {
            Ok(value) => Some(value),
            Err(err) => {
                warn!(
                    "ignoring initial default {literal} of column {} ({}) that does not read as {}: {err}",
                    field.name(),
                    field.column_id,
                    field.data_type()
                );
                None
            }
        }
    }

    fn eval_literal(&mut self, ast: &AExpr, field: &TableField) -> Result<Scalar> {
        let scalar_expr = self.bind_default(ast, &DataType::from(field.data_type()))?;
        self.eval_default(scalar_expr, field)
    }

    /// `eval_literal` if every session reads `ast` as the same value of `field`, or `None`.
    fn eval_session_independent_literal(
        &mut self,
        ast: &AExpr,
        field: &TableField,
    ) -> Result<Option<Scalar>> {
        if !is_session_independent_literal(ast, &DataType::from(field.data_type())) {
            return Ok(None);
        }
        self.eval_literal(ast, field).map(Some)
    }

    /// The literal to keep as the initial default of `new_field` for `value`, the value that
    /// the rows which lack the column read as `old_field`: one that every session reads as
    /// that value, converted to the type of `new_field` as the kept blocks are read, see
    /// `convert_kept_value`. `None` if there is no such literal; the rows are then rewritten.
    pub fn initial_default_literal(
        &mut self,
        old_field: &TableField,
        new_field: &TableField,
        value: &Scalar,
    ) -> Result<Option<String>> {
        let value = if old_field.data_type() == new_field.data_type() {
            value.clone()
        } else {
            match self.convert_kept_value(value.clone(), old_field, new_field) {
                Ok(value) => value,
                Err(_) => return Ok(None),
            }
        };
        let expr: Expr = Constant {
            span: None,
            scalar: value.clone(),
            data_type: DataType::from(new_field.data_type()),
        }
        .into();
        let literal = expr.to_sql_string();
        let read = parse_stored_default(&literal)
            .map(|ast| self.eval_session_independent_literal(&ast, new_field));
        Ok(matches!(read, Ok(Ok(Some(read))) if read == value).then_some(literal))
    }

    /// `value`, a value of `old_field`, as the value of `new_field` that the kept blocks read
    /// after a type change that keeps them: a string becomes a binary of its bytes, as its
    /// stored bytes are read as binary, whatever `binary_input_format` is, and a decimal keeps
    /// its value with more digits.
    fn convert_kept_value(
        &self,
        value: Scalar,
        old_field: &TableField,
        new_field: &TableField,
    ) -> Result<Scalar> {
        let expr: Expr = Constant {
            span: None,
            scalar: value,
            data_type: DataType::from(old_field.data_type()),
        }
        .into();
        let expr = check_cast(
            None,
            false,
            expr,
            &DataType::from(new_field.data_type()),
            &BUILTIN_FUNCTIONS,
        )?;
        let func_ctx = FunctionContext {
            binary_input_format: BinaryDisplayFormat::Utf8,
            ..self.func_ctx.clone()
        };
        match Evaluator::new_constant(&func_ctx, &BUILTIN_FUNCTIONS).run(&expr)? {
            databend_common_expression::Value::Scalar(value) => Ok(value),
            databend_common_expression::Value::Column(c) if c.len() == 1 => {
                Ok(unsafe { c.index_unchecked(0) }.to_owned())
            }
            _ => Err(ErrorCode::Internal("A converted constant is not a scalar")),
        }
    }

    /// The value of `expr`, the bound default of `field`, if it gives one value in a
    /// statement, as `now()` does, or `None` if it gives each row its own value, as `uuid()`
    /// does. See `is_statement_constant`.
    pub fn statement_constant_value(
        &mut self,
        expr: &ScalarExpr,
        field: &TableField,
    ) -> Result<Option<Scalar>> {
        is_statement_constant(expr)
            .then(|| self.eval_default(expr.clone(), field))
            .transpose()
    }

    fn eval_default(&mut self, mut scalar_expr: ScalarExpr, field: &TableField) -> Result<Scalar> {
        self.rewriter.visit(&mut scalar_expr)?;
        let expr = scalar_expr.as_expr_with(&|col| col.index.as_field_index())?;
        let result = self.evaluator().run(&expr)?;
        match result {
            databend_common_expression::Value::Scalar(s) => Ok(s),
            databend_common_expression::Value::Column(c) if c.len() == 1 => {
                let value = unsafe { c.index_unchecked(0) };
                Ok(value.to_owned())
            }
            _ => Err(ErrorCode::BadDataValueType(format!(
                "Invalid default value for column: {}, must be constant, but got: {}",
                field.name(),
                result
            ))),
        }
    }

    pub fn get_expr(
        &mut self,
        field: &DataField,
        schema: &DataSchema,
    ) -> Result<databend_common_expression::Expr> {
        let scalar_expr = self.parse_and_bind(field)?;

        scalar_expr.try_as_expr_with(&|col| schema.index_of(&col.index.to_string()))
    }

    pub fn prepare_default_values(
        &mut self,
        data_schema: &DataSchemaRef,
    ) -> Result<Vec<RemoteDefaultExpr>> {
        let mut values = Vec::with_capacity(data_schema.fields.len());
        for field in &data_schema.fields {
            let scalar_expr = self.parse_and_bind(field)?;
            let expr = if let Some(async_func) = get_nextval(&scalar_expr) {
                let name = match async_func.func_arg {
                    AsyncFunctionArgument::SequenceFunction(name) => name,
                    AsyncFunctionArgument::AutoIncrement { .. } => {
                        unreachable!("expect AsyncFunctionArgument::SequenceFunction")
                    }
                    AsyncFunctionArgument::DictGetFunction(_) => {
                        unreachable!("expect AsyncFunctionArgument::SequenceFunction")
                    }
                    AsyncFunctionArgument::Sleep | AsyncFunctionArgument::ReadFile(_) => {
                        unreachable!("expect AsyncFunctionArgument::SequenceFunction")
                    }
                };
                RemoteDefaultExpr::Sequence(name)
            } else {
                let expr = scalar_expr
                    .try_as_expr_with(&|col| data_schema.index_of(&col.index.to_string()))?;
                RemoteDefaultExpr::RemoteExpr(expr.as_remote_expr())
            };
            values.push(expr);
        }
        Ok(values)
    }

    pub fn split_async_default_exprs(
        &mut self,
        input_schema: DataSchemaRef,
        dest_schema: DataSchemaRef,
    ) -> Result<Option<(Vec<AsyncFunctionDesc>, DataSchemaRef, DataSchemaRef)>> {
        let mut async_func_descs = vec![];
        let mut async_fields = vec![];
        let mut async_fields_no_cast = vec![];

        let fn_check_auto_increment = |field: &DataField| {
            if input_schema.has_field(field.name()) {
                return false;
            }
            if let Some(default_expr) = field.default_expr() {
                if default_expr.contains("nextval(") {
                    return true;
                }
            }
            field.auto_increment_expr().is_some()
        };
        for f in dest_schema.fields().iter() {
            if !fn_check_auto_increment(f) {
                continue;
            }
            let scalar_expr = self.parse_and_bind(f)?;
            if let Some(async_func) = get_nextval(&scalar_expr) {
                async_func_descs.push(AsyncFunctionDesc {
                    func_name: async_func.func_name.clone(),
                    display_name: async_func.display_name.clone(),
                    // not used
                    output_column: Symbol::DUMMY_COLUMN,
                    arg_indices: vec![],
                    data_type: async_func.return_type.clone(),
                    func_arg: async_func.func_arg,
                });
                async_fields.push(f.clone());
                async_fields_no_cast.push(DataField::new(
                    f.name(),
                    DataType::Number(NumberDataType::UInt64),
                ));
            }
        }
        if async_func_descs.is_empty() {
            Ok(None)
        } else {
            let mut fields = input_schema.fields().clone();
            fields.extend_from_slice(&async_fields_no_cast);
            let schema_no_cast = Arc::new(DataSchema::new(fields));

            let mut fields = input_schema.fields().clone();
            fields.extend_from_slice(&async_fields);
            let schema = Arc::new(DataSchema::new(fields));
            Ok(Some((async_func_descs, schema, schema_no_cast)))
        }
    }
}

/// Treat deterministic expressions and query-clock functions as statement constants.
/// Per-row functions such as `uuid()` require a fill.
fn is_statement_constant(expr: &ScalarExpr) -> bool {
    match expr {
        ScalarExpr::CastExpr(cast) => is_statement_constant(&cast.argument),
        ScalarExpr::FunctionCall(call) => {
            let name = call.func_name.as_str();
            let clock = matches!(
                name,
                "now"
                    | "current_timestamp"
                    | "current_time"
                    | "age"
                    | "today"
                    | "yesterday"
                    | "tomorrow"
            );
            (clock
                || BUILTIN_FUNCTIONS
                    .get_property(name)
                    .is_none_or(|p| !p.non_deterministic))
                && call.arguments.iter().all(is_statement_constant)
        }
        _ => expr.is_deterministic(),
    }
}

/// Whether the rows that lack the column `field` read the value a row written now stores: the
/// column has no default, or a default literal that reads the same in every session.
pub fn is_session_independent_default(field: &TableField) -> bool {
    let Some(text) = field.default_expr() else {
        return true;
    };
    parse_stored_default(text)
        .is_ok_and(|ast| is_session_independent_literal(&ast, &DataType::from(field.data_type())))
}

/// Parses a stored default or initial default in one dialect for every session: DDL stores
/// literals in the form `Expr::to_sql_string` writes.
fn parse_stored_default(text: &str) -> Result<AExpr> {
    Ok(parse_expr(&tokenize_sql(text)?, Dialect::PostgreSQL)?)
}

/// Whether `expr`, a literal or an array, tuple or map of literals, is read as a value of
/// `data_type` without the session context. An array of numbers is also read as a vector.
fn is_session_independent_literal(expr: &AExpr, data_type: &DataType) -> bool {
    let data_type = data_type.remove_nullable_ref();
    match (expr, data_type) {
        (AExpr::Literal { value, .. }, _) => is_session_independent_value(value, data_type),
        (AExpr::Array { exprs, .. }, DataType::Array(inner)) => exprs
            .iter()
            .all(|expr| is_session_independent_literal(expr, inner)),
        (AExpr::Array { exprs, .. }, DataType::Vector(vector)) => {
            let inner = DataType::from(&vector.inner_data_type());
            exprs.len() as u64 == vector.dimension()
                && exprs
                    .iter()
                    .all(|expr| is_session_independent_literal(expr, &inner))
        }
        (AExpr::Tuple { exprs, .. }, DataType::Tuple(types)) => {
            exprs.len() == types.len()
                && (exprs.iter().zip(types))
                    .all(|(expr, ty)| is_session_independent_literal(expr, ty))
        }
        (AExpr::Map { kvs, .. }, DataType::Map(inner)) => match inner.as_ref() {
            DataType::Tuple(types) if types.len() == 2 => kvs.iter().all(|(key, value)| {
                is_session_independent_value(key, types[0].remove_nullable_ref())
                    && is_session_independent_literal(value, &types[1])
            }),
            _ => false,
        },
        // The form `Expr::to_sql_string` writes NaN and the infinities in, which no session
        // setting changes.
        (
            AExpr::Cast {
                expr, target_type, ..
            },
            DataType::Number(ty),
        ) if ty.is_float() => {
            matches!(target_type, TypeName::Float32 | TypeName::Float64)
                && matches!(
                    expr.as_ref(),
                    AExpr::Literal { value: Literal::String(text), .. }
                        if matches!(text.as_str(), "nan" | "inf" | "-inf")
                )
        }
        // The form `Expr::to_sql_string` writes a binary value in: the bytes as hex.
        (AExpr::FunctionCall { func, .. }, DataType::Binary) => {
            func.name.name.eq_ignore_ascii_case("from_hex")
                && !func.distinct
                && func.params.is_empty()
                && func.order_by.is_empty()
                && func.filter.is_none()
                && func.window.is_none()
                && func.lambda.is_none()
                && matches!(
                    func.args.as_slice(),
                    [AExpr::Literal { value: Literal::String(hex), .. }]
                        if hex.len() % 2 == 0 && hex.bytes().all(|b| b.is_ascii_hexdigit())
                )
        }
        _ => false,
    }
}

/// The casts of a literal that read the session context are left out: rounding a
/// fraction to an integer or to a smaller scale follows `rounding_mode`, text that the
/// standard date and timestamp parser rejects falls back to parsers that follow the
/// session settings, text that is not JSON becomes a variant by `disable_variant_check`,
/// and text becomes binary by `binary_input_format`. A timestamp without an offset is
/// read in the session time zone. The parser folds a negative number into its literal,
/// an integer into a decimal of scale 0.
fn is_session_independent_value(value: &Literal, data_type: &DataType) -> bool {
    let has_offset = |text: &str| {
        parse_standard_timestamp(text.as_bytes())
            .is_some_and(|parsed| parsed.is_ok_and(|ts| ts.provided_offset.is_some()))
    };
    // Any zone: the values accepted below do not depend on it.
    let tz = Tz::UTC;
    match (value, data_type) {
        (Literal::Null, _) => true,
        (Literal::Boolean(_), DataType::Boolean) => true,
        (Literal::UInt64(_), DataType::Number(_) | DataType::Decimal(_)) => true,
        (Literal::Float64(_), DataType::Number(ty)) => ty.is_float(),
        (Literal::Decimal256 { scale, .. }, DataType::Number(ty)) => ty.is_float() || *scale == 0,
        (Literal::Decimal256 { scale, .. }, DataType::Decimal(ty)) => *scale <= ty.scale(),
        (
            Literal::String(_),
            DataType::String
            | DataType::TimestampNtz
            | DataType::Interval
            | DataType::Bitmap
            | DataType::Geometry
            | DataType::Geography,
        ) => true,
        (Literal::String(text), DataType::Date) => string_to_date(text, &tz).is_ok(),
        (Literal::String(text), DataType::Variant) => ParseOptions::new()
            .parse_owned_jsonb(text.as_bytes())
            .is_ok(),
        (Literal::String(text), DataType::Timestamp) => {
            has_offset(text) && string_to_timestamp(text, &tz).is_ok()
        }
        (Literal::String(text), DataType::TimestampTz) => {
            has_offset(text) && string_to_timestamp_tz(text.as_bytes(), || &tz).is_ok()
        }
        _ => false,
    }
}

struct DefaultValueRewriter {}

impl DefaultValueRewriter {
    pub fn new() -> Self {
        Self {}
    }
}

impl<'a> VisitorMut<'a> for DefaultValueRewriter {
    fn visit(&mut self, expr: &'a mut ScalarExpr) -> Result<()> {
        if let ScalarExpr::AsyncFunctionCall(async_func) = &expr {
            if async_func.func_name == "nextval" {
                // Don't generate a new sequence next value,
                // because the default value is not used for new inserted values.
                *expr = ScalarExpr::ConstantExpr(ConstantExpr {
                    span: async_func.span,
                    value: Scalar::default_value(&async_func.return_type),
                });
            }
        }
        walk_expr_mut(self, expr)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_expr;
    use databend_common_ast::parser::tokenize_sql;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::is_session_independent_literal;

    // Whether a stored default text reads the same in every session: ADD COLUMN keeps no
    // initial default for such a default, and a write that lacks the column may still commit.
    // An initial default is kept only as such a text. The texts that read a session setting
    // are kept as well: DDL no longer stores them, but a table may still hold them. 05_0072
    // covers the array, map, vector, interval, bitmap, geo and JSON literals.
    #[test]
    fn test_session_independent_literals() {
        let int = DataType::Number(NumberDataType::Int32);
        let cases = [
            ("10", int.clone(), true),
            // Rounded by `rounding_mode`.
            ("1.5", int.clone(), false),
            ("1.5", DataType::Number(NumberDataType::Float64), true),
            ("'abc'", DataType::String, true),
            ("'2020-01-01'", DataType::Date, true),
            // Read in the session time zone.
            ("'2020-01-01 00:00:00'", DataType::Timestamp, false),
            ("'2020-01-01 00:00:00+08:00'", DataType::Timestamp, true),
            // Not JSON: NULL or an error by `disable_variant_check`.
            ("'abc'", DataType::Variant, false),
            // Decoded by `binary_input_format`.
            ("'abc'", DataType::Binary, false),
            // The form `Expr::to_sql_string` writes a binary value in.
            ("from_hex('ff00')", DataType::Binary, true),
            // The form `Expr::to_sql_string` writes NaN in.
            (
                "'nan'::Float64",
                DataType::Number(NumberDataType::Float64),
                true,
            ),
            ("'nan'::Float64", int.clone(), false),
            (
                "(1, 'a')",
                DataType::Tuple(vec![int, DataType::String]),
                true,
            ),
        ];
        for (text, data_type, expected) in cases {
            let ast = parse_expr(&tokenize_sql(text).unwrap(), Dialect::PostgreSQL).unwrap();
            assert_eq!(
                is_session_independent_literal(&ast, &data_type),
                expected,
                "{text} as {data_type}"
            );
        }
    }
}
