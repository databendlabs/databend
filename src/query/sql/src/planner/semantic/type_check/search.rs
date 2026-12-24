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
use std::str::FromStr;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall as ASTFunctionCall;
use databend_common_ast::ast::Identifier;
use databend_common_catalog::plan::InternalColumn;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::plan::InvertedIndexInfo;
use databend_common_catalog::plan::InvertedIndexOption;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::SEARCH_MATCHED_COL_NAME;
use databend_common_expression::SEARCH_SCORE_COL_NAME;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::GENERAL_SEARCH_FUNCTIONS;
use databend_common_meta_app::schema::TableIndexType;
use itertools::Itertools;
use tantivy_query_grammar::UserInputAst;
use tantivy_query_grammar::UserInputLeaf;
use tantivy_query_grammar::parse_query_lenient;
use unicase::Ascii;

use super::CoreDisplayExprArgs;
use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::TypeChecker;
use crate::binder::ExprContext;
use crate::binder::InternalColumnBinding;
use crate::plans::BoundColumnRef;
use crate::plans::ConstantExpr;
use crate::plans::ScalarExpr;

pub(super) enum CoreSearchFunction {
    Score,
    Match { args: CoreDisplayExprArgs },
    Query { args: CoreDisplayExprArgs },
}

impl CoreSearchFunction {
    /// The argument expressions of the function.
    pub(super) fn args(&self) -> impl Iterator<Item = CoreExprId> + '_ {
        let args = match self {
            CoreSearchFunction::Score => None,
            CoreSearchFunction::Match { args } | CoreSearchFunction::Query { args } => Some(args),
        };
        args.into_iter().flatten().map(|(_, arg)| *arg)
    }
}

impl<'a> CoreExprArena<'a> {
    pub(super) fn try_lower_search(
        &mut self,
        span: Span,
        func_name: &str,
        func: &'a ASTFunctionCall,
    ) -> Result<Option<CoreExprId>> {
        let func_name = Ascii::new(func_name);
        let Some(func_name) = GENERAL_SEARCH_FUNCTIONS
            .iter()
            .cloned()
            .find(|name| *name == func_name)
            .map(Ascii::into_inner)
        else {
            return Ok(None);
        };

        let function = match func_name {
            "score" => {
                if !func.args.is_empty() {
                    return Err(ErrorCode::SemanticError(format!(
                        "invalid arguments for search function, score expects 0 argument, but got {}",
                        func.args.len()
                    ))
                    .set_span(span));
                }
                CoreSearchFunction::Score
            }
            "match" => CoreSearchFunction::Match {
                args: self.lower_display_expr_args(&func.args)?,
            },
            "query" => CoreSearchFunction::Query {
                args: self.lower_display_expr_args(&func.args)?,
            },
            _ => {
                return Err(ErrorCode::Internal(format!(
                    "search function {func_name} should have been classified before lowering",
                )));
            }
        };
        Ok(Some(
            self.alloc(CoreExpr::SearchFunction { span, function }),
        ))
    }
}

impl<'a, A> TypeChecker<'a, A>
where A: super::TypeCheckAdapter
{
    pub(super) fn resolve_core_search_function(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        function: &CoreSearchFunction,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        match function {
            CoreSearchFunction::Score => self.resolve_core_score_search_function(span),
            CoreSearchFunction::Match { args } => {
                self.resolve_core_match_search_function(arena, span, args)
            }
            CoreSearchFunction::Query { args } => {
                self.resolve_core_query_search_function(arena, span, args)
            }
        }
    }

    fn resolve_core_score_search_function(
        &mut self,
        span: Span,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let internal_column =
            InternalColumn::new(SEARCH_SCORE_COL_NAME, InternalColumnType::SearchScore);

        let internal_column_binding = InternalColumnBinding {
            database_name: None,
            table_name: None,
            internal_column,
        };
        let column = self.bind_context.add_internal_column_binding(
            &internal_column_binding,
            self.metadata.clone(),
            None,
            false,
        )?;

        let scalar_expr = ScalarExpr::BoundColumnRef(BoundColumnRef { span, column });
        let data_type = DataType::Number(NumberDataType::Float32);
        Ok(Box::new((scalar_expr, data_type)))
    }

    /// Resolve match search function.
    /// The first argument is the field or fields to match against,
    /// multiple fields can have a optional per-field boosting that
    /// gives preferential weight to fields being searched in.
    /// For example: title^5, content^1.2
    /// The second argument is the query text without query syntax.
    fn resolve_core_match_search_function(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        args: &CoreDisplayExprArgs,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        if !matches!(self.bind_context.expr_context, ExprContext::WhereClause) {
            return Err(ErrorCode::SemanticError(
                "search function match can only be used in where clause".to_string(),
            )
            .set_span(span));
        }

        // The optional third argument is additional configuration option.
        if args.len() != 2 && args.len() != 3 {
            return Err(ErrorCode::SemanticError(format!(
                "invalid arguments for search function, match expects 2 or 3 arguments, but got {}",
                args.len()
            ))
            .set_span(span));
        }

        let (_field_display, field_arg) = &args[0];
        let (query_display, query_arg) = &args[1];
        let option_arg = if args.len() == 3 {
            let (display, arg) = &args[2];
            let deref!((scalar, _)) = self.resolve_core(arena, *arg)?;
            Some((display.as_str(), scalar))
        } else {
            None
        };

        let deref!((mut field_scalar, _)) = self.resolve_core(arena, *field_arg)?;
        let was_col_cast = is_column_nullability_cast(&field_scalar);
        self.try_rewrite_stored_columns(&mut field_scalar, true)?;
        if !was_col_cast && is_column_nullability_cast(&field_scalar) {
            let ScalarExpr::CastExpr(cast) = field_scalar else {
                unreachable!();
            };
            field_scalar = *cast.argument;
        }
        let column_refs = match field_scalar {
            // single field without boost
            ScalarExpr::BoundColumnRef(column_ref) => {
                vec![(column_ref, None)]
            }
            // constant multiple fields with boosts
            ScalarExpr::ConstantExpr(constant_expr) => {
                let Some(constant_field) = constant_expr.value.as_string() else {
                    return Err(ErrorCode::SemanticError(format!(
                        "invalid arguments for search function, field must be a column or constant string, but got {}",
                        constant_expr.value
                    ))
                    .set_span(constant_expr.span));
                };

                // fields are separated by commas and boost is separated by ^
                let field_strs: Vec<&str> = constant_field.split(',').collect();
                let mut column_refs = Vec::with_capacity(field_strs.len());
                for field_str in field_strs {
                    let field_boosts: Vec<&str> = field_str.split('^').collect();
                    if field_boosts.len() > 2 {
                        return Err(ErrorCode::SemanticError(format!(
                            "invalid arguments for search function, field string must have only one boost, but got {}",
                            constant_field
                        ))
                        .set_span(constant_expr.span));
                    }
                    let column_ref = self.resolve_search_column_by_name(
                        constant_expr.span,
                        field_boosts[0].trim(),
                    )?;
                    let boost = if field_boosts.len() == 2 {
                        match f32::from_str(field_boosts[1].trim()) {
                            Ok(boost) => Some(F32::from(boost)),
                            Err(_) => {
                                return Err(ErrorCode::SemanticError(format!(
                                    "invalid arguments for search function, boost must be a float value, but got {}",
                                    field_boosts[1]
                                ))
                                .set_span(constant_expr.span));
                            }
                        }
                    } else {
                        None
                    };
                    column_refs.push((column_ref, boost));
                }
                column_refs
            }
            _ => {
                return Err(ErrorCode::SemanticError(
                    "invalid arguments for search function, field must be a column or constant string".to_string(),
                )
                .set_span(span));
            }
        };

        let (query_text, _) = self.resolve_search_query_text(arena, query_display, *query_arg)?;
        let inverted_index_option = self.resolve_core_search_option(option_arg)?;

        self.resolve_search_function(span, column_refs, &query_text, inverted_index_option)
    }

    /// Resolve query search function.
    /// The first argument query text with query syntax.
    /// The following query syntax is supported:
    /// 1. simple terms, like `title:quick`
    /// 2. bool operator terms, like `title:fox AND dog OR cat`
    /// 3. must and negative operator terms, like `title:+fox -cat`
    /// 4. phrase terms, like `title:"quick brown fox"`
    /// 5. multiple field with boost terms, like `title:fox^5 content:dog^2`
    fn resolve_core_query_search_function(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        args: &CoreDisplayExprArgs,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        if !matches!(self.bind_context.expr_context, ExprContext::WhereClause) {
            return Err(ErrorCode::SemanticError(
                "search function query can only be used in where clause".to_string(),
            )
            .set_span(span));
        }

        // The optional second argument is additional configuration option.
        if args.len() != 1 && args.len() != 2 {
            return Err(ErrorCode::SemanticError(format!(
                "invalid arguments for search function, query expects 1 argument, but got {}",
                args.len()
            ))
            .set_span(span));
        }

        let (query_display, query_arg) = &args[0];
        let option_arg = if args.len() == 2 {
            let (display, arg) = &args[1];
            let deref!((scalar, _)) = self.resolve_core(arena, *arg)?;
            Some((display.as_str(), scalar))
        } else {
            None
        };

        let (query_text, query_span) =
            self.resolve_search_query_text(arena, query_display, *query_arg)?;

        fn collect_fields(ast: &UserInputAst, fields: &mut HashSet<String>) {
            match ast {
                UserInputAst::Clause(clauses) => {
                    for (_, sub_ast) in clauses {
                        collect_fields(sub_ast, fields);
                    }
                }
                UserInputAst::Boost(inner_ast, _) => collect_fields(inner_ast, fields),
                UserInputAst::Leaf(leaf) => {
                    let field = match &**leaf {
                        UserInputLeaf::Literal(lit) => lit.field_name.as_deref(),
                        UserInputLeaf::Range { field, .. }
                        | UserInputLeaf::Set { field, .. }
                        | UserInputLeaf::Regex { field, .. } => field.as_deref(),
                        UserInputLeaf::Exists { field } => Some(field.as_str()),
                        UserInputLeaf::All => None,
                    };
                    if let Some(f) = field {
                        fields.insert(f.split('.').next().unwrap_or(f).to_string());
                    }
                }
            }
        }

        let (query_ast, errs) = parse_query_lenient(&query_text);
        if !errs.is_empty() {
            let err_msg = errs
                .into_iter()
                .map(|err| format!("{} pos {}", err.message, err.pos))
                .join(", ");
            return Err(
                ErrorCode::SemanticError(format!("invalid query: {err_msg}",)).set_span(query_span),
            );
        }
        let mut fields = HashSet::new();
        collect_fields(&query_ast, &mut fields);

        let mut column_refs = Vec::with_capacity(fields.len());
        for field in fields {
            column_refs.push((self.resolve_search_column_by_name(query_span, field)?, None));
        }
        let inverted_index_option = self.resolve_core_search_option(option_arg)?;

        self.resolve_search_function(span, column_refs, &query_text, inverted_index_option)
    }

    fn resolve_core_search_option(
        &mut self,
        option_arg: Option<(&str, ScalarExpr)>,
    ) -> Result<Option<InvertedIndexOption>> {
        if let Some((option_display, option_scalar)) = option_arg {
            let Ok(option_expr) = ConstantExpr::try_from(option_scalar.clone()) else {
                return Err(ErrorCode::SemanticError(format!(
                    "invalid arguments for search function, option must be a constant string, but got {}",
                    option_display
                ))
                .set_span(option_scalar.span()));
            };
            let Some(option_text) = option_expr.value.as_string() else {
                return Err(ErrorCode::SemanticError(format!(
                    "invalid arguments for search function, option text must be a constant string, but got {}",
                    option_display
                ))
                .set_span(option_scalar.span()));
            };

            let mut lenient = None;
            let mut operator = None;
            let mut fuzziness = None;

            // additional configuration options are separated by semicolon `;`
            for option_str in option_text.split(';') {
                if option_str.trim().is_empty() {
                    continue;
                }
                let option_vals: Vec<&str> = option_str.split('=').collect();
                if option_vals.len() != 2 {
                    let message = format!(
                        "invalid arguments for search function, each option must have key and value joined by equal sign, but got {option_display}",
                    );
                    return Err(ErrorCode::SemanticError(message).set_span(option_scalar.span()));
                }
                let option_key = option_vals[0].trim().to_lowercase();
                let option_val = option_vals[1].trim().to_lowercase();
                match (option_key.as_str(), option_val.as_str()) {
                    ("fuzziness", "1") if fuzziness.is_none() => fuzziness = Some(1),
                    ("fuzziness", "2") if fuzziness.is_none() => fuzziness = Some(2),
                    ("operator", "or") if operator.is_none() => operator = Some(false),
                    ("operator", "and") if operator.is_none() => operator = Some(true),
                    ("lenient", "false") if lenient.is_none() => lenient = Some(false),
                    ("lenient", "true") if lenient.is_none() => lenient = Some(true),
                    _ => {
                        return Err(ErrorCode::SemanticError(format!(
                            "invalid arguments for search function, unsupported option: {option_display}"
                        ))
                        .set_span(option_scalar.span()));
                    }
                }
            }

            let inverted_index_option = InvertedIndexOption {
                lenient: lenient.unwrap_or_default(),
                operator: operator.unwrap_or_default(),
                fuzziness,
            };

            return Ok(Some(inverted_index_option));
        }
        Ok(None)
    }

    fn resolve_search_query_text(
        &mut self,
        arena: &CoreExprArena<'_>,
        display: &str,
        arg: CoreExprId,
    ) -> Result<(String, Span)> {
        let deref!((query_scalar, _)) = self.resolve_core(arena, arg)?;
        let span = query_scalar.span();
        let text = ConstantExpr::try_from(query_scalar)
            .ok()
            .and_then(|c| c.value.as_string().cloned())
            .ok_or_else(|| {
                ErrorCode::SemanticError(format!(
                    "invalid arguments for search function, query text must be a constant string, but got {display}"
                ))
                .set_span(span)
            })?;
        let (depth, nots) = search_query_nesting(&text);
        let message = if depth > MAX_SEARCH_QUERY_DEPTH {
            format!("groups are nested deeper than {MAX_SEARCH_QUERY_DEPTH}")
        } else if nots > MAX_SEARCH_QUERY_NOTS {
            format!("more than {MAX_SEARCH_QUERY_NOTS} NOTs")
        } else {
            return Ok((text, span));
        };
        Err(ErrorCode::SemanticError(format!("invalid query: {message}")).set_span(span))
    }

    fn resolve_search_column_by_name(
        &mut self,
        span: Span,
        name: impl Into<String>,
    ) -> Result<BoundColumnRef> {
        let column_expr = Expr::ColumnRef {
            span,
            column: ColumnRef {
                database: None,
                table: None,
                column: ColumnID::Name(Identifier::from_name(span, name)),
            },
        };
        let deref!((field_scalar, _)) = self.resolve(&column_expr)?;
        BoundColumnRef::try_from(field_scalar).map_err(|_| {
            ErrorCode::SemanticError(
                "invalid arguments for search function, field must be a column".to_string(),
            )
            .set_span(span)
        })
    }

    fn resolve_search_function(
        &mut self,
        span: Span,
        column_refs: Vec<(BoundColumnRef, Option<F32>)>,
        query_text: &String,
        inverted_index_option: Option<InvertedIndexOption>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        if column_refs.is_empty() {
            return Err(ErrorCode::SemanticError(
                "invalid arguments for search function, must specify at least one search column"
                    .to_string(),
            )
            .set_span(span));
        }
        if !column_refs.windows(2).all(|c| {
            c[0].0.column.table_index.is_some()
                && c[0].0.column.table_index == c[1].0.column.table_index
        }) {
            return Err(ErrorCode::SemanticError(
                "invalid arguments for search function, all columns must in a table".to_string(),
            )
            .set_span(span));
        }
        let table_index = column_refs[0].0.column.table_index.unwrap();

        let table_entry = self.metadata.read().table(table_index).clone();
        let table = table_entry.table();
        let table_info = table.get_table_info();
        let table_schema = table.schema();
        let table_indexes = &table_info.meta.indexes;

        let mut query_fields = Vec::with_capacity(column_refs.len());
        let mut column_ids = Vec::with_capacity(column_refs.len());
        for (column_ref, boost) in &column_refs {
            let column_name = &column_ref.column.column_name;
            let column_id = table_schema.column_id_of(column_name)?;
            column_ids.push(column_id);
            query_fields.push((column_name.clone(), *boost));
        }

        // find inverted index and check schema
        let mut index_name = "".to_string();
        let mut index_version = "".to_string();
        let mut index_schema = None;
        let mut index_options = BTreeMap::new();
        for table_index in table_indexes.values() {
            if table_index.index_type != TableIndexType::Inverted {
                continue;
            }
            if column_ids
                .iter()
                .all(|id| table_index.column_ids.contains(id))
            {
                index_name = table_index.name.clone();
                index_version = table_index.version.clone();

                let mut index_fields = Vec::with_capacity(table_index.column_ids.len());
                for column_id in &table_index.column_ids {
                    let table_field = table_schema.field_of_column_id(*column_id)?;
                    let field = DataField::from(table_field);
                    index_fields.push(field);
                }
                index_schema = Some(DataSchema::new(index_fields));
                index_options = table_index.options.clone();
                break;
            }
        }

        if index_schema.is_none() {
            let column_names = query_fields.iter().map(|c| c.0.clone()).join(", ");
            return Err(ErrorCode::SemanticError(format!(
                "columns {} don't have inverted index",
                column_names
            ))
            .set_span(span));
        }

        if self
            .bind_context
            .inverted_index_map
            .contains_key(&table_index)
        {
            return Err(ErrorCode::SemanticError(format!(
                "duplicate search function for table {table_index}"
            ))
            .set_span(span));
        }
        let index_info = InvertedIndexInfo {
            index_name,
            index_version,
            index_options,
            index_schema: index_schema.unwrap(),
            query_fields,
            query_text: query_text.to_string(),
            has_score: false,
            inverted_index_option,
        };

        self.bind_context
            .inverted_index_map
            .insert(table_index, index_info);

        let internal_column =
            InternalColumn::new(SEARCH_MATCHED_COL_NAME, InternalColumnType::SearchMatched);

        let internal_column_binding = InternalColumnBinding {
            database_name: column_refs[0].0.column.database_name.clone(),
            table_name: column_refs[0].0.column.table_name.clone(),
            internal_column,
        };
        let column = self.bind_context.add_internal_column_binding(
            &internal_column_binding,
            self.metadata.clone(),
            None,
            false,
        )?;

        let scalar_expr = ScalarExpr::BoundColumnRef(BoundColumnRef { span, column });
        let data_type = DataType::Boolean;
        Ok(Box::new((scalar_expr, data_type)))
    }
}

fn is_column_nullability_cast(scalar: &ScalarExpr) -> bool {
    matches!(
        scalar,
        ScalarExpr::CastExpr(cast)
            if !cast.is_try
                && matches!(cast.argument.as_ref(), ScalarExpr::BoundColumnRef(_))
                && cast.target_type.remove_nullable()
                    == cast.argument.data_type().remove_nullable()
    )
}

/// Max nesting of groups in a search query text. The tantivy parser recurses on each
/// without a limit, and its strict mode doubles its time with every level.
const MAX_SEARCH_QUERY_DEPTH: usize = 24;

/// Max number of `NOT`s in a search query text. The parser recurses on each `NOT` in front
/// of a term.
const MAX_SEARCH_QUERY_NOTS: usize = 256;

/// The nesting depth of groups and the number of `NOT`s in a search query text. Neither is
/// less than what the parser recurses to.
fn search_query_nesting(text: &str) -> (usize, usize) {
    let (mut depth, mut max_depth, mut nots) = (0usize, 0, 0);
    // Where the current word starts.
    let mut word = None;
    let mut prev = ' ';

    let mut chars = text.char_indices();
    while let Some((pos, c)) = chars.next() {
        if (c.is_whitespace() || c == '(' || c == ')')
            && let Some(start) = word.take()
        {
            nots += usize::from(&text[start..pos] == "NOT");
        }
        match c {
            '(' => {
                depth += 1;
                max_depth = max_depth.max(depth);
            }
            ')' => depth = depth.saturating_sub(1),
            c if c.is_whitespace() => {}
            // The parentheses of a phrase are text. A quote inside a word is no phrase.
            '"' | '\'' if word.is_none() || prev == ':' => {
                word = None;
                while let Some((_, next)) = chars.next() {
                    match next {
                        '\\' => {
                            chars.next();
                        }
                        next if next == c => break,
                        _ => {}
                    }
                }
            }
            _ => {
                word.get_or_insert(pos);
                if c == '\\' {
                    chars.next();
                }
            }
        }
        prev = c;
    }
    (max_depth, nots)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_search_query_nesting() {
        let cases = [
            ("", (0, 0)),
            ("fox", (0, 0)),
            ("title:fox AND (body:dog OR body:cat)", (1, 0)),
            ("(a) (b) (c)", (1, 0)),
            ("((a) (b))", (2, 0)),
            ("title:(a (b c))^2 body:(d)", (2, 0)),
            ("NOT NOT NOT a", (0, 3)),
            ("NOT a AND NOT b", (0, 2)),
            ("(NOT (a)) NOT(b)", (2, 2)),
            ("NOTE a NOT:b", (0, 0)),
            // Phrases and escapes.
            ("\"((((\"", (0, 0)),
            ("'((((' (a)", (1, 0)),
            ("title:\"a (((b\" (c)", (1, 0)),
            ("\"a \\\" ((( NOT b\"", (0, 0)),
            ("\\(\\(\\(a", (0, 0)),
            // A quote inside a word is no phrase.
            ("a\"((", (2, 0)),
            // Unbalanced groups.
            ("(((", (3, 0)),
            (")))(", (1, 0)),
        ];
        for (text, nesting) in cases {
            assert_eq!(search_query_nesting(text), nesting, "{text}");
        }
    }

    #[test]
    fn test_search_query_nesting_of_long_text() {
        assert_eq!(search_query_nesting(&"(".repeat(1000)), (1000, 0));
        assert_eq!(
            search_query_nesting(&format!("{}a", "NOT ".repeat(1000))),
            (0, 1000)
        );
        // Groups side by side are not nested.
        assert_eq!(search_query_nesting(&"(fox)".repeat(1000)), (1, 0));
    }
}
