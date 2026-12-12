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

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::MapAccessor;
use databend_common_ast::ast::quote::NamePosition;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::ast::quote::ident_needs_quote;
use databend_common_ast::ast::quote::ident_needs_quote_at;
use databend_common_ast::ast::quote::stored_key_column_quote;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_settings::Settings;
use derive_visitor::VisitorMut;

#[derive(Debug, Clone)]
pub struct NameResolutionContext {
    pub unquoted_ident_case_sensitive: bool,
    pub quoted_ident_case_sensitive: bool,
    pub deny_column_reference: bool,
}

pub enum NameResolutionSuggest {
    Quoted,
    Unquoted,
}

impl NameResolutionContext {
    /// Resolve already-persisted identifiers without folding their stored names.
    pub fn preserve_identifier_case() -> Self {
        Self {
            unquoted_ident_case_sensitive: true,
            quoted_ident_case_sensitive: true,
            deny_column_reference: false,
        }
    }

    /// The names of the parameters of a lambda, normalized as the names that
    /// refer to them in its body are.
    pub fn normalize_lambda_params(&self, params: &[Identifier]) -> Vec<String> {
        params
            .iter()
            .map(|param| self.normalize_identifier(param).name)
            .collect()
    }

    // Rely on identifier normalization preserving quote information.
    pub fn is_case_sensitive(&self, ident: &Identifier) -> bool {
        (ident.is_quoted() && self.quoted_ident_case_sensitive)
            || (!ident.is_quoted() && self.unquoted_ident_case_sensitive)
    }

    pub fn normalize_identifier(&self, ident: &Identifier) -> Identifier {
        if (ident.is_quoted() && self.quoted_ident_case_sensitive)
            || (!ident.is_quoted() && self.unquoted_ident_case_sensitive)
        {
            ident.clone()
        } else {
            Identifier {
                span: ident.span,
                name: ident.name.to_lowercase(),
                quote: ident.quote,
                ident_type: ident.ident_type,
            }
        }
    }

    /// An identifier for `name` at `position` that resolves to `name` in this context,
    /// written as SQL text and parsed back with the same settings.
    ///
    /// This is the inverse of [`Self::normalize_identifier`] for the same settings. The
    /// names of databases, tables and columns are stored in meta as identifiers resolved
    /// by that rule with the settings of the session that creates them, and SQL text
    /// that names them is resolved by it again. This core rule assumes that the settings
    /// do not change between writing and reading; reading with other settings is known
    /// to resolve names differently. Code that writes a resolved name as SQL text keeps
    /// to the same assumption, so that the text names what the name does under the
    /// settings it was written with.
    ///
    /// The name is unquoted where it reads back unquoted at `position` and that resolves
    /// to it, as code wrote it before, and quoted with a backtick where that resolves to
    /// it. Quoting a name the position does not need quoted can change what it resolves
    /// to: with case sensitive unquoted identifiers and case insensitive quoted ones,
    /// `DIV` is `DIV` but `` `DIV` `` is `div`. When neither resolves to `name`, no
    /// identifier names it, which is an error.
    pub fn resolved_identifier(
        &self,
        span: Span,
        name: impl Into<String>,
        position: NamePosition,
    ) -> Result<Identifier> {
        let name = name.into();
        let lowercase = name == name.to_lowercase();
        let quote = if !ident_needs_quote_at(&name, position)
            && (self.unquoted_ident_case_sensitive || lowercase)
        {
            None
        } else if self.quoted_ident_case_sensitive || lowercase {
            Some('`')
        } else {
            return Err(ErrorCode::SemanticError(format!(
                "no identifier names {} with the identifier case settings of this session",
                QuotedString(&name, '\'')
            ))
            .set_span(span));
        };
        Ok(Identifier::from_name_with_quoted(span, name, quote))
    }

    pub fn not_found_suggest(&self, ident: &Identifier) -> Option<NameResolutionSuggest> {
        if !ident.name.chars().any(|c| c.is_uppercase()) {
            return None;
        }
        match (
            self.unquoted_ident_case_sensitive,
            self.quoted_ident_case_sensitive,
            ident.is_quoted(),
        ) {
            (false, true, false) => Some(NameResolutionSuggest::Quoted),
            (true, false, true) if !ident_needs_quote(&ident.name) => {
                Some(NameResolutionSuggest::Unquoted)
            }
            _ => None,
        }
    }
}

impl Default for NameResolutionContext {
    fn default() -> Self {
        Self {
            unquoted_ident_case_sensitive: false,
            quoted_ident_case_sensitive: true,
            deny_column_reference: false,
        }
    }
}

impl TryFrom<&Settings> for NameResolutionContext {
    type Error = databend_common_exception::ErrorCode;

    fn try_from(settings: &Settings) -> databend_common_exception::Result<Self> {
        let unquoted_ident_case_sensitive = settings.get_unquoted_ident_case_sensitive()?;
        let quoted_ident_case_sensitive = settings.get_quoted_ident_case_sensitive()?;

        Ok(Self {
            unquoted_ident_case_sensitive,
            quoted_ident_case_sensitive,
            deny_column_reference: false,
        })
    }
}

/// Normalize identifier with given `NameResolutionContext`
pub fn normalize_identifier(ident: &Identifier, context: &NameResolutionContext) -> Identifier {
    context.normalize_identifier(ident)
}

pub fn compare_table_name(
    table_name1: &str,
    table_name2: &str,
    context: &NameResolutionContext,
) -> bool {
    if context.unquoted_ident_case_sensitive || !context.quoted_ident_case_sensitive {
        table_name1 == table_name2
    } else {
        table_name1.to_lowercase() == table_name2.to_lowercase()
    }
}

#[derive(VisitorMut)]
#[visitor(Identifier(enter), MapAccessor)]
pub struct IdentifierNormalizer<'a> {
    ctx: &'a NameResolutionContext,
    in_map_accessor: bool,
}

impl<'a> IdentifierNormalizer<'a> {
    pub fn new(ctx: &'a NameResolutionContext) -> Self {
        Self {
            ctx,
            in_map_accessor: false,
        }
    }

    fn enter_identifier(&mut self, ident: &mut Identifier) {
        // Skip normalization if inside a MapAccessor,
        // because MapAccessor is used to extract internal fields of nested types,
        // altering the case may prevent the desired data from being retrieved.
        if !self.in_map_accessor {
            let normalized_ident = self.ctx.normalize_identifier(ident);
            *ident = normalized_ident;
        }
    }

    fn enter_map_accessor(&mut self, _accessor: &mut MapAccessor) {
        // Set flag to true before processing the identifier inside the accessor
        self.in_map_accessor = true;
    }

    fn exit_map_accessor(&mut self, _accessor: &mut MapAccessor) {
        // Reset the flag after processing
        self.in_map_accessor = false;
    }
}

#[derive(VisitorMut)]
#[visitor(Identifier(enter), MapAccessor(enter))]
pub struct VariableNormalizer<'a> {
    pub ctx: &'a NameResolutionContext,
    pub table_ctx: Arc<dyn TableContext>,
    error: Option<ErrorCode>,
}

impl<'a> VariableNormalizer<'a> {
    pub fn new(ctx: &'a NameResolutionContext, table_ctx: Arc<dyn TableContext>) -> Self {
        Self {
            ctx,
            table_ctx,
            error: None,
        }
    }

    pub fn render_error(&self) -> Result<()> {
        match &self.error {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    // A map key is not folded, so its value is resolved here, before its identifier is
    // entered.
    fn enter_map_accessor(&mut self, accessor: &mut MapAccessor) {
        if let MapAccessor::Colon { key } = accessor
            && key.is_variable()
        {
            self.resolve_variable(key, false);
        }
    }

    fn enter_identifier(&mut self, ident: &mut Identifier) {
        if ident.is_variable() {
            self.resolve_variable(ident, !self.ctx.unquoted_ident_case_sensitive);
        } else if ident.is_hole() {
            self.error = Some(ErrorCode::SemanticError(format!(
                "invalid hole identifier {}, maybe you want to use ${}",
                ident.name, ident.name,
            )));
        }
    }

    fn resolve_variable(&mut self, ident: &mut Identifier, folds: bool) {
        let mut normalized_ident = self.ctx.normalize_identifier(ident);

        let scalar = self.table_ctx.get_variable(&normalized_ident.name);
        if let Some(Scalar::String(s)) = scalar {
            // The value is bound as an unquoted identifier, as before. It is marked, with
            // whether binding folds it, so that it is written as SQL text as it is bound
            // (see `Identifier::variable_value_as_written`).
            normalized_ident.name = s;
            normalized_ident.ident_type = IdentifierType::VariableValue { folds };
        } else {
            self.error = Some(ErrorCode::SemanticError(format!(
                "invalid variable identifier {} in session",
                normalized_ident.name
            )));
        }
        *ident = normalized_ident;
    }
}

/// Normalize column identifiers for storage without changing JSON path keys.
#[derive(VisitorMut)]
#[visitor(ColumnRef(enter))]
pub struct StoredKeyNormalizer<'a> {
    ctx: &'a NameResolutionContext,
}

impl<'a> StoredKeyNormalizer<'a> {
    pub fn new(ctx: &'a NameResolutionContext) -> Self {
        Self { ctx }
    }

    fn enter_column_ref(&mut self, column: &mut ColumnRef) {
        let ColumnID::Name(ident) = &mut column.column else {
            return;
        };
        *ident = self.ctx.normalize_identifier(ident);
        ident.quote = stored_key_column_quote(&ident.name);
    }
}
