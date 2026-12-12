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

use std::fmt::Display;

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;
use ethnum::i256;

use super::quote::QuotedString;
use crate::ParseError;
use crate::Span;
use crate::ast::ColumnNameFormat;
use crate::ast::FormatError;
use crate::ast::FormatResult;
use crate::ast::IdentifierFormat;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedIdent;
use crate::ast::quote::ident_needs_quote;
use crate::ast::quote::ident_opt_quote;
use crate::parser::token::TokenKind;
use crate::parser::token::is_ident_or_keyword_token;
use crate::parser::token::is_ident_token;
use crate::parser::token::single_token_kind;

// Identifier of table name or column name.
#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct Identifier {
    pub span: Span,
    pub name: String,
    pub quote: Option<char>,
    #[drive(skip)]
    pub ident_type: IdentifierType,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Default)]
pub enum IdentifierType {
    #[default]
    None,
    Hole,
    Variable,
    /// The name that `IDENTIFIER($variable)` stands for, after the variable is resolved.
    /// It is bound like an unquoted identifier, but it is a value and not text that the
    /// parser read, so it may not read back as this one identifier written verbatim.
    VariableValue {
        /// Whether binding folds the name to lowercase: it does outside a map key, when
        /// unquoted identifiers are case insensitive.
        folds: bool,
    },
}

impl Identifier {
    pub fn is_quoted(&self) -> bool {
        self.quote.is_some()
    }

    pub fn is_hole(&self) -> bool {
        self.ident_type == IdentifierType::Hole
    }

    pub fn is_variable(&self) -> bool {
        self.ident_type == IdentifierType::Variable
    }

    pub fn is_variable_value(&self) -> bool {
        matches!(self.ident_type, IdentifierType::VariableValue { .. })
    }

    /// The identifier that the value of `IDENTIFIER($var)` or `IDENTIFIER(:var)` is
    /// written as in SQL text that is parsed again, so that it is bound as the value is.
    /// `folds` is whether binding folds the value, see [`IdentifierType::VariableValue`].
    ///
    /// A value that is lexed as one identifier token is written unquoted, as it is bound.
    /// Any other value is quoted with a backtick, which quotes an identifier in every
    /// dialect, and folded first when binding folds it: a quoted name is folded only when
    /// unquoted names are too, so it is then bound as the value is. `None` for an empty
    /// value.
    pub fn variable_value_as_written(span: Span, name: &str, folds: bool) -> Option<Self> {
        if is_ident_token(name) {
            Some(Self::unquoted(span, name))
        } else if name.is_empty() {
            None
        } else {
            let name = if folds {
                name.to_lowercase()
            } else {
                name.to_string()
            };
            Some(Self::from_name_with_quoted(span, name, Some('`')))
        }
    }

    // Identifiers built by code, rather than read by the parser. Pick the constructor by
    // what the name is: whether it needs a quote follows from that.

    /// A fixed name that the code writes, such as a function name or the name of an
    /// internal column. It is a plain name, so it needs no quote.
    pub fn plain(span: Span, name: impl Into<String>) -> Self {
        let name = name.into();
        debug_assert!(!ident_needs_quote(&name), "{name:?} is not a plain name");
        Self::unquoted(span, name)
    }

    /// A name read as if it were written without quotes, for a name that a user or an
    /// API gives as such: binding folds it like an unquoted identifier, and it is written
    /// verbatim.
    pub fn unquoted(span: Span, name: impl Into<String>) -> Self {
        Self {
            span,
            name: name.into(),
            quote: None,
            ident_type: IdentifierType::None,
        }
    }

    /// A resolved name used as an unquoted identifier. Binding folds it again, so it
    /// only resolves to `name` when `name` is a plain lowercase name, and it is written
    /// verbatim. Some code builds identifiers this way; it is kept to not change their
    /// behavior. Code that writes a resolved name as SQL text quotes it where needed,
    /// such as with `NameResolutionContext::resolved_identifier`.
    pub fn resolved_as_unquoted(span: Span, name: impl Into<String>) -> Self {
        Self::unquoted(span, name)
    }

    /// The hole `IDENTIFIER(:index)` of a script template.
    pub fn hole(span: Span, index: usize) -> Self {
        Self {
            span,
            name: index.to_string(),
            quote: None,
            ident_type: IdentifierType::Hole,
        }
    }

    pub fn from_name_with_quoted(span: Span, name: impl Into<String>, quote: Option<char>) -> Self {
        Self {
            span,
            name: name.into(),
            quote,
            ident_type: IdentifierType::None,
        }
    }
}

impl SqlFormat for Identifier {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if f.options().identifier == IdentifierFormat::RoundTrip {
            return self.fmt_round_trip(f);
        }
        if self.is_hole() {
            write!(f, "IDENTIFIER(:{})", self.name)
        } else if self.is_variable() {
            write!(f, "IDENTIFIER(${})", self.name)
        } else if let Some(quote) = self.quote {
            write!(f, "{}", QuotedIdent(&self.name, quote))
        } else {
            write!(f, "{}", self.name)
        }
    }
}

impl Identifier {
    /// See [`IdentifierFormat::RoundTrip`].
    fn fmt_round_trip(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if self.is_hole() || self.is_variable() {
            return Err(FormatError::Unsupported(ParseError(
                self.span,
                format!("unresolved identifier {self} cannot be written as SQL text"),
            )));
        }
        if let Some(quote) = self.quote {
            write!(
                f,
                "{}",
                QuotedIdent(&self.name, round_trip_quote(&self.name, quote))
            )
        } else if let IdentifierType::VariableValue { folds } = self.ident_type {
            match Self::variable_value_as_written(self.span, &self.name, folds) {
                Some(ident) => write!(f, "{}", ident),
                None => Err(FormatError::Unsupported(ParseError(
                    self.span,
                    format!(
                        "identifier {} from a variable cannot be written as SQL text",
                        QuotedString(&self.name, '\'')
                    ),
                ))),
            }
        } else if !is_ident_or_keyword_token(&self.name) {
            // Checking the characters is not enough: `not列` is lexed as `NOT` and `列`,
            // and `~` as an operator.
            Err(FormatError::Unsupported(ParseError(
                self.span,
                format!(
                    "identifier {} is not quoted and cannot be written as SQL text",
                    QuotedString(&self.name, '\'')
                ),
            )))
        } else {
            write!(f, "{}", self.name)
        }
    }
}

/// The quote a quoted identifier is written with in SQL text that is parsed again.
///
/// The identifier keeps its quote, which the dialect that read it reads again, when the
/// name written with it is lexed back as one token of that name. A backslash is an
/// escape in a double-quoted token, which [`QuotedIdent`] does not write, so code can
/// build a double-quoted name, such as `a\`, that does not read back. Such a name is
/// written with a backtick, which is only escaped by doubling it.
fn round_trip_quote(name: &str, quote: char) -> char {
    if quote == '"' && quoted_reads_back(name, quote) {
        quote
    } else {
        '`'
    }
}

fn quoted_reads_back(name: &str, quote: char) -> bool {
    let text = QuotedIdent(name, quote).to_string();
    single_token_kind(&text) == Some(TokenKind::LiteralString)
        && text
            .parse::<QuotedIdent<String>>()
            .is_ok_and(|QuotedIdent(parsed, _)| parsed == name)
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct ColumnPosition {
    pub span: Span,
    pub pos: usize,
    pub name: String,
}

impl ColumnPosition {
    pub fn create(span: Span, pos: usize) -> ColumnPosition {
        ColumnPosition {
            pos,
            name: format!("${}", pos),
            span,
        }
    }
    pub fn name(&self) -> String {
        format!("${}", self.pos)
    }
}

impl SqlFormat for ColumnPosition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "${}", self.pos)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub enum ColumnID {
    Name(Identifier),
    Position(ColumnPosition),
}

impl ColumnID {
    pub fn name(&self) -> &str {
        match self {
            ColumnID::Name(id) => &id.name,
            ColumnID::Position(id) => &id.name,
        }
    }
}

impl SqlFormat for ColumnID {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            ColumnID::Name(id) => write!(f, "{}", id),
            ColumnID::Position(id) => write!(f, "{}", id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DatabaseRef {
    pub catalog: Option<Identifier>,
    pub database: Identifier,
}

impl SqlFormat for DatabaseRef {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(catalog) = &self.catalog {
            write!(f, "{}.", catalog)?;
        }
        write!(f, "{}", self.database)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct TableRef {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
}

impl SqlFormat for TableRef {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        assert!(self.catalog.is_none() || (self.catalog.is_some() && self.database.is_some()));
        if let Some(catalog) = &self.catalog {
            write!(f, "{}.", catalog)?;
        }
        if let Some(database) = &self.database {
            write!(f, "{}.", database)?;
        }
        write!(f, "{}", self.table)?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct ColumnRef {
    pub database: Option<Identifier>,
    pub table: Option<Identifier>,
    pub column: ColumnID,
}

impl SqlFormat for ColumnRef {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        assert!(self.database.is_none() || (self.database.is_some() && self.table.is_some()));

        if !f.alternate() {
            if let Some(database) = &self.database {
                write!(f, "{}.", database)?;
            }
            if let Some(table) = &self.table {
                write!(f, "{}.", table)?;
            }
        }
        self.fmt_column(f)
    }
}

impl ColumnRef {
    /// See [`ColumnNameFormat`].
    fn fmt_column(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match (f.options().column_name, &self.column) {
            (
                ColumnNameFormat::Session {
                    dialect,
                    force_quoted_ident,
                    quoted_ident_case_sensitive,
                },
                ColumnID::Name(ident),
            ) => {
                let ident = Identifier {
                    quote: ident_opt_quote(
                        &ident.name,
                        force_quoted_ident,
                        quoted_ident_case_sensitive,
                        dialect,
                    ),
                    ..ident.clone()
                };
                write!(f, "{}", ident)
            }
            _ => write!(f, "{}", self.column),
        }
    }
}

pub(crate) fn write_dot_separated_list(
    f: &mut SqlWriter<'_>,
    items: impl IntoIterator<Item = impl SqlFormat>,
) -> FormatResult {
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            write!(f, ".")?;
        }
        write!(f, "{}", item)?;
    }
    Ok(())
}

/// Write input items into `a, b, c`
pub(crate) fn write_comma_separated_list(
    f: &mut SqlWriter<'_>,
    items: impl IntoIterator<Item = impl SqlFormat>,
) -> FormatResult {
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        write!(f, "{item}")?;
    }
    Ok(())
}

/// Write input items into `'a', 'b', 'c'`
pub(crate) fn write_comma_separated_string_list(
    f: &mut SqlWriter<'_>,
    items: impl IntoIterator<Item = impl AsRef<str>>,
) -> FormatResult {
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        write!(f, "{}", QuotedString(item, '\''))?;
    }
    Ok(())
}

/// Write input map items into `field_a=x, field_b=y`
pub(crate) fn write_comma_separated_map(
    f: &mut SqlWriter<'_>,
    items: impl IntoIterator<Item = (impl SqlFormat, impl SqlFormat)>,
) -> FormatResult {
    for (i, (k, v)) in items.into_iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        write!(f, "{k} = {v}")?;
    }
    Ok(())
}

/// Write input map items into `field_a='x', field_b='y'`
pub(crate) fn write_comma_separated_string_map(
    f: &mut SqlWriter<'_>,
    items: impl IntoIterator<Item = (impl SqlFormat, impl Display)>,
) -> FormatResult {
    for (i, (k, v)) in items.into_iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        write!(f, "{k} = {}", QuotedString(v.to_string(), '\''))?;
    }
    Ok(())
}

/// Write input map items into `field_a='x' field_b='y'`
pub(crate) fn write_space_separated_string_map(
    f: &mut SqlWriter<'_>,
    items: impl IntoIterator<Item = (impl SqlFormat, impl Display)>,
) -> FormatResult {
    for (i, (k, v)) in items.into_iter().enumerate() {
        if i > 0 {
            write!(f, " ")?;
        }
        write!(f, "{k} = {}", QuotedString(v.to_string(), '\''))?;
    }
    Ok(())
}

pub(crate) fn display_decimal_256(num: i256, scale: u8) -> impl Display {
    struct Decimal256 {
        num: i256,
        scale: u8,
    }

    impl Display for Decimal256 {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            if self.scale == 0 {
                std::write!(f, "{}", self.num)
            } else {
                let pow_scale = i256::from(10).pow(self.scale as u32);
                // -1/10 = 0
                if self.num >= 0 {
                    std::write!(
                        f,
                        "{}.{:0>width$}",
                        self.num / pow_scale,
                        (self.num % pow_scale).abs(),
                        width = self.scale as usize
                    )
                } else {
                    std::write!(
                        f,
                        "-{}.{:0>width$}",
                        -self.num / pow_scale,
                        (self.num % pow_scale).abs(),
                        width = self.scale as usize
                    )
                }
            }
        }
    }

    Decimal256 { num, scale }
}

impl_display_by_sql_format!(
    Identifier,
    ColumnPosition,
    ColumnID,
    DatabaseRef,
    TableRef,
    ColumnRef,
);
