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

use std::fmt::Debug;
use std::fmt::Display;

use crate::ParseError;
use crate::ast::quote::AtString;
use crate::ast::quote::QuotedIdent;
use crate::ast::quote::QuotedString;
use crate::parser::Dialect;

/// How an AST is written as SQL text.
///
/// Each consumer of the text has its own needs, so it picks the preset made for it:
///
/// - [`FormatOptions::DISPLAY`] (`Display`): text for people and names derived from
///   it, such as error messages, logs, `EXPLAIN` and the names of result columns. It
///   is written as the AST holds it and must not change.
/// - [`FormatOptions::SESSION_SQL`]: SQL that the engine builds from an AST and parses
///   again in the same session, such as the queries `SHOW ... WHERE` is rewritten to,
///   and keys that must tell different statements apart.
/// - [`FormatOptions::PERSISTED`]: SQL of a definition that is stored and parsed again
///   later, in other sessions, such as a view or a computed column.
/// - [`FormatOptions::show_create`]: a stored definition shown to a session by
///   `SHOW CREATE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FormatOptions {
    pub identifier: IdentifierFormat,
    pub column_name: ColumnNameFormat,
}

impl FormatOptions {
    /// The options `Display` writes with.
    pub const DISPLAY: Self = Self {
        identifier: IdentifierFormat::AsWritten,
        column_name: ColumnNameFormat::AsIdentifier,
    };

    /// SQL text parsed again in the session that wrote it.
    pub const SESSION_SQL: Self = Self {
        identifier: IdentifierFormat::RoundTrip,
        column_name: ColumnNameFormat::AsIdentifier,
    };

    /// SQL text that is stored and parsed again later.
    ///
    /// It is read in other sessions, and written like [`FormatOptions::SESSION_SQL`]. A
    /// quoted identifier keeps its quote, so a name quoted with `"` is read back as an
    /// identifier by a dialect that quotes identifiers with `"`; names are not made
    /// independent of the dialect or the identifier case settings of the session that
    /// reads them.
    pub const PERSISTED: Self = Self {
        identifier: IdentifierFormat::RoundTrip,
        column_name: ColumnNameFormat::AsIdentifier,
    };

    /// A stored definition shown by `SHOW CREATE` to a session with these settings.
    pub fn show_create(
        dialect: Dialect,
        force_quoted_ident: bool,
        quoted_ident_case_sensitive: bool,
    ) -> Self {
        Self {
            identifier: IdentifierFormat::AsWritten,
            column_name: ColumnNameFormat::Session {
                dialect,
                force_quoted_ident,
                quoted_ident_case_sensitive,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IdentifierFormat {
    /// An identifier is written as it is in the AST: a quoted one with its own quote,
    /// an unquoted one verbatim, and `IDENTIFIER($var)` / `IDENTIFIER(:hole)` as such.
    #[default]
    AsWritten,
    /// The text parses back to the identifiers of the AST, in the dialect it was read in.
    ///
    /// A quoted identifier keeps its quote, unless the name does not read back with it,
    /// see `round_trip_quote`; it is then written with a backtick, which quotes an
    /// identifier in every dialect and is only escaped by doubling it. An unquoted
    /// identifier is written verbatim and must be lexed as one identifier or keyword
    /// token, and `IDENTIFIER($var)` / `IDENTIFIER(:hole)` must have been resolved:
    /// writing fails otherwise. The value of a resolved `IDENTIFIER($var)` is written
    /// verbatim when it is lexed as one identifier token, not a keyword (see
    /// `is_ident_token`); otherwise it is quoted with a backtick when folding it as an
    /// unquoted identifier leaves it as it is, so that it resolves the same, and writing
    /// fails for other values.
    ///
    /// Whether a plain name is a keyword that is not read as an identifier depends on
    /// where it is, so it is not checked: the parser accepts every unquoted name it read
    /// at its position. Code that puts a name it did not read into an AST quotes it
    /// where needed, see `ident_needs_quote_anywhere`.
    RoundTrip,
}

/// How the column name of a column reference is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ColumnNameFormat {
    /// Like any identifier, see [`IdentifierFormat`].
    #[default]
    AsIdentifier,
    /// The column name is a resolved name, quoted with the quote of `dialect` when the
    /// session settings need a quote to read it back (see `ident_opt_quote`).
    Session {
        dialect: Dialect,
        force_quoted_ident: bool,
        quoted_ident_case_sensitive: bool,
    },
}

/// What [`SqlFormat::fmt_sql`] returns.
pub type FormatResult = Result<(), FormatError>;

#[derive(Debug)]
pub enum FormatError {
    /// The underlying writer failed.
    Write(std::fmt::Error),
    /// A node cannot be written with the options of the writer.
    Unsupported(ParseError),
}

impl From<std::fmt::Error> for FormatError {
    fn from(error: std::fmt::Error) -> Self {
        FormatError::Write(error)
    }
}

/// An AST node that can be written as SQL text by a [`SqlWriter`].
///
/// `Display` of an AST node writes it with [`FormatOptions::DISPLAY`]. A node writes
/// its children through the same writer, so they are written with the same options.
/// The `write!` / `writeln!` of `databend_common_ast_visit_derive` write a format
/// string whose arguments are nodes.
pub trait SqlFormat {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult;
}

impl<T: SqlFormat + ?Sized> SqlFormat for &T {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        (**self).fmt_sql(f)
    }
}

impl<T: SqlFormat + ?Sized> SqlFormat for Box<T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        (**self).fmt_sql(f)
    }
}

/// Values that are not AST nodes are written with their `Display`.
macro_rules! impl_sql_format_by_display {
    ($($ty:ty),* $(,)?) => {
        $(
            impl SqlFormat for $ty {
                fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
                    f.write_display(self)
                }
            }
        )*
    };
}

impl_sql_format_by_display!(
    str, String, char, bool, u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize, f32,
    f64
);

impl<T: AsRef<str>> SqlFormat for QuotedString<T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        f.write_display(self)
    }
}

impl<T: AsRef<str>> SqlFormat for QuotedIdent<T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        f.write_display(self)
    }
}

impl<T: AsRef<str>> SqlFormat for AtString<T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        f.write_display(self)
    }
}

/// Writes a node in the alternate form, the one `{:#}` writes with `Display`.
pub struct Alternate<'a, T: ?Sized>(pub &'a T);

impl<T: SqlFormat + ?Sized> SqlFormat for Alternate<'_, T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        f.write_alternate(self.0)
    }
}

/// Writes a value with its `Display`, for a value that is not an AST node.
pub struct AsDisplay<T>(pub T);

impl<T: Display> SqlFormat for AsDisplay<T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        f.write_display(&self.0)
    }
}

/// Writes a value with its `Debug`.
pub struct AsDebug<T>(pub T);

impl<T: Debug> SqlFormat for AsDebug<T> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        f.write_display(&format_args!("{:?}", self.0))
    }
}

/// Where an AST is written as SQL text, and with which options.
pub struct SqlWriter<'a> {
    out: &'a mut dyn std::fmt::Write,
    options: FormatOptions,
    alternate: bool,
}

impl<'a> SqlWriter<'a> {
    pub fn new(out: &'a mut dyn std::fmt::Write, options: FormatOptions) -> Self {
        Self {
            out,
            options,
            alternate: false,
        }
    }

    pub fn options(&self) -> &FormatOptions {
        &self.options
    }

    /// Whether the node is written in the alternate form, see [`Alternate`].
    pub fn alternate(&self) -> bool {
        self.alternate
    }

    pub fn write_str(&mut self, s: &str) -> FormatResult {
        Ok(self.out.write_str(s)?)
    }

    pub fn write_char(&mut self, c: char) -> FormatResult {
        Ok(self.out.write_char(c)?)
    }

    /// Write a child node, in the normal form.
    pub fn write_node<T: SqlFormat + ?Sized>(&mut self, node: &T) -> FormatResult {
        self.write_with_alternate(node, false)
    }

    /// Write a child node in the alternate form.
    pub fn write_alternate<T: SqlFormat + ?Sized>(&mut self, node: &T) -> FormatResult {
        self.write_with_alternate(node, true)
    }

    /// `node` written with the options of this writer into a `String`, for text that
    /// is processed before it is written, e.g. indented.
    pub fn node_to_string<T: SqlFormat + ?Sized>(&self, node: &T) -> Result<String, FormatError> {
        let mut sql = String::new();
        SqlWriter::new(&mut sql, self.options).write_node(node)?;
        Ok(sql)
    }

    /// Write a value that is not an AST node with its `Display`.
    pub fn write_display<T: Display + ?Sized>(&mut self, value: &T) -> FormatResult {
        Ok(std::write!(self.out, "{}", value)?)
    }

    fn write_with_alternate<T: SqlFormat + ?Sized>(
        &mut self,
        node: &T,
        alternate: bool,
    ) -> FormatResult {
        let outer = std::mem::replace(&mut self.alternate, alternate);
        let result = node.fmt_sql(self);
        self.alternate = outer;
        result
    }
}

/// Write `node` as SQL text with `options`. `Display` is this with
/// [`FormatOptions::DISPLAY`].
pub fn format_sql<T: SqlFormat + ?Sized>(
    node: &T,
    options: FormatOptions,
) -> Result<String, ParseError> {
    format_sql_with(node, options, false)
}

/// [`format_sql`] in the alternate form, the one `{:#}` writes with `Display`.
pub fn format_sql_alternate<T: SqlFormat + ?Sized>(
    node: &T,
    options: FormatOptions,
) -> Result<String, ParseError> {
    format_sql_with(node, options, true)
}

fn format_sql_with<T: SqlFormat + ?Sized>(
    node: &T,
    options: FormatOptions,
    alternate: bool,
) -> Result<String, ParseError> {
    let mut sql = String::new();
    let result = SqlWriter::new(&mut sql, options).write_with_alternate(node, alternate);
    match result {
        Ok(()) => Ok(sql),
        Err(FormatError::Unsupported(error)) => Err(error),
        Err(FormatError::Write(_)) => Err(ParseError(
            None,
            "failed to write the AST as SQL text".to_string(),
        )),
    }
}

/// `Display` of an AST node: [`SqlFormat`] with [`FormatOptions::DISPLAY`].
pub(crate) fn fmt_display<T: SqlFormat + ?Sized>(
    node: &T,
    f: &mut std::fmt::Formatter<'_>,
) -> std::fmt::Result {
    let alternate = f.alternate();
    let mut writer = SqlWriter::new(f, FormatOptions::DISPLAY);
    match writer.write_with_alternate(node, alternate) {
        Ok(()) => Ok(()),
        Err(FormatError::Write(error)) => Err(error),
        // Nothing is unsupported with the display options.
        Err(FormatError::Unsupported(_)) => Err(std::fmt::Error),
    }
}

/// Implement `Display` of AST nodes by [`fmt_display`].
macro_rules! impl_display_by_sql_format {
    ($($ty:ty),* $(,)?) => {
        $(
            impl std::fmt::Display for $ty {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    $crate::ast::fmt_display(self, f)
                }
            }
        )*
    };
}

pub(crate) use impl_display_by_sql_format;
