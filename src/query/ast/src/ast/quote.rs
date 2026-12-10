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
use std::fmt::Formatter;
use std::iter::Peekable;
use std::str::FromStr;

use crate::ast::ColumnID;
use crate::ast::ColumnRef;
use crate::ast::Expr;
use crate::ast::Identifier;
use crate::ast::IdentifierType;
use crate::parser::Dialect;
use crate::parser::parse_comma_separated_idents;
use crate::parser::parse_expr;
use crate::parser::token::TokenKind;
use crate::parser::token::is_ident_continue;
use crate::parser::token::is_ident_start;
use crate::parser::token::word_token_kind;
use crate::parser::tokenize_sql;

// An identifier does not need quoting if it matches the rules defined by
// is_ident_start / is_ident_continue (ASCII letters, underscore, digits, `$`,
// plus any Unicode Alphabetic character — CJK, Cyrillic, etc.), and is lexed as one
// identifier or keyword token, see `plain_name_kind`.
//
// There are also two known special cases in Databend which do not require quoting:
// - "~" is a valid stage name
// - '$' is a valid character in some system functions
pub fn ident_needs_quote(ident: &str) -> bool {
    // avoid quote the special identifier "~" which is an available stage name
    ident != "~" && plain_name_kind(ident).is_none()
}

/// The kind of the token that `name` is lexed as, an identifier or a keyword, if `name`
/// is a plain name: made of identifier characters and lexed as one such token.
fn plain_name_kind(name: &str) -> Option<TokenKind> {
    let mut chars = name.chars();
    let first = chars.next()?;
    if !is_ident_start(first) || !chars.all(is_ident_continue) {
        return None;
    }
    word_token_kind(name)
}

/// Whether `name` must be quoted to be read back as this one identifier wherever an
/// identifier can be, other than in an expression: the
/// strictest position, see [`NamePosition::ColumnQualifier`].
pub fn ident_needs_quote_anywhere(name: &str) -> bool {
    ident_needs_quote_at(name, NamePosition::ColumnQualifier)
}

/// A position of an identifier in SQL text, as far as whether a name there must be
/// quoted to read back as that one identifier. The parser reads an identifier at a
/// position with the keywords [`NamePosition::reserves`] there, so code that writes a
/// name quotes it by the same rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamePosition {
    /// A part of a table reference, `[catalog.][database.]table`, a column name of a
    /// table alias, or the UDF of `GRANT USAGE` or `SHOW GRANTS ON`: read by the
    /// `ident` rule.
    Ident,
    /// A table alias after `AS`: read by the `ident_after_as` rule.
    AfterAs,
    /// The name of the object of `GRANT OWNERSHIP`: read by the `grant_ident` rule,
    /// which also reserves `WAREHOUSE` and `PROCEDURE`.
    GrantObject,
    /// The database or table qualifying a column reference, at the start of an
    /// expression. It is not one parser rule: these keywords are reserved there, or read
    /// as something else at the start of an expression, see
    /// `TokenKind::is_reserved_in_expr`.
    ColumnQualifier,
}

impl NamePosition {
    /// Whether `keyword`, written unquoted at the position, is not read as an identifier.
    pub fn reserves(self, keyword: &TokenKind) -> bool {
        match self {
            NamePosition::Ident => keyword.is_reserved_ident(false),
            NamePosition::AfterAs => keyword.is_reserved_ident(true),
            NamePosition::GrantObject => keyword.is_grant_reserved_ident(false, true),
            NamePosition::ColumnQualifier => {
                keyword.is_reserved_ident(false) || keyword.is_reserved_in_expr()
            }
        }
    }
}

/// Whether `name` must be quoted at `position` to read back as this one identifier: it
/// is not a plain name, or it is a keyword the position reserves.
///
/// Quoting a name can change what it resolves to, so a name is only quoted where it
/// must be. Where it does not have to be, the name the code writes unquoted resolves as
/// one the user writes unquoted there.
pub fn ident_needs_quote_at(name: &str, position: NamePosition) -> bool {
    if name == "~" {
        return true;
    }
    match plain_name_kind(name) {
        None => true,
        Some(TokenKind::Ident) => false,
        Some(keyword) => position.reserves(&keyword),
    }
}

/// The quote of an identifier for `name`, a resolved column name written into a stored
/// key expression: a cluster key, a partition key or a TTL. Stored keys are parsed with
/// [`Dialect::default`] and quoted with its quote.
///
/// A name is quoted as stored keys were quoted before, with [`ident_opt_quote`]: when it
/// has an uppercase letter or is not a plain name (see [`ident_needs_quote`]). It is also
/// quoted when, written unquoted on its own, it does not read back as a column reference
/// of that name. Such a name was stored unquoted before, and the key did not work; the
/// quote is not a matter of style:
/// - A keyword reserved as an identifier, such as `order`, `from` or `to`, `~`, and a
///   keyword followed by a non-ASCII identifier character, such as `current_date列`
///   (now quoted by [`ident_needs_quote`]): `(order)` is parsed as an empty list of
///   keys, and `(select列)` as the subquery `(SELECT 列)`. A cluster key with no key hits the
///   `unreachable!` of `Table::resolve_cluster_keys`, which every write, recluster and
///   `clustering_information` of the table calls; a partition key is read as no key,
///   without an error; a TTL fails to parse.
/// - `current_date`, `current_time` and `current_timestamp` read as calls of those
///   functions, and `true`, `false` and `null` as literals: the key no longer refers to
///   the column, and the runtime binding of stored keys (`bind_key_exprs`) does not check
///   that it refers to one.
///
/// Any other name keeps the text stored keys had before, so that the keys of existing
/// tables still compare equal to the same key written again, as `ALTER TABLE ... CLUSTER
/// BY` and `clustering_information` do. That includes keywords that read back on their
/// own, such as `type`, `date`, `row` or `top`, and also `interval`, `exists` and
/// `sounds`, which do not read back after some tokens (`interval + 1` is an interval,
/// `NOT exists` and `sounds LIKE` are operators); those keys behave as before.
pub fn stored_key_column_quote(name: &str) -> Option<char> {
    stored_name_quote(name, reads_back_as_column(name))
}

/// The quote of an identifier for `name`, a resolved column name written into a stored
/// comma-separated list of identifiers, such as the `bloom_index_columns` table option,
/// which is parsed with [`Dialect::default`].
///
/// A name is quoted as before (see [`stored_key_column_quote`]), and also when, written
/// unquoted on its own, it is not read back as that identifier: a keyword reserved as an
/// identifier, such as `from`, made the whole option fail to parse before.
pub fn stored_ident_list_quote(name: &str) -> Option<char> {
    stored_name_quote(name, reads_back_as_ident_list_item(name))
}

fn stored_name_quote(name: &str, reads_back_unquoted: bool) -> Option<char> {
    let dialect = Dialect::default();
    (ident_opt_quote(name, false, true, dialect).is_some() || !reads_back_unquoted)
        .then(|| dialect.default_ident_quote())
}

fn is_unquoted_name(ident: &Identifier, name: &str) -> bool {
    ident.name == name && ident.quote.is_none() && ident.ident_type == IdentifierType::None
}

/// Whether `name`, written unquoted as an expression, is parsed as a column reference of
/// that name.
fn reads_back_as_column(name: &str) -> bool {
    let Ok(tokens) = tokenize_sql(name) else {
        return false;
    };
    matches!(
        parse_expr(&tokens, Dialect::default()),
        Ok(Expr::ColumnRef {
            column: ColumnRef {
                database: None,
                table: None,
                column: ColumnID::Name(ident),
            },
            ..
        }) if is_unquoted_name(&ident, name)
    )
}

/// Whether `name`, written unquoted as a comma-separated list of identifiers, is parsed
/// as that one identifier.
fn reads_back_as_ident_list_item(name: &str) -> bool {
    let Ok(tokens) = tokenize_sql(name) else {
        return false;
    };
    matches!(
        parse_comma_separated_idents(&tokens, Dialect::default()).as_deref(),
        Ok([ident]) if is_unquoted_name(ident, name)
    )
}

pub fn display_ident(
    name: &str,
    force_quoted_ident: bool,
    quoted_ident_case_sensitive: bool,
    dialect: Dialect,
) -> String {
    // Db-s -> "Db-s" ; dbs -> dbs
    // Quote the identifier if it would change under to_lowercase(), so that
    // round-tripping through normalize_identifier (which lowercases unquoted
    // idents) preserves the original name.  This covers both uppercase (Lu)
    // and titlecase (Lt) Unicode characters — e.g. ǅ (U+01C5).
    if name != name.to_lowercase() && quoted_ident_case_sensitive
        || ident_needs_quote(name)
        || force_quoted_ident
    {
        QuotedIdent(name, dialect.default_ident_quote()).to_string()
    } else {
        name.to_string()
    }
}

pub fn ident_opt_quote(
    name: &str,
    force_quoted_ident: bool,
    quoted_ident_case_sensitive: bool,
    dialect: Dialect,
) -> Option<char> {
    if name != name.to_lowercase() && quoted_ident_case_sensitive
        || ident_needs_quote(name)
        || force_quoted_ident
    {
        Some(dialect.default_ident_quote())
    } else {
        None
    }
}

pub struct QuotedIdent<T: AsRef<str>>(pub T, pub char);

impl FromStr for QuotedIdent<String> {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut chars = s.chars();

        let quote = chars.next().ok_or(())?;

        if chars.next_back().ok_or(())? != quote {
            return Err(());
        }

        let mut output = String::new();

        while let Some(c) = chars.next() {
            if c == quote && chars.next() != Some(quote) {
                return Err(());
            }
            output.push(c);
        }

        Ok(QuotedIdent(output, quote))
    }
}

impl<T: AsRef<str>> Display for QuotedIdent<T> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let QuotedIdent(ident, quote) = self;
        let ident = ident.as_ref();

        write!(f, "{}", quote)?;
        for c in ident.chars() {
            if c == *quote {
                write!(f, "{}", quote)?;
            }
            write!(f, "{}", c)?;
        }
        write!(f, "{}", quote)
    }
}

pub struct QuotedString<T: AsRef<str>>(pub T, pub char);

impl FromStr for QuotedString<String> {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut chars = s.chars();

        let quote = chars.next().ok_or(())?;

        if chars.next_back().ok_or(())? != quote {
            return Err(());
        }

        let mut chars = chars.peekable();
        let mut output = String::new();

        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('b') => output.push('\u{0008}'),
                    Some('f') => output.push('\u{000C}'),
                    Some('n') => output.push('\n'),
                    Some('r') => output.push('\r'),
                    Some('t') => output.push('\t'),
                    Some('\'') => output.push('\''),
                    Some('"') => output.push('"'),
                    Some('\\') => output.push('\\'),
                    Some('u') => output.push(unescape_unicode(&mut chars).ok_or(())?),
                    Some('x') => output.push(unescape_byte(&mut chars).ok_or(())?),
                    Some(c) if c.is_digit(8) => output.push(unescape_octal(c, &mut chars)),
                    Some(c) => {
                        output.push('\\');
                        output.push(c);
                    }
                    None => {
                        output.push('\\');
                    }
                };
            } else if c == quote {
                if chars.next() != Some(quote) {
                    return Err(());
                }
                output.push(quote);
            } else {
                output.push(c);
            }
        }

        Ok(QuotedString(output, quote))
    }
}

impl<T: AsRef<str>> Display for QuotedString<T> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let QuotedString(s, quote) = self;
        let s = s.as_ref();

        write!(f, "{}", quote)?;
        for c in s.chars() {
            match c {
                '\t' => write!(f, "\\t")?,
                '\r' => write!(f, "\\r")?,
                '\n' => write!(f, "\\n")?,
                '\\' => write!(f, "\\\\")?,
                '\x00'..='\x1F' => write!(f, "\\x{:02x}", c as u8)?,
                c if c == *quote => write!(f, "\\{}", quote)?,
                _ => write!(f, "{}", c)?,
            }
        }
        write!(f, "{}", quote)
    }
}

fn unescape_unicode(chars: &mut Peekable<impl Iterator<Item = char>>) -> Option<char> {
    let mut code = 0;

    for c in chars.take(4) {
        code = code * 16 + c.to_digit(16)?;
    }

    char::from_u32(code)
}

fn unescape_byte(chars: &mut Peekable<impl Iterator<Item = char>>) -> Option<char> {
    let mut byte = 0;

    for c in chars.take(2) {
        byte = byte * 16 + c.to_digit(16)?;
    }

    char::from_u32(byte)
}

fn unescape_octal(c1: char, chars: &mut Peekable<impl Iterator<Item = char>>) -> char {
    let mut oct = c1.to_digit(8).unwrap();

    while let Some(c) = chars.peek() {
        if let Some(digit) = c.to_digit(8) {
            oct = oct * 8 + digit;
            chars.next();
        } else {
            break;
        }
    }

    char::from_u32(oct).unwrap()
}

pub struct AtString<T: AsRef<str>>(pub T);

impl FromStr for AtString<String> {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut chars = s.chars();

        if chars.next() != Some('@') {
            return Err(());
        }

        let mut output = String::new();

        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some(' ') => output.push(' '),
                    Some('\t') => output.push('\t'),
                    Some('\'') => output.push('\''),
                    Some('\"') => output.push('\"'),
                    Some('\\') => output.push('\\'),
                    Some(c) => {
                        output.push('\\');
                        output.push(c);
                    }
                    None => {
                        output.push('\\');
                    }
                }
            } else {
                output.push(c);
            }
        }

        Ok(AtString(output))
    }
}

impl<T: AsRef<str>> Display for AtString<T> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let AtString(s) = self;
        let s = s.as_ref();

        write!(f, "@")?;
        for c in s.chars() {
            match c {
                ' ' => write!(f, "\\ ")?,
                '\t' => write!(f, "\\t")?,
                '\'' => write!(f, "\\'")?,
                '"' => write!(f, "\\\"")?,
                '\\' => write!(f, "\\\\")?,
                c => write!(f, "{}", c)?,
            }
        }
        Ok(())
    }
}
