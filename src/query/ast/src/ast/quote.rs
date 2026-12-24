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
use crate::parser::Dialect;
use crate::parser::parse_expr;
use crate::parser::token::TokenKind;
use crate::parser::token::word_token_kind;
use crate::parser::tokenize_sql;

pub fn ident_needs_quote(ident: &str) -> bool {
    // `~` is also a valid stage name. Check tokens, not just characters:
    // the lexer splits `not列` into `NOT` and `列`.
    ident != "~" && word_token_kind(ident).is_none()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamePosition {
    Ident,
    AfterAs,
    ColumnQualifier,
}

/// A resolved name inserted by the planner must be legal at its new position.
pub fn ident_needs_quote_at(name: &str, position: NamePosition) -> bool {
    match word_token_kind(name) {
        None => true,
        Some(TokenKind::Ident) => false,
        Some(kind) => {
            kind.is_reserved_ident(position == NamePosition::AfterAs)
                || (position == NamePosition::ColumnQualifier && kind.is_reserved_in_expr())
        }
    }
}

/// Preserve the text of existing valid keys (compared by string), but quote
/// keywords that read back as a literal, a function or no column at all.
pub fn stored_key_column_quote(name: &str) -> Option<char> {
    let dialect = Dialect::default();
    let quote = Some(dialect.default_ident_quote());
    if name != name.to_lowercase() {
        return quote;
    }
    match word_token_kind(name) {
        Some(TokenKind::Ident) => None,
        None => quote,
        Some(_) => match tokenize_sql(name).and_then(|tokens| parse_expr(&tokens, dialect)) {
            Ok(Expr::ColumnRef {
                column:
                    ColumnRef {
                        column: ColumnID::Name(ident),
                        ..
                    },
                ..
            }) if ident.name == name => None,
            _ => quote,
        },
    }
}

/// Table options such as bloom_index_columns use the parser's `ident` rule.
pub fn stored_ident_list_quote(name: &str) -> Option<char> {
    (name != name.to_lowercase() || ident_needs_quote_at(name, NamePosition::Ident))
        .then(|| Dialect::default().default_ident_quote())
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
