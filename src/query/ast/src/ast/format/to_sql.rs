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

use std::borrow::Cow;
use std::fmt::Display;

use derive_visitor::Drive;
use derive_visitor::DriveMut;
use derive_visitor::Visitor;
use derive_visitor::VisitorMut;

use crate::ParseError;
use crate::Result;
use crate::ast::Identifier;
use crate::ast::IdentifierType;
use crate::ast::quote::QuotedIdent;
use crate::ast::quote::QuotedString;
use crate::parser::token::TokenKind;
use crate::parser::token::is_ident_or_keyword_token;
use crate::parser::token::is_ident_token;
use crate::parser::token::single_token_kind;

/// Serialize a definition, rewritten query or cache key. Unlike plain `Display`,
/// this checks identifiers and quotes variable values without changing the bound AST.
pub fn to_sql<T: Display + Clone + Drive + DriveMut>(node: &T) -> Result<String> {
    Ok(for_sql(node)?.to_string())
}

/// As `to_sql`, using the existing `{:#}` spelling for stored expressions.
pub fn to_sql_alternate<T: Display + Clone + Drive + DriveMut>(node: &T) -> Result<String> {
    Ok(format!("{:#}", for_sql(node)?.as_ref()))
}

fn for_sql<T: Clone + Drive + DriveMut>(node: &T) -> Result<Cow<'_, T>> {
    let mut check = CheckIdentifiers::default();
    node.drive(&mut check);
    if let Some(err) = check.error {
        return Err(err);
    }
    // In particular, don't clone ordinary queries just to compute their cache key.
    let mut sql = Cow::Borrowed(node);
    if check.rewrite {
        sql.to_mut().drive_mut(&mut QuoteIdentifiers);
    }
    Ok(sql)
}

#[derive(Default, Visitor)]
#[visitor(Identifier(enter))]
struct CheckIdentifiers {
    rewrite: bool,
    error: Option<ParseError>,
}

impl CheckIdentifiers {
    fn enter_identifier(&mut self, ident: &Identifier) {
        if self.error.is_some() {
            return;
        }
        let name = &ident.name;
        match ident.ident_type {
            IdentifierType::Variable | IdentifierType::Hole => {
                self.error = Some(ParseError(
                    ident.span,
                    format!("unresolved identifier {ident} cannot be written as SQL text"),
                ));
            }
            _ if ident.is_quoted() => self.rewrite |= needs_backtick(ident),
            IdentifierType::VariableValue { .. } if name.is_empty() => {
                self.error = Some(ParseError(
                    ident.span,
                    "empty identifier from a variable cannot be written as SQL text".into(),
                ));
            }
            IdentifierType::VariableValue { .. } => self.rewrite |= !is_ident_token(name),
            IdentifierType::None if !is_ident_or_keyword_token(name) => {
                self.error = Some(ParseError(
                    ident.span,
                    format!(
                        "identifier {} is not quoted and cannot be written as SQL text",
                        QuotedString(name, '\'')
                    ),
                ));
            }
            IdentifierType::None => (),
        }
    }
}

// A backslash can escape the closing double quote. Preserve the original
// spelling if the lexer and decoder agree; otherwise use backticks.
fn needs_backtick(ident: &Identifier) -> bool {
    if ident.quote != Some('"') {
        return ident.quote.is_some_and(|quote| quote != '`');
    }
    if !ident.name.contains('\\') {
        return false;
    }
    let text = QuotedIdent(&ident.name, '"').to_string();
    single_token_kind(&text) != Some(TokenKind::LiteralString)
        || !text
            .parse::<QuotedIdent<String>>()
            .is_ok_and(|parsed| parsed.0 == ident.name)
}

#[derive(VisitorMut)]
#[visitor(Identifier(enter))]
struct QuoteIdentifiers;

impl QuoteIdentifiers {
    fn enter_identifier(&mut self, ident: &mut Identifier) {
        if ident.is_quoted() {
            if needs_backtick(ident) {
                ident.quote = Some('`');
            }
        } else if let IdentifierType::VariableValue { folds } = ident.ident_type {
            *ident = Identifier::variable_value_as_written(ident.span, &ident.name, folds)
                .expect("CheckIdentifiers rejected empty names");
        }
    }
}
