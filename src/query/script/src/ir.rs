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

use std::fmt;
use std::fmt::Display;
use std::hash::Hash;

use databend_common_ast::Span;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::parser::token::is_ident_token;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::VisitorMut;
use databend_common_ast::visit::WalkMut;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

pub type VarRef = Ref<0>;
pub type SetRef = Ref<1>;
pub type IterRef = Ref<2>;
pub type LabelRef = Ref<3>;

#[derive(Debug, Clone)]
pub struct Ref<const REFKIND: usize> {
    pub span: Span,
    pub index: usize,
    pub display_name: String,
}

impl<const REFKIND: usize> PartialEq for Ref<REFKIND> {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index
    }
}

impl<const REFKIND: usize> Eq for Ref<REFKIND> {}

impl<const REFKIND: usize> Hash for Ref<REFKIND> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.index.hash(state);
    }
}

impl<const REFKIND: usize> Display for Ref<REFKIND> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}({})", self.display_name, self.index)
    }
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum ScriptIR {
    /// Executes a SQL query and stores the result in a named result set.
    Query {
        stmt: StatementTemplate,
        to_set: SetRef,
    },
    /// Initializes an iterator for a given result set.
    Iter { set: SetRef, to_iter: IterRef },
    /// Retrieves a cell value in the current row to a variable.
    Read {
        iter: IterRef,
        column: ColumnAccess,
        to_var: VarRef,
    },
    /// Forward the iterator to the next line.
    Next { iter: IterRef },
    /// Defines a label.
    Label { label: LabelRef },
    /// Jumps to a specified label if the iterator has reached the end of the result set.
    JumpIfEnded { iter: IterRef, to_label: LabelRef },
    /// Jumps to a specified label if the condition is true.
    JumpIfTrue {
        condition: VarRef,
        to_label: LabelRef,
    },
    /// Unconditionally jumps to a specified label.
    Goto { to_label: LabelRef },
    /// Returns from the script.
    Return,
    /// Returns a variable from the script.
    ReturnVar { var: VarRef },
    /// Returns a result set from the script.
    ReturnSet { set: SetRef },
    /// Throws an error from the script.
    Throw { span: Span, message: Option<VarRef> },
}

impl Display for ScriptIR {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ScriptIR::Query {
                stmt: query,
                to_set,
            } => write!(f, "QUERY {query}, {to_set}")?,
            ScriptIR::Iter { set, to_iter } => write!(f, "ITER {set}, {to_iter}")?,
            ScriptIR::Read {
                iter,
                column,
                to_var,
            } => write!(f, "READ {iter}, {column}, {to_var}")?,
            ScriptIR::Next { iter } => {
                write!(f, "NEXT {iter}")?;
            }
            ScriptIR::Label { label } => write!(f, "{label}:")?,
            ScriptIR::JumpIfEnded { iter, to_label } => {
                write!(f, "JUMP_IF_ENDED {iter}, {to_label}")?
            }
            ScriptIR::JumpIfTrue {
                condition,
                to_label,
            } => write!(f, "JUMP_IF_TRUE {condition}, {to_label}")?,
            ScriptIR::Goto { to_label } => write!(f, "GOTO {to_label}")?,
            ScriptIR::Return => write!(f, "RETURN")?,
            ScriptIR::ReturnVar { var } => write!(f, "RETURN {var}")?,
            ScriptIR::ReturnSet { set } => write!(f, "RETURN {set}")?,
            ScriptIR::Throw { message, .. } => {
                if let Some(message) = message {
                    write!(f, "THROW {message}")?;
                } else {
                    write!(f, "THROW")?;
                }
            }
        };
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum ColumnAccess {
    Position(usize),
    Name(String),
}

impl Display for ColumnAccess {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ColumnAccess::Position(index) => write!(f, "${}", index),
            ColumnAccess::Name(name) => write!(f, "\"{}\"", name),
        }
    }
}

impl Display for StatementTemplate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.stmt)
    }
}

#[derive(Debug, Clone)]
pub struct StatementTemplate {
    pub span: Span,
    pub stmt: Statement,
}

impl StatementTemplate {
    pub fn new(span: Span, stmt: Statement) -> Self {
        StatementTemplate { span, stmt }
    }

    pub fn subst(&self, lookup_var: impl Fn(VarRef) -> Result<Expr>) -> Result<Statement> {
        struct SubstVisitor<'a> {
            lookup_var: &'a dyn Fn(VarRef) -> Result<Expr>,
        }

        impl VisitorMut for SubstVisitor<'_> {
            type Error = ErrorCode;

            fn visit_expr(
                &mut self,
                expr: &mut Expr,
            ) -> std::result::Result<VisitControl, ErrorCode> {
                if let Expr::Hole { span, name } = expr {
                    let index = name.parse::<usize>().unwrap();
                    *expr = (self.lookup_var)(VarRef::placeholder(index))
                        .map_err(|e| e.set_span(*span))?;
                }
                Ok(VisitControl::Continue)
            }

            fn visit_identifier(
                &mut self,
                ident: &mut Identifier,
            ) -> std::result::Result<VisitControl, ErrorCode> {
                if ident.is_hole() {
                    let index = ident.name.parse::<usize>().unwrap();
                    match (self.lookup_var)(VarRef::placeholder(index)) {
                        Ok(Expr::Literal {
                            value: Literal::String(name),
                            ..
                        }) => {
                            // The statement is written as SQL text with the value in
                            // place, and parsed again: it is only read back as this one
                            // identifier when it is lexed as an identifier token, like
                            // the value of `IDENTIFIER($var)`.
                            if !is_ident_token(&name) {
                                return Err(ErrorCode::ScriptSemanticError(format!(
                                    "identifier {} from a variable is not a valid identifier",
                                    QuotedString(&name, '\'')
                                ))
                                .set_span(ident.span));
                            }
                            *ident = Identifier::unquoted(ident.span, name);
                        }
                        Ok(value) => {
                            return Err(ErrorCode::ScriptSemanticError(format!(
                                "expected string literal, got {value}"
                            ))
                            .set_span(ident.span));
                        }
                        Err(e) => {
                            return Err(e.set_span(ident.span));
                        }
                    }
                }
                Ok(VisitControl::Continue)
            }
        }

        let mut stmt = self.stmt.clone();
        let mut visitor = SubstVisitor {
            lookup_var: &lookup_var,
        };
        stmt.walk_mut(&mut visitor)?;

        Ok(stmt)
    }
}
