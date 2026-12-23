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
use databend_common_ast::ast::MapAccessor;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::quote::QuotedString;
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
        write!(f, "{}", self.stmt)?;
        if !self.script_var_refs.is_empty() {
            write!(f, " NAMES [")?;
            for (i, name) in self.script_var_refs.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{name}")?;
            }
            write!(f, "]")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct StatementTemplate {
    pub span: Span,
    pub stmt: Statement,
    /// The names that the nested SQL of the statement may write for values of
    /// the script, see `ScriptVarRef`.
    pub script_var_refs: Vec<ScriptVarRef>,
}

/// A name that nested SQL in an expression of a script may write for a value
/// of the script, as versions before SQL name resolution applied to nested
/// SQL read it: a bare name for a variable, or `r.col` for a column of the
/// current row of the row variable `r`. The planner reads the name as the
/// value where SQL names nothing by it, and rejects it where SQL names
/// something too, so no such statement changes its meaning silently.
#[derive(Debug, Clone)]
pub struct ScriptVarRef {
    /// The row variable of `r.col`, or `None` for a bare name.
    pub table: Option<String>,
    pub column: String,
    pub value: ScriptVarSource,
}

#[derive(Debug, Clone)]
pub enum ScriptVarSource {
    Var(VarRef),
    /// The column of the current row of a row variable.
    Column {
        iter: IterRef,
        column: ColumnAccess,
    },
}

impl Display for ScriptVarRef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(table) = &self.table {
            write!(f, "{table}.")?;
        }
        write!(f, "{} = ", self.column)?;
        match &self.value {
            ScriptVarSource::Var(var) => write!(f, "{var}"),
            ScriptVarSource::Column { iter, column } => write!(f, "{iter}.{column}"),
        }
    }
}

impl StatementTemplate {
    pub fn new(span: Span, stmt: Statement) -> Self {
        StatementTemplate {
            span,
            stmt,
            script_var_refs: vec![],
        }
    }

    pub fn with_script_var_refs(mut self, names: Vec<ScriptVarRef>) -> Self {
        self.script_var_refs = names;
        self
    }

    /// The statement with the values of its variables in place. `unquoted_ident_case_sensitive`
    /// is the setting the statement is bound with, which decides how the value of an
    /// `IDENTIFIER(:var)` is written (see `Identifier::from_variable_value`).
    pub fn subst(
        &self,
        unquoted_ident_case_sensitive: bool,
        lookup_var: impl Fn(VarRef) -> Result<Expr>,
    ) -> Result<Statement> {
        struct SubstVisitor<'a> {
            lookup_var: &'a dyn Fn(VarRef) -> Result<Expr>,
            unquoted_ident_case_sensitive: bool,
        }

        impl SubstVisitor<'_> {
            fn subst_identifier(&self, ident: &mut Identifier, folds: bool) -> Result<()> {
                let index = ident.name.parse::<usize>().unwrap();
                let value = (self.lookup_var)(VarRef::placeholder(index))
                    .map_err(|e| e.set_span(ident.span))?;
                let Expr::Literal {
                    value: Literal::String(name),
                    ..
                } = value
                else {
                    return Err(ErrorCode::ScriptSemanticError(format!(
                        "expected string literal, got {value}"
                    ))
                    .set_span(ident.span));
                };
                *ident =
                    Identifier::from_variable_value(ident.span, &name, folds).ok_or_else(|| {
                        ErrorCode::ScriptSemanticError(format!(
                            "identifier {} from a variable is not a valid identifier",
                            QuotedString(&name, '\'')
                        ))
                        .set_span(ident.span)
                    })?;
                Ok(())
            }
        }

        impl VisitorMut for SubstVisitor<'_> {
            type Error = ErrorCode;
            type Break = ();

            fn visit_expr(
                &mut self,
                expr: &mut Expr,
            ) -> std::result::Result<VisitControl, ErrorCode> {
                match expr {
                    Expr::Hole { span, name } => {
                        let index = name.parse::<usize>().unwrap();
                        *expr = (self.lookup_var)(VarRef::placeholder(index))
                            .map_err(|e| e.set_span(*span))?;
                    }
                    // A map key is not folded.
                    Expr::MapAccess {
                        accessor: MapAccessor::Colon { key },
                        ..
                    } if key.is_hole() => self.subst_identifier(key, false)?,
                    _ => {}
                }
                Ok(VisitControl::Continue)
            }

            fn visit_identifier(
                &mut self,
                ident: &mut Identifier,
            ) -> std::result::Result<VisitControl, ErrorCode> {
                if ident.is_hole() {
                    self.subst_identifier(ident, !self.unquoted_ident_case_sensitive)?;
                }
                Ok(VisitControl::Continue)
            }
        }

        let mut stmt = self.stmt.clone();
        let mut visitor = SubstVisitor {
            lookup_var: &lookup_var,
            unquoted_ident_case_sensitive,
        };
        stmt.walk_mut(&mut visitor)?;

        Ok(stmt)
    }
}
