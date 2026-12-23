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

use std::collections::HashMap;
use std::fmt;
use std::fmt::Display;
use std::vec;

use databend_common_ast::Span;
use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::DeclareItem;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::Indirection;
use databend_common_ast::ast::IterableItem;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::ReturnItem;
use databend_common_ast::ast::ScriptBlock;
use databend_common_ast::ast::ScriptStatement;
use databend_common_ast::ast::SelectStmt;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::UnaryOperator;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::VisitorMut;
use databend_common_ast::visit::WalkMut;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::ir::ColumnAccess;
use crate::ir::IterRef;
use crate::ir::LabelRef;
use crate::ir::Ref;
use crate::ir::ScriptIR;
use crate::ir::ScriptVarRef;
use crate::ir::ScriptVarSource;
use crate::ir::SetRef;
use crate::ir::StatementTemplate;
use crate::ir::VarRef;

/// Compile a block with its declarations in the same scope as its body.
/// This only produces IR; it does not execute any statements.
pub fn compile_block(block: ScriptBlock) -> Result<Vec<ScriptIR>> {
    let mut statements = Vec::with_capacity(block.declares.len() + block.body.len());
    statements.extend(block.declares.into_iter().map(|declare| match declare {
        DeclareItem::Var(declare) => ScriptStatement::LetVar { declare },
        DeclareItem::Set(declare) => ScriptStatement::LetStatement { declare },
    }));
    statements.extend(block.body);
    compile(&statements)
}

#[fastrace::trace]
pub fn compile(code: &[ScriptStatement]) -> Result<Vec<ScriptIR>> {
    if code.is_empty() {
        return Err(ErrorCode::ScriptSemanticError("empty script".to_string()));
    }

    let mut compiler = Compiler::new();
    let result = compiler.compile(code);

    assert!(compiler.scopes.len() == 1 || result.is_err());

    result
}

struct Compiler {
    ref_allocator: RefAllocator,
    scopes: Vec<Scope>,
}

impl Compiler {
    pub fn new() -> Compiler {
        Compiler {
            ref_allocator: RefAllocator::default(),
            scopes: vec![Scope::default()],
        }
    }

    pub fn compile(&mut self, code: &[ScriptStatement]) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        for line in code {
            match line {
                ScriptStatement::LetVar { declare, .. } => {
                    let to_var = VarRef::new(
                        declare.name.span,
                        &declare.name.name,
                        &mut self.ref_allocator,
                    );
                    if let Some(default_expr) = &declare.default {
                        output.append(&mut self.compile_expr(default_expr, to_var.clone())?);
                    }
                    self.declare_ref(&declare.name, RefItem::Var(to_var))?;
                }
                ScriptStatement::LetStatement { declare } => {
                    let to_set = SetRef::new(
                        declare.name.span,
                        &declare.name.name,
                        &mut self.ref_allocator,
                    );
                    output.append(&mut self.compile_sql_statement(
                        declare.span,
                        &declare.stmt,
                        to_set.clone(),
                    )?);
                    self.declare_ref(&declare.name, RefItem::Set(to_set))?;
                }
                ScriptStatement::LetCursor { declare } => {
                    if let Some(stmt) = &declare.stmt {
                        // LET cursor CURSOR FOR statement
                        let to_set = SetRef::new(
                            declare.name.span,
                            &declare.name.name,
                            &mut self.ref_allocator,
                        );
                        output.append(&mut self.compile_sql_statement(
                            declare.span,
                            stmt,
                            to_set.clone(),
                        )?);
                        self.declare_ref(&declare.name, RefItem::Cursor(to_set))?;
                    } else if let Some(resultset) = &declare.resultset {
                        // LET cursor CURSOR FOR resultset
                        let resultset_ref = self.lookup_set(resultset)?;
                        self.declare_ref(&declare.name, RefItem::Cursor(resultset_ref))?;
                    }
                }
                ScriptStatement::OpenCursor { cursor, .. } => {
                    let cursor_set = self.lookup_cursor(cursor)?;
                    let cursor_iter =
                        IterRef::new(cursor.span, &cursor.name, &mut self.ref_allocator);
                    output.push(ScriptIR::Iter {
                        set: cursor_set,
                        to_iter: cursor_iter.clone(),
                    });
                    self.declare_ref(cursor, RefItem::Iter(cursor_iter))?;
                }
                ScriptStatement::FetchCursor {
                    cursor, into_var, ..
                } => {
                    let cursor_iter = self.lookup_iter(cursor)?;
                    let to_var =
                        VarRef::new(into_var.span, &into_var.name, &mut self.ref_allocator);
                    output.push(ScriptIR::Read {
                        iter: cursor_iter.clone(),
                        column: ColumnAccess::Position(0),
                        to_var: to_var.clone(),
                    });
                    output.push(ScriptIR::Next { iter: cursor_iter });
                    self.declare_ref(into_var, RefItem::Var(to_var))?;
                }
                ScriptStatement::CloseCursor { cursor, .. } => {
                    // CLOSE cursor - verify the cursor has an active iterator and remove it
                    let _cursor_iter = self.lookup_iter(cursor)?;
                    // Remove the iterator from the current scope, keeping the cursor (SetRef) for re-opening
                    self.remove_cursor_iter(cursor)?;
                }
                ScriptStatement::RunStatement { span, stmt } => {
                    let to_set =
                        SetRef::new_internal(*span, "unused_result", &mut self.ref_allocator);
                    output.append(&mut self.compile_sql_statement(*span, stmt, to_set)?);
                }
                ScriptStatement::Assign { name, value, .. } => {
                    let to_var = self.lookup_var(name)?;
                    output.append(&mut self.compile_expr(value, to_var)?);
                }
                ScriptStatement::Return { value: None, .. } => {
                    output.push(ScriptIR::Return);
                }
                ScriptStatement::Return {
                    value: Some(ReturnItem::Var(expr)),
                    ..
                } => {
                    let to_var =
                        VarRef::new_internal(expr.span(), "return_val", &mut self.ref_allocator);
                    output.append(&mut self.compile_expr(expr, to_var.clone())?);
                    output.push(ScriptIR::ReturnVar { var: to_var });
                }
                ScriptStatement::Return {
                    value: Some(ReturnItem::Set(name)),
                    ..
                } => {
                    let set = self.lookup_set(name)?;
                    output.push(ScriptIR::ReturnSet { set });
                }
                ScriptStatement::Return {
                    span,
                    value: Some(ReturnItem::Statement(stmt)),
                } => {
                    let to_set = SetRef::new_internal(*span, "return_set", &mut self.ref_allocator);
                    output.append(&mut self.compile_sql_statement(*span, stmt, to_set.clone())?);
                    output.push(ScriptIR::ReturnSet { set: to_set });
                }
                ScriptStatement::Throw { span, message } => {
                    let mut throw_value = None;
                    if let Some(expr) = message {
                        let to_var = VarRef::new_internal(
                            expr.span(),
                            "throw_value",
                            &mut self.ref_allocator,
                        );
                        output.append(&mut self.compile_expr(expr, to_var.clone())?);
                        throw_value = Some(to_var);
                    }
                    output.push(ScriptIR::Throw {
                        span: *span,
                        message: throw_value,
                    });
                }
                ScriptStatement::ForLoop {
                    span,
                    variable,
                    is_reverse,
                    lower_bound,
                    upper_bound,
                    body,
                    label,
                } => {
                    output.append(&mut self.compile_for_loop(
                        *span,
                        variable,
                        *is_reverse,
                        lower_bound,
                        upper_bound,
                        body,
                        label,
                    )?);
                }
                ScriptStatement::ForInSet {
                    span,
                    variable,
                    iterable,
                    body,
                    label,
                } => {
                    let set = match iterable {
                        IterableItem::Resultset(name) => {
                            // Try to look up as a resultset first, then as a cursor
                            match self.lookup_set(name) {
                                Ok(set) => set,
                                _ => match self.lookup_cursor(name) {
                                    Ok(cursor_set) => cursor_set,
                                    _ => {
                                        return Err(ErrorCode::ScriptSemanticError(format!(
                                            "`{}` is not a resultset or cursor",
                                            name.name
                                        ))
                                        .set_span(name.span));
                                    }
                                },
                            }
                        }
                        IterableItem::Cursor(cursor) => {
                            // Explicitly specified as cursor
                            self.lookup_cursor(cursor)?
                        }
                    };
                    output.append(&mut self.compile_for_in(*span, variable, set, body, label)?);
                }
                ScriptStatement::ForInStatement {
                    span,
                    variable,
                    stmt,
                    body,
                    label,
                } => {
                    let to_set = SetRef::new_internal(*span, "for_in_set", &mut self.ref_allocator);
                    output.append(&mut self.compile_sql_statement(*span, stmt, to_set.clone())?);
                    output.append(&mut self.compile_for_in(*span, variable, to_set, body, label)?);
                }
                ScriptStatement::WhileLoop {
                    span,
                    condition,
                    body,
                    label,
                } => {
                    output.append(&mut self.compile_while_loop(*span, condition, body, label)?);
                }
                ScriptStatement::RepeatLoop {
                    span,
                    body,
                    until_condition,
                    label,
                } => {
                    output.append(&mut self.compile_repeat_loop(
                        *span,
                        until_condition,
                        body,
                        label,
                    )?);
                }
                ScriptStatement::Loop { span, body, label } => {
                    output.append(&mut self.compile_loop(*span, body, label)?);
                }
                ScriptStatement::Break {
                    label: Some(label), ..
                } => {
                    let loop_item = self.lookup_loop(label)?;
                    output.push(ScriptIR::Goto {
                        to_label: loop_item.break_label,
                    });
                }
                ScriptStatement::Break { span, label: None } => {
                    let loop_item = self.current_loop(*span)?;
                    output.push(ScriptIR::Goto {
                        to_label: loop_item.break_label,
                    });
                }
                ScriptStatement::Continue {
                    label: Some(label), ..
                } => {
                    let loop_item = self.lookup_loop(label)?;
                    output.push(ScriptIR::Goto {
                        to_label: loop_item.continue_label,
                    });
                }
                ScriptStatement::Continue { span, label: None } => {
                    let loop_item = self.current_loop(*span)?;
                    output.push(ScriptIR::Goto {
                        to_label: loop_item.continue_label,
                    });
                }
                ScriptStatement::If {
                    span,
                    conditions,
                    results,
                    else_result,
                } => {
                    output.append(&mut self.compile_if(*span, conditions, results, else_result)?);
                }
                ScriptStatement::Case {
                    span,
                    operand: None,
                    conditions,
                    results,
                    else_result,
                } => {
                    output.append(&mut self.compile_if(*span, conditions, results, else_result)?);
                }
                ScriptStatement::Case {
                    span,
                    operand: Some(operand),
                    conditions,
                    results,
                    else_result,
                } => {
                    output.append(&mut self.compile_case(
                        *span,
                        operand,
                        conditions,
                        results,
                        else_result,
                    )?);
                }
            }
        }

        Ok(output)
    }

    fn compile_expr(&mut self, expr: &Expr, to_var: VarRef) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        let (mut lines, expr, names) = self.quote_expr(expr)?;
        output.append(&mut lines);

        // QUERY 'SELECT <expr>', expr_result
        let select_stmt = Statement::Query(Box::new(Query {
            span: expr.span(),
            with: None,
            body: SetExpr::Select(Box::new(SelectStmt {
                span: expr.span(),
                hints: None,
                distinct: false,
                top_n: None,
                select_list: vec![SelectTarget::AliasedExpr {
                    expr: Box::new(expr.clone()),
                    alias: None,
                }],
                from: vec![],
                selection: None,
                group_by: None,
                having: None,
                window_list: None,
                qualify: None,
            })),
            order_by: vec![],
            limit: vec![],
            offset: None,
            ignore_result: false,
        }));
        let stmt =
            StatementTemplate::new(expr.whole_span(), select_stmt).with_script_var_refs(names);
        let set_ref = SetRef::new_internal(expr.span(), "expr_result", &mut self.ref_allocator);
        output.push(ScriptIR::Query {
            stmt,
            to_set: set_ref.clone(),
        });

        // ITER expr_result, expr_result_iter
        let iter_ref =
            IterRef::new_internal(expr.span(), "expr_result_iter", &mut self.ref_allocator);
        output.push(ScriptIR::Iter {
            set: set_ref,
            to_iter: iter_ref.clone(),
        });

        // READ expr_result_iter, $0, to_var
        output.push(ScriptIR::Read {
            iter: iter_ref,
            column: ColumnAccess::Position(0),
            to_var,
        });

        Ok(output)
    }

    fn compile_for_loop(
        &mut self,
        span: Span,
        variable: &Identifier,
        is_reverse: bool,
        lower_bound: &Expr,
        upper_bound: &Expr,
        body: &[ScriptStatement],
        label: &Option<Identifier>,
    ) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        self.push_scope();

        let loop_item = match label {
            Some(label) => self.declare_loop(label)?,
            None => self.declare_anonymous_loop(span)?,
        };

        // QUERY 'SELECT * FROM generate_series(<start>, <end>, <step>)', for_index_set
        let (mut lines, lower_bound, mut names) = self.quote_expr(lower_bound)?;
        output.append(&mut lines);
        let (mut lines, upper_bound, upper_names) = self.quote_expr(upper_bound)?;
        output.append(&mut lines);
        for name in upper_names {
            if !names
                .iter()
                .any(|n| n.table == name.table && n.column == name.column)
            {
                names.push(name);
            }
        }
        let (start, end, step) = if is_reverse {
            (upper_bound, lower_bound, -1)
        } else {
            (lower_bound, upper_bound, 1)
        };
        let select_stmt = Statement::Query(Box::new(Query {
            span: variable.span,
            with: None,
            body: SetExpr::Select(Box::new(SelectStmt {
                span: variable.span,
                hints: None,
                distinct: false,
                top_n: None,
                select_list: vec![SelectTarget::StarColumns {
                    qualified: vec![Indirection::Star(None)],
                    column_filter: None,
                }],
                from: vec![TableReference::TableFunction {
                    span: variable.span,
                    lateral: false,
                    name: Identifier::from_name(variable.span, "generate_series"),
                    params: vec![start, end, Expr::Literal {
                        span: variable.span,
                        value: Literal::Decimal256 {
                            value: step.into(),
                            precision: 1,
                            scale: 0,
                        },
                    }],
                    named_params: vec![],
                    alias: None,
                    sample: None,
                }],
                selection: None,
                group_by: None,
                having: None,
                window_list: None,
                qualify: None,
            })),
            order_by: vec![],
            limit: vec![],
            offset: None,
            ignore_result: false,
        }));
        let stmt = StatementTemplate::new(variable.span, select_stmt).with_script_var_refs(names);
        let to_set = SetRef::new_internal(variable.span, "for_index_set", &mut self.ref_allocator);
        output.push(ScriptIR::Query {
            stmt,
            to_set: to_set.clone(),
        });

        // ITER for_index_set, for_index_iter
        let iter = IterRef::new_internal(variable.span, "for_index_iter", &mut self.ref_allocator);
        output.push(ScriptIR::Iter {
            set: to_set,
            to_iter: iter.clone(),
        });

        // Label LOOP
        output.push(ScriptIR::Label {
            label: loop_item.continue_label.clone(),
        });

        // JUMP_IF_ENDED for_index_iter, LOOP_END
        output.push(ScriptIR::JumpIfEnded {
            iter: iter.clone(),
            to_label: loop_item.break_label.clone(),
        });

        // READ for_index_iter, $0, to_var
        let to_var = VarRef::new(variable.span, &variable.name, &mut self.ref_allocator);
        self.declare_ref(variable, RefItem::Var(to_var.clone()))?;
        output.push(ScriptIR::Read {
            iter: iter.clone(),
            column: ColumnAccess::Position(0),
            to_var,
        });

        // <body>
        output.append(&mut self.compile(body)?);

        // NEXT for_index_iter
        output.push(ScriptIR::Next { iter });

        // GOTO LOOP
        output.push(ScriptIR::Goto {
            to_label: loop_item.continue_label.clone(),
        });

        // Label LOOP_END
        output.push(ScriptIR::Label {
            label: loop_item.break_label,
        });

        self.pop_scope();

        Ok(output)
    }

    fn compile_for_in(
        &mut self,
        span: Span,
        variable: &Identifier,
        set: SetRef,
        body: &[ScriptStatement],
        label: &Option<Identifier>,
    ) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        self.push_scope();

        let loop_item = match label {
            Some(label) => self.declare_loop(label)?,
            None => self.declare_anonymous_loop(span)?,
        };

        // ITER resultset, iter
        let iter = IterRef::new(variable.span, &variable.name, &mut self.ref_allocator);
        self.declare_ref(variable, RefItem::Iter(iter.clone()))?;
        output.push(ScriptIR::Iter {
            set,
            to_iter: iter.clone(),
        });

        // Label LOOP
        output.push(ScriptIR::Label {
            label: loop_item.continue_label.clone(),
        });

        // JUMP_IF_ENDED iter, LOOP_END
        output.push(ScriptIR::JumpIfEnded {
            iter: iter.clone(),
            to_label: loop_item.break_label.clone(),
        });

        // <body>
        output.append(&mut self.compile(body)?);

        // NEXT iter
        output.push(ScriptIR::Next { iter });

        // GOTO LOOP
        output.push(ScriptIR::Goto {
            to_label: loop_item.continue_label.clone(),
        });

        // Label LOOP_END
        output.push(ScriptIR::Label {
            label: loop_item.break_label,
        });

        self.pop_scope();

        Ok(output)
    }

    fn compile_while_loop(
        &mut self,
        span: Span,
        condition: &Expr,
        body: &[ScriptStatement],
        label: &Option<Identifier>,
    ) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        self.push_scope();

        let loop_item = match label {
            Some(label) => self.declare_loop(label)?,
            None => self.declare_anonymous_loop(span)?,
        };

        // Label LOOP
        output.push(ScriptIR::Label {
            label: loop_item.continue_label.clone(),
        });

        // <let break_condition := NOT is_true(<condition>)>
        // JUMP_IF_TRUE break_condition, LOOP_END
        let break_condition = wrap_not(wrap_is_true(condition.clone()));
        let break_condition_var = VarRef::new_internal(
            break_condition.span(),
            "break_condition",
            &mut self.ref_allocator,
        );
        output.append(&mut self.compile_expr(&break_condition, break_condition_var.clone())?);
        output.push(ScriptIR::JumpIfTrue {
            condition: break_condition_var,
            to_label: loop_item.break_label.clone(),
        });

        // <body>
        output.append(&mut self.compile(body)?);

        // GOTO LOOP
        output.push(ScriptIR::Goto {
            to_label: loop_item.continue_label.clone(),
        });

        // Label LOOP_END
        output.push(ScriptIR::Label {
            label: loop_item.break_label,
        });

        self.pop_scope();

        Ok(output)
    }

    fn compile_repeat_loop(
        &mut self,
        span: Span,
        until_condition: &Expr,
        body: &[ScriptStatement],
        label: &Option<Identifier>,
    ) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        self.push_scope();

        let loop_item = match label {
            Some(label) => self.declare_loop(label)?,
            None => self.declare_anonymous_loop(span)?,
        };

        // Label LOOP
        output.push(ScriptIR::Label {
            label: loop_item.continue_label.clone(),
        });

        // <body>
        output.append(&mut self.compile(body)?);

        // <let break_condition := is_true(until_condition)>
        // JUMP_IF_TRUE break_condition, LOOP_END
        let break_condition = wrap_is_true(until_condition.clone());
        let break_condition_var = VarRef::new_internal(
            break_condition.span(),
            "break_condition",
            &mut self.ref_allocator,
        );
        output.append(&mut self.compile_expr(&break_condition, break_condition_var.clone())?);
        output.push(ScriptIR::JumpIfTrue {
            condition: break_condition_var,
            to_label: loop_item.break_label.clone(),
        });

        // GOTO LOOP
        output.push(ScriptIR::Goto {
            to_label: loop_item.continue_label.clone(),
        });

        // Label LOOP_END
        output.push(ScriptIR::Label {
            label: loop_item.break_label,
        });

        self.pop_scope();

        Ok(output)
    }

    fn compile_loop(
        &mut self,
        span: Span,
        body: &[ScriptStatement],
        label: &Option<Identifier>,
    ) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        self.push_scope();

        let loop_item = match label {
            Some(label) => self.declare_loop(label)?,
            None => self.declare_anonymous_loop(span)?,
        };

        // Label LOOP
        output.push(ScriptIR::Label {
            label: loop_item.continue_label.clone(),
        });

        // <body>
        output.append(&mut self.compile(body)?);

        // GOTO LOOP
        output.push(ScriptIR::Goto {
            to_label: loop_item.continue_label.clone(),
        });

        // Label LOOP_END
        output.push(ScriptIR::Label {
            label: loop_item.break_label,
        });

        self.pop_scope();

        Ok(output)
    }

    fn compile_if(
        &mut self,
        span: Span,
        conditions: &[Expr],
        results: &[Vec<ScriptStatement>],
        else_result: &Option<Vec<ScriptStatement>>,
    ) -> Result<Vec<ScriptIR>> {
        let mut output = vec![];

        self.push_scope();

        let then_labels = conditions
            .iter()
            .map(|condition| {
                LabelRef::new_internal(condition.span(), "IF_THEN", &mut self.ref_allocator)
            })
            .collect::<Vec<_>>();
        let end_label = LabelRef::new_internal(span, "IF_END", &mut self.ref_allocator);

        for (condition, then_label) in conditions.iter().zip(&then_labels) {
            // <let condition := is_true(condition)>
            // JUMP_IF_TRUE condition, IF_THEN
            let condition = wrap_is_true(condition.clone());
            let condition_var =
                VarRef::new_internal(condition.span(), "condition", &mut self.ref_allocator);
            output.append(&mut self.compile_expr(&condition, condition_var.clone())?);
            output.push(ScriptIR::JumpIfTrue {
                condition: condition_var,
                to_label: then_label.clone(),
            });
        }

        if let Some(else_result) = else_result {
            // <else_result>
            self.push_scope();
            output.append(&mut self.compile(else_result)?);
            self.pop_scope();
        }

        // GOTO IF_END
        output.push(ScriptIR::Goto {
            to_label: end_label.clone(),
        });

        for (result, then_label) in results.iter().zip(&then_labels) {
            // Label IF_THEN
            output.push(ScriptIR::Label {
                label: then_label.clone(),
            });

            // <result>
            self.push_scope();
            output.append(&mut self.compile(result)?);
            self.pop_scope();

            // GOTO IF_END
            output.push(ScriptIR::Goto {
                to_label: end_label.clone(),
            });
        }

        // Label IF_END
        output.push(ScriptIR::Label { label: end_label });

        self.pop_scope();

        Ok(output)
    }

    fn compile_case(
        &mut self,
        span: Span,
        operand: &Expr,
        conditions: &[Expr],
        results: &[Vec<ScriptStatement>],
        else_result: &Option<Vec<ScriptStatement>>,
    ) -> Result<Vec<ScriptIR>> {
        let conditions = conditions
            .iter()
            .map(|condition| wrap_eq(condition.span(), operand.clone(), condition.clone()))
            .collect::<Vec<_>>();
        self.compile_if(span, &conditions, results, else_result)
    }

    fn rewrite_sql_hole_expr(&self, expr: &mut Expr) -> Result<()> {
        if let Expr::Hole { span, name } = expr {
            let index = self.lookup_var(&Identifier::from_name(*span, name.clone()))?;
            *expr = Expr::Hole {
                span: *span,
                name: index.index.to_string(),
            };
        }
        Ok(())
    }

    fn rewrite_sql_hole_ident(&self, ident: &mut Identifier) -> Result<()> {
        if ident.is_hole() {
            let index = self.lookup_var(ident)?;
            *ident = Identifier::from_name(ident.span, index.index.to_string());
            ident.ident_type = IdentifierType::Hole;
        }
        Ok(())
    }

    /// The name that the column reference `expr` in nested SQL may write for
    /// a value of the script, see `ScriptVarRef`: a bare name of a scalar
    /// variable, or `r.col` of a row variable `r`. A name written as
    /// `IDENTIFIER(:v)` is none.
    fn script_var_ref(&self, expr: &Expr) -> Option<ScriptVarRef> {
        let Expr::ColumnRef {
            column:
                ColumnRef {
                    database: None,
                    table,
                    column: ColumnID::Name(column),
                },
            ..
        } = expr
        else {
            return None;
        };
        let plain = |ident: &Identifier| ident.ident_type == IdentifierType::None;
        if !plain(column) || table.as_ref().is_some_and(|table| !plain(table)) {
            return None;
        }

        let value = match table {
            None => match self.lookup_ref(column) {
                Ok(RefItem::Var(var)) => ScriptVarSource::Var(var),
                _ => return None,
            },
            Some(table) => match self.lookup_ref(table) {
                Ok(RefItem::Iter(iter)) => ScriptVarSource::Column {
                    iter,
                    column: ColumnAccess::Name(self.normalize_ident(column).0),
                },
                _ => return None,
            },
        };
        Some(ScriptVarRef {
            table: table.as_ref().map(|table| table.name.clone()),
            column: column.name.clone(),
            value,
        })
    }

    fn compile_sql_statement(
        &self,
        span: Span,
        stmt: &Statement,
        to_set: SetRef,
    ) -> Result<Vec<ScriptIR>> {
        struct QuoteVisitor<'a> {
            compiler: &'a Compiler,
        }

        impl VisitorMut for QuoteVisitor<'_> {
            type Error = ErrorCode;
            type Break = ();

            fn visit_expr(&mut self, expr: &mut Expr) -> Result<VisitControl> {
                self.compiler.rewrite_sql_hole_expr(expr)?;
                Ok(VisitControl::Continue)
            }

            fn visit_identifier(&mut self, ident: &mut Identifier) -> Result<VisitControl> {
                self.compiler.rewrite_sql_hole_ident(ident)?;
                Ok(VisitControl::Continue)
            }

            // TODO(andylokandy: handle these statement)
            fn visit_statement(&mut self, stmt: &mut Statement) -> Result<VisitControl> {
                match stmt {
                    Statement::Begin => Err(ErrorCode::Unimplemented(
                        "BEGIN in script is not supported yet".to_string(),
                    )),
                    Statement::Commit => Err(ErrorCode::Unimplemented(
                        "COMMIT in script is not supported yet".to_string(),
                    )),
                    Statement::Abort => Err(ErrorCode::Unimplemented(
                        "ABORT in script is not supported yet".to_string(),
                    )),
                    Statement::Call { .. } => Err(ErrorCode::Unimplemented(
                        "CALL in script is not supported yet".to_string(),
                    )),
                    _ => Ok(VisitControl::Continue),
                }
            }
        }

        let mut stmt = stmt.clone();
        let mut visitor = QuoteVisitor { compiler: self };
        stmt.walk_mut(&mut visitor)?;

        // QUERY <stmt>, to_set
        let stmt = StatementTemplate::new(span, stmt);
        let output = vec![ScriptIR::Query { stmt, to_set }];

        Ok(output)
    }

    fn push_scope(&mut self) {
        self.scopes.push(Scope::default());
    }

    fn pop_scope(&mut self) {
        self.scopes.pop().unwrap();
    }

    fn normalize_ident(&self, ident: &Identifier) -> RefName {
        // TODO(andylokandy): use NameResolutionCtx
        RefName(ident.name.clone())
    }

    fn declare_ref(&mut self, ident: &Identifier, item: RefItem) -> Result<()> {
        let name = self.normalize_ident(ident);
        self.scopes.last_mut().unwrap().items.insert(name, item);
        Ok(())
    }

    fn declare_loop(&mut self, ident: &Identifier) -> Result<LoopItem> {
        let name = self.normalize_ident(ident);
        let continue_label = LabelRef::new(
            ident.span,
            &format!("{}_LOOP", name.0),
            &mut self.ref_allocator,
        );
        let break_label = LabelRef::new(
            ident.span,
            &format!("{}_LOOP_END", name.0),
            &mut self.ref_allocator,
        );
        let loop_item = LoopItem {
            name: Some(name),
            continue_label,
            break_label,
        };
        self.scopes.last_mut().unwrap().loop_item = Some(loop_item.clone());
        Ok(loop_item)
    }

    fn declare_anonymous_loop(&mut self, span: Span) -> Result<LoopItem> {
        let continue_label = LabelRef::new_internal(span, "LOOP", &mut self.ref_allocator);
        let break_label = LabelRef::new_internal(span, "LOOP_END", &mut self.ref_allocator);
        let loop_item = LoopItem {
            name: None,
            continue_label,
            break_label,
        };
        self.scopes.last_mut().unwrap().loop_item = Some(loop_item.clone());
        Ok(loop_item)
    }

    fn lookup_ref(&self, ident: &Identifier) -> Result<RefItem> {
        let name = self.normalize_ident(ident);
        for scope in self.scopes.iter().rev() {
            if let Some(item) = scope.items.get(&name) {
                return Ok(item.clone());
            }
        }
        Err(ErrorCode::ScriptSemanticError(format!("`{name}` is not defined")).set_span(ident.span))
    }

    fn lookup_var(&self, ident: &Identifier) -> Result<VarRef> {
        let RefItem::Var(var) = self.lookup_ref(ident)? else {
            let name = self.normalize_ident(ident);
            return Err(ErrorCode::ScriptSemanticError(format!(
                "`{name}` is not a scalar variable"
            ))
            .set_span(ident.span));
        };
        Ok(var)
    }

    fn lookup_set(&self, ident: &Identifier) -> Result<SetRef> {
        let RefItem::Set(set) = self.lookup_ref(ident)? else {
            let name = self.normalize_ident(ident);
            return Err(
                ErrorCode::ScriptSemanticError(format!("`{name}` is not a set"))
                    .set_span(ident.span),
            );
        };
        Ok(set)
    }

    fn lookup_iter(&self, ident: &Identifier) -> Result<IterRef> {
        let RefItem::Iter(iter) = self.lookup_ref(ident)? else {
            let name = self.normalize_ident(ident);
            return Err(
                ErrorCode::ScriptSemanticError(format!("`{name}` is not a row variable"))
                    .set_span(ident.span),
            );
        };
        Ok(iter)
    }

    fn lookup_loop(&self, ident: &Identifier) -> Result<LoopItem> {
        let name = self.normalize_ident(ident);
        for scope in self.scopes.iter().rev() {
            if let Some(item) = &scope.loop_item
                && item.name.as_ref() == Some(&name)
            {
                return Ok(item.clone());
            }
        }
        Err(ErrorCode::ScriptSemanticError(format!("`{name}` is not defined")).set_span(ident.span))
    }

    fn lookup_cursor(&self, ident: &Identifier) -> Result<SetRef> {
        let RefItem::Cursor(cursor) = self.lookup_ref(ident)? else {
            let name = self.normalize_ident(ident);
            return Err(
                ErrorCode::ScriptSemanticError(format!("`{name}` is not a cursor"))
                    .set_span(ident.span),
            );
        };
        Ok(cursor)
    }

    fn remove_cursor_iter(&mut self, cursor_name: &Identifier) -> Result<()> {
        let name = self.normalize_ident(cursor_name);
        // Find and remove the iterator from the current scope
        for scope in self.scopes.iter_mut().rev() {
            if scope.items.contains_key(&name)
                && matches!(scope.items.get(&name), Some(RefItem::Iter(_)))
            {
                scope.items.remove(&name);
                return Ok(());
            }
        }
        Err(
            ErrorCode::ScriptSemanticError(format!("cursor `{}` is not open", name))
                .set_span(cursor_name.span),
        )
    }

    fn current_loop(&self, span: Span) -> Result<LoopItem> {
        for scope in self.scopes.iter().rev() {
            if let Some(loop_item) = &scope.loop_item {
                return Ok(loop_item.clone());
            }
        }
        Err(ErrorCode::ScriptSemanticError("not in a loop".to_string()).set_span(span))
    }

    /// Quote `expr` of a script: its names are variables, and those of its
    /// nested SQL are SQL names, but for the script variable references it returns too, see
    /// `ScriptVarRef`.
    fn quote_expr(&mut self, expr: &Expr) -> Result<(Vec<ScriptIR>, Expr, Vec<ScriptVarRef>)> {
        struct QuoteVisitor<'a> {
            compiler: &'a mut Compiler,
            output: Vec<ScriptIR>,
            script_var_refs: Vec<ScriptVarRef>,
            query_depth: usize,
        }

        impl VisitorMut for QuoteVisitor<'_> {
            type Error = ErrorCode;
            type Break = ();

            fn visit_query(&mut self, _query: &mut Query) -> Result<VisitControl> {
                self.query_depth += 1;
                Ok(VisitControl::Continue)
            }

            fn leave_query(&mut self, _query: &mut Query) -> Result<()> {
                self.query_depth -= 1;
                Ok(())
            }

            fn visit_expr(&mut self, expr: &mut Expr) -> Result<VisitControl> {
                if self.query_depth > 0 {
                    // Nested SQL uses the same quoting rules as RESULTSET/RETURN TABLE:
                    // bare names stay SQL names, `:var` is a script variable. A name
                    // that older versions read as a value of the script is a script
                    // name, which the planner reads as the value if SQL names nothing
                    // by it.
                    if let Some(name) = self.compiler.script_var_ref(expr) {
                        if !self
                            .script_var_refs
                            .iter()
                            .any(|n| n.table == name.table && n.column == name.column)
                        {
                            self.script_var_refs.push(name);
                        }
                        mark_script_var_ref(expr);
                    }
                    self.compiler.rewrite_sql_hole_expr(expr)?;
                    return Ok(VisitControl::Continue);
                }
                match expr {
                    // Transform `variable` to `:index`.
                    Expr::ColumnRef {
                        span,
                        column:
                            ColumnRef {
                                database: None,
                                table: None,
                                column: ColumnID::Name(column),
                            },
                    } => {
                        let index = self.compiler.lookup_var(column)?;
                        *expr = Expr::Hole {
                            span: *span,
                            name: index.index.to_string(),
                        };
                    }
                    // Transform `iter.column` to `READ <iter>, <column>, to_var`, and replace the
                    // expression with `:to_var_index`.
                    Expr::ColumnRef {
                        span,
                        column:
                            ColumnRef {
                                database: None,
                                table: Some(iter),
                                column: ColumnID::Name(column),
                            },
                    } => {
                        // READ <iter>, <column>, to_var
                        let to_var = VarRef::new_internal(
                            column.span,
                            &format!("{iter}.{column}"),
                            &mut self.compiler.ref_allocator,
                        );
                        let iter = self.compiler.lookup_iter(iter)?;
                        let column = ColumnAccess::Name(self.compiler.normalize_ident(column).0);
                        self.output.push(ScriptIR::Read {
                            iter,
                            column,
                            to_var: to_var.clone(),
                        });

                        *expr = Expr::Hole {
                            span: *span,
                            name: to_var.index.to_string(),
                        };
                    }
                    Expr::Hole { span, .. } => {
                        return Err(ErrorCode::ScriptSemanticError(
                            "variable doesn't need to be quoted in this context, \
                                    try removing the colon"
                                .to_string(),
                        )
                        .set_span(*span));
                    }
                    _ => {}
                }
                Ok(VisitControl::Continue)
            }

            fn visit_identifier(&mut self, ident: &mut Identifier) -> Result<VisitControl> {
                if self.query_depth > 0 {
                    self.compiler.rewrite_sql_hole_ident(ident)?;
                    return Ok(VisitControl::Continue);
                }
                if ident.is_hole() {
                    return Err(ErrorCode::ScriptSemanticError(
                        "variable is not allowed in this context".to_string(),
                    )
                    .set_span(ident.span));
                }
                Ok(VisitControl::Continue)
            }
        }

        let mut expr = expr.clone();
        let mut visitor = QuoteVisitor {
            compiler: self,
            output: vec![],
            script_var_refs: vec![],
            query_depth: 0,
        };
        expr.walk_mut(&mut visitor)?;

        Ok((visitor.output, expr, visitor.script_var_refs))
    }
}

#[derive(Debug, Default)]
struct Scope {
    items: HashMap<RefName, RefItem>,
    loop_item: Option<LoopItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RefName(String);

impl Display for RefName {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone)]
enum RefItem {
    Var(VarRef),
    Set(SetRef),
    Iter(IterRef),
    Cursor(SetRef),
}

#[derive(Debug, Clone)]
struct LoopItem {
    name: Option<RefName>,
    continue_label: LabelRef,
    break_label: LabelRef,
}

#[derive(Default)]
pub struct RefAllocator {
    next_index: usize,
}

impl<const REFKIND: usize> Ref<REFKIND> {
    pub fn new(span: Span, name: &str, allocator: &mut RefAllocator) -> Self {
        let index = allocator.next_index;
        allocator.next_index += 1;
        Ref {
            span,
            index,
            display_name: name.to_string(),
        }
    }

    pub fn new_internal(span: Span, hint: &str, allocator: &mut RefAllocator) -> Self {
        let index = allocator.next_index;
        allocator.next_index += 1;
        Ref {
            span,
            index,
            display_name: format!("__{hint}{index}"),
        }
    }

    pub fn placeholder(index: usize) -> Self {
        Ref {
            span: None,
            index,
            display_name: format!(":{}", index),
        }
    }
}

fn wrap_eq(span: Span, lhs: Expr, rhs: Expr) -> Expr {
    Expr::BinaryOp {
        span,
        op: BinaryOperator::Eq,
        left: Box::new(lhs),
        right: Box::new(rhs),
    }
}

fn wrap_not(expr: Expr) -> Expr {
    Expr::UnaryOp {
        span: expr.span(),
        op: UnaryOperator::Not,
        expr: Box::new(expr),
    }
}

fn wrap_is_true(expr: Expr) -> Expr {
    Expr::FunctionCall {
        span: expr.span(),
        func: FunctionCall {
            distinct: false,
            name: Identifier::from_name(expr.span(), "is_true"),
            args: vec![expr],
            params: vec![],
            order_by: vec![],
            filter: None,
            window: None,
            lambda: None,
        },
    }
}

/// Mark the column reference `expr` as a script variable reference, see `ScriptVarRef`: the
/// planner reads only a marked name as one, never a name of the same spelling
/// that the statement writes otherwise, such as with `IDENTIFIER(:v)`.
fn mark_script_var_ref(expr: &mut Expr) {
    if let Expr::ColumnRef {
        column: ColumnRef {
            column: ColumnID::Name(column),
            ..
        },
        ..
    } = expr
    {
        column.ident_type = IdentifierType::ScriptVarRef;
    }
}
