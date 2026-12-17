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
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::convert_to_type_name;
use derive_visitor::VisitorMut as StatementVisitorMut;
use itertools::Itertools;

use crate::ColumnBindingBuilder;
use crate::ColumnSet;
use crate::MetadataRef;
use crate::Symbol;
use crate::Visibility;
use crate::optimizer::ir::SExpr;
use crate::plans::BoundColumnRef;
use crate::plans::EvalScalar;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;
use crate::plans::UDFCall;
use crate::plans::Udf;
use crate::plans::Visitor;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

pub(crate) struct UdfRewriter {
    metadata: MetadataRef,
    /// Arguments of udf functions
    udf_arguments: VecDeque<Vec<ScalarItem>>,
    /// Udf functions
    udf_functions: VecDeque<Vec<ScalarItem>>,
    /// Mapping: (udf function display name) -> (derived column ref)
    /// This is used to replace udf with a derived column.
    udf_functions_map: HashMap<String, BoundColumnRef>,
    /// Mapping: (udf function display name) -> (derived index)
    /// This is used to reuse already generated derived columns
    udf_functions_index_map: HashMap<String, Symbol>,
    script_udf: bool,
    /// When set, only the udf functions that read just these columns are rewritten, see
    /// `rewrite_join`.
    input_columns: Option<ColumnSet>,
}

impl UdfRewriter {
    pub(crate) fn new(metadata: MetadataRef, script_udf: bool) -> Self {
        Self {
            metadata,
            udf_arguments: Default::default(),
            udf_functions: Default::default(),
            udf_functions_map: Default::default(),
            udf_functions_index_map: Default::default(),
            script_udf,
            input_columns: None,
        }
    }

    #[recursive::recursive]
    pub(crate) fn rewrite(&mut self, s_expr: &SExpr) -> Result<SExpr> {
        let mut s_expr = s_expr.clone();
        if !s_expr.children.is_empty() {
            let mut children = Vec::with_capacity(s_expr.children.len());
            for child in s_expr.children.iter() {
                children.push(Arc::new(self.rewrite(child)?));
            }
            s_expr = s_expr.replace_children(children);
        }

        // Rewrite Udf and its arguments as derived column.
        match (*s_expr.plan).clone() {
            RelOperator::EvalScalar(mut plan) => {
                for item in &plan.items {
                    // The index of Udf item can be reused.
                    if let ScalarExpr::UDFCall(udf) = &item.scalar {
                        self.udf_functions_index_map
                            .insert(udf.display_name.clone(), item.index);
                    }
                }
                for item in &mut plan.items {
                    self.visit(&mut item.scalar)?;
                }
                let child_expr = self.create_udf_expr(s_expr.children[0].clone());
                let new_expr = SExpr::create_unary(Arc::new(plan.into()), child_expr);
                Ok(new_expr)
            }
            RelOperator::Filter(mut plan) => {
                for scalar in &mut plan.predicates {
                    self.visit(scalar)?;
                }
                let child_expr = self.create_udf_expr(s_expr.children[0].clone());
                let new_expr = SExpr::create_unary(Arc::new(plan.into()), child_expr);
                Ok(new_expr)
            }
            RelOperator::Join(plan) => self.rewrite_join(&s_expr, plan),
            RelOperator::Mutation(mut plan) => {
                for matched_evaluator in plan.matched_evaluators.iter_mut() {
                    if let Some(condition) = matched_evaluator.condition.as_mut() {
                        self.visit(condition)?;
                    }
                    if let Some(update) = matched_evaluator.update.as_mut() {
                        for scalar in update.values_mut() {
                            self.visit(scalar)?;
                        }
                    }
                }
                for unmatched_evaluator in plan.unmatched_evaluators.iter_mut() {
                    if let Some(condition) = unmatched_evaluator.condition.as_mut() {
                        self.visit(condition)?;
                    }
                    for scalar in unmatched_evaluator.values.iter_mut() {
                        self.visit(scalar)?;
                    }
                }
                let child_expr = self.create_udf_expr(s_expr.children[0].clone());
                let new_expr = SExpr::create_unary(Arc::new(plan.into()), child_expr);
                Ok(new_expr)
            }
            _ => Ok(s_expr),
        }
    }

    /// Compute the udf functions of the join conditions below the join, each in the input whose
    /// columns it reads. A join evaluates its conditions on its inputs, and its keys more than
    /// once, so a key is then a column of an input, computed once for each row.
    fn rewrite_join(&mut self, s_expr: &SExpr, mut join: Join) -> Result<SExpr> {
        let mut children = Vec::with_capacity(2);
        for child in s_expr.children() {
            self.input_columns = Some(child.derive_relational_prop()?.output_columns.clone());
            let result = join
                .equi_conditions
                .iter_mut()
                .flat_map(|condition| [&mut condition.left, &mut condition.right])
                .chain(join.non_equi_conditions.iter_mut())
                .try_for_each(|scalar| self.visit(scalar));
            self.input_columns = None;
            result?;
            children.push(self.create_udf_expr(Arc::new(child.clone())));
        }

        let reads_both_inputs = join
            .equi_conditions
            .iter()
            .flat_map(|condition| [&condition.left, &condition.right])
            .chain(join.non_equi_conditions.iter())
            .any(|scalar| self.contains_udf(scalar));
        if reads_both_inputs {
            return Err(ErrorCode::SemanticError(
                "a udf in a join condition must read the columns of only one side of the join",
            ));
        }
        let s_expr = s_expr
            .replace_plan(Arc::new(join.clone().into()))
            .replace_children(children);
        self.forget_hidden_results(&s_expr, &join.join_type)?;
        Ok(s_expr)
    }

    /// Stop reusing the udf results that the join does not output as computed: the columns of an
    /// input it fills with NULLs for unmatched rows, or of an input it does not output. A udf
    /// call above the join is then computed again there.
    fn forget_hidden_results(&mut self, s_expr: &SExpr, join_type: &JoinType) -> Result<()> {
        let output = s_expr.derive_relational_prop()?.output_columns.clone();
        for (index, child) in s_expr.children().enumerate() {
            let columns = child.derive_relational_prop()?.output_columns.clone();
            let null_extended = match join_type {
                JoinType::Left | JoinType::LeftAny | JoinType::LeftSingle | JoinType::LeftAsof => {
                    index == 1
                }
                JoinType::Right
                | JoinType::RightAny
                | JoinType::RightSingle
                | JoinType::RightAsof => index == 0,
                JoinType::Full | JoinType::FullAsof => true,
                _ => false,
            };
            self.udf_functions_map.retain(|_, column| {
                let index = column.column.index;
                !columns.contains(&index) || (!null_extended && output.contains(&index))
            });
        }
        Ok(())
    }

    /// Whether `scalar` still calls a udf function this rewriter computes.
    fn contains_udf(&self, scalar: &ScalarExpr) -> bool {
        struct ContainsUdf {
            script_udf: bool,
            found: bool,
        }

        impl<'a> Visitor<'a> for ContainsUdf {
            fn visit_udf_call(&mut self, udf: &'a UDFCall) -> Result<()> {
                self.found |= udf.udf_type.match_type(self.script_udf);
                udf.arguments.iter().try_for_each(|arg| self.visit(arg))
            }
        }

        let mut visitor = ContainsUdf {
            script_udf: self.script_udf,
            found: false,
        };
        visitor.visit(scalar).unwrap();
        visitor.found
    }

    /// Whether this rewriter computes `udf` in the current operator.
    fn is_rewritten(&self, udf: &UDFCall) -> bool {
        udf.udf_type.match_type(self.script_udf)
            && self.input_columns.as_ref().is_none_or(|columns| {
                udf.arguments
                    .iter()
                    .all(|arg| arg.used_columns().is_subset(columns))
            })
    }

    fn create_udf_expr(&mut self, mut child_expr: Arc<SExpr>) -> Arc<SExpr> {
        // TODO: handle nested udf function as arguments.
        while !self.udf_functions.is_empty() {
            if !self.udf_arguments.is_empty() {
                // Add an EvalScalar for the arguments of Udf.
                let mut scalar_items = self.udf_arguments.pop_front().unwrap();
                scalar_items.sort_by_key(|item| item.index);
                let eval_scalar = EvalScalar {
                    items: scalar_items,
                };

                child_expr = Arc::new(SExpr::create_unary(
                    Arc::new(eval_scalar.into()),
                    child_expr,
                ));
            }

            let udf_functions = self.udf_functions.pop_front().unwrap();
            let udf_plan = Udf {
                items: udf_functions,
                script_udf: self.script_udf,
            };
            child_expr = Arc::new(SExpr::create_unary(Arc::new(udf_plan.into()), child_expr));
        }
        child_expr
    }
}

impl<'a> VisitorMut<'a> for UdfRewriter {
    fn visit(&mut self, expr: &'a mut ScalarExpr) -> Result<()> {
        walk_expr_mut(self, expr)?;
        // replace udf with derived column
        if let ScalarExpr::UDFCall(udf) = expr {
            if let Some(column_ref) = self.udf_functions_map.get(&udf.display_name) {
                *expr = ScalarExpr::BoundColumnRef(column_ref.clone());
            } else if self.is_rewritten(udf) {
                return Err(ErrorCode::Internal("Rewrite udf function failed"));
            }
        }
        Ok(())
    }

    fn visit_udf_call(&mut self, udf: &'a mut UDFCall) -> Result<()> {
        if !self.is_rewritten(udf) {
            return Ok(());
        }
        if self.udf_functions_map.contains_key(&udf.display_name) {
            return Ok(());
        }

        let mut udf_arguments = Vec::with_capacity(udf.arguments.len());

        for (i, arg) in udf.arguments.iter_mut().enumerate() {
            self.visit(arg)?;

            let new_column_ref = if let ScalarExpr::BoundColumnRef(column_ref) = &arg {
                column_ref.clone()
            } else {
                let name = format!("{}_arg_{}", udf.display_name, i);
                let data_type = arg.data_type().into_owned();
                let index = self
                    .metadata
                    .write()
                    .add_derived_column(name.clone(), data_type.clone());

                // Generate a ColumnBinding for each argument of udf function
                let column = ColumnBindingBuilder::new(
                    name,
                    index,
                    Box::new(data_type),
                    Visibility::Visible,
                )
                .build();

                BoundColumnRef {
                    span: arg.span(),
                    column,
                }
            };

            udf_arguments.push(ScalarItem {
                index: new_column_ref.column.index,
                scalar: arg.clone(),
            });
            *arg = new_column_ref.into();
        }

        self.udf_arguments.push_back(udf_arguments);

        let index = match self.udf_functions_index_map.get(&udf.display_name) {
            Some(index) => *index,
            None => self
                .metadata
                .write()
                .add_derived_column(udf.display_name.clone(), (*udf.return_type).clone()),
        };

        // Generate a ColumnBinding for the udf function
        let column = ColumnBindingBuilder::new(
            udf.display_name.clone(),
            index,
            udf.return_type.clone(),
            Visibility::Visible,
        )
        .build();

        let replaced_column = BoundColumnRef {
            span: udf.span,
            column,
        };

        self.udf_functions_map
            .insert(udf.display_name.clone(), replaced_column);
        self.udf_functions.push_back(vec![ScalarItem {
            index,
            scalar: udf.clone().into(),
        }]);

        Ok(())
    }
}

#[derive(StatementVisitorMut)]
#[visitor(Expr(exit))]
pub struct UDFArgVisitor<'a> {
    arg_types: &'a [(String, TableDataType)],
    args: &'a [Expr],
}

impl<'a> UDFArgVisitor<'a> {
    pub fn new(arg_types: &'a [(String, TableDataType)], args: &'a [Expr]) -> Self {
        Self { arg_types, args }
    }

    fn exit_expr(&mut self, expr: &mut Expr) {
        if let Expr::ColumnRef { span, column } = expr {
            if column.database.is_some() || column.table.is_some() {
                return;
            }
            assert_eq!(self.arg_types.len(), self.args.len());
            let Some((pos, (_, ty))) = self
                .arg_types
                .iter()
                .find_position(|(name, _)| name == column.column.name())
            else {
                return;
            };

            *expr = Expr::Cast {
                span: *span,
                expr: Box::new(self.args[pos].clone()),
                target_type: convert_to_type_name(&DataType::from(ty)),
                pg_style: false,
            }
        }
    }
}
