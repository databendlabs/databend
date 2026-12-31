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
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Display;
use std::fmt::Formatter;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Bound;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::OnceLock;

use databend_common_ast::Range;
use databend_common_ast::Span;
use databend_common_ast::ast::BinaryOperator;
use databend_common_catalog::catalog::Catalog;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AutoIncrementExpr;
use databend_common_expression::Function;
use databend_common_expression::FunctionID;
use databend_common_expression::FunctionKind;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SEARCH_MATCHED_COL_NAME;
use databend_common_expression::SEARCH_SCORE_COL_NAME;
use databend_common_expression::Scalar;
use databend_common_expression::VECTOR_SCORE_COL_NAME;
use databend_common_expression::aggregate_function::AggregateBoundOrderByItem;
use databend_common_expression::aggregate_function::AggregateBoundOrderBySource;
use databend_common_expression::type_check;
use databend_common_expression::type_check::CallArg;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::AutoIncrementKey;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::masked_headers_for_debug;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::schema::GetSequenceNextValueReq;
use databend_common_meta_app::schema::SequenceIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::GrantObjectVisibilityChecker;
use educe::Educe;
use enum_as_inner::EnumAsInner;
use itertools::Itertools;

use super::WindowFuncFrame;
use super::WindowFuncType;
use crate::ColumnSet;
use crate::IndexType;
use crate::MetadataRef;
use crate::Symbol;
use crate::binder::ColumnBinding;
use crate::optimizer::ir::SExpr;

#[derive(Debug)]
pub enum ScalarExpr {
    BoundColumnRef(BoundColumnRef),
    ConstantExpr(ConstantExpr),
    // A special case of constant expr that has been type checked before
    TypedConstantExpr(ConstantExpr, DataType),
    WindowFunction(WindowFunc),
    AggregateFunction(AggregateFunction),
    LambdaFunction(LambdaFunc),
    FunctionCall(FunctionCall),
    CastExpr(CastExpr),
    SubqueryExpr(SubqueryExpr),
    UDFCall(UDFCall),
    UDAFCall(UDAFCall),
    UDFLambdaCall(UDFLambdaCall),
    AsyncFunctionCall(AsyncFunctionCall),
}

impl Clone for ScalarExpr {
    #[recursive::recursive]
    fn clone(&self) -> Self {
        match self {
            ScalarExpr::BoundColumnRef(v) => ScalarExpr::BoundColumnRef(v.clone()),
            ScalarExpr::ConstantExpr(v) => ScalarExpr::ConstantExpr(v.clone()),
            ScalarExpr::TypedConstantExpr(v, t) => {
                ScalarExpr::TypedConstantExpr(v.clone(), t.clone())
            }
            ScalarExpr::WindowFunction(v) => ScalarExpr::WindowFunction(v.clone()),
            ScalarExpr::AggregateFunction(v) => ScalarExpr::AggregateFunction(v.clone()),
            ScalarExpr::LambdaFunction(v) => ScalarExpr::LambdaFunction(v.clone()),
            ScalarExpr::FunctionCall(v) => ScalarExpr::FunctionCall(v.clone()),
            ScalarExpr::CastExpr(v) => ScalarExpr::CastExpr(v.clone()),
            ScalarExpr::SubqueryExpr(v) => ScalarExpr::SubqueryExpr(v.clone()),
            ScalarExpr::UDFCall(v) => ScalarExpr::UDFCall(v.clone()),
            ScalarExpr::UDFLambdaCall(v) => ScalarExpr::UDFLambdaCall(v.clone()),
            ScalarExpr::UDAFCall(v) => ScalarExpr::UDAFCall(v.clone()),
            ScalarExpr::AsyncFunctionCall(v) => ScalarExpr::AsyncFunctionCall(v.clone()),
        }
    }
}

impl Eq for ScalarExpr {}

impl PartialEq for ScalarExpr {
    #[recursive::recursive]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ScalarExpr::BoundColumnRef(l), ScalarExpr::BoundColumnRef(r)) => {
                l.column.index == r.column.index && l.column.table_index == r.column.table_index
            }
            (ScalarExpr::ConstantExpr(l), ScalarExpr::ConstantExpr(r)) => l.eq(r),
            (ScalarExpr::TypedConstantExpr(l, lt), ScalarExpr::TypedConstantExpr(r, rt)) => {
                l.eq(r) && lt.eq(rt)
            }
            (ScalarExpr::WindowFunction(l), ScalarExpr::WindowFunction(r)) => l.eq(r),
            (ScalarExpr::AggregateFunction(l), ScalarExpr::AggregateFunction(r)) => l.eq(r),
            (ScalarExpr::LambdaFunction(l), ScalarExpr::LambdaFunction(r)) => l.eq(r),
            (ScalarExpr::FunctionCall(l), ScalarExpr::FunctionCall(r)) => l.eq(r),
            (ScalarExpr::CastExpr(l), ScalarExpr::CastExpr(r)) => l.eq(r),
            (ScalarExpr::SubqueryExpr(l), ScalarExpr::SubqueryExpr(r)) => l.eq(r),
            (ScalarExpr::UDFCall(l), ScalarExpr::UDFCall(r)) => l.eq(r),
            (ScalarExpr::UDFLambdaCall(l), ScalarExpr::UDFLambdaCall(r)) => l.eq(r),
            (ScalarExpr::UDAFCall(l), ScalarExpr::UDAFCall(r)) => l.eq(r),
            (ScalarExpr::AsyncFunctionCall(l), ScalarExpr::AsyncFunctionCall(r)) => l.eq(r),
            _ => false,
        }
    }
}

impl Hash for ScalarExpr {
    #[recursive::recursive]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            ScalarExpr::BoundColumnRef(v) => {
                v.column.index.hash(state);
                v.column.table_index.hash(state);
            }
            ScalarExpr::ConstantExpr(v) => v.hash(state),
            ScalarExpr::TypedConstantExpr(v, dt) => {
                v.hash(state);
                dt.hash(state);
            }
            ScalarExpr::WindowFunction(v) => v.hash(state),
            ScalarExpr::AggregateFunction(v) => v.hash(state),
            ScalarExpr::LambdaFunction(v) => v.hash(state),
            ScalarExpr::FunctionCall(v) => v.hash(state),
            ScalarExpr::CastExpr(v) => v.hash(state),
            ScalarExpr::SubqueryExpr(v) => v.hash(state),
            ScalarExpr::UDFCall(v) => v.hash(state),
            ScalarExpr::UDFLambdaCall(v) => v.hash(state),
            ScalarExpr::UDAFCall(v) => v.hash(state),
            ScalarExpr::AsyncFunctionCall(v) => v.hash(state),
        }
    }
}

impl ScalarExpr {
    pub fn is_aggregate(&self) -> bool {
        matches!(
            self,
            ScalarExpr::AggregateFunction(_) | ScalarExpr::UDAFCall(_)
        )
    }

    pub fn data_type(&self) -> Cow<'_, DataType> {
        match self {
            ScalarExpr::BoundColumnRef(column) => Cow::Borrowed(column.column.data_type.as_ref()),
            ScalarExpr::ConstantExpr(constant) => {
                Cow::Owned(constant.value.as_ref().infer_data_type())
            }
            ScalarExpr::TypedConstantExpr(_, data_type) => Cow::Borrowed(data_type),
            ScalarExpr::WindowFunction(window) => Cow::Owned(window.func.return_type()),
            ScalarExpr::AggregateFunction(aggregate) => {
                Cow::Borrowed(aggregate.return_type.as_ref())
            }
            ScalarExpr::LambdaFunction(function) => Cow::Borrowed(function.return_type.as_ref()),
            ScalarExpr::FunctionCall(function) => Cow::Borrowed(function.return_type.as_ref()),
            ScalarExpr::CastExpr(cast) => Cow::Borrowed(cast.target_type.as_ref()),
            ScalarExpr::SubqueryExpr(subquery) => Cow::Owned(subquery.output_data_type()),
            ScalarExpr::UDFCall(udf) => Cow::Borrowed(udf.return_type.as_ref()),
            ScalarExpr::UDAFCall(udaf) => Cow::Borrowed(udaf.return_type.as_ref()),
            ScalarExpr::UDFLambdaCall(udf) => udf.scalar.data_type(),
            ScalarExpr::AsyncFunctionCall(function) => Cow::Borrowed(function.return_type.as_ref()),
        }
    }

    pub fn passthrough_nullable_type<'a>(
        data_type: DataType,
        arguments: impl IntoIterator<Item = &'a ScalarExpr>,
    ) -> DataType {
        if arguments
            .into_iter()
            .any(|argument| argument.data_type().is_nullable_or_null())
        {
            data_type.wrap_nullable()
        } else {
            data_type
        }
    }

    pub fn used_columns(&self) -> ColumnSet {
        let mut columns = ColumnSet::new();
        self.collect_used_columns(&mut columns);
        columns
    }

    pub fn collect_used_columns<C>(&self, columns: &mut C)
    where C: Extend<Symbol> {
        struct UsedColumnsVisitor<'a, C> {
            columns: &'a mut C,
        }

        impl<'a, C> Visitor<'a> for UsedColumnsVisitor<'_, C>
        where C: Extend<Symbol>
        {
            fn visit_bound_column_ref(&mut self, col: &'a BoundColumnRef) -> Result<()> {
                self.columns.extend(std::iter::once(col.column.index));
                Ok(())
            }

            fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
                self.columns.extend(subquery.outer_columns.iter().copied());
                if let Some(child_expr) = subquery.child_expr.as_ref() {
                    self.visit(child_expr)?;
                }
                Ok(())
            }
        }

        let mut visitor = UsedColumnsVisitor { columns };
        visitor.visit(self).unwrap();
    }

    pub fn is_deterministic(&self) -> bool {
        match self {
            ScalarExpr::BoundColumnRef(_)
            | ScalarExpr::ConstantExpr(_)
            | ScalarExpr::TypedConstantExpr(_, _) => true,
            ScalarExpr::FunctionCall(func) => {
                if let Some(property) = BUILTIN_FUNCTIONS.get_property(&func.func_name) {
                    if property.kind == FunctionKind::SRF || !property.is_deterministic() {
                        return false;
                    }
                }
                func.arguments.iter().all(ScalarExpr::is_deterministic)
            }
            ScalarExpr::CastExpr(cast) => cast.argument.is_deterministic(),
            _ => false,
        }
    }

    // Get used tables in ScalarExpr
    pub fn used_tables(&self) -> Result<Vec<IndexType>> {
        struct UsedTablesVisitor {
            tables: Vec<IndexType>,
        }

        impl<'a> Visitor<'a> for UsedTablesVisitor {
            fn visit_bound_column_ref(&mut self, col: &'a BoundColumnRef) -> Result<()> {
                if let Some(table_index) = col.column.table_index {
                    self.tables.push(table_index);
                }
                Ok(())
            }
        }

        let mut visitor = UsedTablesVisitor { tables: vec![] };
        visitor.visit(self)?;
        Ok(visitor.tables)
    }

    pub fn span(&self) -> Span {
        match self {
            ScalarExpr::BoundColumnRef(expr) => expr.span,
            ScalarExpr::ConstantExpr(expr) => expr.span,
            ScalarExpr::TypedConstantExpr(expr, _) => expr.span,
            ScalarExpr::FunctionCall(expr) => expr.span.or_else(|| {
                let (start, end) = expr
                    .arguments
                    .iter()
                    .filter_map(|x| x.span())
                    .flat_map(|span| [span.start, span.end])
                    .minmax()
                    .into_option()?;
                Some(Range { start, end })
            }),
            ScalarExpr::WindowFunction(expr) => expr.span,
            ScalarExpr::AggregateFunction(expr) => expr.span,
            ScalarExpr::LambdaFunction(expr) => expr.span,
            ScalarExpr::CastExpr(expr) => expr.span.or(expr.argument.span()),
            ScalarExpr::SubqueryExpr(expr) => expr.span,
            ScalarExpr::UDFCall(expr) => expr.span,
            ScalarExpr::UDFLambdaCall(expr) => expr.span,
            ScalarExpr::UDAFCall(expr) => expr.span,
            ScalarExpr::AsyncFunctionCall(expr) => expr.span,
        }
    }

    /// Returns true if the expression can be evaluated from a row of data.
    pub fn evaluable(&self) -> bool {
        self.is_compile_time_evaluable() && !self.contains_nextval()
    }

    /// Returns true if the expression can be evaluated at compile time.
    pub fn is_compile_time_evaluable(&self) -> bool {
        let mut visitor = CompileTimeEvaluableVisitor { evaluable: true };
        visitor.visit(self).unwrap();
        visitor.evaluable
    }

    /// Returns true if the expression contains the `nextval` async function.
    pub fn contains_nextval(&self) -> bool {
        let mut visitor = ContainsNextvalVisitor { has_nextval: false };
        visitor.visit(self).unwrap();
        visitor.has_nextval
    }

    pub fn replace_column(&mut self, old: Symbol, new: Symbol) -> Result<()> {
        self.replace_columns(|column| Ok(if column == old { new } else { column }))
    }

    pub fn replace_columns<F>(&mut self, replace: F) -> Result<()>
    where F: FnMut(Symbol) -> Result<Symbol> {
        struct ReplaceColumnsVisitor<F> {
            replace: F,
        }

        impl<F> VisitorMut<'_> for ReplaceColumnsVisitor<F>
        where F: FnMut(Symbol) -> Result<Symbol>
        {
            fn visit_bound_column_ref(&mut self, col: &mut BoundColumnRef) -> Result<()> {
                col.column.index = (self.replace)(col.column.index)?;
                Ok(())
            }
        }

        ReplaceColumnsVisitor { replace }.visit(self)
    }

    pub fn replace_column_binding(
        &mut self,
        old: Symbol,
        new_column: &ColumnBinding,
    ) -> Result<()> {
        struct ReplaceColumnBindingVisitor<'a> {
            old: Symbol,
            new_column: &'a ColumnBinding,
        }

        impl VisitorMut<'_> for ReplaceColumnBindingVisitor<'_> {
            fn visit_bound_column_ref(&mut self, col: &mut BoundColumnRef) -> Result<()> {
                if col.column.index == self.old {
                    col.column = self.new_column.clone();
                }
                Ok(())
            }
        }

        let mut visitor = ReplaceColumnBindingVisitor { old, new_column };
        visitor.visit(self)?;
        Ok(())
    }

    pub fn replace_sub_scalar(
        &mut self,
        from_scalar: ScalarExpr,
        to_scalar: ScalarExpr,
    ) -> Result<()> {
        struct ReplaceColumnVisitor {
            from_scalar: ScalarExpr,
            to_scalar: ScalarExpr,
        }

        impl VisitorMut<'_> for ReplaceColumnVisitor {
            fn visit(&mut self, expr: &mut ScalarExpr) -> Result<()> {
                if expr == &self.from_scalar {
                    *expr = self.to_scalar.clone();
                    return Ok(());
                }
                walk_expr_mut(self, expr)
            }
        }

        let mut visitor = ReplaceColumnVisitor {
            from_scalar,
            to_scalar,
        };
        visitor.visit(self)?;
        Ok(())
    }

    pub fn replace_column_with_scalar(
        &mut self,
        old: Symbol,
        new_scalar: &ScalarExpr,
    ) -> Result<()> {
        struct ReplaceColumnVisitor<'a> {
            old: Symbol,
            new_scalar: &'a ScalarExpr,
        }

        impl VisitorMut<'_> for ReplaceColumnVisitor<'_> {
            fn visit(&mut self, expr: &mut ScalarExpr) -> Result<()> {
                if matches!(expr, ScalarExpr::BoundColumnRef(col) if col.column.index == self.old) {
                    *expr = self.new_scalar.clone();
                    return Ok(());
                }
                walk_expr_mut(self, expr)
            }
        }

        let mut visitor = ReplaceColumnVisitor { old, new_scalar };
        visitor.visit(self)?;
        Ok(())
    }

    pub fn columns_and_data_types(&self, metadata: MetadataRef) -> HashMap<Symbol, DataType> {
        struct UsedColumnsVisitor {
            columns: HashMap<Symbol, DataType>,
            metadata: MetadataRef,
        }

        impl<'a> Visitor<'a> for UsedColumnsVisitor {
            fn visit_bound_column_ref(&mut self, col: &'a BoundColumnRef) -> Result<()> {
                self.columns
                    .insert(col.column.index, *col.column.data_type.clone());
                Ok(())
            }

            fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
                for idx in subquery.outer_columns.iter() {
                    self.columns
                        .insert(*idx, self.metadata.read().column(*idx).data_type());
                }
                if let Some(child_expr) = subquery.child_expr.as_ref() {
                    self.visit(child_expr)?;
                }
                Ok(())
            }
        }

        let mut visitor = UsedColumnsVisitor {
            columns: HashMap::new(),
            metadata,
        };
        visitor.visit(self).unwrap();
        visitor.columns
    }

    pub fn has_one_column_ref(&self) -> bool {
        struct BoundColumnRefVisitor {
            has_column_ref: bool,
            num_column_ref: usize,
        }

        impl<'a> Visitor<'a> for BoundColumnRefVisitor {
            fn visit_bound_column_ref(&mut self, _col: &'a BoundColumnRef) -> Result<()> {
                self.has_column_ref = true;
                self.num_column_ref += 1;
                Ok(())
            }
        }

        let mut visitor = BoundColumnRefVisitor {
            has_column_ref: false,
            num_column_ref: 0,
        };
        visitor.visit(self).unwrap();
        visitor.has_column_ref && visitor.num_column_ref == 1
    }

    pub fn unify_to_data_type(self, data_type: &DataType) -> Self {
        match self {
            ScalarExpr::ConstantExpr(ref constant_expr) => {
                let infer_type = constant_expr.value.as_ref().infer_data_type();
                if &infer_type != data_type {
                    let cast_expr = CastExpr {
                        span: None,
                        is_try: false,
                        argument: Box::new(self),
                        target_type: Box::new(data_type.clone()),
                    };
                    ScalarExpr::CastExpr(cast_expr)
                } else {
                    self
                }
            }
            other => ScalarExpr::CastExpr(CastExpr {
                span: None,
                is_try: false,
                argument: Box::new(other),
                target_type: Box::new(data_type.clone()),
            }),
        }
    }

    pub fn get_udf_names(&self) -> Result<HashSet<&String>> {
        struct FindUdfNamesVisitor<'a> {
            udfs: HashSet<&'a String>,
        }

        impl<'a> Visitor<'a> for FindUdfNamesVisitor<'a> {
            fn visit_udf_call(&mut self, udf: &'a UDFCall) -> Result<()> {
                for expr in &udf.arguments {
                    self.visit(expr)?;
                }

                self.udfs.insert(&udf.name);
                Ok(())
            }

            fn visit_udf_lambda_call(&mut self, udf: &'a UDFLambdaCall) -> Result<()> {
                self.visit(&udf.scalar)?;
                self.udfs.insert(&udf.func_name);
                Ok(())
            }
        }

        let mut find_udfs = FindUdfNamesVisitor {
            udfs: HashSet::new(),
        };
        find_udfs.visit(self)?;
        Ok(find_udfs.udfs)
    }

    pub fn has_subquery(&self) -> bool {
        struct HasSubqueryVisitor {
            has_subquery: bool,
        }

        impl<'a> Visitor<'a> for HasSubqueryVisitor {
            fn visit_subquery(&mut self, _: &'a SubqueryExpr) -> Result<()> {
                self.has_subquery = true;
                Ok(())
            }
        }

        let mut has_subquery = HasSubqueryVisitor {
            has_subquery: false,
        };
        has_subquery.visit(self).unwrap();
        has_subquery.has_subquery
    }

    pub fn has_set_returning_function(&self) -> bool {
        struct HasSetReturningFunctionVisitor {
            has_set_returning_function: bool,
        }

        impl<'a> Visitor<'a> for HasSetReturningFunctionVisitor {
            fn visit_function_call(&mut self, func: &'a FunctionCall) -> Result<()> {
                if BUILTIN_FUNCTIONS
                    .get_property(&func.func_name)
                    .map(|property| property.kind == FunctionKind::SRF)
                    .unwrap_or(false)
                {
                    self.has_set_returning_function = true;
                    return Ok(());
                }

                for expr in &func.arguments {
                    self.visit(expr)?;
                }
                Ok(())
            }
        }

        let mut visitor = HasSetReturningFunctionVisitor {
            has_set_returning_function: false,
        };
        visitor.visit(self).unwrap();
        visitor.has_set_returning_function
    }

    /// Whether the result for a row may depend on the other input rows, e.g. through
    /// `running_difference` or `nextval`. Removing input rows before such an expression is
    /// evaluated can change its result for the remaining rows, so filters must not be moved
    /// below it.
    pub fn depends_on_other_rows(&self) -> bool {
        struct DependsOnOtherRowsVisitor {
            depends_on_other_rows: bool,
        }

        impl<'a> Visitor<'a> for DependsOnOtherRowsVisitor {
            fn visit_function_call(&mut self, func: &'a FunctionCall) -> Result<()> {
                if BUILTIN_FUNCTIONS
                    .get_property(&func.func_name)
                    .is_some_and(|property| property.depends_on_other_rows)
                {
                    self.depends_on_other_rows = true;
                    return Ok(());
                }
                for expr in &func.arguments {
                    self.visit(expr)?;
                }
                Ok(())
            }

            fn visit_async_function_call(&mut self, func: &'a AsyncFunctionCall) -> Result<()> {
                if func.func_arg.depends_on_other_rows() {
                    self.depends_on_other_rows = true;
                    return Ok(());
                }
                for expr in &func.arguments {
                    self.visit(expr)?;
                }
                Ok(())
            }

            fn visit_lambda_function(&mut self, lambda: &'a LambdaFunc) -> Result<()> {
                // A lambda body may be evaluated over the values of several rows at once, as
                // `json_path_transform` does.
                if remote_expr_depends_on_other_rows(&lambda.lambda_expr) {
                    self.depends_on_other_rows = true;
                    return Ok(());
                }
                for expr in &lambda.args {
                    self.visit(expr)?;
                }
                Ok(())
            }
        }

        fn remote_expr_depends_on_other_rows(expr: &RemoteExpr) -> bool {
            match expr {
                RemoteExpr::Constant { .. } | RemoteExpr::ColumnRef { .. } => false,
                RemoteExpr::Cast { expr, .. } => remote_expr_depends_on_other_rows(expr),
                RemoteExpr::FunctionCall { id, args, .. } => {
                    BUILTIN_FUNCTIONS
                        .get_property(&id.name())
                        .is_some_and(|property| property.depends_on_other_rows)
                        || args.iter().any(remote_expr_depends_on_other_rows)
                }
                RemoteExpr::LambdaFunctionCall {
                    args, lambda_expr, ..
                } => {
                    remote_expr_depends_on_other_rows(lambda_expr)
                        || args.iter().any(remote_expr_depends_on_other_rows)
                }
            }
        }

        let mut visitor = DependsOnOtherRowsVisitor {
            depends_on_other_rows: false,
        };
        visitor.visit(self).unwrap();
        visitor.depends_on_other_rows
    }

    pub fn collect_subquery(&self, result: &mut Vec<SubqueryExpr>) {
        struct CollectSubQuery<'a> {
            subquerys: &'a mut Vec<SubqueryExpr>,
        }

        impl<'a> Visitor<'a> for CollectSubQuery<'a> {
            fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
                self.subquerys.push(subquery.clone());
                Ok(())
            }
        }

        let mut visitor = CollectSubQuery { subquerys: result };
        visitor.visit(self).unwrap();
    }
}

struct CompileTimeEvaluableVisitor {
    evaluable: bool,
}

struct ContainsNextvalVisitor {
    has_nextval: bool,
}

impl<'a> Visitor<'a> for CompileTimeEvaluableVisitor {
    fn visit_function_call(&mut self, func: &'a FunctionCall) -> Result<()> {
        // `grouping` is a placeholder until the aggregate rewriter replaces it.
        if func.func_name.eq_ignore_ascii_case("grouping")
            || BUILTIN_FUNCTIONS
                .get_property(&func.func_name)
                .map(|property| property.kind == FunctionKind::SRF)
                .unwrap_or(false)
        {
            self.evaluable = false;
        } else {
            for expr in &func.arguments {
                self.visit(expr)?;
            }
        }
        Ok(())
    }
    fn visit_window_function(&mut self, _: &'a WindowFunc) -> Result<()> {
        self.evaluable = false;
        Ok(())
    }
    fn visit_aggregate_function(&mut self, _: &'a AggregateFunction) -> Result<()> {
        self.evaluable = false;
        Ok(())
    }
    fn visit_subquery(&mut self, _: &'a SubqueryExpr) -> Result<()> {
        self.evaluable = false;
        Ok(())
    }
    fn visit_udf_call(&mut self, _: &'a UDFCall) -> Result<()> {
        self.evaluable = false;
        Ok(())
    }
    fn visit_udaf_call(&mut self, _: &'a UDAFCall) -> Result<()> {
        self.evaluable = false;
        Ok(())
    }
    fn visit_udf_lambda_call(&mut self, _: &'a UDFLambdaCall) -> Result<()> {
        self.evaluable = false;
        Ok(())
    }
    fn visit_async_function_call(&mut self, func: &'a AsyncFunctionCall) -> Result<()> {
        if func.func_name != "nextval" {
            self.evaluable = false;
        }
        Ok(())
    }
}

impl<'a> Visitor<'a> for ContainsNextvalVisitor {
    fn visit(&mut self, expr: &'a ScalarExpr) -> Result<()> {
        if self.has_nextval {
            return Ok(());
        }
        walk_expr(self, expr)
    }

    fn visit_async_function_call(&mut self, func: &'a AsyncFunctionCall) -> Result<()> {
        if func.func_name == "nextval" {
            self.has_nextval = true;
        } else {
            for expr in &func.arguments {
                self.visit(expr)?;
            }
        }
        Ok(())
    }
}

impl From<BoundColumnRef> for ScalarExpr {
    fn from(v: BoundColumnRef) -> Self {
        Self::BoundColumnRef(v)
    }
}

impl TryFrom<ScalarExpr> for BoundColumnRef {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::BoundColumnRef(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to BoundColumnRef",
            ))
        }
    }
}

impl From<ConstantExpr> for ScalarExpr {
    fn from(v: ConstantExpr) -> Self {
        Self::ConstantExpr(v)
    }
}

impl TryFrom<ScalarExpr> for ConstantExpr {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::ConstantExpr(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to ConstantExpr",
            ))
        }
    }
}

impl From<AggregateFunction> for ScalarExpr {
    fn from(v: AggregateFunction) -> Self {
        Self::AggregateFunction(v)
    }
}

impl TryFrom<ScalarExpr> for AggregateFunction {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::AggregateFunction(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to AggregateFunction",
            ))
        }
    }
}

impl From<WindowFunc> for ScalarExpr {
    fn from(v: WindowFunc) -> Self {
        Self::WindowFunction(v)
    }
}

impl TryFrom<ScalarExpr> for WindowFunc {
    type Error = ErrorCode;

    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::WindowFunction(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal("Cannot downcast Scalar to WindowFunc"))
        }
    }
}

impl From<LambdaFunc> for ScalarExpr {
    fn from(v: LambdaFunc) -> Self {
        Self::LambdaFunction(v)
    }
}

impl TryFrom<ScalarExpr> for LambdaFunc {
    type Error = ErrorCode;

    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::LambdaFunction(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal("Cannot downcast Scalar to LambdaFunc"))
        }
    }
}

impl From<FunctionCall> for ScalarExpr {
    fn from(v: FunctionCall) -> Self {
        Self::FunctionCall(v)
    }
}

impl TryFrom<ScalarExpr> for FunctionCall {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::FunctionCall(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to FunctionCall",
            ))
        }
    }
}

impl From<CastExpr> for ScalarExpr {
    fn from(v: CastExpr) -> Self {
        Self::CastExpr(v)
    }
}

impl TryFrom<ScalarExpr> for CastExpr {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::CastExpr(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal("Cannot downcast Scalar to CastExpr"))
        }
    }
}

impl From<SubqueryExpr> for ScalarExpr {
    fn from(v: SubqueryExpr) -> Self {
        Self::SubqueryExpr(v)
    }
}

impl TryFrom<ScalarExpr> for SubqueryExpr {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::SubqueryExpr(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to SubqueryExpr",
            ))
        }
    }
}

impl From<UDFCall> for ScalarExpr {
    fn from(v: UDFCall) -> Self {
        Self::UDFCall(v)
    }
}

impl TryFrom<ScalarExpr> for UDFCall {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::UDFCall(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal("Cannot downcast Scalar to UDFCall"))
        }
    }
}

impl From<UDFLambdaCall> for ScalarExpr {
    fn from(v: UDFLambdaCall) -> Self {
        Self::UDFLambdaCall(v)
    }
}

impl TryFrom<ScalarExpr> for UDFLambdaCall {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::UDFLambdaCall(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to UDFLambdaCall",
            ))
        }
    }
}

impl From<UDAFCall> for ScalarExpr {
    fn from(v: UDAFCall) -> Self {
        Self::UDAFCall(v)
    }
}

impl TryFrom<ScalarExpr> for UDAFCall {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::UDAFCall(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal("Cannot downcast Scalar to UDAFCall"))
        }
    }
}

impl From<AsyncFunctionCall> for ScalarExpr {
    fn from(v: AsyncFunctionCall) -> Self {
        Self::AsyncFunctionCall(v)
    }
}

impl TryFrom<ScalarExpr> for AsyncFunctionCall {
    type Error = ErrorCode;
    fn try_from(value: ScalarExpr) -> Result<Self> {
        if let ScalarExpr::AsyncFunctionCall(value) = value {
            Ok(value)
        } else {
            Err(ErrorCode::Internal(
                "Cannot downcast Scalar to AsyncFunctionCall",
            ))
        }
    }
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct BoundColumnRef {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub column: ColumnBinding,
}

#[derive(Clone, Debug, Educe, Ord, PartialOrd)]
#[educe(PartialEq, Eq, Hash)]
pub struct ConstantExpr {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub value: Scalar,
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub enum ComparisonOp {
    Equal,
    NotEqual,
    // Greater ">"
    GT,
    // Less "<"
    LT,
    // Greater or equal ">="
    GTE,
    // Less or equal "<="
    LTE,
}

impl ComparisonOp {
    pub fn try_from_func_name(name: &str) -> Option<Self> {
        match name {
            "eq" => Some(Self::Equal),
            "noteq" => Some(Self::NotEqual),
            "gt" => Some(Self::GT),
            "lt" => Some(Self::LT),
            "gte" => Some(Self::GTE),
            "lte" => Some(Self::LTE),
            _ => None,
        }
    }

    pub fn to_func_name(&self) -> &'static str {
        match &self {
            ComparisonOp::Equal => "eq",
            ComparisonOp::NotEqual => "noteq",
            ComparisonOp::GT => "gt",
            ComparisonOp::LT => "lt",
            ComparisonOp::GTE => "gte",
            ComparisonOp::LTE => "lte",
        }
    }

    pub fn reverse(&self) -> Self {
        match &self {
            ComparisonOp::Equal => ComparisonOp::Equal,
            ComparisonOp::NotEqual => ComparisonOp::NotEqual,
            ComparisonOp::GT => ComparisonOp::LT,
            ComparisonOp::LT => ComparisonOp::GT,
            ComparisonOp::GTE => ComparisonOp::LTE,
            ComparisonOp::LTE => ComparisonOp::GTE,
        }
    }

    pub fn range_bounds<T>(&self, value: T) -> Option<(Bound<T>, Bound<T>)>
    where T: Clone {
        match self {
            ComparisonOp::Equal => Some((Bound::Included(value.clone()), Bound::Included(value))),
            ComparisonOp::NotEqual => None,
            ComparisonOp::GT => Some((Bound::Excluded(value), Bound::Unbounded)),
            ComparisonOp::LT => Some((Bound::Unbounded, Bound::Excluded(value))),
            ComparisonOp::GTE => Some((Bound::Included(value), Bound::Unbounded)),
            ComparisonOp::LTE => Some((Bound::Unbounded, Bound::Included(value))),
        }
    }
}

impl<'a> TryFrom<&'a BinaryOperator> for ComparisonOp {
    type Error = ErrorCode;

    fn try_from(op: &'a BinaryOperator) -> Result<Self> {
        match op {
            BinaryOperator::Gt => Ok(Self::GT),
            BinaryOperator::Lt => Ok(Self::LT),
            BinaryOperator::Gte => Ok(Self::GTE),
            BinaryOperator::Lte => Ok(Self::LTE),
            BinaryOperator::Eq => Ok(Self::Equal),
            BinaryOperator::NotEq => Ok(Self::NotEqual),
            _ => Err(ErrorCode::SemanticError(format!(
                "Unsupported comparison operator {op}"
            ))),
        }
    }
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub enum SubqueryComparisonOp {
    Equal,
    NotEqual,
    // Greater ">"
    GT,
    // Less "<"
    LT,
    // Greater or equal ">="
    GTE,
    // Less or equal "<="
    LTE,
    // Like operator for pattern matching
    Like(Option<String>),
}

impl SubqueryComparisonOp {
    fn to_func_name(&self) -> &'static str {
        match &self {
            SubqueryComparisonOp::Equal => "eq",
            SubqueryComparisonOp::NotEqual => "noteq",
            SubqueryComparisonOp::GT => "gt",
            SubqueryComparisonOp::LT => "lt",
            SubqueryComparisonOp::GTE => "gte",
            SubqueryComparisonOp::LTE => "lte",
            SubqueryComparisonOp::Like(_) => "like",
        }
    }

    pub fn to_func_call(
        &self,
        span: Span,
        left: ScalarExpr,
        right: ScalarExpr,
    ) -> Result<FunctionCall> {
        let mut arguments = vec![left, right];
        if let SubqueryComparisonOp::Like(Some(escape)) = self {
            arguments.push(ScalarExpr::ConstantExpr(ConstantExpr {
                span,
                value: Scalar::String(escape.clone()),
            }))
        }
        FunctionCall::new(span, self.to_func_name(), vec![], arguments)
    }
}

impl<'a> TryFrom<&'a BinaryOperator> for SubqueryComparisonOp {
    type Error = ErrorCode;

    fn try_from(op: &'a BinaryOperator) -> Result<Self> {
        match op {
            BinaryOperator::Gt => Ok(Self::GT),
            BinaryOperator::Lt => Ok(Self::LT),
            BinaryOperator::Gte => Ok(Self::GTE),
            BinaryOperator::Lte => Ok(Self::LTE),
            BinaryOperator::Eq => Ok(Self::Equal),
            BinaryOperator::NotEq => Ok(Self::NotEqual),
            BinaryOperator::Like(escape) => Ok(Self::Like(escape.clone())),
            _ => Err(ErrorCode::SemanticError(format!(
                "Unsupported subquery comparison operator {op}"
            ))),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct AggregateFunctionScalarSortDesc {
    pub expr: ScalarExpr,
    pub nulls_first: bool,
    pub asc: bool,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct AggregateFunction {
    #[educe(PartialEq(ignore), Hash(ignore))]
    pub span: Span,
    pub func_name: String,
    pub distinct: bool,
    pub params: Vec<Scalar>,
    pub args: Vec<ScalarExpr>,
    pub return_type: Box<DataType>,
    pub sort_descs: Vec<AggregateFunctionScalarSortDesc>,

    pub display_name: String,
}

impl AggregateFunction {
    pub fn bound_order_by(&self) -> Result<Vec<AggregateBoundOrderByItem>> {
        let mut input_symbols = self
            .args
            .iter()
            .map(|arg| match arg {
                ScalarExpr::BoundColumnRef(column) => Ok(column.column.index),
                _ => Err(ErrorCode::Internal(
                    "Aggregate function argument must be a BoundColumnRef".to_string(),
                )),
            })
            .collect::<Result<Vec<_>>>()?;
        self.sort_descs
            .iter()
            .map(|desc| {
                let ScalarExpr::BoundColumnRef(sort_column) = &desc.expr else {
                    return Err(ErrorCode::Internal(
                        "Aggregate function sort description must be a BoundColumnRef".to_string(),
                    ));
                };
                let index = sort_column.column.index;
                let source = match input_symbols.iter().position(|i| *i == index) {
                    Some(index) => AggregateBoundOrderBySource::Argument { index },
                    None => {
                        input_symbols.push(index);
                        AggregateBoundOrderBySource::Derived
                    }
                };
                Ok(AggregateBoundOrderByItem {
                    index,
                    source,
                    data_type: desc.expr.data_type().into_owned(),
                    nulls_first: desc.nulls_first,
                    asc: desc.asc,
                })
            })
            .collect()
    }

    pub fn exprs(&self) -> impl Iterator<Item = &ScalarExpr> {
        self.args
            .iter()
            .chain(self.sort_descs.iter().map(|desc| &desc.expr))
    }

    pub fn exprs_mut(&mut self) -> impl Iterator<Item = &mut ScalarExpr> {
        self.args
            .iter_mut()
            .chain(self.sort_descs.iter_mut().map(|desc| &mut desc.expr))
    }
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct LagLeadFunction {
    /// Is `lag` or `lead`.
    pub is_lag: bool,
    pub arg: Box<ScalarExpr>,
    pub offset: u64,
    pub default: Option<Box<ScalarExpr>>,
    pub return_type: Box<DataType>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct NthValueFunction {
    /// The nth row of the window frame (counting from 1).
    ///
    /// - Some(1): `first_value`
    /// - Some(n): `nth_value`
    /// - None: `last_value`
    pub n: Option<u64>,
    pub arg: Box<ScalarExpr>,
    pub return_type: Box<DataType>,
    pub ignore_null: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct NtileFunction {
    pub n: u64,
    pub return_type: Box<DataType>,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct WindowFunc {
    #[educe(PartialEq(ignore), Hash(ignore))]
    pub span: Span,
    pub display_name: String,
    pub partition_by: Vec<ScalarExpr>,
    pub func: WindowFuncType,
    pub order_by: Vec<WindowOrderBy>,
    pub frame: WindowFuncFrame,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct WindowOrderBy {
    pub expr: ScalarExpr,
    // Optional `ASC` or `DESC`
    pub asc: Option<bool>,
    // Optional `NULLS FIRST` or `NULLS LAST`
    pub nulls_first: Option<bool>,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct LambdaFunc {
    #[educe(PartialEq(ignore), Hash(ignore))]
    pub span: Span,
    pub func_name: String,
    pub args: Vec<ScalarExpr>,
    pub lambda_expr: Box<RemoteExpr>,
    pub lambda_display: String,
    pub return_type: Box<DataType>,
}

impl LambdaFunc {
    fn sync_return_type_nullability(&mut self, is_nullable: bool) {
        if self.return_type.is_nullable() == is_nullable {
            return;
        }

        self.return_type = Box::new(if is_nullable {
            self.return_type.wrap_nullable()
        } else {
            self.return_type.remove_nullable()
        });
    }

    pub fn with_args(&self, args: Vec<ScalarExpr>) -> Result<Self> {
        let mut lambda = self.clone();
        lambda.args = args;
        lambda.refresh_return_type()?;
        Ok(lambda)
    }

    pub fn refresh_return_type(&mut self) -> Result<()> {
        if self.func_name == "json_path_transform" {
            let [json, path, ..] = self.args.as_slice() else {
                return Err(ErrorCode::Internal(
                    "json_path_transform requires json and path arguments",
                ));
            };
            let is_nullable =
                json.data_type().is_nullable_or_null() || path.data_type().is_nullable_or_null();
            self.sync_return_type_nullability(is_nullable);
            return Ok(());
        }

        // Captured columns precede the collection argument. Planner rewrites
        // may change only the collection's outer nullability; its element, key,
        // and value types remain those used to type-check the lambda body.
        let collection_type = self
            .args
            .last()
            .ok_or_else(|| ErrorCode::Internal("lambda function requires a collection argument"))?
            .data_type();
        if self.func_name != "array_reduce" {
            self.sync_return_type_nullability(collection_type.is_nullable_or_null());
        }
        Ok(())
    }
}

#[derive(Clone, Educe)]
#[educe(Debug, PartialEq, Eq, Hash)]
pub struct FunctionCall {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub func_name: String,
    pub params: Vec<Scalar>,
    pub arguments: Vec<ScalarExpr>,
    #[educe(Debug(ignore))]
    pub return_type: Box<DataType>,
    #[educe(Debug(ignore), Hash(ignore), PartialEq(ignore))]
    pub resolved: Arc<OnceLock<ResolvedOverload>>,
}

pub struct ResolvedOverload {
    arg_types: Vec<DataType>,
    selected: (FunctionID, Arc<Function>),
}

impl ResolvedOverload {
    fn matches(&self, args: &[impl CallArg]) -> bool {
        self.arg_types.len() == args.len()
            && self
                .arg_types
                .iter()
                .zip(args)
                .all(|(arg_type, arg)| arg_type == arg.data_type())
    }
}

struct ScalarArg<'a> {
    scalar: &'a ScalarExpr,
    data_type: Cow<'a, DataType>,
    constant: Option<Cow<'a, Scalar>>,
    is_cast: bool,
}

impl<'a> ScalarArg<'a> {
    fn new(scalar: &'a ScalarExpr) -> Result<Self> {
        let arg = |data_type, constant| ScalarArg {
            scalar,
            data_type,
            constant,
            is_cast: false,
        };
        Ok(match scalar {
            ScalarExpr::ConstantExpr(constant) => arg(
                Cow::Owned(constant.value.as_ref().infer_data_type()),
                Some(Cow::Borrowed(&constant.value)),
            ),
            ScalarExpr::TypedConstantExpr(constant, data_type) => arg(
                Cow::Borrowed(data_type),
                Some(Cow::Borrowed(&constant.value)),
            ),
            ScalarExpr::CastExpr(cast) => {
                let argument = Self::new(&cast.argument)?;
                match type_check::cast_type(
                    cast.span,
                    cast.is_try,
                    &argument.data_type,
                    &cast.target_type,
                    &BUILTIN_FUNCTIONS,
                )? {
                    Some(data_type) => ScalarArg {
                        is_cast: true,
                        ..arg(Cow::Owned(data_type), None)
                    },
                    None => argument,
                }
            }
            ScalarExpr::UDFLambdaCall(udf) => Self::new(&udf.scalar)?,
            _ => arg(scalar.data_type(), None),
        })
    }
}

impl CallArg for ScalarArg<'_> {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn constant(&self) -> Option<&Scalar> {
        self.constant.as_deref()
    }

    fn contains_column(&self) -> bool {
        !self.scalar.is_column_free()
    }

    fn is_cast(&self) -> bool {
        self.is_cast
    }

    fn replace_constant(&mut self, scalar: Scalar, data_type: DataType) {
        self.constant = Some(Cow::Owned(scalar));
        self.data_type = Cow::Owned(data_type);
    }
}

impl FunctionCall {
    /// The call of `func_name` with `arguments`, typed as type checking resolves it.
    pub fn new(
        span: Span,
        func_name: impl Into<String>,
        params: Vec<Scalar>,
        arguments: Vec<ScalarExpr>,
    ) -> Result<Self> {
        let func_name = func_name.into();
        let mut resolved = Arc::default();
        let return_type =
            resolve_return_type(span, &func_name, &params, &arguments, &mut resolved)?;
        Ok(FunctionCall {
            span,
            func_name,
            params,
            arguments,
            return_type: Box::new(return_type),
            resolved,
        })
    }

    /// The return type of the call for the current arguments, resolved again, to
    /// validate the stored `return_type`. Read `return_type` for the type of the call.
    pub(crate) fn checked_return_type(&self) -> Result<DataType> {
        resolve_return_type(
            self.span,
            &self.func_name,
            &self.params,
            &self.arguments,
            &mut self.resolved.clone(),
        )
    }

    /// Resolve the call again after its arguments changed.
    pub fn refresh_return_type(&mut self) -> Result<()> {
        self.return_type = Box::new(resolve_return_type(
            self.span,
            &self.func_name,
            &self.params,
            &self.arguments,
            &mut self.resolved,
        )?);
        Ok(())
    }
}

/// The return type of `func_name` for `arguments`, as type checking resolves the call.
fn resolve_return_type(
    span: Span,
    func_name: &str,
    params: &[Scalar],
    arguments: &[ScalarExpr],
    resolved: &mut Arc<OnceLock<ResolvedOverload>>,
) -> Result<DataType> {
    let mut args = arguments
        .iter()
        .map(ScalarArg::new)
        .collect::<Result<smallvec::SmallVec<[_; 4]>>>()?;
    Ok(resolve_call(span, func_name, params, &mut args, resolved)?
        .signature
        .return_type)
}

pub(crate) fn resolve_call<'a>(
    span: Span,
    func_name: &str,
    params: &[Scalar],
    args: &mut [impl CallArg],
    resolved: &'a mut Arc<OnceLock<ResolvedOverload>>,
) -> Result<type_check::ResolvedFunction<'a>> {
    type_check::cast_integer_literal_to_operand(func_name, args, &BUILTIN_FUNCTIONS);
    match resolved.get().map(|overload| overload.matches(args)) {
        Some(true) => {
            let selected = &resolved.get().unwrap().selected;
            let name = selected.0.name();
            let (_, signature) = type_check::resolve_function_with_candidates(
                span,
                &name,
                params,
                args,
                std::slice::from_ref(selected),
                BUILTIN_FUNCTIONS.get_auto_cast_rules(&name),
                BUILTIN_FUNCTIONS.get_dynamic_cast_rules(&name),
                &BUILTIN_FUNCTIONS,
            )?;
            return Ok(type_check::ResolvedFunction {
                selected: Cow::Borrowed(selected),
                signature,
            });
        }
        Some(false) => *resolved = Arc::default(),
        None => (),
    }
    let function = type_check::resolve_function(span, func_name, params, args, &BUILTIN_FUNCTIONS)?;
    let _ = resolved.set(ResolvedOverload {
        arg_types: args.iter().map(|arg| arg.data_type().clone()).collect(),
        selected: function.selected.as_ref().clone(),
    });
    Ok(function)
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct CastExpr {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub is_try: bool,
    pub argument: Box<ScalarExpr>,
    pub target_type: Box<DataType>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum SubqueryType {
    Any,
    All,
    Scalar,
    Exists,
    NotExists,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct SubqueryExpr {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub typ: SubqueryType,
    pub subquery: Box<SExpr>,
    // The expr that is used to compare the result of the subquery (IN/ANY/ALL), such as `t1.a in (select t2.a from t2)`, t1.a is `child_expr`.
    pub child_expr: Option<Box<ScalarExpr>>,
    // Comparison operator for Any/All, such as t1.a = Any (...), `compare_op` is `=`.
    pub compare_op: Option<SubqueryComparisonOp>,
    // Output column of Any/All and scalar subqueries.
    pub output_column: ColumnBinding,
    // All output columns when a row value is compared positionally against a
    // multi-column subquery, such as `(a, b) IN (SELECT x, y FROM t)`.
    // Empty for every other subquery, including a single tuple-typed column.
    pub row_columns: Vec<ColumnBinding>,
    pub projection_index: Option<Symbol>,
    pub(crate) data_type: Box<DataType>,
    #[educe(Hash(method = "hash_column_set"))]
    pub outer_columns: ColumnSet,
    // If contain aggregation function in scalar subquery output
    pub contain_agg: Option<bool>,
}

impl SubqueryExpr {
    pub fn output_data_type(&self) -> DataType {
        match &self.typ {
            SubqueryType::Scalar => (*self.data_type).clone(),
            SubqueryType::Exists | SubqueryType::NotExists => DataType::Boolean,
            SubqueryType::Any | SubqueryType::All => {
                DataType::Nullable(Box::new(DataType::Boolean))
            }
        }
    }
}

fn hash_column_set<H: Hasher>(columns: &ColumnSet, state: &mut H) {
    columns.iter().for_each(|c| c.hash(state));
}

/// UDFCall includes script & lambda call
#[derive(Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct UDFCall {
    pub external_access_integrations: Vec<String>,
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    // name in meta
    pub name: String,
    // name in handler
    pub handler: String,
    pub headers: BTreeMap<String, String>,
    pub display_name: String,
    pub arg_types: Vec<DataType>,
    pub return_type: Box<DataType>,
    pub arguments: Vec<ScalarExpr>,
    pub udf_type: UDFType,
}

impl std::fmt::Debug for UDFCall {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UDFCall")
            .field(
                "external_access_integrations",
                &self.external_access_integrations,
            )
            .field("span", &self.span)
            .field("name", &self.name)
            .field("handler", &self.handler)
            .field("headers", &masked_headers_for_debug(&self.headers))
            .field("display_name", &self.display_name)
            .field("arg_types", &self.arg_types)
            .field("return_type", &self.return_type)
            .field("arguments", &self.arguments)
            .field("udf_type", &self.udf_type)
            .finish()
    }
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct UDAFCall {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub name: String, // name in meta
    pub display_name: String,
    pub arg_types: Vec<DataType>,
    pub state_fields: Vec<UDFField>,
    pub return_type: Box<DataType>,
    pub arguments: Vec<ScalarExpr>,
    pub udf_type: UDFType,
}

#[derive(Clone, Debug, Educe, serde::Serialize, serde::Deserialize)]
#[educe(PartialEq, Eq, Hash)]
pub struct UDFField {
    pub name: String,
    pub data_type: DataType,
}

#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum UDFLanguage {
    JavaScript,
    WebAssembly,
    Python,
}

impl FromStr for UDFLanguage {
    type Err = ErrorCode;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_lowercase().as_str() {
            "javascript" => Ok(Self::JavaScript),
            "wasm" => Ok(Self::WebAssembly),
            "python" => Ok(Self::Python),
            _ => Err(ErrorCode::BadArguments(format!(
                "Unsupported script language: {s}"
            ))),
        }
    }
}

impl Display for UDFLanguage {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            UDFLanguage::JavaScript => write!(f, "javascript"),
            UDFLanguage::WebAssembly => write!(f, "wasm"),
            UDFLanguage::Python => write!(f, "python"),
        }
    }
}

#[derive(Clone, Debug, Educe, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[educe(Hash(bound = false))]
pub struct UDFScriptCode {
    #[serde(default)]
    pub external_access_integrations: Vec<String>,
    pub language: UDFLanguage,
    pub runtime_version: String,
    #[educe(Hash(ignore))]
    pub imports_stage_info: Vec<(StageInfo, String)>,
    pub imports: Vec<String>,
    pub packages: Vec<String>,
    pub code: Arc<Box<[u8]>>,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq, serde::Deserialize, EnumAsInner)]
pub enum UDFType {
    Server(String), // server_addr
    Script(Box<UDFScriptCode>),
    // An old executing node must fail deserialization rather than ignore a
    // mandatory policy field and run under the legacy network exception.
    ScriptWithExternalAccess(Box<UDFScriptCode>),
}

impl serde::Serialize for UDFType {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        #[serde(rename = "UDFType")]
        enum Wire<'a> {
            Server(&'a str),
            Script(&'a UDFScriptCode),
            ScriptWithExternalAccess(&'a UDFScriptCode),
        }
        // Enforce fail-closed serialization even if a caller bypasses script().
        let wire = match self {
            Self::Server(address) => Wire::Server(address),
            Self::Script(code) if code.external_access_integrations.is_empty() => {
                Wire::Script(code)
            }
            Self::Script(code) | Self::ScriptWithExternalAccess(code) => {
                Wire::ScriptWithExternalAccess(code)
            }
        };
        serde::Serialize::serialize(&wire, serializer)
    }
}

impl UDFType {
    pub fn script_code(&self) -> Option<&UDFScriptCode> {
        match self {
            Self::Script(code) | Self::ScriptWithExternalAccess(code) => Some(code),
            Self::Server(_) => None,
        }
    }

    pub fn script(code: UDFScriptCode) -> Self {
        if code.external_access_integrations.is_empty() {
            Self::Script(Box::new(code))
        } else {
            Self::ScriptWithExternalAccess(Box::new(code))
        }
    }

    pub fn match_type(&self, is_script: bool) -> bool {
        match self {
            UDFType::Server(_) => !is_script,
            UDFType::Script(_) | UDFType::ScriptWithExternalAccess(_) => is_script,
        }
    }
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct UDFLambdaCall {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub func_name: String,
    pub scalar: Box<ScalarExpr>,
}

// Different kinds of asynchronous functions have different arguments.
#[derive(Clone, Debug, Educe, serde::Serialize, serde::Deserialize)]
#[educe(PartialEq, Eq, Hash)]
pub enum AsyncFunctionArgument {
    // The argument of sequence function is sequence name.
    // Used by `nextval` function to call meta's `get_sequence_next_value` api
    // to get incremental values.
    SequenceFunction(String),
    // used for auto increment calling sequence
    AutoIncrement {
        key: AutoIncrementKey,
        expr: AutoIncrementExpr,
    },
    // Used by `read_file` function to read stage files.
    ReadFile(StageFileFunctionArgument),
    // Used by `get_presigned_url` function to generate presigned download URLs.
    GetPresignedUrl(StageFileFunctionArgument),
    Sleep,
}

impl AsyncFunctionArgument {
    /// Whether the value returned for a row may depend on the calls for the other rows.
    /// Removing input rows before the call can then change the values of the remaining rows.
    pub fn depends_on_other_rows(&self) -> bool {
        match self {
            // Each call takes the next value, so a skipped row shifts the later values.
            AsyncFunctionArgument::SequenceFunction(_)
            | AsyncFunctionArgument::AutoIncrement { .. } => true,
            // The value only depends on the arguments of the row.
            AsyncFunctionArgument::ReadFile(_)
            | AsyncFunctionArgument::GetPresignedUrl(_)
            | AsyncFunctionArgument::Sleep => false,
        }
    }
}

#[derive(Clone, Debug, Educe, serde::Serialize, serde::Deserialize)]
#[educe(PartialEq, Eq, Hash)]
pub struct StageFileFunctionArgument {
    pub stage_name: Option<String>,
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub stage_info: Option<Box<StageInfo>>,
}

// Asynchronous functions are functions that need to call remote interfaces.
#[derive(Clone, Debug, Educe)]
#[educe(PartialEq(bound(false)), Eq, Hash(bound(false)))]
pub struct AsyncFunctionCall {
    #[educe(Hash(ignore), PartialEq(ignore))]
    pub span: Span,
    pub func_name: String,
    pub display_name: String,
    pub return_type: Box<DataType>,
    pub arguments: Vec<ScalarExpr>,
    pub func_arg: AsyncFunctionArgument,
}

impl AsyncFunctionCall {
    pub async fn generate(
        &self,
        tenant: Tenant,
        catalog: Arc<dyn Catalog>,
        visibility_checker: Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<Scalar> {
        match &self.func_arg {
            AsyncFunctionArgument::SequenceFunction(sequence_name) => {
                if let Some(visibility_checker) = &visibility_checker {
                    if !visibility_checker.check_seq_visibility(sequence_name) {
                        return Err(ErrorCode::PermissionDenied(format!(
                            "Permission denied: privilege ACCESS SEQUENCE is required on sequence {}",
                            sequence_name
                        )));
                    }
                }
                let req = GetSequenceNextValueReq {
                    ident: SequenceIdent::new(&tenant, sequence_name.clone()),
                    count: 1,
                };
                // Call meta's api to generate an incremental value.
                let reply = catalog
                    .get_sequence_next_value(req, &visibility_checker)
                    .await?;
                Ok(Scalar::Number(NumberScalar::UInt64(reply.start)))
            }
            AsyncFunctionArgument::AutoIncrement { key, expr } => {
                let req = GetAutoIncrementNextValueReq {
                    tenant,
                    expr: expr.clone(),
                    key: key.clone(),
                    count: 1,
                };
                // Call meta's api to generate an incremental value.
                let reply = catalog.get_autoincrement_next_value(req).await?;
                Ok(Scalar::Number(NumberScalar::UInt64(reply.start)))
            }
            AsyncFunctionArgument::Sleep => {
                Err(ErrorCode::Internal("Cannot generate sleep function"))
            }
            AsyncFunctionArgument::ReadFile(_) => {
                Err(ErrorCode::Internal("Cannot generate read_file function"))
            }
            AsyncFunctionArgument::GetPresignedUrl(_) => Err(ErrorCode::Internal(
                "Cannot generate get_presigned_url function",
            )),
        }
    }
}

pub trait Visitor<'a>: Sized {
    fn visit(&mut self, expr: &'a ScalarExpr) -> Result<()> {
        walk_expr(self, expr)
    }

    fn visit_bound_column_ref(&mut self, _col: &'a BoundColumnRef) -> Result<()> {
        Ok(())
    }
    fn visit_constant(&mut self, _constant: &'a ConstantExpr) -> Result<()> {
        Ok(())
    }
    fn visit_window_function(&mut self, window: &'a WindowFunc) -> Result<()> {
        walk_window(self, window)
    }
    fn visit_aggregate_function(&mut self, aggregate: &'a AggregateFunction) -> Result<()> {
        for expr in aggregate.exprs() {
            self.visit(expr)?;
        }
        Ok(())
    }
    fn visit_lambda_function(&mut self, lambda: &'a LambdaFunc) -> Result<()> {
        for expr in &lambda.args {
            self.visit(expr)?;
        }
        Ok(())
    }
    fn visit_function_call(&mut self, func: &'a FunctionCall) -> Result<()> {
        for expr in &func.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }
    fn visit_cast(&mut self, cast: &'a CastExpr) -> Result<()> {
        self.visit(&cast.argument)?;
        Ok(())
    }
    fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
        if let Some(child_expr) = subquery.child_expr.as_ref() {
            self.visit(child_expr)?;
        }
        Ok(())
    }
    fn visit_udf_call(&mut self, udf: &'a UDFCall) -> Result<()> {
        for expr in &udf.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }

    fn visit_udf_lambda_call(&mut self, udf: &'a UDFLambdaCall) -> Result<()> {
        self.visit(&udf.scalar)
    }

    fn visit_udaf_call(&mut self, udaf: &'a UDAFCall) -> Result<()> {
        for expr in &udaf.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }

    fn visit_async_function_call(&mut self, async_func: &'a AsyncFunctionCall) -> Result<()> {
        for expr in &async_func.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }
}

#[recursive::recursive]
pub fn walk_expr<'a, V: Visitor<'a>>(visitor: &mut V, expr: &'a ScalarExpr) -> Result<()> {
    match expr {
        ScalarExpr::BoundColumnRef(expr) => visitor.visit_bound_column_ref(expr),
        ScalarExpr::ConstantExpr(expr) => visitor.visit_constant(expr),
        ScalarExpr::TypedConstantExpr(expr, _) => visitor.visit_constant(expr),
        ScalarExpr::WindowFunction(expr) => visitor.visit_window_function(expr),
        ScalarExpr::AggregateFunction(expr) => visitor.visit_aggregate_function(expr),
        ScalarExpr::LambdaFunction(expr) => visitor.visit_lambda_function(expr),
        ScalarExpr::FunctionCall(expr) => visitor.visit_function_call(expr),
        ScalarExpr::CastExpr(expr) => visitor.visit_cast(expr),
        ScalarExpr::SubqueryExpr(expr) => visitor.visit_subquery(expr),
        ScalarExpr::UDFCall(expr) => visitor.visit_udf_call(expr),
        ScalarExpr::UDFLambdaCall(expr) => visitor.visit_udf_lambda_call(expr),
        ScalarExpr::UDAFCall(expr) => visitor.visit_udaf_call(expr),
        ScalarExpr::AsyncFunctionCall(expr) => visitor.visit_async_function_call(expr),
    }
}

#[recursive::recursive]
pub fn walk_window<'a, V: Visitor<'a>>(visitor: &mut V, window: &'a WindowFunc) -> Result<()> {
    for expr in &window.partition_by {
        visitor.visit(expr)?;
    }
    for expr in &window.order_by {
        visitor.visit(&expr.expr)?;
    }
    match &window.func {
        WindowFuncType::Aggregate(func) => visitor.visit_aggregate_function(func)?,
        WindowFuncType::NthValue(func) => visitor.visit(&func.arg)?,
        WindowFuncType::LagLead(func) => {
            visitor.visit(&func.arg)?;
            if let Some(default) = func.default.as_ref() {
                visitor.visit(default)?
            }
        }
        WindowFuncType::RowNumber
        | WindowFuncType::CumeDist
        | WindowFuncType::Rank
        | WindowFuncType::DenseRank
        | WindowFuncType::PercentRank
        | WindowFuncType::Ntile(_) => (),
    }
    Ok(())
}

pub trait VisitorMut<'a>: Sized {
    fn visit(&mut self, expr: &'a mut ScalarExpr) -> Result<()> {
        walk_expr_mut(self, expr)
    }
    fn visit_bound_column_ref(&mut self, _col: &'a mut BoundColumnRef) -> Result<()> {
        Ok(())
    }
    fn visit_constant_expr(&mut self, _constant: &'a mut ConstantExpr) -> Result<()> {
        Ok(())
    }
    fn visit_window_function(&mut self, window: &'a mut WindowFunc) -> Result<()> {
        walk_window_mut(self, window)
    }
    fn visit_aggregate_function(&mut self, aggregate: &'a mut AggregateFunction) -> Result<()> {
        for expr in aggregate.exprs_mut() {
            self.visit(expr)?;
        }
        Ok(())
    }
    fn visit_lambda_function(&mut self, lambda: &'a mut LambdaFunc) -> Result<()> {
        for expr in &mut lambda.args {
            self.visit(expr)?;
        }
        Ok(())
    }
    fn visit_function_call(&mut self, func: &'a mut FunctionCall) -> Result<()> {
        for expr in &mut func.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }
    fn visit_cast_expr(&mut self, cast: &'a mut CastExpr) -> Result<()> {
        self.visit(&mut cast.argument)?;
        Ok(())
    }
    fn visit_subquery_expr(&mut self, subquery: &'a mut SubqueryExpr) -> Result<()> {
        if let Some(child_expr) = subquery.child_expr.as_mut() {
            self.visit(child_expr)?;
        }
        Ok(())
    }
    fn visit_udf_call(&mut self, udf: &'a mut UDFCall) -> Result<()> {
        for expr in &mut udf.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }

    fn visit_udf_lambda_call(&mut self, udf: &'a mut UDFLambdaCall) -> Result<()> {
        self.visit(&mut udf.scalar)
    }

    fn visit_udaf_call(&mut self, udaf: &'a mut UDAFCall) -> Result<()> {
        for expr in &mut udaf.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }

    fn visit_async_function_call(&mut self, async_func: &'a mut AsyncFunctionCall) -> Result<()> {
        for expr in &mut async_func.arguments {
            self.visit(expr)?;
        }
        Ok(())
    }
}

#[recursive::recursive]
pub fn walk_expr_mut<'a, V: VisitorMut<'a>>(
    visitor: &mut V,
    expr: &'a mut ScalarExpr,
) -> Result<()> {
    match expr {
        ScalarExpr::BoundColumnRef(expr) => visitor.visit_bound_column_ref(expr),
        ScalarExpr::ConstantExpr(expr) => visitor.visit_constant_expr(expr),
        ScalarExpr::TypedConstantExpr(expr, _) => visitor.visit_constant_expr(expr),
        ScalarExpr::WindowFunction(expr) => visitor.visit_window_function(expr),
        ScalarExpr::AggregateFunction(expr) => visitor.visit_aggregate_function(expr),
        ScalarExpr::LambdaFunction(expr) => visitor.visit_lambda_function(expr),
        ScalarExpr::FunctionCall(expr) => visitor.visit_function_call(expr),
        ScalarExpr::CastExpr(expr) => visitor.visit_cast_expr(expr),
        ScalarExpr::SubqueryExpr(expr) => visitor.visit_subquery_expr(expr),
        ScalarExpr::UDFCall(expr) => visitor.visit_udf_call(expr),
        ScalarExpr::UDFLambdaCall(expr) => visitor.visit_udf_lambda_call(expr),
        ScalarExpr::UDAFCall(expr) => visitor.visit_udaf_call(expr),
        ScalarExpr::AsyncFunctionCall(expr) => visitor.visit_async_function_call(expr),
    }
}

#[recursive::recursive]
pub fn walk_window_mut<'a, V: VisitorMut<'a>>(
    visitor: &mut V,
    window: &'a mut WindowFunc,
) -> Result<()> {
    for expr in &mut window.partition_by {
        visitor.visit(expr)?;
    }
    for expr in &mut window.order_by {
        visitor.visit(&mut expr.expr)?;
    }
    match &mut window.func {
        WindowFuncType::Aggregate(func) => visitor.visit_aggregate_function(func)?,
        WindowFuncType::NthValue(func) => visitor.visit(&mut func.arg)?,
        WindowFuncType::LagLead(func) => {
            visitor.visit(&mut func.arg)?;
            if let Some(default) = func.default.as_mut() {
                visitor.visit(default)?
            }
        }
        WindowFuncType::RowNumber
        | WindowFuncType::CumeDist
        | WindowFuncType::Rank
        | WindowFuncType::DenseRank
        | WindowFuncType::PercentRank
        | WindowFuncType::Ntile(_) => (),
    }
    Ok(())
}

/// Classifies the columns a predicate reads: the matches and scores of an
/// inverted index (`_search_matched`, `_search_score`), the vector score
/// (`_vector_score`), or the columns of the table.
pub struct IndexPredicateChecker {
    /// Whether the columns of the table are allowed, besides the index columns:
    /// the vector index pruner evaluates predicates on them per block.
    allow_table_columns: bool,
    has_search_column: bool,
    has_vector_column: bool,
    valid: bool,
}

impl IndexPredicateChecker {
    pub fn new(allow_table_columns: bool) -> Self {
        Self {
            allow_table_columns,
            has_search_column: false,
            has_vector_column: false,
            valid: true,
        }
    }

    /// Whether the predicate reads the matches or scores of an inverted index.
    pub fn has_search_column(&self) -> bool {
        self.has_search_column
    }

    /// Whether the predicate reads the vector score.
    pub fn has_vector_column(&self) -> bool {
        self.has_vector_column
    }

    pub fn has_index_column(&self) -> bool {
        self.has_search_column || self.has_vector_column
    }

    /// False once the predicate reads a column that is not allowed.
    pub fn valid(&self) -> bool {
        self.valid
    }
}

impl<'a> Visitor<'a> for IndexPredicateChecker {
    fn visit(&mut self, expr: &'a ScalarExpr) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        walk_expr(self, expr)
    }

    fn visit_bound_column_ref(&mut self, column: &'a BoundColumnRef) -> Result<()> {
        let name = column.column.column_name.as_str();
        if name == SEARCH_MATCHED_COL_NAME || name == SEARCH_SCORE_COL_NAME {
            self.has_search_column = true;
        } else if name == VECTOR_SCORE_COL_NAME {
            self.has_vector_column = true;
        } else if !self.allow_table_columns {
            self.valid = false;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::types::number::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Visibility;

    #[test]
    fn script_network_policy_survives_distributed_plan_serialization() {
        #[derive(serde::Deserialize)]
        enum LegacyType {
            Server,
            Script,
        }
        let code = UDFScriptCode {
            external_access_integrations: vec!["access".into()],
            language: UDFLanguage::Python,
            runtime_version: String::new(),
            imports_stage_info: vec![],
            imports: vec![],
            packages: vec![],
            code: Arc::new(Box::new([])),
        };
        // Direct construction must serialize with the fail-closed variant too.
        let direct = UDFType::Script(Box::new(code.clone()));
        let plan = UDFType::script(code);
        let bytes = serde_json::to_vec(&plan).unwrap();
        assert_eq!(serde_json::to_vec(&direct).unwrap(), bytes);
        let round_trip: UDFType = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(plan, round_trip);
        assert!(matches!(round_trip, UDFType::ScriptWithExternalAccess(_)));
        let error = serde_json::from_slice::<LegacyType>(&bytes).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("unknown variant `ScriptWithExternalAccess`"),
            "{error}"
        );
        // Keep the existing wire shapes for unbound scripts and remote UDFs.
        let mut unbound_code = plan.script_code().unwrap().clone();
        unbound_code.external_access_integrations.clear();
        let unbound = UDFType::script(unbound_code);
        let value = serde_json::to_value(&unbound).unwrap();
        assert!(value.get("Script").is_some());
        assert_eq!(serde_json::from_value::<UDFType>(value).unwrap(), unbound);
        assert_eq!(
            serde_json::to_value(UDFType::Server("address".into())).unwrap(),
            serde_json::json!({"Server": "address"})
        );
    }

    fn column_expr(index: usize) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{index}"),
                Symbol::new(index),
                Box::new(DataType::Number(NumberDataType::Int32)),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn casted_nextval_expr() -> ScalarExpr {
        ScalarExpr::CastExpr(CastExpr {
            span: None,
            is_try: false,
            argument: Box::new(ScalarExpr::AsyncFunctionCall(AsyncFunctionCall {
                span: None,
                func_name: "nextval".to_string(),
                display_name: "nextval(seq_19451)".to_string(),
                return_type: Box::new(DataType::Number(NumberDataType::UInt64)),
                arguments: vec![],
                func_arg: AsyncFunctionArgument::SequenceFunction("seq_19451".to_string()),
            })),
            target_type: Box::new(DataType::Number(NumberDataType::Int32)),
        })
    }

    fn tuple_expr(number: NumberScalar) -> ScalarExpr {
        ScalarExpr::FunctionCall(
            FunctionCall::new(None, "tuple".to_string(), vec![], vec![
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(number),
                }),
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::String("value".to_string()),
                }),
            ])
            .unwrap(),
        )
    }

    fn assert_stored_type_matches_inferred(expr: &ScalarExpr) {
        assert_eq!(
            expr.data_type().as_ref(),
            expr.as_expr().unwrap().data_type()
        );
    }

    fn call(name: &str, arguments: Vec<ScalarExpr>) -> FunctionCall {
        FunctionCall::new(None, name, vec![], arguments).unwrap()
    }

    fn constant(value: Scalar) -> ScalarExpr {
        ScalarExpr::ConstantExpr(ConstantExpr { span: None, value })
    }

    fn variant_constant() -> ScalarExpr {
        constant(Scalar::Variant(
            jsonb::parse_value(b"[1,2,3]").unwrap().to_vec().unwrap(),
        ))
    }

    fn nullable_uint8() -> DataType {
        DataType::Number(NumberDataType::UInt8).wrap_nullable()
    }

    fn typed_column(index: usize, data_type: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{index}"),
                Symbol::new(index),
                Box::new(data_type),
                Visibility::Visible,
            )
            .build(),
        })
    }

    /// `if(rand() > 0.5, 1::UInt8, NULL)`: no column, not a constant.
    fn column_free_nullable_uint8() -> ScalarExpr {
        let condition = call("gt", vec![
            call("rand", vec![]).into(),
            constant(Scalar::Number(NumberScalar::Float64(0.5.into()))),
        ]);
        let one = ScalarExpr::TypedConstantExpr(
            ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::UInt8(1)),
            },
            DataType::Number(NumberDataType::UInt8),
        );
        let expr: ScalarExpr =
            call("if", vec![condition.into(), one, constant(Scalar::Null)]).into();
        assert_eq!(expr.data_type().as_ref(), &nullable_uint8());
        expr
    }

    #[test]
    fn test_typed_constant_expr_hash_map_lookup() {
        let expr = ScalarExpr::TypedConstantExpr(
            ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::Int64(1)),
            },
            DataType::Number(NumberDataType::Int64),
        );
        let mut expr_index = HashMap::new();
        expr_index.insert(expr.clone(), 0);

        assert_eq!(expr_index.get(&expr), Some(&0));
    }

    #[test]
    fn test_scalar_expr_is_deterministic_handles_async_function_call() {
        let expr = casted_nextval_expr();

        assert!(expr.is_compile_time_evaluable());
        assert!(expr.contains_nextval());
        assert!(
            !expr.is_deterministic(),
            "AsyncFunctionCall wrapped in CastExpr should stay non-deterministic at the ScalarExpr layer"
        );
    }

    #[test]
    fn test_depends_on_other_rows_handles_async_function_call() {
        assert!(casted_nextval_expr().depends_on_other_rows());

        let sleep = ScalarExpr::AsyncFunctionCall(AsyncFunctionCall {
            span: None,
            func_name: "sleep".to_string(),
            display_name: "sleep(0)".to_string(),
            return_type: Box::new(DataType::Number(NumberDataType::UInt8)),
            arguments: vec![column_expr(0)],
            func_arg: AsyncFunctionArgument::Sleep,
        });
        assert!(!sleep.depends_on_other_rows());
    }

    #[test]
    fn test_function_call_return_type_survives_type_preserving_rewrite() {
        let mut expr = ScalarExpr::FunctionCall(
            FunctionCall::new(
                None,
                "get".to_string(),
                vec![Scalar::Number(NumberScalar::Int64(2))],
                vec![tuple_expr(NumberScalar::Int64(1))],
            )
            .unwrap(),
        );
        assert_stored_type_matches_inferred(&expr);

        let ScalarExpr::FunctionCall(function) = &mut expr else {
            unreachable!()
        };
        function.arguments[0] = tuple_expr(NumberScalar::UInt64(1));

        assert_stored_type_matches_inferred(&expr);
    }

    #[test]
    fn test_function_call_refresh_after_argument_rewrite() {
        let mut function = FunctionCall::new(
            None,
            "get",
            vec![Scalar::Number(NumberScalar::Int64(1))],
            vec![tuple_expr(NumberScalar::Int64(1))],
        )
        .unwrap();
        let original = function.clone();
        function.refresh_return_type().unwrap();
        assert!(Arc::ptr_eq(&function.resolved, &original.resolved));

        function.arguments[0] = tuple_expr(NumberScalar::UInt64(1));
        function.refresh_return_type().unwrap();
        assert_eq!(
            *function.return_type,
            DataType::Number(NumberDataType::UInt64)
        );
        assert_eq!(
            *original.return_type,
            DataType::Number(NumberDataType::Int64)
        );
        assert!(!Arc::ptr_eq(&function.resolved, &original.resolved));
        assert_stored_type_matches_inferred(&function.into());
        assert_stored_type_matches_inferred(&original.into());
    }

    #[test]
    fn test_function_call_return_type_with_column_free_argument() {
        let function = call("minus", vec![
            variant_constant(),
            column_free_nullable_uint8(),
        ]);
        assert_eq!(*function.return_type, DataType::Variant.wrap_nullable());
        assert_stored_type_matches_inferred(&function.into());
    }

    #[test]
    fn test_function_call_keeps_overload_after_argument_shape_change() {
        let variant_column = typed_column(0, DataType::Variant);
        let uint8_column = typed_column(1, nullable_uint8());
        for (bound, rewritten, return_type) in [
            (variant_column, variant_constant(), DataType::Variant),
            (
                variant_constant(),
                typed_column(0, DataType::Variant),
                DataType::Number(NumberDataType::Int16),
            ),
        ] {
            let return_type = return_type.wrap_nullable();
            let mut function = call("minus", vec![bound, uint8_column.clone()]);
            assert_eq!(*function.return_type, return_type);
            let bound = function.resolved.clone();
            function.arguments[0] = rewritten;
            function.refresh_return_type().unwrap();
            assert!(Arc::ptr_eq(&function.resolved, &bound));
            assert_eq!(*function.return_type, return_type);
            assert_stored_type_matches_inferred(&function.into());
        }
    }

    #[test]
    fn test_tuple_get_return_type_inherits_nullability() {
        let nullable_tuple = ScalarExpr::CastExpr(CastExpr {
            span: None,
            is_try: false,
            argument: Box::new(tuple_expr(NumberScalar::Int64(1))),
            target_type: Box::new(DataType::Nullable(Box::new(DataType::Tuple(vec![
                DataType::Number(NumberDataType::Int64),
                DataType::String,
            ])))),
        });
        let expr = ScalarExpr::FunctionCall(
            FunctionCall::new(
                None,
                "get".to_string(),
                vec![Scalar::Number(NumberScalar::Int64(2))],
                vec![nullable_tuple],
            )
            .unwrap(),
        );

        assert_stored_type_matches_inferred(&expr);
    }

    #[test]
    fn test_replace_columns_visits_each_column_reference_once() -> Result<()> {
        let mut expr = ScalarExpr::FunctionCall(
            FunctionCall::new(None, "tuple", vec![], vec![
                column_expr(1),
                ScalarExpr::CastExpr(CastExpr {
                    span: None,
                    is_try: false,
                    argument: Box::new(column_expr(2)),
                    target_type: Box::new(DataType::Number(NumberDataType::Int64)),
                }),
                column_expr(1),
            ])
            .unwrap(),
        );
        let mut visited = Vec::new();

        expr.replace_columns(|column| {
            visited.push(column);
            Ok(Symbol::new(column.as_usize() + 10))
        })?;

        assert_eq!(visited, vec![
            Symbol::new(1),
            Symbol::new(2),
            Symbol::new(1)
        ]);
        assert_eq!(
            expr.used_columns(),
            [Symbol::new(11), Symbol::new(12)].into_iter().collect()
        );
        Ok(())
    }

    #[test]
    fn test_udf_call_debug_masks_headers() {
        let call = UDFCall {
            external_access_integrations: vec![],
            span: None,
            name: "f".to_string(),
            handler: "h".to_string(),
            headers: BTreeMap::from([("X-Api-Key".to_string(), "secret-token-123".to_string())]),
            display_name: "f()".to_string(),
            arg_types: vec![],
            return_type: Box::new(DataType::String),
            arguments: vec![],
            udf_type: UDFType::Server("https://udf.example.com".to_string()),
        };
        let dbg = format!("{call:?}");
        assert!(dbg.contains("X-Api-Key"), "{dbg}");
        assert!(dbg.contains("***"), "{dbg}");
        assert!(!dbg.contains("secret-token-123"), "{dbg}");
    }
}
