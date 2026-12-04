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

//! The shared SELECT item forms for ordinary GROUP BY and grouping sets.
//!
//! The SELECT list of a grouped query is bound after its keys are known, see
//! `Binder::bind_select_list`, yet GROUP BY and WHERE, which are
//! evaluated before the aggregate, refer to the pre-aggregate forms of the
//! items by position or alias, and so do the expressions after the aggregate
//! wherever the expression around an alias is evaluated before the aggregate,
//! see `type_check/grouping_key.rs`. The pre-aggregate forms of the items are
//! therefore bound once for every clause, into [`SelectItemForms`], see
//! `type_check/pre_aggregate.rs`. The expressions are shared, while the forms
//! are owned by the binding of the query and lent to one clause at a time,
//! together with the expressions, as [`SelectItems`].
//!
//! An item is bound in its pre-aggregate form when a position or name first
//! resolves to it. Before the aggregate, the items bound so are exactly those
//! that GROUP BY and WHERE refer to, and whatever binding them registers, e.g.
//! the set-returning functions in them, is needed before the aggregate. After
//! the aggregate, the form of an item is only bound if that registers
//! nothing, i.e. if the item is eligible as a key and the items it refers to
//! have such forms too; other items have no form after the aggregate. Every
//! item, in particular every subquery, is bound once after the aggregate.

use databend_common_ast::Span;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use super::select_clauses::SelectClauseExprs;
use super::select_clauses::SelectItemSource;
use crate::plans::ScalarExpr;

/// The state of the pre-aggregate form of each SELECT item.
pub(crate) struct SelectItemForms {
    forms: Vec<ItemForm>,
}

/// The state of the pre-aggregate form of a SELECT item.
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
pub(crate) enum ItemForm {
    Unbound,
    /// Being bound. An item only refers to the items before it, so this is
    /// never reached again.
    Binding,
    /// The form, and the first alias it refers to, if any, see `AliasRef`.
    Bound {
        scalar: ScalarExpr,
        alias: Option<AliasRef>,
    },
    /// The item has no pre-aggregate form after the aggregate.
    Unavailable,
    /// Binding the form failed with this error, deferred while binding it.
    Failed(ErrorCode),
}

/// A SELECT alias that an expression refers to before the aggregate, as it
/// is written. Under grouping sets, an alias stands for the value of its item
/// after the aggregate, see `type_check/grouping_key.rs`, so a key is not
/// defined through one, which would give the same expression another value
/// in the key than in the SELECT list: an expression in GROUP BY refers to
/// an alias only as a whole, and an item named as a key, by alias or
/// position, refers to none.
#[derive(Clone, Debug)]
pub(crate) struct AliasRef {
    pub(crate) span: Span,
    pub(crate) alias: String,
}

impl AliasRef {
    /// The error for a key of grouping sets defined by `what`, a GROUP BY
    /// expression or a SELECT item named as a key, that refers to this
    /// alias.
    pub(crate) fn grouping_sets_key_error(&self, what: &str) -> ErrorCode {
        ErrorCode::SemanticError(format!(
            "{what} cannot refer to the alias {alias} under grouping sets, where an alias stands for the value of its item; write out the expression that {alias} names",
            alias = self.alias
        ))
        .set_span(self.span)
    }
}

impl SelectItemForms {
    pub(crate) fn new(exprs: &SelectClauseExprs<'_>) -> Self {
        Self {
            forms: vec![ItemForm::Unbound; exprs.len()],
        }
    }
}

/// The SELECT items of a grouped query and their pre-aggregate forms,
/// owned by the binding of the query.
pub(crate) struct GroupedSelectItems<'a> {
    pub(crate) exprs: &'a SelectClauseExprs<'a>,
    pub(crate) forms: SelectItemForms,
}

impl<'a> GroupedSelectItems<'a> {
    pub(crate) fn new(exprs: &'a SelectClauseExprs<'a>) -> Self {
        let forms = SelectItemForms::new(exprs);
        Self { exprs, forms }
    }

    /// Lend the items to the binding of a clause.
    pub(crate) fn lend(&mut self) -> SelectItems<'_> {
        SelectItems::new(self.exprs, &mut self.forms)
    }
}

/// The SELECT items with exclusive access to their pre-aggregate forms.
pub(crate) struct SelectItems<'s> {
    exprs: &'s SelectClauseExprs<'s>,
    forms: &'s mut SelectItemForms,
}

impl<'s> SelectItems<'s> {
    pub(crate) fn new(exprs: &'s SelectClauseExprs<'s>, forms: &'s mut SelectItemForms) -> Self {
        Self { exprs, forms }
    }

    pub(crate) fn reborrow(&mut self) -> SelectItems<'_> {
        SelectItems {
            exprs: self.exprs,
            forms: &mut *self.forms,
        }
    }

    pub(crate) fn exprs(&self) -> &'s SelectClauseExprs<'s> {
        self.exprs
    }

    pub(crate) fn form(&self, position: usize) -> &ItemForm {
        &self.forms.forms[position]
    }

    pub(crate) fn set_form(&mut self, position: usize, form: ItemForm) {
        self.forms.forms[position] = form;
    }

    /// The pre-aggregate form of the item at `position` if it is bound.
    pub(crate) fn bound_form(&self, position: usize) -> Option<ScalarExpr> {
        match (&self.exprs.item(position).source, self.form(position)) {
            (SelectItemSource::Star { scalar, .. }, _) => Some(scalar.clone()),
            (SelectItemSource::Expr { .. }, ItemForm::Bound { scalar, .. }) => Some(scalar.clone()),
            (SelectItemSource::Expr { .. }, _) => None,
        }
    }

    /// Reject the bound items at `positions`, named as a key of grouping
    /// sets, if one refers to an alias, see [`AliasRef`].
    pub(crate) fn check_grouping_sets_key_items(&self, positions: &[usize]) -> Result<()> {
        for position in positions {
            if let ItemForm::Bound {
                alias: Some(alias), ..
            } = self.form(*position)
            {
                return Err(alias.grouping_sets_key_error(&format!(
                    "the SELECT item {}, named as a key,",
                    self.exprs.alias(*position)
                )));
            }
        }
        Ok(())
    }
}
