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

use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::SEARCH_MATCHED_COL_NAME;
use databend_common_expression::SEARCH_SCORE_COL_NAME;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::is_internal_column;

use crate::ColumnEntry;
use crate::ColumnSet;
use crate::IndexType;
use crate::Metadata;
use crate::MetadataRef;
use crate::Visibility;
use crate::match_op;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::plans::BoundColumnRef;
use crate::plans::Filter;
use crate::plans::Operator;
use crate::plans::Prewhere;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::Scan;
use crate::plans::SubqueryExpr;
use crate::plans::Visitor;

/// Inputs:
///        Filter
///          \
///          Scan
///
///        Scan(with row access policy)
///
/// Output:
/// Preserve the original plan structure, but write eligible Filter.predicates and
/// secure predicates into Scan.prewhere. Secure predicates remain on Scan for the
/// final secure filter fallback and redacted plan display.
///
/// The two are never written into the same prewhere: on a Scan with secure
/// predicates, Filter.predicates stay in the Filter, which only sees the rows the
/// row access policy lets through.
pub struct RulePushDownPrewhere {
    id: RuleID,
    matchers: Vec<Matcher>,
    metadata: MetadataRef,
}

enum PrewherePredicateColumns {
    Supported(ColumnSet),
    HasVirtualColumn,
    Unsupported,
}

impl RulePushDownPrewhere {
    pub fn new(metadata: MetadataRef) -> Self {
        Self {
            id: RuleID::PushDownPrewhere,
            matchers: vec![match_op!(Filter -> Scan), match_op!(Scan)],
            metadata,
        }
    }

    /// will throw error if the bound column ref is not in the table, such as subquery
    fn collect_columns_impl(
        table_index: IndexType,
        schema: &TableSchemaRef,
        expr: &ScalarExpr,
    ) -> Result<ColumnSet> {
        struct ColumnVisitor {
            table_index: IndexType,
            schema: TableSchemaRef,
            columns: ColumnSet,
        }
        impl<'a> Visitor<'a> for ColumnVisitor {
            fn visit_bound_column_ref(&mut self, column: &'a BoundColumnRef) -> Result<()> {
                if let Some(index) = &column.column.table_index {
                    if self.table_index == *index
                        && (column.column.visibility == Visibility::InVisible
                            || self
                                .schema
                                .index_of(column.column.column_name.as_str())
                                .is_ok())
                    {
                        if column.column.column_name == SEARCH_SCORE_COL_NAME
                            || column.column.column_name == SEARCH_MATCHED_COL_NAME
                        {
                            return Err(ErrorCode::StorageUnsupported(
                                "Prewhere don't support search functions".to_string(),
                            ));
                        }
                        if is_internal_column(&column.column.column_name) {
                            return Err(ErrorCode::StorageUnsupported(format!(
                                "Prewhere don't support internal column {}",
                                column.column.column_name
                            )));
                        }
                        self.columns.insert(column.column.index);
                        return Ok(());
                    }
                }
                Err(ErrorCode::Unimplemented("Column is not in the table"))
            }

            fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
                Err(ErrorCode::Unimplemented(format!(
                    "Prewhere don't support expr {:?}",
                    subquery
                )))
            }
        }

        let mut column_visitor = ColumnVisitor {
            table_index,
            schema: schema.clone(),
            columns: ColumnSet::new(),
        };
        // WindowFunc, SubqueryExpr and AggregateFunction will not appear in Scan
        // WindowFunc and AggFunc already check in binder:
        // Where clause can't contain aggregate or window functions
        column_visitor.visit(expr)?;
        Ok(column_visitor.columns)
    }

    // analyze if the expression can be moved to prewhere
    fn collect_columns(
        table_index: IndexType,
        schema: &TableSchemaRef,
        expr: &ScalarExpr,
    ) -> Option<ColumnSet> {
        Self::collect_columns_impl(table_index, schema, expr).ok()
    }

    fn collect_prewhere_columns(
        metadata: &Metadata,
        table_index: IndexType,
        schema: &TableSchemaRef,
        pred: &ScalarExpr,
    ) -> PrewherePredicateColumns {
        let Some(columns) = Self::collect_columns(table_index, schema, pred) else {
            return PrewherePredicateColumns::Unsupported;
        };
        let has_virtual_column = columns
            .iter()
            .any(|index| matches!(metadata.column(*index), ColumnEntry::VirtualColumn(_)));
        if has_virtual_column {
            return PrewherePredicateColumns::HasVirtualColumn;
        }
        PrewherePredicateColumns::Supported(columns)
    }

    fn add_prewhere_predicates(
        metadata: &Metadata,
        scan: &Scan,
        predicates: &[ScalarExpr],
    ) -> Option<Prewhere> {
        if scan.update_stream_columns {
            return None;
        }

        let table = metadata.table(scan.table_index).table();
        if !table.support_prewhere() {
            return None;
        }

        let mut prewhere_columns = ColumnSet::new();
        let mut prewhere_pred = Vec::new();
        let existing_predicates = scan
            .prewhere
            .as_ref()
            .map(|prewhere| prewhere.predicates.as_slice())
            .unwrap_or_default();

        for pred in predicates {
            if existing_predicates.contains(pred) {
                continue;
            }
            match Self::collect_prewhere_columns(metadata, scan.table_index, &table.schema(), pred)
            {
                PrewherePredicateColumns::Supported(columns) => {
                    prewhere_pred.push(pred.clone());
                    prewhere_columns.extend(&columns);
                }
                PrewherePredicateColumns::HasVirtualColumn => return None,
                PrewherePredicateColumns::Unsupported => return None,
            }
        }

        if prewhere_pred.is_empty() {
            return None;
        }

        if let Some(prewhere) = scan.prewhere.as_ref() {
            prewhere_pred.extend(prewhere.predicates.clone());
            prewhere_columns.extend(&prewhere.prewhere_columns);
        }

        Some(Prewhere {
            output_columns: scan.columns.clone(),
            prewhere_columns,
            predicates: prewhere_pred,
        })
    }

    fn secure_prewhere_optimize(&self, s_expr: &SExpr) -> Result<SExpr> {
        let RelOperator::Scan(scan) = s_expr.plan() else {
            return Ok(s_expr.clone());
        };
        let Some(secure_predicates) = scan
            .secure_predicates
            .as_ref()
            .filter(|predicates| !predicates.is_empty())
        else {
            return Ok(s_expr.clone());
        };

        let metadata = self.metadata.read();
        let Some(prewhere) = Self::add_prewhere_predicates(&metadata, scan, secure_predicates)
        else {
            return Ok(s_expr.clone());
        };

        let mut scan = scan.clone();
        scan.prewhere = Some(prewhere);
        Ok(SExpr::create_leaf(Arc::new(scan.into())))
    }

    pub fn prewhere_optimize(&self, s_expr: &SExpr) -> Result<SExpr> {
        let RelOperator::Filter(filter) = s_expr.plan() else {
            return Ok(s_expr.clone());
        };

        let child = s_expr.child(0)?;
        let RelOperator::Scan(scan) = child.plan() else {
            return Ok(s_expr.clone());
        };

        if scan.update_stream_columns {
            return Ok(s_expr.clone());
        }
        // Filter.predicates must not be evaluated on rows the row access policy hides:
        // they may fail on such a row and quote its values in the error. Prewhere does
        // not guarantee the order its conjuncts are evaluated in, so keep them in the
        // Filter above the scan.
        if scan
            .secure_predicates
            .as_ref()
            .is_some_and(|predicates| !predicates.is_empty())
        {
            return Ok(s_expr.clone());
        }
        // New predicates would filter the input of the scan's predicates.
        if scan.depends_on_other_rows() {
            return Ok(s_expr.clone());
        }
        let metadata = self.metadata.read();

        let table = metadata.table(scan.table_index).table();
        if !table.support_prewhere() {
            // cannot optimize
            return Ok(s_expr.clone());
        }

        let mut prewhere_columns = ColumnSet::new();
        let mut prewhere_pred = Vec::new();
        let mut remaining_pred = Vec::new();

        // filter.predicates are already split by AND
        for pred in filter.predicates.iter() {
            match Self::collect_prewhere_columns(&metadata, scan.table_index, &table.schema(), pred)
            {
                PrewherePredicateColumns::Supported(columns) => {
                    prewhere_pred.push(pred.clone());
                    prewhere_columns.extend(&columns);
                }
                PrewherePredicateColumns::HasVirtualColumn => {
                    remaining_pred.push(pred.clone());
                    continue;
                }
                PrewherePredicateColumns::Unsupported => return Ok(s_expr.clone()),
            }
        }

        if prewhere_pred.is_empty() {
            return Ok(s_expr.clone());
        }

        if let Some(prewhere) = scan.prewhere.as_ref() {
            prewhere_pred.extend(prewhere.predicates.clone());
            prewhere_columns.extend(&prewhere.prewhere_columns);
        }

        let mut scan = scan.clone();
        scan.prewhere = Some(Prewhere {
            output_columns: scan.columns.clone(),
            prewhere_columns,
            predicates: prewhere_pred,
        });

        let scan_expr = SExpr::create_leaf(Arc::new(scan.into()));

        if remaining_pred.is_empty() {
            Ok(scan_expr)
        } else {
            Ok(SExpr::create_unary(
                Arc::new(
                    Filter {
                        predicates: remaining_pred,
                    }
                    .into(),
                ),
                Arc::new(scan_expr),
            ))
        }
    }
}

impl Rule for RulePushDownPrewhere {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(
        &self,
        s_expr: &SExpr,
        state: &mut crate::optimizer::optimizers::rule::TransformResult,
    ) -> Result<()> {
        let mut result = match s_expr.plan().rel_op() {
            RelOp::Filter => self.prewhere_optimize(s_expr)?,
            RelOp::Scan => self.secure_prewhere_optimize(s_expr)?,
            _ => unreachable!(),
        };
        result.set_applied_rule(&self.id);
        state.add_result(result);
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}
