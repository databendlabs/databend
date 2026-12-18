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

//! Plans of the statements that maintain the stored data of a table for an ALTER TABLE: they
//! read and write every stored row and value, not the current user's view.

use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::MutationUpdateExpr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::UpdateStmt;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use parking_lot::RwLock;

use crate::BindContext;
use crate::Binder;
use crate::ColumnBindingBuilder;
use crate::ColumnEntry;
use crate::Metadata;
use crate::MetadataRef;
use crate::NameResolutionContext;
use crate::Planner;
use crate::ScalarBinder;
use crate::Visibility;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimize;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::Plan;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// Projection of a fixed DDL source, in the order expected by the insert schema.
pub enum RewriteItem {
    /// A stored column of the source, by column id.
    Column(ColumnId),
    /// SQL text bound against the source table. Reference columns only: a value rendered
    /// as text is read back in the session context.
    Nested(String),
    /// A typed value.
    Constant(Scalar, DataType),
}

impl Planner {
    /// Bind the original table directly. Never resolve the target by name or apply
    /// user query limits, result caching, or materialized view substitutions.
    ///
    /// Like RECLUSTER, a rewrite maintains the stored data: it reads every stored row
    /// and value, not the current user's view. Applying a row access policy would
    /// delete the hidden rows from the overwrite, and a masking policy would store the
    /// masked values.
    pub async fn plan_table_rewrite(
        &self,
        source: Arc<dyn Table>,
        database: &str,
        items: Vec<RewriteItem>,
    ) -> Result<Plan> {
        let info = source.get_table_info();
        let (mut binder, metadata) = self.maintenance_binder();
        let names = binder.name_resolution_ctx.clone();
        let index = metadata.write().add_table(
            info.catalog().to_string(),
            database.to_string(),
            source,
            None,
            false,
            false,
            None,
        );
        let (mut scan, mut input) = binder.bind_base_table_with_policy(
            &BindContext::new(),
            database,
            index,
            None,
            &None,
            true,
            !binder.maintains_stored_data,
        )?;
        let mut output = BindContext::new();
        let mut derived = Vec::new();
        for (pos, item) in items.into_iter().enumerate() {
            let (scalar, ty) = match item {
                RewriteItem::Column(id) => {
                    let m = metadata.read();
                    let column = input
                        .columns
                        .iter()
                        .find(|c| match m.column(c.index) {
                            ColumnEntry::BaseTableColumn(base) => {
                                base.column_id == id && base.path_indices.is_none()
                            }
                            _ => false,
                        })
                        .ok_or_else(|| {
                            ErrorCode::Internal(format!("Missing rewrite source column {id}"))
                        })?;
                    output.add_column_binding(column.clone());
                    continue;
                }
                RewriteItem::Nested(sql) => {
                    let ast = parse_expr(&tokenize_sql(&sql)?, Dialect::MySQL)?;
                    let mut scalar_binder = ScalarBinder::new(
                        &mut input,
                        self.ctx.clone(),
                        &names,
                        metadata.clone(),
                        &[],
                    );
                    scalar_binder.without_masking_policy();
                    scalar_binder.bind(&ast)?
                }
                RewriteItem::Constant(value, ty) => (
                    ScalarExpr::TypedConstantExpr(ConstantExpr { span: None, value }, ty.clone()),
                    ty,
                ),
            };
            let name = format!("_rewrite_{pos}");
            let index = metadata
                .write()
                .add_derived_column(name.clone(), ty.clone());
            output.add_column_binding(
                ColumnBindingBuilder::new(name, index, Box::new(ty), Visibility::Visible).build(),
            );
            derived.push(ScalarItem { scalar, index });
        }
        if !derived.is_empty() {
            scan = SExpr::create_unary(
                Arc::new(EvalScalar { items: derived }.into()),
                Arc::new(scan),
            );
        }
        let plan = Plan::Query {
            s_expr: Box::new(scan.into()),
            metadata: metadata.clone(),
            bind_context: Box::new(output),
            rewrite_kind: None,
            ignore_result: false,
            formatted_ast: None,
        };
        self.optimize_maintenance_plan(metadata, plan).await
    }

    /// Plans the UPDATE that sets the column `column` of the stored rows of `table` to
    /// `value`, e.g. after ADD COLUMN committed a column whose default gives each row its own
    /// value. The names are bound as they are, not parsed from SQL text. Like a rewrite, the
    /// UPDATE maintains the stored data: it updates every stored row, also those a row access
    /// policy hides, and runs under the table lock that the caller holds.
    pub async fn plan_column_fill(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        column: &str,
        value: Expr,
    ) -> Result<Plan> {
        let stmt = Statement::Update(UpdateStmt {
            hints: None,
            catalog: Some(Identifier::from_name(None, catalog)),
            database: Some(Identifier::from_name(None, database)),
            table: Identifier::from_name(None, table),
            table_alias: None,
            update_list: vec![MutationUpdateExpr {
                table: None,
                name: Identifier::from_name(None, column),
                expr: value,
            }],
            from: None,
            selection: None,
            with: None,
        });
        let (binder, metadata) = self.maintenance_binder();
        let plan = binder.bind(&stmt).await?;
        self.optimize_maintenance_plan(metadata, plan).await
    }

    /// A binder for a statement that maintains the stored data, see
    /// `Binder::maintains_stored_data`: names are bound as they are stored, and no
    /// materialized view replaces a table.
    fn maintenance_binder(&self) -> (Binder, MetadataRef) {
        let metadata = Arc::new(RwLock::new(Metadata::default()));
        let binder = Binder::new(
            self.ctx.clone(),
            CatalogManager::instance(),
            NameResolutionContext::preserve_identifier_case(),
            metadata.clone(),
        )
        .with_materialized_view_rewrite(false)
        .maintaining_stored_data();
        (binder, metadata)
    }

    async fn optimize_maintenance_plan(&self, metadata: MetadataRef, plan: Plan) -> Result<Plan> {
        let opt =
            OptimizerContext::new(self.ctx.clone(), metadata, self.ctx.get_function_context()?)
                .with_settings(&self.ctx.get_settings())?
                .set_enable_distributed_optimization(self.enable_distributed_optimization(false)?)
                .clone();
        optimize(opt, plan).await
    }
}
