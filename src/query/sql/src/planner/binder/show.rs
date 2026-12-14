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

use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::ShowLimit;
use databend_common_ast::ast::ShowLocksStmt;
use databend_common_ast::ast::ShowOptions;
use databend_common_ast::ast::format_sql;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_exception::Result;
use log::debug;

use crate::BindContext;
use crate::Binder;
use crate::SelectBuilder;
use crate::plans::Plan;
use crate::plans::RewriteKind;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_functions(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None)?;
        // rewrite show functions to select * FROM default.system.functions ...
        let query = format!(
            "SELECT name, is_aggregate, description FROM default.system.functions {} ORDER BY name {}",
            show_limit, limit_str,
        );
        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowFunctions)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_user_functions(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None)?;
        // rewrite show user functions to select * FROM default.system.user_functions ...
        let query = format!(
            "SELECT name, is_aggregate, description, arguments, language, created_on, update_on FROM default.system.user_functions {} ORDER BY name {}",
            show_limit, limit_str,
        );
        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowFunctions)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_table_functions(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None)?;
        // rewrite show functions to select * FROM default.system.table_functions ...
        let query = format!(
            "SELECT name FROM default.system.table_functions {} ORDER BY name {}",
            show_limit, limit_str,
        );
        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowTableFunctions)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_settings(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None)?;
        let query = format!(
            "SELECT name, value, default, `range`, level, description, type FROM default.system.settings {} ORDER BY name {}",
            show_limit, limit_str,
        );

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowSettings)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_variables(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None)?;
        let query = format!(
            "SELECT name, value, type FROM show_variables() {} ORDER BY name {}",
            show_limit, limit_str,
        );

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowVariables)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_metrics(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, Some("metric".to_string()))?;
        let query = format!(
            "SELECT metric, kind, labels, value FROM default.system.metrics {} order by metric {}",
            show_limit, limit_str,
        );

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowMetrics)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_process_list(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) =
            get_show_options(show_options, Some("extra_info".to_string()))?;
        let query = format!(
            "SELECT * FROM default.system.processes {} {}",
            show_limit, limit_str,
        );

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowProcessList)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_engines(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) =
            get_show_options(show_options, Some("\"Engine\"".to_string()))?;
        let query = format!(
            "SELECT \"Engine\", \"Comment\" FROM default.system.engines {} ORDER BY \"Engine\" ASC {}",
            show_limit, limit_str,
        );

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowEngines)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_indexes(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None)?;
        let query = format!(
            "SELECT * FROM default.system.indexes {} order by name {}",
            show_limit, limit_str,
        );

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowIndexes)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_locks(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowLocksStmt,
    ) -> Result<Plan> {
        // let user = ctx.get_current_user()?.name;
        let ShowLocksStmt { in_account, limit } = stmt;

        let mut select_builder = SelectBuilder::from("system.locks");
        select_builder
            .with_order_by("table_id")
            .with_order_by("revision");

        if *in_account {
            let user = self.ctx.get_current_user()?.name;
            select_builder.with_filter(format!("user = {}", QuotedString(user, '\'')));
        }
        if let Some(ShowLimit::Where { selection }) = limit {
            select_builder.with_filter_expr(selection)?;
        }
        let query = select_builder.build();
        debug!("show locks rewrite to: {:?}", query);

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowLocks)
            .await
    }
}

pub(crate) fn get_show_options(
    show_options: &Option<ShowOptions>,
    col: Option<String>,
) -> Result<(String, String)> {
    let mut show_limit = String::new();
    let mut limit_str = String::new();

    if let Some(show_option) = show_options {
        match &show_option.show_limit {
            Some(ShowLimit::Like { pattern }) => {
                // convert like pattern to lowercase to uses case-insensitive pattern matching
                let pattern = QuotedString(pattern.to_lowercase(), '\'');
                if let Some(col) = &col {
                    show_limit = format!("WHERE LOWER({}) LIKE {}", col, pattern);
                } else {
                    show_limit = format!("WHERE LOWER(name) LIKE {}", pattern);
                }
            }
            Some(ShowLimit::Where { selection }) => {
                show_limit = format!(
                    "WHERE {}",
                    format_sql(&selection, FormatOptions::SESSION_SQL)?
                );
            }
            None => {}
        }

        if let Some(limit) = show_option.limit {
            limit_str = format!("LIMIT {}", limit);
        }
    }

    Ok((show_limit, limit_str))
}
