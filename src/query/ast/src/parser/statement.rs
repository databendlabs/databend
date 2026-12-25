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

use std::collections::BTreeMap;
use std::time::Duration;

use educe::Educe;
use nom::Parser;
use nom::branch::permutation;
use nom_rule::rule;

use super::sequence::sequence;
use super::stream::create_stream;
use super::stream::describe_stream;
use super::stream::show_streams;
use crate::ast::*;
use crate::parser::Error;
use crate::parser::ErrorKind;
use crate::parser::comment::comment;
use crate::parser::common::*;
use crate::parser::copy::copy_into;
use crate::parser::copy::copy_into_table;
use crate::parser::data_mask::data_mask_policy;
use crate::parser::dynamic_table::dynamic_table;
use crate::parser::expr::subexpr;
use crate::parser::expr::*;
use crate::parser::input::Input;
use crate::parser::query::*;
use crate::parser::stage::*;
use crate::parser::stream::drop_stream;
use crate::parser::token::*;
use crate::span::merge_span;

pub enum ShowGrantOption {
    PrincipalIdentity(PrincipalIdentity),
    GrantObjectName(GrantObjectName),
    OfRole(String),
}

enum AnalyzeHistogramOption {
    Algorithm(String),
    ErrorRate(f64),
}

// (tenant, share name, endpoint name)
pub type ShareDatabaseParams = (ShareNameIdent, Identifier);

#[derive(Clone)]
pub enum CreateDatabaseOption {
    DatabaseEngine(DatabaseEngine),
    Options(Vec<SQLProperty>),
}

pub fn procedure_type_name(i: Input) -> IResult<Vec<TypeName>> {
    let procedure_type_names = map(
        rule! {
            "(" ~ #comma_separated_list1(type_name) ~ ")"
        },
        |(_, args, _)| args,
    );
    let procedure_empty_types = map(
        rule! {
            "(" ~ ")"
        },
        |(_, _)| vec![],
    );
    rule!(#procedure_empty_types: "()"
            | #procedure_type_names: "(<type_name>, ...)")
    .parse(i)
}

fn query_statement(i: Input) -> IResult<Statement> {
    map(query, |query| Statement::Query(Box::new(query))).parse(i)
}

fn match_ident_text(text: &'static str) -> impl FnMut(Input) -> IResult<()> {
    move |i| {
        let (next, ident) = ident(i)?;
        if ident.name.eq_ignore_ascii_case(text) {
            Ok((next, ()))
        } else {
            Err(nom::Err::Error(Error::from_error_kind(
                i,
                ErrorKind::ExpectText(text),
            )))
        }
    }
}

pub fn cluster_type(i: Input) -> IResult<ClusterType> {
    alt((
        value(ClusterType::Linear, rule! { LINEAR }),
        value(ClusterType::Hilbert, rule! { HILBERT }),
    ))
    .parse(i)
}

/// Parse a cluster key together with its physical clustering type.
pub fn cluster_option(i: Input) -> IResult<ClusterOption> {
    map(
        rule! {
            #cluster_type? ~ "(" ~ #comma_separated_list1(expr) ~ ")"
        },
        |(cluster_type, _, cluster_exprs, _)| ClusterOption {
            cluster_type: cluster_type.unwrap_or(ClusterType::Linear),
            cluster_exprs,
        },
    )
    .parse(i)
}

pub fn statement_body(i: Input) -> IResult<Statement> {
    let explain_options = map(
        rule! {
            "(" ~ #comma_separated_list1(explain_option) ~ ")"
        },
        |(a, opts, b)| (merge_span(Some(a.span), Some(b.span)), opts),
    );
    let explain_verbose_alias = map(rule! { VERBOSE }, |verbose| {
        (Some(verbose.span), vec![ExplainOption::Verbose])
    });

    let explain = map_res(
        rule! {
            EXPLAIN ~ ( #explain_options | #explain_verbose_alias )? ~ ( AST | SYNTAX | PIPELINE | JOIN | GRAPH | FRAGMENTS | RAW | OPTIMIZED | MEMO | DECORRELATED | PERF)? ~ #statement
        },
        |(_, options, opt_kind, statement)| {
            Ok(Statement::Explain {
                kind: match opt_kind.map(|token| token.kind) {
                    Some(TokenKind::SYNTAX) | Some(TokenKind::AST) => {
                        let pretty_stmt = statement.stmt.to_string();
                        ExplainKind::Syntax(pretty_stmt)
                    }
                    Some(TokenKind::PIPELINE) => ExplainKind::Pipeline,
                    Some(TokenKind::JOIN) => ExplainKind::Join,
                    Some(TokenKind::GRAPH) => ExplainKind::Graph,
                    Some(TokenKind::FRAGMENTS) => ExplainKind::Fragments,
                    Some(TokenKind::RAW) => ExplainKind::Raw,
                    Some(TokenKind::OPTIMIZED) => ExplainKind::Optimized,
                    Some(TokenKind::DECORRELATED) => ExplainKind::Decorrelated,
                    Some(TokenKind::MEMO) => ExplainKind::Memo("".to_string()),
                    Some(TokenKind::GRAPHICAL) => ExplainKind::Graphical,
                    Some(TokenKind::PERF) => ExplainKind::Perf {
                        event_groups: vec![],
                    },
                    None => ExplainKind::Plan,
                    _ => unreachable!(),
                },
                options: options.unwrap_or_default(),
                query: Box::new(statement.stmt),
            })
        },
    );

    let query_setting = map_res(
        rule! {
            SETTINGS ~ #query_statement_setting? ~ #statement_body
        },
        |(_, opt_settings, statement)| {
            Ok(Statement::StatementWithSettings {
                settings: opt_settings,
                stmt: Box::new(statement),
            })
        },
    );
    let explain_analyze = map(
        rule! {
            EXPLAIN ~ ANALYZE ~ (PARTIAL|GRAPHICAL)? ~ #statement
        },
        |(_, _, opt_partial_or_graphical, statement)| {
            let (partial, graphical) = match opt_partial_or_graphical {
                Some(Token {
                    kind: TokenKind::PARTIAL,
                    ..
                }) => (true, false),
                Some(Token {
                    kind: TokenKind::GRAPHICAL,
                    ..
                }) => (false, true),
                _ => (false, false),
            };
            Statement::ExplainAnalyze {
                partial,
                graphical,
                query: Box::new(statement.stmt),
            }
        },
    );

    let report = map_res(rule! { REPORT ~ ISSUE ~ #rest_str }, |(_, _, (sql, _))| {
        Ok(Statement::ReportIssue(sql))
    });

    let create_task = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ TASK ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ #create_task_option*
            ~ #set_table_option?
            ~ AS ~ #task_sql_block
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            task,
            create_task_opts,
            session_opts,
            _,
            sql,
        )| {
            let session_opts = session_opts.unwrap_or_default();
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;

            let mut stmt = CreateTaskStmt {
                create_option,
                name: task.to_string(),
                warehouse: None,
                schedule_opts: None,
                suspend_task_after_num_failures: None,
                comments: None,
                after: vec![],
                error_integration: None,
                when_condition: None,
                sql,
                session_parameters: session_opts,
            };
            for opt in create_task_opts {
                stmt.apply_opt(opt);
            }
            Ok(Statement::CreateTask(stmt))
        },
    );

    let alter_task = map(
        rule! {
            ALTER ~ TASK ~ ( IF ~ ^EXISTS )?
            ~ #ident ~ #alter_task_option
        },
        |(_, _, opt_if_exists, task, options)| {
            Statement::AlterTask(AlterTaskStmt {
                if_exists: opt_if_exists.is_some(),
                name: task.to_string(),
                options,
            })
        },
    );

    let drop_task = map(
        rule! {
            DROP ~ TASK ~ ( IF ~ ^EXISTS )?
            ~ #ident
        },
        |(_, _, opt_if_exists, task)| {
            Statement::DropTask(DropTaskStmt {
                if_exists: opt_if_exists.is_some(),
                name: task.to_string(),
            })
        },
    );
    let show_tasks = map(
        rule! {
            SHOW ~ TASKS ~ #show_limit?
        },
        |(_, _, limit)| Statement::ShowTasks(ShowTasksStmt { limit }),
    );

    let execute_task = map(
        rule! {
            EXECUTE ~ TASK ~ #ident
        },
        |(_, _, task)| Statement::ExecuteTask(ExecuteTaskStmt { name: task }),
    );

    let desc_task = map(
        rule! {
            ( DESC | DESCRIBE ) ~ TASK ~ #ident
        },
        |(_, _, task)| Statement::DescribeTask(DescribeTaskStmt { name: task }),
    );

    let merge = map(
        rule! {
            MERGE ~ #hint?
            ~ INTO ~ #dot_separated_idents_1_to_3 ~ #table_alias?
            ~ USING ~ #mutation_source
            ~ ON ~ #expr ~ (#match_clause | #unmatch_clause)*
        },
        |(
            _,
            opt_hints,
            _,
            (catalog, database, table),
            target_alias,
            _,
            source,
            _,
            join_expr,
            merge_options,
        )| {
            Statement::MergeInto(MergeIntoStmt {
                hints: opt_hints,
                catalog,
                database,
                table_ident: table,
                source,
                target_alias,
                join_expr,
                merge_options,
            })
        },
    );

    let delete = map(
        rule! {
            #with? ~ DELETE ~ #hint? ~ FROM ~ #dot_separated_idents_1_to_3 ~ #table_alias? ~ ( WHERE ~ ^#expr )?
        },
        |(with, _, hints, _, (catalog, database, table), table_alias, opt_selection)| {
            Statement::Delete(DeleteStmt {
                hints,
                catalog,
                database,
                table,
                table_alias,
                selection: opt_selection.map(|(_, selection)| selection),
                with,
            })
        },
    );

    let update = map(
        rule! {
            #with? ~ UPDATE ~ #hint? ~ #dot_separated_idents_1_to_3 ~ #table_alias?
            ~ SET ~ ^#comma_separated_list1(mutation_update_expr)
            ~ ( FROM ~ #mutation_source )?
            ~ ( WHERE ~ ^#expr )?
        },
        |(
            with,
            _,
            hints,
            (catalog, database, table),
            table_alias,
            _,
            update_list,
            from,
            opt_selection,
        )| {
            Statement::Update(UpdateStmt {
                hints,
                catalog,
                database,
                table,
                table_alias,
                update_list,
                from: from.map(|(_, table)| table),
                selection: opt_selection.map(|(_, selection)| selection),
                with,
            })
        },
    );

    let show_settings = map(
        rule! {
            SHOW ~ SETTINGS ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowSettings { show_options },
    );
    let show_variables = map(
        rule! {
            SHOW ~ VARIABLES ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowVariables { show_options },
    );
    let show_stages = map(
        rule! {
            SHOW ~ STAGES ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowStages { show_options },
    );
    let show_process_list = map(
        rule! {
            SHOW ~ PROCESSLIST ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowProcessList { show_options },
    );
    let show_metrics = map(
        rule! {
            SHOW ~ METRICS ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowMetrics { show_options },
    );
    let show_engines = map(
        rule! {
            SHOW ~ ENGINES ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowEngines { show_options },
    );
    let show_functions = map(
        rule! {
            SHOW ~ FUNCTIONS ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowFunctions { show_options },
    );
    let show_user_functions = map(
        rule! {
            SHOW ~ USER ~ FUNCTIONS ~ #show_options?
        },
        |(_, _, _, show_options)| Statement::ShowUserFunctions { show_options },
    );
    let show_table_functions = map(
        rule! {
            SHOW ~ TABLE_FUNCTIONS ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowTableFunctions { show_options },
    );
    let show_indexes = map(
        rule! {
            SHOW ~ INDEXES ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowIndexes { show_options },
    );
    let show_locks = map(
        rule! {
            SHOW ~ LOCKS ~ ( IN ~ ^ACCOUNT )? ~ #limit_where?
        },
        |(_, _, opt_in_account, limit)| {
            Statement::ShowLocks(ShowLocksStmt {
                in_account: opt_in_account.is_some(),
                limit,
            })
        },
    );

    // kill query 199;
    let kill_stmt = map(
        rule! {
            KILL ~ #kill_target ~ #parameter_to_string
        },
        |(_, kill_target, object_id)| Statement::KillStmt {
            kill_target,
            object_id,
        },
    );

    let set_priority = map(
        rule! {
            SET ~ PRIORITY ~  #priority  ~ #parameter_to_string
        },
        |(_, _, priority, object_id)| Statement::SetPriority {
            object_id,
            priority,
        },
    );

    let unset_stmt = map(
        rule! {
            UNSET ~ #set_type ~ #unset_source
        },
        |(_, unset_type, identifiers)| Statement::UnSetStmt {
            settings: Settings {
                set_type: unset_type,
                identifiers,
                values: SetValues::None,
            },
        },
    );

    let set_role = map(
        rule! {
            SET ~ DEFAULT? ~ ROLE ~ #role_name
        },
        |(_, opt_is_default, _, role_name)| Statement::SetRole {
            is_default: opt_is_default.is_some(),
            role_name,
        },
    );

    let set_secondary_roles = map(
        rule! {
            SET ~ SECONDARY ~ ROLES ~ (ALL | NONE)
        },
        |(_, _, _, token)| {
            let option = match token.kind {
                TokenKind::ALL => SecondaryRolesOption::All,
                TokenKind::NONE => SecondaryRolesOption::None,
                _ => unreachable!(),
            };
            Statement::SetSecondaryRoles { option }
        },
    );

    let set_secondary_specify_roles = map(
        rule! {
            SET ~ SECONDARY ~ ROLES ~ #comma_separated_list1(role_name)
        },
        |(_, _, _, roles)| Statement::SetSecondaryRoles {
            option: SecondaryRolesOption::SpecifyRole(roles),
        },
    );

    let set_stmt = alt((
        map(
            rule! {
                SET ~ #set_type ~ #ident ~ "=" ~ #subexpr(0)
            },
            |(_, set_type, var, _, value)| Statement::SetStmt {
                settings: Settings {
                    set_type,
                    identifiers: vec![var],
                    values: SetValues::Expr(vec![Box::new(value)]),
                },
            },
        ),
        map_res(
            rule! {
                SET ~ #set_type ~ "(" ~ #comma_separated_list0(ident) ~ ")" ~ "="
                ~ "(" ~ #comma_separated_list0(subexpr(0)) ~ ")"
            },
            |(_, set_type, _, ids, _, _, _, values, _)| {
                if ids.len() == values.len() {
                    Ok(Statement::SetStmt {
                        settings: Settings {
                            set_type,
                            identifiers: ids,
                            values: SetValues::Expr(values.into_iter().map(|x| x.into()).collect()),
                        },
                    })
                } else {
                    Err(nom::Err::Failure(ErrorKind::other(
                        "inconsistent number of variables and values",
                    )))
                }
            },
        ),
        map(
            rule! {
                SET ~ #set_type ~ #ident ~ "=" ~ #query
            },
            |(_, set_type, var, _, query)| Statement::SetStmt {
                settings: Settings {
                    set_type,
                    identifiers: vec![var],
                    values: SetValues::Query(Box::new(query)),
                },
            },
        ),
        map(
            rule! {
                SET ~ #set_type ~ "(" ~ #comma_separated_list0(ident) ~ ")" ~ "=" ~ #query
            },
            |(_, set_type, _, vars, _, _, query)| Statement::SetStmt {
                settings: Settings {
                    set_type,
                    identifiers: vars,
                    values: SetValues::Query(Box::new(query)),
                },
            },
        ),
    ));

    // catalogs
    let show_catalogs = map(
        rule! {
            SHOW ~ CATALOGS ~ #show_limit?
        },
        |(_, _, limit)| Statement::ShowCatalogs(ShowCatalogsStmt { limit }),
    );
    let show_create_catalog = map(
        rule! {
            SHOW ~ CREATE ~ CATALOG ~ #ident
        },
        |(_, _, _, catalog)| Statement::ShowCreateCatalog(ShowCreateCatalogStmt { catalog }),
    );
    // TODO: support `COMMENT` in create catalog
    // TODO: use a more specific option struct instead of BTreeMap
    let create_catalog = map(
        rule! {
            CREATE ~ CATALOG ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ TYPE ~ "=" ~ #catalog_type
            ~ CONNECTION ~ "=" ~ #connection_options
        },
        |(_, _, opt_if_not_exists, catalog, _, _, ty, _, _, options)| {
            Statement::CreateCatalog(CreateCatalogStmt {
                if_not_exists: opt_if_not_exists.is_some(),
                catalog_name: catalog.to_string(),
                catalog_type: ty,
                catalog_options: options,
            })
        },
    );
    let drop_catalog = map(
        rule! {
            DROP ~ CATALOG ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, opt_if_exists, catalog)| {
            Statement::DropCatalog(DropCatalogStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
            })
        },
    );
    let use_catalog = map(
        rule! {
            (SET | USE)?  ~ CATALOG ~ #ident
        },
        |(_, _, catalog)| Statement::UseCatalog { catalog },
    );

    let show_online_nodes = map(
        rule! {
            SHOW ~ ONLINE ~ NODES
        },
        |(_, _, _)| Statement::ShowOnlineNodes(ShowOnlineNodesStmt {}),
    );

    let show_warehouses = map(
        rule! {
            SHOW ~ WAREHOUSES
        },
        |(_, _)| Statement::ShowWarehouses(ShowWarehousesStmt {}),
    );

    let show_workers = map(
        rule! {
            SHOW ~ WORKERS
        },
        |(_, _)| Statement::ShowWorkers(ShowWorkersStmt {}),
    );

    let use_warehouse = map(
        rule! {
            USE ~ WAREHOUSE ~ #ident
        },
        |(_, _, warehouse)| Statement::UseWarehouse(UseWarehouseStmt { warehouse }),
    );

    let create_warehouse = map(
        rule! {
            CREATE ~ WAREHOUSE ~ #ident ~ ("(" ~ #assign_nodes_list ~ ")")? ~ (WITH ~ #warehouse_cluster_option)?
        },
        |(_, _, warehouse, nodes, options)| {
            Statement::CreateWarehouse(CreateWarehouseStmt {
                warehouse,
                node_list: nodes.map(|(_, nodes, _)| nodes).unwrap_or_else(Vec::new),
                options: options.map(|(_, x)| x).unwrap_or_else(BTreeMap::new),
            })
        },
    );

    let create_worker = map(
        rule! {
            CREATE ~ WORKER ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ #ident ~ (WITH ~ #warehouse_cluster_option)?
        },
        |(_, _, opt_if_not_exists, name, options)| {
            Statement::CreateWorker(CreateWorkerStmt {
                if_not_exists: opt_if_not_exists.is_some(),
                name,
                options: options.map(|(_, x)| x).unwrap_or_else(BTreeMap::new),
            })
        },
    );

    let drop_warehouse = map(
        rule! {
            DROP ~ WAREHOUSE ~ #ident
        },
        |(_, _, warehouse)| Statement::DropWarehouse(DropWarehouseStmt { warehouse }),
    );

    let drop_worker = map(
        rule! {
            DROP ~ WORKER ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, opt_if_exists, name)| {
            Statement::DropWorker(DropWorkerStmt {
                if_exists: opt_if_exists.is_some(),
                name,
            })
        },
    );

    let rename_warehouse = map(
        rule! {
            RENAME ~ WAREHOUSE ~ #ident ~ TO ~ #ident
        },
        |(_, _, warehouse, _, new_warehouse)| {
            Statement::RenameWarehouse(RenameWarehouseStmt {
                warehouse,
                new_warehouse,
            })
        },
    );

    let resume_warehouse = map(
        rule! {
            RESUME ~ WAREHOUSE ~ #ident
        },
        |(_, _, warehouse)| Statement::ResumeWarehouse(ResumeWarehouseStmt { warehouse }),
    );

    let suspend_warehouse = map(
        rule! {
            SUSPEND ~ WAREHOUSE ~ #ident
        },
        |(_, _, warehouse)| Statement::SuspendWarehouse(SuspendWarehouseStmt { warehouse }),
    );

    let inspect_warehouse = map(
        rule! {
            INSPECT ~ WAREHOUSE ~ #ident
        },
        |(_, _, warehouse)| Statement::InspectWarehouse(InspectWarehouseStmt { warehouse }),
    );

    let alter_worker_action = map(
        rule! {
            SET ~ TAG ~ #tag_set_items
        },
        |(_, _, tags)| AlterWorkerAction::SetTag { tags },
    )
    .or(map(
        rule! {
            UNSET ~ TAG ~ #tag_unset_items
        },
        |(_, _, tags)| AlterWorkerAction::UnsetTag { tags },
    ))
    .or(map(
        rule! {
            SET ~ #warehouse_cluster_option
        },
        |(_, options)| AlterWorkerAction::SetOptions { options },
    ))
    .or(map(
        rule! {
            UNSET ~ #tag_unset_items
        },
        |(_, options)| AlterWorkerAction::UnsetOptions { options },
    ))
    .or(map(
        rule! {
            SUSPEND
        },
        |_| AlterWorkerAction::Suspend,
    ))
    .or(map(
        rule! {
            RESUME
        },
        |_| AlterWorkerAction::Resume,
    ));

    let alter_worker = map(
        rule! {
            ALTER ~ WORKER ~ #ident ~ #alter_worker_action
        },
        |(_, _, name, action)| Statement::AlterWorker(AlterWorkerStmt { name, action }),
    );

    let add_warehouse_cluster = map(
        rule! {
            ALTER ~ WAREHOUSE ~ #ident ~ ADD ~ CLUSTER ~ #ident ~ ("(" ~ #assign_nodes_list ~ ")")? ~ (WITH ~ #warehouse_cluster_option)?
        },
        |(_, _, warehouse, _, _, cluster, nodes, options)| {
            Statement::AddWarehouseCluster(AddWarehouseClusterStmt {
                warehouse,
                cluster,
                node_list: nodes.map(|(_, nodes, _)| nodes).unwrap_or_else(Vec::new),
                options: options.map(|(_, x)| x).unwrap_or_else(BTreeMap::new),
            })
        },
    );

    let drop_warehouse_cluster = map(
        rule! {
            ALTER ~ WAREHOUSE ~ #ident ~ DROP ~ CLUSTER ~ #ident
        },
        |(_, _, warehouse, _, _, cluster)| {
            Statement::DropWarehouseCluster(DropWarehouseClusterStmt { warehouse, cluster })
        },
    );

    let rename_warehouse_cluster = map(
        rule! {
            ALTER ~ WAREHOUSE ~ #ident ~ RENAME ~ CLUSTER ~ #ident ~ TO ~ #ident
        },
        |(_, _, warehouse, _, _, cluster, _, new_cluster)| {
            Statement::RenameWarehouseCluster(RenameWarehouseClusterStmt {
                warehouse,
                cluster,
                new_cluster,
            })
        },
    );

    let assign_warehouse_nodes = map(
        rule! {
            ALTER ~ WAREHOUSE ~ #ident ~ ASSIGN ~ NODES ~ "(" ~ #assign_warehouse_nodes_list ~ ")"
        },
        |(_, _, warehouse, _, _, _, nodes, _)| {
            Statement::AssignWarehouseNodes(AssignWarehouseNodesStmt {
                warehouse,
                node_list: nodes,
            })
        },
    );

    let unassign_warehouse_nodes = map(
        rule! {
            ALTER ~ WAREHOUSE ~ #ident ~ UNASSIGN ~ NODES ~ "(" ~ #unassign_warehouse_nodes_list ~ ")"
        },
        |(_, _, warehouse, _, _, _, nodes, _)| {
            Statement::UnassignWarehouseNodes(UnassignWarehouseNodesStmt {
                warehouse,
                node_list: nodes,
            })
        },
    );

    let show_workload_groups = map(
        rule! {
            SHOW ~ WORKLOAD ~ GROUPS
        },
        |(_, _, _)| Statement::ShowWorkloadGroups(ShowWorkloadGroupsStmt {}),
    );

    let create_workload_group = map(
        rule! {
            CREATE ~ WORKLOAD ~ GROUP ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ #ident ~ WITH ~ #workload_quotas
        },
        |(_, _, _, if_not_exists, name, _, quotas)| {
            Statement::CreateWorkloadGroup(CreateWorkloadGroupStmt {
                name,
                quotas,
                if_not_exists: if_not_exists.is_some(),
            })
        },
    );

    let drop_workload_group = map(
        rule! {
            DROP ~ WORKLOAD ~ GROUP ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, _, if_exists, name)| {
            Statement::DropWorkloadGroup(DropWorkloadGroupStmt {
                name,
                if_exists: if_exists.is_some(),
            })
        },
    );

    let rename_workload_group = map(
        rule! {
            RENAME ~ WORKLOAD ~ GROUP ~ #ident ~ TO ~ #ident
        },
        |(_, _, _, name, _, new_name)| {
            Statement::RenameWorkloadGroup(RenameWorkloadGroupStmt { name, new_name })
        },
    );

    let set_workload_group_quotas = map(
        rule! {
            ALTER ~ WORKLOAD ~ GROUP ~ #ident ~ SET ~ #workload_quotas
        },
        |(_, _, _, name, _, quotas)| {
            Statement::SetWorkloadQuotasGroup(SetWorkloadGroupQuotasStmt { name, quotas })
        },
    );

    let unset_workload_group_quotas = map(
        rule! {
            ALTER ~ WORKLOAD ~ GROUP ~ #ident ~ UNSET ~ #unset_source
        },
        |(_, _, _, name, _, quotas)| {
            Statement::UnsetWorkloadQuotasGroup(UnsetWorkloadGroupQuotasStmt { name, quotas })
        },
    );

    let show_tags = map(
        rule! {
            SHOW ~ TAGS ~ #show_options?
        },
        |(_, _, opt_options)| {
            let (filter, limit) = opt_options
                .map(|opts| (opts.show_limit, opts.limit))
                .unwrap_or((None, None));
            Statement::ShowTags(ShowTagsStmt { filter, limit })
        },
    );

    let show_databases = map(
        rule! {
            SHOW ~ FULL? ~ ( DATABASES | SCHEMAS ) ~ ( ( FROM | IN ) ~ ^#ident )? ~ #show_limit?
        },
        |(_, opt_full, _, opt_catalog, limit)| {
            Statement::ShowDatabases(ShowDatabasesStmt {
                catalog: opt_catalog.map(|(_, catalog)| catalog),
                full: opt_full.is_some(),
                limit,
            })
        },
    );

    let show_drop_databases = map(
        rule! {
            SHOW ~ DROP ~ ( DATABASES | DATABASES ) ~ ( FROM ~ ^#ident )? ~ #show_limit?
        },
        |(_, _, _, opt_catalog, limit)| {
            Statement::ShowDropDatabases(ShowDropDatabasesStmt {
                catalog: opt_catalog.map(|(_, catalog)| catalog),
                limit,
            })
        },
    );

    let show_create_database = map(
        rule! {
            SHOW ~ CREATE ~ ( DATABASE | SCHEMA ) ~ #dot_separated_idents_1_to_2
        },
        |(_, _, _, (catalog, database))| {
            Statement::ShowCreateDatabase(ShowCreateDatabaseStmt { catalog, database })
        },
    );

    let show_shares = map(
        rule! { SHOW ~ SHARES ~ #show_options? },
        |(_, _, show_options)| Statement::ShowShares(ShowSharesStmt { show_options }),
    );

    let desc_share = map(
        rule! {
            ( DESC | DESCRIBE ) ~ SHARE ~ #share_ref
        },
        |(_, _, name)| Statement::DescShare(DescShareStmt { name }),
    );

    let create_share = map_res(
        rule! {
            CREATE
            ~ ( OR ~ ^REPLACE )?
            ~ SHARE
            ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ ( CONNECTION ~ ^"=" ~ ^#ident )?
            ~ ( COMMENT ~ ^"=" ~ ^#literal_string )?
        },
        |(_, opt_or_replace, _, opt_if_not_exists, name, connection, comment)| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok::<_, nom::Err<ErrorKind>>(Statement::CreateShare(CreateShareStmt {
                create_option,
                name,
                connection: connection.map(|(_, _, connection)| connection),
                comment: comment.map(|(_, _, comment)| comment),
            }))
        },
    );

    let drop_share = map(
        rule! {
            DROP ~ SHARE ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, opt_if_exists, name)| {
            Statement::DropShare(DropShareStmt {
                if_exists: opt_if_exists.is_some(),
                name,
            })
        },
    );

    let alter_share_add_remove = map(
        rule! {
            ALTER ~ SHARE ~ ( IF ~ ^EXISTS )? ~ #ident ~ #alter_add_share_accounts ~ #share_accounts
        },
        |(_, _, opt_if_exists, name, add, accounts)| {
            let action = if add {
                AlterShareAction::AddAccounts { accounts }
            } else {
                AlterShareAction::RemoveAccounts { accounts }
            };
            Statement::AlterShare(AlterShareStmt {
                if_exists: opt_if_exists.is_some(),
                name,
                action,
            })
        },
    );

    let alter_share_set = map(
        rule! {
            ALTER ~ SHARE ~ ( IF ~ ^EXISTS )? ~ #ident ~ SET
            ~ #share_accounts?
            ~ ( CONNECTION ~ ^"=" ~ ^#ident )?
            ~ ( COMMENT ~ ^"=" ~ ^#literal_string )?
        },
        |(_, _, opt_if_exists, name, _, accounts, connection, comment)| {
            Statement::AlterShare(AlterShareStmt {
                if_exists: opt_if_exists.is_some(),
                name,
                action: AlterShareAction::Set {
                    accounts,
                    connection: connection.map(|(_, _, connection)| connection),
                    comment: comment.map(|(_, _, comment)| comment),
                },
            })
        },
    );
    let alter_share = alt((alter_share_add_remove, alter_share_set));

    let grant_share = map(
        rule! {
            GRANT ~ #priv_share_type ~ ON ~ #share_grant_object ~ TO ~ SHARE ~ #ident
        },
        |(_, privilege, _, object, _, _, share)| {
            Statement::GrantShare(GrantShareStmt {
                privilege,
                object,
                share,
            })
        },
    );

    let revoke_share = map(
        rule! {
            REVOKE ~ #priv_share_type ~ ON ~ #share_grant_object ~ FROM ~ SHARE ~ #ident
        },
        |(_, privilege, _, object, _, _, share)| {
            Statement::RevokeShare(RevokeShareStmt {
                privilege,
                object,
                share,
            })
        },
    );

    let create_database = map_res(
        rule! {
            CREATE
            ~ ( OR ~ ^REPLACE )?
            ~ ( DATABASE | SCHEMA )
            ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #database_ref
            ~ ( FROM ~ ^SHARE ~ ^#share_ref )?
            ~ ( ENGINE ~ ^"=" ~ ^#database_engine )?
            ~ ( OPTIONS ~ ^"(" ~ ^#sql_property_list ~ ^")" )?
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            database,
            share_opt,
            engine_opt,
            options_opt,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;

            let from_share = share_opt.map(|(_, _, share)| share);
            let engine = engine_opt.map(|(_, _, engine)| engine);
            let options = options_opt
                .map(|(_, _, options, _)| options)
                .unwrap_or_default();

            let statement = Statement::CreateDatabase(CreateDatabaseStmt {
                create_option,
                database,
                from_share,
                engine,
                options,
            });

            Ok(statement)
        },
    );

    let drop_database = map(
        rule! {
            DROP ~ ( DATABASE | SCHEMA ) ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_2
        },
        |(_, _, opt_if_exists, (catalog, database))| {
            Statement::DropDatabase(DropDatabaseStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
            })
        },
    );

    let undrop_database = map(
        rule! {
            UNDROP ~ DATABASE ~ #dot_separated_idents_1_to_2
        },
        |(_, _, (catalog, database))| {
            Statement::UndropDatabase(UndropDatabaseStmt { catalog, database })
        },
    );

    let alter_database = map(
        rule! {
            ALTER ~ DATABASE ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_2 ~ #alter_database_action
        },
        |(_, _, opt_if_exists, (catalog, database), action)| {
            Statement::AlterDatabase(AlterDatabaseStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                action,
            })
        },
    );
    let use_database = map(
        rule! {
            USE ~ #ident
        },
        |(_, database)| Statement::UseDatabase { database },
    );
    let show_tables = map(
        rule! {
            SHOW ~ FULL? ~ TABLES ~ HISTORY? ~ ( ( FROM | IN ) ~ #dot_separated_idents_1_to_2 )? ~ #show_limit?
        },
        |(_, opt_full, _, opt_history, ctl_db, limit)| {
            let (catalog, database) = match ctl_db {
                Some((_, (Some(c), d))) => (Some(c), Some(d)),
                Some((_, (None, d))) => (None, Some(d)),
                _ => (None, None),
            };
            Statement::ShowTables(ShowTablesStmt {
                catalog,
                database,
                full: opt_full.is_some(),
                limit,
                with_history: opt_history.is_some(),
            })
        },
    );

    fn from_tables(i: Input) -> IResult<(Option<Identifier>, Option<Identifier>, Identifier)> {
        let from_dot_table = map(
            rule! {
               ( FROM | IN ) ~ ^#dot_separated_idents_1_to_3
            },
            |(_, (catalog, database, table))| (catalog, database, table),
        );

        let from_table = map(
            rule! {
                ( FROM | IN ) ~ #ident
                ~ ( FROM | IN ) ~ ^#dot_separated_idents_1_to_2
            },
            |(_, table, _, (catalog, database))| (catalog, Some(database), table),
        );

        rule!(
            #from_table
            | #from_dot_table
        )
        .parse(i)
    }

    let show_columns = map(
        rule! {
            SHOW
            ~ FULL? ~ COLUMNS
            ~ #from_tables
            ~ #show_limit?
        },
        |(_, opt_full, _, (catalog, database, table), limit)| {
            Statement::ShowColumns(ShowColumnsStmt {
                catalog,
                database,
                table,
                full: opt_full.is_some(),
                limit,
            })
        },
    );
    let show_create_table = map(
        rule! {
            SHOW ~ CREATE ~ TABLE ~ #dot_separated_idents_1_to_3 ~ ( WITH ~ ^QUOTED_IDENTIFIERS )?
        },
        |(_, _, _, (catalog, database, table), comment_opt)| {
            Statement::ShowCreateTable(ShowCreateTableStmt {
                catalog,
                database,
                table,
                with_quoted_ident: comment_opt.is_some(),
            })
        },
    );
    let describe_table = map(
        rule! {
            ( DESC | DESCRIBE ) ~ TABLE? ~ #dot_separated_idents_1_to_3
        },
        |(_, _, (catalog, database, table))| {
            Statement::DescribeTable(DescribeTableStmt {
                catalog,
                database,
                table,
            })
        },
    );

    // parse `show fields from` statement
    let show_fields = map(
        rule! {
            SHOW ~ FIELDS ~ FROM ~ #dot_separated_idents_1_to_3
        },
        |(_, _, _, (catalog, database, table))| {
            Statement::DescribeTable(DescribeTableStmt {
                catalog,
                database,
                table,
            })
        },
    );

    let show_statistics = map(
        rule! {
            SHOW ~ STATISTICS ~ ( FROM ~ #show_stats_stmt)?
        },
        |(_, _, opt_stmt)| {
            Statement::ShowStatistics(opt_stmt.map_or(Default::default(), |(_, stmt)| stmt))
        },
    );

    let show_tables_status = map(
        rule! {
            SHOW ~ ( TABLES | TABLE ) ~ STATUS ~ ( FROM ~ ^#ident )? ~ #show_limit?
        },
        |(_, _, _, opt_database, limit)| {
            Statement::ShowTablesStatus(ShowTablesStatusStmt {
                database: opt_database.map(|(_, database)| database),
                limit,
            })
        },
    );
    let show_drop_tables_status = map(
        rule! {
            SHOW ~ DROP ~ ( TABLES | TABLE ) ~ ( FROM ~ ^#ident )? ~ #show_limit?
        },
        |(_, _, _, opt_database, limit)| {
            Statement::ShowDropTables(ShowDropTablesStmt {
                database: opt_database.map(|(_, database)| database),
                limit,
            })
        },
    );

    let attach_table = map(
        rule! {
            ATTACH ~ TABLE ~ #dot_separated_idents_1_to_3 ~ ("(" ~ #comma_separated_list1(ident) ~ ")")? ~ #uri_location
        },
        |(_, _, (catalog, database, table), columns_opt, uri_location)| {
            let columns_opt = columns_opt.map(|(_, v, _)| v);
            Statement::AttachTable(AttachTableStmt {
                catalog,
                database,
                table,
                columns_opt,
                uri_location,
            })
        },
    );
    let create_table_partition_by = map(
        rule! {
            #table_option ~ PARTITION ~ ^BY ~ ^"(" ~ ^#comma_separated_list1(expr) ~ ^")"
        },
        |(table_options, _, _, _, exprs, _)| (table_options, exprs),
    );
    let create_table = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ (TEMP| TEMPORARY|TRANSIENT)? ~ TABLE ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #dot_separated_idents_1_to_3
            ~ #create_table_source?
            ~ ( #engine )?
            ~ ( #uri_location )?
            ~ #create_table_partition_by?
            ~ ( CLUSTER ~ ^BY ~ ^#cluster_option )?
            ~ ( TTL ~ ^#expr )?
            ~ ( #table_option )?
            ~ ( PROPERTIES ~  #connection_options )?
            ~ ( AS ~ ^#query )?
        },
        |(
            _,
            opt_or_replace,
            opt_type,
            _,
            opt_if_not_exists,
            (catalog, database, table),
            source,
            engine,
            uri_location,
            opt_partition_by,
            opt_cluster_by,
            opt_ttl,
            opt_table_options,
            opt_table_properties,
            opt_as_query,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            let table_type = match opt_type.map(|t| t.kind) {
                None => TableType::Normal,
                Some(TRANSIENT) => TableType::Transient,
                Some(TEMP) | Some(TEMPORARY) => TableType::Temporary,
                _ => unreachable!(),
            };
            let (mut table_options, partition_by) = opt_partition_by
                .map(|(options, exprs)| (options, Some(exprs)))
                .unwrap_or_default();
            table_options.extend(opt_table_options.unwrap_or_default());
            Ok(Statement::CreateTable(CreateTableStmt {
                create_option,
                catalog,
                database,
                table,
                source,
                engine,
                uri_location,
                cluster_by: opt_cluster_by.map(|(_, _, cluster_by)| cluster_by),
                ttl: opt_ttl.map(|(_, ttl)| ttl),
                table_options,
                partition_by,
                table_properties: opt_table_properties.map(|(_, properties)| properties),
                as_query: opt_as_query.map(|(_, query)| Box::new(query)),
                table_type,
            }))
        },
    );
    let drop_table = map(
        rule! {
            DROP ~ TABLE ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3 ~ ALL?
        },
        |(_, _, opt_if_exists, (catalog, database, table), opt_all)| {
            Statement::DropTable(DropTableStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                table,
                all: opt_all.is_some(),
            })
        },
    );
    let undrop_table = map(
        rule! {
            UNDROP ~ TABLE ~ #dot_separated_idents_1_to_3
        },
        |(_, _, (catalog, database, table))| {
            Statement::UndropTable(UndropTableStmt {
                catalog,
                database,
                table,
            })
        },
    );
    let alter_table = alt((
        // Deprecated RECLUSTER syntax directly produces the canonical OPTIMIZE AST.
        map(
            rule! {
                ALTER ~ TABLE ~ ( IF ~ ^EXISTS )? ~ #recluster_table
            },
            |(_, _, _, stmt)| Statement::OptimizeTable(stmt),
        ),
        map(
            rule! {
                ALTER ~ TABLE ~ ( IF ~ ^EXISTS )? ~ #table_reference_only ~ #alter_table_action
            },
            |(_, _, opt_if_exists, table_reference, action)| {
                Statement::AlterTable(AlterTableStmt {
                    if_exists: opt_if_exists.is_some(),
                    table_reference,
                    action,
                })
            },
        ),
    ));
    let rename_table = map(
        rule! {
            RENAME ~ TABLE ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3 ~ TO ~ #dot_separated_idents_1_to_3
        },
        |(
            _,
            _,
            opt_if_exists,
            (catalog, database, table),
            _,
            (new_catalog, new_database, new_table),
        )| {
            Statement::RenameTable(RenameTableStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                table,
                new_catalog,
                new_database,
                new_table,
            })
        },
    );
    let truncate_table = map(
        rule! {
            TRUNCATE ~ TABLE ~ #dot_separated_idents_1_to_3
        },
        |(_, _, (catalog, database, table))| {
            Statement::TruncateTable(TruncateTableStmt {
                catalog,
                database,
                table,
            })
        },
    );
    let optimize_table = alt((
        map(
            rule! {
                OPTIMIZE ~ TABLE ~ #dot_separated_idents_1_to_2 ~ PURGE
            },
            |(_, _, (database, table), _)| {
                Statement::VacuumTable(VacuumTableStmt { database, table })
            },
        ),
        map(
            rule! {
                OPTIMIZE ~ TABLE ~ #dot_separated_idents_1_to_3 ~ #optimize_table_action ~ ( LIMIT ~ #literal_u64 )?
            },
            |(_, _, (catalog, database, table), action, opt_limit)| {
                Statement::OptimizeTable(OptimizeTableStmt {
                    catalog,
                    database,
                    table,
                    action,
                    limit: opt_limit.map(|(_, limit)| limit),
                })
            },
        ),
    ));
    let vacuum_temp_files = map(
        rule! {
            VACUUM ~ TEMPORARY ~ FILES ~ (RETAIN ~ #literal_duration)? ~ (LIMIT ~ #literal_u64)?
        },
        |(_, _, _, retain, opt_limit)| {
            Statement::VacuumTemporaryFiles(VacuumTemporaryFiles {
                limit: opt_limit.map(|(_, limit)| limit),
                retain: retain.map(|(_, reatin)| reatin),
            })
        },
    );
    let vacuum_table = map(
        rule! {
            VACUUM ~ TABLE ~ #dot_separated_idents_1_to_2
        },
        |(_, _, (database, table))| Statement::VacuumTable(VacuumTableStmt { database, table }),
    );
    let vacuum_tables = map(
        rule! {
            VACUUM ~ TABLES ~ (FROM ~ ^#ident)?
        },
        |(_, _, database)| {
            Statement::VacuumTables(VacuumTablesStmt {
                database: database.map(|(_, database)| database),
            })
        },
    );
    let vacuum_all = value(Statement::VacuumAll(VacuumAllStmt), rule! { VACUUM ~ ALL });
    let vacuum_drop_table = map(
        rule! {
            VACUUM ~ DROP ~ TABLE ~ (FROM ~ ^#ident)? ~ (LIMIT ~ #literal_u64)?
        },
        // `LIMIT` is accepted for compatibility with clients that still send the
        // legacy `VACUUM DROP TABLE [FROM db] LIMIT n` syntax; the value is ignored.
        |(_, _, _, database_option, _limit)| {
            Statement::VacuumDropTable(VacuumDropTableStmt {
                database: database_option.map(|(_, database)| database),
            })
        },
    );
    let dropped_keyword = match_ident_text("DROPPED");
    let objects_keyword = match_ident_text("OBJECTS");
    let vacuum_dropped_objects = map(
        rule! {
            VACUUM ~ #dropped_keyword ~ #objects_keyword ~ (FROM ~ ^#ident)?
        },
        |(_, _, _, database_option)| {
            Statement::VacuumDropTable(VacuumDropTableStmt {
                database: database_option.map(|(_, database)| database),
            })
        },
    );
    let vacuum_virtual_column = map(
        rule! {
            VACUUM ~ VIRTUAL ~ ^COLUMN ~ ^FROM ~ ^#dot_separated_idents_1_to_3
        },
        |(_, _, _, _, (catalog, database, table))| {
            Statement::VacuumVirtualColumn(VacuumVirtualColumnStmt {
                catalog,
                database,
                table,
            })
        },
    );
    let analyze_histogram_keyword = match_ident_text("HISTOGRAM");
    let analyze_algorithm_keyword = match_ident_text("ALGORITHM");
    let analyze_error_rate_keyword = match_ident_text("ERROR_RATE");
    let analyze_histogram_algorithm = map(
        rule! {
            #analyze_algorithm_keyword ~ "=" ~ #literal_string
        },
        |(_, _, algorithm)| AnalyzeHistogramOption::Algorithm(algorithm),
    );
    let analyze_histogram_error_rate = map_res(
        rule! {
            #analyze_error_rate_keyword ~ "=" ~ #literal
        },
        |(_, _, value)| {
            value
                .as_double()
                .map(AnalyzeHistogramOption::ErrorRate)
                .map_err(|_| nom::Err::Failure(ErrorKind::ExpectText("number")))
        },
    );
    let analyze_histogram_option = rule! {
        #analyze_histogram_algorithm
        | #analyze_histogram_error_rate
    };
    let analyze_histogram_options = map(
        rule! {
            WITH ~ #analyze_histogram_keyword ~ #comma_separated_list1(analyze_histogram_option)?
        },
        |(_, _, options)| {
            let mut histogram_options = AnalyzeHistogramOptions {
                algorithm: None,
                error_rate: None,
            };
            for option in options.unwrap_or_default() {
                match option {
                    AnalyzeHistogramOption::Algorithm(algorithm) => {
                        histogram_options.algorithm = Some(algorithm);
                    }
                    AnalyzeHistogramOption::ErrorRate(error_rate) => {
                        histogram_options.error_rate = Some(error_rate);
                    }
                }
            }
            histogram_options
        },
    );
    let analyze_table = map(
        rule! {
            ANALYZE ~ TABLE ~ #dot_separated_idents_1_to_3 ~ NOSCAN? ~ #analyze_histogram_options?
        },
        |(_, _, (catalog, database, table), no_scan, histogram_options)| {
            Statement::AnalyzeTable(AnalyzeTableStmt {
                catalog,
                database,
                table,
                no_scan: no_scan.is_some(),
                histogram_options,
            })
        },
    );
    let exists_table = map(
        rule! {
            EXISTS ~ TABLE ~ #dot_separated_idents_1_to_3
        },
        |(_, _, (catalog, database, table))| {
            Statement::ExistsTable(ExistsTableStmt {
                catalog,
                database,
                table,
            })
        },
    );

    let create_view = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ VIEW ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #dot_separated_idents_1_to_3
            ~ ( "(" ~ #comma_separated_list1(ident) ~ ")" )?
            ~ AS ~ #query
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            (catalog, database, view),
            opt_columns,
            _,
            query,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateView(CreateViewStmt {
                create_option,
                catalog,
                database,
                view,
                columns: opt_columns
                    .map(|(_, columns, _)| columns)
                    .unwrap_or_default(),
                query: Box::new(query),
            }))
        },
    );
    let drop_view = map(
        rule! {
            DROP ~ VIEW ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3
        },
        |(_, _, opt_if_exists, (catalog, database, view))| {
            Statement::DropView(DropViewStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                view,
            })
        },
    );
    let alter_view = map(
        rule! {
            ALTER ~ VIEW
            ~ #dot_separated_idents_1_to_3
            ~ ( "(" ~ #comma_separated_list1(ident) ~ ")" )?
            ~ AS ~ #query
        },
        |(_, _, (catalog, database, view), opt_columns, _, query)| {
            Statement::AlterView(AlterViewStmt {
                catalog,
                database,
                view,
                columns: opt_columns
                    .map(|(_, columns, _)| columns)
                    .unwrap_or_default(),
                query: Box::new(query),
            })
        },
    );
    let show_views = map(
        rule! {
            SHOW ~ FULL? ~ VIEWS ~ HISTORY? ~ ( ( FROM | IN ) ~ #dot_separated_idents_1_to_2 )? ~ #show_limit?
        },
        |(_, opt_full, _, opt_history, ctl_db, limit)| {
            let (catalog, database) = match ctl_db {
                Some((_, (Some(c), d))) => (Some(c), Some(d)),
                Some((_, (None, d))) => (None, Some(d)),
                _ => (None, None),
            };
            Statement::ShowViews(ShowViewsStmt {
                catalog,
                database,
                full: opt_full.is_some(),
                limit,
                with_history: opt_history.is_some(),
            })
        },
    );
    let describe_view = map(
        rule! {
            ( DESC | DESCRIBE ) ~ VIEW ~ #dot_separated_idents_1_to_3
        },
        |(_, _, (catalog, database, view))| {
            Statement::DescribeView(DescribeViewStmt {
                catalog,
                database,
                view,
            })
        },
    );

    let create_materialized_view = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ MATERIALIZED ~ ^VIEW ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #dot_separated_idents_1_to_3
            ~ ( "(" ~ #comma_separated_list1(ident) ~ ")" )?
            ~ ( CLUSTER ~ ^BY ~ ^#cluster_option )?
            ~ ( COMMENT ~ ^"=" ~ ^#literal_string )?
            ~ (#table_option)?
            ~ AS ~ #query
        },
        |(
            _,
            opt_or_replace,
            _,
            _,
            opt_if_not_exists,
            (catalog, database, view),
            opt_columns,
            opt_cluster_by,
            opt_comment,
            opt_table_options,
            _,
            query,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateMaterializedView(
                CreateMaterializedViewStmt {
                    create_option,
                    catalog,
                    database,
                    view,
                    columns: opt_columns
                        .map(|(_, columns, _)| columns)
                        .unwrap_or_default(),
                    cluster_by: opt_cluster_by.map(|(_, _, cluster_by)| cluster_by),
                    comment: opt_comment.map(|(_, _, comment)| comment),
                    table_options: opt_table_options.unwrap_or_default(),
                    query: Box::new(query),
                },
            ))
        },
    );
    let alter_materialized_view = alt((
        // Keep ALTER MATERIALIZED VIEW ... RECLUSTER as the same compatibility alias.
        map(
            rule! {
                ALTER ~ MATERIALIZED ~ ^VIEW ~ #recluster_table
            },
            |(_, _, _, stmt)| Statement::OptimizeTable(stmt),
        ),
        map(
            rule! {
                ALTER ~ MATERIALIZED ~ ^VIEW ~ #dot_separated_idents_1_to_3 ~ #alter_table_action
            },
            |(_, _, _, (catalog, database, view), action)| {
                Statement::AlterMaterializedView(AlterMaterializedViewStmt {
                    catalog,
                    database,
                    view,
                    action,
                })
            },
        ),
    ));
    let drop_materialized_view = map(
        rule! {
            DROP ~ MATERIALIZED ~ ^VIEW ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3
        },
        |(_, _, _, opt_if_exists, (catalog, database, view))| {
            Statement::DropMaterializedView(DropMaterializedViewStmt {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                view,
            })
        },
    );
    let refresh_materialized_view = map(
        rule! {
            REFRESH ~ MATERIALIZED ~ VIEW ~ ^#dot_separated_idents_1_to_3 ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, _, _, (catalog, database, view), limit)| {
            Statement::RefreshMaterializedView(RefreshMaterializedViewStmt {
                catalog,
                database,
                view,
                limit: limit.map(|(_, value)| value),
            })
        },
    );
    let refresh_dynamic_table = map(
        rule! {
            REFRESH ~ DYNAMIC ~ TABLE ~ ^#dot_separated_idents_1_to_3
        },
        |(_, _, _, (catalog, database, table))| {
            Statement::RefreshDynamicTable(RefreshDynamicTableStmt {
                catalog,
                database,
                table,
            })
        },
    );
    let refresh_lineage = map(
        rule! {
            REFRESH ~ LINEAGE ~ FOR ~ ^ALL ~ ^VIEWS ~ ( DRY ~ ^RUN )?
        },
        |(_, _, _, _, _, dry_run)| {
            Statement::RefreshLineage(RefreshLineageStmt {
                dry_run: dry_run.is_some(),
            })
        },
    );
    let show_create_materialized_view = map(
        rule! {
            SHOW ~ CREATE ~ MATERIALIZED ~ ^VIEW ~ #dot_separated_idents_1_to_3
        },
        |(_, _, _, _, (catalog, database, view))| {
            Statement::ShowCreateMaterializedView(ShowCreateMaterializedViewStmt {
                catalog,
                database,
                view,
            })
        },
    );
    let show_materialized_views = map(
        rule! {
            SHOW ~ MATERIALIZED ~ ^VIEWS ~ ( ( FROM | IN ) ~ #dot_separated_idents_1_to_2 )? ~ #show_limit?
        },
        |(_, _, _, ctl_db, limit)| {
            let (catalog, database) = match ctl_db {
                Some((_, (Some(c), d))) => (Some(c), Some(d)),
                Some((_, (None, d))) => (None, Some(d)),
                _ => (None, None),
            };
            Statement::ShowMaterializedViews(ShowMaterializedViewsStmt {
                catalog,
                database,
                limit,
            })
        },
    );

    let create_table_index = map_res(
        rule! {
            CREATE
            ~ ( OR ~ ^REPLACE )?
            ~ ASYNC?
            ~ #index_type ~ ^INDEX
            ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ ON ~ #dot_separated_idents_1_to_3
            ~ ^"(" ~ ^#comma_separated_list1(ident) ~ ^")"
            ~ ( #table_option )?
        },
        |(
            _,
            opt_or_replace,
            opt_async,
            index_type,
            _,
            opt_if_not_exists,
            index_name,
            _,
            (catalog, database, table),
            _,
            columns,
            _,
            opt_index_options,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateTableIndex(CreateTableIndexStmt {
                create_option,
                index_name,
                index_type,
                catalog,
                database,
                table,
                columns,
                sync_creation: opt_async.is_none(),
                index_options: opt_index_options.unwrap_or_default(),
            }))
        },
    );

    let drop_table_index = map(
        rule! {
            DROP ~ #index_type ~ ^INDEX ~ ( IF ~ ^EXISTS )? ~ #ident
            ~ ON ~ #dot_separated_idents_1_to_3
        },
        |(_, index_type, _, opt_if_exists, index_name, _, (catalog, database, table))| {
            Statement::DropTableIndex(DropTableIndexStmt {
                if_exists: opt_if_exists.is_some(),
                index_name,
                index_type,
                catalog,
                database,
                table,
            })
        },
    );

    let refresh_table_index = map(
        rule! {
            REFRESH ~ #index_type ~ INDEX ~ ^#ident ~ ^ON ~ ^#dot_separated_idents_1_to_3 ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, index_type, _, index_name, _, (catalog, database, table), opt_limit)| {
            Statement::RefreshTableIndex(RefreshTableIndexStmt {
                index_name,
                index_type,
                catalog,
                database,
                table,
                limit: opt_limit.map(|(_, limit)| limit),
            })
        },
    );

    let refresh_virtual_column = map(
        rule! {
            REFRESH ~ VIRTUAL ~ COLUMN ~ ^( FOR | ON ) ~ ^#dot_separated_idents_1_to_3 ~ ( WHERE ~ ^#expr )? ~ ( LIMIT ~ ^#literal_u64 )? ~ OVERWRITE?
        },
        |(_, _, _, _, (catalog, database, table), opt_selection, opt_limit, opt_overwrite)| {
            Statement::RefreshVirtualColumn(RefreshVirtualColumnStmt {
                catalog,
                database,
                table,
                selection: opt_selection.map(|(_, selection)| Box::new(selection)),
                limit: opt_limit.map(|(_, limit)| limit),
                overwrite: opt_overwrite.is_some(),
            })
        },
    );

    let refresh_stored_target = alt((
        map(
            rule! { ( FOR | ON ) ~ ^#dot_separated_idents_1_to_3 },
            |(_, t)| (vec![], t),
        ),
        map(
            rule! { #comma_separated_list1(ident) ~ ^( FOR | ON ) ~ ^#dot_separated_idents_1_to_3 },
            |(c, _, t)| (c, t),
        ),
    ));
    let refresh_stored_column = map(
        rule! {
            REFRESH ~ STORED ~ ( COLUMN | COLUMNS ) ~ ^#refresh_stored_target ~ ( WHERE ~ ^#expr )? ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, _, _, (columns, (catalog, database, table)), sel, lim)| {
            Statement::RefreshStoredColumn(RefreshStoredColumnStmt {
                catalog,
                database,
                table,
                columns,
                selection: sel.map(|(_, s)| Box::new(s)),
                limit: lim.map(|(_, l)| l),
            })
        },
    );

    fn refresh_target_list(i: Input) -> IResult<Vec<Identifier>> {
        let refresh_target_ident = map(
            rule! { #not(rule! { WHERE | LIMIT }) ~ #ident },
            |(_, id)| id,
        );
        alt((
            map(
                rule! { "(" ~ #comma_separated_list1(ident) ~ ")" },
                |(_, list, _)| list,
            ),
            comma_separated_list1(refresh_target_ident),
        ))
        .parse(i)
    }

    fn refresh_component_clause(i: Input) -> IResult<RefreshComponentClause> {
        alt((
            map(
                rule! { STORED ~ ^( COLUMN | COLUMNS ) ~ #refresh_target_list? },
                |(_, _, cols)| RefreshComponentClause::StoredColumns {
                    columns: cols.unwrap_or_default(),
                },
            ),
            map(
                rule! { ( INDEX | INDEXES ) ~ #refresh_target_list? },
                |(_, names)| RefreshComponentClause::Indexes {
                    names: names.unwrap_or_default(),
                },
            ),
            map(
                rule! { VIRTUAL ~ ^( COLUMN | COLUMNS ) ~ OVERWRITE? },
                |(_, _, overwrite)| RefreshComponentClause::VirtualColumns {
                    overwrite: overwrite.is_some(),
                },
            ),
        ))
        .parse(i)
    }

    let refresh_all = map(
        rule! {
            REFRESH ~ ALL ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, _, opt_limit)| {
            Statement::Refresh(RefreshStmt {
                target: RefreshTarget::All,
                selection: None,
                limit: opt_limit.map(|(_, l)| l),
            })
        },
    );

    let refresh_database = map(
        rule! {
            REFRESH ~ DATABASE ~ #dot_separated_idents_1_to_2 ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, _, (catalog, database), opt_limit)| {
            Statement::Refresh(RefreshStmt {
                target: RefreshTarget::Database { catalog, database },
                selection: None,
                limit: opt_limit.map(|(_, l)| l),
            })
        },
    );

    let refresh_tables = map(
        rule! {
            REFRESH ~ TABLES ~ ( ( FROM | IN ) ~ ^#dot_separated_idents_1_to_2 )? ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, _, opt_db, opt_limit)| {
            let (catalog, database) = match opt_db {
                Some((_, (c, d))) => (c, Some(d)),
                None => (None, None),
            };
            Statement::Refresh(RefreshStmt {
                target: RefreshTarget::Tables { catalog, database },
                selection: None,
                limit: opt_limit.map(|(_, l)| l),
            })
        },
    );

    let refresh_table = map(
        rule! {
            REFRESH ~ TABLE ~ ^#dot_separated_idents_1_to_3 ~ #refresh_component_clause? ~ ( WHERE ~ ^#expr )? ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, _, (catalog, database, name), opt_comp, opt_sel, opt_limit)| {
            Statement::Refresh(RefreshStmt {
                target: RefreshTarget::Object {
                    catalog,
                    database,
                    name,
                    component: opt_comp.unwrap_or(RefreshComponentClause::All),
                },
                selection: opt_sel.map(|(_, s)| Box::new(s)),
                limit: opt_limit.map(|(_, l)| l),
            })
        },
    );

    let refresh_object_shorthand = map(
        rule! {
            REFRESH ~ #dot_separated_idents_1_to_3 ~ #refresh_component_clause? ~ ( WHERE ~ ^#expr )? ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(_, (catalog, database, name), opt_comp, opt_sel, opt_limit)| {
            Statement::Refresh(RefreshStmt {
                target: RefreshTarget::Object {
                    catalog,
                    database,
                    name,
                    component: opt_comp.unwrap_or(RefreshComponentClause::All),
                },
                selection: opt_sel.map(|(_, s)| Box::new(s)),
                limit: opt_limit.map(|(_, l)| l),
            })
        },
    );

    let show_virtual_columns = map(
        rule! {
            SHOW ~ VIRTUAL ~ COLUMNS ~ ( ( FROM | IN ) ~ #ident )? ~ ( ( FROM | IN ) ~ ^#dot_separated_idents_1_to_2 )? ~ #show_limit?
        },
        |(_, _, _, opt_table, opt_db, limit)| {
            let table = opt_table.map(|(_, table)| table);
            let (catalog, database) = match opt_db {
                Some((_, (Some(c), d))) => (Some(c), Some(d)),
                Some((_, (None, d))) => (None, Some(d)),
                _ => (None, None),
            };
            Statement::ShowVirtualColumns(ShowVirtualColumnsStmt {
                catalog,
                database,
                table,
                limit,
            })
        },
    );

    let show_users = map(
        rule! {
            SHOW ~ USERS ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowUsers { show_options },
    );

    let describe_user = map(
        rule! {
            ( DESC | DESCRIBE ) ~ USER ~ #user_identity
        },
        |(_, _, user)| Statement::DescribeUser { user },
    );
    let show_public_keys = map(
        rule! {
            SHOW ~ PUBLIC ~ KEYS ~ FOR ~ USER ~ #user_identity
        },
        |(_, _, _, _, _, user)| Statement::ShowPublicKeys { user },
    );
    let create_user = map_res(
        rule! {
            CREATE ~  ( OR ~ ^REPLACE )? ~ USER ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #user_identity
            ~ IDENTIFIED ~ ( WITH ~ ^#auth_type )? ~ ( BY ~ ^#literal_string )?
            ~ ( WITH ~ ^#comma_separated_list1(user_option))?
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            user,
            _,
            opt_auth_type,
            opt_password,
            opt_user_option,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateUser(CreateUserStmt {
                create_option,
                user,
                auth_option: AuthOption {
                    auth_type: opt_auth_type.map(|(_, auth_type)| auth_type),
                    password: opt_password.map(|(_, password)| password),
                },
                user_options: opt_user_option
                    .map(|(_, user_options)| user_options)
                    .unwrap_or_default(),
            }))
        },
    );
    let alter_user = map(
        rule! {
            ALTER ~ USER ~ ( #map(rule! { USER ~ "(" ~ ")" }, |_| None) | #map(user_identity, Some) )
            ~ ( IDENTIFIED ~ ( WITH ~ ^#auth_type )? ~ ( BY ~ ^#literal_string )? )?
            ~ ( WITH ~ ^#comma_separated_list1(user_option) )?
        },
        |(_, _, user, opt_auth_option, opt_user_option)| {
            Statement::AlterUser(AlterUserStmt {
                user,
                auth_option: opt_auth_option.map(|(_, opt_auth_type, opt_password)| AuthOption {
                    auth_type: opt_auth_type.map(|(_, auth_type)| auth_type),
                    password: opt_password.map(|(_, password)| password),
                }),
                user_options: opt_user_option
                    .map(|(_, user_options)| user_options)
                    .unwrap_or_default(),
            })
        },
    );
    let drop_user = map(
        rule! {
            DROP ~ USER ~ ( IF ~ ^EXISTS )? ~ #user_identity
        },
        |(_, _, opt_if_exists, user)| Statement::DropUser {
            if_exists: opt_if_exists.is_some(),
            user,
        },
    );
    let show_roles = map(
        rule! {
            SHOW ~ ROLES ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowRoles { show_options },
    );
    let create_role = map_res(
        rule! {
            CREATE ~ ROLE ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ #role_name ~ ( COMMENT ~ ^"=" ~ ^#literal_string )?
        },
        |(_, _, opt_if_not_exists, role_name, opt_comment)| {
            let create_option = parse_create_option(false, opt_if_not_exists.is_some())?;
            Ok(Statement::CreateRole {
                create_option,
                role_name,
                comment: opt_comment.map(|(_, _, comment)| comment),
            })
        },
    );
    let alter_role = map(
        rule! {
            ALTER ~ ROLE ~ ( IF ~ ^EXISTS )? ~ ^#ident
             ~ #alter_role_action
        },
        |(_, _, opt_if_exists, name, action)| {
            let stmt = AlterRoleStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
                action,
            };
            Statement::AlterRole(stmt)
        },
    );
    pub fn alter_role_action(i: Input) -> IResult<AlterRoleAction> {
        let set_comment = map(
            rule! {
               SET ~ COMMENT ~ ^"=" ~ ^#literal_string
            },
            |(_, _, _, comment)| AlterRoleAction::Comment(Some(comment)),
        );
        let unset_comment = map(
            rule! {
               UNSET ~ COMMENT
            },
            |(_, _)| AlterRoleAction::Comment(None),
        );

        rule!(
            #set_comment
            | #unset_comment
        )
        .parse(i)
    }
    let drop_role = map(
        rule! {
            DROP ~ ROLE ~ ( IF ~ ^EXISTS )? ~ #role_name
        },
        |(_, _, opt_if_exists, role_name)| Statement::DropRole {
            if_exists: opt_if_exists.is_some(),
            role_name,
        },
    );
    let grant = map(
        rule! {
            GRANT ~ #grant_source ~ TO ~ #grant_option
        },
        |(_, source, _, grant_option)| {
            Statement::Grant(GrantStmt {
                source,
                principal: grant_option,
            })
        },
    );
    let grant_ownership = map(
        rule! {
            GRANT ~ OWNERSHIP ~ ON ~ #grant_ownership_level  ~ TO ~ ROLE ~ #role_name
        },
        |(_, _, _, level, _, _, role_name)| {
            Statement::Grant(GrantStmt {
                source: AccountMgrSource::Privs {
                    privileges: vec![UserPrivilegeType::Ownership],
                    level,
                },
                principal: PrincipalIdentity::Role(role_name),
            })
        },
    );
    let show_grants = map(
        rule! {
            SHOW ~ GRANTS ~ #show_grant_option? ~ ^#show_options?
        },
        |(_, _, show_grant_option, opt_limit)| match show_grant_option {
            Some(ShowGrantOption::PrincipalIdentity(principal)) => Statement::ShowGrants {
                principal: Some(principal),
                show_options: opt_limit,
            },
            None => Statement::ShowGrants {
                principal: None,
                show_options: opt_limit,
            },
            Some(ShowGrantOption::GrantObjectName(object)) => {
                Statement::ShowObjectPrivileges(ShowObjectPrivilegesStmt {
                    object,
                    show_option: opt_limit,
                })
            }
            Some(ShowGrantOption::OfRole(name)) => {
                Statement::ShowGrantsOfRole(ShowGranteesOfRoleStmt {
                    name,
                    show_option: opt_limit,
                })
            }
        },
    );
    let revoke = map(
        rule! {
            REVOKE ~ #revoke_source ~ FROM ~ #grant_option
        },
        |(_, source, _, grant_option)| {
            Statement::Revoke(RevokeStmt {
                source,
                principal: grant_option,
            })
        },
    );
    let create_udf = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ FUNCTION ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident ~ #udf_definition
            ~ ( DESC ~ ^"=" ~ ^#literal_string )?
        },
        |(_, opt_or_replace, _, opt_if_not_exists, udf_name, definition, opt_description)| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateUDF(CreateUDFStmt {
                create_option,
                udf_name,
                description: opt_description.map(|(_, _, description)| description),
                definition,
            }))
        },
    );
    let drop_udf = map(
        rule! {
            DROP ~ FUNCTION ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, opt_if_exists, udf_name)| Statement::DropUDF {
            if_exists: opt_if_exists.is_some(),
            udf_name,
        },
    );
    let alter_udf = map(
        rule! {
            ALTER ~ FUNCTION
            ~ #ident ~ #udf_definition
            ~ ( DESC ~ ^"=" ~ ^#literal_string )?
        },
        |(_, _, udf_name, definition, opt_description)| {
            Statement::AlterUDF(AlterUDFStmt {
                udf_name,
                description: opt_description.map(|(_, _, description)| description),
                definition,
            })
        },
    );

    // row policy
    // CREATE ROW ACCESS POLICY [ IF NOT EXISTS ] <name> AS
    // ( <arg_name> <arg_type> [ , ... ] ) RETURNS BOOLEAN -> <body>
    // [ COMMENT = '<string_literal>' ]
    let create_row_access = map(
        rule! {
            CREATE ~ ROW ~ ACCESS ~ POLICY ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident ~ #row_access_definition
            ~ ( COMMENT ~ ^"=" ~ ^#literal_string )?
        },
        |(_, _, _, _, opt_if_not_exists, name, definition, opt_comment)| {
            Statement::CreateRowAccessPolicy(CreateRowAccessPolicyStmt {
                if_not_exists: opt_if_not_exists.is_some(),
                name,
                description: opt_comment.map(|(_, _, description)| description),
                definition,
            })
        },
    );
    let drop_row_access = map(
        rule! {
            DROP ~ ROW ~ ACCESS ~ POLICY ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, _, _, opt_if_exists, name)| {
            let stmt = DropRowAccessPolicyStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
            };
            Statement::DropRowAccessPolicy(stmt)
        },
    );
    let describe_row_access = map(
        rule! {
            ( DESC | DESCRIBE ) ~ ROW ~ ACCESS ~ POLICY ~ #ident
        },
        |(_, _, _, _, name)| {
            Statement::DescRowAccessPolicy(DescRowAccessPolicyStmt {
                name: name.to_string(),
            })
        },
    );

    #[derive(Clone)]
    enum CreateTagOption {
        AllowedValues(Vec<Literal>),
        Comment(String),
    }

    let tag_allowed_values = map(
        rule! {
            ALLOWED_VALUES ~ ^"=" ~ ^"(" ~ #comma_separated_list1(literal) ~ ^")"
        },
        |(_, _, _, values, _)| CreateTagOption::AllowedValues(values),
    );

    let tag_comment = map(
        rule! {
            COMMENT ~ ^"=" ~ ^#literal_string
        },
        |(_, _, comment)| CreateTagOption::Comment(comment),
    );

    let tag_options = map(rule! { ( #tag_allowed_values | #tag_comment )* }, |opts| {
        opts
    });

    let create_tag = map_res(
        rule! {
            CREATE ~ TAG ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ #tag_options
        },
        |(_, _, opt_if_not_exists, name, options)| {
            let create_option = parse_create_option(false, opt_if_not_exists.is_some())?;
            let mut allowed_values = None;
            let mut comment = None;
            for opt in options {
                match opt {
                    CreateTagOption::AllowedValues(values) => {
                        allowed_values = Some(values);
                    }
                    CreateTagOption::Comment(text) => {
                        comment = Some(text);
                    }
                }
            }
            Ok(Statement::CreateTag(CreateTagStmt {
                create_option,
                name,
                allowed_values,
                comment,
            }))
        },
    );

    let drop_tag = map(
        rule! {
            DROP ~ TAG ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, opt_if_exists, name)| {
            Statement::DropTag(DropTagStmt {
                if_exists: opt_if_exists.is_some(),
                name,
            })
        },
    );

    // stages
    let create_stage = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ STAGE ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ ( #stage_name )
            ~ ( (URL ~ ^"=")? ~ #uri_location )?
            ~ ( #file_format_clause )?
            ~ ( (COMMENT | COMMENTS) ~ ^"=" ~ ^#literal_string )?
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            stage,
            url_opt,
            file_format_opt,
            comment_opt,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateStage(CreateStageStmt {
                create_option,
                stage_name: stage.to_string(),
                location: url_opt.map(|(_, location)| location),
                file_format_options: file_format_opt.unwrap_or_default(),
                comments: comment_opt.map(|v| v.2).unwrap_or_default(),
            }))
        },
    );
    let alter_stage = map(
        rule! {
            ALTER ~ STAGE ~ ( IF ~ ^EXISTS )? ~ #stage_name ~ #alter_stage_action
        },
        |(_, _, opt_if_exists, stage, action)| {
            Statement::AlterStage(AlterStageStmt {
                if_exists: opt_if_exists.is_some(),
                stage_name: stage.to_string(),
                action,
            })
        },
    );

    let list_stage = map(
        rule! {
            LIST ~ #at_string ~ (PATTERN ~ "=" ~ #literal_string)?
        },
        |(_, location, opt_pattern)| Statement::ListStage {
            location,
            pattern: opt_pattern.map(|v| v.2),
        },
    );

    let remove_stage = map(
        rule! {
            REMOVE ~ #at_string ~ (PATTERN ~ "=" ~ #literal_string)?
        },
        |(_, location, opt_pattern)| Statement::RemoveStage {
            location,
            pattern: opt_pattern.map(|v| v.2).unwrap_or_default(),
        },
    );

    let drop_stage = map(
        rule! {
            DROP ~ STAGE ~ ( IF ~ ^EXISTS )? ~ #stage_name
        },
        |(_, _, opt_if_exists, stage_name)| Statement::DropStage {
            if_exists: opt_if_exists.is_some(),
            stage_name: stage_name.to_string(),
        },
    );

    let desc_stage = map(
        rule! {
            (DESC | DESCRIBE) ~ STAGE ~ #ident
        },
        |(_, _, stage_name)| Statement::DescribeStage {
            stage_name: stage_name.to_string(),
        },
    );

    let network_rule_options = permutation((
        map(rule! { TYPE ~ "=" ~ #ident }, |(_, _, rule_type)| rule_type),
        map(rule! { MODE ~ "=" ~ #ident }, |(_, _, mode)| mode),
        map(
            rule! { VALUE_LIST ~ "=" ~ "(" ~ #comma_separated_list1(literal_string) ~ ")" },
            |(_, _, _, values, _)| values,
        ),
    ));
    let create_network_rule = map_res(
        rule! { CREATE ~ (OR ~ REPLACE)? ~ NETWORK ~ RULE ~ (IF ~ NOT ~ EXISTS)? ~ #ident ~ #network_rule_options },
        |(_, replace, _, _, exists, name, (rule_type, mode, values))| {
            Ok(Statement::ExternalAccess(
                ExternalAccessStmt::CreateNetworkRule {
                    name,
                    create_option: parse_create_option(replace.is_some(), exists.is_some())?,
                    rule_type,
                    mode,
                    values,
                },
            ))
        },
    );
    let alter_network_rule = map(
        rule! { ALTER ~ NETWORK ~ RULE ~ (IF ~ EXISTS)? ~ #ident ~ SET ~ VALUE_LIST ~ "=" ~ "(" ~ #comma_separated_list1(literal_string) ~ ")" },
        |(_, _, _, exists, name, _, _, _, _, values, _)| {
            Statement::ExternalAccess(ExternalAccessStmt::AlterNetworkRule {
                name,
                if_exists: exists.is_some(),
                values,
            })
        },
    );
    let drop_network_rule = map(
        rule! { DROP ~ NETWORK ~ RULE ~ (IF ~ EXISTS)? ~ #ident },
        |(_, _, _, exists, name)| {
            Statement::ExternalAccess(ExternalAccessStmt::DropNetworkRule {
                name,
                if_exists: exists.is_some(),
            })
        },
    );
    let create_external_access = map_res(
        rule! { CREATE ~ (OR ~ REPLACE)? ~ EXTERNAL ~ ACCESS ~ INTEGRATION ~ (IF ~ NOT ~ EXISTS)? ~ #ident ~ #external_access_options },
        |(_, replace, _, _, _, exists, name, (rules, enabled))| {
            let (Some(rules), Some(enabled)) = (rules, enabled) else {
                return Err(nom::Err::Failure(ErrorKind::other(
                    "Expected ALLOWED_NETWORK_RULES and ENABLED",
                )));
            };
            Ok(Statement::ExternalAccess(
                ExternalAccessStmt::CreateIntegration {
                    name,
                    create_option: parse_create_option(replace.is_some(), exists.is_some())?,
                    rules,
                    enabled,
                },
            ))
        },
    );
    let alter_external_access = map(
        rule! { ALTER ~ EXTERNAL ~ ACCESS ~ INTEGRATION ~ (IF ~ EXISTS)? ~ #ident ~ SET ~ #external_access_options },
        |(_, _, _, _, exists, name, _, (rules, enabled))| {
            Statement::ExternalAccess(ExternalAccessStmt::AlterIntegration {
                name,
                if_exists: exists.is_some(),
                rules,
                enabled,
            })
        },
    );
    let drop_external_access = map(
        rule! { DROP ~ (EXTERNAL ~ ACCESS)? ~ INTEGRATION ~ (IF ~ EXISTS)? ~ #ident },
        |(_, _, _, exists, name)| {
            Statement::ExternalAccess(ExternalAccessStmt::DropIntegration {
                name,
                if_exists: exists.is_some(),
            })
        },
    );

    // connections
    let connection_opt = connection_opt("=");
    let create_connection = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ CONNECTION ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident ~ STORAGE_TYPE ~ "=" ~  #literal_string ~ #connection_opt*
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            connection_name,
            _,
            _,
            storage_type,
            options,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            let options =
                BTreeMap::from_iter(options.iter().map(|(k, v)| (k.to_lowercase(), v.clone())));
            Ok(Statement::CreateConnection(CreateConnectionStmt {
                create_option,
                name: connection_name,
                storage_type,
                storage_params: options,
            }))
        },
    );

    let drop_connection = map(
        rule! {
            DROP ~ CONNECTION ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, opt_if_exists, connection_name)| {
            Statement::DropConnection(DropConnectionStmt {
                if_exists: opt_if_exists.is_some(),
                name: connection_name,
            })
        },
    );

    let desc_connection = map(
        rule! {
            (DESC | DESCRIBE) ~ CONNECTION ~ #ident
        },
        |(_, _, name)| Statement::DescribeConnection(DescribeConnectionStmt { name }),
    );

    let show_create_connection = map(
        rule! {
            SHOW ~ CREATE ~ CONNECTION ~ #ident
        },
        |(_, _, _, name)| Statement::ShowCreateConnection(ShowCreateConnectionStmt { name }),
    );

    let show_connections = map(
        rule! {
            SHOW ~ CONNECTIONS
        },
        |(_, _)| Statement::ShowConnections(ShowConnectionsStmt {}),
    );

    let alter_object_tag_action = alter_object_tags_action(
        |tags| AlterObjectTagAction::Set { tags },
        |tags| AlterObjectTagAction::Unset { tags },
    );

    let alter_object_tags = map(
        rule! {
            ALTER ~ #alter_object_tag_target ~ #alter_object_tag_action
        },
        |(_, object, action)| Statement::AlterObjectTag(AlterObjectTagStmt { object, action }),
    );

    let call = map(
        rule! {
            CALL ~ #ident ~ "(" ~ #comma_separated_list0(parameter_to_string) ~ ")"
        },
        |(_, name, _, args, _)| Statement::Call(CallStmt { name, args }),
    );

    let presign = map(
        rule! {
            PRESIGN ~ ( #presign_action )?
                ~ #presign_location
                ~ ( #presign_option )*
        },
        |(_, action, location, opts)| {
            let mut presign_stmt = PresignStmt {
                action: action.unwrap_or_default(),
                location,
                expire: None,
                content_type: None,
            };
            for opt in opts {
                presign_stmt.apply_option(opt);
            }
            Statement::Presign(presign_stmt)
        },
    );

    let create_file_format = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ FILE ~ FORMAT ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident ~ #format_options
        },
        |(_, opt_or_replace, _, _, opt_if_not_exists, name, file_format_options)| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            Ok(Statement::CreateFileFormat {
                create_option,
                name: name.to_string(),
                file_format_options,
            })
        },
    );

    let drop_file_format = map(
        rule! {
            DROP ~ FILE ~ FORMAT ~ ( IF ~  EXISTS )? ~ #ident
        },
        |(_, _, _, opt_if_exists, name)| Statement::DropFileFormat {
            if_exists: opt_if_exists.is_some(),
            name: name.to_string(),
        },
    );

    let show_file_formats = value(Statement::ShowFileFormats, rule! { SHOW ~ FILE ~ FORMATS });

    // data mark policy
    let create_data_mask_policy = map(
        rule! {
            CREATE ~ MASKING ~ POLICY ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ #ident ~ #data_mask_policy
        },
        |(_, _, _, opt_if_not_exists, name, policy)| {
            let stmt = CreateDatamaskPolicyStmt {
                if_not_exists: opt_if_not_exists.is_some(),
                name: name.to_string(),
                policy,
            };
            Statement::CreateDatamaskPolicy(stmt)
        },
    );
    let drop_data_mask_policy = map(
        rule! {
            DROP ~ MASKING ~ POLICY ~ ( IF ~ ^EXISTS )? ~ #ident
        },
        |(_, _, _, opt_if_exists, name)| {
            let stmt = DropDatamaskPolicyStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
            };
            Statement::DropDatamaskPolicy(stmt)
        },
    );
    let describe_data_mask_policy = map(
        rule! {
            ( DESC | DESCRIBE ) ~ MASKING ~ POLICY ~ #ident
        },
        |(_, _, _, name)| {
            Statement::DescDatamaskPolicy(DescDatamaskPolicyStmt {
                name: name.to_string(),
            })
        },
    );

    let create_network_policy = map_res(
        rule! {
            CREATE ~  ( OR ~ ^REPLACE )? ~ NETWORK ~ POLICY ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ ^#ident
             ~ ALLOWED_IP_LIST ~ ^Eq ~ ^"(" ~ ^#comma_separated_list0(literal_string) ~ ^")"
             ~ ( BLOCKED_IP_LIST ~ ^Eq ~ ^"(" ~ ^#comma_separated_list0(literal_string) ~ ^")" ) ?
             ~ ( COMMENT ~ ^Eq ~ ^#literal_string)?
        },
        |(
            _,
            opt_or_replace,
            _,
            _,
            opt_if_not_exists,
            name,
            _,
            _,
            _,
            allowed_ip_list,
            _,
            opt_blocked_ip_list,
            opt_comment,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            let stmt = CreateNetworkPolicyStmt {
                create_option,
                name: name.to_string(),
                allowed_ip_list,
                blocked_ip_list: match opt_blocked_ip_list {
                    Some(opt) => Some(opt.3),
                    None => None,
                },
                comment: match opt_comment {
                    Some(opt) => Some(opt.2),
                    None => None,
                },
            };
            Ok(Statement::CreateNetworkPolicy(stmt))
        },
    );
    let alter_network_policy = map(
        rule! {
            ALTER ~ NETWORK ~ POLICY ~ ( IF ~ ^EXISTS )? ~ ^#ident ~ SET
             ~ ( ALLOWED_IP_LIST ~ ^Eq ~ ^"(" ~ ^#comma_separated_list0(literal_string) ~ ^")" ) ?
             ~ ( BLOCKED_IP_LIST ~ ^Eq ~ ^"(" ~ ^#comma_separated_list0(literal_string) ~ ^")" ) ?
             ~ ( COMMENT ~ ^Eq ~ ^#literal_string)?
        },
        |(
            _,
            _,
            _,
            opt_if_exists,
            name,
            _,
            opt_allowed_ip_list,
            opt_blocked_ip_list,
            opt_comment,
        )| {
            let stmt = AlterNetworkPolicyStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
                allowed_ip_list: match opt_allowed_ip_list {
                    Some(opt) => Some(opt.3),
                    None => None,
                },
                blocked_ip_list: match opt_blocked_ip_list {
                    Some(opt) => Some(opt.3),
                    None => None,
                },
                comment: match opt_comment {
                    Some(opt) => Some(opt.2),
                    None => None,
                },
            };
            Statement::AlterNetworkPolicy(stmt)
        },
    );
    let drop_network_policy = map(
        rule! {
            DROP ~ NETWORK ~ POLICY ~ ( IF ~ ^EXISTS )? ~ ^#ident
        },
        |(_, _, _, opt_if_exists, name)| {
            let stmt = DropNetworkPolicyStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
            };
            Statement::DropNetworkPolicy(stmt)
        },
    );
    let describe_network_policy = map(
        rule! {
            ( DESC | DESCRIBE ) ~ NETWORK ~ POLICY ~ #ident
        },
        |(_, _, _, name)| {
            Statement::DescNetworkPolicy(DescNetworkPolicyStmt {
                name: name.to_string(),
            })
        },
    );
    let show_network_policies = value(
        Statement::ShowNetworkPolicies,
        rule! { SHOW ~ NETWORK ~ POLICIES },
    );

    let create_password_policy = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ PASSWORD ~ POLICY ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ ^#ident
             ~ #password_set_options
        },
        |(_, opt_or_replace, _, _, opt_if_not_exists, name, set_options)| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;
            let stmt = CreatePasswordPolicyStmt {
                create_option,
                name: name.to_string(),
                set_options,
            };
            Ok(Statement::CreatePasswordPolicy(stmt))
        },
    );
    let alter_password_policy = map(
        rule! {
            ALTER ~ PASSWORD ~ POLICY ~ ( IF ~ ^EXISTS )? ~ ^#ident
             ~ #alter_password_action
        },
        |(_, _, _, opt_if_exists, name, action)| {
            let stmt = AlterPasswordPolicyStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
                action,
            };
            Statement::AlterPasswordPolicy(stmt)
        },
    );
    let drop_password_policy = map(
        rule! {
            DROP ~ PASSWORD ~ POLICY ~ ( IF ~ ^EXISTS )? ~ ^#ident
        },
        |(_, _, _, opt_if_exists, name)| {
            let stmt = DropPasswordPolicyStmt {
                if_exists: opt_if_exists.is_some(),
                name: name.to_string(),
            };
            Statement::DropPasswordPolicy(stmt)
        },
    );
    let describe_password_policy = map(
        rule! {
            ( DESC | DESCRIBE ) ~ PASSWORD ~ POLICY ~ #ident
        },
        |(_, _, _, name)| {
            Statement::DescPasswordPolicy(DescPasswordPolicyStmt {
                name: name.to_string(),
            })
        },
    );
    let show_password_policies = map(
        rule! {
            SHOW ~ PASSWORD ~ POLICIES ~ ^#show_options?
        },
        |(_, _, _, show_options)| Statement::ShowPasswordPolicies { show_options },
    );

    let create_pipe = map(
        rule! {
            CREATE ~ PIPE ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ ( AUTO_INGEST ~ "=" ~ #literal_bool )?
            ~ ( (COMMENT | COMMENTS) ~ ^"=" ~ ^#literal_string )?
            ~ AS ~ #copy_into_table
        },
        |(_, _, opt_if_not_exists, pipe, ingest, comment_opt, _, copy_stmt)| {
            let copy_stmt = match copy_stmt {
                Statement::CopyIntoTable(stmt) => stmt,
                _ => {
                    unreachable!()
                }
            };
            Statement::CreatePipe(CreatePipeStmt {
                if_not_exists: opt_if_not_exists.is_some(),
                name: pipe.to_string(),
                auto_ingest: ingest.map(|v| v.2).unwrap_or_default(),
                comments: comment_opt.map(|v| v.2).unwrap_or_default(),
                copy_stmt,
            })
        },
    );

    let alter_pipe = map(
        rule! {
            ALTER ~ PIPE ~ ( IF ~ ^EXISTS )?
            ~ #ident ~ #alter_pipe_option
        },
        |(_, _, opt_if_exists, task, options)| {
            Statement::AlterPipe(AlterPipeStmt {
                if_exists: opt_if_exists.is_some(),
                name: task.to_string(),
                options,
            })
        },
    );

    let drop_pipe = map(
        rule! {
            DROP ~ PIPE ~ ( IF ~ ^EXISTS )?
            ~ #ident
        },
        |(_, _, opt_if_exists, task)| {
            Statement::DropPipe(DropPipeStmt {
                if_exists: opt_if_exists.is_some(),
                name: task.to_string(),
            })
        },
    );

    let desc_pipe = map(
        rule! {
            ( DESC | DESCRIBE ) ~ PIPE ~ #ident
        },
        |(_, _, task)| {
            Statement::DescribePipe(DescribePipeStmt {
                name: task.to_string(),
            })
        },
    );
    let create_notification = map(
        rule! {
            CREATE ~ NOTIFICATION ~ INTEGRATION
            ~ ( IF ~ ^NOT ~ ^EXISTS )?
            ~ #ident
            ~ TYPE ~ "=" ~ #ident
            ~ ENABLED ~ "=" ~ #literal_bool
            ~ #notification_webhook_clause?
            ~ ( WEBHOOK_BODY_TEMPLATE ~ ^"=" ~ ^#literal_string )?
            ~ ( (COMMENT | COMMENTS) ~ ^"=" ~ ^#literal_string )?
        },
        |(
            _,
            _,
            _,
            if_not_exists,
            name,
            _,
            _,
            notification_type,
            _,
            _,
            enabled,
            webhook,
            body_template,
            comment,
        )| {
            Statement::CreateNotification(CreateNotificationStmt {
                if_not_exists: if_not_exists.is_some(),
                name: name.to_string(),
                notification_type: notification_type.to_string(),
                enabled,
                webhook_opts: webhook,
                webhook_body_template: body_template.map(|(_, _, template)| template),
                comments: comment.map(|(_, _, comments)| comments),
            })
        },
    );

    let drop_notification = map(
        rule! {
            DROP ~ NOTIFICATION ~ INTEGRATION ~ ( IF ~ ^EXISTS )?
            ~ #ident
        },
        |(_, _, _, if_exists, name)| {
            Statement::DropNotification(DropNotificationStmt {
                if_exists: if_exists.is_some(),
                name: name.to_string(),
            })
        },
    );

    let alter_notification = map(
        rule! {
            ALTER ~ NOTIFICATION ~ INTEGRATION ~ ( IF ~ ^EXISTS )?
            ~ #ident
            ~ #alter_notification_options
        },
        |(_, _, _, if_exists, name, options)| {
            Statement::AlterNotification(AlterNotificationStmt {
                if_exists: if_exists.is_some(),
                name: name.to_string(),
                options,
            })
        },
    );

    let desc_notification = map(
        rule! {
            ( DESC | DESCRIBE ) ~ NOTIFICATION ~ INTEGRATION ~ #ident
        },
        |(_, _, _, name)| {
            Statement::DescribeNotification(DescribeNotificationStmt {
                name: name.to_string(),
            })
        },
    );

    let mut begin = value(Statement::Begin, rule! { BEGIN ~ TRANSACTION? });
    let mut commit = value(Statement::Commit, rule! { COMMIT });
    let mut abort = value(Statement::Abort, rule! { ABORT | ROLLBACK });

    let execute_immediate = map(
        rule! {
            EXECUTE ~ IMMEDIATE ~ #expr
        },
        |(_, _, script)| Statement::ExecuteImmediate(ExecuteImmediateStmt { script }),
    );

    let system_action = map(
        rule! {
            SYSTEM ~ #action
        },
        |(_, action)| Statement::System(SystemStmt { action }),
    );

    pub fn procedure_type(i: Input) -> IResult<ProcedureType> {
        map(rule! { #ident ~ #type_name }, |(name, data_type)| {
            ProcedureType {
                name: Some(name.to_string()),
                data_type,
            }
        })
        .parse(i)
    }

    fn procedure_return(i: Input) -> IResult<Vec<ProcedureType>> {
        let procedure_table_return = map(
            rule! {
                TABLE ~ "(" ~ #comma_separated_list1(procedure_type) ~ ")"
            },
            |(_, _, test, _)| test,
        );
        let procedure_single_return = map(rule! { #type_name }, |data_type| {
            vec![ProcedureType {
                name: None,
                data_type,
            }]
        });
        rule!(#procedure_single_return: "<type_name>"
            | #procedure_table_return: "TABLE(<var_name> <type_name>, ...)")
        .parse(i)
    }

    fn procedure_arg(i: Input) -> IResult<Option<Vec<ProcedureType>>> {
        let procedure_args = map(
            rule! {
                "(" ~ #comma_separated_list1(procedure_type) ~ ")"
            },
            |(_, args, _)| Some(args),
        );
        let procedure_empty_args = map(
            rule! {
                "(" ~ ")"
            },
            |(_, _)| None,
        );
        rule!(#procedure_empty_args: "()"
            | #procedure_args: "(<var_name> <type_name>, ...)")
        .parse(i)
    }

    // CREATE [ OR REPLACE ] PROCEDURE <name> ()
    // RETURNS { <result_data_type> }[ NOT NULL ]
    // LANGUAGE SQL
    // [ COMMENT = '<string_literal>' ] AS <procedure_definition>
    let create_procedure = map_res(
        rule! {
            CREATE ~ ( OR ~ ^REPLACE )? ~ PROCEDURE ~ ( IF ~ ^NOT ~ ^EXISTS )? ~ #ident ~ #procedure_arg ~ RETURNS ~ #procedure_return ~ LANGUAGE ~ SQL  ~ (COMMENT ~ "=" ~ #literal_string)? ~ AS ~ #code_string
        },
        |(
            _,
            opt_or_replace,
            _,
            opt_if_not_exists,
            name,
            args,
            _,
            return_type,
            _,
            _,
            opt_comment,
            _,
            script,
        )| {
            let create_option =
                parse_create_option(opt_or_replace.is_some(), opt_if_not_exists.is_some())?;

            let name = ProcedureIdentity {
                name: name.to_string(),
                args_type: if let Some(args) = &args {
                    args.iter().map(|arg| arg.data_type.clone()).collect()
                } else {
                    vec![]
                },
            };
            let stmt = CreateProcedureStmt {
                create_option,
                name,
                args,
                return_type,
                language: ProcedureLanguage::SQL,
                comment: match opt_comment {
                    Some(opt) => Some(opt.2),
                    None => None,
                },
                script,
            };
            Ok(Statement::CreateProcedure(stmt))
        },
    );

    let show_procedures = map(
        rule! {
            SHOW ~ PROCEDURES ~ #show_options?
        },
        |(_, _, show_options)| Statement::ShowProcedures { show_options },
    );

    // fn procedure_type_name(i: Input) -> IResult<Vec<TypeName>> {
    // let procedure_type_names = map(
    // rule! {
    // "(" ~ #comma_separated_list1(type_name) ~ ")"
    // },
    // |(_, args, _)| args,
    // );
    // let procedure_empty_types = map(
    // rule! {
    // "(" ~ ")"
    // },
    // |(_, _)| vec![],
    // );
    // rule!(#procedure_empty_types: "()"
    // | #procedure_type_names: "(<type_name>, ...)").parse(i)
    // }

    let call_procedure = map(
        rule! {
            CALL ~ PROCEDURE ~ #ident ~ "(" ~ #comma_separated_list0(subexpr(0))? ~ ")"
        },
        |(_, _, name, _, opt_args, _)| {
            Statement::CallProcedure(CallProcedureStmt {
                name,
                args: opt_args.unwrap_or_default(),
            })
        },
    );

    let drop_procedure = map(
        rule! {
            DROP ~ PROCEDURE ~ ( IF ~ ^EXISTS )? ~ #ident ~ #procedure_type_name
        },
        |(_, _, opt_if_exists, name, args)| {
            Statement::DropProcedure(DropProcedureStmt {
                if_exists: opt_if_exists.is_some(),
                name: ProcedureIdentity {
                    name: name.to_string(),
                    args_type: args,
                },
            })
        },
    );

    let describe_procedure = map(
        rule! {
            ( DESC | DESCRIBE ) ~ PROCEDURE ~ #ident ~ #procedure_type_name
        },
        |(_, _, name, args)| {
            Statement::DescProcedure(DescProcedureStmt {
                name: ProcedureIdentity {
                    name: name.to_string(),
                    args_type: args,
                },
            })
        },
    );

    try_dispatch!(i, false,
        SELECT | VALUES => query_statement(i),
        WITH => rule!(
            #delete
            | #update
            | #insert_stmt(false, false)
            | #copy_into
            | #query_statement
        ).parse(i),
        HintPrefix | LParen | FROM => query_statement(i),
        EXPLAIN => rule!(
            #explain_perf : "`EXPLAIN PERF [(events='<event>,...')] <statement>`"
            | #explain : "`EXPLAIN [VERBOSE | (<option>, ...)] [PIPELINE | GRAPH] <statement>`"
            | #explain_analyze : "`EXPLAIN ANALYZE <statement>`"
        ).parse(i),
        REPORT => rule!(#report: "`REPORT ISSUE <statement>`").parse(i),
        SETTINGS => rule!(#query_setting : "SETTINGS ( {<name> = <value> | (<name>, ...) = (<value>, ...)} )  Statement").parse(i),
        CATALOG => rule!(#use_catalog: "`USE CATALOG <catalog>`").parse(i),
        SHOW => rule!(
            (
                #show_tasks : "`SHOW TASKS [<show_limit>]`"
                | #show_settings : "`SHOW SETTINGS [<show_limit>]`"
                | #show_variables : "`SHOW VARIABLES [<show_limit>]`"
                | #show_tags : "`SHOW TAGS [<show_limit>]`"
                | #show_stages : "`SHOW STAGES`"
                | #show_process_list : "`SHOW PROCESSLIST`"
                | #show_metrics : "`SHOW METRICS`"
                | #show_engines : "`SHOW ENGINES`"
                | #show_functions : "`SHOW FUNCTIONS [<show_limit>]`"
                | #show_user_functions : "`SHOW USER FUNCTIONS [<show_limit>]`"
                | #show_table_functions : "`SHOW TABLE_FUNCTIONS [<show_limit>]`"
                | #show_indexes : "`SHOW INDEXES`"
                | #show_locks : "`SHOW LOCKS [IN ACCOUNT] [WHERE ...]`"
            )
            | (
                #show_catalogs : "`SHOW CATALOGS [<show_limit>]`"
                | #show_create_catalog : "`SHOW CREATE CATALOG <catalog>`"
                | #show_online_nodes: "`SHOW ONLINE NODES`"
                | #show_warehouses: "`SHOW WAREHOUSES`"
                | #show_workers: "`SHOW WORKERS`"
                | #show_workload_groups: "`SHOW WORKLOAD GROUPS`"
                | #show_databases : "`SHOW [FULL] DATABASES [(FROM | IN) <catalog>] [<show_limit>]`"
                | #show_drop_databases : "`SHOW DROP DATABASES [FROM <database>] [<show_limit>]`"
                | #show_create_database : "`SHOW CREATE DATABASE <database>`"
                | #show_shares : "`SHOW SHARES [LIKE '<pattern>'] [LIMIT <rows>]`"
            )
            | (
                #show_tables : "`SHOW [FULL] TABLES [FROM <database>] [<show_limit>]`"
                | #show_columns : "`SHOW [FULL] COLUMNS FROM <table> [FROM|IN <catalog>.<database>] [<show_limit>]`"
                | #show_create_table : "`SHOW CREATE TABLE [<database>.]<table>`"
                | #show_fields : "`SHOW FIELDS FROM [<database>.]<table>`"
                | #show_statistics: "`SHOW STATISTICS [FROM DATABASE [<catalog>.]<database> | FROM TABLE [<catalog>.]<database>.<table>]`"
                | #show_tables_status : "`SHOW TABLES STATUS [FROM <database>] [<show_limit>]`"
                | #show_drop_tables_status : "`SHOW DROP TABLES [FROM <database>]`"
                | #show_views : "`SHOW [FULL] VIEWS [FROM <database>] [<show_limit>]`"
                | #show_materialized_views : "`SHOW MATERIALIZED VIEWS [FROM [<catalog>.]<database>] [<show_limit>]`"
                | #show_create_materialized_view : "`SHOW CREATE MATERIALIZED VIEW [<database>.]<view>`"
                | #show_virtual_columns : "`SHOW VIRTUAL COLUMNS FROM <table> [FROM|IN <catalog>.<database>] [<show_limit>]`"
            )
            | (
                #show_users : "`SHOW USERS`"
                | #show_public_keys : "`SHOW PUBLIC KEYS FOR USER <user_name>`"
                | #show_roles : "`SHOW ROLES`"
                | #show_grants : "`SHOW GRANTS {FOR  { ROLE <role_name> | USER <user> }] | ON {DATABASE <db_name> | TABLE <db_name>.<table_name>} }`"
                | #show_connections: "`SHOW CONNECTIONS`"
                | #show_create_connection: "`SHOW CREATE CONNECTION <connection_name>`"
                | #show_file_formats: "`SHOW FILE FORMATS`"
                | #show_network_policies: "`SHOW NETWORK POLICIES`"
                | #show_password_policies: "`SHOW PASSWORD POLICIES [<show_options>]`"
                | #show_procedures : "`SHOW PROCEDURES [<show_options>]()`"
                | #show_streams: "`SHOW [FULL] STREAMS [FROM <database>] [<show_limit>]`"
                | #sequence
            )
        ).parse(i),
        USE => rule!(
                #use_catalog: "`USE CATALOG <catalog>`"
                | #use_warehouse: "`USE WAREHOUSE <warehouse>`"
                | #use_database : "`USE <database>`"
        ).parse(i),
        KILL => rule!(#kill_stmt : "`KILL (QUERY | CONNECTION) <object_id>`").parse(i),
        SET => rule!(
            #set_priority: "`SET PRIORITY (HIGH | MEDIUM | LOW) <object_id>`"
            | #set_role: "`SET [DEFAULT] ROLE <role>`"
            | #set_secondary_roles: "`SET SECONDARY ROLES (ALL | NONE)`"
            | #set_secondary_specify_roles: "`SET SECONDARY ROLES [role_name,...]`"
            | #set_stmt : "`SET [variable] {<name> = <value> | (<name>, ...) = (<value>, ...)}`"
            | #use_catalog: "`USE CATALOG <catalog>`"
        ).parse(i),
        UNSET => rule!(#unset_stmt : "`UNSET [variable] {<name> | (<name>, ...)}`").parse(i),
        SYSTEM => rule!(#system_action: "`SYSTEM (ENABLE | DISABLE) EXCEPTION_BACKTRACE`"
            ).parse(i),
        MERGE => rule!(#merge : "`MERGE INTO <target_table> USING <source> ON <join_expr> { matchedClause | notMatchedClause } [ ... ]`"
            ).parse(i),
        DELETE => rule!(#delete : "`DELETE FROM <table> [WHERE ...]`"
            ).parse(i),
        UPDATE => rule!(#update : "`UPDATE <table> SET <column> = <expr> [, <column> = <expr> , ... ] [WHERE ...]`"
            ).parse(i),
        INSERT => rule!(
            #conditional_multi_table_insert() : "`INSERT [OVERWRITE] {FIRST|ALL} { WHEN <condition> THEN intoClause [ ... ] } [ ... ] [ ELSE intoClause ] <subquery>`"
            | #unconditional_multi_table_insert() : "`INSERT [OVERWRITE] ALL intoClause [ ... ] <subquery>`"
            | #insert_stmt(false, false) : "`INSERT INTO [TABLE] <table> [(<column>, ...)] (VALUES <values> | <query>)`"
        ).parse(i),
        REPLACE => rule!(#replace_stmt(false) : "`REPLACE INTO [TABLE] <table> [(<column>, ...)] (FORMAT <format> | VALUES <values> | <query>)`"
            ).parse(i),
        COPY => rule!(#copy_into).parse(i),
        BEGIN => rule!(#begin).parse(i),
        COMMIT => rule!(#commit).parse(i),
        ABORT | ROLLBACK => rule!(#abort).parse(i),
        TRUNCATE => rule!(#truncate_table : "`TRUNCATE TABLE [<database>.]<table>`"
            ).parse(i),
        OPTIMIZE => rule!(#optimize_table : "`OPTIMIZE TABLE <table> (PURGE | (COMPACT [SEGMENT] | RECLUSTER [FINAL] [WHERE <expr>]) [LIMIT <n>])`"
            ).parse(i),
        VACUUM => rule!(
            #vacuum_all : "`VACUUM ALL`"
            | #vacuum_temp_files : "VACUUM TEMPORARY FILES [RETAIN number SECONDS|DAYS] [LIMIT number]"
            | #vacuum_tables : "`VACUUM TABLES [FROM <database>]`"
            | #vacuum_table : "`VACUUM TABLE [<database>.]<table>`"
            | #vacuum_drop_table : "`VACUUM DROP TABLE [FROM <database>]`"
            | #vacuum_dropped_objects : "`VACUUM DROPPED OBJECTS [FROM <database>]`"
            | #vacuum_virtual_column : "`VACUUM VIRTUAL COLUMN FROM [<database>.]<table>`"
        ).parse(i),
        ANALYZE => rule!(#analyze_table : "`ANALYZE TABLE [<database>.]<table>`"
            ).parse(i),
        EXISTS => rule!(#exists_table : "`EXISTS TABLE [<database>.]<table>`"
            ).parse(i),
        UNDROP => rule!(
            #undrop_database : "`UNDROP DATABASE <database>`"
            | #undrop_table : "`UNDROP TABLE [<database>.]<table>`"
        ).parse(i),
        ATTACH => rule!(#attach_table : "`ATTACH TABLE [<database>.]<table> <uri>`"
            ).parse(i),
        REFRESH => rule!(
            #refresh_all: "`REFRESH ALL [LIMIT <n>]`"
            | #refresh_lineage: "`REFRESH LINEAGE FOR ALL VIEWS [DRY RUN]`"
            | #refresh_materialized_view: "`REFRESH MATERIALIZED VIEW [<database>.]<view> [LIMIT <rows>]`"
            | #refresh_dynamic_table: "`REFRESH DYNAMIC TABLE [<database>.]<table>`"
            | #refresh_table_index: "`REFRESH <index_type> INDEX <index> ON [<database>.]<table> [LIMIT <limit>]`"
            | #refresh_virtual_column: "`REFRESH VIRTUAL COLUMN FOR [<database>.]<table>`"
            | #refresh_stored_column: "`REFRESH STORED COLUMN [<col>, ...] ON [<database>.]<table> [WHERE <expr>] [LIMIT <n>]`"
            | #refresh_database: "`REFRESH DATABASE [<catalog>.]<database> [LIMIT <n>]`"
            | #refresh_tables: "`REFRESH TABLES [FROM [<catalog>.]<database>] [LIMIT <n>]`"
            | #refresh_table: "`REFRESH [TABLE] [<database>.]<table> [WHERE <expr>] [LIMIT <n>]`"
            | #refresh_object_shorthand: "`REFRESH [<database>.]<object> [WHERE <expr>] [LIMIT <n>]`"
        ).parse(i),
        LIST => rule!(#list_stage: "`LIST @<stage_name> [pattern = '<pattern>']`"
            ).parse(i),
        REMOVE => rule!(#remove_stage: "`REMOVE @<stage_name> [pattern = '<pattern>']`"
            ).parse(i),
        PRESIGN => rule!(#presign: "`PRESIGN [{DOWNLOAD | UPLOAD}] <location> [EXPIRE = <seconds>]`"
            ).parse(i),
        CALL => rule!(
            #call: "`CALL <procedure_name>(<parameter>, ...)`"
            | #call_procedure : "`CALL PROCEDURE <procedure_name>()`"
        ).parse(i),
        EXECUTE => rule!(
            #execute_task: "`EXECUTE TASK <name>`"
            | #execute_immediate : "`EXECUTE IMMEDIATE $$ <script> $$`"
        ).parse(i),
        GRANT => rule!(
            #grant_share : "`GRANT { USAGE ON DATABASE <db> | SELECT ON TABLE [<db>.]<table> } TO SHARE <share>`"
            | #grant : "`GRANT { ROLE <role_name> | schemaObjectPrivileges | ALL [ PRIVILEGES ] ON <privileges_level> } TO { [ROLE <role_name>] | [USER] <user> }`"
            | #grant_ownership : "GRANT OWNERSHIP ON <privileges_level> TO ROLE <role_name>"
        ).parse(i),
        REVOKE => rule!(
            #revoke_share : "`REVOKE { USAGE ON DATABASE <db> | SELECT ON TABLE [<db>.]<table> } FROM SHARE <share>`"
            | #revoke : "`REVOKE { ROLE <role_name> | schemaObjectPrivileges | ALL [ PRIVILEGES ] ON <privileges_level> } FROM { [ROLE <role_name>] | [USER] <user> }`"
            ).parse(i),
        COMMENT => rule!(#comment).parse(i),
        DESC | DESCRIBE => rule!(
            #desc_task : "`DESC | DESCRIBE TASK <name>`"
            | #describe_view : "`DESCRIBE VIEW [<database>.]<view>`"
            | #describe_user: "`DESCRIBE USER <user_name>`"
            | #describe_row_access : "`DESC[RIBE] ROW ACCESS POLICY <name>`"
            | #desc_stage: "`DESC STAGE <stage_name>`"
            | #describe_data_mask_policy: "`DESC MASKING POLICY mask_name`"
            | #describe_network_policy: "`DESC NETWORK POLICY name`"
            | #describe_password_policy: "`DESC PASSWORD POLICY name`"
            | #desc_pipe : "`DESC | DESCRIBE PIPE <name>`"
            | #desc_notification : "`DESC | DESCRIBE NOTIFICATION INTEGRATION <name>`"
            | #desc_connection: "`DESC | DESCRIBE CONNECTION  <connection_name>`"
            | #describe_procedure : "`DESC PROCEDURE <procedure_name>()`"
            | #describe_stream : "`DESCRIBE STREAM [<database>.]<stream>`"
            | #desc_share : "`DESC[RIBE] SHARE [<provider_tenant>.]<share>`"
            | #describe_table : "`DESCRIBE [<database>.]<table>`"
            | #sequence
        ).parse(i),
        CREATE => rule!(
            (
                #create_task : "`CREATE TASK [ IF NOT EXISTS ] <name>
  [ { WAREHOUSE = <string> } ]
  [ SCHEDULE = { <num> MINUTE | USING CRON <expr> <time_zone> } ]
  [ AFTER <string>, <string>...]
  [ WHEN boolean_expr ]
  [ SUSPEND_TASK_AFTER_NUM_FAILURES = <num> ]
  [ ERROR_INTEGRATION = <string_literal> ]
  [ COMMENT = '<string_literal>' ]
AS
  <sql>`"
                | #create_catalog: "`CREATE CATALOG [IF NOT EXISTS] <catalog> TYPE=<catalog_type> CONNECTION=<catalog_options>`"
                | #create_warehouse: "`CREATE WAREHOUSE <warehouse> [(ASSIGN <node_size> NODES [FROM <node_group>] [, ...])] WITH [warehouse_size = <warehouse_size>]`"
                | #create_worker: "`CREATE WORKER [IF NOT EXISTS] <name> [WITH <key>=<value> [, ...]]`"
                | #create_workload_group: "`CREATE WORKLOAD GROUP [IF NOT EXISTS] <name> WITH [<workload_group_quotas>]`"
                | #create_share : "`CREATE [OR REPLACE] SHARE [IF NOT EXISTS] <name> [CONNECTION = <connection>] [COMMENT = '<string_literal>']`"
                | #create_database : "`CREATE [OR REPLACE] DATABASE [IF NOT EXISTS] <database> [FROM SHARE <provider>.<share>] [ENGINE = <engine>]`"
                | #create_table : "`CREATE [OR REPLACE] TABLE [IF NOT EXISTS] [<database>.]<table> [<source>] [<table_options>]`"
                | #create_view : "`CREATE [OR REPLACE] VIEW [IF NOT EXISTS] [<database>.]<view> [(<column>, ...)] AS SELECT ...`"
                | #create_materialized_view : "`CREATE [OR REPLACE] MATERIALIZED VIEW [IF NOT EXISTS] [<database>.]<view> [(<column>, ...)] [CLUSTER BY [LINEAR] (...)] [COMMENT = '<string_literal>'] AS SELECT ...`"
                | #create_table_index: "`CREATE [OR REPLACE] <index_type> INDEX [IF NOT EXISTS] <index> ON [<database>.]<table>(<column>, ...)`"
            )
            | (
                #create_stage: "`CREATE [OR REPLACE] STAGE [ IF NOT EXISTS ] <stage_name>
                [ FILE_FORMAT = ( { TYPE = { CSV | PARQUET } [ formatTypeOptions ] ) } ]
                [ COPY_OPTIONS = ( copyOptions ) ]
                [ COMMENT = '<string_literal>' ]`"
                | #create_tag: "`CREATE TAG [IF NOT EXISTS] <tag_name> [ALLOWED_VALUES = ('v1', ...)] [COMMENT = '<comment>']`"
                | #create_file_format: "`CREATE FILE FORMAT [ IF NOT EXISTS ] <format_name> formatTypeOptions`"
                | #create_pipe : "`CREATE PIPE [ IF NOT EXISTS ] <name>
  [ AUTO_INGEST = [ TRUE | FALSE ] ]
  [ COMMENT = '<string_literal>' ]
AS
  <copy_sql>`"
                | #create_notification : "`CREATE NOTIFICATION INTEGRATION [ IF NOT EXISTS ] <name>
    TYPE = <type>
    ENABLED = <bool>
    [ WEBHOOK = ( url = <string_literal>, method = <string_literal>, authorization_header = <string_literal> ) ]
    [ COMMENT = '<string_literal>' ]`"
                | #create_network_rule: "CREATE NETWORK RULE"
                | #create_external_access: "CREATE EXTERNAL ACCESS INTEGRATION"
                | #create_connection: "`CREATE [OR REPLACE] CONNECTION [IF NOT EXISTS] <connection_name> STORAGE_TYPE = <type> <storage_configs>`"
                | #create_row_access : "`CREATE ROW ACCESS POLICY [ IF NOT EXISTS ] <name> AS ( <arg_name> <arg_type> [ , ... ] ) RETURNS BOOLEAN -> <body> [ COMMENT = '<string_literal>' ]`"
                | #create_user : "`CREATE [OR REPLACE] USER [IF NOT EXISTS] '<username>' IDENTIFIED [WITH <auth_type>] [BY <password>] [WITH <user_option>, ...]`"
                | #create_role : "`CREATE ROLE [IF NOT EXISTS] <role_name> [COMMENT ='<string_literal>']`"
                | #create_udf : "`CREATE [OR REPLACE] FUNCTION [IF NOT EXISTS] <udf_name> <udf_definition> [DESC = <description>]`"
                | #create_data_mask_policy: "`CREATE MASKING POLICY [IF NOT EXISTS] mask_name as (val1 val_type1 [, val type]) return type -> case`"
                | #create_network_policy: "`CREATE NETWORK POLICY [IF NOT EXISTS] name ALLOWED_IP_LIST = ('ip1' [, 'ip2']) [BLOCKED_IP_LIST = ('ip1' [, 'ip2'])] [COMMENT = '<string_literal>']`"
                | #create_password_policy: "`CREATE PASSWORD POLICY [IF NOT EXISTS] name [PASSWORD_MIN_LENGTH = <u64_literal>] ... [COMMENT = '<string_literal>']`"
                | #create_procedure : "`CREATE [ OR REPLACE ] PROCEDURE <procedure_name>() RETURNS { <result_data_type> [ NOT NULL ] | TABLE(<var_name> <data_type>, ...)} LANGUAGE SQL [ COMMENT = '<string_literal>' ] AS <procedure_definition>`"
            )
            | (
                #dynamic_table
                | #create_stream: "`CREATE [OR REPLACE] STREAM [IF NOT EXISTS] [<database>.]<stream> ON TABLE [<database>.]<table> [<travel_point>] [COMMENT = '<string_literal>']`"
                | #sequence
            )
        ).parse(i),
        DROP => rule!(
            (
                #drop_task : "`DROP TASK [ IF EXISTS ] <name>`"
                | #drop_catalog: "`DROP CATALOG [IF EXISTS] <catalog>`"
                | #drop_warehouse: "`DROP WAREHOUSE <warehouse>`"
                | #drop_worker: "`DROP WORKER [IF EXISTS] <name>`"
                | #drop_warehouse_cluster: "`ALTER WAREHOUSE <warehouse> DROP CLUSTER <cluster>`"
                | #drop_workload_group: "`DROP WORKLOAD GROUP [ IF EXISTS ] <name>`"
                | #drop_share : "`DROP SHARE [IF EXISTS] <name>`"
                | #drop_database : "`DROP DATABASE [IF EXISTS] <database>`"
                | #drop_table : "`DROP TABLE [IF EXISTS] [<database>.]<table>`"
                | #drop_view : "`DROP VIEW [IF EXISTS] [<database>.]<view>`"
                | #drop_materialized_view : "`DROP MATERIALIZED VIEW [IF EXISTS] [<database>.]<view>`"
                | #drop_table_index: "`DROP <index_type> INDEX [IF EXISTS] <index> ON [<database>.]<table>`"
            )
            | (
                #drop_stage: "`DROP STAGE <stage_name>`"
                | #drop_tag: "`DROP TAG [IF EXISTS] <tag_name>`"
                | #drop_file_format: "`DROP FILE FORMAT  [ IF EXISTS ] <format_name>`"
                | #drop_pipe : "`DROP PIPE [ IF EXISTS ] <name>`"
                | #drop_notification : "`DROP NOTIFICATION INTEGRATION [ IF EXISTS ] <name>`"
                | #drop_network_rule: "DROP NETWORK RULE"
                | #drop_external_access: "DROP EXTERNAL ACCESS INTEGRATION"
                | #drop_connection: "`DROP CONNECTION [IF EXISTS] <connection_name>`"
                | #drop_row_access : "`DROP ROW ACCESS POLICY [ IF EXISTS ] <name>`"
                | #drop_user : "`DROP USER [IF EXISTS] '<username>'`"
                | #drop_role : "`DROP ROLE [IF EXISTS] <role_name>`"
                | #drop_udf : "`DROP FUNCTION [IF EXISTS] <udf_name>`"
                | #drop_data_mask_policy: "`DROP MASKING POLICY [IF EXISTS] mask_name`"
                | #drop_network_policy: "`DROP NETWORK POLICY [IF EXISTS] name`"
                | #drop_password_policy: "`DROP PASSWORD POLICY [IF EXISTS] name`"
                | #drop_procedure : "`DROP PROCEDURE <procedure_name>()`"
            )
            | (
                #drop_stream: "`DROP STREAM [IF EXISTS] [<database>.]<stream>`"
                | #sequence
            )
        ).parse(i),
        ALTER => rule!(
            #alter_task : "`ALTER TASK [ IF EXISTS ] <name> SUSPEND | RESUME | SET <option> = <value>` | UNSET <option> | MODIFY AS <sql> | MODIFY WHEN <boolean_expr> | ADD/REMOVE AFTER <string>, <string>...`"
            | #add_warehouse_cluster: "`ALTER WAREHOUSE <warehouse> ADD CLUSTER <cluster> [(ASSIGN <node_size> NODES [FROM <node_group>] [, ...])] WITH [cluster_size = <cluster_size>]`"
            | #drop_warehouse_cluster: "`ALTER WAREHOUSE <warehouse> DROP CLUSTER <cluster>`"
            | #rename_warehouse_cluster: "`ALTER WAREHOUSE <warehouse> RENAME CLUSTER <cluster> TO <new_cluster>`"
            | #assign_warehouse_nodes: "`ALTER WAREHOUSE <warehouse> ASSIGN NODES ( ASSIGN <node_size> NODES [FROM <node_group>] FOR <cluster> [, ...] )`"
            | #unassign_warehouse_nodes: "`ALTER WAREHOUSE <warehouse> UNASSIGN NODES ( UNASSIGN <node_size> NODES [FROM <node_group>] FOR <cluster> [, ...] )`"
            | #alter_worker: "`ALTER WORKER <name> SET TAG <name> = '<value>' [, ...] | UNSET TAG <name> [, ...] | SET <key> = '<value>' [, ...] | UNSET <key> [, ...] | SUSPEND | RESUME`"
            | #set_workload_group_quotas: "`ALTER WORKLOAD GROUP <name> SET [<workload_group_quotas>]`"
            | #unset_workload_group_quotas: "`ALTER WORKLOAD GROUP <name> UNSET {<name> | (<name>, ...)}`"
            | #alter_object_tags: "`ALTER {DATABASE | TABLE | STAGE | USER | ROLE | CONNECTION | VIEW | STREAM | FUNCTION | PROCEDURE} ... SET TAG <name> = '<value>' [, ...] | UNSET TAG <name> [, ...]`"
            | #alter_stage : "`ALTER STAGE [IF EXISTS] <name> SET <option> [, ...] | UNSET <option> [, ...]`"
            | #alter_database : "`ALTER DATABASE [IF EXISTS] <action>`"
            | (
                #alter_materialized_view : "`ALTER MATERIALIZED VIEW [<database>.]<view> {CLUSTER BY (...) | DROP CLUSTER KEY | RECLUSTER [FINAL] [LIMIT <limit>] | SET OPTIONS (...) | UNSET OPTIONS ... | COMMENT = '<string_literal>'}`"
                | #alter_share : "`ALTER SHARE [IF EXISTS] <name> { ADD | REMOVE } ACCOUNTS = <tenant> [, ...] | SET [ACCOUNTS = <tenant> [, ...]] [CONNECTION = <connection>] [COMMENT = '<string_literal>']`"
                | #alter_table : "`ALTER TABLE [<database>.]<table> <action>`"
            )
            | #alter_view : "`ALTER VIEW [<database>.]<view> [(<column>, ...)] AS SELECT ...`"
            | #alter_user : "`ALTER USER ('<username>' | USER()) [IDENTIFIED [WITH <auth_type>] [BY <password>]] [WITH <user_option>, ...]`"
            | #alter_role : "`ALTER ROLE [IF EXISTS] <role_name> SET COMMENT = '<string_literal>' | UNSET COMMENT`"
            | #alter_udf : "`ALTER FUNCTION <udf_name> <udf_definition> [DESC = <description>]`"
            | #alter_network_policy: "`ALTER NETWORK POLICY [IF EXISTS] name SET [ALLOWED_IP_LIST = ('ip1' [, 'ip2'])] [BLOCKED_IP_LIST = ('ip1' [, 'ip2'])] [COMMENT = '<string_literal>']`"
            | #alter_password_policy: "`ALTER PASSWORD POLICY [IF EXISTS] name SET [PASSWORD_MIN_LENGTH = <u64_literal>] ... [COMMENT = '<string_literal>']`"
            | #alter_pipe : "`ALTER PIPE [ IF EXISTS ] <name> SET <option> = <value>` | REFRESH <option> = <value>`"
            | (
                #alter_network_rule: "ALTER NETWORK RULE"
                | #alter_external_access: "ALTER EXTERNAL ACCESS INTEGRATION"
                | #alter_notification : "`ALTER NOTIFICATION INTEGRATION [ IF EXISTS ] <name> SET <option> = <value>`"
            )
        ).parse(i),
        RENAME => rule!(
            #rename_warehouse: "`RENAME WAREHOUSE <warehouse> TO <new_warehouse>`"
            | #rename_workload_group: "`RENAME WORKLOAD GROUP <old_name> TO <new_name>`"
            | #rename_table : "`RENAME TABLE [<database>.]<table> TO <new_table>`"
        ).parse(i),
        RESUME => rule!(#resume_warehouse: "`RESUME WAREHOUSE <warehouse>`").parse(i),
        SUSPEND => rule!(#suspend_warehouse: "`SUSPEND WAREHOUSE <warehouse>`").parse(i),
        INSPECT => rule!(#inspect_warehouse: "`INSPECT WAREHOUSE <warehouse>`"
            ).parse(i),
    )
}

pub fn statement(i: Input) -> IResult<StatementWithFormat> {
    map(
        rule! {
            #statement_body ~ ( FORMAT ~ ^#ident )? ~ ";"? ~ &EOI
        },
        |(stmt, opt_format, _, _)| StatementWithFormat {
            stmt,
            format: opt_format.map(|(_, format)| format.name),
        },
    )
    .parse(i)
}

fn external_access_options(i: Input) -> IResult<(Option<Vec<Identifier>>, Option<bool>)> {
    let rules = map(
        rule! { ALLOWED_NETWORK_RULES ~ "=" ~ "(" ~ #comma_separated_list1(ident) ~ ")" },
        |(_, _, _, rules, _)| (Some(rules), None),
    );
    let enabled = map(
        rule! { ENABLED ~ "=" ~ #literal_bool },
        |(_, _, enabled)| (None, Some(enabled)),
    );
    map_res(rule! { (#rules | #enabled)+ }, |options| {
        let mut rules = None;
        let mut enabled = None;
        for (new_rules, new_enabled) in options {
            if (rules.is_some() && new_rules.is_some())
                || (enabled.is_some() && new_enabled.is_some())
            {
                return Err(nom::Err::Failure(ErrorKind::other(
                    "Duplicate external access integration option",
                )));
            }
            rules = rules.or(new_rules);
            enabled = enabled.or(new_enabled);
        }
        Ok((rules, enabled))
    })
    .parse(i)
}

pub fn parse_create_option(
    opt_or_replace: bool,
    opt_if_not_exists: bool,
) -> Result<CreateOption, nom::Err<ErrorKind>> {
    match (opt_or_replace, opt_if_not_exists) {
        (false, false) => Ok(CreateOption::Create),
        (true, false) => Ok(CreateOption::CreateOrReplace),
        (false, true) => Ok(CreateOption::CreateIfNotExists),
        (true, true) => Err(nom::Err::Failure(ErrorKind::other(
            "option IF NOT EXISTS and OR REPLACE are incompatible.",
        ))),
    }
}

pub fn insert_stmt(
    allow_raw: bool,
    in_streaming_load: bool,
) -> impl FnMut(Input) -> IResult<Statement> {
    move |i| {
        let insert_source_parser = if in_streaming_load {
            insert_source_file
        } else if allow_raw {
            insert_source_fast_values
        } else {
            insert_source
        };
        map_res(
            rule! {
                #with? ~ INSERT ~ #hint? ~ OVERWRITE? ~ INTO?  ~ TABLE?
                ~ #table_ref
                ~ ( "(" ~ #comma_separated_list1(ident) ~ ")" )?
                ~ #insert_source_parser
            },
            |(with, _, opt_hints, overwrite, into, _, table, opt_columns, source)| {
                if overwrite.is_none() && into.is_none() {
                    return Err(nom::Err::Failure(ErrorKind::other(
                        "INSERT statement must be followed by 'overwrite' or 'into'",
                    )));
                }
                Ok(Statement::Insert(InsertStmt {
                    hints: opt_hints,
                    with,
                    table,
                    columns: opt_columns
                        .map(|(_, columns, _)| columns)
                        .unwrap_or_default(),
                    source,
                    overwrite: overwrite.is_some(),
                }))
            },
        )(i)
    }
}

pub fn conditional_multi_table_insert() -> impl FnMut(Input) -> IResult<Statement> {
    move |i| {
        map(
            rule! {
                INSERT ~ OVERWRITE? ~ (FIRST | ALL) ~ (#when_clause)+ ~ (#else_clause)? ~ #query
            },
            |(_, overwrite, kind, when_clauses, opt_else, source)| {
                Statement::InsertMultiTable(InsertMultiTableStmt {
                    overwrite: overwrite.is_some(),
                    is_first: matches!(kind.kind, FIRST),
                    when_clauses,
                    else_clause: opt_else,
                    into_clauses: vec![],
                    source,
                })
            },
        )
        .parse(i)
    }
}

pub fn unconditional_multi_table_insert() -> impl FnMut(Input) -> IResult<Statement> {
    move |i| {
        map(
            rule! {
                INSERT ~ OVERWRITE? ~ ALL ~ (#into_clause)+ ~ #query
            },
            |(_, overwrite, _, into_clauses, source)| {
                Statement::InsertMultiTable(InsertMultiTableStmt {
                    overwrite: overwrite.is_some(),
                    is_first: false,
                    when_clauses: vec![],
                    else_clause: None,
                    into_clauses,
                    source,
                })
            },
        )
        .parse(i)
    }
}

fn when_clause(i: Input) -> IResult<WhenClause> {
    map(
        rule! {
            WHEN ~ ^#expr ~ THEN ~ (#into_clause)+
        },
        |(_, expr, _, into_clauses)| WhenClause {
            condition: expr,
            into_clauses,
        },
    )
    .parse(i)
}

fn into_clause(i: Input) -> IResult<IntoClause> {
    let source_expr = alt((
        map(rule! {DEFAULT}, |_| SourceExpr::Default),
        map(rule! { #expr }, SourceExpr::Expr),
    ));
    map(
        rule! {
            INTO
            ~ #dot_separated_idents_1_to_3
            ~ ( "(" ~ #comma_separated_list1(ident) ~ ")" )?
            ~ (VALUES ~ "(" ~ #comma_separated_list1(source_expr) ~ ")" )?
        },
        |(_, (catalog, database, table), opt_target_columns, opt_source_columns)| IntoClause {
            catalog,
            database,
            table,
            target_columns: opt_target_columns
                .map(|(_, columns, _)| columns)
                .unwrap_or_default(),
            source_columns: opt_source_columns
                .map(|(_, _, columns, _)| columns)
                .unwrap_or_default(),
        },
    )
    .parse(i)
}

fn else_clause(i: Input) -> IResult<ElseClause> {
    map(
        rule! {
            ELSE ~ (#into_clause)+
        },
        |(_, into_clauses)| ElseClause { into_clauses },
    )
    .parse(i)
}

pub fn replace_stmt(allow_raw: bool) -> impl FnMut(Input) -> IResult<Statement> {
    move |i| {
        let insert_source_parser = if allow_raw {
            insert_source_fast_values
        } else {
            insert_source
        };
        map(
            rule! {
                REPLACE ~ #hint? ~ INTO?
                ~ #dot_separated_idents_1_to_3
                ~ ( "(" ~ #comma_separated_list1(ident) ~ ")" )?
                ~ ON ~ CONFLICT? ~ "(" ~ #comma_separated_list1(ident) ~ ")"
                ~ ( DELETE ~ WHEN ~ ^#expr )?
                ~ #insert_source_parser
            },
            |(
                _,
                opt_hints,
                _,
                (catalog, database, table),
                opt_columns,
                _,
                opt_conflict,
                _,
                on_conflict_columns,
                _,
                opt_delete_when,
                source,
            )| {
                Statement::Replace(ReplaceStmt {
                    hints: opt_hints,
                    catalog,
                    database,
                    table,
                    is_conflict: opt_conflict.is_some(),
                    on_conflict_columns,
                    columns: opt_columns
                        .map(|(_, columns, _)| columns)
                        .unwrap_or_default(),
                    source,
                    delete_when: opt_delete_when.map(|(_, _, expr)| expr),
                })
            },
        )
        .parse(i)
    }
}

// `VALUES (expr, expr), (expr, expr)`
pub fn insert_source(i: Input) -> IResult<InsertSource> {
    let row = parser_fn(map(
        rule! {
            "(" ~ #comma_separated_list1(expr) ~ ")"
        },
        |(_, values, _)| values,
    ));
    let values = parser_fn(map(
        rule! {
            VALUES ~ #comma_separated_list0(row)
        },
        |(_, rows)| InsertSource::Values { rows },
    ));

    let query = parser_fn(map(query, |query| InsertSource::Select {
        query: Box::new(query),
    }));

    rule!(
        #values
        | #query
    )
    .parse(i)
}

pub fn insert_source_file(i: Input) -> IResult<InsertSource> {
    let value = map(
        rule! {
            "(" ~ #comma_separated_list1(expr) ~ ")"
        },
        |(_, values, _)| values,
    );
    map(
        rule! {
           (VALUES ~ #value?)? ~ FROM ~ #at_string ~  #file_format_clause ~ ";"? ~ &EOI
        },
        |(values, _, location, format_options, _, _)| InsertSource::LoadFile {
            value: values.map(|(_, value)| value).unwrap_or_default(),
            location,
            format_options,
        },
    )
    .parse(i)
}

// `INSERT INTO ... VALUES` statement will
// stop the parser immediately and return the rest tokens in `InsertSource`.
//
// This is a hack to parse large insert statements.
pub fn insert_source_fast_values(i: Input) -> IResult<InsertSource> {
    let values = map(
        rule! {
            VALUES ~ #rest_str
        },
        |(_, (rest_str, start))| InsertSource::RawValues { rest_str, start },
    );
    let query = map(
        rule! {
            #query ~ ";"? ~ &EOI
        },
        |(query, _, _)| InsertSource::Select {
            query: Box::new(query),
        },
    );

    rule!(
        #insert_source_file |
        #values
        | #query
    )
    .parse(i)
}

pub fn mutation_source(i: Input) -> IResult<MutationSource> {
    let query = map(rule! {#query ~ #table_alias}, |(query, source_alias)| {
        MutationSource::Select {
            query: Box::new(query),
            source_alias,
        }
    });

    let source_table = map(
        rule!(#dot_separated_idents_1_to_3 ~ #with_options? ~ #table_alias?),
        |((catalog, database, table), with_options, alias)| MutationSource::Table {
            catalog,
            database,
            table,
            with_options,
            alias,
        },
    );

    rule!(
        #query
        | #source_table
    )
    .parse(i)
}

pub fn unset_source(i: Input) -> IResult<Vec<Identifier>> {
    //#ident ~ ( "(" ~ ^#comma_separated_list1(ident) ~ ")")?
    let var = map(
        rule! {
            #ident
        },
        |variable| vec![variable],
    );
    let vars = map(
        rule! {
            "(" ~ ^#comma_separated_list1(ident) ~ ")"
        },
        |(_, variables, _)| variables,
    );

    rule!(
        #var
        | #vars
    )
    .parse(i)
}

pub fn set_stmt_args(i: Input) -> IResult<(Identifier, Box<Expr>)> {
    map(
        rule! {
            #ident ~ "=" ~ #subexpr(0)
        },
        |(id, _, expr)| (id, Box::new(expr)),
    )
    .parse(i)
}

pub fn set_var_hints(i: Input) -> IResult<HintItem> {
    map(
        rule! {
            SET_VAR ~ ^"(" ~ ^#ident ~ ^"=" ~ #subexpr(0) ~ ^")"
        },
        |(_, _, name, _, expr, _)| HintItem { name, expr },
    )
    .parse(i)
}

pub fn hint(i: Input) -> IResult<Hint> {
    let hint = map(
        rule! {
            "/*+" ~ #set_var_hints+ ~ "*/"
        },
        |(_, hints_list, _)| Hint { hints_list },
    );
    let invalid_hint = map(
        rule! {
            "/*+" ~ (!"*/" ~ #any_token)* ~ "*/"
        },
        |_| Hint { hints_list: vec![] },
    );
    rule!(#hint|#invalid_hint).parse(i)
}

pub fn query_setting(i: Input) -> IResult<(Identifier, Expr)> {
    map(
        rule! {
            #ident ~ "=" ~ #subexpr(0)
        },
        |(id, _, value)| (id, value),
    )
    .parse(i)
}

pub fn query_statement_setting(i: Input) -> IResult<Settings> {
    let query_set = map(
        rule! {
            "(" ~ #comma_separated_list0(query_setting) ~ ")"
        },
        |(_, query_setting, _)| {
            let mut ids = Vec::with_capacity(query_setting.len());
            let mut values = Vec::with_capacity(query_setting.len());
            for (id, value) in query_setting {
                ids.push(id);
                values.push(value);
            }
            Settings {
                set_type: SetType::SettingsQuery,
                identifiers: ids,
                values: SetValues::Expr(values.into_iter().map(|x| x.into()).collect()),
            }
        },
    );
    rule!(#query_set: "(SETTING_NAME = VALUE, ...)").parse(i)
}
pub fn top_n(i: Input) -> IResult<u64> {
    map(
        rule! {
            TOP
            ~ ^#error_hint(
                not(literal_u64),
                "expecting a literal number after keyword `TOP`, if you were referring to a column with name `top`, \
                        please quote it like `\"top\"`"
            )
            ~ ^#literal_u64
            : "TOP <limit>"
        },
        |(_, _, n)| n,
    ).parse(i)
}

pub fn rest_str(i: Input) -> IResult<(String, usize)> {
    // It's safe to unwrap because input must contain EOI.
    let first_token = i.tokens.first().unwrap();
    let last_token = i.tokens.last().unwrap();
    Ok((
        i.slice((i.len() - 1)..),
        (
            first_token.source[first_token.span.start()..last_token.span.end()].to_string(),
            first_token.span.start(),
        ),
    ))
}

pub fn column_def(i: Input) -> IResult<ColumnDefinition> {
    #[derive(Clone)]
    enum ColumnConstraint {
        Nullable(bool),
        DefaultExpr(Box<Expr>),
        VirtualExpr(Box<Expr>),
        StoredExpr(Box<Expr>),
        CheckExpr(Box<Expr>),
        AutoIncrement {
            start: u64,
            step: i64,
            is_ordered: bool,
        },
    }

    let nullable = alt((
        value(ColumnConstraint::Nullable(true), rule! { NULL }),
        value(ColumnConstraint::Nullable(false), rule! { NOT ~ ^NULL }),
    ));
    let identity_params = alt((
        map(
            rule! {
                "(" ~ ^#literal_u64 ~ ^"," ~ ^#literal_i64 ~ ^")"
            },
            |(_, start, _, step, _)| (start, step),
        ),
        map(
            rule! {
                START ~ ^#literal_u64 ~ ^INCREMENT ~ ^#literal_i64
            },
            |(_, start, _, step)| (start, step),
        ),
    ));

    let expr = alt((
        map(
            rule! {
                DEFAULT ~ ^#subexpr(NOT_PREC)
            },
            |(_, default_expr)| ColumnConstraint::DefaultExpr(Box::new(default_expr)),
        ),
        map(
            rule! {
                (GENERATED ~ ^ALWAYS)? ~ AS ~ ^"(" ~ ^#subexpr(NOT_PREC) ~ ^")" ~ VIRTUAL
            },
            |(_, _, _, virtual_expr, _, _)| ColumnConstraint::VirtualExpr(Box::new(virtual_expr)),
        ),
        map(
            rule! {
                (GENERATED ~ ^ALWAYS)? ~ AS ~ ^"(" ~ ^#subexpr(NOT_PREC) ~ ^")" ~ STORED
            },
            |(_, _, _, stored_expr, _, _)| ColumnConstraint::StoredExpr(Box::new(stored_expr)),
        ),
        map(
            rule! {
                CHECK ~ ^"(" ~ ^#subexpr(NOT_PREC) ~ ^")"
            },
            |(_, _, expr, _)| ColumnConstraint::CheckExpr(Box::new(expr)),
        ),
        map(
            rule! {
                (AUTOINCREMENT | IDENTITY)
                ~ #identity_params?
                ~ (ORDER | NOORDER)?
            },
            |(_, params, order_token)| {
                let (start, step) = params.unwrap_or((0, 1));
                let is_ordered = order_token
                    .map(|token| token.text().eq_ignore_ascii_case("order"))
                    .unwrap_or(true);

                ColumnConstraint::AutoIncrement {
                    start,
                    step,
                    is_ordered,
                }
            },
        ),
    ));

    let comment = map(
        rule! {
            COMMENT ~ #literal_string
        },
        |(_, comment)| comment,
    );

    let stats_truncate_len = map(
        rule! {
            STATS_TRUNCATE_LEN ~ #literal_u64
        },
        |(_, n)| n,
    );

    let (i, (mut def, constraints)) = map(
        rule! {
            #ident
            ~ #type_name
            ~ ( #nullable | #expr )*
            ~ ( #comment )?
            ~ ( #stats_truncate_len )?
            : "`<column name> <type> [DEFAULT <expr>] [AS (<expr>) VIRTUAL] [AS (<expr>) STORED] [CHECK (<expr>)] [COMMENT '<comment>'] [STATS_TRUNCATE_LEN <n>]`"
        },
        |(name, data_type, constraints, comment, stats_truncate_len)| {
            let def = ColumnDefinition {
                name,
                data_type,
                expr: None,
                check: None,
                comment,
                stats_truncate_len,
            };
            (def, constraints)
        },
    ).parse(i)?;

    for constraint in constraints {
        match constraint {
            ColumnConstraint::Nullable(nullable) => {
                if (nullable && matches!(def.data_type, TypeName::NotNull(_)))
                    || (!nullable && matches!(def.data_type, TypeName::Nullable(_)))
                {
                    return Err(nom::Err::Error(Error::from_error_kind(
                        i,
                        ErrorKind::other("ambiguous NOT NULL constraint"),
                    )));
                }
                if nullable {
                    def.data_type = def.data_type.wrap_nullable();
                } else {
                    def.data_type = def.data_type.wrap_not_null();
                }
            }
            ColumnConstraint::DefaultExpr(default_expr) => {
                if matches!(def.expr, Some(ColumnExpr::AutoIncrement { .. })) {
                    return Err(nom::Err::Error(Error::from_error_kind(
                        i,
                        ErrorKind::other(
                            "DEFAULT and AUTO INCREMENT cannot exist at the same time",
                        ),
                    )));
                }
                def.expr = Some(ColumnExpr::Default(default_expr))
            }
            ColumnConstraint::VirtualExpr(virtual_expr) => {
                def.expr = Some(ColumnExpr::Virtual(virtual_expr))
            }
            ColumnConstraint::StoredExpr(stored_expr) => {
                def.expr = Some(ColumnExpr::Stored(stored_expr))
            }
            ColumnConstraint::CheckExpr(check) => def.check = Some(*check),
            ColumnConstraint::AutoIncrement {
                start,
                step,
                is_ordered,
            } => {
                if matches!(def.expr, Some(ColumnExpr::Default(_))) {
                    return Err(nom::Err::Error(Error::from_error_kind(
                        i,
                        ErrorKind::other("DEFAULT and AUTOINCREMENT cannot exist at the same time"),
                    )));
                }
                def.expr = Some(ColumnExpr::AutoIncrement {
                    start,
                    step,
                    is_ordered,
                })
            }
        }
    }

    Ok((i, def))
}

pub fn table_index_def(i: Input) -> IResult<TableIndexDefinition> {
    map_res(
        rule! {
            ASYNC?
            ~ #index_type ~ ^INDEX
            ~ #ident
            ~ ^"(" ~ ^#comma_separated_list1(ident) ~ ^")"
            ~ ( #table_option )?
        },
        |(opt_async, index_type, _, index_name, _, columns, _, opt_index_options)| {
            Ok(TableIndexDefinition {
                index_name,
                index_type,
                columns,
                sync_creation: opt_async.is_none(),
                index_options: opt_index_options.unwrap_or_default(),
            })
        },
    )(i)
}

pub fn constraint_def(i: Input) -> IResult<ConstraintDefinition> {
    map_res(
        rule! {
            (CONSTRAINT ~ #ident)?
            ~ CHECK ~ ^"(" ~ ^#expr ~ ^")"
        },
        |(opt_constraint_name, _, _, expr, _)| {
            Ok(ConstraintDefinition {
                name: opt_constraint_name.map(|(_, name)| name),
                constraint_type: ConstraintType::Check(expr),
            })
        },
    )(i)
}

pub fn create_def(i: Input) -> IResult<CreateDefinition> {
    alt((
        map(rule! { #column_def }, CreateDefinition::Column),
        map(rule! { #table_index_def }, CreateDefinition::TableIndex),
        map(rule! { #constraint_def }, CreateDefinition::Constraint),
    ))
    .parse(i)
}

pub fn role_name(i: Input) -> IResult<String> {
    let role_ident = map_res(
        rule! {
            #ident
        },
        |role_name| {
            let name = role_name.name;
            let mut chars = name.chars();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => match chars.next() {
                        Some('f') | Some('b') => {
                            return Err(nom::Err::Failure(ErrorKind::other(
                                "' or \" or \\f or \\b are not allowed in role name",
                            )));
                        }
                        _ => {}
                    },
                    '\'' | '"' => {
                        return Err(nom::Err::Failure(ErrorKind::other(
                            "' or \" or \\f or \\b are not allowed in role name",
                        )));
                    }
                    _ => {}
                }
            }
            Ok(name)
        },
    );
    let role_lit = map(
        rule! {
            #literal_string
        },
        |role_name| role_name,
    );

    rule!(
        #role_ident : "<role_name>"
        | #role_lit : "'<role_name>'"
    )
    .parse(i)
}

pub fn grant_source(i: Input) -> IResult<AccountMgrSource> {
    let materialized_view_select = map(
        rule! { SELECT ~ ON ~ MATERIALIZED ~ VIEW ~ #materialized_view_grant_level },
        |(_, _, _, _, level)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Select],
            level,
        },
    );
    let role = map(
        rule! {
            ROLE ~ #role_name
        },
        |(_, role_name)| AccountMgrSource::Role { role: role_name },
    );
    let privs = map(
        rule! {
            #comma_separated_list1(priv_type) ~ ON ~ #grant_level
        },
        |(privs, _, level)| AccountMgrSource::Privs {
            privileges: privs,
            level,
        },
    );
    let all = map(
        rule! { ALL ~ PRIVILEGES? ~ ON ~ #grant_all_level },
        |(_, _, _, level)| AccountMgrSource::ALL { level },
    );

    let integration_all_privs = map(
        rule! { ALL ~ PRIVILEGES? ~ ON ~ INTEGRATION ~ #ident },
        |(_, _, _, _, name)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Usage],
            level: AccountMgrLevel::Integration(name),
        },
    );
    let integration_privs = map(
        rule! { USAGE ~ ON ~ INTEGRATION ~ #ident },
        |(_, _, _, name)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Usage],
            level: AccountMgrLevel::Integration(name),
        },
    );
    let udf_privs = map(
        rule! {
            USAGE ~ ON ~ UDF ~ #ident
        },
        |(_, _, _, udf)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Usage],
            level: AccountMgrLevel::UDF(udf.to_string()),
        },
    );

    let udf_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ UDF ~ #ident
        },
        |(_, _, _, _, udf)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Usage],
            level: AccountMgrLevel::UDF(udf.to_string()),
        },
    );

    let stage_privs = map(
        rule! {
            #comma_separated_list1(stage_priv_type) ~ ON ~ STAGE ~ #ident
        },
        |(privileges, _, _, stage_name)| AccountMgrSource::Privs {
            privileges,
            level: AccountMgrLevel::Stage(stage_name.to_string()),
        },
    );

    let warehouse_privs = map(
        rule! {
            USAGE ~ ON ~ WAREHOUSE ~ #ident
        },
        |(_, _, _, w)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Usage],
            level: AccountMgrLevel::Warehouse(w.to_string()),
        },
    );

    let warehouse_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ WAREHOUSE ~ #ident
        },
        |(_, _, _, _, w)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::Usage],
            level: AccountMgrLevel::Warehouse(w.to_string()),
        },
    );

    let connection_privs = map(
        rule! {
            ACCESS ~ CONNECTION ~ ON ~ CONNECTION ~ #ident
        },
        |(_, _, _, _, c)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::AccessConnection],
            level: AccountMgrLevel::Connection(c.to_string()),
        },
    );

    let connection_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ CONNECTION ~ #ident
        },
        |(_, _, _, _, w)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::AccessConnection],
            level: AccountMgrLevel::Connection(w.to_string()),
        },
    );

    let seq_privs = map(
        rule! {
            ACCESS ~ SEQUENCE ~ ON ~ SEQUENCE ~ #ident
        },
        |(_, _, _, _, c)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::AccessSequence],
            level: AccountMgrLevel::Sequence(c.to_string()),
        },
    );

    let seq_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ SEQUENCE ~ #ident
        },
        |(_, _, _, _, w)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::AccessSequence],
            level: AccountMgrLevel::Sequence(w.to_string()),
        },
    );

    let procedure_privs = map(
        rule! {
            ACCESS ~ PROCEDURE ~ ON ~ PROCEDURE ~ #ident ~ #procedure_type_name
        },
        |(_, _, _, _, name, args)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::AccessProcedure],
            level: AccountMgrLevel::Procedure(ProcedureIdentity {
                name: name.to_string(),
                args_type: args,
            }),
        },
    );

    let procedure_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ PROCEDURE ~ #ident ~ #procedure_type_name
        },
        |(_, _, _, _, name, args)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::AccessProcedure],
            level: AccountMgrLevel::Procedure(ProcedureIdentity {
                name: name.to_string(),
                args_type: args,
            }),
        },
    );

    let masking_policy_privs = map(
        rule! {
            APPLY ~ ON ~ MASKING ~ POLICY ~ #ident
        },
        |(_, _, _, _, name)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::ApplyMaskingPolicy],
            level: AccountMgrLevel::MaskingPolicy(name.to_string()),
        },
    );

    let masking_policy_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ MASKING ~ POLICY ~ #ident
        },
        |(_, _, _, _, _, name)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::ApplyMaskingPolicy],
            level: AccountMgrLevel::MaskingPolicy(name.to_string()),
        },
    );

    let row_access_policy_privs = map(
        rule! {
            APPLY ~ ON ~ ROW ~ ACCESS ~ POLICY ~ #ident
        },
        |(_, _, _, _, _, name)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::ApplyRowAccessPolicy],
            level: AccountMgrLevel::RowAccessPolicy(name.to_string()),
        },
    );

    let row_access_policy_all_privs = map(
        rule! {
            ALL ~ PRIVILEGES? ~ ON ~ ROW ~ ACCESS ~ POLICY ~ #ident
        },
        |(_, _, _, _, _, _, name)| AccountMgrSource::Privs {
            privileges: vec![UserPrivilegeType::ApplyRowAccessPolicy],
            level: AccountMgrLevel::RowAccessPolicy(name.to_string()),
        },
    );

    rule!(
        #role : "ROLE <role_name>"
        | #materialized_view_select : "SELECT ON MATERIALIZED VIEW [<database>.]<view>"
        | #warehouse_all_privs: "ALL [ PRIVILEGES ] ON WAREHOUSE <warehouse_name>"
        | #connection_all_privs: "ALL [ PRIVILEGES ] ON CONNECTION <connection_name>"
        | #seq_all_privs: "ALL [ PRIVILEGES ] ON SEQUENCE <seq_name>"
        | #integration_all_privs: "ALL [ PRIVILEGES ] ON INTEGRATION <name>"
        | #integration_privs: "USAGE ON INTEGRATION <name>"
        | #udf_privs: "USAGE ON UDF <udf_name>"
        | #warehouse_privs: "USAGE ON WAREHOUSE <warehouse_name>"
        | #connection_privs: "ACCESS CONNECTION ON CONNECTION <connection_name>"
        | #seq_privs: "ACCESS SEQUENCE ON CONNECTION <seq_name>"
        | #masking_policy_privs: "APPLY ON MASKING POLICY <policy_name>"
        | #masking_policy_all_privs: "ALL [ PRIVILEGES ] ON MASKING POLICY <policy_name>"
        | #row_access_policy_privs: "APPLY ON ROW ACCESS POLICY <policy_name>"
        | #row_access_policy_all_privs: "ALL [ PRIVILEGES ] ON ROW ACCESS POLICY <policy_name>"
        | #privs : "<privileges> ON <privileges_level>"
        | #stage_privs : "<stage_privileges> ON STAGE <stage_name>"
        | #udf_all_privs: "ALL [ PRIVILEGES ] ON UDF <udf_name>"
        | #procedure_privs: "ACCESS PROCEDURE ON PROCEDURE <procedure_identity>"
        | #procedure_all_privs: "ALL [ PRIVILEGES ] ON PROCEDURE <procedure_identity>"
        | #all : "ALL [ PRIVILEGES ] ON <privileges_level>"
    )
    .parse(i)
}

fn materialized_view_grant_level(i: Input) -> IResult<AccountMgrLevel> {
    map_res(grant_level, |level| match level {
        AccountMgrLevel::Table(database, table) => {
            Ok(AccountMgrLevel::MaterializedView(database, table))
        }
        _ => Err(nom::Err::Error(ErrorKind::other(
            "expected a materialized view name, not a wildcard or another object type",
        ))),
    })(i)
}

fn revoke_source(i: Input) -> IResult<AccountMgrSource> {
    let materialized_view_all = map(
        rule! { ALL ~ PRIVILEGES? ~ ON ~ MATERIALIZED ~ VIEW ~ #materialized_view_grant_level },
        |(_, _, _, _, _, level)| AccountMgrSource::ALL { level },
    );
    rule!(#materialized_view_all | #grant_source).parse(i)
}

pub fn priv_type(i: Input) -> IResult<UserPrivilegeType> {
    let usage = value(UserPrivilegeType::Usage, rule! { USAGE });
    let select = value(UserPrivilegeType::Select, rule! { SELECT });
    let insert = value(UserPrivilegeType::Insert, rule! { INSERT });
    let update = value(UserPrivilegeType::Update, rule! { UPDATE });
    let delete = value(UserPrivilegeType::Delete, rule! { DELETE });
    let alter = value(UserPrivilegeType::Alter, rule! { ALTER });
    let super_priv = value(UserPrivilegeType::Super, rule! { SUPER });
    let attach_table = value(UserPrivilegeType::AttachTable, rule! { ATTACH ~ TABLE });
    let create_user = value(UserPrivilegeType::CreateUser, rule! { CREATE ~ USER });
    let create_database = value(
        UserPrivilegeType::CreateDatabase,
        rule! { CREATE ~ DATABASE },
    );
    let create_warehouse = value(
        UserPrivilegeType::CreateWarehouse,
        rule! { CREATE ~ WAREHOUSE },
    );
    let create_connection = value(
        UserPrivilegeType::CreateConnection,
        rule! { CREATE ~ CONNECTION },
    );
    let access_connection = value(
        UserPrivilegeType::AccessConnection,
        rule! { ACCESS ~ CONNECTION },
    );
    let create_sequence = value(
        UserPrivilegeType::CreateSequence,
        rule! { CREATE ~ SEQUENCE },
    );
    let access_sequence = value(
        UserPrivilegeType::AccessSequence,
        rule! { ACCESS ~ SEQUENCE },
    );
    let create_procedure = value(
        UserPrivilegeType::CreateProcedure,
        rule! { CREATE ~ PROCEDURE },
    );
    let access_procedure = value(
        UserPrivilegeType::AccessProcedure,
        rule! { ACCESS ~ PROCEDURE },
    );
    let drop_user = value(UserPrivilegeType::DropUser, rule! { DROP ~ USER });
    let create_role = value(UserPrivilegeType::CreateRole, rule! { CREATE ~ ROLE });
    let drop_role = value(UserPrivilegeType::DropRole, rule! { DROP ~ ROLE });
    let grant = value(UserPrivilegeType::Grant, rule! { GRANT });
    let create_stage = value(UserPrivilegeType::CreateStage, rule! { CREATE ~ STAGE });
    let set = value(UserPrivilegeType::Set, rule! { SET });
    let drop = value(UserPrivilegeType::Drop, rule! { DROP });
    let create = value(UserPrivilegeType::Create, rule! { CREATE });
    let create_masking_policy = value(
        UserPrivilegeType::CreateMaskingPolicy,
        rule! { CREATE ~ MASKING ~ POLICY },
    );
    let apply_masking_policy = value(
        UserPrivilegeType::ApplyMaskingPolicy,
        rule! { APPLY ~ MASKING ~ POLICY },
    );
    let create_row_access_policy = value(
        UserPrivilegeType::CreateRowAccessPolicy,
        rule! { CREATE ~ ROW ~ ACCESS ~ POLICY },
    );
    let apply_row_access_policy = value(
        UserPrivilegeType::ApplyRowAccessPolicy,
        rule! { APPLY ~ ROW ~ ACCESS ~ POLICY },
    );

    alt((
        rule!(
            #usage
            | #select
            | #insert
            | #update
            | #delete
            | #alter
            | #super_priv
            | #attach_table
            | #create_user
            | #create_database
            | #create_warehouse
        ),
        rule!(
            #create_connection
            | #access_connection
            | #access_sequence
            | #create_sequence
            | #access_procedure
            | #create_procedure
            | #drop_user
            | #create_role
            | #drop_role
            | #grant
            | #create_stage
            | #set
            | #drop
            | #create_masking_policy
            | #apply_masking_policy
            | #create_row_access_policy
            | #apply_row_access_policy
            | #create
        ),
    ))
    .parse(i)
}

pub fn stage_priv_type(i: Input) -> IResult<UserPrivilegeType> {
    alt((
        value(UserPrivilegeType::Read, rule! { READ }),
        value(UserPrivilegeType::Write, rule! { WRITE }),
    ))
    .parse(i)
}

pub fn priv_share_type(i: Input) -> IResult<ShareGrantObjectPrivilege> {
    alt((
        value(ShareGrantObjectPrivilege::Usage, rule! { USAGE }),
        value(ShareGrantObjectPrivilege::Select, rule! { SELECT }),
        value(
            ShareGrantObjectPrivilege::ReferenceUsage,
            rule! { REFERENCE_USAGE },
        ),
    ))
    .parse(i)
}

pub fn share_ref(i: Input) -> IResult<ShareRef> {
    map(rule! { #dot_separated_idents_1_to_2 }, |(tenant, share)| {
        ShareRef { tenant, share }
    })
    .parse(i)
}

pub fn share_accounts(i: Input) -> IResult<Vec<Identifier>> {
    map(
        rule! {
            ACCOUNTS ~ ^"=" ~ ^#comma_separated_list1(ident)
        },
        |(_, _, accounts)| accounts,
    )
    .parse(i)
}

pub fn share_grant_object(i: Input) -> IResult<ShareGrantObjectName> {
    alt((
        map(rule! { DATABASE ~ #ident }, |(_, database)| {
            ShareGrantObjectName::Database(database)
        }),
        map(
            rule! { TABLE ~ #dot_separated_idents_1_to_2 },
            |(_, (database, table))| ShareGrantObjectName::Table(database, table),
        ),
    ))
    .parse(i)
}

pub fn alter_add_share_accounts(i: Input) -> IResult<bool> {
    alt((value(true, rule! { ADD }), value(false, rule! { REMOVE }))).parse(i)
}

pub fn on_object_name(i: Input) -> IResult<GrantObjectName> {
    let database = map(
        rule! {
            DATABASE ~ #ident
        },
        |(_, database)| GrantObjectName::Database(database.to_string()),
    );

    // `db01`.'tb1' or `db01`.`tb1` or `db01`.tb1
    let table = map(
        rule! {
            TABLE ~  #dot_separated_idents_1_to_2
        },
        |(_, (database, table))| {
            GrantObjectName::Table(database.map(|db| db.to_string()), table.to_string())
        },
    );

    let stage = map(rule! { STAGE ~ #ident}, |(_, stage_name)| {
        GrantObjectName::Stage(stage_name.to_string())
    });

    let udf = map(rule! { UDF ~ #ident}, |(_, udf_name)| {
        GrantObjectName::UDF(udf_name.to_string())
    });

    let warehouse = map(rule! { WAREHOUSE ~ #ident}, |(_, w)| {
        GrantObjectName::Warehouse(w.to_string())
    });

    let connection = map(rule! { CONNECTION ~ #ident}, |(_, w)| {
        GrantObjectName::Connection(w.to_string())
    });

    let seq = map(rule! { SEQUENCE ~ #ident}, |(_, w)| {
        GrantObjectName::Sequence(w.to_string())
    });

    let procedure = map(
        rule! { PROCEDURE ~ #ident ~ #procedure_type_name},
        |(_, name, args)| {
            GrantObjectName::Procedure(ProcedureIdentity {
                name: name.to_string(),
                args_type: args,
            })
        },
    );

    let masking_policy = map(rule! { MASKING ~ POLICY ~ #ident }, |(_, _, name)| {
        GrantObjectName::MaskingPolicy(name.to_string())
    });

    let row_access_policy = map(
        rule! { ROW ~ ACCESS ~ POLICY ~ #ident },
        |(_, _, _, name)| GrantObjectName::RowAccessPolicy(name.to_string()),
    );

    rule!(
        #database : "DATABASE <database>"
        | #table : "TABLE <database>.<table>"
        | #stage : "STAGE <stage_name>"
        | #udf : "UDF <udf_name>"
        | #warehouse : "WAREHOUSE <warehouse_name>"
        | #connection : "CONNECTION <connection_name>"
        | #seq : "SEQUENCE <seq_name>"
        | #procedure : "PROCEDURE <procedure_identity>"
        | #masking_policy : "MASKING POLICY <policy_name>"
        | #row_access_policy : "ROW ACCESS POLICY <policy_name>"
    )
    .parse(i)
}

pub fn grant_level(i: Input) -> IResult<AccountMgrLevel> {
    let global_or_current_database = map(rule! { "*" ~ ( "." ~ ^"*" )? }, |(_, global)| {
        if global.is_some() {
            AccountMgrLevel::Global
        } else {
            AccountMgrLevel::Database(None)
        }
    });

    let database_qualifier = followed_by_text(ident, ".");
    let database = value(None, rule! { "*" });
    let table = map(parameter_to_string, Some);
    let qualified = map(
        rule! { #database_qualifier ~ "." ~ ^(#database | #table) },
        |(database, _, table)| match table {
            None => AccountMgrLevel::Database(Some(database.name)),
            Some(table) => AccountMgrLevel::Table(Some(database.name), table),
        },
    );
    let table = map(parameter_to_string, |table| {
        AccountMgrLevel::Table(None, table)
    });

    let masking_policy = map(rule! { MASKING ~ POLICY ~ #ident }, |(_, _, name)| {
        AccountMgrLevel::MaskingPolicy(name.to_string())
    });

    let row_access_policy = map(
        rule! { ROW ~ ACCESS ~ POLICY ~ #ident },
        |(_, _, _, name)| AccountMgrLevel::RowAccessPolicy(name.to_string()),
    );

    rule!(
        #global_or_current_database : "* | *.*"
        | #qualified : "<database>.* | <database>.<table>"
        | #table : "<database>.<table>"
        | #masking_policy : "MASKING POLICY <policy_name>"
        | #row_access_policy : "ROW ACCESS POLICY <policy_name>"
    )
    .parse(i)
}

pub fn grant_all_level(i: Input) -> IResult<AccountMgrLevel> {
    let global_or_current_database = map(rule! { "*" ~ ( "." ~ ^"*" )? }, |(_, global)| {
        if global.is_some() {
            AccountMgrLevel::Global
        } else {
            AccountMgrLevel::Database(None)
        }
    });

    let database_qualifier = followed_by_text(ident, ".");
    let database = value(None, rule! { "*" });
    let table = map(parameter_to_string, Some);
    let qualified = map(
        rule! { #database_qualifier ~ "." ~ ^(#database | #table) },
        |(database, _, table)| match table {
            None => AccountMgrLevel::Database(Some(database.name)),
            Some(table) => AccountMgrLevel::Table(Some(database.name), table),
        },
    );
    let table = map(parameter_to_string, |table| {
        AccountMgrLevel::Table(None, table)
    });

    let stage = map(rule! { STAGE ~ #ident}, |(_, stage_name)| {
        AccountMgrLevel::Stage(stage_name.to_string())
    });

    let warehouse = map(rule! { WAREHOUSE ~ #ident}, |(_, w)| {
        AccountMgrLevel::Warehouse(w.to_string())
    });
    rule!(
        #global_or_current_database : "* | *.*"
        | #qualified : "<database>.* | <database>.<table>"
        | #table : "<database>.<table>"
        | #stage : "STAGE <stage_name>"
        | #warehouse : "WAREHOUSE <warehouse_name>"
    )
    .parse(i)
}

pub fn grant_ownership_level(i: Input) -> IResult<AccountMgrLevel> {
    let current_database = value(AccountMgrLevel::Database(None), rule! { "*" });

    let database_qualifier = followed_by_text(grant_ident, ".");
    let database = value(None, rule! { "*" });
    let table = map(parameter_to_grant_string, Some);
    let qualified = map(
        rule! { #database_qualifier ~ "." ~ ^(#database | #table) },
        |(database, _, table)| match table {
            None => AccountMgrLevel::Database(Some(database.name)),
            Some(table) => AccountMgrLevel::Table(Some(database.name), table),
        },
    );
    let table = map(parameter_to_grant_string, |table| {
        AccountMgrLevel::Table(None, table)
    });

    #[derive(Clone)]
    enum Object {
        Stage,
        Udf,
        Warehouse,
        Connection,
        Sequence,
        MaskingPolicy,
        RowAccessPolicy,
    }
    let object = alt((
        value(Object::Udf, rule! { UDF }),
        value(Object::Stage, rule! { STAGE }),
        value(Object::Warehouse, rule! { WAREHOUSE }),
        value(Object::Connection, rule! { CONNECTION }),
        value(Object::Sequence, rule! { SEQUENCE }),
        value(Object::MaskingPolicy, rule! { MASKING ~ POLICY }),
        value(Object::RowAccessPolicy, rule! { ROW ~ ACCESS ~ POLICY }),
    ));

    // Object object_name
    let object = map(
        rule! { #object ~ #grant_ident },
        |(object, object_name)| match object {
            Object::Stage => AccountMgrLevel::Stage(object_name.to_string()),
            Object::Udf => AccountMgrLevel::UDF(object_name.to_string()),
            Object::Warehouse => AccountMgrLevel::Warehouse(object_name.to_string()),
            Object::Connection => AccountMgrLevel::Connection(object_name.to_string()),
            Object::Sequence => AccountMgrLevel::Sequence(object_name.to_string()),
            Object::MaskingPolicy => AccountMgrLevel::MaskingPolicy(object_name.to_string()),
            Object::RowAccessPolicy => AccountMgrLevel::RowAccessPolicy(object_name.to_string()),
        },
    );

    let procedure = map(
        rule! {
            PROCEDURE ~ #grant_ident ~ #procedure_type_name
        },
        |(_, name, args)| {
            let name = ProcedureIdentity {
                name: name.to_string(),
                args_type: args,
            };
            AccountMgrLevel::Procedure(name)
        },
    );
    rule!(
        #current_database : "*"
        | #qualified : "<database>.* | <database>.<table>"
        | #table : "<database>.<table>"
        | #object : "STAGE | UDF | WAREHOUSE | CONNECTION | SEQUENCE <object_name>"
        | #procedure : "PROCEDURE <procedure_identity>"
    )
    .parse(i)
}

pub fn show_grant_option(i: Input) -> IResult<ShowGrantOption> {
    let grant_role = map(
        rule! {
            FOR ~ ^#grant_option
        },
        |(_, opt_principal)| ShowGrantOption::PrincipalIdentity(opt_principal),
    );

    let share_object_name = map(
        rule! {
            ON ~ ^#on_object_name
        },
        |(_, object_name)| ShowGrantOption::GrantObjectName(object_name),
    );

    let role_granted = map(
        rule! {
            OF ~ ^ROLE ~ ^#role_name
        },
        |(_, _, role_name)| ShowGrantOption::OfRole(role_name),
    );

    rule!(
        #grant_role: "FOR  { ROLE <role_name> | [USER] <user> }"
        | #share_object_name: "ON {DATABASE <db_name> | TABLE <db_name>.<table_name> | UDF <udf_name> | STAGE <stage_name> | CONNECTION <connection_name> | SEQUENCE <seq_name> | MASKING POLICY <policy_name> | ROW ACCESS POLICY <policy_name> }"
        | #role_granted: "OF ROLE <role_name>"
    ).parse(i)
}

pub fn grant_option(i: Input) -> IResult<PrincipalIdentity> {
    let role = map(
        rule! {
            ROLE ~ #role_name
        },
        |(_, role_name)| PrincipalIdentity::Role(role_name),
    );

    let user = map(
        rule! {
            USER? ~ #user_identity
        },
        |(_, user)| PrincipalIdentity::User(user),
    );

    rule!(
        #role
        | #user
    )
    .parse(i)
}

pub fn create_table_source(i: Input) -> IResult<CreateTableSource> {
    let columns = map(
        rule! {
            "(" ~ ^#comma_separated_list1(create_def) ~ ^")"
        },
        |(_, create_defs, _)| {
            let mut columns = Vec::with_capacity(create_defs.len());
            let mut table_indexes = Vec::new();
            let mut column_constraints = Vec::new();
            let mut table_constraints = Vec::new();
            for create_def in create_defs {
                match create_def {
                    CreateDefinition::Column(column) => {
                        if let Some(expr) = &column.check {
                            column_constraints.push(ConstraintDefinition {
                                name: None,
                                constraint_type: ConstraintType::Check(expr.clone()),
                            });
                        }
                        columns.push(column);
                    }
                    CreateDefinition::TableIndex(table_index) => {
                        table_indexes.push(table_index);
                    }
                    CreateDefinition::Constraint(constraint) => {
                        table_constraints.push(constraint);
                    }
                }
            }
            let opt_table_indexes = if !table_indexes.is_empty() {
                Some(table_indexes)
            } else {
                None
            };
            let opt_column_constraints = if !column_constraints.is_empty() {
                Some(column_constraints)
            } else {
                None
            };
            let opt_table_constraints = if !table_constraints.is_empty() {
                Some(table_constraints)
            } else {
                None
            };
            CreateTableSource::Columns {
                columns,
                opt_table_indexes,
                opt_column_constraints,
                opt_table_constraints,
            }
        },
    );
    let like = map(
        rule! {
            LIKE ~ #dot_separated_idents_1_to_3
        },
        |(_, (catalog, database, table))| CreateTableSource::Like {
            catalog,
            database,
            table,
        },
    );
    let clone = map(
        rule! {
            CLONE ~ #dot_separated_idents_1_to_3 ~ (AT ~ ^#travel_point)?
        },
        |(_, (catalog, database, table), travel_point)| CreateTableSource::Clone {
            catalog,
            database,
            table,
            travel_point: travel_point.map(|(_, point)| point),
        },
    );

    rule!(
        #columns
        | #like
        | #clone
    )
    .parse(i)
}

fn tag_set_item(i: Input) -> IResult<TagSetItem> {
    map(
        rule! {
            #ident ~ ^"=" ~ ^#literal_string
        },
        |(tag_name, _, tag_value)| TagSetItem {
            tag_name,
            tag_value,
        },
    )
    .parse(i)
}

fn tag_set_items(i: Input) -> IResult<Vec<TagSetItem>> {
    map(
        rule! { #tag_set_item ~ ("," ~ #tag_set_item)* },
        |(first, rest)| {
            let mut tags = vec![first];
            for (_, item) in rest {
                tags.push(item);
            }
            tags
        },
    )
    .parse(i)
}

fn tag_unset_items(i: Input) -> IResult<Vec<Identifier>> {
    map(rule! { #comma_separated_list1(ident) }, |tags| tags).parse(i)
}

fn alter_object_tags_action<'a, T, SetAction, UnsetAction>(
    set_action: SetAction,
    unset_action: UnsetAction,
) -> impl FnMut(Input<'a>) -> IResult<'a, T>
where
    SetAction: Fn(Vec<TagSetItem>) -> T,
    UnsetAction: Fn(Vec<Identifier>) -> T,
{
    move |i| {
        alt((
            map(
                rule! {
                    SET ~ TAG ~ #tag_set_items
                },
                |(_, _, tags)| set_action(tags),
            ),
            map(
                rule! {
                    UNSET ~ TAG ~ #tag_unset_items
                },
                |(_, _, tags)| unset_action(tags),
            ),
        ))
        .parse(i)
    }
}

fn alter_object_tag_target(i: Input) -> IResult<AlterObjectTagTarget> {
    alt((
        map(
            rule! {
                DATABASE ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_2
            },
            |(_, opt_if_exists, (catalog, database))| AlterObjectTagTarget::Database {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
            },
        ),
        map(
            rule! {
                TABLE ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3
            },
            |(_, opt_if_exists, (catalog, database, table))| AlterObjectTagTarget::Table {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                table,
            },
        ),
        map(
            rule! {
                STAGE ~ ( IF ~ ^EXISTS )? ~ #stage_name
            },
            |(_, opt_if_exists, stage_name)| AlterObjectTagTarget::Stage {
                if_exists: opt_if_exists.is_some(),
                stage_name: stage_name.to_string(),
            },
        ),
        map(
            rule! {
                USER ~ ( IF ~ ^EXISTS )? ~ #user_identity
            },
            |(_, opt_if_exists, user)| AlterObjectTagTarget::User {
                if_exists: opt_if_exists.is_some(),
                user,
            },
        ),
        map(
            rule! {
                ROLE ~ ( IF ~ ^EXISTS )? ~ #role_name
            },
            |(_, opt_if_exists, role_name)| AlterObjectTagTarget::Role {
                if_exists: opt_if_exists.is_some(),
                role_name,
            },
        ),
        map(
            rule! {
                CONNECTION ~ ( IF ~ ^EXISTS )? ~ #ident
            },
            |(_, opt_if_exists, connection_name)| AlterObjectTagTarget::Connection {
                if_exists: opt_if_exists.is_some(),
                connection_name,
            },
        ),
        map(
            rule! {
                VIEW ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3
            },
            |(_, opt_if_exists, (catalog, database, view))| AlterObjectTagTarget::View {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                view,
            },
        ),
        map(
            rule! {
                STREAM ~ ( IF ~ ^EXISTS )? ~ #dot_separated_idents_1_to_3
            },
            |(_, opt_if_exists, (catalog, database, stream))| AlterObjectTagTarget::Stream {
                if_exists: opt_if_exists.is_some(),
                catalog,
                database,
                stream,
            },
        ),
        map(
            rule! {
                FUNCTION ~ ( IF ~ ^EXISTS )? ~ #ident
            },
            |(_, opt_if_exists, udf_name)| AlterObjectTagTarget::Function {
                if_exists: opt_if_exists.is_some(),
                udf_name,
            },
        ),
        map(
            rule! {
                PROCEDURE ~ ( IF ~ ^EXISTS )? ~ #ident ~ #procedure_type_name
            },
            |(_, opt_if_exists, name, arg_types)| AlterObjectTagTarget::Procedure {
                if_exists: opt_if_exists.is_some(),
                name,
                arg_types,
            },
        ),
    ))
    .parse(i)
}

pub fn alter_database_action(i: Input) -> IResult<AlterDatabaseAction> {
    let rename_database = map(
        rule! {
            RENAME ~ TO ~ #ident
        },
        |(_, _, new_db)| AlterDatabaseAction::RenameDatabase { new_db },
    );

    let refresh_cache = map(
        rule! {
            REFRESH ~ CACHE
        },
        |(_, _)| AlterDatabaseAction::RefreshDatabaseCache,
    );

    let set_options = map(
        rule! {
            SET ~ OPTIONS ~ "(" ~ #sql_property_list ~ ")"
        },
        |(_, _, _, options, _)| AlterDatabaseAction::SetOptions { options },
    );

    rule!(
        #rename_database
        | #refresh_cache
        | #set_options
    )
    .parse(i)
}

pub fn modify_column_type(i: Input) -> IResult<ColumnDefinition> {
    #[derive(Educe)]
    #[educe(Clone(bound = false, attrs = "#[recursive::recursive]"))]
    enum ColumnConstraint {
        Nullable(bool),
        DefaultExpr(Box<Expr>),
    }

    let nullable = alt((
        value(ColumnConstraint::Nullable(true), rule! { NULL }),
        value(ColumnConstraint::Nullable(false), rule! { NOT ~ ^NULL }),
    ));
    let expr = alt((map(
        rule! {
            DEFAULT ~ ^#subexpr(NOT_PREC)
        },
        |(_, default_expr)| ColumnConstraint::DefaultExpr(Box::new(default_expr)),
    ),));

    let comment = map(
        rule! {
            COMMENT ~ #literal_string
        },
        |(_, comment)| comment,
    );

    map_res(
        rule! {
            #ident
            ~ #type_name
            ~ ( #nullable | #expr )*
            ~ ( #comment )?
            : "`<column name> <type> [DEFAULT <expr>] [CHECK <expr>] [COMMENT '<comment>']`"
        },
        |(name, data_type, constraints, comment)| {
            let mut def = ColumnDefinition {
                name,
                data_type,
                expr: None,
                check: None,
                comment,
                stats_truncate_len: None,
            };
            for constraint in constraints {
                match constraint {
                    ColumnConstraint::Nullable(nullable) => {
                        if (nullable && matches!(def.data_type, TypeName::NotNull(_)))
                            || (!nullable && matches!(def.data_type, TypeName::Nullable(_)))
                        {
                            return Err(nom::Err::Failure(ErrorKind::other(
                                "ambiguous NOT NULL constraint",
                            )));
                        }
                        if nullable {
                            def.data_type = def.data_type.wrap_nullable();
                        } else {
                            def.data_type = def.data_type.wrap_not_null();
                        }
                    }
                    ColumnConstraint::DefaultExpr(default_expr) => {
                        def.expr = Some(ColumnExpr::Default(default_expr))
                    }
                }
            }
            Ok(def)
        },
    )(i)
}

pub fn modify_column_comment(i: Input) -> IResult<ColumnComment> {
    let comment = map(
        rule! {
            COMMENT ~ #literal_string
        },
        |(_, comment)| comment,
    );
    map_res(
        rule! {
            #ident
            ~ #comment
            : "`<column name> COMMENT '<comment>'`"
        },
        |(name, comment)| Ok(ColumnComment { name, comment }),
    )(i)
}

pub fn modify_column_action(i: Input) -> IResult<ModifyColumnAction> {
    // Parse: <column> SET MASKING POLICY <policy_name> [USING (masked_col_name, cond_col_1, ...)]
    let set_mask_policy = map_res(
        rule! {
            #ident ~ SET ~ MASKING ~ POLICY ~ #ident ~ (USING ~ "(" ~ #comma_separated_list1(ident) ~ ")")?
                ~ (OPTIONS ~ "(" ~ #ident ~ "=" ~ #literal_bool ~ ")")?
        },
        |(column, _, _, _, mask_name, opt_using, options)| {
            let where_use_unmasked_value = if let Some((_, _, name, _, value, _)) = options {
                if !name.name.eq_ignore_ascii_case("where_use_unmasked_value") {
                    return Err(nom::Err::Error(ErrorKind::Other(
                        "Unknown masking policy option".to_string(),
                    )));
                }
                Some(value)
            } else {
                None
            };
            Ok(ModifyColumnAction::SetMaskingPolicy(
                column,
                mask_name.to_string(),
                opt_using.map(|(_, _, using_columns, _)| using_columns),
                where_use_unmasked_value,
            ))
        },
    );

    let unset_mask_policy = map(
        rule! {
            #ident ~ UNSET ~ MASKING ~ POLICY
        },
        |(column, _, _, _)| ModifyColumnAction::UnsetMaskingPolicy(column),
    );

    let convert_stored_computed_column = map(
        rule! {
            #ident ~ DROP ~ STORED
        },
        |(column, _, _)| ModifyColumnAction::ConvertStoredComputedColumn(column),
    );

    let modify_column_type = map(
        rule! {
            #modify_column_type ~ ("," ~ COLUMN? ~ #modify_column_type)*
        },
        |(column_def, column_def_vec)| {
            let mut column_defs = vec![column_def];
            column_def_vec
                .iter()
                .for_each(|(_, _, column_def)| column_defs.push(column_def.clone()));
            ModifyColumnAction::SetDataType(column_defs)
        },
    );

    let modify_column_comment = map(
        rule! {
            #modify_column_comment ~ ("," ~ COLUMN? ~ #modify_column_comment)*
        },
        |(column_def, column_def_vec)| {
            let mut column_defs = vec![column_def];
            column_def_vec
                .iter()
                .for_each(|(_, _, column_def)| column_defs.push(column_def.clone()));
            ModifyColumnAction::Comment(column_defs)
        },
    );

    rule!(
        #set_mask_policy
        | #unset_mask_policy
        | #convert_stored_computed_column
        | #modify_column_type
        | #modify_column_comment
    )
    .parse(i)
}

pub fn alter_table_action(i: Input) -> IResult<AlterTableAction> {
    let rename_table = map(
        rule! {
           RENAME ~ TO ~ #ident
        },
        |(_, _, new_table)| AlterTableAction::RenameTable { new_table },
    );
    let swap_with = map(
        rule! {
           SWAP ~ WITH ~ #ident
        },
        |(_, _, target_table)| AlterTableAction::SwapWith { target_table },
    );
    let rename_column = map(
        rule! {
            RENAME ~ COLUMN? ~ #ident ~ TO ~ #ident
        },
        |(_, _, old_column, _, new_column)| AlterTableAction::RenameColumn {
            old_column,
            new_column,
        },
    );
    let modify_table_comment = map(
        rule! {
            COMMENT ~ ^"=" ~ ^#literal_string
        },
        |(_, _, new_comment)| AlterTableAction::ModifyTableComment { new_comment },
    );
    let add_column = map(
        rule! {
            ADD ~ COLUMN? ~ ( IF ~ NOT ~ EXISTS )? ~ #column_def ~ ( #add_column_option )?
        },
        |(_, _, if_not_exists, column, option)| AlterTableAction::AddColumn {
            if_not_exists: if_not_exists.is_some(),
            column,
            option: option.unwrap_or(AddColumnOption::End),
        },
    );

    let modify_column = map(
        rule! {
            MODIFY ~ COLUMN? ~ #modify_column_action
        },
        |(_, _, action)| AlterTableAction::ModifyColumn { action },
    );

    let add_constraint = map(
        rule! {
            ADD ~ #constraint_def
        },
        |(_, constraint)| AlterTableAction::AddConstraint { constraint },
    );

    let drop_constraint = map(
        rule! {
            DROP ~ CONSTRAINT ~ #ident
        },
        |(_, _, constraint_name)| AlterTableAction::DropConstraint { constraint_name },
    );

    let add_row_access_policy = map(
        rule! {
            ADD ~ ROW ~ ACCESS ~ POLICY ~ #ident ~ ON ~ "(" ~ ^#comma_separated_list1(ident) ~ ^")"
        },
        |(_, _, _, _, policy, _, _, columns, _)| AlterTableAction::AddRowAccessPolicy {
            columns,
            policy,
        },
    );

    let drop_row_access_policy = map(
        rule! {
            DROP ~ ROW ~ ACCESS ~ POLICY ~ #ident
        },
        |(_, _, _, _, policy)| AlterTableAction::DropRowAccessPolicy { policy },
    );

    let drop_all_row_access_polices = map(
        rule! {
            DROP ~ ALL ~ ROW ~ ACCESS ~ POLICIES
        },
        |(_, _, _, _, _)| AlterTableAction::DropAllRowAccessPolicies,
    );

    let drop_column = map(
        rule! {
            DROP ~ COLUMN? ~ #ident
        },
        |(_, _, column)| AlterTableAction::DropColumn { column },
    );
    let alter_table_cluster_key = map(
        rule! {
            CLUSTER ~ ^BY ~ ^#cluster_option
        },
        |(_, _, cluster_by)| AlterTableAction::AlterTableClusterKey { cluster_by },
    );

    let alter_table_partition_by = map(
        rule! {
            PARTITION ~ ^BY ~ ^"(" ~ ^#comma_separated_list1(expr) ~ ^")"
        },
        |(_, _, _, partition_by, _)| AlterTableAction::AlterTablePartitionBy { partition_by },
    );

    let drop_table_partition_key = map(
        rule! {
            DROP ~ PARTITION ~ KEY
        },
        |(_, _, _)| AlterTableAction::DropTablePartitionKey,
    );

    let drop_table_cluster_key = map(
        rule! {
            DROP ~ CLUSTER ~ KEY
        },
        |(_, _, _)| AlterTableAction::DropTableClusterKey,
    );

    let set_table_ttl = map(
        rule! {
            SET ~ TTL ~ ^#expr
        },
        |(_, _, ttl)| AlterTableAction::SetTableTtl { ttl },
    );

    let remove_table_ttl = map(
        rule! {
            REMOVE ~ TTL
        },
        |(_, _)| AlterTableAction::RemoveTableTtl,
    );

    let materialize_table_ttl = map(
        rule! {
            MATERIALIZE ~ TTL
        },
        |(_, _)| AlterTableAction::MaterializeTableTtl,
    );

    let revert_table = map(
        rule! {
            FLASHBACK ~ TO ~ #travel_point
        },
        |(_, _, point)| AlterTableAction::FlashbackTo { point },
    );

    let set_table_options = map(
        rule! {
            SET ~ OPTIONS ~ "(" ~ #set_table_option ~ ")"
        },
        |(_, _, _, set_options, _)| AlterTableAction::SetOptions { set_options },
    );

    let unset_table_options = map(
        rule! {
            UNSET ~ OPTIONS ~ #unset_source
        },
        |(_, _, targets)| AlterTableAction::UnsetOptions { targets },
    );

    let refresh_cache = map(
        rule! {
            REFRESH ~ CACHE
        },
        |(_, _)| AlterTableAction::RefreshTableCache,
    );

    let modify_table_connection = map(
        rule! {
            CONNECTION ~ ^"=" ~ #connection_options
        },
        |(_, _, connection_options)| AlterTableAction::ModifyConnection {
            new_connection: connection_options,
        },
    );

    let create_table_tag = map(
        rule! {
            CREATE ~ TAG ~ #ident ~ ( AT ~ ^#travel_point )? ~ (RETAIN ~ #literal_duration)?
        },
        |(_, _, name, opt_travel_point, retain)| AlterTableAction::CreateTableTag {
            spec: CreateTableRefSpec {
                name,
                travel_point: opt_travel_point.map(|(_, point)| point),
                retain: retain.map(|(_, retain)| retain),
            },
        },
    );

    let drop_table_tag = map(
        rule! {
            DROP ~ TAG ~ #ident
        },
        |(_, _, tag_name)| AlterTableAction::DropTableTag { tag_name },
    );

    // The action list is split to avoid the trait bound limit in `alt(...)`.
    let alter_table_action_primary = rule!(
        #create_table_tag
            | #drop_table_tag
            | #alter_table_partition_by
            | #drop_table_partition_key
            | #alter_table_cluster_key
            | #drop_table_cluster_key
            | #drop_constraint
            | #rename_table
            | #swap_with
            | #rename_column
            | #modify_table_comment
            | #add_column
            | #drop_column
            | #modify_column
            | #revert_table
            | #set_table_options
    );

    let alter_table_action_secondary = rule!(
        #unset_table_options
            | #set_table_ttl
            | #remove_table_ttl
            | #materialize_table_ttl
            | #refresh_cache
            | #modify_table_connection
            | #drop_all_row_access_polices
            | #drop_row_access_policy
            | #add_row_access_policy
            | #add_constraint
    );

    alt((alter_table_action_primary, alter_table_action_secondary)).parse(i)
}

pub fn match_clause(i: Input) -> IResult<MergeOption> {
    map(
        rule! {
            WHEN ~ MATCHED ~ (AND ~ ^#expr)? ~ THEN ~ #match_operation
        },
        |(_, _, expr_op, _, match_operation)| match expr_op {
            Some(expr) => MergeOption::Match(MatchedClause {
                selection: Some(expr.1),
                operation: match_operation,
            }),
            None => MergeOption::Match(MatchedClause {
                selection: None,
                operation: match_operation,
            }),
        },
    )
    .parse(i)
}

fn match_operation(i: Input) -> IResult<MatchOperation> {
    alt((
        value(MatchOperation::Delete, rule! { DELETE }),
        map(
            rule! {
                UPDATE ~ SET ~ ^#comma_separated_list1(mutation_update_expr)
            },
            |(_, _, update_list)| MatchOperation::Update {
                update_list,
                is_star: false,
            },
        ),
        map(
            rule! {
                UPDATE ~ "*"
            },
            |(_, _)| MatchOperation::Update {
                update_list: Vec::new(),
                is_star: true,
            },
        ),
    ))
    .parse(i)
}

pub fn unmatch_clause(i: Input) -> IResult<MergeOption> {
    alt((
        map(
            rule! {
                WHEN ~ NOT ~ MATCHED ~ (AND ~ ^#expr)?  ~ THEN ~ INSERT ~ ( "(" ~ ^#comma_separated_list1(ident) ~ ^")" )?
                ~ VALUES ~ ^#row_values
            },
            |(_, _, _, expr_op, _, _, columns_op, _, values)| {
                let selection = match expr_op {
                    Some(e) => Some(e.1),
                    None => None,
                };
                match columns_op {
                    Some(columns) => MergeOption::Unmatch(UnmatchedClause {
                        insert_operation: InsertOperation {
                            columns: Some(columns.1),
                            values,
                            is_star: false,
                        },
                        selection,
                    }),
                    None => MergeOption::Unmatch(UnmatchedClause {
                        insert_operation: InsertOperation {
                            columns: None,
                            values,
                            is_star: false,
                        },
                        selection,
                    }),
                }
            },
        ),
        map(
            rule! {
                WHEN ~ NOT ~ MATCHED ~ (AND ~ ^#expr)?  ~ THEN ~ INSERT ~ "*"
            },
            |(_, _, _, expr_op, _, _, _)| {
                let selection = match expr_op {
                    Some(e) => Some(e.1),
                    None => None,
                };
                MergeOption::Unmatch(UnmatchedClause {
                    insert_operation: InsertOperation {
                        columns: None,
                        values: Vec::new(),
                        is_star: true,
                    },
                    selection,
                })
            },
        ),
    )).parse(i)
}

pub fn add_column_option(i: Input) -> IResult<AddColumnOption> {
    alt((
        value(AddColumnOption::First, rule! { FIRST }),
        map(rule! { AFTER ~ #ident }, |(_, ident)| {
            AddColumnOption::After(ident)
        }),
    ))
    .parse(i)
}

fn recluster_table(i: Input) -> IResult<OptimizeTableStmt> {
    map(
        rule! {
            #dot_separated_idents_1_to_3 ~ #recluster_clause ~ ( LIMIT ~ #literal_u64 )?
        },
        |((catalog, database, table), (is_final, selection), opt_limit)| OptimizeTableStmt {
            catalog,
            database,
            table,
            action: OptimizeTableAction::Recluster {
                is_final,
                selection: selection.map(Box::new),
            },
            limit: opt_limit.map(|(_, limit)| limit),
        },
    )
    .parse(i)
}

fn recluster_clause(i: Input) -> IResult<(bool, Option<Expr>)> {
    map(
        rule! { RECLUSTER ~ FINAL? ~ ( WHERE ~ ^#expr )? },
        |(_, is_final, selection)| (is_final.is_some(), selection.map(|(_, expr)| expr)),
    )
    .parse(i)
}

pub fn optimize_table_action(i: Input) -> IResult<OptimizeTableAction> {
    alt((
        map(rule! { COMPACT ~ SEGMENT? }, |(_, opt_segment)| {
            OptimizeTableAction::Compact {
                target: opt_segment.map_or(CompactTarget::Block, |_| CompactTarget::Segment),
            }
        }),
        map(recluster_clause, |(is_final, selection)| {
            OptimizeTableAction::Recluster {
                is_final,
                selection: selection.map(Box::new),
            }
        }),
    ))
    .parse(i)
}

pub fn literal_duration(i: Input) -> IResult<Duration> {
    let seconds = map(
        rule! {
            #literal_u64 ~ SECONDS
        },
        |(v, _)| Duration::from_secs(v),
    );

    let days = map(
        rule! {
            #literal_u64 ~ DAYS
        },
        |(v, _)| Duration::from_secs(v * 60 * 60 * 24),
    );

    rule!(
        #days
        | #seconds
    )
    .parse(i)
}

pub fn task_sql_block(i: Input) -> IResult<TaskSql> {
    // Leave the semicolon and end-of-input check to the enclosing statement parser.
    let single_statement = map(statement_body, |stmt| {
        TaskSql::SingleStatement(stmt.to_string())
    });
    let task_block = map(
        rule! {
            BEGIN
            ~ #semicolon_terminated_list1(statement_body)
            ~ END
        },
        |(_, stmts, _)| {
            let sql = stmts
                .iter()
                .map(|stmt| format!("{}", stmt))
                .collect::<Vec<String>>();
            TaskSql::ScriptBlock(sql)
        },
    );
    // Try the block first because BEGIN also parses as a transaction statement.
    alt((task_block, single_statement)).parse(i)
}

pub fn alter_task_option(i: Input) -> IResult<AlterTaskOptions> {
    let suspend = map(
        rule! {
             SUSPEND
        },
        |_| AlterTaskOptions::Suspend,
    );
    let resume = map(
        rule! {
             RESUME
        },
        |_| AlterTaskOptions::Resume,
    );
    let modify_as = map(
        rule! {
             MODIFY ~ AS ~ #task_sql_block
        },
        |(_, _, sql)| AlterTaskOptions::ModifyAs(sql),
    );
    let modify_when = map(
        rule! {
             MODIFY ~ WHEN ~ #expr
        },
        |(_, _, expr)| AlterTaskOptions::ModifyWhen(expr),
    );
    let add_after = map(
        rule! {
             ADD ~ AFTER ~ #comma_separated_list0(literal_string)
        },
        |(_, _, after)| AlterTaskOptions::AddAfter(after),
    );
    let remove_after = map(
        rule! {
             REMOVE ~ AFTER ~ #comma_separated_list0(literal_string)
        },
        |(_, _, after)| AlterTaskOptions::RemoveAfter(after),
    );

    let set = map(
        rule! {
             SET
             ~ #alter_task_set_option*
             ~ #set_table_option?
        },
        |(_, task_set_options, session_opts)| {
            let mut set = AlterTaskOptions::Set {
                session_parameters: session_opts,
                warehouse: None,
                schedule: None,
                suspend_task_after_num_failures: None,
                comments: None,
                error_integration: None,
            };
            for opt in task_set_options {
                set.apply_opt(opt);
            }
            set
        },
    );
    let unset = map(
        rule! {
             UNSET ~ WAREHOUSE
        },
        |_| AlterTaskOptions::Unset { warehouse: true },
    );
    rule!(
        #suspend
        | #resume
        | #modify_as
        | #set
        | #unset
        | #modify_when
        | #add_after
        | #remove_after
    )
    .parse(i)
}

pub fn alter_pipe_option(i: Input) -> IResult<AlterPipeOptions> {
    let set = map(
        rule! {
             SET
             ~ ( PIPE_EXECUTION_PAUSED ~ "=" ~ #literal_bool )?
             ~ ( COMMENT ~ "=" ~ #literal_string )?
        },
        |(_, execution_parsed, comment)| AlterPipeOptions::Set {
            execution_paused: execution_parsed.map(|(_, _, paused)| paused),
            comments: comment.map(|(_, _, comment)| comment),
        },
    );
    let refresh = map(
        rule! {
             REFRESH
             ~ ( PREFIX ~ "=" ~ #literal_string )?
             ~ ( MODIFIED_AFTER ~ "=" ~ #literal_string )?
        },
        |(_, prefix, modified_after)| AlterPipeOptions::Refresh {
            prefix: prefix.map(|(_, _, prefix)| prefix),
            modified_after: modified_after.map(|(_, _, modified_after)| modified_after),
        },
    );
    rule!(
        #set
        | #refresh
    )
    .parse(i)
}

pub fn task_warehouse_option(i: Input) -> IResult<WarehouseOptions> {
    alt((map(
        rule! {
            (WAREHOUSE  ~ "=" ~ #literal_string)?
        },
        |warehouse_opt| {
            let warehouse = match warehouse_opt {
                Some(warehouse) => Some(warehouse.2),
                None => None,
            };
            WarehouseOptions { warehouse }
        },
    ),))
    .parse(i)
}

pub fn assign_nodes_list(i: Input) -> IResult<Vec<(Option<String>, u64)>> {
    let nodes_list = map(
        rule! {
            ASSIGN ~ #literal_u64 ~ NODES ~ (FROM ~ #option_to_string)?
        },
        |(_, node_size, _, node_group)| (node_group.map(|(_, x)| x), node_size),
    );

    map(comma_separated_list1(nodes_list), |opts| {
        opts.into_iter().collect()
    })
    .parse(i)
}

pub fn assign_warehouse_nodes_list(i: Input) -> IResult<Vec<(Identifier, Option<String>, u64)>> {
    let nodes_list = map(
        rule! {
            ASSIGN ~ #literal_u64 ~ NODES ~ (FROM ~ #option_to_string)? ~ FOR ~ #ident
        },
        |(_, node_size, _, node_group, _, cluster)| {
            (cluster, node_group.map(|(_, x)| x), node_size)
        },
    );

    map(comma_separated_list1(nodes_list), |opts| {
        opts.into_iter().collect()
    })
    .parse(i)
}

pub fn unassign_warehouse_nodes_list(i: Input) -> IResult<Vec<(Identifier, Option<String>, u64)>> {
    let nodes_list = map(
        rule! {
            UNASSIGN ~ #literal_u64 ~ NODES ~ (FROM ~ #option_to_string)? ~ FOR ~ #ident
        },
        |(_, node_size, _, node_group, _, cluster)| {
            (cluster, node_group.map(|(_, x)| x), node_size)
        },
    );

    map(comma_separated_list1(nodes_list), |opts| {
        opts.into_iter().collect()
    })
    .parse(i)
}

pub fn warehouse_cluster_option(i: Input) -> IResult<BTreeMap<String, String>> {
    let option = map(
        rule! {
           #ident ~ "=" ~ #option_to_string
        },
        |(k, _, v)| (k, v),
    );
    map(comma_separated_list1(option), |opts| {
        opts.into_iter()
            .map(|(k, v)| (k.name.to_lowercase(), v))
            .collect()
    })
    .parse(i)
}

pub fn workload_quotas(i: Input) -> IResult<BTreeMap<String, QuotaValueStmt>> {
    let option = map(
        rule! {
           #ident ~ "=" ~ #option_to_string
        },
        |(k, _, v)| (k, v),
    );

    map_res(comma_separated_list1(option), |opts| {
        let mut quotas = BTreeMap::new();
        for (name, value) in opts {
            let name = name.name.to_lowercase();
            match QuotaValueStmt::new(&name, value) {
                Ok(value) => {
                    quotas.insert(name, value);
                }
                Err(error_desc) => {
                    return Err(nom::Err::Failure(ErrorKind::other(error_desc)));
                }
            }
        }

        Ok(quotas)
    })(i)
}

pub fn task_schedule_option(i: Input) -> IResult<ScheduleOptions> {
    let interval = map(
        rule! {
             #literal_u64 ~ MINUTE
        },
        |(mins, _)| ScheduleOptions::IntervalSecs(mins * 60, 0),
    );
    let cron_expr = map(
        rule! {
            USING ~ CRON ~ #literal_string ~ #literal_string?
        },
        |(_, _, expr, timezone)| ScheduleOptions::CronExpression(expr, timezone),
    );
    let interval_sec = map(
        rule! {
             #literal_u64 ~ SECOND
        },
        |(secs, _)| ScheduleOptions::IntervalSecs(secs, 0),
    );
    let interval_millis = map(
        rule! {
             #literal_u64 ~ MILLISECOND
        },
        |(millis, _)| ScheduleOptions::IntervalSecs(0, millis),
    );
    rule!(
        #interval
        | #cron_expr
        | #interval_sec
        | #interval_millis
    )
    .parse(i)
}

pub fn kill_target(i: Input) -> IResult<KillTarget> {
    alt((
        value(KillTarget::Query, rule! { QUERY }),
        value(KillTarget::Connection, rule! { CONNECTION }),
    ))
    .parse(i)
}

pub fn priority(i: Input) -> IResult<Priority> {
    alt((
        value(Priority::LOW, rule! { LOW }),
        value(Priority::MEDIUM, rule! { MEDIUM }),
        value(Priority::HIGH, rule! { HIGH }),
    ))
    .parse(i)
}

pub fn action(i: Input) -> IResult<SystemAction> {
    let backtrace = parser_fn(map(
        rule! {
             #switch ~ EXCEPTION_BACKTRACE
        },
        |(switch, _)| SystemAction::Backtrace(switch),
    ));
    let flush_privileges = parser_fn(map(
        rule! {
             FLUSH ~ PRIVILEGES
        },
        |_| SystemAction::FlushPrivileges,
    ));
    // add other system action type here
    rule!(
        #backtrace | #flush_privileges
    )
    .parse(i)
}

pub fn switch(i: Input) -> IResult<bool> {
    alt((
        value(true, rule! { ENABLE }),
        value(false, rule! { DISABLE }),
    ))
    .parse(i)
}

pub fn limit_where(i: Input) -> IResult<ShowLimit> {
    map(
        rule! {
            WHERE ~ #expr
        },
        |(_, selection)| ShowLimit::Where {
            selection: Box::new(selection),
        },
    )
    .parse(i)
}

pub fn limit_like(i: Input) -> IResult<ShowLimit> {
    map(
        rule! {
            LIKE ~ #literal_string
        },
        |(_, pattern)| ShowLimit::Like { pattern },
    )
    .parse(i)
}

pub fn show_limit(i: Input) -> IResult<ShowLimit> {
    rule!(
        #limit_like
        | #limit_where
    )
    .parse(i)
}

pub fn show_options(i: Input) -> IResult<ShowOptions> {
    map(
        rule! {
            #show_limit? ~ ( LIMIT ~ ^#literal_u64 )?
        },
        |(show_limit, opt_limit)| ShowOptions {
            show_limit,
            limit: opt_limit.map(|(_, limit)| limit),
        },
    )
    .parse(i)
}

pub fn show_stats_stmt(i: Input) -> IResult<ShowStatisticsStmt> {
    alt((
        map(
            rule! {
                DATABASE ~ #dot_separated_idents_1_to_2
            },
            |(_, (catalog, database))| ShowStatisticsStmt {
                catalog,
                database: Some(database),
                target: ShowStatsTarget::Database,
            },
        ),
        map(
            rule! {
                TABLE ~ #dot_separated_idents_1_to_3
            },
            |(_, (catalog, database, table))| ShowStatisticsStmt {
                catalog,
                database,
                target: ShowStatsTarget::Table(table),
            },
        ),
    ))
    .parse(i)
}

pub fn table_option(i: Input) -> IResult<BTreeMap<String, String>> {
    map(
        rule! {
           ( #ident ~ "=" ~ #option_to_string )*
        },
        |opts| {
            BTreeMap::from_iter(
                opts.iter()
                    .map(|(k, _, v)| (k.name.to_lowercase(), v.clone())),
            )
        },
    )
    .parse(i)
}

pub fn set_table_option(i: Input) -> IResult<BTreeMap<String, String>> {
    let option = map(
        rule! {
           #ident ~ "=" ~ #option_to_string
        },
        |(k, _, v)| (k, v),
    );

    map(comma_separated_list1(option), |opts| {
        opts.into_iter()
            .map(|(k, v)| (k.name.to_lowercase(), v))
            .collect()
    })
    .parse(i)
}

pub fn option_to_string(i: Input) -> IResult<String> {
    let bool_to_string = |i| map(literal_bool, |v| v.to_string()).parse(i);
    let float_to_string =
        |i| map(rule! { LiteralFloat }, |token| token.text().to_string()).parse(i);

    rule!(
        #bool_to_string
        | #float_to_string
        | #parameter_to_string
    )
    .parse(i)
}

pub fn engine(i: Input) -> IResult<Engine> {
    let engine = alt((
        value(Engine::Null, rule! { NULL }),
        value(Engine::Memory, rule! { MEMORY }),
        value(Engine::Fuse, rule! { FUSE }),
        value(Engine::View, rule! { VIEW }),
        value(Engine::Random, rule! { RANDOM }),
        value(Engine::Iceberg, rule! { ICEBERG }),
        value(Engine::Paimon, rule! { PAIMON }),
    ));

    map(
        rule! {
            ENGINE ~ ^"=" ~ ^#engine
        },
        |(_, _, engine)| engine,
    )
    .parse(i)
}

pub fn database_engine(i: Input) -> IResult<DatabaseEngine> {
    value(DatabaseEngine::Default, rule! { DEFAULT }).parse(i)
}

pub fn create_database_option(i: Input) -> IResult<CreateDatabaseOption> {
    let create_db_engine = parser_fn(map(
        rule! {
            ENGINE ~  ^"=" ~ ^#database_engine
        },
        |(_, _, option)| CreateDatabaseOption::DatabaseEngine(option),
    ));

    let create_db_options = map(
        rule! {
            OPTIONS ~ "(" ~ #sql_property_list ~ ")"
        },
        |(_, _, options, _)| CreateDatabaseOption::Options(options),
    );

    rule!(
        #create_db_engine
        | #create_db_options
    )
    .parse(i)
}

pub fn sql_property_list(i: Input) -> IResult<Vec<SQLProperty>> {
    let property = map(
        rule! {
           #ident ~ "=" ~ #option_to_string
        },
        |(name, _, value)| SQLProperty {
            name: name.name,
            value,
        },
    );

    comma_separated_list1(property).parse(i)
}

pub fn catalog_type(i: Input) -> IResult<CatalogType> {
    alt((
        value(CatalogType::Default, rule! { DEFAULT }),
        value(CatalogType::Hive, rule! { HIVE }),
        value(CatalogType::Iceberg, rule! { ICEBERG }),
        value(CatalogType::Paimon, rule! { PAIMON }),
    ))
    .parse(i)
}

pub fn user_option(i: Input) -> IResult<UserOptionItem> {
    let tenant_setting = value(UserOptionItem::TenantSetting(true), rule! { TENANTSETTING });
    let no_tenant_setting = value(
        UserOptionItem::TenantSetting(false),
        rule! { NOTENANTSETTING },
    );
    let default_role_option = map(
        rule! {
            DEFAULT_ROLE ~ ^"=" ~ ^#role_name
        },
        |(_, _, role)| UserOptionItem::DefaultRole(role),
    );
    let default_warehouse_option = map(
        rule! {
            DEFAULT_WAREHOUSE ~ ^"=" ~ ^#literal_string
        },
        |(_, _, warehouse)| UserOptionItem::DefaultWarehouse(warehouse),
    );
    let set_network_policy = map(
        rule! {
            SET ~ NETWORK ~ POLICY ~ ^"=" ~ ^#literal_string
        },
        |(_, _, _, _, policy)| UserOptionItem::SetNetworkPolicy(policy),
    );
    let unset_network_policy = map(
        rule! {
            UNSET ~ NETWORK ~ POLICY
        },
        |(_, _, _)| UserOptionItem::UnsetNetworkPolicy,
    );
    let set_disabled_option = map(
        rule! {
            DISABLED ~ ^"=" ~ #literal_bool
        },
        |(_, _, disabled)| UserOptionItem::Disabled(disabled),
    );
    let set_password_policy = map(
        rule! {
            SET ~ PASSWORD ~ POLICY ~ ^"=" ~ ^#literal_string
        },
        |(_, _, _, _, policy)| UserOptionItem::SetPasswordPolicy(policy),
    );
    let unset_password_policy = map(
        rule! {
            UNSET ~ PASSWORD ~ POLICY
        },
        |(_, _, _)| UserOptionItem::UnsetPasswordPolicy,
    );
    let must_change_password = map(
        rule! {
            MUST_CHANGE_PASSWORD ~ ^"=" ~ ^#literal_bool
        },
        |(_, _, val)| UserOptionItem::MustChangePassword(val),
    );
    let set_workload_group = map(
        rule! {
            SET ~ WORKLOAD ~ GROUP ~ ^"=" ~ ^#literal_string
        },
        |(_, _, _, _, wg)| UserOptionItem::SetWorkloadGroup(wg),
    );
    let unset_workload_group = map(
        rule! {
            UNSET ~ WORKLOAD ~ GROUP
        },
        |(_, _, _)| UserOptionItem::UnsetWorkloadGroup,
    );
    let add_public_key = map(
        rule! {
            ADD ~ PUBLIC_KEY ~ ^"=" ~ ^#literal_string ~ ( LABEL ~ ^"=" ~ ^#literal_string )?
        },
        |(_, _, _, pem, label_opt)| {
            let label = label_opt.map(|(_, _, l)| l);
            UserOptionItem::AddPublicKey(pem, label)
        },
    );
    let remove_public_key_by_label = map(
        rule! {
            REMOVE ~ PUBLIC_KEY ~ LABEL ~ ^"=" ~ ^#literal_string
        },
        |(_, _, _, _, label)| UserOptionItem::RemovePublicKeyByLabel(label),
    );
    let remove_public_key_by_fingerprint = map(
        rule! {
            REMOVE ~ PUBLIC_KEY ~ FINGERPRINT ~ ^"=" ~ ^#literal_string
        },
        |(_, _, _, _, fingerprint)| UserOptionItem::RemovePublicKeyByFingerprint(fingerprint),
    );

    rule!(
        #tenant_setting
        | #no_tenant_setting
        | #default_role_option
        | #default_warehouse_option
        | #set_network_policy
        | #unset_network_policy
        | #set_password_policy
        | #unset_password_policy
        | #set_disabled_option
        | #must_change_password
        | #set_workload_group
        | #unset_workload_group
        | #add_public_key
        | #remove_public_key_by_label
        | #remove_public_key_by_fingerprint
    )
    .parse(i)
}

pub fn user_identity(i: Input) -> IResult<UserIdentity> {
    map(
        rule! {
            #parameter_to_string ~ ( "@" ~ ^"'%'" )?
        },
        |(username, _)| {
            let hostname = "%".to_string();
            UserIdentity { username, hostname }
        },
    )
    .parse(i)
}

pub fn auth_type(i: Input) -> IResult<AuthType> {
    alt((
        value(AuthType::NoPassword, rule! { NO_PASSWORD }),
        value(AuthType::Sha256Password, rule! { SHA256_PASSWORD }),
        value(AuthType::DoubleSha1Password, rule! { DOUBLE_SHA1_PASSWORD }),
        value(AuthType::JWT, rule! { JWT }),
        value(AuthType::KeyPair, rule! { KEY_PAIR }),
    ))
    .parse(i)
}

pub fn presign_action(i: Input) -> IResult<PresignAction> {
    alt((
        value(PresignAction::Download, rule! { DOWNLOAD }),
        value(PresignAction::Upload, rule! { UPLOAD }),
    ))
    .parse(i)
}

pub fn presign_location(i: Input) -> IResult<PresignLocation> {
    map_res(
        rule! {
            #stage_location
        },
        |v| Ok(PresignLocation::StageLocation(v)),
    )(i)
}

pub fn presign_option(i: Input) -> IResult<PresignOption> {
    alt((
        map(rule! { EXPIRE ~ ^"=" ~ ^#literal_u64 }, |(_, _, v)| {
            PresignOption::Expire(v)
        }),
        map(
            rule! { CONTENT_TYPE ~ ^"=" ~ ^#literal_string },
            |(_, _, v)| PresignOption::ContentType(v),
        ),
    ))
    .parse(i)
}

pub fn update_expr(i: Input) -> IResult<UpdateExpr> {
    map(rule! { ( #ident ~ "=" ~ ^#expr ) }, |(name, _, expr)| {
        UpdateExpr { name, expr }
    })
    .parse(i)
}

pub fn udaf_state_field(i: Input) -> IResult<UDAFStateField> {
    map(
        rule! {
            #ident
            ~ ^#type_name
            : "`<state name> <type>`"
        },
        |(name, type_name)| UDAFStateField { name, type_name },
    )
    .parse(i)
}

pub fn udf_header(i: Input) -> IResult<(String, String)> {
    map(
        rule! {
            #literal_string ~ #match_text("=") ~ ^#literal_string
        },
        |(k, _, v)| (k, v),
    )
    .parse(i)
}

pub fn udf_script_or_address(i: Input) -> IResult<(String, bool)> {
    let script = map(
        rule! {
            AS ~ ^(#code_string | #literal_string)
        },
        |(_, code)| (code, true),
    );

    let address = map(
        rule! {
            ADDRESS ~ ^"=" ~ ^#literal_string
        },
        |(_, _, address)| (address, false),
    );

    rule!(
        #script: "AS <language_codes>"
        | #address: "ADDRESS=<udf_server_address>"
    )
    .parse(i)
}

pub fn udf_definition(i: Input) -> IResult<UDFDefinition> {
    enum ReturnBody {
        Scalar(TypeName),
        Table(Vec<(Identifier, TypeName)>),
    }

    fn table_return_types(i: Input) -> IResult<Vec<(Identifier, TypeName)>> {
        if i.tokens.first().is_some_and(|token| token.kind == RParen) {
            return Ok((i, vec![]));
        }

        match comma_separated_list1(udtf_arg).parse(i) {
            Err(nom::Err::Error(mut error)) if error.span.start == i.tokens[0].span.start => {
                error.errors.push(ErrorKind::ExpectText(")"));
                Err(nom::Err::Error(error))
            }
            result => result,
        }
    }

    fn return_body(i: Input) -> IResult<ReturnBody> {
        let scalar = map(
            rule! {
                #type_name
            },
            ReturnBody::Scalar,
        );
        let table = map(
            rule! {
                TABLE ~ "(" ~ #table_return_types ~ ")"
            },
            |(_, _, arg_types, _)| ReturnBody::Table(arg_types),
        );

        rule!(
            #scalar: "<return_type>"
            | #table: "TABLE (<return_type>, ...)"
        )
        .parse(i)
    }

    enum FuncBody {
        Sql(String),
        Server {
            address: String,
            handler: String,
            headers: BTreeMap<String, String>,
            language: String,
            immutable: Option<bool>,
        },
    }

    fn func_body(i: Input) -> IResult<FuncBody> {
        let sql = map(
            rule! {
                AS ~ ^#code_string
            },
            |(_, sql)| FuncBody::Sql(sql),
        );
        let server = map(
            rule! {
                LANGUAGE ~ #ident
                ~ (#udf_immutable)?
                ~ HANDLER ~ ^"=" ~ ^#literal_string
                ~ ( HEADERS ~ ^"=" ~ "(" ~ #comma_separated_list0(udf_header) ~ ")" )?
                ~ ADDRESS ~ ^"=" ~ ^#literal_string
            },
            |(_, language, immutable, _, _, handler, headers, _, _, address)| FuncBody::Server {
                address,
                handler,
                headers: headers
                    .map(|(_, _, _, headers, _)| BTreeMap::from_iter(headers))
                    .unwrap_or_default(),
                language: language.to_string(),
                immutable,
            },
        );

        rule!(
            #sql: "AS <sql>"
            | #server: "LANGUAGE <language> HANDLER=<handler> ADDRESS=<udf_server_address>"
        )
        .parse(i)
    }

    let lambda_udf = map(
        rule! {
            AS ~ #lambda_udf_params
            ~ "->" ~ #expr
        },
        |(_, parameters, _, definition)| UDFDefinition::LambdaUDF {
            parameters,
            definition: Box::new(definition),
        },
    );

    let udf = map_res(
        rule! {
            #udf_args
            ~ RETURNS ~ #type_name
            ~ LANGUAGE ~ #ident
            ~ (#udf_immutable)?
            ~ ( IMPORTS ~ ^"=" ~ "(" ~ #comma_separated_list0(literal_string) ~ ")" )?
            ~ ( PACKAGES ~ ^"=" ~ "(" ~ #comma_separated_list0(literal_string) ~ ")" )?
            ~ HANDLER ~ ^"=" ~ ^#literal_string
            ~ ( HEADERS ~ ^"=" ~ "(" ~ #comma_separated_list0(udf_header) ~ ")" )?
            ~ #udf_script_or_address
            ~ (EXTERNAL_ACCESS_INTEGRATIONS ~ "=" ~ "(" ~ #comma_separated_list1(ident) ~ ")")?
        },
        |(
            arg_types,
            _,
            return_type,
            _,
            language,
            immutable,
            imports,
            packages,
            _,
            _,
            handler,
            headers,
            address_or_code,
            external_access_integrations,
        )| {
            if address_or_code.1 {
                Ok(UDFDefinition::UDFScript {
                    external_access_integrations: external_access_integrations
                        .map(|(_, _, _, names, _)| names)
                        .unwrap_or_default(),
                    arg_types,
                    return_type,
                    code: address_or_code.0,
                    imports: imports
                        .map(|(_, _, _, imports, _)| imports)
                        .unwrap_or_default(),
                    packages: packages
                        .map(|(_, _, _, packages, _)| packages)
                        .unwrap_or_default(),
                    handler,
                    language: language.to_string(),
                    // TODO inject runtime_version by user
                    // Now we use fixed runtime version
                    runtime_version: "".to_string(),
                    immutable,
                })
            } else {
                Ok(UDFDefinition::UDFServer {
                    external_access_integrations: external_access_integrations
                        .map(|(_, _, _, names, _)| names)
                        .unwrap_or_default(),
                    arg_types,
                    return_type,
                    address: address_or_code.0,
                    handler,
                    language: language.to_string(),
                    headers: headers
                        .map(|(_, _, _, headers, _)| BTreeMap::from_iter(headers))
                        .unwrap_or_default(),
                    immutable,
                })
            }
        },
    );

    let scalar_udf_or_udtf = map_res(
        rule! {
            "(" ~ #comma_separated_list0(udtf_arg) ~ ")"
            ~ RETURNS ~ ^#return_body
            ~ #func_body
        },
        |(_, arg_types, _, _, return_body, func_body)| {
            let definition = match (return_body, func_body) {
                (ReturnBody::Scalar(return_type), FuncBody::Sql(sql)) => UDFDefinition::ScalarUDF {
                    arg_types,
                    definition: sql,
                    return_type,
                },
                (ReturnBody::Scalar(_), FuncBody::Server { .. }) => {
                    return Err(nom::Err::Failure(ErrorKind::other(
                        "ScalarUDF unsupported external Server",
                    )));
                }
                (ReturnBody::Table(return_types), FuncBody::Sql(sql)) => UDFDefinition::UDTFSql {
                    arg_types,
                    return_types,
                    sql,
                },
                (
                    ReturnBody::Table(return_types),
                    FuncBody::Server {
                        address,
                        handler,
                        headers,
                        language,
                        immutable,
                    },
                ) => UDFDefinition::UDTFServer {
                    arg_types,
                    return_types,
                    address,
                    handler,
                    headers,
                    language,
                    immutable,
                },
            };
            Ok(definition)
        },
    );

    let udaf = map_res(
        rule! {
            #udf_args
            ~ STATE ~ "{" ~ #comma_separated_list0(udaf_state_field) ~ "}"
            ~ RETURNS ~ #type_name
            ~ LANGUAGE ~ #ident
            ~ ( IMPORTS ~ ^"=" ~ "(" ~ #comma_separated_list0(literal_string) ~ ")" )?
            ~ ( PACKAGES ~ ^"=" ~ "(" ~ #comma_separated_list0(literal_string) ~ ")" )?
            ~ ( HEADERS ~ ^"=" ~ "(" ~ #comma_separated_list0(udf_header) ~ ")" )?
            ~ #udf_script_or_address
            ~ (EXTERNAL_ACCESS_INTEGRATIONS ~ "=" ~ "(" ~ #comma_separated_list1(ident) ~ ")")?
        },
        |(
            arg_types,
            _,
            _,
            state_types,
            _,
            _,
            return_type,
            _,
            language,
            imports,
            packages,
            headers,
            address_or_code,
            external_access_integrations,
        )| {
            if address_or_code.1 {
                Ok(UDFDefinition::UDAFScript {
                    external_access_integrations: external_access_integrations
                        .map(|(_, _, _, names, _)| names)
                        .unwrap_or_default(),
                    arg_types,
                    state_fields: state_types,
                    return_type,
                    code: address_or_code.0,
                    language: language.to_string(),
                    imports: imports
                        .map(|(_, _, _, imports, _)| imports)
                        .unwrap_or_default(),
                    packages: packages
                        .map(|(_, _, _, packages, _)| packages)
                        .unwrap_or_default(),
                    // TODO inject runtime_version by user
                    // Now we use fixed runtime version
                    runtime_version: "".to_string(),
                })
            } else {
                if external_access_integrations.is_some() {
                    return Err(nom::Err::Failure(ErrorKind::other(
                        "Remote aggregate UDF integrations are not supported",
                    )));
                }
                Ok(UDFDefinition::UDAFServer {
                    arg_types,
                    state_fields: state_types,
                    return_type,
                    address: address_or_code.0,
                    headers: headers
                        .map(|(_, _, _, headers, _)| BTreeMap::from_iter(headers))
                        .unwrap_or_default(),
                    language: language.to_string(),
                })
            }
        },
    );

    rule!(
        #lambda_udf: "AS (<parameter [parameter type]>, ...) -> <definition expr>"
        | #udaf: "(<[arg_name] arg_type>, ...) STATE {<state_field>, ...} RETURNS <return_type> LANGUAGE <language> { ADDRESS=<udf_server_address> | AS <language_codes> } "
        | #udf: "(<[arg_name] arg_type>, ...) RETURNS <return_type> LANGUAGE <language> HANDLER=<handler> { ADDRESS=<udf_server_address> | AS <language_codes> } "
        | #scalar_udf_or_udtf: "(<arg_name arg_type>, ...) RETURNS <return body> { AS <sql> | LANGUAGE <language> HANDLER=<handler> ADDRESS=<udf_server_address> } }"
    ).parse(i)
}

fn lambda_udf_params(i: Input) -> IResult<LambdaUDFParams> {
    let names = map(
        rule! {
            "(" ~ #comma_separated_list0(ident) ~ ")"
        },
        |(_, names, _)| LambdaUDFParams::Names(names),
    );
    let name_with_types = map(
        rule! {
            "(" ~ #comma_separated_list0(udtf_arg) ~ ")"
        },
        |(_, name_with_types, _)| LambdaUDFParams::NameWithTypes(name_with_types),
    );

    rule!(
        #names: "(<arg_name>, ...)"
        | #name_with_types: "(<arg_name arg_type>, ...)"
    )
    .parse(i)
}

fn udf_args(i: Input) -> IResult<UDFArgs> {
    let types = map(
        rule! {
            "(" ~ #comma_separated_list0(type_name) ~ ")"
        },
        |(_, types, _)| UDFArgs::Types(types),
    );
    let name_with_types = map(
        rule! {
            "(" ~ #comma_separated_list0(udtf_arg) ~ ")"
        },
        |(_, name_with_types, _)| UDFArgs::NameWithTypes(name_with_types),
    );

    rule!(
        #types: "(<arg_type>, ...)"
        | #name_with_types: "(<arg_name arg_type>, ...)"
    )
    .parse(i)
}

fn udtf_arg(i: Input) -> IResult<(Identifier, TypeName)> {
    map(rule! { #ident ~ #type_name }, |(name, ty)| (name, ty)).parse(i)
}

fn udf_immutable(i: Input) -> IResult<bool> {
    alt((
        value(false, rule! { VOLATILE }),
        value(true, rule! { IMMUTABLE }),
    ))
    .parse(i)
}

pub fn row_access_definition(i: Input) -> IResult<RowAccessPolicyDefinition> {
    pub fn row_access_type(i: Input) -> IResult<RowAccessPolicyType> {
        map(rule! { #ident ~ #type_name }, |(name, data_type)| {
            RowAccessPolicyType {
                name: name.to_string(),
                data_type,
            }
        })
        .parse(i)
    }

    let row_access_def = map(
        rule! {
            AS ~ "(" ~ #comma_separated_list1(row_access_type) ~ ")" ~ RETURNS ~ BOOLEAN
            ~ "->" ~ #expr
        },
        |(_, _, parameters, _, _, _, _, definition)| RowAccessPolicyDefinition {
            parameters,
            definition: Box::new(definition),
        },
    );

    rule!(
        #row_access_def: "AS (<arg_name> <arg_type> [ , ... ]) RETURNS BOOLEAN -> <definition expr>"
    )
    .parse(i)
}

pub fn mutation_update_expr(i: Input) -> IResult<MutationUpdateExpr> {
    map(
        rule! { #dot_separated_idents_1_to_2 ~ "=" ~ ^#expr },
        |((table, name), _, expr)| MutationUpdateExpr { table, name, expr },
    )
    .parse(i)
}

pub fn password_set_options(i: Input) -> IResult<PasswordSetOptions> {
    map(
        rule! {
             ( PASSWORD_MIN_LENGTH ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MAX_LENGTH ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MIN_UPPER_CASE_CHARS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MIN_LOWER_CASE_CHARS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MIN_NUMERIC_CHARS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MIN_SPECIAL_CHARS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MIN_AGE_DAYS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MAX_AGE_DAYS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_MAX_RETRIES ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_LOCKOUT_TIME_MINS ~ Eq ~ ^#literal_u64 )?
             ~ ( PASSWORD_HISTORY ~ Eq ~ ^#literal_u64 )?
             ~ ( COMMENT ~ Eq ~ ^#literal_string)?
        },
        |(
            opt_min_length,
            opt_max_length,
            opt_min_upper_case_chars,
            opt_min_lower_case_chars,
            opt_min_numeric_chars,
            opt_min_special_chars,
            opt_min_age_days,
            opt_max_age_days,
            opt_max_retries,
            opt_lockout_time_mins,
            opt_history,
            opt_comment,
        )| {
            PasswordSetOptions {
                min_length: opt_min_length.map(|opt| opt.2),
                max_length: opt_max_length.map(|opt| opt.2),
                min_upper_case_chars: opt_min_upper_case_chars.map(|opt| opt.2),
                min_lower_case_chars: opt_min_lower_case_chars.map(|opt| opt.2),
                min_numeric_chars: opt_min_numeric_chars.map(|opt| opt.2),
                min_special_chars: opt_min_special_chars.map(|opt| opt.2),
                min_age_days: opt_min_age_days.map(|opt| opt.2),
                max_age_days: opt_max_age_days.map(|opt| opt.2),
                max_retries: opt_max_retries.map(|opt| opt.2),
                lockout_time_mins: opt_lockout_time_mins.map(|opt| opt.2),
                history: opt_history.map(|opt| opt.2),
                comment: opt_comment.map(|opt| opt.2),
            }
        },
    )
    .parse(i)
}

pub fn password_unset_options(i: Input) -> IResult<PasswordUnSetOptions> {
    map(
        rule! {
             PASSWORD_MIN_LENGTH?
             ~ PASSWORD_MAX_LENGTH?
             ~ PASSWORD_MIN_UPPER_CASE_CHARS?
             ~ PASSWORD_MIN_LOWER_CASE_CHARS?
             ~ PASSWORD_MIN_NUMERIC_CHARS?
             ~ PASSWORD_MIN_SPECIAL_CHARS?
             ~ PASSWORD_MIN_AGE_DAYS?
             ~ PASSWORD_MAX_AGE_DAYS?
             ~ PASSWORD_MAX_RETRIES?
             ~ PASSWORD_LOCKOUT_TIME_MINS?
             ~ PASSWORD_HISTORY?
             ~ COMMENT?
        },
        |(
            opt_min_length,
            opt_max_length,
            opt_min_upper_case_chars,
            opt_min_lower_case_chars,
            opt_min_numeric_chars,
            opt_min_special_chars,
            opt_min_age_days,
            opt_max_age_days,
            opt_max_retries,
            opt_lockout_time_mins,
            opt_history,
            opt_comment,
        )| {
            PasswordUnSetOptions {
                min_length: opt_min_length.is_some(),
                max_length: opt_max_length.is_some(),
                min_upper_case_chars: opt_min_upper_case_chars.is_some(),
                min_lower_case_chars: opt_min_lower_case_chars.is_some(),
                min_numeric_chars: opt_min_numeric_chars.is_some(),
                min_special_chars: opt_min_special_chars.is_some(),
                min_age_days: opt_min_age_days.is_some(),
                max_age_days: opt_max_age_days.is_some(),
                max_retries: opt_max_retries.is_some(),
                lockout_time_mins: opt_lockout_time_mins.is_some(),
                history: opt_history.is_some(),
                comment: opt_comment.is_some(),
            }
        },
    )
    .parse(i)
}

pub fn alter_password_action(i: Input) -> IResult<AlterPasswordAction> {
    let set_options = map(
        rule! {
           SET ~ #password_set_options
        },
        |(_, set_options)| AlterPasswordAction::SetOptions(set_options),
    );
    let unset_options = map(
        rule! {
           UNSET ~ #password_unset_options
        },
        |(_, unset_options)| AlterPasswordAction::UnSetOptions(unset_options),
    );

    rule!(
        #set_options
        | #unset_options
    )
    .parse(i)
}

pub fn explain_option(i: Input) -> IResult<ExplainOption> {
    map(
        rule! {
            VERBOSE | LOGICAL | OPTIMIZED | DECORRELATED
        },
        |opt| match &opt.kind {
            VERBOSE => ExplainOption::Verbose,
            LOGICAL => ExplainOption::Logical,
            OPTIMIZED => ExplainOption::Optimized,
            DECORRELATED => ExplainOption::Decorrelated,
            _ => unreachable!(),
        },
    )
    .parse(i)
}

pub fn explain_perf(i: Input) -> IResult<Statement> {
    map_res(
        rule! {
            EXPLAIN ~ PERF ~ ( "(" ~ ^#ident ~ "=" ~ ^#literal_string ~ ")" )? ~ #statement
        },
        |(_, _, opt_options, statement)| {
            let event_groups = if let Some((_, key, _, value, _)) = opt_options {
                if key.name.to_lowercase() != "events" {
                    return Err(nom::Err::Failure(ErrorKind::other(
                        "expected 'events' as the option key for EXPLAIN PERF",
                    )));
                }
                value
                    .split(',')
                    .map(|group| {
                        group
                            .split('+')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect::<Vec<_>>()
                    })
                    .filter(|g| !g.is_empty())
                    .collect()
            } else {
                vec![]
            };
            Ok(Statement::Explain {
                kind: ExplainKind::Perf { event_groups },
                options: Default::default(),
                query: Box::new(statement.stmt),
            })
        },
    )
    .parse(i)
}

pub fn create_task_option(i: Input) -> IResult<CreateTaskOption> {
    let warehouse_opt = map(
        rule! {
            (WAREHOUSE  ~ "=" ~ #literal_string)
        },
        |(_, _, warehouse)| CreateTaskOption::Warehouse(warehouse),
    );
    let schedule_opt = map(
        rule! {
            SCHEDULE ~ "=" ~ #task_schedule_option
        },
        |(_, _, schedule)| CreateTaskOption::Schedule(schedule),
    );
    let after_opt = map(
        rule! {
            AFTER ~ #comma_separated_list0(literal_string)
        },
        |(_, after)| CreateTaskOption::After(after),
    );
    let when_opt = map(
        rule! {
            WHEN ~ #expr
        },
        |(_, expr)| CreateTaskOption::When(expr),
    );
    let suspend_task_after_num_failures_opt = map(
        rule! {
            SUSPEND_TASK_AFTER_NUM_FAILURES ~ "=" ~ #literal_u64
        },
        |(_, _, num)| CreateTaskOption::SuspendTaskAfterNumFailures(num),
    );
    let error_integration_opt = map(
        rule! {
            ERROR_INTEGRATION ~ "=" ~ #literal_string
        },
        |(_, _, integration)| CreateTaskOption::ErrorIntegration(integration),
    );
    let comment_opt = map(
        rule! {
            (COMMENT | COMMENTS) ~ "=" ~ #literal_string
        },
        |(_, _, comment)| CreateTaskOption::Comment(comment),
    );

    map(
        rule! {
            #warehouse_opt
            | #schedule_opt
            | #after_opt
            | #when_opt
            | #suspend_task_after_num_failures_opt
            | #error_integration_opt
            | #comment_opt
        },
        |opt| opt,
    )
    .parse(i)
}

fn alter_task_set_option(i: Input) -> IResult<AlterTaskSetOption> {
    let warehouse_opt = map(
        rule! {
            (WAREHOUSE  ~ "=" ~ #literal_string)
        },
        |(_, _, warehouse)| AlterTaskSetOption::Warehouse(warehouse),
    );
    let schedule_opt = map(
        rule! {
            SCHEDULE ~ "=" ~ #task_schedule_option
        },
        |(_, _, schedule)| AlterTaskSetOption::Schedule(schedule),
    );
    let suspend_task_after_num_failures_opt = map(
        rule! {
            SUSPEND_TASK_AFTER_NUM_FAILURES ~ "=" ~ #literal_u64
        },
        |(_, _, num)| AlterTaskSetOption::SuspendTaskAfterNumFailures(num),
    );
    let error_integration_opt = map(
        rule! {
            ERROR_INTEGRATION ~ "=" ~ #literal_string
        },
        |(_, _, integration)| AlterTaskSetOption::ErrorIntegration(integration),
    );
    let comment_opt = map(
        rule! {
            (COMMENT | COMMENTS) ~ "=" ~ #literal_string
        },
        |(_, _, comment)| AlterTaskSetOption::Comment(comment),
    );

    map(
        rule! {
            #warehouse_opt
            | #schedule_opt
            | #suspend_task_after_num_failures_opt
            | #error_integration_opt
            | #comment_opt
        },
        |opt| opt,
    )
    .parse(i)
}

pub fn notification_webhook_options(i: Input) -> IResult<NotificationWebhookOptions> {
    let url_option = map(
        rule! {
            URL ~ "=" ~ #literal_string
        },
        |(_, _, v)| ("url".to_string(), v),
    );
    let method_option = map(
        rule! {
            METHOD ~ "=" ~ #literal_string
        },
        |(_, _, v)| ("method".to_string(), v),
    );
    let auth_option = map(
        rule! {
            AUTHORIZATION_HEADER ~ "=" ~ #literal_string
        },
        |(_, _, v)| ("authorization_header".to_string(), v),
    );

    map(
        rule! { ((
        #url_option
        | #method_option
        | #auth_option) ~ ","?)* },
        |opts| {
            NotificationWebhookOptions::from_iter(
                opts.iter().map(|((k, v), _)| (k.to_uppercase(), v.clone())),
            )
        },
    )
    .parse(i)
}

pub fn notification_webhook_clause(i: Input) -> IResult<NotificationWebhookOptions> {
    map(
        rule! { WEBHOOK ~ ^"=" ~ ^"(" ~ ^#notification_webhook_options ~ ^")" },
        |(_, _, _, opts, _)| opts,
    )
    .parse(i)
}

pub fn alter_notification_options(i: Input) -> IResult<AlterNotificationOptions> {
    let enabled = map(
        rule! {
            SET ~ ENABLED ~ ^"=" ~ #literal_bool
        },
        |(_, _, _, enabled)| {
            AlterNotificationOptions::Set(AlterNotificationSetOptions::enabled(enabled))
        },
    );
    let webhook = map(
        rule! {
            SET ~ #notification_webhook_clause
        },
        |(_, webhook)| {
            AlterNotificationOptions::Set(AlterNotificationSetOptions::webhook_opts(webhook))
        },
    );
    let webhook_body_template = map(
        rule! {
            SET ~ WEBHOOK_BODY_TEMPLATE ~ ^"=" ~ ^#literal_string
        },
        |(_, _, _, template)| {
            AlterNotificationOptions::Set(AlterNotificationSetOptions::webhook_body_template(
                template,
            ))
        },
    );
    let comment = map(
        rule! {
            SET ~ (COMMENT | COMMENTS) ~ ^"=" ~ #literal_string
        },
        |(_, _, _, comment)| {
            AlterNotificationOptions::Set(AlterNotificationSetOptions::comments(comment))
        },
    );
    let unset_webhook_body_template = map(
        rule! {
            UNSET ~ WEBHOOK_BODY_TEMPLATE
        },
        |(_, _)| {
            AlterNotificationOptions::Unset(AlterNotificationUnsetOptions {
                webhook_body_template: true,
            })
        },
    );
    map(
        rule! {
            #enabled
            | #webhook
            | #webhook_body_template
            | #comment
            | #unset_webhook_body_template
        },
        |opts| opts,
    )
    .parse(i)
}

fn index_type(i: Input) -> IResult<TableIndexType> {
    alt((
        value(TableIndexType::Inverted, rule! { INVERTED }),
        value(TableIndexType::Ngram, rule! { NGRAM }),
        value(TableIndexType::Vector, rule! { VECTOR }),
        value(TableIndexType::Spatial, rule! { SPATIAL }),
    ))
    .parse(i)
}
