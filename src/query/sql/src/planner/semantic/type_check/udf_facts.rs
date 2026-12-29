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
use std::collections::HashSet;

use databend_common_ast::parser::Dialect;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UDFDefinition;
use databend_common_meta_app::principal::UserDefinedFunction;
use parking_lot::RwLock;

use super::CoreExprArena;
use super::CoreExprId;
use super::UdafNames;
use super::udf::MAX_SQL_UDF_DEPTH;
use super::udf::parse_sql_udf_body;
use crate::planner::semantic::normalize_identifier;

/// A normalized name denotes one definition throughout a query. Cache only
/// facts about the definition, never bound arguments or call-site expressions.
#[derive(Debug, Default)]
pub struct UdfCache {
    definitions: RwLock<HashMap<String, Option<UserDefinedFunction>>>,
    facts: RwLock<HashMap<String, (AnalysisContext, AggregateFacts)>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AnalysisContext {
    dialect: Dialect,
    quoted_case_sensitive: bool,
    unquoted_case_sensitive: bool,
    registry: usize,
}

#[derive(Debug, Clone, Copy, Default)]
struct AggregateFacts {
    aggregates: bool,
    /// Number of SQL UDFs on the longest path, including this definition.
    height: usize,
}

type Load<'a> = dyn FnMut(&str) -> Result<Option<UserDefinedFunction>> + 'a;

impl UdfCache {
    pub fn insert(&self, name: String, udf: Option<UserDefinedFunction>) {
        if self.definitions.write().insert(name, udf).is_some() {
            // Other definitions may depend on the replaced one.
            self.facts.write().clear();
        }
    }

    pub(crate) fn get_or_load(
        &self,
        name: &str,
        load: &mut Load<'_>,
    ) -> Result<Option<UserDefinedFunction>> {
        if let Some(udf) = self.definitions.read().get(name) {
            return Ok(udf.clone());
        }
        let udf = load(name)?;
        self.insert(name.to_owned(), udf.clone());
        Ok(udf)
    }

    pub(crate) fn is_udaf_script(&self, name: &str) -> bool {
        matches!(
            self.definitions.read().get(name),
            Some(Some(UserDefinedFunction {
                definition: UDFDefinition::UDAFScript(_),
                ..
            }))
        )
    }

    /// SELECT analysis starts with a name. When binding a call we already
    /// have its lowered body and can use it directly on a cache miss.
    pub(crate) fn aggregates(
        &self,
        name: &str,
        arena: &CoreExprArena<'_>,
        body: Option<CoreExprId>,
        dialect: Dialect,
        load: &mut Load<'_>,
    ) -> Result<bool> {
        let context = AnalysisContext {
            dialect,
            quoted_case_sensitive: arena.name_resolution_ctx.quoted_ident_case_sensitive,
            unquoted_case_sensitive: arena.name_resolution_ctx.unquoted_ident_case_sensitive,
            registry: std::ptr::from_ref(arena.aggregate_function_registry).addr(),
        };
        Ok(self
            .analyze(name, arena, body, context, load, 0)?
            .aggregates)
    }

    fn analyze(
        &self,
        name: &str,
        arena: &CoreExprArena<'_>,
        body: Option<CoreExprId>,
        context: AnalysisContext,
        load: &mut Load<'_>,
        depth: usize,
    ) -> Result<AggregateFacts> {
        if let Some(&(cached_context, facts)) = self.facts.read().get(name)
            && cached_context == context
            && depth + facts.height <= MAX_SQL_UDF_DEPTH + 1
        {
            return Ok(facts);
        }
        // A cached subtree may be too deep here. Walk it again to report
        // the offending call just as on a cold lookup. Never cache errors.
        let expr;
        let mut lowered;
        let (arena, root) = if let Some(root) = body {
            (arena, root)
        } else {
            let Some(udf) = self.get_or_load(name, load)? else {
                return Ok(AggregateFacts::default());
            };
            let text = match udf.definition {
                UDFDefinition::LambdaUDF(udf) => udf.definition,
                UDFDefinition::ScalarUDF(udf) => udf.definition,
                other => {
                    return Ok(AggregateFacts {
                        aggregates: other.is_aggregate(),
                        height: 0,
                    });
                }
            };
            if depth > MAX_SQL_UDF_DEPTH {
                return Err(ErrorCode::SemanticError(format!(
                    "SQL UDF nesting exceeds the maximum depth of {MAX_SQL_UDF_DEPTH} at `{name}`, the UDFs may call each other recursively"
                )));
            }
            expr = parse_sql_udf_body(&text, context.dialect)?;
            lowered = CoreExprArena::with_aggregate_function_registry(
                arena.ast_pool(),
                0,
                arena.aggregate_function_registry,
                &arena.name_resolution_ctx,
            );
            let root = lowered.lower_ast_expr(&expr)?;
            (&lowered, root)
        };
        let names = &arena.name_resolution_ctx;
        let mut aggregating = HashSet::new();
        let mut height = 1;
        for callee in arena.udf_call_names(root) {
            let callee = normalize_identifier(callee, names).name;
            let child = self.analyze(&callee, arena, None, context, load, depth + 1)?;
            height = height.max(1 + child.height);
            if child.aggregates {
                aggregating.insert(callee);
            }
        }
        let aggregates = arena.contains_grouping_aggregate(root, &UdafNames {
            names: &aggregating,
            name_resolution_ctx: names,
        });
        let facts = AggregateFacts { aggregates, height };
        self.facts.write().insert(name.to_owned(), (context, facts));
        Ok(facts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AstPool;
    use crate::NameResolutionContext;

    fn udf(name: &str, body: &str) -> UserDefinedFunction {
        UserDefinedFunction::create_lambda_udf(name, vec!["x".into()], body, "")
    }

    #[test]
    fn select_and_binding_share_nested_facts() -> Result<()> {
        let pool = AstPool::new();
        let names = NameResolutionContext::default();
        let dialect = Dialect::PostgreSQL;
        let arena = CoreExprArena::new(&pool, 0, &names);
        for (body, expected) in [("sum(x)", true), ("x + 1", false)] {
            let cache = UdfCache::default();
            let mut load = |name: &str| {
                Ok(Some(udf(name, match name {
                    "outer_fn" => "inner_fn(x)",
                    "inner_fn" => body,
                    _ => panic!("unexpected UDF: {name}"),
                })))
            };
            assert_eq!(
                cache.aggregates("outer_fn", &arena, None, dialect, &mut load)?,
                expected
            );
            assert_eq!(cache.facts.read()["inner_fn"].1.aggregates, expected);

            // Remove only the callee's fact. A second walk of the outer
            // definition would repopulate it, even with definitions cached.
            cache.facts.write().remove("inner_fn");
            let expr = parse_sql_udf_body("inner_fn(x)", dialect)?;
            let mut lowered = CoreExprArena::new(&pool, 0, &names);
            let root = lowered.lower_ast_expr(&expr)?;
            assert_eq!(
                cache.aggregates("outer_fn", &lowered, Some(root), dialect, &mut load)?,
                expected
            );
            assert!(!cache.facts.read().contains_key("inner_fn"));
        }
        Ok(())
    }

    #[test]
    fn aggregate_facts_follow_identifier_case() -> Result<()> {
        let pool = AstPool::new();
        let cache = UdfCache::default();
        let mut load = |name: &str| {
            Ok(Some(udf(name, match name {
                "outer_fn" => "Inner_Fn(x)",
                "inner_fn" => "sum(x)",
                "Inner_Fn" => "x + 1",
                _ => panic!("unexpected UDF: {name}"),
            })))
        };
        for sensitive in [false, true, false] {
            let names = NameResolutionContext {
                unquoted_ident_case_sensitive: sensitive,
                ..Default::default()
            };
            let arena = CoreExprArena::new(&pool, 0, &names);
            assert_eq!(
                cache.aggregates("outer_fn", &arena, None, Dialect::PostgreSQL, &mut load)?,
                !sensitive
            );
        }
        Ok(())
    }

    #[test]
    fn cached_callee_preserves_depth_limit() -> Result<()> {
        let pool = AstPool::new();
        let arena = CoreExprArena::new(&pool, 0, &NameResolutionContext::default());
        let cache = UdfCache::default();
        let mut load = |name: &str| {
            let index = name.strip_prefix("f_").unwrap().parse::<usize>().unwrap();
            let body = if index == 0 {
                "sum(x)".to_owned()
            } else {
                format!("f_{}(x)", index - 1)
            };
            Ok(Some(udf(name, &body)))
        };
        let check = |name: &str, load: &mut Load<'_>| {
            cache.aggregates(name, &arena, None, Dialect::PostgreSQL, load)
        };
        assert!(check(&format!("f_{MAX_SQL_UDF_DEPTH}"), &mut load)?);
        let err = check(&format!("f_{}", MAX_SQL_UDF_DEPTH + 1), &mut load).unwrap_err();
        assert!(err.message().contains("at `f_0`"));
        Ok(())
    }
}
