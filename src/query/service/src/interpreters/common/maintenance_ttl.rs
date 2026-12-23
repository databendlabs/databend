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

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::RemoteExpr;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::ScalarBinder;
use databend_common_sql::TtlBinding;
use databend_common_sql::bind_table;
use databend_common_sql::materialize_ttl_predicate;
use databend_common_storages_fuse::operations::TtlDrop;
use databend_storages_common_table_meta::table::is_fuse_engine;
use log::warn;

use crate::physical_plans::combine_mutation_predicates;
use crate::sessions::TableContext;

/// The table TTL, bound once per COMPACT or RECLUSTER statement. Its cutoff is a
/// constant, so all rounds and nodes of the statement agree.
pub(crate) struct MaintenanceTtl {
    pub binding: TtlBinding,
    pub predicate: RemoteExpr<String>,
    pub drop: Arc<TtlDrop>,
}

impl MaintenanceTtl {
    /// TTL is best-effort during maintenance. Explicit transactions defer
    /// commit and cannot revalidate the binding. Temporary and transient tables
    /// cannot define a TTL.
    pub fn bind(ctx: &Arc<dyn TableContext>, tbl: &Arc<dyn Table>) -> Option<Self> {
        match Self::try_bind(ctx, tbl) {
            Ok(ttl) => ttl,
            Err(e) => {
                warn!(
                    "skip TTL in maintenance of table {}: {e}",
                    tbl.get_table_info().desc
                );
                None
            }
        }
    }

    fn try_bind(ctx: &Arc<dyn TableContext>, tbl: &Arc<dyn Table>) -> Result<Option<Self>> {
        let table_info = tbl.get_table_info();
        let Some(definition) = table_info.meta.ttl.clone() else {
            return Ok(None);
        };
        if !ctx.get_settings().get_enable_maintenance_ttl()?
            || ctx.txn_mgr().lock().is_active()
            || !is_fuse_engine(tbl.engine())
            || tbl.is_temp()
            || table_info.meta.options.contains_key("TRANSIENT")
            || tbl.is_column_oriented()
        {
            return Ok(None);
        }

        let schema = tbl.schema();
        let predicate = materialize_ttl_predicate(ctx.clone(), &schema, &definition)?;
        let (mut bind_context, metadata) = bind_table(tbl.clone())?;
        // As MATERIALIZE TTL does: keep the case of the stored names, and judge the
        // stored values, not the masked ones.
        let names = NameResolutionContext::preserve_identifier_case();
        let mut binder = ScalarBinder::new(&mut bind_context, ctx.clone(), &names, metadata, &[]);
        binder.without_masking_policy();
        let (scalar, _) = binder.bind(&predicate)?;
        let func_ctx = ctx.get_function_context()?;
        let expr = scalar.as_expr_with(&|col| col.column_name.clone())?;
        let predicate = combine_mutation_predicates(&func_ctx, [expr])?.as_remote_expr();
        let drop = Arc::new(TtlDrop::try_create(func_ctx, &predicate, schema)?);
        Ok(Some(Self {
            binding: TtlBinding::new(table_info, definition),
            predicate,
            drop,
        }))
    }
}
