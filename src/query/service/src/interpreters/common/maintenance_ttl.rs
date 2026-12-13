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

use databend_common_catalog::plan::Filters;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::ScalarBinder;
use databend_common_sql::bind_table;
use databend_common_sql::materialize_ttl_predicate;
use databend_common_storages_fuse::operations::TtlDrop;
use databend_storages_common_table_meta::table::is_fuse_engine;
use log::warn;

use crate::physical_plans::create_push_down_filters;
use crate::sessions::TableContext;

/// The table TTL, bound once per COMPACT or RECLUSTER statement. Its cutoff is a
/// constant, so all rounds and nodes of the statement agree.
#[derive(Clone)]
pub(crate) struct MaintenanceTtl {
    /// The TTL definition the commit revalidates on retry.
    pub definition: String,
    /// The MATERIALIZE TTL predicate and its inverse.
    pub filters: Filters,
    /// What the predicate proves expired from statistics.
    pub drop: Arc<TtlDrop>,
    /// The schema the predicate was bound on.
    schema: TableSchemaRef,
}

impl MaintenanceTtl {
    /// Skip TTL when `enable_maintenance_ttl` is off or an explicit transaction
    /// defers the commit, which cannot revalidate the TTL. Only FUSE tables qualify,
    /// excluding materialized views, dynamic tables, temporary and transient tables,
    /// and column-oriented segments. An error only skips the TTL.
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
        let filters = create_push_down_filters(&func_ctx, &[scalar])?;
        let drop = Arc::new(TtlDrop::try_create(func_ctx, &filters, schema.clone())?);
        Ok(Some(Self {
            definition,
            filters,
            drop,
            schema,
        }))
    }

    /// Whether `tbl` still has the TTL and the schema this was bound on: MODIFY COLUMN
    /// can change the type of the TTL column and keep its definition.
    pub fn applies_to(&self, tbl: &dyn Table) -> bool {
        tbl.get_table_info().meta.ttl.as_deref() == Some(self.definition.as_str())
            && *tbl.schema() == *self.schema
    }
}
