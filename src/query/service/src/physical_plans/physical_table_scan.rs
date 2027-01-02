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

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::InternalColumn;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_catalog::plan::VirtualColumnInfo;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::columns::TransformAddInternalColumns;
use databend_common_sql::BaseTableColumn;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::DUMMY_TABLE_INDEX;
use databend_common_sql::DerivedColumn;
use databend_common_sql::IndexType;
use databend_common_sql::Metadata;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::TableInternalColumn;
use databend_common_sql::VirtualColumn;
use databend_common_sql::binder::INTERNAL_COLUMN_FACTORY;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::executor::table_read_plan::ToReadDataSourcePlan;
use databend_common_sql::plans::FunctionCall;
use databend_common_storages_fuse::FuseTable;
use rand::distributions::Bernoulli;
use rand::distributions::Distribution;
use rand::thread_rng;
use sha2::Digest;
use sha2::Sha256;

use crate::physical_plans::AddStreamColumn;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::format::TableScanFormatter;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableFactory;

fn should_use_distributed_block_meta_shuffle(
    enable_distributed_pruning: bool,
    enable_prune_pipeline: bool,
    is_multi_node: bool,
    partitions: &Partitions,
    is_fuse: bool,
) -> bool {
    enable_distributed_pruning
        && enable_prune_pipeline
        && is_multi_node
        && is_fuse
        && partitions.partitions_type() == PartInfoType::LazyLevel
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct TableScan {
    pub meta: PhysicalPlanMeta,
    pub scan_id: usize,
    pub name_mapping: BTreeMap<String, String>,
    pub source: Box<DataSourcePlan>,
    pub internal_column: Option<BTreeMap<FieldIndex, InternalColumn>>,

    pub table_index: Option<IndexType>,
    pub stat_info: Option<PlanStatsInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rewritten_stored_columns: Vec<String>,
}

#[typetag::serde]
impl IPhysicalPlan for TableScan {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    #[recursive::recursive]
    fn output_schema(&self) -> Result<DataSchemaRef> {
        Self::output_fields(self.source.schema(), &self.name_mapping).map(DataSchema::new_ref)
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(TableScanFormatter::create(self))
    }

    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        Some(&self.source)
    }

    fn get_all_data_source(&self, sources: &mut Vec<(u32, Box<DataSourcePlan>)>) {
        sources.push((self.get_id(), self.source.clone()));
    }

    fn set_pruning_stats(&mut self, stats: &mut HashMap<u32, PartStatistics>) {
        if let Some(stat) = stats.remove(&self.get_id()) {
            self.source.statistics = stat;
        }
    }

    fn is_warehouse_distributed_plan(&self) -> bool {
        self.source.parts.kind == PartitionsShuffleKind::BroadcastWarehouse
    }

    fn get_desc(&self) -> Result<String> {
        Ok(format!(
            "{}.{}",
            self.source.source_info.catalog_name(),
            self.source.source_info.desc()
        ))
    }

    fn get_labels(&self) -> Result<HashMap<String, Vec<String>>> {
        let mut labels = HashMap::from([
            (String::from("Full table name"), vec![format!(
                "{}.{}",
                self.source.source_info.catalog_name(),
                self.source.source_info.desc()
            )]),
            (
                format!(
                    "Columns ({} / {})",
                    self.output_schema()?.num_fields(),
                    std::cmp::max(
                        self.output_schema()?.num_fields(),
                        self.source.source_info.schema().num_fields(),
                    )
                ),
                self.name_mapping.keys().cloned().collect(),
            ),
            (String::from("Total partitions"), vec![
                self.source.statistics.partitions_total.to_string(),
            ]),
        ]);
        if !self.rewritten_stored_columns.is_empty() {
            labels.insert(
                String::from("Stored columns"),
                self.rewritten_stored_columns.clone(),
            );
        }
        Ok(labels)
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(TableScan {
            meta: self.meta.clone(),
            scan_id: self.scan_id,
            name_mapping: self.name_mapping.clone(),
            source: self.source.clone(),
            internal_column: self.internal_column.clone(),
            table_index: self.table_index,
            stat_info: self.stat_info.clone(),
            rewritten_stored_columns: self.rewritten_stored_columns.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if !self.rewritten_stored_columns.is_empty() {
            databend_common_sql::inc_stored_column_rewrite_scans();
        }
        let table = builder.ctx.build_table_from_source_plan(&self.source)?;
        builder.ctx.set_partitions(self.source.parts.clone())?;

        if builder.ctx.get_settings().get_enable_prune_pipeline()? {
            if let Some(prune_pipeline) = table.build_prune_pipeline(
                builder.ctx.clone(),
                &self.source,
                &mut builder.main_pipeline,
                self.get_id(),
            )? {
                builder.pipelines.push(prune_pipeline);
            }
        }

        table.read_data(
            builder.ctx.clone(),
            &self.source,
            &mut builder.main_pipeline,
            CachePolicy::DEFAULT,
        )?;

        build_scan_output_pipeline(
            builder,
            &self.source,
            &self.name_mapping,
            &self.internal_column,
        )
    }
}

pub(crate) fn build_scan_output_pipeline(
    builder: &mut PipelineBuilder,
    source: &DataSourcePlan,
    name_mapping: &BTreeMap<String, String>,
    internal_column: &Option<BTreeMap<FieldIndex, InternalColumn>>,
) -> Result<()> {
    let schema = source.schema();
    // Fill internal columns if needed.
    if let Some(internal_columns) = internal_column {
        builder.main_pipeline.add_transformer(|| {
            TransformAddInternalColumns::new(internal_columns.clone(), schema.clone())
        });
    }

    let mut projection = name_mapping
        .keys()
        .map(|name| schema.index_of(name.as_str()))
        .collect::<Result<Vec<usize>>>()?;
    projection.sort();

    // if projection is sequential, no need to add projection
    if projection != (0..schema.fields().len()).collect::<Vec<usize>>() {
        let ops = vec![BlockOperator::Project { projection }];
        let num_input_columns = schema.num_fields();
        builder.main_pipeline.add_transformer(|| {
            CompoundBlockOperator::new(ops.clone(), builder.func_ctx.clone(), num_input_columns)
        });
    }

    Ok(())
}

impl TableScan {
    fn new(
        scan_id: usize,
        name_mapping: BTreeMap<String, String>,
        source: Box<DataSourcePlan>,
        table_index: Option<IndexType>,
        stat_info: Option<PlanStatsInfo>,
        internal_column: Option<BTreeMap<FieldIndex, InternalColumn>>,
    ) -> Self {
        let name = match &source.source_info {
            DataSourceInfo::TableSource(_) => "TableScan".to_string(),
            DataSourceInfo::StageSource(_) => "StageScan".to_string(),
            DataSourceInfo::ParquetSource(_) => "ParquetScan".to_string(),
            DataSourceInfo::ResultScanSource(_) => "ResultScan".to_string(),
            DataSourceInfo::ORCSource(_) => "OrcScan".to_string(),
        };

        Self {
            meta: PhysicalPlanMeta::new(name),
            source,
            scan_id,
            name_mapping,
            table_index,
            stat_info,
            internal_column,
            rewritten_stored_columns: Vec::new(),
        }
    }

    pub fn create(
        scan_id: usize,
        name_mapping: BTreeMap<String, String>,
        source: Box<DataSourcePlan>,
        table_index: Option<IndexType>,
        stat_info: Option<PlanStatsInfo>,
        internal_column: Option<BTreeMap<FieldIndex, InternalColumn>>,
    ) -> PhysicalPlan {
        PhysicalPlan::new(Self::new(
            scan_id,
            name_mapping,
            source,
            table_index,
            stat_info,
            internal_column,
        ))
    }

    pub fn output_fields(
        schema: TableSchemaRef,
        name_mapping: &BTreeMap<String, String>,
    ) -> Result<Vec<DataField>> {
        let mut fields = Vec::with_capacity(name_mapping.len());
        let mut name_and_ids = name_mapping
            .iter()
            .map(|(name, id)| {
                let index = schema.index_of(name)?;
                Ok((name, id, index))
            })
            .collect::<Result<Vec<_>>>()?;
        // Make the order of output fields the same as their indexes in te table schema.
        name_and_ids.sort_by_key(|(_, _, index)| *index);

        for (name, id, _) in name_and_ids {
            let orig_field = schema.field_with_name(name)?;
            let data_type = DataType::from(orig_field.data_type());
            fields.push(DataField::new(id, data_type));
        }
        Ok(fields)
    }
}

pub(crate) struct PreparedTableScan {
    pub(crate) scan: databend_common_sql::plans::Scan,
    pub(crate) name_mapping: BTreeMap<String, String>,
    pub(crate) project_internal_columns: BTreeMap<FieldIndex, InternalColumn>,
    pub(crate) table: Arc<dyn databend_common_catalog::table::Table>,
    pub(crate) push_downs: PushDownInfo,
}

impl PhysicalPlanBuilder {
    pub(crate) fn prepare_table_scan(
        &self,
        scan: &databend_common_sql::plans::Scan,
        required: &ColumnSet,
        allow_lazy_mutation: bool,
    ) -> Result<PreparedTableScan> {
        // 1. Prune unused Columns.
        // Some table may not have any column,
        // e.g. `system.sync_crash_me`
        let scan = if scan.columns.is_empty() {
            scan.clone()
        } else {
            let mut columns = scan.columns.clone();

            let required_column_ids: Vec<_> = required.difference(&columns).cloned().collect();
            if !required_column_ids.is_empty() {
                // add virtual columns to table scan columns.
                let read_guard = self.metadata.read();
                let virtual_column_id_set = read_guard
                    .virtual_columns_by_table_index(scan.table_index)
                    .map(|column| column.index())
                    .collect::<HashSet<_>>();
                for required_column_id in required_column_ids {
                    if virtual_column_id_set.contains(&required_column_id) {
                        columns.insert(required_column_id);
                    }
                }
            }

            let mut prewhere = scan.prewhere.clone();
            let mut used: ColumnSet = required.intersection(&columns).cloned().collect();

            // Secure predicates reference columns that must survive pruning,
            // even if they are not in the query output. Without this, a policy
            // on tenant_id would fail when the query only selects id.
            if let Some(secure_preds) = &scan.secure_predicates {
                for pred in secure_preds {
                    pred.collect_used_columns(&mut used);
                }
            }

            let supported_lazy_materialize = {
                self.metadata
                    .read()
                    .table(scan.table_index)
                    .table()
                    .supported_lazy_materialize()
            };

            if allow_lazy_mutation && scan.is_lazy_table && supported_lazy_materialize {
                let lazy_columns = columns.difference(&used).cloned().collect();
                let mut metadata = self.metadata.write();
                metadata.set_table_lazy_columns(scan.table_index, lazy_columns);
                for column_index in used.iter() {
                    metadata.add_retained_column(*column_index);
                }
            }
            if let Some(ref mut pw) = prewhere {
                debug_assert!(
                    pw.prewhere_columns.is_subset(&columns),
                    "prewhere columns should be a subset of scan columns"
                );
                pw.output_columns = used.clone();
                // `prune_columns` is after `prewhere_optimize`,
                // so we need to add prewhere columns to scan columns.
                used = used.union(&pw.prewhere_columns).cloned().collect();
            }
            scan.prune_columns(used, prewhere)
        };

        // 2. Build physical plan projection & pushdown descriptors.
        let mut has_inner_column = false;
        let mut name_mapping = BTreeMap::new();
        let mut project_internal_columns: BTreeMap<FieldIndex, InternalColumn> = BTreeMap::new();
        let mut project_virtual_columns = BTreeMap::new();
        let metadata = self.metadata.read().clone();

        for index in scan.columns.iter() {
            if metadata.is_lazy_column(*index) {
                continue;
            }
            let column = metadata.column(*index);
            match column {
                ColumnEntry::BaseTableColumn(BaseTableColumn { path_indices, .. }) => {
                    if path_indices.is_some() {
                        has_inner_column = true;
                    }
                }
                ColumnEntry::InternalColumn(TableInternalColumn {
                    internal_column, ..
                }) => {
                    project_internal_columns.insert(index.as_usize(), internal_column.to_owned());
                }
                ColumnEntry::VirtualColumn(virtual_column) => {
                    project_virtual_columns.insert(*index, virtual_column.clone());
                }
                _ => {}
            }

            if let Some(prewhere) = &scan.prewhere {
                // if there is a prewhere optimization,
                // we can prune `PhysicalScan`'s output schema.
                if prewhere.output_columns.contains(index) {
                    name_mapping.insert(column.name(), index.to_string());
                }
            } else {
                name_mapping.insert(column.name(), index.to_string());
            }
        }

        if !name_mapping.contains_key(ROW_ID_COL_NAME) {
            let metadata = self.metadata.read();
            if let Some(index) = metadata.row_id_index_by_table_index(scan.table_index) {
                let internal_column = INTERNAL_COLUMN_FACTORY
                    .get_internal_column(ROW_ID_COL_NAME)
                    .unwrap();
                name_mapping.insert(ROW_ID_COL_NAME.to_string(), index.to_string());
                project_internal_columns.insert(index.as_usize(), internal_column);
            }
        }

        let table_entry = metadata.table(scan.table_index);
        let table = table_entry.table();

        let mut table_schema = table.schema_with_stream();
        if !project_internal_columns.is_empty() {
            let mut schema = table_schema.as_ref().clone();
            for internal_column in project_internal_columns.values() {
                schema.add_internal_field(
                    internal_column.column_name(),
                    internal_column.table_data_type(),
                    internal_column.column_id(),
                );
            }
            table_schema = Arc::new(schema);
        }

        let push_downs = self.push_downs(
            &scan,
            &table_schema,
            project_virtual_columns,
            has_inner_column,
        )?;

        Ok(PreparedTableScan {
            scan,
            name_mapping,
            project_internal_columns,
            table,
            push_downs,
        })
    }

    pub async fn build_table_scan(
        &mut self,
        scan: &databend_common_sql::plans::Scan,
        required: ColumnSet,
        stat_info: PlanStatsInfo,
    ) -> Result<PhysicalPlan> {
        let PreparedTableScan {
            scan,
            name_mapping,
            project_internal_columns,
            table,
            push_downs,
        } = self.prepare_table_scan(scan, &required, true)?;
        let metadata = self.metadata.read().clone();

        if !table.result_can_be_cached() {
            self.ctx.result_cache_state().set_cacheable(false);
        }

        // Generate secure cache key extra for Row Access Policy predicates.
        // Constant-fold so session-dependent functions (e.g. GETVARIABLE)
        // resolve to concrete values. Include scan.table_index so that two
        // scans on different tables with identical policy text produce
        // distinct cache-key extras.
        if scan
            .secure_predicates
            .as_ref()
            .is_some_and(|p| !p.is_empty())
        {
            let metadata = self.metadata.read().clone();
            let secure_preds = scan.secure_predicates.as_deref().unwrap_or_default();
            let mut serialized: Vec<String> = Vec::with_capacity(secure_preds.len());
            for pred in secure_preds {
                let expr =
                    pred.type_check_with_metadata(&metadata, &|col| Ok(col.column_name.clone()))?;
                let (folded, _) =
                    ConstantFolder::fold(Cow::Owned(expr), &self.func_ctx, &BUILTIN_FUNCTIONS);
                let remote = folded.as_remote_expr();
                serialized.push(serde_json::to_string(&remote).map_err(|e| {
                    ErrorCode::Internal(format!(
                        "Failed to serialize secure predicate for cache key: {}",
                        e
                    ))
                })?);
            }
            serialized.sort();
            let combined = format!("{}|{}", scan.table_index, serialized.join("|"));
            let hash = format!("{:x}", Sha256::digest(combined.as_bytes()));
            self.ctx
                .result_cache_state()
                .add_cache_key_extra(format!("secure:{}", hash));
        }

        let preloaded = match self.take_prefetched_scan(scan.scan_id, &scan.columns) {
            Some(res) => Some(res?),
            None => None,
        };
        let mut source = table
            .read_plan_with_partitions(
                self.ctx.clone(),
                Some(push_downs),
                if project_internal_columns.is_empty() {
                    None
                } else {
                    Some(project_internal_columns.clone())
                },
                scan.update_stream_columns,
                self.dry_run,
                preloaded,
            )
            .await?;
        if let Some(ref sample) = scan.sample
            && !table.use_own_sample_block()
        {
            if let Some(block_sample_value) = sample.block_level {
                if block_sample_value > 100.0 {
                    return Err(ErrorCode::SyntaxException(format!(
                        "Sample value should be less than or equal to 100, but got {}",
                        block_sample_value
                    )));
                }
                let probability = block_sample_value / 100.0;
                let original_parts = source.parts.partitions.len();
                let mut sample_parts = Vec::with_capacity(original_parts);
                let mut rng = thread_rng();
                let bernoulli = Bernoulli::new(probability).unwrap();
                for part in source.parts.partitions.iter() {
                    if bernoulli.sample(&mut rng) {
                        sample_parts.push(part.clone());
                    }
                }
                source.parts.partitions = sample_parts;
            }
        }
        source.table_index = scan.table_index;
        source.scan_id = scan.scan_id;
        let internal_column = if project_internal_columns.is_empty() {
            None
        } else {
            Some(project_internal_columns)
        };

        if scan.is_lazy_table
            || self
                .metadata
                .read()
                .row_id_index_by_table_index(scan.table_index)
                .is_some()
        {
            let mut metadata = self.metadata.write();
            metadata.set_table_source(scan.table_index, source.clone());
        }

        let use_distributed_block_meta_shuffle = should_use_distributed_block_meta_shuffle(
            self.ctx.get_settings().get_enable_distributed_pruning()?,
            self.ctx.get_settings().get_enable_prune_pipeline()?,
            !self.ctx.get_cluster().is_empty(),
            &source.parts,
            FuseTable::try_from_table(table.as_ref()).is_ok(),
        );

        if use_distributed_block_meta_shuffle {
            self.distributed_fuse_pruning_scans.insert(scan.scan_id);
        }

        let rewritten_stored_columns: Vec<String> = metadata
            .rewritten_stored_columns(scan.table_index)
            .map(|rewritten| {
                let mut used_cols = scan.columns.clone();
                if let Some(pw) = &scan.prewhere {
                    used_cols.extend(pw.prewhere_columns.iter().copied());
                }
                for pred in scan
                    .push_down_predicates
                    .iter()
                    .chain(scan.secure_predicates.iter())
                    .flatten()
                {
                    pred.collect_used_columns(&mut used_cols);
                }
                let mut names: Vec<String> = rewritten
                    .intersection(&used_cols)
                    .map(|sym| metadata.column(*sym).name())
                    .collect();
                names.sort();
                names.dedup();
                names
            })
            .unwrap_or_default();

        let mut table_scan = TableScan::new(
            scan.scan_id,
            name_mapping,
            Box::new(source),
            Some(scan.table_index),
            Some(stat_info.clone()),
            internal_column,
        );
        table_scan.rewritten_stored_columns = rewritten_stored_columns;
        let mut plan = PhysicalPlan::new(table_scan);

        // Update stream columns if needed.
        if scan.update_stream_columns {
            plan = AddStreamColumn::create(
                &self.metadata,
                plan,
                scan.table_index,
                table.get_table_info().ident.seq,
            )?;
        }

        if let Some(secure_preds) = &scan.secure_predicates {
            if !secure_preds.is_empty() && scan.has_secure_predicates_not_applied_by_prewhere() {
                let input_schema = plan.output_schema()?;
                let retained = self.metadata.read().get_retained_column().clone();
                let mut projections = BTreeSet::new();
                for col in required.union(&retained) {
                    if let Some((index, _)) = input_schema.column_with_name(&col.to_string()) {
                        projections.insert(index);
                    }
                }
                let predicates = secure_preds
                    .iter()
                    .map(|scalar| {
                        let expr = scalar.type_check_with_metadata(&metadata, &|col| {
                            input_schema.index_of(&col.index.to_string())
                        })?;
                        let expr = cast_expr_to_non_null_boolean(expr)?;
                        let (expr, _) = ConstantFolder::fold(
                            Cow::Owned(expr),
                            &self.func_ctx,
                            &BUILTIN_FUNCTIONS,
                        );
                        Ok(expr.as_remote_expr())
                    })
                    .collect::<Result<Vec<_>>>()?;

                // After constant folding, skip the Filter if all predicates
                // folded to constant true (e.g. current_role() matched).
                let all_true = predicates.iter().all(|p| {
                    matches!(
                        p,
                        RemoteExpr::Constant { scalar, .. }
                            if scalar == &databend_common_expression::Scalar::Boolean(true)
                    )
                });
                if !all_true {
                    plan = super::scan_read_hints::apply_fuse_scan_read_hints(
                        plan,
                        &predicates,
                        &projections,
                        false,
                    );
                    plan = PhysicalPlan::new(crate::physical_plans::Filter {
                        meta: PhysicalPlanMeta::new("Filter"),
                        projections,
                        input: plan,
                        predicates,
                        stat_info: Some(stat_info.clone()),
                        is_secure: true,
                    });
                }
            }
        }

        Ok(plan)
    }

    pub async fn build_dummy_table_scan(
        &mut self,
        dummy_scan: &databend_common_sql::plans::DummyTableScan,
    ) -> Result<PhysicalPlan> {
        let catalogs = CatalogManager::instance();
        let table = catalogs
            .get_default_catalog(self.ctx.session_state()?)?
            .get_table(&self.ctx.get_tenant(), "system", "one")
            .await?;

        // Add cache invalidation keys for DummyTableScan's source tables.
        //
        // When DummyTableScan is created by optimizations like count(*) folding, we need to
        // track which tables the result depends on for proper cache invalidation.
        //
        // Example problem without this fix:
        //   SELECT * FROM t1 WHERE a > (SELECT COUNT(*) FROM t2)
        //
        //   1. t1 has data, t2 is empty:
        //      - t1 (TableScan) adds t1's partition SHA
        //      - t2 (DummyTableScan, empty table) adds nothing if we skip empty tables
        //      - Cache writes: partitions_shas = [t1_sha]
        //   2. After inserting data into t2:
        //      - Cache check: [t1_sha] == [t1_sha] → cache hit → WRONG result!
        //
        // Solution: For FuseTables, use snapshot_location as the cache invalidation key.
        //
        // Why snapshot_location instead of partition SHA256?
        // - Simpler: No need to call read_partitions() (async I/O) and compute SHA
        // - Equivalent semantics: Any mutation (INSERT, UPDATE, DELETE, COMPACT, RECLUSTER)
        //   creates a new snapshot, so snapshot_location uniquely identifies table state
        // - snapshot_loc() is synchronous (reads from table metadata, no storage I/O)
        //   vs read_table_snapshot() which would need to fetch and deserialize the snapshot file
        self.register_folded_source_tables(&dummy_scan.source_table_indexes)?;

        let source = table
            .read_plan(self.ctx.clone(), None, None, false, self.dry_run)
            .await?;

        Ok(TableScan::create(
            DUMMY_TABLE_INDEX,
            BTreeMap::from([("dummy".to_string(), Symbol::DUMMY_COLUMN.to_string())]),
            Box::new(source),
            Some(DUMMY_TABLE_INDEX),
            Some(PlanStatsInfo {
                estimated_rows: 1.0,
            }),
            None,
        ))
    }

    pub(crate) fn register_folded_source_tables(&self, indexes: &[IndexType]) -> Result<()> {
        if indexes.is_empty() || !self.ctx.get_settings().get_enable_query_result_cache()? {
            return Ok(());
        }
        let metadata = self.metadata.read();
        for &idx in indexes {
            let source_table = metadata.table(idx).table();
            if !source_table.result_can_be_cached() {
                self.ctx.result_cache_state().set_cacheable(false);
                break;
            }
            if let Ok(fuse_table) = FuseTable::try_from_table(source_table.as_ref()) {
                self.ctx
                    .result_cache_state()
                    .add_partitions_sha(fuse_table.query_result_cache_id());
            } else {
                self.ctx.result_cache_state().set_cacheable(false);
                break;
            }
        }
        Ok(())
    }

    fn push_downs(
        &self,
        scan: &databend_common_sql::plans::Scan,
        table_schema: &TableSchema,
        virtual_columns: BTreeMap<Symbol, VirtualColumn>,
        has_inner_column: bool,
    ) -> Result<PushDownInfo> {
        let metadata = self.metadata.read().clone();
        let projection = Self::build_projection(
            &metadata,
            table_schema,
            scan.columns.iter(),
            has_inner_column,
            // for projection, we need to ignore read data from internal column,
            // or else in read_partition when search internal column from table schema will core.
            true,
            true,
        );
        let has_virtual_column = !virtual_columns.is_empty();

        let output_columns = if has_virtual_column {
            Some(Self::build_projection(
                &metadata,
                table_schema,
                scan.columns.iter(),
                has_inner_column,
                true,
                false,
            ))
        } else {
            None
        };

        let user_predicates = scan.push_down_predicates.as_deref().unwrap_or_default();
        let secure_predicates = scan.secure_predicates.as_deref().unwrap_or_default();

        let (secure_filters, secure_is_deterministic) = if secure_predicates.is_empty() {
            (None, true)
        } else {
            let preds = secure_predicates.iter().collect::<Vec<_>>();
            self.create_scan_push_down_filters(&metadata, &preds)?
        };
        let (user_filters, user_is_deterministic) = if user_predicates.is_empty() {
            (None, true)
        } else {
            let preds = user_predicates.iter().collect::<Vec<_>>();
            self.create_scan_push_down_filters(&metadata, &preds)?
        };
        let is_deterministic = user_is_deterministic && secure_is_deterministic;

        let prewhere_info = scan
            .prewhere
            .as_ref()
            .map(|prewhere| -> Result<PrewhereInfo> {
                let remain_columns = scan
                    .columns
                    .difference(&prewhere.prewhere_columns)
                    .copied()
                    .collect::<HashSet<Symbol>>();

                let output_columns = Self::build_projection(
                    &metadata,
                    table_schema,
                    prewhere.output_columns.iter(),
                    has_inner_column,
                    true,
                    false,
                );
                let prewhere_columns = Self::build_projection(
                    &metadata,
                    table_schema,
                    prewhere.prewhere_columns.iter(),
                    has_inner_column,
                    true,
                    true,
                );
                let remain_columns = Self::build_projection(
                    &metadata,
                    table_schema,
                    remain_columns.iter(),
                    has_inner_column,
                    true,
                    true,
                );

                let mut predicates = prewhere.predicates.iter().cloned();
                let first = predicates
                    .next()
                    .expect("there should be at least one predicate in prewhere");
                let predicate = predicates.try_fold(first, |lhs, rhs| -> Result<ScalarExpr> {
                    Ok(FunctionCall::new(None, "and_filters", vec![], vec![lhs, rhs])?.into())
                })?;

                let filter = cast_expr_to_non_null_boolean(
                    predicate
                        .type_check_with_metadata(&metadata, &|col| Ok(col.column_name.clone()))?,
                )?;
                let (filter, _) =
                    ConstantFolder::fold(Cow::Owned(filter), &self.func_ctx, &BUILTIN_FUNCTIONS);
                let filter = filter.as_remote_expr();
                let virtual_column_ids =
                    self.build_prewhere_virtual_column_ids(&prewhere.prewhere_columns);

                Ok::<PrewhereInfo, ErrorCode>(PrewhereInfo {
                    output_columns,
                    prewhere_columns,
                    remain_columns,
                    filter,
                    virtual_column_ids,
                })
            })
            .transpose()?;

        let order_by = scan.order_by.clone().map(|items| {
            items
                .into_iter()
                .filter_map(|item| {
                    let metadata = self.metadata.read();
                    let column = metadata.column(item.index);
                    let (name, data_type) = match column {
                        ColumnEntry::BaseTableColumn(BaseTableColumn {
                            column_name,
                            data_type,
                            ..
                        }) => (column_name.clone(), DataType::from(data_type)),
                        ColumnEntry::InternalColumn(TableInternalColumn {
                            internal_column,
                            ..
                        }) => (
                            internal_column.column_name().to_owned(),
                            internal_column.data_type(),
                        ),
                        ColumnEntry::VirtualColumn(VirtualColumn {
                            column_name,
                            data_type,
                            ..
                        }) => (column_name.clone(), DataType::from(data_type)),
                        ColumnEntry::DerivedColumn(_) => return None,
                    };

                    // sort item is already a column
                    let scalar = RemoteExpr::ColumnRef {
                        span: None,
                        id: name.clone(),
                        data_type,
                        display_name: name,
                    };

                    Some((scalar, item.asc, item.nulls_first))
                })
                .collect::<Vec<_>>()
        });

        let order_by = order_by.unwrap_or_default();
        let mut limit = scan.limit;
        if let Some(scan_order_by) = &scan.order_by {
            // If some order by columns can't be pushed down, then the limit can't be pushed down either,
            // as this may cause some blocks are pruned by the limit pruner.
            if scan_order_by.len() != order_by.len() {
                limit = None;
            }
        }

        let virtual_column = self.build_virtual_column(
            virtual_columns,
            table_schema,
            output_columns.as_ref().unwrap_or(&projection),
            prewhere_info.as_ref(),
        )?;

        let mut runtime_filter_probe_columns = BTreeSet::new();
        if !scan.runtime_filters.is_empty()
            && self.ctx.get_settings().get_enable_join_runtime_filter()?
            && self.ctx.get_settings().get_enable_prune_pipeline()?
            && self
                .ctx
                .get_settings()
                .get_inlist_runtime_filter_threshold()?
                > 0
        {
            let table = metadata.table(scan.table_index).table();
            let indexes = &table.get_table_info().meta.indexes;
            for filter in &scan.runtime_filters {
                for symbol in filter.probe_key.used_columns() {
                    if let ColumnEntry::BaseTableColumn(column) = metadata.column(symbol)
                        && column.path_indices.is_none()
                        && indexes.values().any(|index| {
                            index.index_type
                                == databend_common_meta_app::schema::TableIndexType::Secondary
                                && index.column_ids.as_slice() == [column.column_id]
                        })
                    {
                        runtime_filter_probe_columns.insert(column.column_id);
                    }
                }
            }
        }
        Ok(PushDownInfo {
            projection: Some(projection),
            output_columns,
            filters: user_filters,
            is_deterministic,
            prewhere: prewhere_info,
            limit,
            order_by,
            virtual_column,
            lazy_materialization: !metadata.lazy_columns().is_empty(),
            change_type: scan.change_type.clone(),
            inverted_index: scan.inverted_index.clone(),
            vector_index: scan.vector_index.clone(),
            sample: scan.sample.clone(),
            read_partitions_pruning_mode: Default::default(),
            secure_filters,
            // Set by the plan above the scan, see `EvalScalar`.
            length_only_columns: vec![],
            runtime_filter_probe_columns: runtime_filter_probe_columns.into_iter().collect(),
        })
    }

    fn create_scan_push_down_filters(
        &self,
        metadata: &Metadata,
        predicates: &[&ScalarExpr],
    ) -> Result<(Option<Filters>, bool)> {
        if predicates.is_empty() {
            return Ok((None, true));
        }

        let predicates = predicates
            .iter()
            .map(|p| p.type_check_with_metadata(metadata, &|col| Ok(col.column_name.clone())))
            .collect::<Result<Vec<_>>>()?;

        let expr = predicates
            .into_iter()
            .try_reduce(|lhs, rhs| local_fn!("and_filters").call(vec![lhs, rhs]))?
            .unwrap();

        let expr = cast_expr_to_non_null_boolean(expr)?;
        let (expr, _) = ConstantFolder::fold(Cow::Owned(expr), &self.func_ctx, &BUILTIN_FUNCTIONS);
        let expr = expr.into_owned();

        let is_deterministic = expr.is_deterministic(&BUILTIN_FUNCTIONS);
        let inverted_filter = local_fn!("not").call(vec![expr.clone()])?;

        Ok((
            Some(Filters {
                filter: expr.as_remote_expr(),
                inverted_filter: inverted_filter.as_remote_expr(),
            }),
            is_deterministic,
        ))
    }

    fn build_prewhere_virtual_column_ids(&self, indices: &ColumnSet) -> Option<Vec<u32>> {
        let mut virtual_column_ids = Vec::new();
        for index in indices.iter() {
            if let ColumnEntry::VirtualColumn(virtual_column) = self.metadata.read().column(*index)
            {
                virtual_column_ids.push(virtual_column.query_column_id);
            }
        }
        if !virtual_column_ids.is_empty() {
            Some(virtual_column_ids)
        } else {
            None
        }
    }

    fn build_virtual_column(
        &self,
        virtual_columns: BTreeMap<Symbol, VirtualColumn>,
        table_schema: &TableSchema,
        output_columns: &Projection,
        prewhere_info: Option<&PrewhereInfo>,
    ) -> Result<Option<VirtualColumnInfo>> {
        if virtual_columns.is_empty() {
            return Ok(None);
        }
        let mut source_column_ids = HashSet::new();
        let mut virtual_column_fields = Vec::with_capacity(virtual_columns.len());

        for (_, virtual_column) in virtual_columns.into_iter() {
            source_column_ids.insert(virtual_column.source_column_id);
            let virtual_column_field = VirtualColumnField {
                source_column_id: virtual_column.source_column_id,
                source_name: virtual_column.source_column_name.clone(),
                query_column_id: virtual_column.query_column_id,
                name: virtual_column.column_name.clone(),
                key_paths: virtual_column.key_paths.clone(),
                data_type: Box::new(virtual_column.data_type.clone()),
                is_try: virtual_column.is_try,
                null_only: false,
            };
            virtual_column_fields.push(virtual_column_field);
        }

        // A source column can be skipped only when the scan does not need its own
        // values: it is neither an output column nor used by prewhere. This is a
        // query-level property, so compute it once here instead of per block.
        // The read output schema follows the same rule as `read_plan`: prewhere
        // output columns take precedence over scan output columns.
        let output_schema = match prewhere_info {
            Some(prewhere) => prewhere.output_columns.project_schema(table_schema),
            None => output_columns.project_schema(table_schema),
        };
        let prewhere_schema =
            prewhere_info.map(|prewhere| prewhere.prewhere_columns.project_schema(table_schema));
        let ignorable_source_column_ids = source_column_ids
            .iter()
            .copied()
            .filter(|column_id| {
                output_schema.is_column_deleted(*column_id)
                    && prewhere_schema
                        .as_ref()
                        .is_none_or(|schema| schema.is_column_deleted(*column_id))
            })
            .collect();

        let virtual_column_info = VirtualColumnInfo {
            source_column_ids,
            ignorable_source_column_ids,
            virtual_column_fields,
        };
        Ok(Some(virtual_column_info))
    }

    pub fn build_projection<'a>(
        metadata: &Metadata,
        schema: &TableSchema,
        columns: impl Iterator<Item = &'a Symbol>,
        has_inner_column: bool,
        ignore_internal_column: bool,
        add_virtual_source_column: bool,
    ) -> Projection {
        if !has_inner_column {
            let mut col_indices = Vec::new();
            let mut virtual_col_indices = HashSet::new();
            for index in columns {
                let name = match metadata.column(*index) {
                    ColumnEntry::BaseTableColumn(BaseTableColumn { column_name, .. }) => {
                        column_name
                    }
                    ColumnEntry::DerivedColumn(DerivedColumn { alias, .. }) => alias,
                    ColumnEntry::InternalColumn(TableInternalColumn {
                        internal_column, ..
                    }) => {
                        if ignore_internal_column {
                            continue;
                        }
                        internal_column.column_name()
                    }
                    ColumnEntry::VirtualColumn(VirtualColumn {
                        source_column_name, ..
                    }) => {
                        if add_virtual_source_column {
                            virtual_col_indices
                                .insert(schema.index_of(source_column_name).unwrap());
                        }
                        continue;
                    }
                };
                col_indices.push(schema.index_of(name).unwrap());
            }
            if !virtual_col_indices.is_empty() {
                for index in virtual_col_indices {
                    if !col_indices.contains(&index) {
                        col_indices.push(index);
                    }
                }
            }
            col_indices.sort();
            Projection::Columns(col_indices)
        } else {
            let mut col_indices = BTreeMap::new();
            for index in columns {
                let column = metadata.column(*index);
                match column {
                    ColumnEntry::BaseTableColumn(BaseTableColumn {
                        column_name,
                        path_indices,
                        ..
                    }) => match path_indices {
                        Some(path_indices) => {
                            col_indices.insert(column.index().as_usize(), path_indices.to_vec());
                        }
                        None => {
                            let idx = schema.index_of(column_name).unwrap();
                            col_indices.insert(column.index().as_usize(), vec![idx]);
                        }
                    },
                    ColumnEntry::DerivedColumn(DerivedColumn { alias, .. }) => {
                        let idx = schema.index_of(alias).unwrap();
                        col_indices.insert(column.index().as_usize(), vec![idx]);
                    }
                    ColumnEntry::InternalColumn(TableInternalColumn { column_index, .. }) => {
                        if !ignore_internal_column {
                            col_indices
                                .insert(column_index.as_usize(), vec![column_index.as_usize()]);
                        }
                    }
                    ColumnEntry::VirtualColumn(VirtualColumn {
                        source_column_name, ..
                    }) => {
                        if add_virtual_source_column {
                            let idx = schema.index_of(source_column_name).unwrap();
                            col_indices.insert(idx, vec![idx]);
                        }
                    }
                }
            }
            Projection::InnerColumns(col_indices)
        }
    }
}
