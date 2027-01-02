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

use chrono::Duration;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::number::NumberScalar;
use databend_common_sql::ColumnBindingBuilder;
use databend_common_sql::Planner;
use databend_common_sql::Symbol;
use databend_common_sql::Visibility;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_query::interpreters::InterpreterFactory;
use databend_query::interpreters::build_insert_select_physical_plan;
use databend_query::physical_plans::ConstantTableScan;
use databend_query::physical_plans::DistributedInsertSelect;
use databend_query::physical_plans::Exchange;
use databend_query::physical_plans::PhysicalPlan;
use databend_query::physical_plans::PhysicalPlanCast;
use databend_query::physical_plans::PhysicalPlanMeta;
use databend_query::physical_plans::TableWritePrepare;
use databend_query::physical_plans::TableWriteRoute;
use databend_query::sessions::TableContextProgress;
use databend_query::sessions::TableContextSettings;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use databend_query::test_kits::execute_pipeline;
use databend_query::test_kits::execute_query;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use futures::TryStreamExt;
use paimon::Catalog;
use paimon::catalog::Identifier;
use paimon::spec::DataType as PaimonDataType;
use paimon::spec::IntType;
use paimon::spec::Schema;
use paimon::spec::VarCharType;

use crate::storages::paimon::TestWarehouse;
use crate::storages::paimon::databend_table;
use crate::storages::paimon::filesystem_catalog;
use crate::storages::paimon::mark_dir;

async fn setup_tables(warehouse: &str) -> (Identifier, Identifier) {
    let catalog = filesystem_catalog(warehouse);
    catalog
        .create_database("db", false, HashMap::new())
        .await
        .expect("create db");
    mark_dir(warehouse, "db.db").await;

    let pk_schema = Schema::builder()
        .column("part", PaimonDataType::Int(IntType::new()))
        .column("id", PaimonDataType::Int(IntType::new()))
        .column("name", PaimonDataType::VarChar(VarCharType::string_type()))
        .partition_keys(["part"])
        .primary_key(["part", "id"])
        .option("bucket", "4")
        .build()
        .expect("pk schema");
    let pk_id = Identifier::new("db", "pk_part_t");
    catalog
        .create_table(&pk_id, pk_schema, false)
        .await
        .expect("create pk part table");
    mark_dir(warehouse, &format!("db.db/{}", pk_id.object())).await;

    let append_schema = Schema::builder()
        .column("id", PaimonDataType::Int(IntType::new()))
        .column("name", PaimonDataType::VarChar(VarCharType::string_type()))
        .build()
        .expect("append schema");
    let append_id = Identifier::new("db", "append_t");
    catalog
        .create_table(&append_id, append_schema, false)
        .await
        .expect("create append table");
    mark_dir(warehouse, &format!("db.db/{}", append_id.object())).await;

    (pk_id, append_id)
}

fn dummy_select_plan(num_fields: usize) -> (PhysicalPlan, Vec<databend_common_sql::ColumnBinding>) {
    let fields: Vec<_> = (0..num_fields)
        .map(|i| DataField::new(&i.to_string(), DataType::Number(NumberDataType::Int32)))
        .collect();
    // Last field may be String for name columns — keep Int32 for plan-structure test.
    let output_schema = DataSchemaRefExt::create(fields);
    let bindings = (0..num_fields)
        .map(|i| {
            ColumnBindingBuilder::new(
                format!("c{i}"),
                Symbol::from_field_index(i),
                Box::new(DataType::Number(NumberDataType::Int32)),
                Visibility::Visible,
            )
            .build()
        })
        .collect();
    let plan = PhysicalPlan::new(ConstantTableScan {
        values: vec![],
        num_rows: 0,
        output_schema,
        meta: PhysicalPlanMeta::new("ConstantTableScan"),
    });
    (plan, bindings)
}

fn format_plan(plan: &PhysicalPlan) -> String {
    // Debug includes node names and FragmentKind::GlobalShuffle without requiring
    // a fully populated planner Metadata (Exchange pretty-format needs column entries).
    format!("{plan:?}")
}

fn wrap_with_merge_exchange(input: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::new(Exchange {
        input,
        kind: FragmentKind::Merge,
        keys: vec![],
        allow_adjust_parallelism: true,
        ignore_exchange: false,
        meta: PhysicalPlanMeta::new("Exchange"),
    })
}

fn wrap_with_global_shuffle(input: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::new(Exchange {
        input,
        kind: FragmentKind::GlobalShuffle,
        keys: vec![RemoteExpr::ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: "partition_key".to_string(),
        }],
        allow_adjust_parallelism: true,
        ignore_exchange: false,
        meta: PhysicalPlanMeta::new("Exchange"),
    })
}

fn assert_pk_write_route_shape(plan: &PhysicalPlan) {
    let plan_text = format_plan(plan);
    assert!(
        plan_text.contains("TableWriteRoute"),
        "routed plan missing TableWriteRoute:\n{plan_text}"
    );
    assert!(
        plan_text.contains("GlobalShuffle"),
        "routed plan missing GlobalShuffle:\n{plan_text}"
    );
    assert!(
        plan_text.contains("Merge"),
        "routed plan missing Merge Exchange for commit gather:\n{plan_text}"
    );
    assert!(
        plan_text.contains("DistributedInsertSelect"),
        "routed plan missing DistributedInsertSelect:\n{plan_text}"
    );

    // Merge → DistributedInsertSelect → GlobalShuffle → TableWriteRoute
    let outer =
        Exchange::from_physical_plan(plan).expect("routed plan must start with Merge Exchange");
    assert_eq!(outer.kind, FragmentKind::Merge);
    let insert = DistributedInsertSelect::from_physical_plan(&outer.input)
        .expect("Merge must wrap DistributedInsertSelect");
    let shuffle = Exchange::from_physical_plan(&insert.input)
        .expect("insert input must be GlobalShuffle Exchange");
    assert_eq!(shuffle.kind, FragmentKind::GlobalShuffle);
    assert!(
        !shuffle.allow_adjust_parallelism,
        "GlobalShuffle must keep allow_adjust_parallelism=false"
    );
    let route = TableWriteRoute::from_physical_plan(&shuffle.input)
        .expect("GlobalShuffle must wrap TableWriteRoute");
    assert!(
        TableWritePrepare::from_physical_plan(&route.input).is_some(),
        "route input must be cast/fill/reorder prepared"
    );
    assert!(
        insert.input_prepared,
        "insert must not prepare routed data again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_paimon_write_route_plan() -> databend_common_exception::Result<()> {
    let warehouse = TestWarehouse::new();
    let (pk_id, append_id) = setup_tables(&warehouse.warehouse).await;

    // Local / VALUES path: no top Merge on select → synthesize outer Merge.
    let pk_table = databend_table(&warehouse.warehouse, &pk_id).await;
    let (pk_select, pk_bindings) = dummy_select_plan(3);
    let pk_schema = pk_select.output_schema()?;
    let pk_plan = build_insert_select_physical_plan(
        pk_select,
        pk_schema.clone(),
        pk_bindings,
        pk_schema,
        pk_table,
        false,
        false,
        TableMetaTimestamps::new(None, Duration::hours(1)),
        true,
    )?;
    assert_pk_write_route_shape(&pk_plan);

    // A single node keeps the local GlobalShuffle but must not synthesize a
    // self Merge, because the dataflow diagram intentionally has no self edge.
    let pk_table = databend_table(&warehouse.warehouse, &pk_id).await;
    let (pk_select, pk_bindings) = dummy_select_plan(3);
    let pk_schema = pk_select.output_schema()?;
    let local_pk_plan = build_insert_select_physical_plan(
        pk_select,
        pk_schema.clone(),
        pk_bindings,
        pk_schema,
        pk_table.clone(),
        false,
        false,
        TableMetaTimestamps::new(None, Duration::hours(1)),
        false,
    )?;
    let local_insert = DistributedInsertSelect::from_physical_plan(&local_pk_plan)
        .expect("single-node PK plan must start with DistributedInsertSelect");
    assert!(
        Exchange::from_physical_plan(&local_insert.input)
            .is_some_and(|e| e.kind == FragmentKind::GlobalShuffle),
        "single-node PK insert must retain local GlobalShuffle"
    );

    let append_table = databend_table(&warehouse.warehouse, &append_id).await;
    let (append_select, append_bindings) = dummy_select_plan(2);
    let append_schema = append_select.output_schema()?;
    let append_plan = build_insert_select_physical_plan(
        append_select,
        append_schema.clone(),
        append_bindings,
        append_schema,
        append_table.clone(),
        false,
        false,
        TableMetaTimestamps::new(None, Duration::hours(1)),
        true,
    )?;
    let append_text = format_plan(&append_plan);
    assert!(
        !append_text.contains("TableWriteRoute"),
        "append plan must not contain TableWriteRoute:\n{append_text}"
    );
    assert!(
        append_text.contains("DistributedInsertSelect"),
        "append plan missing DistributedInsertSelect:\n{append_text}"
    );

    // Fixed-bucket PK Paimon also routes COPY INTO across both cluster and single-node,
    // while append-only Paimon COPY INTO stays unrouted.
    let make_paimon_copy = |tbl: &std::sync::Arc<dyn databend_common_catalog::table::Table>| {
        let arity = tbl.schema().num_fields();
        let (src, bindings) = dummy_select_plan(arity);
        let schema = std::sync::Arc::new(databend_common_expression::DataSchema::from(
            &tbl.schema().remove_virtual_computed_fields(),
        ));
        databend_query::physical_plans::CopyIntoTable {
            meta: PhysicalPlanMeta::new("CopyIntoTable"),
            required_values_schema: schema.clone(),
            values_consts: Vec::new(),
            required_source_schema: schema,
            write_mode: databend_common_sql::plans::CopyIntoTableMode::Copy,
            validation_mode: databend_common_sql::plans::ValidationMode::None,
            stage_table_info: databend_common_catalog::plan::StageTableInfo::default(),
            table_info: tbl.get_table_info().clone(),
            project_columns: Some(bindings),
            source: databend_query::physical_plans::CopyIntoTableSource::Query(src),
            is_transform: true,
            prepare_only: false,
            table_meta_timestamps: TableMetaTimestamps::new(None, Duration::hours(1)),
        }
    };
    let mut pk_copy_cluster = databend_query::interpreters::wrap_copy_into_table_write_route(
        make_paimon_copy(&pk_table),
        pk_table.clone(),
        true,
        true,
    )?;
    pk_copy_cluster.adjust_plan_id(&mut 0);
    assert!(format_plan(&pk_copy_cluster).contains("TableWriteRoute"));
    assert_eq!(
        Exchange::from_physical_plan(&pk_copy_cluster).map(|e| e.kind.clone()),
        Some(FragmentKind::Merge)
    );

    let fixture = TestFixture::setup().await?;
    let cluster_ctx = fixture
        .new_query_ctx_with_cluster(
            databend_query::test_kits::ClusterDescriptor::new()
                .with_node("node1", "")
                .with_node("node2", "")
                .with_local_id("node1"),
        )
        .await?;

    // With `enable_distributed_copy_into = 1` on a 2-node cluster, every advertised
    // `GlobalShuffle` destination (`node1` and `node2`) hosts a `DistributedInsertSelect` writer.
    let mut dist_actions =
        databend_query::schedulers::QueryFragmentsActions::create(cluster_ctx.clone());
    for fragment in databend_query::schedulers::Fragmenter::try_create(cluster_ctx.clone())?
        .build_fragment(&pk_copy_cluster)?
    {
        fragment.get_actions(cluster_ctx.clone(), &mut dist_actions)?;
    }
    let dist_fragments = dist_actions.get_query_fragments()?;
    for node_id in ["node1", "node2"] {
        let node_frags = dist_fragments
            .get(node_id)
            .unwrap_or_else(|| panic!("node {node_id} missing scheduled fragments"));
        assert!(
            node_frags
                .fragments
                .iter()
                .any(|f| format!("{:?}", f.physical_plan).contains("DistributedInsertSelect")),
            "node {node_id} must host a DistributedInsertSelect writer fragment"
        );
    }

    // With `enable_distributed_copy_into = 0` (`enable_distributed = false`) on a 2-node cluster,
    // `COPY INTO` must stay genuinely coordinator-local (no cross-node `GlobalShuffle` or `Merge`,
    // and zero fragments scheduled on `node2`), while `PipelineBuilder::build_table_write_layout`
    // routes each fixed bucket deterministically to one local writer lane across `max_threads`.
    let mut pk_copy_local_on_cluster =
        databend_query::interpreters::wrap_copy_into_table_write_route(
            make_paimon_copy(&pk_table),
            pk_table.clone(),
            false,
            true,
        )?;
    pk_copy_local_on_cluster.adjust_plan_id(&mut 0);
    assert!(!format_plan(&pk_copy_local_on_cluster).contains("TableWriteRoute"));
    assert!(Exchange::from_physical_plan(&pk_copy_local_on_cluster).is_none());
    let mut local_actions =
        databend_query::schedulers::QueryFragmentsActions::create(cluster_ctx.clone());
    for fragment in databend_query::schedulers::Fragmenter::try_create(cluster_ctx.clone())?
        .build_fragment(&pk_copy_local_on_cluster)?
    {
        fragment.get_actions(cluster_ctx.clone(), &mut local_actions)?;
    }
    let local_fragments = local_actions.get_query_fragments()?;
    assert!(local_fragments.contains_key("node1"));
    assert!(
        !local_fragments.contains_key("node2"),
        "enable_distributed_copy_into = 0 must not schedule remote fragments on node2"
    );

    // Execute the multi-lane coordinator-local append+commit pipeline (`max_threads = 4`)
    // against `pk_table` with overlapping `(part, id)` keys across all 4 source lanes to verify
    // deterministic single-lane-per-bucket ownership and single-snapshot commit.
    cluster_ctx.get_settings().set_max_threads(4)?;
    let mut build_res = databend_query::pipelines::PipelineBuildResult::create();
    let pk_stored_schema = std::sync::Arc::new(databend_common_expression::DataSchema::from(
        &pk_table.schema().remove_virtual_computed_fields(),
    ));
    let source_lanes: Vec<Vec<Vec<Scalar>>> = (0..4)
        .map(|lane| {
            (0..32)
                .map(|i| {
                    let id = i * 4 + lane;
                    let part = id % 2;
                    vec![
                        Scalar::Number(NumberScalar::Int32(part)),
                        Scalar::Number(NumberScalar::Int32(id)),
                        Scalar::String(format!("lane{lane}_{i}")),
                    ]
                })
                .collect()
        })
        .collect();
    let lane_iter = std::sync::Mutex::new(source_lanes.into_iter());
    let scan_progress = cluster_ctx.get_scan_progress();
    let src_schema = pk_stored_schema.clone();
    build_res.main_pipeline.add_source(
        |output| {
            let rows = lane_iter.lock().unwrap().next().unwrap();
            let inner = databend_query::pipelines::ValueSource::new(rows, src_schema.clone());
            databend_common_pipeline::sources::SyncSourcer::create(
                scan_progress.clone(),
                output,
                inner,
            )
        },
        4,
    )?;
    databend_query::pipelines::PipelineBuilder::build_append2table_with_commit_pipeline(
        cluster_ctx.clone(),
        &mut build_res.main_pipeline,
        pk_table.clone(),
        pk_stored_schema,
        None,
        Vec::new(),
        false,
        TableMetaTimestamps::new(None, Duration::hours(1)),
    )?;
    execute_pipeline(cluster_ctx, build_res).await?;
    let refreshed_pk = filesystem_catalog(&warehouse.warehouse)
        .get_table(&pk_id)
        .await
        .expect("reload committed pk table");
    let snapshots = paimon::SnapshotManager::new(
        refreshed_pk.file_io().clone(),
        refreshed_pk.location().to_string(),
    )
    .list_all()
    .await
    .expect("list committed snapshots");
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].id(), 1);
    assert_eq!(snapshots[0].total_record_count(), Some(128));

    let pk_copy_single = databend_query::interpreters::wrap_copy_into_table_write_route(
        make_paimon_copy(&pk_table),
        pk_table,
        false,
        false,
    )?;
    assert!(!format_plan(&pk_copy_single).contains("TableWriteRoute"));
    assert!(Exchange::from_physical_plan(&pk_copy_single).is_none());

    let append_copy = databend_query::interpreters::wrap_copy_into_table_write_route(
        make_paimon_copy(&append_table),
        append_table,
        true,
        true,
    )?;
    assert!(!format_plan(&append_copy).contains("TableWriteRoute"));

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_paimon_write_route_plan_preserves_select_merge()
-> databend_common_exception::Result<()> {
    let warehouse = TestWarehouse::new();
    let (pk_id, append_id) = setup_tables(&warehouse.warehouse).await;

    // SELECT path: select already has top Merge → must keep it via exchange.derive.
    let pk_table = databend_table(&warehouse.warehouse, &pk_id).await;
    let (pk_select, pk_bindings) = dummy_select_plan(3);
    let pk_schema = pk_select.output_schema()?;
    let pk_select_with_merge = wrap_with_merge_exchange(pk_select);
    assert!(
        Exchange::from_physical_plan(&pk_select_with_merge)
            .is_some_and(|e| e.kind == FragmentKind::Merge),
        "precondition: select must start with Merge Exchange"
    );

    let pk_plan = build_insert_select_physical_plan(
        pk_select_with_merge,
        pk_schema.clone(),
        pk_bindings,
        pk_schema,
        pk_table,
        false,
        false,
        TableMetaTimestamps::new(None, Duration::hours(1)),
        true,
    )?;
    assert_pk_write_route_shape(&pk_plan);

    // Append with top Merge: keep Merge, still no TableWriteRoute / GlobalShuffle.
    let append_table = databend_table(&warehouse.warehouse, &append_id).await;
    let (append_select, append_bindings) = dummy_select_plan(2);
    let append_schema = append_select.output_schema()?;
    let append_plan = build_insert_select_physical_plan(
        wrap_with_merge_exchange(append_select),
        append_schema.clone(),
        append_bindings,
        append_schema,
        append_table,
        false,
        false,
        TableMetaTimestamps::new(None, Duration::hours(1)),
        true,
    )?;
    let append_text = format_plan(&append_plan);
    assert!(
        !append_text.contains("TableWriteRoute"),
        "append plan must not contain TableWriteRoute:\n{append_text}"
    );
    assert!(
        !append_text.contains("GlobalShuffle"),
        "append plan must not force GlobalShuffle:\n{append_text}"
    );
    let outer = Exchange::from_physical_plan(&append_plan)
        .expect("append with select Merge must keep outer Exchange");
    assert_eq!(outer.kind, FragmentKind::Merge);
    assert!(
        DistributedInsertSelect::from_physical_plan(&outer.input).is_some(),
        "append Merge must wrap DistributedInsertSelect"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prepared_global_shuffle_stays_below_insert() -> databend_common_exception::Result<()>
{
    let warehouse = TestWarehouse::new();
    let (_, append_id) = setup_tables(&warehouse.warehouse).await;
    let table = databend_table(&warehouse.warehouse, &append_id).await;
    let (select, bindings) = dummy_select_plan(2);
    let schema = select.output_schema()?;
    let shuffle = wrap_with_global_shuffle(select);

    let plan = build_insert_select_physical_plan(
        shuffle,
        schema.clone(),
        bindings,
        schema,
        table,
        false,
        true,
        TableMetaTimestamps::new(None, Duration::hours(1)),
        true,
    )?;

    let outer = Exchange::from_physical_plan(&plan)
        .expect("distributed insert must synthesize a commit-gather Merge");
    assert_eq!(outer.kind, FragmentKind::Merge);
    let insert = DistributedInsertSelect::from_physical_plan(&outer.input)
        .expect("Merge must wrap DistributedInsertSelect");
    let shuffle = Exchange::from_physical_plan(&insert.input)
        .expect("prepared GlobalShuffle must remain below the insert");
    assert_eq!(shuffle.kind, FragmentKind::GlobalShuffle);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_iceberg_partitioned_write_route_plan() -> databend_common_exception::Result<()> {
    use std::sync::Arc;

    use databend_common_catalog::table::Table;
    use databend_common_meta_app::schema::CatalogInfo;
    use databend_common_meta_app::schema::CatalogMeta;
    use databend_common_meta_app::schema::CatalogOption;
    use databend_common_meta_app::schema::IcebergCatalogOption;
    use databend_common_meta_app::schema::IcebergRestCatalogOption;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_meta_app::schema::catalog_id_ident::CatalogId;
    use databend_common_meta_app::schema::catalog_name_ident::CatalogNameIdent;
    use databend_common_meta_app::tenant::Tenant;
    use databend_common_storages_iceberg::IcebergTable;
    use iceberg::TableIdent as IcebergTableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema as IcebergSchema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Transform;
    use iceberg::spec::Type;
    use iceberg::spec::UnboundPartitionField;

    let catalog_info = Arc::new(CatalogInfo::new(
        CatalogNameIdent::new(Tenant::new_literal("test"), "ice"),
        CatalogId::new(1),
        CatalogMeta {
            catalog_option: CatalogOption::Iceberg(IcebergCatalogOption::Rest(
                IcebergRestCatalogOption {
                    uri: "https://iceberg.example.com".to_string(),
                    warehouse: "default".to_string(),
                    props: HashMap::new(),
                },
            )),
            created_on: chrono::Utc::now(),
        },
    ));

    let build_fixture = |name: &str,
                         partitioned: bool|
     -> databend_common_exception::Result<Arc<dyn Table>> {
        let ice_schema = IcebergSchema::builder()
            .with_fields(vec![
                NestedField::optional(1, "part", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .expect("iceberg schema");
        let spec = if partitioned {
            PartitionSpec::builder(ice_schema.clone())
                .with_spec_id(1)
                .add_unbound_fields(vec![UnboundPartitionField {
                    source_id: 1,
                    field_id: None,
                    name: "part".to_string(),
                    transform: Transform::Identity,
                }])
                .expect("add field")
                .build()
                .expect("partition spec")
        } else {
            PartitionSpec::unpartition_spec()
        };
        let metadata = TableMetadataBuilder::new(
            ice_schema,
            spec,
            SortOrder::unsorted_order(),
            format!("memory:///wh/db/{name}"),
            FormatVersion::V2,
            HashMap::new(),
        )
        .expect("metadata builder")
        .build()
        .expect("table metadata")
        .metadata;
        let raw_table = iceberg::table::Table::builder()
            .identifier(IcebergTableIdent::from_strs(["db", name]).expect("ident"))
            .metadata(Arc::new(metadata))
            .file_io(
                FileIOBuilder::new("memory")
                    .build()
                    .expect("memory file_io"),
            )
            .build()
            .expect("iceberg table");
        let table_schema = IcebergTable::get_schema(&raw_table)?;
        let engine_options = IcebergTable::build_engine_options(&raw_table, &Default::default())?;
        let info = TableInfo {
            ident: TableIdent::new(0, 0),
            desc: format!("db.{name}"),
            name: name.to_string(),
            meta: TableMeta {
                schema: Arc::new(table_schema),
                engine: "iceberg".to_string(),
                engine_options,
                created_on: chrono::Utc::now(),
                ..Default::default()
            },
            catalog_info: catalog_info.clone(),
            ..Default::default()
        };
        Ok(Arc::from(IcebergTable::try_create(info)?))
    };

    let part_table = build_fixture("part_t", true)?;
    let unpart_table = build_fixture("unpart_t", false)?;

    for (tbl, multi_node, expect_route) in [
        (part_table.clone(), true, true),
        (part_table.clone(), false, false),
        (unpart_table.clone(), true, false),
    ] {
        let (select, bindings) = dummy_select_plan(2);
        let schema = select.output_schema()?;
        let input = if multi_node {
            wrap_with_merge_exchange(select)
        } else {
            select
        };
        let plan = build_insert_select_physical_plan(
            input,
            schema.clone(),
            bindings.clone(),
            schema.clone(),
            tbl.clone(),
            false,
            false,
            TableMetaTimestamps::new(None, Duration::hours(1)),
            multi_node,
        )?;
        if expect_route {
            assert_pk_write_route_shape(&plan);
        } else {
            let text = format_plan(&plan);
            assert!(
                !text.contains("TableWriteRoute"),
                "unexpected TableWriteRoute:\n{text}"
            );
        }

        let copy_node = databend_query::physical_plans::CopyIntoTable {
            meta: PhysicalPlanMeta::new("CopyIntoTable"),
            required_values_schema: schema.clone(),
            values_consts: Vec::new(),
            required_source_schema: schema,
            write_mode: databend_common_sql::plans::CopyIntoTableMode::Copy,
            validation_mode: databend_common_sql::plans::ValidationMode::None,
            stage_table_info: databend_common_catalog::plan::StageTableInfo::default(),
            table_info: tbl.get_table_info().clone(),
            project_columns: Some(bindings),
            source: databend_query::physical_plans::CopyIntoTableSource::Query(
                dummy_select_plan(2).0,
            ),
            is_transform: true,
            prepare_only: false,
            table_meta_timestamps: TableMetaTimestamps::new(None, Duration::hours(1)),
        };
        let copy_plan = databend_query::interpreters::wrap_copy_into_table_write_route(
            copy_node, tbl, true, multi_node,
        )?;
        let copy_text = format_plan(&copy_plan);
        assert_eq!(
            copy_text.contains("TableWriteRoute"),
            expect_route,
            "unexpected Iceberg COPY route plan:\n{copy_text}"
        );
    }

    Ok(())
}

#[test]
fn test_fuse_write_route_plan() -> databend_common_exception::Result<()> {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use databend_common_catalog::table::Table;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_meta_app::storage::StorageFsConfig;
    use databend_common_meta_app::storage::StorageParams;
    use databend_common_storages_fuse::FuseTable;
    use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
    use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
    use databend_storages_common_table_meta::table::OPT_KEY_WRITE_DISTRIBUTION_MODE;

    let build_fuse_table = |name: &str,
                            partition_by: Option<&str>,
                            distribution_mode: Option<&str>|
     -> databend_common_exception::Result<Arc<dyn Table>> {
        let schema = databend_common_expression::TableSchemaRefExt::create(vec![
            databend_common_expression::TableField::new(
                "id",
                databend_common_expression::TableDataType::Number(NumberDataType::Int32),
            ),
            databend_common_expression::TableField::new(
                "v",
                databend_common_expression::TableDataType::Number(NumberDataType::Int32),
            ),
        ]);
        let mut options = BTreeMap::new();
        options.insert(OPT_KEY_DATABASE_ID.to_string(), "1".to_string());
        if let Some(part) = partition_by {
            options.insert(OPT_KEY_PARTITION_BY.to_string(), part.to_string());
        }
        if let Some(mode) = distribution_mode {
            options.insert(
                OPT_KEY_WRITE_DISTRIBUTION_MODE.to_string(),
                mode.to_string(),
            );
        }
        let info = TableInfo {
            ident: TableIdent::new(1, 1),
            desc: format!("'default'.'db'.'{name}'"),
            name: name.to_string(),
            meta: TableMeta {
                schema,
                engine: "FUSE".to_string(),
                storage_params: Some(StorageParams::Fs(StorageFsConfig::default())),
                options,
                ..Default::default()
            },
            ..Default::default()
        };
        let tbl: Box<dyn Table> = FuseTable::try_create(info, None, true)?;
        Ok(Arc::from(tbl))
    };

    let hash_tbl = build_fuse_table("fuse_hash_part", Some("(id % 4)"), Some("hash"))?;
    let none_tbl = build_fuse_table("fuse_none_part", Some("(id % 4)"), Some("none"))?;
    let default_tbl = build_fuse_table("fuse_default_part", Some("(id % 4)"), None)?;
    let unpart_tbl = build_fuse_table("fuse_unpart", None, None)?;

    for (tbl, multi_node, expect_route) in [
        (hash_tbl.clone(), true, true),
        (hash_tbl, false, false),
        (none_tbl, true, false),
        (default_tbl, true, false),
        (unpart_tbl, true, false),
    ] {
        let (select, bindings) = dummy_select_plan(2);
        let schema = select.output_schema()?;
        let input = if multi_node {
            wrap_with_merge_exchange(select)
        } else {
            select
        };
        let plan = build_insert_select_physical_plan(
            input,
            schema.clone(),
            bindings,
            schema,
            tbl,
            false,
            false,
            TableMetaTimestamps::new(None, Duration::hours(1)),
            multi_node,
        )?;
        if expect_route {
            assert_pk_write_route_shape(&plan);
        } else {
            let text = format_plan(&plan);
            assert!(
                !text.contains("TableWriteRoute"),
                "unexpected TableWriteRoute:\n{text}"
            );
        }
    }

    Ok(())
}

#[test]
fn test_copy_into_table_write_route_plan() -> databend_common_exception::Result<()> {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use databend_common_catalog::plan::StageTableInfo;
    use databend_common_catalog::table::Table;
    use databend_common_expression::DataSchema;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_meta_app::storage::StorageFsConfig;
    use databend_common_meta_app::storage::StorageParams;
    use databend_common_sql::plans::CopyIntoTableMode;
    use databend_common_sql::plans::ValidationMode;
    use databend_common_storages_fuse::FuseTable;
    use databend_query::interpreters::wrap_copy_into_table_write_route;
    use databend_query::physical_plans::CopyIntoTable;
    use databend_query::physical_plans::CopyIntoTableSource;
    use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
    use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
    use databend_storages_common_table_meta::table::OPT_KEY_WRITE_DISTRIBUTION_MODE;

    let build_fuse_table = |name: &str,
                            partition_by: Option<&str>,
                            distribution_mode: Option<&str>|
     -> databend_common_exception::Result<Arc<dyn Table>> {
        let schema = databend_common_expression::TableSchemaRefExt::create(vec![
            databend_common_expression::TableField::new(
                "id",
                databend_common_expression::TableDataType::Number(NumberDataType::Int32),
            ),
            databend_common_expression::TableField::new(
                "v",
                databend_common_expression::TableDataType::Number(NumberDataType::Int32),
            ),
        ]);
        let mut options = BTreeMap::new();
        options.insert(OPT_KEY_DATABASE_ID.to_string(), "1".to_string());
        if let Some(part) = partition_by {
            options.insert(OPT_KEY_PARTITION_BY.to_string(), part.to_string());
        }
        if let Some(mode) = distribution_mode {
            options.insert(
                OPT_KEY_WRITE_DISTRIBUTION_MODE.to_string(),
                mode.to_string(),
            );
        }
        let info = TableInfo {
            ident: TableIdent::new(1, 1),
            desc: format!("'default'.'db'.'{name}'"),
            name: name.to_string(),
            meta: TableMeta {
                schema,
                engine: "FUSE".to_string(),
                storage_params: Some(StorageParams::Fs(StorageFsConfig::default())),
                options,
                ..Default::default()
            },
            ..Default::default()
        };
        let tbl: Box<dyn Table> = FuseTable::try_create(info, None, true)?;
        Ok(Arc::from(tbl))
    };

    let make_copy_node = |tbl: &Arc<dyn Table>,
                          write_mode: CopyIntoTableMode,
                          sorted_by_cluster_key: bool|
     -> CopyIntoTable {
        let arity = tbl.schema().num_fields();
        let (source_plan, bindings) = dummy_select_plan(arity);
        let schema = Arc::new(DataSchema::from(
            &tbl.schema().remove_virtual_computed_fields(),
        ));
        let mut stage_table_info = StageTableInfo::default();
        if sorted_by_cluster_key {
            stage_table_info.file_sort_keys = Some(vec![RemoteExpr::ColumnRef {
                span: None,
                id: "id".to_string(),
                data_type: DataType::Number(NumberDataType::Int32),
                display_name: "id".to_string(),
            }]);
        }
        CopyIntoTable {
            meta: PhysicalPlanMeta::new("CopyIntoTable"),
            required_values_schema: schema.clone(),
            values_consts: Vec::new(),
            required_source_schema: schema,
            write_mode,
            validation_mode: ValidationMode::None,
            stage_table_info,
            table_info: tbl.get_table_info().clone(),
            project_columns: Some(bindings),
            source: CopyIntoTableSource::Query(source_plan),
            is_transform: true,
            prepare_only: false,
            table_meta_timestamps: TableMetaTimestamps::new(None, Duration::hours(1)),
        }
    };

    let assert_copy_routed = |plan: &PhysicalPlan, expect_outer_merge: bool| {
        let insert_plan = if expect_outer_merge {
            let outer = Exchange::from_physical_plan(plan)
                .expect("cluster routed COPY must start with Merge Exchange");
            assert_eq!(outer.kind, FragmentKind::Merge);
            &outer.input
        } else {
            assert!(
                Exchange::from_physical_plan(plan).is_none(),
                "single-node routed COPY must not wrap an outer self Merge"
            );
            plan
        };
        let insert = DistributedInsertSelect::from_physical_plan(insert_plan)
            .expect("routed COPY writer must be DistributedInsertSelect");
        assert!(insert.input_prepared);
        let shuffle = Exchange::from_physical_plan(&insert.input)
            .expect("DistributedInsertSelect input must be GlobalShuffle");
        assert_eq!(shuffle.kind, FragmentKind::GlobalShuffle);
        assert!(!shuffle.allow_adjust_parallelism);
        let route = TableWriteRoute::from_physical_plan(&shuffle.input)
            .expect("GlobalShuffle must wrap TableWriteRoute");
        let copy = CopyIntoTable::from_physical_plan(&route.input)
            .expect("TableWriteRoute must wrap CopyIntoTable(prepare_only=true)");
        assert!(copy.prepare_only);
    };

    let hash_tbl = build_fuse_table("copy_fuse_hash", Some("(id % 4)"), Some("hash"))?;
    let none_tbl = build_fuse_table("copy_fuse_none", Some("(id % 4)"), Some("none"))?;

    // Distributed COPY INTO and INSERT INTO ... FROM @stage on FUSE WRITE_DISTRIBUTION_MODE='hash'
    for mode in [CopyIntoTableMode::Copy, CopyIntoTableMode::Insert {
        overwrite: false,
    }] {
        let routed = wrap_copy_into_table_write_route(
            make_copy_node(&hash_tbl, mode, false),
            hash_tbl.clone(),
            true,
            true,
        )?;
        assert_copy_routed(&routed, true);
    }

    // SORTED_BY_CLUSTER_KEY, single-node, Replace mode, and WRITE_DISTRIBUTION_MODE='none' stay unrouted.
    for (tbl, mode, sorted, enable_dist, multi_node) in [
        (hash_tbl.clone(), CopyIntoTableMode::Copy, true, true, true),
        (
            hash_tbl.clone(),
            CopyIntoTableMode::Copy,
            false,
            true,
            false,
        ),
        (hash_tbl, CopyIntoTableMode::Replace, false, true, true),
        (none_tbl, CopyIntoTableMode::Copy, false, true, true),
    ] {
        let plan = wrap_copy_into_table_write_route(
            make_copy_node(&tbl, mode, sorted),
            tbl,
            enable_dist,
            multi_node,
        )?;
        let text = format_plan(&plan);
        assert!(
            !text.contains("TableWriteRoute"),
            "unexpected TableWriteRoute:\n{text}"
        );
    }

    Ok(())
}

#[test]
fn test_fuse_insert_select_resize() -> anyhow::Result<()> {
    // Table-function binding uses block_in_place. Runtime workers need the same
    // singleton namespace as the test thread when continuations migrate.
    let name = std::thread::current().name().unwrap().to_string();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name(name)
        .enable_all()
        .build()?
        .block_on(check_fuse_insert_select_resize())
}

async fn check_fuse_insert_select_resize() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for (name, layout) in [
        ("plain", "ROW_PER_BLOCK=1"),
        ("clustered", "CLUSTER BY (n) ROW_PER_BLOCK=1"),
        ("partitioned", "PARTITION BY (n % 2) ROW_PER_BLOCK=16"),
        (
            "partitioned_clustered",
            "PARTITION BY (n % 2) CLUSTER BY (n) ROW_PER_BLOCK=16",
        ),
        (
            "hash_partitioned",
            "PARTITION BY (n % 2) ROW_PER_BLOCK=16 WRITE_DISTRIBUTION_MODE='hash'",
        ),
    ] {
        let ctx = fixture.new_query_ctx().await?;
        execute_command(ctx, &format!("CREATE TABLE {db}.{name}(n UINT64) {layout}")).await?;
    }

    for (table, threads, stream_write, select, expected_writers) in [
        (
            "plain",
            4,
            0,
            "SELECT number FROM numbers(32) LIMIT 16",
            Some(4),
        ),
        ("plain", 1, 0, "SELECT number FROM numbers(4)", Some(1)),
        ("plain", 4, 0, "SELECT number FROM numbers(0)", Some(4)),
        (
            "plain",
            4,
            0,
            "SELECT a.number * 4 + b.number FROM numbers(4) a CROSS JOIN numbers(4) b",
            Some(4),
        ),
        (
            "clustered",
            4,
            0,
            "SELECT number FROM numbers(32) LIMIT 16",
            Some(4),
        ),
        (
            "partitioned",
            4,
            0,
            "SELECT number FROM numbers(32) LIMIT 16",
            Some(4),
        ),
        (
            "partitioned_clustered",
            4,
            0,
            "SELECT number FROM numbers(32) LIMIT 16",
            Some(4),
        ),
        // Preserve the hash-distributed layout stage's width rather than
        // arbitrarily redistributing its lanes before serialization.
        (
            "hash_partitioned",
            4,
            0,
            "SELECT number FROM numbers(32) LIMIT 16",
            None,
        ),
        (
            "plain",
            4,
            1,
            "SELECT number FROM numbers(32) LIMIT 16",
            Some(4),
        ),
        (
            "plain",
            1,
            1,
            "SELECT number FROM numbers(4) LIMIT 4",
            Some(1),
        ),
        ("plain", 4, 1, "SELECT number FROM numbers(0)", Some(4)),
    ] {
        let ctx = fixture.new_query_ctx().await?;
        ctx.get_session_settings().set_max_threads(threads)?;
        ctx.get_session_settings()
            .set_setting("enable_block_stream_write".into(), stream_write.to_string())?;
        ctx.get_session_settings()
            .set_setting("max_execute_time_in_seconds".into(), "15".into())?;
        assert_eq!(ctx.get_settings().get_max_threads()?, threads);
        assert_eq!(
            ctx.get_settings().get_enable_block_stream_write()?,
            stream_write != 0
        );
        let sql = format!("INSERT INTO {db}.{table} {select}");
        let (plan, _) = Planner::new(ctx.clone()).plan_sql(&sql).await?;
        let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
        let pipeline = interpreter.execute2().await?;
        // Construction has finished; no processor tasks are running.
        let count = |name: &str| {
            pipeline
                .main_pipeline
                .graph
                .node_weights()
                .filter(|node| (unsafe { node.proc.name() }) == name)
                .count()
        };
        let writer_name = if stream_write != 0 {
            // All stream-write cases here use the plain Parquet table.
            assert_eq!(
                count("TransformBlockBuilder"),
                1,
                "builder width changed: {sql}"
            );
            assert_eq!(count("TransformSerializeBlock"), 0, "{sql}");
            "TransformBlockWriter"
        } else {
            "TransformSerializeBlock"
        };
        let expected_writers = expected_writers.unwrap_or_else(|| count("TransformPartitionBy"));
        assert!(expected_writers > 0, "missing write layout: {sql}");
        assert_eq!(count(writer_name), expected_writers, "{sql}");
        execute_pipeline(ctx, pipeline).await?;
    }

    for (table, expected) in [
        (
            "plain",
            (0u64..16)
                .chain(0..4)
                .chain(0..16)
                .chain(0..16)
                .chain(0..4)
                .collect::<Vec<_>>(),
        ),
        ("clustered", (0u64..16).collect()),
        ("partitioned", (0u64..16).collect()),
        ("partitioned_clustered", (0u64..16).collect()),
        ("hash_partitioned", (0u64..16).collect()),
    ] {
        let ctx = fixture.new_query_ctx().await?;
        let blocks = execute_query(ctx, &format!("SELECT n FROM {db}.{table}"))
            .await?
            .try_collect::<Vec<DataBlock>>()
            .await?;
        let mut actual = Vec::new();
        for block in blocks {
            for row in 0..block.num_rows() {
                let value = block.get_by_offset(0).index(row).unwrap().to_owned();
                let Scalar::Number(NumberScalar::UInt64(value)) = value else {
                    panic!("unexpected value")
                };
                actual.push(value);
            }
        }
        let mut expected = expected;
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected, "{table}");
    }
    Ok(())
}
