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

use std::collections::HashSet;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Duration;
use chrono::Utc;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_meta_app::schema::MarkedDeletedIndexMeta;
use databend_common_meta_app::schema::MarkedDeletedIndexType;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::parse_clone_group_id;
use databend_common_meta_app::tenant::Tenant;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use log::info;
use log::warn;
use opendal::Operator;

use super::string_literal;
use super::string_value;
use crate::FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS;
use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;
use crate::sessions::TableContext;
use crate::table_functions::SimpleTableFunc;
use crate::table_functions::TableArgs;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VacuumedDroppedIndex {
    pub table_id: u64,
    pub index_name: String,
    pub index_version: String,
    pub num_removed_files: u64,
}

#[derive(Default)]
struct ActiveIndexSet {
    inverted_versions: HashSet<String>,
    inverted_legacy_prefixes: HashSet<(String, String)>,
    vector_versions: HashSet<String>,
    secondary_versions: HashSet<String>,
    spatial_versions: HashSet<String>,
    owner_has_spatial: bool,
    descendant_has_spatial: bool,
}

impl ActiveIndexSet {
    fn record(&mut self, index: &TableIndex, is_owner: bool) {
        match index.index_type {
            TableIndexType::Inverted => {
                // V2 uses the full version; V1 directories use the index name and seven version
                // characters. Keep both layouts if either physical prefix has an active definition.
                let short_version = index.version.chars().take(7).collect::<String>();
                self.inverted_versions.insert(index.version.clone());
                self.inverted_legacy_prefixes
                    .insert((index.name.clone(), short_version));
            }
            TableIndexType::Secondary => {
                self.secondary_versions.insert(index.version.clone());
            }
            TableIndexType::Vector => {
                self.vector_versions.insert(index.version.clone());
            }
            TableIndexType::Spatial => {
                if is_owner {
                    self.owner_has_spatial = true;
                } else {
                    self.descendant_has_spatial = true;
                }
                self.spatial_versions.insert(index.version.clone());
            }
            TableIndexType::Ngram | TableIndexType::Bloom => {}
        }
    }

    fn is_reclaimable(
        &self,
        index_name: &str,
        index_version: &str,
        index_type: &MarkedDeletedIndexType,
    ) -> bool {
        match index_type {
            MarkedDeletedIndexType::INVERTED => {
                let short_version = index_version.chars().take(7).collect::<String>();
                !self.inverted_versions.contains(index_version)
                    && !self
                        .inverted_legacy_prefixes
                        .contains(&(index_name.to_owned(), short_version))
            }
            MarkedDeletedIndexType::SECONDARY => !self.secondary_versions.contains(index_version),
            MarkedDeletedIndexType::VECTOR => !self.vector_versions.contains(index_version),
            // A dropped spatial index tombstone is eligible once no active table/clone references
            // that version. Physical `_i_s/` deletion is gated separately on `owner_has_spatial`
            // and `descendant_has_spatial`, because `_i_s/` is shared across all spatial indexes
            // on the table.
            MarkedDeletedIndexType::SPATIAL => !self.spatial_versions.contains(index_version),
            MarkedDeletedIndexType::NGRAM
            | MarkedDeletedIndexType::BLOOM
            | MarkedDeletedIndexType::AGGREGATING => true,
        }
    }
}

enum IndexRemover {
    Table(Arc<dyn Table>),
    RawFuse(Operator, TableMetaLocationGenerator),
}

impl IndexRemover {
    async fn remove_inverted(
        &self,
        ctx: Arc<dyn TableContext>,
        index_name: String,
        index_version: String,
    ) -> Result<u64> {
        match self {
            IndexRemover::Table(table) => {
                table
                    .remove_inverted_index_files(ctx, index_name, index_version)
                    .await
            }
            IndexRemover::RawFuse(op, loc_gen) => {
                FuseTable::remove_inverted_index_files_by_op(
                    ctx,
                    op,
                    loc_gen,
                    &index_name,
                    &index_version,
                )
                .await
            }
        }
    }

    async fn remove_secondary(&self, ctx: Arc<dyn TableContext>, version: &str) -> Result<u64> {
        let version = crate::secondary_index::index_version(version)?;
        let (op, prefix) = match self {
            Self::Table(table) => {
                let fuse = FuseTable::try_from_table(table.as_ref())?;
                (
                    fuse.get_operator(),
                    fuse.meta_location_generator()
                        .secondary_index_prefix(&version),
                )
            }
            Self::RawFuse(op, generator) => {
                (op.clone(), generator.secondary_index_prefix(&version))
            }
        };
        FuseTable::remove_index_files_under_prefixes(ctx, &op, &[prefix], |_| true, |_| {}).await
    }

    async fn remove_vector(
        &self,
        ctx: Arc<dyn TableContext>,
        index_version: String,
    ) -> Result<u64> {
        match self {
            IndexRemover::Table(table) => table.remove_vector_index_files(ctx, index_version).await,
            IndexRemover::RawFuse(op, loc_gen) => {
                FuseTable::remove_vector_index_files_by_op(ctx, op, loc_gen, &index_version).await
            }
        }
    }

    async fn remove_spatial(
        &self,
        ctx: Arc<dyn TableContext>,
        before_timestamp: DateTime<Utc>,
    ) -> Result<(u64, bool)> {
        match self {
            IndexRemover::Table(table) => {
                table
                    .remove_spatial_index_files(ctx, before_timestamp)
                    .await
            }
            IndexRemover::RawFuse(op, loc_gen) => {
                FuseTable::remove_spatial_index_files_by_op(ctx, op, loc_gen, before_timestamp)
                    .await
            }
        }
    }
}

/// Reclaim dropped/replaced table index files and their metastore tombstones.
///
/// When `only_inverted` is true, only `INVERTED` markers are processed (used by
/// `fuse_vacuum_drop_inverted_index`). When false, all table index types recorded
/// under `__fd_marked_deleted_table_index` are reclaimed (used by `VACUUM ALL`).
#[async_backtrace::framed]
pub async fn vacuum_dropped_table_indexes(
    ctx: &Arc<dyn TableContext>,
    catalog: Arc<dyn Catalog>,
    table_id: Option<u64>,
    only_inverted: bool,
) -> Result<Vec<VacuumedDroppedIndex>> {
    let session_duration =
        Duration::days(ctx.get_settings().get_data_retention_time_in_days()? as i64);
    let tenant = ctx.get_tenant();

    let reply = match catalog
        .list_marked_deleted_table_indexes(&tenant, table_id)
        .await
    {
        Ok(reply) => reply,
        Err(err) if err.code() == ErrorCode::UNIMPLEMENTED => {
            info!("skip vacuuming dropped table indexes: catalog does not implement listing");
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };

    info!(
        "session_duration: {:?}, table_id: {:?}, only_inverted: {}, marked_deleted_indexes: {:?}",
        session_duration, table_id, only_inverted, reply
    );

    let batch_mode = !only_inverted && table_id.is_none();
    let mut vacuumed = Vec::new();
    for (tid, indexes) in reply.table_indexes {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context("vacuum dropped table indexes aborted"));
        }
        let res = vacuum_dropped_table_indexes_for_table(
            ctx,
            &catalog,
            &tenant,
            tid,
            indexes,
            session_duration,
            only_inverted,
        )
        .await;
        match res {
            Ok(mut table_vacuumed) => vacuumed.append(&mut table_vacuumed),
            Err(err) if batch_mode && !err.is_abort() => {
                warn!(
                    "vacuum dropped table indexes for table {} failed: {}",
                    tid, err
                );
            }
            Err(err) => return Err(err),
        }
    }

    Ok(vacuumed)
}

fn effective_dropped_index_retention(
    table_info: &TableInfo,
    session_duration: Duration,
    only_inverted: bool,
) -> Duration {
    if only_inverted {
        return session_duration;
    }
    if table_info.meta.options.contains_key("TRANSIENT") {
        return Duration::zero();
    }
    if let Some(hours) = table_info
        .meta
        .options
        .get(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS)
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::hours(hours as i64);
    }
    session_duration
}

#[async_backtrace::framed]
async fn vacuum_dropped_table_indexes_for_table(
    ctx: &Arc<dyn TableContext>,
    catalog: &Arc<dyn Catalog>,
    tenant: &Tenant,
    table_id: u64,
    indexes: Vec<(String, String, MarkedDeletedIndexMeta)>,
    session_duration: Duration,
    only_inverted: bool,
) -> Result<Vec<VacuumedDroppedIndex>> {
    // Capture `scan_time` BEFORE reading table metadata so any concurrent
    // `CREATE SPATIAL INDEX` + write starting after our metadata observation carries
    // a timestamp `>= scan_time` and cannot be removed by `_i_s/` cleanup.
    let scan_time = Utc::now();

    let candidate_indexes: Vec<_> = indexes
        .into_iter()
        .filter(|(_, _, index_meta)| {
            !only_inverted || index_meta.index_type == MarkedDeletedIndexType::INVERTED
        })
        .collect();
    if candidate_indexes.is_empty() {
        return Ok(Vec::new());
    }

    let Some(table_meta) = catalog.get_table_meta_by_id(table_id).await? else {
        // Skip vacuuming indexes of dropped tables - this will be handled by the vacuum drop table operation
        info!("skip vacuuming indexes of dropped table: {}", table_id);
        return Ok(Vec::new());
    };
    if table_meta.data.drop_on.is_some() {
        // Skip soft-dropped tables so UNDROP TABLE and VacuumDropTables own their lifecycle.
        info!("skip vacuuming indexes of soft-dropped table: {}", table_id);
        return Ok(Vec::new());
    }

    let table_info = TableInfo::new(
        Default::default(),
        Default::default(),
        TableIdent::new(table_id, table_meta.seq),
        table_meta.data,
    );
    if table_info.is_shared() || FuseTable::is_table_attached(&table_info.meta.options) {
        info!(
            "skip vacuuming dropped indexes of read-only/shared table: {}",
            table_id
        );
        return Ok(Vec::new());
    }

    let retention_duration =
        effective_dropped_index_retention(&table_info, session_duration, only_inverted);
    let retention_time = scan_time - retention_duration;
    let mut indexes_to_be_vacuumed = candidate_indexes
        .into_iter()
        .filter(|(_, _, index_meta)| {
            if index_meta.index_type == MarkedDeletedIndexType::SECONDARY
                && index_meta.dropped_on
                    >= scan_time
                        - databend_common_meta_app::schema::secondary_index::HISTORY_RETENTION
            {
                return false;
            }
            if retention_duration.is_zero() {
                index_meta.dropped_on <= retention_time
            } else {
                index_meta.dropped_on < retention_time
            }
        })
        .map(|(index_name, index_version, index_meta)| {
            (index_name, index_version, index_meta.index_type)
        })
        .collect::<Vec<_>>();
    if indexes_to_be_vacuumed.is_empty() {
        return Ok(Vec::new());
    }

    // Protect index definitions, not every surviving clone. Historical reads and
    // FLASHBACK use the table's current definitions, so dropping/replacing an index on
    // every descendant releases the old version even if segment metadata still lists it.
    // Like the existing cleanup, retention is measured from the owner's DROP, not from
    // the last descendant DROP; this does not provide a lease for in-flight queries.
    let mut active_indexes = ActiveIndexSet::default();
    for index in table_info.meta.indexes.values() {
        active_indexes.record(index, true);
    }

    let group_id = parse_clone_group_id(&table_info.meta.options)?;
    let mut descendants = HashSet::new();
    if let Some(group_id) = group_id {
        let bindings = catalog.list_clone_group_bindings(group_id).await?;
        descendants = FuseTable::clone_descendant_ids(group_id, table_id, &bindings)?;
        if !descendants.is_empty() {
            let ids = descendants.iter().copied().collect::<Vec<_>>();
            let metas = catalog.mget_table_metas_by_ids(&ids).await?;
            // Consume each requested member exactly once. Missing or unexpected metadata
            // cannot prove that a version is unused, even if a member might have been GCed.
            let mut unread_ids = descendants.clone();
            let complete = metas.into_iter().all(|(id, meta)| {
                let Some(meta) = meta else {
                    return false;
                };
                if !unread_ids.remove(&id) {
                    return false;
                }
                for index in meta.data.indexes.values() {
                    active_indexes.record(index, false);
                }
                true
            });
            if !complete || !unread_ids.is_empty() {
                info!("defer dropped indexes of table {table_id}: incomplete clone metadata");
                return Ok(Vec::new());
            }
        }
    }

    indexes_to_be_vacuumed.retain(|(name, version, index_type)| {
        active_indexes.is_reclaimable(name, version, index_type)
    });
    if indexes_to_be_vacuumed.is_empty() {
        return Ok(Vec::new());
    }

    if let Some(group_id) = group_id {
        // A descendant may clone V, then DROP V before its metadata is read above. The
        // first list misses the new child, so recheck before deleting any candidate.
        // After this point a new clone cannot inherit V from a scanned source that no
        // longer defines V: publishing pre-DROP metadata fails the source sequence CAS.
        let bindings = catalog.list_clone_group_bindings(group_id).await?;
        let current = FuseTable::clone_descendant_ids(group_id, table_id, &bindings)?;
        if !current.is_subset(&descendants) {
            info!("defer dropped indexes of table {table_id}: new clone descendants");
            return Ok(Vec::new());
        }
    }

    let remover = match catalog.get_table_by_info(&table_info) {
        Ok(table) => {
            if table.is_read_only_for_maintenance() {
                info!(
                    "skip vacuuming dropped indexes of read-only table: {}",
                    table_id
                );
                return Ok(Vec::new());
            }
            IndexRemover::Table(table)
        }
        Err(err) if is_fuse_backed_engine(table_info.engine()) => {
            warn!(
                "fallback to raw storage operator for dropped index vacuum on table {}: {}",
                table_id, err
            );
            let op = FuseTable::create_storage_operator(
                &table_info,
                Some(ctx.get_settings().get_s3_storage_class()?),
            )?;
            let prefix = FuseTable::parse_storage_prefix_from_table_info(&table_info)?;
            IndexRemover::RawFuse(op, TableMetaLocationGenerator::new(prefix))
        }
        Err(err) => return Err(err),
    };

    info!(
        "indexes_to_be_vacuumed for table: {:?}, indexes: {:?}",
        table_id, indexes_to_be_vacuumed
    );

    let mut spatial_sweep_complete: Option<bool> = None;
    let mut vacuumed = Vec::with_capacity(indexes_to_be_vacuumed.len());
    let mut removed_pairs = Vec::with_capacity(indexes_to_be_vacuumed.len());

    for (index_name, index_version, index_type) in indexes_to_be_vacuumed {
        let (num_removed_files, complete) = match index_type {
            MarkedDeletedIndexType::INVERTED => (
                remover
                    .remove_inverted(ctx.clone(), index_name.clone(), index_version.clone())
                    .await?,
                true,
            ),
            MarkedDeletedIndexType::SECONDARY => (
                remover
                    .remove_secondary(ctx.clone(), &index_version)
                    .await?,
                true,
            ),
            MarkedDeletedIndexType::VECTOR => (
                remover
                    .remove_vector(ctx.clone(), index_version.clone())
                    .await?,
                true,
            ),
            MarkedDeletedIndexType::SPATIAL => {
                if active_indexes.owner_has_spatial {
                    (0, true)
                } else if active_indexes.descendant_has_spatial {
                    // Keep `<owner>/_i_s/` while any clone descendant still has an active spatial
                    // index, AND retain the owner's tombstone so `<owner>/_i_s/` is swept once
                    // descendants drop their spatial index or are dropped.
                    (0, false)
                } else if let Some(complete) = spatial_sweep_complete {
                    (0, complete)
                } else {
                    let (removed, complete) =
                        remover.remove_spatial(ctx.clone(), scan_time).await?;
                    spatial_sweep_complete = Some(complete);
                    (removed, complete)
                }
            }
            MarkedDeletedIndexType::NGRAM
            | MarkedDeletedIndexType::BLOOM
            | MarkedDeletedIndexType::AGGREGATING => (0, true),
        };
        if complete {
            removed_pairs.push((index_name.clone(), index_version.clone()));
        }
        if complete || num_removed_files > 0 {
            vacuumed.push(VacuumedDroppedIndex {
                table_id,
                index_name,
                index_version,
                num_removed_files,
            });
        }
    }

    if !removed_pairs.is_empty() {
        catalog
            .remove_marked_deleted_table_indexes(tenant, table_id, &removed_pairs)
            .await?;
    }

    Ok(vacuumed)
}

pub struct FuseVacuumDropInvertedIndex {
    args: FuseVacuumDropInvertedIndexArgs,
}

struct FuseVacuumDropInvertedIndexArgs {
    database_table: Option<(String, String)>,
}

impl From<&FuseVacuumDropInvertedIndexArgs> for TableArgs {
    fn from(args: &FuseVacuumDropInvertedIndexArgs) -> Self {
        let mut table_args = vec![];
        if let Some((database, table)) = &args.database_table {
            table_args.push(string_literal(database));
            table_args.push(string_literal(table));
        }
        TableArgs::new_positioned(table_args)
    }
}

#[async_trait::async_trait]
impl SimpleTableFunc for FuseVacuumDropInvertedIndex {
    fn get_engine_name(&self) -> String {
        "fuse_vacuum_drop_inverted_index".to_owned()
    }

    fn table_args(&self) -> Option<TableArgs> {
        Some((&self.args).into())
    }

    fn schema(&self) -> TableSchemaRef {
        TableSchemaRefExt::create(vec![
            TableField::new("table_id", TableDataType::Number(NumberDataType::UInt64)),
            TableField::new("index_name", TableDataType::String),
            TableField::new("index_version", TableDataType::String),
            TableField::new(
                "num_removed_files",
                TableDataType::Number(NumberDataType::UInt64),
            ),
        ])
    }

    async fn apply(
        &self,
        ctx: &Arc<dyn TableContext>,
        _plan: &DataSourcePlan,
    ) -> Result<Option<DataBlock>> {
        let catalog = ctx.get_default_catalog()?;
        let tenant = ctx.get_tenant();
        let table = match &self.args.database_table {
            Some((database_name, table_name)) => Some(
                catalog
                    .get_table(&tenant, database_name, table_name)
                    .await?,
            ),
            None => None,
        };
        let table_id = table.map(|t| t.get_id());

        let vacuumed = vacuum_dropped_table_indexes(ctx, catalog, table_id, true).await?;

        let mut table_ids = Vec::with_capacity(vacuumed.len());
        let mut index_names = Vec::with_capacity(vacuumed.len());
        let mut index_versions = Vec::with_capacity(vacuumed.len());
        let mut num_removed_files = Vec::with_capacity(vacuumed.len());
        for entry in vacuumed {
            table_ids.push(entry.table_id);
            index_names.push(entry.index_name);
            index_versions.push(entry.index_version);
            num_removed_files.push(entry.num_removed_files);
        }

        Ok(Some(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(table_ids),
            StringType::from_data(index_names),
            StringType::from_data(index_versions),
            UInt64Type::from_data(num_removed_files),
        ])))
    }

    fn create(func_name: &str, table_args: TableArgs) -> Result<Self>
    where Self: Sized {
        let args = table_args.expect_all_positioned(func_name, None)?;
        let database_table = match args.len() {
            2 => {
                let database_name = string_value(&args[0])?;
                let table_name = string_value(&args[1])?;
                Some((database_name, table_name))
            }
            0 => None,
            _ => {
                return Err(ErrorCode::BadArguments(format!(
                    "expecting (<database_name>, <table_name>) or no args, but got {:?}",
                    args
                )));
            }
        };
        Ok(Self {
            args: FuseVacuumDropInvertedIndexArgs { database_table },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_meta_app::schema::TableIndex;
    use databend_common_meta_app::schema::TableIndexType;

    use super::*;

    fn make_table_index(name: &str, version: &str, index_type: TableIndexType) -> TableIndex {
        TableIndex {
            name: name.to_string(),
            version: version.to_string(),
            index_type,
            column_ids: vec![0],
            sync_creation: true,
            options: BTreeMap::new(),
        }
    }

    #[test]
    fn test_active_index_set_reclaimability() {
        let mut active = ActiveIndexSet::default();
        active.record(
            &make_table_index("inv_a", "abcdef1000000000", TableIndexType::Inverted),
            true,
        );
        active.record(
            &make_table_index("vec_a", "vec_v2_live", TableIndexType::Vector),
            true,
        );
        active.record(
            &make_table_index("spa_a", "spa_v2_live", TableIndexType::Spatial),
            true,
        );

        // Inverted: exact version and same-name 7-char legacy prefix are protected.
        assert!(!active.is_reclaimable(
            "inv_a",
            "abcdef1000000000",
            &MarkedDeletedIndexType::INVERTED,
        ));
        assert!(!active.is_reclaimable(
            "inv_a",
            "abcdef1999999999",
            &MarkedDeletedIndexType::INVERTED,
        ));
        // Different index name with same 7-char prefix or different version is reclaimable.
        assert!(active.is_reclaimable(
            "inv_b",
            "abcdef1999999999",
            &MarkedDeletedIndexType::INVERTED,
        ));
        assert!(active.is_reclaimable(
            "inv_a",
            "1234567000000000",
            &MarkedDeletedIndexType::INVERTED,
        ));

        // Vector: active version protected, replaced/dropped version reclaimable.
        assert!(!active.is_reclaimable("vec_a", "vec_v2_live", &MarkedDeletedIndexType::VECTOR));
        assert!(active.is_reclaimable("vec_a", "vec_v1_old", &MarkedDeletedIndexType::VECTOR));

        // Spatial on owner: active version protected; replaced old version tombstone can retire
        // because `owner_has_spatial` ensures future REFRESH/DROP on owner manages `_i_s/`.
        assert!(active.owner_has_spatial);
        assert!(!active.descendant_has_spatial);
        assert!(!active.is_reclaimable("spa_a", "spa_v2_live", &MarkedDeletedIndexType::SPATIAL));
        assert!(active.is_reclaimable("spa_a", "spa_v1_old", &MarkedDeletedIndexType::SPATIAL));

        // Spatial active ONLY on a clone descendant: owner's old spatial tombstone must stay
        // deferred (`!owner_has_spatial && descendant_has_spatial`) so `<owner>/_i_s/` is swept
        // once the descendant later drops its spatial index or is dropped.
        let mut descendant_only = ActiveIndexSet::default();
        descendant_only.record(
            &make_table_index("spa_a", "spa_v2_clone", TableIndexType::Spatial),
            false,
        );
        assert!(!descendant_only.owner_has_spatial);
        assert!(descendant_only.descendant_has_spatial);
        assert!(descendant_only.is_reclaimable(
            "spa_a",
            "spa_v1_owner",
            &MarkedDeletedIndexType::SPATIAL
        ));
        assert!(!descendant_only.is_reclaimable(
            "spa_a",
            "spa_v2_clone",
            &MarkedDeletedIndexType::SPATIAL
        ));

        // Bloom/Ngram/Aggregating tombstones are always reclaimable.
        assert!(active.is_reclaimable("b", "v1", &MarkedDeletedIndexType::BLOOM));
        assert!(active.is_reclaimable("n", "v1", &MarkedDeletedIndexType::NGRAM));
    }

    #[test]
    fn test_effective_dropped_index_retention_respects_table_options() {
        let mut info = TableInfo::default();
        let session = Duration::days(1);

        // Default falls back to session setting.
        assert_eq!(
            effective_dropped_index_retention(&info, session, false),
            session
        );

        // Table-level retention overrides session setting for VACUUM ALL, not `only_inverted`.
        info.meta.options.insert(
            FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS.to_string(),
            "72".to_string(),
        );
        assert_eq!(
            effective_dropped_index_retention(&info, Duration::zero(), false),
            Duration::hours(72)
        );
        assert_eq!(
            effective_dropped_index_retention(&info, Duration::zero(), true),
            Duration::zero()
        );

        // Transient tables ignore table-level retention hours and always use zero retention.
        info.meta
            .options
            .insert("TRANSIENT".to_string(), "true".to_string());
        assert_eq!(
            effective_dropped_index_retention(&info, session, false),
            Duration::zero()
        );
    }
}
