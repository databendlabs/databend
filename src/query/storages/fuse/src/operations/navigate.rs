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
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_ast::parser::parse_cluster_key_exprs;
use databend_common_catalog::table::NavigationPoint;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::TableDataType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableStatistics;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_sql::ApproxDistinctColumns;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::analyze_cluster_keys;
use databend_common_sql::bind_normalized_key_exprs;
use databend_common_sql::binder::validate_constraints_by_schema;
use databend_common_sql::binder::validate_security_policies_by_schema;
use databend_common_sql::binder::validate_table_indexes_by_schema;
use databend_common_sql::validate_stored_ttl_expr;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VACUUM2_OBJECT_KEY_PREFIX;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::ClusterType;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_FREQUENCY_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_APPROX_DISTINCT_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_BLOOM_INDEX_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_CLUSTER_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_TABLE_ID;
use futures::TryStreamExt;
use opendal::EntryMode;

use crate::FUSE_TBL_SNAPSHOT_PREFIX;
use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SnapshotsIO;
use crate::io::TableMetaLocationGenerator;
use crate::io::snapshot_history;
use crate::operations::check_table_ref_access;

#[derive(Clone, Copy)]
pub enum SnapshotSchema {
    Current,
    Historical,
}

impl FuseTable {
    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn navigate_to_point(
        &self,
        ctx: &Arc<dyn TableContext>,
        point: &NavigationPoint,
    ) -> Result<Arc<FuseTable>> {
        match point {
            NavigationPoint::SnapshotID(snapshot_id) => {
                self.navigate_to_snapshot(ctx, snapshot_id.as_str()).await
            }
            NavigationPoint::TimePoint(time_point) => {
                let Some(location) = self.snapshot_loc() else {
                    return Err(ErrorCode::TableHistoricalDataNotFound(
                        "Empty Table has no historical data",
                    ));
                };
                self.navigate_to_time_point(ctx, location, *time_point)
                    .await
            }
            NavigationPoint::StreamInfo(info) => {
                let location = self.stream_snapshot_location(info)?;
                self.load_table_by_location(ctx, location).await
            }
            NavigationPoint::TableTag(tag_name) => {
                let snapshot_loc = self.get_tag_snapshot_location(ctx, tag_name).await?;
                let (snapshot, format_version) = Self::read_navigation_snapshot(
                    snapshot_loc,
                    self.get_operator(),
                    &format!("TAG '{tag_name}'"),
                )
                .await?;
                self.load_table_by_snapshot(
                    snapshot.as_ref(),
                    format_version,
                    ctx.get_settings().get_s3_storage_class()?,
                )
            }
        }
    }

    #[async_backtrace::framed]
    async fn load_table_by_location(
        &self,
        ctx: &Arc<dyn TableContext>,
        location: Option<String>,
    ) -> Result<Arc<FuseTable>> {
        let Some(snapshot_loc) = location else {
            let mut table_info = self.table_info.clone();
            table_info.meta.options.remove(OPT_KEY_SNAPSHOT_LOCATION);
            table_info.meta.statistics = TableStatistics::default();
            let table = FuseTable::create_without_refresh_table_info(
                table_info,
                ctx.get_settings().get_s3_storage_class()?,
            )?;
            return Ok(table.into());
        };
        let (snapshot, format_version) =
            Self::read_navigation_snapshot(snapshot_loc, self.get_operator(), "STREAM").await?;
        self.load_table_by_snapshot(
            snapshot.as_ref(),
            format_version,
            ctx.get_settings().get_s3_storage_class()?,
        )
    }

    #[async_backtrace::framed]
    pub async fn navigate_to_time_point(
        &self,
        ctx: &Arc<dyn TableContext>,
        location: String,
        time_point: DateTime<Utc>,
    ) -> Result<Arc<FuseTable>> {
        self.find(ctx, location, |snapshot| {
            if let Some(ts) = snapshot.timestamp {
                ts <= time_point
            } else {
                false
            }
        })
        .await
    }

    #[async_backtrace::framed]
    async fn navigate_to_snapshot(
        &self,
        ctx: &Arc<dyn TableContext>,
        snapshot_id: &str,
    ) -> Result<Arc<FuseTable>> {
        let Some(location) = self.snapshot_loc() else {
            return Err(ErrorCode::TableHistoricalDataNotFound(
                "Empty Table has no historical data",
            ));
        };

        self.find(ctx, location, |snapshot| {
            snapshot
                .snapshot_id
                .simple()
                .to_string()
                .as_str()
                .starts_with(snapshot_id)
        })
        .await
    }

    #[async_backtrace::framed]
    pub async fn find<P>(
        &self,
        ctx: &Arc<dyn TableContext>,
        location: String,
        pred: P,
    ) -> Result<Arc<FuseTable>>
    where
        P: FnMut(&TableSnapshot) -> bool,
    {
        if let Some((snapshot, format_version)) =
            self.find_snapshot_with_version(ctx, location, pred).await?
        {
            self.load_table_by_snapshot(
                snapshot.as_ref(),
                format_version,
                ctx.get_settings().get_s3_storage_class()?,
            )
        } else {
            Err(ErrorCode::TableHistoricalDataNotFound(
                "No historical data found at given point",
            ))
        }
    }

    /// Load the table instance by the snapshot
    pub fn load_table_by_snapshot(
        &self,
        snapshot: &TableSnapshot,
        format_version: u64,
        s3_storage_class: S3StorageClass,
    ) -> Result<Arc<FuseTable>> {
        self.load_snapshot_table(
            snapshot,
            format_version,
            s3_storage_class,
            SnapshotSchema::Historical,
        )
    }

    pub(super) fn load_snapshot_table(
        &self,
        snapshot: &TableSnapshot,
        format_version: u64,
        s3_storage_class: S3StorageClass,
        schema: SnapshotSchema,
    ) -> Result<Arc<FuseTable>> {
        // The `seq` of ident that we cloned here is JUST a place holder
        // we should NOT use it other than a pure place holder.
        let mut table_info = self.table_info.clone();

        // There are more to be kept in snapshot, like engine_options, ordering keys...
        // or we could just keep a clone of TableMeta in the snapshot.
        //
        // currently, here are what we can recovery from the snapshot:

        // 1. the table schema
        // 2. the table option `snapshot_location`
        let loc = self
            .meta_location_generator
            .gen_snapshot_location(&snapshot.snapshot_id, format_version)?;

        if matches!(schema, SnapshotSchema::Historical)
            && self.apply_snapshot_metadata_to_meta(&mut table_info.meta, snapshot)?
        {
            // Read-only Time Travel discards root-specific virtual metadata and applies
            // best-effort policy projection, unlike persistent CLONE.
            table_info.meta.virtual_schema = None;
            table_info.meta.column_mask_policy = None;
            table_info.meta.row_access_policy = None;
            self.apply_navigation_metadata(&mut table_info.meta)?;
        }
        Self::apply_snapshot_statistics(&mut table_info.meta, snapshot);
        table_info
            .meta
            .options
            .insert(OPT_KEY_SNAPSHOT_LOCATION.to_owned(), loc);

        // let's instantiate it
        let table = FuseTable::create_without_refresh_table_info(table_info, s3_storage_class)?;
        Ok(table.into())
    }

    #[async_backtrace::framed]
    pub async fn navigate_to_point_unchecked(
        &self,
        ctx: &Arc<dyn TableContext>,
        point: &NavigationPoint,
    ) -> Result<Arc<FuseTable>> {
        match point {
            NavigationPoint::SnapshotID(snapshot_id) => {
                self.navigate_to_snapshot_unchecked(ctx, snapshot_id.as_str())
                    .await
            }
            NavigationPoint::TimePoint(time_point) => {
                self.navigate_to_time_point_unchecked(ctx, *time_point)
                    .await
            }
            _ => self.navigate_to_point(ctx, point).await,
        }
    }

    #[async_backtrace::framed]
    async fn navigate_to_snapshot_unchecked(
        &self,
        ctx: &Arc<dyn TableContext>,
        snapshot_id: &str,
    ) -> Result<Arc<FuseTable>> {
        let prefix = self.snapshot_prefix();
        let op = self.get_operator();
        let s3_storage_class = ctx.get_settings().get_s3_storage_class()?;

        let vacuum_prefixes = [VACUUM2_OBJECT_KEY_PREFIX, ""];
        let suffixes = [
            "_v5.mpk",
            "_v4.mpk",
            "_v3.bincode",
            "_v2.json",
            "_v1.json",
            "",
        ];

        for vac_prefix in &vacuum_prefixes {
            for suffix in &suffixes {
                let location = format!("{}{}{}{}", prefix, vac_prefix, snapshot_id, suffix);
                match SnapshotsIO::read_snapshot(location, op.clone(), CachePolicy::DEFAULT).await {
                    Ok((snapshot, format_version)) => {
                        return self.load_table_by_snapshot(
                            snapshot.as_ref(),
                            format_version,
                            s3_storage_class,
                        );
                    }
                    Err(e) if e.code() == ErrorCode::STORAGE_NOT_FOUND => continue,
                    Err(e) => return Err(e),
                }
            }
        }

        Err(ErrorCode::TableHistoricalDataNotFound(
            "Snapshot not found with NO_CHECK",
        ))
    }

    #[async_backtrace::framed]
    async fn navigate_to_time_point_unchecked(
        &self,
        ctx: &Arc<dyn TableContext>,
        time_point: DateTime<Utc>,
    ) -> Result<Arc<FuseTable>> {
        let snapshot_prefix = self.snapshot_prefix();
        let op = self.get_operator();
        let s3_storage_class = ctx.get_settings().get_s3_storage_class()?;

        // NO_CHECK only works with V4/V5 snapshots (UUID v7 temporal ordering).
        if let Some(loc) = self.snapshot_loc() {
            if !loc.ends_with("_v4.mpk") && !loc.ends_with("_v5.mpk") {
                return Err(ErrorCode::TableHistoricalDataNotFound(
                    "NO_CHECK requires V4 format snapshots (UUID v7)",
                ));
            }
        }

        let ts_millis = time_point.timestamp_millis();
        if ts_millis < 0 {
            return Err(ErrorCode::TableHistoricalDataNotFound(
                "NO_CHECK does not support timestamps before 1970-01-01",
            ));
        }
        // Use all-zero random bytes to produce the minimum UUID for this millisecond.
        // This is intentional: any snapshot at the same millisecond sorts after this
        // boundary, so we always return its predecessor (ts < time_point semantics).
        let target_uuid =
            uuid::Builder::from_unix_timestamp_millis(ts_millis as u64, &[0u8; 10]).into_uuid();
        let start_after_key = format!(
            "{}{}{}",
            snapshot_prefix,
            VACUUM2_OBJECT_KEY_PREFIX,
            target_uuid.as_simple()
        );

        let has_start_after = op.info().full_capability().list_with_start_after;

        let mut lister = if has_start_after {
            op.lister_with(&snapshot_prefix)
                .start_after(&start_after_key)
                .await?
        } else {
            op.lister_with(&snapshot_prefix).await?
        };

        let abort_checker = ctx.clone().get_abort_checker();
        let mut first_snapshot_after = None;
        while let Some(entry) = lister.try_next().await? {
            abort_checker
                .try_check_aborting()
                .with_context(|| "navigate_to_time_point_unchecked")?;
            if entry.metadata().mode() == EntryMode::FILE {
                let path = entry.path().to_string();
                if path.ends_with("_v4.mpk") || path.ends_with("_v5.mpk") {
                    if !has_start_after && path.as_str() <= start_after_key.as_str() {
                        continue;
                    }
                    first_snapshot_after = Some(path);
                    break;
                }
            }
        }

        match first_snapshot_after {
            Some(location) => {
                let (snapshot, _format_version) =
                    Self::read_navigation_snapshot(location, op.clone(), "TIMESTAMP with NO_CHECK")
                        .await?;

                match snapshot.prev_snapshot_id {
                    Some((prev_id, prev_ver)) => {
                        if prev_ver < TableSnapshot::VERSION {
                            return Err(ErrorCode::TableHistoricalDataNotFound(
                                "NO_CHECK cannot navigate to pre-V4 snapshots \
                                 in mixed-format tables",
                            ));
                        }
                        let prev_location = self
                            .meta_location_generator()
                            .gen_snapshot_location(&prev_id, prev_ver)?;
                        let (prev_snapshot, prev_format_version) = Self::read_navigation_snapshot(
                            prev_location,
                            op,
                            "TIMESTAMP with NO_CHECK",
                        )
                        .await?;
                        self.load_table_by_snapshot(
                            prev_snapshot.as_ref(),
                            prev_format_version,
                            s3_storage_class,
                        )
                    }
                    None => Err(ErrorCode::TableHistoricalDataNotFound(
                        "No historical data found at given point \
                         (timestamp is before the earliest snapshot)",
                    )),
                }
            }
            None => {
                let Some(location) = self.snapshot_loc() else {
                    return Err(ErrorCode::TableHistoricalDataNotFound(
                        "Empty Table has no historical data",
                    ));
                };
                let (snapshot, format_version) =
                    Self::read_navigation_snapshot(location, op, "TIMESTAMP with NO_CHECK").await?;
                self.load_table_by_snapshot(snapshot.as_ref(), format_version, s3_storage_class)
            }
        }
    }

    /// Read a snapshot that a navigation point (TAG, STREAM, NO_CHECK lookup, revert target)
    /// resolved to.
    ///
    /// The snapshot chain and the pointers into it (tags, streams, predecessor ids) can
    /// outlive the objects once vacuum removes them. A missing object is therefore a
    /// "historical data is gone" condition and is reported as
    /// `TableHistoricalDataNotFound`, never as a raw `StorageNotFound` from the object
    /// store. Every navigation path that reads a snapshot by location goes through here.
    pub async fn read_navigation_snapshot(
        location: String,
        op: opendal::Operator,
        point: &str,
    ) -> Result<(Arc<TableSnapshot>, u64)> {
        match SnapshotsIO::read_snapshot(location.clone(), op, CachePolicy::DEFAULT).await {
            Ok(v) => Ok(v),
            Err(e) if e.code() == ErrorCode::STORAGE_NOT_FOUND => {
                Err(ErrorCode::TableHistoricalDataNotFound(format!(
                    "No historical data found at {point}: snapshot {location} is missing \
                     (possibly vacuumed)"
                )))
            }
            Err(e) => Err(e),
        }
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn navigate_to_location(
        &self,
        ctx: Arc<dyn TableContext>,
        point: &NavigationPoint,
    ) -> Result<Option<String>> {
        match point {
            NavigationPoint::SnapshotID(snapshot_id) => {
                // Because the user explicitly asked for a specific snapshot,
                // we treat "not found" as an error instead of silently returning None.
                let Some(location) = self.snapshot_loc() else {
                    return Err(ErrorCode::TableHistoricalDataNotFound(
                        "Empty Table has no historical data",
                    ));
                };
                let loc = self
                    .find_location(&ctx, location, |snapshot| {
                        snapshot
                            .snapshot_id
                            .simple()
                            .to_string()
                            .as_str()
                            .starts_with(snapshot_id)
                    })
                    .await?;
                Ok(Some(loc))
            }
            NavigationPoint::TimePoint(time_point) => {
                // An empty table has no location. Otherwise, propagate lookup errors: callers
                // must not publish an empty state when history is unavailable or unreadable.
                let Some(location) = self.snapshot_loc() else {
                    return Ok(None);
                };
                let loc = self
                    .find_location(&ctx, location, |snapshot| {
                        if let Some(ts) = snapshot.timestamp {
                            ts <= *time_point
                        } else {
                            false
                        }
                    })
                    .await?;
                Ok(Some(loc))
            }
            NavigationPoint::StreamInfo(stream_info) => {
                let options = stream_info.options();
                let stream_table_id = options
                    .get(OPT_KEY_SOURCE_TABLE_ID)
                    .ok_or_else(|| ErrorCode::Internal("table id must be set"))?
                    .parse::<u64>()?;
                if stream_table_id != self.table_info.ident.table_id {
                    return Err(ErrorCode::IllegalStream(format!(
                        "The stream '{}' is not match the table '{}'",
                        stream_info.desc, self.table_info.desc
                    )));
                }
                Ok(options.get(OPT_KEY_SNAPSHOT_LOCATION).cloned())
            }
            NavigationPoint::TableTag(tag_name) => {
                let snapshot_loc = self.get_tag_snapshot_location(&ctx, tag_name).await?;
                Ok(Some(snapshot_loc))
            }
        }
    }

    #[async_backtrace::framed]
    pub async fn find_location<P>(
        &self,
        ctx: &Arc<dyn TableContext>,
        location: String,
        pred: P,
    ) -> Result<String>
    where
        P: FnMut(&TableSnapshot) -> bool,
    {
        let Some((snapshot, format_version)) =
            self.find_snapshot_with_version(ctx, location, pred).await?
        else {
            return Err(ErrorCode::TableHistoricalDataNotFound(
                "No historical data found at given point",
            ));
        };

        let snapshot_location = self
            .meta_location_generator
            .gen_snapshot_location(&snapshot.snapshot_id, format_version)?;
        Ok(snapshot_location)
    }

    fn snapshot_prefix(&self) -> String {
        format!(
            "{}/{}/",
            self.meta_location_generator().prefix(),
            FUSE_TBL_SNAPSHOT_PREFIX,
        )
    }

    fn stream_snapshot_location(&self, stream_info: &TableInfo) -> Result<Option<String>> {
        let options = stream_info.options();
        let stream_table_id = options
            .get(OPT_KEY_SOURCE_TABLE_ID)
            .ok_or_else(|| ErrorCode::Internal("table id must be set"))?
            .parse::<u64>()?;
        if stream_table_id != self.table_info.ident.table_id {
            return Err(ErrorCode::IllegalStream(format!(
                "The stream '{}' is not match the table '{}'",
                stream_info.desc, self.table_info.desc
            )));
        }
        Ok(options.get(OPT_KEY_SNAPSHOT_LOCATION).cloned())
    }

    async fn find_snapshot_with_version<P>(
        &self,
        ctx: &Arc<dyn TableContext>,
        location: String,
        mut pred: P,
    ) -> Result<Option<(Arc<TableSnapshot>, u64)>>
    where
        P: FnMut(&TableSnapshot) -> bool,
    {
        let abort_checker = ctx.clone().get_abort_checker();
        let snapshot_version = TableMetaLocationGenerator::snapshot_version(location.as_str());
        let snapshots = FuseCaches::instance()
            .snapshots
            .with_policy(ctx.cache_policy());
        // grab the table history as stream
        // snapshots are order by timestamp DESC.
        let mut snapshot_stream = snapshot_history(
            &snapshots,
            self.get_operator(),
            location,
            snapshot_version,
            self.meta_location_generator().clone(),
        );

        // Find the snapshot which matches the given `time_point`.
        while let Some((snapshot, format_version)) = snapshot_stream.try_next().await? {
            abort_checker
                .try_check_aborting()
                .with_context(|| "failed to find snapshot")?;
            if pred(snapshot.as_ref()) {
                return Ok(Some((snapshot, format_version)));
            }
        }

        Ok(None)
    }

    async fn get_tag_snapshot_location(
        &self,
        ctx: &Arc<dyn TableContext>,
        tag_name: &str,
    ) -> Result<String> {
        check_table_ref_access(ctx.as_ref())?;
        let catalog = ctx.get_catalog(self.table_info.catalog()).await?;
        let table_tag = catalog
            .get_table_tag(self.table_info.ident.table_id, tag_name, false)
            .await?
            .ok_or_else(|| {
                ErrorCode::UnknownReference(format!(
                    "Unknown TAG '{}' in table {}",
                    tag_name, self.table_info.desc
                ))
            })?;
        Ok(table_tag.data.snapshot_loc)
    }

    /// Project snapshot metadata and clear incompatible bloom/HLL options when the schema changes.
    /// Returns whether the schema changed. Constraints, indexes and policies remain untouched;
    /// callers validate them before publication or apply the read-only Time Travel projection.
    ///
    /// This does not prepare `virtual_schema` or the legacy name-based `column_mask_policy` and
    /// `row_access_policy` fields. Time Travel and FLASHBACK clear these fields when the schema
    /// changes, before their path-specific projection or validation. CLONE must instead call
    /// `prepare_persistent_navigation_metadata` and `validate_persistent_navigation_metadata`,
    /// even when the schema is unchanged: reject unsupported legacy policies rather than silently
    /// dropping protection, and retain compatible virtual-column definitions but reset progress.
    pub(crate) fn apply_snapshot_metadata_to_meta(
        &self,
        table_meta: &mut TableMeta,
        snapshot: &TableSnapshot,
    ) -> Result<bool> {
        let snapshot_cluster_key_meta = snapshot.cluster_key_meta.clone();
        let cluster_key_meta = match snapshot.cluster_type {
            Some(ClusterType::Linear | ClusterType::Hilbert) => snapshot_cluster_key_meta,
            None if snapshot_cluster_key_meta == self.table_info.meta.cluster_key_meta() => {
                snapshot_cluster_key_meta
            }
            None => None,
        };
        match snapshot.cluster_type {
            Some(cluster_type) if cluster_key_meta.is_some() => {
                table_meta
                    .options
                    .insert(OPT_KEY_CLUSTER_TYPE.to_owned(), cluster_type.to_string());
            }
            _ => {
                table_meta.options.remove(OPT_KEY_CLUSTER_TYPE);
            }
        }
        table_meta.cluster_key = None;
        table_meta.cluster_key_v2 = cluster_key_meta;

        let mut historical_schema = snapshot.schema.clone();
        historical_schema.next_column_id = self
            .table_info
            .meta
            .schema
            .next_column_id()
            .max(historical_schema.next_column_id());

        let schema_changed = table_meta.schema.as_ref() != &historical_schema;
        if schema_changed {
            table_meta.fill_field_comments();
            let comment_by_column_id = table_meta
                .schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        field.column_id(),
                        table_meta
                            .field_comments
                            .get(index)
                            .cloned()
                            .unwrap_or_default(),
                    )
                })
                .collect::<BTreeMap<_, _>>();

            table_meta.schema = Arc::new(historical_schema);
            table_meta.field_comments = snapshot
                .schema
                .fields()
                .iter()
                .map(|field| {
                    comment_by_column_id
                        .get(&field.column_id())
                        .cloned()
                        .unwrap_or_default()
                })
                .collect();
        }

        // These settings are owned by columns. Project them by stable ColumnId; settings for
        // columns that do not exist in the historical structure are not applicable.
        let column_ids = table_meta.schema.to_column_ids();
        table_meta
            .field_stats_truncate_len
            .retain(|column_id, _| column_ids.contains(column_id));
        if !schema_changed {
            return Ok(false);
        }

        // Column-selection options must remain applicable to the projected schema.
        if let Some(value) = table_meta.options.get(OPT_KEY_APPROX_DISTINCT_COLUMNS) {
            if let ApproxDistinctColumns::Specify(cols) = value.parse::<ApproxDistinctColumns>()? {
                let compatible = cols.iter().all(|col| {
                    table_meta
                        .schema
                        .field_with_name(col)
                        .map(|field| RangeIndex::supported_table_type(field.data_type()))
                        .unwrap_or(false)
                });

                if !compatible {
                    table_meta.options.remove(OPT_KEY_APPROX_DISTINCT_COLUMNS);
                }
            }
        }

        if let Some(value) = table_meta.options.get(OPT_KEY_BLOOM_INDEX_COLUMNS) {
            if let BloomIndexColumns::Specify(cols) = value.parse::<BloomIndexColumns>()? {
                let compatible = cols.iter().all(|col| {
                    table_meta
                        .schema
                        .field_with_name(col)
                        .map(|field| BloomIndex::supported_type(field.data_type()))
                        .unwrap_or(false)
                });

                if !compatible {
                    table_meta.options.remove(OPT_KEY_BLOOM_INDEX_COLUMNS);
                }
            }
        }

        Ok(true)
    }

    fn apply_navigation_metadata(&self, table_meta: &mut TableMeta) -> Result<()> {
        let column_ids = table_meta.schema.to_column_ids();
        table_meta.indexes.retain(|_, index| {
            index
                .column_ids
                .iter()
                .all(|column_id| column_ids.contains(column_id))
        });

        let mut broken_mask_column_ids = Vec::new();
        // Time travel may drop policy metadata from the derived table when the target column
        // disappeared, but still rejects partially broken references.
        table_meta
            .column_mask_policy_columns_ids
            .retain(|column_id, policy_map| {
                if !column_ids.contains(column_id) {
                    return false;
                }
                if !policy_map
                    .columns_ids
                    .iter()
                    .all(|id| column_ids.contains(id))
                {
                    broken_mask_column_ids.push(*column_id);
                }
                true
            });
        if !broken_mask_column_ids.is_empty() {
            return Err(ErrorCode::IllegalReference(format!(
                "Cannot navigate to target snapshot: masking policy on column ID(s) {:?} \
                 references columns that do not exist in the target schema. \
                 Please unset the masking policy before proceeding.",
                broken_mask_column_ids
            )));
        }

        // Time travel navigation can clear a policy if all its referenced columns disappeared,
        // but rejects partially missing references.
        if let Some(policy_map) = &table_meta.row_access_policy_columns_ids {
            let present_count = policy_map
                .columns_ids
                .iter()
                .filter(|id| column_ids.contains(id))
                .count();
            if present_count == 0 {
                table_meta.row_access_policy_columns_ids = None;
            } else if present_count < policy_map.columns_ids.len() {
                return Err(ErrorCode::IllegalReference(
                    "Cannot navigate to target snapshot: row access policy references \
                     columns that partially do not exist in the target schema. \
                     Please drop the row access policy before proceeding."
                        .to_string(),
                ));
            }
        }

        Ok(())
    }

    /// Prepare metadata that will be persisted against a selected snapshot data root.
    ///
    /// Reject legacy name-based policy metadata rather than silently removing its protection.
    /// Virtual-column progress is tied to the previous root; compatible definitions remain
    /// valid for the selected schema and will be rebuilt lazily.
    pub(crate) fn prepare_persistent_navigation_metadata(table_meta: &mut TableMeta) -> Result<()> {
        if table_meta.row_access_policy.is_some()
            || table_meta
                .column_mask_policy
                .as_ref()
                .is_some_and(|policies| !policies.is_empty())
        {
            return Err(ErrorCode::InvalidArgument(
                "Cannot persist historical metadata with legacy security policies; migrate the policies before CLONE",
            ));
        }
        table_meta.column_mask_policy = None;

        let column_ids = table_meta.schema.to_column_ids();
        if let Some(virtual_schema) = &mut table_meta.virtual_schema {
            virtual_schema
                .fields
                .retain(|field| column_ids.contains(&field.source_column_id));
            virtual_schema.number_of_blocks = 0;
            if virtual_schema.fields.is_empty() {
                table_meta.virtual_schema = None;
            }
        }
        Ok(())
    }

    /// Validate current semantic metadata against a projected snapshot structure.
    ///
    /// CLONE uses this after projecting field-owned metadata.
    /// Table-level definitions fail closed when any reference or type cannot be resolved.
    pub async fn validate_persistent_navigation_metadata(
        &self,
        ctx: Arc<dyn TableContext>,
        table_meta: &TableMeta,
        operation: &str,
    ) -> Result<()> {
        if let Some(ttl) = &table_meta.ttl {
            validate_stored_ttl_expr(ctx.clone(), table_meta.schema.clone(), ttl).map_err(|e| {
                ErrorCode::IllegalReference(format!(
                    "Cannot {operation} the selected snapshot: TTL '{ttl}' is invalid for the \
                     target schema: {}. Please REMOVE TTL before proceeding.",
                    e.message()
                ))
            })?;
        }

        validate_constraints_by_schema(ctx.clone(), &table_meta.constraints, &table_meta.schema)?;

        validate_table_indexes_by_schema(&table_meta.indexes, table_meta.schema.clone()).map_err(
            |err| {
                ErrorCode::IllegalReference(format!(
                    "Cannot {operation} the selected snapshot: {}",
                    err.message()
                ))
            },
        )?;

        if let Some(virtual_schema) = &table_meta.virtual_schema {
            for virtual_field in &virtual_schema.fields {
                let source_field = table_meta
                    .schema
                    .field_of_column_id(virtual_field.source_column_id)
                    .map_err(|_| {
                        ErrorCode::IllegalReference(format!(
                            "Cannot {operation} the selected snapshot: virtual column '{}' references missing source column ID {}",
                            virtual_field.name, virtual_field.source_column_id
                        ))
                    })?;
                if source_field.data_type().remove_nullable() != TableDataType::Variant {
                    return Err(ErrorCode::VirtualColumnError(format!(
                        "Cannot {operation} the selected snapshot: virtual column '{}' requires VARIANT source column '{}', but its type is {}",
                        virtual_field.name,
                        source_field.name(),
                        source_field.data_type()
                    )));
                }
            }
        }

        validate_security_policies_by_schema(ctx.clone(), table_meta, operation).await?;

        let cluster_key = table_meta.cluster_key_str();
        let partition_key = table_meta.options.get(OPT_KEY_PARTITION_BY);
        if cluster_key.is_some() || partition_key.is_some() {
            let mut target = self.clone();
            target.table_info.meta = table_meta.clone();
            let target: Arc<dyn Table> = Arc::new(target);
            if let Some(cluster_key) = cluster_key {
                // Persisted cluster keys are already normalized; resolve them with the session's
                // name resolution settings like other stored key re-analysis paths.
                let names = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
                analyze_cluster_keys(ctx.clone(), target.clone(), cluster_key, &names).map_err(|err| {
                    ErrorCode::InvalidClusterKeys(format!(
                        "Cannot {operation} the selected snapshot: cluster key is incompatible with its schema: {}",
                        err.message()
                    ))
                })?;
            }
            if let Some(partition_key) = partition_key {
                let expressions = parse_cluster_key_exprs(partition_key)?;
                bind_normalized_key_exprs(ctx, target, expressions).map_err(|err| {
                    ErrorCode::IllegalReference(format!(
                        "Cannot {operation} the selected snapshot: partition key is incompatible with its schema: {}",
                        err.message()
                    ))
                })?;
            }
        }

        if let Some(value) = table_meta.options.get(OPT_KEY_BLOOM_INDEX_COLUMNS) {
            BloomIndexColumns::verify_definition(
                value,
                table_meta.schema.clone(),
                BloomIndex::supported_type,
            )?;
        }
        for key in [
            OPT_KEY_APPROX_DISTINCT_COLUMNS,
            OPT_KEY_ANALYZE_FREQUENCY_COLUMNS,
        ] {
            if let Some(value) = table_meta.options.get(key) {
                ApproxDistinctColumns::verify_definition(
                    value,
                    table_meta.schema.clone(),
                    RangeIndex::supported_table_type,
                )?;
            }
        }

        Ok(())
    }

    pub(crate) fn apply_snapshot_statistics(table_meta: &mut TableMeta, snapshot: &TableSnapshot) {
        let summary = &snapshot.summary;
        table_meta.statistics = TableStatistics {
            number_of_rows: summary.row_count,
            data_bytes: summary.uncompressed_byte_size,
            compressed_data_bytes: summary.compressed_byte_size,
            index_data_bytes: summary.index_size,
            bloom_index_size: summary.bloom_index_size,
            ngram_index_size: summary.ngram_index_size,
            inverted_index_size: summary.inverted_index_size,
            vector_index_size: summary.vector_index_size,
            virtual_column_size: summary.virtual_column_size,
            number_of_segments: Some(snapshot.segments.len() as u64),
            number_of_blocks: Some(summary.block_count),
        };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::VariantDataType;
    use databend_common_expression::VirtualDataField;
    use databend_common_expression::VirtualDataSchema;
    use databend_common_meta_app::schema::SecurityPolicyColumnMap;
    use databend_common_meta_app::schema::TableMeta;

    use crate::FuseTable;

    #[test]
    fn test_prepare_persistent_navigation_metadata_filters_virtual_schema() {
        // Legacy policy rejection is covered by the CLONE integration test.
        let policy = SecurityPolicyColumnMap::new(7, vec![1]);
        let mut table_meta = TableMeta {
            schema: Arc::new(TableSchema::new_from_column_ids(
                vec![TableField::new_from_column_id(
                    "payload",
                    TableDataType::Variant,
                    1,
                )],
                Default::default(),
                2,
            )),
            column_mask_policy_columns_ids: [(1, policy.clone())].into(),
            row_access_policy_columns_ids: Some(policy.clone()),
            virtual_schema: Some(VirtualDataSchema {
                fields: vec![
                    VirtualDataField {
                        name: "payload['kept']".to_string(),
                        data_types: vec![VariantDataType::String],
                        source_column_id: 1,
                        column_id: 100,
                    },
                    VirtualDataField {
                        name: "removed['field']".to_string(),
                        data_types: vec![VariantDataType::String],
                        source_column_id: 2,
                        column_id: 101,
                    },
                ],
                metadata: Default::default(),
                next_column_id: 102,
                number_of_blocks: 42,
            }),
            ..Default::default()
        };

        FuseTable::prepare_persistent_navigation_metadata(&mut table_meta).unwrap();

        // ID-based policies are kept as-is; virtual columns whose source column is gone are
        // dropped and the block progress is reset for the new root.
        assert_eq!(
            table_meta.column_mask_policy_columns_ids.get(&1),
            Some(&policy)
        );
        assert_eq!(table_meta.row_access_policy_columns_ids, Some(policy));
        let virtual_schema = table_meta.virtual_schema.as_ref().unwrap();
        assert_eq!(virtual_schema.fields.len(), 1);
        assert_eq!(virtual_schema.fields[0].source_column_id, 1);
        assert_eq!(virtual_schema.number_of_blocks, 0);
    }
}
