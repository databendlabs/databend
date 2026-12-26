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

//! Pruning the segments and blocks of a scan with SECONDARY indexes.
//!
//! A filter `F` on the base table implies a condition `P` on the indexed column alone. A
//! block is kept if the index rows matching `P` name it (`H`, the hits), or if the block
//! directory does not cover it (written after the last refresh):
//!
//! ```text
//! candidates = Q − (D − H)
//! ```
//!
//! The plan pins the hidden table of each usable index to one snapshot `I`
//! ([`pin_secondary_indexes`]); each node computes the complete hit set from that snapshot
//! and looks up only the relevant directory row groups. A segment the directory
//! covers is dropped if no hit is in it, without reading its metadata; the blocks of a kept
//! segment are dropped if covered and not hit. A failure to read the index disables it, and
//! the scan prunes as without it.
//!
//! A hit block holds a key that matches `P`. If `P` holds every conjunct of the filter that
//! reads the indexed column, the Bloom filters of the column cannot drop the block, and the
//! scan does not read them for it ([`KeptBlock::bloom_proven`]).

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::DefaultExprBinder;
use databend_storages_common_cache::kinds::secondary_index::HitsValue;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use futures::future::BoxFuture;
use log::info;
use log::warn;
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SecondaryIndexCache;
use crate::operations::read::condition_cache;
use crate::pruning::PruningContext;
use crate::pruning::SegmentLocation;
use crate::pruning::check_pruning_aborted;
use crate::pruning::conjunction;
use crate::secondary_index::bind_index_table;
use crate::secondary_index::directory::BlocksReader;
use crate::secondary_index::directory::DirectoryRows;
use crate::secondary_index::directory::read_segments;
use crate::secondary_index::file_uuid;
use crate::secondary_index::index_block_id;
use crate::secondary_index::predicate::bind_to_key;
use crate::secondary_index::predicate::covers;
use crate::secondary_index::predicate::index_predicate;
use crate::segment_zone_map::SegmentZoneMapReader;
use crate::segment_zone_map::prune_segments_by_zone_map;

/// The columns of the hidden table: the index keys and the block IDs.
const KEY_OFFSET: usize = 0;
const BLOCK_ID_OFFSET: usize = 1;

/// The filter of a scan, if it has one.
fn scan_filter(push_downs: &Option<PushDownInfo>) -> Option<Expr<String>> {
    let filters = push_downs.as_ref()?.effective_filters(&BUILTIN_FUNCTIONS)?;
    Some(filters.filter.as_expr(&BUILTIN_FUNCTIONS))
}

/// The indexed column of a SECONDARY index, if the base table can use it for a query.
fn indexed_field<'a>(index: &TableIndex, schema: &'a TableSchema) -> Option<&'a TableField> {
    if index.index_type != TableIndexType::Secondary {
        return None;
    }
    let [column_id] = index.column_ids[..] else {
        return None;
    };
    let field = schema.field_of_column_id(column_id).ok()?;
    match field.computed_expr() {
        Some(ComputedExpr::Virtual(_)) => None,
        _ => Some(field),
    }
}

/// Pins, for a scan of the snapshot `snapshot` of `base`, the hidden table of each SECONDARY
/// index whose column the filter of the scan constrains to its current snapshot `I`, which
/// the scan then prunes with on every node. Skips an index that cannot be used, e.g. one
/// never refreshed, of a column that the snapshot lacks or stores with another type, or that
/// cannot be read; only the query being aborted fails.
pub async fn pin_secondary_indexes(
    ctx: &Arc<dyn TableContext>,
    base: &FuseTable,
    push_downs: &Option<PushDownInfo>,
    snapshot: &TableSnapshot,
) -> Result<Vec<TableInfo>> {
    let indexes = &base.get_table_info().meta.indexes;
    if base.is_column_oriented()
        || !indexes
            .values()
            .any(|i| i.index_type == TableIndexType::Secondary)
    {
        return Ok(vec![]);
    }
    let filter = scan_filter(push_downs);
    let probe_columns = push_downs
        .as_ref()
        .map_or(&[][..], |push| push.runtime_filter_probe_columns.as_slice());
    if filter.is_none() && probe_columns.is_empty() {
        return Ok(vec![]);
    }
    let schema = base.schema();
    let mut pinned = Vec::new();
    for index in indexes.values() {
        let Some(field) = indexed_field(index, &schema) else {
            continue;
        };
        if !probe_columns.contains(&field.column_id())
            && !filter
                .as_ref()
                .is_some_and(|filter| matches!(index_predicate(filter, field.name()), Ok(Some(_))))
        {
            continue;
        }
        match pin_index(ctx, base, index, field, snapshot).await {
            Ok(Some(table_info)) => pinned.push(table_info),
            Ok(None) => {}
            Err(e) => {
                check_pruning_aborted(ctx.as_ref())?;
                warn!(
                    "skip SECONDARY index {} of table {}: {e}",
                    index.name,
                    base.get_table_info().desc
                );
            }
        }
    }
    Ok(pinned)
}

/// The hidden table of `index` at its current snapshot, if it has one with a directory, and
/// its keys have the type of the indexed column in `snapshot`.
async fn pin_index(
    ctx: &Arc<dyn TableContext>,
    base: &FuseTable,
    index: &TableIndex,
    field: &TableField,
    snapshot: &TableSnapshot,
) -> Result<Option<TableInfo>> {
    let Some(column) = indexed_field(index, &snapshot.schema) else {
        return Ok(None);
    };
    // A negative segment decision skips its BlockMeta entirely. Resolve an explicit
    // default before that decision, using the same initial default as REFRESH.
    if field.computed_expr().is_none()
        && field.default_expr().is_some()
        && DefaultExprBinder::try_new(ctx.clone())?
            .get_session_independent_missing_scalar(&base.schema(), field)?
            .is_none()
    {
        return Ok(None);
    }
    let table = bind_index_table(ctx.as_ref(), base, index).await?;
    let hidden = FuseTable::try_from_table(table.as_ref())?;
    let Some(index_snapshot) = hidden.read_table_snapshot().await? else {
        return Ok(None);
    };
    let [key, block_id] = index_snapshot.schema.fields().as_slice() else {
        return Ok(None);
    };
    let compatible = |data_type: &TableDataType| {
        data_type.remove_nullable() == key.data_type().remove_nullable()
    };
    if index_snapshot.block_directory.is_none()
        || block_id.data_type() != &TableDataType::Binary
        || !compatible(column.data_type())
        || !compatible(field.data_type())
    {
        info!(
            "skip SECONDARY index {} of table {}: its snapshot has no directory or keys of type {}",
            index.name,
            base.get_table_info().desc,
            key.data_type()
        );
        return Ok(None);
    }
    Ok(Some(table.get_table_info().clone()))
}

/// What the prune cache key of a scan must add for its pinned index snapshots: a refresh
/// changes the pruning result of the same base table snapshot.
pub fn prune_cache_key(pinned: &[TableInfo]) -> String {
    pinned
        .iter()
        .map(|info| {
            let snapshot = info.options().get(OPT_KEY_SNAPSHOT_LOCATION);
            format!(
                "{}@{}",
                info.ident.table_id,
                snapshot.map_or("", |s| s.as_str())
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// Runtime IN lists currently arrive as an OR of equalities. Use the compact constant-array
/// form for the index scan, whose range pruner searches the exact list of values.
fn runtime_index_predicate(entry: &RuntimeFilterEntry, column: &str) -> Option<Expr<String>> {
    let filter = entry.inlist.as_ref()?;
    if !covers(filter, column) || index_predicate(filter, column).ok()??.column_refs().len() != 1 {
        return None;
    }
    let ty = entry.probe_expr.data_type().remove_nullable();
    let mut values = ColumnBuilder::with_capacity(&ty, entry.inlist_value_count);
    let mut pending = vec![filter];
    while let Some(expr) = pending.pop() {
        let Expr::FunctionCall(call) = expr else {
            return None;
        };
        match (call.function.signature.name.as_str(), call.args.as_slice()) {
            ("or_filters" | "or", args) => pending.extend(args.iter().rev()),
            ("eq", [probe, Expr::Constant(value)]) if probe == &entry.probe_expr => {
                if !value.scalar.is_null() {
                    values.push(value.scalar.as_ref());
                }
            }
            _ => return None,
        }
    }
    if values.len() == 0 {
        return Some(Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Boolean(false),
            data_type: DataType::Boolean,
        }));
    }
    let array = Expr::Constant(Constant {
        span: None,
        data_type: DataType::Array(Box::new(ty)),
        scalar: Scalar::Array(values.build()),
    });
    local_fn!("contains")
        .call(vec![array, entry.probe_expr.clone()])
        .ok()
}

/// Prunes the segments and blocks of a scan with the SECONDARY indexes pinned for it.
pub struct SecondaryIndexPruner {
    indexes: Vec<Arc<IndexPruner>>,
}

impl SecondaryIndexPruner {
    /// `None` if the scan pinned no index of `base`, see [`pin_secondary_indexes`].
    pub fn try_create(
        base: &FuseTable,
        push_downs: &Option<PushDownInfo>,
        pinned: &[TableInfo],
    ) -> Option<Arc<Self>> {
        if pinned.is_empty() {
            return None;
        }
        let filter = scan_filter(push_downs)?;
        Self::from_pinned(base, pinned, |field| {
            let predicate = index_predicate(&filter, field.name()).ok()??;
            Some((predicate, covers(&filter, field.name()), Vec::new()))
        })
    }

    pub(crate) fn for_runtime_filters(
        base: &FuseTable,
        pinned: &[TableInfo],
        entries: &[RuntimeFilterEntry],
    ) -> Option<Arc<Self>> {
        Self::from_pinned(base, pinned, |field| {
            let (exprs, filter_ids): (Vec<_>, Vec<_>) = entries
                .iter()
                .filter(|entry| entry.enabled && (1..=65_536).contains(&entry.inlist_value_count))
                .filter_map(|entry| {
                    let expr = runtime_index_predicate(entry, field.name())?;
                    Some((expr, entry.id))
                })
                .unzip();
            Some((conjunction(exprs).ok()??, false, filter_ids))
        })
    }

    fn from_pinned(
        base: &FuseTable,
        pinned: &[TableInfo],
        predicate_for: impl Fn(&TableField) -> Option<(Expr<String>, bool, Vec<usize>)>,
    ) -> Option<Arc<Self>> {
        let schema = base.schema();
        let mut indexes = Vec::new();
        for table_info in pinned {
            let Some(index) = base.get_table_info().meta.indexes.values().find(|index| {
                index.index_type == TableIndexType::Secondary
                    && index.index_table_id().ok() == Some(table_info.ident.table_id)
            }) else {
                continue;
            };
            let Some(field) = indexed_field(index, &schema) else {
                continue;
            };
            let Some((predicate, covers, runtime_filter_ids)) = predicate_for(field) else {
                continue;
            };
            indexes.push(Arc::new(IndexPruner {
                name: index.name.clone(),
                column_id: field.column_id(),
                is_stored: matches!(field.computed_expr(), Some(ComputedExpr::Stored(_))),
                table_info: table_info.clone(),
                covers,
                runtime_filter_ids,
                predicate,
                coverage: OnceCell::new(),
            }));
        }
        (!indexes.is_empty()).then(|| Arc::new(Self { indexes }))
    }

    /// Whether the segment at `location` may hold a block to keep. Reads no segment metadata.
    pub async fn keep_segment(&self, pruning_ctx: &PruningContext, location: &str) -> Result<bool> {
        Ok(self.segment_coverage(pruning_ctx, location).await? != SegmentCoverage::Missed)
    }

    /// What the indexes tell about the segment at `location`, reading no segment metadata:
    /// `Missed` if one drops it, else `Hit` if one covers it, else `Uncovered`.
    pub async fn segment_coverage(
        &self,
        pruning_ctx: &PruningContext,
        location: &str,
    ) -> Result<SegmentCoverage> {
        let mut result = SegmentCoverage::Uncovered;
        for index in &self.indexes {
            if let Some(coverage) = index.coverage(pruning_ctx).await? {
                match coverage.segment(location) {
                    SegmentCoverage::Missed => return Ok(SegmentCoverage::Missed),
                    SegmentCoverage::Hit => result = SegmentCoverage::Hit,
                    SegmentCoverage::Uncovered => {}
                }
            }
        }
        Ok(result)
    }

    /// The blocks of the segment at `location` to keep, in order, of `blocks`, each
    /// `(position in the segment, meta)`.
    pub async fn prune_blocks(
        pruners: [Option<&Self>; 2],
        pruning_ctx: &PruningContext,
        location: &str,
        blocks: Vec<(usize, Arc<BlockMeta>)>,
    ) -> Result<Vec<KeptBlock>> {
        let mut blocks = blocks
            .into_iter()
            .map(|(position, meta)| KeptBlock {
                position,
                meta,
                bloom_proven: Vec::new(),
                runtime_inlist_proven: Vec::new(),
            })
            .collect::<Vec<_>>();
        for pruner in pruners.into_iter().flatten() {
            for index in &pruner.indexes {
                if blocks.is_empty() {
                    break;
                }
                if let Some(coverage) = index.coverage(pruning_ctx).await? {
                    blocks = index
                        .prune_blocks(pruning_ctx, &coverage, location, blocks)
                        .await?;
                }
            }
        }
        Ok(blocks)
    }
}

/// A block of a scan that the SECONDARY indexes keep.
pub struct KeptBlock {
    /// In the segment.
    pub position: usize,
    pub meta: Arc<BlockMeta>,
    /// The columns whose Bloom filters cannot drop the block: an index on each names it, by
    /// a predicate that holds every conjunct of the filter on the column.
    pub bloom_proven: Vec<ColumnId>,
    /// The runtime IN lists whose Bloom checks cannot drop this block.
    pub runtime_inlist_proven: Vec<usize>,
}

/// One SECONDARY index of a scan.
struct IndexPruner {
    name: String,
    column_id: ColumnId,
    is_stored: bool,
    /// The hidden table, pinned to the snapshot `I`.
    table_info: TableInfo,
    /// `P`, over the indexed column.
    predicate: Expr<String>,
    /// Whether `P` holds every conjunct of the filter on the indexed column.
    covers: bool,
    runtime_filter_ids: Vec<usize>,
    /// Loaded on first use; `None` once the index failed to load.
    coverage: OnceCell<Option<Arc<Coverage>>>,
}

/// What a snapshot of a hidden table tells about the blocks of the base table.
struct Coverage {
    /// `H`: the blocks the index rows that match `P` name.
    hits: HashSet<Uuid>,
    /// The covered segments, ascending in `ids`; a segment's position is its `segment_idx`.
    segments: DirectoryRows,
    /// Whether a hit is in each covered segment, by `segment_idx`.
    hit_segments: Vec<bool>,
    /// `D`: the covered blocks.
    blocks: Arc<BlocksReader>,
}

/// What a SECONDARY index tells about a segment of the base table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentCoverage {
    /// Covered, with a hit in it: of its blocks, the hits are kept.
    Hit,
    /// Covered, without a hit: dropped.
    Missed,
    /// Not covered: of its blocks, the hits and those not covered are kept.
    Uncovered,
}

type CoverageSplit<T> = (Vec<(T, bool)>, Vec<(Uuid, T)>);

impl Coverage {
    /// Finds the segments of the hits. A hit the directory does not map is of an index row of
    /// a block no longer covered: it is kept, as it may be in a segment not covered yet.
    async fn try_new(
        hits: HashSet<Uuid>,
        segments: DirectoryRows,
        blocks: BlocksReader,
    ) -> Result<Self> {
        let mut hit_segments = vec![false; segments.ids.len()];
        if !hits.is_empty() && !segments.ids.is_empty() {
            let mut ids = hits.iter().copied().collect::<Vec<_>>();
            ids.sort();
            for segment_idx in blocks.find_segments(&ids).await?.into_iter().flatten() {
                let hit = hit_segments.get_mut(segment_idx as usize).ok_or_else(|| {
                    ErrorCode::StorageOther(format!(
                        "block directory points at segment {segment_idx}, beyond its {} segments",
                        segments.ids.len()
                    ))
                })?;
                *hit = true;
            }
        }
        Ok(Self {
            hits,
            segments,
            hit_segments,
            blocks: Arc::new(blocks),
        })
    }

    /// Splits the blocks of the segment at `location`, by their `block_id`, into those to keep,
    /// each with whether it is hit, and those to keep unless covered: the blocks of a segment
    /// not covered that are not hit. A block without an ID is not indexed yet, and kept.
    fn split<T>(
        &self,
        location: &str,
        blocks: impl IntoIterator<Item = (Option<Uuid>, T)>,
    ) -> CoverageSplit<T> {
        let covered = self.segment(location) != SegmentCoverage::Uncovered;
        let (mut kept, mut unknown) = (Vec::new(), Vec::new());
        for (id, block) in blocks {
            match id {
                Some(id) if self.hits.contains(&id) => kept.push((block, true)),
                // Every block of a covered segment is covered.
                Some(_) if covered => {}
                Some(id) => unknown.push((id, block)),
                None => kept.push((block, false)),
            }
        }
        (kept, unknown)
    }

    fn segment(&self, location: &str) -> SegmentCoverage {
        let Ok(id) = file_uuid(location) else {
            return SegmentCoverage::Uncovered;
        };
        match self.segments.ids.binary_search(&id) {
            Ok(segment_idx) if self.hit_segments[segment_idx] => SegmentCoverage::Hit,
            Ok(_) => SegmentCoverage::Missed,
            Err(_) => SegmentCoverage::Uncovered,
        }
    }
}

impl IndexPruner {
    async fn coverage(
        self: &Arc<Self>,
        pruning_ctx: &PruningContext,
    ) -> Result<Option<Arc<Coverage>>> {
        let coverage = self
            .coverage
            .get_or_try_init(|| async {
                let index = self.clone();
                let ctx = pruning_ctx.ctx.clone();
                let load = move |permit| async move {
                    let _permit = permit;
                    index.load(ctx).await
                };
                let semaphore = pruning_ctx.pruning_semaphore.clone();
                match pruning_ctx.run_tasks(semaphore, [load]).await {
                    Ok(mut loaded) => Ok(loaded.pop().map(Arc::new)),
                    Err(e) => {
                        pruning_ctx.check_aborting()?;
                        warn!(
                            "skip SECONDARY index {} of index table {}: {e}",
                            self.name, self.table_info.desc
                        );
                        Ok::<_, ErrorCode>(None)
                    }
                }
            })
            .await?;
        Ok(coverage.clone())
    }

    /// Reads the index rows and the directory of the pinned snapshot, concurrently. Boxed: it
    /// prunes the hidden table, whose pruning context has no SECONDARY index.
    fn load(self: Arc<Self>, ctx: Arc<dyn TableContext>) -> BoxFuture<'static, Result<Coverage>> {
        Box::pin(async move {
            let catalog = ctx.get_catalog(self.table_info.catalog()).await?;
            let table = catalog.get_table_by_info(&self.table_info)?;
            let hidden = FuseTable::try_from_table(table.as_ref())?;
            let snapshot = hidden.read_table_snapshot().await?.ok_or_else(|| {
                ErrorCode::StorageOther("the pinned snapshot of the index table is gone")
            })?;
            let directory = snapshot.block_directory.as_ref().ok_or_else(|| {
                ErrorCode::StorageOther("the pinned snapshot of the index table has no directory")
            })?;
            let operator = hidden.get_operator();
            let cache = FuseCaches::instance()
                .secondary_index
                .with_policy(ctx.cache_policy());
            let (hits, segments, blocks) = futures::try_join!(
                self.scan_hits(ctx.clone(), hidden, &snapshot, &cache),
                read_segments(&operator, &directory.segments_location, Some(&cache)),
                BlocksReader::open(
                    &operator,
                    &directory.blocks_location,
                    directory.blocks_footer_offset,
                    Some(cache.clone()),
                ),
            )?;

            let coverage = Coverage::try_new(hits, segments, blocks).await?;
            info!(
                "SECONDARY index {} at snapshot {}: {} hit blocks in {} of {} covered segments",
                self.name,
                snapshot.snapshot_id,
                coverage.hits.len(),
                coverage.hit_segments.iter().filter(|hit| **hit).count(),
                coverage.segments.ids.len()
            );
            Ok(coverage)
        })
    }

    /// `H`: the distinct block IDs of the index rows whose key matches `P`. The hidden table
    /// is pruned by `P` as any Fuse table is, its segments by its segment zone map first. With
    /// `enable_condition_cache`, the hits of each hidden block are cached by the block and `P`,
    /// and a block whose hits are cached is not read.
    async fn scan_hits(
        &self,
        ctx: Arc<dyn TableContext>,
        hidden: &FuseTable,
        snapshot: &TableSnapshot,
        cache: &SecondaryIndexCache,
    ) -> Result<HashSet<Uuid>> {
        let schema = Arc::new(snapshot.schema.clone());
        let key_type = DataType::from(schema.field(KEY_OFFSET).data_type());
        let predicate = bind_to_key(&self.predicate, schema.field(KEY_OFFSET).name(), &key_type)?;
        let push_downs = PushDownInfo {
            projection: Some(Projection::Columns(vec![KEY_OFFSET, BLOCK_ID_OFFSET])),
            filters: Some(Filters {
                filter: predicate.as_remote_expr(),
                inverted_filter: local_fn!("not")
                    .call(vec![predicate.clone()])?
                    .as_remote_expr(),
            }),
            is_deterministic: true,
            ..Default::default()
        };
        let mut pruner = hidden.build_fuse_pruner(
            ctx.clone(),
            Some(push_downs),
            schema.clone(),
            hidden.get_operator(),
            &[],
        )?;
        let segments = hidden_segments(&ctx, hidden, snapshot, &schema, &predicate)
            .await?
            .into_iter()
            .map(|(segment_idx, location)| SegmentLocation {
                segment_idx,
                location,
                snapshot_loc: None,
            })
            .collect();
        let blocks = pruner.read_pruning(segments).await?;

        let func_ctx = ctx.get_function_context()?;
        let hits_key = match ctx.get_settings().get_enable_condition_cache()?
            && condition_cache::is_internal(hidden.get_table_info())
        {
            true => condition_cache::key_of(&predicate, &schema, &func_ctx),
            false => None,
        };
        let filter = Arc::new(KeyFilter {
            expr: predicate.project_column_ref(|_| Ok(0))?,
            func_ctx,
            hits: Mutex::default(),
        });
        let mut misses = Vec::with_capacity(blocks.len());
        for (_, meta) in blocks {
            let key = hits_key.map(|key| hits_cache_key(key, &meta.location.0));
            match key.as_ref().and_then(|key| cache.hits.lookup(key)) {
                Some(cached) => filter.hits.lock().extend(cached.0.iter().copied()),
                None => misses.push((meta, key)),
            }
        }
        if misses.is_empty() {
            return Ok(std::mem::take(&mut *filter.hits.lock()));
        }

        let reader = hidden.create_block_reader(
            ctx.clone(),
            Projection::Columns(vec![KEY_OFFSET, BLOCK_ID_OFFSET]),
            ctx.cache_policy(),
        )?;
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let storage_format = hidden.get_storage_format();
        let pruning_ctx = pruner.pruning_ctx.clone();
        let tasks = misses.into_iter().map(|(meta, key)| {
            let (reader, filter, pruning_ctx) =
                (reader.clone(), filter.clone(), pruning_ctx.clone());
            let cache = cache.hits.clone();
            move |permit| async move {
                let _permit = permit;
                pruning_ctx.check_aborting()?;
                let block = reader
                    .read_by_meta(&read_settings, &meta, &storage_format)
                    .await?;
                let hits = filter.collect_hits(&block)?;
                if let Some(key) = key {
                    cache.fill(&key, HitsValue(hits));
                }
                Ok(())
            }
        });
        let semaphore = pruning_ctx.pruning_semaphore.clone();
        pruning_ctx.run_tasks(semaphore, tasks).await?;
        Ok(std::mem::take(&mut *filter.hits.lock()))
    }

    /// Drops the blocks of the segment at `location` that the directory covers and no hit
    /// names. Blocks of a covered segment are all covered; those of another segment are looked
    /// up in the directory, and kept if it cannot be read.
    async fn prune_blocks(
        &self,
        pruning_ctx: &PruningContext,
        coverage: &Arc<Coverage>,
        location: &str,
        blocks: Vec<KeptBlock>,
    ) -> Result<Vec<KeptBlock>> {
        let blocks = blocks.into_iter().map(|block| {
            // A file the index cannot name is not indexed.
            let id =
                index_block_id(&block.meta, self.column_id, self.is_stored).unwrap_or_default();
            (id, block)
        });
        let (kept, unknown) = coverage.split(location, blocks);
        let mut kept = kept
            .into_iter()
            .map(|(mut block, hit)| {
                if hit {
                    if self.covers {
                        block.bloom_proven.push(self.column_id);
                    }
                    block.runtime_inlist_proven.extend(&self.runtime_filter_ids);
                }
                block
            })
            .collect::<Vec<_>>();
        if unknown.is_empty() {
            return Ok(kept);
        }

        let mut ids = unknown.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        let directory = coverage.blocks.clone();
        let lookup = move |permit| async move {
            let _permit = permit;
            let found = directory.contains(&ids).await?;
            Ok((ids, found))
        };
        let semaphore = pruning_ctx.pruning_semaphore.clone();
        match pruning_ctx.run_tasks(semaphore, [lookup]).await {
            Ok(mut results) => {
                let (ids, found) = results.pop().unwrap();
                keep_uncovered(unknown, &ids, &found, &mut kept);
            }
            Err(e) => {
                pruning_ctx.check_aborting()?;
                warn!(
                    "keep blocks of segment {location} unpruned by SECONDARY index {}: {e}",
                    self.name
                );
                kept.extend(unknown.into_iter().map(|(_, block)| block));
            }
        }
        kept.sort_by_key(|block| block.position);
        Ok(kept)
    }
}

/// The key of the hits of the hidden block at `location` for the predicate of `key`, of
/// `condition_cache::key_of`.
fn hits_cache_key(key: u128, location: &str) -> String {
    format!("{key:032x}/{location}")
}

/// The segments of `snapshot` of the hidden table, `(position, location)`, without those its
/// segment zone map proves hold no key matching `predicate`. A zone map that cannot be read
/// prunes nothing.
async fn hidden_segments(
    ctx: &Arc<dyn TableContext>,
    hidden: &FuseTable,
    snapshot: &TableSnapshot,
    schema: &TableSchemaRef,
    predicate: &Expr<String>,
) -> Result<Vec<(usize, Location)>> {
    let segments = snapshot
        .segments
        .iter()
        .cloned()
        .enumerate()
        .collect::<Vec<_>>();
    let settings = ctx.get_settings();
    let Some(meta) = &snapshot.segment_zone_map else {
        return Ok(segments);
    };
    if segments.len() <= 1 || !settings.get_enable_segment_zone_map_pruning()? {
        return Ok(segments);
    }
    let reader = SegmentZoneMapReader::new(
        hidden.get_operator(),
        ctx.cache_policy(),
        ReadSettings::from_ctx(ctx)?,
    );
    let pruned = prune_segments_by_zone_map(
        &reader,
        meta,
        ctx.get_function_context()?,
        schema,
        predicate,
        &segments,
        settings.get_max_threads()? as usize,
    )
    .await;
    match pruned {
        Ok(kept) => {
            info!(
                "segment zone map of index table {}: {} to {} segments",
                hidden.get_table_info().desc,
                segments.len(),
                kept.len()
            );
            Ok(kept)
        }
        Err(e) => {
            check_pruning_aborted(ctx.as_ref())?;
            warn!(
                "skip segment zone map {} of index table {}: {e}",
                meta.location.0,
                hidden.get_table_info().desc
            );
            Ok(segments)
        }
    }
}

/// Keeps the blocks of `unknown` that `covered`, by position in the sorted `ids`, shows the
/// directory does not cover.
fn keep_uncovered<T>(unknown: Vec<(Uuid, T)>, ids: &[Uuid], covered: &[bool], kept: &mut Vec<T>) {
    for (id, block) in unknown {
        let is_covered = ids.binary_search(&id).is_ok_and(|i| covered[i]);
        if !is_covered {
            kept.push(block);
        }
    }
}

/// `P` evaluated on the keys of a block of the hidden table.
struct KeyFilter {
    /// Over the key column, at offset 0.
    expr: Expr,
    func_ctx: FunctionContext,
    hits: Mutex<HashSet<Uuid>>,
}

impl KeyFilter {
    /// Many keys may match in the same base block. Merge each batch as soon as it
    /// is decoded so a broad predicate never queues one UUID per matching row. Returns the
    /// distinct hits of `block`, ascending.
    fn collect_hits(&self, block: &DataBlock) -> Result<Box<[Uuid]>> {
        let rows = block.num_rows();
        let value = Evaluator::new(block, &self.func_ctx, &BUILTIN_FUNCTIONS).run(&self.expr)?;
        let matched = match value.into_full_column(self.expr.data_type(), rows) {
            Column::Boolean(bitmap) => bitmap,
            Column::Nullable(nullable) => match nullable.column() {
                // NULL fails a filter.
                Column::Boolean(bitmap) => bitmap & nullable.validity(),
                _ => return Err(ErrorCode::Internal("index predicate is not a boolean")),
            },
            _ => return Err(ErrorCode::Internal("index predicate is not a boolean")),
        };
        let block_ids = block.get_by_offset(BLOCK_ID_OFFSET).to_column();
        let block_ids = block_ids
            .as_binary()
            .ok_or_else(|| ErrorCode::Internal("index block IDs are not binary"))?;
        let mut ids = HashSet::new();
        for (row, matched) in matched.iter().enumerate() {
            if matched {
                let id = block_ids.index(row).unwrap_or_default();
                ids.insert(Uuid::from_slice(id).map_err(|e| {
                    ErrorCode::StorageOther(format!("invalid block ID in index rows: {e}"))
                })?);
            }
        }
        let mut ids = ids.into_iter().collect::<Vec<_>>();
        ids.sort_unstable();
        self.hits.lock().extend(ids.iter().copied());
        Ok(ids.into())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::FromData;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::StringType;
    use databend_storages_common_cache::kinds::secondary_index::DirectoryRowsValue;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;
    use crate::secondary_index::directory::BlocksWriter;

    fn segments(ids: Vec<Uuid>) -> DirectoryRows {
        DirectoryRows::new(DirectoryRowsValue {
            ids: ids.into(),
            segment_idx: Box::default(),
        })
    }

    fn path(id: Uuid) -> String {
        format!("1/2/_sg/{}_v4.mpk", id.simple())
    }

    /// Blocks of a segment of the query snapshot that the index keeps, by name.
    async fn kept(
        coverage: &Coverage,
        segment: Uuid,
        blocks: &[(Uuid, &'static str)],
    ) -> Result<Vec<&'static str>> {
        if coverage.segment(&path(segment)) == SegmentCoverage::Missed {
            return Ok(vec![]);
        }
        let blocks = blocks.iter().map(|(id, name)| (Some(*id), *name));
        let (kept, unknown) = coverage.split(&path(segment), blocks);
        let mut kept = kept.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
        let mut ids = unknown.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        ids.sort();
        let covered = coverage.blocks.contains(&ids).await?;
        keep_uncovered(unknown, &ids, &covered, &mut kept);
        kept.sort();
        Ok(kept)
    }

    /// The example of the spec: the index covers `G1 = [A, B]` and `G3 = [C]`; the query
    /// snapshot has `G4 = [C, D]`, which replaced `G3`, and `G1`.
    #[tokio::test]
    async fn test_coverage_keeps_hits_and_uncovered_blocks() -> Result<()> {
        let id = Uuid::from_u128;
        let (g1, g3, g4) = (id(101), id(103), id(104));
        let (a, b, c, d) = (id(1), id(2), id(3), id(4));
        let op = Operator::new(Memory::default())?.finish();
        let mut writer = BlocksWriter::create(&op, ("t/_bd/b".to_string(), 1)).await?;
        writer.push(&[(a, 0), (b, 0), (c, 1)]).await?;
        let (location, footer) = writer.finish().await?;
        let coverage = |hits: &[Uuid]| {
            let (op, location) = (op.clone(), location.clone());
            let hits = hits.iter().copied().collect();
            async move {
                let blocks = BlocksReader::open(&op, &location, footer, None).await?;
                Coverage::try_new(hits, segments(vec![g1, g3]), blocks).await
            }
        };
        let g1_blocks = [(a, "A"), (b, "B")];
        let g4_blocks = [(c, "C"), (d, "D")];

        // `b = 42`: H = {A, C}. G1 is hit, and G3, which the query does not read; G4 is not
        // covered, and C is kept in it.
        let hit = coverage(&[a, c]).await?;
        assert_eq!(hit.hit_segments, vec![true, true]);
        assert_eq!(hit.segment(&path(g4)), SegmentCoverage::Uncovered);
        assert_eq!(kept(&hit, g1, &g1_blocks).await?, vec!["A"]);
        assert_eq!(kept(&hit, g4, &g4_blocks).await?, vec!["C", "D"]);
        // C is kept as a hit, which its Bloom filters cannot drop; D only as not covered.
        let (hit_blocks, unknown) = hit.split(&path(g4), [(Some(c), "C"), (Some(d), "D")]);
        assert_eq!((hit_blocks, unknown), (vec![("C", true)], vec![(d, "D")]));

        // `b = 73`: H = {B}.
        let hit = coverage(&[b]).await?;
        assert_eq!(kept(&hit, g1, &g1_blocks).await?, vec!["B"]);
        assert_eq!(kept(&hit, g4, &g4_blocks).await?, vec!["D"]);

        // `b = 99`: no hit. G1 is dropped without its blocks, the moved C is covered.
        let none = coverage(&[]).await?;
        assert_eq!(none.segment(&path(g1)), SegmentCoverage::Missed);
        assert_eq!(kept(&none, g4, &g4_blocks).await?, vec!["D"]);

        // A hit only an old index row names is kept, and selects no segment.
        let stale = coverage(&[id(9)]).await?;
        assert_eq!(stale.hit_segments, vec![false, false]);
        assert_eq!(kept(&stale, g4, &[(id(9), "E"), (d, "D")]).await?, vec![
            "D", "E"
        ]);

        // A block without an ID, e.g. a STORED column not written yet, is kept.
        let (kept_blocks, unknown) = none.split(&path(g1), [(None, "F")]);
        assert_eq!((kept_blocks, unknown.len()), (vec![("F", false)], 0));
        Ok(())
    }

    #[tokio::test]
    async fn test_runtime_inlist_index_hits_prune_covered_segments_and_blocks() -> Result<()> {
        let probe = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "contract".to_string(),
            display_name: "contract".to_string(),
            data_type: DataType::String.wrap_nullable(),
        });
        let eq = |key: &str| {
            local_fn!("eq").call(vec![
                probe.clone(),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::String(key.to_string()),
                    data_type: probe.data_type().clone(),
                }),
            ])
        };
        let entry = RuntimeFilterEntry {
            id: 4,
            probe_expr: probe.clone(),
            bloom: None,
            exact: None,
            inlist: Some(local_fn!("or_filters").call(vec![eq("a")?, eq("z")?])?),
            inlist_value_count: 2,
            min_max: None,
            stats: Default::default(),
            build_rows: 2,
            build_table_rows: None,
            enabled: true,
        };
        let ty = probe.data_type();
        let predicate = runtime_index_predicate(&entry, "contract").unwrap();
        assert!(runtime_index_predicate(&entry, "other").is_none());
        let predicate = bind_to_key(&predicate, "index_key", ty)?;
        let filter = KeyFilter {
            expr: predicate.project_column_ref(|_| Ok(0))?,
            func_ctx: FunctionContext::default(),
            hits: Mutex::default(),
        };
        let id = Uuid::from_u128;
        let (a, b, c, stale, new) = (id(1), id(2), id(3), id(4), id(5));
        let (seg1, seg2, uncovered) = (id(101), id(102), id(103));
        let rows = DataBlock::new_from_columns(vec![
            StringType::from_opt_data(vec![Some("a"), Some("m"), None, Some("z")]),
            BinaryType::from_data([
                a.as_bytes().as_slice(),
                b.as_bytes().as_slice(),
                c.as_bytes().as_slice(),
                stale.as_bytes().as_slice(),
            ]),
        ]);
        let hits = filter.collect_hits(&rows)?;
        assert_eq!(&*hits, &[a, stale]);

        let op = Operator::new(Memory::default())?.finish();
        let mut writer = BlocksWriter::create(&op, ("t/_bd/b".to_string(), 1)).await?;
        writer.push(&[(a, 0), (b, 0), (c, 1)]).await?;
        let (location, footer) = writer.finish().await?;
        let blocks = BlocksReader::open(&op, &location, footer, None).await?;
        let coverage = Coverage::try_new(
            hits.iter().copied().collect(),
            segments(vec![seg1, seg2]),
            blocks,
        )
        .await?;
        assert_eq!(coverage.segment(&path(seg1)), SegmentCoverage::Hit);
        assert_eq!(coverage.segment(&path(seg2)), SegmentCoverage::Missed);
        assert_eq!(kept(&coverage, seg1, &[(a, "a"), (b, "b")]).await?, ["a"]);
        assert_eq!(
            kept(&coverage, uncovered, &[(b, "b"), (new, "new")]).await?,
            ["new"]
        );
        let (known, unknown) = coverage.split(&path(seg1), [(Some(a), "a"), (Some(b), "b")]);
        assert_eq!(known, [("a", true)]);
        assert!(unknown.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_coverage_rejects_segment_beyond_dictionary() -> Result<()> {
        let op = Operator::new(Memory::default())?.finish();
        let mut writer = BlocksWriter::create(&op, ("t/_bd/b".to_string(), 1)).await?;
        let block = Uuid::from_u128(1);
        writer.push(&[(block, 1)]).await?;
        let (location, footer) = writer.finish().await?;
        let blocks = BlocksReader::open(&op, &location, footer, None).await?;
        let hits = [block].into_iter().collect();
        assert!(
            Coverage::try_new(hits, segments(vec![Uuid::from_u128(101)]), blocks)
                .await
                .is_err()
        );
        Ok(())
    }
}
