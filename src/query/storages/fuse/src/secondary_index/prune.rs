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
//! The plan pins each usable index to one snapshot `I`
//! ([`pin_secondary_indexes`]); each node computes the complete hit set from that snapshot
//! and looks up only the relevant directory row groups. A segment the directory
//! covers is dropped if no hit is in it, without reading its metadata; the blocks of a kept
//! segment are dropped if covered and not hit. A failure to read the index disables it, and
//! the scan prunes as without it.
//!
//! An exact hit proves that a block holds a key that matches `P`. If `P` holds every conjunct of the filter that
//! reads the indexed column, the Bloom filters of the column cannot drop the block, and the
//! scan does not read them for it ([`KeptBlock::bloom_proven`]).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::Expr;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::secondary_index::PinnedSecondaryIndex;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexId;
use databend_common_sql::DefaultExprBinder;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::StreamExt;
use futures::TryStreamExt;
use log::info;
use log::warn;
use opendal::Operator;
use tokio::sync::OnceCell;
use uuid::Uuid;

use super::validate_snapshot;
use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SecondaryIndexCache;
use crate::pruning::PruningContext;
use crate::pruning::check_pruning_aborted;
use crate::pruning::conjunction;
use crate::secondary_index::file_uuid;
use crate::secondary_index::index_block_id;
use crate::secondary_index::lsm::manifest::Manifest;
use crate::secondary_index::lsm::parquet::BlocksReader;
use crate::secondary_index::lsm::parquet::DirectoryRows;
use crate::secondary_index::lsm::parquet::read_segments;
use crate::secondary_index::lsm::query::Plan;
use crate::secondary_index::lsm::query::Query;
use crate::secondary_index::lsm::query::delta_candidate;
use crate::secondary_index::lsm::query::runtime_index_predicate;
use crate::secondary_index::lsm::sst::Hits;
use crate::secondary_index::lsm::sst::Probe;
use crate::secondary_index::predicate::covers;
use crate::secondary_index::predicate::index_predicate;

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

/// Fetch only the publications relevant to this scan, in one Meta request.
pub async fn pin_secondary_indexes(
    ctx: &Arc<dyn TableContext>,
    base: &FuseTable,
    push_downs: &Option<PushDownInfo>,
    snapshot: &TableSnapshot,
) -> Result<Vec<PinnedSecondaryIndex>> {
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
    let mut candidates = Vec::new();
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
        let Some(column) = indexed_field(index, &snapshot.schema) else {
            continue;
        };
        // Negative segment decisions skip the BlockMeta, including any
        // missing column. Resolve the same initial default as REFRESH.
        if field.computed_expr().is_none() && field.default_expr().is_some() {
            let value = DefaultExprBinder::try_new(ctx.clone()).and_then(|mut binder| {
                binder.get_session_independent_missing_scalar(&schema, field)
            });
            if !matches!(value, Ok(Some(_))) {
                check_pruning_aborted(ctx.as_ref())?;
                continue;
            }
        }
        if column.data_type().remove_nullable() == field.data_type().remove_nullable() {
            candidates.push((index, field));
        }
    }
    if candidates.is_empty() {
        return Ok(vec![]);
    }
    let ids = candidates
        .iter()
        .map(|(index, _)| SecondaryIndexId {
            table_id: base.get_id(),
            version: index.version.clone(),
        })
        .collect::<Vec<_>>();
    let heads = async {
        ctx.get_catalog(base.get_table_info().catalog())
            .await?
            .get_secondary_indexes(&ctx.get_tenant(), &ids)
            .await
    }
    .await;
    let heads = match heads {
        Ok(heads) => heads,
        Err(e) => {
            check_pruning_aborted(ctx.as_ref())?;
            warn!(
                "skip SECONDARY indexes of table {}: {e}",
                base.get_table_info().desc
            );
            return Ok(vec![]);
        }
    };
    let mut pinned = Vec::new();
    for ((index, field), head) in candidates.into_iter().zip(heads) {
        let Some(head) = head else { continue };
        let Some(snapshot) = head.data.snapshot else {
            continue;
        };
        if field.data_type().remove_nullable() != head.data.key_type.remove_nullable()
            || validate_snapshot(base, &index.version, &snapshot).is_err()
        {
            continue;
        }
        pinned.push(PinnedSecondaryIndex {
            table_id: base.get_id(),
            version: index.version.clone(),
            column_id: field.column_id(),
            key_type: head.data.key_type,
            snapshot,
        });
    }
    Ok(pinned)
}

/// What the prune cache key of a scan must add for its pinned index snapshots: a refresh
/// changes the pruning result of the same base table snapshot.
pub fn prune_cache_key(pinned: &[PinnedSecondaryIndex]) -> String {
    pinned
        .iter()
        .map(|pin| format!("{}@{}", pin.version, pin.snapshot.manifest))
        .collect::<Vec<_>>()
        .join(",")
}

pub struct RuntimeSecondaryIndexes {
    base: FuseTable,
    pinned: Vec<PinnedSecondaryIndex>,
    ctx: Arc<dyn TableContext>,
    scan_id: usize,
    pruner: std::sync::OnceLock<Option<Arc<SecondaryIndexPruner>>>,
}

impl RuntimeSecondaryIndexes {
    pub fn new(
        base: &FuseTable,
        pinned: Vec<PinnedSecondaryIndex>,
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
    ) -> Option<Arc<Self>> {
        (!pinned.is_empty()).then(|| {
            Arc::new(Self {
                base: base.clone(),
                pinned,
                ctx,
                scan_id,
                pruner: Default::default(),
            })
        })
    }

    pub fn pruner(&self) -> Option<Arc<SecondaryIndexPruner>> {
        self.pruner
            .get_or_init(|| {
                SecondaryIndexPruner::for_runtime_filters(
                    &self.base,
                    &self.pinned,
                    &self.ctx.get_runtime_filters(self.scan_id),
                )
            })
            .clone()
    }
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
        pinned: &[PinnedSecondaryIndex],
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
        pinned: &[PinnedSecondaryIndex],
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
        pinned: &[PinnedSecondaryIndex],
        predicate_for: impl Fn(&TableField) -> Option<(Expr<String>, bool, Vec<usize>)>,
    ) -> Option<Arc<Self>> {
        let schema = base.schema();
        let mut indexes = Vec::new();
        for pin in pinned {
            let Some(index) = base.get_table_info().meta.indexes.values().find(|index| {
                index.index_type == TableIndexType::Secondary
                    && index.version == pin.version
                    && pin.table_id == base.get_id()
                    && index.column_ids == [pin.column_id]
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
                pin: pin.clone(),
                operator: base.get_operator(),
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
    pin: PinnedSecondaryIndex,
    operator: Operator,
    /// `P`, over the indexed column.
    predicate: Expr<String>,
    /// Whether `P` holds every conjunct of the filter on the indexed column.
    covers: bool,
    runtime_filter_ids: Vec<usize>,
    /// Loaded on first use; `None` once the index failed to load.
    coverage: OnceCell<Option<Arc<Coverage>>>,
}

/// The hot path only needs sequence and ordinal membership. Even the
/// Parquet footer stays cold until an uncovered segment is encountered.
struct Coverage {
    hits: Hits,
    segments: DirectoryRows,
    by_position: Vec<HashMap<u32, bool>>,
    reader: OnceCell<BlocksReader>,
    operator: Operator,
    cache: SecondaryIndexCache,
    blocks: Location,
    footer: u64,
    name: String,
    runs_checked: usize,
    ssts_pruned_by_range: usize,
    prune_ms: u64,
    candidates: AtomicUsize,
}

impl Drop for Coverage {
    fn drop(&mut self) {
        info!(
            event = "secondary_index.prune", index = self.name.as_str(),
            runs_checked = self.runs_checked, ssts_pruned_by_range = self.ssts_pruned_by_range,
            ssts_pruned_by_filter = self.hits.ssts_pruned_by_filter,
            data_blocks_read = self.hits.data_blocks_read, overflow_blocks_read = self.hits.overflow_blocks_read,
            index_read_bytes = self.hits.index_read_bytes, prune_ms = self.prune_ms,
            hit_blocks = self.hits.blocks.len(), candidate_blocks = self.candidates.load(Ordering::Relaxed);
            "Secondary index pruning"
        );
    }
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

impl Coverage {
    fn segment_index(&self, location: &str) -> Option<usize> {
        self.segments
            .ids
            .binary_search(&file_uuid(location).ok()?)
            .ok()
    }

    fn segment(&self, location: &str) -> SegmentCoverage {
        match self.segment_index(location) {
            Some(idx) if self.by_position[idx].is_empty() => SegmentCoverage::Missed,
            Some(_) => SegmentCoverage::Hit,
            None => SegmentCoverage::Uncovered,
        }
    }

    async fn lookup(&self, ids: &[Uuid]) -> Result<Vec<Option<u64>>> {
        let reader = self
            .reader
            .get_or_try_init(|| {
                BlocksReader::open(
                    &self.operator,
                    &self.blocks,
                    self.footer,
                    Some(self.cache.clone()),
                )
            })
            .await?;
        reader.sequences(ids).await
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
                            "skip SECONDARY index {} of table {}: {e}",
                            self.name, self.pin.table_id
                        );
                        Ok::<_, ErrorCode>(None)
                    }
                }
            })
            .await?;
        Ok(coverage.clone())
    }

    async fn load(self: Arc<Self>, ctx: Arc<dyn TableContext>) -> Result<Coverage> {
        let start = Instant::now();
        let meta = &self.pin.snapshot;
        let operator = self.operator.clone();
        let segments_location = meta.segments_location();
        let cache = FuseCaches::instance()
            .secondary_index
            .with_policy(ctx.cache_policy());
        let (manifest, segments) = futures::try_join!(
            Manifest::read(&operator, meta, &cache),
            read_segments(&operator, &segments_location, Some(&cache)),
        )?;
        let query = Query::new(
            &self.predicate,
            DataType::from(&self.pin.key_type),
            ctx.get_function_context()?,
        )?;
        let probe = Probe {
            storage: DiskCachedStorage::new(operator.clone()),
            cache: &cache,
            query: &query,
            live: &manifest.directory.live_seqs,
        };
        let mut files = Vec::new();
        for run in &manifest.runs {
            match &query.plan {
                Plan::Points(keys) => {
                    let mut last = None;
                    for key in keys {
                        let i = run.files.partition_point(|f| f.max_key < *key);
                        if last != Some(i)
                            && let Some(file) = run.files.get(i)
                            && file.min_key <= *key
                        {
                            files.push(file);
                            last = Some(i);
                        }
                    }
                }
                plan => files.extend(
                    run.files
                        .iter()
                        .filter(|file| plan.overlaps(&file.min_key, &file.max_key)),
                ),
            }
        }
        let ssts_pruned_by_range = manifest.files().count() - files.len();
        let mut scans = futures::stream::iter(
            files
                .into_iter()
                .map(|file| probe.scan(file))
                .collect::<Vec<_>>(),
        )
        .buffer_unordered(16);
        let mut hits = Hits::default();
        while let Some(local) = scans.try_next().await? {
            check_pruning_aborted(ctx.as_ref())?;
            hits.merge(local);
        }
        drop(scans);
        let by_position = manifest
            .directory
            .route_hits(segments.ids.len(), &hits.blocks)?;
        Ok(Coverage {
            hits,
            segments,
            by_position,
            operator,
            cache,
            reader: OnceCell::new(),
            blocks: meta.blocks_location(),
            footer: meta.blocks_footer_offset,
            name: self.name.clone(),
            runs_checked: manifest.runs.len(),
            ssts_pruned_by_range,
            prune_ms: start.elapsed().as_millis() as u64,
            candidates: AtomicUsize::new(0),
        })
    }

    async fn prune_blocks(
        &self,
        pruning_ctx: &PruningContext,
        coverage: &Arc<Coverage>,
        location: &str,
        blocks: Vec<KeptBlock>,
    ) -> Result<Vec<KeptBlock>> {
        let segment = coverage.segment_index(location);
        let id = |block: &KeptBlock| {
            index_block_id(&block.meta, self.column_id, self.is_stored)
                .ok()
                .flatten()
        };
        let mut delta = HashMap::new();
        if segment.is_none() {
            let mut ids = blocks.iter().filter_map(id).collect::<Vec<_>>();
            ids.sort_unstable();
            ids.dedup();
            let directory = coverage.clone();
            let lookup = move |permit| async move {
                let _permit = permit;
                let found = directory.lookup(&ids).await?;
                Ok(ids.into_iter().zip(found).collect::<HashMap<_, _>>())
            };
            match pruning_ctx
                .run_tasks(pruning_ctx.pruning_semaphore.clone(), [lookup])
                .await
            {
                Ok(mut results) => delta = results.pop().unwrap(),
                Err(e) => {
                    pruning_ctx.check_aborting()?;
                    warn!(
                        "keep delta segment {location} unpruned by SECONDARY index {}: {e}",
                        self.name
                    );
                }
            }
        }
        let mut kept = Vec::new();
        for mut block in blocks {
            let candidate = if let Some(segment) = segment {
                coverage.by_position[segment]
                    .get(&(block.position as u32))
                    .copied()
            } else {
                let seq = id(&block).and_then(|id| delta.get(&id).copied().flatten());
                delta_candidate(&coverage.hits.blocks, seq)
            };
            let Some(exact) = candidate else {
                continue;
            };
            if exact {
                if self.covers {
                    block.bloom_proven.push(self.column_id);
                }
                block.runtime_inlist_proven.extend(&self.runtime_filter_ids);
            }
            kept.push(block);
        }
        coverage.candidates.fetch_add(kept.len(), Ordering::Relaxed);
        Ok(kept)
    }
}
