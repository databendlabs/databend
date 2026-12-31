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

//! Strongly-typed secondary-index refresh contract (`RefreshIndexHandler`) and its single
//! type-erasure boundary (`ErasedRefreshHandler`).

use std::any::Any;
use std::any::TypeId;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::future::Future;
use std::hash::Hash;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use opendal::Operator;

use super::presence::ObjectCheck;
use super::spec::IndexArtifactAssembler;
use super::spec::IndexSpec;
use crate::FuseTable;

/// Result of synchronous `BlockMeta` inspection for one secondary index on one block.
pub(crate) enum BlockIndexState {
    /// Block is already up to date (or ineligible) without any storage I/O.
    Clean,
    /// Block is known missing or outdated from `BlockMeta` alone.
    Dirty,
    /// `BlockMeta` points to an external index object whose presence and byte length must match.
    VerifyObject(ObjectCheck),
    /// Per-index metadata lives inside a shared container footer on storage (probed via
    /// [`RefreshIndexHandler::probe_storage`] with per-block [`ProbeCache`]).
    ProbeStorage,
}

/// Row-count thresholds for building vector and inverted secondary indexes.
#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq)]
pub struct IndexBuildThresholds {
    pub vector: usize,
    pub inverted: usize,
}

impl IndexBuildThresholds {
    pub fn from_ctx(ctx: &dyn TableContext) -> Result<Self> {
        let settings = ctx.get_settings();
        Ok(Self {
            vector: settings.get_vector_index_build_threshold()? as usize,
            inverted: settings.get_inverted_index_build_threshold()? as usize,
        })
    }
}

/// Shared clean-ledger digest input for threshold-gated secondary indexes.
pub(super) fn hash_threshold_config(
    table: &FuseTable,
    build_threshold: usize,
    hasher: &mut DefaultHasher,
) {
    let thresholds = table.get_block_thresholds();
    build_threshold.hash(hasher);
    (
        thresholds.max_rows_per_block,
        thresholds.min_rows_per_block,
        thresholds.max_bytes_per_block,
        thresholds.min_bytes_per_block,
        thresholds.max_compressed_per_block,
        thresholds.min_compressed_per_block,
    )
        .hash(hasher);
}

/// Shared planning context passed to [`RefreshIndexHandler::inspect`] and
/// [`RefreshIndexHandler::probe_storage`].
#[derive(Clone)]
pub(crate) struct InspectContext {
    pub operator: Operator,
    pub cache_policy: CachePolicy,
    pub thresholds: BlockThresholds,
    pub build_thresholds: IndexBuildThresholds,
}

/// Per-block typed footer cache shared across sibling handlers probing the same block.
#[derive(Default)]
pub(crate) struct ProbeCache {
    entries: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
}

impl ProbeCache {
    pub(crate) async fn get_or_try_init<T, F, Fut>(&mut self, init: F) -> Result<&T>
    where
        T: Any + Send + Sync,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>> + Send,
    {
        let key = TypeId::of::<T>();
        if !self.entries.contains_key(&key) {
            let value = init().await?;
            self.entries.insert(key, Box::new(value));
        }
        Ok(self
            .entries
            .get(&key)
            .and_then(|boxed| boxed.downcast_ref::<T>())
            .expect("type id matched"))
    }
}

/// Strongly-typed lifecycle contract implemented by each secondary index plugin.
#[async_trait::async_trait]
pub(crate) trait RefreshIndexHandler: Send + Sync + 'static {
    type Built: Send + 'static;

    /// Whether eligibility depends on serialized block size (so materializing `STORED` columns
    /// in the current round may unlock building this index once block size grows).
    fn size_dependent(&self) -> bool {
        false
    }

    /// Whether refresh pipelines with this index active may distribute across cluster nodes.
    fn distributable(&self) -> bool {
        true
    }

    /// Whether `REFRESH` (all components / unnamed `REFRESH INDEX`) should automatically include
    /// this index on `block`. Named `REFRESH INDEX (<name>)` bypasses this filter so
    /// [`Self::validate_block`] can report an explicit error when unsupported.
    fn auto_refresh(&self, _block: &BlockMeta, _on_unmaterialized_stored: bool) -> bool {
        true
    }

    /// Validates that `block` supports refreshing this index before scheduling work.
    fn validate_block(&self, _block: &BlockMeta) -> Result<()> {
        Ok(())
    }

    /// Contributes any setting/threshold state affecting this index kind's eligibility to the
    /// clean ledger digest.
    fn hash_config(
        &self,
        _table: &FuseTable,
        _build_thresholds: IndexBuildThresholds,
        _hasher: &mut DefaultHasher,
    ) {
    }

    /// Fast synchronous `BlockMeta` inspection during segment scanning.
    fn inspect(&self, spec: &IndexSpec, block: &BlockMeta, cx: &InspectContext) -> BlockIndexState;

    /// Async storage footer probe for handlers returning [`BlockIndexState::ProbeStorage`].
    async fn probe_storage(
        &self,
        _spec: &IndexSpec,
        _block: &BlockMeta,
        _cx: &InspectContext,
        _cache: &mut ProbeCache,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Builds this index's per-block payload synchronously on `QueryWorkerPool` (`Event::Sync`).
    fn build(
        &self,
        cx: &IndexArtifactAssembler,
        spec: &IndexSpec,
        block_location: &str,
        data: &DataBlock,
    ) -> Result<Self::Built>;

    /// Uploads all built payloads of this index kind for `meta` and updates `BlockMeta`.
    async fn write_apply(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<Self::Built>,
    ) -> Result<u64>;
}

/// Type-erased built payload produced by [`ErasedRefreshHandler::build_erased`].
pub(super) type ErasedArtifact = Box<dyn Any + Send>;

/// Object-safe wrapper around [`RefreshIndexHandler`]; the sole `Box<dyn Any>` boundary in
/// secondary-index refresh.
#[async_trait::async_trait]
pub(crate) trait ErasedRefreshHandler: Send + Sync {
    fn kind_id(&self) -> TypeId;
    fn size_dependent(&self) -> bool;
    fn distributable(&self) -> bool;
    fn auto_refresh(&self, block: &BlockMeta, on_unmaterialized_stored: bool) -> bool;
    fn validate_block(&self, block: &BlockMeta) -> Result<()>;
    fn hash_config(
        &self,
        table: &FuseTable,
        build_thresholds: IndexBuildThresholds,
        hasher: &mut DefaultHasher,
    );
    fn inspect(&self, spec: &IndexSpec, block: &BlockMeta, cx: &InspectContext) -> BlockIndexState;
    async fn probe_storage(
        &self,
        spec: &IndexSpec,
        block: &BlockMeta,
        cx: &InspectContext,
        cache: &mut ProbeCache,
    ) -> Result<bool>;
    fn build_erased(
        &self,
        cx: &IndexArtifactAssembler,
        spec: &IndexSpec,
        block_location: &str,
        data: &DataBlock,
    ) -> Result<ErasedArtifact>;
    async fn write_apply_erased(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<ErasedArtifact>,
    ) -> Result<u64>;
}

struct TypedHandler<H>(H);

#[async_trait::async_trait]
impl<H: RefreshIndexHandler> ErasedRefreshHandler for TypedHandler<H> {
    fn kind_id(&self) -> TypeId {
        TypeId::of::<H>()
    }

    fn size_dependent(&self) -> bool {
        self.0.size_dependent()
    }

    fn distributable(&self) -> bool {
        self.0.distributable()
    }

    fn auto_refresh(&self, block: &BlockMeta, on_unmaterialized_stored: bool) -> bool {
        self.0.auto_refresh(block, on_unmaterialized_stored)
    }

    fn validate_block(&self, block: &BlockMeta) -> Result<()> {
        self.0.validate_block(block)
    }

    fn hash_config(
        &self,
        table: &FuseTable,
        build_thresholds: IndexBuildThresholds,
        hasher: &mut DefaultHasher,
    ) {
        self.0.hash_config(table, build_thresholds, hasher);
    }

    fn inspect(&self, spec: &IndexSpec, block: &BlockMeta, cx: &InspectContext) -> BlockIndexState {
        self.0.inspect(spec, block, cx)
    }

    async fn probe_storage(
        &self,
        spec: &IndexSpec,
        block: &BlockMeta,
        cx: &InspectContext,
        cache: &mut ProbeCache,
    ) -> Result<bool> {
        self.0.probe_storage(spec, block, cx, cache).await
    }

    fn build_erased(
        &self,
        cx: &IndexArtifactAssembler,
        spec: &IndexSpec,
        block_location: &str,
        data: &DataBlock,
    ) -> Result<ErasedArtifact> {
        Ok(Box::new(self.0.build(cx, spec, block_location, data)?))
    }

    async fn write_apply_erased(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<ErasedArtifact>,
    ) -> Result<u64> {
        let typed = built
            .into_iter()
            .map(|item| {
                item.downcast::<H::Built>()
                    .map(|boxed| *boxed)
                    .map_err(|_| ErrorCode::Internal("Mismatched built index artifact type"))
            })
            .collect::<Result<Vec<_>>>()?;
        self.0.write_apply(cx, meta, typed).await
    }
}

pub(super) fn erase_handler<H: RefreshIndexHandler>(handler: H) -> Box<dyn ErasedRefreshHandler> {
    Box::new(TypedHandler(handler))
}
