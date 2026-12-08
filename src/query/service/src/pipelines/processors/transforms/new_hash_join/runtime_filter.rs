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
use std::ops::Deref;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReady;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FunctionContext;

use crate::physical_plans::HashJoin;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::HashJoinHashTable;
use crate::pipelines::processors::transforms::JoinRuntimeFilterPacket;
use crate::pipelines::processors::transforms::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::RuntimeFilterLocalBuilder;
use crate::pipelines::processors::transforms::SharedBloomCollector;
use crate::pipelines::processors::transforms::build_runtime_filter_infos_with_exact;
use crate::pipelines::processors::transforms::get_global_runtime_filter_packet;
use crate::pipelines::processors::transforms::merge_join_runtime_filter_packets_with_shared;
use crate::pipelines::processors::transforms::new_hash_join::exact_filter::HashJoinExactKeyFilter;
use crate::pipelines::processors::transforms::new_hash_join::exact_filter::can_have_exact_filter_targets;
use crate::pipelines::processors::transforms::new_hash_join::exact_filter::collect_exact_filter_targets;
use crate::pipelines::processors::transforms::new_hash_join::hybrid::HybridLevelStates;
use crate::sessions::QueryContext;
use crate::sessions::TableContextRuntimeFilter;
use crate::sessions::TableContextSettings;

/// Runtime filter state shared by all processors of one hash join, for the whole join lifetime.
///
/// Runtime filters are built from the raw build input, before the join decides between the
/// in-memory and the grace (spilling) path. Every processor adds its packet here, and the
/// leader merges them, so neither spilling nor a mix of memory and grace processors loses
/// part of the build side.
pub struct RuntimeFiltersDesc {
    ctx: Arc<QueryContext>,
    pub func_ctx: FunctionContext,

    pub bloom_threshold: usize,
    pub inlist_threshold: usize,
    pub min_max_threshold: usize,
    pub selectivity_threshold: u64,

    broadcast_id: Option<u32>,
    global_build_side_empty: AtomicBool,
    /// Build rows added by all processors of this join on this node.
    build_rows: AtomicUsize,
    /// Local runtime filter packets, one per processor that finished the build stage.
    packets: Mutex<Vec<JoinRuntimeFilterPacket>>,
    shared_bloom: Arc<SharedBloomCollector>,
    pub filters_desc: Vec<RuntimeFilterDesc>,
    runtime_filters_ready: Vec<Arc<RuntimeFilterReady>>,
    join_desc: Arc<HashJoinDesc>,
    level_states: HybridLevelStates,
}

impl RuntimeFiltersDesc {
    pub fn create(
        ctx: &Arc<QueryContext>,
        join: &HashJoin,
        join_desc: Arc<HashJoinDesc>,
        level_states: HybridLevelStates,
    ) -> Result<Arc<RuntimeFiltersDesc>> {
        let settings = ctx.get_settings();
        let bloom_threshold = settings.get_bloom_runtime_filter_threshold()? as usize;
        let inlist_threshold = settings.get_inlist_runtime_filter_threshold()? as usize;
        let min_max_threshold = settings.get_min_max_runtime_filter_threshold()? as usize;
        let selectivity_threshold = settings.get_join_runtime_filter_selectivity_threshold()?;
        let func_ctx = ctx.get_function_context()?;

        let mut filters_desc = Vec::with_capacity(join.runtime_filter.filters.len());
        let mut runtime_filters_ready = Vec::with_capacity(join.runtime_filter.filters.len());

        for filter_desc in &join.runtime_filter.filters {
            let filter_desc = RuntimeFilterDesc::from(filter_desc);
            let enable_statistics_pruning = (filter_desc.enable_min_max_runtime_filter
                && min_max_threshold > 0)
                || (filter_desc.enable_inlist_runtime_filter && inlist_threshold > 0);

            for (probe_key, scan_id) in &filter_desc.probe_targets {
                let ready = Arc::new(RuntimeFilterReady::for_statistics_probe_exprs(
                    enable_statistics_pruning,
                    [probe_key],
                ));
                runtime_filters_ready.push(ready.clone());
                ctx.set_runtime_filter_ready(*scan_id, ready);
            }

            filters_desc.push(filter_desc);
        }

        let shared_bloom = SharedBloomCollector::new(&filters_desc, bloom_threshold)?;

        Ok(Arc::new(RuntimeFiltersDesc {
            func_ctx,
            filters_desc,
            bloom_threshold,
            inlist_threshold,
            min_max_threshold,
            selectivity_threshold,
            runtime_filters_ready,
            ctx: ctx.clone(),
            broadcast_id: join.broadcast_id,
            global_build_side_empty: AtomicBool::new(false),
            build_rows: AtomicUsize::new(0),
            packets: Mutex::new(Vec::new()),
            shared_bloom,
            join_desc,
            level_states,
        }))
    }

    pub fn create_local_builder(&self) -> Result<Option<RuntimeFilterLocalBuilder>> {
        RuntimeFilterLocalBuilder::try_create_with_shared(
            &self.func_ctx,
            self.filters_desc.clone(),
            self.inlist_threshold,
            self.bloom_threshold,
            self.min_max_threshold,
            Some(self.shared_bloom.clone()),
        )
    }

    /// Count `rows` build rows of this join.
    pub fn add_build_rows(&self, rows: usize) {
        self.build_rows.fetch_add(rows, Ordering::AcqRel);
    }

    pub fn add_packet(&self, packet: JoinRuntimeFilterPacket) {
        let mut packets = self.packets.lock().unwrap_or_else(PoisonError::into_inner);
        packets.push(packet);
    }

    /// Merge the packets of all processors into the local packet of this node.
    ///
    /// Must be called once, after every processor still running the join added its packet.
    pub fn merge_local_packets(&self) -> Result<JoinRuntimeFilterPacket> {
        let build_rows = self.build_rows.load(Ordering::Acquire);
        if self.filters_desc.is_empty() {
            return Ok(JoinRuntimeFilterPacket::complete_without_filters(
                build_rows,
            ));
        }

        let packets = {
            let mut packets = self.packets.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *packets)
        };

        let mut packet = merge_join_runtime_filter_packets_with_shared(
            packets,
            Some(&self.shared_bloom),
            self.inlist_threshold,
            self.bloom_threshold,
            self.min_max_threshold,
        )?;
        packet.build_rows = build_rows;
        Ok(packet)
    }

    /// Close the broadcast source channel and notify runtime filter watchers.
    /// Called when all threads of a hash join are short-circuited (e.g., downstream
    /// LIMIT satisfied via sequential UNION ALL) and no thread will call `globalization`.
    pub fn close_broadcast(&self) {
        if let Some(broadcast_id) = self.broadcast_id {
            self.ctx.broadcast_source_sender(broadcast_id).close();
        }
        for ready in &self.runtime_filters_ready {
            let _ = ready.runtime_filter_watcher.send(Some(()));
        }
    }

    /// Returns `true` when this join has a complete local in-memory build side (Broadcast, Merge,
    /// or single-node) with at least one exact-key target scan and did not spill during `Stage::Build`.
    /// In that case, `TransformHashJoin` defers `globalization` until `Stage::BuildFinal` completes
    /// so the immutable local hash table can be attached directly as a 0%-FPP [`ExactKeyFilter`].
    pub fn should_defer_globalization_for_exact(&self) -> bool {
        self.broadcast_id.is_none()
            && !self.level_states.hybrid.check_spilled()
            && self.build_rows.load(Ordering::Acquire) > 0
            && can_have_exact_filter_targets(
                &self.filters_desc,
                &self.join_desc.build_keys,
                &self.join_desc.is_null_equal,
            )
    }

    pub async fn globalization(&self, hash_table_ready: bool) -> Result<()> {
        let mut packet = self.merge_local_packets()?;
        log::info!(
            "RUNTIME-FILTER: globalize runtime filter: build rows {}, total {}, disable_all_due_to_spill: {}, hash_table_ready: {}",
            packet.build_rows,
            packet.packets.as_ref().map_or(0, |p| p.len()),
            packet.disable_all_due_to_spill,
            hash_table_ready
        );

        if let Some(broadcast_id) = self.broadcast_id {
            packet = get_global_runtime_filter_packet(broadcast_id, packet, &self.ctx).await?;
        }

        self.global_build_side_empty
            .store(packet.build_rows == 0, Ordering::Release);

        let exact_targets = if hash_table_ready
            && self.broadcast_id.is_none()
            && packet.build_rows > 0
            && !self.level_states.hybrid.check_spilled()
            && !matches!(
                self.level_states.basic.hash_table.deref(),
                HashJoinHashTable::Null
            ) {
            let exact_filter: Arc<dyn ExactKeyFilter> = Arc::new(HashJoinExactKeyFilter::new(
                self.level_states.basic.clone(),
                self.join_desc.is_null_equal.clone(),
            ));
            let targets = collect_exact_filter_targets(
                &self.filters_desc,
                &self.join_desc.build_keys,
                &self.join_desc.is_null_equal,
                packet.build_rows,
                self.selectivity_threshold,
                exact_filter,
            );
            for (scan_id, target) in &targets {
                log::info!(
                    "RUNTIME-FILTER: attached 0%-FPP exact broadcast runtime filter on scan {} ({} keys, build_rows={})",
                    scan_id,
                    target.exact.probe_exprs.len(),
                    packet.build_rows
                );
            }
            targets
        } else {
            HashMap::new()
        };

        let runtime_filter_descs = self.filters_desc.iter().map(|r| (r.id, r)).collect();
        let runtime_filter_infos = build_runtime_filter_infos_with_exact(
            packet,
            runtime_filter_descs,
            self.selectivity_threshold,
            self.ctx.get_settings().get_max_threads()? as usize,
            exact_targets,
        )
        .await?;

        self.ctx.set_runtime_filter(runtime_filter_infos);

        for runtime_filter_ready in self.runtime_filters_ready.iter() {
            runtime_filter_ready
                .runtime_filter_watcher
                .send(Some(()))
                .map_err(|_| ErrorCode::TokioError("watcher channel is closed"))?;
        }

        Ok(())
    }

    pub fn build_side_empty(&self) -> bool {
        self.global_build_side_empty.load(Ordering::Acquire)
    }
}
