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
use std::sync::Arc;
use std::time::Duration;

use async_channel::Sender;
use databend_common_base::JoinHandle;
use databend_common_base::runtime::CpuProfiler;
use databend_common_base::runtime::IoStatsSnapshot;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::ThreadTracker;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_pipeline::core::PlanProfile;
use databend_common_storage::MutationStatus;
use futures_util::future::Either;
use log::warn;
use tokio::sync::oneshot;
use tokio::time::sleep;

use crate::pipelines::executor::QueryPipelineExecutor;
use crate::servers::flight::FlightExchange;
use crate::servers::flight::FlightSender;
use crate::servers::flight::SendOutcome;
use crate::servers::flight::v1::packets::DataPacket;
use crate::servers::flight::v1::packets::ProgressInfo;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextPerf;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextTelemetry;

pub struct StatisticsSender {
    _spawner: Arc<QueryContext>,
    shutdown_flag_sender: Sender<Option<ErrorCode>>,
    join_handle: Option<JoinHandle<()>>,
}

impl StatisticsSender {
    pub fn spawn(
        query_id: &str,
        ctx: Arc<QueryContext>,
        exchange: FlightExchange,
        executor: Arc<QueryPipelineExecutor>,
        perf_guard: Option<CpuProfiler>,
        profile_rx: oneshot::Receiver<HashMap<u32, PlanProfile>>,
    ) -> Self {
        let spawner = ctx.clone();
        let tx = exchange.convert_to_sender();
        let (shutdown_flag_sender, shutdown_flag_receiver) = async_channel::bounded(1);

        let handle = spawner
            .try_spawn(ThreadTracker::tracking_future({
                let query_id = query_id.to_string();

                async move {
                    let mut cnt = 0;
                    let mut sleep_future = Box::pin(sleep(Duration::from_millis(100)));
                    let mut notified = Box::pin(shutdown_flag_receiver.recv());

                    let mem_stat = ctx.get_query_memory_tracking();
                    let mut sent_io_stats = IoStatsSnapshot::default();

                    loop {
                        match futures::future::select(sleep_future, notified).await {
                            Either::Right((Err(_), _)) => {
                                break;
                            }
                            Either::Right((Ok(None), _)) => {
                                break;
                            }
                            Either::Right((Ok(Some(error_code)), _recv)) => {
                                if let Err(error) =
                                    Self::send_io_stats(&ctx, &mut sent_io_stats, &tx).await
                                {
                                    warn!("IoStats send has error, cause: {:?}.", error);
                                }

                                let data = DataPacket::ErrorCode(error_code);
                                if let Err(error_code) = tx.send(data).await {
                                    warn!(
                                        "Cannot send data via flight exchange, cause: {:?}",
                                        error_code
                                    );
                                }

                                return;
                            }
                            Either::Left((_, right)) => {
                                notified = right;
                                sleep_future = Box::pin(sleep(Duration::from_millis(100)));

                                let cause = match Self::send_progress(&ctx, &mem_stat, &tx).await {
                                    Ok(SendOutcome::Accepted) => None,
                                    // The coordinator is no longer listening. Stop the local
                                    // fragment even though EOF is not an exchange error.
                                    Ok(SendOutcome::ReceiverClosed) => {
                                        Some(ErrorCode::AbortedQuery(
                                            "Coordinator closed the Flight statistics stream",
                                        ))
                                    }
                                    Err(cause) => Some(cause),
                                };
                                if let Some(cause) = cause {
                                    ctx.get_exchange_manager()
                                        .shutdown_query(&query_id, Some(cause));
                                    return;
                                }

                                if let Err(error) =
                                    Self::send_io_stats(&ctx, &mut sent_io_stats, &tx).await
                                {
                                    warn!("IoStats send has error, cause: {:?}.", error);
                                }

                                cnt += 1;

                                if cnt % 5 == 0 {
                                    // send profiles per 500 millis
                                    if let Err(error) =
                                        Self::send_profile(&executor, &tx, false).await
                                    {
                                        warn!("Profiles send has error, cause: {:?}.", error);
                                    }
                                }
                            }
                        }
                    }

                    if let Err(error) = Self::send_final_profile(profile_rx, &tx).await {
                        warn!("Final profiles send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_copy_status(&ctx, &tx).await {
                        warn!("CopyStatus send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_mutation_status(&ctx, &tx).await {
                        warn!("MutationStatus send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_progress(&ctx, &mem_stat, &tx).await {
                        warn!("Statistics send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_perf(&perf_guard, &tx).await {
                        warn!("Perf send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_perf_counters(&ctx, &executor, &tx).await {
                        warn!("PerfCounters send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_part_statistics(&ctx, &tx).await {
                        warn!("PartStatistics send has error, cause: {:?}.", error);
                    }

                    if let Err(error) = Self::send_io_stats(&ctx, &mut sent_io_stats, &tx).await {
                        warn!("IoStats send has error, cause: {:?}.", error);
                    }
                }
            }))
            .unwrap();

        StatisticsSender {
            _spawner: spawner,
            shutdown_flag_sender,
            join_handle: Some(handle),
        }
    }

    pub async fn shutdown(&mut self, error: Option<ErrorCode>) {
        let shutdown_flag_sender = self.shutdown_flag_sender.clone();

        let join_handle = self.join_handle.take();
        if let Err(error_code) = shutdown_flag_sender.send(error).await {
            warn!(
                "Cannot send data via flight exchange, cause: {:?}",
                error_code
            );
        }

        shutdown_flag_sender.close();

        if let Some(join_handle) = join_handle {
            let _ = join_handle.await;
        }
    }

    #[async_backtrace::framed]
    async fn send_progress(
        ctx: &Arc<QueryContext>,
        mem_stat: &Option<Arc<MemStat>>,
        tx: &FlightSender,
    ) -> Result<SendOutcome> {
        let mut progress = Self::fetch_progress(ctx);

        if let Some(mem_stat) = mem_stat {
            let memory_usage = mem_stat.get_memory_usage();
            let peek_memory_usage = std::cmp::max(0, mem_stat.get_peak_memory_usage());
            progress.push(ProgressInfo::MemoryUsage(
                memory_usage,
                peek_memory_usage as usize,
            ));
        }

        let data_packet = DataPacket::SerializeProgress(progress);
        tx.send(data_packet).await
    }

    #[async_backtrace::framed]
    async fn send_copy_status(ctx: &Arc<QueryContext>, flight_sender: &FlightSender) -> Result<()> {
        let copy_status = ctx.copy_state().copy_status();
        if !copy_status.files.is_empty() {
            let data_packet = DataPacket::CopyStatus(copy_status.as_ref().to_owned());
            flight_sender.send(data_packet).await?;
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn send_mutation_status(
        ctx: &Arc<QueryContext>,
        flight_sender: &FlightSender,
    ) -> Result<()> {
        let mutation_status = {
            let binding = ctx.mutation_state().mutation_status();
            let status = binding.read().unwrap();
            MutationStatus {
                insert_rows: status.insert_rows,
                deleted_rows: status.deleted_rows,
                update_rows: status.update_rows,
            }
        };
        let data_packet = DataPacket::MutationStatus(mutation_status);
        flight_sender.send(data_packet).await?;
        Ok(())
    }

    #[async_backtrace::framed]
    async fn send_profile(
        executor: &QueryPipelineExecutor,
        tx: &FlightSender,
        collect_metrics: bool,
    ) -> Result<()> {
        let plans_profile = executor.fetch_profiling(collect_metrics);

        if !plans_profile.is_empty() {
            let data_packet = DataPacket::QueryProfiles(plans_profile);
            tx.send(data_packet).await?;
        }

        Ok(())
    }

    #[async_backtrace::framed]
    async fn send_part_statistics(ctx: &Arc<QueryContext>, tx: &FlightSender) -> Result<()> {
        let part_stats = ctx.get_pruned_partitions_stats();

        if !part_stats.is_empty() {
            let data_packet = DataPacket::PartStatistics(part_stats);
            tx.send(data_packet).await?;
        }

        Ok(())
    }

    #[async_backtrace::framed]
    async fn send_final_profile(
        mut rx: oneshot::Receiver<HashMap<u32, PlanProfile>>,
        tx: &FlightSender,
    ) -> Result<()> {
        // The plans_profile comes from the executor's on_finish callback.
        // We use try_recv() instead of blocking recv() because the execution order
        // guarantees that on_finish is called before the statistics sender shuts down.
        if let Ok(plans_profile) = rx.try_recv() {
            if !plans_profile.is_empty() {
                let data_packet = DataPacket::QueryProfiles(plans_profile);
                tx.send(data_packet).await?;
            }
        }

        Ok(())
    }

    #[async_backtrace::framed]
    async fn send_scan_cache_metrics(
        ctx: &Arc<QueryContext>,
        flight_sender: &FlightSender,
    ) -> Result<()> {
        let data_cache_metrics = ctx.get_data_cache_metrics();
        let data_packet = DataPacket::DataCacheMetrics(data_cache_metrics.as_values());
        flight_sender.send(data_packet).await.map(|_| ())
    }

    async fn send_perf(
        perf_guard: &Option<CpuProfiler>,
        flight_sender: &FlightSender,
    ) -> Result<()> {
        if let Some(profiler) = perf_guard {
            let dumped = profiler.dump_svg()?;
            let data_packet = DataPacket::QueryPerf(dumped);
            flight_sender.send(data_packet).await?;
        }
        Ok(())
    }

    async fn send_perf_counters(
        ctx: &Arc<QueryContext>,
        executor: &Arc<QueryPipelineExecutor>,
        flight_sender: &FlightSender,
    ) -> Result<()> {
        if ctx.get_perf_config().has_hw_counters() {
            let counters = executor.fetch_perf_counters();
            if !counters.counters.is_empty() {
                let data_packet = DataPacket::QueryPerfCounters(counters);
                flight_sender.send(data_packet).await?;
            }
        }
        Ok(())
    }

    /// Send the IO of this node for the query that has not been sent yet.
    ///
    /// Deltas, not cumulative snapshots, go over the wire: the receiver adds
    /// every `DataPacket::IoStats` it gets, which is also what releases before
    /// periodic sending did, so a coordinator running either version ends up
    /// with the correct total.
    async fn send_io_stats(
        ctx: &Arc<QueryContext>,
        sent: &mut IoStatsSnapshot,
        flight_sender: &FlightSender,
    ) -> Result<()> {
        let current = ctx.get_local_io_stats().snapshot();
        let delta = current.delta_since(sent);
        if delta.is_empty() {
            return Ok(());
        }

        if flight_sender.send(DataPacket::IoStats(delta)).await? == SendOutcome::Accepted {
            *sent = current;
        }
        Ok(())
    }

    fn fetch_progress(ctx: &Arc<QueryContext>) -> Vec<ProgressInfo> {
        let mut progress_info = vec![];

        let scan_progress = ctx.get_scan_progress();
        let scan_progress_values = scan_progress.fetch();

        if scan_progress_values.rows != 0 || scan_progress_values.bytes != 0 {
            progress_info.push(ProgressInfo::ScanProgress(scan_progress_values));
        }

        let write_progress = ctx.get_write_progress();
        let write_progress_values = write_progress.fetch();

        if write_progress_values.rows != 0 || write_progress_values.bytes != 0 {
            progress_info.push(ProgressInfo::WriteProgress(write_progress_values));
        }

        let result_progress = ctx.get_result_progress();
        let result_progress_values = result_progress.fetch();

        if result_progress_values.rows != 0 || result_progress_values.bytes != 0 {
            progress_info.push(ProgressInfo::ResultProgress(result_progress_values));
        }

        let stats = ctx.get_spill_file_stats(None);
        if stats.file_nums != 0 {
            progress_info.push(ProgressInfo::SpillTotalStats(stats))
        }
        progress_info
    }
}
