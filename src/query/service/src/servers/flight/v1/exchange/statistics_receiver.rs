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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_base::JoinHandle;
use databend_common_base::runtime::Runtime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storages_fuse::operations::RECLUSTER_LINEAGE_FALLBACK;
use databend_common_storages_fuse::operations::RECLUSTER_RANGE_BUCKET_OVERFLOW;
use databend_storages_common_index::INVERTED_INDEX_MERGE_SCHEMA_MISMATCH;
use futures_util::future::Either;
use futures_util::future::select;
use tokio::sync::broadcast::Sender;
use tokio::sync::broadcast::channel;

use crate::servers::flight::FlightExchange;
use crate::servers::flight::v1::packets::DataPacket;
use crate::servers::flight::v1::packets::ProgressInfo;
use crate::sessions::MemoryUpdater;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextPerf;
use crate::sessions::TableContextQueryProfile;
use crate::sessions::TableContextTelemetry;

pub struct StatisticsReceiver {
    _runtime: Runtime,
    shutdown_tx: Option<Sender<bool>>,
    exchange_handler: Vec<JoinHandle<Result<()>>>,
}

impl StatisticsReceiver {
    pub fn spawn_receiver(
        ctx: &Arc<QueryContext>,
        statistics_exchanges: HashMap<String, FlightExchange>,
    ) -> Result<StatisticsReceiver> {
        let (shutdown_tx, _shutdown_rx) = channel(2);
        let round_overflowed = Arc::new(AtomicBool::new(false));
        let mut exchange_handler = Vec::with_capacity(statistics_exchanges.len());
        let runtime = Runtime::with_worker_threads(2, Some(String::from("StatisticsReceiver")))?;

        for (source_target, exchange) in statistics_exchanges.into_iter() {
            let rx = exchange.convert_to_receiver();
            exchange_handler.push(runtime.spawn({
                let ctx = ctx.clone();
                let shutdown_tx = shutdown_tx.clone();
                let shutdown_rx = shutdown_tx.subscribe();
                let round_overflowed = round_overflowed.clone();
                let node_memory_updater = ctx.get_node_memory_updater(&source_target);

                async move {
                    let mut shutdown_rx = shutdown_rx;
                    let mut recv = Box::pin(rx.recv());
                    let mut notified = Box::pin(shutdown_rx.recv());

                    loop {
                        match select(notified, recv).await {
                            Either::Left((Ok(true /* has error */), _))
                            | Either::Left((Err(_), _)) => {
                                return Ok(());
                            }
                            Either::Left((Ok(false), recv)) => {
                                match StatisticsReceiver::recv_data(
                                    &ctx,
                                    &source_target,
                                    &node_memory_updater,
                                    recv.await,
                                ) {
                                    Ok(true) => {
                                        return Ok(());
                                    }
                                    Err(cause) => {
                                        Self::handle_remote_error(
                                            &ctx,
                                            &cause,
                                            &round_overflowed,
                                            &shutdown_tx,
                                        );
                                        return Err(cause);
                                    }
                                    _ => loop {
                                        match StatisticsReceiver::recv_data(
                                            &ctx,
                                            &source_target,
                                            &node_memory_updater,
                                            rx.recv().await,
                                        ) {
                                            Ok(true) => {
                                                return Ok(());
                                            }
                                            Err(cause) => {
                                                Self::handle_remote_error(
                                                    &ctx,
                                                    &cause,
                                                    &round_overflowed,
                                                    &shutdown_tx,
                                                );
                                                return Err(cause);
                                            }
                                            _ => {}
                                        }
                                    },
                                }
                            }
                            Either::Right((res, left)) => {
                                match StatisticsReceiver::recv_data(
                                    &ctx,
                                    &source_target,
                                    &node_memory_updater,
                                    res,
                                ) {
                                    Ok(true) => {
                                        return Ok(());
                                    }
                                    Ok(false) => {
                                        notified = left;
                                        recv = Box::pin(rx.recv());
                                    }
                                    Err(cause) => {
                                        Self::handle_remote_error(
                                            &ctx,
                                            &cause,
                                            &round_overflowed,
                                            &shutdown_tx,
                                        );
                                        return Err(cause);
                                    }
                                };
                            }
                        }
                    }
                }
            }));
        }

        Ok(StatisticsReceiver {
            exchange_handler,
            _runtime: runtime,
            shutdown_tx: Some(shutdown_tx),
        })
    }

    fn handle_remote_error(
        ctx: &Arc<QueryContext>,
        cause: &ErrorCode,
        round_overflowed: &AtomicBool,
        shutdown_tx: &Sender<bool>,
    ) {
        let round_scoped = (ctx.is_round_scoped_remote_errors()
            && (!cause.is_abort() || cause.is_abort_propagation()))
            || cause.message().contains(RECLUSTER_LINEAGE_FALLBACK)
            || cause.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW)
            || cause
                .message()
                .contains(INVERTED_INDEX_MERGE_SCHEMA_MISMATCH);
        if round_scoped {
            if !round_overflowed.swap(true, Ordering::AcqRel) {
                let _ = shutdown_tx.send(true);
                ctx.finish_round_executor(cause.clone());
            }
        } else if !round_overflowed.load(Ordering::Acquire) {
            ctx.get_current_session().force_kill_query(cause.clone());
        }
    }

    fn recv_data(
        ctx: &Arc<QueryContext>,
        source_target: &str,
        node_memory_usage: &Arc<MemoryUpdater>,
        recv_data: Result<Option<DataPacket>>,
    ) -> Result<bool> {
        match recv_data {
            Ok(None) => Ok(true),
            Err(transport_error) => Err(transport_error),
            Ok(Some(DataPacket::ErrorCode(error))) => Err(error),
            Ok(Some(DataPacket::Dictionary(_))) => unreachable!(),
            Ok(Some(DataPacket::FragmentData(_))) => unreachable!(),
            Ok(Some(DataPacket::SerializeProgress(progress))) => {
                for progress_info in progress {
                    if let ProgressInfo::MemoryUsage(memory_usage, peek_memory_usage) =
                        &progress_info
                    {
                        node_memory_usage
                            .memory_usage
                            .store(*memory_usage, Ordering::Relaxed);
                        node_memory_usage
                            .peek_memory_usage
                            .store(*peek_memory_usage, Ordering::Relaxed);
                        continue;
                    }

                    progress_info.inc(source_target, ctx);
                }

                Ok(false)
            }
            Ok(Some(DataPacket::QueryProfiles(profiles))) => {
                ctx.add_query_profiles(&profiles);
                Ok(false)
            }
            Ok(Some(DataPacket::CopyStatus(status))) => {
                log::info!("Merge CopyStatus for {} files", status.files.len());
                ctx.copy_state().copy_status().merge(status);
                Ok(false)
            }
            Ok(Some(DataPacket::MutationStatus(status))) => {
                log::info!("Merge MutationStatus");
                ctx.mutation_state()
                    .mutation_status()
                    .write()
                    .unwrap()
                    .merge_mutation_status(status);
                Ok(false)
            }
            Ok(Some(DataPacket::DataCacheMetrics(metrics))) => {
                ctx.get_data_cache_metrics().merge(metrics);
                Ok(false)
            }
            Ok(Some(DataPacket::QueryPerf(perf))) => {
                ctx.set_nodes_perf(source_target.to_string(), perf);
                Ok(false)
            }
            Ok(Some(DataPacket::PartStatistics(stat))) => {
                ctx.merge_pruned_partitions_stats(&stat);
                Ok(false)
            }
            Ok(Some(DataPacket::QueryPerfCounters(counters))) => {
                ctx.set_nodes_perf_counters(source_target.to_string(), counters);
                Ok(false)
            }
            Ok(Some(DataPacket::IoStats(stats))) => {
                ctx.merge_remote_io_stats(&stats);
                Ok(false)
            }
        }
    }

    pub fn shutdown(&mut self, has_err: bool) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(has_err);
        }
    }

    pub fn wait_shutdown(&mut self) -> Result<()> {
        let mut exchanges_handler = std::mem::take(&mut self.exchange_handler);
        futures::executor::block_on(async move {
            while let Some(exchange_handler) = exchanges_handler.pop() {
                exchange_handler.await??;
            }

            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_base::base::WatchNotify;

    use super::*;
    use crate::sessions::TableContextQueryState;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_round_scoped_remote_errors_do_not_poison_batch_context() -> anyhow::Result<()> {
        let ctx = TestFixture::setup().await?.new_query_ctx().await?;
        let _g = ctx.enter_round_scoped_remote_errors();
        let send_err = |err: ErrorCode| {
            let ctx = ctx.clone();
            async move {
                let (tx, rx) = async_channel::bounded(1);
                let ex = FlightExchange::create_receiver(Arc::new(WatchNotify::new()), rx);
                let map = HashMap::from([("w".into(), ex)]);
                let mut sr = StatisticsReceiver::spawn_receiver(&ctx, map)?;
                tx.send(Ok(DataPacket::ErrorCode(err).try_into()?)).await?;
                Ok::<_, anyhow::Error>(sr.wait_shutdown().unwrap_err())
            }
        };
        let e1 = send_err(ErrorCode::StorageOther("missing block")).await?;
        assert!(e1.message().contains("missing block") && ctx.check_aborting().is_ok());
        ctx.clear_pending_round_error();
        let e2 = send_err(ErrorCode::AbortedQuery("peer closed")).await?;
        assert!(e2.is_abort_propagation() && ctx.check_aborting().is_ok());
        ctx.clear_pending_round_error();
        let e3 = send_err(ErrorCode::QueryKilled("killed")).await?;
        assert!(e3.code() == ErrorCode::QUERY_KILLED && ctx.check_aborting().is_err());
        Ok(())
    }
}
