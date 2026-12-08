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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use super::merge::merge_join_runtime_filter_packets;
use super::packet::JoinRuntimeFilterPacket;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

pub async fn get_global_runtime_filter_packet(
    broadcast_id: u32,
    local_packet: JoinRuntimeFilterPacket,
    ctx: &QueryContext,
) -> Result<JoinRuntimeFilterPacket> {
    let sender = ctx.broadcast_source_sender(broadcast_id);
    let receiver = ctx.broadcast_sink_receiver(broadcast_id);

    sender
        .send(local_packet.try_into()?)
        .await
        .map_err(|_| ErrorCode::TokioError("send runtime filter shards failed"))?;
    sender.close();

    let settings = ctx.get_settings();
    let inlist_threshold = settings.get_inlist_runtime_filter_threshold()? as usize;
    let bloom_threshold = settings.get_bloom_runtime_filter_threshold()? as usize;
    let min_max_threshold = settings.get_min_max_runtime_filter_threshold()? as usize;

    // Stream-merge shards as they arrive so peak memory stays bounded by two filters regardless
    // of cluster size.
    let mut merged: Option<JoinRuntimeFilterPacket> = None;
    while let Ok(data_block) = receiver.recv().await {
        let shard = JoinRuntimeFilterPacket::try_from(data_block)?;
        let batch = match merged.take() {
            Some(acc) => vec![acc, shard],
            None => vec![shard],
        };
        merged = Some(merge_join_runtime_filter_packets(
            batch,
            inlist_threshold,
            bloom_threshold,
            min_max_threshold,
        )?);
    }

    Ok(merged.unwrap_or_else(|| JoinRuntimeFilterPacket::complete_without_filters(0)))
}
