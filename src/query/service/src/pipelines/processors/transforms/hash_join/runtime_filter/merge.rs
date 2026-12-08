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

use databend_common_catalog::sbbf::Sbbf;
use databend_common_exception::Result;
use databend_common_expression::Column;

use super::local_builder::SharedBloomCollector;
use super::local_builder::target_bloom_bytes;
use super::packet::BloomFilterPayload;
use super::packet::JoinRuntimeFilterPacket;
use super::packet::RuntimeFilterPacket;
use super::packet::SerializableDomain;

/// Above this total hash count during merge, compact directly into an SBBF instead of
/// concatenating a large `Vec<u64>`.
const MERGE_HASH_TO_SBBF_THRESHOLD: usize = 1_000_000;

pub fn merge_join_runtime_filter_packets(
    packets: Vec<JoinRuntimeFilterPacket>,
    inlist_threshold: usize,
    bloom_threshold: usize,
    min_max_threshold: usize,
) -> Result<JoinRuntimeFilterPacket> {
    merge_join_runtime_filter_packets_with_shared(
        packets,
        None,
        inlist_threshold,
        bloom_threshold,
        min_max_threshold,
    )
}

pub fn merge_join_runtime_filter_packets_with_shared(
    packets: Vec<JoinRuntimeFilterPacket>,
    shared_bloom: Option<&SharedBloomCollector>,
    inlist_threshold: usize,
    bloom_threshold: usize,
    min_max_threshold: usize,
) -> Result<JoinRuntimeFilterPacket> {
    log::info!(
        "RUNTIME-FILTER: merge_join_runtime_filter_packets input: {:?}",
        packets
    );
    let total_build_rows: usize = packets.iter().map(|packet| packet.build_rows).sum();
    let mut shared_sbbfs = shared_bloom
        .map(SharedBloomCollector::take_sbbfs)
        .unwrap_or_default();

    // If any packet is incomplete (disable_all_due_to_spill), the merged result is also incomplete
    if packets.iter().any(|packet| packet.disable_all_due_to_spill) {
        let result = JoinRuntimeFilterPacket::disable_all(total_build_rows);
        log::info!(
            "RUNTIME-FILTER: merge_join_runtime_filter_packets output: build_rows={}, disable_all_due_to_spill=true",
            total_build_rows
        );
        return Ok(result);
    }

    let should_merge_inlist = total_build_rows < inlist_threshold;
    let should_merge_bloom =
        total_build_rows < bloom_threshold && !shared_bloom.is_some_and(|s| s.is_overflowed());
    let should_merge_min_max = total_build_rows < min_max_threshold;

    let mut packets = packets
        .into_iter()
        .filter_map(|packet| packet.packets)
        .collect::<Vec<_>>();

    // Skip packets that `JoinRuntimeFilterPacket::packets` is `None`
    if packets.is_empty() {
        return Ok(JoinRuntimeFilterPacket::complete_without_filters(
            total_build_rows,
        ));
    }

    let ids: Vec<usize> = packets[0].keys().copied().collect();
    let mut result = HashMap::with_capacity(ids.len());
    for id in ids {
        let mut per_id = Vec::with_capacity(packets.len());
        for packet in &mut packets {
            if let Some(rf_packet) = packet.remove(&id) {
                per_id.push(rf_packet);
            }
        }
        let inlist = if should_merge_inlist {
            merge_inlist(&mut per_id)?
        } else {
            None
        };
        let min_max = if should_merge_min_max {
            merge_min_max(&mut per_id)
        } else {
            None
        };
        let bloom = if should_merge_bloom {
            merge_bloom(&mut per_id, shared_sbbfs.remove(&id), bloom_threshold)?
        } else {
            None
        };
        result.insert(id, RuntimeFilterPacket {
            id,
            inlist,
            min_max,
            bloom,
        });
    }

    log::info!(
        "RUNTIME-FILTER: merge_join_runtime_filter_packets output: {:?}",
        result
    );

    if result.is_empty() {
        return Ok(JoinRuntimeFilterPacket::complete_without_filters(
            total_build_rows,
        ));
    }

    Ok(JoinRuntimeFilterPacket::complete(result, total_build_rows))
}

fn merge_inlist(packets: &mut [RuntimeFilterPacket]) -> Result<Option<Column>> {
    if packets.iter().any(|packet| packet.inlist.is_none()) {
        return Ok(None);
    }
    let columns = packets
        .iter_mut()
        .map(|packet| packet.inlist.take().unwrap())
        .collect::<Vec<_>>();
    let column = Column::concat_columns(columns)?;
    Ok(Some(column))
}

fn merge_min_max(packets: &mut [RuntimeFilterPacket]) -> Option<SerializableDomain> {
    if packets.iter().any(|packet| packet.min_max.is_none()) {
        return None;
    }
    let mut iter = packets
        .iter_mut()
        .map(|packet| packet.min_max.take().unwrap());
    let first = iter.next()?;
    let mut min = first.min;
    let mut max = first.max;
    for domain in iter {
        if domain.min < min {
            min = domain.min;
        }
        if domain.max > max {
            max = domain.max;
        }
    }
    Some(SerializableDomain { min, max })
}

fn merge_bloom(
    packets: &mut [RuntimeFilterPacket],
    shared_sbbf: Option<Sbbf>,
    bloom_threshold: usize,
) -> Result<Option<BloomFilterPayload>> {
    if packets.iter().any(|packet| packet.bloom.is_none()) {
        return Ok(None);
    }

    let has_sbbf = shared_sbbf.is_some()
        || packets
            .iter()
            .any(|packet| matches!(packet.bloom, Some(BloomFilterPayload::Sbbf(_))));
    let total_hashes: usize = packets
        .iter()
        .map(|packet| match packet.bloom.as_ref() {
            Some(BloomFilterPayload::Hashes(h)) => h.len(),
            _ => 0,
        })
        .sum();

    if !has_sbbf && total_hashes <= MERGE_HASH_TO_SBBF_THRESHOLD {
        let mut iter = packets
            .iter_mut()
            .map(|packet| match packet.bloom.take().unwrap() {
                BloomFilterPayload::Hashes(h) => h,
                BloomFilterPayload::Sbbf(_) => unreachable!(),
            });
        let Some(mut merged) = iter.next() else {
            return Ok(None);
        };
        merged.reserve(total_hashes.saturating_sub(merged.len()));
        for other in iter {
            merged.extend_from_slice(&other);
        }
        return Ok(Some(BloomFilterPayload::Hashes(merged)));
    }

    let mut acc = shared_sbbf;
    let mut pending_hashes: Vec<Vec<u64>> = Vec::new();
    for packet in packets.iter_mut() {
        match packet.bloom.take().unwrap() {
            BloomFilterPayload::Sbbf(sbbf) => match &mut acc {
                Some(existing) => existing.union_folding(sbbf),
                None => acc = Some(sbbf),
            },
            BloomFilterPayload::Hashes(hashes) => {
                if !hashes.is_empty() {
                    if let Some(existing) = &mut acc {
                        existing.insert_hash_batch(&hashes);
                    } else {
                        pending_hashes.push(hashes);
                    }
                }
            }
        }
    }

    let mut sbbf = match acc {
        Some(sbbf) => sbbf,
        None => {
            let num_bytes = target_bloom_bytes(bloom_threshold)?;
            Sbbf::with_num_of_bytes(num_bytes)
        }
    };
    for hashes in pending_hashes {
        sbbf.insert_hash_batch(&hashes);
    }
    Ok(Some(BloomFilterPayload::Sbbf(sbbf)))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    fn int_column(values: &[i32]) -> Column {
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, values.len());
        for value in values {
            builder.push(Scalar::Number(NumberScalar::Int32(*value)).as_ref());
        }
        builder.build()
    }

    #[test]
    fn test_merge_short_circuit_all_types() -> Result<()> {
        let mut runtime_filters = HashMap::new();
        runtime_filters.insert(1, RuntimeFilterPacket {
            id: 1,
            inlist: Some(int_column(&[1, 2, 3])),
            min_max: Some(SerializableDomain {
                min: Scalar::Number(NumberScalar::Int32(1)),
                max: Scalar::Number(NumberScalar::Int32(3)),
            }),
            bloom: Some(BloomFilterPayload::Hashes(vec![11, 22, 33])),
        });

        let packet = JoinRuntimeFilterPacket::complete(runtime_filters, 100);
        let merged = merge_join_runtime_filter_packets(vec![packet], 1, 1, 1)?;

        assert_eq!(merged.build_rows, 100);
        let packet = merged.packets.unwrap().remove(&1).unwrap();
        assert!(packet.inlist.is_none());
        assert!(packet.min_max.is_none());
        assert!(packet.bloom.is_none());
        assert!(!merged.disable_all_due_to_spill);
        Ok(())
    }

    #[test]
    fn test_merge_short_circuit_inlist_only() -> Result<()> {
        let mut runtime_filters_1 = HashMap::new();
        runtime_filters_1.insert(7, RuntimeFilterPacket {
            id: 7,
            inlist: Some(int_column(&[1, 2])),
            min_max: Some(SerializableDomain {
                min: Scalar::Number(NumberScalar::Int32(1)),
                max: Scalar::Number(NumberScalar::Int32(5)),
            }),
            bloom: Some(BloomFilterPayload::Hashes(vec![1, 2])),
        });
        let mut runtime_filters_2 = HashMap::new();
        runtime_filters_2.insert(7, RuntimeFilterPacket {
            id: 7,
            inlist: Some(int_column(&[3, 4])),
            min_max: Some(SerializableDomain {
                min: Scalar::Number(NumberScalar::Int32(-1)),
                max: Scalar::Number(NumberScalar::Int32(8)),
            }),
            bloom: Some(BloomFilterPayload::Hashes(vec![3, 4])),
        });

        let merged = merge_join_runtime_filter_packets(
            vec![
                JoinRuntimeFilterPacket::complete(runtime_filters_1, 6),
                JoinRuntimeFilterPacket::complete(runtime_filters_2, 5),
            ],
            10,
            100,
            100,
        )?;

        let packet = merged.packets.unwrap().remove(&7).unwrap();
        assert_eq!(merged.build_rows, 11);
        assert!(packet.inlist.is_none());
        assert_eq!(
            packet.bloom,
            Some(BloomFilterPayload::Hashes(vec![1, 2, 3, 4]))
        );
        assert_eq!(
            packet.min_max,
            Some(SerializableDomain {
                min: Scalar::Number(NumberScalar::Int32(-1)),
                max: Scalar::Number(NumberScalar::Int32(8)),
            })
        );
        Ok(())
    }

    #[test]
    fn test_merge_spill_priority() -> Result<()> {
        let merged = merge_join_runtime_filter_packets(
            vec![
                JoinRuntimeFilterPacket::disable_all(10),
                JoinRuntimeFilterPacket::complete_without_filters(5),
            ],
            usize::MAX,
            usize::MAX,
            usize::MAX,
        )?;
        assert!(merged.disable_all_due_to_spill);
        assert_eq!(merged.build_rows, 15);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bloom_rf_scales_above_3m_within_memory_cap() -> Result<()> {
        use databend_common_expression::ColumnRef;
        use databend_common_expression::DataBlock;
        use databend_common_expression::Expr;
        use databend_common_expression::FromData;
        use databend_common_expression::FunctionContext;
        use databend_common_expression::types::Int64Type;
        use databend_common_settings::Settings;

        use super::super::convert::build_runtime_filter_infos;
        use super::super::local_builder::RuntimeFilterLocalBuilder;
        use super::super::packet::MAX_RUNTIME_BLOOM_FILTER_BYTES;
        use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
        use crate::pipelines::processors::transforms::hash_join::util::hash_by_method_for_bloom;

        // Verify raised default threshold (> 3M) while still respecting session overrides.
        let default_settings = Settings::create(
            databend_common_meta_app::tenant::Tenant::new_literal("test"),
        );
        let default_threshold = default_settings.get_bloom_runtime_filter_threshold()? as usize;
        assert!(
            default_threshold >= 20_000_000,
            "expected raised default bloom threshold >= 20M, got {default_threshold}"
        );

        let desc = RuntimeFilterDesc {
            build_key_index: None,
            id: 42,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Number(NumberDataType::Int64),
                display_name: "k".to_string(),
            }),
            probe_targets: vec![(
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: "k".to_string(),
                    data_type: DataType::Number(NumberDataType::Int64),
                    display_name: "k".to_string(),
                }),
                7,
            )],
            build_table_rows: Some(100_000_000),
            probe_table_rows: Some(1_000_000_000),
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: false,
        };

        // Build > 3M rows (3.2M rows across 4 workers = 800K/worker) sharing one collector.
        let shared = SharedBloomCollector::new(&[desc.clone()], default_threshold)?;
        let func_ctx = FunctionContext::default();
        let mut worker_packets = Vec::new();
        let chunk_len: i64 = 100_000;
        let chunks_per_worker: i64 = 8;
        for worker in 0..4i64 {
            let mut builder = RuntimeFilterLocalBuilder::try_create_with_shared(
                &func_ctx,
                vec![desc.clone()],
                0,
                default_threshold,
                0,
                Some(shared.clone()),
            )?
            .unwrap();
            for chunk in 0..chunks_per_worker {
                let start = (worker * chunks_per_worker + chunk) * chunk_len;
                let col = Int64Type::from_data((start..start + chunk_len).collect::<Vec<_>>());
                let block = DataBlock::new_from_columns(vec![col]);
                builder.add_block(&block)?;
            }
            let packet = builder.finish(false)?;
            // Workers that spilled into SharedBloomCollector must NOT carry raw Vec<u64> buffers!
            let rf_pkt = packet.packets.as_ref().unwrap().get(&42).unwrap();
            assert_eq!(rf_pkt.bloom, Some(BloomFilterPayload::Hashes(Vec::new())));
            worker_packets.push(packet);
        }

        let merged = merge_join_runtime_filter_packets_with_shared(
            worker_packets,
            Some(&shared),
            0,
            default_threshold,
            0,
        )?;
        assert_eq!(merged.build_rows, 3_200_000);
        match merged
            .packets
            .as_ref()
            .unwrap()
            .get(&42)
            .unwrap()
            .bloom
            .as_ref()
        {
            Some(BloomFilterPayload::Sbbf(sbbf)) => {
                assert!(
                    sbbf.byte_len() <= MAX_RUNTIME_BLOOM_FILTER_BYTES,
                    "sbbf byte_len {} exceeded cap {}",
                    sbbf.byte_len(),
                    MAX_RUNTIME_BLOOM_FILTER_BYTES
                );
            }
            other => panic!("expected compact Sbbf payload above 3M rows, got {other:?}"),
        }

        // Verify Flight DataBlock round-trip preserves SBBF bit-for-bit.
        let wire_block: DataBlock = merged.clone().try_into()?;
        let decoded = JoinRuntimeFilterPacket::try_from(wire_block)?;
        assert_eq!(decoded, merged);

        // Materialize RuntimeFilterInfo and verify Bloom RF is active, folded, and has 0 FNs.
        let infos =
            build_runtime_filter_infos(decoded, HashMap::from([(42, &desc)]), 20, 4).await?;
        let bloom = infos[&7].filters[0]
            .bloom
            .as_ref()
            .expect("Bloom RF must be active for 3.2M rows");
        assert!(bloom.filter.estimated_memory_size() <= MAX_RUNTIME_BLOOM_FILTER_BYTES);
        // 3.2M distinct keys fold cleanly from 32 MiB down to <= 8 MiB!
        assert!(
            bloom.filter.byte_len() <= 8 * 1024 * 1024,
            "expected folded size <= 8 MiB for 3.2M keys, got {} bytes",
            bloom.filter.byte_len()
        );

        let sample_keys: Vec<i64> = (0..3_200_000i64).step_by(997).collect();
        let sample_col = Int64Type::from_data(sample_keys);
        let method = DataBlock::choose_hash_method_with_types(&[sample_col.data_type()])?;
        let mut hashes = Vec::with_capacity(sample_col.len());
        hash_by_method_for_bloom(
            &method,
            (&[sample_col.clone().into()]).into(),
            sample_col.len(),
            &mut hashes,
        )?;
        assert!(hashes.iter().all(|&h| bloom.filter.check_hash(h)));

        Ok(())
    }

    #[test]
    fn test_shared_bloom_collector_respects_threshold_override_and_overflow() -> Result<()> {
        use databend_common_expression::ColumnRef;
        use databend_common_expression::DataBlock;
        use databend_common_expression::Expr;
        use databend_common_expression::FromData;
        use databend_common_expression::FunctionContext;
        use databend_common_expression::types::Int64Type;

        use super::super::local_builder::RuntimeFilterLocalBuilder;
        use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;

        let desc = RuntimeFilterDesc {
            build_key_index: None,
            id: 1,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Number(NumberDataType::Int64),
                display_name: "k".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(10_000_000),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: false,
        };

        // User overrides threshold to 300_000; 2 workers each insert 200_000 rows (400K > 300K).
        let threshold = 300_000;
        let shared = SharedBloomCollector::new(&[desc.clone()], threshold)?;
        let func_ctx = FunctionContext::default();
        let mut packets = Vec::new();
        for w in 0..2i64 {
            let mut b = RuntimeFilterLocalBuilder::try_create_with_shared(
                &func_ctx,
                vec![desc.clone()],
                0,
                threshold,
                0,
                Some(shared.clone()),
            )?
            .unwrap();
            let col = Int64Type::from_data((w * 200_000..(w + 1) * 200_000).collect::<Vec<_>>());
            b.add_block(&DataBlock::new_from_columns(vec![col]))?;
            packets.push(b.finish(false)?);
        }
        assert!(shared.is_overflowed());
        let merged =
            merge_join_runtime_filter_packets_with_shared(packets, Some(&shared), 0, threshold, 0)?;
        assert!(merged.packets.unwrap().get(&1).unwrap().bloom.is_none());
        Ok(())
    }

    #[test]
    fn test_merge_mixed_hashes_and_sbbf_packets() -> Result<()> {
        let mut sbbf = Sbbf::with_num_of_bytes(4096);
        sbbf.insert_hash_batch(&[1001, 1002, 1003]);

        let mut p1 = HashMap::new();
        p1.insert(5, RuntimeFilterPacket {
            id: 5,
            inlist: None,
            min_max: None,
            bloom: Some(BloomFilterPayload::Hashes(vec![2001, 2002])),
        });
        let mut p2 = HashMap::new();
        p2.insert(5, RuntimeFilterPacket {
            id: 5,
            inlist: None,
            min_max: None,
            bloom: Some(BloomFilterPayload::Sbbf(sbbf)),
        });

        let merged = merge_join_runtime_filter_packets(
            vec![
                JoinRuntimeFilterPacket::complete(p1, 2),
                JoinRuntimeFilterPacket::complete(p2, 3),
            ],
            0,
            10_000,
            0,
        )?;
        let Some(BloomFilterPayload::Sbbf(out)) = merged.packets.unwrap().remove(&5).unwrap().bloom
        else {
            panic!("expected Sbbf payload");
        };
        for h in [1001, 1002, 1003, 2001, 2002] {
            assert!(out.check_hash(h), "missing hash {h}");
        }
        Ok(())
    }
}
