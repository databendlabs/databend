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

use databend_common_catalog::runtime_filter_info::RuntimeFilterBloom;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterExact;
use databend_common_catalog::runtime_filter_info::RuntimeFilterInfo;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_catalog::sbbf::Sbbf;
use databend_common_catalog::sbbf::SbbfAtomic;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::Constant;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::local_fn;

use super::builder::should_enable_runtime_filter;
use super::packet::BloomFilterPayload;
use super::packet::JoinRuntimeFilterPacket;
use super::packet::MAX_RUNTIME_BLOOM_FILTER_BYTES;
use super::packet::RUNTIME_BLOOM_FILTER_FPP;
use super::packet::SerializableDomain;
use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::hash_join::util::min_max_filter;

/// Minimum hash count to use multi-threaded atomic SBBF construction from raw hashes.
const PARALLEL_BLOOM_BUILD_THRESHOLD: usize = 3_000_000;

/// # Note
///
/// The key in the resulting [`HashMap`] is the scan_id, which identifies the scan operator
/// where the runtime filter will be applied. This is different from the runtime filter's own id,
///
/// Each runtime filter (identified by packet.id) is built once and then applied to multiple scans.
/// The probe_targets in RuntimeFilterDesc specify all (probe_key, scan_id) pairs where this filter should be applied.
/// Exact 0%-FPP runtime filter attachment for a specific probe `scan_id`.
#[derive(Clone)]
pub struct ExactRuntimeFilterTarget {
    pub anchor_filter_id: usize,
    pub exact: RuntimeFilterExact,
}

pub async fn build_runtime_filter_infos(
    packet: JoinRuntimeFilterPacket,
    runtime_filter_descs: HashMap<usize, &RuntimeFilterDesc>,
    selectivity_threshold: u64,
    max_threads: usize,
) -> Result<HashMap<usize, RuntimeFilterInfo>> {
    build_runtime_filter_infos_with_exact(
        packet,
        runtime_filter_descs,
        selectivity_threshold,
        max_threads,
        HashMap::new(),
    )
    .await
}

pub async fn build_runtime_filter_infos_with_exact(
    packet: JoinRuntimeFilterPacket,
    runtime_filter_descs: HashMap<usize, &RuntimeFilterDesc>,
    selectivity_threshold: u64,
    max_threads: usize,
    mut exact_targets: HashMap<usize, ExactRuntimeFilterTarget>,
) -> Result<HashMap<usize, RuntimeFilterInfo>> {
    let total_build_rows = packet.build_rows;
    let mut filters: HashMap<usize, RuntimeFilterInfo> = HashMap::new();
    let mut attached_exact_scans = std::collections::HashSet::new();
    exact_targets.retain(|_, target| {
        runtime_filter_descs
            .get(&target.anchor_filter_id)
            .is_some_and(|desc| {
                should_enable_runtime_filter(desc, total_build_rows, selectivity_threshold)
            })
    });

    if let Some(packets) = packet.packets {
        // Iterate over all runtime filter packets
        for packet in packets.into_values() {
            let desc = runtime_filter_descs.get(&packet.id).unwrap();
            let bloom_enabled =
                should_enable_runtime_filter(desc, total_build_rows, selectivity_threshold);
            // Skip building the lossy Bloom filter when every probe target of this RF is
            // already superseded by a 0%-FPP exact broadcast filter on the same scan.
            let all_targets_covered_by_exact = !desc.probe_targets.is_empty()
                && desc.probe_targets.iter().all(|(_, scan_id)| {
                    exact_targets
                        .get(scan_id)
                        .is_some_and(|t| t.exact.covered_filter_ids.contains(&desc.id))
                });
            // The bloom filter depends only on the build side, so all probe targets
            // of this packet share one immutable filter.
            let bloom = match packet.bloom {
                Some(payload) if bloom_enabled && !all_targets_covered_by_exact => {
                    Some(build_bloom_filter(payload, max_threads, desc.id).await?)
                }
                _ => None,
            };

            // Apply this single runtime filter to all probe targets (scan_id, probe_key pairs)
            // This implements the design goal: "one runtime filter built once, pushed down to multiple scans"
            for (probe_key, scan_id) in &desc.probe_targets {
                let entry = filters.entry(*scan_id).or_default();

                let (inlist, inlist_value_count) = if let Some(ref inlist) = packet.inlist {
                    let (expr, value_count) = build_inlist_filter(inlist.clone(), probe_key)?;
                    (Some(expr), value_count)
                } else {
                    (None, 0)
                };
                let min_max = if let Some(ref min_max) = packet.min_max {
                    Some(build_min_max_filter(
                        min_max.clone(),
                        probe_key,
                        &desc.build_key,
                    )?)
                } else {
                    None
                };

                let covered_by_exact = exact_targets
                    .get(scan_id)
                    .is_some_and(|t| t.exact.covered_filter_ids.contains(&desc.id));
                let target_bloom = if covered_by_exact {
                    None
                } else {
                    bloom.clone()
                };
                let exact = if !attached_exact_scans.contains(scan_id)
                    && exact_targets
                        .get(scan_id)
                        .is_some_and(|t| t.anchor_filter_id == desc.id)
                {
                    attached_exact_scans.insert(*scan_id);
                    exact_targets.get(scan_id).map(|t| t.exact.clone())
                } else {
                    None
                };
                let enabled = target_bloom.is_some()
                    || exact.is_some()
                    || inlist.is_some()
                    || min_max.is_some();

                let runtime_entry = RuntimeFilterEntry {
                    id: desc.id,
                    probe_expr: probe_key.clone(),
                    bloom: target_bloom,
                    exact,
                    inlist,
                    inlist_value_count,
                    min_max,
                    stats: Arc::new(RuntimeFilterStats::new()),
                    build_rows: total_build_rows,
                    build_table_rows: desc.build_table_rows,
                    enabled,
                };

                entry.filters.push(runtime_entry);
            }
        }
    }

    // Also attach any exact target whose RF packet was omitted (e.g. build rows above
    // bloom/inlist/min_max thresholds while the local broadcast hash table still fits in RAM).
    for (scan_id, target) in exact_targets.drain() {
        if attached_exact_scans.contains(&scan_id) {
            continue;
        }
        let Some(probe_expr) = target.exact.probe_exprs.first().cloned() else {
            continue;
        };
        let build_table_rows = runtime_filter_descs
            .get(&target.anchor_filter_id)
            .and_then(|d| d.build_table_rows);
        filters
            .entry(scan_id)
            .or_default()
            .filters
            .push(RuntimeFilterEntry {
                id: target.anchor_filter_id,
                probe_expr,
                bloom: None,
                exact: Some(target.exact),
                inlist: None,
                inlist_value_count: 0,
                min_max: None,
                stats: Arc::new(RuntimeFilterStats::new()),
                build_rows: total_build_rows,
                build_table_rows,
                enabled: true,
            });
    }

    Ok(filters)
}

fn build_inlist_filter(inlist: Column, probe_key: &Expr<String>) -> Result<(Expr<String>, usize)> {
    let inlist_value_count = inlist.len();
    if inlist.len() == 0 {
        return Ok((
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(false),
                data_type: DataType::Boolean,
            }),
            0,
        ));
    }
    let probe_data_type = probe_key.data_type().clone();
    let eq_exprs = inlist
        .iter()
        .map(|scalar_ref| {
            let value = Expr::Constant(Constant {
                span: None,
                scalar: scalar_ref.to_owned(),
                data_type: probe_data_type.clone(),
            });
            local_fn!("eq").call_with_span(probe_key.span(), vec![probe_key.clone(), value])
        })
        .collect::<Result<Vec<_>>>()?;

    let expr = if eq_exprs.len() == 1 {
        eq_exprs[0].clone()
    } else {
        local_fn!("or_filters").call(eq_exprs)?
    };

    Ok((expr, inlist_value_count))
}

fn build_min_max_filter(
    min_max: SerializableDomain,
    probe_key: &Expr<String>,
    build_key: &Expr,
) -> Result<Expr<String>> {
    let min_max = Domain::from_min_max(
        min_max.min,
        min_max.max,
        &build_key.data_type().remove_nullable(),
    );
    let min_max_filter = match min_max {
        Domain::Number(domain) => match domain {
            NumberDomain::UInt8(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::UInt16(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::UInt32(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::UInt64(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int8(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int16(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int32(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int64(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Float32(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Float64(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
        },
        Domain::String(domain) => {
            let min = Scalar::String(domain.min);
            let max = Scalar::String(domain.max.unwrap());
            min_max_filter(min, max, probe_key)?
        }
        Domain::Date(date_domain) => {
            let min = Scalar::Date(date_domain.min);
            let max = Scalar::Date(date_domain.max);
            min_max_filter(min, max, probe_key)?
        }
        _ => {
            return Err(ErrorCode::UnsupportedDataType(format!(
                "Unsupported domain {:?} for runtime filter",
                min_max,
            )));
        }
    };
    Ok(min_max_filter)
}

async fn build_bloom_filter(
    payload: BloomFilterPayload,
    max_threads: usize,
    filter_id: usize,
) -> Result<RuntimeFilterBloom> {
    let bloom = match payload {
        BloomFilterPayload::Sbbf(mut filter) => {
            let unfolded_size = filter.estimated_memory_size();
            filter.fold_to_target_fpp(RUNTIME_BLOOM_FILTER_FPP);
            log::info!(
                "filter_id: {}, prebuilt sbbf folded size: {} -> {} bytes",
                filter_id,
                unfolded_size,
                filter.estimated_memory_size()
            );
            return Ok(RuntimeFilterBloom {
                filter: Arc::new(filter),
            });
        }
        BloomFilterPayload::Hashes(hashes) => hashes,
    };

    let total_items = bloom.len();

    if total_items < PARALLEL_BLOOM_BUILD_THRESHOLD {
        let mut filter = Sbbf::new_with_ndv_fpp_max_bytes(
            total_items as u64,
            RUNTIME_BLOOM_FILTER_FPP,
            MAX_RUNTIME_BLOOM_FILTER_BYTES,
        )
        .map_err(ErrorCode::Internal)?;
        filter.insert_hash_batch(&bloom);
        filter.fold_to_target_fpp(RUNTIME_BLOOM_FILTER_FPP);
        return Ok(RuntimeFilterBloom {
            filter: Arc::new(filter),
        });
    }

    let start = std::time::Instant::now();
    let builder = SbbfAtomic::new_with_ndv_fpp_max_bytes(
        total_items as u64,
        RUNTIME_BLOOM_FILTER_FPP,
        MAX_RUNTIME_BLOOM_FILTER_BYTES,
    )
    .map_err(ErrorCode::Internal)?
    .insert_hash_batch_parallel(bloom, max_threads);
    let mut filter = builder.finish();
    let unfolded_size = filter.estimated_memory_size();
    filter.fold_to_target_fpp(RUNTIME_BLOOM_FILTER_FPP);
    log::info!(
        "filter_id: {}, build_time: {:?}, size: {} -> {} bytes",
        filter_id,
        start.elapsed(),
        unfolded_size,
        filter.estimated_memory_size()
    );

    Ok(RuntimeFilterBloom {
        filter: Arc::new(filter),
    })
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::HashMap;
    use std::sync::Arc;

    use databend_common_catalog::sbbf::Sbbf;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::ConstantFolder;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Domain;
    use databend_common_expression::Evaluator;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_functions::BUILTIN_FUNCTIONS;

    use super::RUNTIME_BLOOM_FILTER_FPP;
    use super::build_bloom_filter;
    use super::build_inlist_filter;
    use super::build_min_max_filter;
    use super::build_runtime_filter_infos;
    use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::BloomFilterPayload;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::JoinRuntimeFilterPacket;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::RuntimeFilterPacket;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SerializableDomain;

    #[tokio::test(flavor = "current_thread")]
    async fn test_build_runtime_filter_infos_selectivity_threshold_only_disables_bloom() {
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, 2);
        builder.push(Scalar::Number(1i32.into()).as_ref());
        builder.push(Scalar::Number(10i32.into()).as_ref());
        let inlist = builder.build();

        let build_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: data_type.clone(),
            display_name: "build_key".to_string(),
        });
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "probe_key".to_string(),
            data_type: data_type.clone(),
            display_name: "probe_key".to_string(),
        });
        let mut desc = RuntimeFilterDesc {
            build_key_index: None,
            id: 0,
            build_key,
            probe_targets: vec![(probe_key, 7)],
            build_table_rows: Some(10),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
        };

        let mut packets = HashMap::new();
        packets.insert(0, RuntimeFilterPacket {
            id: 0,
            inlist: Some(inlist),
            min_max: Some(SerializableDomain {
                min: Scalar::Number(1i32.into()),
                max: Scalar::Number(10i32.into()),
            }),
            bloom: Some(BloomFilterPayload::Hashes(vec![11, 22])),
        });

        let runtime_filter_infos = build_runtime_filter_infos(
            JoinRuntimeFilterPacket::complete(packets.clone(), 2),
            HashMap::from([(0, &desc)]),
            1,
            1,
        )
        .await
        .unwrap();

        let entry = &runtime_filter_infos.get(&7).unwrap().filters[0];
        assert!(entry.bloom.is_none());
        assert!(entry.inlist.is_some());
        assert_eq!(entry.inlist_value_count, 2);
        assert!(entry.min_max.is_some());
        assert!(entry.enabled);

        // Probe statistics alone can admit Bloom; the other filter kinds
        // must still be materialized.
        desc.build_table_rows = None;
        desc.probe_table_rows = Some(1000);
        let infos = build_runtime_filter_infos(
            JoinRuntimeFilterPacket::complete(packets.clone(), 2),
            HashMap::from([(0, &desc)]),
            1,
            1,
        )
        .await
        .unwrap();
        let entry = &infos[&7].filters[0];
        assert!(entry.bloom.is_some());
        assert!(entry.inlist.is_some());
        assert!(entry.min_max.is_some());

        // One RF can target different scans/expressions. Stats are allocated
        // inside the target loop; cloning an entry shares only that entry.
        let probe = desc.probe_targets[0].0.clone();
        desc.probe_targets.push((probe, 8));
        desc.probe_targets.push((
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: "another_probe_key".into(),
                data_type: data_type.clone(),
                display_name: "another_probe_key".into(),
            }),
            7,
        ));
        desc.probe_table_rows = None;
        desc.build_table_rows = Some(1000);
        let infos = build_runtime_filter_infos(
            JoinRuntimeFilterPacket::complete(packets, 2),
            HashMap::from([(0, &desc)]),
            1,
            1,
        )
        .await
        .unwrap();
        let first = &infos[&7].filters[0];
        let other = &infos[&8].filters[0];
        let worker = first.clone();
        assert!(std::sync::Arc::ptr_eq(&first.stats, &worker.stats));
        assert!(!std::sync::Arc::ptr_eq(&first.stats, &other.stats));
        worker.stats.record_bloom(0, 0, 10, 10);
        assert!(first.stats.bloom_disabled());
        assert!(!other.stats.bloom_disabled());
        assert!(!infos[&7].filters[1].stats.bloom_disabled());
        assert!(!std::sync::Arc::ptr_eq(
            &first.stats,
            &infos[&7].filters[1].stats
        ));
        assert!(first.inlist.is_some());
        assert!(first.min_max.is_some());
    }

    #[test]
    fn test_bloom_enable_ratios() {
        use super::super::builder::should_enable_runtime_filter;

        let key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: "key".into(),
        });
        let mut desc = RuntimeFilterDesc {
            build_key_index: None,
            id: 0,
            build_key: key,
            probe_targets: vec![],
            build_table_rows: None,
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
        };
        for (build, probe, expected) in [
            (None, None, false),
            (Some(0), Some(0), false),
            (Some(100), None, false), // Strict equality: 10/100 == 10%.
            (Some(101), None, true),
            (None, Some(101), true),
            (Some(0), Some(101), true),
            (Some(101), Some(0), true),
            (Some(10), Some(100), false),
        ] {
            desc.build_table_rows = build;
            desc.probe_table_rows = probe;
            assert_eq!(should_enable_runtime_filter(&desc, 10, 10), expected);
            assert!(!should_enable_runtime_filter(&desc, 0, 10));
            assert!(!should_enable_runtime_filter(&desc, 10, 0));
        }
        desc.build_table_rows = Some(u64::MAX);
        assert_eq!(
            should_enable_runtime_filter(&desc, usize::MAX, 100),
            (usize::MAX as u128) < (u64::MAX as u128),
        );
        assert!(should_enable_runtime_filter(&desc, 1, u64::MAX));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_build_runtime_filter_infos_shares_bloom_across_probe_targets() {
        let data_type = DataType::Number(NumberDataType::Int32);
        let column = |name: &str| {
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: name.to_string(),
                data_type: data_type.clone(),
                display_name: name.to_string(),
            })
        };
        let build_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: data_type.clone(),
            display_name: "build_key".to_string(),
        });
        // Filter 0 has targets in two scans and a second target in scan 7,
        // as a UNION ALL probe or join equivalence produces.
        let desc = RuntimeFilterDesc {
            build_key_index: None,
            id: 0,
            build_key,
            probe_targets: vec![(column("a"), 7), (column("b"), 8), (column("c"), 7)],
            build_table_rows: Some(1000),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
        };
        let mut other_desc = desc.clone();
        other_desc.id = 1;
        other_desc.probe_targets = vec![(column("d"), 9)];

        let packets = HashMap::from([
            (0, RuntimeFilterPacket {
                id: 0,
                inlist: None,
                min_max: None,
                bloom: Some(BloomFilterPayload::Hashes(vec![11, 22])),
            }),
            (1, RuntimeFilterPacket {
                id: 1,
                inlist: None,
                min_max: None,
                bloom: Some(BloomFilterPayload::Hashes(vec![33, 44])),
            }),
        ]);

        let infos = build_runtime_filter_infos(
            JoinRuntimeFilterPacket::complete(packets, 2),
            HashMap::from([(0, &desc), (1, &other_desc)]),
            1,
            1,
        )
        .await
        .unwrap();

        let bloom = |scan_id: usize, index: usize| {
            infos[&scan_id].filters[index]
                .bloom
                .as_ref()
                .unwrap()
                .filter
                .clone()
        };
        let shared = bloom(7, 0);
        assert!(Arc::ptr_eq(&shared, &bloom(8, 0)));
        assert!(Arc::ptr_eq(&shared, &bloom(7, 1)));
        assert!([11, 22].into_iter().all(|hash| shared.check_hash(hash)));

        let other = bloom(9, 0);
        assert!(!Arc::ptr_eq(&shared, &other));
        assert!([33, 44].into_iter().all(|hash| other.check_hash(hash)));

        // Statistics stay per target.
        assert!(!Arc::ptr_eq(
            &infos[&7].filters[0].stats,
            &infos[&8].filters[0].stats
        ));
    }

    #[test]
    fn test_build_inlist_filter() {
        let func_ctx = FunctionContext::default();

        // Create test column with values {1, 10}
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, 2);
        builder.push(Scalar::Number(1i32.into()).as_ref());
        builder.push(Scalar::Number(10i32.into()).as_ref());
        let inlist = builder.build();

        // Create probe key expression: column_a
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "column_a".to_string(),
            data_type: data_type.clone(),
            display_name: "column_a".to_string(),
        });

        // Build the filter expression
        let (filter_expr, inlist_value_count) = build_inlist_filter(inlist, &probe_key).unwrap();
        assert_eq!(inlist_value_count, 2);

        // Test with ConstantFolder - case where column_a in [2,10] (can be folded to constant)
        let mut input_domains = HashMap::new();
        let domain_value_2_10 = Domain::from_min_max(
            Scalar::Number(2i32.into()),
            Scalar::Number(10i32.into()),
            &data_type,
        );
        input_domains.insert("column_a".to_string(), domain_value_2_10);

        let (folded_expr, _) = ConstantFolder::fold_with_domain(
            Cow::Borrowed(&filter_expr),
            &input_domains,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Verify it's not folded to constant
        assert!(folded_expr.as_constant().is_none());

        // Test with ConstantFolder - case where column_a in [2,9] (should evaluate to false)
        let mut input_domains_false = HashMap::new();
        let domain_value_2_9 = Domain::from_min_max(
            Scalar::Number(2i32.into()),
            Scalar::Number(9i32.into()),
            &data_type,
        );
        input_domains_false.insert("column_a".to_string(), domain_value_2_9);

        let (folded_expr_false, _) = ConstantFolder::fold_with_domain(
            Cow::Owned(filter_expr),
            &input_domains_false,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Range [2,9] does not intersect with {1, 10}, so it should fold to constant false
        match folded_expr_false.as_ref() {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            }) => {
                println!("✓ Test passed: column_a in [2,9] correctly evaluated to false");
            }
            _ => {
                panic!("Expected constant false, got: {:?}", folded_expr_false);
            }
        }
    }

    #[test]
    fn test_runtime_filters_evaluate_full_probe_expression() {
        let int32_type = DataType::Number(NumberDataType::Int32);
        let probe_column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "a".to_string(),
            data_type: int32_type.clone(),
            display_name: "a".to_string(),
        });
        let ten = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(10)),
            data_type: int32_type.clone(),
        });
        let probe_expr = check_function(
            None,
            "plus",
            &[],
            vec![probe_column, ten],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();

        let mut inlist_builder = ColumnBuilder::with_capacity(probe_expr.data_type(), 1);
        inlist_builder.push(Scalar::Number(11i64.into()).as_ref());
        let (inlist, _) = build_inlist_filter(inlist_builder.build(), &probe_expr).unwrap();

        let build_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: probe_expr.data_type().clone(),
            display_name: "build_key".to_string(),
        });
        let min_max = build_min_max_filter(
            SerializableDomain {
                min: Scalar::Number(11i64.into()),
                max: Scalar::Number(11i64.into()),
            },
            &probe_expr,
            &build_key,
        )
        .unwrap();

        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1, 2])]);
        let func_ctx = FunctionContext::default();
        for filter in [inlist, min_max] {
            let filter = filter
                .project_column_ref(|name| if name == "a" { Ok(0) } else { unreachable!() })
                .unwrap();
            let result = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS)
                .run(&filter)
                .unwrap()
                .convert_to_full_column(filter.data_type(), block.num_rows());
            let bitmap = BooleanType::try_downcast_column(&result).unwrap();
            assert_eq!(bitmap.iter().collect::<Vec<_>>(), vec![true, false]);
        }
    }

    fn collect_string_constant_types(expr: &Expr<String>, constant_types: &mut Vec<DataType>) {
        match expr {
            Expr::Constant(Constant {
                scalar: Scalar::String(_),
                data_type,
                ..
            }) => constant_types.push(data_type.clone()),
            Expr::Cast(cast) => collect_string_constant_types(&cast.expr, constant_types),
            Expr::FunctionCall(call) => {
                for arg in &call.args {
                    collect_string_constant_types(arg, constant_types);
                }
            }
            Expr::LambdaFunctionCall(call) => {
                for arg in &call.args {
                    collect_string_constant_types(arg, constant_types);
                }
            }
            Expr::Constant(_) | Expr::ColumnRef(_) => {}
        }
    }

    #[test]
    fn test_build_inlist_filter_nullable_string_preserves_constant_type() {
        let data_type = DataType::String;
        let probe_data_type = DataType::Nullable(Box::new(DataType::String));
        let mut builder = ColumnBuilder::with_capacity(&data_type, 2);
        builder.push(Scalar::String("a".to_string()).as_ref());
        builder.push(Scalar::String("b".to_string()).as_ref());
        let inlist = builder.build();

        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "column_s".to_string(),
            data_type: probe_data_type.clone(),
            display_name: "column_s".to_string(),
        });

        let (filter_expr, inlist_value_count) = build_inlist_filter(inlist, &probe_key).unwrap();
        assert_eq!(inlist_value_count, 2);

        let mut constant_types = Vec::new();
        collect_string_constant_types(&filter_expr, &mut constant_types);
        assert_eq!(constant_types, vec![
            probe_data_type.clone(),
            probe_data_type
        ]);
    }

    #[test]
    fn test_build_inlist_filter_large() {
        let func_ctx = FunctionContext::default();

        // Create test column with 1024 elements: {0, 1, 2, ..., 1023}
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, 1024);
        for i in 0..1024 {
            builder.push(Scalar::Number((i).into()).as_ref());
        }
        let inlist = builder.build();

        // Create probe key expression: column_b
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "column_b".to_string(),
            data_type: data_type.clone(),
            display_name: "column_b".to_string(),
        });

        // Build the filter expression - this should create a balanced binary tree
        let (filter_expr, inlist_value_count) = build_inlist_filter(inlist, &probe_key).unwrap();
        assert_eq!(inlist_value_count, 1024);

        // Verify the expression was built successfully
        assert!(
            filter_expr.as_constant().is_none(),
            "Filter expression should not be a constant"
        );

        // Test with ConstantFolder - case where column_b in [500, 600]
        // (should intersect with our range [0, 1023])
        let mut input_domains = HashMap::new();
        let domain_value_500_600 = Domain::from_min_max(
            Scalar::Number(500i32.into()),
            Scalar::Number(600i32.into()),
            &data_type,
        );
        input_domains.insert("column_b".to_string(), domain_value_500_600);

        let (folded_expr, _) = ConstantFolder::fold_with_domain(
            Cow::Borrowed(&filter_expr),
            &input_domains,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Should not fold to constant since there's intersection
        assert!(
            folded_expr.as_constant().is_none(),
            "Expression should not fold to constant when there's intersection"
        );

        // Test with ConstantFolder - case where column_b in [2000, 3000]
        // (should NOT intersect with our range [0, 1023])
        let mut input_domains_no_intersect = HashMap::new();
        let domain_value_2000_3000 = Domain::from_min_max(
            Scalar::Number(2000i32.into()),
            Scalar::Number(3000i32.into()),
            &data_type,
        );
        input_domains_no_intersect.insert("column_b".to_string(), domain_value_2000_3000);

        let (folded_expr_false, _) = ConstantFolder::fold_with_domain(
            Cow::Owned(filter_expr),
            &input_domains_no_intersect,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Range [2000, 3000] does not intersect with {0, 1, 2, ..., 1023},
        // so it should fold to constant false
        match folded_expr_false.as_ref() {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            }) => {
                println!(
                    "✓ Test passed: column_b in [2000,3000] correctly evaluated to false for 1024 elements"
                );
            }
            _ => {
                panic!(
                    "Expected constant false for non-intersecting range, got: {:?}",
                    folded_expr_false
                );
            }
        }

        println!(
            "✓ Large inlist filter test (1024 elements) passed - balanced binary tree working correctly"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_build_bloom_filter_folds_low_cardinality_keys() {
        fn mix_hash(mut value: u64) -> u64 {
            value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            value ^ (value >> 31)
        }

        // 300K build rows with only 3K distinct keys: the filter is sized for 300K items.
        let distinct = (0..3_000).map(mix_hash).collect::<Vec<_>>();
        let bloom = (0..300_000)
            .map(|row| distinct[row % distinct.len()])
            .collect::<Vec<_>>();
        let unfolded_size = Sbbf::new_with_ndv_fpp(bloom.len() as u64, RUNTIME_BLOOM_FILTER_FPP)
            .unwrap()
            .estimated_memory_size();

        let bloom = build_bloom_filter(BloomFilterPayload::Hashes(bloom), 1, 0)
            .await
            .unwrap();

        let folded_size = bloom.filter.estimated_memory_size();
        assert!(
            folded_size * 16 <= unfolded_size,
            "folded {folded_size} bytes, unfolded {unfolded_size} bytes"
        );
        assert!(distinct.iter().all(|hash| bloom.filter.check_hash(*hash)));
    }
}
