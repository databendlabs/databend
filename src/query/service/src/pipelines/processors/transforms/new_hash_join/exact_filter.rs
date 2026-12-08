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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;

use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
use databend_common_catalog::runtime_filter_info::RuntimeFilterExact;
use databend_common_column::bitmap::Bitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::Expr;
use databend_common_expression::arrow::and_validities;
use databend_common_expression::with_join_hash_method;

use crate::pipelines::processors::transforms::BasicHashJoinState;
use crate::pipelines::processors::transforms::ExactRuntimeFilterTarget;
use crate::pipelines::processors::transforms::HashJoinHashTable;
use crate::pipelines::processors::transforms::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::should_enable_runtime_filter;

/// Zero-copy read-only exact runtime filter backed directly by an already-built local
/// [`BasicHashJoinState`] hash table (e.g. Broadcast / local HashJoin).
///
/// Holding `Arc<BasicHashJoinState>` keeps the immutable hash table and its entry arenas alive
/// for as long as any scan worker evaluates this filter, with zero extra memory allocation.
pub struct HashJoinExactKeyFilter {
    state: Arc<BasicHashJoinState>,
    is_null_equal: Vec<bool>,
}

impl HashJoinExactKeyFilter {
    pub fn new(state: Arc<BasicHashJoinState>, is_null_equal: Vec<bool>) -> Self {
        Self {
            state,
            is_null_equal,
        }
    }
}

impl ExactKeyFilter for HashJoinExactKeyFilter {
    fn filter_columns(&self, probe_columns: &[Column], num_rows: usize) -> Result<Bitmap> {
        if num_rows == 0 {
            return Ok(Bitmap::new());
        }
        if *self.state.build_rows == 0 {
            return Ok(Bitmap::new_constant(false, num_rows));
        }
        if probe_columns.len() != self.is_null_equal.len() {
            return Err(ErrorCode::Internal(format!(
                "ExactKeyFilter key arity mismatch: got {}, expected {}",
                probe_columns.len(),
                self.is_null_equal.len()
            )));
        }

        let mut valids: Option<Bitmap> = None;
        for (col, &null_equals) in probe_columns.iter().zip(self.is_null_equal.iter()) {
            if !null_equals {
                let (is_all_null, col_valids) = col.validity();
                if is_all_null {
                    return Ok(Bitmap::new_constant(false, num_rows));
                }
                valids = and_validities(valids, col_valids.cloned());
                if let Some(bitmap) = valids.as_ref() {
                    if bitmap.null_count() == bitmap.len() {
                        return Ok(Bitmap::new_constant(false, num_rows));
                    }
                    if bitmap.null_count() == 0 {
                        valids = None;
                    }
                }
            }
        }

        let allow_encoded = probe_columns.len() == 1
            && matches!(
                self.state.hash_table.deref(),
                HashJoinHashTable::Serializer(_) | HashJoinHashTable::UniqueSerializer(_)
            );
        let mut entries = Vec::with_capacity(probe_columns.len());
        for (col, &null_equals) in probe_columns.iter().zip(self.is_null_equal.iter()) {
            let mut entry = BlockEntry::from(col.clone());
            if !null_equals && entry.data_type().is_nullable() {
                entry = entry.remove_nullable();
            }
            if !allow_encoded && let BlockEntry::Column(Column::Encoded(encoded)) = entry {
                entry = BlockEntry::from(encoded.decode());
            }
            entries.push(entry);
        }

        with_join_hash_method!(|T| match self.state.hash_table.deref() {
            HashJoinHashTable::T(table) => table.contains_bitmap(&entries, valids, num_rows),
            HashJoinHashTable::Null => Ok(Bitmap::new_constant(false, num_rows)),
        })
    }
}

/// Fast structural check: can at least one probe scan receive a complete exact key tuple for
/// this join? Used at the end of `Stage::Build` to decide whether to defer runtime filter
/// publication until `Stage::BuildFinal` finishes populating the local hash table.
pub fn can_have_exact_filter_targets(
    filters_desc: &[RuntimeFilterDesc],
    build_keys: &[Expr],
    is_null_equal: &[bool],
) -> bool {
    if build_keys.is_empty()
        || build_keys.len() != is_null_equal.len()
        || is_null_equal.iter().any(|&v| v)
        || filters_desc.is_empty()
    {
        return false;
    }

    let mut scan_ids = BTreeSet::new();
    for desc in filters_desc {
        for &(_, scan_id) in &desc.probe_targets {
            scan_ids.insert(scan_id);
        }
    }

    scan_ids.into_iter().any(|scan_id| {
        (0..build_keys.len()).all(|key_idx| {
            let expected_ty = build_keys[key_idx].data_type().remove_nullable();
            filters_desc.iter().any(|desc| {
                desc.build_key_index == Some(key_idx)
                    && desc.probe_targets.iter().any(|(probe_key, target_scan)| {
                        *target_scan == scan_id
                            && probe_key.data_type().remove_nullable() == expected_ty
                    })
            })
        })
    })
}

/// Match each probe `scan_id` that receives all equi-join keys of this join to an
/// [`ExactRuntimeFilterTarget`] backed by `filter`.
pub fn collect_exact_filter_targets(
    filters_desc: &[RuntimeFilterDesc],
    build_keys: &[Expr],
    is_null_equal: &[bool],
    build_rows: usize,
    selectivity_threshold: u64,
    filter: Arc<dyn ExactKeyFilter>,
) -> HashMap<usize, ExactRuntimeFilterTarget> {
    let mut targets = HashMap::new();
    if build_rows == 0
        || build_keys.is_empty()
        || build_keys.len() != is_null_equal.len()
        || is_null_equal.iter().any(|&v| v)
        || filters_desc.is_empty()
    {
        return targets;
    }

    let mut scan_ids = BTreeSet::new();
    for desc in filters_desc {
        for &(_, scan_id) in &desc.probe_targets {
            scan_ids.insert(scan_id);
        }
    }

    for scan_id in scan_ids {
        let mut probe_exprs = Vec::with_capacity(build_keys.len());
        let mut covered_filter_ids = Vec::with_capacity(build_keys.len());
        let mut selectivity_ok = false;
        let mut complete = true;

        for (key_idx, build_key) in build_keys.iter().enumerate() {
            let expected_ty = build_key.data_type().remove_nullable();
            let matched = filters_desc.iter().find_map(|desc| {
                if desc.build_key_index != Some(key_idx) {
                    return None;
                }
                desc.probe_targets
                    .iter()
                    .find(|(probe_key, target_scan)| {
                        *target_scan == scan_id
                            && probe_key.data_type().remove_nullable() == expected_ty
                    })
                    .map(|(probe_key, _)| (desc, probe_key.clone()))
            });

            let Some((desc, probe_key)) = matched else {
                complete = false;
                break;
            };
            if should_enable_runtime_filter(desc, build_rows, selectivity_threshold) {
                selectivity_ok = true;
            }
            probe_exprs.push(probe_key);
            if !covered_filter_ids.contains(&desc.id) {
                covered_filter_ids.push(desc.id);
            }
        }

        if complete
            && selectivity_ok
            && let Some(&anchor_filter_id) = covered_filter_ids.first()
        {
            targets.insert(scan_id, ExactRuntimeFilterTarget {
                anchor_filter_id,
                exact: RuntimeFilterExact {
                    probe_exprs,
                    filter: filter.clone(),
                    covered_filter_ids,
                },
            });
        }
    }

    targets
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::HashMethodFixedKeys;
    use databend_common_expression::HashMethodSerializer;
    use databend_common_expression::HashMethodSingleBinary;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::nullable::NullableColumn;

    use super::*;
    use crate::pipelines::processors::transforms::FixedKeyHashJoinHashTable;
    use crate::pipelines::processors::transforms::SerializerHashJoinHashTable;
    use crate::pipelines::processors::transforms::SingleBinaryHashJoinHashTable;
    use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
    use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashMap;

    fn build_fixed_u64_state(keys: Vec<i64>) -> Arc<BasicHashJoinState> {
        let state = Arc::new(BasicHashJoinState::create());
        let n = keys.len();
        *state.build_rows.as_mut() = n;
        let table = FixedKeyHashJoinHashTable::<u64, false>::new(
            HashJoinHashMap::<u64>::with_build_row_num(n),
            HashMethodFixedKeys::<u64>::default(),
        );
        let col = Int64Type::from_data(keys);
        let block = DataBlock::new(vec![BlockEntry::from(col)], n);
        let mut arena = Vec::new();
        table.insert(block, 0, &mut arena).unwrap();
        *state.hash_table.as_mut() = HashJoinHashTable::KeysU64(table);
        if arena.capacity() != 0 {
            state.arenas.as_mut().push(arena);
        }
        state
    }

    fn build_composite_serializer_state(
        ids: Vec<i64>,
        sites: Vec<&str>,
    ) -> Arc<BasicHashJoinState> {
        let state = Arc::new(BasicHashJoinState::create());
        let n = ids.len();
        *state.build_rows.as_mut() = n;
        let table = SerializerHashJoinHashTable::<false>::new(
            BinaryHashJoinHashMap::with_build_row_num(n),
            HashMethodSerializer::default(),
        );
        let col_id = Int64Type::from_data(ids);
        let col_site = StringType::from_data(sites);
        let block = DataBlock::new(
            vec![BlockEntry::from(col_id), BlockEntry::from(col_site)],
            n,
        );
        let mut arena = Vec::new();
        table.insert(block, 0, &mut arena).unwrap();
        *state.hash_table.as_mut() = HashJoinHashTable::Serializer(table);
        if arena.capacity() != 0 {
            state.arenas.as_mut().push(arena);
        }
        state
    }

    fn build_single_binary_state(keys: Vec<&[u8]>) -> Arc<BasicHashJoinState> {
        let state = Arc::new(BasicHashJoinState::create());
        let n = keys.len();
        *state.build_rows.as_mut() = n;
        let table = SingleBinaryHashJoinHashTable::<false>::new(
            BinaryHashJoinHashMap::with_build_row_num(n),
            HashMethodSingleBinary::default(),
        );
        let col = BinaryType::from_data(keys);
        let block = DataBlock::new(vec![BlockEntry::from(col)], n);
        let mut arena = Vec::new();
        table.insert(block, 0, &mut arena).unwrap();
        *state.hash_table.as_mut() = HashJoinHashTable::SingleBinary(table);
        if arena.capacity() != 0 {
            state.arenas.as_mut().push(arena);
        }
        state
    }

    #[test]
    fn test_exact_filter_single_fixed_key_zero_fp_and_nulls() {
        let state = build_fixed_u64_state((0..1000).map(|i| i * 10).collect());
        let filter = HashJoinExactKeyFilter::new(state, vec![false]);

        // 20,000 non-matching probe keys -> strictly 0 survivors (0% FPP!).
        let non_matching: Vec<i64> = (0..20_000).map(|i| i * 10 + 1).collect();
        let probe_col = Int64Type::from_data(non_matching);
        let mask = filter.filter_columns(&[probe_col], 20_000).unwrap();
        assert_eq!(mask.len(), 20_000);
        assert_eq!(
            mask.null_count(),
            20_000,
            "0% FPP required on non-matching block"
        );

        // Mixed nullable probe keys: row 0 = 20 (match), row 1 = NULL (no match),
        // row 2 = 21 (no match), row 3 = 9990 (match).
        let inner = Int64Type::from_data(vec![20, 20, 21, 9990]);
        let validity = Bitmap::from([true, false, true, true]);
        let nullable_col = Column::Nullable(Box::new(NullableColumn::new(inner, validity)));
        let mask = filter.filter_columns(&[nullable_col], 4).unwrap();
        let bits: Vec<bool> = mask.iter().collect();
        assert_eq!(bits, vec![true, false, false, true]);
    }

    #[test]
    fn test_exact_filter_composite_key_and_nulls() {
        // Build tuples: (100, "MLA"), (200, "MLB"), (300, "MLM").
        let state =
            build_composite_serializer_state(vec![100, 200, 300], vec!["MLA", "MLB", "MLM"]);
        let filter = HashJoinExactKeyFilter::new(state, vec![false, false]);

        // Probe:
        // 0: (100, "MLA") -> TRUE (exact pair match)
        // 1: (100, "MLB") -> FALSE (cross-product mismatch! Per-column Bloom would FP!)
        // 2: (200, NULL)  -> FALSE (NULL != anything in SQL equijoin)
        // 3: (NULL, "MLM") -> FALSE
        // 4: (300, "MLM") -> TRUE
        // 5: (999, "MLA") -> FALSE
        let probe_ids = Column::Nullable(Box::new(NullableColumn::new(
            Int64Type::from_data(vec![100, 100, 200, 300, 300, 999]),
            Bitmap::from([true, true, true, false, true, true]),
        )));
        let probe_sites = Column::Nullable(Box::new(NullableColumn::new(
            StringType::from_data(vec!["MLA", "MLB", "MLB", "MLM", "MLM", "MLA"]),
            Bitmap::from([true, true, false, true, true, true]),
        )));

        let mask = filter.filter_columns(&[probe_ids, probe_sites], 6).unwrap();
        let bits: Vec<bool> = mask.iter().collect();
        assert_eq!(bits, vec![true, false, false, false, true, false]);
    }

    #[test]
    fn test_exact_filter_single_binary_key() {
        let state = build_single_binary_state(vec![b"alpha".as_slice(), b"beta", b"gamma"]);
        let filter = HashJoinExactKeyFilter::new(state, vec![false]);

        let probe = BinaryType::from_data(vec![b"delta".as_slice(), b"beta", b"alpha", b"zz"]);
        let mask = filter.filter_columns(&[probe], 4).unwrap();
        let bits: Vec<bool> = mask.iter().collect();
        assert_eq!(bits, vec![false, true, true, false]);
    }

    #[test]
    fn test_collect_exact_filter_targets_composite() {
        let state = build_composite_serializer_state(vec![1], vec!["MLA"]);
        let exact_filter: Arc<dyn ExactKeyFilter> =
            Arc::new(HashJoinExactKeyFilter::new(state, vec![false, false]));

        let col_ref_idx = |idx: usize, ty: DataType| {
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: idx,
                data_type: ty,
                display_name: format!("c{idx}"),
            })
        };
        let col_ref_name = |name: &str, ty: DataType| {
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: name.to_string(),
                data_type: ty,
                display_name: name.to_string(),
            })
        };

        let i64_ty = DataType::Number(NumberDataType::Int64);
        let str_ty = DataType::String;
        let build_keys = vec![
            col_ref_idx(0, i64_ty.clone()),
            col_ref_idx(1, str_ty.clone()),
        ];
        let is_null_equal = vec![false, false];

        let filters_desc = vec![
            RuntimeFilterDesc {
                id: 10,
                build_key_index: Some(0),
                build_key: build_keys[0].clone(),
                probe_targets: vec![
                    (col_ref_name("ite_item_id", i64_ty.clone()), 7),
                    (col_ref_name("other_id", i64_ty.clone()), 8),
                ],
                build_table_rows: Some(400_000),
                probe_table_rows: Some(15_000_000),
                enable_bloom_runtime_filter: true,
                enable_inlist_runtime_filter: true,
                enable_min_max_runtime_filter: true,
            },
            RuntimeFilterDesc {
                id: 11,
                build_key_index: Some(1),
                build_key: build_keys[1].clone(),
                probe_targets: vec![(col_ref_name("sit_site_id", str_ty.clone()), 7)],
                build_table_rows: Some(400_000),
                probe_table_rows: Some(15_000_000),
                enable_bloom_runtime_filter: true,
                enable_inlist_runtime_filter: true,
                enable_min_max_runtime_filter: true,
            },
        ];

        assert!(can_have_exact_filter_targets(
            &filters_desc,
            &build_keys,
            &is_null_equal
        ));
        let targets = collect_exact_filter_targets(
            &filters_desc,
            &build_keys,
            &is_null_equal,
            400_000,
            10,
            exact_filter,
        );
        // Scan 7 has BOTH keys -> exact filter attached; scan 8 only had key 0 -> excluded.
        assert_eq!(targets.len(), 1);
        let t = targets.get(&7).unwrap();
        assert_eq!(t.anchor_filter_id, 10);
        assert_eq!(t.exact.covered_filter_ids, vec![10, 11]);
        assert_eq!(t.exact.probe_exprs.len(), 2);
    }
}
