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

use std::collections::*;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::Weak;

use databend_common_catalog::runtime_filter_info::*;
use databend_common_column::bitmap::*;
use databend_common_exception::*;
use databend_common_expression::arrow::and_validities;
use databend_common_expression::*;

use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::hash_join::hashtable::HashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::should_enable_runtime_filter;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashtableLike;

pub struct HashJoinExactKeyFilter {
    state: Weak<BasicHashJoinState>,
    is_null_equal: Vec<bool>,
}

fn probe_contains<K: ?Sized, M: HashMethod<HashKey = K>, H: HashJoinHashtableLike<Key = K>>(
    tbl: &H,
    m: &M,
    cols: &[BlockEntry],
    valids: Option<Bitmap>,
    n: usize,
) -> Result<Bitmap> {
    let mut hashes = Vec::with_capacity(n);
    let ks = m.build_keys_state(ProjectedBlock::from(cols), n)?;
    m.build_keys_hashes(&ks, &mut hashes);
    let acc = m.build_keys_accessor(ks)?;
    let mut sel = Vec::with_capacity(n);
    if tbl.early_filtering_matched_probe(&mut hashes, valids, &mut sel) == 0 {
        return Ok(Bitmap::new_constant(false, n));
    }
    let mut bm = MutableBitmap::from_len_zeroed(n);
    for idx in sel {
        let i = idx as usize;
        if tbl.next_contains(unsafe { acc.key_unchecked(i) }, hashes[i]) {
            bm.set(i, true);
        }
    }
    Ok(bm.into())
}

impl ExactKeyFilter for HashJoinExactKeyFilter {
    fn filter_columns(&self, cols: &[Column], n: usize) -> Result<Bitmap> {
        if n == 0 {
            return Ok(Bitmap::new());
        }
        let Some(state) = self.state.upgrade() else {
            return Ok(Bitmap::new_constant(true, n));
        };
        if *state.build_rows == 0 {
            return Ok(Bitmap::new_constant(false, n));
        }
        if cols.len() != self.is_null_equal.len() || cols.iter().any(|c| c.len() != n) {
            return Err(ErrorCode::Internal(
                "ExactKeyFilter key arity or column length mismatch",
            ));
        }
        let mut valids = None;
        for (c, &neq) in cols.iter().zip(&self.is_null_equal) {
            if !neq {
                let (all_null, v) = c.validity();
                if all_null {
                    return Ok(Bitmap::new_constant(false, n));
                }
                valids = and_validities(valids, v.cloned());
                if valids.as_ref().is_some_and(|b| b.null_count() == b.len()) {
                    return Ok(Bitmap::new_constant(false, n));
                }
                valids = valids.filter(|b| b.null_count() > 0);
            }
        }
        let mut entries = Vec::with_capacity(cols.len());
        for (c, &neq) in cols.iter().zip(&self.is_null_equal) {
            let mut e = BlockEntry::from(c.clone());
            if !neq && e.data_type().is_nullable() {
                e = e.remove_nullable();
            }
            if let BlockEntry::Column(Column::Encoded(enc)) = e {
                e = BlockEntry::from(enc.decode());
            }
            entries.push(e);
        }
        with_join_hash_method!(|T| match state.hash_table.deref() {
            HashJoinHashTable::T(t) =>
                probe_contains(&t.hash_table, &t.hash_method, &entries, valids, n),
            HashJoinHashTable::Null => Ok(Bitmap::new_constant(false, n)),
        })
    }
}

type MatchedScan<'a> = (usize, Vec<Expr<String>>, Vec<&'a RuntimeFilterDesc>);

fn match_scans<'a>(
    descs: &'a [RuntimeFilterDesc],
    bks: &[Expr],
    neq: &[bool],
) -> Vec<MatchedScan<'a>> {
    if bks.is_empty() || bks.len() != neq.len() || neq.iter().any(|&v| v) || descs.is_empty() {
        return vec![];
    }
    let scans: BTreeSet<_> = descs
        .iter()
        .flat_map(|d| d.probe_targets.iter().map(|t| t.1))
        .collect();
    let mut out = vec![];
    's: for sid in scans {
        let (mut ps, mut ds) = (vec![], vec![]);
        for (i, bk) in bks.iter().enumerate() {
            let ty = bk.data_type().remove_nullable();
            let mut hit = None;
            for d in descs.iter().filter(|d| d.build_key_index == Some(i)) {
                if let Some((p, _)) = d
                    .probe_targets
                    .iter()
                    .find(|(p, s)| *s == sid && p.data_type().remove_nullable() == ty)
                {
                    hit = Some((d, p.clone()));
                    break;
                }
            }
            let Some((d, pk)) = hit else {
                continue 's;
            };
            ps.push(pk);
            ds.push(d);
        }
        out.push((sid, ps, ds));
    }
    out
}

pub fn single_key_exact_filter_index(
    descs: &[RuntimeFilterDesc],
    bks: &[Expr],
    neq: &[bool],
) -> Option<usize> {
    if bks.len() != 1 || neq != [false] || match_scans(descs, bks, neq).is_empty() {
        return None;
    }
    descs.iter().position(|d| {
        d.op == databend_common_sql::plans::RuntimeFilterOp::Eq && d.build_key_index == Some(0)
    })
}

pub fn can_have_exact_filter_targets(
    descs: &[RuntimeFilterDesc],
    bks: &[Expr],
    neq: &[bool],
    build_rows: usize,
    sel: u64,
) -> bool {
    build_rows > 0
        && match_scans(descs, bks, neq).into_iter().any(|(_, _, ds)| {
            ds.iter()
                .any(|d| should_enable_runtime_filter(d, build_rows, sel))
        })
}

pub fn collect_exact_filter_targets_with_filter(
    descs: &[RuntimeFilterDesc],
    bks: &[Expr],
    neq: &[bool],
    build_rows: usize,
    sel: u64,
    filter: Arc<dyn ExactKeyFilter>,
) -> HashMap<usize, ExactRuntimeFilterTarget> {
    if build_rows == 0 {
        return HashMap::new();
    }
    let mut out = HashMap::new();
    for (sid, probe_exprs, ds) in match_scans(descs, bks, neq) {
        if !ds
            .iter()
            .any(|d| should_enable_runtime_filter(d, build_rows, sel))
        {
            continue;
        }
        let anchor_filter_id = ds
            .iter()
            .find(|d| should_enable_runtime_filter(d, build_rows, sel))
            .map(|d| d.id);
        let mut ids = vec![];
        for d in ds {
            if !ids.contains(&d.id) {
                ids.push(d.id);
            }
        }
        if let Some(anchor_filter_id) = anchor_filter_id {
            let exact = RuntimeFilterExact {
                probe_exprs,
                covered_filter_ids: ids,
                filter: filter.clone(),
            };
            out.insert(sid, ExactRuntimeFilterTarget {
                anchor_filter_id,
                exact,
            });
        }
    }
    out
}

pub fn collect_exact_filter_targets(
    descs: &[RuntimeFilterDesc],
    bks: &[Expr],
    neq: &[bool],
    build_rows: usize,
    sel: u64,
    state: &Arc<BasicHashJoinState>,
) -> HashMap<usize, ExactRuntimeFilterTarget> {
    if build_rows == 0 || matches!(state.hash_table.deref(), HashJoinHashTable::Null) {
        return HashMap::new();
    }
    let f: Arc<dyn ExactKeyFilter> = Arc::new(HashJoinExactKeyFilter {
        state: Arc::downgrade(state),
        is_null_equal: neq.to_vec(),
    });
    collect_exact_filter_targets_with_filter(descs, bks, neq, build_rows, sel, f)
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::nullable::NullableColumn;
    use databend_common_expression::types::*;

    use super::*;
    use crate::pipelines::processors::transforms::hash_join::hashtable::FixedKeyHashJoinHashTable;
    use crate::pipelines::processors::transforms::hash_join::hashtable::SerializerHashJoinHashTable;
    use crate::pipelines::processors::transforms::hash_join::hashtable::SingleBinaryHashJoinHashTable;
    use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
    use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashMap;

    fn mk(
        n: usize,
        tbl: HashJoinHashTable,
        a: Vec<u8>,
        neq: &[bool],
    ) -> (Arc<BasicHashJoinState>, HashJoinExactKeyFilter) {
        let s = Arc::new(BasicHashJoinState::create());
        *s.build_rows.as_mut() = n;
        *s.hash_table.as_mut() = tbl;
        if a.capacity() != 0 {
            s.arenas.as_mut().push(a);
        }
        let f = HashJoinExactKeyFilter {
            state: Arc::downgrade(&s),
            is_null_equal: neq.to_vec(),
        };
        (s, f)
    }
    fn nc(c: Column, v: &[bool]) -> Column {
        Column::Nullable(Box::new(NullableColumn::new(
            c,
            Bitmap::from_iter(v.iter().copied()),
        )))
    }
    fn bits(f: &HashJoinExactKeyFilter, p: &[Column], n: usize) -> Vec<bool> {
        f.filter_columns(p, n).unwrap().iter().collect()
    }

    #[test]
    fn test_exact_filter_and_targets() {
        let mut a = vec![];
        let t = FixedKeyHashJoinHashTable::<u64, false>::new(
            HashJoinHashMap::with_build_row_num(1000),
            Default::default(),
        );
        let b0 = Int64Type::from_data((0..1000).map(|i| i * 10).collect::<Vec<_>>());
        t.insert(DataBlock::new_from_columns(vec![b0]), 0, &mut a)
            .unwrap();
        let (_s1, f) = mk(1000, HashJoinHashTable::KeysU64(t), a, &[false]);
        let miss = Int64Type::from_data((0..20_000).map(|i| i * 10 + 1).collect::<Vec<_>>());
        assert_eq!(
            f.filter_columns(&[miss], 20_000).unwrap().null_count(),
            20_000
        );
        let p = nc(Int64Type::from_data(vec![20, 20, 21, 9990]), &[
            true, false, true, true,
        ]);
        assert_eq!(bits(&f, &[p], 4), vec![true, false, false, true]);

        // Scans pass the probe keys still encoded, with the validity outside the encoding.
        let p = Int64Type::from_data(vec![20, 20, 21, 9990]);
        let for_col = EncodedColumn::For(ForColumn::try_encode(&p).unwrap());
        let dict_col = EncodedColumn::Dict(DictColumn::try_encode(&p, 3).unwrap());
        for encoded in [for_col, dict_col] {
            let p = Column::Encoded(Box::new(encoded));
            assert_eq!(bits(&f, &[p.clone()], 4), vec![true, true, false, true]);
            let p = nc(p, &[true, false, true, true]);
            assert_eq!(bits(&f, &[p], 4), vec![true, false, false, true]);
        }

        let mut a = vec![];
        let t = SerializerHashJoinHashTable::<false>::new(
            BinaryHashJoinHashMap::with_build_row_num(3),
            Default::default(),
        );
        let bc = vec![
            Int64Type::from_data(vec![100, 200, 300]),
            StringType::from_data(vec!["US", "EU", "AP"]),
        ];
        t.insert(DataBlock::new_from_columns(bc), 0, &mut a)
            .unwrap();
        let (_s2, f) = mk(3, HashJoinHashTable::Serializer(t), a, &[false, false]);
        let p0 = nc(Int64Type::from_data(vec![100, 100, 200, 300, 300, 999]), &[
            true, true, true, false, true, true,
        ]);
        let p1 = nc(
            StringType::from_data(vec!["US", "EU", "EU", "AP", "AP", "US"]),
            &[true, true, false, true, true, true],
        );
        assert_eq!(bits(&f, &[p0, p1], 6), vec![
            true, false, false, false, true, false
        ]);

        let mut a = vec![];
        let t = SingleBinaryHashJoinHashTable::<false>::new(
            BinaryHashJoinHashMap::with_build_row_num(3),
            Default::default(),
        );
        let b = BinaryType::from_data(vec![b"a".as_slice(), b"b", b"c"]);
        t.insert(DataBlock::new_from_columns(vec![b]), 0, &mut a)
            .unwrap();
        let (s3, f) = mk(3, HashJoinHashTable::SingleBinary(t), a, &[false]);
        let p = BinaryType::from_data(vec![b"d".as_slice(), b"b", b"a", b"z"]);
        assert_eq!(bits(&f, &[p], 4), vec![false, true, true, false]);

        let (ti, ts_t) = (DataType::Number(NumberDataType::Int64), DataType::String);
        let ci = |id, data_type| {
            Expr::ColumnRef(ColumnRef {
                span: None,
                id,
                data_type,
                display_name: "".into(),
            })
        };
        let cn = |s: &str, data_type| {
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: s.into(),
                data_type,
                display_name: s.into(),
            })
        };
        let bks = vec![ci(0, ti.clone()), ci(1, ts_t.clone())];
        let rf = |id, ki, probe_targets| RuntimeFilterDesc {
            id,
            op: databend_common_sql::plans::RuntimeFilterOp::Eq,
            build_key_index: Some(ki),
            single_row_build: false,
            build_key: bks[ki].clone(),
            probe_targets,
            build_table_rows: Some(400_000),
            probe_table_rows: Some(15_000_000),
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
        };
        let ds = vec![
            rf(10, 0, vec![(cn("k1", ti.clone()), 7), (cn("k1", ti), 8)]),
            rf(11, 1, vec![(cn("k2", ts_t), 7)]),
        ];
        assert!(can_have_exact_filter_targets(
            &ds,
            &bks,
            &[false, false],
            400_000,
            10
        ));
        assert!(!can_have_exact_filter_targets(
            &ds,
            &bks,
            &[false, false],
            5_000_000,
            10
        ));
        let ts = collect_exact_filter_targets(&ds, &bks, &[false, false], 400_000, 10, &s3);
        assert_eq!(
            (
                ts.len(),
                ts[&7].anchor_filter_id,
                &ts[&7].exact.covered_filter_ids
            ),
            (1, 10, &vec![10, 11])
        );
        // Multi-key join is not a single-key bitmap target.
        assert_eq!(
            single_key_exact_filter_index(&ds, &bks, &[false, false]),
            None
        );
        // Single-key integer join returns the matching filter index and collects targets with a custom filter.
        let single_bks = vec![bks[0].clone()];
        assert_eq!(
            single_key_exact_filter_index(&ds, &single_bks, &[false]),
            Some(0)
        );
        assert_eq!(
            single_key_exact_filter_index(&ds, &single_bks, &[true]),
            None
        );
        // Dropping the owning BasicHashJoinState must release it and make Weak filter return all-true.
        let weak_check = Arc::downgrade(&s3);
        drop(s3);
        assert_eq!(Weak::strong_count(&weak_check), 0);
        let p = BinaryType::from_data(vec![b"d".as_slice(), b"z"]);
        assert_eq!(bits(&f, &[p], 2), vec![true, true]);
    }
}
