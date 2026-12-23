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

use std::net::Ipv6Addr;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::OnceLock;

use tantivy::DateTime;
use tantivy::columnar::ColumnType;
use tantivy::columnar::ColumnarReader;
use tantivy::columnar::ColumnarWriter;
use tantivy::columnar::MergeRowOrder;
use tantivy::columnar::RowAddr;
use tantivy::columnar::ShuffleMergeOrder;
use tantivy::columnar::merge_columnar;
use tantivy::directory::OwnedBytes;
use tantivy_common::BitSet;
use tantivy_common::ReadOnlyBitSet;

use super::codec::ColumnCell;
use super::codec::WorkerScratch;
use super::dictionary::merge_dict_column_all_outputs;
use super::merge::assemble_output_columnar;
use super::merge::build_origins_for_range;
use super::merge::group_columns;
use super::primitive::merge_primitive_column_all_outputs;
use super::routing::ColumnTypeCategory;
use crate::RowMapping;
use crate::SourceRows;

fn build_columnar(f: impl FnOnce(&mut ColumnarWriter), num_docs: u32) -> ColumnarReader {
    let mut w = ColumnarWriter::default();
    f(&mut w);
    let mut buf = Vec::new();
    w.serialize(num_docs, &mut buf).unwrap();
    ColumnarReader::open(buf).unwrap()
}

fn reference_merge(columnars: &[ColumnarReader], mapping: &RowMapping, output: usize) -> Vec<u8> {
    let (mut active, mut map, mut alive) =
        (Vec::new(), vec![u32::MAX; columnars.len()], Vec::new());
    for (s, c) in columnars.iter().enumerate() {
        if mapping.rows_in(s, output) > 0 {
            map[s] = active.len() as u32;
            active.push(c);
            alive.push(
                (!mapping.fully_in(s, output))
                    .then(|| BitSet::with_max_value(mapping.source_rows(s))),
            );
        }
    }
    let mut origins = Vec::with_capacity(mapping.output_rows(output) as usize);
    for l in mapping.output_lineage(output) {
        let ao = map[l.source as usize];
        for row in l.rows.clone() {
            if let Some(b) = alive[ao as usize].as_mut() {
                b.insert(row);
            }
            origins.push(RowAddr {
                segment_ord: ao,
                row_id: row,
            });
        }
    }
    let order = MergeRowOrder::Shuffled(ShuffleMergeOrder {
        new_row_id_to_old_row_id: origins,
        alive_bitsets: alive
            .iter()
            .map(|b| b.as_ref().map(ReadOnlyBitSet::from))
            .collect(),
    });
    let mut bytes = Vec::new();
    merge_columnar(&active, &[], order, &mut bytes).unwrap();
    bytes
}

fn run_merge_range_checked(
    columnars: &[ColumnarReader],
    mapping: &RowMapping,
    output_range: Range<usize>,
) -> (Vec<OwnedBytes>, bool) {
    let groups = group_columns(columnars).unwrap();
    let lazy_origins: OnceLock<Vec<Vec<RowAddr>>> = OnceLock::new();
    let batch_len = output_range.len();
    let per_out: Vec<Vec<ColumnCell>> = (0..batch_len)
        .map(|_| (0..groups.len()).map(|_| Mutex::new(None)).collect())
        .collect();
    let mut scratch = WorkerScratch::new().unwrap();
    for (ci, g) in groups.iter().enumerate() {
        let get_origins = || {
            lazy_origins
                .get_or_init(|| build_origins_for_range(mapping, output_range.clone()))
                .as_slice()
        };
        let cols = match g.category {
            ColumnTypeCategory::Str => merge_dict_column_all_outputs(
                ColumnType::Str,
                &g.handles,
                mapping,
                output_range.clone(),
                get_origins,
                &mut scratch,
            )
            .unwrap(),
            ColumnTypeCategory::Bytes => merge_dict_column_all_outputs(
                ColumnType::Bytes,
                &g.handles,
                mapping,
                output_range.clone(),
                get_origins,
                &mut scratch,
            )
            .unwrap(),
            _ => merge_primitive_column_all_outputs(
                &g.handles,
                mapping,
                output_range.clone(),
                get_origins,
                &mut scratch,
            )
            .unwrap(),
        };
        for (local, c) in cols.into_iter().enumerate() {
            if c.is_some() {
                *per_out[local][ci].lock().unwrap() = c;
            }
        }
    }
    let out = (0..batch_len)
        .map(|local| {
            assemble_output_columnar(
                mapping.output_rows(output_range.start + local),
                &groups,
                &per_out[local],
            )
            .unwrap()
        })
        .collect();
    (out, lazy_origins.get().is_some())
}

fn run_merge_range(
    columnars: &[ColumnarReader],
    mapping: &RowMapping,
    output_range: Range<usize>,
) -> Vec<OwnedBytes> {
    run_merge_range_checked(columnars, mapping, output_range).0
}

fn run_merge(columnars: &[ColumnarReader], mapping: &RowMapping) -> Vec<OwnedBytes> {
    run_merge_range(columnars, mapping, 0..mapping.num_outputs())
}

#[test]
fn test_fast_fields_byte_identical_all_types_and_sparse_csr() {
    let c0 = build_columnar(
        |w| {
            for r in 0..400u32 {
                w.record_str(r, "high_card", &format!("s0-req-{r:04}-payload-for-zstd"));
                if r == 0 {
                    w.record_str(r, "with_empty", "");
                } else if r % 2 == 0 {
                    w.record_str(r, "with_empty", &format!("v{}", r % 11));
                }
                w.record_str(r, "multi_str", &format!("tag-{}", r % 7));
                if r % 3 == 0 {
                    w.record_str(r, "multi_str", &format!("extra-{}", r % 5));
                }
                w.record_bytes(r, "raw_bytes", &[r as u8, (r >> 8) as u8, 0xff]);
                w.record_numerical(r, "mixed_num", -(r as i64));
                w.record_numerical(r, "pure_i64", -(r as i64) * 7);
                w.record_numerical(r, "pure_f64", (r as f64) * 1.25);
                w.record_numerical(
                    r,
                    "wide_u64",
                    if r < 100 {
                        u64::MAX - u64::from(r)
                    } else {
                        u64::from(r)
                    },
                );
                w.record_numerical(r, "pure_u64", u64::from(r) * 100);
                w.record_bool(r, "flag", r % 2 == 0);
                w.record_datetime(
                    r,
                    "ts",
                    DateTime::from_timestamp_secs(1_700_000_000 + i64::from(r)),
                );
                w.record_ip_addr(r, "ip", Ipv6Addr::from(u128::from(r) + 1));
                if r < 100 {
                    w.record_str(r, "early_only", &format!("e-{r}"));
                }
            }
        },
        400,
    );
    let c1 = build_columnar(
        |w| {
            for r in 0..300u32 {
                w.record_str(r, "high_card", &format!("s1-req-{r:04}-payload-for-zstd"));
                if r % 4 == 0 {
                    w.record_str(r, "with_empty", &format!("v{}", r % 11));
                }
                w.record_str(r, "multi_str", &format!("tag-{}", r % 7));
                w.record_numerical(r, "mixed_num", (r as f64) + 0.5);
                w.record_numerical(r, "pure_u64", u64::from(r) * 100 + 1);
                if r % 5 == 0 {
                    w.record_numerical(r, "pure_u64", u64::from(r) * 100 + 2);
                }
                w.record_bool(r, "flag", r % 3 == 0);
                w.record_ip_addr(r, "ip", Ipv6Addr::from(u128::from(r) + 1000));
            }
        },
        300,
    );
    let mapping = RowMapping::build(&[400, 300], vec![
        vec![
            SourceRows {
                source: 0,
                rows: 0..100,
            },
            SourceRows {
                source: 1,
                rows: 0..50,
            },
        ],
        vec![
            SourceRows {
                source: 0,
                rows: 100..250,
            },
            SourceRows {
                source: 1,
                rows: 50..200,
            },
        ],
        vec![
            SourceRows {
                source: 0,
                rows: 250..400,
            },
            SourceRows {
                source: 1,
                rows: 200..300,
            },
        ],
    ])
    .unwrap();
    let cols = [c0, c1];
    for (o, actual) in run_merge(&cols, &mapping).iter().enumerate() {
        assert_eq!(
            actual.as_slice(),
            reference_merge(&cols, &mapping, o).as_slice()
        );
    }
    for o in 0..mapping.num_outputs() {
        let single = run_merge_range(&cols, &mapping, o..o + 1);
        assert_eq!(
            single[0].as_slice(),
            reference_merge(&cols, &mapping, o).as_slice()
        );
    }

    let s0 = build_columnar(
        |w| {
            for r in 0..260u32 {
                w.record_str(r, "shared", &format!("k{}", r % 5));
                w.record_str(r, "unique", &format!("u{r:04}"));
                if r % 3 != 0 {
                    w.record_str(r, "opt", &format!("o{}", r % 7));
                }
                w.record_str(r, "mv", &format!("m{}", r % 4));
                if r % 2 == 0 {
                    w.record_str(r, "mv", &format!("m_extra_{}", r % 3));
                }
                w.record_numerical(r, "n", i64::from(r));
            }
        },
        260,
    );
    let s1 = build_columnar(
        |w| {
            for r in 0..20u32 {
                w.record_str(r, "shared", &format!("k{}", r % 5));
                w.record_str(r, "unique", &format!("full_{r:04}"));
                w.record_numerical(r, "n", i64::from(1000 + r));
            }
        },
        20,
    );
    let mut outputs: Vec<Vec<SourceRows>> = (0..130u32)
        .map(|o| {
            vec![SourceRows {
                source: 0,
                rows: (o * 2)..(o * 2 + 2),
            }]
        })
        .collect();
    outputs.push(vec![SourceRows {
        source: 1,
        rows: 0..20,
    }]);
    let mapping2 = RowMapping::build(&[260, 20], outputs).unwrap();
    let cols2 = [s0, s1];
    for (o, actual) in run_merge(&cols2, &mapping2).iter().enumerate() {
        assert_eq!(
            actual.as_slice(),
            reference_merge(&cols2, &mapping2, o).as_slice()
        );
    }
}

#[test]
fn test_fast_fields_subrange_skips_source_without_values_in_batch() {
    let s0 = build_columnar(|w| w.record_str(0, "k", "a"), 2);
    let s1 = build_columnar(|w| w.record_str(0, "k", "b"), 1);
    let mapping = RowMapping::build(&[2, 1], vec![
        vec![SourceRows {
            source: 0,
            rows: 0..1,
        }],
        vec![
            SourceRows {
                source: 0,
                rows: 1..2,
            },
            SourceRows {
                source: 1,
                rows: 0..1,
            },
        ],
    ])
    .unwrap();
    let cols = [s0, s1];
    for o in 0..mapping.num_outputs() {
        let sub = run_merge_range(&cols, &mapping, o..o + 1);
        assert_eq!(
            sub[0].as_slice(),
            reference_merge(&cols, &mapping, o).as_slice()
        );
    }
}

#[test]
fn test_wide_sparse_single_valued_scatter_skips_origins_and_radix_sorts_byte_identically() {
    // Exercises 64 sparse JSON sub-path columns across interleaved multi-source outputs (>256
    // non-null docs per output to trigger the 8-bit LSD radix sort) and asserts:
    // 1. `lazy_origins` is NEVER materialized (`used_origins == false`), and
    // 2. Every output (full batch and single-output subranges) is byte-identical to Tantivy's
    //    reference `merge_columnar`.
    let sources: Vec<ColumnarReader> = (0..6u32)
        .map(|s| {
            build_columnar(
                |w| {
                    for r in 0..200u32 {
                        let c1 = (r * 13 + s * 7) % 64;
                        let c2 = (r * 29 + s * 11 + 5) % 64;
                        w.record_str(
                            r,
                            &format!("attrs.dyn_{c1}"),
                            &format!("val_{s}_{r}_{}", (r + s) % 19),
                        );
                        if c2 != c1 {
                            w.record_numerical(
                                r,
                                &format!("attrs.num_{c2}"),
                                i64::from(s * 1000 + r),
                            );
                        }
                        // Dense column exercising `Full` + radix sort (`300` rows/output >= 256).
                        w.record_str(r, "attrs.dense_str", &format!("d_{}", (r * 7 + s) % 23));
                        w.record_numerical(r, "attrs.dense_u64", u64::from(s * 500 + r));
                    }
                },
                200,
            )
        })
        .collect();

    // Interleave 6 sources across 4 outputs (300 rows each) in non-monotonic source order so
    // `scatter_single_valued_source` produces out-of-order `dest_row` pairs requiring radix sort.
    let mut out_lineages: Vec<Vec<SourceRows>> = (0..4).map(|_| Vec::new()).collect();
    for chunk in 0..10u32 {
        for s in (0..6u32).rev() {
            let out = ((chunk + s) % 4) as usize;
            out_lineages[out].push(SourceRows {
                source: s,
                rows: (chunk * 20)..((chunk + 1) * 20),
            });
        }
    }
    let mapping = RowMapping::build(&[200; 6], out_lineages).unwrap();
    let (merged, used_origins) = run_merge_range_checked(&sources, &mapping, 0..4);
    assert!(
        !used_origins,
        "pure single-valued columns must not materialize RowAddr origins"
    );
    for (o, actual) in merged.iter().enumerate() {
        assert_eq!(
            actual.as_slice(),
            reference_merge(&sources, &mapping, o).as_slice(),
            "output {o} mismatch"
        );
    }
    for o in 0..4 {
        let (sub, sub_used_origins) = run_merge_range_checked(&sources, &mapping, o..o + 1);
        assert!(!sub_used_origins);
        assert_eq!(
            sub[0].as_slice(),
            reference_merge(&sources, &mapping, o).as_slice(),
            "subrange output {o} mismatch"
        );
    }
}

#[test]
fn test_single_valued_scatter_3pass_radix_unsplit_sources_and_65plus_outputs() {
    // 1. > 65,536 rows in one output (`70_000` rows -> 3-pass LSD radix sort `max_row > 0xFFFF`),
    // mixing an unsplit `single_output` source (`s0`: 10_000 rows -> output 0) with two split
    // interleaved sources (`s1`, `s2`: 35_000 rows each) across all single-valued primitive and
    // dictionary fast-field types (`Str`, `Bytes`, `I64`, `U64`, `F64`, `Bool`, `DateTime`).
    let s0 = build_columnar(
        |w| {
            for r in 0..10_000u32 {
                if r % 10 == 0 {
                    w.record_str(r, "sp_str", &format!("u_{}", r % 31));
                    w.record_bytes(r, "sp_bytes", &[(r & 0xFF) as u8, 0xA5]);
                    w.record_numerical(r, "sp_i64", -(i64::from(r)));
                    w.record_numerical(r, "sp_u64", u64::from(r) * 7);
                    w.record_numerical(r, "sp_f64", f64::from(r) * 0.5);
                    w.record_bool(r, "sp_bool", r % 20 == 0);
                    w.record_datetime(
                        r,
                        "sp_dt",
                        DateTime::from_timestamp_secs(1_700_000_000 + i64::from(r)),
                    );
                }
            }
        },
        10_000,
    );
    let make_split_src = |tag: u32| {
        build_columnar(
            |w| {
                for r in 0..35_000u32 {
                    if (r + tag) % 7 == 0 {
                        w.record_str(r, "sp_str", &format!("s{tag}_{}", r % 53));
                        w.record_bytes(r, "sp_bytes", &[tag as u8, (r & 0xFF) as u8]);
                        w.record_numerical(r, "sp_i64", i64::from(r) - 17_500);
                        w.record_numerical(r, "sp_u64", u64::from(r) + u64::from(tag) * 100_000);
                        w.record_numerical(r, "sp_f64", f64::from(r) * 1.125);
                        w.record_bool(r, "sp_bool", (r + tag) % 14 == 0);
                        w.record_datetime(
                            r,
                            "sp_dt",
                            DateTime::from_timestamp_secs(1_710_000_000 + i64::from(r)),
                        );
                    }
                }
            },
            35_000,
        )
    };
    let s1 = make_split_src(1);
    let s2 = make_split_src(2);
    // Output 0 receives 70_000 rows (`s2[0..30_000]`, `s0[0..10_000]`, `s1[0..30_000]` — reverse
    // source order forces non-trivial 3-pass radix sort); Output 1 receives the remaining 10_000.
    let big_mapping = RowMapping::build(&[10_000, 35_000, 35_000], vec![
        vec![
            SourceRows {
                source: 2,
                rows: 0..30_000,
            },
            SourceRows {
                source: 0,
                rows: 0..10_000,
            },
            SourceRows {
                source: 1,
                rows: 0..30_000,
            },
        ],
        vec![
            SourceRows {
                source: 1,
                rows: 30_000..35_000,
            },
            SourceRows {
                source: 2,
                rows: 30_000..35_000,
            },
        ],
    ])
    .unwrap();
    let big_cols = [s0, s1, s2];
    let (big_merged, big_used_origins) = run_merge_range_checked(&big_cols, &big_mapping, 0..2);
    assert!(!big_used_origins);
    for o in 0..2 {
        assert_eq!(
            big_merged[o].as_slice(),
            reference_merge(&big_cols, &big_mapping, o).as_slice()
        );
    }

    // 2. > 64 outputs (`70` outputs -> `SourceTermRouting::Sparse` layout) across full batch and
    // multi-batch subranges (`0..35` and `35..70`), verifying pure single-valued scatter.
    let wide_out_sources = [
        build_columnar(
            |w| {
                for r in 0..140u32 {
                    w.record_str(r, "dict", &format!("term_{}", r % 17));
                    if r % 2 == 0 {
                        w.record_numerical(r, "num", i64::from(r) * 3);
                    }
                }
            },
            140,
        ),
        build_columnar(
            |w| {
                for r in 0..140u32 {
                    if r % 3 == 0 {
                        w.record_str(r, "dict", &format!("term_{}", (r + 5) % 19));
                    }
                    w.record_numerical(r, "num", i64::from(r) * 5);
                }
            },
            140,
        ),
    ];
    let lineages_70: Vec<Vec<SourceRows>> = (0..70u32)
        .map(|o| {
            vec![
                SourceRows {
                    source: 1,
                    rows: (o * 2)..(o * 2 + 2),
                },
                SourceRows {
                    source: 0,
                    rows: (o * 2)..(o * 2 + 2),
                },
            ]
        })
        .collect();
    let mapping_70 = RowMapping::build(&[140, 140], lineages_70).unwrap();
    let (full_70, used_70) = run_merge_range_checked(&wide_out_sources, &mapping_70, 0..70);
    assert!(!used_70);
    let (b0, u0) = run_merge_range_checked(&wide_out_sources, &mapping_70, 0..35);
    let (b1, u1) = run_merge_range_checked(&wide_out_sources, &mapping_70, 35..70);
    assert!(!u0 && !u1);
    for o in 0..70 {
        let expected = reference_merge(&wide_out_sources, &mapping_70, o);
        assert_eq!(full_70[o].as_slice(), expected.as_slice());
        let batched = if o < 35 { &b0[o] } else { &b1[o - 35] };
        assert_eq!(batched.as_slice(), expected.as_slice());
    }
}
