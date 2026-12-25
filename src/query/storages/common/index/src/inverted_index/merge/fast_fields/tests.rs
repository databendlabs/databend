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
use super::codec::MAX_SCATTER_PAIRS_PER_WORKER;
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
    let readers: Vec<Option<ColumnarReader>> = columnars
        .iter()
        .enumerate()
        .map(|(s, c)| (mapping.kept_rows(s) > 0).then(|| c.clone()))
        .collect();
    let groups = group_columns(&readers).unwrap();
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
            ColumnTypeCategory::Str | ColumnTypeCategory::Bytes => {
                let ct = if g.category == ColumnTypeCategory::Str {
                    ColumnType::Str
                } else {
                    ColumnType::Bytes
                };
                merge_dict_column_all_outputs(
                    ct,
                    &g.handles,
                    mapping,
                    output_range.clone(),
                    get_origins,
                    &mut scratch,
                )
                .unwrap()
            }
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

fn assert_reference_parity(
    cols: &[ColumnarReader],
    mapping: &RowMapping,
    expect_no_origins: bool,
    check_subranges: bool,
) {
    let n = mapping.num_outputs();
    let (merged, used_origins) = run_merge_range_checked(cols, mapping, 0..n);
    if expect_no_origins {
        assert!(
            !used_origins,
            "single-valued merge must skip RowAddr origins"
        );
    }
    for (o, actual) in merged.iter().enumerate() {
        let expected = reference_merge(cols, mapping, o);
        assert_eq!(
            actual.as_slice(),
            expected.as_slice(),
            "output {o} mismatch"
        );
        if check_subranges {
            let (sub, sub_origins) = run_merge_range_checked(cols, mapping, o..o + 1);
            if expect_no_origins {
                assert!(!sub_origins);
            }
            assert_eq!(
                sub[0].as_slice(),
                expected.as_slice(),
                "subrange {o} mismatch"
            );
        }
    }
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
    assert_reference_parity(&[c0.clone(), c1.clone()], &mapping, false, true);

    // Rows omitted by TTL (`RowMapping::build_with_removed`) drop dictionary terms used only
    // by expired rows (`early_only`) and skip sources whose rows all expired (`kept_rows == 0`).
    let removed = RowMapping::build_with_removed(
        &[400, 300],
        vec![
            vec![
                SourceRows {
                    source: 0,
                    rows: 100..250,
                },
                SourceRows {
                    source: 1,
                    rows: 0..50,
                },
            ],
            vec![
                SourceRows {
                    source: 1,
                    rows: 50..250,
                },
                SourceRows {
                    source: 0,
                    rows: 300..400,
                },
            ],
        ],
        200,
    )
    .unwrap();
    assert_reference_parity(&[c0.clone(), c1.clone()], &removed, false, true);

    let gone = RowMapping::build_with_removed(
        &[400, 300],
        vec![vec![SourceRows {
            source: 0,
            rows: 0..400,
        }]],
        300,
    )
    .unwrap();
    assert_reference_parity(&[c0, c1], &gone, false, true);

    // >64 outputs (`131` outputs) with mixed multi-valued + full-source outputs.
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
    assert_reference_parity(
        &[s0, s1],
        &RowMapping::build(&[260, 20], outputs).unwrap(),
        false,
        false,
    );
}

#[test]
fn test_single_valued_sparse_scatter_radix_passes_and_subranges() {
    // 1. Subrange skipping source without values in batch.
    let sub_cols = [
        build_columnar(|w| w.record_str(0, "k", "a"), 2),
        build_columnar(|w| w.record_str(0, "k", "b"), 1),
    ];
    let sub_map = RowMapping::build(&[2, 1], vec![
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
    assert_reference_parity(&sub_cols, &sub_map, true, true);

    // 2. 64 sparse JSON sub-paths across 6 interleaved sources (2-pass radix sort >= 256 rows).
    let sources: Vec<ColumnarReader> = (0..6u32)
        .map(|s| {
            build_columnar(
                |w| {
                    for r in 0..200u32 {
                        let (c1, c2) = ((r * 13 + s * 7) % 64, (r * 29 + s * 11 + 5) % 64);
                        w.record_str(
                            r,
                            &format!("a.d_{c1}"),
                            &format!("v_{s}_{r}_{}", (r + s) % 19),
                        );
                        if c2 != c1 {
                            w.record_numerical(r, &format!("a.n_{c2}"), i64::from(s * 1000 + r));
                        }
                        w.record_str(r, "a.dense_s", &format!("d_{}", (r * 7 + s) % 23));
                        w.record_numerical(r, "a.dense_u", u64::from(s * 500 + r));
                    }
                },
                200,
            )
        })
        .collect();
    let mut out_lineages: Vec<Vec<SourceRows>> = (0..4).map(|_| Vec::new()).collect();
    for chunk in 0..10u32 {
        for s in (0..6u32).rev() {
            out_lineages[((chunk + s) % 4) as usize].push(SourceRows {
                source: s,
                rows: (chunk * 20)..((chunk + 1) * 20),
            });
        }
    }
    assert_reference_parity(
        &sources,
        &RowMapping::build(&[200; 6], out_lineages).unwrap(),
        true,
        true,
    );

    // 3. 70_000-row output (`max_row > 0xFFFF` -> 3-pass radix sort) mixing unsplit `single_output`
    // and split interleaved sources across all single-valued fast-field types.
    let record_row = |w: &mut ColumnarWriter, r: u32, tag: u32| {
        w.record_str(r, "s", &format!("s{tag}_{}", r % 53));
        w.record_bytes(r, "b", &[tag as u8, (r & 0xFF) as u8]);
        w.record_numerical(r, "i", i64::from(r) - 17_500);
        w.record_numerical(r, "u", u64::from(r) + u64::from(tag) * 100_000);
        w.record_numerical(r, "f", f64::from(r) * 1.125);
        w.record_bool(r, "bl", (r + tag) % 14 == 0);
        w.record_datetime(
            r,
            "dt",
            DateTime::from_timestamp_secs(1_710_000_000 + i64::from(r)),
        );
    };
    let big_cols = [
        build_columnar(
            |w| (0..10_000u32).step_by(10).for_each(|r| record_row(w, r, 0)),
            10_000,
        ),
        build_columnar(
            |w| {
                (0..35_000u32)
                    .filter(|r| (r + 1) % 7 == 0)
                    .for_each(|r| record_row(w, r, 1))
            },
            35_000,
        ),
        build_columnar(
            |w| {
                (0..35_000u32)
                    .filter(|r| (r + 2) % 7 == 0)
                    .for_each(|r| record_row(w, r, 2))
            },
            35_000,
        ),
    ];
    let big_map = RowMapping::build(&[10_000, 35_000, 35_000], vec![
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
    assert_reference_parity(&big_cols, &big_map, true, false);

    // 4. >64 single-valued outputs (`70` outputs -> `SourceTermRouting::Sparse` + multi-batch subranges).
    let wide_sources = [
        build_columnar(
            |w| {
                (0..140u32).for_each(|r| {
                    w.record_str(r, "d", &format!("t_{}", r % 17));
                    if r % 2 == 0 {
                        w.record_numerical(r, "n", i64::from(r) * 3);
                    }
                })
            },
            140,
        ),
        build_columnar(
            |w| {
                (0..140u32).for_each(|r| {
                    if r % 3 == 0 {
                        w.record_str(r, "d", &format!("t_{}", (r + 5) % 19));
                    }
                    w.record_numerical(r, "n", i64::from(r) * 5);
                })
            },
            140,
        ),
    ];
    let map_70 = RowMapping::build(
        &[140, 140],
        (0..70u32)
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
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_reference_parity(&wide_sources, &map_70, true, false);
    let (b0, u0) = run_merge_range_checked(&wide_sources, &map_70, 0..35);
    let (b1, u1) = run_merge_range_checked(&wide_sources, &map_70, 35..70);
    assert!(!u0 && !u1);
    for o in 0..70 {
        let batched = if o < 35 { &b0[o] } else { &b1[o - 35] };
        assert_eq!(
            batched.as_slice(),
            reference_merge(&wide_sources, &map_70, o).as_slice()
        );
    }

    // 5. Dense single-valued columns exceeding `MAX_SCATTER_PAIRS_PER_WORKER` (`> 262_144` values)
    // must bypass full-batch scatter buffering and use the per-output row-ordered route while
    // sparse columns in the same batch still scatter cleanly.
    let dense_rows = 150_000u32;
    let dense_sources: Vec<ColumnarReader> = (0..2u32)
        .map(|s| {
            build_columnar(
                |w| {
                    for r in 0..dense_rows {
                        w.record_str(r, "dense_s", &format!("k_{}", (r + s) % 32));
                        w.record_numerical(r, "dense_n", i64::from(s * dense_rows + r));
                        if r % 500 == 0 {
                            w.record_numerical(r, "sparse_n", i64::from(r));
                        }
                    }
                },
                dense_rows,
            )
        })
        .collect();
    let dense_map = RowMapping::build(&[dense_rows, dense_rows], vec![
        vec![
            SourceRows {
                source: 0,
                rows: 0..75_000,
            },
            SourceRows {
                source: 1,
                rows: 0..75_000,
            },
        ],
        vec![
            SourceRows {
                source: 1,
                rows: 75_000..dense_rows,
            },
            SourceRows {
                source: 0,
                rows: 75_000..dense_rows,
            },
        ],
    ])
    .unwrap();
    let (dense_merged, dense_used_origins) =
        run_merge_range_checked(&dense_sources, &dense_map, 0..2);
    assert!(
        dense_used_origins,
        "dense columns above scatter cap must fall back to per-output row-ordered serialization"
    );
    for (o, actual) in dense_merged.iter().enumerate() {
        assert_eq!(
            actual.as_slice(),
            reference_merge(&dense_sources, &dense_map, o).as_slice(),
            "dense fallback output {o} mismatch"
        );
    }

    // 6. Successive sparse columns targeting different outputs in a multi-output batch must
    // trim per-bucket capacity so total retained capacity across `scatter_buckets` stays bounded.
    let mut scratch = WorkerScratch::new().unwrap();
    let batch_len = 32usize;
    let per_bucket_cap = (MAX_SCATTER_PAIRS_PER_WORKER / batch_len).max(64);
    let mut out = Vec::new();
    for target in 0..batch_len {
        scratch.prepare_scatter_buckets(batch_len);
        scratch.scatter_buckets[target].extend((0..200_000u32).map(|r| (r, u64::from(r))));
        out.clear();
        assert!(
            scratch
                .serialize_scattered_bucket(target, 200_000, &mut out)
                .unwrap()
        );
        let retained_pairs: usize = scratch.scatter_buckets.iter().map(Vec::capacity).sum();
        assert!(
            retained_pairs <= batch_len * per_bucket_cap * 2,
            "retained scatter capacity grew unbounded across buckets: {retained_pairs}"
        );
    }
    scratch.prepare_scatter_buckets(2);
    assert_eq!(scratch.scatter_buckets.len(), 2);
}
