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

use arrow_buffer::BooleanBuffer;
use arrow_buffer::ScalarBuffer;
use databend_common_base::vec_ext::VecExt;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::RepeatIndex;
use databend_common_expression::arrow::deserialize_column;
use databend_common_expression::arrow::serialize_column;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::ReturnType;
use databend_common_expression::types::StringType;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;

fn main() {
    // Run registered benchmarks.
    divan::main();
}

#[divan::bench_group(max_time = 1)]
mod range_constraints {
    use std::borrow::Cow;

    use databend_common_expression::ConstantFolder;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::expr::ColumnRef;
    use databend_common_expression::expr::Constant;
    use databend_common_expression::expr::Expr;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_functions::BUILTIN_FUNCTIONS;

    fn comparison(operator: &str, value: usize) -> Expr<usize> {
        let data_type = DataType::Number(NumberDataType::UInt64);
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: data_type.clone(),
            display_name: "x".to_string(),
        });
        let constant = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::UInt64(value as u64)),
            data_type,
        });
        check_function(
            None,
            operator,
            &[],
            vec![column, constant],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
    }

    fn bench_constraints(bencher: divan::Bencher, count: usize, operator: &str, singleton: bool) {
        let mut args = (0..count)
            .map(|value| comparison(operator, value))
            .collect::<Vec<_>>();
        if singleton {
            args.push(comparison("gte", count / 2));
            args.push(comparison("lte", count / 2));
        }
        // Expression construction/type checking is outside the measured fold.
        let expr = check_function(None, "and_filters", &[], args, &BUILTIN_FUNCTIONS).unwrap();
        let context = FunctionContext::default();
        bencher.bench(|| {
            ConstantFolder::fold(
                Cow::Borrowed(divan::black_box(&expr)),
                &context,
                &BUILTIN_FUNCTIONS,
            )
        });
    }

    #[divan::bench(args = [64, 512, 3000])]
    fn lower_bounds(bencher: divan::Bencher, count: usize) {
        bench_constraints(bencher, count, "gte", false);
    }

    #[divan::bench(args = [64, 512, 3000])]
    fn exclusions(bencher: divan::Bencher, count: usize) {
        bench_constraints(bencher, count, "noteq", false);
    }

    #[divan::bench(args = [64, 512, 3000])]
    fn excluded_singleton(bencher: divan::Bencher, count: usize) {
        bench_constraints(bencher, count, "noteq", true);
    }
}

#[divan::bench_group(max_time = 1)]
mod escaped_like {
    use std::borrow::Cow;

    use databend_common_expression::LikePattern;
    use databend_common_expression::generate_like_pattern;
    use divan::counter::BytesCount;

    const EXACT_PATTERN: &[u8] = br"request\_processing\%failed";
    const PREFIX_PATTERN: &[u8] = br"request\_processing\%failed%";
    const SUFFIX_PATTERN: &[u8] = br"%request\_processing\%failed";
    const CONTAINS_PATTERN: &[u8] = br"%request\_processing\%failed%";
    const CONTAINS_LITERAL: &[u8] = b"request_processing%failed";
    const LOG_FRAGMENT: &[u8] =
        b"2026-01-01T00:00:00Z INFO synthetic_worker request processed successfully\n\
        at synthetic.module::run\n";

    const EXACT_HIT: &[u8] = b"request_processing%failed";
    const EXACT_MISS: &[u8] = b"request_processing-failed";
    const PREFIX_HIT: &[u8] = b"request_processing%failed: synthetic payload after the marker";
    const PREFIX_MISS: &[u8] = b"request_processing-failed: synthetic payload after the marker";
    const SUFFIX_HIT: &[u8] = b"synthetic payload before the marker: request_processing%failed";
    const SUFFIX_MISS: &[u8] = b"synthetic payload before the marker: request_processing-failed";
    const CONTAINS_HIT: &[u8] = b"synthetic prefix: request_processing%failed: synthetic suffix";
    const CONTAINS_MISS: &[u8] = b"synthetic prefix: request_processing-failed: synthetic suffix";

    fn bench_general(bencher: divan::Bencher, pattern: &'static [u8], haystack: &[u8]) {
        let matcher = LikePattern::ComplexPattern(Cow::Borrowed(pattern));
        bencher
            .counter(BytesCount::new(haystack.len()))
            .bench(|| divan::black_box(matcher.compare(divan::black_box(haystack))));
    }

    fn bench_optimized(bencher: divan::Bencher, pattern: &'static [u8], haystack: &[u8]) {
        let matcher = generate_like_pattern(pattern);
        assert!(!matches!(matcher, LikePattern::ComplexPattern(_)));
        bencher
            .counter(BytesCount::new(haystack.len()))
            .bench(|| divan::black_box(matcher.compare(divan::black_box(haystack))));
    }

    fn synthetic_log_message(len: usize, matched: bool) -> Vec<u8> {
        assert!(len >= CONTAINS_LITERAL.len());
        let mut haystack = Vec::with_capacity(len);
        while haystack.len() < len {
            let remaining = len - haystack.len();
            haystack.extend_from_slice(&LOG_FRAGMENT[..remaining.min(LOG_FRAGMENT.len())]);
        }
        if matched {
            let start = (len - CONTAINS_LITERAL.len()) / 2;
            haystack[start..start + CONTAINS_LITERAL.len()].copy_from_slice(CONTAINS_LITERAL);
        }
        assert_eq!(
            LikePattern::complex_pattern(&haystack, CONTAINS_PATTERN),
            matched
        );
        haystack
    }

    #[divan::bench(args = [false, true])]
    fn general_exact(bencher: divan::Bencher, matched: bool) {
        bench_general(
            bencher,
            EXACT_PATTERN,
            if matched { EXACT_HIT } else { EXACT_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn optimized_exact(bencher: divan::Bencher, matched: bool) {
        bench_optimized(
            bencher,
            EXACT_PATTERN,
            if matched { EXACT_HIT } else { EXACT_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn general_prefix(bencher: divan::Bencher, matched: bool) {
        bench_general(
            bencher,
            PREFIX_PATTERN,
            if matched { PREFIX_HIT } else { PREFIX_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn optimized_prefix(bencher: divan::Bencher, matched: bool) {
        bench_optimized(
            bencher,
            PREFIX_PATTERN,
            if matched { PREFIX_HIT } else { PREFIX_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn general_suffix(bencher: divan::Bencher, matched: bool) {
        bench_general(
            bencher,
            SUFFIX_PATTERN,
            if matched { SUFFIX_HIT } else { SUFFIX_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn optimized_suffix(bencher: divan::Bencher, matched: bool) {
        bench_optimized(
            bencher,
            SUFFIX_PATTERN,
            if matched { SUFFIX_HIT } else { SUFFIX_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn general_contains(bencher: divan::Bencher, matched: bool) {
        bench_general(
            bencher,
            CONTAINS_PATTERN,
            if matched { CONTAINS_HIT } else { CONTAINS_MISS },
        );
    }

    #[divan::bench(args = [false, true])]
    fn optimized_contains(bencher: divan::Bencher, matched: bool) {
        bench_optimized(
            bencher,
            CONTAINS_PATTERN,
            if matched { CONTAINS_HIT } else { CONTAINS_MISS },
        );
    }

    #[divan::bench(args = [1024, 4096, 16384])]
    fn general_contains_large_miss(bencher: divan::Bencher, len: usize) {
        let haystack = synthetic_log_message(len, false);
        bench_general(bencher, CONTAINS_PATTERN, &haystack);
    }

    #[divan::bench(args = [1024, 4096, 16384])]
    fn optimized_contains_large_miss(bencher: divan::Bencher, len: usize) {
        let haystack = synthetic_log_message(len, false);
        bench_optimized(bencher, CONTAINS_PATTERN, &haystack);
    }

    #[divan::bench(args = [1024, 4096, 16384])]
    fn general_contains_large_hit(bencher: divan::Bencher, len: usize) {
        let haystack = synthetic_log_message(len, true);
        bench_general(bencher, CONTAINS_PATTERN, &haystack);
    }

    #[divan::bench(args = [1024, 4096, 16384])]
    fn optimized_contains_large_hit(bencher: divan::Bencher, len: usize) {
        let haystack = synthetic_log_message(len, true);
        bench_optimized(bencher, CONTAINS_PATTERN, &haystack);
    }
}

/// `Column::filter` on 65,536 rows (the default max_block_size) for masks of
/// several selectivities and shapes.
#[divan::bench_group(max_time = 1)]
mod filter_selection {
    use databend_common_column::bitmap::Bitmap;
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::types::AnyType;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use divan::counter::ItemsCount;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    const ROWS: usize = 65_536;
    const SHAPES: &[&str] = &[
        "none",
        "random_1",
        "random_50",
        "clustered_50",
        "random_99",
        "all",
    ];

    /// `random_<p>` sets each bit with probability `p`%; `clustered_50`
    /// alternates runs of 256 set and 256 unset bits.
    fn mask(shape: &str) -> Bitmap {
        let mut rng = StdRng::seed_from_u64(1);
        let bits: Vec<bool> = match shape {
            "none" => vec![false; ROWS],
            "all" => vec![true; ROWS],
            "clustered_50" => (0..ROWS).map(|i| (i / 256) % 2 == 0).collect(),
            _ => {
                let percent: u32 = shape.strip_prefix("random_").unwrap().parse().unwrap();
                (0..ROWS).map(|_| rng.gen_range(0..100) < percent).collect()
            }
        };
        Bitmap::from_iter(bits)
    }

    fn bench_filter(bencher: divan::Bencher, column: Column, shape: &str) {
        let mask = mask(shape);
        bencher
            .counter(ItemsCount::new(ROWS))
            .bench(|| divan::black_box(column.filter(&mask)));
    }

    #[divan::bench(args = SHAPES)]
    fn int64(bencher: divan::Bencher, shape: &str) {
        let column = Int64Type::from_data((0..ROWS as i64).collect());
        bench_filter(bencher, column, shape);
    }

    /// About 10% of the rows are NULL.
    #[divan::bench(args = SHAPES)]
    fn nullable_int64(bencher: divan::Bencher, shape: &str) {
        let mut rng = StdRng::seed_from_u64(2);
        let validity = (0..ROWS).map(|_| rng.gen_range(0..10) != 0).collect();
        let column = Int64Type::from_data_with_validity((0..ROWS as i64).collect(), validity);
        bench_filter(bencher, column, shape);
    }

    #[divan::bench(args = SHAPES)]
    fn string(bencher: divan::Bencher, shape: &str) {
        let values = (0..ROWS)
            .map(|i| format!("value_{i:08}_with_a_long_suffix"))
            .collect::<Vec<_>>();
        let column = StringType::from_data(values);
        bench_filter(bencher, column, shape);
    }

    #[divan::bench(args = SHAPES)]
    fn binary(bencher: divan::Bencher, shape: &str) {
        let values = (0..ROWS)
            .map(|i| format!("value_{i:08}").into_bytes())
            .collect::<Vec<_>>();
        let column = BinaryType::from_data(values);
        bench_filter(bencher, column, shape);
    }

    #[divan::bench(args = SHAPES)]
    fn boolean(bencher: divan::Bencher, shape: &str) {
        let mut rng = StdRng::seed_from_u64(3);
        let column = BooleanType::from_data((0..ROWS).map(|_| rng.r#gen::<bool>()).collect());
        bench_filter(bencher, column, shape);
    }

    /// `Array(Int64)` with two elements per row.
    #[divan::bench(args = SHAPES)]
    fn array_int64(bencher: divan::Bencher, shape: &str) {
        let values = Int64Type::from_data((0..2 * ROWS as i64).collect());
        let offsets: Buffer<u64> = (0..=ROWS as u64).map(|i| 2 * i).collect();
        let column = Column::Array(Box::new(ArrayColumn::<AnyType>::new(values, offsets)));
        bench_filter(bencher, column, shape);
    }
}

// bench                    fastest       │ slowest       │ median        │ mean          │ samples │ iters
// ├─ concat_string_offset                │               │               │               │         │
// │  ├─ 12                 22.58 ms      │ 31.43 ms      │ 24.05 ms      │ 24.83 ms      │ 100     │ 100
// │  ├─ 20                 23.32 ms      │ 29.58 ms      │ 26.87 ms      │ 26.44 ms      │ 100     │ 100
// │  ╰─ 500                295.2 ms      │ 314.2 ms      │ 301.4 ms      │ 302 ms        │ 100     │ 100
// ╰─ concat_string_view                  │               │               │               │         │
//    ├─ 12                 23.68 ms      │ 25.96 ms      │ 24.42 ms      │ 24.46 ms      │ 100     │ 100
//    ├─ 20                 26.27 ms      │ 27.79 ms      │ 26.85 ms      │ 26.85 ms      │ 100     │ 100
//    ╰─ 500                118.8 ms      │ 247.2 ms      │ 121.5 ms      │ 123.3 ms      │ 100     │ 100
#[divan::bench(args = [12, 20, 500])]
fn concat_string_offset(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (_s, b) = generate_random_string_data(&mut rng, length);
    let bin_col = (0..5)
        .map(|_| BinaryType::from_data(b.clone()))
        .collect::<Vec<_>>();

    bencher.bench(|| {
        Column::concat_columns(bin_col.clone()).unwrap();
    });
}

#[divan::bench(args = [12, 20, 500])]
fn concat_string_view(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (s, _b) = generate_random_string_data(&mut rng, length);
    let str_col = (0..5)
        .map(|_| StringType::from_data(s.clone()))
        .collect::<Vec<_>>();
    bencher.bench(|| {
        Column::concat_columns(str_col.clone()).unwrap();
    });
}

#[divan::bench(args = [12, 20, 500])]
fn take_compact_string_offset(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (s, b) = generate_random_string_data(&mut rng, length);
    let block_bin = DataBlock::new_from_columns(vec![BinaryType::from_data(b.clone())]);
    let indices: Vec<RepeatIndex> = (0..s.len())
        .filter(|x| x % 10 == 0)
        .map(|x| RepeatIndex {
            row: x as u32,
            count: 1000,
        })
        .collect();
    let num_rows = indices.len() * 1000;
    bencher.bench(|| {
        block_bin
            .take_compacted_indices(&indices, num_rows)
            .unwrap();
    });
}

#[divan::bench(args = [12, 20, 500])]
fn take_compact_string_view(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (s, _b) = generate_random_string_data(&mut rng, length);
    let block_view = DataBlock::new_from_columns(vec![StringType::from_data(s.clone())]);
    let indices: Vec<RepeatIndex> = (0..s.len())
        .filter(|x| x % 10 == 0)
        .map(|x| RepeatIndex {
            row: x as u32,
            count: 1000,
        })
        .collect();
    let num_rows = indices.len() * 1000;
    bencher.bench(|| {
        block_view
            .take_compacted_indices(&indices, num_rows)
            .unwrap();
    });
}

// bench                       fastest       │ slowest       │ median        │ mean          │ samples │ iters
// ├─ serialize_string_offset                │               │               │               │         │
// │  ├─ 12                    3.057 ms      │ 4.628 ms      │ 3.194 ms      │ 3.265 ms      │ 100     │ 100
// │  ├─ 20                    4.651 ms      │ 6.266 ms      │ 4.857 ms      │ 4.911 ms      │ 100     │ 100
// │  ╰─ 500                   50.15 ms      │ 58.9 ms       │ 52.54 ms      │ 53 ms         │ 100     │ 100
// ╰─ serialize_string_view                  │               │               │               │         │
//    ├─ 12                    3.221 ms      │ 3.79 ms       │ 3.335 ms      │ 3.331 ms      │ 100     │ 100
//    ├─ 20                    3.838 ms      │ 4.502 ms      │ 3.932 ms      │ 3.977 ms      │ 100     │ 100
//    ╰─ 500                   69.78 ms      │ 74.67 ms      │ 70.88 ms      │ 71.05 ms      │ 100     │ 100
#[divan::bench(args = [12, 20, 500])]
fn serialize_string_offset(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (_s, b) = generate_random_string_data(&mut rng, length);
    let b_c = BinaryType::from_data(b.clone());

    bencher.bench(|| {
        let bs = serialize_column(&b_c);
        deserialize_column(&bs).unwrap();
    });
}

#[divan::bench(args = [12, 20, 500])]
fn serialize_string_view(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (s, _b) = generate_random_string_data(&mut rng, length);
    let s_c = StringType::from_data(s.clone());

    bencher.bench(|| {
        let bs = serialize_column(&s_c);
        deserialize_column(&bs).unwrap();
    });
}

// bench                                               fastest       │ slowest       │ median        │ mean          │ samples │ iters
// ├─ function_buffer_index_unchecked_iterator                       │               │               │               │         │
// │  ├─ 10240                                         18.17 µs      │ 76.9 µs       │ 18.54 µs      │ 19.24 µs      │ 100     │ 100
// │  ╰─ 102400                                        183.1 µs      │ 508.8 µs      │ 186.8 µs      │ 194.7 µs      │ 100     │ 100
// ├─ function_buffer_index_unchecked_push                           │               │               │               │         │
// │  ├─ 10240                                         18.52 µs      │ 20.83 µs      │ 18.55 µs      │ 18.64 µs      │ 100     │ 100
// │  ╰─ 102400                                        187.6 µs      │ 439.7 µs      │ 191.2 µs      │ 192.8 µs      │ 100     │ 100
// ├─ function_buffer_scalar_index_unchecked_iterator                │               │               │               │         │
// │  ├─ 10240                                         11.58 µs      │ 12.94 µs      │ 11.6 µs       │ 11.63 µs      │ 100     │ 100
// │  ╰─ 102400                                        115.9 µs      │ 492.3 µs      │ 118.3 µs      │ 122.3 µs      │ 100     │ 100
// ├─ function_iterator_iterator_ref                                 │               │               │               │         │
// │  ├─ 10240                                         6.301 µs      │ 6.859 µs      │ 6.318 µs      │ 6.325 µs      │ 100     │ 100
// │  ╰─ 102400                                        77.07 µs      │ 390.6 µs      │ 77.27 µs      │ 81.39 µs      │ 100     │ 100
// ├─ function_iterator_iterator_v1                                  │               │               │               │         │
// │  ├─ 10240                                         9.502 µs      │ 14.74 µs      │ 9.535 µs      │ 9.694 µs      │ 100     │ 100
// │  ╰─ 102400                                        100.9 µs      │ 344.6 µs      │ 101 µs        │ 103.9 µs      │ 100     │ 100
// ╰─ function_iterator_iterator_v2                                  │               │               │               │         │
//    ├─ 10240                                         6.307 µs      │ 6.447 µs      │ 6.322 µs      │ 6.324 µs      │ 100     │ 100
//    ╰─ 102400                                        77.49 µs      │ 317.6 µs      │ 77.73 µs      │ 80.28 µs      │ 100     │ 100
#[divan::bench(args = [10240, 102400])]
fn function_iterator_iterator_v1(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (left, right) = generate_random_i128_data(&mut rng, length);

    bencher.bench(|| {
        let left = left.clone();
        let right = right.clone();

        divan::black_box(
            left.into_iter()
                .zip(right)
                .map(|(a, b)| a * b)
                .collect::<Vec<i128>>(),
        )
    });
}

#[divan::bench(args = [10240, 102400])]
fn function_iterator_iterator_ref(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (left, right) = generate_random_i128_data(&mut rng, length);

    bencher.bench(|| {
        divan::black_box(
            left.iter()
                .zip(right.iter())
                .map(|(a, b)| *a * *b)
                .collect::<Vec<i128>>(),
        )
    });
}

#[divan::bench(args = [10240, 102400])]
fn function_iterator_iterator_v2(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (left, right) = generate_random_i128_data(&mut rng, length);

    bencher.bench(|| {
        let iter = left
            .iter()
            .cloned()
            .zip(right.iter().cloned())
            .map(|(a, b)| a * b);
        divan::black_box(DecimalType::<i128>::column_from_iter(iter, &[]))
    });
}

#[divan::bench(args = [10240, 102400])]
fn function_buffer_index_unchecked_iterator(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (left, right) = generate_random_i128_data(&mut rng, length);

    bencher.bench(|| {
        divan::black_box(
            (0..length)
                .map(|i| unsafe { left.get_unchecked(i) * right.get_unchecked(i) })
                .collect::<Vec<i128>>(),
        )
    });
}

#[divan::bench(args = [10240, 102400])]
fn function_buffer_index_unchecked_push(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (left, right) = generate_random_i128_data(&mut rng, length);

    bencher.bench(|| {
        let mut c = Vec::with_capacity(length);
        for i in 0..length {
            unsafe { c.push_unchecked(left.get_unchecked(i) * right.get_unchecked(i)) };
        }
    });
}

#[divan::bench(args = [10240, 102400])]
fn function_buffer_scalar_index_unchecked_iterator(bencher: divan::Bencher, length: usize) {
    let mut rng = StdRng::seed_from_u64(0);
    let (left, right) = generate_random_i128_data(&mut rng, length);
    let left_scalar = ScalarBuffer::from_iter(left.iter().cloned());
    let right_scalar = ScalarBuffer::from_iter(right.iter().cloned());

    bencher.bench(|| {
        divan::black_box(
            (0..length)
                .map(|i| unsafe { left_scalar.get_unchecked(i) * right_scalar.get_unchecked(i) })
                .collect::<Vec<i128>>(),
        )
    });
}

// Timer precision: 10 ns
// bench                               fastest       │ slowest       │ median        │ mean          │ samples │ iters
// ├─ bitmap_from_arrow1_collect_bool                │               │               │               │         │
// │  ├─ 10240                         216.8 ns      │ 4.312 µs      │ 218.8 ns      │ 263.7 ns      │ 100     │ 100
// │  ╰─ 102400                        1.425 µs      │ 1.673 µs      │ 1.433 µs      │ 1.44 µs       │ 100     │ 100
// ├─ bitmap_from_arrow2                             │               │               │               │         │
// │  ├─ 10240                         4.427 µs      │ 6.18 µs       │ 4.572 µs      │ 4.855 µs      │ 100     │ 100
// │  ╰─ 102400                        43.84 µs      │ 62.38 µs      │ 54.28 µs      │ 53.52 µs      │ 100     │ 100
// ╰─ bitmap_from_arrow2_collect_bool                │               │               │               │         │
//    ├─ 10240                         175.6 ns      │ 195.2 ns      │ 179.8 ns      │ 180.3 ns      │ 100     │ 800
//    ╰─ 102400                        1.487 µs      │ 1.6 µs        │ 1.501 µs      │ 1.504 µs      │ 100     │ 100
#[divan::bench(args = [10240, 102400])]
fn bitmap_from_arrow1_collect_bool(bencher: divan::Bencher, length: usize) {
    bencher.bench(|| {
        let buffer = collect_bool(length, false, |x| x % 2 == 0);
        assert!(buffer.count_set_bits() == length / 2);
    });
}

#[divan::bench(args = [10240, 102400])]
fn bitmap_from_arrow2_collect_bool(bencher: divan::Bencher, length: usize) {
    bencher.bench(|| {
        let nulls = Bitmap::collect_bool(length, |x| x % 2 == 0);
        assert!(nulls.null_count() == length / 2);
    });
}

#[divan::bench(args = [10240, 102400])]
fn bitmap_from_arrow2(bencher: divan::Bencher, length: usize) {
    bencher.bench(|| {
        let nulls = Bitmap::from_trusted_len_iter((0..length).map(|x| x % 2 == 0));
        assert!(nulls.null_count() == length / 2);
    });
}

fn generate_random_string_data(rng: &mut StdRng, length: usize) -> (Vec<String>, Vec<Vec<u8>>) {
    let iter_str: Vec<_> = (0..102400)
        .map(|_| {
            let random_string: String = (0..length)
                .map(|_| {
                    // Generate a random character (ASCII printable characters)
                    rng.gen_range(32..=126) as u8 as char
                })
                .collect();
            random_string
        })
        .collect();

    let iter_binary: Vec<_> = iter_str
        .iter()
        .map(|x| x.clone().as_bytes().to_vec())
        .collect();

    (iter_str, iter_binary)
}

fn generate_random_i128_data(rng: &mut StdRng, length: usize) -> (Buffer<i128>, Buffer<i128>) {
    let s: Buffer<i128> = (0..length).map(|_| rng.gen_range(-1000..1000)).collect();
    let b: Buffer<i128> = (0..length).map(|_| rng.gen_range(-1000..1000)).collect();
    (s, b)
}

/// Invokes `f` with values `0..len` collecting the boolean results into a new `BooleanBuffer`
///
/// This is similar to [`MutableBuffer::collect_bool`] but with
/// the option to efficiently negate the result
fn collect_bool(len: usize, neg: bool, f: impl Fn(usize) -> bool) -> BooleanBuffer {
    let mut buffer = arrow_buffer::MutableBuffer::new(arrow_buffer::bit_util::ceil(len, 64) * 8);

    let chunks = len / 64;
    let remainder = len % 64;
    for chunk in 0..chunks {
        let mut packed = 0;
        for bit_idx in 0..64 {
            let i = bit_idx + chunk * 64;
            packed |= (f(i) as u64) << bit_idx;
        }
        if neg {
            packed = !packed
        }

        // SAFETY: Already allocated sufficient capacity
        unsafe { buffer.push_unchecked(packed) }
    }

    if remainder != 0 {
        let mut packed = 0;
        for bit_idx in 0..remainder {
            let i = bit_idx + chunks * 64;
            packed |= (f(i) as u64) << bit_idx;
        }
        if neg {
            packed = !packed
        }

        // SAFETY: Already allocated sufficient capacity
        unsafe { buffer.push_unchecked(packed) }
    }
    BooleanBuffer::new(buffer.into(), 0, len)
}

/// Take kernels on blocks of 65,536 rows (the default max_block_size). Every
/// measurement includes the work to find runs of consecutive indices.
#[divan::bench_group(max_time = 0.5)]
mod take_selection {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::Column;
    use databend_common_expression::Constant;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::RepeatIndex;
    use databend_common_expression::Scalar;
    use databend_common_expression::filter::FilterExecutor;
    use databend_common_expression::types::AnyType;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use divan::counter::ItemsCount;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;

    const ROWS: usize = 65_536;
    const TYPES: &[&str] = &[
        "int64",
        "nullable_int64",
        "string",
        "binary",
        "boolean",
        "array_int64",
    ];

    fn column(ty: &str) -> Column {
        let mut rng = StdRng::seed_from_u64(2);
        match ty {
            "int64" => Int64Type::from_data((0..ROWS as i64).collect()),
            // About 10% of the rows are NULL.
            "nullable_int64" => Int64Type::from_data_with_validity(
                (0..ROWS as i64).collect(),
                (0..ROWS).map(|_| rng.gen_range(0..10) != 0).collect(),
            ),
            "string" => StringType::from_data(
                (0..ROWS)
                    .map(|i| format!("value_{i:08}_with_a_long_suffix"))
                    .collect::<Vec<_>>(),
            ),
            "binary" => BinaryType::from_data(
                (0..ROWS)
                    .map(|i| format!("value_{i:08}").into_bytes())
                    .collect::<Vec<_>>(),
            ),
            "boolean" => BooleanType::from_data((0..ROWS).map(|_| rng.r#gen::<bool>()).collect()),
            // `Array(Int64)` with two elements per row.
            "array_int64" => {
                let values = Int64Type::from_data((0..2 * ROWS as i64).collect());
                let offsets: Buffer<u64> = (0..=ROWS as u64).map(|i| 2 * i).collect();
                Column::Array(Box::new(ArrayColumn::<AnyType>::new(values, offsets)))
            }
            _ => unreachable!(),
        }
    }

    /// One column of `ty`, or one column of each type for `mixed`.
    fn block(ty: &str) -> DataBlock {
        match ty {
            "mixed" => DataBlock::new_from_columns(TYPES.iter().map(|ty| column(ty)).collect()),
            _ => DataBlock::new_from_columns(vec![column(ty)]),
        }
    }

    /// `random_<p>`: each row with probability `p`%. `runs_<n>_<p>`: runs of
    /// `n` rows, `p`% of the runs, evenly spread. `unordered_*`: the selected
    /// rows of the upper half of the block, then those of the lower half (as
    /// OR without `keep_order` produces).
    fn selection(shape: &str) -> Vec<u32> {
        let mut rng = StdRng::seed_from_u64(1);
        let (unordered, shape) = match shape.strip_prefix("unordered_") {
            Some(shape) => (true, shape),
            None => (false, shape),
        };
        let parts = shape.split('_').collect::<Vec<_>>();
        let mut indices: Vec<u32> = match parts.as_slice() {
            ["random", p] => {
                let p: u32 = p.parse().unwrap();
                (0..ROWS as u32)
                    .filter(|_| rng.gen_range(0..100) < p)
                    .collect()
            }
            ["runs", n, p] => {
                let (n, p): (u32, u32) = (n.parse().unwrap(), p.parse().unwrap());
                (0..ROWS as u32)
                    .filter(|row| {
                        let run = row / n;
                        run * p / 100 != (run + 1) * p / 100
                    })
                    .collect()
            }
            _ => unreachable!(),
        };
        if unordered {
            let half = indices.partition_point(|row| (*row as usize) < ROWS / 2);
            indices.rotate_left(half);
        }
        indices
    }

    const SELECTOR_SHAPES: &[&str] = &[
        "random_50",
        "runs_4_50",
        "runs_8_50",
        "runs_32_50",
        "runs_256_50",
        "unordered_random_50",
        "unordered_runs_256_50",
        "random_90",
        "runs_256_90",
    ];

    /// `FilterExecutor::take` (the selector executor) on a prepared selection.
    fn selector(bencher: divan::Bencher, ty: &str, shape: &str) {
        let block = block(ty);
        let indices = selection(shape);
        let expr = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Boolean(true),
            data_type: DataType::Boolean,
        });
        let mut executor = FilterExecutor::new(
            expr,
            FunctionContext::default(),
            ROWS,
            None,
            &BUILTIN_FUNCTIONS,
            false,
        );
        executor.mutable_true_selection()[..indices.len()].copy_from_slice(&indices);
        bencher.counter(ItemsCount::new(ROWS)).bench_local(|| {
            divan::black_box(executor.take(block.clone(), ROWS, indices.len()).unwrap())
        });
    }

    /// `hash_<p>`: random partition ids of `p` partitions; `clustered_<p>`:
    /// runs of 256 rows with the same partition id.
    const SCATTER_SHAPES: &[&str] = &[
        "hash_2",
        "hash_8",
        "hash_64",
        "clustered_2",
        "clustered_8",
        "clustered_64",
    ];

    fn scatter(bencher: divan::Bencher, ty: &str, shape: &str) {
        let block = block(ty);
        let (kind, partitions) = shape.split_once('_').unwrap();
        let partitions: u32 = partitions.parse().unwrap();
        let mut rng = StdRng::seed_from_u64(3);
        let ids = (0..ROWS as u32)
            .map(|row| match kind {
                "hash" => rng.gen_range(0..partitions),
                _ => (row / 256) % partitions,
            })
            .collect::<Vec<_>>();
        bencher
            .counter(ItemsCount::new(ROWS))
            .bench(|| divan::black_box(block.scatter(&ids, partitions as usize).unwrap()));
    }

    /// `ranges_<n>`: `take_ranges` with ranges of `n` rows separated by `n`
    /// rows.
    const RANGE_SHAPES: &[&str] = &["ranges_1", "ranges_4", "ranges_64", "ranges_1024"];

    fn ranges(bencher: divan::Bencher, ty: &str, shape: &str) {
        let block = block(ty);
        let n: u32 = shape.strip_prefix("ranges_").unwrap().parse().unwrap();
        let ranges = (0..ROWS as u32)
            .step_by(2 * n as usize)
            .map(|start| start..start + n)
            .collect::<Vec<_>>();
        let num_rows = ranges.len() * n as usize;
        bencher
            .counter(ItemsCount::new(num_rows))
            .bench(|| divan::black_box(block.clone().take_ranges(&ranges, num_rows).unwrap()));
    }

    /// `repeat_<n>`: `take_compacted_indices` on random rows, each repeated
    /// `n` times, for 65,536 result rows.
    const COMPACT_SHAPES: &[&str] = &["repeat_1", "repeat_4", "repeat_1000"];

    fn compact(bencher: divan::Bencher, ty: &str, shape: &str) {
        let block = block(ty);
        let n: u32 = shape.strip_prefix("repeat_").unwrap().parse().unwrap();
        let mut rng = StdRng::seed_from_u64(4);
        let mut rows = (0..ROWS as u32).collect::<Vec<_>>();
        rows.shuffle(&mut rng);
        let indices = rows[..ROWS / n as usize]
            .iter()
            .map(|&row| RepeatIndex { row, count: n })
            .collect::<Vec<_>>();
        let num_rows = indices.len() * n as usize;
        bencher
            .counter(ItemsCount::new(num_rows))
            .bench(|| divan::black_box(block.take_compacted_indices(&indices, num_rows).unwrap()));
    }

    /// One benchmark per data type for each kernel.
    macro_rules! bench_types {
        ($kernel:ident, $shapes:ident, [$($ty:ident),*]) => {
            mod $kernel {
                $(
                    #[divan::bench(args = super::$shapes)]
                    fn $ty(bencher: divan::Bencher, shape: &str) {
                        super::$kernel(bencher, stringify!($ty), shape);
                    }
                )*
            }
        };
    }

    bench_types!(selector, SELECTOR_SHAPES, [
        int64,
        nullable_int64,
        string,
        binary,
        boolean,
        array_int64,
        mixed
    ]);
    bench_types!(scatter, SCATTER_SHAPES, [
        int64,
        nullable_int64,
        string,
        binary,
        boolean,
        array_int64,
        mixed
    ]);
    bench_types!(ranges, RANGE_SHAPES, [
        int64,
        nullable_int64,
        string,
        binary,
        boolean,
        array_int64
    ]);
    bench_types!(compact, COMPACT_SHAPES, [
        int64,
        nullable_int64,
        string,
        binary,
        boolean,
        array_int64
    ]);
}

/// `WHERE` string comparisons, which go through `FilterExecutor` rather than the function
/// registry.
#[divan::bench_group(max_time = 1)]
mod filter_string_compare {
    use std::borrow::Cow;

    use databend_common_column::bitmap::Bitmap;
    use databend_common_expression::Column;
    use databend_common_expression::ConstantFolder;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::filter::FilterExecutor;
    use databend_common_expression::type_check;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::StringType;
    use databend_common_expression_test_support::parse_raw_expr;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use divan::counter::ItemsCount;

    const ROWS: usize = 65_536;

    /// `short`: inlined strings (<= 12 bytes) sharing a 4-byte prefix.
    /// `url`: long strings of varying length sharing a long prefix, like a URL column.
    /// `distinct`: long strings whose first 4 bytes mostly differ.
    fn value(shape: &str, row: usize) -> String {
        match shape {
            "short" => format!("id_{}", row % 1000),
            "url" => format!("https://www.example.com/{}{row}", "p/".repeat(row % 16)),
            "distinct" => format!(
                "{:08x}_with_a_long_suffix",
                (row as u32).wrapping_mul(2_654_435_761)
            ),
            _ => unreachable!(),
        }
    }

    /// `s` and `t` of `shape` with at most `ndv` distinct values. Every other row of `t`
    /// equals `s`; the others hold a different string of the shape.
    fn columns(shape: &str, ndv: usize) -> (Column, Column) {
        let s = (0..ROWS)
            .map(|row| value(shape, row % ndv))
            .collect::<Vec<_>>();
        let t = (0..ROWS)
            .map(|row| value(shape, (row + row % 2) % ndv))
            .collect::<Vec<_>>();
        (StringType::from_data(s), StringType::from_data(t))
    }

    fn bench_filter(bencher: divan::Bencher, shape: &str, sql: &str) {
        let (s, t) = columns(shape, ROWS);
        run_filter(bencher, s, t, sql);
    }

    /// `s` dictionary encoded with 1,000 distinct values, and with about 10% NULLs if
    /// `nullable`.
    fn bench_dict_filter(bencher: divan::Bencher, shape: &str, nullable: bool, sql: &str) {
        let (s, t) = columns(shape, 1000);
        let dict = DictColumn::try_encode(&s, 1 << 16).unwrap();
        let s = Column::Encoded(Box::new(EncodedColumn::Dict(dict)));
        let s = if nullable {
            s.wrap_nullable(Some(Bitmap::from_iter((0..ROWS).map(|row| row % 10 != 0))))
        } else {
            s
        };
        run_filter(bencher, s, t, sql);
    }

    fn run_filter(bencher: divan::Bencher, s: Column, t: Column, sql: &str) {
        let columns = [("s", s.data_type()), ("t", t.data_type())];
        let expr = type_check::check(
            parse_raw_expr(sql, &columns, &BUILTIN_FUNCTIONS),
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let func_ctx = FunctionContext::default();
        let expr = ConstantFolder::fold(Cow::Borrowed(&expr), &func_ctx, &BUILTIN_FUNCTIONS)
            .0
            .into_owned();
        let block = DataBlock::new_from_columns(vec![s, t]);
        let mut executor =
            FilterExecutor::new(expr, func_ctx, ROWS, None, &BUILTIN_FUNCTIONS, false);
        bencher
            .counter(ItemsCount::new(ROWS))
            .bench_local(|| executor.filter(block.clone()).unwrap());
    }

    #[divan::bench(args = ["short", "url", "distinct"])]
    fn eq_scalar(bencher: divan::Bencher, shape: &str) {
        bench_filter(bencher, shape, &format!("s = '{}'", value(shape, 777)));
    }

    #[divan::bench(args = ["short", "url", "distinct"])]
    fn lt_scalar(bencher: divan::Bencher, shape: &str) {
        bench_filter(bencher, shape, &format!("s < '{}'", value(shape, 777)));
    }

    #[divan::bench(args = ["short", "url", "distinct"])]
    fn eq_column(bencher: divan::Bencher, shape: &str) {
        bench_filter(bencher, shape, "s = t");
    }

    #[divan::bench(args = ["short", "url", "distinct"])]
    fn lt_column(bencher: divan::Bencher, shape: &str) {
        bench_filter(bencher, shape, "s < t");
    }

    #[divan::bench(args = ["short", "url"])]
    fn nullable_dict_eq_scalar(bencher: divan::Bencher, shape: &str) {
        bench_dict_filter(
            bencher,
            shape,
            true,
            &format!("s = '{}'", value(shape, 777)),
        );
    }

    #[divan::bench(args = ["short", "url"])]
    fn nullable_dict_lt_scalar(bencher: divan::Bencher, shape: &str) {
        bench_dict_filter(
            bencher,
            shape,
            true,
            &format!("s < '{}'", value(shape, 777)),
        );
    }

    #[divan::bench(args = ["short", "url"])]
    fn dict_eq_column(bencher: divan::Bencher, shape: &str) {
        bench_dict_filter(bencher, shape, false, "s = t");
    }

    #[divan::bench(args = ["short", "url"])]
    fn dict_lt_column(bencher: divan::Bencher, shape: &str) {
        bench_dict_filter(bencher, shape, false, "s < t");
    }
}

#[divan::bench_group(max_time = 1)]
mod topk_string {
    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::TopKSorter;
    use databend_common_expression::types::StringType;
    use divan::counter::ItemsCount;

    const ROWS: usize = 65_536;
    const LIMIT: usize = 100;

    /// `short`: inlined strings (<= 12 bytes) sharing a 4-byte prefix.
    /// `url`: long strings of varying length sharing a long prefix, like a URL column.
    /// `distinct`: long strings whose first 4 bytes mostly differ.
    /// `tied`: long strings all equal to the heap boundary.
    fn value(shape: &str, row: usize) -> String {
        // Scatter the rows so the column is not already in order.
        let key = (row as u32).wrapping_mul(2_654_435_761) as usize % ROWS;
        match shape {
            "short" => format!("id_{key}"),
            "url" => format!("https://www.example.com/{}{key}", "p/".repeat(key % 16)),
            "distinct" => format!("{:08x}_with_a_long_suffix", key * 65_521),
            "tied" => "https://www.example.com/duplicate".to_string(),
            _ => unreachable!(),
        }
    }

    fn column(shape: &str, offset: usize) -> Column {
        StringType::from_data(
            (0..ROWS)
                .map(|row| value(shape, row + offset))
                .collect::<Vec<_>>(),
        )
    }

    /// Pushes a column into a sorter whose heap is already full, as for every block after the
    /// first of an `ORDER BY s LIMIT 100` scan.
    #[divan::bench(args = ["short", "url", "distinct", "tied"])]
    fn push_column(bencher: divan::Bencher, shape: &str) {
        let mut sorter = TopKSorter::new(LIMIT, true);
        let mut bitmap = MutableBitmap::from_len_set(ROWS);
        sorter.push_column(&column(shape, 0), &mut bitmap);
        let column = column(shape, ROWS);

        bencher
            .counter(ItemsCount::new(ROWS))
            .with_inputs(|| (sorter.clone(), MutableBitmap::from_len_set(ROWS)))
            .bench_local_values(|(mut sorter, mut bitmap)| {
                sorter.push_column(&column, &mut bitmap);
                bitmap
            });
    }
}
