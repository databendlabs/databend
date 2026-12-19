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

#![allow(clippy::uninlined_format_args)]

fn main() {
    divan::main();
}

#[divan::bench_group(max_time = 0.5)]
mod dummy {
    use std::ops::Deref;

    use databend_common_expression::Column;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::number::NumberColumn;
    use databend_common_expression::types::string::StringColumnBuilder;
    use databend_storages_common_index::BloomIndex;
    use databend_storages_common_index::filters::Filter;
    use databend_storages_common_index::filters::FilterBuilder;
    use databend_storages_common_index::filters::Xor8Builder;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::prelude::random;
    use rand::rngs::StdRng;

    /// Benchmark building BlockFilter from DataBlock.
    ///
    /// Benchmark and optimization log:
    ///
    /// - 2022-10-14:
    ///   Reproduce the building process same as databend-query does: collect keys with `column.to_values()`:
    ///   i64:                       210ns/key
    ///   string of length 16 to 32: 240ns/key
    ///
    /// - 2022-12-7:
    ///   Platform: MacBook Pro M1 MAX
    ///   i64:                       122ns/key
    ///   string of length 16 to 32: 123ns/key
    #[divan::bench]
    fn bench_u64(bencher: divan::Bencher) {
        let column = rand_i64_column(1_000_000);

        let mut builder = Xor8Builder::create();
        (0..column.len()).for_each(|i| {
            let value = unsafe { column.index_unchecked(i) };
            builder.add_key(&value);
        });
        let filter = builder.build().unwrap();

        for i in 0..column.len() {
            let key = unsafe { column.index_unchecked(i) };
            assert!(filter.contains(&key), "key {} present", key);
        }
        bencher.bench(|| {
            let mut builder = Xor8Builder::create();
            (0..column.len()).for_each(|i| {
                let value = unsafe { column.index_unchecked(i) };
                builder.add_key(&value);
            });
            let _filter = divan::black_box(builder.build().unwrap());
        });
    }

    #[divan::bench]
    fn bench_string(bencher: divan::Bencher) {
        let column = rand_str_column(1_000_000, 32);

        let mut builder = Xor8Builder::create();
        (0..column.len()).for_each(|i| {
            let value = unsafe { column.index_unchecked(i) };
            builder.add_key(&value);
        });
        let filter = builder.build().unwrap();

        for i in 0..column.len() {
            let key = unsafe { column.index_unchecked(i) };
            assert!(filter.contains(&key), "key {} present", key);
        }

        bencher.bench(|| {
            let mut builder = Xor8Builder::create();
            (0..column.len()).for_each(|i| {
                let value = unsafe { column.index_unchecked(i) };
                builder.add_key(&value);
            });
            let _filter = divan::black_box(builder.build().unwrap());
        })
    }

    #[divan::bench]
    fn bench_u64_using_digests(bencher: divan::Bencher) {
        let column = rand_i64_column(1_000_000);

        let mut builder = Xor8Builder::create();
        let func_ctx = FunctionContext::default();
        let col = BloomIndex::calculate_column_digest(
            &func_ctx,
            &column,
            &DataType::Number(NumberDataType::Int64),
            &DataType::Boolean,
        )
        .unwrap();
        let digests = UInt64Type::try_downcast_column(&col).unwrap();
        builder.add_digests(digests.deref());
        let filter = builder.build().unwrap();

        for i in 0..digests.len() {
            let digest = unsafe { digests.get_unchecked(i) };
            assert!(filter.contains_digest(*digest), "digest {} present", digest);
        }

        bencher.bench(|| {
            let mut builder = Xor8Builder::create();
            let func_ctx = FunctionContext::default();
            let col = BloomIndex::calculate_column_digest(
                &func_ctx,
                &column,
                &DataType::Number(NumberDataType::Int64),
                &DataType::Boolean,
            )
            .unwrap();
            let digests = UInt64Type::try_downcast_column(&col).unwrap();
            builder.add_digests(digests.deref());
            let _filter = divan::black_box(builder.build().unwrap());
        })
    }

    #[divan::bench]
    fn bench_string_using_digests(bencher: divan::Bencher) {
        let column = rand_str_column(1_000_000, 32);

        let mut builder = Xor8Builder::create();
        let func_ctx = FunctionContext::default();
        let col = BloomIndex::calculate_column_digest(
            &func_ctx,
            &column,
            &DataType::String,
            &DataType::Boolean,
        )
        .unwrap();
        let digests = UInt64Type::try_downcast_column(&col).unwrap();
        builder.add_digests(digests.deref());
        let filter = builder.build().unwrap();

        for i in 0..digests.len() {
            let digest = unsafe { digests.get_unchecked(i) };
            assert!(filter.contains_digest(*digest), "digest {} present", digest);
        }

        bencher.bench(|| {
            let mut builder = Xor8Builder::create();
            let func_ctx = FunctionContext::default();
            let col = BloomIndex::calculate_column_digest(
                &func_ctx,
                &column,
                &DataType::String,
                &DataType::Boolean,
            )
            .unwrap();
            let digests = UInt64Type::try_downcast_column(&col).unwrap();
            builder.add_digests(digests.deref());
            let _filter = divan::black_box(builder.build().unwrap());
        })
    }

    fn rand_i64_column(n: i32) -> Column {
        let seed: u64 = random();

        let mut rng = StdRng::seed_from_u64(seed);
        let keys: Vec<i64> = (0..n).map(|_| rng.r#gen::<i64>()).collect();

        Column::Number(NumberColumn::Int64(keys.into()))
    }

    fn rand_str_column(n: i32, len: i32) -> Column {
        let seed: u64 = random();

        let mut rng = StdRng::seed_from_u64(seed);
        const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ\
                            abcdefghijklmnopqrstuvwxyz\
                            0123456789)(*&^%$#@!~";

        let mut builder = StringColumnBuilder::with_capacity(n as usize);
        for _ in 0..n {
            for _ in (len / 2)..len {
                let idx = rng.gen_range(0..CHARSET.len());
                builder.put_char(CHARSET[idx] as char);
            }
            builder.commit_row();
        }

        Column::String(builder.build())
    }
}

// Filter of one column of a 125k-row block, built from its row digests (as BloomIndexBuilder
// does), for columns with `distinct` distinct values.
#[divan::bench_group(max_time = 1.0)]
mod block_column_filter {
    use std::hash::BuildHasher;

    use databend_storages_common_index::filters::BinaryFuse32Builder;
    use databend_storages_common_index::filters::FilterBuilder;
    use databend_storages_common_index::filters::Xor8Builder;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    const ROWS: usize = 125_000;

    fn digests(distinct: u64) -> Vec<u64> {
        let mut rng = StdRng::seed_from_u64(distinct);
        let hasher = std::hash::BuildHasherDefault::<std::hash::DefaultHasher>::default();
        (0..ROWS)
            .map(|_| hasher.hash_one(rng.gen_range(0..distinct)))
            .collect()
    }

    #[divan::bench(args = [10, 1_000, 10_000, 1_000_000_000])]
    fn xor8(bencher: divan::Bencher, distinct: u64) {
        let digests = digests(distinct);
        bencher.bench_local(|| {
            let mut builder = Xor8Builder::create();
            builder.add_digests(digests.iter());
            divan::black_box(builder.build().unwrap())
        });
    }

    #[divan::bench(args = [10, 1_000, 10_000, 1_000_000_000])]
    fn binary_fuse32(bencher: divan::Bencher, distinct: u64) {
        let digests = digests(distinct);
        bencher.bench_local(|| {
            let mut builder = BinaryFuse32Builder::create();
            builder.add_digests(digests.iter());
            divan::black_box(builder.build().unwrap())
        });
    }
}

// Compare legacy and rolling NGRAM hashing through the complete builder path.
#[divan::bench_group(sample_count = 2, max_time = 3.0)]
mod rolling_hash_experiment {
    use std::collections::BTreeMap;

    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::string::StringColumnBuilder;
    use databend_storages_common_index::BloomIndexBuilder;
    use databend_storages_common_index::BloomIndexType;
    use databend_storages_common_index::NgramArgs;
    use databend_storages_common_index::NgramHashAlgorithm;

    const ROWS: usize = 2_500;
    const ROW_LEN: usize = 3_294;
    const BLOOM_SIZE: u64 = 1024 * 1024;
    const TEMPLATE: &[u8] = b" ERROR request failed service=apm trace_id=0123456789abcdef stack=java.lang.RuntimeException at com.example.Service.run ";

    fn column() -> Column {
        let mut builder = StringColumnBuilder::with_capacity(ROWS);
        let mut row = Vec::with_capacity(ROW_LEN);
        while row.len() < ROW_LEN {
            let remaining = ROW_LEN - row.len();
            row.extend_from_slice(&TEMPLATE[..remaining.min(TEMPLATE.len())]);
        }
        for _ in 0..ROWS {
            builder.put_slice(&row);
            builder.commit_row();
        }
        Column::String(builder.build())
    }

    fn build(column: &Column, gram_size: usize, hash_algorithm: NgramHashAlgorithm) {
        let args = [NgramArgs::new(
            0,
            TableField::new("message", TableDataType::String),
            gram_size,
            BLOOM_SIZE,
            0.1,
            hash_algorithm,
        )];
        let mut builder = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::default(),
            BTreeMap::new(),
            &args,
        )
        .unwrap();
        builder
            .add_block(&DataBlock::new_from_columns(vec![column.clone()]))
            .unwrap();
        divan::black_box(builder.finalize().unwrap());
    }

    #[divan::bench(args = [4, 8, 20, 30])]
    fn city64_v0(bencher: divan::Bencher, gram_size: usize) {
        let column = column();
        bencher.bench_local(|| build(&column, gram_size, NgramHashAlgorithm::City64V0));
    }

    #[divan::bench(args = [4, 8, 20, 30])]
    fn rolling_v1(bencher: divan::Bencher, gram_size: usize) {
        let column = column();
        bencher.bench_local(|| build(&column, gram_size, NgramHashAlgorithm::RollingV1));
    }
}
