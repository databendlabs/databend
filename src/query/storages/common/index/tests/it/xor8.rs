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

use cbordata::FromCbor;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::number::NumberScalar;
use databend_storages_common_index::filters::BinaryFuse32Builder;
use databend_storages_common_index::filters::BinaryFuse32Filter;
use databend_storages_common_index::filters::Filter;
use databend_storages_common_index::filters::FilterBuilder;
use databend_storages_common_index::filters::FilterImpl;
use databend_storages_common_index::filters::Xor8Builder;
use databend_storages_common_index::filters::Xor8Filter;
use rand::Rng;
use rand::SeedableRng;
use rand::prelude::random;
use rand::rngs::StdRng;

#[test]
fn test_xor_bitmap_u64() -> anyhow::Result<()> {
    let seed: u64 = random();
    let numbers = 1_000_000;

    let size = 8 * numbers;
    let mut rng = StdRng::seed_from_u64(seed);
    let keys: Vec<u64> = (0..numbers).map(|_| rng.r#gen::<u64>()).collect();

    let mut builder = Xor8Builder::create();
    builder.add_keys(&keys);
    let filter = builder.build()?;

    for key in keys.iter() {
        assert!(filter.contains(key), "key {} not present", key);
    }

    let val = filter.to_bytes()?;
    let (_, n) = Xor8Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());

    // Lock the size.
    assert_eq!(n, 1230069);

    // u64 bitmap enc:1230069, raw:8000000, ratio:0.15375863
    println!(
        "u64 bitmap enc:{}, raw:{}, ratio:{}",
        val.len(),
        size,
        val.len() as f32 / size as f32
    );

    Ok(())
}

#[test]
fn test_xor_bitmap_bool() -> anyhow::Result<()> {
    let seed: u64 = random();
    let numbers = 1_000_000;

    let size = numbers;
    let mut rng = StdRng::seed_from_u64(seed);
    let keys: Vec<bool> = (0..numbers).map(|_| rng.r#gen::<u64>() % 2 == 0).collect();

    let mut builder = Xor8Builder::create();
    builder.add_keys(&keys);
    let filter = builder.build()?;

    for key in keys.iter() {
        assert!(filter.contains(key), "key {} not present", key);
    }

    let val = filter.to_bytes()?;
    let (_, n) = Xor8Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());

    // Lock the size.
    assert_eq!(n, 61);

    // bool bitmap enc:61, raw:1000000, ratio:0.000061
    println!(
        "bool bitmap enc:{}, raw:{}, ratio:{}",
        val.len(),
        size,
        val.len() as f32 / size as f32
    );

    Ok(())
}

#[test]
fn test_xor_bitmap_string() -> anyhow::Result<()> {
    let seed: u64 = random();
    let numbers = 100_000;

    let len = 30;
    let size = 30 * numbers;
    let mut rng = StdRng::seed_from_u64(seed);
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ\
                            abcdefghijklmnopqrstuvwxyz\
                            0123456789)(*&^%$#@!~";

    let keys: Vec<String> = (0..numbers)
        .map(|_| {
            (0..len)
                .map(|_| {
                    let idx = rng.gen_range(0..CHARSET.len());
                    CHARSET[idx] as char
                })
                .collect()
        })
        .collect();

    let mut builder = Xor8Builder::create();
    builder.add_keys(&keys);
    let filter = builder.build()?;

    for key in keys.iter() {
        assert!(filter.contains(key), "key {} not present", key);
    }

    let val = filter.to_bytes()?;
    let (_, n) = Xor8Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());

    // Lock the size.
    assert_eq!(n, 123067);

    // string enc:123067, raw:3000000, ratio:0.041022334
    println!(
        "string enc:{}, raw:{}, ratio:{}",
        val.len(),
        size,
        val.len() as f32 / size as f32
    );

    Ok(())
}

#[test]
fn test_xor_bitmap_duplicate_string() -> anyhow::Result<()> {
    let numbers = 100_000;

    let key = "123456789012345678901234567890";
    let len = key.len();
    let size = len * numbers;

    let keys: Vec<String> = (0..numbers).map(|_| key.to_string()).collect();

    let mut builder = Xor8Builder::create();
    builder.add_keys(&keys);
    let filter = builder.build()?;

    assert!(filter.contains(&keys[0]), "key {} not present", key);

    let val = filter.to_bytes()?;
    let (_, n) = Xor8Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());

    // Lock the size.
    assert_eq!(n, 61);

    // string enc:61, raw:3000000, ratio:0.000020333333
    println!(
        "string enc:{}, raw:{}, ratio:{}",
        val.len(),
        size,
        val.len() as f32 / size as f32
    );

    Ok(())
}

#[test]
fn test_xor_bitmap_data_block() -> anyhow::Result<()> {
    let seed: u64 = random();
    let numbers = 1_000_000;
    let size = 8 * numbers;

    let mut rng = StdRng::seed_from_u64(seed);
    let keys: Vec<i64> = (0..numbers).map(|_| rng.r#gen::<i64>()).collect();

    let mut builder = Xor8Builder::create();
    keys.iter()
        .for_each(|key| builder.add_key(&ScalarRef::Number(NumberScalar::Int64(*key))));
    let filter = builder.build()?;

    for key in keys {
        assert!(
            filter.contains(&ScalarRef::Number(NumberScalar::Int64(key))),
            "key {} is not present",
            key
        );
    }

    let val = filter.to_bytes()?;
    let (_, n) = Xor8Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());

    // data block enc:1230069, raw:8000000, ratio:0.15375863
    // Actually, it not related to datablock, it related to the type of the column
    // Here it same as u64.
    println!(
        "data block(i64) enc:{}, raw:{}, ratio:{}",
        val.len(),
        size,
        val.len() as f32 / size as f32
    );

    Ok(())
}

#[test]
fn test_xor_bitmap_from_digests() -> anyhow::Result<()> {
    let numbers = 1_000_000;

    let size = 8 * numbers;
    let digests: Vec<u64> = (0..numbers).collect();
    let mut builder = Xor8Builder::create();
    builder.add_digests(&digests);
    let filter = builder.build()?;
    for digest in digests.iter() {
        assert!(
            filter.contains_digest(*digest),
            "digests {} not present",
            digest
        );
    }

    let val = filter.to_bytes()?;
    let (_, n) = Xor8Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());

    // Lock the size.
    assert_eq!(n, 1230069);

    // u64 bitmap enc:1230069, raw:8000000, ratio:0.15375863
    println!(
        "u64 bitmap enc:{}, raw:{}, ratio:{}",
        val.len(),
        size,
        val.len() as f32 / size as f32
    );

    Ok(())
}

#[test]
fn test_binary_fuse32_from_duplicate_digests() -> anyhow::Result<()> {
    let digests = vec![7_u64, 7, 13, 13, 29];

    let mut builder = BinaryFuse32Builder::create();
    builder.add_digests(&digests);
    let filter = builder.build()?;

    assert_eq!(filter.len(), Some(3));
    for digest in [7_u64, 13, 29] {
        assert!(
            filter.contains_digest(digest),
            "digest {} not present",
            digest
        );
    }

    let val = filter.to_bytes()?;
    let (decoded, n) = BinaryFuse32Filter::from_bytes(&val)?;
    assert_eq!(n, val.len(), "{} {}", n, val.len());
    assert_eq!(decoded.len(), Some(3));
    assert!(decoded.contains_digest(13));

    Ok(())
}

#[test]
fn test_filter_impl_dispatch_binary_fuse32() -> anyhow::Result<()> {
    let digests = vec![3_u64, 5, 8];
    let mut builder = BinaryFuse32Builder::create();
    builder.add_digests(&digests);
    let filter = builder.build()?;

    let bytes = FilterImpl::BinaryFuse32(filter.clone()).to_bytes()?;
    assert_eq!(bytes[0], b'f');

    let (decoded, n) = FilterImpl::from_bytes(&bytes)?;
    assert_eq!(n, bytes.len());
    match decoded {
        FilterImpl::BinaryFuse32(filter) => {
            assert_eq!(filter.len(), Some(3));
            assert!(filter.contains_digest(5));
        }
        _ => panic!("expected binary fuse32 filter"),
    }

    Ok(())
}

#[test]
fn test_binary_fuse32_decode_unaligned_bytes() -> anyhow::Result<()> {
    let digests = vec![11_u64, 23, 47];
    let mut builder = BinaryFuse32Builder::create();
    builder.add_digests(&digests);
    let filter = builder.build()?;

    let mut bytes = vec![0_u8];
    bytes.extend(filter.to_bytes()?);

    let (decoded, n) = BinaryFuse32Filter::from_bytes(&bytes[1..])?;
    assert_eq!(n, bytes.len() - 1);
    assert_eq!(decoded.len(), Some(3));
    assert!(decoded.contains_digest(23));

    Ok(())
}

/// Digest sets with the sizes, duplicates and value patterns the bloom index builder sees.
fn digest_cases(rng: &mut StdRng) -> Vec<(String, Vec<u64>)> {
    let hash =
        |v: u64| std::hash::BuildHasher::hash_one(&xorfilter::BuildHasherDefault::default(), v);
    let mut cases = vec![];
    for n in [0, 1, 2, 3, 10, 100, 1000, 125_000] {
        cases.push((
            format!("distinct {n}"),
            (0..n).map(|_| rng.r#gen::<u64>()).collect(),
        ));
    }
    for distinct in [1, 10, 1000, 10_000] {
        let digests = (0..125_000)
            .map(|_| hash(rng.gen_range(0..distinct)))
            .collect();
        cases.push((format!("125000 rows of {distinct} values"), digests));
    }
    cases.push(("sequential".to_string(), (0..125_000).collect()));
    cases.push(("extremes".to_string(), vec![
        0,
        u64::MAX,
        0,
        1,
        u64::MAX - 1,
        u64::MAX,
    ]));
    // 2000 distinct digests in sorted runs: the first 1024 rows are distinct, the rest repeat.
    let mut runs: Vec<u64> = (0..125_000).map(|i| hash(i % 2000)).collect();
    runs.sort_unstable();
    cases.push(("sorted runs".to_string(), runs));
    cases
}

fn xorfilter_xor8(digests: &[u64]) -> xorfilter::Xor8 {
    let mut builder = xorfilter::Xor8Builder::<xorfilter::BuildHasherDefault>::new();
    builder.populate_digests(digests.iter());
    builder.build().unwrap()
}

#[test]
fn test_xor8_builder_matches_xorfilter() -> anyhow::Result<()> {
    let seed: u64 = random();
    let mut rng = StdRng::seed_from_u64(seed);
    for (name, digests) in digest_cases(&mut rng) {
        let distinct = digests
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len();
        let mut builder = Xor8Builder::create();
        builder.add_digests(&digests);
        let filter = builder.build()?;
        let expected = xorfilter_xor8(&digests);

        assert!(filter.filter == expected, "{name} (seed {seed})");
        assert_eq!(filter.len(), Some(distinct), "{name} (seed {seed})");
        assert_eq!(filter.len(), expected.len(), "{name} (seed {seed})");

        let bytes = filter.to_bytes()?;
        let expected_filter = Xor8Filter { filter: expected };
        assert_eq!(bytes, expected_filter.to_bytes()?, "{name} (seed {seed})");

        // Each side reads the bytes the other side wrote.
        let (cbor, n) = cbordata::Cbor::decode(&mut bytes.as_slice()).unwrap();
        assert_eq!(n, bytes.len());
        let decoded_by_xorfilter =
            xorfilter::Xor8::<xorfilter::BuildHasherDefault>::from_cbor(cbor).unwrap();
        let (decoded, n) = Xor8Filter::from_bytes(&expected_filter.to_bytes()?)?;
        assert_eq!(n, bytes.len());
        for digest in &digests {
            assert!(
                decoded_by_xorfilter.contains_digest(*digest),
                "{name} {digest} (seed {seed})"
            );
            assert!(
                decoded.contains_digest(*digest),
                "{name} {digest} (seed {seed})"
            );
        }
    }
    Ok(())
}

#[test]
fn test_xor8_builder_keys_match_xorfilter() -> anyhow::Result<()> {
    let seed: u64 = random();
    let mut rng = StdRng::seed_from_u64(seed);
    let numbers: Vec<i64> = (0..5000).map(|_| rng.gen_range(-100..100_000)).collect();
    let strings: Vec<String> = numbers.iter().map(|n| format!("key-{n}")).collect();

    let mut builder = Xor8Builder::create();
    builder.add_keys(&numbers);
    builder.add_key(&strings[0]);
    builder.add_keys(&strings);
    builder.add_digest(7);
    builder.add_digests(&[7, 8]);
    let filter = builder.build()?;

    let mut expected = xorfilter::Xor8Builder::<xorfilter::BuildHasherDefault>::new();
    expected.populate(&numbers);
    expected.insert(&strings[0]);
    expected.populate(&strings);
    expected.populate_digests(&[7, 7, 8]);
    let expected = expected.build().unwrap();

    assert!(filter.filter == expected, "seed {seed}");
    for n in &numbers {
        assert!(filter.contains(n), "{n} (seed {seed})");
    }
    for s in &strings {
        assert!(filter.contains(s), "{s} (seed {seed})");
    }
    Ok(())
}

#[test]
fn test_xor8_false_positive_rate() -> anyhow::Result<()> {
    let seed: u64 = random();
    let mut rng = StdRng::seed_from_u64(seed);
    let digests: Vec<u64> = (0..125_000).map(|_| rng.r#gen::<u64>()).collect();
    let mut builder = Xor8Builder::create();
    builder.add_digests(&digests);
    let filter = builder.build()?;

    let probes = 1_000_000;
    let false_positives = (0..probes)
        .filter(|_| filter.contains_digest(rng.r#gen::<u64>()))
        .count();
    // An 8-bit fingerprint gives about 1 / 256 = 0.39%.
    assert!(
        false_positives * 200 <= probes,
        "{false_positives} false positives in {probes} probes (seed {seed})"
    );
    Ok(())
}

#[test]
fn test_binary_fuse32_builder_distinct_digests() -> anyhow::Result<()> {
    let seed: u64 = random();
    let mut rng = StdRng::seed_from_u64(seed);
    for (name, digests) in digest_cases(&mut rng) {
        if digests.is_empty() {
            continue;
        }
        let distinct = digests
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len();
        let mut builder = BinaryFuse32Builder::create();
        let (head, tail) = digests.split_at(digests.len() / 3);
        builder.add_digests(head);
        builder.add_digests(tail);
        let filter = builder.build()?;
        assert_eq!(filter.len(), Some(distinct), "{name} (seed {seed})");
        for digest in &digests {
            assert!(
                filter.contains_digest(*digest),
                "{name} {digest} (seed {seed})"
            );
        }
    }
    Ok(())
}
