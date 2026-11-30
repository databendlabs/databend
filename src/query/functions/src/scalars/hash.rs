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

use std::hash::Hash;
use std::hash::Hasher;

use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Scalar;
use databend_common_expression::try_vectorize_with_builder_2_arg;
use databend_common_expression::try_vectorize_with_row_builder_1_arg;
use databend_common_expression::try_vectorize_with_row_builder_2_arg;
use databend_common_expression::types::ALL_INTEGER_TYPES;
use databend_common_expression::types::ALL_NUMBER_CLASSES;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BitmapType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::GenericType;
use databend_common_expression::types::NumberClass;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::F32;
use databend_common_expression::types::number::F64;
use databend_common_expression::types::number::NumberScalar;
use databend_common_expression::vectorize_with_builder_1_arg;
use databend_common_expression::vectorize_with_builder_2_arg;
use databend_common_expression::with_integer_mapped_type;
use databend_common_expression::with_number_mapped_type;
use databend_functions_scalar_decimal::HashFunction;
use databend_functions_scalar_decimal::HashFunctionWithSeed;
use databend_functions_scalar_decimal::register_decimal_hash;
use databend_functions_scalar_decimal::register_decimal_hash_with_seed;
use md5::Digest;
use md5::Md5 as Md5Hasher;
use naive_cityhash::cityhash64_with_seed;
use num_traits::AsPrimitive;
use siphasher::sip::SipHasher13;
use twox_hash::XxHash32;
use twox_hash::XxHash64;

pub fn register(registry: &mut FunctionRegistry) {
    registry.register_aliases("siphash64", &["siphash"]);
    registry.register_aliases("sha", &["sha1"]);

    register_simple_domain_type_hash::<VariantType>(registry);
    register_simple_domain_type_hash::<StringType>(registry);
    register_simple_domain_type_hash::<DateType>(registry);
    register_simple_domain_type_hash::<TimestampType>(registry);
    register_simple_domain_type_hash::<BooleanType>(registry);
    register_simple_domain_type_hash::<BitmapType>(registry);

    for ty in ALL_NUMBER_CLASSES {
        with_number_mapped_type!(|NUM_TYPE| match ty {
            NumberClass::NUM_TYPE => {
                register_simple_domain_type_hash::<NumberType<NUM_TYPE>>(registry);
            }
            NumberClass::Decimal128 => {
                struct Siphash64;
                impl HashFunction for Siphash64 {
                    type Hasher = SipHasher13;
                    fn name() -> &'static str {
                        "siphash64"
                    }
                }
                register_decimal_hash::<Siphash64>(registry);

                struct XxHash64Func;
                impl HashFunction for XxHash64Func {
                    type Hasher = XxHash64;
                    fn name() -> &'static str {
                        "xxhash64"
                    }
                }
                register_decimal_hash::<XxHash64Func>(registry);

                struct XxHash32Func;
                impl HashFunction for XxHash32Func {
                    type Hasher = XxHash32;
                    const IS_HASH_32: bool = true;
                    fn name() -> &'static str {
                        "xxhash32"
                    }
                }

                register_decimal_hash::<XxHash32Func>(registry);
                register_decimal_hash_with_seed::<CityHasher64>(registry);
            }
            NumberClass::Decimal256 => {}
        });
    }

    register_bucket(registry);

    // Could be used in exchange
    registry
        .scalar_builder("siphash64")
        .function()
        .typed_1_arg::<GenericType<0>, NumberType<u64>>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::Full)
        .vectorized(vectorize_with_builder_1_arg::<
            GenericType<0>,
            NumberType<u64>,
        >(|val, output, _| {
            output.push(siphash64(&val.to_owned()));
        }))
        .register();

    registry
        .scalar_builder("md5")
        .function()
        .typed_1_arg::<StringType, StringType>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_row_builder_1_arg::<
            StringType,
            StringType,
            _,
        >(
            PartialEvalPolicy::EvaluateAll,
            |val, output, _| {
                output.row_buffer.resize(32, 0);
                hex::encode_to_slice(Md5Hasher::digest(val), &mut output.row_buffer)
            },
        ))
        .register();

    registry
        .scalar_builder("sha")
        .function()
        .typed_1_arg::<StringType, StringType>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_row_builder_1_arg::<
            StringType,
            StringType,
            _,
        >(
            PartialEvalPolicy::EvaluateAll,
            |val, output, _| {
                output.row_buffer.resize(40, 0);
                let mut m = ::sha1::Sha1::new();
                sha1::digest::Update::update(&mut m, val.as_bytes());

                hex::encode_to_slice(m.finalize(), &mut output.row_buffer)
            },
        ))
        .register();

    registry
        .scalar_builder("blake3")
        .function()
        .typed_1_arg::<StringType, StringType>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_row_builder_1_arg::<
            StringType,
            StringType,
            _,
        >(
            PartialEvalPolicy::EvaluateAll,
            |val, output, _| {
                output.row_buffer.resize(64, 0);
                hex::encode_to_slice(
                    blake3::hash(val.as_bytes()).as_bytes(),
                    &mut output.row_buffer,
                )
            },
        ))
        .register();

    registry.register_passthrough_nullable_2_arg::<StringType, NumberType<u64>, StringType, _, _>(
        "sha2",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<StringType, NumberType<u64>, StringType, _>(
            PartialEvalPolicy::EvaluateAll,
            |val, l, output, _| {
                let l: u64 = l.as_();
                let res = match l {
                    224 => {
                        let mut h = sha2::Sha224::new();
                        sha2::digest::Update::update(&mut h, val.as_bytes());
                        format!("{:x}", h.finalize())
                    }
                    256 | 0 => {
                        let mut h = sha2::Sha256::new();
                        sha2::digest::Update::update(&mut h, val.as_bytes());
                        format!("{:x}", h.finalize())
                    }
                    384 => {
                        let mut h = sha2::Sha384::new();
                        sha2::digest::Update::update(&mut h, val.as_bytes());
                        format!("{:x}", h.finalize())
                    }
                    512 => {
                        let mut h = sha2::Sha512::new();
                        sha2::digest::Update::update(&mut h, val.as_bytes());
                        format!("{:x}", h.finalize())
                    }
                    v => {
                        return Err(format!(
                            "Expected [0, 224, 256, 384, 512] as sha2 encode options, but got {}",
                            v
                        ));
                    }
                };
                output.put_str(&res);
                Ok(())
            },
        ),
    );
}

fn register_bucket(registry: &mut FunctionRegistry) {
    registry
        .register_passthrough_nullable_2_arg::<NumberType<u64>, StringType, NumberType<u32>, _, _>(
            "bucket",
            |_, _, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_2_arg::<NumberType<u64>, StringType, NumberType<u32>, _>(
                |buckets, value, output, _| {
                    let result = bucket(buckets, value.as_bytes());
                    output.push(*result.as_ref().unwrap_or(&0));
                    result.map(|_| ())
                },
            ),
        );
    registry
        .register_passthrough_nullable_2_arg::<NumberType<u64>, DateType, NumberType<u32>, _, _>(
            "bucket",
            |_, _, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_2_arg::<NumberType<u64>, DateType, NumberType<u32>, _>(
                |buckets, value, output, _| {
                    let result = bucket(buckets, &value.to_le_bytes());
                    output.push(*result.as_ref().unwrap_or(&0));
                    result.map(|_| ())
                },
            ),
        );
    registry.register_passthrough_nullable_2_arg::<
        NumberType<u64>,
        TimestampType,
        NumberType<u32>,
        _,
        _,
    >(
        "bucket",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg::<NumberType<u64>, TimestampType, NumberType<u32>, _>(
            |buckets, value, output, _| {
                let result = bucket(buckets, &value.to_le_bytes());
                output.push(*result.as_ref().unwrap_or(&0));
                result.map(|_| ())
            },
        ),
    );
    for num_type in ALL_INTEGER_TYPES {
        with_integer_mapped_type!(|NUM_TYPE| match num_type {
            NumberDataType::NUM_TYPE => {
                registry.register_passthrough_nullable_2_arg::<
                    NumberType<u64>,
                    NumberType<NUM_TYPE>,
                    NumberType<u32>,
                    _,
                    _,
                >(
                    "bucket",
                    |_, _, _| FunctionDomain::MayThrow,
                    try_vectorize_with_builder_2_arg::<
                        NumberType<u64>,
                        NumberType<NUM_TYPE>,
                        NumberType<u32>,
                        _,
                    >(|buckets, value, output, _| {
                        let result = bucket(buckets, &value.to_le_bytes());
                        output.push(*result.as_ref().unwrap_or(&0));
                        result.map(|_| ())
                    }),
                );
            }
            _ => unreachable!(),
        });
    }
}

fn bucket(buckets: u64, value: &[u8]) -> Result<u32, &'static str> {
    let Ok(buckets) = u32::try_from(buckets) else {
        return Err("bucket count must be between 1 and 4294967295");
    };
    if buckets == 0 {
        return Err("bucket count must be greater than zero");
    }

    Ok((bucket_hash_v1(value) % buckets as u64) as u32)
}

fn bucket_hash_v1(value: &[u8]) -> u64 {
    // bucket() values are persisted in partition metadata. Keep this byte-level
    // encoding stable; incompatible changes require a new bucket hash version.
    let mut hasher = SipHasher13::new_with_keys(0, 0);
    hasher.write(value);
    hasher.finish()
}

fn siphash64<T: DFHash + ?Sized>(value: &T) -> u64 {
    // Keep SQL hash results independent of Rust's unspecified DefaultHasher.
    let mut hasher = SipHasher13::new_with_keys(0, 0);
    DFHash::hash(value, &mut hasher);
    hasher.finish()
}

fn register_simple_domain_type_hash<T: ArgType>(registry: &mut FunctionRegistry)
where for<'a> T::ScalarRef<'a>: DFHash {
    registry
        .scalar_builder("siphash64")
        .function()
        .typed_1_arg::<T, NumberType<u64>>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::Full)
        .vectorized(vectorize_with_builder_1_arg::<T, NumberType<u64>>(
            |val, output, _| {
                output.push(siphash64(&val));
            },
        ))
        .register();

    registry
        .scalar_builder("xxhash64")
        .function()
        .typed_1_arg::<T, NumberType<u64>>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::Full)
        .vectorized(vectorize_with_builder_1_arg::<T, NumberType<u64>>(
            |val, output, _| {
                let mut hasher = XxHash64::default();
                DFHash::hash(&val, &mut hasher);
                output.push(hasher.finish());
            },
        ))
        .register();

    registry
        .scalar_builder("xxhash32")
        .function()
        .typed_1_arg::<T, NumberType<u32>>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::Full)
        .vectorized(vectorize_with_builder_1_arg::<T, NumberType<u32>>(
            |val, output, _| {
                let mut hasher = XxHash32::default();
                DFHash::hash(&val, &mut hasher);
                output.push(hasher.finish().try_into().unwrap());
            },
        ))
        .register();

    #[allow(clippy::unnecessary_cast)]
    for num_type in ALL_INTEGER_TYPES {
        with_integer_mapped_type!(|NUM_TYPE| match num_type {
            NumberDataType::NUM_TYPE => {
                registry
                        .register_passthrough_nullable_2_arg::<T, NumberType<NUM_TYPE>, NumberType<u64>, _, _>(
                            "city64withseed",
                                    |_, _, _| FunctionDomain::Full,
                            vectorize_with_builder_2_arg::<T, NumberType<NUM_TYPE>, NumberType<u64>>(
                                |val, l, output, _| {
                                    let mut hasher = CityHasher64::with_seed(l as u64);
                                    DFHash::hash(&val, &mut hasher);
                                    output.push(hasher.finish());
                                },
                            ),
                        );
            }
            _ => unreachable!(),
        });
    }

    registry.register_passthrough_nullable_2_arg::<T, NumberType<F32>, NumberType<u64>, _, _>(
        "city64withseed",
        |_, _, _| FunctionDomain::Full,
        vectorize_with_builder_2_arg::<T, NumberType<F32>, NumberType<u64>>(|val, l, output, _| {
            let mut hasher = CityHasher64::with_seed(l.0 as u64);
            DFHash::hash(&val, &mut hasher);
            output.push(hasher.finish());
        }),
    );

    registry.register_passthrough_nullable_2_arg::<T, NumberType<F64>, NumberType<u64>, _, _>(
        "city64withseed",
        |_, _, _| FunctionDomain::Full,
        vectorize_with_builder_2_arg::<T, NumberType<F64>, NumberType<u64>>(|val, l, output, _| {
            let mut hasher = CityHasher64::with_seed(l.0 as u64);
            DFHash::hash(&val, &mut hasher);
            output.push(hasher.finish());
        }),
    );
}

pub struct CityHasher64 {
    seed: u64,
    value: u64,
}

impl HashFunctionWithSeed for CityHasher64 {
    fn name() -> &'static str {
        "city64withseed"
    }

    fn with_seed(seed: u64) -> Self {
        CityHasher64::with_seed(seed)
    }
}

impl CityHasher64 {
    pub fn with_seed(s: u64) -> Self {
        Self { seed: s, value: 0 }
    }
}

impl Hasher for CityHasher64 {
    fn finish(&self) -> u64 {
        self.value
    }

    fn write(&mut self, bytes: &[u8]) {
        self.value = cityhash64_with_seed(bytes, self.seed);
    }
}

pub trait DFHash {
    fn hash<H: Hasher>(&self, state: &mut H);
}

macro_rules! integer_impl {
    ([], $( { $S: ident} ),*) => {
        $(
            impl DFHash for $S {
                #[inline]
                fn hash<H: Hasher>(&self, state: &mut H) {
                    Hash::hash(self, state);
                }
            }
        )*
    }
}

#[macro_export]
macro_rules! for_all_integer_types{
    ($macro:tt $(, $x:tt)*) => {
        $macro! {
            [$($x),*],
            { i8 },
            { i16 },
            { i32 },
            { i64 },
            { u8 },
            { u16 },
            { u32 },
            { u64 },
            { i128 }
        }
    };
}

for_all_integer_types! { integer_impl }

impl DFHash for i256 {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        Hash::hash(self.0.0.as_slice(), state);
    }
}

impl DFHash for F32 {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        let u = self.canonicalize().to_bits();
        Hash::hash(&u, state);
    }
}

impl DFHash for F64 {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        let u = self.canonicalize().to_bits();
        Hash::hash(&u, state);
    }
}

impl DFHash for &[u8] {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        Hash::hash_slice(self, state);
    }
}

impl DFHash for &str {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        Hash::hash_slice(self.as_bytes(), state);
    }
}

impl DFHash for [u8] {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        Hash::hash_slice(self, state);
    }
}

impl DFHash for str {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        Hash::hash_slice(self.as_bytes(), state);
    }
}

impl DFHash for bool {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        Hash::hash(self, state);
    }
}

impl DFHash for Scalar {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Scalar::Boolean(v) => DFHash::hash(v, state),
            Scalar::Number(t) => with_number_mapped_type!(|NUM_TYPE| match t {
                NumberScalar::NUM_TYPE(v) => {
                    DFHash::hash(v, state);
                }
            }),
            Scalar::Binary(vals) | Scalar::Variant(vals) => {
                DFHash::hash(vals.as_slice(), state);
            }
            Scalar::String(vals) => {
                DFHash::hash(vals.as_str(), state);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::bucket_hash_v1;

    #[test]
    fn test_bucket_hash_v1_vectors() {
        // Empty and non-ASCII UTF-8 strings.
        assert_eq!(bucket_hash_v1(b""), 15130871412783076140);
        assert_eq!(bucket_hash_v1("ß😀山".as_bytes()), 1354619631122873228);

        // Signed integer bounds.
        assert_eq!(
            bucket_hash_v1(&i64::MIN.to_le_bytes()),
            17224059632725561478
        );
        assert_eq!(
            bucket_hash_v1(&i64::MAX.to_le_bytes()),
            18405982038362582983
        );

        // Date and timestamp bounds encoded as their physical i32/i64 values.
        assert_eq!(
            bucket_hash_v1(&(-719162_i32).to_le_bytes()),
            4812557028459763710
        );
        assert_eq!(
            bucket_hash_v1(&2932896_i32.to_le_bytes()),
            17155122806027163509
        );
        assert_eq!(
            bucket_hash_v1(&(-62135596800000000_i64).to_le_bytes()),
            13147438665158489210
        );
        assert_eq!(
            bucket_hash_v1(&253402300799999999_i64.to_le_bytes()),
            13643266700336644080
        );
    }
}
