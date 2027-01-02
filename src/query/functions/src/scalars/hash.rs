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
use std::sync::Arc;

use databend_common_expression::Column;
use databend_common_expression::EvalContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarFunction;
use databend_common_expression::ScalarFunctionDomain;
use databend_common_expression::Value;
use databend_common_expression::try_vectorize_with_row_builder_1_arg;
use databend_common_expression::try_vectorize_with_row_builder_2_arg;
use databend_common_expression::types::ALL_INTEGER_TYPES;
use databend_common_expression::types::ALL_NUMBER_CLASSES;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::BitmapType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::GenericType;
use databend_common_expression::types::NumberClass;
use databend_common_expression::types::NumberColumn;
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

#[cold]
#[inline(never)]
fn set_bucket_error_row(ctx: &mut EvalContext, row: usize, msg: &'static str) {
    ctx.set_error(row, msg);
}

#[cold]
#[inline(never)]
fn set_bucket_error_all(ctx: &mut EvalContext, msg: &'static str) {
    ctx.set_all_error(msg);
}

#[cold]
#[inline(never)]
fn set_bucket_error_rows(ctx: &mut EvalContext, len: usize, msg: &'static str) {
    for row in 0..len {
        ctx.set_error(row, msg);
    }
}

#[inline]
fn validate_buckets(buckets: u64) -> Result<u64, &'static str> {
    if u32::try_from(buckets).is_err() {
        return Err("bucket count must be between 1 and 4294967295");
    }
    if buckets == 0 {
        return Err("bucket count must be greater than zero");
    }
    Ok(buckets)
}

#[derive(Clone, Copy)]
struct FusedBucketEval {
    eval_fn: fn(&Value<AnyType>, &Value<AnyType>, &mut EvalContext) -> Value<AnyType>,
}

impl ScalarFunction for FusedBucketEval {
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
        (self.eval_fn)(&args[0], &args[1], ctx)
    }
}

fn eval_bucket_with<T: ArgType>(
    buckets_arg: &Value<AnyType>,
    val_arg: &Value<AnyType>,
    ctx: &mut EvalContext,
    mut hash_val: impl FnMut(T::ScalarRef<'_>) -> u64,
) -> Value<AnyType> {
    match (buckets_arg, val_arg) {
        (Value::Scalar(b), Value::Scalar(v)) => {
            let buckets = NumberType::<u64>::try_downcast_scalar(&b.as_ref()).unwrap();
            let v_ref = v.as_ref();
            let val = T::try_downcast_scalar(&v_ref).unwrap();
            match validate_buckets(buckets) {
                Ok(buckets) => Value::Scalar(Scalar::Number(NumberScalar::UInt32(
                    (hash_val(val) % buckets) as u32,
                ))),
                Err(msg) => {
                    set_bucket_error_all(ctx, msg);
                    Value::Scalar(Scalar::Number(NumberScalar::UInt32(0)))
                }
            }
        }
        (Value::Scalar(b), Value::Column(v)) => {
            let buckets = NumberType::<u64>::try_downcast_scalar(&b.as_ref()).unwrap();
            let col = T::try_downcast_column(v).unwrap();
            let len = v.len();
            match validate_buckets(buckets) {
                Ok(buckets) => {
                    let mut out = Vec::with_capacity(len);
                    for val in T::iter_column(&col) {
                        out.push((hash_val(val) % buckets) as u32);
                    }
                    Value::Column(NumberType::<u32>::upcast_column(out.into()))
                }
                Err(msg) => {
                    set_bucket_error_rows(ctx, len, msg);
                    Value::Column(NumberType::<u32>::upcast_column(vec![0u32; len].into()))
                }
            }
        }
        (Value::Column(b), Value::Scalar(v)) => {
            let b_col = NumberType::<u64>::try_downcast_column(b).unwrap();
            let v_ref = v.as_ref();
            let val = T::try_downcast_scalar(&v_ref).unwrap();
            let h = hash_val(val);
            let mut out = Vec::with_capacity(b_col.len());
            for (row, &buckets) in b_col.iter().enumerate() {
                match validate_buckets(buckets) {
                    Ok(buckets) => out.push((h % buckets) as u32),
                    Err(msg) => {
                        out.push(0);
                        set_bucket_error_row(ctx, row, msg);
                    }
                }
            }
            Value::Column(NumberType::<u32>::upcast_column(out.into()))
        }
        (Value::Column(b), Value::Column(v)) => {
            let b_col = NumberType::<u64>::try_downcast_column(b).unwrap();
            let col = T::try_downcast_column(v).unwrap();
            let mut out = Vec::with_capacity(b_col.len());
            for (row, (&buckets, val)) in b_col.iter().zip(T::iter_column(&col)).enumerate() {
                match validate_buckets(buckets) {
                    Ok(buckets) => out.push((hash_val(val) % buckets) as u32),
                    Err(msg) => {
                        out.push(0);
                        set_bucket_error_row(ctx, row, msg);
                    }
                }
            }
            Value::Column(NumberType::<u32>::upcast_column(out.into()))
        }
    }
}

fn eval_bucket_string(
    b: &Value<AnyType>,
    v: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    eval_bucket_with::<StringType>(b, v, ctx, |s| bucket_hash_v1(s.as_bytes()))
}

fn eval_bucket_date(
    b: &Value<AnyType>,
    v: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    eval_bucket_with::<DateType>(b, v, ctx, |v| bucket_hash_v1(&v.to_le_bytes()))
}

fn eval_bucket_timestamp(
    b: &Value<AnyType>,
    v: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    eval_bucket_with::<TimestampType>(b, v, ctx, |v| bucket_hash_v1(&v.to_le_bytes()))
}

fn eval_bucket_int<N>(
    b: &Value<AnyType>,
    v: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType>
where
    N: databend_common_expression::types::Number,
    for<'a> NumberType<N>: ArgType<ScalarRef<'a> = N>,
    N: BucketLeBytes,
{
    eval_bucket_with::<NumberType<N>>(b, v, ctx, |v| v.bucket_hash())
}

trait BucketLeBytes: Copy {
    fn bucket_hash(self) -> u64;
}

macro_rules! impl_bucket_le_bytes {
    ($($t:ty),*) => {
        $(
            impl BucketLeBytes for $t {
                #[inline]
                fn bucket_hash(self) -> u64 {
                    bucket_hash_v1(&self.to_le_bytes())
                }
            }
        )*
    };
}
impl_bucket_le_bytes!(u8, u16, u32, u64, i8, i16, i32, i64);

fn register_bucket_erased(
    registry: &mut FunctionRegistry,
    val_type: DataType,
    may_throw: &Arc<dyn ScalarFunctionDomain>,
    eval_fn: fn(&Value<AnyType>, &Value<AnyType>, &mut EvalContext) -> Value<AnyType>,
) {
    let eval = FusedBucketEval { eval_fn };
    registry
        .scalar_builder("bucket")
        .erased_passthrough_nullable(
            vec![DataType::Number(NumberDataType::UInt64), val_type],
            DataType::Number(NumberDataType::UInt32),
            Arc::clone(may_throw),
            Box::new(eval),
            Box::new(eval),
        )
        .register();
}

fn register_bucket(registry: &mut FunctionRegistry) {
    let may_throw: Arc<dyn ScalarFunctionDomain> = Arc::new(FunctionDomain::<AnyType>::MayThrow);
    register_bucket_erased(registry, DataType::String, &may_throw, eval_bucket_string);
    register_bucket_erased(registry, DataType::Date, &may_throw, eval_bucket_date);
    register_bucket_erased(
        registry,
        DataType::Timestamp,
        &may_throw,
        eval_bucket_timestamp,
    );
    for num_type in ALL_INTEGER_TYPES {
        with_integer_mapped_type!(|NUM_TYPE| match num_type {
            NumberDataType::NUM_TYPE => {
                register_bucket_erased(
                    registry,
                    DataType::Number(*num_type),
                    &may_throw,
                    eval_bucket_int::<NUM_TYPE>,
                );
            }
            _ => unreachable!(),
        });
    }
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

#[derive(Clone, Copy)]
struct FusedHash1ArgEval {
    eval_fn: fn(&Value<AnyType>) -> Value<AnyType>,
}

impl ScalarFunction for FusedHash1ArgEval {
    fn eval(&self, args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        (self.eval_fn)(&args[0])
    }
}

fn eval_siphash64<T: ArgType>(arg: &Value<AnyType>) -> Value<AnyType>
where for<'a> T::ScalarRef<'a>: DFHash {
    match arg {
        Value::Scalar(s) => {
            let s_ref = s.as_ref();
            let v = T::try_downcast_scalar(&s_ref).unwrap();
            Value::Scalar(Scalar::Number(NumberScalar::UInt64(siphash64(&v))))
        }
        Value::Column(c) => {
            let col = T::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(c.len());
            for v in T::iter_column(&col) {
                out.push(siphash64(&v));
            }
            Value::Column(NumberType::<u64>::upcast_column(out.into()))
        }
    }
}

fn eval_xxhash64<T: ArgType>(arg: &Value<AnyType>) -> Value<AnyType>
where for<'a> T::ScalarRef<'a>: DFHash {
    match arg {
        Value::Scalar(s) => {
            let s_ref = s.as_ref();
            let v = T::try_downcast_scalar(&s_ref).unwrap();
            let mut hasher = XxHash64::default();
            DFHash::hash(&v, &mut hasher);
            Value::Scalar(Scalar::Number(NumberScalar::UInt64(hasher.finish())))
        }
        Value::Column(c) => {
            let col = T::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(c.len());
            for v in T::iter_column(&col) {
                let mut hasher = XxHash64::default();
                DFHash::hash(&v, &mut hasher);
                out.push(hasher.finish());
            }
            Value::Column(NumberType::<u64>::upcast_column(out.into()))
        }
    }
}

fn eval_xxhash32<T: ArgType>(arg: &Value<AnyType>) -> Value<AnyType>
where for<'a> T::ScalarRef<'a>: DFHash {
    match arg {
        Value::Scalar(s) => {
            let s_ref = s.as_ref();
            let v = T::try_downcast_scalar(&s_ref).unwrap();
            let mut hasher = XxHash32::default();
            DFHash::hash(&v, &mut hasher);
            Value::Scalar(Scalar::Number(NumberScalar::UInt32(
                hasher.finish().try_into().unwrap(),
            )))
        }
        Value::Column(c) => {
            let col = T::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(c.len());
            for v in T::iter_column(&col) {
                let mut hasher = XxHash32::default();
                DFHash::hash(&v, &mut hasher);
                out.push(hasher.finish().try_into().unwrap());
            }
            Value::Column(NumberType::<u32>::upcast_column(out.into()))
        }
    }
}

#[inline]
fn number_scalar_to_seed_u64(scalar: &Scalar) -> u64 {
    let Scalar::Number(num) = scalar else {
        unreachable!("city64withseed expects numeric seed scalar, got {scalar:?}")
    };
    match *num {
        NumberScalar::UInt8(v) => v as u64,
        NumberScalar::UInt16(v) => v as u64,
        NumberScalar::UInt32(v) => v as u64,
        NumberScalar::UInt64(v) => v,
        NumberScalar::Int8(v) => v as u64,
        NumberScalar::Int16(v) => v as u64,
        NumberScalar::Int32(v) => v as u64,
        NumberScalar::Int64(v) => v as u64,
        NumberScalar::Float32(v) => v.0 as u64,
        NumberScalar::Float64(v) => v.0 as u64,
    }
}

const SEED_CHUNK_LEN: usize = 1024;

#[inline]
fn fill_seed_u64_chunk<'a>(
    col: &'a Column,
    start: usize,
    len: usize,
    buf: &'a mut [u64; SEED_CHUNK_LEN],
) -> &'a [u64] {
    let end = start + len;
    let Column::Number(num) = col else {
        unreachable!(
            "city64withseed expects numeric seed column, got {}",
            col.data_type()
        )
    };
    match num {
        NumberColumn::UInt64(b) => &b.as_slice()[start..end],
        NumberColumn::UInt32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::UInt16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::UInt8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::Int64(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::Int32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::Int16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::Int8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::Float32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.0 as u64;
            }
            &buf[..len]
        }
        NumberColumn::Float64(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.0 as u64;
            }
            &buf[..len]
        }
    }
}

#[derive(Clone, Copy)]
struct FusedCity64WithSeedEval {
    eval_fn: fn(&Value<AnyType>, &Value<AnyType>) -> Value<AnyType>,
}

impl ScalarFunction for FusedCity64WithSeedEval {
    fn eval(&self, args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        (self.eval_fn)(&args[0], &args[1])
    }
}

fn eval_city64_with_seed<T: ArgType>(
    val_arg: &Value<AnyType>,
    seed_arg: &Value<AnyType>,
) -> Value<AnyType>
where
    for<'a> T::ScalarRef<'a>: DFHash,
{
    match (val_arg, seed_arg) {
        (Value::Scalar(v), Value::Scalar(s)) => {
            let v_ref = v.as_ref();
            let val = T::try_downcast_scalar(&v_ref).unwrap();
            let mut hasher = CityHasher64::with_seed(number_scalar_to_seed_u64(s));
            DFHash::hash(&val, &mut hasher);
            Value::Scalar(Scalar::Number(NumberScalar::UInt64(hasher.finish())))
        }
        (Value::Column(v), Value::Scalar(s)) => {
            let col = T::try_downcast_column(v).unwrap();
            let seed = number_scalar_to_seed_u64(s);
            let mut out = Vec::with_capacity(v.len());
            for val in T::iter_column(&col) {
                let mut hasher = CityHasher64::with_seed(seed);
                DFHash::hash(&val, &mut hasher);
                out.push(hasher.finish());
            }
            Value::Column(NumberType::<u64>::upcast_column(out.into()))
        }
        (Value::Scalar(v), Value::Column(s)) => {
            let v_ref = v.as_ref();
            let val = T::try_downcast_scalar(&v_ref).unwrap();
            let num_rows = s.len();
            let mut out = Vec::with_capacity(num_rows);
            let mut buf = [0u64; SEED_CHUNK_LEN];
            let mut start = 0;
            while start < num_rows {
                let len = (num_rows - start).min(SEED_CHUNK_LEN);
                let seeds = fill_seed_u64_chunk(s, start, len, &mut buf);
                for &seed in seeds {
                    let mut hasher = CityHasher64::with_seed(seed);
                    DFHash::hash(&val, &mut hasher);
                    out.push(hasher.finish());
                }
                start += len;
            }
            Value::Column(NumberType::<u64>::upcast_column(out.into()))
        }
        (Value::Column(v), Value::Column(s)) => {
            let col = T::try_downcast_column(v).unwrap();
            let num_rows = v.len();
            let mut out = Vec::with_capacity(num_rows);
            let mut iter = T::iter_column(&col);
            let mut buf = [0u64; SEED_CHUNK_LEN];
            let mut start = 0;
            while start < num_rows {
                let len = (num_rows - start).min(SEED_CHUNK_LEN);
                let seeds = fill_seed_u64_chunk(s, start, len, &mut buf);
                for (&seed, val) in seeds.iter().zip(iter.by_ref()) {
                    let mut hasher = CityHasher64::with_seed(seed);
                    DFHash::hash(&val, &mut hasher);
                    out.push(hasher.finish());
                }
                start += len;
            }
            Value::Column(NumberType::<u64>::upcast_column(out.into()))
        }
    }
}

fn register_simple_domain_type_hash_erased(
    registry: &mut FunctionRegistry,
    arg_type: DataType,
    sip64_fn: fn(&Value<AnyType>) -> Value<AnyType>,
    xx64_fn: fn(&Value<AnyType>) -> Value<AnyType>,
    xx32_fn: fn(&Value<AnyType>) -> Value<AnyType>,
    city64_fn: fn(&Value<AnyType>, &Value<AnyType>) -> Value<AnyType>,
) {
    let full_domain: Arc<dyn ScalarFunctionDomain> = Arc::new(FunctionDomain::<AnyType>::Full);
    let u64_ty = DataType::Number(NumberDataType::UInt64);
    let u32_ty = DataType::Number(NumberDataType::UInt32);

    let sip_eval = FusedHash1ArgEval { eval_fn: sip64_fn };
    registry
        .scalar_builder("siphash64")
        .erased_passthrough_nullable(
            vec![arg_type.clone()],
            u64_ty.clone(),
            Arc::clone(&full_domain),
            Box::new(sip_eval),
            Box::new(sip_eval),
        )
        .register();

    let xx64_eval = FusedHash1ArgEval { eval_fn: xx64_fn };
    registry
        .scalar_builder("xxhash64")
        .erased_passthrough_nullable(
            vec![arg_type.clone()],
            u64_ty.clone(),
            Arc::clone(&full_domain),
            Box::new(xx64_eval),
            Box::new(xx64_eval),
        )
        .register();

    let xx32_eval = FusedHash1ArgEval { eval_fn: xx32_fn };
    registry
        .scalar_builder("xxhash32")
        .erased_passthrough_nullable(
            vec![arg_type.clone()],
            u32_ty,
            Arc::clone(&full_domain),
            Box::new(xx32_eval),
            Box::new(xx32_eval),
        )
        .register();

    let city_eval = FusedCity64WithSeedEval { eval_fn: city64_fn };
    for &seed_ty in ALL_INTEGER_TYPES
        .iter()
        .chain(&[NumberDataType::Float32, NumberDataType::Float64])
    {
        registry
            .scalar_builder("city64withseed")
            .erased_passthrough_nullable(
                vec![arg_type.clone(), DataType::Number(seed_ty)],
                u64_ty.clone(),
                Arc::clone(&full_domain),
                Box::new(city_eval),
                Box::new(city_eval),
            )
            .register();
    }
}

fn register_simple_domain_type_hash<T: ArgType>(registry: &mut FunctionRegistry)
where for<'a> T::ScalarRef<'a>: DFHash {
    register_simple_domain_type_hash_erased(
        registry,
        T::data_type(),
        eval_siphash64::<T>,
        eval_xxhash64::<T>,
        eval_xxhash32::<T>,
        eval_city64_with_seed::<T>,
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
