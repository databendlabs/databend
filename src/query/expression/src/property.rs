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

use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use enum_as_inner::EnumAsInner;

use crate::ColumnBuilder;
use crate::ContextDeps;
use crate::FunctionContext;
use crate::Scalar;
use crate::types::AccessType;
use crate::types::AnyType;
use crate::types::ArgType;
use crate::types::BooleanType;
use crate::types::DataType;
use crate::types::DateType;
use crate::types::DecimalDataType;
use crate::types::DecimalType;
use crate::types::IntervalType;
use crate::types::NumberDataType;
use crate::types::NumberType;
use crate::types::StringType;
use crate::types::TimestampType;
use crate::types::boolean::BooleanDomain;
use crate::types::decimal::Decimal;
use crate::types::decimal::DecimalDomain;
use crate::types::decimal::DecimalScalar;
use crate::types::i256;
use crate::types::nullable::NullableDomain;
use crate::types::number::F32;
use crate::types::number::F64;
use crate::types::number::NumberDomain;
use crate::types::number::NumberScalar;
use crate::types::number::SimpleDomain;
use crate::types::string::StringDomain;
use crate::types::timestamp_ntz::TimestampNtzType;
use crate::types::timestamp_tz::TimestampTzType;
use crate::with_decimal_mapped_type;
use crate::with_decimal_type;
use crate::with_number_type;

/// Returns the argument for which a function is monotonically increasing under the given
/// argument domains and function context (e.g. the session time zone). `None` means
/// monotonicity cannot be proven for that range.
pub type MonotonicityCheck = fn(&FunctionContext, &[Domain]) -> Option<usize>;

/// The guarantee shared by all overloads of a function name. This describes repeated
/// evaluation, not whether an optimizer may change the number of calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvaluationStability {
    /// Repeatable with the same argument values and execution settings. A function that depends
    /// on other rows additionally requires the same input order and block boundaries.
    Repeatable,
    /// Repeatable with the same arguments and relevant query context (for example, its start
    /// time). A nonempty set lists the context a cross-query cache must key on; an empty set
    /// means there is no supported cross-query cache key.
    QueryStable(ContextDeps),
    /// No repeatability guarantee for the function name, even with fixed inputs and context.
    Volatile,
}

#[derive(Debug, Clone)]
pub struct FunctionProperty {
    evaluation_stability: EvaluationStability,
    /// The result for a row also depends on the other rows of the input block, e.g. on the
    /// preceding rows. Removing input rows before the function is evaluated can change its
    /// result for the rows that remain, so a filter must not be moved below it.
    pub depends_on_other_rows: bool,
    /// First argument index (`Some(start)`) from which an overload expects scalar (constant)
    /// arguments and may error or change behavior when given a column.
    pub scalar_args_from: Option<usize>,
    /// Pure, row-local scalar functions that may be evaluated once per dictionary entry.
    /// Reducing the number of calls, or evaluating unreferenced entries, must have no side
    /// effects. Errors in unreferenced entries are ignored; referenced errors report
    /// the first error text recorded during dictionary evaluation.
    pub dictionary_eval: bool,
    pub kind: FunctionKind,
    // strictly increasing or strictly decreasing, like y = x + 1
    // y = x ^ 2 is not monotonicity, but it's only monotonicity in [-x, 0] and [0, +x]
    // only works for function with 1-sized arg now
    pub monotonicity: bool,
    // will be monotonicity if arg is one of `monotonicity_by_type`
    pub monotonicity_by_type: Vec<DataType>,
    // Range-sensitive monotonicity for functions with constant or constrained arguments.
    // This is consumed by index pruning and does not change scalar evaluation semantics.
    pub monotonicity_check: Option<MonotonicityCheck>,
}

impl FunctionProperty {
    pub fn dictionary_eval(mut self) -> Self {
        self.dictionary_eval = true;
        self
    }

    pub fn with_evaluation_stability(mut self, stability: EvaluationStability) -> Self {
        self.evaluation_stability = stability;
        self
    }

    pub fn evaluation_stability(&self) -> EvaluationStability {
        self.evaluation_stability
    }

    /// The conservative name-level check. It does not check execution settings or function kind.
    pub fn is_deterministic(&self) -> bool {
        !self.depends_on_other_rows && self.evaluation_stability == EvaluationStability::Repeatable
    }

    /// The function is query-stable. If `deps` is nonempty, matching those dependencies also
    /// permits cross-query reuse.
    pub fn depends_on(self, deps: impl Into<ContextDeps>) -> Self {
        self.with_evaluation_stability(EvaluationStability::QueryStable(deps.into()))
    }

    pub fn context_deps(&self) -> ContextDeps {
        match self.evaluation_stability {
            EvaluationStability::QueryStable(deps) => deps,
            _ => ContextDeps::EMPTY,
        }
    }

    pub fn depends_on_other_rows(mut self) -> Self {
        self.depends_on_other_rows = true;
        self
    }

    pub fn scalar_args_from(mut self, start: usize) -> Self {
        self.scalar_args_from = Some(start);
        self
    }

    pub fn monotonicity(mut self) -> Self {
        self.monotonicity = true;
        self
    }

    pub fn monotonicity_type(mut self, data_type: DataType) -> Self {
        self.monotonicity_by_type.push(data_type);
        self
    }

    pub fn monotonicity_check(mut self, check: MonotonicityCheck) -> Self {
        self.monotonicity_check = Some(check);
        self
    }

    pub fn kind(mut self, kind: FunctionKind) -> Self {
        self.kind = kind;
        self
    }
}

impl Default for FunctionProperty {
    fn default() -> Self {
        FunctionProperty {
            evaluation_stability: EvaluationStability::Repeatable,
            depends_on_other_rows: false,
            scalar_args_from: None,
            dictionary_eval: false,
            monotonicity: false,
            monotonicity_by_type: vec![],
            monotonicity_check: None,
            kind: FunctionKind::Scalar,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    Scalar,
    SRF,
}

/// Describe the behavior of a function to eliminate the runtime
/// evaluation of the function if possible.
#[derive(Debug, Clone, PartialEq, EnumAsInner)]
pub enum FunctionDomain<T: AccessType> {
    /// The function may return error, and the value of a row that does not can be any valid
    /// value the type can represent.
    MayThrow,
    /// The function may return error, and the value of a row that does not is in the domain.
    ///
    /// A call counts it as `MayThrow`: a row that fails is an error, so the call has no domain.
    /// The domain is used by a cast step under `TRY_CAST`, and by `error_to_null`, where a failed
    /// row is NULL. Only the number casts and `to_date(String)` return it. Other functions that
    /// compute a domain but may fail still return `MayThrow`, e.g. the decimal casts; this is
    /// not changed for now.
    MayThrowDomain(T::Domain),
    /// The function must not return error, and the return value can be
    /// any valid value the type can represent.
    ///
    /// The nullable variant of the function is then NULL only where an argument is, so that
    /// `f(x) IS NULL` may fold to FALSE without evaluating `f`. A function that may fail returns
    /// `MayThrow` instead.
    Full,
    /// The function must not return error, and have further information
    /// about the range of the output value.
    Domain(T::Domain),
}

/// The range of the possible values that a scalar or the scalars in a
/// column can take. We can assume the values outside the range are not
/// possible, but we cannot assume the values inside the range must exist.
#[derive(Debug, Clone, PartialEq, EnumAsInner)]
pub enum Domain {
    Number(NumberDomain),
    Decimal(DecimalDomain),
    Boolean(BooleanDomain),
    String(StringDomain),
    Timestamp(SimpleDomain<i64>),
    TimestampTz(SimpleDomain<timestamp_tz>),
    TimestampNtz(SimpleDomain<i64>),
    Date(SimpleDomain<i32>),
    Interval(SimpleDomain<months_days_micros>),
    Nullable(NullableDomain<AnyType>),
    /// `Array(None)` means that the array is empty, thus there is no inner domain information.
    Array(Option<Box<Domain>>),
    /// `Map(None)` means that the map is empty, thus there is no inner domain information.
    Map(Option<Box<Domain>>),
    Tuple(Vec<Domain>),
    /// For certain types, like `Variant`, the domain is useless therefore is not defined.
    Undefined,
}

impl<T: AccessType> FunctionDomain<T> {
    pub fn map<U: AccessType>(self, f: impl Fn(T::Domain) -> U::Domain) -> FunctionDomain<U> {
        match self {
            FunctionDomain::MayThrow => FunctionDomain::MayThrow,
            FunctionDomain::MayThrowDomain(domain) => FunctionDomain::MayThrowDomain(f(domain)),
            FunctionDomain::Full => FunctionDomain::Full,
            FunctionDomain::Domain(domain) => FunctionDomain::Domain(f(domain)),
        }
    }
}

impl<T: ArgType> FunctionDomain<T> {
    /// Return the range of the output value.
    ///
    /// Return `None` if the function may return error.
    pub fn normalize(self) -> Option<T::Domain> {
        match self {
            FunctionDomain::MayThrow | FunctionDomain::MayThrowDomain(_) => None,
            FunctionDomain::Full => Some(T::full_domain()),
            FunctionDomain::Domain(domain) => Some(domain),
        }
    }
}

impl Domain {
    pub fn from_min_max(min: Scalar, max: Scalar, t: &DataType) -> Self {
        let mut builder = ColumnBuilder::with_capacity(t, 2);
        builder.push(min.as_ref());
        builder.push(max.as_ref());
        builder.build().domain()
    }

    pub fn check_data_type(&self, data_type: &DataType) -> Result<(), String> {
        if self.matches_data_type(data_type) {
            Ok(())
        } else {
            Err(format!(
                "domain does not match data type: domain {self:?}, data type {data_type:?}"
            ))
        }
    }

    pub fn finite_cardinality_upper(&self) -> Option<u128> {
        match self {
            Domain::Boolean(domain) => {
                Some((domain.has_false as u8 + domain.has_true as u8).into())
            }
            Domain::Number(domain) => domain.finite_cardinality_upper(),
            Domain::Nullable(NullableDomain { value: None, .. }) => Some(0),
            Domain::Nullable(NullableDomain {
                value: Some(deref!(Domain::Boolean(domain))),
                ..
            }) => Some((domain.has_false as u8 + domain.has_true as u8).into()),
            Domain::Nullable(NullableDomain {
                value: Some(deref!(Domain::Number(domain))),
                ..
            }) => domain.finite_cardinality_upper(),
            Domain::Nullable(NullableDomain {
                value: Some(deref!(Domain::Nullable(_))),
                ..
            }) => unreachable!(),
            _ => None,
        }
    }

    pub fn matches_data_type(&self, data_type: &DataType) -> bool {
        match data_type {
            DataType::Nullable(inner_type) => match self {
                Domain::Nullable(nullable_domain) => nullable_domain
                    .value
                    .as_deref()
                    .is_none_or(|domain| domain.matches_data_type(inner_type)),
                _ => false,
            },
            DataType::Null => matches!(self, Domain::Nullable(NullableDomain { value: None, .. })),
            data_type => self.matches_non_nullable_data_type(data_type),
        }
    }

    fn matches_non_nullable_data_type(&self, data_type: &DataType) -> bool {
        match (self, data_type) {
            (Domain::Number(domain), DataType::Number(num_type)) => {
                with_number_type!(|TYPE| match domain {
                    NumberDomain::TYPE(_) => NumberDataType::TYPE,
                }) == *num_type
            }
            (Domain::Decimal(domain), DataType::Decimal(size)) => domain.decimal_size() == *size,
            (Domain::Boolean(_), DataType::Boolean)
            | (Domain::String(_), DataType::String)
            | (Domain::Timestamp(_), DataType::Timestamp)
            | (Domain::TimestampTz(_), DataType::TimestampTz)
            | (Domain::TimestampNtz(_), DataType::TimestampNtz)
            | (Domain::Date(_), DataType::Date)
            | (Domain::Interval(_), DataType::Interval) => true,
            (Domain::Array(None), DataType::EmptyArray | DataType::Array(_)) => true,
            (Domain::Array(Some(domain)), DataType::Array(data_type)) => {
                domain.matches_data_type(data_type)
            }
            (Domain::Map(None), DataType::EmptyMap | DataType::Map(_)) => true,
            (Domain::Map(Some(domain)), DataType::Map(data_type)) => {
                domain.matches_data_type(data_type)
            }
            (Domain::Tuple(domains), DataType::Tuple(data_types)) => {
                domains.len() == data_types.len()
                    && domains
                        .iter()
                        .zip(data_types)
                        .all(|(domain, data_type)| domain.matches_data_type(data_type))
            }
            (Domain::Undefined, DataType::Binary)
            | (Domain::Undefined, DataType::Bitmap)
            | (Domain::Undefined, DataType::Variant)
            | (Domain::Undefined, DataType::Geometry)
            | (Domain::Undefined, DataType::Geography)
            | (Domain::Undefined, DataType::Vector(_))
            | (Domain::Undefined, DataType::Opaque(_)) => true,
            _ => false,
        }
    }

    pub fn full(data_type: &DataType) -> Self {
        match data_type {
            DataType::Boolean => Domain::Boolean(BooleanType::full_domain()),
            DataType::String => Domain::String(StringType::full_domain()),
            DataType::Number(NumberDataType::UInt8) => {
                Domain::Number(NumberDomain::UInt8(NumberType::<u8>::full_domain()))
            }
            DataType::Number(NumberDataType::UInt16) => {
                Domain::Number(NumberDomain::UInt16(NumberType::<u16>::full_domain()))
            }
            DataType::Number(NumberDataType::UInt32) => {
                Domain::Number(NumberDomain::UInt32(NumberType::<u32>::full_domain()))
            }
            DataType::Number(NumberDataType::UInt64) => {
                Domain::Number(NumberDomain::UInt64(NumberType::<u64>::full_domain()))
            }
            DataType::Number(NumberDataType::Int8) => {
                Domain::Number(NumberDomain::Int8(NumberType::<i8>::full_domain()))
            }
            DataType::Number(NumberDataType::Int16) => {
                Domain::Number(NumberDomain::Int16(NumberType::<i16>::full_domain()))
            }
            DataType::Number(NumberDataType::Int32) => {
                Domain::Number(NumberDomain::Int32(NumberType::<i32>::full_domain()))
            }
            DataType::Number(NumberDataType::Int64) => {
                Domain::Number(NumberDomain::Int64(NumberType::<i64>::full_domain()))
            }
            DataType::Number(NumberDataType::Float32) => {
                Domain::Number(NumberDomain::Float32(NumberType::<F32>::full_domain()))
            }
            DataType::Number(NumberDataType::Float64) => {
                Domain::Number(NumberDomain::Float64(NumberType::<F64>::full_domain()))
            }
            DataType::Decimal(size) => {
                with_decimal_mapped_type!(|DECIMAL| match DecimalDataType::from(*size) {
                    DecimalDataType::DECIMAL(size) =>
                        DECIMAL::upcast_domain(DecimalType::<DECIMAL>::full_domain(&size), size),
                })
            }
            DataType::Timestamp => Domain::Timestamp(TimestampType::full_domain()),
            DataType::TimestampTz => Domain::TimestampTz(TimestampTzType::full_domain()),
            DataType::TimestampNtz => Domain::TimestampNtz(TimestampNtzType::full_domain()),
            DataType::Date => Domain::Date(DateType::full_domain()),
            DataType::Interval => Domain::Interval(IntervalType::full_domain()),
            DataType::Null => Domain::Nullable(NullableDomain {
                has_null: true,
                value: None,
            }),
            DataType::Nullable(ty) => Domain::Nullable(NullableDomain {
                has_null: true,
                value: Some(Box::new(Domain::full(ty))),
            }),
            DataType::Tuple(fields_ty) => {
                Domain::Tuple(fields_ty.iter().map(Domain::full).collect())
            }
            DataType::EmptyArray => Domain::Array(None),
            DataType::Array(ty) => Domain::Array(Some(Box::new(Domain::full(ty)))),
            DataType::EmptyMap => Domain::Map(None),
            DataType::Map(ty) => Domain::Map(Some(Box::new(Domain::full(ty)))),
            DataType::Binary
            | DataType::Bitmap
            | DataType::Variant
            | DataType::Geometry
            | DataType::Geography
            | DataType::Vector(_)
            | DataType::Opaque(_) => Domain::Undefined,
            DataType::AggregateState(state) => Domain::full(state.physical_type()),
            DataType::Generic(_) | DataType::StageLocation => unreachable!(),
        }
    }

    pub fn merge(&self, other: &Domain) -> Domain {
        match (self, other) {
            (
                Domain::Number(NumberDomain::Float32(this)),
                Domain::Number(NumberDomain::Float32(other)),
            ) => Domain::Number(NumberDomain::Float32(SimpleDomain {
                min: crate::types::number::float_domain_min(this.min, other.min),
                max: crate::types::number::float_domain_max(this.max, other.max),
            })),
            (
                Domain::Number(NumberDomain::Float64(this)),
                Domain::Number(NumberDomain::Float64(other)),
            ) => Domain::Number(NumberDomain::Float64(SimpleDomain {
                min: crate::types::number::float_domain_min(this.min, other.min),
                max: crate::types::number::float_domain_max(this.max, other.max),
            })),
            (Domain::Number(this), Domain::Number(other)) => {
                with_number_type!(|TYPE| match (this, other) {
                    (NumberDomain::TYPE(this), NumberDomain::TYPE(other)) =>
                        Domain::Number(NumberDomain::TYPE(SimpleDomain {
                            min: this.min.min(other.min),
                            max: this.max.max(other.max),
                        })),
                    _ => unreachable!("unable to merge {this:?} with {other:?}"),
                })
            }
            (Domain::Decimal(this), Domain::Decimal(other)) => {
                with_decimal_type!(|TYPE| match (this, other) {
                    (DecimalDomain::TYPE(x, size), DecimalDomain::TYPE(y, _)) =>
                        Domain::Decimal(DecimalDomain::TYPE(
                            SimpleDomain {
                                min: x.min.min(y.min),
                                max: x.max.max(y.max),
                            },
                            *size
                        ),),
                    _ => unreachable!("unable to merge {this:?} with {other:?}"),
                })
            }
            (Domain::Boolean(this), Domain::Boolean(other)) => Domain::Boolean(BooleanDomain {
                has_false: this.has_false || other.has_false,
                has_true: this.has_true || other.has_true,
            }),
            (Domain::String(this), Domain::String(other)) => Domain::String(StringDomain {
                min: this.min.as_str().min(&other.min).to_string(),
                max: this
                    .max
                    .as_ref()
                    .zip(other.max.as_ref())
                    .map(|(self_max, other_max)| self_max.max(other_max).to_string()),
            }),
            (Domain::Timestamp(this), Domain::Timestamp(other)) => {
                Domain::Timestamp(SimpleDomain {
                    min: this.min.min(other.min),
                    max: this.max.max(other.max),
                })
            }
            (Domain::TimestampTz(this), Domain::TimestampTz(other)) => {
                Domain::TimestampTz(SimpleDomain {
                    min: this.min.min(other.min),
                    max: this.max.max(other.max),
                })
            }
            (Domain::TimestampNtz(this), Domain::TimestampNtz(other)) => {
                Domain::TimestampNtz(SimpleDomain {
                    min: this.min.min(other.min),
                    max: this.max.max(other.max),
                })
            }
            (Domain::Date(this), Domain::Date(other)) => Domain::Date(SimpleDomain {
                min: this.min.min(other.min),
                max: this.max.max(other.max),
            }),
            (Domain::Interval(this), Domain::Interval(other)) => Domain::Interval(SimpleDomain {
                min: this.min.min(other.min),
                max: this.max.max(other.max),
            }),
            (
                Domain::Nullable(NullableDomain {
                    has_null: true,
                    value: None,
                }),
                Domain::Nullable(NullableDomain {
                    has_null: true,
                    value: None,
                }),
            ) => Domain::Nullable(NullableDomain {
                has_null: true,
                value: None,
            }),
            (
                Domain::Nullable(NullableDomain {
                    has_null: _,
                    value: Some(self_value),
                }),
                Domain::Nullable(NullableDomain {
                    has_null: true,
                    value: None,
                }),
            ) => Domain::Nullable(NullableDomain {
                has_null: true,
                value: Some(self_value.clone()),
            }),
            (
                Domain::Nullable(NullableDomain {
                    has_null: true,
                    value: None,
                }),
                Domain::Nullable(NullableDomain {
                    has_null: _,
                    value: Some(other_value),
                }),
            ) => Domain::Nullable(NullableDomain {
                has_null: true,
                value: Some(other_value.clone()),
            }),
            (
                Domain::Nullable(NullableDomain {
                    has_null: self_has_null,
                    value: Some(self_value),
                }),
                Domain::Nullable(NullableDomain {
                    has_null: other_has_null,
                    value: Some(other_value),
                }),
            ) => Domain::Nullable(NullableDomain {
                has_null: *self_has_null || *other_has_null,
                value: Some(Box::new(self_value.merge(other_value))),
            }),
            (Domain::Array(None), Domain::Array(None)) => Domain::Array(None),
            (Domain::Array(Some(_)), Domain::Array(None)) => self.clone(),
            (Domain::Array(None), Domain::Array(Some(_))) => other.clone(),
            (Domain::Array(Some(self_arr)), Domain::Array(Some(other_arr))) => {
                Domain::Array(Some(Box::new(self_arr.merge(other_arr))))
            }
            (Domain::Map(None), Domain::Map(None)) => Domain::Map(None),
            (Domain::Map(Some(_)), Domain::Map(None)) => self.clone(),
            (Domain::Map(None), Domain::Map(Some(_))) => other.clone(),
            (Domain::Map(Some(self_arr)), Domain::Map(Some(other_arr))) => {
                Domain::Map(Some(Box::new(self_arr.merge(other_arr))))
            }
            (Domain::Tuple(self_tup), Domain::Tuple(other_tup)) => Domain::Tuple(
                self_tup
                    .iter()
                    .zip(other_tup.iter())
                    .map(|(self_tup, other_tup)| self_tup.merge(other_tup))
                    .collect(),
            ),
            (Domain::Undefined, Domain::Undefined) => Domain::Undefined,
            (this, other) => unreachable!("unable to merge {this:?} with {other:?}"),
        }
    }

    pub fn as_singleton(&self) -> Option<Scalar> {
        match self {
            Domain::Number(NumberDomain::Int8(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::Int8(*min)))
            }
            Domain::Number(NumberDomain::Int16(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::Int16(*min)))
            }
            Domain::Number(NumberDomain::Int32(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::Int32(*min)))
            }
            Domain::Number(NumberDomain::Int64(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::Int64(*min)))
            }
            Domain::Number(NumberDomain::UInt8(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::UInt8(*min)))
            }
            Domain::Number(NumberDomain::UInt16(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::UInt16(*min)))
            }
            Domain::Number(NumberDomain::UInt32(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::UInt32(*min)))
            }
            Domain::Number(NumberDomain::UInt64(SimpleDomain { min, max })) if min == max => {
                Some(Scalar::Number(NumberScalar::UInt64(*min)))
            }
            // Require identical IEEE-754 bit patterns so mixed `[-0.0, +0.0]` domains
            // (`min = -0.0, max = +0.0`) never collapse to a single sign bit, while pure
            // `[+0.0]` or `[-0.0]` singletons still fold cleanly.
            Domain::Number(NumberDomain::Float32(SimpleDomain { min, max }))
                if min.to_bits() == max.to_bits() && !min.is_nan() =>
            {
                Some(Scalar::Number(NumberScalar::Float32(*min)))
            }
            Domain::Number(NumberDomain::Float64(SimpleDomain { min, max }))
                if min.to_bits() == max.to_bits() && !min.is_nan() =>
            {
                Some(Scalar::Number(NumberScalar::Float64(*min)))
            }
            Domain::Decimal(DecimalDomain::Decimal128(SimpleDomain { min, max }, sz))
                if min == max =>
            {
                Some(Scalar::Decimal(DecimalScalar::Decimal128(*min, *sz)))
            }
            Domain::Decimal(DecimalDomain::Decimal256(SimpleDomain { min, max }, sz))
                if min == max =>
            {
                Some(Scalar::Decimal(DecimalScalar::Decimal256(*min, *sz)))
            }
            Domain::Boolean(BooleanDomain {
                has_false: true,
                has_true: false,
            }) => Some(Scalar::Boolean(false)),
            Domain::Boolean(BooleanDomain {
                has_false: false,
                has_true: true,
            }) => Some(Scalar::Boolean(true)),
            Domain::String(StringDomain { min, max }) if Some(min) == max.as_ref() => {
                Some(Scalar::String(min.clone()))
            }
            Domain::Timestamp(SimpleDomain { min, max }) if min == max => {
                Some(Scalar::Timestamp(*min))
            }
            Domain::TimestampNtz(SimpleDomain { min, max }) if min == max => {
                Some(Scalar::TimestampNtz(*min))
            }
            Domain::Date(SimpleDomain { min, max }) if min == max => Some(Scalar::Date(*min)),
            // `TimestampTz` and `Interval` order by UTC instant / `total_micros()`, so `min == max`
            // does not identify a unique stored timezone offset or `(months, days, micros)` triple.
            Domain::TimestampTz(_) | Domain::Interval(_) => None,
            Domain::Nullable(NullableDomain {
                has_null: true,
                value: None,
            }) => Some(Scalar::Null),
            Domain::Nullable(NullableDomain {
                has_null: false,
                value: Some(value),
            }) => value.as_singleton(),
            Domain::Tuple(fields) => Some(Scalar::Tuple(
                fields
                    .iter()
                    .map(|field| field.as_singleton())
                    .collect::<Option<Vec<_>>>()?,
            )),
            _ => None,
        }
    }

    pub fn to_minmax(&self) -> (Scalar, Scalar) {
        match self {
            Domain::Number(NumberDomain::Int8(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::Int8(*min)),
                Scalar::Number(NumberScalar::Int8(*max)),
            ),
            Domain::Number(NumberDomain::Int16(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::Int16(*min)),
                Scalar::Number(NumberScalar::Int16(*max)),
            ),
            Domain::Number(NumberDomain::Int32(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::Int32(*min)),
                Scalar::Number(NumberScalar::Int32(*max)),
            ),
            Domain::Number(NumberDomain::Int64(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::Int64(*min)),
                Scalar::Number(NumberScalar::Int64(*max)),
            ),
            Domain::Number(NumberDomain::UInt8(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::UInt8(*min)),
                Scalar::Number(NumberScalar::UInt8(*max)),
            ),
            Domain::Number(NumberDomain::UInt16(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::UInt16(*min)),
                Scalar::Number(NumberScalar::UInt16(*max)),
            ),
            Domain::Number(NumberDomain::UInt32(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::UInt32(*min)),
                Scalar::Number(NumberScalar::UInt32(*max)),
            ),
            Domain::Number(NumberDomain::UInt64(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::UInt64(*min)),
                Scalar::Number(NumberScalar::UInt64(*max)),
            ),
            Domain::Number(NumberDomain::Float32(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::Float32(*min)),
                Scalar::Number(NumberScalar::Float32(*max)),
            ),
            Domain::Number(NumberDomain::Float64(SimpleDomain { min, max })) => (
                Scalar::Number(NumberScalar::Float64(*min)),
                Scalar::Number(NumberScalar::Float64(*max)),
            ),
            Domain::Decimal(decimal_domain) => match decimal_domain {
                DecimalDomain::Decimal64(SimpleDomain { min, max }, size) => (
                    Scalar::Decimal(DecimalScalar::Decimal64(*min, *size)),
                    Scalar::Decimal(DecimalScalar::Decimal64(*max, *size)),
                ),
                DecimalDomain::Decimal128(SimpleDomain { min, max }, size) => (
                    Scalar::Decimal(DecimalScalar::Decimal128(*min, *size)),
                    Scalar::Decimal(DecimalScalar::Decimal128(*max, *size)),
                ),
                DecimalDomain::Decimal256(SimpleDomain { min, max }, size) => (
                    Scalar::Decimal(DecimalScalar::Decimal256(*min, *size)),
                    Scalar::Decimal(DecimalScalar::Decimal256(*max, *size)),
                ),
            },
            Domain::Boolean(BooleanDomain {
                has_false,
                has_true,
            }) => (Scalar::Boolean(!*has_false), Scalar::Boolean(*has_true)),
            Domain::String(StringDomain { min, max }) => {
                let max = if let Some(max) = max {
                    Scalar::String(max.clone())
                } else {
                    Scalar::Null
                };
                (Scalar::String(min.clone()), max)
            }
            Domain::Timestamp(SimpleDomain { min, max }) => {
                (Scalar::Timestamp(*min), Scalar::Timestamp(*max))
            }
            Domain::TimestampTz(SimpleDomain { min, max }) => {
                (Scalar::TimestampTz(*min), Scalar::TimestampTz(*max))
            }
            Domain::TimestampNtz(SimpleDomain { min, max }) => {
                (Scalar::TimestampNtz(*min), Scalar::TimestampNtz(*max))
            }
            Domain::Date(SimpleDomain { min, max }) => (Scalar::Date(*min), Scalar::Date(*max)),
            Domain::Interval(SimpleDomain { min, max }) => {
                (Scalar::Interval(*min), Scalar::Interval(*max))
            }
            Domain::Nullable(NullableDomain { has_null, value }) => {
                if let Some(v) = value {
                    let (min, mut max) = v.to_minmax();
                    if *has_null {
                        max = Scalar::Null;
                    }
                    (min, max)
                } else {
                    (Scalar::Null, Scalar::Null)
                }
            }
            Domain::Tuple(fields) => {
                let mut mins = Vec::with_capacity(fields.len());
                let mut maxs = Vec::with_capacity(fields.len());
                for field in fields {
                    let (min, max) = field.to_minmax();
                    mins.push(min);
                    maxs.push(max);
                }
                (Scalar::Tuple(mins), Scalar::Tuple(maxs))
            }
            // cluster key only allow number|string|boolean|date|timestamp|decimal, so unreachable.
            _ => (Scalar::Null, Scalar::Null),
        }
    }
}

pub trait SimpleDomainCmp {
    fn domain_eq(&self, other: &Self) -> FunctionDomain<BooleanType>;
    fn domain_noteq(&self, other: &Self) -> FunctionDomain<BooleanType>;
    fn domain_gt(&self, other: &Self) -> FunctionDomain<BooleanType>;
    fn domain_gte(&self, other: &Self) -> FunctionDomain<BooleanType>;
    fn domain_lt(&self, other: &Self) -> FunctionDomain<BooleanType>;
    fn domain_lte(&self, other: &Self) -> FunctionDomain<BooleanType>;
    fn domain_contains(&self, other: &Self) -> FunctionDomain<BooleanType>;
}

const ALL_TRUE_DOMAIN: BooleanDomain = BooleanDomain {
    has_true: true,
    has_false: false,
};

const ALL_FALSE_DOMAIN: BooleanDomain = BooleanDomain {
    has_true: false,
    has_false: true,
};

impl<T: Ord> SimpleDomainCmp for SimpleDomain<T> {
    fn domain_eq(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.min > other.max || self.max < other.min {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else if self.min == self.max && other.min == other.max && self.min == other.min {
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }

    fn domain_noteq(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.min > other.max || self.max < other.min {
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        } else if self.min == self.max && other.min == other.max && self.min == other.min {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }

    fn domain_gt(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.min > other.max {
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        } else if self.max <= other.min {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }

    fn domain_gte(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.min >= other.max {
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        } else if self.max < other.min {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }

    fn domain_lt(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.max < other.min {
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        } else if self.min >= other.max {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }

    fn domain_lte(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.max <= other.min {
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        } else if self.min > other.max {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }

    fn domain_contains(&self, other: &Self) -> FunctionDomain<BooleanType> {
        if self.min > other.max || self.max < other.min {
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        } else {
            FunctionDomain::Full
        }
    }
}

impl SimpleDomainCmp for StringDomain {
    fn domain_eq(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_eq(&d2)
    }

    fn domain_noteq(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_noteq(&d2)
    }

    fn domain_gt(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_gt(&d2)
    }

    fn domain_gte(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_gte(&d2)
    }

    fn domain_lt(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_lt(&d2)
    }

    fn domain_lte(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_lte(&d2)
    }

    fn domain_contains(&self, other: &Self) -> FunctionDomain<BooleanType> {
        let (d1, d2) = unify_string(self, other);
        d1.domain_contains(&d2)
    }
}

pub fn unify_string(
    lhs: &StringDomain,
    rhs: &StringDomain,
) -> (SimpleDomain<String>, SimpleDomain<String>) {
    let mut max = lhs.min.as_str().max(&rhs.min);
    if let Some(lhs_max) = &lhs.max {
        max = max.max(lhs_max);
    }
    if let Some(rhs_max) = &rhs.max {
        max = max.max(rhs_max);
    }

    let mut max = max.to_string();
    max.push('\0');

    (
        SimpleDomain {
            min: lhs.min.clone(),
            max: lhs.max.clone().unwrap_or_else(|| max.clone()),
        },
        SimpleDomain {
            min: rhs.min.clone(),
            max: rhs.max.clone().unwrap_or_else(|| max.clone()),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_domain_equality_for_singletons() {
        let singleton = SimpleDomain { min: 7, max: 7 };

        assert_eq!(
            singleton.domain_eq(&singleton),
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        );
        assert_eq!(
            singleton.domain_noteq(&singleton),
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        );
    }

    #[test]
    fn test_domain_equality_keeps_existing_range_results() {
        let lhs = SimpleDomain { min: 1, max: 3 };
        let overlapping = SimpleDomain { min: 2, max: 4 };
        let disjoint = SimpleDomain { min: 5, max: 7 };

        assert_eq!(lhs.domain_eq(&overlapping), FunctionDomain::Full);
        assert_eq!(lhs.domain_noteq(&overlapping), FunctionDomain::Full);
        assert_eq!(
            lhs.domain_eq(&disjoint),
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        );
        assert_eq!(
            lhs.domain_noteq(&disjoint),
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        );
    }

    #[test]
    fn test_string_domain_equality_for_singletons_and_unbounded_ranges() {
        let singleton = StringDomain {
            min: "databend".to_string(),
            max: Some("databend".to_string()),
        };
        let unbounded = StringDomain {
            min: "".to_string(),
            max: None,
        };

        assert_eq!(
            singleton.domain_eq(&singleton),
            FunctionDomain::Domain(ALL_TRUE_DOMAIN)
        );
        assert_eq!(
            singleton.domain_noteq(&singleton),
            FunctionDomain::Domain(ALL_FALSE_DOMAIN)
        );
        assert_eq!(unbounded.domain_eq(&unbounded), FunctionDomain::Full);
        assert_eq!(unbounded.domain_noteq(&unbounded), FunctionDomain::Full);
    }
}
