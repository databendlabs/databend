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

//! Direct-address dense positive `SUM` aggregation with optional early `HAVING` pruning.
//!
//! For single integer-key `GROUP BY k` with a single non-`DISTINCT` positive `SUM(arg)` over a
//! dense key domain `[key_min, key_max]`, hash-table probing and global scatter are replaced by
//! direct indexing via `offset = key - key_min` (with zero representing an absent slot):
//!
//! - **Small-range mode (`width <= FAR_SLOTS`)**: scan streams accumulate directly into a shared
//!   `Vec<AtomicU32>` array (at most 32 MiB), recording any rare 32-bit wrap carries in an exact
//!   side table.
//! - **Large-range partitioned mode (`width > FAR_SLOTS`)**: scan streams split rows sequentially
//!   by `offset >> RANGE_BITS` into L2-resident ranges of `2^18` slots (packed into 4 bytes/row
//!   when `arg_max < 2^14`, or 8 bytes/row when `arg_max < 2^46`). After a pipeline barrier,
//!   worker threads reduce one range at a time inside a reusable 1 MiB (or 2 MiB) L2-resident
//!   array, apply the extracted `HAVING` bound directly on the array without materializing
//!   rejected groups, and immediately drop the range's runs.
//!
//! Any unexpected runtime outlier (NULL, out-of-range key, non-positive or wide value, or 32-bit
//! carry) is handled exactly without re-scanning the input.

use std::any::Any;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionID;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::EncodedColumn;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::decimal::Decimal;
use databend_common_expression::with_narrow_buffer;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::AccumulatingTransformer;
use log::info;
use parking_lot::Mutex;

/// Minimum key-range span to consider direct addressing.
pub const MIN_DENSE_SLOTS: u64 = 65_536;
/// Above `2^23` slots (32 MiB of `u32`), a shared slot array outgrows LLC and random atomic
/// updates become DRAM-bandwidth bound, so we partition into L2-resident ranges first.
pub const FAR_SLOTS: usize = 1 << 23;
/// Number of low offset bits addressed within one L2-resident range (`2^18` slots = 1 MiB of `u32`).
pub const RANGE_BITS: u32 = 18;
const RANGE_SLOTS: usize = 1 << RANGE_BITS;
const RANGE_MASK: usize = RANGE_SLOTS - 1;
/// Maximum positive unscaled value packable into the high 14 bits of a `u32`.
pub const PACKED_U32_MAX_ARG: i128 = (1i128 << (32 - RANGE_BITS)) - 1;
/// Maximum positive unscaled value packable into the high 46 bits of a `u64`.
pub const PACKED_U64_MAX_ARG: i128 = (1i128 << (64 - RANGE_BITS)) - 1;
/// Rows per sequential per-range run buffer in partitioned mode.
const RUN_CAPACITY: usize = 1024;
/// Slots processed per work unit when emitting in small-range mode.
const FINISH_SLOTS: usize = 1 << 20;
/// When HLL/ANALYZE proves fewer distinct groups than this (and far sparser than the key span),
/// per-thread hash tables stay in cache and beat direct addressing.
const MIN_ESTIMATED_GROUPS: u64 = 16_384;

const I64_SIGN_BIT: u64 = 1u64 << 63;

/// Conservative inclusive bound `[min_inclusive, max_inclusive]` on the unscaled `SUM` value
/// extracted from a `HAVING` filter above `AggregateFinal`.
///
/// The original `Filter` node remains above the aggregation, so any unrecognized conjunct is
/// safely ignored (leaving the bound wider) without affecting SQL semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HavingBound {
    pub min_inclusive: i128,
    pub max_inclusive: i128,
}

impl Default for HavingBound {
    fn default() -> Self {
        Self::unbounded()
    }
}

impl HavingBound {
    pub const fn unbounded() -> Self {
        Self {
            min_inclusive: i128::MIN,
            max_inclusive: i128::MAX,
        }
    }

    pub const fn empty() -> Self {
        Self {
            min_inclusive: 1,
            max_inclusive: 0,
        }
    }

    #[inline]
    pub const fn is_unbounded(&self) -> bool {
        self.min_inclusive == i128::MIN && self.max_inclusive == i128::MAX
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.min_inclusive > self.max_inclusive
    }

    #[inline]
    pub fn intersect(&mut self, other: Self) {
        self.min_inclusive = self.min_inclusive.max(other.min_inclusive);
        self.max_inclusive = self.max_inclusive.min(other.max_inclusive);
    }

    #[inline]
    pub const fn matches_i128(&self, value: i128) -> bool {
        value >= self.min_inclusive && value <= self.max_inclusive
    }

    /// Positive `u32` sub-interval `[lo, hi]` with `1 <= lo <= hi <= u32::MAX` (0 means absent).
    #[inline]
    pub fn u32_range(&self) -> Option<(u32, u32)> {
        if self.is_empty() || self.min_inclusive > u32::MAX as i128 || self.max_inclusive < 1 {
            return None;
        }
        let lo = self.min_inclusive.max(1) as u32;
        let hi = self.max_inclusive.min(u32::MAX as i128) as u32;
        (lo <= hi).then_some((lo, hi))
    }

    /// Positive `u64` sub-interval `[lo, hi]` with `1 <= lo <= hi <= u64::MAX` (0 means absent).
    #[inline]
    pub fn u64_range(&self) -> Option<(u64, u64)> {
        if self.is_empty() || self.min_inclusive > u64::MAX as i128 || self.max_inclusive < 1 {
            return None;
        }
        let lo = self.min_inclusive.max(1) as u64;
        let hi = self.max_inclusive.min(u64::MAX as i128) as u64;
        (lo <= hi).then_some((lo, hi))
    }

    /// Extracts a sound inclusive bound on `ColumnRef(sum_col_index)` from `Filter` predicates.
    pub fn from_predicates(
        predicates: &[RemoteExpr],
        sum_col_index: usize,
        sum_data_type: &DataType,
    ) -> Self {
        let mut bound = Self::unbounded();
        for pred in predicates {
            extract_having_conjunct(pred, sum_col_index, sum_data_type, &mut bound);
        }
        bound
    }
}

#[derive(Clone, Copy)]
enum CmpOp {
    Gt,
    Gte,
    Lt,
    Lte,
    Eq,
}

impl CmpOp {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "gt" => Some(Self::Gt),
            "gte" => Some(Self::Gte),
            "lt" => Some(Self::Lt),
            "lte" => Some(Self::Lte),
            "eq" => Some(Self::Eq),
            _ => None,
        }
    }

    fn flip(self) -> Self {
        match self {
            Self::Gt => Self::Lt,
            Self::Gte => Self::Lte,
            Self::Lt => Self::Gt,
            Self::Lte => Self::Gte,
            Self::Eq => Self::Eq,
        }
    }
}

fn fn_name(id: &FunctionID) -> &str {
    match id {
        FunctionID::Builtin { name, .. } | FunctionID::Factory { name, .. } => name.as_str(),
    }
}

fn extract_having_conjunct(
    expr: &RemoteExpr,
    sum_col_index: usize,
    sum_data_type: &DataType,
    bound: &mut HavingBound,
) {
    match expr {
        RemoteExpr::Cast {
            is_try: false,
            expr,
            dest_type,
            ..
        } if dest_type.remove_nullable() == DataType::Boolean => {
            extract_having_conjunct(expr, sum_col_index, sum_data_type, bound);
        }
        RemoteExpr::FunctionCall { id, args, .. } => {
            let name = fn_name(id);
            match name {
                "is_true" if args.len() == 1 => {
                    extract_having_conjunct(&args[0], sum_col_index, sum_data_type, bound);
                }
                "and" | "and_filters" => {
                    for arg in args {
                        extract_having_conjunct(arg, sum_col_index, sum_data_type, bound);
                    }
                }
                _ => {
                    let Some(op) = CmpOp::from_name(name) else {
                        return;
                    };
                    if args.len() != 2 {
                        return;
                    }
                    if let Some(sub) =
                        extract_cmp_bound(op, &args[0], &args[1], sum_col_index, sum_data_type)
                    {
                        bound.intersect(sub);
                    } else if let Some(sub) = extract_cmp_bound(
                        op.flip(),
                        &args[1],
                        &args[0],
                        sum_col_index,
                        sum_data_type,
                    ) {
                        bound.intersect(sub);
                    }
                }
            }
        }
        _ => {}
    }
}

/// Checks if `expr` is `ColumnRef(sum_col_index)` optionally wrapped in lossless widening casts.
/// Returns the target comparison type after any widening casts.
fn match_sum_col_expr(
    expr: &RemoteExpr,
    sum_col_index: usize,
    sum_data_type: &DataType,
) -> Option<DataType> {
    match expr {
        RemoteExpr::ColumnRef { id, .. } if *id == sum_col_index => {
            Some(sum_data_type.remove_nullable())
        }
        RemoteExpr::Cast {
            is_try: false,
            expr,
            dest_type,
            ..
        } => {
            let inner = match_sum_col_expr(expr, sum_col_index, sum_data_type)?;
            let dest = dest_type.remove_nullable();
            is_lossless_widening(&inner, &dest).then_some(dest)
        }
        _ => None,
    }
}

fn is_lossless_widening(src: &DataType, dst: &DataType) -> bool {
    if src == dst {
        return true;
    }
    match (src, dst) {
        (DataType::Decimal(a), DataType::Decimal(b)) => {
            b.scale() >= a.scale() && (b.precision() - b.scale()) >= (a.precision() - a.scale())
        }
        (DataType::Number(NumberDataType::Int64), DataType::Decimal(b)) => {
            (b.precision() - b.scale()) >= 19
        }
        (DataType::Number(NumberDataType::UInt64), DataType::Decimal(b)) => {
            (b.precision() - b.scale()) >= 20
        }
        _ => false,
    }
}

fn extract_cmp_bound(
    op: CmpOp,
    lhs: &RemoteExpr,
    rhs: &RemoteExpr,
    sum_col_index: usize,
    sum_data_type: &DataType,
) -> Option<HavingBound> {
    let _cmp_ty = match_sum_col_expr(lhs, sum_col_index, sum_data_type)?;
    let RemoteExpr::Constant { scalar, .. } = rhs else {
        return None;
    };
    if matches!(scalar, Scalar::Null) {
        return Some(HavingBound::empty());
    }

    let base_sum_ty = sum_data_type.remove_nullable();
    let sum_scale: u8 = match base_sum_ty {
        DataType::Decimal(size) => size.scale(),
        DataType::Number(NumberDataType::Int64 | NumberDataType::UInt64) => 0,
        _ => return None,
    };

    let (const_val, const_scale): (i128, u8) = match scalar {
        Scalar::Decimal(DecimalScalar::Decimal64(v, size)) => (*v as i128, size.scale()),
        Scalar::Decimal(DecimalScalar::Decimal128(v, size)) => (*v, size.scale()),
        Scalar::Number(NumberScalar::Int8(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::Int16(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::Int32(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::Int64(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::UInt8(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::UInt16(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::UInt32(v)) => (*v as i128, 0),
        Scalar::Number(NumberScalar::UInt64(v)) => (*v as i128, 0),
        _ => return None,
    };

    bound_for_scaled_cmp(op, sum_scale, const_val, const_scale)
}

/// Converts `x * 10^(-sum_scale) <op> c * 10^(-const_scale)` into an exact inclusive interval
/// over unscaled `x: i128`.
fn bound_for_scaled_cmp(
    op: CmpOp,
    sum_scale: u8,
    const_val: i128,
    const_scale: u8,
) -> Option<HavingBound> {
    if const_scale <= sum_scale {
        let diff = (sum_scale - const_scale) as u32;
        let factor = 10i128.checked_pow(diff)?;
        let c = const_val.checked_mul(factor)?;
        return Some(match op {
            CmpOp::Gt => HavingBound {
                min_inclusive: c.checked_add(1)?,
                max_inclusive: i128::MAX,
            },
            CmpOp::Gte => HavingBound {
                min_inclusive: c,
                max_inclusive: i128::MAX,
            },
            CmpOp::Lt => HavingBound {
                min_inclusive: i128::MIN,
                max_inclusive: c.checked_sub(1)?,
            },
            CmpOp::Lte => HavingBound {
                min_inclusive: i128::MIN,
                max_inclusive: c,
            },
            CmpOp::Eq => HavingBound {
                min_inclusive: c,
                max_inclusive: c,
            },
        });
    }

    // Compare `x * factor <op> const_val` where `factor = 10^(const_scale - sum_scale) > 1`.
    let diff = (const_scale - sum_scale) as u32;
    let factor = 10i128.checked_pow(diff)?;
    Some(match op {
        CmpOp::Gt => HavingBound {
            min_inclusive: const_val.div_euclid(factor).checked_add(1)?,
            max_inclusive: i128::MAX,
        },
        CmpOp::Gte => HavingBound {
            min_inclusive: const_val
                .checked_sub(1)?
                .div_euclid(factor)
                .checked_add(1)?,
            max_inclusive: i128::MAX,
        },
        CmpOp::Lt => HavingBound {
            min_inclusive: i128::MIN,
            max_inclusive: const_val.checked_sub(1)?.div_euclid(factor),
        },
        CmpOp::Lte => HavingBound {
            min_inclusive: i128::MIN,
            max_inclusive: const_val.div_euclid(factor),
        },
        CmpOp::Eq => {
            if const_val.rem_euclid(factor) != 0 {
                HavingBound::empty()
            } else {
                let q = const_val.div_euclid(factor);
                HavingBound {
                    min_inclusive: q,
                    max_inclusive: q,
                }
            }
        }
    })
}

/// Exact table-level domain summary collected from FUSE snapshot metadata during physical
/// planning, optionally tightened with a `HAVING` bound from an enclosing `Filter`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DenseSumHint {
    pub key_min: i128,
    pub key_max: i128,
    pub arg_min: i128,
    pub arg_max: i128,
    pub estimated_rows: u64,
    pub estimated_groups: Option<u64>,
    #[serde(default)]
    pub having: HavingBound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenseKeyType {
    Int32,
    Int64,
    UInt32,
    UInt64,
}

impl DenseKeyType {
    pub fn from_data_type(data_type: &DataType) -> Option<Self> {
        match data_type.remove_nullable() {
            DataType::Number(NumberDataType::Int32) => Some(Self::Int32),
            DataType::Number(NumberDataType::Int64) => Some(Self::Int64),
            DataType::Number(NumberDataType::UInt32) => Some(Self::UInt32),
            DataType::Number(NumberDataType::UInt64) => Some(Self::UInt64),
            _ => None,
        }
    }

    pub fn bounds_fit(self, lo: i128, hi: i128) -> bool {
        match self {
            Self::Int32 => lo >= i32::MIN as i128 && hi <= i32::MAX as i128,
            Self::Int64 => lo >= i64::MIN as i128 && hi <= i64::MAX as i128,
            Self::UInt32 => lo >= 0 && hi <= u32::MAX as i128,
            Self::UInt64 => lo >= 0 && hi <= u64::MAX as i128,
        }
    }

    pub fn is_signed(self) -> bool {
        matches!(self, Self::Int32 | Self::Int64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenseArgType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Decimal64(DecimalSize),
    Decimal128(DecimalSize),
}

impl DenseArgType {
    pub fn from_data_type(data_type: &DataType) -> Option<Self> {
        match data_type.remove_nullable() {
            DataType::Number(NumberDataType::Int8) => Some(Self::Int8),
            DataType::Number(NumberDataType::Int16) => Some(Self::Int16),
            DataType::Number(NumberDataType::Int32) => Some(Self::Int32),
            DataType::Number(NumberDataType::Int64) => Some(Self::Int64),
            DataType::Number(NumberDataType::UInt8) => Some(Self::UInt8),
            DataType::Number(NumberDataType::UInt16) => Some(Self::UInt16),
            DataType::Number(NumberDataType::UInt32) => Some(Self::UInt32),
            DataType::Number(NumberDataType::UInt64) => Some(Self::UInt64),
            DataType::Decimal(size) if size.can_carried_by_64() => Some(Self::Decimal64(size)),
            DataType::Decimal(size) if size.can_carried_by_128() => Some(Self::Decimal128(size)),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenseSumMode {
    /// Shared `Vec<AtomicU32>` array (`width <= FAR_SLOTS`).
    SmallRange,
    /// Range-partitioned 4-byte packed `(value << 18) | offset_in_range` (`width > FAR_SLOTS`, `arg_max < 2^14`).
    PartitionedU32,
    /// Range-partitioned 8-byte packed `(value << 18) | offset_in_range` (`width > FAR_SLOTS`, `arg_max < 2^46`).
    PartitionedU64,
}

#[derive(Clone, Debug)]
pub struct DenseSumPlan {
    pub key_index: usize,
    pub arg_index: usize,
    pub key_type: DenseKeyType,
    pub key_nullable: bool,
    pub arg_type: DenseArgType,
    pub sum_return_type: DataType,
    pub key_min: i128,
    pub slots: usize,
    pub arg_max: i128,
    pub having: HavingBound,
    pub mode: DenseSumMode,
    pub max_threads: usize,
    pub max_block_rows: usize,
}

impl DenseSumPlan {
    /// Validates `hint` against type/range/memory criteria and selects an execution mode.
    #[allow(clippy::too_many_arguments)]
    pub fn try_create(
        key_index: usize,
        arg_index: usize,
        key_data_type: &DataType,
        arg_data_type: &DataType,
        sum_return_type: DataType,
        hint: &DenseSumHint,
        memory_budget_bytes: usize,
        max_threads: usize,
        max_block_rows: usize,
    ) -> Option<Self> {
        let key_type = DenseKeyType::from_data_type(key_data_type)?;
        let arg_type = DenseArgType::from_data_type(arg_data_type)?;
        match sum_return_type.remove_nullable() {
            DataType::Decimal(size) if size.can_carried_by_128() => {}
            DataType::Number(NumberDataType::Int64 | NumberDataType::UInt64) => {}
            _ => return None,
        }

        if hint.key_min > hint.key_max
            || hint.arg_min <= 0
            || hint.arg_max < hint.arg_min
            || !key_type.bounds_fit(hint.key_min, hint.key_max)
        {
            return None;
        }

        let width = hint.key_max.checked_sub(hint.key_min)?.checked_add(1)?;
        if width < MIN_DENSE_SLOTS as i128 || width > u32::MAX as i128 {
            return None;
        }
        if hint.estimated_rows == 0 || width > (hint.estimated_rows as i128).saturating_mul(2) {
            return None;
        }
        if let Some(groups) = hint.estimated_groups
            && groups < MIN_ESTIMATED_GROUPS
            && (groups as i128).saturating_mul(32) < width
        {
            return None;
        }

        let slots = width as usize;
        let threads = max_threads.max(1);
        let budget = memory_budget_bytes as u128;

        let mode = if slots <= FAR_SLOTS {
            if hint.arg_max > u32::MAX as i128 || (slots as u128) * 4 > budget {
                return None;
            }
            DenseSumMode::SmallRange
        } else if hint.arg_max <= PACKED_U32_MAX_ARG {
            let est_bytes =
                (hint.estimated_rows as u128) * 5 + (threads as u128) * (RANGE_SLOTS as u128 * 4);
            if est_bytes > budget {
                return None;
            }
            DenseSumMode::PartitionedU32
        } else if hint.arg_max <= PACKED_U64_MAX_ARG {
            let est_bytes =
                (hint.estimated_rows as u128) * 9 + (threads as u128) * (RANGE_SLOTS as u128 * 8);
            if est_bytes > budget {
                return None;
            }
            DenseSumMode::PartitionedU64
        } else {
            return None;
        };

        Some(Self {
            key_index,
            arg_index,
            key_type,
            key_nullable: key_data_type.is_nullable(),
            arg_type,
            sum_return_type,
            key_min: hint.key_min,
            slots,
            arg_max: hint.arg_max,
            having: hint.having,
            mode,
            max_threads: threads,
            max_block_rows: max_block_rows.max(1),
        })
    }

    #[inline]
    pub fn ranges(&self) -> usize {
        self.slots.div_ceil(RANGE_SLOTS)
    }

    #[inline]
    fn ordered_base_u64(&self) -> u64 {
        if self.key_type.is_signed() {
            (self.key_min as i64 as u64) ^ I64_SIGN_BIT
        } else {
            self.key_min as u64
        }
    }
}

/// Extracts an exact integer from a FUSE column statistic `Scalar`.
pub fn scalar_to_exact_i128(scalar: &Scalar, expected_type: &DataType) -> Option<i128> {
    match (scalar, expected_type.remove_nullable()) {
        (Scalar::Number(NumberScalar::Int8(v)), DataType::Number(NumberDataType::Int8)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::Int16(v)), DataType::Number(NumberDataType::Int16)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::Int32(v)), DataType::Number(NumberDataType::Int32)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::Int64(v)), DataType::Number(NumberDataType::Int64)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::UInt8(v)), DataType::Number(NumberDataType::UInt8)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::UInt16(v)), DataType::Number(NumberDataType::UInt16)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::UInt32(v)), DataType::Number(NumberDataType::UInt32)) => {
            Some(*v as i128)
        }
        (Scalar::Number(NumberScalar::UInt64(v)), DataType::Number(NumberDataType::UInt64)) => {
            Some(*v as i128)
        }
        (Scalar::Decimal(DecimalScalar::Decimal64(v, s)), DataType::Decimal(expected))
            if s.scale() == expected.scale() =>
        {
            Some(*v as i128)
        }
        (Scalar::Decimal(DecimalScalar::Decimal128(v, s)), DataType::Decimal(expected))
            if s.scale() == expected.scale() =>
        {
            Some(*v)
        }
        _ => None,
    }
}

/// Builds the two-stage dense sum pipeline over the existing input streams of `pipeline`:
///
/// ```text
/// Input x M ──► DenseSumIngest x M ──► resize(reducers) barrier ──► DenseSumEmit x reducers
/// ```
pub fn build_dense_sum_pipeline(pipeline: &mut Pipeline, plan: DenseSumPlan) -> Result<()> {
    info!(
        "[DenseSum] mode={:?}, slots={}, key_min={}, arg_max={}, having=[{}, {}], threads={}",
        plan.mode,
        plan.slots,
        plan.key_min,
        plan.arg_max,
        plan.having.min_inclusive,
        plan.having.max_inclusive,
        plan.max_threads,
    );

    let total_work_units = match plan.mode {
        DenseSumMode::SmallRange => plan.slots.div_ceil(FINISH_SLOTS),
        DenseSumMode::PartitionedU32 | DenseSumMode::PartitionedU64 => plan.ranges(),
    };
    let reducers = plan.max_threads.clamp(1, total_work_units.max(1));
    let shared = Arc::new(DenseSumShared::new(plan.clone(), total_work_units));

    pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(AccumulatingTransformer::create(
            input,
            output,
            DenseSumIngest::new(shared.clone()),
        )))
    })?;

    // Forced resize acts as a full barrier: every `DenseSumIngest::on_finish` completes
    // before any `DenseSumEmit` sees its input port finished.
    pipeline.resize(reducers, true)?;

    pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(DenseSumEmit::create(
            input,
            output,
            shared.clone(),
        )))
    })
}

#[derive(Default, Clone, Copy)]
struct OutlierGroup {
    sum: i128,
    seen_non_null: bool,
}

impl OutlierGroup {
    fn add(&mut self, value: Option<i128>, sum_return_type: &DataType) -> Result<()> {
        if let Some(v) = value {
            let next = checked_sum_add(self.sum, v, sum_return_type)?;
            self.sum = next;
            self.seen_non_null = true;
        }
        Ok(())
    }
}

fn checked_sum_add(lhs: i128, rhs: i128, sum_return_type: &DataType) -> Result<i128> {
    match sum_return_type.remove_nullable() {
        DataType::Decimal(size) if size.can_carried_by_64() => {
            let next = lhs
                .checked_add(rhs)
                .ok_or_else(|| decimal_overflow_err::<i64>(lhs, rhs))?;
            if next > i64::DECIMAL_MAX as i128 || next < i64::DECIMAL_MIN as i128 {
                return Err(ErrorCode::Overflow(format!(
                    "Decimal overflow: {} not in [{}, {}]",
                    next,
                    i64::DECIMAL_MIN,
                    i64::DECIMAL_MAX,
                )));
            }
            Ok(next)
        }
        DataType::Decimal(size) if size.can_carried_by_128() => {
            let next = lhs
                .checked_add(rhs)
                .ok_or_else(|| decimal_overflow_err::<i128>(lhs, rhs))?;
            if !(i128::DECIMAL_MIN..=i128::DECIMAL_MAX).contains(&next) {
                return Err(ErrorCode::Overflow(format!(
                    "Decimal overflow: {} not in [{}, {}]",
                    next,
                    i128::DECIMAL_MIN,
                    i128::DECIMAL_MAX,
                )));
            }
            Ok(next)
        }
        DataType::Number(NumberDataType::Int64) => {
            Ok((lhs as i64).wrapping_add(rhs as i64) as i128)
        }
        DataType::Number(NumberDataType::UInt64) => {
            Ok((lhs as u64).wrapping_add(rhs as u64) as i128)
        }
        _ => Ok(lhs.wrapping_add(rhs)),
    }
}

fn check_final_sum_bounds(sum: i128, sum_return_type: &DataType) -> Result<()> {
    match sum_return_type.remove_nullable() {
        DataType::Decimal(size) if size.can_carried_by_64() => {
            if sum > i64::DECIMAL_MAX as i128 || sum < i64::DECIMAL_MIN as i128 {
                return Err(ErrorCode::Overflow(format!(
                    "Decimal overflow: {} not in [{}, {}]",
                    sum,
                    i64::DECIMAL_MIN,
                    i64::DECIMAL_MAX,
                )));
            }
            Ok(())
        }
        DataType::Decimal(size) if size.can_carried_by_128() => {
            if !(i128::DECIMAL_MIN..=i128::DECIMAL_MAX).contains(&sum) {
                return Err(ErrorCode::Overflow(format!(
                    "Decimal overflow: {} not in [{}, {}]",
                    sum,
                    i128::DECIMAL_MIN,
                    i128::DECIMAL_MAX,
                )));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cold]
#[inline(never)]
fn decimal_overflow_err<T: Decimal>(lhs: i128, rhs: i128) -> ErrorCode {
    ErrorCode::Overflow(format!(
        "Decimal overflow: {} + {} not in [{}, {}]",
        lhs,
        rhs,
        T::DECIMAL_MIN,
        T::DECIMAL_MAX,
    ))
}

type RangeOutliers = Vec<Mutex<Vec<(u32, Option<i128>)>>>;

enum DenseModeState {
    SmallRange {
        totals: Vec<AtomicU32>,
        /// Exact count of `2^32` wrap-arounds observed per slot under concurrent `fetch_add`.
        carries: Mutex<HashMap<usize, u64>>,
        /// Cold fallback for unexpected in-range rows with `arg <= 0`, `arg > u32::MAX`, or `NULL`.
        in_range_outliers: Mutex<HashMap<usize, OutlierGroup>>,
        has_carries_or_outliers: AtomicBool,
    },
    PartitionedU32 {
        range_runs: Vec<Mutex<Vec<Vec<u32>>>>,
        range_outliers: RangeOutliers,
        has_range_outliers: AtomicBool,
    },
    PartitionedU64 {
        range_runs: Vec<Mutex<Vec<Vec<u64>>>>,
        range_outliers: RangeOutliers,
        has_range_outliers: AtomicBool,
    },
}

struct DenseSumShared {
    plan: DenseSumPlan,
    mode_state: DenseModeState,
    out_of_range_outliers: Mutex<HashMap<Option<i128>, OutlierGroup>>,
    has_out_of_range: AtomicBool,
    total_work_units: usize,
    next_work: AtomicUsize,
}

impl DenseSumShared {
    fn new(plan: DenseSumPlan, total_work_units: usize) -> Self {
        let mode_state = match plan.mode {
            DenseSumMode::SmallRange => {
                let mut totals = Vec::with_capacity(plan.slots);
                totals.resize_with(plan.slots, || AtomicU32::new(0));
                DenseModeState::SmallRange {
                    totals,
                    carries: Mutex::new(HashMap::new()),
                    in_range_outliers: Mutex::new(HashMap::new()),
                    has_carries_or_outliers: AtomicBool::new(false),
                }
            }
            DenseSumMode::PartitionedU32 => {
                let ranges = plan.ranges();
                DenseModeState::PartitionedU32 {
                    range_runs: (0..ranges).map(|_| Mutex::new(Vec::new())).collect(),
                    range_outliers: (0..ranges).map(|_| Mutex::new(Vec::new())).collect(),
                    has_range_outliers: AtomicBool::new(false),
                }
            }
            DenseSumMode::PartitionedU64 => {
                let ranges = plan.ranges();
                DenseModeState::PartitionedU64 {
                    range_runs: (0..ranges).map(|_| Mutex::new(Vec::new())).collect(),
                    range_outliers: (0..ranges).map(|_| Mutex::new(Vec::new())).collect(),
                    has_range_outliers: AtomicBool::new(false),
                }
            }
        };

        Self {
            plan,
            mode_state,
            out_of_range_outliers: Mutex::new(HashMap::new()),
            has_out_of_range: AtomicBool::new(false),
            total_work_units,
            next_work: AtomicUsize::new(0),
        }
    }
}

enum LocalSplit {
    SmallRange,
    PartitionedU32 {
        runs: Vec<Vec<Vec<u32>>>,
        range_outliers: Vec<Vec<(u32, Option<i128>)>>,
    },
    PartitionedU64 {
        runs: Vec<Vec<Vec<u64>>>,
        range_outliers: Vec<Vec<(u32, Option<i128>)>>,
    },
}

struct DenseSumIngest {
    shared: Arc<DenseSumShared>,
    local: LocalSplit,
    local_out_of_range: HashMap<Option<i128>, OutlierGroup>,
    key_scratch: Vec<i128>,
    arg_scratch: Vec<i128>,
}

impl DenseSumIngest {
    fn new(shared: Arc<DenseSumShared>) -> Self {
        let local = match shared.plan.mode {
            DenseSumMode::SmallRange => LocalSplit::SmallRange,
            DenseSumMode::PartitionedU32 => {
                let ranges = shared.plan.ranges();
                LocalSplit::PartitionedU32 {
                    runs: (0..ranges).map(|_| Vec::new()).collect(),
                    range_outliers: (0..ranges).map(|_| Vec::new()).collect(),
                }
            }
            DenseSumMode::PartitionedU64 => {
                let ranges = shared.plan.ranges();
                LocalSplit::PartitionedU64 {
                    runs: (0..ranges).map(|_| Vec::new()).collect(),
                    range_outliers: (0..ranges).map(|_| Vec::new()).collect(),
                }
            }
        };
        Self {
            shared,
            local,
            local_out_of_range: HashMap::new(),
            key_scratch: Vec::new(),
            arg_scratch: Vec::new(),
        }
    }

    #[cold]
    fn record_out_of_range(&mut self, key: Option<i128>, value: Option<i128>) -> Result<()> {
        let entry = self.local_out_of_range.entry(key).or_default();
        entry.add(value, &self.shared.plan.sum_return_type)
    }

    #[cold]
    fn record_small_range_carry(&self, offset: usize) {
        let DenseModeState::SmallRange {
            carries,
            has_carries_or_outliers,
            ..
        } = &self.shared.mode_state
        else {
            unreachable!()
        };
        has_carries_or_outliers.store(true, Ordering::Relaxed);
        *carries.lock().entry(offset).or_insert(0) += 1;
    }

    #[cold]
    fn record_small_range_outlier(&self, offset: usize, value: Option<i128>) -> Result<()> {
        let DenseModeState::SmallRange {
            in_range_outliers,
            has_carries_or_outliers,
            ..
        } = &self.shared.mode_state
        else {
            unreachable!()
        };
        has_carries_or_outliers.store(true, Ordering::Relaxed);
        let mut guard = in_range_outliers.lock();
        guard
            .entry(offset)
            .or_default()
            .add(value, &self.shared.plan.sum_return_type)
    }

    fn ingest_i64_keys_i64_args(&mut self, keys: &[i64], args: &[i64]) -> Result<()> {
        let base_ord = self.shared.plan.ordered_base_u64();
        let slots_u64 = self.shared.plan.slots as u64;
        let top_i64 = self.shared.plan.arg_max.min(i64::MAX as i128) as i64;
        let n = keys.len();

        match self.shared.plan.mode {
            DenseSumMode::SmallRange => {
                let shared = Arc::clone(&self.shared);
                let DenseModeState::SmallRange { totals, .. } = &shared.mode_state else {
                    unreachable!()
                };
                let max_u32 = u32::MAX as i64;
                for i in 0..n {
                    let k = keys[i];
                    let v = args[i];
                    let off = ((k as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                    if off >= slots_u64 {
                        self.record_out_of_range(Some(k as i128), Some(v as i128))?;
                        continue;
                    }
                    if v <= 0 || v > max_u32 {
                        self.record_small_range_outlier(off as usize, Some(v as i128))?;
                        continue;
                    }
                    let delta = v as u32;
                    let old = totals[off as usize].fetch_add(delta, Ordering::Relaxed);
                    if old > u32::MAX - delta {
                        self.record_small_range_carry(off as usize);
                    }
                }
            }
            DenseSumMode::PartitionedU32 => {
                let mut i = 0usize;
                while i < n {
                    let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                    if off >= slots_u64 {
                        self.record_out_of_range(Some(keys[i] as i128), Some(args[i] as i128))?;
                        i += 1;
                        continue;
                    }
                    let range = (off >> RANGE_BITS) as usize;
                    let LocalSplit::PartitionedU32 {
                        runs,
                        range_outliers,
                    } = &mut self.local
                    else {
                        unreachable!()
                    };
                    let range_runs = &mut runs[range];
                    if !range_runs.last().is_some_and(|r| r.len() < RUN_CAPACITY) {
                        range_runs.push(Vec::with_capacity(RUN_CAPACITY));
                    }
                    let run = range_runs.last_mut().unwrap();
                    let range_out = &mut range_outliers[range];
                    while i < n && run.len() < RUN_CAPACITY {
                        let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                        if off >= slots_u64 || (off >> RANGE_BITS) as usize != range {
                            break;
                        }
                        let v = args[i];
                        if v <= 0 || v > top_i64 {
                            range_out.push(((off as usize & RANGE_MASK) as u32, Some(v as i128)));
                            i += 1;
                            continue;
                        }
                        run.push(((v as u32) << RANGE_BITS) | (off as u32 & RANGE_MASK as u32));
                        i += 1;
                    }
                }
            }
            DenseSumMode::PartitionedU64 => {
                let mut i = 0usize;
                while i < n {
                    let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                    if off >= slots_u64 {
                        self.record_out_of_range(Some(keys[i] as i128), Some(args[i] as i128))?;
                        i += 1;
                        continue;
                    }
                    let range = (off >> RANGE_BITS) as usize;
                    let LocalSplit::PartitionedU64 {
                        runs,
                        range_outliers,
                    } = &mut self.local
                    else {
                        unreachable!()
                    };
                    let range_runs = &mut runs[range];
                    if !range_runs.last().is_some_and(|r| r.len() < RUN_CAPACITY) {
                        range_runs.push(Vec::with_capacity(RUN_CAPACITY));
                    }
                    let run = range_runs.last_mut().unwrap();
                    let range_out = &mut range_outliers[range];
                    while i < n && run.len() < RUN_CAPACITY {
                        let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                        if off >= slots_u64 || (off >> RANGE_BITS) as usize != range {
                            break;
                        }
                        let v = args[i];
                        if v <= 0 || v > top_i64 {
                            range_out.push(((off as usize & RANGE_MASK) as u32, Some(v as i128)));
                            i += 1;
                            continue;
                        }
                        run.push(((v as u64) << RANGE_BITS) | (off & RANGE_MASK as u64));
                        i += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// Zero-decode fast path when `keys` is plain `Int64` and `args` is dictionary-encoded
    /// `Decimal64`/`Int64` (such as Parquet dictionary-encoded `l_quantity`).
    fn ingest_i64_keys_dict_i64_args<K: Copy + Into<u64>>(
        &mut self,
        keys: &[i64],
        arg_codes: &[K],
        dict: &[i64],
    ) -> Result<()> {
        let base_ord = self.shared.plan.ordered_base_u64();
        let slots_u64 = self.shared.plan.slots as u64;
        let top_i64 = self.shared.plan.arg_max.min(i64::MAX as i128) as i64;
        let n = keys.len();

        // Pre-validate and pre-shift the small dictionary once per block.
        if self.shared.plan.mode == DenseSumMode::PartitionedU32
            && dict.iter().all(|&v| v > 0 && v <= top_i64)
        {
            let shifted: Vec<u32> = dict.iter().map(|&v| (v as u32) << RANGE_BITS).collect();
            let mut i = 0usize;
            while i < n {
                let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                if off >= slots_u64 {
                    let v = dict[arg_codes[i].into() as usize];
                    self.record_out_of_range(Some(keys[i] as i128), Some(v as i128))?;
                    i += 1;
                    continue;
                }
                let range = (off >> RANGE_BITS) as usize;
                let LocalSplit::PartitionedU32 { runs, .. } = &mut self.local else {
                    unreachable!()
                };
                let range_runs = &mut runs[range];
                if !range_runs.last().is_some_and(|r| r.len() < RUN_CAPACITY) {
                    range_runs.push(Vec::with_capacity(RUN_CAPACITY));
                }
                let run = range_runs.last_mut().unwrap();
                while i < n && run.len() < RUN_CAPACITY {
                    let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                    if off >= slots_u64 || (off >> RANGE_BITS) as usize != range {
                        break;
                    }
                    // SAFETY: dictionary codes are guaranteed in bounds of `dict`.
                    let hi = unsafe { *shifted.get_unchecked(arg_codes[i].into() as usize) };
                    run.push(hi | (off as u32 & RANGE_MASK as u32));
                    i += 1;
                }
            }
            return Ok(());
        }

        if self.shared.plan.mode == DenseSumMode::SmallRange
            && dict.iter().all(|&v| v > 0 && v <= u32::MAX as i64)
        {
            let shared = Arc::clone(&self.shared);
            let DenseModeState::SmallRange { totals, .. } = &shared.mode_state else {
                unreachable!()
            };
            for i in 0..n {
                let off = ((keys[i] as u64) ^ I64_SIGN_BIT).wrapping_sub(base_ord);
                // SAFETY: dictionary codes are guaranteed in bounds of `dict`.
                let v = unsafe { *dict.get_unchecked(arg_codes[i].into() as usize) };
                if off >= slots_u64 {
                    self.record_out_of_range(Some(keys[i] as i128), Some(v as i128))?;
                    continue;
                }
                let delta = v as u32;
                let old = totals[off as usize].fetch_add(delta, Ordering::Relaxed);
                if old > u32::MAX - delta {
                    self.record_small_range_carry(off as usize);
                }
            }
            return Ok(());
        }

        // General path: materialize args into scratch and ingest.
        self.arg_scratch.clear();
        self.arg_scratch.reserve(n);
        for &c in arg_codes {
            self.arg_scratch.push(dict[c.into() as usize] as i128);
        }
        self.key_scratch.clear();
        self.key_scratch.extend(keys.iter().map(|&k| k as i128));
        self.ingest_generic_buffers(None, None)
    }

    fn ingest_generic_buffers(
        &mut self,
        key_validity: Option<&Bitmap>,
        arg_validity: Option<&Bitmap>,
    ) -> Result<()> {
        let key_min = self.shared.plan.key_min;
        let slots = self.shared.plan.slots as i128;
        let top = self.shared.plan.arg_max;
        let n = self.key_scratch.len();
        let keys = std::mem::take(&mut self.key_scratch);
        let args = std::mem::take(&mut self.arg_scratch);

        let res = (|| -> Result<()> {
            for i in 0..n {
                let key_valid = key_validity.is_none_or(|b| b.get_bit(i));
                let arg_valid = arg_validity.is_none_or(|b| b.get_bit(i));
                let val_opt = arg_valid.then_some(args[i]);
                if !key_valid {
                    self.record_out_of_range(None, val_opt)?;
                    continue;
                }
                let k = keys[i];
                let off_i128 = k - key_min;
                if off_i128 < 0 || off_i128 >= slots {
                    self.record_out_of_range(Some(k), val_opt)?;
                    continue;
                }
                let off = off_i128 as usize;
                match self.shared.plan.mode {
                    DenseSumMode::SmallRange => {
                        let Some(v) = val_opt else {
                            self.record_small_range_outlier(off, None)?;
                            continue;
                        };
                        if v <= 0 || v > u32::MAX as i128 {
                            self.record_small_range_outlier(off, Some(v))?;
                            continue;
                        }
                        let DenseModeState::SmallRange { totals, .. } = &self.shared.mode_state
                        else {
                            unreachable!()
                        };
                        let delta = v as u32;
                        let old = totals[off].fetch_add(delta, Ordering::Relaxed);
                        if old > u32::MAX - delta {
                            self.record_small_range_carry(off);
                        }
                    }
                    DenseSumMode::PartitionedU32 => {
                        let range = off >> RANGE_BITS;
                        let at = (off & RANGE_MASK) as u32;
                        let LocalSplit::PartitionedU32 {
                            runs,
                            range_outliers,
                        } = &mut self.local
                        else {
                            unreachable!()
                        };
                        match val_opt {
                            Some(v) if v > 0 && v <= top => {
                                let range_runs = &mut runs[range];
                                if !range_runs.last().is_some_and(|r| r.len() < RUN_CAPACITY) {
                                    range_runs.push(Vec::with_capacity(RUN_CAPACITY));
                                }
                                range_runs
                                    .last_mut()
                                    .unwrap()
                                    .push(((v as u32) << RANGE_BITS) | at);
                            }
                            other => {
                                range_outliers[range].push((at, other));
                            }
                        }
                    }
                    DenseSumMode::PartitionedU64 => {
                        let range = off >> RANGE_BITS;
                        let at = (off & RANGE_MASK) as u32;
                        let LocalSplit::PartitionedU64 {
                            runs,
                            range_outliers,
                        } = &mut self.local
                        else {
                            unreachable!()
                        };
                        match val_opt {
                            Some(v) if v > 0 && v <= top => {
                                let range_runs = &mut runs[range];
                                if !range_runs.last().is_some_and(|r| r.len() < RUN_CAPACITY) {
                                    range_runs.push(Vec::with_capacity(RUN_CAPACITY));
                                }
                                range_runs
                                    .last_mut()
                                    .unwrap()
                                    .push(((v as u64) << RANGE_BITS) | at as u64);
                            }
                            other => {
                                range_outliers[range].push((at, other));
                            }
                        }
                    }
                }
            }
            Ok(())
        })();

        self.key_scratch = keys;
        self.arg_scratch = args;
        res
    }
}

fn strip_nullable_entry(entry: &BlockEntry) -> (Option<&Column>, Option<&Bitmap>) {
    match entry {
        BlockEntry::Column(Column::Nullable(nullable)) => {
            let v = nullable.validity();
            let validity = (v.null_count() > 0).then_some(v);
            (Some(nullable.column()), validity)
        }
        BlockEntry::Column(col) => (Some(col), None),
        BlockEntry::Const(_, _, _) => (None, None),
    }
}

fn i64_slice_of_arg(column: &Column) -> Option<&[i64]> {
    match column {
        Column::Decimal(DecimalColumn::Decimal64(buf, _))
        | Column::Number(NumberColumn::Int64(buf)) => Some(buf.as_slice()),
        _ => None,
    }
}

fn read_keys_to_i128(entry: &BlockEntry, out: &mut Vec<i128>) -> Result<Option<Bitmap>> {
    out.clear();
    let col = entry.to_column().decode_owned();
    let (inner, validity) = match &col {
        Column::Nullable(n) => {
            let v = n.validity();
            (n.column(), (v.null_count() > 0).then(|| v.clone()))
        }
        Column::Null { len } => {
            out.resize(*len, 0);
            return Ok(Some(Bitmap::new_zeroed(*len)));
        }
        other => (other, None),
    };
    match inner {
        Column::Number(NumberColumn::Int32(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::Int64(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::UInt32(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::UInt64(b)) => out.extend(b.iter().map(|&v| v as i128)),
        other => {
            return Err(ErrorCode::Internal(format!(
                "DenseSum unsupported key column type: {:?}",
                other.data_type()
            )));
        }
    }
    Ok(validity)
}

fn read_args_to_i128(entry: &BlockEntry, out: &mut Vec<i128>) -> Result<Option<Bitmap>> {
    out.clear();
    let col = entry.to_column().decode_owned();
    let (inner, validity) = match &col {
        Column::Nullable(n) => {
            let v = n.validity();
            (n.column(), (v.null_count() > 0).then(|| v.clone()))
        }
        Column::Null { len } => {
            out.resize(*len, 0);
            return Ok(Some(Bitmap::new_zeroed(*len)));
        }
        other => (other, None),
    };
    match inner {
        Column::Number(NumberColumn::Int8(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::Int16(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::Int32(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::Int64(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::UInt8(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::UInt16(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::UInt32(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Number(NumberColumn::UInt64(b)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Decimal(DecimalColumn::Decimal64(b, _)) => out.extend(b.iter().map(|&v| v as i128)),
        Column::Decimal(DecimalColumn::Decimal128(b, _)) => out.extend(b.iter().copied()),
        other => {
            return Err(ErrorCode::Internal(format!(
                "DenseSum unsupported arg column type: {:?}",
                other.data_type()
            )));
        }
    }
    Ok(validity)
}

impl AccumulatingTransform for DenseSumIngest {
    const NAME: &'static str = "DenseSumIngest";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        if block.num_rows() == 0 {
            return Ok(vec![]);
        }
        let key_entry = block.get_by_offset(self.shared.plan.key_index);
        let arg_entry = block.get_by_offset(self.shared.plan.arg_index);

        let (key_col, key_val) = strip_nullable_entry(key_entry);
        let (arg_col, arg_val) = strip_nullable_entry(arg_entry);

        // Hot zero-copy paths for non-null `Int64` keys with plain or dictionary `Decimal64`/`Int64` args.
        if key_val.is_none()
            && arg_val.is_none()
            && let Some(Column::Number(NumberColumn::Int64(key_buf))) = key_col
        {
            if let Some(arg_col) = arg_col {
                if let Some(arg_slice) = i64_slice_of_arg(arg_col) {
                    self.ingest_i64_keys_i64_args(key_buf.as_slice(), arg_slice)?;
                    return Ok(vec![]);
                }
                if let Column::Encoded(EncodedColumn::Dict(dict_col)) = arg_col
                    && let Some(dict_slice) = i64_slice_of_arg(&dict_col.values)
                {
                    with_narrow_buffer!(&dict_col.keys, |codes| {
                        self.ingest_i64_keys_dict_i64_args(
                            key_buf.as_slice(),
                            codes.as_slice(),
                            dict_slice,
                        )
                    })?;
                    return Ok(vec![]);
                }
            }
        }

        // General path supporting all integer key types, all numeric/decimal arg types,
        // FOR/Dict/Const encodings, and unexpected NULLs.
        let key_validity = read_keys_to_i128(key_entry, &mut self.key_scratch)?;
        let arg_validity = read_args_to_i128(arg_entry, &mut self.arg_scratch)?;
        self.ingest_generic_buffers(key_validity.as_ref(), arg_validity.as_ref())?;
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            // Cancelled downstream: drop thread-local buffers immediately.
            self.local = LocalSplit::SmallRange;
            self.local_out_of_range.clear();
            return Ok(vec![]);
        }

        match (&mut self.local, &self.shared.mode_state) {
            (
                LocalSplit::PartitionedU32 {
                    runs,
                    range_outliers,
                },
                DenseModeState::PartitionedU32 {
                    range_runs,
                    range_outliers: shared_outliers,
                    has_range_outliers,
                },
            ) => {
                for (r, mine) in runs.iter_mut().enumerate() {
                    if !mine.is_empty() {
                        range_runs[r].lock().append(mine);
                    }
                }
                for (r, mine) in range_outliers.iter_mut().enumerate() {
                    if !mine.is_empty() {
                        has_range_outliers.store(true, Ordering::Release);
                        shared_outliers[r].lock().append(mine);
                    }
                }
            }
            (
                LocalSplit::PartitionedU64 {
                    runs,
                    range_outliers,
                },
                DenseModeState::PartitionedU64 {
                    range_runs,
                    range_outliers: shared_outliers,
                    has_range_outliers,
                },
            ) => {
                for (r, mine) in runs.iter_mut().enumerate() {
                    if !mine.is_empty() {
                        range_runs[r].lock().append(mine);
                    }
                }
                for (r, mine) in range_outliers.iter_mut().enumerate() {
                    if !mine.is_empty() {
                        has_range_outliers.store(true, Ordering::Release);
                        shared_outliers[r].lock().append(mine);
                    }
                }
            }
            _ => {}
        }

        if !self.local_out_of_range.is_empty() {
            self.shared.has_out_of_range.store(true, Ordering::Release);
            let mut global = self.shared.out_of_range_outliers.lock();
            for (k, g) in self.local_out_of_range.drain() {
                let entry = global.entry(k).or_default();
                if g.seen_non_null {
                    entry.add(Some(g.sum), &self.shared.plan.sum_return_type)?;
                }
            }
        }

        Ok(vec![])
    }
}

struct EmitBatchBuilder {
    keys: Vec<i128>,
    key_valid: Option<MutableBitmap>,
    sums: Vec<i128>,
    sum_valid: Option<MutableBitmap>,
    key_type: DenseKeyType,
    key_nullable: bool,
    sum_return_type: DataType,
    max_block_rows: usize,
}

impl EmitBatchBuilder {
    fn new(plan: &DenseSumPlan) -> Self {
        Self {
            keys: Vec::new(),
            key_valid: None,
            sums: Vec::new(),
            sum_valid: None,
            key_type: plan.key_type,
            key_nullable: plan.key_nullable,
            sum_return_type: plan.sum_return_type.clone(),
            max_block_rows: plan.max_block_rows,
        }
    }

    #[inline]
    fn push_non_null(&mut self, key: i128, sum: i128) {
        if let Some(kv) = &mut self.key_valid {
            kv.push(true);
        }
        if let Some(sv) = &mut self.sum_valid {
            sv.push(true);
        }
        self.keys.push(key);
        self.sums.push(sum);
    }

    fn push_opt(&mut self, key: Option<i128>, sum: Option<i128>) {
        let len = self.keys.len();
        match key {
            Some(k) => {
                if let Some(kv) = &mut self.key_valid {
                    kv.push(true);
                }
                self.keys.push(k);
            }
            None => {
                let kv = self
                    .key_valid
                    .get_or_insert_with(|| MutableBitmap::from_len_set(len));
                kv.push(false);
                self.keys.push(0);
            }
        }
        match sum {
            Some(s) => {
                if let Some(sv) = &mut self.sum_valid {
                    sv.push(true);
                }
                self.sums.push(s);
            }
            None => {
                let sv = self
                    .sum_valid
                    .get_or_insert_with(|| MutableBitmap::from_len_set(len));
                sv.push(false);
                self.sums.push(0);
            }
        }
    }

    fn flush_ready(&mut self, out: &mut VecDeque<DataBlock>) -> Result<()> {
        if self.keys.len() >= self.max_block_rows {
            self.flush_all(out)?;
        }
        Ok(())
    }

    fn flush_all(&mut self, out: &mut VecDeque<DataBlock>) -> Result<()> {
        if self.keys.is_empty() {
            return Ok(());
        }
        let keys = std::mem::take(&mut self.keys);
        let key_valid = self.key_valid.take().map(Bitmap::from);
        let sums = std::mem::take(&mut self.sums);
        let sum_valid = self.sum_valid.take().map(Bitmap::from);

        let sum_col = build_sum_column(sums, sum_valid, &self.sum_return_type)?;
        let key_col = build_key_column(keys, key_valid, self.key_type, self.key_nullable);

        // `AggregateFinal::output_schema` order: aggregate functions first, then group keys.
        let block = DataBlock::new_from_columns(vec![sum_col, key_col]);
        if block.num_rows() > self.max_block_rows {
            out.extend(block.split_by_rows_no_tail(self.max_block_rows));
        } else {
            out.push_back(block);
        }
        Ok(())
    }
}

fn build_key_column(
    keys: Vec<i128>,
    validity: Option<Bitmap>,
    key_type: DenseKeyType,
    nullable: bool,
) -> Column {
    let base = match key_type {
        DenseKeyType::Int32 => Column::Number(NumberColumn::Int32(
            keys.into_iter().map(|k| k as i32).collect(),
        )),
        DenseKeyType::Int64 => Column::Number(NumberColumn::Int64(
            keys.into_iter().map(|k| k as i64).collect(),
        )),
        DenseKeyType::UInt32 => Column::Number(NumberColumn::UInt32(
            keys.into_iter().map(|k| k as u32).collect(),
        )),
        DenseKeyType::UInt64 => Column::Number(NumberColumn::UInt64(
            keys.into_iter().map(|k| k as u64).collect(),
        )),
    };
    if nullable {
        base.wrap_nullable(validity)
    } else {
        base
    }
}

fn build_sum_column(
    sums: Vec<i128>,
    validity: Option<Bitmap>,
    return_type: &DataType,
) -> Result<Column> {
    let nullable = return_type.is_nullable();
    let base = match return_type.remove_nullable() {
        DataType::Decimal(size) if size.can_carried_by_64() => Column::Decimal(
            DecimalColumn::Decimal64(sums.into_iter().map(|v| v as i64).collect(), size),
        ),
        DataType::Decimal(size) if size.can_carried_by_128() => {
            Column::Decimal(DecimalColumn::Decimal128(sums.into(), size))
        }
        DataType::Number(NumberDataType::Int64) => Column::Number(NumberColumn::Int64(
            sums.into_iter().map(|v| v as i64).collect(),
        )),
        DataType::Number(NumberDataType::UInt64) => Column::Number(NumberColumn::UInt64(
            sums.into_iter().map(|v| v as u64).collect(),
        )),
        other => {
            return Err(ErrorCode::Internal(format!(
                "DenseSum unsupported return type: {other:?}"
            )));
        }
    };
    Ok(if nullable {
        base.wrap_nullable(validity)
    } else {
        base
    })
}

struct DenseSumEmit {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<DenseSumShared>,
    input_finished: bool,
    done: bool,
    output_blocks: VecDeque<DataBlock>,
    batch: EmitBatchBuilder,
    sums_u32: Vec<u32>,
    sums_u64: Vec<u64>,
}

impl DenseSumEmit {
    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        shared: Arc<DenseSumShared>,
    ) -> Box<dyn Processor> {
        let batch = EmitBatchBuilder::new(&shared.plan);
        Box::new(Self {
            input,
            output,
            shared,
            input_finished: false,
            done: false,
            output_blocks: VecDeque::new(),
            batch,
            sums_u32: Vec::new(),
            sums_u64: Vec::new(),
        })
    }

    fn emit_small_range_chunk(&mut self, chunk_idx: usize) -> Result<()> {
        let DenseModeState::SmallRange {
            totals,
            carries,
            in_range_outliers,
            has_carries_or_outliers,
        } = &self.shared.mode_state
        else {
            unreachable!()
        };
        let from = chunk_idx * FINISH_SLOTS;
        let to = (from + FINISH_SLOTS).min(self.shared.plan.slots);
        let key_min = self.shared.plan.key_min;
        let having = self.shared.plan.having;
        let sum_ty = &self.shared.plan.sum_return_type;

        if !has_carries_or_outliers.load(Ordering::Acquire) {
            if let Some((lo_u32, hi_u32)) = having.u32_range() {
                let span = hi_u32 - lo_u32;
                let base = key_min + from as i128;
                for (i, slot) in totals[from..to].iter().enumerate() {
                    let sum = slot.load(Ordering::Relaxed);
                    if sum.wrapping_sub(lo_u32) <= span {
                        self.batch.push_non_null(base + i as i128, sum as i128);
                    }
                }
            }
            return Ok(());
        }

        let carries_guard = carries.lock();
        let outliers_guard = in_range_outliers.lock();
        for (i, slot) in totals[from..to].iter().enumerate() {
            let off = from + i;
            let base_sum = slot.load(Ordering::Relaxed) as u64;
            let wrap_count = carries_guard.get(&off).copied().unwrap_or(0);
            let outlier = outliers_guard.get(&off).copied();
            if base_sum == 0 && wrap_count == 0 && outlier.is_none() {
                continue;
            }
            let key = key_min + off as i128;
            let mut total = (base_sum as i128) + ((wrap_count as i128) << 32);
            let mut seen_non_null = base_sum > 0 || wrap_count > 0;
            if let Some(o) = outlier
                && o.seen_non_null
            {
                total = checked_sum_add(total, o.sum, sum_ty)?;
                seen_non_null = true;
            }
            if seen_non_null {
                check_final_sum_bounds(total, sum_ty)?;
                if having.matches_i128(total) {
                    self.batch.push_non_null(key, total);
                }
            } else if having.is_unbounded() {
                self.batch.push_opt(Some(key), None);
            }
        }
        Ok(())
    }

    fn emit_partitioned_u32_range(&mut self, range_idx: usize) -> Result<()> {
        let DenseModeState::PartitionedU32 {
            range_runs,
            range_outliers,
            has_range_outliers,
        } = &self.shared.mode_state
        else {
            unreachable!()
        };
        let from = range_idx << RANGE_BITS;
        let range_len = (self.shared.plan.slots - from).min(RANGE_SLOTS);
        let runs = std::mem::take(&mut *range_runs[range_idx].lock());
        let outliers = if has_range_outliers.load(Ordering::Acquire) {
            std::mem::take(&mut *range_outliers[range_idx].lock())
        } else {
            Vec::new()
        };
        if runs.is_empty() && outliers.is_empty() {
            return Ok(());
        }

        if self.sums_u32.len() < range_len {
            self.sums_u32.resize(range_len, 0);
        }
        let sums = &mut self.sums_u32[..range_len];
        sums.fill(0);

        let mut carry = 0u64;
        for run in &runs {
            for &packed in run {
                let at = (packed as usize) & RANGE_MASK;
                let next = sums[at] as u64 + (packed >> RANGE_BITS) as u64;
                carry |= next >> 32;
                sums[at] = next as u32;
            }
        }

        let having = self.shared.plan.having;
        let base = self.shared.plan.key_min + from as i128;

        if carry == 0 && outliers.is_empty() {
            drop(runs);
            if let Some((lo_u32, hi_u32)) = having.u32_range() {
                let span = hi_u32 - lo_u32;
                for (i, &sum) in sums.iter().enumerate() {
                    if sum.wrapping_sub(lo_u32) <= span {
                        self.batch.push_non_null(base + i as i128, sum as i128);
                    }
                }
            }
            return Ok(());
        }

        // Exact i128 re-reduction for this range when a 32-bit carry or outlier occurred.
        let sum_ty = &self.shared.plan.sum_return_type;
        let mut exact = vec![(0i128, false, false); range_len];
        for run in runs {
            for packed in run {
                let at = (packed as usize) & RANGE_MASK;
                let val = (packed >> RANGE_BITS) as i128;
                let slot = &mut exact[at];
                slot.0 = checked_sum_add(slot.0, val, sum_ty)?;
                slot.1 = true;
                slot.2 = true;
            }
        }
        for (at, val_opt) in outliers {
            let slot = &mut exact[at as usize];
            slot.1 = true;
            if let Some(val) = val_opt {
                slot.0 = checked_sum_add(slot.0, val, sum_ty)?;
                slot.2 = true;
            }
        }
        for (i, (sum, seen_key, seen_non_null)) in exact.into_iter().enumerate() {
            if !seen_key {
                continue;
            }
            if seen_non_null {
                check_final_sum_bounds(sum, sum_ty)?;
                if having.matches_i128(sum) {
                    self.batch.push_non_null(base + i as i128, sum);
                }
            } else if having.is_unbounded() {
                self.batch.push_opt(Some(base + i as i128), None);
            }
        }
        Ok(())
    }

    fn emit_partitioned_u64_range(&mut self, range_idx: usize) -> Result<()> {
        let DenseModeState::PartitionedU64 {
            range_runs,
            range_outliers,
            has_range_outliers,
        } = &self.shared.mode_state
        else {
            unreachable!()
        };
        let from = range_idx << RANGE_BITS;
        let range_len = (self.shared.plan.slots - from).min(RANGE_SLOTS);
        let runs = std::mem::take(&mut *range_runs[range_idx].lock());
        let outliers = if has_range_outliers.load(Ordering::Acquire) {
            std::mem::take(&mut *range_outliers[range_idx].lock())
        } else {
            Vec::new()
        };
        if runs.is_empty() && outliers.is_empty() {
            return Ok(());
        }

        if self.sums_u64.len() < range_len {
            self.sums_u64.resize(range_len, 0);
        }
        let sums = &mut self.sums_u64[..range_len];
        sums.fill(0);

        let mut overflow = false;
        for run in &runs {
            for &packed in run {
                let at = (packed as usize) & RANGE_MASK;
                let (next, wrapped) = sums[at].overflowing_add(packed >> RANGE_BITS);
                overflow |= wrapped;
                sums[at] = next;
            }
        }

        let having = self.shared.plan.having;
        let base = self.shared.plan.key_min + from as i128;
        let sum_ty = &self.shared.plan.sum_return_type;
        let is_decimal64 = matches!(
            sum_ty.remove_nullable(),
            DataType::Decimal(size) if size.can_carried_by_64()
        );
        let is_signed_i64 = matches!(
            sum_ty.remove_nullable(),
            DataType::Number(NumberDataType::Int64)
        );
        if is_signed_i64 && !overflow {
            overflow = sums.iter().any(|&s| s > i64::MAX as u64);
        }

        if !overflow && outliers.is_empty() {
            drop(runs);
            if is_decimal64 {
                for &sum in sums.iter() {
                    if sum > i64::DECIMAL_MAX as u64 {
                        return Err(ErrorCode::Overflow(format!(
                            "Decimal overflow: {} not in [{}, {}]",
                            sum,
                            i64::DECIMAL_MIN,
                            i64::DECIMAL_MAX,
                        )));
                    }
                }
            }
            if let Some((lo_u64, hi_u64)) = having.u64_range() {
                let span = hi_u64 - lo_u64;
                for (i, &sum) in sums.iter().enumerate() {
                    if sum.wrapping_sub(lo_u64) <= span {
                        self.batch.push_non_null(base + i as i128, sum as i128);
                    }
                }
            }
            return Ok(());
        }

        let mut exact = vec![(0i128, false, false); range_len];
        for run in runs {
            for packed in run {
                let at = (packed as usize) & RANGE_MASK;
                let val = (packed >> RANGE_BITS) as i128;
                let slot = &mut exact[at];
                slot.0 = checked_sum_add(slot.0, val, sum_ty)?;
                slot.1 = true;
                slot.2 = true;
            }
        }
        for (at, val_opt) in outliers {
            let slot = &mut exact[at as usize];
            slot.1 = true;
            if let Some(val) = val_opt {
                slot.0 = checked_sum_add(slot.0, val, sum_ty)?;
                slot.2 = true;
            }
        }
        for (i, (sum, seen_key, seen_non_null)) in exact.into_iter().enumerate() {
            if !seen_key {
                continue;
            }
            if seen_non_null {
                check_final_sum_bounds(sum, sum_ty)?;
                if having.matches_i128(sum) {
                    self.batch.push_non_null(base + i as i128, sum);
                }
            } else if having.is_unbounded() {
                self.batch.push_opt(Some(base + i as i128), None);
            }
        }
        Ok(())
    }

    fn emit_out_of_range_outliers(&mut self) -> Result<()> {
        if !self.shared.has_out_of_range.load(Ordering::Acquire) {
            return Ok(());
        }
        let outliers = std::mem::take(&mut *self.shared.out_of_range_outliers.lock());
        let having = self.shared.plan.having;
        let sum_ty = &self.shared.plan.sum_return_type;
        for (key, group) in outliers {
            if group.seen_non_null {
                check_final_sum_bounds(group.sum, sum_ty)?;
                if having.matches_i128(group.sum) {
                    self.batch.push_opt(key, Some(group.sum));
                }
            } else if having.is_unbounded() {
                self.batch.push_opt(key, None);
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Processor for DenseSumEmit {
    fn name(&self) -> String {
        "DenseSumEmit".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(block) = self.output_blocks.pop_front() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }

        if !self.input_finished {
            if self.input.is_finished() {
                self.input_finished = true;
            } else if self.input.has_data() {
                let _ = self.input.pull_data();
                self.input.set_need_data();
                return Ok(Event::NeedData);
            } else {
                self.input.set_need_data();
                return Ok(Event::NeedData);
            }
        }

        if self.done {
            self.output.finish();
            return Ok(Event::Finished);
        }

        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        let total = self.shared.total_work_units;
        // One extra work unit (`idx == total`) drains any out-of-range/NULL key outliers.
        let total_with_outliers = total + 1;

        while self.output_blocks.is_empty() {
            check_interrupt()?;
            let idx = self.shared.next_work.fetch_add(1, Ordering::Relaxed);
            if idx >= total_with_outliers {
                self.batch.flush_all(&mut self.output_blocks)?;
                self.done = true;
                break;
            }
            if idx == total {
                self.emit_out_of_range_outliers()?;
            } else {
                match self.shared.plan.mode {
                    DenseSumMode::SmallRange => self.emit_small_range_chunk(idx)?,
                    DenseSumMode::PartitionedU32 => self.emit_partitioned_u32_range(idx)?,
                    DenseSumMode::PartitionedU64 => self.emit_partitioned_u64_range(idx)?,
                }
            }
            self.batch.flush_ready(&mut self.output_blocks)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    use databend_common_base::base::Progress;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::NarrowBuffer;
    use databend_common_pipeline::sources::BlocksSource;

    use super::*;
    use crate::pipelines::executor::ExecutorSettings;
    use crate::pipelines::executor::PipelinePullingExecutor;

    fn col_ref(id: usize, data_type: DataType) -> RemoteExpr {
        RemoteExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: format!("col_{id}"),
        }
    }

    fn const_expr(scalar: Scalar, data_type: DataType) -> RemoteExpr {
        RemoteExpr::Constant {
            span: None,
            scalar,
            data_type,
        }
    }

    fn fn_call(name: &str, args: Vec<RemoteExpr>, return_type: DataType) -> RemoteExpr {
        RemoteExpr::FunctionCall {
            span: None,
            id: Box::new(FunctionID::Builtin {
                name: name.to_string(),
                id: 0,
            }),
            generics: vec![],
            args,
            return_type,
        }
    }

    fn cast_expr(expr: RemoteExpr, dest_type: DataType) -> RemoteExpr {
        RemoteExpr::Cast {
            span: None,
            is_try: false,
            expr: Box::new(expr),
            dest_type,
        }
    }

    async fn run_dense_sum(
        blocks: Vec<DataBlock>,
        plan: DenseSumPlan,
        streams: usize,
    ) -> Result<Vec<DataBlock>> {
        let _fixture = crate::test_kits::TestFixture::setup().await?;
        let queue = Arc::new(StdMutex::new(VecDeque::from(blocks)));
        let scan_progress = Arc::new(Progress::create());
        let mut pipeline = Pipeline::create();
        pipeline.add_source(
            |output| BlocksSource::create(scan_progress.clone(), output, queue.clone()),
            streams,
        )?;
        build_dense_sum_pipeline(&mut pipeline, plan.clone())?;
        pipeline.set_max_threads(plan.max_threads);

        let settings = ExecutorSettings {
            query_id: Arc::new("dense_sum_test".to_string()),
            max_threads: plan.max_threads as u64,
            max_execute_time_in_seconds: Duration::from_secs(60),
            executor_node_id: String::new(),
            perf_event_groups: vec![],
        };
        let mut executor = PipelinePullingExecutor::try_create(pipeline, settings)?;
        executor.start();
        let mut out = Vec::new();
        while let Some(block) = executor.pull_data().await? {
            if block.num_rows() > 0 {
                out.push(block);
            }
        }
        Ok(out)
    }

    fn collect_results(blocks: &[DataBlock]) -> BTreeMap<Option<i128>, Option<i128>> {
        let mut map = BTreeMap::new();
        for block in blocks {
            let sum_col = block.get_by_offset(0).to_column();
            let key_col = block.get_by_offset(1).to_column();
            for row in 0..block.num_rows() {
                let sum_val = match sum_col.index(row).unwrap() {
                    ScalarRef::Null => None,
                    ScalarRef::Decimal(DecimalScalar::Decimal64(v, _)) => Some(v as i128),
                    ScalarRef::Decimal(DecimalScalar::Decimal128(v, _)) => Some(v),
                    ScalarRef::Number(NumberScalar::Int64(v)) => Some(v as i128),
                    ScalarRef::Number(NumberScalar::UInt64(v)) => Some(v as i128),
                    other => panic!("unexpected sum value: {other:?}"),
                };
                let key_val = match key_col.index(row).unwrap() {
                    ScalarRef::Null => None,
                    ScalarRef::Number(NumberScalar::Int32(v)) => Some(v as i128),
                    ScalarRef::Number(NumberScalar::Int64(v)) => Some(v as i128),
                    ScalarRef::Number(NumberScalar::UInt32(v)) => Some(v as i128),
                    ScalarRef::Number(NumberScalar::UInt64(v)) => Some(v as i128),
                    other => panic!("unexpected key value: {other:?}"),
                };
                let prev = map.insert(key_val, sum_val);
                assert!(prev.is_none(), "duplicate group key emitted: {key_val:?}");
            }
        }
        map
    }

    #[test]
    fn test_having_bound_extraction() {
        let dec_18_2 = DecimalSize::new_unchecked(18, 2);
        let sum_ty = DataType::Decimal(dec_18_2).wrap_nullable();
        let col0 = col_ref(0, sum_ty.clone());

        // `is_true(gt(col0, 300.00))`
        let gt_pred = fn_call(
            "is_true",
            vec![fn_call(
                "gt",
                vec![
                    col0.clone(),
                    const_expr(
                        Scalar::Decimal(DecimalScalar::Decimal64(30000, dec_18_2)),
                        DataType::Decimal(dec_18_2),
                    ),
                ],
                DataType::Boolean.wrap_nullable(),
            )],
            DataType::Boolean,
        );
        let b = HavingBound::from_predicates(&[gt_pred.clone()], 0, &sum_ty);
        assert_eq!(b.min_inclusive, 30001);
        assert_eq!(b.max_inclusive, i128::MAX);
        assert_eq!(b.u32_range(), Some((30001, u32::MAX)));

        // Flipped constant `300.00 <= col0` and `col0 < 500.00` (BETWEEN / compound AND).
        let gte_flipped = fn_call(
            "lte",
            vec![
                const_expr(
                    Scalar::Decimal(DecimalScalar::Decimal64(30000, dec_18_2)),
                    DataType::Decimal(dec_18_2),
                ),
                col0.clone(),
            ],
            DataType::Boolean.wrap_nullable(),
        );
        let lt_pred = fn_call(
            "lt",
            vec![
                col0.clone(),
                const_expr(
                    Scalar::Decimal(DecimalScalar::Decimal64(50000, dec_18_2)),
                    DataType::Decimal(dec_18_2),
                ),
            ],
            DataType::Boolean.wrap_nullable(),
        );
        let and_pred = fn_call("and", vec![gte_flipped, lt_pred], DataType::Boolean);
        let b = HavingBound::from_predicates(&[and_pred], 0, &sum_ty);
        assert_eq!(b.min_inclusive, 30000);
        assert_eq!(b.max_inclusive, 49999);

        // Higher-scale constant with widening Cast: `CAST(col0 AS Decimal(19, 3)) > 30.055`
        let dec_19_3 = DecimalSize::new_unchecked(19, 3);
        let widened = cast_expr(col0.clone(), DataType::Decimal(dec_19_3).wrap_nullable());
        let scale_gt = fn_call(
            "gt",
            vec![
                widened.clone(),
                const_expr(
                    Scalar::Decimal(DecimalScalar::Decimal128(30055, dec_19_3)),
                    DataType::Decimal(dec_19_3),
                ),
            ],
            DataType::Boolean.wrap_nullable(),
        );
        let b = HavingBound::from_predicates(&[scale_gt], 0, &sum_ty);
        assert_eq!(b.min_inclusive, 3006); // 30.06 > 30.055, 30.05 <= 30.055

        // Exact eq with non-multiple fractional digit -> empty!
        let scale_eq_impossible = fn_call(
            "eq",
            vec![
                widened.clone(),
                const_expr(
                    Scalar::Decimal(DecimalScalar::Decimal128(30055, dec_19_3)),
                    DataType::Decimal(dec_19_3),
                ),
            ],
            DataType::Boolean.wrap_nullable(),
        );
        let b = HavingBound::from_predicates(&[scale_eq_impossible], 0, &sum_ty);
        assert!(b.is_empty());
        assert_eq!(b.u32_range(), None);

        // Exact eq with exact multiple -> singleton!
        let scale_eq_exact = fn_call(
            "eq",
            vec![
                widened,
                const_expr(
                    Scalar::Decimal(DecimalScalar::Decimal128(30050, dec_19_3)),
                    DataType::Decimal(dec_19_3),
                ),
            ],
            DataType::Boolean.wrap_nullable(),
        );
        let b = HavingBound::from_predicates(&[scale_eq_exact], 0, &sum_ty);
        assert_eq!(b.min_inclusive, 3005);
        assert_eq!(b.max_inclusive, 3005);

        // NULL constant -> empty.
        let null_cmp = fn_call(
            "gt",
            vec![col0.clone(), const_expr(Scalar::Null, DataType::Null)],
            DataType::Boolean.wrap_nullable(),
        );
        assert!(HavingBound::from_predicates(&[null_cmp], 0, &sum_ty).is_empty());

        // Narrowing cast must be conservatively ignored (remains unbounded).
        let narrow_cast = cast_expr(
            col0,
            DataType::Decimal(DecimalSize::new_unchecked(10, 2)).wrap_nullable(),
        );
        let narrow_cmp = fn_call(
            "gt",
            vec![
                narrow_cast,
                const_expr(
                    Scalar::Decimal(DecimalScalar::Decimal64(
                        100,
                        DecimalSize::new_unchecked(10, 2),
                    )),
                    DataType::Decimal(DecimalSize::new_unchecked(10, 2)),
                ),
            ],
            DataType::Boolean.wrap_nullable(),
        );
        assert!(HavingBound::from_predicates(&[narrow_cmp], 0, &sum_ty).is_unbounded());
    }

    #[test]
    fn test_dense_sum_plan_admission_and_modes() {
        let key_ty = DataType::Number(NumberDataType::Int64);
        let dec15 = DecimalSize::new_unchecked(15, 2);
        let dec18 = DecimalSize::new_unchecked(18, 2);
        let arg_ty = DataType::Decimal(dec15);
        let ret_ty = DataType::Decimal(dec18).wrap_nullable();

        // SmallRange: width = 1_000_000 <= FAR_SLOTS.
        let small_hint = DenseSumHint {
            key_min: 1,
            key_max: 1_000_000,
            arg_min: 100,
            arg_max: 5000,
            estimated_rows: 4_000_000,
            estimated_groups: Some(1_000_000),
            having: HavingBound::unbounded(),
        };
        let plan = DenseSumPlan::try_create(
            0,
            1,
            &key_ty,
            &arg_ty,
            ret_ty.clone(),
            &small_hint,
            1024 * 1024 * 1024,
            4,
            65536,
        )
        .unwrap();
        assert_eq!(plan.mode, DenseSumMode::SmallRange);

        // PartitionedU32: SF100 Q18 shape (600M slots, 600M rows, arg_max = 5000 < 2^14).
        let sf100_hint = DenseSumHint {
            key_min: 1,
            key_max: 600_000_000,
            arg_min: 100,
            arg_max: 5000,
            estimated_rows: 600_037_902,
            estimated_groups: Some(150_000_000),
            having: HavingBound {
                min_inclusive: 30001,
                max_inclusive: i128::MAX,
            },
        };
        let plan = DenseSumPlan::try_create(
            0,
            1,
            &key_ty,
            &arg_ty,
            ret_ty.clone(),
            &sf100_hint,
            6 * 1024 * 1024 * 1024,
            16,
            65536,
        )
        .unwrap();
        assert_eq!(plan.mode, DenseSumMode::PartitionedU32);

        // PartitionedU64: arg_max >= 2^14.
        let wide_arg_hint = DenseSumHint {
            arg_max: 100_000,
            ..sf100_hint
        };
        let plan = DenseSumPlan::try_create(
            0,
            1,
            &key_ty,
            &arg_ty,
            ret_ty.clone(),
            &wide_arg_hint,
            8 * 1024 * 1024 * 1024,
            16,
            65536,
        )
        .unwrap();
        assert_eq!(plan.mode, DenseSumMode::PartitionedU64);

        // Reject: width < MIN_DENSE_SLOTS.
        let tiny_hint = DenseSumHint {
            key_min: 1,
            key_max: 1000,
            ..small_hint
        };
        assert!(
            DenseSumPlan::try_create(
                0,
                1,
                &key_ty,
                &arg_ty,
                ret_ty.clone(),
                &tiny_hint,
                usize::MAX,
                4,
                65536,
            )
            .is_none()
        );

        // Reject: few distinct groups over wide span (hash agg stays in cache and wins).
        let few_groups_hint = DenseSumHint {
            key_min: 1,
            key_max: 20_000_000,
            estimated_rows: 40_000_000,
            estimated_groups: Some(1000),
            ..small_hint
        };
        assert!(
            DenseSumPlan::try_create(
                0,
                1,
                &key_ty,
                &arg_ty,
                ret_ty.clone(),
                &few_groups_hint,
                usize::MAX,
                4,
                65536,
            )
            .is_none()
        );

        // Reject: non-positive arg_min.
        let non_pos_hint = DenseSumHint {
            arg_min: 0,
            ..small_hint
        };
        assert!(
            DenseSumPlan::try_create(
                0,
                1,
                &key_ty,
                &arg_ty,
                ret_ty.clone(),
                &non_pos_hint,
                usize::MAX,
                4,
                65536,
            )
            .is_none()
        );

        // Reject: memory budget exceeded.
        assert!(
            DenseSumPlan::try_create(
                0,
                1,
                &key_ty,
                &arg_ty,
                ret_ty.clone(),
                &sf100_hint,
                100 * 1024 * 1024,
                16,
                65536,
            )
            .is_none()
        );

        // Reject: string key.
        assert!(
            DenseSumPlan::try_create(
                0,
                1,
                &DataType::String,
                &arg_ty,
                ret_ty,
                &small_hint,
                usize::MAX,
                4,
                65536,
            )
            .is_none()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_small_range_negative_lo_gaps_dict_and_all_having_ops() -> Result<()> {
        let dec15 = DecimalSize::new_unchecked(15, 2);
        let dec18 = DecimalSize::new_unchecked(18, 2);
        let key_min = -50_000i128;
        let slots = 80_000usize;

        // Build 4 input blocks (mix of plain Decimal64 and dictionary-encoded Decimal64)
        // with gaps in keys (only keys where `(k - key_min) % 7 == 0` appear).
        let mut expected: BTreeMap<Option<i128>, Option<i128>> = BTreeMap::new();
        let mut blocks = Vec::new();
        let dict_vals = vec![100i64, 250, 500, 1500, 5000];
        for b in 0..4usize {
            let mut ks = Vec::with_capacity(5000);
            let mut vs = Vec::with_capacity(5000);
            let mut codes = Vec::with_capacity(5000);
            for i in 0..5000usize {
                let off = ((i * 3 + b * 17) % 10_000) * 7;
                let k = (key_min as i64) + off as i64;
                let code = ((i + b) % dict_vals.len()) as u8;
                let v = dict_vals[code as usize];
                ks.push(k);
                vs.push(v);
                codes.push(code);
                *expected
                    .entry(Some(k as i128))
                    .or_insert(Some(0))
                    .as_mut()
                    .unwrap() += v as i128;
            }
            let key_col = Column::Number(NumberColumn::Int64(ks.into()));
            let arg_col = if b % 2 == 0 {
                Column::Decimal(DecimalColumn::Decimal64(vs.into(), dec15))
            } else {
                Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
                    NarrowBuffer::U8(codes.into()),
                    Column::Decimal(DecimalColumn::Decimal64(dict_vals.clone().into(), dec15)),
                ))))
            };
            blocks.push(DataBlock::new_from_columns(vec![key_col, arg_col]));
        }

        let cases = [
            HavingBound::unbounded(),
            HavingBound {
                min_inclusive: 5001,
                max_inclusive: i128::MAX,
            }, // > 50.00
            HavingBound {
                min_inclusive: 5000,
                max_inclusive: i128::MAX,
            }, // >= 50.00
            HavingBound {
                min_inclusive: i128::MIN,
                max_inclusive: 2999,
            }, // < 30.00
            HavingBound {
                min_inclusive: i128::MIN,
                max_inclusive: 3000,
            }, // <= 30.00
            HavingBound {
                min_inclusive: 3000,
                max_inclusive: 3000,
            }, // = 30.00
            HavingBound {
                min_inclusive: 2000,
                max_inclusive: 8000,
            }, // BETWEEN 20.00 AND 80.00
            HavingBound {
                min_inclusive: 10_000_000,
                max_inclusive: i128::MAX,
            }, // empty result
        ];

        for having in cases {
            let plan = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: false,
                arg_type: DenseArgType::Decimal64(dec15),
                sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
                key_min,
                slots,
                arg_max: 5000,
                having,
                mode: DenseSumMode::SmallRange,
                max_threads: 4,
                max_block_rows: 1024,
            };
            let out_blocks = run_dense_sum(blocks.clone(), plan, 4).await?;
            // Verify Decimal scale preservation on every output block.
            for blk in &out_blocks {
                assert_eq!(
                    blk.get_by_offset(0).data_type(),
                    DataType::Decimal(dec18).wrap_nullable()
                );
                assert_eq!(
                    blk.get_by_offset(1).data_type(),
                    DataType::Number(NumberDataType::Int64)
                );
            }
            let got = collect_results(&out_blocks);
            let want: BTreeMap<_, _> = expected
                .iter()
                .filter(|(_, v)| v.is_some_and(|s| having.matches_i128(s)))
                .map(|(&k, &v)| (k, v))
                .collect();
            assert_eq!(got, want, "mismatch for having={having:?}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_small_range_concurrent_u32_wrap_exact_carries() -> Result<()> {
        let dec38 = DecimalSize::new_unchecked(38, 2);
        // Key 10 sums to exact `1 << 32` (low 32 bits == 0, carry == 1 -> MUST NOT be dropped!).
        // Key 20 sums to `3 * (1 << 32) + 777`.
        // Key 30 stays below `u32::MAX`.
        let half_wrap = 1i64 << 31; // 2_147_483_648 (fits in u32)
        let mut blocks = Vec::new();
        for b in 0..4 {
            let mut ks = vec![20i64, 20, 30];
            let mut vs = vec![half_wrap, half_wrap - 1000, 100];
            if b < 2 {
                ks.push(10);
                vs.push(half_wrap);
            }
            blocks.push(DataBlock::new_from_columns(vec![
                Column::Number(NumberColumn::Int64(ks.into())),
                Column::Number(NumberColumn::Int64(vs.into())),
            ]));
        }
        let plan = DenseSumPlan {
            key_index: 0,
            arg_index: 1,
            key_type: DenseKeyType::Int64,
            key_nullable: false,
            arg_type: DenseArgType::Int64,
            sum_return_type: DataType::Decimal(dec38).wrap_nullable(),
            key_min: 0,
            slots: 100,
            arg_max: u32::MAX as i128,
            having: HavingBound::unbounded(),
            mode: DenseSumMode::SmallRange,
            max_threads: 4,
            max_block_rows: 128,
        };
        let out = run_dense_sum(blocks, plan, 4).await?;
        let got = collect_results(&out);
        assert_eq!(got.get(&Some(10)), Some(&Some(1i128 << 32)));
        assert_eq!(
            got.get(&Some(20)),
            Some(&Some(4 * (half_wrap as i128 + (half_wrap - 1000) as i128)))
        );
        assert_eq!(got.get(&Some(30)), Some(&Some(400)));
        assert_eq!(got.len(), 3);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_partitioned_u32_multi_range_having_and_carry() -> Result<()> {
        let dec15 = DecimalSize::new_unchecked(15, 2);
        let dec18 = DecimalSize::new_unchecked(18, 2);
        let key_min = -300_000i128;
        let slots = RANGE_SLOTS * 3 + 1234; // Spans 4 L2 ranges!

        let mut expected: BTreeMap<Option<i128>, Option<i128>> = BTreeMap::new();
        let mut blocks = Vec::new();
        let dict_vals = vec![100i64, 500, 1200, 4500];
        for b in 0..4usize {
            let mut ks = Vec::new();
            let mut vs = Vec::new();
            let mut codes = Vec::new();
            for range in 0..4usize {
                for j in 0..300usize {
                    let off = (range << RANGE_BITS) + (j * 41 + b * 7) % 1000;
                    if off >= slots {
                        continue;
                    }
                    let k = (key_min as i64) + off as i64;
                    let code = ((j + range + b) % dict_vals.len()) as u8;
                    let v = dict_vals[code as usize];
                    ks.push(k);
                    vs.push(v);
                    codes.push(code);
                    *expected
                        .entry(Some(k as i128))
                        .or_insert(Some(0))
                        .as_mut()
                        .unwrap() += v as i128;
                }
            }
            let key_col = Column::Number(NumberColumn::Int64(ks.into()));
            let arg_col = if b % 2 == 0 {
                Column::Decimal(DecimalColumn::Decimal64(vs.into(), dec15))
            } else {
                Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
                    NarrowBuffer::U8(codes.into()),
                    Column::Decimal(DecimalColumn::Decimal64(dict_vals.clone().into(), dec15)),
                ))))
            };
            blocks.push(DataBlock::new_from_columns(vec![key_col, arg_col]));
        }

        for having in [
            HavingBound::unbounded(),
            HavingBound {
                min_inclusive: 4001,
                max_inclusive: i128::MAX,
            },
            HavingBound {
                min_inclusive: 1000,
                max_inclusive: 5000,
            },
            HavingBound::empty(),
        ] {
            let plan = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: false,
                arg_type: DenseArgType::Decimal64(dec15),
                sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
                key_min,
                slots,
                arg_max: 5000,
                having,
                mode: DenseSumMode::PartitionedU32,
                max_threads: 4,
                max_block_rows: 256,
            };
            let out = run_dense_sum(blocks.clone(), plan, 4).await?;
            let got = collect_results(&out);
            let want: BTreeMap<_, _> = expected
                .iter()
                .filter(|(_, v)| v.is_some_and(|s| having.matches_i128(s)))
                .map(|(&k, &v)| (k, v))
                .collect();
            assert_eq!(got, want, "partitioned u32 mismatch for {having:?}");
        }

        // Now force a 32-bit carry inside range 1 (value = 16000 repeated 300_000 times = 4.8B > u32::MAX)
        // while range 0 stays in u32 fast path.
        let carry_key = (key_min as i64) + (RANGE_SLOTS as i64) + 42;
        let normal_key = (key_min as i64) + 7;
        let repeat_count = 300_000usize;
        let mut ks = vec![carry_key; repeat_count];
        let mut vs = vec![16_000i64; repeat_count];
        ks.push(normal_key);
        vs.push(555);
        let block = DataBlock::new_from_columns(vec![
            Column::Number(NumberColumn::Int64(ks.into())),
            Column::Decimal(DecimalColumn::Decimal64(vs.into(), dec15)),
        ]);
        let plan = DenseSumPlan {
            key_index: 0,
            arg_index: 1,
            key_type: DenseKeyType::Int64,
            key_nullable: false,
            arg_type: DenseArgType::Decimal64(dec15),
            sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
            key_min,
            slots: RANGE_SLOTS * 2 + 100,
            arg_max: 16_000,
            having: HavingBound::unbounded(),
            mode: DenseSumMode::PartitionedU32,
            max_threads: 4,
            max_block_rows: 1024,
        };
        let out = run_dense_sum(vec![block], plan, 2).await?;
        let got = collect_results(&out);
        assert_eq!(
            got.get(&Some(carry_key as i128)),
            Some(&Some(repeat_count as i128 * 16_000))
        );
        assert_eq!(got.get(&Some(normal_key as i128)), Some(&Some(555)));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_partitioned_u64_wide_decimal128_and_u64_keys() -> Result<()> {
        let dec30 = DecimalSize::new_unchecked(30, 4);
        let dec38 = DecimalSize::new_unchecked(38, 4);
        let key_min = 1_000_000u64 as i128;
        let slots = RANGE_SLOTS * 2 + 500;

        let ks = vec![
            1_000_010u64,
            1_000_010,
            1_000_000 + RANGE_SLOTS as u64 + 5,
            1_000_000 + RANGE_SLOTS as u64 + 5,
            1_000_000 + (RANGE_SLOTS * 2) as u64 + 10,
        ];
        let vs = vec![100_000i128, 250_000, 50_000, 75_000, 1_000_000];
        let block = DataBlock::new_from_columns(vec![
            Column::Number(NumberColumn::UInt64(ks.into())),
            Column::Decimal(DecimalColumn::Decimal128(vs.into(), dec30)),
        ]);

        let plan = DenseSumPlan {
            key_index: 0,
            arg_index: 1,
            key_type: DenseKeyType::UInt64,
            key_nullable: false,
            arg_type: DenseArgType::Decimal128(dec30),
            sum_return_type: DataType::Decimal(dec38).wrap_nullable(),
            key_min,
            slots,
            arg_max: 1_000_000,
            having: HavingBound {
                min_inclusive: 200_000,
                max_inclusive: i128::MAX,
            },
            mode: DenseSumMode::PartitionedU64,
            max_threads: 4,
            max_block_rows: 1024,
        };
        let out = run_dense_sum(vec![block], plan, 2).await?;
        assert!(!out.is_empty());
        assert_eq!(
            out[0].get_by_offset(0).data_type(),
            DataType::Decimal(dec38).wrap_nullable()
        );
        let got = collect_results(&out);
        assert_eq!(got.len(), 2);
        assert_eq!(got.get(&Some(1_000_010)), Some(&Some(350_000)));
        assert_eq!(
            got.get(&Some(1_000_000 + (RANGE_SLOTS * 2) as i128 + 10)),
            Some(&Some(1_000_000))
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_outliers_nulls_and_decimal_overflow_both_modes() -> Result<()> {
        let dec15 = DecimalSize::new_unchecked(15, 2);
        let dec18 = DecimalSize::new_unchecked(18, 2);

        // Keys:
        // - 10: normal (+50) + negative (-10) => 40
        // - 20: zero only (0) => 0 (must NOT be dropped!)
        // - 30: NULL arg only => NULL (emitted if unbounded, filtered if HAVING > 0)
        // - -5: out-of-range below key_min => 77
        // - 999999: out-of-range above key_max => 88
        // - NULL key: +99 => (None, Some(99))
        let keys = Column::Number(NumberColumn::Int64(
            vec![10, 10, 20, 30, -5, 999_999, 0].into(),
        ))
        .wrap_nullable(Some(
            [true, true, true, true, true, true, false]
                .into_iter()
                .collect(),
        ));
        let args = Column::Decimal(DecimalColumn::Decimal64(
            vec![50, -10, 0, 0, 77, 88, 99].into(),
            dec15,
        ))
        .wrap_nullable(Some(
            [true, true, true, false, true, true, true]
                .into_iter()
                .collect(),
        ));
        let block = DataBlock::new_from_columns(vec![keys, args]);

        for mode in [DenseSumMode::SmallRange, DenseSumMode::PartitionedU32] {
            let plan_unbounded = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: true,
                arg_type: DenseArgType::Decimal64(dec15),
                sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
                key_min: 0,
                slots: 1000,
                arg_max: 100,
                having: HavingBound::unbounded(),
                mode,
                max_threads: 2,
                max_block_rows: 128,
            };
            let out = run_dense_sum(vec![block.clone()], plan_unbounded, 2).await?;
            let got = collect_results(&out);
            assert_eq!(got.get(&Some(10)), Some(&Some(40)));
            assert_eq!(got.get(&Some(20)), Some(&Some(0)));
            assert_eq!(got.get(&Some(30)), Some(&None));
            assert_eq!(got.get(&Some(-5)), Some(&Some(77)));
            assert_eq!(got.get(&Some(999_999)), Some(&Some(88)));
            assert_eq!(got.get(&None), Some(&Some(99)));
            assert_eq!(got.len(), 6);

            let plan_having = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: true,
                arg_type: DenseArgType::Decimal64(dec15),
                sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
                key_min: 0,
                slots: 1000,
                arg_max: 100,
                having: HavingBound {
                    min_inclusive: 50,
                    max_inclusive: i128::MAX,
                },
                mode,
                max_threads: 2,
                max_block_rows: 128,
            };
            let out_h = run_dense_sum(vec![block.clone()], plan_having, 2).await?;
            let got_h = collect_results(&out_h);
            assert_eq!(got_h.get(&Some(-5)), Some(&Some(77)));
            assert_eq!(got_h.get(&Some(999_999)), Some(&Some(88)));
            assert_eq!(got_h.get(&None), Some(&Some(99)));
            assert_eq!(got_h.len(), 3);

            // Decimal64 overflow (> i64::DECIMAL_MAX) must return Err(Overflow).
            let ov_block = DataBlock::new_from_columns(vec![
                Column::Number(NumberColumn::Int64(vec![10, 10].into())),
                Column::Decimal(DecimalColumn::Decimal64(
                    vec![i64::DECIMAL_MAX, 1].into(),
                    dec15,
                )),
            ]);
            let plan_ov = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: false,
                arg_type: DenseArgType::Decimal64(dec15),
                sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
                key_min: 0,
                slots: 1000,
                arg_max: 100,
                having: HavingBound::unbounded(),
                mode,
                max_threads: 2,
                max_block_rows: 128,
            };
            let res = run_dense_sum(vec![ov_block], plan_ov, 1).await;
            assert!(
                res.is_err(),
                "expected Decimal64 overflow error for {mode:?}"
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_parity_with_hash_aggregate_and_int_keys() -> Result<()> {
        use bumpalo::Bump;
        use databend_common_expression::AggregateHashTable;
        use databend_common_expression::HashTableConfig;
        use databend_common_expression::PayloadFlushState;
        use databend_common_expression::ProbeState;
        use databend_common_expression::ProjectedBlock;
        use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
        use databend_common_functions::aggregates::AGGR_REGISTRY;

        let dec15 = DecimalSize::new_unchecked(15, 2);
        let dec18 = DecimalSize::new_unchecked(18, 2);
        let key_min = -10_000i128;
        let n = 4096usize;
        let ks: Vec<i64> = (0..n as i64)
            .map(|i| (key_min as i64) + ((i * 37) % 1024) * 19)
            .collect();
        let vs: Vec<i64> = (0..n as i64).map(|i| (i % 50 + 1) * 100).collect();
        let block = DataBlock::new_from_columns(vec![
            Column::Number(NumberColumn::Int64(ks.clone().into())),
            Column::Decimal(DecimalColumn::Decimal64(vs.clone().into(), dec15)),
        ]);

        // Ground truth via Databend's standard AggregateHashTable.
        let sum_fn = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[DataType::Decimal(dec15)],
            distinct: false,
            order_by: &[],
        })?;
        let mut ht = AggregateHashTable::new(
            vec![DataType::Number(NumberDataType::Int64)],
            vec![sum_fn],
            HashTableConfig::partial_aggregate(),
            Arc::new(Bump::new()),
        );
        let mut probe = ProbeState::default();
        let g = [block.get_by_offset(0).clone()];
        let p = [block.get_by_offset(1).clone()];
        let params = [ProjectedBlock::from(&p[..])];
        ht.add_groups(&mut probe, (&g[..]).into(), &params, (&[]).into(), n)?;
        let mut flush = PayloadFlushState::default();
        let mut hash_blocks = Vec::new();
        for payload in ht.into_payloads() {
            while let Some(b) = payload.merge_result(&mut flush)? {
                hash_blocks.push(b);
            }
        }
        let hash_truth = collect_results(&hash_blocks);

        // Compare SmallRange, PartitionedU32, and PartitionedU64 against AggregateHashTable.
        for mode in [
            DenseSumMode::SmallRange,
            DenseSumMode::PartitionedU32,
            DenseSumMode::PartitionedU64,
        ] {
            let plan = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: false,
                arg_type: DenseArgType::Decimal64(dec15),
                sum_return_type: DataType::Decimal(dec18).wrap_nullable(),
                key_min,
                slots: 20_000,
                arg_max: 5000,
                having: HavingBound::unbounded(),
                mode,
                max_threads: 4,
                max_block_rows: 512,
            };
            let out = run_dense_sum(vec![block.clone()], plan, 2).await?;
            assert_eq!(
                collect_results(&out),
                hash_truth,
                "parity mismatch vs AggregateHashTable for {mode:?}"
            );
        }

        // Also test Int32/UInt32 key types with Int64/UInt64 sum return types.
        let i32_block = DataBlock::new_from_columns(vec![
            Column::Number(NumberColumn::Int32(vec![-5, -5, 10, 100].into())),
            Column::Number(NumberColumn::Int64(vec![10, 20, 30, 40].into())),
        ]);
        let plan_i32 = DenseSumPlan {
            key_index: 0,
            arg_index: 1,
            key_type: DenseKeyType::Int32,
            key_nullable: false,
            arg_type: DenseArgType::Int64,
            sum_return_type: DataType::Number(NumberDataType::Int64).wrap_nullable(),
            key_min: -5,
            slots: 200,
            arg_max: 40,
            having: HavingBound {
                min_inclusive: 30,
                max_inclusive: i128::MAX,
            },
            mode: DenseSumMode::SmallRange,
            max_threads: 2,
            max_block_rows: 64,
        };
        let out_i32 = run_dense_sum(vec![i32_block], plan_i32, 1).await?;
        let got_i32 = collect_results(&out_i32);
        assert_eq!(got_i32.len(), 3);
        assert_eq!(got_i32.get(&Some(-5)), Some(&Some(30)));
        assert_eq!(got_i32.get(&Some(10)), Some(&Some(30)));
        assert_eq!(got_i32.get(&Some(100)), Some(&Some(40)));
        Ok(())
    }
}
