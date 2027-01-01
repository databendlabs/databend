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
use std::sync::OnceLock;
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
use databend_common_settings::Settings;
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
/// Partitioned mode buffers every input row until the barrier and cannot spill, while hash
/// aggregation keeps one state per group. Above this many rows per slot the latter wins.
const MAX_PARTITIONED_ROWS_PER_SLOT: i128 = 16;
/// Memory budget when the session configures no memory limit at all.
const DEFAULT_MEMORY_BUDGET: usize = 4 * 1024 * 1024 * 1024;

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
    /// Upper bound of the rows the scan reads, which bounds the buffered rows.
    pub max_rows: u64,
    /// Estimated rows left after the pushed down filters and limit, never above `max_rows`.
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

        let mode = if slots <= FAR_SLOTS {
            if hint.arg_max > u32::MAX as i128 {
                return None;
            }
            DenseSumMode::SmallRange
        } else if hint.arg_max <= PACKED_U32_MAX_ARG {
            DenseSumMode::PartitionedU32
        } else if hint.arg_max <= PACKED_U64_MAX_ARG {
            DenseSumMode::PartitionedU64
        } else {
            return None;
        };
        let est_bytes = match mode {
            DenseSumMode::SmallRange => slots as u128 * size_of::<u32>() as u128,
            DenseSumMode::PartitionedU32 => {
                partitioned_bytes(hint.max_rows, slots, threads, size_of::<u32>())
            }
            DenseSumMode::PartitionedU64 => {
                partitioned_bytes(hint.max_rows, slots, threads, size_of::<u64>())
            }
        };
        if est_bytes > memory_budget_bytes as u128 {
            return None;
        }
        if mode != DenseSumMode::SmallRange
            && hint.max_rows as i128 > width * MAX_PARTITIONED_ROWS_PER_SLOT
        {
            return None;
        }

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

    /// Largest argument accumulated on the fast path; any other value is an outlier.
    fn max_fast_arg(&self) -> i128 {
        match self.mode {
            DenseSumMode::SmallRange => u32::MAX as i128,
            DenseSumMode::PartitionedU32 | DenseSumMode::PartitionedU64 => self.arg_max,
        }
    }
}

/// Peak bytes of a partitioned mode: the packed rows with one byte per row of overhead, the
/// partially filled run each thread keeps per range, and the array each thread reduces into.
fn partitioned_bytes(max_rows: u64, slots: usize, threads: usize, entry_bytes: usize) -> u128 {
    let entry_bytes = entry_bytes as u128;
    let rows = max_rows as u128 * (entry_bytes + 1);
    let run_slack = (slots.div_ceil(RANGE_SLOTS) * RUN_CAPACITY) as u128 * entry_bytes;
    let reduce_array = RANGE_SLOTS as u128 * entry_bytes;
    rows + threads as u128 * (run_slack + reduce_array)
}

/// Bytes a dense sum may hold: half of the tightest configured limit, as it cannot spill. A
/// zero `aggregate_spilling_memory_ratio` disables spilling, not the memory limit.
pub fn dense_sum_memory_budget(settings: &Settings) -> Result<usize> {
    let max_memory_usage = settings.get_max_memory_usage()? as usize;
    let max_query_memory_usage = settings.get_max_query_memory_usage()? as usize;
    let aggregate_limit = match settings.get_aggregate_spilling_memory_ratio()? {
        0 => max_memory_usage,
        ratio => (max_memory_usage as f64 * (ratio as f64 / 100.0).min(1.0)) as usize,
    };
    Ok([aggregate_limit, max_query_memory_usage]
        .into_iter()
        .filter(|limit| *limit != 0)
        .min()
        .map_or(DEFAULT_MEMORY_BUDGET, |limit| limit / 2))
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

/// A group summed in `i128` with every step checked against, or wrapped to, the `SUM` type.
#[derive(Default, Clone, Copy)]
struct ExactGroup {
    sum: i128,
    seen_non_null: bool,
}

impl ExactGroup {
    fn add(&mut self, value: Option<i128>, sum_return_type: &DataType) -> Result<()> {
        if let Some(v) = value {
            self.sum = checked_sum_add(self.sum, v, sum_return_type)?;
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

/// Largest positive sum `sum_return_type` represents, capped to `u64`.
fn max_positive_sum(sum_return_type: &DataType) -> u64 {
    match sum_return_type.remove_nullable() {
        DataType::Decimal(size) if size.can_carried_by_64() => i64::DECIMAL_MAX as u64,
        DataType::Number(NumberDataType::Int64) => i64::MAX as u64,
        _ => u64::MAX,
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

/// A row of a partitioned mode, `(value << RANGE_BITS) | slot`, also used as the sum of a slot.
trait PackedWord: Copy + Default + Into<u64> + Send + Sync + 'static {
    const MAX: u64;

    fn pack(value: u64, slot: u64) -> Self;

    fn slot(self) -> usize;

    fn value(self) -> Self;

    /// Adds `value` to this sum and returns whether it wrapped.
    fn add_wrapped(&mut self, value: Self) -> bool;

    /// Whether `lo <= self <= hi`, given `lo <= hi`.
    fn in_range(self, lo: Self, hi: Self) -> bool;

    fn having_range(having: &HavingBound) -> Option<(Self, Self)>;
}

macro_rules! impl_packed_word {
    ($ty:ty, $having_range:ident) => {
        impl PackedWord for $ty {
            const MAX: u64 = <$ty>::MAX as u64;

            #[inline(always)]
            fn pack(value: u64, slot: u64) -> Self {
                ((value as $ty) << RANGE_BITS) | slot as $ty
            }

            #[inline(always)]
            fn slot(self) -> usize {
                self as usize & RANGE_MASK
            }

            #[inline(always)]
            fn value(self) -> Self {
                self >> RANGE_BITS
            }

            #[inline(always)]
            fn add_wrapped(&mut self, value: Self) -> bool {
                let (sum, wrapped) = self.overflowing_add(value);
                *self = sum;
                wrapped
            }

            #[inline(always)]
            fn in_range(self, lo: Self, hi: Self) -> bool {
                self.wrapping_sub(lo) <= hi.wrapping_sub(lo)
            }

            fn having_range(having: &HavingBound) -> Option<(Self, Self)> {
                having.$having_range()
            }
        }
    };
}

impl_packed_word!(u32, u32_range);
impl_packed_word!(u64, u64_range);

/// The group keys of a block.
trait KeySource {
    fn rows(&self) -> usize;

    /// `key - key_min`, or a value above every slot for a NULL or out-of-range key.
    fn offset(&self, row: usize) -> u64;

    fn key(&self, row: usize) -> Option<i128>;
}

struct Int64Keys<'a> {
    keys: &'a [i64],
    key_min: i64,
}

impl KeySource for Int64Keys<'_> {
    #[inline(always)]
    fn rows(&self) -> usize {
        self.keys.len()
    }

    // `key_min + slots` fits the key type, so a key below `key_min` wraps above every slot.
    #[inline(always)]
    fn offset(&self, row: usize) -> u64 {
        self.keys[row].wrapping_sub(self.key_min) as u64
    }

    fn key(&self, row: usize) -> Option<i128> {
        Some(self.keys[row] as i128)
    }
}

struct AnyKeys<'a> {
    keys: &'a [i128],
    validity: Option<&'a Bitmap>,
    key_min: i128,
}

impl KeySource for AnyKeys<'_> {
    fn rows(&self) -> usize {
        self.keys.len()
    }

    fn offset(&self, row: usize) -> u64 {
        self.key(row)
            .and_then(|key| u64::try_from(key - self.key_min).ok())
            .unwrap_or(u64::MAX)
    }

    fn key(&self, row: usize) -> Option<i128> {
        self.validity
            .is_none_or(|validity| validity.get_bit(row))
            .then(|| self.keys[row])
    }
}

/// The `SUM` arguments of a block.
trait ArgSource {
    /// The value if it is in `1..=max_fast_arg`.
    fn fast_value(&self, row: usize) -> Option<u64>;

    fn value(&self, row: usize) -> Option<i128>;
}

struct Int64Args<'a> {
    args: &'a [i64],
    max_fast_arg: i64,
}

impl ArgSource for Int64Args<'_> {
    #[inline(always)]
    fn fast_value(&self, row: usize) -> Option<u64> {
        let value = self.args[row];
        (value > 0 && value <= self.max_fast_arg).then_some(value as u64)
    }

    fn value(&self, row: usize) -> Option<i128> {
        Some(self.args[row] as i128)
    }
}

/// Dictionary codes whose every dictionary value is a fast value.
struct DictInt64Args<'a, K> {
    codes: &'a [K],
    dict: &'a [i64],
}

impl<'a, K: Copy + Into<u64>> DictInt64Args<'a, K> {
    fn try_new(codes: &'a [K], dict: &'a [i64], max_fast_arg: i64) -> Option<Self> {
        dict.iter()
            .all(|&v| v > 0 && v <= max_fast_arg)
            .then_some(Self { codes, dict })
    }
}

impl<K: Copy + Into<u64>> ArgSource for DictInt64Args<'_, K> {
    #[inline(always)]
    fn fast_value(&self, row: usize) -> Option<u64> {
        // SAFETY: dictionary codes are guaranteed in bounds of `dict`.
        Some(unsafe { *self.dict.get_unchecked(self.codes[row].into() as usize) } as u64)
    }

    fn value(&self, row: usize) -> Option<i128> {
        Some(self.dict[self.codes[row].into() as usize] as i128)
    }
}

struct AnyArgs<'a> {
    args: &'a [i128],
    validity: Option<&'a Bitmap>,
    max_fast_arg: i128,
}

impl ArgSource for AnyArgs<'_> {
    fn fast_value(&self, row: usize) -> Option<u64> {
        self.value(row)
            .filter(|&v| v > 0 && v <= self.max_fast_arg)
            .map(|v| v as u64)
    }

    fn value(&self, row: usize) -> Option<i128> {
        self.validity
            .is_none_or(|validity| validity.get_bit(row))
            .then(|| self.args[row])
    }
}

/// The groups of NULL and out-of-range keys.
#[derive(Default)]
struct OutOfRangeGroups(HashMap<Option<i128>, ExactGroup>);

impl OutOfRangeGroups {
    #[cold]
    fn add(
        &mut self,
        key: Option<i128>,
        value: Option<i128>,
        sum_return_type: &DataType,
    ) -> Result<()> {
        self.0.entry(key).or_default().add(value, sum_return_type)
    }
}

/// What the 32-bit total of a small-range slot does not hold.
#[derive(Default, Clone, Copy)]
struct SlotException {
    /// Exact count of `2^32` wrap-arounds observed under concurrent `fetch_add`.
    wraps: u64,
    /// Unexpected rows with `arg <= 0`, `arg > u32::MAX`, or `NULL`.
    outliers: ExactGroup,
}

struct SmallRangeState {
    totals: Vec<AtomicU32>,
    exceptions: Mutex<HashMap<usize, SlotException>>,
    /// `exceptions` ordered by slot, frozen by the first emitter after the barrier.
    frozen_exceptions: OnceLock<Vec<(usize, SlotException)>>,
}

impl SmallRangeState {
    fn new(slots: usize) -> Self {
        let mut totals = Vec::with_capacity(slots);
        totals.resize_with(slots, || AtomicU32::new(0));
        Self {
            totals,
            exceptions: Mutex::new(HashMap::new()),
            frozen_exceptions: OnceLock::new(),
        }
    }

    #[cold]
    fn record_wrap(&self, slot: usize) {
        self.exceptions.lock().entry(slot).or_default().wraps += 1;
    }

    #[cold]
    fn record_outlier(
        &self,
        slot: usize,
        value: Option<i128>,
        sum_return_type: &DataType,
    ) -> Result<()> {
        let mut exceptions = self.exceptions.lock();
        let exception = exceptions.entry(slot).or_default();
        exception.outliers.add(value, sum_return_type)
    }

    fn ingest(
        &self,
        keys: &impl KeySource,
        args: &impl ArgSource,
        out_of_range: &mut OutOfRangeGroups,
        sum_return_type: &DataType,
    ) -> Result<()> {
        let totals = self.totals.as_slice();
        for row in 0..keys.rows() {
            let offset = keys.offset(row);
            if offset >= totals.len() as u64 {
                out_of_range.add(keys.key(row), args.value(row), sum_return_type)?;
                continue;
            }
            let slot = offset as usize;
            let Some(value) = args.fast_value(row) else {
                self.record_outlier(slot, args.value(row), sum_return_type)?;
                continue;
            };
            let delta = value as u32;
            let old = totals[slot].fetch_add(delta, Ordering::Relaxed);
            if old > u32::MAX - delta {
                self.record_wrap(slot);
            }
        }
        Ok(())
    }

    fn frozen_exceptions(&self) -> &[(usize, SlotException)] {
        self.frozen_exceptions.get_or_init(|| {
            let mut exceptions = std::mem::take(&mut *self.exceptions.lock())
                .into_iter()
                .collect::<Vec<_>>();
            exceptions.sort_unstable_by_key(|(slot, _)| *slot);
            exceptions
        })
    }

    fn emit_chunk(
        &self,
        chunk_idx: usize,
        plan: &DenseSumPlan,
        batch: &mut EmitBatchBuilder,
    ) -> Result<()> {
        let from = chunk_idx * FINISH_SLOTS;
        let to = (from + FINISH_SLOTS).min(plan.slots);
        let first_key = plan.key_min + from as i128;
        let sums = self.totals[from..to]
            .iter()
            .map(|total| total.load(Ordering::Relaxed));

        let exceptions = self.frozen_exceptions();
        let exceptions = &exceptions[exceptions.partition_point(|(slot, _)| *slot < from)
            ..exceptions.partition_point(|(slot, _)| *slot < to)];
        if exceptions.is_empty() {
            batch.push_dense(first_key, sums, &plan.having);
            return Ok(());
        }

        let mut exceptions = exceptions.iter().peekable();
        for (i, low) in sums.enumerate() {
            let exception = exceptions.next_if(|(slot, _)| *slot == from + i);
            if low == 0 && exception.is_none() {
                continue;
            }
            let SlotException { wraps, outliers } = exception.map_or_default(|(_, e)| *e);
            let total = low as i128 + ((wraps as i128) << 32);
            let group = ExactGroup {
                sum: checked_sum_add(total, outliers.sum, &plan.sum_return_type)?,
                seen_non_null: total > 0 || outliers.seen_non_null,
            };
            batch.push_group(Some(first_key + i as i128), group, &plan.having);
        }
        Ok(())
    }
}

/// The rows of one range in a partitioned mode.
#[derive(Default)]
struct RangeRows<W> {
    runs: Vec<Vec<W>>,
    /// Slots and arguments of the rows whose argument is not a fast value.
    outliers: Vec<(u32, Option<i128>)>,
}

fn split_into_ranges<W: PackedWord>(
    ranges: &mut [RangeRows<W>],
    keys: &impl KeySource,
    args: &impl ArgSource,
    out_of_range: &mut OutOfRangeGroups,
    plan: &DenseSumPlan,
) -> Result<()> {
    let slots = plan.slots as u64;
    let rows = keys.rows();
    let mut row = 0;
    while row < rows {
        let offset = keys.offset(row);
        if offset >= slots {
            out_of_range.add(keys.key(row), args.value(row), &plan.sum_return_type)?;
            row += 1;
            continue;
        }
        let range = (offset >> RANGE_BITS) as usize;
        let RangeRows { runs, outliers } = &mut ranges[range];
        if runs.last().is_none_or(|run| run.len() >= RUN_CAPACITY) {
            runs.push(Vec::with_capacity(RUN_CAPACITY));
        }
        let run = runs.last_mut().unwrap();
        while row < rows && run.len() < RUN_CAPACITY {
            let offset = keys.offset(row);
            if offset >= slots || (offset >> RANGE_BITS) as usize != range {
                break;
            }
            let slot = offset & RANGE_MASK as u64;
            match args.fast_value(row) {
                Some(value) => run.push(W::pack(value, slot)),
                None => outliers.push((slot as u32, args.value(row))),
            }
            row += 1;
        }
    }
    Ok(())
}

fn hand_over_ranges<W>(local: &mut [RangeRows<W>], shared: &[Mutex<RangeRows<W>>]) {
    for (local, shared) in local.iter_mut().zip(shared) {
        if !local.runs.is_empty() {
            let mut shared = shared.lock();
            shared.runs.append(&mut local.runs);
            shared.outliers.append(&mut local.outliers);
        }
    }
}

/// Sums `runs` into `sums` and returns whether every sum is exact and at most `max_sum`.
fn sum_runs<W: PackedWord>(runs: &[Vec<W>], sums: &mut [W], max_sum: u64) -> bool {
    let mut wrapped = false;
    for run in runs {
        for &row in run {
            wrapped |= sums[row.slot()].add_wrapped(row.value());
        }
    }
    !wrapped && (W::MAX <= max_sum || sums.iter().all(|&sum| sum.into() <= max_sum))
}

fn emit_range<W: PackedWord>(
    ranges: &[Mutex<RangeRows<W>>],
    range_idx: usize,
    plan: &DenseSumPlan,
    sums: &mut Vec<W>,
    batch: &mut EmitBatchBuilder,
) -> Result<()> {
    let RangeRows { runs, outliers } = std::mem::take(&mut *ranges[range_idx].lock());
    if runs.is_empty() {
        return Ok(());
    }
    let from = range_idx << RANGE_BITS;
    let range_len = (plan.slots - from).min(RANGE_SLOTS);
    let first_key = plan.key_min + from as i128;
    let sum_ty = &plan.sum_return_type;

    sums.clear();
    sums.resize(range_len, W::default());
    if outliers.is_empty() && sum_runs(&runs, sums, max_positive_sum(sum_ty)) {
        drop(runs);
        batch.push_dense(first_key, sums.iter().copied(), &plan.having);
        return Ok(());
    }

    let mut groups: Vec<Option<ExactGroup>> = vec![None; range_len];
    for row in runs.into_iter().flatten() {
        groups[row.slot()]
            .get_or_insert_default()
            .add(Some(row.value().into() as i128), sum_ty)?;
    }
    for (slot, value) in outliers {
        groups[slot as usize]
            .get_or_insert_default()
            .add(value, sum_ty)?;
    }
    for (i, group) in groups.into_iter().enumerate() {
        if let Some(group) = group {
            batch.push_group(Some(first_key + i as i128), group, &plan.having);
        }
    }
    Ok(())
}

enum DenseModeState {
    SmallRange(SmallRangeState),
    PartitionedU32(Vec<Mutex<RangeRows<u32>>>),
    PartitionedU64(Vec<Mutex<RangeRows<u64>>>),
}

struct DenseSumShared {
    plan: DenseSumPlan,
    mode_state: DenseModeState,
    out_of_range: Mutex<OutOfRangeGroups>,
    total_work_units: usize,
    next_work: AtomicUsize,
}

impl DenseSumShared {
    fn new(plan: DenseSumPlan, total_work_units: usize) -> Self {
        let mode_state = match plan.mode {
            DenseSumMode::SmallRange => {
                DenseModeState::SmallRange(SmallRangeState::new(plan.slots))
            }
            DenseSumMode::PartitionedU32 => DenseModeState::PartitionedU32(
                (0..plan.ranges()).map(|_| Mutex::default()).collect(),
            ),
            DenseSumMode::PartitionedU64 => DenseModeState::PartitionedU64(
                (0..plan.ranges()).map(|_| Mutex::default()).collect(),
            ),
        };

        Self {
            plan,
            mode_state,
            out_of_range: Mutex::default(),
            total_work_units,
            next_work: AtomicUsize::new(0),
        }
    }
}

enum LocalRanges {
    /// Small-range mode accumulates into the shared slots directly.
    None,
    PartitionedU32(Vec<RangeRows<u32>>),
    PartitionedU64(Vec<RangeRows<u64>>),
}

struct DenseSumIngest {
    shared: Arc<DenseSumShared>,
    local: LocalRanges,
    out_of_range: OutOfRangeGroups,
    key_scratch: Vec<i128>,
    arg_scratch: Vec<i128>,
}

impl DenseSumIngest {
    fn new(shared: Arc<DenseSumShared>) -> Self {
        let ranges = shared.plan.ranges();
        let local = match shared.plan.mode {
            DenseSumMode::SmallRange => LocalRanges::None,
            DenseSumMode::PartitionedU32 => {
                LocalRanges::PartitionedU32((0..ranges).map(|_| RangeRows::default()).collect())
            }
            DenseSumMode::PartitionedU64 => {
                LocalRanges::PartitionedU64((0..ranges).map(|_| RangeRows::default()).collect())
            }
        };
        Self {
            shared,
            local,
            out_of_range: OutOfRangeGroups::default(),
            key_scratch: Vec::new(),
            arg_scratch: Vec::new(),
        }
    }

    fn ingest(&mut self, keys: impl KeySource, args: impl ArgSource) -> Result<()> {
        let plan = &self.shared.plan;
        let out_of_range = &mut self.out_of_range;
        match (&mut self.local, &self.shared.mode_state) {
            (_, DenseModeState::SmallRange(state)) => {
                state.ingest(&keys, &args, out_of_range, &plan.sum_return_type)
            }
            (LocalRanges::PartitionedU32(ranges), _) => {
                split_into_ranges(ranges, &keys, &args, out_of_range, plan)
            }
            (LocalRanges::PartitionedU64(ranges), _) => {
                split_into_ranges(ranges, &keys, &args, out_of_range, plan)
            }
            (LocalRanges::None, _) => unreachable!(),
        }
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
        let plan = &self.shared.plan;
        let key_min = plan.key_min;
        let max_fast_arg = plan.max_fast_arg();
        let key_entry = block.get_by_offset(plan.key_index);
        let arg_entry = block.get_by_offset(plan.arg_index);

        let (key_col, key_val) = strip_nullable_entry(key_entry);
        let (arg_col, arg_val) = strip_nullable_entry(arg_entry);

        // Hot zero-copy paths for non-null `Int64` keys with plain or dictionary `Decimal64`/`Int64` args.
        if key_val.is_none()
            && arg_val.is_none()
            && let Some(Column::Number(NumberColumn::Int64(keys))) = key_col
            && let Some(arg_col) = arg_col
        {
            let keys = Int64Keys {
                keys,
                key_min: key_min as i64,
            };
            let max_fast_arg = max_fast_arg.min(i64::MAX as i128) as i64;
            if let Some(args) = i64_slice_of_arg(arg_col) {
                self.ingest(keys, Int64Args { args, max_fast_arg })?;
                return Ok(vec![]);
            }
            if let Column::Encoded(EncodedColumn::Dict(dict_col)) = arg_col
                && let Some(dict) = i64_slice_of_arg(&dict_col.values)
            {
                with_narrow_buffer!(&dict_col.keys, |codes| {
                    if let Some(args) = DictInt64Args::try_new(codes, dict, max_fast_arg) {
                        self.ingest(keys, args)?;
                        return Ok(vec![]);
                    }
                })
            }
        }

        // General path supporting all integer key types, all numeric/decimal arg types,
        // FOR/Dict/Const encodings, and unexpected NULLs.
        let mut keys = std::mem::take(&mut self.key_scratch);
        let mut args = std::mem::take(&mut self.arg_scratch);
        let key_validity = read_keys_to_i128(key_entry, &mut keys)?;
        let arg_validity = read_args_to_i128(arg_entry, &mut args)?;
        self.ingest(
            AnyKeys {
                keys: &keys,
                validity: key_validity.as_ref(),
                key_min,
            },
            AnyArgs {
                args: &args,
                validity: arg_validity.as_ref(),
                max_fast_arg,
            },
        )?;
        self.key_scratch = keys;
        self.arg_scratch = args;
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        let mut local = std::mem::replace(&mut self.local, LocalRanges::None);
        let out_of_range = std::mem::take(&mut self.out_of_range);
        if !output {
            // Cancelled downstream: drop thread-local buffers immediately.
            return Ok(vec![]);
        }

        match (&mut local, &self.shared.mode_state) {
            (LocalRanges::PartitionedU32(local), DenseModeState::PartitionedU32(shared)) => {
                hand_over_ranges(local, shared)
            }
            (LocalRanges::PartitionedU64(local), DenseModeState::PartitionedU64(shared)) => {
                hand_over_ranges(local, shared)
            }
            _ => {}
        }

        if !out_of_range.0.is_empty() {
            let sum_ty = &self.shared.plan.sum_return_type;
            let mut shared = self.shared.out_of_range.lock();
            for (key, group) in out_of_range.0 {
                shared.add(key, group.seen_non_null.then_some(group.sum), sum_ty)?;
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

    /// Pushes the non-zero `sums` of the consecutive keys from `first_key` that pass `having`.
    fn push_dense<W: PackedWord>(
        &mut self,
        first_key: i128,
        sums: impl Iterator<Item = W>,
        having: &HavingBound,
    ) {
        let Some((lo, hi)) = W::having_range(having) else {
            return;
        };
        for (i, sum) in sums.enumerate() {
            if sum.in_range(lo, hi) {
                self.push_non_null(first_key + i as i128, sum.into() as i128);
            }
        }
    }

    fn push_group(&mut self, key: Option<i128>, group: ExactGroup, having: &HavingBound) {
        if group.seen_non_null {
            if having.matches_i128(group.sum) {
                self.push_opt(key, Some(group.sum));
            }
        } else if having.is_unbounded() {
            self.push_opt(key, None);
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

    fn emit_work_unit(&mut self, idx: usize) -> Result<()> {
        let plan = &self.shared.plan;
        let batch = &mut self.batch;
        match &self.shared.mode_state {
            DenseModeState::SmallRange(state) => state.emit_chunk(idx, plan, batch),
            DenseModeState::PartitionedU32(ranges) => {
                emit_range(ranges, idx, plan, &mut self.sums_u32, batch)
            }
            DenseModeState::PartitionedU64(ranges) => {
                emit_range(ranges, idx, plan, &mut self.sums_u64, batch)
            }
        }
    }

    fn emit_out_of_range(&mut self) {
        let groups = std::mem::take(&mut *self.shared.out_of_range.lock());
        for (key, group) in groups.0 {
            self.batch.push_group(key, group, &self.shared.plan.having);
        }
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
                self.emit_out_of_range();
            } else {
                self.emit_work_unit(idx)?;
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
    use databend_common_meta_app::tenant::Tenant;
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
            max_rows: 4_000_000,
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
            max_rows: 600_037_902,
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
            max_rows: 40_000_000,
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

    fn plan_partitioned(
        width: u64,
        max_rows: u64,
        estimated_rows: u64,
        budget: usize,
        threads: usize,
    ) -> Option<DenseSumMode> {
        let hint = DenseSumHint {
            key_min: 1,
            key_max: width as i128,
            arg_min: 100,
            arg_max: 5000,
            max_rows,
            estimated_rows,
            estimated_groups: None,
            having: HavingBound::unbounded(),
        };
        DenseSumPlan::try_create(
            0,
            1,
            &DataType::Number(NumberDataType::Int64),
            &DataType::Decimal(DecimalSize::new_unchecked(15, 2)),
            DataType::Decimal(DecimalSize::new_unchecked(18, 2)).wrap_nullable(),
            &hint,
            budget,
            threads,
            65536,
        )
        .map(|plan| plan.mode)
    }

    #[test]
    fn test_partitioned_admission_bounds_buffered_rows() {
        const GIB: usize = 1024 * 1024 * 1024;
        let u32_mode = Some(DenseSumMode::PartitionedU32);

        // TPC-H Q18 at SF100: 1 row per slot over the sparse keys, 4 if they were dense.
        let rows = 600_037_902;
        assert_eq!(
            plan_partitioned(600_000_000, rows, rows, 4 * GIB, 32),
            u32_mode
        );
        assert_eq!(
            plan_partitioned(150_000_000, rows, rows, 4 * GIB, 32),
            u32_mode
        );

        // Many rows per slot stay on hash aggregation however large the budget is.
        let width = 50_000_000;
        assert_eq!(
            plan_partitioned(width, width * 16, width * 16, usize::MAX, 32),
            u32_mode
        );
        for rows in [width * 16 + 1, width * 100] {
            assert_eq!(plan_partitioned(width, rows, rows, usize::MAX, 32), None);
        }

        // A low filter estimate does not lower the rows the budget must hold.
        assert_eq!(
            plan_partitioned(width, width * 10, width, 2 * GIB, 32),
            None
        );
        assert_eq!(plan_partitioned(width, width, width, 2 * GIB, 32), u32_mode);

        // The partially filled runs of each thread count: 3815 ranges of 4 KiB per thread.
        let (width, rows) = (1_000_000_000, 500_000_000);
        assert_eq!(plan_partitioned(width, rows, rows, 3 * GIB, 32), u32_mode);
        assert_eq!(plan_partitioned(width, rows, rows, 3 * GIB, 256), None);
    }

    #[test]
    fn test_memory_budget_is_always_finite() -> Result<()> {
        let settings = Settings::create(Tenant::new_literal("dense_sum"));
        let budget = |max_memory: u64, spill_ratio: u64, max_query_memory: u64| {
            for (name, value) in [
                ("max_memory_usage", max_memory),
                ("aggregate_spilling_memory_ratio", spill_ratio),
                ("max_query_memory_usage", max_query_memory),
            ] {
                settings.set_setting(name.to_string(), value.to_string())?;
            }
            dense_sum_memory_budget(&settings)
        };

        assert_eq!(budget(1000, 60, 0)?, 300);
        assert_eq!(budget(1000, 0, 0)?, 500);
        assert_eq!(budget(1000, 0, 400)?, 200);
        assert_eq!(budget(0, 0, 400)?, 200);
        assert_eq!(budget(0, 60, 0)?, DEFAULT_MEMORY_BUDGET);
        assert_eq!(budget(0, 0, 0)?, DEFAULT_MEMORY_BUDGET);
        Ok(())
    }

    #[test]
    fn test_small_range_wraps_integer_sums_before_having() -> Result<()> {
        for (sum_type, wraps, having, wrapped_sum) in [
            (
                NumberDataType::Int64,
                1u64 << 31,
                HavingBound {
                    min_inclusive: i128::MIN,
                    max_inclusive: -1,
                },
                i64::MIN as i128 + 5,
            ),
            (
                NumberDataType::UInt64,
                1u64 << 32,
                HavingBound {
                    min_inclusive: i128::MIN,
                    max_inclusive: 5,
                },
                5,
            ),
        ] {
            let plan = DenseSumPlan {
                key_index: 0,
                arg_index: 1,
                key_type: DenseKeyType::Int64,
                key_nullable: false,
                arg_type: DenseArgType::Int64,
                sum_return_type: DataType::Number(sum_type).wrap_nullable(),
                key_min: 0,
                slots: 100,
                arg_max: u32::MAX as i128,
                having,
                mode: DenseSumMode::SmallRange,
                max_threads: 1,
                max_block_rows: 128,
            };
            let state = SmallRangeState::new(plan.slots);
            state.totals[7].store(5, Ordering::Relaxed);
            state.totals[8].store(6, Ordering::Relaxed);
            state.exceptions.lock().entry(7).or_default().wraps = wraps;

            let mut batch = EmitBatchBuilder::new(&plan);
            state.emit_chunk(0, &plan, &mut batch)?;
            let mut out = VecDeque::new();
            batch.flush_all(&mut out)?;
            assert_eq!(
                collect_results(out.make_contiguous()),
                BTreeMap::from([(Some(7), Some(wrapped_sum))])
            );
        }
        Ok(())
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
