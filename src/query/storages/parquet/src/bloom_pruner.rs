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

//! Apache Parquet Split-Block Bloom Filter (SBBF) row-group pruner with strict `Event::Async`
//! (coalesced `DiskCachedStorage` / `ParquetChunkCache` byte-range fetch) and `Event::Sync`
//! (`QueryWorkerPool` Thrift header decode + `XxHash64` SBBF probe) separation.

use std::collections::HashMap;
use std::ops::Range;

use bytes::Buf;
use bytes::Bytes;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_expression::Cast;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::decimal::DecimalScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use jsonb::keypath::OwnedKeyPath;
use parquet::basic::LogicalType;
use parquet::basic::TimeUnit;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::Sbbf;
use parquet::errors::ParquetError;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type as ParquetType;

use crate::read_schema::ParquetReadSchema;

const MAX_IN_LIST_BLOOM_CANDIDATES: usize = 4096;
const SBBF_HEADER_ESTIMATE_BYTES: u64 = 64;
/// Fallback fetch window when an older Parquet writer recorded `bloom_filter_offset` without
/// `bloom_filter_length` (`<= 1 MiB` covers standard Iceberg `write.parquet.bloom-filter-max-bytes`).
const FALLBACK_BLOOM_FETCH_BYTES: u64 = (1024 * 1024) + SBBF_HEADER_ESTIMATE_BYTES;

#[derive(Clone, Debug, PartialEq, Eq)]
enum BloomTargetColumn {
    RootField {
        field_id: i32,
    },
    ShreddedVariantPath {
        source_name: String,
        field_path: Vec<String>,
    },
}

#[derive(Clone, Debug)]
enum BloomFilterExpr {
    And(Vec<BloomFilterExpr>),
    Or(Vec<BloomFilterExpr>),
    Probe {
        target: BloomTargetColumn,
        candidates: Vec<Scalar>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct ParquetBloomPruner {
    root: BloomFilterExpr,
}

#[derive(Clone, Copy, Debug)]
struct ResolvedLeaf {
    typed_leaf: usize,
    residual_value_leaf: Option<usize>,
}

pub(crate) struct PlannedBloomFetch {
    pub ranges: Vec<Range<u64>>,
    /// Maps `(rg_idx, leaf_idx)` -> `(range_idx_in_ranges, base_file_offset)`.
    chunk_lookup: HashMap<(usize, usize), (usize, u64)>,
    resolved_targets: Vec<Option<ResolvedLeaf>>,
}

impl PlannedBloomFetch {
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }
}

struct OffsetBytesChunkReader {
    base_offset: u64,
    file_end: u64,
    bytes: Bytes,
}

impl Length for OffsetBytesChunkReader {
    fn len(&self) -> u64 {
        self.file_end
    }
}

impl ChunkReader for OffsetBytesChunkReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let slice = self.get_bytes(start, (self.file_end.saturating_sub(start)) as usize)?;
        Ok(slice.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let rel_start = start.checked_sub(self.base_offset).ok_or_else(|| {
            ParquetError::General(format!(
                "Bloom slice start {start} precedes base offset {}",
                self.base_offset
            ))
        })? as usize;
        if rel_start > self.bytes.len() {
            return Err(ParquetError::General(format!(
                "Bloom slice relative start {rel_start} exceeds buffer len {}",
                self.bytes.len()
            )));
        }
        let end = rel_start.saturating_add(length).min(self.bytes.len());
        Ok(self.bytes.slice(rel_start..end))
    }
}

impl ParquetBloomPruner {
    pub fn try_create(
        func_ctx: FunctionContext,
        table_schema: &TableSchema,
        read_schema: &ParquetReadSchema,
        virtual_fields: &[VirtualColumnField],
        filter_expr: &Expr<String>,
    ) -> Option<Self> {
        let vc_by_name: HashMap<&str, &VirtualColumnField> = virtual_fields
            .iter()
            .map(|vc| (vc.name.as_str(), vc))
            .collect();
        let root = compile_bloom_expr(
            &func_ctx,
            table_schema,
            read_schema,
            &vc_by_name,
            filter_expr,
        )?;
        Some(Self { root })
    }

    pub fn try_create_all<'a>(
        func_ctx: FunctionContext,
        table_schema: &TableSchema,
        read_schema: &ParquetReadSchema,
        virtual_fields: &[VirtualColumnField],
        filter_exprs: impl IntoIterator<Item = &'a Expr<String>>,
    ) -> Option<Self> {
        let vc_by_name: HashMap<&str, &VirtualColumnField> = virtual_fields
            .iter()
            .map(|vc| (vc.name.as_str(), vc))
            .collect();
        let children: Vec<BloomFilterExpr> = filter_exprs
            .into_iter()
            .filter_map(|expr| {
                compile_bloom_expr(&func_ctx, table_schema, read_schema, &vc_by_name, expr)
            })
            .collect();
        let root = match children.len() {
            0 => return None,
            1 => children.into_iter().next().unwrap(),
            _ => BloomFilterExpr::And(children),
        };
        Some(Self { root })
    }

    pub fn combine(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        match (a, b) {
            (Some(a), Some(b)) => Some(Self {
                root: BloomFilterExpr::And(vec![a.root, b.root]),
            }),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    /// Plans byte ranges to fetch for all surviving row groups on `Event::Sync`.
    pub fn plan_fetch(
        &self,
        read_schema: &ParquetReadSchema,
        file_schema: &SchemaDescriptor,
        row_groups: &[RowGroupMetaData],
        surviving: &[bool],
        file_size: Option<u64>,
    ) -> PlannedBloomFetch {
        let mut target_list: Vec<BloomTargetColumn> = Vec::new();
        collect_targets(&self.root, &mut target_list);

        let resolved_targets: Vec<Option<ResolvedLeaf>> = target_list
            .iter()
            .map(|target| resolve_target_leaf(target, read_schema, file_schema))
            .collect();

        let mut ranges = Vec::new();
        let mut chunk_lookup = HashMap::new();

        for (rg_idx, rg) in row_groups.iter().enumerate() {
            if !surviving.get(rg_idx).copied().unwrap_or(false) {
                continue;
            }
            let rg_rows = rg.num_rows().max(0) as u64;
            for leaf_opt in &resolved_targets {
                let Some(resolved) = leaf_opt else {
                    continue;
                };
                if let Some(val_leaf) = resolved.residual_value_leaf {
                    // Shredded Variant `typed_value` leaf is only authoritative when residual
                    // `.value` is proven 100% null across this row group.
                    let all_null = rg
                        .column(val_leaf)
                        .statistics()
                        .and_then(|s| s.null_count_opt())
                        == Some(rg_rows);
                    if !all_null {
                        continue;
                    }
                }
                if chunk_lookup.contains_key(&(rg_idx, resolved.typed_leaf)) {
                    continue;
                }
                let col_meta = rg.column(resolved.typed_leaf);
                let Some(offset) = col_meta
                    .bloom_filter_offset()
                    .and_then(|o| u64::try_from(o).ok())
                else {
                    continue;
                };
                let len = match col_meta
                    .bloom_filter_length()
                    .and_then(|l| u64::try_from(l).ok())
                {
                    Some(0) => continue,
                    Some(l) => l,
                    None => FALLBACK_BLOOM_FETCH_BYTES,
                };
                let mut end = offset.saturating_add(len);
                if let Some(total_size) = file_size
                    && total_size > offset
                {
                    end = end.min(total_size);
                }
                if end <= offset {
                    continue;
                }
                let range_idx = ranges.len();
                ranges.push(offset..end);
                chunk_lookup.insert((rg_idx, resolved.typed_leaf), (range_idx, offset));
            }
        }

        PlannedBloomFetch {
            ranges,
            chunk_lookup,
            resolved_targets,
        }
    }

    /// Evaluates fetched SBBF buffers on `Event::Sync` (`QueryWorkerPool`), updating `surviving`
    /// in place (`false` when definitively absent from the row group).
    pub fn evaluate_fetched(
        &self,
        row_groups: &[RowGroupMetaData],
        plan: &PlannedBloomFetch,
        fetched_slices: &[Bytes],
        surviving: &mut [bool],
    ) {
        let mut decoded_sbbfs: HashMap<(usize, usize), Option<Sbbf>> = HashMap::new();

        for (rg_idx, rg) in row_groups.iter().enumerate() {
            if !surviving.get(rg_idx).copied().unwrap_or(false) {
                continue;
            }
            let mut target_cursor = 0usize;
            if !eval_expr_on_row_group(
                &self.root,
                rg_idx,
                rg,
                plan,
                fetched_slices,
                &mut decoded_sbbfs,
                &mut target_cursor,
            ) {
                surviving[rg_idx] = false;
            }
        }
    }
}

fn collect_targets(expr: &BloomFilterExpr, out: &mut Vec<BloomTargetColumn>) {
    match expr {
        BloomFilterExpr::And(children) | BloomFilterExpr::Or(children) => {
            for child in children {
                collect_targets(child, out);
            }
        }
        BloomFilterExpr::Probe { target, .. } => out.push(target.clone()),
    }
}

fn eval_expr_on_row_group(
    expr: &BloomFilterExpr,
    rg_idx: usize,
    rg: &RowGroupMetaData,
    plan: &PlannedBloomFetch,
    fetched_slices: &[Bytes],
    decoded_sbbfs: &mut HashMap<(usize, usize), Option<Sbbf>>,
    target_cursor: &mut usize,
) -> bool {
    match expr {
        BloomFilterExpr::And(children) => {
            // Note: we must advance `target_cursor` deterministically across all children,
            // so evaluate or skip remaining target slots accurately on short-circuit.
            let mut keep = true;
            for child in children {
                if keep {
                    keep = eval_expr_on_row_group(
                        child,
                        rg_idx,
                        rg,
                        plan,
                        fetched_slices,
                        decoded_sbbfs,
                        target_cursor,
                    );
                } else {
                    *target_cursor += count_probe_nodes(child);
                }
            }
            keep
        }
        BloomFilterExpr::Or(children) => {
            let mut any_keep = false;
            for child in children {
                if !any_keep {
                    any_keep = eval_expr_on_row_group(
                        child,
                        rg_idx,
                        rg,
                        plan,
                        fetched_slices,
                        decoded_sbbfs,
                        target_cursor,
                    );
                } else {
                    *target_cursor += count_probe_nodes(child);
                }
            }
            any_keep
        }
        BloomFilterExpr::Probe { candidates, .. } => {
            let slot = *target_cursor;
            *target_cursor += 1;
            let Some(resolved) = plan.resolved_targets.get(slot).and_then(|x| *x) else {
                return true;
            };
            let Some(&(range_idx, base_offset)) =
                plan.chunk_lookup.get(&(rg_idx, resolved.typed_leaf))
            else {
                return true;
            };
            let col_meta = rg.column(resolved.typed_leaf);
            let sbbf_opt = decoded_sbbfs
                .entry((rg_idx, resolved.typed_leaf))
                .or_insert_with(|| {
                    let bytes = fetched_slices.get(range_idx)?.clone();
                    let reader = OffsetBytesChunkReader {
                        base_offset,
                        file_end: base_offset.saturating_add(bytes.len() as u64),
                        bytes,
                    };
                    Sbbf::read_from_column_chunk(col_meta, &reader)
                        .ok()
                        .flatten()
                });
            let Some(sbbf) = sbbf_opt.as_ref() else {
                return true;
            };
            candidates
                .iter()
                .any(|scalar| check_scalar_in_sbbf(sbbf, col_meta, scalar).unwrap_or(true))
        }
    }
}

fn count_probe_nodes(expr: &BloomFilterExpr) -> usize {
    match expr {
        BloomFilterExpr::And(children) | BloomFilterExpr::Or(children) => {
            children.iter().map(count_probe_nodes).sum()
        }
        BloomFilterExpr::Probe { .. } => 1,
    }
}

/// Checks whether `scalar` may exist in `sbbf` according to Parquet physical encoding rules.
/// Returns `None` when the physical/logical combination cannot be proved sound (caller treats as `true`).
fn check_scalar_in_sbbf(
    sbbf: &Sbbf,
    col_meta: &ColumnChunkMetaData,
    scalar: &Scalar,
) -> Option<bool> {
    let phys_ty = col_meta.column_type();
    let descr = col_meta.column_descr();
    match (scalar, phys_ty) {
        (Scalar::String(s), PhysicalType::BYTE_ARRAY) => Some(sbbf.check(s.as_bytes())),
        (Scalar::Binary(bytes), PhysicalType::BYTE_ARRAY) => Some(sbbf.check(bytes.as_slice())),
        (Scalar::Number(NumberScalar::Int64(v)), PhysicalType::INT64) => Some(sbbf.check(v)),
        (Scalar::Number(NumberScalar::UInt64(v)), PhysicalType::INT64) => {
            Some(sbbf.check(&(*v as i64)))
        }
        (Scalar::Number(NumberScalar::Int32(v)), PhysicalType::INT32) => Some(sbbf.check(v)),
        (Scalar::Number(NumberScalar::UInt32(v)), PhysicalType::INT32) => {
            Some(sbbf.check(&(*v as i32)))
        }
        (Scalar::Number(NumberScalar::Int16(v)), PhysicalType::INT32) => {
            Some(sbbf.check(&i32::from(*v)))
        }
        (Scalar::Number(NumberScalar::Int8(v)), PhysicalType::INT32) => {
            Some(sbbf.check(&i32::from(*v)))
        }
        (Scalar::Number(NumberScalar::UInt16(v)), PhysicalType::INT32) => {
            Some(sbbf.check(&i32::from(*v)))
        }
        (Scalar::Number(NumberScalar::UInt8(v)), PhysicalType::INT32) => {
            Some(sbbf.check(&i32::from(*v)))
        }
        // Shredded Variant may promote Int32/Int16/Int8 into physical INT64.
        (Scalar::Number(NumberScalar::Int32(v)), PhysicalType::INT64) => {
            Some(sbbf.check(&i64::from(*v)))
        }
        (Scalar::Date(days), PhysicalType::INT32) => Some(sbbf.check(days)),
        (Scalar::Timestamp(micros), PhysicalType::INT64) => match descr.logical_type_ref() {
            Some(LogicalType::Timestamp {
                unit: TimeUnit::MICROS,
                ..
            }) => Some(sbbf.check(micros)),
            _ => None,
        },
        (Scalar::Decimal(DecimalScalar::Decimal64(val, size)), PhysicalType::INT32) => {
            if descr.type_scale() == i32::from(size.scale())
                && let Ok(v32) = i32::try_from(*val)
            {
                Some(sbbf.check(&v32))
            } else {
                None
            }
        }
        (Scalar::Decimal(DecimalScalar::Decimal64(val, size)), PhysicalType::INT64) => {
            if descr.type_scale() == i32::from(size.scale()) {
                Some(sbbf.check(val))
            } else {
                None
            }
        }
        (
            Scalar::Decimal(DecimalScalar::Decimal64(val, size)),
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
        ) => check_decimal128_fixed_len(
            sbbf,
            descr.type_scale(),
            descr.type_length(),
            i128::from(*val),
            size.scale(),
        ),
        (Scalar::Decimal(DecimalScalar::Decimal128(val, size)), PhysicalType::INT32) => {
            if descr.type_scale() == i32::from(size.scale())
                && let Ok(v32) = i32::try_from(*val)
            {
                Some(sbbf.check(&v32))
            } else {
                None
            }
        }
        (Scalar::Decimal(DecimalScalar::Decimal128(val, size)), PhysicalType::INT64) => {
            if descr.type_scale() == i32::from(size.scale())
                && let Ok(v64) = i64::try_from(*val)
            {
                Some(sbbf.check(&v64))
            } else {
                None
            }
        }
        (
            Scalar::Decimal(DecimalScalar::Decimal128(val, size)),
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
        ) => check_decimal128_fixed_len(
            sbbf,
            descr.type_scale(),
            descr.type_length(),
            *val,
            size.scale(),
        ),
        _ => None,
    }
}

fn check_decimal128_fixed_len(
    sbbf: &Sbbf,
    file_scale: i32,
    len: i32,
    val: i128,
    scalar_scale: u8,
) -> Option<bool> {
    if file_scale != i32::from(scalar_scale) || !(1..=16).contains(&len) {
        return None;
    }
    let len_usize = len as usize;
    let be = val.to_be_bytes();
    let sign_byte = if val < 0 { 0xFF } else { 0x00 };
    if be[..16 - len_usize].iter().any(|&b| b != sign_byte)
        || ((be[16 - len_usize] & 0x80 != 0) != (val < 0))
    {
        // Out of range of the file's fixed-length decimal width -> cannot exist in file!
        return Some(false);
    }
    Some(sbbf.check(&be[16 - len_usize..]))
}

fn resolve_target_leaf(
    target: &BloomTargetColumn,
    read_schema: &ParquetReadSchema,
    file_schema: &SchemaDescriptor,
) -> Option<ResolvedLeaf> {
    match target {
        BloomTargetColumn::RootField { field_id } => {
            let leaf = file_schema.columns().iter().position(|col| {
                let info = col.self_type().get_basic_info();
                col.path().parts().len() == 1 && info.has_id() && info.id() == *field_id
            })?;
            Some(ResolvedLeaf {
                typed_leaf: leaf,
                residual_value_leaf: None,
            })
        }
        BloomTargetColumn::ShreddedVariantPath {
            source_name,
            field_path,
        } => {
            let mut cur = read_schema
                .find_file_node_for_field_name(source_name, file_schema)
                .ok()??;
            if !matches!(
                cur.get_basic_info().logical_type_ref(),
                Some(LogicalType::Variant { .. })
            ) {
                return None;
            }
            for seg in field_path {
                let tv_group = find_group_child(cur, "typed_value")?;
                cur = find_group_child(tv_group, seg)?;
            }
            let typed_node = find_group_child(cur, "typed_value")?;
            if !matches!(typed_node, ParquetType::PrimitiveType { .. }) {
                return None;
            }
            let typed_ptr = std::ptr::from_ref(typed_node);
            let typed_leaf = (0..file_schema.num_columns())
                .find(|&idx| std::ptr::eq(file_schema.column(idx).self_type(), typed_ptr))?;
            let residual_value_leaf = find_group_child(cur, "value").and_then(|val_node| {
                let val_ptr = std::ptr::from_ref(val_node);
                (0..file_schema.num_columns())
                    .find(|&idx| std::ptr::eq(file_schema.column(idx).self_type(), val_ptr))
            });
            Some(ResolvedLeaf {
                typed_leaf,
                residual_value_leaf,
            })
        }
    }
}

fn find_group_child<'a>(node: &'a ParquetType, name: &str) -> Option<&'a ParquetType> {
    let ParquetType::GroupType { fields, .. } = node else {
        return None;
    };
    fields.iter().find(|f| f.name() == name).map(AsRef::as_ref)
}

fn compile_bloom_expr(
    func_ctx: &FunctionContext,
    table_schema: &TableSchema,
    read_schema: &ParquetReadSchema,
    vc_by_name: &HashMap<&str, &VirtualColumnField>,
    expr: &Expr<String>,
) -> Option<BloomFilterExpr> {
    let Expr::FunctionCall(FunctionCall { id, args, .. }) = expr else {
        return None;
    };
    match id.name() {
        "and" | "and_filters" => {
            let children: Vec<BloomFilterExpr> = args
                .iter()
                .filter_map(|arg| {
                    compile_bloom_expr(func_ctx, table_schema, read_schema, vc_by_name, arg)
                })
                .collect();
            match children.len() {
                0 => None,
                1 => children.into_iter().next(),
                _ => Some(BloomFilterExpr::And(children)),
            }
        }
        "or" | "or_filters" => {
            // An OR is only prunable when EVERY branch can be checked soundly.
            let mut children = Vec::with_capacity(args.len());
            for arg in args {
                children.push(compile_bloom_expr(
                    func_ctx,
                    table_schema,
                    read_schema,
                    vc_by_name,
                    arg,
                )?);
            }
            if children.is_empty() {
                None
            } else if let Some(BloomFilterExpr::Probe {
                target: first_target,
                ..
            }) = children.first()
                && children.iter().all(
                    |c| matches!(c, BloomFilterExpr::Probe { target, .. } if target == first_target),
                )
            {
                let target = first_target.clone();
                let mut candidates = Vec::with_capacity(children.len());
                for child in children {
                    if let BloomFilterExpr::Probe { candidates: cs, .. } = child {
                        candidates.extend(cs);
                    }
                }
                (candidates.len() <= MAX_IN_LIST_BLOOM_CANDIDATES)
                    .then_some(BloomFilterExpr::Probe { target, candidates })
            } else {
                Some(BloomFilterExpr::Or(children))
            }
        }
        "eq" => match args.as_slice() {
            [lhs, rhs] => {
                compile_eq_pair(func_ctx, table_schema, read_schema, vc_by_name, lhs, rhs).or_else(
                    || compile_eq_pair(func_ctx, table_schema, read_schema, vc_by_name, rhs, lhs),
                )
            }
            _ => None,
        },
        "contains" => match args.as_slice() {
            [
                Expr::Constant(Constant {
                    scalar: Scalar::Array(arr_col),
                    data_type: arr_ty,
                    ..
                }),
                col_expr,
            ] if arr_col.len() > 0 && arr_col.len() <= MAX_IN_LIST_BLOOM_CANDIDATES => {
                let DataType::Array(elem_ty) = arr_ty.remove_nullable() else {
                    return None;
                };
                let elem_ty = elem_ty.remove_nullable();
                let (target, col_ty) =
                    resolve_column_expr(table_schema, read_schema, vc_by_name, col_expr)?;
                let mut candidates = Vec::with_capacity(arr_col.len());
                for item in arr_col.iter() {
                    let owned = item.to_owned();
                    if owned.is_null() {
                        continue;
                    }
                    candidates.push(coerce_constant_to_column_type(
                        func_ctx, &owned, &elem_ty, &col_ty,
                    )?);
                }
                (!candidates.is_empty()).then_some(BloomFilterExpr::Probe { target, candidates })
            }
            _ => None,
        },
        _ => None,
    }
}

fn compile_eq_pair(
    func_ctx: &FunctionContext,
    table_schema: &TableSchema,
    read_schema: &ParquetReadSchema,
    vc_by_name: &HashMap<&str, &VirtualColumnField>,
    col_side: &Expr<String>,
    const_side: &Expr<String>,
) -> Option<BloomFilterExpr> {
    let (scalar, const_ty) = eval_constant_expr(func_ctx, const_side)?;
    if scalar.is_null() {
        return None;
    }
    let (target, col_ty) = resolve_column_expr(table_schema, read_schema, vc_by_name, col_side)?;
    let coerced = coerce_constant_to_column_type(func_ctx, &scalar, &const_ty, &col_ty)?;
    Some(BloomFilterExpr::Probe {
        target,
        candidates: vec![coerced],
    })
}

fn resolve_column_expr(
    table_schema: &TableSchema,
    read_schema: &ParquetReadSchema,
    vc_by_name: &HashMap<&str, &VirtualColumnField>,
    expr: &Expr<String>,
) -> Option<(BloomTargetColumn, DataType)> {
    match expr {
        Expr::ColumnRef(ColumnRef { id, .. }) => {
            if let Ok(idx) = table_schema.index_of(id) {
                let field = table_schema.field(idx);
                let field_id = read_schema.field_id(field.name()).ok()?;
                let dt = DataType::from(&field.data_type().remove_nullable());
                return is_supported_bloom_data_type(&dt)
                    .then_some((BloomTargetColumn::RootField { field_id }, dt));
            }
            if let Some(vc) = vc_by_name.get(id.as_str()) {
                let mut field_path = Vec::with_capacity(vc.key_paths.paths.len());
                for step in &vc.key_paths.paths {
                    match step {
                        OwnedKeyPath::Name(name) => field_path.push(name.clone()),
                        _ => return None,
                    }
                }
                if field_path.is_empty() {
                    return None;
                }
                let dt = DataType::from(&vc.data_type.remove_nullable());
                return is_supported_bloom_data_type(&dt).then_some((
                    BloomTargetColumn::ShreddedVariantPath {
                        source_name: vc.source_name.clone(),
                        field_path,
                    },
                    dt,
                ));
            }
            None
        }
        // Only unwrap lossless widening / nullability casts on the column reference
        // (e.g. `Nullable(Int32) -> Nullable(Int64)`).
        Expr::Cast(Cast {
            expr: inner,
            dest_type,
            ..
        }) => {
            let (target, src_ty) =
                resolve_column_expr(table_schema, read_schema, vc_by_name, inner)?;
            let dst_clean = dest_type.remove_nullable();
            let lossless = src_ty == dst_clean
                || matches!(
                    (&src_ty, &dst_clean),
                    (
                        DataType::Number(s),
                        DataType::Number(d)
                    ) if !s.is_float() && !d.is_float() && s.is_signed() == d.is_signed() && d.bit_width() >= s.bit_width()
                );
            lossless.then_some((target, src_ty))
        }
        _ => None,
    }
}

fn is_supported_bloom_data_type(dt: &DataType) -> bool {
    match dt {
        DataType::String | DataType::Date | DataType::Timestamp | DataType::Decimal(_) => true,
        DataType::Number(n) => !n.is_float(),
        _ => false,
    }
}

fn eval_constant_expr(
    func_ctx: &FunctionContext,
    expr: &Expr<String>,
) -> Option<(Scalar, DataType)> {
    if expr.contains_column_ref() {
        return None;
    }
    match expr {
        Expr::Constant(Constant {
            scalar, data_type, ..
        }) => Some((scalar.clone(), data_type.remove_nullable())),
        _ => {
            let idx_expr = expr
                .clone()
                .project_column_ref(|_| {
                    Err(databend_common_exception::ErrorCode::Internal(
                        "unexpected column ref in constant expr",
                    ))
                })
                .ok()?;
            eval_constant_usize_expr(func_ctx, &idx_expr)
        }
    }
}

fn eval_constant_usize_expr(func_ctx: &FunctionContext, expr: &Expr) -> Option<(Scalar, DataType)> {
    let empty_block = databend_common_expression::DataBlock::new(vec![], 1);
    let evaluator = Evaluator::new(&empty_block, func_ctx, &BUILTIN_FUNCTIONS);
    let val = evaluator.run(expr).ok()?;
    let scalar = val.index(0)?.to_owned();
    Some((scalar, expr.data_type().remove_nullable()))
}

fn coerce_constant_to_column_type(
    func_ctx: &FunctionContext,
    scalar: &Scalar,
    const_ty: &DataType,
    col_ty: &DataType,
) -> Option<Scalar> {
    if const_ty == col_ty {
        return Some(scalar.clone());
    }
    // Evaluate exact round-trip cast `col_ty <- const_ty <- col_ty` so out-of-range or
    // fractional literals (`WHERE int_col = 3.5` or `WHERE int32_col = 999999999999`) never
    // produce false positives or unsound casts: if `cast(cast(c as col_ty) as const_ty) != c`,
    // the equality predicate is impossible or non-exact, and when impossible we can't accidentally
    // miss rows (returning `None` falls back conservatively to min/max + row filter).
    let cast_to_col = Expr::Cast(Cast {
        span: None,
        is_try: true,
        expr: Box::new(Expr::Constant(Constant {
            span: None,
            scalar: scalar.clone(),
            data_type: const_ty.clone(),
        })),
        dest_type: col_ty.clone().wrap_nullable(),
    });
    let (coerced, _) = eval_constant_usize_expr(func_ctx, &cast_to_col)?;
    if coerced.is_null() {
        return None;
    }
    let cast_back = Expr::Cast(Cast {
        span: None,
        is_try: true,
        expr: Box::new(Expr::Constant(Constant {
            span: None,
            scalar: coerced.clone(),
            data_type: col_ty.clone(),
        })),
        dest_type: const_ty.clone().wrap_nullable(),
    });
    let (roundtrip, _) = eval_constant_usize_expr(func_ctx, &cast_back)?;
    (&roundtrip == scalar).then_some(coerced)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::NumberDataType;
    use databend_common_functions::local_fn;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use parquet::schema::types::ColumnPath;

    use super::*;

    #[test]
    fn test_parquet_sbbf_bloom_pruner_skips_absent_row_groups_and_keeps_matching() {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("item_id", ArrowDataType::Int64, false).with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
            ])),
            ArrowField::new("code", ArrowDataType::Utf8, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
        ]));

        // Two row groups with overlapping min/max ranges ([10, 1000]) so min/max cannot prune:
        // RG0 has even IDs {10, 1000} and "US", RG1 has odd IDs {11, 999} and "EU".
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_column_bloom_filter_enabled(ColumnPath::from("item_id"), true)
            .set_column_bloom_filter_enabled(ColumnPath::from("code"), true)
            .build();
        let mut parquet_bytes = Vec::new();
        {
            let mut writer =
                ArrowWriter::try_new(&mut parquet_bytes, arrow_schema.clone(), Some(props))
                    .unwrap();
            writer
                .write(
                    &RecordBatch::try_new(arrow_schema.clone(), vec![
                        Arc::new(Int64Array::from(vec![10, 1000])),
                        Arc::new(StringArray::from(vec![Some("US"), Some("AP")])),
                    ])
                    .unwrap(),
                )
                .unwrap();
            writer
                .write(
                    &RecordBatch::try_new(arrow_schema.clone(), vec![
                        Arc::new(Int64Array::from(vec![11, 999])),
                        Arc::new(StringArray::from(vec![Some("EU"), Some("JP")])),
                    ])
                    .unwrap(),
                )
                .unwrap();
            writer.close().unwrap();
        }

        let raw_bytes = Bytes::from(parquet_bytes);
        let reader_builder = ParquetRecordBatchReaderBuilder::try_new(raw_bytes.clone()).unwrap();
        let meta = reader_builder.metadata();
        let file_schema = meta.file_metadata().schema_descr();

        let table_schema = TableSchema::new(vec![
            TableField::new("item_id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("code", TableDataType::String.wrap_nullable()),
        ]);
        let read_schema = ParquetReadSchema::new(arrow_schema.as_ref().clone());

        // Filter: `item_id = 999` (inside RG0's [10, 1000] min/max, but absent from RG0's SBBF!).
        let eq_999 = local_fn!("eq")
            .call(vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: "item_id".to_string(),
                    data_type: DataType::Number(NumberDataType::Int64),
                    display_name: "item_id".to_string(),
                }),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int64(999)),
                    data_type: DataType::Number(NumberDataType::Int64),
                }),
            ])
            .unwrap();

        let pruner = ParquetBloomPruner::try_create(
            FunctionContext::default(),
            &table_schema,
            &read_schema,
            &[],
            &eq_999,
        )
        .unwrap();

        let mut surviving = vec![true, true];
        let plan = pruner.plan_fetch(
            &read_schema,
            file_schema,
            meta.row_groups(),
            &surviving,
            Some(raw_bytes.len() as u64),
        );
        assert_eq!(plan.ranges.len(), 2);
        let slices: Vec<Bytes> = plan
            .ranges
            .iter()
            .map(|r| raw_bytes.slice(r.start as usize..r.end as usize))
            .collect();
        pruner.evaluate_fetched(meta.row_groups(), &plan, &slices, &mut surviving);
        assert_eq!(surviving, vec![false, true]);

        // Multi-value `IN (...)` lowered to `contains(Constant(Array([11, 777])), item_id)`:
        // RG0 ({10, 1000}) is pruned, RG1 ({11, 999}) survives!
        let in_arr_col = databend_common_expression::Column::from_arrow_rs(
            Arc::new(Int64Array::from(vec![11, 777])),
            &DataType::Number(NumberDataType::Int64),
        )
        .unwrap();
        let in_expr = local_fn!("contains")
            .call(vec![
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Array(in_arr_col),
                    data_type: DataType::Array(Box::new(DataType::Number(NumberDataType::Int64))),
                }),
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: "item_id".to_string(),
                    data_type: DataType::Number(NumberDataType::Int64),
                    display_name: "item_id".to_string(),
                }),
            ])
            .unwrap();
        let in_pruner = ParquetBloomPruner::try_create(
            FunctionContext::default(),
            &table_schema,
            &read_schema,
            &[],
            &in_expr,
        )
        .unwrap();
        let mut surviving_in = vec![true, true];
        let plan_in = in_pruner.plan_fetch(
            &read_schema,
            file_schema,
            meta.row_groups(),
            &surviving_in,
            Some(raw_bytes.len() as u64),
        );
        let slices_in: Vec<Bytes> = plan_in
            .ranges
            .iter()
            .map(|r| raw_bytes.slice(r.start as usize..r.end as usize))
            .collect();
        in_pruner.evaluate_fetched(meta.row_groups(), &plan_in, &slices_in, &mut surviving_in);
        assert_eq!(surviving_in, vec![false, true]);

        // Join runtime `InList` (`or_filters(eq(col, v1), eq(col, v2), ...)`) coalesces into a
        // single target slot and prunes RG0 while keeping RG1 (`item_id = 11`).
        let rt_eqs: Vec<Expr<String>> = [11_i64, 555_i64, 9999_i64]
            .into_iter()
            .map(|v| {
                local_fn!("eq")
                    .call(vec![
                        Expr::ColumnRef(ColumnRef {
                            span: None,
                            id: "item_id".to_string(),
                            data_type: DataType::Number(NumberDataType::Int64),
                            display_name: "item_id".to_string(),
                        }),
                        Expr::Constant(Constant {
                            span: None,
                            scalar: Scalar::Number(NumberScalar::Int64(v)),
                            data_type: DataType::Number(NumberDataType::Int64),
                        }),
                    ])
                    .unwrap()
            })
            .collect();
        let rt_inlist = local_fn!("or_filters").call(rt_eqs).unwrap();
        let rt_pruner = ParquetBloomPruner::try_create_all(
            FunctionContext::default(),
            &table_schema,
            &read_schema,
            &[],
            [&rt_inlist],
        )
        .unwrap();
        let mut surviving_rt = vec![true, true];
        let plan_rt = rt_pruner.plan_fetch(
            &read_schema,
            file_schema,
            meta.row_groups(),
            &surviving_rt,
            Some(raw_bytes.len() as u64),
        );
        assert_eq!(plan_rt.resolved_targets.len(), 1);
        let slices_rt: Vec<Bytes> = plan_rt
            .ranges
            .iter()
            .map(|r| raw_bytes.slice(r.start as usize..r.end as usize))
            .collect();
        rt_pruner.evaluate_fetched(meta.row_groups(), &plan_rt, &slices_rt, &mut surviving_rt);
        assert_eq!(surviving_rt, vec![false, true]);
    }
}
