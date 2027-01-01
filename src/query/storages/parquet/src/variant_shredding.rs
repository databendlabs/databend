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

//! Apache Parquet / Iceberg v3 Variant Shredding (`typed_value`) writer discovery & storage-level
//! subcolumn projection / virtual-column pushdown.
//!
//! 1. **Adaptive Per-File Shredding (`FileVariantShredPlan`)**:
//!    Inspects the initial `RecordBatch` of each Parquet file, discovers frequent consistent
//!    scalar object paths up to depth 3, and losslessly shreds all `RecordBatch`es of that file
//!    via [`parquet_variant_compute::shred_variant`] while preserving outer Iceberg `PARQUET:field_id`
//!    and keeping inner `metadata` / `value` / `typed_value` ID-free.
//! 2. **Reader Subcolumn Pushdown (`project_variant_virtual_leaves` & `VariantVirtualExtractor`)**:
//!    Projects ONLY the required `metadata` + deepest matching `typed_value` leaves from Parquet
//!    (skipping unqueried sibling `typed_value` columns and huge residual `value` payloads!) and
//!    evaluates `PushDownInfo.virtual_column` directly into Databend `Column`s.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use arrow_array::StructArray;
use arrow_array::make_array;
use arrow_array::new_null_array;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::FieldRef as ArrowFieldRef;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Cast;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::format_runtime_keypaths;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::decimal::DecimalSize;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type as ParquetType;
use parquet::schema::types::TypePtr;
use parquet_variant::Variant;
use parquet_variant::VariantPath;
use parquet_variant::VariantPathElement;
use parquet_variant_compute::GetOptions;
use parquet_variant_compute::ShreddedSchemaBuilder;
use parquet_variant_compute::VariantArray;
use parquet_variant_compute::VariantType;
use parquet_variant_compute::shred_variant;
use parquet_variant_compute::variant_get;

use crate::read_schema::ParquetReadSchema;
use crate::read_schema::parquet_field_id;
use crate::variant_codec::is_parquet_variant_struct_field;
use crate::variant_codec::parquet_variant_array_to_jsonb;

const MAX_SHRED_SAMPLE_ROWS: usize = 128;
const MAX_SHRED_DEPTH: usize = 3;
const MAX_SHREDDED_PATHS_PER_COLUMN: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CandidateScalarType {
    Boolean,
    Int64,
    Float64,
    Utf8,
    /// Heterogeneous types or variable-scale `Variant::Decimal*` values (kept in residual `.value`
    /// so subsequent batches with higher decimal scale are never rounded by a fixed Arrow Decimal scale).
    Conflict,
}

impl CandidateScalarType {
    fn from_variant(v: &Variant<'_, '_>) -> Option<Self> {
        match v {
            Variant::BooleanTrue | Variant::BooleanFalse => Some(Self::Boolean),
            Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => {
                Some(Self::Int64)
            }
            Variant::Float(_) | Variant::Double(_) => Some(Self::Float64),
            Variant::Decimal4(_) | Variant::Decimal8(_) | Variant::Decimal16(_) => {
                Some(Self::Conflict)
            }
            Variant::String(_) | Variant::ShortString(_) => Some(Self::Utf8),
            _ => None,
        }
    }

    fn merge(self, other: Self) -> Self {
        if self == other { self } else { Self::Conflict }
    }

    fn to_arrow_data_type(self) -> Option<ArrowDataType> {
        match self {
            Self::Boolean => Some(ArrowDataType::Boolean),
            Self::Int64 => Some(ArrowDataType::Int64),
            Self::Float64 => Some(ArrowDataType::Float64),
            Self::Utf8 => Some(ArrowDataType::Utf8),
            Self::Conflict => None,
        }
    }
}

#[derive(Default)]
struct PathSampleStats {
    scalar_hits: usize,
    object_hits: usize,
    scalar_type: Option<CandidateScalarType>,
}

fn sample_variant_paths(
    variant: &Variant<'_, '_>,
    prefix: &mut Vec<String>,
    stats: &mut BTreeMap<Vec<String>, PathSampleStats>,
) {
    let Variant::Object(obj) = variant else {
        return;
    };
    if !prefix.is_empty() {
        stats.entry(prefix.clone()).or_default().object_hits += 1;
    }
    if prefix.len() >= MAX_SHRED_DEPTH {
        return;
    }
    for (key, val) in obj.iter() {
        if key.is_empty() || matches!(val, Variant::Null) {
            continue;
        }
        prefix.push(key.to_string());
        match &val {
            Variant::Object(_) => {
                sample_variant_paths(&val, prefix, stats);
            }
            _ => {
                if let Some(ty) = CandidateScalarType::from_variant(&val) {
                    let entry = stats.entry(prefix.clone()).or_default();
                    entry.scalar_hits += 1;
                    entry.scalar_type = Some(match entry.scalar_type {
                        Some(prev) => prev.merge(ty),
                        None => ty,
                    });
                }
            }
        }
        prefix.pop();
    }
}

fn infer_column_shred_type(array: &dyn Array) -> Option<ArrowDataType> {
    let va = VariantArray::try_new(array).ok()?;
    if va.typed_value_field().is_some() || va.is_empty() {
        return None;
    }

    let mut sampled_objects = 0usize;
    let mut stats: BTreeMap<Vec<String>, PathSampleStats> = BTreeMap::new();
    let mut prefix = Vec::with_capacity(MAX_SHRED_DEPTH);

    let step = (va.len() / MAX_SHRED_SAMPLE_ROWS).max(1);
    let mut idx = 0usize;
    let mut sampled = 0usize;
    while idx < va.len() && sampled < MAX_SHRED_SAMPLE_ROWS {
        if !va.is_null(idx)
            && let Ok(val) = va.try_value(idx)
        {
            sampled += 1;
            if matches!(val, Variant::Object(_)) {
                sampled_objects += 1;
                sample_variant_paths(&val, &mut prefix, &mut stats);
            }
        }
        idx += step;
    }

    if sampled_objects == 0 || stats.is_empty() {
        return None;
    }

    let min_hits = (sampled_objects / 10).max(1);
    let mut candidates: Vec<(Vec<String>, usize, ArrowDataType)> = stats
        .into_iter()
        .filter_map(|(path, st)| {
            // Never shred a path that appeared as both an inner object and a scalar leaf.
            if st.object_hits > 0 || st.scalar_hits < min_hits {
                return None;
            }
            let arrow_ty = st.scalar_type?.to_arrow_data_type()?;
            Some((path, st.scalar_hits, arrow_ty))
        })
        .collect();

    if candidates.is_empty() {
        return None;
    }

    // Also drop any leaf path that is an ancestor prefix of another candidate path.
    let all_paths: Vec<Vec<String>> = candidates.iter().map(|(p, _, _)| p.clone()).collect();
    candidates.retain(|(path, _, _)| {
        !all_paths
            .iter()
            .any(|other| other.len() > path.len() && other.starts_with(path))
    });
    if candidates.is_empty() {
        return None;
    }

    candidates.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    candidates.truncate(MAX_SHREDDED_PATHS_PER_COLUMN);

    let mut builder = ShreddedSchemaBuilder::new();
    for (path, _, arrow_ty) in &candidates {
        let elements: Vec<VariantPathElement<'_>> = path
            .iter()
            .map(|seg| VariantPathElement::from(seg.as_str()))
            .collect();
        builder = builder
            .with_path(VariantPath::from(elements), arrow_ty)
            .ok()?;
    }
    let built = builder.build();
    (!built.is_null()).then_some(built)
}

fn shred_single_column(
    col: &ArrayRef,
    base_field: &ArrowField,
    shred_type: &ArrowDataType,
) -> Result<(ArrowFieldRef, ArrayRef)> {
    let va = VariantArray::try_new(col.as_ref()).map_err(|e| {
        ErrorCode::Internal(format!(
            "Invalid VariantArray for shredding '{}': {e}",
            base_field.name()
        ))
    })?;
    let shredded = shred_variant(&va, shred_type).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to shred Variant column '{}': {e}",
            base_field.name()
        ))
    })?;
    let struct_arr: StructArray = shredded.into();
    let mut new_field = ArrowField::new(
        base_field.name(),
        struct_arr.data_type().clone(),
        base_field.is_nullable(),
    )
    .with_extension_type(VariantType);
    // Preserve outer field metadata (including `PARQUET:field_id`) alongside `VariantType` extension keys.
    let mut meta = base_field.metadata().clone();
    meta.extend(new_field.metadata().clone());
    new_field = new_field.with_metadata(meta);
    Ok((Arc::new(new_field), Arc::new(struct_arr)))
}

/// Per-file Variant shredding plan locked on the first non-empty `RecordBatch` of a Parquet file
/// so every subsequent batch in that file shares one physical Arrow/Parquet schema.
#[derive(Clone, Debug)]
pub struct FileVariantShredPlan {
    file_arrow_schema: ArrowSchemaRef,
    column_shred_types: Vec<Option<ArrowDataType>>,
    has_any_shredded: bool,
}

impl FileVariantShredPlan {
    pub fn discover_and_shred_first_batch(
        base_arrow_schema: &ArrowSchemaRef,
        first_batch: &RecordBatch,
    ) -> Result<(Self, RecordBatch)> {
        let num_cols = base_arrow_schema.fields().len();
        let mut column_shred_types = Vec::with_capacity(num_cols);
        let mut new_fields = Vec::with_capacity(num_cols);
        let mut new_columns = Vec::with_capacity(num_cols);
        let mut has_any_shredded = false;

        for (idx, field) in base_arrow_schema.fields().iter().enumerate() {
            let col = first_batch.column(idx);
            if is_parquet_variant_struct_field(field.as_ref())
                && let Some(shred_ty) = infer_column_shred_type(col.as_ref())
                && let Ok((shredded_field, shredded_col)) =
                    shred_single_column(col, field.as_ref(), &shred_ty)
            {
                has_any_shredded = true;
                column_shred_types.push(Some(shred_ty));
                new_fields.push(shredded_field);
                new_columns.push(shredded_col);
            } else {
                column_shred_types.push(None);
                new_fields.push(field.clone());
                new_columns.push(col.clone());
            }
        }

        if !has_any_shredded {
            return Ok((
                Self {
                    file_arrow_schema: base_arrow_schema.clone(),
                    column_shred_types,
                    has_any_shredded: false,
                },
                first_batch.clone(),
            ));
        }

        let file_arrow_schema = Arc::new(
            ArrowSchema::new(new_fields).with_metadata(base_arrow_schema.metadata().clone()),
        );
        let shredded_batch = RecordBatch::try_new(file_arrow_schema.clone(), new_columns)?;
        Ok((
            Self {
                file_arrow_schema,
                column_shred_types,
                has_any_shredded: true,
            },
            shredded_batch,
        ))
    }

    pub fn file_arrow_schema(&self) -> &ArrowSchemaRef {
        &self.file_arrow_schema
    }

    pub fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if !self.has_any_shredded {
            return Ok(batch.clone());
        }
        let mut new_columns = Vec::with_capacity(batch.num_columns());
        for (idx, col) in batch.columns().iter().enumerate() {
            if let Some(shred_ty) = &self.column_shred_types[idx] {
                let target_field = self.file_arrow_schema.field(idx);
                let (_, shredded_col) = shred_single_column(col, target_field, shred_ty)?;
                new_columns.push(shredded_col);
            } else {
                new_columns.push(col.clone());
            }
        }
        Ok(RecordBatch::try_new(
            self.file_arrow_schema.clone(),
            new_columns,
        )?)
    }
}

// =============================================================================
// Storage-level Variant subcolumn projection & VirtualColumn extraction
// =============================================================================

fn find_child_in_group<'a>(group: &'a ParquetType, child_name: &str) -> Option<&'a ParquetType> {
    let ParquetType::GroupType { fields, .. } = group else {
        return None;
    };
    fields
        .iter()
        .find(|f| f.name() == child_name)
        .map(TypePtr::as_ref)
}

fn collect_parquet_leaf_ptrs(node: &ParquetType, out: &mut Vec<*const ParquetType>) {
    match node {
        ParquetType::PrimitiveType { .. } => out.push(std::ptr::from_ref(node)),
        ParquetType::GroupType { fields, .. } => {
            for child in fields {
                collect_parquet_leaf_ptrs(child, out);
            }
        }
    }
}

/// Computes the minimal physical Parquet leaf column indices required to evaluate `vc_field`
/// against `variant_group` (`group <col> (VARIANT)`):
/// - Always includes `metadata`;
/// - Walks leading `OwnedKeyPath::Name(k)` steps down `typed_value.<k>.typed_value...`;
/// - Skips all intermediate `.value` columns and all unqueried sibling `typed_value` columns!
pub(crate) fn collect_shredded_variant_path_leaf_ptrs(
    variant_group: &ParquetType,
    key_paths: &OwnedKeyPaths,
    out: &mut Vec<*const ParquetType>,
) {
    if !matches!(
        variant_group.get_basic_info().logical_type_ref(),
        Some(parquet::basic::LogicalType::Variant { .. })
    ) {
        collect_parquet_leaf_ptrs(variant_group, out);
        return;
    }

    if let Some(meta_node) = find_child_in_group(variant_group, "metadata") {
        collect_parquet_leaf_ptrs(meta_node, out);
    }

    let mut cur = variant_group;
    for step in &key_paths.paths {
        match step {
            OwnedKeyPath::Name(field_name) => {
                if let Some(tv_struct) = find_child_in_group(cur, "typed_value") {
                    if let Some(next_field_group) = find_child_in_group(tv_struct, field_name) {
                        cur = next_field_group;
                        continue;
                    }
                    // `cur` is shredded into `typed_value`, and `field_name` is NOT among the
                    // shredded fields, so `field_name` (if present on an object row) can ONLY
                    // reside in `cur.value` — never in any sibling `typed_value.*` subtree!
                    if let Some(val_node) = find_child_in_group(cur, "value") {
                        collect_parquet_leaf_ptrs(val_node, out);
                    }
                    return;
                }
                // `cur` has no `typed_value` (unshredded leaf/object): fall through and read `cur`.
                break;
            }
            _ => {
                // Array index step: read the full subtree at `cur` (`cur.value` + `cur.typed_value`).
                break;
            }
        }
    }

    if std::ptr::eq(cur, variant_group) {
        // Root `metadata` already collected; collect remaining root children (`value` + `typed_value`).
        if let ParquetType::GroupType { fields, .. } = cur {
            for child in fields {
                if child.name() != "metadata" {
                    collect_parquet_leaf_ptrs(child, out);
                }
            }
        }
    } else {
        collect_parquet_leaf_ptrs(cur, out);
    }
}

/// Projects all physical Parquet leaf indices required for `virtual_fields` on `file`.
pub(crate) fn project_variant_virtual_leaves(
    read_schema: &ParquetReadSchema,
    virtual_fields: &[VirtualColumnField],
    file: &SchemaDescriptor,
) -> Result<Vec<usize>> {
    let mut ptrs = Vec::new();
    for vc in virtual_fields {
        let Some(node) = read_schema.find_file_node_for_field_name(&vc.source_name, file)? else {
            continue;
        };
        collect_shredded_variant_path_leaf_ptrs(node, &vc.key_paths, &mut ptrs);
    }
    if ptrs.is_empty() {
        return Ok(Vec::new());
    }
    let mut leaves: Vec<usize> = (0..file.num_columns())
        .filter(|&idx| {
            let ptr = std::ptr::from_ref(file.column(idx).self_type());
            ptrs.contains(&ptr)
        })
        .collect();
    leaves.sort_unstable();
    leaves.dedup();
    Ok(leaves)
}

#[derive(Clone, Debug)]
enum SourceLookup {
    Present(usize),
    DefaultValue(ArrayRef),
    MissingNull,
}

/// Compiled per-virtual-column extractor attached to [` crate::parquet_reader::utils::BatchReadPlan `].
#[derive(Clone, Debug)]
pub struct VariantVirtualExtractor {
    source_lookup: SourceLookup,
    leading_field_names: Vec<String>,
    trailing_keypaths: Option<String>,
    target_data_type: DataType,
    is_try: bool,
    null_only: bool,
}

impl VariantVirtualExtractor {
    pub fn compile(
        vc: &VirtualColumnField,
        projected_source_schema: &ArrowSchema,
        read_schema: &ParquetReadSchema,
    ) -> Result<Self> {
        let field_id = read_schema.field_id(&vc.source_name)?;
        let mut found_idx = None;
        for (idx, f) in projected_source_schema.fields().iter().enumerate() {
            if parquet_field_id(f.as_ref())? == Some(field_id) {
                found_idx = Some(idx);
                break;
            }
        }
        let source_lookup = if let Some(idx) = found_idx {
            SourceLookup::Present(idx)
        } else if let Some(def) = read_schema.default_values().get(&field_id) {
            SourceLookup::DefaultValue(def.clone())
        } else {
            SourceLookup::MissingNull
        };

        let mut leading_field_names = Vec::new();
        let mut split_at = vc.key_paths.paths.len();
        for (i, step) in vc.key_paths.paths.iter().enumerate() {
            match step {
                OwnedKeyPath::Name(name) => leading_field_names.push(name.clone()),
                _ => {
                    split_at = i;
                    break;
                }
            }
        }
        let trailing_keypaths = if split_at < vc.key_paths.paths.len() {
            let rem = OwnedKeyPaths {
                paths: vc.key_paths.paths[split_at..].to_vec(),
            };
            Some(format_runtime_keypaths(&rem))
        } else {
            None
        };

        Ok(Self {
            source_lookup,
            leading_field_names,
            trailing_keypaths,
            target_data_type: DataType::from(vc.data_type.as_ref()),
            is_try: vc.is_try,
            null_only: vc.null_only,
        })
    }

    pub fn extract(&self, batch: &RecordBatch, func_ctx: FunctionContext) -> Result<BlockEntry> {
        let num_rows = batch.num_rows();
        if self.null_only || matches!(self.source_lookup, SourceLookup::MissingNull) {
            return Ok(null_or_default_entry(&self.target_data_type, num_rows));
        }

        let source_col: ArrayRef = match &self.source_lookup {
            SourceLookup::Present(idx) => batch.column(*idx).clone(),
            SourceLookup::DefaultValue(one_row) => {
                let indices = arrow_array::UInt32Array::from_value(0, num_rows);
                arrow_select::take::take(one_row.as_ref(), &indices, None)?
            }
            SourceLookup::MissingNull => unreachable!(),
        };

        if !matches!(source_col.data_type(), ArrowDataType::Struct(_)) {
            // Source was already decoded as JSONB binary (e.g. initial-default constant array).
            let variant_col =
                Column::from_arrow_rs(source_col, &DataType::Variant.wrap_nullable())?;
            let full_paths = self.full_runtime_keypaths();
            return eval_keypath_and_cast(
                variant_col,
                num_rows,
                Some(&full_paths),
                &self.target_data_type,
                self.is_try,
                func_ctx,
            );
        }

        let path_elems: Vec<VariantPathElement<'_>> = self
            .leading_field_names
            .iter()
            .map(|s| VariantPathElement::from(s.as_str()))
            .collect();
        let sub_variant_arr = variant_get(
            &source_col,
            GetOptions::new_with_path(VariantPath::from(path_elems)),
        )
        .map_err(|e| {
            ErrorCode::ParquetFileInvalid(format!(
                "Failed to extract shredded Parquet Variant path {:?}: {e}",
                self.leading_field_names
            ))
        })?;

        // Zero-copy / vectorized fast path when the terminal shredded `typed_value` leaf is
        // complete (zero residual `value` rows) and there are no trailing array index steps.
        if self.trailing_keypaths.is_none()
            && let Ok(sub_va) = VariantArray::try_new(sub_variant_arr.as_ref())
            && sub_va
                .value_field()
                .is_none_or(|v| v.null_count() == v.len())
            && let Some(typed_val) = sub_va.typed_value_field()
            && let Some(fast_entry) = try_extract_direct_shredded_scalar(
                typed_val,
                sub_va.nulls(),
                num_rows,
                &self.target_data_type,
                self.is_try,
                func_ctx.clone(),
            )?
        {
            return Ok(fast_entry);
        }

        let jsonb_arr = parquet_variant_array_to_jsonb(sub_variant_arr.as_ref())?;
        let variant_dt = DataType::Variant.wrap_nullable();
        let variant_col = Column::from_arrow_rs(jsonb_arr, &variant_dt)?;
        eval_keypath_and_cast(
            variant_col,
            num_rows,
            self.trailing_keypaths.as_deref(),
            &self.target_data_type,
            self.is_try,
            func_ctx,
        )
    }

    fn full_runtime_keypaths(&self) -> String {
        let owned = OwnedKeyPaths {
            paths: self
                .leading_field_names
                .iter()
                .cloned()
                .map(OwnedKeyPath::Name)
                .collect(),
        };
        match &self.trailing_keypaths {
            Some(rem) if self.leading_field_names.is_empty() => rem.clone(),
            Some(rem) => {
                let prefix = format_runtime_keypaths(&owned);
                format!(
                    "{},{}",
                    prefix.trim_end_matches('}'),
                    rem.trim_start_matches('{')
                )
            }
            None => format_runtime_keypaths(&owned),
        }
    }
}

fn try_extract_direct_shredded_scalar(
    typed_val: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
    num_rows: usize,
    target_data_type: &DataType,
    is_try: bool,
    func_ctx: FunctionContext,
) -> Result<Option<BlockEntry>> {
    let source_dt = match typed_val.data_type() {
        ArrowDataType::Boolean => DataType::Boolean.wrap_nullable(),
        ArrowDataType::Int8 => DataType::Number(NumberDataType::Int8).wrap_nullable(),
        ArrowDataType::Int16 => DataType::Number(NumberDataType::Int16).wrap_nullable(),
        ArrowDataType::Int32 => DataType::Number(NumberDataType::Int32).wrap_nullable(),
        ArrowDataType::Int64 => DataType::Number(NumberDataType::Int64).wrap_nullable(),
        ArrowDataType::Float32 => DataType::Number(NumberDataType::Float32).wrap_nullable(),
        ArrowDataType::Float64 => DataType::Number(NumberDataType::Float64).wrap_nullable(),
        ArrowDataType::Decimal128(p, s) if *s >= 0 => {
            DataType::Decimal(DecimalSize::new(*p, *s as u8)?).wrap_nullable()
        }
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            DataType::String.wrap_nullable()
        }
        ArrowDataType::Null => {
            return Ok(Some(null_or_default_entry(target_data_type, num_rows)));
        }
        _ => return Ok(None),
    };

    let merged_array = if let Some(p_nulls) = parent_nulls {
        let unioned = NullBuffer::union(Some(p_nulls), typed_val.nulls());
        let data = typed_val.to_data().into_builder().nulls(unioned).build()?;
        make_array(data)
    } else {
        typed_val.clone()
    };

    let col = Column::from_arrow_rs(merged_array, &source_dt)?;
    if &source_dt == target_data_type {
        return Ok(Some(BlockEntry::Column(col)));
    }

    // Fast exact vectorized casts whose SQL semantics match JSONB->Target 1:1
    // (e.g. shredded Int64/Boolean -> String for `data['seller_id']::STRING`, or Int -> Int64/Float64).
    let target_inner = target_data_type.remove_nullable();
    let source_inner = source_dt.remove_nullable();
    let exact_scalar_cast = matches!(
        (&source_inner, &target_inner),
        (
            DataType::Number(
                NumberDataType::Int8
                    | NumberDataType::Int16
                    | NumberDataType::Int32
                    | NumberDataType::Int64
            ),
            DataType::String | DataType::Number(_) | DataType::Decimal(_)
        ) | (
            DataType::Number(NumberDataType::Float32 | NumberDataType::Float64),
            DataType::Number(NumberDataType::Float32 | NumberDataType::Float64)
                | DataType::Decimal(_)
        ) | (
            DataType::Decimal(_),
            DataType::Decimal(_) | DataType::Number(_) | DataType::String
        ) | (DataType::Boolean, DataType::String)
            | (
                DataType::String,
                DataType::Number(_) | DataType::Boolean | DataType::Decimal(_)
            )
    );
    if !exact_scalar_cast {
        return Ok(None);
    }

    let tmp_block = DataBlock::new(vec![BlockEntry::Column(col)], num_rows);
    let cast_expr = Expr::Cast(Cast {
        span: None,
        is_try,
        expr: Box::new(Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: source_dt,
            display_name: String::new(),
        })),
        dest_type: target_data_type.clone(),
    });
    let evaluator = Evaluator::new(&tmp_block, &func_ctx, &BUILTIN_FUNCTIONS);
    let val = evaluator.run(&cast_expr)?;
    Ok(Some(BlockEntry::new(val, || {
        (target_data_type.clone(), num_rows)
    })))
}

fn eval_keypath_and_cast(
    variant_col: Column,
    num_rows: usize,
    trailing_keypaths: Option<&str>,
    target_data_type: &DataType,
    is_try: bool,
    func_ctx: FunctionContext,
) -> Result<BlockEntry> {
    let variant_dt = DataType::Variant.wrap_nullable();
    let tmp_block = DataBlock::new(vec![BlockEntry::Column(variant_col)], num_rows);

    let mut expr = Expr::ColumnRef(ColumnRef {
        span: None,
        id: 0,
        data_type: variant_dt.clone(),
        display_name: String::new(),
    });
    if let Some(kp) = trailing_keypaths {
        expr = local_fn!("get_by_keypath").call(vec![
            expr,
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::String(kp.to_string()),
                data_type: DataType::String,
            }),
        ])?;
    }
    if target_data_type != &variant_dt {
        expr = Expr::Cast(Cast {
            span: None,
            is_try,
            expr: Box::new(expr),
            dest_type: target_data_type.clone(),
        });
    }

    let evaluator = Evaluator::new(&tmp_block, &func_ctx, &BUILTIN_FUNCTIONS);
    let val = evaluator.run(&expr)?;
    Ok(BlockEntry::new(val, || {
        (target_data_type.clone(), num_rows)
    }))
}

fn null_or_default_entry(target_data_type: &DataType, num_rows: usize) -> BlockEntry {
    let scalar = if target_data_type.is_nullable_or_null() {
        Scalar::Null
    } else {
        Scalar::default_value(target_data_type)
    };
    BlockEntry::new_const_column(target_data_type.clone(), scalar, num_rows)
}

#[allow(dead_code)]
fn _keep_imports_used() {
    let _ = new_null_array(&ArrowDataType::Null, 0);
    let _ = HashMap::<i32, i32>::new();
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_array::LargeBinaryArray;
    use arrow_array::StringArray;
    use arrow_array::builder::LargeBinaryBuilder;
    use bytes::Bytes;
    use databend_common_expression::TableDataType;
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::variant_codec::jsonb_array_to_parquet_variant;
    use crate::variant_codec::parquet_variant_struct_field;

    fn make_variant_col(jsons: &[Option<&str>]) -> ArrayRef {
        let mut jb_builder = LargeBinaryBuilder::new();
        for item in jsons {
            match item {
                Some(s) => {
                    let jb = jsonb::parse_owned_jsonb(s.as_bytes()).unwrap();
                    jb_builder.append_value(jb.as_raw().as_ref());
                }
                None => jb_builder.append_null(),
            }
        }
        let jb_arr: ArrayRef = Arc::new(jb_builder.finish());
        jsonb_array_to_parquet_variant(jb_arr.as_ref()).unwrap()
    }

    #[test]
    fn test_adaptive_file_shredding_and_minimal_leaf_subcolumn_pushdown() {
        let batch1_json = [
            Some(
                r#"{"is_test":false,"item":{"id":"SKU1001","site_id":"US","seller_id":777,"unit_price":299.50,"attributes":[{"k":"color","v":"red"}]}}"#,
            ),
            Some(
                r#"{"is_test":true,"item":{"id":"SKU2002","site_id":"EU","seller_id":888,"unit_price":180.00,"attributes":[{"k":"size","v":"XL"}]}}"#,
            ),
            None,
        ];
        let base_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("row_no", ArrowDataType::Int64, false).with_metadata(HashMap::from([
                (
                    parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                ),
            ])),
            parquet_variant_struct_field("data", true, Some(2)),
        ]));
        let batch1 = RecordBatch::try_new(base_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            make_variant_col(&batch1_json),
        ])
        .unwrap();

        let (plan, shredded1) =
            FileVariantShredPlan::discover_and_shred_first_batch(&base_schema, &batch1).unwrap();
        assert!(plan.has_any_shredded);

        // Batch 2 has a heterogeneous row where `seller_id` is a string instead of Int64,
        // `unit_price` has 9 decimal places (80.457580000 vs batch 1's scale-2 299.50),
        // plus an extra unshredded field — lossless fallback with zero decimal rounding!
        let batch2_json = [
            Some(
                r#"{"is_test":false,"item":{"id":"SKU3003","site_id":"AP","seller_id":"not_an_int","unit_price":80.457580000,"extra":99}}"#,
            ),
            None,
        ];
        let batch2 = RecordBatch::try_new(base_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![4, 5])),
            make_variant_col(&batch2_json),
        ])
        .unwrap();
        let shredded2 = plan.apply(&batch2).unwrap();

        // Verify physical Parquet schema keeps outer field ID = 2, LogicalType::Variant, and NO inner field IDs.
        let pq_desc = ArrowSchemaConverter::new()
            .convert(plan.file_arrow_schema())
            .unwrap();
        let data_group = &pq_desc.root_schema().get_fields()[1];
        assert_eq!(data_group.get_basic_info().id(), 2);
        assert!(matches!(
            data_group.get_basic_info().logical_type_ref(),
            Some(parquet::basic::LogicalType::Variant { .. })
        ));
        for leaf_idx in 1..pq_desc.num_columns() {
            assert!(
                !pq_desc
                    .column(leaf_idx)
                    .self_type()
                    .get_basic_info()
                    .has_id(),
                "inner Variant leaf {leaf_idx} must not carry an Iceberg field ID"
            );
        }

        let mut parquet_bytes = Vec::new();
        {
            let mut writer =
                ArrowWriter::try_new(&mut parquet_bytes, plan.file_arrow_schema().clone(), None)
                    .unwrap();
            writer.write(&shredded1).unwrap();
            writer.write(&shredded2).unwrap();
            writer.close().unwrap();
        }

        // Subcolumn pushdown for `data['item']['id']::STRING`: must NOT project `data.value` or `item.value`!
        let read_schema = ParquetReadSchema::new(base_schema.as_ref().clone());
        let vc_id = VirtualColumnField {
            source_column_id: 2,
            source_name: "data".to_string(),
            query_column_id: 1001,
            name: "data['item']['id']::String".to_string(),
            key_paths: OwnedKeyPaths {
                paths: vec![
                    OwnedKeyPath::Name("item".to_string()),
                    OwnedKeyPath::Name("id".to_string()),
                ],
            },
            data_type: Box::new(TableDataType::String.wrap_nullable()),
            is_try: false,
            null_only: false,
        };
        let reader_builder =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_bytes.clone())).unwrap();
        let file_desc = reader_builder.parquet_schema();
        let leaves =
            project_variant_virtual_leaves(&read_schema, std::slice::from_ref(&vc_id), file_desc)
                .unwrap();
        // Only 3 leaves (`data.metadata`, `id.value`, `id.typed_value`) out of the entire shredded tree!
        assert_eq!(leaves.len(), 3, "expected 3 leaves, got {leaves:?}");

        let mask = ProjectionMask::leaves(file_desc, leaves);
        let mut reader = reader_builder.with_projection(mask).build().unwrap();
        let projected_batch = reader.next().unwrap().unwrap();
        assert_eq!(projected_batch.num_rows(), 5);

        let extractor = VariantVirtualExtractor::compile(
            &vc_id,
            projected_batch.schema().as_ref(),
            &read_schema,
        )
        .unwrap();
        let entry = extractor
            .extract(&projected_batch, FunctionContext::default())
            .unwrap();
        let col = entry.to_column();
        let arrow_col = col.into_arrow_rs();
        let str_arr = arrow_col.as_any().downcast_ref::<LargeBinaryArray>();
        let utf8_arr = arrow_col.as_any().downcast_ref::<StringArray>();
        let view_arr = arrow_col
            .as_any()
            .downcast_ref::<arrow_array::StringViewArray>();
        let vals: Vec<Option<String>> = (0..5)
            .map(|i| {
                if arrow_col.is_null(i) {
                    None
                } else if let Some(v) = view_arr {
                    Some(v.value(i).to_string())
                } else if let Some(s) = utf8_arr {
                    Some(s.value(i).to_string())
                } else if let Some(b) = str_arr {
                    Some(String::from_utf8(b.value(i).to_vec()).unwrap())
                } else {
                    panic!("unexpected array type {:?}", arrow_col.data_type())
                }
            })
            .collect();
        assert_eq!(vals, vec![
            Some("SKU1001".to_string()),
            Some("SKU2002".to_string()),
            None,
            Some("SKU3003".to_string()),
            None,
        ]);

        // Verify mixed-scale decimals across batches (299.50 scale-2 + 80.457580000 scale-9) suffer zero rounding!
        let vc_price = VirtualColumnField {
            source_column_id: 2,
            source_name: "data".to_string(),
            query_column_id: 1002,
            name: "try_cast(data['item']['unit_price'] AS Decimal(38, 9))".to_string(),
            key_paths: OwnedKeyPaths {
                paths: vec![
                    OwnedKeyPath::Name("item".to_string()),
                    OwnedKeyPath::Name("unit_price".to_string()),
                ],
            },
            data_type: Box::new(
                TableDataType::Decimal(
                    databend_common_expression::types::decimal::DecimalDataType::Decimal128(
                        DecimalSize::new(38, 9).unwrap(),
                    ),
                )
                .wrap_nullable(),
            ),
            is_try: true,
            null_only: false,
        };
        let rb2 = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_bytes)).unwrap();
        let price_leaves = project_variant_virtual_leaves(
            &read_schema,
            std::slice::from_ref(&vc_price),
            rb2.parquet_schema(),
        )
        .unwrap();
        let price_mask = ProjectionMask::leaves(rb2.parquet_schema(), price_leaves);
        let mut r2 = rb2.with_projection(price_mask).build().unwrap();
        let pb2 = r2.next().unwrap().unwrap();
        let ext2 = VariantVirtualExtractor::compile(&vc_price, pb2.schema().as_ref(), &read_schema)
            .unwrap();
        let price_col = ext2
            .extract(&pb2, FunctionContext::default())
            .unwrap()
            .to_column();
        let dec_col = price_col
            .remove_nullable()
            .into_decimal()
            .unwrap()
            .into_decimal128()
            .unwrap();
        assert_eq!(dec_col.0[0], 299_500_000_000_i128);
        assert_eq!(dec_col.0[1], 180_000_000_000_i128);
        assert_eq!(dec_col.0[3], 80_457_580_000_i128);
    }
}
