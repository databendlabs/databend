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

use std::collections::BTreeSet;
use std::collections::HashSet;

use databend_common_catalog::plan::DataSourceInfo;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_storages_fuse::operations::read::length_only::length_only_columns_of;
use databend_common_storages_fuse::operations::read::length_only::null_only_variant_columns_of;

use super::IPhysicalPlan;
use super::PhysicalPlan;
use super::TableScan;

/// Propagates value-eliding read hints (`PushDownInfo::length_only_columns` for base `String`
/// columns and `VirtualColumnField::null_only` for `Nullable(Variant)` virtual columns) from an
/// enclosing `EvalScalar` or `Filter` onto a child Fuse `TableScan` whenever those columns are
/// dropped from `projections` and any scan-local expressions also stay within the same hint.
pub(super) fn apply_fuse_scan_read_hints<'a>(
    input: PhysicalPlan,
    exprs: impl IntoIterator<Item = &'a RemoteExpr>,
    projections: &BTreeSet<usize>,
    allow_length_only: bool,
) -> PhysicalPlan {
    let Some(scan) = input.as_any().downcast_ref::<TableScan>() else {
        return input;
    };
    let (DataSourceInfo::TableSource(table_info), Some(push_downs), Ok(schema)) = (
        &scan.source.source_info,
        &scan.source.push_downs,
        scan.output_schema(),
    ) else {
        return input;
    };
    if table_info.engine() != "FUSE" || (!allow_length_only && push_downs.virtual_column.is_none())
    {
        return input;
    }

    let upper_exprs: Vec<_> = exprs
        .into_iter()
        .map(|e| e.as_expr(&BUILTIN_FUNCTIONS))
        .collect();
    let upper_len: Vec<_> = if allow_length_only {
        length_only_columns_of(&upper_exprs)
            .filter(|offset| !projections.contains(offset))
            .collect()
    } else {
        Vec::new()
    };
    let upper_null: Vec<_> = if push_downs.virtual_column.is_some() {
        null_only_variant_columns_of(&upper_exprs)
            .into_iter()
            .filter(|offset| !projections.contains(offset))
            .collect()
    } else {
        Vec::new()
    };
    if upper_len.is_empty() && upper_null.is_empty() {
        return input;
    }

    let scan_exprs: Vec<_> = [&push_downs.filters, &push_downs.secure_filters]
        .into_iter()
        .flatten()
        .flat_map(|filters| [&filters.filter, &filters.inverted_filter])
        .chain(push_downs.prewhere.iter().map(|prewhere| &prewhere.filter))
        .chain(push_downs.order_by.iter().map(|(expr, _, _)| expr))
        .map(|expr| expr.as_expr(&BUILTIN_FUNCTIONS))
        .collect();
    let scan_reads: HashSet<_> = scan_exprs
        .iter()
        .flat_map(|expr| expr.column_refs().into_keys())
        .collect();
    let map_eligible = |offsets: Vec<usize>, allowed_in_scan: HashSet<String>| -> Vec<String> {
        let mut names: Vec<_> = offsets
            .into_iter()
            .filter_map(|offset| {
                let symbol = schema.field(offset).name();
                let (col, _) = scan.name_mapping.iter().find(|(_, s)| *s == symbol)?;
                (!scan_reads.contains(col) || allowed_in_scan.contains(col)).then(|| col.clone())
            })
            .collect();
        names.sort();
        names
    };

    let len_cols = if upper_len.is_empty() {
        Vec::new()
    } else {
        map_eligible(upper_len, length_only_columns_of(&scan_exprs).collect())
    };
    let null_cols: HashSet<_> = if upper_null.is_empty() {
        HashSet::new()
    } else {
        map_eligible(upper_null, null_only_variant_columns_of(&scan_exprs))
            .into_iter()
            .collect()
    };

    let mut scan = scan.clone();
    let pd = scan.source.push_downs.as_mut().unwrap();
    let mut updated = false;
    if !len_cols.is_empty() {
        pd.length_only_columns = len_cols;
        updated = true;
    }
    if !null_cols.is_empty()
        && let Some(vc) = pd.virtual_column.as_mut()
    {
        for field in &mut vc.virtual_column_fields {
            if !field.null_only
                && field.data_type.remove_nullable() == TableDataType::Variant
                && null_cols.contains(&field.name)
            {
                field.null_only = true;
                updated = true;
            }
        }
    }
    if updated {
        PhysicalPlan::new(scan)
    } else {
        input
    }
}
