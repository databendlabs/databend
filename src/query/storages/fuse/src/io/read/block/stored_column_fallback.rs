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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use arrow_array::RecordBatch;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression as expr;
use databend_common_expression::ColumnId;
use databend_common_expression::FieldIndex;
use databend_common_expression::types::DataType;
use databend_common_expression::visitor::ValueVisitor;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::parse_computed_field_index_expr;
use databend_storages_common_cache::CachedColumnArray;
use databend_storages_common_table_meta::meta::BlockDataFile;

use super::block_reader_merge_io::DataItem;
use super::parquet::RowSelection;
use super::parquet::column_by_name;

pub type StoredFallbackExtraIo = (Vec<(ColumnId, DataType)>, Option<HashSet<ColumnId>>);

#[derive(Clone)]
struct DepField {
    orig_idx: FieldIndex,
    name: String,
    leaves: Vec<ColumnId>,
    data_type: DataType,
}

struct CompiledStoredExpr {
    deps: Vec<DepField>,
    expr: expr::Expr<FieldIndex>,
}

struct StoredColumnTarget {
    root_idx: FieldIndex,
    proj_idx: usize,
    stored_leaves: Vec<ColumnId>,
    sql: String,
    root_type: DataType,
    compiled: Arc<OnceLock<CompiledStoredExpr>>,
    inner_path: Vec<usize>,
    output_type: DataType,
}

fn projection_paths(proj: &Projection) -> Vec<&[usize]> {
    match proj {
        Projection::Columns(ids) => ids.iter().map(std::slice::from_ref).collect(),
        Projection::InnerColumns(ps) => ps.values().map(Vec::as_slice).collect(),
    }
}

/// Lazily compiled per-block fallback for projected `STORED` computed columns.
/// Materialized blocks pay zero SQL compilation, zero extra IO, and zero eval;
/// legacy blocks compile once on first miss and fetch base deps in one pass.
pub struct StoredColumnFallback {
    ctx: Arc<dyn TableContext>,
    orig: expr::TableSchemaRef,
    func_ctx: expr::FunctionContext,
    slot: HashMap<FieldIndex, usize>,
    targets: Vec<StoredColumnTarget>,
}

impl StoredColumnFallback {
    pub fn try_new(
        ctx: &Arc<dyn TableContext>,
        orig: &expr::TableSchemaRef,
        proj: &Projection,
        proj_schema: &expr::TableSchemaRef,
    ) -> Result<Option<Arc<Self>>> {
        let mut seen = HashSet::new();
        let mut targets = Vec::new();
        for path in projection_paths(proj) {
            if let Some(&root_idx) = path.first()
                && seen.insert(root_idx)
                && let Some(expr::ComputedExpr::Stored(sql)) = orig.fields[root_idx].computed_expr()
            {
                let root_type: DataType = orig.fields[root_idx].data_type().into();
                targets.push(StoredColumnTarget {
                    root_idx,
                    proj_idx: 0,
                    stored_leaves: Vec::new(),
                    sql: sql.clone(),
                    root_type: root_type.clone(),
                    compiled: Arc::new(OnceLock::new()),
                    inner_path: Vec::new(),
                    output_type: root_type,
                });
            }
        }
        if targets.is_empty() {
            return Ok(None);
        }
        let base = Self {
            ctx: ctx.clone(),
            orig: orig.clone(),
            func_ctx: ctx.get_function_context()?,
            slot: HashMap::new(),
            targets,
        };
        Ok(base.reproject(proj, proj_schema))
    }

    /// Re-projects targets onto a narrower `Projection`, sharing lazy compiled expressions.
    pub fn reproject(
        &self,
        proj: &Projection,
        proj_schema: &expr::TableSchemaRef,
    ) -> Option<Arc<Self>> {
        let paths = projection_paths(proj);
        let slot: HashMap<_, _> = paths
            .iter()
            .enumerate()
            .filter(|(_, p)| p.len() == 1)
            .map(|(i, p)| (p[0], i))
            .collect();
        let targets: Vec<_> = paths
            .into_iter()
            .enumerate()
            .filter_map(|(proj_idx, path)| {
                let &root_idx = path.first()?;
                let src = self.targets.iter().find(|t| t.root_idx == root_idx)?;
                let pf = &proj_schema.fields[proj_idx];
                Some(StoredColumnTarget {
                    root_idx,
                    proj_idx,
                    stored_leaves: pf.leaf_column_ids(),
                    sql: src.sql.clone(),
                    root_type: src.root_type.clone(),
                    compiled: src.compiled.clone(),
                    inner_path: path[1..].to_vec(),
                    output_type: pf.data_type().into(),
                })
            })
            .collect();
        (!targets.is_empty()).then(|| {
            Arc::new(Self {
                ctx: self.ctx.clone(),
                orig: self.orig.clone(),
                func_ctx: self.func_ctx.clone(),
                slot,
                targets,
            })
        })
    }

    fn compile<'a>(&self, t: &'a StoredColumnTarget) -> Result<&'a CompiledStoredExpr> {
        if let Some(c) = t.compiled.get() {
            return Ok(c);
        }
        let ds = Arc::new(expr::DataSchema::from(self.orig.as_ref()));
        let bound = parse_computed_field_index_expr(self.ctx.clone(), ds, &t.sql)?;
        let mut refs: Vec<_> = bound.column_refs().into_keys().collect();
        refs.sort_unstable();
        let cast =
            expr::type_check::check_cast(None, false, bound, &t.root_type, &BUILTIN_FUNCTIONS)?;
        let compiled = cast.project_column_ref(|i| {
            refs.binary_search(i)
                .map_err(|_| ErrorCode::Internal(format!("Missing stored dep {i}")))
        })?;
        let deps = refs
            .into_iter()
            .map(|orig_idx| {
                let f = &self.orig.fields[orig_idx];
                DepField {
                    orig_idx,
                    name: f.name().clone(),
                    leaves: f.leaf_column_ids(),
                    data_type: f.data_type().into(),
                }
            })
            .collect();
        let _ = t.compiled.set(CompiledStoredExpr {
            deps,
            expr: compiled,
        });
        Ok(t.compiled.get().unwrap())
    }

    pub fn missing_with_deps(
        &self,
        present: impl Fn(&ColumnId) -> bool,
    ) -> Result<(Vec<usize>, HashSet<ColumnId>)> {
        let missing = self.missing_targets(present);
        if missing.is_empty() {
            return Ok((missing, HashSet::new()));
        }
        let mut deps = HashSet::new();
        for &i in &missing {
            let c = self.compile(&self.targets[i])?;
            deps.extend(c.deps.iter().flat_map(|d| d.leaves.iter().copied()));
        }
        Ok((missing, deps))
    }

    pub fn extra_io_for_files<F>(
        &self,
        files: &[BlockDataFile<'_>],
        project_indices: &BTreeMap<FieldIndex, (ColumnId, F, DataType)>,
        ignore: &Option<HashSet<ColumnId>>,
    ) -> Result<StoredFallbackExtraIo> {
        let missing = self.missing_targets(|id| {
            files.iter().any(|f| f.col_metas.contains_key(id))
                || ignore.as_ref().is_some_and(|ig| ig.contains(id))
        });
        if missing.is_empty() {
            return Ok((Vec::new(), None));
        }
        let mut seen: HashSet<_> = project_indices.values().map(|(id, _, _)| *id).collect();
        let (mut extra, mut needed) = (Vec::new(), HashSet::new());
        for &i in &missing {
            for d in &self.compile(&self.targets[i])?.deps {
                for &id in &d.leaves {
                    needed.insert(id);
                    if seen.insert(id) {
                        extra.push((id, d.data_type.clone()));
                    }
                }
            }
        }
        let adj = ignore
            .as_ref()
            .filter(|ig| needed.iter().any(|id| ig.contains(id)))
            .map(|ig| ig.difference(&needed).copied().collect());
        Ok((extra, adj))
    }

    pub fn missing_targets(&self, present: impl Fn(&ColumnId) -> bool) -> Vec<usize> {
        let it = self.targets.iter().enumerate();
        it.filter_map(|(i, t)| (!t.stored_leaves.iter().all(&present)).then_some(i))
            .collect()
    }

    pub fn has_missing_in_positions(
        &self,
        pos: &[usize],
        present: impl Fn(&ColumnId) -> bool,
    ) -> bool {
        self.targets
            .iter()
            .any(|t| pos.contains(&t.proj_idx) && !t.stored_leaves.iter().all(&present))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn fill_missing_entries<'a>(
        &self,
        missing: &[usize],
        entries: &mut [expr::BlockEntry],
        batch: &RecordBatch,
        lookup: impl Fn(&ColumnId) -> Option<DataItem<'a>>,
        defaults: &[expr::Scalar],
        num_rows: usize,
        selection: Option<&RowSelection>,
    ) -> Result<()> {
        for &idx in missing {
            let t = &self.targets[idx];
            let c = self.compile(t)?;
            let mut dep_entries = Vec::with_capacity(c.deps.len());
            for d in &c.deps {
                if let Some(&p) = self.slot.get(&d.orig_idx) {
                    dep_entries.push(entries[p].clone());
                    continue;
                }
                let all = d.leaves.iter().all(|id| lookup(id).is_some());
                let val = match all.then(|| lookup(&d.leaves[0])).flatten() {
                    Some(DataItem::ColumnArray(c)) => {
                        let mut v = match &c.0 {
                            CachedColumnArray::Arrow(a) => {
                                expr::Value::from_arrow_rs(a.clone(), &d.data_type)?
                            }
                            CachedColumnArray::Column(c) => expr::Value::Column(c.clone()),
                        };
                        if let Some(sel) = selection {
                            let mut vis = expr::FilterVisitor::new(&sel.bitmap);
                            vis.visit_value(v)?;
                            v = vis.take_result().unwrap();
                        }
                        v
                    }
                    Some(DataItem::RawData(_)) => {
                        let arr = column_by_name(batch, std::slice::from_ref(&d.name));
                        expr::Value::from_arrow_rs(arr, &d.data_type)?
                    }
                    None => expr::Value::Scalar(defaults[d.orig_idx].clone()),
                };
                dep_entries.push(expr::BlockEntry::new(val, || {
                    (d.data_type.clone(), num_rows)
                }));
            }
            let input = expr::DataBlock::new(dep_entries, num_rows);
            let mut val =
                expr::Evaluator::new(&input, &self.func_ctx, &BUILTIN_FUNCTIONS).run(&c.expr)?;
            if !t.inner_path.is_empty() {
                val = extract_inner_tuple_value(val, &t.inner_path)?;
            }
            entries[t.proj_idx] = expr::BlockEntry::new(val, || (t.output_type.clone(), num_rows));
        }
        Ok(())
    }
}

fn extract_inner_tuple_value(
    mut val: expr::Value<expr::types::AnyType>,
    path: &[usize],
) -> Result<expr::Value<expr::types::AnyType>> {
    use expr::Column as C;
    use expr::Scalar as S;
    use expr::Value as V;
    fn take<T>(mut fs: Vec<T>, i: usize) -> Result<T> {
        if i >= fs.len() {
            return Err(ErrorCode::Internal(format!(
                "Tuple subfield {i} out of bounds"
            )));
        }
        Ok(fs.swap_remove(i))
    }
    for &i in path {
        val = match val {
            V::Scalar(S::Null) | V::Column(C::Null { .. }) => val,
            V::Scalar(S::Tuple(f)) => V::Scalar(take(f, i)?),
            V::Column(C::Tuple(f)) => V::Column(take(f, i)?),
            V::Column(C::Nullable(n)) => {
                let (C::Tuple(f), v) = n.destructure() else {
                    return Err(ErrorCode::Internal("Expected tuple inside nullable"));
                };
                V::Column(match take(f, i)? {
                    C::Nullable(mut inner) => {
                        inner.merge_validity(&v);
                        C::Nullable(inner)
                    }
                    o => C::Nullable(Box::new(expr::types::nullable::NullableColumn::new(o, v))),
                })
            }
            other => {
                return Err(ErrorCode::Internal(format!(
                    "Expected tuple value, got {other:?}"
                )));
            }
        };
    }
    Ok(val)
}
