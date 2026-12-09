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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::Projection;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::types::Bitmap;
use databend_common_expression::*;
use databend_common_functions::BUILTIN_FUNCTIONS;

use super::block_format::FuseParquetBlockFormat;
use super::read_block_context::ReadBlockContext;
use super::read_state::*;
use crate::io::*;
use crate::*;

/// Skip two-phase late-column reads when the remaining compressed payload is below this size
/// so tiny blocks do not pay an extra object-storage GET round trip.
pub const MIN_LATE_RF_REMAIN_BYTES: u64 = 64 * 1024;

pub type RfFingerprint = Vec<(usize, bool, bool, bool)>;
pub fn rf_fingerprint(rfs: &[RuntimeFilterEntry]) -> RfFingerprint {
    rfs.iter()
        .map(|e| {
            (
                e.id,
                e.bloom.is_some(),
                e.inlist.is_some(),
                e.exact.is_some(),
            )
        })
        .collect()
}

pub enum PrefilteredRf {
    Decoded(Bitmap, DataBlock, DataSchema, usize, Arc<BlockReader>),
    SelectionOnly(Bitmap),
}

#[derive(Default)]
pub struct LateRfAdaptive {
    bits: u16,
    len: u8,
    cd_rem: u16,
    cd: u16,
}

impl LateRfAdaptive {
    pub fn allow(&mut self) -> bool {
        if self.cd_rem > 0 {
            self.cd_rem -= 1;
            return false;
        }
        true
    }

    pub fn record(&mut self, survived: usize, exact_heavy: bool) {
        self.bits = (self.bits << 1) | u16::from(survived > 0);
        self.len = (self.len + 1).min(16);
        let hits = (self.bits & (u16::MAX >> (16 - self.len))).count_ones() as usize;
        if self.len >= 8 && hits * 100 > self.len as usize * if exact_heavy { 80 } else { 50 } {
            self.cd_rem = self.cd.max(64);
            self.cd = (self.cd_rem * 2).min(256);
            (self.bits, self.len) = (0, 0);
        } else if self.len == 16 {
            self.cd = 64;
        }
    }
}

pub struct LateRfPlan {
    rf_reader: Arc<BlockReader>,
    rf_schema: DataSchema,
    pub rf_ctx: Arc<ReadBlockContext>,
    pub rem_ctx: Arc<ReadBlockContext>,
    rem_reader: Arc<BlockReader>,
    leaves: (HashSet<ColumnId>, HashSet<ColumnId>),
    rf_fl: FieldLevelsCache,
    rf_filters: Vec<BloomRuntimeFilterRef>,
    inlists: Vec<Expr<FieldIndex>>,
    has_prewhere: bool,
    func_ctx: FunctionContext,
}

impl LateRfPlan {
    pub fn try_create(
        ctx: &Arc<dyn TableContext>,
        fmt: FuseStorageFormat,
        reader: &Arc<BlockReader>,
        rfs: &[RuntimeFilterEntry],
        has_prewhere: bool,
        func_ctx: &FunctionContext,
    ) -> Result<Option<Self>> {
        if !matches!(fmt, FuseStorageFormat::Parquet) || rfs.is_empty() {
            return Ok(None);
        }
        let (orig, proj) = (
            reader.original_schema.as_ref(),
            reader.schema().to_leaf_column_id_set(),
        );
        if proj.len() < 2 {
            return Ok(None);
        }
        let ok = |n: &str| {
            Projection::from_column_names(orig, &[n]).is_ok_and(|p| {
                p.project_schema(orig)
                    .to_leaf_column_id_set()
                    .is_subset(&proj)
            })
        };
        let cov = exact_covered_ids(rfs, &ok, true);
        let (mut usable, mut cols) = (vec![], vec![]);
        for e in rfs {
            let ex = !e.stats.bloom_disabled()
                && e.exact.as_ref().is_some_and(|x| !x.probe_exprs.is_empty());
            let bl = !cov.contains(&e.id) && e.bloom.is_some() && !e.stats.bloom_disabled();
            if !ex && !bl {
                continue;
            }
            let mut refs = vec![];
            let mut add = |p: &Expr<String>| {
                for n in p.column_refs().into_keys() {
                    if !refs.contains(&n) {
                        refs.push(n);
                    }
                }
            };
            if ex && let Some(x) = &e.exact {
                x.probe_exprs.iter().for_each(&mut add);
            }
            if bl {
                add(&e.probe_expr);
                if !ex && let Some(il) = &e.inlist {
                    add(il);
                }
            }
            if refs.is_empty() || !refs.iter().all(|n| ok(n)) {
                continue;
            }
            for n in refs {
                if !cols.contains(&n) {
                    cols.push(n);
                }
            }
            usable.push((e, ex, bl));
        }
        if usable.is_empty() {
            return Ok(None);
        }

        let rf_proj = Projection::from_column_names(orig, &cols.iter().collect::<Vec<_>>())?;
        let rem_proj = reader.projection.difference(&rf_proj);
        let mut lo = reader.length_only_columns().clone();
        for n in &cols {
            if let Ok(f) = orig.field_with_name(n) {
                lo.remove(&f.column_id());
            }
        }
        let base = if lo == *reader.length_only_columns() {
            reader.clone()
        } else {
            reader.with_length_only_columns(lo)
        };
        let (rf_reader, rem_reader) = (
            base.change_projection(rf_proj)?,
            reader.change_projection(rem_proj)?,
        );
        let leaves = (
            rf_reader.schema().to_leaf_column_id_set(),
            rem_reader.schema().to_leaf_column_id_set(),
        );
        if leaves.0.is_empty() || leaves.1.is_empty() || !leaves.0.is_disjoint(&leaves.1) {
            return Ok(None);
        }

        let rf_schema = rf_reader.data_schema();
        let (mut rf_filters, mut blooms, mut inlists) = (vec![], vec![], vec![]);
        for (e, ex, bl) in usable {
            if ex && let Some(f) = project_rf(e, &rf_schema, true) {
                rf_filters.push(f);
            }
            if bl {
                if let Some(f) = project_rf(e, &rf_schema, false)
                    && matches!(f.kind, RuntimeFilterPredicateRef::Bloom { .. })
                {
                    blooms.push(f);
                }
                if !ex
                    && let Some(il) = e
                        .inlist
                        .as_ref()
                        .and_then(|p| p.clone().project_column_ref(|n| rf_schema.index_of(n)).ok())
                {
                    inlists.push(il);
                }
            }
        }
        rf_filters.extend(blooms);
        if rf_filters.is_empty() && inlists.is_empty() {
            return Ok(None);
        }
        let mk = |r: &Arc<BlockReader>| {
            ReadBlockContext::create(
                ctx.clone(),
                fmt,
                r.read_context(),
                FuseParquetBlockFormat::create(),
                Arc::new(None),
            )
        };
        let (rf_fl, rf_ctx, rem_ctx) = (
            rf_reader.field_levels_cache(),
            mk(&rf_reader)?,
            mk(&rem_reader)?,
        );
        let func_ctx = func_ctx.clone();
        Ok(Some(Self {
            rf_reader,
            rf_schema,
            rf_ctx,
            rem_ctx,
            rem_reader,
            leaves,
            rf_fl,
            rf_filters,
            inlists,
            has_prewhere,
            func_ctx,
        }))
    }

    pub fn has_active(&self) -> bool {
        self.rf_filters.iter().any(|f| !f.stats.bloom_disabled()) || !self.inlists.is_empty()
    }

    pub fn remain_compressed_bytes(&self, part: &FuseBlockPartInfo) -> u64 {
        Self::compressed_bytes(&self.leaves.1, part)
    }

    fn compressed_bytes(ids: &HashSet<ColumnId>, part: &FuseBlockPartInfo) -> u64 {
        ids.iter()
            .filter_map(|id| part.columns_meta.get(id))
            .map(|m| m.offset_length().1)
            .sum()
    }

    pub fn is_exact_heavy(&self, part: &FuseBlockPartInfo) -> bool {
        let has_ex = self.rf_filters.iter().any(|f| {
            !f.stats.bloom_disabled() && matches!(f.kind, RuntimeFilterPredicateRef::Exact { .. })
        });
        has_ex
            && Self::compressed_bytes(&self.leaves.1, part)
                >= Self::compressed_bytes(&self.leaves.0, part)
    }

    pub fn evaluate_phase1(
        &mut self,
        part: &FuseBlockPartInfo,
        data: &BlockReadResult,
        cached: Option<&Bitmap>,
    ) -> Result<(Option<Option<PrefilteredRf>>, Option<usize>)> {
        let blk = self.rf_reader.deserialize_part(
            part,
            data.columns_chunks()?,
            None,
            Some(&mut self.rf_fl),
        )?;
        let (n, bytes) = (blk.num_rows(), blk.memory_size());
        let mut sel: Option<Bitmap> =
            eval_runtime_filters(&self.rf_filters, &self.func_ctx, &blk, n)?.map(Bitmap::from);
        if !sel.as_ref().is_some_and(|b| b.null_count() == b.len()) && !self.inlists.is_empty() {
            let ev = Evaluator::new(&blk, &self.func_ctx, &BUILTIN_FUNCTIONS);
            for il in &self.inlists {
                let pred = match ev
                    .partial_run(il, None, &mut EvaluateOptions::default(), false)
                    .map_err(|e| Evaluator::map_err(e, il))?
                {
                    Value::Column(Column::Null { .. }) => Value::Scalar(false),
                    other => FilterHelpers::decode_predicate(other),
                };
                let bm: Bitmap = FilterHelpers::filter_to_bitmap(pred, n).into();
                sel = Some(sel.map_or(bm.clone(), |a| &a & &bm));
                if sel.as_ref().is_some_and(|b| b.null_count() == b.len()) {
                    break;
                }
            }
        }
        let Some(rf_sel) = sel else {
            return Ok((Some(None), None));
        };
        let eff = part
            .block_meta_index()
            .and_then(|m| m.selected_rows(part.nums_rows))
            .map_or_else(|| rf_sel.clone(), |r| &rf_sel & &r);
        let surv = cached.map_or_else(
            || eff.len() - eff.null_count(),
            |c| {
                let x = &eff & c;
                x.len() - x.null_count()
            },
        );
        if surv == 0 {
            return Ok((None, Some(0)));
        }
        if self.has_prewhere {
            return Ok((Some(Some(PrefilteredRf::SelectionOnly(rf_sel))), Some(surv)));
        }
        let blk = if eff.null_count() == 0 {
            blk
        } else {
            blk.filter_with_bitmap(&eff)?
        };
        Ok((
            Some(Some(PrefilteredRf::Decoded(
                eff,
                blk,
                self.rf_schema.clone(),
                bytes,
                self.rem_reader.clone(),
            ))),
            Some(surv),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_late_rf_adaptive_thresholds_and_backoff() {
        for (hit0, ex) in [(true, false), (false, true)] {
            let mut c = LateRfAdaptive::default();
            for i in 0..64 {
                assert!(c.allow());
                c.record(usize::from((i % 4 == 0) == hit0), ex);
                assert_eq!(c.cd_rem, 0);
            }
        }
        let mut c = LateRfAdaptive::default();
        (0..8).for_each(|i| c.record(usize::from(i > 0), true));
        assert_eq!(c.cd_rem, 64);

        let mut c = LateRfAdaptive::default();
        (0..8).for_each(|i| c.record(usize::from(i < 6), false));
        (0..64).for_each(|_| assert!(!c.allow()));
        (0..16).for_each(|_| {
            assert!(c.allow());
            c.record(0, false);
        });
        for i in 0..=8 {
            assert!(c.allow());
            c.record(1, false);
            assert_eq!(c.cd_rem > 0, i == 8);
        }
        (0..64).for_each(|_| assert!(!c.allow()));
        (0..8).for_each(|_| {
            assert!(c.allow());
            c.record(1, false);
        });
        (0..128).for_each(|_| assert!(!c.allow()));
        assert!(c.allow());
    }
}
