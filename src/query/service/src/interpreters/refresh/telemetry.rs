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

databend_common_tracing::register_module_tag!("[FUSE-REFRESH]");

use std::time::Instant;

use databend_common_expression::types::*;
use databend_common_expression::*;
use databend_common_storages_fuse::operations::ComponentBlockCounts;
use log::*;
use parking_lot::Mutex;

use crate::sessions::*;

#[derive(Clone, Debug, Default)]
pub(super) struct RefreshRowSummary {
    pub database: String,
    pub object: String,
    pub kind: &'static str,
    pub components: String,
    pub refreshed_blocks: u64,
    pub counts: ComponentBlockCounts,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub status: &'static str,
    pub duration_ms: u64,
    pub error: Option<String>,
}

impl RefreshRowSummary {
    pub fn row(db: &str, obj: &str, kind: &'static str, comp: String, st: &'static str) -> Self {
        Self {
            database: db.into(),
            object: obj.into(),
            kind,
            components: comp,
            status: st,
            ..Default::default()
        }
    }
    pub fn fail(db: &str, obj: &str, kind: &'static str, comp: &'static str, err: String) -> Self {
        let mut r = Self::row(db, obj, kind, comp.into(), "FAILED");
        r.error = Some(err);
        r
    }
    pub fn ms(mut self, t0: Instant) -> Self {
        self.duration_ms = t0.elapsed().as_millis() as u64;
        self
    }
    pub fn stats(
        mut self,
        blks: u64,
        cnts: ComponentBlockCounts,
        rw: (u64, u64),
        t0: Instant,
    ) -> Self {
        self.refreshed_blocks = blks;
        self.counts = cnts;
        (self.read_bytes, self.written_bytes) = rw;
        self.ms(t0)
    }
}

pub(super) fn progress_bytes(ctx: &QueryContext) -> (u64, u64) {
    let r = ctx.get_scan_progress().get_values().bytes as u64;
    let w = ctx.get_write_progress().get_values().bytes as u64;
    (r, w)
}

pub(super) fn build_scalar_data_block(blocks: u64) -> DataBlock {
    DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![blocks])])
}

pub(super) fn build_summary_data_block(rows: &[RefreshRowSummary]) -> DataBlock {
    let s = |f: fn(&RefreshRowSummary) -> &str| {
        StringType::from_data(rows.iter().map(f).collect::<Vec<_>>())
    };
    let u = |f: fn(&RefreshRowSummary) -> u64| {
        UInt64Type::from_data(rows.iter().map(f).collect::<Vec<_>>())
    };
    let errs: Vec<_> = rows.iter().map(|r| r.error.as_deref()).collect();
    DataBlock::new_from_columns(vec![
        s(|r| &r.database),
        s(|r| &r.object),
        s(|r| r.kind),
        s(|r| &r.components),
        u(|r| r.refreshed_blocks),
        u(|r| r.read_bytes),
        u(|r| r.written_bytes),
        s(|r| r.status),
        u(|r| r.duration_ms),
        StringType::from_opt_data(errs),
    ])
}

#[derive(Default)]
pub(super) struct TelemetryState {
    pub tier: &'static str,
    pub current: String,
    pub targets: usize,
    pub fast_skipped: usize,
    pub completed: usize,
    pub failed: usize,
    pub blocks: u64,
    pub counts: ComponentBlockCounts,
}

pub(super) struct RefreshTelemetry {
    scope: String,
    started_at: Instant,
    st: Mutex<TelemetryState>,
}

impl RefreshTelemetry {
    pub fn new(scope: String) -> Self {
        let init = TelemetryState {
            tier: "discover",
            current: "-".into(),
            ..Default::default()
        };
        Self {
            scope,
            started_at: Instant::now(),
            st: Mutex::new(init),
        }
    }
    pub fn update(&self, f: impl FnOnce(&mut TelemetryState)) {
        f(&mut self.st.lock());
    }
    pub fn set_phase(&self, tier: &'static str, current: String) {
        self.update(|s| (s.tier, s.current) = (tier, current));
    }
    fn status_line(&self, ctx: &QueryContext) -> String {
        let (scan, write) = progress_bytes(ctx);
        let ms = self.started_at.elapsed().as_millis();
        let s = self.st.lock();
        let (scope, tier, cur) = (&self.scope, s.tier, &s.current);
        let (done, tot, skip, fail, blks) =
            (s.completed, s.targets, s.fast_skipped, s.failed, s.blocks);
        let (sb, ib) = (s.counts.stored_blocks, s.counts.index_blocks);
        let (vb, fb) = (s.counts.virtual_blocks, s.counts.fused_blocks);
        format!(
            "[FUSE-REFRESH] scope={scope} tier={tier} objects={done}/{tot}(fast_skip={skip},fail={fail}) cur={cur} blocks={blks}(stored={sb},idx={ib},vc={vb},fused={fb}) read_bytes={scan} write_bytes={write} elapsed_ms={ms}"
        )
    }
    pub fn emit_status(&self, ctx: &QueryContext) {
        ctx.set_status_info(&self.status_line(ctx));
    }
    pub fn log_discovery(&self, scanned: usize, t1: usize, t2: usize, t3: usize, skipped: usize) {
        let scope = &self.scope;
        info!(
            "scope={scope} discovery scanned={scanned} tier1={t1} tier2_mv={t2} tier3_ext={t3} fast_skip={skipped}"
        );
    }
    pub fn finish_object(&self, r: &RefreshRowSummary) {
        let (scope, db, obj, kind) = (&self.scope, &r.database, &r.object, r.kind);
        if let Some(err) = &r.error {
            self.update(|s| s.failed += 1);
            warn!("scope={scope} failed {db}.{obj} kind={kind} err={err}");
        } else {
            self.update(|s| {
                s.completed += 1;
                s.blocks += r.refreshed_blocks;
                s.counts.merge(r.counts);
            });
            let (comp, blks, st) = (&r.components, r.refreshed_blocks, r.status);
            let (rb, wb, ms) = (r.read_bytes, r.written_bytes, r.duration_ms);
            info!(
                "scope={scope} converged {db}.{obj} kind={kind} comp={comp} blocks={blks} read_bytes={rb} write_bytes={wb} status={st} ms={ms}"
            );
        }
    }
    pub fn log_summary(&self, ctx: &QueryContext) {
        info!("{}", self.status_line(ctx));
    }
}
