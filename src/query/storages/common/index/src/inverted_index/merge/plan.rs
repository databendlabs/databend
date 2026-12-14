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

//! Partitioning a field's term space into equal-cost `(lower, upper]` windows and precomputing
//! per-source postings/positions byte spans in one forward `.term` scan.

use tantivy::index::InvertedIndexReader;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;

use super::sstable::FastTermSstableReader;
use super::sstable::KeyStream;

/// Encoded postings+positions bytes decoded per window.
pub const TERM_WINDOW_BYTES: u64 = 1024 * 1024;
pub(super) const TERM_COST_CHECKPOINT_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TermCostCheckpoint {
    pub key: Vec<u8>,
    pub cost: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct FieldCostTable {
    pub checkpoints: Vec<TermCostCheckpoint>,
}

/// Scans `inverted`'s term dictionary once and records a checkpoint every `interval` bytes.
pub(super) fn scan_field_costs(
    inverted: &InvertedIndexReader,
    interval: u64,
) -> tantivy::Result<FieldCostTable> {
    let interval = interval.max(1);
    let mut decomp = zstd::bulk::Decompressor::new()?;
    let mut stream = FastTermSstableReader::open_all(inverted.terms())?;
    let mut table = FieldCostTable::default();
    let (mut cost, mut since, mut count) = (0u64, 0u64, 0u64);
    let mut last_key = Vec::new();
    while stream.advance(&mut decomp)? {
        let info = stream.term_info();
        let bytes = (info.postings_range.len() + info.positions_range.len()) as u64;
        cost += bytes;
        since += bytes;
        count += 1;
        last_key.clear();
        last_key.extend_from_slice(stream.key());
        if since >= interval {
            table.checkpoints.push(TermCostCheckpoint {
                key: last_key.clone(),
                cost,
            });
            since = 0;
        }
    }
    if count > 0 && table.checkpoints.last().is_none_or(|c| c.key != last_key) {
        table.checkpoints.push(TermCostCheckpoint {
            key: last_key,
            cost,
        });
    }
    Ok(table)
}

/// One unit of merge work: terms of `field` in `(lower, upper]` across all sources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TermWindow {
    pub id: u32,
    pub field: Field,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
}

/// Cuts windows of `field` from per-source cost tables. Always yields at least one window.
pub(super) fn plan_field_windows(
    tables: &[FieldCostTable],
    window_bytes: u64,
    field: Field,
    first_id: u32,
) -> Vec<TermWindow> {
    let window_bytes = window_bytes.max(1);
    let mut checkpoints = Vec::new();
    for (source, table) in tables.iter().enumerate() {
        for cp in &table.checkpoints {
            checkpoints.push((cp.key.as_slice(), source, cp.cost));
        }
    }
    checkpoints.sort_by(|l, r| l.0.cmp(r.0).then(l.1.cmp(&r.1)));

    let mut windows = Vec::new();
    let mut current = vec![0u64; tables.len()];
    let (mut total, mut window_start, mut next_id) = (0u64, 0u64, first_id);
    let mut lower: Option<Vec<u8>> = None;
    for (key, source, cost) in checkpoints {
        total += cost - current[source];
        current[source] = cost;
        if total - window_start >= window_bytes && lower.as_deref() != Some(key) {
            windows.push(TermWindow {
                id: next_id,
                field,
                lower: lower.clone(),
                upper: Some(key.to_vec()),
            });
            next_id += 1;
            lower = Some(key.to_vec());
            window_start = total;
        }
    }
    windows.push(TermWindow {
        id: next_id,
        field,
        lower,
        upper: None,
    });
    windows
}

/// Precomputed postings and positions byte spans of one source across all windows of one field.
#[derive(Debug, Clone, Default)]
pub(super) struct SourceFieldSpans {
    postings_bounds: Vec<usize>,
    positions_bounds: Vec<usize>,
    non_empty: Vec<u64>,
    num_windows: usize,
}

impl SourceFieldSpans {
    #[inline]
    pub fn span(&self, local_window: usize) -> Option<TermInfo> {
        if local_window >= self.num_windows
            || (self.non_empty[local_window / 64] & (1u64 << (local_window % 64))) == 0
        {
            return None;
        }
        Some(TermInfo {
            doc_freq: 0,
            postings_range: self.postings_bounds[local_window]
                ..self.postings_bounds[local_window + 1],
            positions_range: self.positions_bounds[local_window]
                ..self.positions_bounds[local_window + 1],
        })
    }
}

/// Single forward `.term` scan recording per-window postings/positions byte spans for one source.
pub(super) fn scan_source_field_spans(
    inverted: &InvertedIndexReader,
    windows: &[TermWindow],
) -> tantivy::Result<SourceFieldSpans> {
    let n = windows.len();
    if n == 0 {
        return Ok(SourceFieldSpans::default());
    }
    let mut postings_bounds = vec![0usize; n + 1];
    let mut positions_bounds = vec![0usize; n + 1];
    let mut non_empty = vec![0u64; n.div_ceil(64)];
    let mut decomp = zstd::bulk::Decompressor::new()?;
    let mut stream = FastTermSstableReader::open_all(inverted.terms())?;
    let (mut w, mut active_w, mut last_p, mut last_pos) = (0usize, None, 0usize, 0usize);

    while stream.advance(&mut decomp)? {
        let (key, info) = (stream.key(), stream.term_info());
        while w + 1 < n && windows[w].upper.as_deref().is_some_and(|u| key > u) {
            w += 1;
        }
        if windows[w].upper.as_deref().is_some_and(|u| key > u) {
            if let Some(prev) = active_w.take() {
                postings_bounds[prev + 1] = info.postings_range.start;
                positions_bounds[prev + 1] = info.positions_range.start;
            }
            break;
        }
        if windows[w].lower.as_deref().is_some_and(|l| key <= l) {
            continue;
        }
        if let Some(prev) = active_w
            && prev != w
        {
            postings_bounds[prev + 1] = info.postings_range.start;
            positions_bounds[prev + 1] = info.positions_range.start;
            active_w = None;
        }
        if active_w.is_none() {
            non_empty[w / 64] |= 1u64 << (w % 64);
            postings_bounds[w] = info.postings_range.start;
            positions_bounds[w] = info.positions_range.start;
            active_w = Some(w);
        }
        last_p = info.postings_range.end;
        last_pos = info.positions_range.end;
    }
    if let Some(prev) = active_w {
        postings_bounds[prev + 1] = last_p;
        positions_bounds[prev + 1] = last_pos;
    }
    Ok(SourceFieldSpans {
        postings_bounds,
        positions_bounds,
        non_empty,
        num_windows: n,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(points: &[(&str, u64)]) -> FieldCostTable {
        FieldCostTable {
            checkpoints: points
                .iter()
                .map(|(k, c)| TermCostCheckpoint {
                    key: k.as_bytes().to_vec(),
                    cost: *c,
                })
                .collect(),
        }
    }

    #[test]
    fn test_plan_field_windows_partition_and_edges() {
        let f = Field::from_field_id(1);
        let tables = [
            table(&[("b", 10), ("d", 20), ("f", 30)]),
            table(&[("a", 15), ("c", 30), ("e", 45)]),
        ];
        let windows = plan_field_windows(&tables, 25, f, 7);
        let bounds: Vec<_> = windows
            .iter()
            .map(|w| (w.lower.clone(), w.upper.clone()))
            .collect();
        assert_eq!(bounds, vec![
            (None, Some(b"b".to_vec())),
            (Some(b"b".to_vec()), Some(b"d".to_vec())),
            (Some(b"d".to_vec()), Some(b"f".to_vec())),
            (Some(b"f".to_vec()), None),
        ]);
        assert_eq!(windows.iter().map(|w| w.id).collect::<Vec<_>>(), vec![
            7, 8, 9, 10
        ]);

        // Equal keys never produce an empty window; empty fields get one catch-all window.
        let eq = plan_field_windows(&[table(&[("k", 100)]), table(&[("k", 100)])], 50, f, 0);
        assert_eq!(eq.len(), 2);
        let empty = plan_field_windows(&[FieldCostTable::default()], 50, f, 4);
        assert_eq!(empty, vec![TermWindow {
            id: 4,
            field: f,
            lower: None,
            upper: None
        }]);
    }
}
