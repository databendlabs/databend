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

//! One ordered posting run for an entire snapshot. Scan batches only bound
//! memory. They never determine file boundaries or the number of runs.

mod plan;
mod scan;
mod writer;

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::binary::BinaryColumn;
use databend_common_meta_app::schema::TableInfo;
pub use plan::BulkPlan;
use roaring::RoaringTreemap;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use super::build::IndexBlock;
use super::codec::Key;
use super::deserialize;
use super::invalid;
use super::manifest::Run;
use super::manifest::SstMeta;
use crate::secondary_index::IndexWrite;
use crate::secondary_index::SecondaryIndexRefresh;

pub struct BulkLoad {
    table: Arc<dyn Table>,
    blocks: Vec<IndexBlock>,
    column_id: u32,
    write: IndexWrite,
}

impl BulkLoad {
    pub(crate) fn new(refresh: &SecondaryIndexRefresh, blocks: Vec<IndexBlock>) -> Self {
        Self {
            table: refresh.base_table(),
            blocks,
            column_id: refresh.field().column_id(),
            write: refresh.write(),
        }
    }
}

pub struct BulkOutput {
    pub(crate) run: Run,
    pub(crate) scan_ms: u64,
}

/// The same immutable layout is used by the exchange, writers and publisher.
/// Range i owns [cuts[i-1], cuts[i]). The outermost bounds are open-ended.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BulkLayout {
    attempt: Uuid,
    pub table: TableInfo,
    write: IndexWrite,
    column_id: u32,
    pub nodes: Vec<String>,
    cuts: Vec<Key>,
    first: u64,
    count: u64,
    pub shuffle: bool,
}

#[derive(Default, Serialize, Deserialize)]
struct Report {
    attempt: Uuid,
    partition: usize,
    scanned: RoaringTreemap,
    postings: u64,
    scan_ms: u64,
    files: Vec<SstMeta>,
}

pub fn posting_schema() -> DataSchemaRef {
    DataSchemaRefExt::create(vec![
        DataField::new("key", DataType::Binary),
        DataField::new("postings", DataType::Binary),
    ])
}

pub fn report_schema() -> DataSchemaRef {
    DataSchemaRefExt::create(vec![DataField::new("report", DataType::Binary)])
}

pub fn binary(block: &DataBlock, offset: usize) -> Result<BinaryColumn> {
    match block.get_by_offset(offset).to_column() {
        Column::Binary(col) => Ok(col),
        _ => Err(invalid("bulk load column type")),
    }
}

impl BulkLayout {
    fn owner(&self, key: &[u8]) -> usize {
        self.cuts.partition_point(|cut| cut.as_slice() <= key)
    }

    /// (owner, exclusive row end) for each nonempty interval in a sorted
    /// scan batch. Completion records have no key and stay on the sender.
    pub fn ranges(&self, keys: &BinaryColumn, local: usize) -> Vec<(usize, usize)> {
        let mut ranges = Vec::new();
        let mut start = keys.iter().take_while(|k| k.is_empty()).count();
        if start != 0 {
            ranges.push((local, start));
        }
        while start < keys.len() {
            let owner = self.owner(keys.value(start));
            let mut end = keys.len();
            if let Some(cut) = self.cuts.get(owner) {
                let mut lo = start + 1;
                while lo < end {
                    let mid = (lo + end) / 2;
                    if keys.value(mid) < cut.as_slice() {
                        lo = mid + 1;
                    } else {
                        end = mid;
                    }
                }
            }
            ranges.push((owner, end));
            start = end;
        }
        ranges
    }

    pub fn partition(&self, node: &str) -> Result<usize> {
        self.nodes
            .iter()
            .position(|id| id == node)
            .ok_or_else(|| invalid("unknown bulk load worker"))
    }

    /// Empty ranges also owe a completion record. A sorted list of file
    /// fences alone cannot distinguish a missing input from a real gap.
    pub fn finish(&self, blocks: Vec<DataBlock>) -> Result<BulkOutput> {
        let mut reports = Vec::new();
        for block in blocks {
            for bytes in binary(&block, 0)?.iter() {
                reports.push(deserialize(bytes)?);
            }
        }
        self.validate(reports)
    }

    fn validate(&self, reports: Vec<Report>) -> Result<BulkOutput> {
        let mut seen = vec![false; self.nodes.len()];
        let mut scanned = RoaringTreemap::new();
        let mut files = Vec::new();
        let mut postings = 0u64;
        let mut scan_ms = 0;
        for report in reports {
            let i = report.partition;
            if report.attempt != self.attempt
                || i >= seen.len()
                || std::mem::replace(&mut seen[i], true)
            {
                return Err(invalid("unexpected bulk load partition"));
            }
            if !scanned.is_disjoint(&report.scanned) {
                return Err(invalid("duplicate bulk load input"));
            }
            scanned |= report.scanned;
            postings = postings
                .checked_add(report.postings)
                .ok_or_else(|| invalid("posting count overflow"))?;
            scan_ms = scan_ms.max(report.scan_ms);
            for file in report.files {
                if file.min_key.is_empty()
                    || file.min_key > file.max_key
                    || self.owner(&file.min_key) != i
                    || self.owner(&file.max_key) != i
                    || file.min_block_seq < self.first
                    || file.max_block_seq >= self.first + self.count
                {
                    return Err(invalid("bulk load SST outside assigned range"));
                }
                files.push(file);
            }
        }
        if seen.contains(&false)
            || scanned.len() != self.count
            || scanned.min() != Some(self.first)
            || scanned.max() != Some(self.first + self.count - 1)
            || postings == 0
            || files
                .iter()
                .map(|f| u128::from(f.num_postings))
                .sum::<u128>()
                != u128::from(postings)
        {
            return Err(invalid("incomplete bulk load"));
        }
        Ok(BulkOutput {
            run: Run::new(0, files)?,
            scan_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::binary::BinaryColumnBuilder;

    use super::*;

    #[test]
    fn require_complete_input_and_disjoint_output_independently() -> Result<()> {
        let layout = BulkLayout {
            attempt: Uuid::new_v4(),
            table: TableInfo::default(),
            write: IndexWrite {
                version: Uuid::new_v4(),
                time: chrono::Utc::now(),
            },
            column_id: 0,
            nodes: vec!["a".into(), "b".into(), "c".into()],
            cuts: vec![vec![1, 7], vec![1, 9]],
            first: 1 << 35,
            count: 513,
            shuffle: true,
        };
        // Completion stays local. NULL is a real key, and all keys equal
        // to a cut must go to the range starting at that cut.
        let mut keys = BinaryColumnBuilder::with_capacity(6, 9);
        for key in [&[][..], &[0], &[1, 6], &[1, 7], &[1, 7], &[1, 9]] {
            keys.put_slice(key);
            keys.commit_row();
        }
        assert_eq!(layout.ranges(&keys.build(), 1), [
            (1, 1),
            (0, 3),
            (1, 5),
            (2, 6)
        ]);
        let reports = || {
            let mut input = RoaringTreemap::new();
            input.insert_range(layout.first..layout.first + layout.count);
            let file = |key, count| SstMeta {
                min_key: vec![1, key],
                max_key: vec![1, key],
                min_block_seq: layout.first,
                max_block_seq: layout.first + layout.count - 1,
                num_postings: count,
                ..Default::default()
            };
            (0..3)
                .map(|partition| Report {
                    attempt: layout.attempt,
                    partition,
                    scanned: if partition == 0 {
                        std::mem::take(&mut input)
                    } else {
                        RoaringTreemap::new()
                    },
                    postings: if partition == 0 { layout.count + 1 } else { 0 },
                    files: match partition {
                        0 => vec![file(6, layout.count)],
                        1 => vec![file(7, 1)],
                        _ => vec![],
                    },
                    ..Default::default()
                })
                .collect::<Vec<_>>()
        };
        let mut parts = reports();
        parts.reverse();
        assert_eq!(layout.validate(parts)?.run.files.len(), 2);
        let mut parts = reports();
        parts.pop(); // Missing empty partition
        assert!(layout.validate(parts).is_err());
        let mut parts = reports();
        parts[0].scanned.remove(layout.first + 10);
        assert!(layout.validate(parts).is_err());
        let mut parts = reports();
        parts[0].files[0].max_key = vec![1, 7]; // Crosses the half-open bound
        assert!(layout.validate(parts).is_err());
        let mut parts = reports();
        parts[1].files[0].num_postings += 1;
        assert!(layout.validate(parts).is_err());
        let mut parts = reports();
        parts[2].attempt = Uuid::new_v4();
        assert!(layout.validate(parts).is_err());
        Ok(())
    }
}
