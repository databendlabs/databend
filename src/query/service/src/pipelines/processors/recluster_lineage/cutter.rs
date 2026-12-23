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

//! Windowed byte reassembly and Parquet page cutting for streaming lineage gather.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::VecDeque;
use std::ops::Range;

use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_storages_fuse::io::DATA_PAGE;
use databend_common_storages_fuse::io::DATA_PAGE_V2;
use databend_common_storages_fuse::io::DICTIONARY_PAGE;
use databend_common_storages_fuse::io::PageCut;
use databend_common_storages_fuse::io::PageHeader;
use databend_common_storages_fuse::io::cut_page;
use databend_storages_common_table_meta::meta::Compression;
use opendal::Buffer;

use super::plan::TaskInput;

pub(super) const MAX_WINDOW: usize = 8 << 20;
const MIN_WINDOW: usize = 1 << 20;
const DECODE_BYTES: usize = 4 << 20;
const DICTIONARY_FACTOR: usize = 4;

pub(super) type LeafBytes = (ColumnId, Buffer, Compression);

pub(super) struct DecodeWork {
    pub(super) priority: usize,
    pub(super) run: usize,
    pub(super) field: usize,
    pub(super) seq: u32,
    pub(super) chunks: Vec<LeafBytes>,
    /// The first row, when the rows of every earlier page are known.
    pub(super) start: Option<usize>,
    pub(super) rows: Option<usize>,
    pub(super) max_rows: usize,
    pub(super) bytes: usize,
    pub(super) last: bool,
}

struct CutPage {
    bytes: Vec<Bytes>,
    len: usize,
    uncompressed: usize,
    rows: Option<usize>,
    values: usize,
    offset: usize,
    dict_encoded: bool,
}

struct DictionaryPage {
    bytes: Vec<Bytes>,
    len: usize,
    uncompressed: usize,
    values: usize,
    released: bool,
}

struct LeafCut {
    leaf: LeafBytes,
    repeated: bool,
    len: usize,
    unit: usize,
    unit_offset: usize,
    arrived: BTreeMap<usize, Bytes>,
    contiguous: usize,
    cursor: usize,
    dictionary: Option<DictionaryPage>,
    pages: VecDeque<CutPage>,
    rows_cut: Option<usize>,
}

impl LeafCut {
    fn done(&self) -> bool {
        self.cursor == self.len
    }

    fn uncut(&self) -> Vec<Bytes> {
        let mut parts = Vec::new();
        if let Some((start, bytes)) = self.arrived.range(..=self.cursor).next_back()
            && start + bytes.len() > self.cursor
        {
            parts.push(bytes.slice(self.cursor - start..));
        }
        for (start, bytes) in self.arrived.range(self.cursor + 1..) {
            if *start >= self.contiguous {
                break;
            }
            parts.push(bytes.clone());
        }
        parts
    }

    fn add(&mut self, offset: usize, bytes: Bytes) {
        if !bytes.is_empty() {
            self.arrived.insert(offset, bytes);
        }
        while let Some(b) = self.arrived.get(&self.contiguous) {
            self.contiguous += b.len();
        }
    }

    fn cut(&mut self) -> Result<bool> {
        let mut cut = false;
        while self.cursor < self.contiguous {
            let parts = self.uncut();
            match cut_page(&parts) {
                PageCut::Page { header, len } => {
                    let bytes = prefix(&parts, len);
                    let offset = self.cursor;
                    self.cursor += len;
                    while let Some(e) = self.arrived.first_entry() {
                        if e.key() + e.get().len() > self.cursor {
                            break;
                        }
                        e.remove();
                    }
                    self.add_page(header, bytes, len, offset)?;
                    cut = true;
                }
                PageCut::Incomplete if self.contiguous < self.len => break,
                PageCut::Incomplete | PageCut::Invalid => {
                    return Err(ErrorCode::Internal(format!(
                        "recluster cannot read page header at offset {} of {} bytes",
                        self.cursor, self.len
                    )));
                }
            }
        }
        Ok(cut)
    }

    fn add_page(
        &mut self,
        header: PageHeader,
        bytes: Vec<Bytes>,
        len: usize,
        offset: usize,
    ) -> Result<()> {
        match header.page_type {
            DICTIONARY_PAGE if offset == 0 => {
                self.dictionary = Some(DictionaryPage {
                    bytes,
                    len,
                    uncompressed: header.uncompressed_size,
                    values: header.dictionary_len.unwrap_or(0),
                    released: false,
                });
            }
            DATA_PAGE | DATA_PAGE_V2 => {
                let rows_of_values = (!self.repeated).then_some(header.num_values).flatten();
                let rows = match header.page_type {
                    DATA_PAGE_V2 => header.num_rows.or(rows_of_values),
                    _ => rows_of_values,
                };
                self.rows_cut = self.rows_cut.zip(rows).map(|(c, r)| c + r);
                self.pages.push_back(CutPage {
                    bytes,
                    len,
                    uncompressed: header.uncompressed_size,
                    rows,
                    values: header.num_values.unwrap_or(0),
                    offset,
                    dict_encoded: header.is_dictionary_encoded(),
                });
            }
            pt => {
                return Err(ErrorCode::Internal(format!(
                    "recluster cannot decode page type {pt} at offset {offset}"
                )));
            }
        }
        Ok(())
    }

    /// Estimated decoded bytes of `page`, accounting for dictionary expansion.
    fn page_decoded_bytes(&self, page: &CutPage) -> usize {
        let mut size = page.uncompressed;
        if page.dict_encoded
            && let Some(dict) = &self.dictionary
            && dict.values > 0
        {
            size = size.max(
                page.values
                    .saturating_mul(dict.uncompressed.div_ceil(dict.values)),
            );
        }
        size
    }

    fn rows_before(&self, offset: usize, run_rows: usize) -> usize {
        let rows = match self.rows_cut {
            Some(r) if self.cursor > 0 => {
                r + (offset.saturating_sub(self.cursor) as u128 * run_rows as u128
                    / self.len.max(1) as u128) as usize
            }
            _ => (offset as u128 * run_rows as u128 / self.len.max(1) as u128) as usize,
        };
        rows.min(run_rows)
    }

    fn offset_of(&self, row: usize, run_rows: usize) -> usize {
        (row as u128 * self.len as u128).div_ceil(run_rows.max(1) as u128) as usize
    }
}

fn prefix(parts: &[Bytes], mut len: usize) -> Vec<Bytes> {
    let mut out = Vec::new();
    for p in parts {
        if len == 0 {
            break;
        }
        let take = p.len().min(len);
        out.push(p.slice(..take));
        len -= take;
    }
    out
}

struct FieldCut {
    run: usize,
    field: usize,
    leaves: Vec<LeafCut>,
    whole: bool,
    next_seq: u32,
    rows: Option<usize>,
}

impl FieldCut {
    fn emit(&mut self, counts: &[usize], run_rows: usize, bounds: &[u32]) -> DecodeWork {
        let first_off = self.leaves[0].pages.front().map_or(0, |p| p.offset);
        let start_row = self
            .rows
            .unwrap_or_else(|| self.leaves[0].rows_before(first_off, run_rows));
        let mut chunks = Vec::with_capacity(self.leaves.len());
        let (mut bytes, mut rows, mut values) = (0usize, None, 0usize);
        for (i, (leaf, &count)) in self.leaves.iter_mut().zip(counts).enumerate() {
            let mut parts = Vec::new();
            let final_emit = leaf.done() && count == leaf.pages.len();
            if final_emit {
                if let Some(dict) = leaf.dictionary.take() {
                    if !dict.released {
                        bytes += dict.len;
                    }
                    parts.extend(dict.bytes);
                }
            } else if let Some(dict) = &mut leaf.dictionary {
                parts.extend(dict.bytes.iter().cloned());
                if !dict.released {
                    bytes += dict.len;
                    dict.released = true;
                }
            }
            let mut leaf_rows = Some(0usize);
            for page in leaf.pages.drain(..count) {
                bytes += page.len;
                leaf_rows = leaf_rows.zip(page.rows).map(|(s, r)| s + r);
                if i == 0 {
                    values += page.values;
                }
                parts.extend(page.bytes);
            }
            if i == 0 {
                rows = leaf_rows;
            }
            chunks.push((leaf.leaf.0, Buffer::from(parts), leaf.leaf.2));
        }
        if self.whole {
            rows = self.rows.map(|before| run_rows - before);
        }
        let last = self.leaves.iter().all(|l| l.done() && l.pages.is_empty());
        let work = DecodeWork {
            priority: output_of(bounds, start_row),
            run: self.run,
            field: self.field,
            seq: self.next_seq,
            chunks,
            start: self.rows,
            rows,
            max_rows: rows.unwrap_or(values.max(1)),
            bytes,
            last,
        };
        self.next_seq += 1;
        self.rows = self.rows.zip(rows).map(|(b, r)| b + r);
        work
    }
}

pub(super) struct ReadUnit {
    pub(super) run: usize,
    pub(super) file: usize,
    pub(super) offset: u64,
    pub(super) len: usize,
    members: Vec<(usize, usize)>,
    windowed: bool,
    whole: bool,
    pub(super) fetched: usize,
    pub(super) once: bool,
    pub(super) parked: bool,
    pub(super) epoch: u64,
}

pub(super) struct ReadWindow {
    pub(super) priority: usize,
    pub(super) range: Range<usize>,
    pub(super) eligible: bool,
}

fn output_of(bounds: &[u32], row: usize) -> usize {
    let outputs = bounds.len() - 1;
    bounds
        .partition_point(|&b| (b as usize) <= row)
        .saturating_sub(1)
        .min(outputs.saturating_sub(1))
}

/// Min-heap candidate key `(!once, priority, run, unit, epoch)` ordering forced reads first.
pub(super) type CandidateKey = (bool, usize, usize, usize, u64);

pub(super) struct StreamCut {
    fields: Vec<FieldCut>,
    index: Vec<Vec<Option<usize>>>,
    pub(super) units: Vec<ReadUnit>,
    pub(super) candidates: BinaryHeap<Reverse<CandidateKey>>,
    pub(super) parked: Vec<usize>,
    pub(super) hi: usize,
    pub(super) works: Vec<DecodeWork>,
}

impl StreamCut {
    pub(super) fn new(input: &TaskInput, bounds: &[Vec<u32>]) -> Self {
        let mut cut = Self {
            fields: Vec::new(),
            index: Vec::with_capacity(input.runs.len()),
            units: Vec::new(),
            candidates: BinaryHeap::new(),
            parked: Vec::new(),
            hi: 0,
            works: Vec::new(),
        };
        for (run_idx, run) in input.runs.iter().enumerate() {
            let mut index = vec![None; run.fields.len()];
            let mut chunks = Vec::new();
            for (field, leaves) in run.fields.iter().enumerate() {
                if leaves.is_empty() || input.key_fields.contains(&field) {
                    continue;
                }
                let fc = cut.fields.len();
                index[field] = Some(fc);
                for (li, l) in leaves.iter().enumerate() {
                    chunks.push((l.file, l.offset, l.len, fc, li));
                }
                cut.fields.push(FieldCut {
                    run: run_idx,
                    field,
                    leaves: leaves
                        .iter()
                        .map(|l| LeafCut {
                            leaf: (l.column_id, Buffer::new(), l.compression),
                            repeated: l.repeated,
                            len: l.len as usize,
                            unit: 0,
                            unit_offset: 0,
                            arrived: BTreeMap::new(),
                            contiguous: 0,
                            cursor: 0,
                            dictionary: None,
                            pages: VecDeque::new(),
                            rows_cut: Some(0),
                        })
                        .collect(),
                    whole: leaves.len() > 1,
                    next_seq: 0,
                    rows: Some(0),
                });
            }
            cut.index.push(index);
            chunks.sort_unstable();
            for (file, offset, len, fc, li) in chunks {
                let (len, whole) = (len as usize, cut.fields[fc].whole);
                let small = len <= MIN_WINDOW;
                let joins = small
                    && cut.units.last().is_some_and(|u| {
                        !u.windowed
                            && u.run == run_idx
                            && u.file == file
                            && u.offset + u.len as u64 == offset
                            && u.len + len <= MAX_WINDOW
                    });
                if !joins {
                    cut.units.push(ReadUnit {
                        run: run_idx,
                        file,
                        offset,
                        len: 0,
                        members: Vec::new(),
                        windowed: !small,
                        whole: false,
                        fetched: 0,
                        once: false,
                        parked: false,
                        epoch: 0,
                    });
                }
                let ui = cut.units.len() - 1;
                let u = &mut cut.units[ui];
                u.whole |= whole;
                let lc = &mut cut.fields[fc].leaves[li];
                lc.unit = ui;
                lc.unit_offset = u.len;
                u.len += len;
                u.members.push((fc, li));
            }
        }
        for ui in 0..cut.units.len() {
            cut.push_candidate(ui, input, bounds);
        }
        cut
    }

    pub(super) fn push_candidate(&mut self, unit: usize, input: &TaskInput, bounds: &[Vec<u32>]) {
        if let Some(w) = self.window(unit, input, bounds) {
            let u = &mut self.units[unit];
            u.parked = false;
            u.epoch += 1;
            self.candidates
                .push(Reverse((!u.once, w.priority, u.run, unit, u.epoch)));
        }
    }

    pub(super) fn window(
        &self,
        unit: usize,
        input: &TaskInput,
        bounds: &[Vec<u32>],
    ) -> Option<ReadWindow> {
        let u = &self.units[unit];
        if u.fetched >= u.len {
            return None;
        }
        let bounds = &bounds[u.run];
        if !u.windowed || u.whole {
            let end = if u.windowed {
                (u.fetched + MAX_WINDOW).min(u.len)
            } else {
                u.len
            };
            return Some(ReadWindow {
                priority: output_of(bounds, 0),
                range: u.fetched..end,
                eligible: u.once || bounds[self.hi] > 0,
            });
        }
        let (fc, li) = u.members[0];
        let leaf = &self.fields[fc].leaves[li];
        let run_rows = input.runs[u.run].rows;
        let start_row = leaf.rows_before(u.fetched, run_rows);
        let priority = output_of(bounds, start_row);
        let target = leaf.offset_of(bounds[priority + 1] as usize, run_rows);
        let end = target
            .clamp(u.fetched + MIN_WINDOW, u.fetched + MAX_WINDOW)
            .min(u.len);
        Some(ReadWindow {
            priority,
            range: u.fetched..end,
            eligible: u.once || start_row < bounds[self.hi] as usize,
        })
    }

    pub(super) fn add_bytes(
        &mut self,
        unit: usize,
        start: usize,
        buffer: Buffer,
        input: &TaskInput,
        bounds: &[Vec<u32>],
    ) -> Result<()> {
        let end = start + buffer.len();
        let mut any_cut = false;
        for (fc, li) in self.units[unit].members.clone() {
            let lc = &mut self.fields[fc].leaves[li];
            let (from, to) = (start.max(lc.unit_offset), end.min(lc.unit_offset + lc.len));
            if from >= to {
                continue;
            }
            let mut off = from - lc.unit_offset;
            for b in buffer.slice(from - start..to - start) {
                let len = b.len();
                lc.add(off, b);
                off += len;
            }
            if lc.cut()? {
                any_cut = true;
                let run = self.fields[fc].run;
                self.form(fc, false, input.runs[run].rows, &bounds[run]);
            }
        }
        if any_cut
            && (!self.units[unit].parked
                || self.window(unit, input, bounds).is_some_and(|w| w.eligible))
        {
            self.push_candidate(unit, input, bounds);
        }
        Ok(())
    }

    pub(super) fn form(&mut self, field_cut: usize, force: bool, run_rows: usize, bounds: &[u32]) {
        let fc = &mut self.fields[field_cut];
        if fc.whole {
            if fc.leaves.iter().all(LeafCut::done) && fc.leaves.iter().any(|l| !l.pages.is_empty())
            {
                let counts: Vec<usize> = fc.leaves.iter().map(|l| l.pages.len()).collect();
                self.works.push(fc.emit(&counts, run_rows, bounds));
            }
            return;
        }
        let target = fc.leaves[0]
            .dictionary
            .as_ref()
            .map_or(0, |d| d.uncompressed)
            .saturating_mul(DICTIONARY_FACTOR)
            .clamp(DECODE_BYTES, MAX_WINDOW);
        loop {
            let leaf = &fc.leaves[0];
            if leaf.pages.is_empty() {
                if leaf.done() {
                    fc.leaves[0].dictionary = None;
                }
                break;
            }
            let (mut size, mut count) = (0usize, 0usize);
            while count < leaf.pages.len() && size < target {
                let pb = leaf.page_decoded_bytes(&leaf.pages[count]);
                if count > 0 && size.saturating_add(pb) > target {
                    break;
                }
                size = size.saturating_add(pb);
                count += 1;
            }
            if size < target && count == leaf.pages.len() && !leaf.done() && !force {
                break;
            }
            self.works.push(fc.emit(&[count], run_rows, bounds));
        }
    }

    pub(super) fn flush_or_unblock(
        &mut self,
        lagging: &[(usize, usize)],
        input: &TaskInput,
        bounds: &[Vec<u32>],
    ) -> Result<()> {
        let mut progress = false;
        for &(run, field) in lagging {
            let Some(fc) = self.index[run][field] else {
                continue;
            };
            let before = self.works.len();
            self.form(fc, true, input.runs[run].rows, &bounds[run]);
            if self.works.len() > before {
                progress = true;
                continue;
            }
            for li in 0..self.fields[fc].leaves.len() {
                let ui = self.fields[fc].leaves[li].unit;
                if self.units[ui].fetched < self.units[ui].len {
                    self.units[ui].once = true;
                    self.push_candidate(ui, input, bounds);
                    progress = true;
                }
            }
        }
        if !progress {
            return Err(ErrorCode::Internal(
                "recluster lineage stream stalled: outputs wait for rows no read or decode provides",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression as ParquetCompression;
    use parquet::file::properties::WriterProperties;
    use parquet::file::properties::WriterVersion;
    use parquet::file::reader::FileReader;
    use parquet::file::serialized_reader::SerializedFileReader;

    use super::*;

    fn column_chunk(rows: i64, version: WriterVersion, dictionary: bool) -> Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            true,
        )]));
        let vals: Int64Array = (0..rows).map(|i| (i % 7 != 0).then_some(i % 50)).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(vals) as ArrayRef]).unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_compression(ParquetCompression::LZ4_RAW)
            .set_dictionary_enabled(dictionary)
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .build();
        let mut file = Vec::new();
        let mut w = ArrowWriter::try_new(&mut file, schema, Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let file = Bytes::from(file);
        let (start, len) = SerializedFileReader::new(file.clone())
            .unwrap()
            .metadata()
            .row_group(0)
            .column(0)
            .byte_range();
        file.slice(start as usize..(start + len) as usize)
    }

    fn leaf_cut(len: usize, repeated: bool) -> LeafCut {
        LeafCut {
            leaf: (0, Buffer::new(), Compression::Lz4Raw),
            repeated,
            len,
            unit: 0,
            unit_offset: 0,
            arrived: BTreeMap::new(),
            contiguous: 0,
            cursor: 0,
            dictionary: None,
            pages: VecDeque::new(),
            rows_cut: Some(0),
        }
    }

    #[test]
    fn test_leaf_cut_windows_out_of_order_and_errors() -> Result<()> {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dict in [false, true] {
                let chunk = column_chunk(1000, version, dict);
                let mut leaf = leaf_cut(chunk.len(), false);
                let starts: Vec<_> = (0..chunk.len()).step_by(13).collect();
                for &s in starts.iter().rev() {
                    leaf.add(s, chunk.slice(s..(s + 13).min(chunk.len())));
                    assert_eq!(leaf.cut()?, s == 0 && leaf.cursor > 0);
                }
                assert!(leaf.done() && leaf.arrived.is_empty());
                assert_eq!(leaf.dictionary.is_some(), dict);
                assert_eq!((leaf.pages.len(), leaf.rows_cut), (10, Some(1000)));
            }
        }
        let chunk = column_chunk(300, WriterVersion::PARQUET_1_0, false);
        let mut rep = leaf_cut(chunk.len(), true);
        rep.add(0, chunk.clone());
        rep.cut()?;
        assert!(rep.pages.iter().all(|p| p.rows.is_none()) && rep.rows_cut.is_none());

        let mut trunc = leaf_cut(chunk.len() - 1, false);
        trunc.add(0, chunk.slice(..chunk.len() - 1));
        assert!(trunc.cut().is_err());
        Ok(())
    }

    #[test]
    fn test_dictionary_expanded_decode_bounds_and_release() {
        let mut leaf = leaf_cut(100, false);
        leaf.cursor = 100;
        leaf.dictionary = Some(DictionaryPage {
            bytes: vec![Bytes::from_static(b"dict")],
            len: 4096,
            uncompressed: 16 << 20,
            values: 4096,
            released: false,
        });
        for i in 0..4 {
            leaf.pages.push_back(CutPage {
                bytes: vec![Bytes::from_static(b"pg")],
                len: 100,
                uncompressed: 8 << 10,
                rows: Some(1500),
                values: 1500,
                offset: i * 100,
                dict_encoded: true,
            });
        }
        let mut cut = StreamCut {
            fields: vec![FieldCut {
                run: 0,
                field: 0,
                leaves: vec![leaf],
                whole: false,
                next_seq: 0,
                rows: Some(0),
            }],
            index: vec![vec![Some(0)]],
            units: vec![],
            candidates: BinaryHeap::new(),
            parked: vec![],
            hi: 1,
            works: vec![],
        };
        cut.form(0, false, 6000, &[0, 6000]);
        assert_eq!(cut.works.len(), 4);
        assert_eq!(cut.works[0].bytes, 4096 + 100);
        assert!(cut.works[1..].iter().all(|w| w.bytes == 100));
        assert!(cut.works[..3].iter().all(|w| !w.last));
        assert!(cut.works[3].last);
        assert!(cut.fields[0].leaves[0].dictionary.is_none());

        let bounds = [0, 10, 10, 30];
        assert_eq!(
            (
                output_of(&bounds, 0),
                output_of(&bounds, 10),
                output_of(&bounds, 30)
            ),
            (0, 2, 2)
        );
    }
}
