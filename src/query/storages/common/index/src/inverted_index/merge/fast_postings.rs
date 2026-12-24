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

//! Zero-Arc sequential postings and positions decoder over borrowed `.idx`/`.pos` slices.

use std::io;
use std::num::NonZeroU32;

use bitpacking::BitPacker;
use bitpacking::BitPacker4x;
use tantivy::schema::IndexRecordOption;
use tantivy_common::VInt;

const COMPRESSION_BLOCK_SIZE: usize = BitPacker4x::BLOCK_LEN;

#[inline]
fn eof(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, msg)
}

#[inline]
fn uncompress_vint(data: &[u8], out: &mut [u32], sorted_acc: Option<u32>) -> io::Result<usize> {
    let (mut pos, len, mut acc) = (0usize, data.len(), sorted_acc.unwrap_or(0));
    for slot in out.iter_mut() {
        let (mut val, mut shift) = (if sorted_acc.is_some() { acc } else { 0 }, 0u32);
        loop {
            if pos >= len {
                return Err(eof("truncated postings vint"));
            }
            let b = data[pos];
            pos += 1;
            val += u32::from(b & 0x7f) << shift;
            if b & 0x80 != 0 {
                break;
            }
            shift += 7;
        }
        *slot = val;
        if sorted_acc.is_some() {
            acc = val;
        }
    }
    Ok(pos)
}

#[inline]
fn uncompress_vint_until_end(data: &[u8], out: &mut [u32]) -> io::Result<usize> {
    let (mut pos, len) = (0usize, data.len());
    for (written, slot) in out.iter_mut().enumerate() {
        if pos == len {
            return Ok(written);
        }
        let (mut val, mut shift) = (0u32, 0u32);
        loop {
            if pos >= len {
                return Err(eof("truncated positions tail vint"));
            }
            let b = data[pos];
            pos += 1;
            val += u32::from(b & 0x7f) << shift;
            if b & 0x80 != 0 {
                break;
            }
            shift += 7;
        }
        *slot = val;
    }
    Ok(out.len())
}

/// Sequential position-delta reader over a borrowed `.pos` slice for one term.
pub(super) struct SeqPositionDecoder<'a> {
    bitpacker: &'a BitPacker4x,
    bit_widths: &'a [u8],
    pos_data: &'a [u8],
    block_idx: usize,
    buf: &'a mut [u32; COMPRESSION_BLOCK_SIZE],
    buf_pos: usize,
    buf_len: usize,
}

impl<'a> SeqPositionDecoder<'a> {
    fn open(
        bitpacker: &'a BitPacker4x,
        positions_slice: &'a [u8],
        buf: &'a mut [u32; COMPRESSION_BLOCK_SIZE],
    ) -> io::Result<Self> {
        if positions_slice.is_empty() {
            return Ok(Self {
                bitpacker,
                bit_widths: &[],
                pos_data: &[],
                block_idx: 0,
                buf,
                buf_pos: 0,
                buf_len: 0,
            });
        }
        let mut cur = positions_slice;
        let num_blocks = VInt::deserialize_u64(&mut cur)? as usize;
        if cur.len() < num_blocks {
            return Err(eof("truncated positions bit_widths"));
        }
        let (bit_widths, pos_data) = cur.split_at(num_blocks);
        Ok(Self {
            bitpacker,
            bit_widths,
            pos_data,
            block_idx: 0,
            buf,
            buf_pos: 0,
            buf_len: 0,
        })
    }

    #[inline(always)]
    fn is_empty(&self) -> bool {
        self.bit_widths.is_empty() && self.pos_data.is_empty() && self.buf_pos == self.buf_len
    }

    #[inline]
    fn fill_block(&mut self) -> io::Result<()> {
        if self.block_idx < self.bit_widths.len() {
            let bw = self.bit_widths[self.block_idx];
            let byte_len = (bw as usize) * (COMPRESSION_BLOCK_SIZE / 8);
            if self.pos_data.len() < byte_len {
                return Err(eof("truncated bitpacked positions block"));
            }
            self.bitpacker.decompress(self.pos_data, self.buf, bw);
            self.pos_data = &self.pos_data[byte_len..];
            self.block_idx += 1;
            self.buf_pos = 0;
            self.buf_len = COMPRESSION_BLOCK_SIZE;
        } else {
            let n = uncompress_vint_until_end(self.pos_data, self.buf)?;
            self.pos_data = &[];
            self.buf_pos = 0;
            self.buf_len = n;
            if n == 0 {
                return Err(eof("positions ended before expected term_freq"));
            }
        }
        Ok(())
    }

    #[inline]
    pub(super) fn append_next(&mut self, count: usize, out: &mut Vec<u32>) -> io::Result<()> {
        if count == 0 || self.is_empty() {
            return Ok(());
        }
        out.reserve(count);
        let mut rem = count;
        while rem > 0 {
            if self.buf_pos == self.buf_len {
                self.fill_block()?;
            }
            let take = rem.min(self.buf_len - self.buf_pos);
            out.extend_from_slice(&self.buf[self.buf_pos..self.buf_pos + take]);
            self.buf_pos += take;
            rem -= take;
        }
        Ok(())
    }

    #[inline]
    pub(super) fn skip_next(&mut self, mut rem: usize) -> io::Result<()> {
        if rem == 0 || self.is_empty() {
            return Ok(());
        }
        let avail = self.buf_len - self.buf_pos;
        if rem <= avail {
            self.buf_pos += rem;
            return Ok(());
        }
        rem -= avail;
        self.buf_pos = self.buf_len;
        while rem >= COMPRESSION_BLOCK_SIZE && self.block_idx < self.bit_widths.len() {
            let bw = self.bit_widths[self.block_idx];
            let byte_len = (bw as usize) * (COMPRESSION_BLOCK_SIZE / 8);
            if self.pos_data.len() < byte_len {
                return Err(eof("truncated bitpacked positions block"));
            }
            self.pos_data = &self.pos_data[byte_len..];
            self.block_idx += 1;
            rem -= COMPRESSION_BLOCK_SIZE;
        }
        while rem > 0 {
            if self.buf_pos == self.buf_len {
                self.fill_block()?;
            }
            let take = rem.min(self.buf_len - self.buf_pos);
            self.buf_pos += take;
            rem -= take;
        }
        Ok(())
    }
}

/// Stack-reusable zero-Arc decoder for Tantivy's `.idx` + `.pos` slices.
pub(super) struct DirectPostingsDecoder {
    bitpacker: BitPacker4x,
    docs: [u32; COMPRESSION_BLOCK_SIZE],
    freqs: [u32; COMPRESSION_BLOCK_SIZE],
    pos_buf: [u32; COMPRESSION_BLOCK_SIZE],
}

impl DirectPostingsDecoder {
    pub(super) fn new() -> Self {
        Self {
            bitpacker: BitPacker4x::new(),
            docs: [0u32; COMPRESSION_BLOCK_SIZE],
            freqs: [1u32; COMPRESSION_BLOCK_SIZE],
            pos_buf: [0u32; COMPRESSION_BLOCK_SIZE],
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn decode_each<F>(
        &mut self,
        postings_slice: &[u8],
        positions_slice: &[u8],
        doc_freq: u32,
        field_option: IndexRecordOption,
        want_freq: bool,
        want_positions: bool,
        mut visit: F,
    ) -> io::Result<()>
    where
        F: FnMut(u32, u32, &mut SeqPositionDecoder<'_>) -> io::Result<()>,
    {
        if doc_freq == 0 {
            return Ok(());
        }
        let mut pos_dec = SeqPositionDecoder::open(
            &self.bitpacker,
            if want_positions { positions_slice } else { &[] },
            &mut self.pos_buf,
        )?;

        if (doc_freq as usize) < COMPRESSION_BLOCK_SIZE {
            let n = doc_freq as usize;
            let consumed = uncompress_vint(postings_slice, &mut self.docs[..n], Some(0))?;
            if want_freq {
                if field_option != IndexRecordOption::Basic && postings_slice.len() > consumed {
                    uncompress_vint(&postings_slice[consumed..], &mut self.freqs[..n], None)?;
                } else {
                    self.freqs[..n].fill(1);
                }
            }
            for i in 0..n {
                visit(
                    self.docs[i],
                    if want_freq { self.freqs[i] } else { 0 },
                    &mut pos_dec,
                )?;
            }
            return Ok(());
        }

        let mut cur = postings_slice;
        let skip_len = VInt::deserialize_u64(&mut cur)? as usize;
        if cur.len() < skip_len {
            return Err(eof("truncated postings skip table"));
        }
        let (skip_data, mut body) = cur.split_at(skip_len);
        let full_blocks = (doc_freq as usize) / COMPRESSION_BLOCK_SIZE;
        let tail_docs = (doc_freq as usize) % COMPRESSION_BLOCK_SIZE;
        let stored_option =
            if field_option != IndexRecordOption::Basic && skip_data.len() < 8 * full_blocks {
                IndexRecordOption::Basic
            } else {
                field_option
            };
        let skip_stride = match stored_option {
            IndexRecordOption::Basic => 5usize,
            IndexRecordOption::WithFreqs => 8usize,
            IndexRecordOption::WithFreqsAndPositions => 12usize,
        };
        if skip_data.len() < skip_stride * full_blocks {
            return Err(eof("truncated postings skip entries"));
        }

        let mut prev_last_doc = 0u32;
        for blk in 0..full_blocks {
            let entry = &skip_data[blk * skip_stride..(blk + 1) * skip_stride];
            let last_doc = u32::from_le_bytes(entry[0..4].try_into().unwrap());
            let (doc_bits, strict) = (entry[4] & 0x1f, ((entry[4] >> 6) & 1) != 0);
            let doc_bytes = (doc_bits as usize) * (COMPRESSION_BLOCK_SIZE / 8);
            if body.len() < doc_bytes {
                return Err(eof("truncated bitpacked docs block"));
            }
            if strict {
                let offset = NonZeroU32::new(prev_last_doc).map(NonZeroU32::get);
                self.bitpacker
                    .decompress_strictly_sorted(offset, body, &mut self.docs, doc_bits);
            } else {
                self.bitpacker
                    .decompress_sorted(prev_last_doc, body, &mut self.docs, doc_bits);
            }
            body = &body[doc_bytes..];

            if stored_option != IndexRecordOption::Basic {
                let tf_bits = entry[5];
                let tf_bytes = (tf_bits as usize) * (COMPRESSION_BLOCK_SIZE / 8);
                if body.len() < tf_bytes {
                    return Err(eof("truncated bitpacked freqs block"));
                }
                if want_freq {
                    self.bitpacker.decompress(body, &mut self.freqs, tf_bits);
                    if strict {
                        self.freqs.iter_mut().for_each(|f| *f += 1);
                    }
                }
                body = &body[tf_bytes..];
            } else if want_freq {
                self.freqs.fill(1);
            }

            for i in 0..COMPRESSION_BLOCK_SIZE {
                visit(
                    self.docs[i],
                    if want_freq { self.freqs[i] } else { 0 },
                    &mut pos_dec,
                )?;
            }
            prev_last_doc = last_doc;
        }

        if tail_docs > 0 {
            let consumed = uncompress_vint(body, &mut self.docs[..tail_docs], Some(prev_last_doc))?;
            if want_freq {
                if stored_option != IndexRecordOption::Basic && body.len() > consumed {
                    uncompress_vint(&body[consumed..], &mut self.freqs[..tail_docs], None)?;
                } else {
                    self.freqs[..tail_docs].fill(1);
                }
            }
            for i in 0..tail_docs {
                visit(
                    self.docs[i],
                    if want_freq { self.freqs[i] } else { 0 },
                    &mut pos_dec,
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tantivy::Directory;
    use tantivy::DocSet;
    use tantivy::Index;
    use tantivy::TERMINATED;
    use tantivy::directory::CompositeFile;
    use tantivy::directory::RamDirectory;
    use tantivy::index::SegmentComponent;
    use tantivy::postings::Postings;
    use tantivy::schema::JsonObjectOptions;
    use tantivy::schema::OwnedValue;
    use tantivy::schema::Schema;
    use tantivy::schema::TantivyDocument;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::schema::TextOptions;

    use super::*;
    use crate::inverted_index::merge::source::json_term_record_option;

    #[test]
    fn test_direct_postings_decoder_matches_tantivy_across_all_df_and_json_types() {
        let mut sb = Schema::builder();
        let text_opts = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqsAndPositions),
        );
        let attrs = sb.add_json_field(
            "attrs",
            JsonObjectOptions::default()
                .set_indexing_options(text_opts.get_indexing_options().unwrap().clone()),
        );
        let index = Index::create(RamDirectory::default(), sb.build(), Default::default()).unwrap();
        let mut writer = index.writer_with_num_threads(1, 32 * 1024 * 1024).unwrap();
        for i in 0..350u32 {
            let mut doc = TantivyDocument::new();
            let j: BTreeMap<String, OwnedValue> = serde_json::from_str(&format!(
                r#"{{"unique":"u{i}","common":"alpha beta alpha gamma alpha","half":"{}","num":{},"flag":{}}}"#,
                if i % 2 == 0 { "even_tok even_tok" } else { "odd_tok" }, i % 3, i % 2 == 0
            )).unwrap();
            doc.add_object(attrs, j);
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let inv = index
            .reader()
            .unwrap()
            .searcher()
            .segment_reader(0)
            .inverted_index(attrs)
            .unwrap();
        let meta = index.searchable_segment_metas().unwrap().remove(0);
        let idx_f = index
            .directory()
            .open_read(&meta.relative_path(SegmentComponent::Postings))
            .unwrap();
        let pos_f = index
            .directory()
            .open_read(&meta.relative_path(SegmentComponent::Positions))
            .unwrap();
        let idx_all = CompositeFile::open(&idx_f)
            .unwrap()
            .open_read(attrs)
            .unwrap()
            .read_bytes()
            .unwrap();
        let pos_all = CompositeFile::open(&pos_f)
            .unwrap()
            .open_read(attrs)
            .unwrap()
            .read_bytes()
            .unwrap();
        let (field_idx, field_pos) = (&idx_all.as_slice()[8..], pos_all.as_slice());

        let field_opt = IndexRecordOption::WithFreqsAndPositions;
        let (mut dec, mut stream, mut checked) = (
            DirectPostingsDecoder::new(),
            inv.terms().stream().unwrap(),
            0usize,
        );
        while stream.advance() {
            let (key, ti) = (stream.key(), stream.value().clone());
            let opt = json_term_record_option(field_opt, key);
            let (wf, wp) = (opt.has_freq(), opt.has_positions());
            let (mut ref_docs, mut pos_tmp) = (Vec::new(), Vec::new());
            let mut cur = inv.read_postings_from_terminfo(&ti, field_opt).unwrap();
            while cur.doc() != TERMINATED {
                let tf = if wf { cur.term_freq() } else { 0 };
                let mut deltas = Vec::new();
                if wp {
                    pos_tmp.clear();
                    cur.positions(&mut pos_tmp);
                    let mut last = 0;
                    for &p in &pos_tmp {
                        deltas.push(p - last);
                        last = p;
                    }
                }
                ref_docs.push((cur.doc(), tf, deltas));
                cur.advance();
            }
            let mut got = Vec::new();
            dec.decode_each(
                &field_idx[ti.postings_range],
                &field_pos[ti.positions_range],
                ti.doc_freq,
                field_opt,
                wf,
                wp,
                |d, tf, pd| {
                    let mut deltas = Vec::new();
                    if wp {
                        pd.append_next(tf as usize, &mut deltas)?;
                    }
                    got.push((d, tf, deltas));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(got, ref_docs);
            checked += 1;
        }
        assert!(checked > 350);
    }
}
