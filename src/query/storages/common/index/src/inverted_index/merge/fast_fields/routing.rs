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

//! Column-type ordering and zero-HashMap `(old_term_ord, output) -> new_term_ord` routing.

use tantivy::columnar::ColumnType;

/// Variant order matches `ColumnType::to_code()` so `BTreeMap` yields exact `RangeSSTable` order.
#[derive(Copy, Clone, Eq, PartialOrd, Ord, PartialEq, Debug)]
pub(super) enum ColumnTypeCategory {
    Numerical,
    Bytes,
    Str,
    Bool,
    IpAddr,
    DateTime,
}

impl From<ColumnType> for ColumnTypeCategory {
    fn from(ct: ColumnType) -> Self {
        match ct {
            ColumnType::I64 | ColumnType::U64 | ColumnType::F64 => Self::Numerical,
            ColumnType::Bytes => Self::Bytes,
            ColumnType::Str => Self::Str,
            ColumnType::Bool => Self::Bool,
            ColumnType::IpAddr => Self::IpAddr,
            ColumnType::DateTime => Self::DateTime,
        }
    }
}

/// Per-source routing `(old_term_ord, output) -> new_term_ord`.
/// `SingleWord` packs a `u64` bitmask per term for `O <= 64`; `Sparse` uses CSR for `O > 64`.
pub(super) enum SourceTermRouting {
    SingleWord {
        bits: Vec<u64>,
        single_or_offset: Vec<u32>,
        multi_ords: Vec<u32>,
    },
    Sparse {
        num_terms: usize,
        full_output: Option<u32>,
        pending_pairs: Vec<(u32, u32)>,
        offsets: Vec<u32>,
        outputs: Vec<u32>,
        new_ords: Vec<u32>,
    },
}

impl SourceTermRouting {
    pub(super) fn new(num_terms: usize, num_outputs: usize) -> Self {
        if num_outputs <= 64 {
            Self::SingleWord {
                bits: vec![0u64; num_terms],
                single_or_offset: vec![0u32; num_terms],
                multi_ords: Vec::new(),
            }
        } else {
            Self::Sparse {
                num_terms,
                full_output: None,
                pending_pairs: Vec::new(),
                offsets: Vec::new(),
                outputs: Vec::new(),
                new_ords: Vec::new(),
            }
        }
    }

    #[inline(always)]
    pub(super) fn mark(&mut self, term_ord: usize, output: usize) {
        match self {
            Self::SingleWord { bits, .. } => bits[term_ord] |= 1u64 << output,
            Self::Sparse { pending_pairs, .. } => {
                if pending_pairs.len() == pending_pairs.capacity() && pending_pairs.len() >= 131_072
                {
                    pending_pairs.sort_unstable();
                    pending_pairs.dedup();
                }
                pending_pairs.push((term_ord as u32, output as u32));
            }
        }
    }

    pub(super) fn mark_all_terms(&mut self, num_terms: usize, output: usize) {
        match self {
            Self::SingleWord { bits, .. } => {
                let bit = 1u64 << output;
                bits[..num_terms].iter_mut().for_each(|m| *m |= bit);
            }
            Self::Sparse { full_output, .. } => *full_output = Some(output as u32),
        }
    }

    pub(super) fn finalize_layout(&mut self) {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let mut total = 0usize;
                for (t, &m) in bits.iter().enumerate() {
                    if m & m.wrapping_sub(1) != 0 {
                        single_or_offset[t] = total as u32;
                        total += m.count_ones() as usize;
                    }
                }
                *multi_ords = vec![0u32; total];
            }
            Self::Sparse {
                num_terms,
                full_output,
                pending_pairs,
                offsets,
                outputs,
                new_ords,
            } => {
                if full_output.is_some() {
                    *new_ords = vec![0u32; *num_terms];
                    return;
                }
                let mut pairs = std::mem::take(pending_pairs);
                pairs.sort_unstable();
                pairs.dedup();
                *offsets = vec![0u32; *num_terms + 1];
                for &(t, _) in &pairs {
                    offsets[t as usize + 1] += 1;
                }
                for t in 0..*num_terms {
                    offsets[t + 1] += offsets[t];
                }
                *outputs = pairs.into_iter().map(|(_, o)| o).collect();
                *new_ords = vec![0u32; outputs.len()];
            }
        }
    }

    #[inline(always)]
    pub(super) fn try_set_new_ord(&mut self, term_ord: usize, output: usize, new_ord: u32) {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let m = bits[term_ord];
                if (m & (1u64 << output)) == 0 {
                    return;
                }
                if m & (m - 1) == 0 {
                    single_or_offset[term_ord] = new_ord;
                } else {
                    let rank = (m & ((1u64 << output) - 1)).count_ones() as usize;
                    multi_ords[single_or_offset[term_ord] as usize + rank] = new_ord;
                }
            }
            Self::Sparse {
                full_output,
                offsets,
                outputs,
                new_ords,
                ..
            } => {
                let o32 = output as u32;
                if let Some(full) = *full_output {
                    if full == o32 {
                        new_ords[term_ord] = new_ord;
                    }
                    return;
                }
                let start = offsets[term_ord] as usize;
                let slice = &outputs[start..offsets[term_ord + 1] as usize];
                if slice.len() == 1 {
                    if slice[0] == o32 {
                        new_ords[start] = new_ord;
                    }
                } else if let Ok(pos) = slice.binary_search(&o32) {
                    new_ords[start + pos] = new_ord;
                }
            }
        }
    }

    #[inline(always)]
    pub(super) fn get_new_ord(&self, term_ord: usize, output: usize) -> u64 {
        match self {
            Self::SingleWord {
                bits,
                single_or_offset,
                multi_ords,
            } => {
                let m = bits[term_ord];
                if m & (m - 1) == 0 {
                    u64::from(single_or_offset[term_ord])
                } else {
                    let rank = (m & ((1u64 << output) - 1)).count_ones() as usize;
                    u64::from(multi_ords[single_or_offset[term_ord] as usize + rank])
                }
            }
            Self::Sparse {
                full_output,
                offsets,
                outputs,
                new_ords,
                ..
            } => {
                if full_output.is_some() {
                    return u64::from(new_ords[term_ord]);
                }
                let start = offsets[term_ord] as usize;
                let slice = &outputs[start..offsets[term_ord + 1] as usize];
                let pos = if slice.len() == 1 {
                    0
                } else {
                    slice.binary_search(&(output as u32)).unwrap()
                };
                u64::from(new_ords[start + pos])
            }
        }
    }
}
