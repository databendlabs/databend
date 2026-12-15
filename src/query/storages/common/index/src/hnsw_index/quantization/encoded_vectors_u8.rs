// Copyright Qdrant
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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use serde::Deserialize;
use serde::Serialize;

use crate::hnsw_index::common::hugepage::HugePageBytes;
use crate::hnsw_index::common::prefetch::MIN_PREFETCH_STORAGE_BYTES;
use crate::hnsw_index::common::prefetch::prefetch_slice;
use crate::hnsw_index::common::prefetch::prefetch_slice_l2;
use crate::hnsw_index::common::prefetch::prefetch_windows;
use crate::hnsw_index::quantization::encoded_storage::EncodedStorage;
use crate::hnsw_index::quantization::encoded_storage::EncodedStorageBuilder;
use crate::hnsw_index::quantization::encoded_vectors::DistanceType;
use crate::hnsw_index::quantization::encoded_vectors::EncodedVectors;
use crate::hnsw_index::quantization::encoded_vectors::VectorParameters;
use crate::hnsw_index::quantization::encoded_vectors::calibration_vectors;
use crate::hnsw_index::quantization::encoded_vectors::validate_vector_parameters;
use crate::hnsw_index::quantization::quantile::find_quantile_interval;

// Ported from qdrant `lib/quantization/src/encoded_vectors_u8.rs`, with one offset
// per dimension (see `Metadata::offsets`) and constant ranges widened.

pub const ALIGNMENT: usize = 16;

pub struct EncodedVectorsU8<TStorage: EncodedStorage> {
    encoded_vectors: TStorage,
    metadata: Metadata,
    /// The SIMD kernel of `score_point_simple`, see `select_score_kernel`.
    score_kernel: Option<ScoreKernel>,
}

/// A SIMD kernel scoring an encoded query against an encoded vector.
type ScoreKernel = unsafe extern "C" fn(*const u8, *const u8, u32) -> f32;

pub struct EncodedQueryU8 {
    offset: f32,
    encoded_query: Vec<u8>,
    /// Dot and L2: the dimensions whose query value is beyond the codes, and by how
    /// many codes. Their products with the vector codes make the scores exact there.
    clamped: Vec<(usize, f32)>,
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    actual_dim: usize,
    /// The step of the codes, shared by every dimension.
    alpha: f32,
    /// Offset of each of the `actual_dim` dimensions (0 for padding): dimension `i`
    /// decodes as `alpha * code + offsets[i]`. Per-dimension offsets let `alpha` fit
    /// each dimension instead of the union of their ranges; dot products stay integer
    /// sums, as the offsets fold into the query and vector offsets.
    #[serde(default)]
    offsets: Vec<f32>,
    /// The shared offset of metadata written before `offsets`. Never written, so
    /// binaries that require it fail to load newer metadata.
    #[serde(default, skip_serializing)]
    offset: Option<f32>,
    multiplier: f32,
    vector_parameters: VectorParameters,
    /// `get_shift`, computed once from `offsets`.
    #[serde(skip)]
    shift: f32,
    /// Codes of metadata written before `offsets` are floored (see
    /// [`f32_to_u8_floored`]), and so are its queries; newer codes are rounded.
    #[serde(skip)]
    floored: bool,
}

impl Metadata {
    fn new(
        actual_dim: usize,
        alpha: f32,
        offsets: Vec<f32>,
        vector_parameters: &VectorParameters,
    ) -> Self {
        debug_assert_eq!(offsets.len(), actual_dim);
        let multiplier = match vector_parameters.distance_type {
            // (alpha*x + o) * (alpha*y + o) = alpha^2*x*y + alpha*o*x + alpha*o*y + o^2
            // multiplier is applied to xy term only, so we need to multiply score by alpha^2
            DistanceType::Dot => alpha * alpha,
            // |(alpha*x + o) - (alpha*y + o)| = alpha*|x - y|
            // multiplier is applied to |x - y| term only, so we need to multiply score by alpha
            DistanceType::L1 => alpha,
            // ((alpha*x + o) - (alpha*y + o))^2 = alpha^2*(x - y)^2 = alpha^2*x^2 - 2*alpha^2*xy + alpha^2*y^2
            // multiplier is applied to (x - y)^2 term only, so we need to multiply score by -2*alpha^2
            DistanceType::L2 => -2.0 * alpha * alpha,
        };
        let multiplier = if vector_parameters.invert {
            -multiplier
        } else {
            multiplier
        };
        let mut metadata = Metadata {
            actual_dim,
            alpha,
            offsets,
            offset: None,
            multiplier,
            vector_parameters: vector_parameters.clone(),
            shift: 0.0,
            floored: false,
        };
        metadata.shift = metadata.compute_shift();
        metadata
    }

    /// Restores the unwritten fields: legacy `offsets`, and `shift`.
    fn after_load(mut self) -> Result<Self> {
        if self.offsets.len() != self.actual_dim {
            let Some(offset) = self.offset else {
                return Err(ErrorCode::StorageOther(format!(
                    "SQ8 metadata has {} offsets for {} dimensions",
                    self.offsets.len(),
                    self.actual_dim
                )));
            };
            self.offsets = vec![offset; self.actual_dim];
            self.floored = true;
        }
        self.shift = self.compute_shift();
        Ok(self)
    }

    /// Appends the codes of `vector` and of the padding up to `actual_dim`.
    fn encode_into(&self, vector: &[f32], codes: &mut Vec<u8>) {
        let code = |value: f32, offset: f32| match self.floored {
            true => f32_to_u8_floored(value, self.alpha, offset),
            false => f32_to_u8(value, self.alpha, offset),
        };
        let (offsets, padding) = self.offsets.split_at(vector.len().min(self.offsets.len()));
        for (&value, &offset) in vector.iter().zip(offsets) {
            codes.push(code(value, offset));
        }
        for &offset in padding {
            let placeholder = match self.vector_parameters.distance_type {
                DistanceType::Dot => 0.0,
                DistanceType::L1 | DistanceType::L2 => offset,
            };
            codes.push(code(placeholder, offset));
        }
    }

    /// The dimensions of `vector` beyond the codes, with the codes beyond: a value
    /// is `alpha * (code + excess) + offset`.
    fn clamped(&self, vector: &[f32], codes: &[u8]) -> Vec<(usize, f32)> {
        if self.alpha <= 0.0 {
            return vec![];
        }
        let codes = vector.iter().zip(&self.offsets).zip(codes);
        codes
            .enumerate()
            .filter_map(|(i, ((&value, &offset), &code))| {
                let exact = (value - offset) / self.alpha;
                (exact.is_finite() && !(0.0..=127.0).contains(&exact))
                    .then(|| (i, exact - f32::from(code)))
            })
            .collect()
    }

    /// The `alpha * sum(codes[i] * offsets[i])` term of a dot product.
    fn offset_dot(&self, codes: &[u8]) -> f32 {
        codes
            .iter()
            .zip(&self.offsets)
            .map(|(&code, &offset)| f32::from(code) * offset)
            .sum::<f32>()
            * self.alpha
    }

    #[inline]
    fn postprocess_score(&self, score: f32, query_offset: f32, vector_offset: f32) -> f32 {
        self.multiplier * score + query_offset + vector_offset
    }

    #[inline]
    fn postprocess_internal_score(
        &self,
        score: f32,
        vector_1_offset: f32,
        vector_2_offset: f32,
    ) -> f32 {
        let query_offset = vector_1_offset - self.get_shift();
        self.postprocess_score(score, query_offset, vector_2_offset)
    }

    #[inline]
    fn get_shift(&self) -> f32 {
        self.shift
    }

    fn compute_shift(&self) -> f32 {
        // Dotprod after shifting produces a number which is not related to vector and query
        // (x + o)(y + o) = xy + ox + oy + o^2
        // the sum of o^2 over the dimensions is returned here
        let shift = match self.vector_parameters.distance_type {
            DistanceType::Dot => self.offsets.iter().map(|offset| offset * offset).sum(),
            // L2 is computed from squared code differences. The common quantizer offset cancels
            // before squaring, so adding an absolute offset^2 shift would make scores depend on
            // translating all vectors and the query by the same constant.
            DistanceType::L1 | DistanceType::L2 => 0.0,
        };
        if self.vector_parameters.invert {
            -shift
        } else {
            shift
        }
    }
}

impl EncodedVectorsU8<HugePageBytes> {
    pub(crate) fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.encoded_vectors.capacity()
            + self.metadata.offsets.capacity() * std::mem::size_of::<f32>()
    }
}

impl<TStorage: EncodedStorage> EncodedVectorsU8<TStorage> {
    /// Encode vector data using scalar quantization.
    ///
    /// Every vector of `orig_data` is encoded, but the value range (min/max or quantile) is
    /// fitted only on the vectors whose flag in `keep` is set. `keep` holds one flag per vector;
    /// clear the flags of vectors that are not real (e.g. the placeholders of NULL vectors).
    /// If no flag is set while `orig_data` is not empty, no vector is real, so no score matters,
    /// and a zero range is used.
    pub fn encode<'a>(
        orig_data: impl Iterator<Item = impl AsRef<[f32]> + 'a> + Clone,
        keep: impl Iterator<Item = bool> + Clone,
        mut storage_builder: impl EncodedStorageBuilder<TStorage>,
        vector_parameters: &VectorParameters,
        quantile: Option<f32>,
        stopped: &AtomicBool,
    ) -> Result<Self> {
        let actual_dim = Self::get_actual_dim(vector_parameters);

        if vector_parameters.count == 0 {
            return Ok(EncodedVectorsU8 {
                encoded_vectors: storage_builder.build(),
                score_kernel: select_score_kernel(vector_parameters.distance_type, actual_dim),
                metadata: Metadata::new(actual_dim, 0.0, vec![0.0; actual_dim], vector_parameters),
            });
        }

        debug_assert!(validate_vector_parameters(orig_data.clone(), vector_parameters).is_ok());
        let dim = vector_parameters.dim;
        let (calibration_data, calibration_count) = calibration_vectors(orig_data.clone(), keep);
        let quantile_interval = match quantile {
            Some(quantile) => find_quantile_interval(
                calibration_data.clone(),
                dim,
                calibration_count,
                quantile,
                stopped,
            )?,
            None => None,
        };
        let (alpha, mut offsets) = if calibration_count == 0 {
            (0.0, vec![0.0; dim])
        } else if let Some((min, max)) = quantile_interval {
            // A quantile clips one interval shared by every dimension.
            let (alpha, offset) = Self::alpha_offset_from_min_max(min, max);
            (alpha, vec![offset; dim])
        } else {
            Self::alpha_offsets_per_dim(calibration_data, dim)
        };
        offsets.resize(actual_dim, 0.0);
        let metadata = Metadata::new(actual_dim, alpha, offsets, vector_parameters);

        for vector in orig_data {
            if stopped.load(Ordering::Relaxed) {
                return Err(ErrorCode::Internal("check process stopped error"));
            }

            let mut encoded_vector = Vec::with_capacity(actual_dim + std::mem::size_of::<f32>());
            encoded_vector.extend_from_slice(&f32::default().to_ne_bytes());
            metadata.encode_into(vector.as_ref(), &mut encoded_vector);
            let codes = &encoded_vector[std::mem::size_of::<f32>()..];
            let vector_offset = match vector_parameters.distance_type {
                DistanceType::Dot => metadata.offset_dot(codes),
                DistanceType::L1 => 0.0,
                DistanceType::L2 => {
                    let elements_sqr_sum = codes
                        .iter()
                        .map(|&x| f32::from(x) * f32::from(x))
                        .sum::<f32>();
                    elements_sqr_sum * alpha * alpha
                }
            };
            let vector_offset = if vector_parameters.invert {
                -vector_offset
            } else {
                vector_offset
            };
            // apply `a^2` shift
            let vector_offset = metadata.get_shift() + vector_offset;
            encoded_vector[0..std::mem::size_of::<f32>()]
                .copy_from_slice(&vector_offset.to_ne_bytes());
            storage_builder.push_vector_data(&encoded_vector);
        }

        Ok(EncodedVectorsU8 {
            encoded_vectors: storage_builder.build(),
            score_kernel: select_score_kernel(vector_parameters.distance_type, actual_dim),
            metadata,
        })
    }

    pub fn score_point_simple(&self, query: &EncodedQueryU8, i: u32) -> f32 {
        let (vector_offset, v_ptr) = self.get_vec_ptr(i);
        let q_ptr = query.encoded_query.as_ptr();
        let score = match self.score_kernel {
            Some(kernel) => unsafe { kernel(q_ptr, v_ptr, self.metadata.actual_dim as u32) },
            None => {
                let score = match self.metadata.vector_parameters.distance_type {
                    DistanceType::Dot | DistanceType::L2 => {
                        impl_score_dot(q_ptr, v_ptr, self.metadata.actual_dim)
                    }
                    DistanceType::L1 => impl_score_l1(q_ptr, v_ptr, self.metadata.actual_dim),
                };
                score as f32
            }
        };
        // Dot and L2 score the dot product of the codes: add the clamped excess.
        let score = query.clamped.iter().fold(score, |score, &(i, excess)| {
            score + excess * f32::from(unsafe { *v_ptr.add(i) })
        });
        self.metadata
            .postprocess_score(score, query.offset, vector_offset)
    }

    /// Hints the CPU to load vector `i` into the cache, ahead of scoring it. HNSW
    /// search scores the neighbors of a node in an order unrelated to memory, so
    /// each vector is otherwise read from memory when it is scored.
    #[inline]
    pub fn prefetch(&self, i: u32) {
        prefetch_slice(self.vector_data(i));
    }

    /// Like [`Self::prefetch`], but no deeper than L2.
    #[inline]
    pub fn prefetch_l2(&self, i: u32) {
        prefetch_slice_l2(self.vector_data(i));
    }

    /// The near and far prefetch windows for scoring a batch of vectors (see
    /// `prefetch_windows`), or `None` when the vectors fit in the cache.
    pub fn prefetch_windows(&self) -> Option<(usize, usize)> {
        let vector_size = self.metadata.actual_dim + std::mem::size_of::<f32>();
        let storage_bytes = vector_size.saturating_mul(self.metadata.vector_parameters.count);
        (storage_bytes >= MIN_PREFETCH_STORAGE_BYTES).then(|| prefetch_windows(vector_size))
    }

    #[inline]
    fn vector_data(&self, i: u32) -> &[u8] {
        let size = self.metadata.actual_dim + std::mem::size_of::<f32>();
        self.encoded_vectors.get_vector_data(i as usize, size)
    }

    /// The step shared by every dimension, fitting the widest in 127 codes, and the
    /// offset of each dimension, centering it on code 63: a constant dimension then
    /// decodes exactly, with no bias shared by the block.
    fn alpha_offsets_per_dim<'a>(
        data: impl Iterator<Item = impl AsRef<[f32]> + 'a>,
        dim: usize,
    ) -> (f32, Vec<f32>) {
        let mut min = vec![f32::MAX; dim];
        let mut max = vec![f32::MIN; dim];
        for vector in data {
            for ((&value, min), max) in vector.as_ref().iter().zip(&mut min).zip(&mut max) {
                *min = min.min(value);
                *max = max.max(value);
            }
        }
        let width = min
            .iter()
            .zip(&max)
            .map(|(min, max)| max - min)
            .fold(0.0, f32::max);
        // All dimensions constant: widen to 1, as `alpha_offset_from_min_max`.
        let width = if width > 0.0 { width } else { 1.0 };
        let alpha = width / 127.0;
        let offsets = min
            .iter()
            .zip(&max)
            .map(|(min, max)| (min + max) / 2.0 - 63.0 * alpha)
            .collect();
        (alpha, offsets)
    }

    fn alpha_offset_from_min_max(min: f32, max: f32) -> (f32, f32) {
        // A constant range would give `alpha = 0`: every code and multiplier is 0,
        // and every query is at distance 0 from the block. Widen it around the
        // constant so a query at another value gets a nonzero distance.
        let (min, max) = if max > min {
            (min, max)
        } else {
            (min - 0.5, max + 0.5)
        };
        let alpha = (max - min) / 127.0;
        let offset = min;
        (alpha, offset)
    }

    #[inline]
    fn get_vec_ptr(&self, i: u32) -> (f32, *const u8) {
        unsafe {
            let vector_data_size = self.metadata.actual_dim + std::mem::size_of::<f32>();
            let v_ptr = self
                .encoded_vectors
                .get_vector_data(i as usize, vector_data_size)
                .as_ptr();
            let vector_offset = *v_ptr.cast::<f32>();
            (vector_offset, v_ptr.add(std::mem::size_of::<f32>()))
        }
    }

    #[allow(dead_code)]
    pub fn get_quantized_vector(&self, i: u32) -> (f32, &[u8]) {
        let (offset, v_ptr) = self.get_vec_ptr(i);
        let vector_data_size = self.metadata.actual_dim;
        (offset, unsafe {
            std::slice::from_raw_parts(v_ptr, vector_data_size)
        })
    }

    pub fn get_quantized_vector_size(vector_parameters: &VectorParameters) -> usize {
        let actual_dim = Self::get_actual_dim(vector_parameters);
        actual_dim + std::mem::size_of::<f32>()
    }

    #[allow(dead_code)]
    pub fn get_multiplier(&self) -> f32 {
        self.metadata.multiplier
    }

    #[allow(dead_code)]
    pub fn get_diff(&self) -> f32 {
        self.metadata.get_shift()
    }

    pub fn get_actual_dim(vector_parameters: &VectorParameters) -> usize {
        vector_parameters.dim + (ALIGNMENT - vector_parameters.dim % ALIGNMENT) % ALIGNMENT
    }

    #[allow(dead_code)]
    pub fn vectors_count(&self) -> usize {
        self.metadata.vector_parameters.count
    }
}

impl<TStorage: EncodedStorage> EncodedVectors<EncodedQueryU8> for EncodedVectorsU8<TStorage> {
    fn build_data(&self) -> Result<Vec<u8>> {
        self.encoded_vectors.to_vec()
    }

    fn build_meta(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        serde_json::to_writer(&mut buf, &self.metadata)?;
        Ok(buf)
    }

    fn load(data: &[u8], meta: &[u8], vector_parameters: &VectorParameters) -> Result<Self> {
        let contents = std::str::from_utf8(meta)?;
        let metadata: Metadata = serde_json::from_str(contents)?;
        // Scoring reads `metadata.actual_dim` codes per vector and per query, so the
        // stored layout must be the one the caller expects.
        let stored = &metadata.vector_parameters;
        if stored != vector_parameters
            || metadata.actual_dim != Self::get_actual_dim(vector_parameters)
        {
            return Err(ErrorCode::StorageOther(format!(
                "Encoded vectors (dim {}, actual dim {}, count {}, distance {}) do not match the expected dim {}, count {}, distance {}",
                stored.dim,
                metadata.actual_dim,
                stored.count,
                stored.distance_type,
                vector_parameters.dim,
                vector_parameters.count,
                vector_parameters.distance_type,
            )));
        }
        let metadata = metadata.after_load()?;
        let quantized_vector_size = Self::get_quantized_vector_size(vector_parameters);
        let encoded_vectors =
            TStorage::from_slice(data, quantized_vector_size, vector_parameters.count)?;
        let score_kernel = select_score_kernel(
            metadata.vector_parameters.distance_type,
            metadata.actual_dim,
        );
        let result = Self {
            encoded_vectors,
            metadata,
            score_kernel,
        };
        Ok(result)
    }

    fn encode_query(&self, query: &[f32]) -> EncodedQueryU8 {
        let metadata = &self.metadata;
        let mut encoded_query = Vec::with_capacity(metadata.actual_dim);
        metadata.encode_into(query, &mut encoded_query);
        // A query value beyond the codes is clamped; its excess is added back so the
        // score is exact there. A query far from a block often is beyond its codes.
        let mut clamped = metadata.clamped(query, &encoded_query);
        let mut codes: Vec<f32> = encoded_query.iter().map(|&code| f32::from(code)).collect();
        for &(i, excess) in &clamped {
            codes[i] += excess;
        }
        let alpha = metadata.alpha;
        let offset = match metadata.vector_parameters.distance_type {
            DistanceType::Dot => {
                codes
                    .iter()
                    .zip(&metadata.offsets)
                    .map(|(c, o)| c * o)
                    .sum::<f32>()
                    * alpha
            }
            DistanceType::L1 => 0.0,
            DistanceType::L2 => codes.iter().map(|c| c * c).sum::<f32>() * alpha * alpha,
        };
        let mut offset = if metadata.vector_parameters.invert {
            -offset
        } else {
            offset
        };
        // In L1, a clamped code is at the end of the codes: the excess adds to the
        // distance of every vector.
        if metadata.vector_parameters.distance_type == DistanceType::L1 {
            let excess = clamped.iter().map(|(_, excess)| excess.abs()).sum::<f32>();
            offset += metadata.multiplier * excess;
            clamped.clear();
        }
        EncodedQueryU8 {
            offset,
            encoded_query,
            clamped,
        }
    }

    fn score_point(&self, query: &EncodedQueryU8, i: u32) -> f32 {
        self.score_point_simple(query, i)
    }

    fn score_internal(&self, i: u32, j: u32) -> f32 {
        let (query_offset, q_ptr) = self.get_vec_ptr(i);
        let (vector_offset, v_ptr) = self.get_vec_ptr(j);
        let score = match self.metadata.vector_parameters.distance_type {
            DistanceType::Dot | DistanceType::L2 => {
                impl_score_dot(q_ptr, v_ptr, self.metadata.actual_dim)
            }
            DistanceType::L1 => impl_score_l1(q_ptr, v_ptr, self.metadata.actual_dim),
        };
        self.metadata
            .postprocess_internal_score(score as f32, query_offset, vector_offset)
    }
}

/// The code of `i`, rounded: values decode to the middle of their step, so the
/// error averages 0 and is at most `alpha / 2`. Floored codes biased Dot scores.
fn f32_to_u8(i: f32, alpha: f32, offset: f32) -> u8 {
    let i = (i - offset) / alpha;
    i.round().clamp(0.0, 127.0) as u8
}

/// The code of `i`, floored, as in metadata written before `offsets`.
fn f32_to_u8_floored(i: f32, alpha: f32, offset: f32) -> u8 {
    let i = (i - offset) / alpha;
    i.clamp(0.0, 127.0) as u8
}

/// Largest `actual_dim` for the VNNI kernels: up to it, a dot product of codes
/// up to 127 is at most 2^24, so the f32 lane sums of `impl_score_dot_avx` are
/// exact and its scores match the integer sums of the VNNI kernels. Above it,
/// AVX2 rounds partial sums and can differ by a few ULPs.
#[cfg(target_arch = "x86_64")]
const MAX_VNNI_DIM: usize = (1 << 24) / (127 * 127);

/// The SIMD kernel for `distance_type` and `actual_dim` that the CPU supports,
/// chosen once per index instead of on every score; `None` uses the scalar
/// implementation. Every kernel scores exactly like the one it replaces.
#[allow(unused_variables)]
fn select_score_kernel(distance_type: DistanceType, actual_dim: usize) -> Option<ScoreKernel> {
    #[cfg(target_arch = "x86_64")]
    {
        // One `vpdpbusd` multiplies and sums 64 or 32 bytes; L1 has no VNNI form.
        if distance_type != DistanceType::L1 && actual_dim <= MAX_VNNI_DIM {
            if is_x86_feature_detected!("avx512vnni") && is_x86_feature_detected!("avx512bw") {
                return Some(impl_score_dot_avx512_vnni);
            }
            if is_x86_feature_detected!("avxvnni") && is_x86_feature_detected!("avx2") {
                return Some(impl_score_dot_avx_vnni);
            }
        }
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return Some(match distance_type {
                DistanceType::Dot | DistanceType::L2 => impl_score_dot_avx,
                DistanceType::L1 => impl_score_l1_avx,
            });
        }
        if is_x86_feature_detected!("sse4.1") {
            return Some(match distance_type {
                DistanceType::Dot | DistanceType::L2 => impl_score_dot_sse,
                DistanceType::L1 => impl_score_l1_sse,
            });
        }
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    if std::arch::is_aarch64_feature_detected!("dotprod") {
        // One `udot` multiplies or sums 16 bytes into 4 lanes (FEAT_DotProd, on
        // Graviton 2 and later).
        return Some(match distance_type {
            DistanceType::Dot | DistanceType::L2 => impl_score_dot_neon_dotprod,
            DistanceType::L1 => impl_score_l1_neon_dotprod,
        });
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    if std::arch::is_aarch64_feature_detected!("neon") {
        return Some(match distance_type {
            DistanceType::Dot | DistanceType::L2 => impl_score_dot_neon,
            DistanceType::L1 => impl_score_l1_neon,
        });
    }
    None
}

fn impl_score_dot(q_ptr: *const u8, v_ptr: *const u8, actual_dim: usize) -> i32 {
    unsafe {
        let mut score = 0i32;
        for i in 0..actual_dim {
            score += i32::from(*q_ptr.add(i)) * i32::from(*v_ptr.add(i));
        }
        score
    }
}

fn impl_score_l1(q_ptr: *const u8, v_ptr: *const u8, actual_dim: usize) -> i32 {
    unsafe {
        let mut score = 0i32;
        for i in 0..actual_dim {
            score += i32::from(*q_ptr.add(i)).abs_diff(i32::from(*v_ptr.add(i))) as i32;
        }
        score
    }
}

#[cfg(target_arch = "x86_64")]
unsafe extern "C" {
    fn impl_score_dot_avx(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
    fn impl_score_l1_avx(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;

    fn impl_score_dot_sse(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
    fn impl_score_l1_sse(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
}

/// The dot product with AVX-512 VNNI: 64 bytes per `vpdpbusd`, two
/// accumulators, and a masked load for the last 16 to 48 bytes. Codes are in
/// `0..=127`, so the unsigned-by-signed byte products are exact, and the sum is
/// the integer of `impl_score_dot`. `dim` is a multiple of `ALIGNMENT`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vnni")]
unsafe extern "C" fn impl_score_dot_avx512_vnni(
    q_ptr: *const u8,
    v_ptr: *const u8,
    dim: u32,
) -> f32 {
    use std::arch::x86_64::*;
    let dim = dim as usize;
    unsafe {
        let mut acc0 = _mm512_setzero_si512();
        let mut acc1 = _mm512_setzero_si512();
        let mut i = 0;
        while i + 128 <= dim {
            acc0 = _mm512_dpbusd_epi32(
                acc0,
                _mm512_loadu_si512(v_ptr.add(i).cast()),
                _mm512_loadu_si512(q_ptr.add(i).cast()),
            );
            acc1 = _mm512_dpbusd_epi32(
                acc1,
                _mm512_loadu_si512(v_ptr.add(i + 64).cast()),
                _mm512_loadu_si512(q_ptr.add(i + 64).cast()),
            );
            i += 128;
        }
        if i + 64 <= dim {
            acc0 = _mm512_dpbusd_epi32(
                acc0,
                _mm512_loadu_si512(v_ptr.add(i).cast()),
                _mm512_loadu_si512(q_ptr.add(i).cast()),
            );
            i += 64;
        }
        if i < dim {
            let mask: __mmask64 = (1u64 << (dim - i)) - 1;
            acc1 = _mm512_dpbusd_epi32(
                acc1,
                _mm512_maskz_loadu_epi8(mask, v_ptr.add(i).cast()),
                _mm512_maskz_loadu_epi8(mask, q_ptr.add(i).cast()),
            );
        }
        _mm512_reduce_add_epi32(_mm512_add_epi32(acc0, acc1)) as f32
    }
}

/// The dot product with AVX-VNNI, for CPUs without AVX-512: 32 bytes per
/// `vpdpbusd`, two accumulators, and one 128-bit step for the last 16 bytes.
/// Exact as [`impl_score_dot_avx512_vnni`].
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,avxvnni")]
unsafe extern "C" fn impl_score_dot_avx_vnni(q_ptr: *const u8, v_ptr: *const u8, dim: u32) -> f32 {
    use std::arch::x86_64::*;
    let dim = dim as usize;
    unsafe {
        let mut acc0 = _mm256_setzero_si256();
        let mut acc1 = _mm256_setzero_si256();
        let mut i = 0;
        while i + 64 <= dim {
            acc0 = _mm256_dpbusd_avx_epi32(
                acc0,
                _mm256_loadu_si256(v_ptr.add(i).cast()),
                _mm256_loadu_si256(q_ptr.add(i).cast()),
            );
            acc1 = _mm256_dpbusd_avx_epi32(
                acc1,
                _mm256_loadu_si256(v_ptr.add(i + 32).cast()),
                _mm256_loadu_si256(q_ptr.add(i + 32).cast()),
            );
            i += 64;
        }
        if i + 32 <= dim {
            acc0 = _mm256_dpbusd_avx_epi32(
                acc0,
                _mm256_loadu_si256(v_ptr.add(i).cast()),
                _mm256_loadu_si256(q_ptr.add(i).cast()),
            );
            i += 32;
        }
        let acc = _mm256_add_epi32(acc0, acc1);
        let mut sum = _mm_add_epi32(
            _mm256_castsi256_si128(acc),
            _mm256_extracti128_si256(acc, 1),
        );
        if i < dim {
            sum = _mm_dpbusd_avx_epi32(
                sum,
                _mm_loadu_si128(v_ptr.add(i).cast()),
                _mm_loadu_si128(q_ptr.add(i).cast()),
            );
        }
        sum = _mm_add_epi32(sum, _mm_shuffle_epi32(sum, 0b01_00_11_10));
        sum = _mm_add_epi32(sum, _mm_shuffle_epi32(sum, 0b10_11_00_01));
        _mm_cvtsi128_si32(sum) as f32
    }
}

/// The dot product with NEON `udot`: 16 bytes per instruction, four
/// accumulators. Codes are in `0..=127`, so the unsigned products and their u32
/// sum are exact, the integer of `impl_score_dot`. `dim` is a multiple of
/// `ALIGNMENT`.
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon,dotprod")]
unsafe extern "C" fn impl_score_dot_neon_dotprod(
    q_ptr: *const u8,
    v_ptr: *const u8,
    dim: u32,
) -> f32 {
    use std::arch::aarch64::*;
    let dim = dim as usize;
    unsafe {
        let mut acc = [vdupq_n_u32(0); 4];
        let mut i = 0;
        while i + 64 <= dim {
            for (j, acc) in acc.iter_mut().enumerate() {
                let offset = i + 16 * j;
                *acc = vdotq_u32(
                    *acc,
                    vld1q_u8(q_ptr.add(offset)),
                    vld1q_u8(v_ptr.add(offset)),
                );
            }
            i += 64;
        }
        while i < dim {
            acc[0] = vdotq_u32(acc[0], vld1q_u8(q_ptr.add(i)), vld1q_u8(v_ptr.add(i)));
            i += 16;
        }
        let sum = vaddq_u32(vaddq_u32(acc[0], acc[1]), vaddq_u32(acc[2], acc[3]));
        vaddvq_u32(sum) as f32
    }
}

/// The L1 distance with NEON: `vabdq_u8` gives the absolute differences, and a
/// `udot` with ones sums them into u32 lanes, exactly as `impl_score_l1`. `dim`
/// is a multiple of `ALIGNMENT`.
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon,dotprod")]
unsafe extern "C" fn impl_score_l1_neon_dotprod(
    q_ptr: *const u8,
    v_ptr: *const u8,
    dim: u32,
) -> f32 {
    use std::arch::aarch64::*;
    let dim = dim as usize;
    unsafe {
        let ones = vdupq_n_u8(1);
        let mut acc = [vdupq_n_u32(0); 4];
        let mut i = 0;
        while i + 64 <= dim {
            for (j, acc) in acc.iter_mut().enumerate() {
                let offset = i + 16 * j;
                let diff = vabdq_u8(vld1q_u8(q_ptr.add(offset)), vld1q_u8(v_ptr.add(offset)));
                *acc = vdotq_u32(*acc, diff, ones);
            }
            i += 64;
        }
        while i < dim {
            let diff = vabdq_u8(vld1q_u8(q_ptr.add(i)), vld1q_u8(v_ptr.add(i)));
            acc[0] = vdotq_u32(acc[0], diff, ones);
            i += 16;
        }
        let sum = vaddq_u32(vaddq_u32(acc[0], acc[1]), vaddq_u32(acc[2], acc[3]));
        vaddvq_u32(sum) as f32
    }
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
unsafe extern "C" {
    fn impl_score_dot_neon(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
    fn impl_score_l1_neon(query_ptr: *const u8, vector_ptr: *const u8, dim: u32) -> f32;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The kernel chosen once scores like the scalar implementation, and every
    /// vector, including the last one, can be prefetched.
    #[test]
    fn test_score_kernel_and_prefetch() -> Result<()> {
        // 20 dimensions are padded to 32, and vectors of 36 bytes do not start on
        // cache lines.
        let (dim, count) = (20, 50);
        let data: Vec<f32> = (0..dim * count)
            .map(|i| ((i * 37 % 101) as f32 - 50.0) / 25.0)
            .collect();
        let query: Vec<f32> = (0..dim).map(|i| (i as f32 - 10.0) / 7.0).collect();
        for (distance_type, invert) in [
            (DistanceType::Dot, false),
            (DistanceType::L1, true),
            (DistanceType::L2, true),
        ] {
            let params = VectorParameters {
                dim,
                count,
                distance_type,
                invert,
            };
            let vectors = EncodedVectorsU8::encode(
                data.chunks(dim),
                std::iter::repeat_n(true, count),
                Vec::new(),
                &params,
                None,
                &AtomicBool::new(false),
            )?;
            let mut scalar = EncodedVectorsU8::<Vec<u8>>::load(
                &vectors.build_data()?,
                &vectors.build_meta()?,
                &params,
            )?;
            scalar.score_kernel = None;
            let encoded = vectors.encode_query(&query);
            for i in 0..count as u32 {
                vectors.prefetch(i);
                assert_eq!(
                    vectors.score_point(&encoded, i),
                    scalar.score_point(&encoded, i)
                );
            }
            // 50 vectors of 36 bytes fit in the cache.
            assert_eq!(vectors.prefetch_windows(), None);
        }
        Ok(())
    }

    fn scalar_quantized_scores_for(
        distance_type: DistanceType,
        invert: bool,
        vector_data: &[Vec<f32>],
        query: &[f32],
    ) -> Vec<f32> {
        let vector_parameters = VectorParameters {
            dim: query.len(),
            count: vector_data.len(),
            distance_type,
            invert,
        };
        let encoded = EncodedVectorsU8::encode(
            vector_data.iter(),
            std::iter::repeat_n(true, vector_data.len()),
            Vec::new(),
            &vector_parameters,
            Some(0.99),
            &AtomicBool::new(false),
        )
        .unwrap();
        let query_u8 = encoded.encode_query(query);

        (0..vector_data.len())
            .map(|index| encoded.score_point_simple(&query_u8, index as u32))
            .collect()
    }

    fn deterministic_affine_vectors() -> (Vec<Vec<f32>>, Vec<f32>) {
        use rand::Rng as _;
        use rand::SeedableRng as _;

        let vectors_count = 129;
        let vector_dim = 8;
        let mut rng = rand::rngs::StdRng::seed_from_u64(1008);
        let vector_data = (0..vectors_count)
            .map(|_| {
                (0..vector_dim)
                    .map(|_| rng.gen_range(-100.0..=100.0))
                    .collect()
            })
            .collect();
        let query = (0..vector_dim)
            .map(|_| rng.gen_range(-100.0..=100.0))
            .collect();

        (vector_data, query)
    }

    fn map_affine(
        vector_data: &[Vec<f32>],
        query: &[f32],
        scale: f32,
        offset: f32,
    ) -> (Vec<Vec<f32>>, Vec<f32>) {
        let mapped_vectors = vector_data
            .iter()
            .map(|vector| vector.iter().map(|value| value * scale + offset).collect())
            .collect();
        let mapped_query = query.iter().map(|value| value * scale + offset).collect();

        (mapped_vectors, mapped_query)
    }

    fn assert_scores_match_transform(
        base_scores: &[f32],
        transformed_scores: &[f32],
        expected_scale: f32,
        tolerance: f32,
    ) {
        for (index, (&score, &transformed_score)) in
            base_scores.iter().zip(transformed_scores).enumerate()
        {
            let expected = score * expected_scale;
            assert!(
                (expected - transformed_score).abs() < tolerance,
                "score transform drifted at index {index}: expected {expected}, got {transformed_score}"
            );
        }
    }

    /// The value range is fitted on the vectors flagged in `keep` only: the
    /// zero placeholders of NULL vectors must not stretch it (qdrant#11110).
    #[test]
    fn test_calibration_skips_unkept_vectors() -> Result<()> {
        // Real vectors in [0.5, 1.5], and a zero placeholder for a NULL row.
        let (dim, count) = (8, 20);
        let mut data: Vec<f32> = (0..dim * count)
            .map(|i| 0.5 + (i * 37 % 101) as f32 / 100.0)
            .collect();
        let null_row = 7;
        data[null_row * dim..(null_row + 1) * dim].fill(0.0);
        let keep: Vec<bool> = (0..count).map(|row| row != null_row).collect();
        let params = VectorParameters {
            dim,
            count,
            distance_type: DistanceType::L2,
            invert: true,
        };

        let kept = EncodedVectorsU8::encode(
            data.chunks(dim),
            keep.iter().copied(),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;
        let all = EncodedVectorsU8::encode(
            data.chunks(dim),
            std::iter::repeat_n(true, count),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;

        // The ranges of the real vectors, not ones stretched down to the placeholder.
        assert!(
            kept.metadata.alpha < all.metadata.alpha,
            "{} vs {}",
            kept.metadata.alpha,
            all.metadata.alpha
        );

        // Hence a finer step: every real value decodes within half of it.
        let alpha = kept.metadata.alpha;
        for (row, vector) in data.chunks(dim).enumerate() {
            if row == null_row {
                continue;
            }
            let (_, codes) = kept.get_quantized_vector(row as u32);
            for ((&value, &code), &offset) in vector.iter().zip(codes).zip(&kept.metadata.offsets) {
                let decoded = alpha * f32::from(code) + offset;
                assert!(
                    (decoded - value).abs() <= alpha / 2.0 + 1e-6,
                    "row {row}: {value} decodes to {decoded}"
                );
            }
        }

        // No real vector: no score matters, and the zero range must not fail.
        let none = EncodedVectorsU8::encode(
            data.chunks(dim),
            std::iter::repeat_n(false, count),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;
        assert_eq!(none.metadata.alpha, 0.0);
        assert!(none.metadata.offsets.iter().all(|&offset| offset == 0.0));
        Ok(())
    }

    /// Dimensions over same-width intervals at different places share the step of one
    /// interval, not of their union, and scores stay within its error.
    #[test]
    fn test_per_dimension_offsets() -> Result<()> {
        // Dimension `i` in `[i, i + 1]`, and 20 dimensions are padded to 32.
        let (dim, count) = (20, 50);
        let data: Vec<f32> = (0..dim * count)
            .map(|i| (i % dim) as f32 + (i * 37 % 101) as f32 / 100.0)
            .collect();
        // Between two vectors, so within the interval of every dimension.
        let query: Vec<f32> = data[..dim]
            .iter()
            .zip(&data[dim..2 * dim])
            .map(|(a, b)| (a + b) / 2.0)
            .collect();
        for (distance_type, invert) in [
            (DistanceType::Dot, false),
            (DistanceType::L1, true),
            (DistanceType::L2, true),
        ] {
            let params = VectorParameters {
                dim,
                count,
                distance_type,
                invert,
            };
            let vectors = EncodedVectorsU8::encode(
                data.chunks(dim),
                std::iter::repeat_n(true, count),
                Vec::new(),
                &params,
                None,
                &AtomicBool::new(false),
            )?;
            let alpha = vectors.metadata.alpha;
            assert!(alpha <= 1.0 / 127.0 + 1e-6, "{alpha}");
            assert!(vectors.metadata.offsets[dim..].iter().all(|&o| o == 0.0));

            // Rounded codes: query and vector values are each off by at most `alpha / 2`.
            let encoded_query = vectors.encode_query(&query);
            for (row, vector) in data.chunks(dim).enumerate() {
                let pairs = || query.iter().zip(vector);
                let (exact, bound) = match distance_type {
                    DistanceType::Dot => (
                        pairs().map(|(q, v)| q * v).sum::<f32>(),
                        pairs().map(|(q, v)| (q + v + alpha) * alpha).sum::<f32>(),
                    ),
                    DistanceType::L1 => (
                        -pairs().map(|(q, v)| (q - v).abs()).sum::<f32>(),
                        2.0 * alpha * dim as f32,
                    ),
                    DistanceType::L2 => (
                        -pairs().map(|(q, v)| (q - v) * (q - v)).sum::<f32>(),
                        pairs()
                            .map(|(q, v)| (4.0 * (q - v).abs() + 4.0 * alpha) * alpha)
                            .sum::<f32>(),
                    ),
                };
                let score = vectors.score_point(&encoded_query, row as u32);
                assert!(
                    (score - exact).abs() <= bound + 1e-3,
                    "{distance_type:?} row {row}: {score} vs {exact}, bound {bound}"
                );
            }
        }
        Ok(())
    }

    /// A query beyond the codes of some dimensions, as one far from a block, scores as
    /// its exact values there, not as the clamped ones.
    #[test]
    fn test_query_beyond_codes() -> Result<()> {
        // Dimension 0 in `[2, 3]`, the others constant: the codes span `[2, 3]` and
        // `[-0.5, 0.5]`. The query is beyond them in dimensions 0 and 1.
        let (dim, count) = (4, 2);
        let data = [2.0, 0.0, 0.0, 0.0, 3.0, 0.0, 0.0, 0.0];
        let query = [-1.0, 1.0, 0.0, 0.0];
        for (distance_type, invert, exact) in [
            (DistanceType::Dot, false, [-2.0, -3.0]),
            (DistanceType::L1, true, [-4.0, -5.0]),
            (DistanceType::L2, true, [-10.0, -17.0]),
        ] {
            let params = VectorParameters {
                dim,
                count,
                distance_type,
                invert,
            };
            let vectors = EncodedVectorsU8::encode(
                data.chunks(dim),
                std::iter::repeat_n(true, count),
                Vec::new(),
                &params,
                None,
                &AtomicBool::new(false),
            )?;
            let encoded_query = vectors.encode_query(&query);
            for (row, exact) in exact.into_iter().enumerate() {
                let score = vectors.score_point(&encoded_query, row as u32);
                assert!(
                    (score - exact).abs() < 0.05,
                    "{distance_type:?} row {row}: {score} vs {exact}"
                );
            }
        }
        Ok(())
    }

    /// Rounded codes decode to the middle of their step; floored ones biased the Dot
    /// scores of normalized vectors with a shared mean by about 8 times their spread.
    #[test]
    fn test_dot_scores_have_no_rounding_bias() -> Result<()> {
        use rand::Rng as _;
        use rand::SeedableRng as _;

        let (dim, count) = (128, 500);
        let mut rng = rand::rngs::StdRng::seed_from_u64(7);
        let mean: Vec<f32> = (0..dim).map(|_| rng.gen_range(0.0..0.1)).collect();
        let mut vector = || {
            let v: Vec<f32> = mean.iter().map(|m| m + rng.gen_range(-1.0..1.0)).collect();
            let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
            v.into_iter().map(|x| x / norm).collect::<Vec<f32>>()
        };
        let data: Vec<f32> = (0..count).flat_map(|_| vector()).collect();
        let queries: Vec<Vec<f32>> = (0..200).map(|_| vector()).collect();
        let params = VectorParameters {
            dim,
            count,
            distance_type: DistanceType::Dot,
            invert: false,
        };
        let encoded = EncodedVectorsU8::encode(
            data.chunks(dim),
            std::iter::repeat_n(true, count),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;
        let mut errors = Vec::new();
        for query in &queries {
            let encoded_query = encoded.encode_query(query);
            for (row, vector) in data.chunks(dim).enumerate() {
                let exact = query.iter().zip(vector).map(|(x, y)| x * y).sum::<f32>();
                errors.push(encoded.score_point(&encoded_query, row as u32) - exact);
            }
        }
        let bias = errors.iter().sum::<f32>() / errors.len() as f32;
        let spread = (errors.iter().map(|e| (e - bias) * (e - bias)).sum::<f32>()
            / errors.len() as f32)
            .sqrt();
        assert!(bias.abs() < 0.1 * spread, "bias {bias}, spread {spread}");
        Ok(())
    }

    /// Metadata with one shared `offset` still loads and encodes queries as before.
    /// Metadata with `offsets` has no `offset`, so older binaries fail to load it.
    #[test]
    fn test_load_shared_offset_metadata() -> Result<()> {
        let (dim, count) = (20, 50);
        let data: Vec<f32> = (0..dim * count)
            .map(|i| ((i * 37 % 101) as f32 - 50.0) / 25.0)
            .collect();
        let query: Vec<f32> = (0..dim).map(|i| (i as f32 - 10.0) / 7.0).collect();
        for (distance_type, invert) in [
            (DistanceType::Dot, false),
            (DistanceType::L1, true),
            (DistanceType::L2, true),
        ] {
            let params = VectorParameters {
                dim,
                count,
                distance_type,
                invert,
            };
            let vectors = EncodedVectorsU8::encode(
                data.chunks(dim),
                std::iter::repeat_n(true, count),
                Vec::new(),
                &params,
                None,
                &AtomicBool::new(false),
            )?;
            let meta = vectors.build_meta()?;

            #[derive(Deserialize)]
            #[allow(dead_code)]
            struct SharedOffsetMetadata {
                alpha: f32,
                offset: f32,
                multiplier: f32,
            }
            assert!(serde_json::from_slice::<SharedOffsetMetadata>(&meta).is_err());

            // The same codes with every offset equal, written as one `offset`.
            let (actual_dim, alpha, offset) = (
                vectors.metadata.actual_dim,
                vectors.metadata.alpha,
                0.25_f32,
            );
            let mut json = serde_json::to_value(&vectors.metadata)?;
            let object = json.as_object_mut().unwrap();
            object.remove("offsets");
            object.insert("offset".to_string(), offset.into());
            let old = EncodedVectorsU8::<Vec<u8>>::load(
                &vectors.build_data()?,
                &serde_json::to_vec(&json)?,
                &params,
            )?;
            assert_eq!(old.metadata.offsets, vec![offset; actual_dim]);

            // Query codes before `offsets`: floored, as the codes. The offset takes the
            // query values beyond the codes exactly, not the padding.
            let placeholder = match distance_type {
                DistanceType::Dot => 0.0,
                DistanceType::L1 | DistanceType::L2 => offset,
            };
            let values = || {
                query
                    .iter()
                    .copied()
                    .chain(std::iter::repeat_n(placeholder, actual_dim - dim))
            };
            let codes: Vec<u8> = values()
                .map(|value| f32_to_u8_floored(value, alpha, offset))
                .collect();
            let encoded_query = old.encode_query(&query);
            assert_eq!(encoded_query.encoded_query, codes);
            if distance_type == DistanceType::Dot {
                let shift = actual_dim as f32 * offset * offset;
                let real_codes = values().zip(&codes).enumerate().map(|(i, (value, &code))| {
                    let exact = (value - offset) / alpha;
                    match i >= dim || (0.0..=127.0).contains(&exact) {
                        true => f32::from(code),
                        false => exact,
                    }
                });
                let query_offset = real_codes.sum::<f32>() * alpha * offset;
                assert!((old.metadata.get_shift() - shift).abs() < 1e-4);
                assert!((encoded_query.offset - query_offset).abs() < 1e-4);
            }
        }
        Ok(())
    }

    /// A block whose real vectors are all the same value has a range of width 0.
    /// With `alpha = 0` every code was 0 and every query was at distance 0 from
    /// the block, so it won every TopN.
    #[test]
    fn test_constant_range_keeps_distances_nonzero() -> Result<()> {
        let (dim, count) = (4, 8);
        let mut data = vec![0.5_f32; dim * count];
        let null_row = 3;
        data[null_row * dim..(null_row + 1) * dim].fill(0.0);
        let keep: Vec<bool> = (0..count).map(|row| row != null_row).collect();
        let params = VectorParameters {
            dim,
            count,
            distance_type: DistanceType::L2,
            invert: true,
        };
        let encoded = EncodedVectorsU8::encode(
            data.chunks(dim),
            keep.iter().copied(),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;
        assert!(encoded.metadata.alpha > 0.0, "{}", encoded.metadata.alpha);

        // The constant is exact; a query elsewhere is at a distance. Query and vector
        // codes are each off by at most `alpha / 2`, so at most `alpha` a dimension.
        let same = encoded.encode_query(&[0.5; 4]);
        assert!(encoded.score_point(&same, 0).abs() < 1e-6);
        let other = encoded.encode_query(&[0.9; 4]);
        let distance = -encoded.score_point(&other, 0);
        let alpha = encoded.metadata.alpha;
        let bound = 4.0 * (2.0 * 0.4 + alpha) * alpha + 1e-4;
        assert!(
            (distance - 4.0 * 0.4 * 0.4).abs() <= bound,
            "{distance}, bound {bound}"
        );

        // A query beyond the widened range scores exactly.
        let far = encoded.encode_query(&[5.0; 4]);
        let distance = -encoded.score_point(&far, 0);
        assert!((distance - 4.0 * 4.5 * 4.5).abs() < 1e-2, "{distance}");

        // The constant decodes exactly: with Dot, a query beyond the codes scores
        // its exact product, where code 63.5 rounded to 64 added `alpha / 2` a value.
        let params = VectorParameters {
            distance_type: DistanceType::Dot,
            invert: false,
            ..params
        };
        let encoded = EncodedVectorsU8::encode(
            data.chunks(dim),
            keep.iter().copied(),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;
        let score = encoded.score_point(&encoded.encode_query(&[3.0; 4]), 0);
        assert!((score - 4.0 * 3.0 * 0.5).abs() < 1e-3, "{score}");
        Ok(())
    }

    /// Ported from qdrant `lib/quantization/tests/integration/test_simple.rs`
    /// (qdrant#9518). L2 used to add `actual_dim * offset^2` to every score, so
    /// translating all vectors and the query by 1000 changed the distances.
    #[test]
    fn test_scalar_quantized_distance_scores_are_translation_invariant() {
        for (distance_type, invert) in [
            (DistanceType::L1, false),
            (DistanceType::L1, true),
            (DistanceType::L2, false),
            (DistanceType::L2, true),
        ] {
            let (vector_data, query) = deterministic_affine_vectors();
            let (shifted_vector_data, shifted_query) =
                map_affine(&vector_data, &query, 1.0, 1000.0);

            let base_scores =
                scalar_quantized_scores_for(distance_type, invert, &vector_data, &query);
            let shifted_scores = scalar_quantized_scores_for(
                distance_type,
                invert,
                &shifted_vector_data,
                &shifted_query,
            );

            assert_scores_match_transform(&base_scores, &shifted_scores, 1.0, 0.25);
        }
    }

    #[test]
    fn test_scalar_quantized_scores_follow_positive_scaling() {
        for (distance_type, invert, expected_scale) in [
            (DistanceType::Dot, false, 6.25),
            (DistanceType::Dot, true, 6.25),
            (DistanceType::L1, false, 2.5),
            (DistanceType::L1, true, 2.5),
            (DistanceType::L2, false, 6.25),
            (DistanceType::L2, true, 6.25),
        ] {
            let scale = 2.5;
            let (vector_data, query) = deterministic_affine_vectors();
            let (scaled_vector_data, scaled_query) = map_affine(&vector_data, &query, scale, 0.0);

            let base_scores =
                scalar_quantized_scores_for(distance_type, invert, &vector_data, &query);
            let scaled_scores = scalar_quantized_scores_for(
                distance_type,
                invert,
                &scaled_vector_data,
                &scaled_query,
            );

            assert_scores_match_transform(&base_scores, &scaled_scores, expected_scale, 1.0);
        }
    }

    /// The dotprod kernels give the exact integers of the scalar dot product and
    /// L1 distance, for every length that is a multiple of `ALIGNMENT`, with
    /// codes up to 127.
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    #[test]
    fn test_score_neon_dotprod() {
        if !std::arch::is_aarch64_feature_detected!("dotprod") {
            return;
        }
        for dim in (ALIGNMENT..=320).step_by(ALIGNMENT) {
            let q: Vec<u8> = (0..dim).map(|i| (i * 37 % 128) as u8).collect();
            let v: Vec<u8> = (0..dim).map(|i| 127 - (i * 11 % 128) as u8).collect();
            let (q, v) = (q.as_ptr(), v.as_ptr());
            let dot = unsafe { impl_score_dot_neon_dotprod(q, v, dim as u32) };
            assert_eq!(dot, impl_score_dot(q, v, dim) as f32, "dot, dim {dim}");
            let l1 = unsafe { impl_score_l1_neon_dotprod(q, v, dim as u32) };
            assert_eq!(l1, impl_score_l1(q, v, dim) as f32, "l1, dim {dim}");
        }
    }

    /// Codes in `64..=127` from an LCG, high enough that 4,096-dimensional dot
    /// products exceed 2^24.
    #[cfg(any(
        target_arch = "x86_64",
        all(target_arch = "aarch64", target_feature = "neon")
    ))]
    fn high_codes(dim: usize, seed: u64) -> Vec<u8> {
        let mut x = seed;
        (0..dim)
            .map(|_| {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                64 + (x >> 58) as u8
            })
            .collect()
    }

    /// The kernel chosen for every distance and dimension scores exactly like
    /// the kernel main uses on this CPU (AVX2 on x86, NEON on arm), including
    /// dot products above 2^24, where AVX2 rounds its f32 partial sums.
    #[cfg(any(
        target_arch = "x86_64",
        all(target_arch = "aarch64", target_feature = "neon")
    ))]
    #[test]
    fn test_score_kernel_matches_main() {
        #[cfg(target_arch = "x86_64")]
        {
            if !(is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma")) {
                return;
            }
        }
        #[cfg(target_arch = "x86_64")]
        let (main_dot, main_l1): (ScoreKernel, ScoreKernel) =
            (impl_score_dot_avx, impl_score_l1_avx);
        #[cfg(target_arch = "aarch64")]
        let (main_dot, main_l1): (ScoreKernel, ScoreKernel) =
            (impl_score_dot_neon, impl_score_l1_neon);
        let main_kernel = |distance_type| match distance_type {
            DistanceType::Dot | DistanceType::L2 => main_dot,
            DistanceType::L1 => main_l1,
        };
        let mut rounded = 0;
        for dim in [16, 1024, 1040, 1056, 1536, 4080, 4096] {
            let mut cases = vec![
                (vec![127u8; dim], vec![127u8; dim]),
                (vec![0; dim], vec![127; dim]),
            ];
            cases.extend((1..40).map(|seed| (high_codes(dim, seed), high_codes(dim, seed + 1000))));
            for (q, v) in &cases {
                let (q, v) = (q.as_ptr(), v.as_ptr());
                for distance_type in [DistanceType::Dot, DistanceType::L1, DistanceType::L2] {
                    let kernel = select_score_kernel(distance_type, dim).unwrap();
                    let expected = unsafe { main_kernel(distance_type)(q, v, dim as u32) };
                    let score = unsafe { kernel(q, v, dim as u32) };
                    assert_eq!(score, expected, "{distance_type:?}, dim {dim}");
                }
                let dot = unsafe { main_dot(q, v, dim as u32) };
                rounded += usize::from(dot != impl_score_dot(q, v, dim) as f32);
            }
        }
        // The cases include sums that AVX2 rounds (arm sums exactly).
        if cfg!(target_arch = "x86_64") {
            assert!(rounded > 0);
        } else {
            assert_eq!(rounded, 0);
        }
    }

    /// The VNNI kernels give the exact integer of the scalar dot product, for
    /// every length that is a multiple of `ALIGNMENT`, with codes up to 127.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_score_dot_vnni() {
        let avx512 = is_x86_feature_detected!("avx512vnni") && is_x86_feature_detected!("avx512bw");
        let avx = is_x86_feature_detected!("avxvnni") && is_x86_feature_detected!("avx2");
        for dim in (ALIGNMENT..=320).step_by(ALIGNMENT) {
            let q: Vec<u8> = (0..dim).map(|i| (i * 37 % 128) as u8).collect();
            let v: Vec<u8> = (0..dim).map(|i| 127 - (i * 11 % 128) as u8).collect();
            let expected = impl_score_dot(q.as_ptr(), v.as_ptr(), dim) as f32;
            if avx512 {
                let score =
                    unsafe { impl_score_dot_avx512_vnni(q.as_ptr(), v.as_ptr(), dim as u32) };
                assert_eq!(score, expected, "avx512 vnni, dim {dim}");
            }
            if avx {
                let score = unsafe { impl_score_dot_avx_vnni(q.as_ptr(), v.as_ptr(), dim as u32) };
                assert_eq!(score, expected, "avx vnni, dim {dim}");
            }
        }
    }
}
