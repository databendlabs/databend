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

//! Immutable hierarchical layout model. All batches sorted together must use the
//! same model: independently trained leaf ordinals are not comparable.

use std::sync::Arc;
use std::sync::OnceLock;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::types::F32;
use databend_storages_common_table_meta::meta::VectorDistanceType;

use crate::vector::VectorDistanceKernel;

const TRAINING_ROWS_PER_SPLIT: usize = 128;
const TRAINING_ITERATIONS: usize = 6;
const MIN_LEAF_SAMPLES: usize = 4;
const MAX_LEAVES: usize = 4096;
const MAX_DEPTH: usize = 24;

/// All null/non-finite/undefined-cosine values sort after the model's valid leaves.
pub const INVALID_VECTOR_LAYOUT_KEY: u64 = u64::MAX;

/// Version, distance, dimension, leaf count and node count of `to_bytes`.
const MODEL_HEADER_BYTES: usize = 1 + 1 + 4 + 4 + 4;
const MODEL_FORMAT_VERSION: u8 = 1;

fn distance_code(distance: VectorDistanceType) -> u8 {
    match distance {
        VectorDistanceType::L1 => 0,
        VectorDistanceType::L2 => 1,
        VectorDistanceType::Dot => 2,
    }
}

fn distance_from_code(code: u8) -> Option<VectorDistanceType> {
    match code {
        0 => Some(VectorDistanceType::L1),
        1 => Some(VectorDistanceType::L2),
        2 => Some(VectorDistanceType::Dot),
        _ => None,
    }
}

struct ModelReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl ModelReader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        let bytes = self
            .bytes
            .get(self.offset..self.offset + N)
            .ok_or_else(|| ErrorCode::InvalidClusterKeys("Truncated vector layout model"))?;
        self.offset += N;
        Ok(bytes.try_into().unwrap())
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        self.take::<4>().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64> {
        self.take::<8>().map(u64::from_le_bytes)
    }
}

/// A [`VectorLayoutModel`] as the bytes of `to_bytes`, carried by a recluster plan
/// to every node that runs its tasks. Serialized as base64, which keeps the JSON of
/// a distributed plan near the size of the model.
///
/// The model is decoded once, by the first task of a node that needs it, and shared
/// by the clones of the plan the other tasks build from.
#[derive(Clone)]
pub struct EncodedVectorLayoutModel {
    bytes: Arc<Vec<u8>>,
    decoded: Arc<OnceLock<Arc<VectorLayoutModel>>>,
}

impl EncodedVectorLayoutModel {
    pub fn new(bytes: Arc<Vec<u8>>) -> Self {
        Self {
            bytes,
            decoded: Arc::default(),
        }
    }

    pub fn encode(model: &VectorLayoutModel) -> Self {
        Self::new(Arc::new(model.to_bytes()))
    }

    pub fn bytes(&self) -> &Arc<Vec<u8>> {
        &self.bytes
    }

    /// The model, decoded on the first call. Concurrent first calls may each decode
    /// it; one of them is kept.
    pub fn decode(&self) -> Result<Arc<VectorLayoutModel>> {
        if let Some(model) = self.decoded.get() {
            return Ok(model.clone());
        }
        let model = Arc::new(VectorLayoutModel::from_bytes(&self.bytes)?);
        Ok(self.decoded.get_or_init(|| model).clone())
    }
}

impl std::fmt::Debug for EncodedVectorLayoutModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedVectorLayoutModel")
            .field("bytes", &self.bytes.len())
            .field("decoded", &self.decoded.get().is_some())
            .finish()
    }
}

impl serde::Serialize for EncodedVectorLayoutModel {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&BASE64_STANDARD.encode(self.bytes.as_slice()))
    }
}

impl<'de> serde::Deserialize<'de> for EncodedVectorLayoutModel {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        BASE64_STANDARD
            .decode(text)
            .map(|bytes| Self::new(Arc::new(bytes)))
            .map_err(serde::de::Error::custom)
    }
}

/// Whether a vector gets a model leaf: finite, and nonzero for cosine (`Dot`).
/// Other vectors get `INVALID_VECTOR_LAYOUT_KEY` and are not used for training.
pub fn is_layout_point(point: &[f32], distance: VectorDistanceType) -> bool {
    point.iter().all(|value| value.is_finite())
        && (distance != VectorDistanceType::Dot || point.iter().any(|value| *value != 0.0))
}

/// Calls `f` with each row of a `Vector(Float32)` column of `dimension` (`None`
/// for NULL rows) until it returns `false`.
pub fn for_each_vector_row(
    column: &Column,
    dimension: usize,
    mut f: impl FnMut(Option<&[F32]>) -> bool,
) -> Result<()> {
    let validity = column.as_nullable().map(|column| column.validity());
    let inner = column.clone().remove_nullable();
    let (values, column_dimension) = inner
        .as_vector()
        .and_then(|vector| vector.as_float32())
        .ok_or_else(|| ErrorCode::InvalidClusterKeys("Vector layout requires Vector(Float32)"))?;
    if dimension == 0 || *column_dimension != dimension || values.len() % dimension != 0 {
        return Err(ErrorCode::InvalidClusterKeys(
            "Vector layout column dimension mismatch",
        ));
    }
    for (row, point) in values.chunks_exact(dimension).enumerate() {
        let valid = validity.is_none_or(|bitmap| bitmap.get_bit(row));
        if !f(valid.then_some(point)) {
            break;
        }
    }
    Ok(())
}

pub struct VectorLayoutModel {
    dimension: usize,
    distance: VectorDistanceType,
    kernel: VectorDistanceKernel,
    nodes: Vec<LayoutNode>,
    leaf_count: usize,
}

enum LayoutNode {
    Leaf(u64),
    Split {
        centers: Vec<f32>,
        threshold: f64,
        left: usize,
        right: usize,
    },
}

impl VectorLayoutModel {
    /// Train once on a bounded sample. Rows are indices into a working copy;
    /// only those training indices are partitioned, never the complete input records.
    pub fn train(
        mut samples: Vec<f32>,
        dimension: usize,
        distance: VectorDistanceType,
        leaf_budget: usize,
    ) -> Result<Self> {
        if dimension == 0 || samples.len() % dimension != 0 {
            return Err(ErrorCode::InvalidClusterKeys(
                "Invalid vector layout training dimension",
            ));
        }
        let count = samples.len() / dimension;
        if count > u32::MAX as usize {
            return Err(ErrorCode::BadArguments(
                "Too many vector layout training rows",
            ));
        }
        let mut rows = Vec::with_capacity(count);
        for (row, point) in samples.chunks_exact_mut(dimension).enumerate() {
            if prepare_point(point, distance) {
                rows.push(row as u32);
            }
        }
        let mut model = Self {
            dimension,
            distance,
            kernel: VectorDistanceKernel::new(dimension),
            nodes: Vec::new(),
            leaf_count: 0,
        };
        let mut margins = vec![0.0; count];
        model.train_node(
            &samples,
            &mut rows,
            &mut margins,
            leaf_budget.clamp(1, MAX_LEAVES),
            0,
        );
        Ok(model)
    }

    pub fn leaf_count(&self) -> usize {
        self.leaf_count
    }

    pub fn dimension(&self) -> usize {
        self.dimension
    }

    pub fn distance_type(&self) -> VectorDistanceType {
        self.distance
    }

    /// The model as bytes, so that every task of a recluster, on any node, assigns
    /// the same keys; see [`Self::from_bytes`].
    pub fn to_bytes(&self) -> Vec<u8> {
        let split_bytes = 1 + 8 + 4 + 4 + 2 * self.dimension * 4;
        let mut out = Vec::with_capacity(MODEL_HEADER_BYTES + self.nodes.len() * split_bytes);
        out.push(MODEL_FORMAT_VERSION);
        out.push(distance_code(self.distance));
        out.extend_from_slice(&(self.dimension as u32).to_le_bytes());
        out.extend_from_slice(&(self.leaf_count as u32).to_le_bytes());
        out.extend_from_slice(&(self.nodes.len() as u32).to_le_bytes());
        for node in &self.nodes {
            match node {
                LayoutNode::Leaf(ordinal) => {
                    out.push(0);
                    out.extend_from_slice(&ordinal.to_le_bytes());
                }
                LayoutNode::Split {
                    centers,
                    threshold,
                    left,
                    right,
                } => {
                    out.push(1);
                    out.extend_from_slice(&threshold.to_le_bytes());
                    out.extend_from_slice(&(*left as u32).to_le_bytes());
                    out.extend_from_slice(&(*right as u32).to_le_bytes());
                    for value in centers {
                        out.extend_from_slice(&value.to_le_bytes());
                    }
                }
            }
        }
        out
    }

    /// The model of [`Self::to_bytes`]. Rejects bytes that do not make a tree whose
    /// splits point to later nodes and whose leaves are numbered below the leaf count.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let invalid = || ErrorCode::InvalidClusterKeys("Invalid vector layout model");
        let mut reader = ModelReader { bytes, offset: 0 };
        if reader.u8()? != MODEL_FORMAT_VERSION {
            return Err(ErrorCode::InvalidClusterKeys(
                "Unsupported vector layout model version",
            ));
        }
        let distance = distance_from_code(reader.u8()?).ok_or_else(invalid)?;
        let dimension = reader.u32()? as usize;
        let leaf_count = reader.u32()? as usize;
        let node_count = reader.u32()? as usize;
        if dimension == 0 || node_count == 0 || leaf_count == 0 || leaf_count > node_count {
            return Err(invalid());
        }
        let mut nodes = Vec::with_capacity(node_count.min(bytes.len()));
        for node in 0..node_count {
            nodes.push(match reader.u8()? {
                0 => {
                    let ordinal = reader.u64()?;
                    if ordinal >= leaf_count as u64 {
                        return Err(invalid());
                    }
                    LayoutNode::Leaf(ordinal)
                }
                1 => {
                    let threshold = f64::from_le_bytes(reader.take::<8>()?);
                    let left = reader.u32()? as usize;
                    let right = reader.u32()? as usize;
                    if left <= node || right <= node || left >= node_count || right >= node_count {
                        return Err(invalid());
                    }
                    let centers = (0..2 * dimension)
                        .map(|_| reader.take::<4>().map(f32::from_le_bytes))
                        .collect::<Result<Vec<_>>>()?;
                    LayoutNode::Split {
                        centers,
                        threshold,
                        left,
                        right,
                    }
                }
                _ => return Err(invalid()),
            });
        }
        if reader.offset != bytes.len() {
            return Err(invalid());
        }
        Ok(Self {
            dimension,
            distance,
            kernel: VectorDistanceKernel::new(dimension),
            nodes,
            leaf_count,
        })
    }

    /// Identical vectors always get identical keys, regardless of input batch or
    /// row number. Keys are DFS leaf ordinals, not batch-local cluster ids/radii.
    pub fn layout_keys(&self, column: &Column) -> Result<Vec<u64>> {
        let mut point = vec![0.0; self.dimension];
        let mut keys = Vec::with_capacity(column.len());
        for_each_vector_row(column, self.dimension, |row| {
            keys.push(match row {
                Some(values) => {
                    for (out, value) in point.iter_mut().zip(values) {
                        *out = value.0;
                    }
                    if prepare_point(&mut point, self.distance) {
                        self.leaf(&point)
                    } else {
                        INVALID_VECTOR_LAYOUT_KEY
                    }
                }
                None => INVALID_VECTOR_LAYOUT_KEY,
            });
            true
        })?;
        Ok(keys)
    }

    fn leaf(&self, point: &[f32]) -> u64 {
        let mut node = 0;
        loop {
            match &self.nodes[node] {
                LayoutNode::Leaf(ordinal) => return *ordinal,
                LayoutNode::Split {
                    centers,
                    threshold,
                    left,
                    right,
                } => {
                    node = if self.margin(point, centers) < *threshold {
                        *left
                    } else {
                        *right
                    };
                }
            }
        }
    }

    fn distance(&self, left: &[f32], right: &[f32]) -> f32 {
        match self.distance {
            VectorDistanceType::Dot => 1.0 - self.kernel.dot(left, right),
            VectorDistanceType::L1 => self.kernel.l1(left, right),
            VectorDistanceType::L2 => self.kernel.l2_squared(left, right),
        }
    }

    fn margin(&self, point: &[f32], centers: &[f32]) -> f64 {
        let margin = self.distance(point, &centers[..self.dimension]) as f64
            - self.distance(point, &centers[self.dimension..]) as f64;
        if margin.is_finite() { margin } else { 0.0 }
    }

    fn train_node(
        &mut self,
        data: &[f32],
        rows: &mut [u32],
        margins: &mut [f64],
        budget: usize,
        depth: usize,
    ) -> usize {
        let node = self.nodes.len();
        self.nodes.push(LayoutNode::Leaf(0));
        if budget > 1 && rows.len() > MIN_LEAF_SAMPLES && depth < MAX_DEPTH {
            let centers = self.train_centers(data, rows);
            for &row in rows.iter() {
                margins[row as usize] = self.margin(point(data, self.dimension, row), &centers);
            }
            rows.sort_unstable_by(|a, b| {
                margins[*a as usize]
                    .total_cmp(&margins[*b as usize])
                    .then_with(|| a.cmp(b))
            });
            let desired = rows.len() / 2;
            let pivot = margins[rows[desired] as usize];
            let lower = rows.partition_point(|row| margins[*row as usize] < pivot);
            let upper = rows.partition_point(|row| margins[*row as usize] <= pivot);
            // Do not split equal-margin training rows using their row ids: a future
            // vector has no training id and must follow the same threshold rule.
            let cut = [lower, upper]
                .into_iter()
                .filter(|cut| *cut > 0 && *cut < rows.len())
                .min_by_key(|cut| cut.abs_diff(desired));
            if let Some(cut) = cut {
                let threshold = margins[rows[cut] as usize];
                let left_budget = (budget * cut / rows.len()).clamp(1, budget - 1);
                let (left_rows, right_rows) = rows.split_at_mut(cut);
                let left = self.train_node(data, left_rows, margins, left_budget, depth + 1);
                let right =
                    self.train_node(data, right_rows, margins, budget - left_budget, depth + 1);
                self.nodes[node] = LayoutNode::Split {
                    centers,
                    threshold,
                    left,
                    right,
                };
                return node;
            }
        }
        self.nodes[node] = LayoutNode::Leaf(self.leaf_count as u64);
        self.leaf_count += 1;
        node
    }

    fn train_centers(&self, data: &[f32], rows: &[u32]) -> Vec<f32> {
        let count = rows.len().min(TRAINING_ROWS_PER_SPLIT);
        let sample: Vec<_> = (0..count)
            .map(|i| rows[i * (rows.len() / count) + i.min(rows.len() % count)])
            .collect();
        let farthest = |center: &[f32]| {
            sample
                .iter()
                .copied()
                .max_by(|left, right| {
                    self.distance(point(data, self.dimension, *left), center)
                        .total_cmp(&self.distance(point(data, self.dimension, *right), center))
                        .then_with(|| right.cmp(left))
                })
                .unwrap()
        };
        let first = farthest(point(data, self.dimension, sample[0]));
        let second = farthest(point(data, self.dimension, first));
        let mut centers = Vec::with_capacity(2 * self.dimension);
        centers.extend_from_slice(point(data, self.dimension, first));
        centers.extend_from_slice(point(data, self.dimension, second));
        let mut sums = vec![0.0f64; 2 * self.dimension];
        for _ in 0..TRAINING_ITERATIONS {
            sums.fill(0.0);
            let mut counts = [0usize; 2];
            for &row in &sample {
                let p = point(data, self.dimension, row);
                let cluster = usize::from(self.margin(p, &centers) > 0.0);
                counts[cluster] += 1;
                for (sum, value) in sums[cluster * self.dimension..(cluster + 1) * self.dimension]
                    .iter_mut()
                    .zip(p)
                {
                    *sum += f64::from(*value);
                }
            }
            for (cluster, count) in counts.into_iter().enumerate() {
                if count == 0 {
                    continue;
                }
                let center = &mut centers[cluster * self.dimension..(cluster + 1) * self.dimension];
                for (out, sum) in center
                    .iter_mut()
                    .zip(&sums[cluster * self.dimension..(cluster + 1) * self.dimension])
                {
                    *out = (*sum / count as f64) as f32;
                }
                if self.distance == VectorDistanceType::Dot {
                    normalize_cosine(center);
                }
            }
        }
        centers
    }
}

fn point(data: &[f32], dimension: usize, row: u32) -> &[f32] {
    &data[row as usize * dimension..(row as usize + 1) * dimension]
}

/// Normalizes a cosine point in place; returns whether it gets a model leaf.
fn prepare_point(point: &mut [f32], distance: VectorDistanceType) -> bool {
    if !is_layout_point(point, distance) {
        return false;
    }
    if distance == VectorDistanceType::Dot {
        normalize_cosine(point);
    }
    true
}

/// Leaves a zero vector (e.g. the mean of opposite centers) unchanged. Finite f32
/// values cannot overflow the f64 norm.
fn normalize_cosine(point: &mut [f32]) {
    let norm = point
        .iter()
        .map(|v| f64::from(*v).powi(2))
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 {
        return;
    }
    for value in point {
        *value = (f64::from(*value) / norm) as f32;
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::F32;
    use databend_common_expression::types::VectorColumn;

    use super::*;

    fn column(data: Vec<f32>, dim: usize) -> Column {
        Column::Vector(VectorColumn::Float32((
            data.into_iter().map(F32::from).collect::<Vec<_>>().into(),
            dim,
        )))
    }

    #[test]
    fn keys_have_the_same_meaning_in_every_batch() -> Result<()> {
        let data: Vec<_> = (0..64)
            .flat_map(|i| match i % 4 {
                0 => [1.0, 0.0],
                1 => [0.0, 1.0],
                2 => [-1.0, 0.0],
                _ => [0.0, -1.0],
            })
            .collect();
        for distance in [
            VectorDistanceType::Dot,
            VectorDistanceType::L1,
            VectorDistanceType::L2,
        ] {
            let model = VectorLayoutModel::train(data.clone(), 2, distance, 16)?;
            let a = model.layout_keys(&column(vec![1.0, 0.0, -1.0, 0.0], 2))?;
            let b = model.layout_keys(&column(vec![-1.0, 0.0, 1.0, 0.0], 2))?;
            assert_eq!(a, vec![b[1], b[0]]);
            assert_ne!(a[0], a[1]);
            let repeated = VectorLayoutModel::train(data.clone(), 2, distance, 16)?;
            assert_eq!(
                a,
                repeated.layout_keys(&column(vec![1.0, 0.0, -1.0, 0.0], 2))?
            );
        }
        Ok(())
    }

    #[test]
    fn degenerate_models_and_invalid_values_do_not_drop_rows() -> Result<()> {
        for samples in [vec![], vec![1.0, 0.0], [1.0, 0.0].repeat(16)] {
            let model = VectorLayoutModel::train(samples, 2, VectorDistanceType::Dot, 4096)?;
            assert_eq!(model.leaf_count(), 1);
            let col = column(vec![1.0, 0.0, 0.0, 0.0, f32::NAN, 1.0], 2);
            assert_eq!(model.layout_keys(&col)?, vec![
                0,
                INVALID_VECTOR_LAYOUT_KEY,
                INVALID_VECTOR_LAYOUT_KEY
            ]);
            let col = col.wrap_nullable(Some(vec![false, true, true].into_iter().collect()));
            assert_eq!(model.layout_keys(&col)?[0], INVALID_VECTOR_LAYOUT_KEY);
            assert!(model.layout_keys(&column(vec![1.0, 0.0, 0.0], 3)).is_err());
        }
        Ok(())
    }

    /// A model read back from its bytes, also through the JSON of a plan, assigns the
    /// same keys; bytes that are not a model are rejected.
    #[test]
    fn model_bytes_round_trip() -> Result<()> {
        let data: Vec<_> = (0..256)
            .flat_map(|i| {
                let angle = i as f32 * 0.1;
                [angle.cos(), angle.sin(), (i % 7) as f32]
            })
            .collect();
        let probe = column(data[..60].to_vec(), 3);
        for distance in [
            VectorDistanceType::Dot,
            VectorDistanceType::L1,
            VectorDistanceType::L2,
        ] {
            let model = VectorLayoutModel::train(data.clone(), 3, distance, 32)?;
            assert!(model.leaf_count() > 1);
            let encoded = EncodedVectorLayoutModel::encode(&model);
            let json = serde_json::to_string(&encoded).unwrap();
            let decoded: EncodedVectorLayoutModel = serde_json::from_str(&json).unwrap();
            let restored = decoded.decode()?;
            // Decoded once: clones share the model.
            assert!(Arc::ptr_eq(&restored, &decoded.clone().decode()?));
            assert_eq!(restored.dimension(), 3);
            assert_eq!(restored.distance_type(), distance);
            assert_eq!(restored.leaf_count(), model.leaf_count());
            assert_eq!(restored.layout_keys(&probe)?, model.layout_keys(&probe)?);

            let bytes = model.to_bytes();
            assert!(VectorLayoutModel::from_bytes(&bytes[..bytes.len() - 1]).is_err());
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(VectorLayoutModel::from_bytes(&trailing).is_err());
            let mut version = bytes.clone();
            version[0] = 0;
            assert!(VectorLayoutModel::from_bytes(&version).is_err());
        }
        Ok(())
    }
}
