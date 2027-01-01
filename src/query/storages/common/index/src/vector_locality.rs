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
    /// Train once on a bounded prefix sample. Rows are indices into a working copy;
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
pub(crate) fn prepare_point(point: &mut [f32], distance: VectorDistanceType) -> bool {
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
pub(crate) fn normalize_cosine(point: &mut [f32]) {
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
}
