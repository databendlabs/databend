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

//! `bitmap::expand` and `bitmap::compress` against the bit-by-bit loops they replace, on a
//! block of 131,072 rows where `outer` selects a random 10%, 50% or 90% of the rows.

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::compress;
use databend_common_column::bitmap::expand;
use divan::Bencher;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;

const ROWS: usize = 131_072;
const DENSITIES: [f64; 3] = [0.1, 0.5, 0.9];

fn main() {
    divan::main();
}

fn random_bitmap(rng: &mut StdRng, len: usize, density: f64) -> Bitmap {
    (0..len).map(|_| rng.gen_bool(density)).collect()
}

/// `outer` with `density` set rows, and a half-set bitmap of a bit per set row of `outer`.
fn outer_and_inner(density: f64) -> (Bitmap, Bitmap) {
    let mut rng = StdRng::seed_from_u64(7);
    let outer = random_bitmap(&mut rng, ROWS, density);
    let inner = random_bitmap(&mut rng, outer.true_count(), 0.5);
    (outer, inner)
}

fn expand_bit_by_bit(outer: &Bitmap, inner: &Bitmap) -> Bitmap {
    let mut inner = inner.iter();
    outer
        .iter()
        .map(|set| set && inner.next().unwrap())
        .collect()
}

fn compress_bit_by_bit(outer: &Bitmap, bitmap: &Bitmap) -> Bitmap {
    outer
        .iter()
        .zip(bitmap.iter())
        .filter_map(|(set, bit)| set.then_some(bit))
        .collect()
}

#[divan::bench(args = DENSITIES)]
fn expand_words(bencher: Bencher, density: f64) {
    let (outer, inner) = outer_and_inner(density);
    bencher.bench(|| expand(divan::black_box(&outer), divan::black_box(&inner)));
}

#[divan::bench(args = DENSITIES)]
fn expand_bits(bencher: Bencher, density: f64) {
    let (outer, inner) = outer_and_inner(density);
    bencher.bench(|| expand_bit_by_bit(divan::black_box(&outer), divan::black_box(&inner)));
}

#[divan::bench(args = DENSITIES)]
fn compress_words(bencher: Bencher, density: f64) {
    let (outer, inner) = outer_and_inner(density);
    let bitmap = expand(&outer, &inner);
    bencher.bench(|| compress(divan::black_box(&outer), divan::black_box(&bitmap)));
}

#[divan::bench(args = DENSITIES)]
fn compress_bits(bencher: Bencher, density: f64) {
    let (outer, inner) = outer_and_inner(density);
    let bitmap = expand(&outer, &inner);
    bencher.bench(|| compress_bit_by_bit(divan::black_box(&outer), divan::black_box(&bitmap)));
}
