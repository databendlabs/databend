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

use std::env;

fn main() {
    println!("cargo:rerun-if-changed=cpp");

    let target_arch = env::var("CARGO_CFG_TARGET_ARCH")
        .expect("CARGO_CFG_TARGET_ARCH env-var is not defined or is not UTF-8");
    let target_feature = env::var("CARGO_CFG_TARGET_FEATURE")
        .expect("CARGO_CFG_TARGET_FEATURE env-var is not defined or is not UTF-8");

    if target_arch == "x86_64" {
        let mut sse_builder = cc::Build::new();
        sse_builder.file("cpp/sse.c");
        if !sse_builder.get_compiler().is_like_msvc() {
            sse_builder.flag("-msse4.1");
            sse_builder.flag("-O3");
        }
        sse_builder.compile("simd_utils_sse");

        let mut avx2_builder = cc::Build::new();
        avx2_builder.file("cpp/avx2.c");
        if avx2_builder.get_compiler().is_like_msvc() {
            avx2_builder.flag("/arch:AVX2");
        } else {
            avx2_builder.flag("-mavx2");
            avx2_builder.flag("-mfma");
            avx2_builder.flag("-O3");
        }
        avx2_builder.compile("simd_utils_avx2");
    } else if target_arch == "aarch64" && target_feature.split(',').any(|feat| feat == "neon") {
        let mut neon_builder = cc::Build::new();
        neon_builder.file("cpp/neon.c");
        if !neon_builder.get_compiler().is_like_msvc() {
            neon_builder.flag("-O3");
        }
        neon_builder.compile("simd_utils_neon");
    }
}
