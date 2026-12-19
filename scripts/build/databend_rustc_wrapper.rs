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

//! Production Selective-ThinLTO & Tiered Release compiler driver (`RUSTC_WRAPPER`) for Databend.
//!
//! Architecture:
//! 1. Standard Rust/LLVM semantics only: uses zero unstable `-Z` codegen flags and zero binary patching.
//! 2. Zero SQL runtime regression via static hot-path isolation across Databend's 5 CPU-bound subsystems
//!    (identified by `Event::Sync` / `Processor::process` operators, `#[inline]`/SIMD/`unsafe` density,
//!    and direct per-row dependency closure):
//!    - Memory, Column (`BinView`), Arena (`bumpalo`), and HashTable primitives
//!    - Vectorized expression evaluator & all scalar/aggregate function kernels (numeric, decimal,
//!      string/regex, datetime/tz, Variant/JSONB, geo, hash/HLL)
//!    - Synchronous pipeline execution operators (HashJoin, HashGroupBy, LoserTree Sort/TopN, Exchange)
//!    - Columnar decode/encode & block compression (Fuse, Parquet, ORC, Stage, Arrow, ZSTD/LZ4/deflate)
//!    - Indexing & pruning kernels (Xor8 Bloom, Tantivy inverted index, Roaring bitmap, Vector index)
//!    All crates in these 5 hot subsystems compile at `-C opt-level=3 -C linker-plugin-lto` with
//!    `codegen-units=1` on all hot kernel crates (including `expression` and `functions`, matching
//!    `Cargo.toml`, with `codegen-units=4` only on the `databend-query`/`databend-binaries` service
//!    entrypoints), preserving full single-module intra-crate and cross-crate LLVM ThinLTO inlining.
//! 3. Fast CI / Release / Sandbox builds & full `sccache` hit rate:
//!    - Compiles the ~700+ non-hot crates (SQL parser/AST, planner, metadata/Raft, cloud/catalog SDKs,
//!      embedded WASM/JS/Lua UDF runtimes, RPC/HTTP servers, telemetry) directly to pure native ELF
//!      `.rlib` archives (`-C opt-level=s -C lto=off -C embed-bitcode=no`) across 16-32 CGUs, making
//!      their native machine code 100% cacheable by `sccache` with zero link-time LTO cost.
//!    - Preserves `debuginfo=line-tables-only` on all `databend_*` crates while setting `debuginfo=0` on
//!      external crates and compressing DWARF sections (`-Wl,--compress-debug-sections=zlib`).
//!    - Supports `DATABEND_FAST_NO_LTO=1` in development sandboxes to emit native `-O3` ELF objects for
//!      hot crates as well and link via `mold` in seconds.

use std::env;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

/// Returns true for crates belonging to Databend's 5 per-row / per-column / per-page CPU hot paths
/// and their direct compute leaf dependencies. All crates here participate in `-O3` + LLVM ThinLTO.
fn is_hot_lto_engine_crate(name: &str) -> bool {
    const EXACT_OR_PREFIX: &[&str] = &[
        // 1. Memory, Column (`BinView`), Arena & HashTable primitives
        "databend_common_base",
        "databend_common_column",
        "databend_common_hashtable",
        "databend_common_datavalues",
        "databend_common_vector",
        "bumpalo",
        "bytes",
        "bytemuck",
        "zerocopy",
        "foreign_vec",
        "smallvec",
        "tikv_jemalloc_sys",
        // 2. Vectorized expression evaluator & all scalar/aggregate SQL function kernels
        "databend_common_expression",
        "databend_common_functions",
        "databend_functions_",
        "databend_common_timezone",
        // Numeric, decimal, float, vector & fast number parsing/formatting
        "argminmax",
        "strength_reduce",
        "ethnum",
        "rust_decimal",
        "half",
        "ordered_float",
        "ndarray",
        "libm",
        "fast_float2",
        "lexical_",
        "ryu",
        "itoa",
        "zmij",
        // Semi-structured Variant / JSONB / JSON / jq kernels
        "jsonb",
        "cbordata",
        "sonic_rs",
        "sonic_simd",
        "serde_json",
        "jaq_core",
        "jaq_json",
        "jaq_std",
        // String, UTF-8, Regex, LIKE, base64 & hex kernels
        "simdutf8",
        "memchr",
        "bstr",
        "aho_corasick",
        "regex",
        "regex_automata",
        "regex_syntax",
        "encoding_rs",
        "unicode_segmentation",
        "unicase",
        "base64",
        "base64_simd",
        "vsimd",
        "hex",
        // Hashing, HyperLogLog, checksum & digest SQL scalar/aggregate kernels
        "ahash",
        "foldhash",
        "xxhash_rust",
        "twox_hash",
        "naive_cityhash",
        "rustc_hash",
        "siphasher",
        "hashbrown",
        "simple_hll",
        "crc32fast",
        "crc32c",
        "blake3",
        "sha1",
        "sha2",
        "md5",
        "md_5",
        "uuid",
        // DateTime, timezone & geospatial SQL kernels
        "chrono",
        "chrono_tz",
        "jiff",
        "dtparse",
        "geo",
        "geo_types",
        "geo_index",
        "geohash",
        "geozero",
        "h3o",
        "proj4rs",
        "wkt",
        // 3. Synchronous pipeline operators (HashJoin, HashGroupBy, LoserTree Sort/TopN, Exchange)
        "databend_query",
        "databend_binaries",
        "databend_common_pipeline",
        "databend_common_pipeline_transforms",
        // 4. Columnar decode/encode, formats & block compression (Fuse, Parquet, ORC, Stage, Arrow)
        "databend_common_storages_fuse",
        "databend_common_storages_parquet",
        "databend_common_storages_orc",
        "databend_common_storages_stage",
        "databend_storages_common_blocks",
        "databend_storages_common_parquet",
        "databend_common_formats",
        "databend_common_io",
        "databend_common_compress",
        "arrow",
        "arrow_arith",
        "arrow_array",
        "arrow_buffer",
        "arrow_cast",
        "arrow_csv",
        "arrow_data",
        "arrow_ipc",
        "arrow_json",
        "arrow_ord",
        "arrow_row",
        "arrow_schema",
        "arrow_select",
        "arrow_string",
        "parquet",
        "orc_rust",
        "csv_core",
        "zstd",
        "zstd_safe",
        "zstd_sys",
        "lz4_flex",
        "flate2",
        "zlib_rs",
        "miniz_oxide",
        "snap",
        "compression_codecs",
        // 5. Indexing & pruning kernels (Xor8 Bloom, Tantivy full-text, Roaring bitmap, Histograms)
        "databend_storages_common_index",
        "databend_storages_common_pruner",
        "databend_common_statistics",
        "tantivy",
        "tantivy_",
        "lindera_tantivy",
        "bitpacking",
        "roaring",
        "xorfilter",
        "xorf",
    ];
    EXACT_OR_PREFIX
        .iter()
        .any(|prefix| name == *prefix || name.starts_with(prefix))
}

struct WrapperEnv {
    disable_selective_lto: bool,
    fast_no_lto: bool,
    target_cpu: Option<String>,
    thinlto_cache_dir: String,
    host_is_linux_gnu: bool,
    host_arch: &'static str,
    ncpus: usize,
    has_mold: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum PlannedAction {
    PassThrough {
        allow_sccache: bool,
    },
    Rewrite {
        args: Vec<String>,
        allow_sccache: bool,
        ensure_cache_dir: Option<String>,
    },
    MissingRustLld,
}

fn find_gcc_ld_in_toolchain(toolchain_root: &Path) -> Option<String> {
    let rustlib = toolchain_root.join("lib").join("rustlib");
    let entries = fs::read_dir(rustlib).ok()?;
    for entry in entries.flatten() {
        let candidate = entry.path().join("bin").join("gcc-ld");
        if candidate.join("ld.lld").exists() {
            return Some(candidate.to_string_lossy().into_owned());
        }
    }
    None
}

fn find_gcc_ld_dir(real_rustc: &str) -> Option<String> {
    // Fast path when `real_rustc` points directly into `<sysroot>/bin/rustc`.
    let rustc_path = PathBuf::from(real_rustc);
    if let Some(toolchain_root) = rustc_path.parent().and_then(Path::parent) {
        if let Some(found) = find_gcc_ld_in_toolchain(toolchain_root) {
            return Some(found);
        }
    }
    // Works when `real_rustc` is a `rustup` proxy shim (e.g. `/opt/rust/cargo/bin/rustc`)
    // as well as during cross-compilation (`--print sysroot` always returns the host toolchain root).
    let out = Command::new(real_rustc)
        .args(["--print", "sysroot"])
        .output()
        .ok()?;
    if out.status.success() {
        let sysroot = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
        if let Some(found) = find_gcc_ld_in_toolchain(&sysroot) {
            return Some(found);
        }
    }
    None
}

fn has_mold_linker() -> bool {
    Path::new("/usr/local/bin/mold").exists() || Path::new("/usr/bin/mold").exists()
}

fn emit_includes_codegen(emit_values: &[String]) -> bool {
    if emit_values.is_empty() {
        return true;
    }
    emit_values.iter().any(|item| {
        let kind = item.split('=').next().unwrap_or(item.as_str());
        matches!(kind, "link" | "obj" | "asm" | "llvm-bc" | "llvm-ir")
    })
}

fn plan_invocation<F>(
    real_rustc: &str,
    orig_args: &[String],
    env_cfg: &WrapperEnv,
    find_gcc_ld: F,
) -> PlannedAction
where
    F: FnOnce() -> Option<String>,
{
    let tool_name = Path::new(real_rustc)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    let is_driver_wrapper = tool_name.contains("clippy-driver")
        || tool_name.contains("rustdoc")
        || tool_name.contains("miri");

    let mut crate_name: Option<String> = None;
    let mut crate_types: Vec<String> = Vec::new();
    let mut emit_kinds: Vec<String> = Vec::new();
    let mut orig_opt_level: Option<String> = None;
    let mut target_triple: Option<String> = None;
    let mut has_lto_in_profile = false;
    let mut has_test_flag = false;
    let mut is_print_probe = false;

    let mut i = 0;
    while i < orig_args.len() {
        let arg = &orig_args[i];
        if arg == "--crate-name" && i + 1 < orig_args.len() {
            crate_name = Some(orig_args[i + 1].clone());
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--crate-name=") {
            crate_name = Some(val.to_string());
        } else if arg == "--crate-type" && i + 1 < orig_args.len() {
            for item in orig_args[i + 1].split(',') {
                crate_types.push(item.to_string());
            }
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--crate-type=") {
            for item in val.split(',') {
                crate_types.push(item.to_string());
            }
        } else if arg == "--emit" && i + 1 < orig_args.len() {
            for item in orig_args[i + 1].split(',') {
                emit_kinds.push(item.to_string());
            }
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--emit=") {
            for item in val.split(',') {
                emit_kinds.push(item.to_string());
            }
        } else if arg == "--target" && i + 1 < orig_args.len() {
            target_triple = Some(orig_args[i + 1].clone());
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--target=") {
            target_triple = Some(val.to_string());
        } else if arg == "--test" {
            has_test_flag = true;
        } else if arg == "-C" && i + 1 < orig_args.len() {
            let val = &orig_args[i + 1];
            record_codegen_opt(val, &mut orig_opt_level, &mut has_lto_in_profile);
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("-C") {
            if !val.is_empty() {
                record_codegen_opt(val, &mut orig_opt_level, &mut has_lto_in_profile);
            }
        } else if arg == "-vV" || arg == "--version" || arg.starts_with("--print") {
            is_print_probe = true;
        }
        i += 1;
    }

    let target_is_linux_gnu = match target_triple.as_deref() {
        Some(triple) => triple.ends_with("linux-gnu"),
        None => env_cfg.host_is_linux_gnu,
    };

    // Activate Selective ThinLTO strictly on Linux GNU optimized Release builds (where Cargo's
    // profile enables LTO). Pass `dev`, `ci`, `test`, `cargo check`, `clippy`, `macos`, and `musl`
    // straight through untouched.
    let is_release_lto_build = !env_cfg.disable_selective_lto
        && !is_print_probe
        && !is_driver_wrapper
        && emit_includes_codegen(&emit_kinds)
        && target_is_linux_gnu
        && crate_name.is_some()
        && orig_opt_level.as_deref() != Some("0")
        && has_lto_in_profile;

    if !is_release_lto_build {
        return PlannedAction::PassThrough {
            allow_sccache: !is_print_probe,
        };
    }

    let cname = crate_name.unwrap();
    let is_proc_macro = crate_types.iter().any(|t| t == "proc-macro");
    let is_build_script = cname == "build_script_build" || cname.starts_with("build_script_");
    if is_proc_macro || is_build_script {
        return PlannedAction::PassThrough {
            allow_sccache: true,
        };
    }

    let is_final_link = crate_types
        .iter()
        .any(|t| t == "bin" || t == "cdylib" || t == "dylib")
        || has_test_flag;
    let is_hot = is_hot_lto_engine_crate(&cname);

    let effective_arch = target_triple.as_deref().unwrap_or(env_cfg.host_arch);
    let is_aarch64 = effective_arch.starts_with("aarch64");
    let is_x86_64 = effective_arch.starts_with("x86_64");

    // Strip profile-global LTO / CGU / opt-level / debuginfo / linker flags managed per tier below.
    let mut args: Vec<String> = Vec::with_capacity(orig_args.len() + 24);
    let mut j = 0;
    while j < orig_args.len() {
        let arg = &orig_args[j];
        if arg == "-C" && j + 1 < orig_args.len() {
            let val = &orig_args[j + 1];
            if should_strip_opt(val) {
                j += 2;
                continue;
            }
            args.push(arg.clone());
            args.push(val.clone());
            j += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("-C") {
            if !val.is_empty() && should_strip_opt(val) {
                j += 1;
                continue;
            }
        }
        args.push(arg.clone());
        j += 1;
    }

    // Preserve line tables on all `databend_*` crates for production backtraces & profiling;
    // omit redundant DWARF strings on 3rd-party dependencies.
    let debug_opt = if cname.starts_with("databend_") {
        "debuginfo=line-tables-only"
    } else {
        "debuginfo=0"
    };
    args.extend(["-C".into(), debug_opt.into()]);

    // Ensure production-safe baseline ISA features unless caller already specified target-cpu/target-feature.
    let user_set_isa = args
        .iter()
        .any(|x| x.contains("target-cpu=") || x.contains("target-feature="));
    if let Some(custom_cpu) = env_cfg.target_cpu.as_deref() {
        if !custom_cpu.is_empty() && !args.iter().any(|x| x.contains("target-cpu=")) {
            args.extend(["-C".into(), format!("target-cpu={custom_cpu}")]);
        }
    } else if !user_set_isa {
        if is_aarch64 {
            // ARMv8.1 LSE hardware atomics + CRC32C + AES (Graviton 2/3/4, Yitian 710, Kunpeng 920, Altra)
            args.extend(["-C".into(), "target-feature=+lse,+crc,+aes".into()]);
        } else if is_x86_64 {
            args.extend(["-C".into(), "target-feature=+sse4.2".into()]);
        }
    }

    if !is_final_link {
        if is_hot {
            // Keep `codegen-units=1` on all hot kernel crates (including `databend_common_expression`,
            // `databend_common_functions`, `databend_functions_*`, `databend_common_column`,
            // `databend_common_hashtable`, `databend_common_storages_fuse`, etc.) for full single-module
            // intra-crate LLVM inlining & vectorization; only top-level service/entrypoint crates
            // (`databend_query`, `databend_binaries`) use `codegen-units=4` as in `Cargo.toml`.
            let is_service_entry = matches!(cname.as_str(), "databend_query" | "databend_binaries");
            if env_cfg.fast_no_lto {
                let is_mega_hot = is_service_entry
                    || matches!(
                        cname.as_str(),
                        "databend_common_storages_fuse"
                            | "databend_common_expression"
                            | "databend_common_functions"
                    );
                let cgu = if is_mega_hot { "16" } else { "4" };
                args.extend([
                    "-C".into(),
                    "opt-level=3".into(),
                    "-C".into(),
                    format!("codegen-units={cgu}"),
                    "-C".into(),
                    "lto=off".into(),
                    "-C".into(),
                    "embed-bitcode=no".into(),
                ]);
            } else {
                let cgu = if is_service_entry { "4" } else { "1" };
                // Emit LLVM ThinLTO bitcode only (skips duplicate pre-link machine codegen).
                args.extend([
                    "-C".into(),
                    "opt-level=3".into(),
                    "-C".into(),
                    format!("codegen-units={cgu}"),
                    "-C".into(),
                    "linker-plugin-lto".into(),
                ]);
            }
        } else {
            // Cold control-plane / SDK / protocol / parser / planner crates (~700+ crates):
            // Emit pure native ELF `.o` objects (`embed-bitcode=no`), zero link-time LTO, 100% sccache hit.
            let cgu = if cname == "databend_common_ast"
                || cname == "databend_common_sql"
                || cname == "opendal"
                || cname.starts_with("iceberg")
                || cname.starts_with("aws_sdk_")
                || cname.starts_with("wasmtime")
            {
                "32"
            } else {
                "16"
            };
            args.extend([
                "-C".into(),
                "opt-level=s".into(),
                "-C".into(),
                format!("codegen-units={cgu}"),
                "-C".into(),
                "lto=off".into(),
                "-C".into(),
                "embed-bitcode=no".into(),
            ]);
        }
        return PlannedAction::Rewrite {
            args,
            allow_sccache: true,
            ensure_cache_dir: None,
        };
    }

    // Final executable / shared library link (`bin`, `cdylib`, `dylib`, or `--test`).
    if env_cfg.fast_no_lto {
        args.extend([
            "-C".into(),
            "opt-level=3".into(),
            "-C".into(),
            "codegen-units=16".into(),
            "-C".into(),
            "lto=off".into(),
            "-C".into(),
            "embed-bitcode=no".into(),
            "-C".into(),
            "link-arg=-Wl,--compress-debug-sections=zlib".into(),
        ]);
        if env_cfg.has_mold {
            args.extend(["-C".into(), "link-arg=-fuse-ld=mold".into()]);
        } else if let Some(gcc_ld_dir) = find_gcc_ld() {
            args.extend([
                "-C".into(),
                format!("link-arg=-B{gcc_ld_dir}"),
                "-C".into(),
                "link-arg=-fuse-ld=lld".into(),
            ]);
        }
        return PlannedAction::Rewrite {
            args,
            allow_sccache: false,
            ensure_cache_dir: None,
        };
    }

    args.extend([
        "-C".into(),
        "opt-level=3".into(),
        "-C".into(),
        "codegen-units=4".into(),
        "-C".into(),
        "lto=off".into(),
        "-C".into(),
        "linker-plugin-lto".into(),
    ]);

    let Some(gcc_ld_dir) = find_gcc_ld() else {
        return PlannedAction::MissingRustLld;
    };

    let ncpus = env_cfg.ncpus;
    let cache_dir = &env_cfg.thinlto_cache_dir;
    args.extend([
        "-C".into(),
        format!("link-arg=-B{gcc_ld_dir}"),
        "-C".into(),
        "link-arg=-fuse-ld=lld".into(),
        "-C".into(),
        format!("link-arg=-Wl,--thinlto-jobs={ncpus}"),
        "-C".into(),
        format!("link-arg=-Wl,--thinlto-cache-dir={cache_dir}"),
        "-C".into(),
        "link-arg=-Wl,--thinlto-cache-policy=cache_size_bytes=8g".into(),
        "-C".into(),
        "link-arg=-Wl,--compress-debug-sections=zlib".into(),
    ]);

    PlannedAction::Rewrite {
        args,
        allow_sccache: false,
        ensure_cache_dir: Some(cache_dir.clone()),
    }
}

fn main() {
    let raw_args: Vec<String> = env::args().collect();
    if raw_args.len() < 2 {
        std::process::exit(1);
    }
    let real_rustc = &raw_args[1];
    let orig_args = &raw_args[2..];

    let env_cfg = WrapperEnv {
        disable_selective_lto: env::var("DATABEND_DISABLE_SELECTIVE_LTO").as_deref() == Ok("1"),
        fast_no_lto: env::var("DATABEND_FAST_NO_LTO").as_deref() == Ok("1"),
        target_cpu: env::var("DATABEND_TARGET_CPU").ok(),
        thinlto_cache_dir: env::var("DATABEND_THINLTO_CACHE_DIR")
            .unwrap_or_else(|_| "/tmp/databend-thinlto-cache".to_string()),
        host_is_linux_gnu: cfg!(all(target_os = "linux", target_env = "gnu")),
        host_arch: env::consts::ARCH,
        ncpus: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(16),
        has_mold: has_mold_linker(),
    };

    match plan_invocation(real_rustc, orig_args, &env_cfg, || {
        find_gcc_ld_dir(real_rustc)
    }) {
        PlannedAction::PassThrough { allow_sccache } => {
            let code = invoke_maybe_sccache(real_rustc, orig_args, allow_sccache);
            std::process::exit(code);
        }
        PlannedAction::Rewrite {
            args,
            allow_sccache,
            ensure_cache_dir,
        } => {
            if let Some(dir) = ensure_cache_dir {
                let _ = fs::create_dir_all(dir);
            }
            let code = invoke_maybe_sccache(real_rustc, &args, allow_sccache);
            std::process::exit(code);
        }
        PlannedAction::MissingRustLld => {
            eprintln!(
                "databend-rustc-wrapper: failed to locate rust-lld (`gcc-ld/ld.lld`) in toolchain sysroot for {real_rustc}"
            );
            std::process::exit(1);
        }
    }
}

fn record_codegen_opt(
    val: &str,
    orig_opt_level: &mut Option<String>,
    has_lto_in_profile: &mut bool,
) {
    if let Some(opt) = val.strip_prefix("opt-level=") {
        *orig_opt_level = Some(opt.to_string());
    }
    if val == "lto" || (val.starts_with("lto=") && val != "lto=off" && val != "lto=no") {
        *has_lto_in_profile = true;
    }
    if val.starts_with("linker-plugin-lto") {
        *has_lto_in_profile = true;
    }
}

fn should_strip_opt(val: &str) -> bool {
    val.starts_with("opt-level=")
        || val.starts_with("codegen-units=")
        || val == "lto"
        || val.starts_with("lto=")
        || val.starts_with("linker-plugin-lto")
        || val.starts_with("embed-bitcode=")
        || val.starts_with("debuginfo=")
        || val == "link-arg=-flto=thin"
        || val == "link-arg=-fuse-ld=mold"
}

fn invoke_maybe_sccache(real_rustc: &str, args: &[String], allow_sccache: bool) -> i32 {
    if allow_sccache {
        if let Ok(sccache_bin) = env::var("DATABEND_INNER_SCCACHE") {
            if !sccache_bin.is_empty() && sccache_bin != real_rustc {
                let status = Command::new(sccache_bin)
                    .arg(real_rustc)
                    .args(args)
                    .status()
                    .expect("failed to invoke DATABEND_INNER_SCCACHE");
                return status.code().unwrap_or(1);
            }
        }
    }
    let status = Command::new(real_rustc)
        .args(args)
        .status()
        .expect("failed to invoke rustc");
    status.code().unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_env() -> WrapperEnv {
        WrapperEnv {
            disable_selective_lto: false,
            fast_no_lto: false,
            target_cpu: None,
            thinlto_cache_dir: "/tmp/test-thinlto-cache".to_string(),
            host_is_linux_gnu: true,
            host_arch: "x86_64",
            ncpus: 16,
            has_mold: true,
        }
    }

    fn to_vec(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn passes_through_dev_ci_and_print_probes() {
        let env_cfg = test_env();
        let probe = to_vec(&["-vV"]);
        assert_eq!(
            plan_invocation("rustc", &probe, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: false
            }
        );

        // `ci` profile has `opt-level=s` but `lto=false` (no `-C lto=...`).
        let ci_args = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "-C",
            "opt-level=s",
            "-C",
            "codegen-units=16",
        ]);
        assert_eq!(
            plan_invocation("rustc", &ci_args, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );
    }

    #[test]
    fn passes_through_check_clippy_non_linux_and_proc_macro() {
        let env_cfg = test_env();
        let check_args = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "--emit=dep-info,metadata",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        assert_eq!(
            plan_invocation("rustc", &check_args, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );

        let release_lib = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        assert_eq!(
            plan_invocation(
                "/opt/rust/bin/clippy-driver",
                &release_lib,
                &env_cfg,
                || None
            ),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );

        for target in ["aarch64-apple-darwin", "x86_64-unknown-linux-musl"] {
            let cross = to_vec(&[
                "--crate-name",
                "databend_query",
                "--crate-type",
                "lib",
                "--target",
                target,
                "-C",
                "opt-level=s",
                "-C",
                "lto=thin",
            ]);
            assert_eq!(
                plan_invocation("rustc", &cross, &env_cfg, || None),
                PlannedAction::PassThrough {
                    allow_sccache: true
                }
            );
        }

        let pm = to_vec(&[
            "--crate-name",
            "serde_derive",
            "--crate-type",
            "proc-macro",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        assert_eq!(
            plan_invocation("rustc", &pm, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );
    }

    #[test]
    fn rewrites_hot_kernels_service_entry_and_cold_rlibs_appropriately() {
        let env_cfg = test_env();
        // Hot kernel crates (including `databend_common_functions` and `databend_common_expression`)
        // get `opt-level=3`, `codegen-units=1`, and `linker-plugin-lto`.
        let fn_in = to_vec(&[
            "--crate-name",
            "databend_common_functions",
            "--crate-type",
            "lib",
            "--target",
            "aarch64-unknown-linux-gnu",
            "-C",
            "opt-level=s",
            "-C",
            "codegen-units=1",
            "-C",
            "linker-plugin-lto",
            "-C",
            "link-arg=-fuse-ld=mold",
            "-C",
            "link-arg=-flto=thin",
        ]);
        let PlannedAction::Rewrite {
            args: fn_out,
            allow_sccache,
            ensure_cache_dir,
        } = plan_invocation("rustc", &fn_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for hot functions crate");
        };
        assert!(allow_sccache);
        assert!(ensure_cache_dir.is_none());
        assert!(fn_out.contains(&"opt-level=3".to_string()));
        assert!(fn_out.contains(&"codegen-units=1".to_string()));
        assert!(fn_out.contains(&"linker-plugin-lto".to_string()));
        assert!(fn_out.contains(&"debuginfo=line-tables-only".to_string()));
        assert!(fn_out.contains(&"target-feature=+lse,+crc,+aes".to_string()));
        assert!(!fn_out.contains(&"link-arg=-fuse-ld=mold".to_string()));

        // Service entrypoint crate (`databend_query`) keeps `codegen-units=4` as in `Cargo.toml`.
        let svc_in = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "--target",
            "x86_64-unknown-linux-gnu",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        let PlannedAction::Rewrite { args: svc_out, .. } =
            plan_invocation("rustc", &svc_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for databend_query service crate");
        };
        assert!(svc_out.contains(&"opt-level=3".to_string()));
        assert!(svc_out.contains(&"codegen-units=4".to_string()));
        assert!(svc_out.contains(&"linker-plugin-lto".to_string()));

        // Cold 3rd-party SDK crate gets native ELF (`embed-bitcode=no`), `opt-level=s`, `debuginfo=0`.
        let cold_in = to_vec(&[
            "--crate-name",
            "aws_sdk_s3",
            "--crate-type",
            "rlib",
            "--target",
            "x86_64-unknown-linux-gnu",
            "-C",
            "opt-level=3",
            "-C",
            "codegen-units=1",
            "-C",
            "lto=thin",
            "-C",
            "target-feature=+sse4.2",
        ]);
        let PlannedAction::Rewrite {
            args: cold_out,
            allow_sccache: cold_sccache,
            ..
        } = plan_invocation("rustc", &cold_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for cold crate");
        };
        assert!(cold_sccache);
        assert!(cold_out.contains(&"opt-level=s".to_string()));
        assert!(cold_out.contains(&"codegen-units=32".to_string()));
        assert!(cold_out.contains(&"lto=off".to_string()));
        assert!(cold_out.contains(&"embed-bitcode=no".to_string()));
        assert!(cold_out.contains(&"debuginfo=0".to_string()));
        assert_eq!(
            cold_out
                .iter()
                .filter(|x| x.as_str() == "target-feature=+sse4.2")
                .count(),
            1
        );
    }

    #[test]
    fn rewrites_final_links_including_test_harnesses_and_fast_no_lto() {
        let mut env_cfg = test_env();
        let test_exe = to_vec(&[
            "--crate-name",
            "it",
            "--test",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        let PlannedAction::Rewrite {
            args: link_out,
            allow_sccache,
            ensure_cache_dir,
        } = plan_invocation("rustc", &test_exe, &env_cfg, || {
            Some("/sysroot/gcc-ld".to_string())
        })
        else {
            panic!("expected Rewrite for --test release binary");
        };
        assert!(!allow_sccache);
        assert_eq!(ensure_cache_dir.as_deref(), Some("/tmp/test-thinlto-cache"));
        assert!(link_out.contains(&"linker-plugin-lto".to_string()));
        assert!(link_out.contains(&"link-arg=-B/sysroot/gcc-ld".to_string()));
        assert!(link_out.contains(&"link-arg=-fuse-ld=lld".to_string()));
        assert!(link_out.contains(&"link-arg=-Wl,--thinlto-jobs=16".to_string()));
        assert!(link_out.contains(&"link-arg=-Wl,--compress-debug-sections=zlib".to_string()));

        env_cfg.fast_no_lto = true;
        let bin_in = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "bin",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        let PlannedAction::Rewrite {
            args: fast_out,
            allow_sccache: fast_sccache,
            ..
        } = plan_invocation("rustc", &bin_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for fast_no_lto binary");
        };
        assert!(!fast_sccache);
        assert!(fast_out.contains(&"lto=off".to_string()));
        assert!(fast_out.contains(&"embed-bitcode=no".to_string()));
        assert!(fast_out.contains(&"link-arg=-fuse-ld=mold".to_string()));
    }
}
